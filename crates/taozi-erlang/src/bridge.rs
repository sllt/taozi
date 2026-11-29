#![forbid(unsafe_code)]

//! Bidirectional [`ErlangBridge`] exporting Tier A (`Shared`) and Tier B (`Pinned` `!Send`)
//! `taozi` actors as native Erlang/OTP `gen_server` processes with:
//! - Strict wire-order admission (`begin_call*` / `send*`) on the peer read loop
//! - Deterministic **`Reply-before-DOWN`** ordering barrier per physical actor incarnation
//! - Dual export modes ([`ErlangBridge::export_pid`] vs [`ErlangBridge::export_ref`])
//! - Configurable [`CastOverloadPolicy`] (`DropWithDeadLetter` / `StopActor`)
//! - Transparent `MONITOR_P`/`DEMONITOR_P`/`MONITOR_P_EXIT` & `LINK`/`UNLINK_ID`/`EXIT`/`EXIT2`

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use erlang_dist::{
    DistConfig, DistHandler, DistMessage, ErlPid, ErlRef, ErlangNode, GenTarget, PeerHandshakeInfo,
    ProcTarget, Term,
};
use erlang_dist::node::{parse_gen_call, parse_gen_cast};
use taozi::{
    Actor, ActorPid, ActorRef, ActorSystem, Addr, CallHandle, NodeName, Pid, Ref,
    RemoteLinkError, RemoteLinkHandle, RemoteMonitorHandle, StopReason,
};

use crate::error::ErlangBridgeError;
use crate::schema::{
    ErasedErlangSchema, ErlangActor, ErlangCallAdmit, ErlangCastOutcome, ErlangSchema,
    TypedSchemaAdapter,
};

/// Dead-letter callback invoked when an inbound `$gen_cast` / bare `!` message is
/// dropped due to [`CastOverloadPolicy::DropWithDeadLetter`] or decode/unknown error.
pub type DeadLetterHook = Arc<dyn Fn(&str, &Term, ErlangCastOutcome) + Send + Sync + 'static>;

/// Policy applied when an inbound `$gen_cast` / bare `!` message targets an actor
/// whose bounded mailbox is currently full (`MailboxFull`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CastOverloadPolicy {
    /// Drop the overflowing cast, increment `dropped_casts`, invoke optional dead-letter
    /// hook, and keep the named service alive (default for [`ErlangBridge::export_ref`]).
    #[default]
    DropWithDeadLetter,
    /// Stop the overloaded physical actor incarnation (`StopReason::Fault`) so its
    /// supervisor restarts a clean incarnation.
    StopActor,
}

/// Configuration for exporting an actor via [`ErlangBridge`].
#[derive(Clone, Default)]
pub struct ExportOptions {
    /// Overload handling policy for inbound `$gen_cast` / bare `!` messages.
    pub cast_overload: CastOverloadPolicy,
    /// Optional dead-letter callback for dropped casts.
    pub on_cast_dropped: Option<DeadLetterHook>,
}

impl std::fmt::Debug for ExportOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExportOptions")
            .field("cast_overload", &self.cast_overload)
            .field("has_dead_letter_hook", &self.on_cast_dropped.is_some())
            .finish()
    }
}

impl ExportOptions {
    /// Creates default [`ExportOptions`] (`CastOverloadPolicy::DropWithDeadLetter`).
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the [`CastOverloadPolicy`].
    #[must_use]
    pub const fn with_cast_overload(mut self, policy: CastOverloadPolicy) -> Self {
        self.cast_overload = policy;
        self
    }

    /// Registers a dead-letter hook invoked whenever an inbound cast is dropped.
    #[must_use]
    pub fn with_dead_letter_hook(mut self, hook: DeadLetterHook) -> Self {
        self.on_cast_dropped = Some(hook);
        self
    }
}

/// Receipt returned by [`ErlangBridge::export_pid`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExportedPid {
    /// Registered Erlang process name atom on this node.
    pub reg_name: String,
    /// Exported Erlang PID bound to this physical actor incarnation.
    pub erl_pid: ErlPid,
    /// Underlying local `taozi` physical `Pid`.
    pub local_pid: Pid,
}

/// Receipt returned by [`ErlangBridge::export_ref`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExportedRef {
    /// Registered Erlang process name atom on this node.
    pub reg_name: String,
    /// Underlying stable logical `taozi` `Ref`.
    pub logical_ref: Ref,
}

// ============================================================================
// Reply-before-DOWN Ordering Barrier (Per Physical Actor Incarnation)
// ============================================================================

struct BarrierState {
    inflight_calls: usize,
    pending_exits: Vec<(String, DistMessage)>,
}

struct IncarnationBarrier {
    state: Mutex<BarrierState>,
}

impl IncarnationBarrier {
    fn new() -> Self {
        Self {
            state: Mutex::new(BarrierState {
                inflight_calls: 0,
                pending_exits: Vec::new(),
            }),
        }
    }

    fn begin_call(&self) {
        let mut g = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        g.inflight_calls = g.inflight_calls.saturating_add(1);
    }

    fn finish_call(&self, node: Option<&ErlangNode>) {
        let to_flush: Vec<(String, DistMessage)> = {
            let mut g = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            g.inflight_calls = g.inflight_calls.saturating_sub(1);
            if g.inflight_calls == 0 {
                std::mem::take(&mut g.pending_exits)
            } else {
                Vec::new()
            }
        };
        // Always enqueue exits strictly OUTSIDE the barrier mutex!
        if let Some(n) = node {
            for (peer, msg) in to_flush {
                let _ = n.try_send_connected(&peer, msg);
            }
        }
    }

    fn emit_exit_after_replies(&self, node: Option<&ErlangNode>, peer: String, msg: DistMessage) {
        let send_now = {
            let mut g = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if g.inflight_calls > 0 {
                g.pending_exits.push((peer, msg));
                None
            } else {
                Some((peer, msg))
            }
        };
        if let (Some(n), Some((p, m))) = (node, send_now) {
            let _ = n.try_send_connected(&p, m);
        }
    }
}

const BARRIER_PENDING: u8 = 0;
const BARRIER_IN_FLIGHT: u8 = 1;
const BARRIER_DROPPED_PENDING: u8 = 2;
const BARRIER_RELEASED: u8 = 3;

/// Single-release state machine coordinating `IncarnationBarrier::finish_call` across
/// synchronous admission (`Immediate` / `TargetClosed`), normal async reply (`on_reply`),
/// and abnormal cancellation/panic (`BarrierDropGuard::drop`).
///
/// Guarantees:
/// 1. `finish_call` runs AT MOST ONCE (never double-decremented).
/// 2. `finish_call` runs STRICTLY AFTER any reply is enqueued to the peer writer.
/// 3. `finish_call` NEVER leaks even on cancel, runtime shutdown, or callback panic.
struct BarrierToken {
    barrier: Arc<IncarnationBarrier>,
    inner: Weak<BridgeInner>,
    state: AtomicU8,
}

impl BarrierToken {
    fn new(barrier: Arc<IncarnationBarrier>, inner: Weak<BridgeInner>) -> Arc<Self> {
        barrier.begin_call();
        Arc::new(Self {
            barrier,
            inner,
            state: AtomicU8::new(BARRIER_PENDING),
        })
    }

    #[inline]
    fn is_released(&self) -> bool {
        self.state.load(Ordering::Acquire) == BARRIER_RELEASED
    }

    /// Releases the barrier at most once; callers MUST enqueue any reply BEFORE calling this.
    fn release_once(&self, node: Option<&ErlangNode>) {
        if self.state.swap(BARRIER_RELEASED, Ordering::AcqRel) != BARRIER_RELEASED {
            self.barrier.finish_call(node);
        }
    }

    /// Arms emergency drop-release once `dispatch_call` confirms `InFlight`.
    fn mark_in_flight(&self, node: Option<&ErlangNode>) {
        loop {
            match self.state.load(Ordering::Acquire) {
                BARRIER_PENDING => {
                    if self
                        .state
                        .compare_exchange(
                            BARRIER_PENDING,
                            BARRIER_IN_FLIGHT,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_ok()
                    {
                        return;
                    }
                }
                BARRIER_DROPPED_PENDING => {
                    // Rare edge case: runtime dropped the watcher task before `dispatch_call` returned.
                    if self
                        .state
                        .compare_exchange(
                            BARRIER_DROPPED_PENDING,
                            BARRIER_RELEASED,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_ok()
                    {
                        self.barrier.finish_call(node);
                        return;
                    }
                }
                _ => return,
            }
        }
    }
}

/// Owned by the `on_reply` closure to guarantee `BarrierToken` release on cancel/panic
/// without ever releasing prematurely if `dispatch_call` drops `on_reply` synchronously.
struct BarrierDropGuard {
    token: Arc<BarrierToken>,
}

impl Drop for BarrierDropGuard {
    fn drop(&mut self) {
        loop {
            match self.token.state.load(Ordering::Acquire) {
                BARRIER_IN_FLIGHT => {
                    if self
                        .token
                        .state
                        .compare_exchange(
                            BARRIER_IN_FLIGHT,
                            BARRIER_RELEASED,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_ok()
                    {
                        let node = self.token.inner.upgrade().and_then(|i| i.node.get().cloned());
                        self.token.barrier.finish_call(node.as_ref());
                        return;
                    }
                }
                BARRIER_PENDING => {
                    // Dropped synchronously inside `dispatch_call` (e.g. Immediate / TargetClosed):
                    // defer release to `handle_inbound_data` so it sends any immediate reply FIRST.
                    if self
                        .token
                        .state
                        .compare_exchange(
                            BARRIER_PENDING,
                            BARRIER_DROPPED_PENDING,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_ok()
                    {
                        return;
                    }
                }
                _ => return,
            }
        }
    }
}

// ============================================================================
// Export Registry & Inbound Monitor/Link Tracking
// ============================================================================

#[derive(Clone)]
enum ExportTarget {
    Pid {
        local_pid: Pid,
        erl_pid: ErlPid,
        /// Keeps the auto-unregister monitor alive until actor exits or explicit unexport.
        _lifecycle_monitor: Arc<Mutex<Option<RemoteMonitorHandle>>>,
    },
    Ref {
        logical_ref: Ref,
    },
}

#[derive(Clone)]
struct ExportEntry {
    reg_name: String,
    target: ExportTarget,
    schema: Arc<dyn ErasedErlangSchema>,
    opts: ExportOptions,
}

struct InboundLinkEntry {
    local_pid: Pid,
    remote_taozi_pid: Pid,
    handle: RemoteLinkHandle,
}

struct BridgeInner {
    system: ActorSystem,
    node: OnceLock<ErlangNode>,
    exports_by_name: Mutex<HashMap<String, ExportEntry>>,
    exports_by_erl_pid: Mutex<HashMap<ErlPid, ExportEntry>>,
    /// Per `(reg_name, local_pid)` minted `ErlPid` for `export_ref` incarnations.
    ref_erl_pid_for_local: Mutex<HashMap<(String, Pid), ErlPid>>,
    barriers: Mutex<HashMap<Pid, Weak<IncarnationBarrier>>>,
    inbound_monitors: Mutex<HashMap<(String, ErlPid, ErlRef), RemoteMonitorHandle>>,
    inbound_links: Mutex<HashMap<(String, ErlPid, ErlPid), InboundLinkEntry>>,
    /// Keeps in-flight `CallHandle`s alive until completion so `RawCallSlot` is never prematurely canceled.
    inflight_handles: Mutex<HashMap<u64, CallHandle>>,
    next_call_id: AtomicU64,
    dropped_casts: AtomicU64,
    shutting_down: AtomicBool,
}

impl BridgeInner {
    fn barrier_for(&self, pid: &Pid) -> Arc<IncarnationBarrier> {
        let mut guard = self
            .barriers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(w) = guard.get(pid)
            && let Some(strong) = w.upgrade()
        {
            return strong;
        }
        let b = Arc::new(IncarnationBarrier::new());
        guard.insert(pid.clone(), Arc::downgrade(&b));
        // Opportunistic GC of dead weak pointers when map grows.
        if guard.len() > 256 {
            guard.retain(|_, w| w.strong_count() > 0);
        }
        b
    }

    fn evict_ref_incarnation(&self, erl_pid: &ErlPid, key: &(String, Pid)) {
        let removed = self
            .exports_by_erl_pid
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(erl_pid);
        self.ref_erl_pid_for_local
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(key);
        drop(removed);
    }

    fn remove_pid_export_if_matching(&self, reg_name: &str, local_pid: &Pid, erl_pid: &ErlPid) {
        let removed_name = {
            let mut by_name = self
                .exports_by_name
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(cur) = by_name.get(reg_name)
                && matches!(
                    &cur.target,
                    ExportTarget::Pid {
                        local_pid: p,
                        erl_pid: ep,
                        ..
                    } if p == local_pid && ep == erl_pid
                )
            {
                by_name.remove(reg_name)
            } else {
                None
            }
        };
        let removed_pid = self
            .exports_by_erl_pid
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(erl_pid);
        drop(removed_name);
        drop(removed_pid);
    }

    fn erl_pid_for_ref_incarnation(
        inner: &Arc<Self>,
        local_pid: &Pid,
        entry: &ExportEntry,
    ) -> ErlPid {
        let key = (entry.reg_name.clone(), local_pid.clone());
        if let Some(existing) = inner
            .ref_erl_pid_for_local
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&key)
            .cloned()
        {
            return existing;
        }
        let Some(node) = inner.node.get() else {
            return ErlPid::new("offline@localhost", 0, 0, 1);
        };
        let new_erl_pid = node.alloc_pid();
        {
            let mut map = inner
                .ref_erl_pid_for_local
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let existing = map
                .entry(key.clone())
                .or_insert_with(|| new_erl_pid.clone())
                .clone();
            if existing != new_erl_pid {
                return existing;
            }
        }

        let lifecycle_slot = Arc::new(Mutex::new(None));
        let prev_entry = {
            let mut by_pid = inner
                .exports_by_erl_pid
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            by_pid.insert(
                new_erl_pid.clone(),
                ExportEntry {
                    reg_name: entry.reg_name.clone(),
                    target: ExportTarget::Pid {
                        local_pid: local_pid.clone(),
                        erl_pid: new_erl_pid.clone(),
                        _lifecycle_monitor: Arc::clone(&lifecycle_slot),
                    },
                    schema: Arc::clone(&entry.schema),
                    opts: entry.opts.clone(),
                },
            )
        };
        drop(prev_entry);

        // Guard against racing with `unexport` or `shutdown`: re-verify export still exists.
        let still_exported = !inner.shutting_down.load(Ordering::Acquire)
            && inner
                .exports_by_name
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .contains_key(&entry.reg_name);
        if !still_exported {
            inner.evict_ref_incarnation(&new_erl_pid, &key);
            return new_erl_pid;
        }

        // Attach lifecycle monitor so dead supervised incarnations are automatically evicted!
        let done = Arc::new(AtomicBool::new(false));
        let done_cb = Arc::clone(&done);
        let weak_inner = Arc::downgrade(inner);
        let erl_clean = new_erl_pid.clone();
        let key_clean = key.clone();
        if let Ok(mon) = inner.system.attach_remote_monitor(
            local_pid,
            Box::new(move |_reason| {
                done_cb.store(true, Ordering::Release);
                if let Some(strong) = weak_inner.upgrade() {
                    strong.evict_ref_incarnation(&erl_clean, &key_clean);
                }
            }),
        ) {
            let unused_mon = {
                let mut slot = lifecycle_slot
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if done.load(Ordering::Acquire) || inner.shutting_down.load(Ordering::Acquire) {
                    Some(mon)
                } else {
                    slot.replace(mon)
                }
            };
            drop(unused_mon);
        } else {
            inner.evict_ref_incarnation(&new_erl_pid, &key);
        }

        new_erl_pid
    }

    fn resolve_export_physical_pid(
        inner: &Arc<Self>,
        entry: &ExportEntry,
    ) -> Option<(Pid, ErlPid)> {
        match &entry.target {
            ExportTarget::Pid {
                local_pid, erl_pid, ..
            } => {
                if inner.system.is_pid_alive(local_pid) {
                    Some((local_pid.clone(), erl_pid.clone()))
                } else {
                    None
                }
            }
            ExportTarget::Ref { logical_ref } => {
                let phys = inner.system.lookup_ref_pid(logical_ref)?;
                let erl_pid = Self::erl_pid_for_ref_incarnation(inner, &phys, entry);
                Some((phys, erl_pid))
            }
        }
    }

    fn shutdown(&self) {
        if self.shutting_down.swap(true, Ordering::AcqRel) {
            return;
        }
        // Drop all lifecycle/inbound monitors, links, call handles, and exports strictly OUTSIDE locks.
        let mons: Vec<RemoteMonitorHandle> = {
            let mut g = self
                .inbound_monitors
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            g.drain().map(|(_, h)| h).collect()
        };
        drop(mons);

        let links: Vec<InboundLinkEntry> = {
            let mut g = self
                .inbound_links
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            g.drain().map(|(_, e)| e).collect()
        };
        drop(links);

        let handles: Vec<CallHandle> = {
            let mut g = self
                .inflight_handles
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            g.drain().map(|(_, h)| h).collect()
        };
        for h in handles {
            h.cancel();
        }

        let exports_by_name: Vec<ExportEntry> = {
            let mut g = self
                .exports_by_name
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            g.drain().map(|(_, e)| e).collect()
        };
        let exports_by_pid: Vec<ExportEntry> = {
            let mut g = self
                .exports_by_erl_pid
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            g.drain().map(|(_, e)| e).collect()
        };
        {
            let mut g = self
                .ref_erl_pid_for_local
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            g.clear();
        }
        drop(exports_by_pid);
        drop(exports_by_name);
    }
}

// ============================================================================
// Wire-Order `DistHandler` Bridging BEAM -> Taozi
// ============================================================================

struct BridgeDistHandler {
    inner: Weak<BridgeInner>,
}

impl DistHandler for BridgeDistHandler {
    fn on_peer_up(&self, _peer: &PeerHandshakeInfo) {}

    fn on_peer_down(&self, peer_node: &str, _creation: u32) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        // Remove and cancel all inbound monitors from `peer_node`.
        let dropped_mons: Vec<RemoteMonitorHandle> = {
            let mut g = inner
                .inbound_monitors
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let keys: Vec<_> = g
                .keys()
                .filter(|(p, _, _)| p == peer_node)
                .cloned()
                .collect();
            keys.into_iter().filter_map(|k| g.remove(&k)).collect()
        };
        drop(dropped_mons);

        // Remove all inbound links from `peer_node` and deliver `NodeUnreachable` exit!
        let dropped_links: Vec<InboundLinkEntry> = {
            let mut g = inner
                .inbound_links
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let keys: Vec<_> = g
                .keys()
                .filter(|(p, _, _)| p == peer_node)
                .cloned()
                .collect();
            keys.into_iter().filter_map(|k| g.remove(&k)).collect()
        };
        for entry in dropped_links {
            let local_pid = entry.local_pid;
            let remote_pid = entry.remote_taozi_pid;
            let _ = inner.system.deliver_remote_link_exit(
                &local_pid,
                remote_pid,
                StopReason::NodeUnreachable,
            );
            drop(entry.handle);
        }
    }

    #[allow(clippy::too_many_lines)]
    fn on_message(&self, peer_node: &str, _peer_creation: u32, msg: DistMessage) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        if inner.shutting_down.load(Ordering::Acquire) {
            return;
        }
        match msg {
            DistMessage::RegSend {
                from,
                to_name,
                payload,
            } => {
                let entry = {
                    let g = inner
                        .exports_by_name
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    g.get(&to_name).cloned()
                };
                handle_inbound_data(&inner, peer_node, Some(&from), entry.as_ref(), &payload);
            }
            DistMessage::Send { from, to, payload } => {
                let entry = {
                    let g = inner
                        .exports_by_erl_pid
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    g.get(&to).cloned()
                };
                handle_inbound_data(&inner, peer_node, from.as_ref(), entry.as_ref(), &payload);
            }
            DistMessage::MonitorP {
                from,
                to_proc,
                monitor_ref,
            } => {
                handle_inbound_monitor(&inner, peer_node, from, to_proc, monitor_ref);
            }
            DistMessage::DemonitorP {
                from, monitor_ref, ..
            } => {
                let removed = {
                    let mut g = inner
                        .inbound_monitors
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    g.remove(&(peer_node.to_owned(), from, monitor_ref))
                };
                drop(removed);
            }
            DistMessage::Link { from, to } => {
                handle_inbound_link(&inner, peer_node, from, to);
            }
            DistMessage::Unlink { from, to } | DistMessage::UnlinkId { from, to, .. } => {
                let removed = {
                    let mut g = inner
                        .inbound_links
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    g.remove(&(peer_node.to_owned(), from, to))
                };
                if let Some(entry) = removed {
                    drop(entry.handle);
                    let _ = inner
                        .system
                        .remove_remote_link_on_local(&entry.local_pid, &entry.remote_taozi_pid);
                }
            }
            DistMessage::Exit { from, to, reason } => {
                let removed = {
                    let mut g = inner
                        .inbound_links
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    g.remove(&(peer_node.to_owned(), from, to))
                };
                if let Some(entry) = removed {
                    let stop_reason = erlang_reason_to_stop_reason(&reason);
                    let _ = inner.system.deliver_remote_link_exit(
                        &entry.local_pid,
                        entry.remote_taozi_pid,
                        stop_reason,
                    );
                    drop(entry.handle);
                }
            }
            DistMessage::Exit2 { from, to, reason } => {
                // Per OTP `exit/2` semantics, `normal` from another process does not kill the target.
                if reason.as_atom() == Some("normal") && from != to {
                    return;
                }
                let entry = {
                    let g = inner
                        .exports_by_erl_pid
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    g.get(&to).cloned()
                };
                if let Some(e) = entry
                    && let Some((phys, _)) = BridgeInner::resolve_export_physical_pid(&inner, &e)
                {
                    let stop_reason = if reason.as_atom() == Some("kill") {
                        StopReason::Fault(String::from("killed"))
                    } else {
                        erlang_reason_to_stop_reason(&reason)
                    };
                    inner.system.stop_pid(&phys, stop_reason);
                }
            }
            DistMessage::AliasSend { .. }
            | DistMessage::UnlinkIdAck { .. }
            | DistMessage::MonitorPExit { .. }
            | DistMessage::Other { .. } => {}
        }
    }
}

#[allow(clippy::too_many_lines)]
fn handle_inbound_data(
    inner: &Arc<BridgeInner>,
    peer_node: &str,
    from: Option<&ErlPid>,
    entry: Option<&ExportEntry>,
    payload: &Term,
) {
    let sender_addr = from.map(|p| Addr::Pid(erl_pid_to_taozi_pid(p)));

    // 1. OTP `$gen_call`: `{'$gen_call', {CallerPid, Tag}, Request}`
    if let Some((caller_pid, tag, request)) = parse_gen_call(payload) {
        let Some(entry) = entry else {
            return;
        };
        let is_ref_export = matches!(entry.target, ExportTarget::Ref { .. });
        for attempt in 0..2 {
            let Some((phys_pid, from_erl_pid)) =
                BridgeInner::resolve_export_physical_pid(inner, entry)
            else {
                if let Some(node) = inner.node.get() {
                    let _ = node.try_reply_gen_call(
                        peer_node,
                        node.alloc_pid(),
                        caller_pid,
                        &tag,
                        Term::Tuple(vec![Term::atom("error"), Term::atom("noproc")]),
                    );
                }
                return;
            };

            // Acquire THIS physical incarnation's `Reply-before-DOWN` barrier BEFORE admitting
            // AND always dispatch onto `Addr::Pid(phys_pid)` so barrier & mailbox match 1:1!
            let barrier = inner.barrier_for(&phys_pid);
            let token = BarrierToken::new(barrier, Arc::downgrade(inner));
            let done = Arc::new(AtomicBool::new(false));
            let call_id = inner.next_call_id.fetch_add(1, Ordering::Relaxed);

            let weak_inner = Arc::downgrade(inner);
            let peer_owned = peer_node.to_owned();
            let from_erl_for_cb = from_erl_pid.clone();
            let caller_for_cb = caller_pid.clone();
            let tag_for_cb = tag.clone();
            let done_cb = Arc::clone(&done);
            let token_cb = Arc::clone(&token);
            let drop_guard = BarrierDropGuard {
                token: Arc::clone(&token),
            };
            let target_addr = Addr::Pid(phys_pid);

            let admit = entry.schema.dispatch_call(
                &inner.system,
                &target_addr,
                sender_addr.clone(),
                &request,
                Box::new(move |reply_term| {
                    let _keep_drop_guard = drop_guard;
                    // Mark completed and remove tracked CallHandle (drop handle OUTSIDE lock!).
                    let (node_opt, removed_handle) = if let Some(strong) = weak_inner.upgrade() {
                        let mut g = strong
                            .inflight_handles
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        done_cb.store(true, Ordering::Release);
                        let h = g.remove(&call_id);
                        (strong.node.get().cloned(), h)
                    } else {
                        (None, None)
                    };
                    drop(removed_handle);
                    // Enqueue reply STRICTLY BEFORE releasing `Reply-before-DOWN` barrier!
                    if let Some(ref node) = node_opt {
                        let _ = node.try_reply_gen_call(
                            &peer_owned,
                            from_erl_for_cb,
                            caller_for_cb,
                            &tag_for_cb,
                            reply_term,
                        );
                    }
                    token_cb.release_once(node_opt.as_ref());
                }),
            );

            match admit {
                ErlangCallAdmit::InFlight(handle) => {
                    token.mark_in_flight(inner.node.get());
                    let mut cancel_outside = None;
                    let mut drop_outside = None;
                    {
                        let mut g = inner
                            .inflight_handles
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        if inner.shutting_down.load(Ordering::Acquire) {
                            cancel_outside = Some(handle);
                        } else if done.load(Ordering::Acquire) {
                            drop_outside = Some(handle);
                        } else {
                            g.insert(call_id, handle);
                        }
                    }
                    if let Some(h) = cancel_outside {
                        h.cancel();
                    }
                    drop(drop_outside);
                    return;
                }
                ErlangCallAdmit::TargetClosed => {
                    // Release this dead incarnation's barrier once without replying yet if retrying.
                    token.release_once(inner.node.get());
                    if attempt == 0 && is_ref_export {
                        continue;
                    }
                    if let Some(node) = inner.node.get() {
                        let _ = node.try_reply_gen_call(
                            peer_node,
                            from_erl_pid,
                            caller_pid,
                            &tag,
                            Term::Tuple(vec![Term::atom("error"), Term::atom("noproc")]),
                        );
                    }
                    return;
                }
                ErlangCallAdmit::Immediate(reply_term) => {
                    // Enqueue immediate reply FIRST, THEN release barrier at most once!
                    let node_opt = inner.node.get();
                    if !token.is_released()
                        && let Some(node) = node_opt
                    {
                        let _ = node.try_reply_gen_call(
                            peer_node,
                            from_erl_pid,
                            caller_pid,
                            &tag,
                            reply_term,
                        );
                    }
                    token.release_once(node_opt);
                    return;
                }
            }
        }
        return;
    }

    // 2. OTP `$gen_cast` (`{'$gen_cast', Req}`) OR bare Erlang `!` message.
    let Some(entry) = entry else {
        return;
    };
    let req_owned;
    let cast_req = if let Some(inner_req) = parse_gen_cast(payload) {
        req_owned = inner_req;
        &req_owned
    } else {
        payload
    };
    let is_ref_export = matches!(entry.target, ExportTarget::Ref { .. });
    for attempt in 0..2 {
        let Some((phys_pid, _)) = BridgeInner::resolve_export_physical_pid(inner, entry) else {
            return;
        };
        let target_addr = Addr::Pid(phys_pid.clone());
        let outcome = entry.schema.dispatch_cast(
            &inner.system,
            &target_addr,
            sender_addr.clone(),
            cast_req,
        );

        match outcome {
            ErlangCastOutcome::Enqueued => return,
            ErlangCastOutcome::TargetGone if attempt == 0 && is_ref_export => {}
            ErlangCastOutcome::MailboxFull => {
                inner.dropped_casts.fetch_add(1, Ordering::Relaxed);
                match entry.opts.cast_overload {
                    CastOverloadPolicy::DropWithDeadLetter => {
                        if let Some(ref hook) = entry.opts.on_cast_dropped {
                            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                hook(&entry.reg_name, cast_req, ErlangCastOutcome::MailboxFull);
                            }));
                        }
                    }
                    CastOverloadPolicy::StopActor => {
                        if let Some(ref hook) = entry.opts.on_cast_dropped {
                            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                hook(&entry.reg_name, cast_req, ErlangCastOutcome::MailboxFull);
                            }));
                        }
                        inner.system.stop_pid(
                            &phys_pid,
                            StopReason::Fault(String::from("erlang_cast_overload")),
                        );
                    }
                }
                return;
            }
            other => {
                if let Some(ref hook) = entry.opts.on_cast_dropped {
                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        hook(&entry.reg_name, cast_req, other);
                    }));
                }
                return;
            }
        }
    }
}

fn handle_inbound_monitor(
    inner: &Arc<BridgeInner>,
    peer_node: &str,
    from: ErlPid,
    to_proc: ProcTarget,
    monitor_ref: ErlRef,
) {
    let entry = match &to_proc {
        ProcTarget::Name(name) => inner
            .exports_by_name
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(name)
            .cloned(),
        ProcTarget::Pid(pid) => inner
            .exports_by_erl_pid
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(pid)
            .cloned(),
    };

    let Some((phys_pid, _erl_pid)) = entry
        .as_ref()
        .and_then(|e| BridgeInner::resolve_export_physical_pid(inner, e))
    else {
        if let Some(node) = inner.node.get() {
            let _ = node.try_send_monitor_exit(
                peer_node,
                to_proc,
                from,
                monitor_ref,
                Term::atom("noproc"),
            );
        }
        return;
    };

    let barrier = inner.barrier_for(&phys_pid);
    let barrier_cb = Arc::clone(&barrier);
    let done = Arc::new(AtomicBool::new(false));
    let done_cb = Arc::clone(&done);
    let weak_inner = Arc::downgrade(inner);
    let peer_owned = peer_node.to_owned();
    let from_cb = from.clone();
    let mref_cb = monitor_ref.clone();
    let proc_cb = to_proc.clone();

    match inner.system.attach_remote_monitor(
        &phys_pid,
        Box::new(move |reason| {
            let (node_opt, removed_mon) = if let Some(strong) = weak_inner.upgrade() {
                let mut g = strong
                    .inbound_monitors
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                done_cb.store(true, Ordering::Release);
                let removed = g.remove(&(peer_owned.clone(), from_cb.clone(), mref_cb.clone()));
                (strong.node.get().cloned(), removed)
            } else {
                (None, None)
            };
            drop(removed_mon);
            let exit_msg = DistMessage::MonitorPExit {
                from_proc: proc_cb,
                to_pid: from_cb,
                monitor_ref: mref_cb,
                reason: stop_reason_to_erlang_term(&reason),
            };
            barrier_cb.emit_exit_after_replies(node_opt.as_ref(), peer_owned, exit_msg);
        }),
    ) {
        Ok(handle) => {
            let replaced_or_unused = {
                let mut g = inner
                    .inbound_monitors
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if done.load(Ordering::Acquire) || inner.shutting_down.load(Ordering::Acquire) {
                    Some(handle)
                } else {
                    g.insert((peer_node.to_owned(), from, monitor_ref), handle)
                }
            };
            drop(replaced_or_unused);
        }
        Err(reason) => {
            let exit_msg = DistMessage::MonitorPExit {
                from_proc: to_proc,
                to_pid: from,
                monitor_ref,
                reason: stop_reason_to_erlang_term(&reason),
            };
            barrier.emit_exit_after_replies(inner.node.get(), peer_node.to_owned(), exit_msg);
        }
    }
}

fn handle_inbound_link(inner: &Arc<BridgeInner>, peer_node: &str, from: ErlPid, to: ErlPid) {
    let entry = inner
        .exports_by_erl_pid
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&to)
        .cloned();

    let Some((phys_pid, erl_pid)) = entry
        .as_ref()
        .and_then(|e| BridgeInner::resolve_export_physical_pid(inner, e))
    else {
        if let Some(node) = inner.node.get() {
            let _ = node.try_send_exit(peer_node, to, from, Term::atom("noproc"));
        }
        return;
    };

    let remote_taozi_pid = erl_pid_to_taozi_pid(&from);
    let barrier = inner.barrier_for(&phys_pid);
    let barrier_cb = Arc::clone(&barrier);
    let done = Arc::new(AtomicBool::new(false));
    let done_cb = Arc::clone(&done);
    let weak_inner = Arc::downgrade(inner);
    let peer_owned = peer_node.to_owned();
    let from_cb = from.clone();
    let to_cb = erl_pid.clone();

    match inner.system.attach_remote_link(
        &phys_pid,
        remote_taozi_pid.clone(),
        Box::new(move |reason| {
            let (node_opt, removed_link) = if let Some(strong) = weak_inner.upgrade() {
                let mut g = strong
                    .inbound_links
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                done_cb.store(true, Ordering::Release);
                let removed = g.remove(&(peer_owned.clone(), from_cb.clone(), to_cb.clone()));
                (strong.node.get().cloned(), removed)
            } else {
                (None, None)
            };
            drop(removed_link);
            let exit_msg = DistMessage::Exit {
                from: to_cb,
                to: from_cb,
                reason: stop_reason_to_erlang_term(&reason),
            };
            barrier_cb.emit_exit_after_replies(node_opt.as_ref(), peer_owned, exit_msg);
        }),
    ) {
        Ok(handle) => {
            let replaced_or_unused = {
                let mut g = inner
                    .inbound_links
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let new_entry = InboundLinkEntry {
                    local_pid: phys_pid,
                    remote_taozi_pid,
                    handle,
                };
                if done.load(Ordering::Acquire) || inner.shutting_down.load(Ordering::Acquire) {
                    Some(new_entry)
                } else {
                    g.insert((peer_node.to_owned(), from, erl_pid), new_entry)
                }
            };
            drop(replaced_or_unused);
        }
        Err(RemoteLinkError::AlreadyLinked) => {}
        Err(RemoteLinkError::Terminated(reason)) => {
            let exit_msg = DistMessage::Exit {
                from: erl_pid,
                to: from,
                reason: stop_reason_to_erlang_term(&reason),
            };
            barrier.emit_exit_after_replies(inner.node.get(), peer_node.to_owned(), exit_msg);
        }
        Err(RemoteLinkError::NotFound | RemoteLinkError::Capacity(_)) => {
            if let Some(node) = inner.node.get() {
                let _ = node.try_send_exit(peer_node, erl_pid, from, Term::atom("noproc"));
            }
        }
    }
}

/// Converts an Erlang [`ErlPid`] into a synthetic remote `taozi::Pid` whose
/// `node` is prefixed `"erl:"` (guaranteed valid `NodeName` & distinct from local node).
///
/// Maps all `(serial, id)` pairs bijectively with `Pid.id >= 1` (`<0.0.0>` sets
/// `boot_id[4] = 1, id = 1` so it never collides with `<0.1.0>`).
fn erl_pid_to_taozi_pid(ep: &ErlPid) -> Pid {
    let mut sanitized = String::with_capacity(4 + ep.node.len());
    sanitized.push_str("erl:");
    for c in ep.node.chars() {
        if c.is_ascii_control() || c.is_whitespace() || matches!(c, '/' | '\\' | '?' | '#' | '%') {
            sanitized.push('_');
        } else {
            sanitized.push(c);
        }
    }
    let node = NodeName::try_new(&sanitized)
        .unwrap_or_else(|_| NodeName::try_new("erl:remote").expect("static valid node name"));
    let mut boot_id = [0u8; 16];
    boot_id[..4].copy_from_slice(&ep.creation.to_be_bytes());
    let raw = (u64::from(ep.serial) << 32) | u64::from(ep.id);
    let id = if raw == 0 {
        boot_id[4] = 1;
        1
    } else {
        raw
    };
    Pid::new(node, boot_id, id, None)
}

/// Maps a `taozi::StopReason` to an idiomatic Erlang/OTP exit reason [`Term`].
pub fn stop_reason_to_erlang_term(reason: &StopReason) -> Term {
    match reason {
        StopReason::Normal => Term::atom("normal"),
        StopReason::Shutdown => Term::atom("shutdown"),
        StopReason::Fault(msg) => Term::Tuple(vec![
            Term::atom("fault"),
            Term::Binary(msg.as_bytes().to_vec()),
        ]),
        StopReason::Panicked(msg) => Term::Tuple(vec![
            Term::atom("panic"),
            Term::Binary(msg.as_bytes().to_vec()),
        ]),
        StopReason::MaxRestartsExceeded => Term::atom("max_restarts_exceeded"),
        StopReason::Unresponsive => Term::atom("unresponsive"),
        StopReason::NodeUnreachable => Term::atom("noconnection"),
    }
}

/// Maps an Erlang/OTP exit reason [`Term`] to a `taozi::StopReason`.
pub fn erlang_reason_to_stop_reason(reason: &Term) -> StopReason {
    match reason {
        Term::Atom(s) if s == "normal" => StopReason::Normal,
        Term::Atom(s) if s == "shutdown" => StopReason::Shutdown,
        Term::Atom(s) if s == "noconnection" => StopReason::NodeUnreachable,
        Term::Atom(s) => StopReason::Fault(s.clone()),
        other => StopReason::Fault(format!("{other:?}")),
    }
}

// ============================================================================
// Public `ErlangBridge` Handle
// ============================================================================

struct BridgeDropGuard(Arc<BridgeInner>);

impl Drop for BridgeDropGuard {
    fn drop(&mut self) {
        self.0.shutdown();
    }
}

/// Zero-boilerplate bidirectional `gen_server` bridge connecting a [`taozi::ActorSystem`]
/// to an Erlang/OTP BEAM cluster via [`ErlangNode`].
///
/// Supports multiple completely isolated `ErlangBridge` instances in the same process
/// (zero global singletons!).
#[derive(Clone)]
pub struct ErlangBridge {
    inner: Arc<BridgeInner>,
    _drop_guard: Arc<BridgeDropGuard>,
}

impl ErlangBridge {
    /// Starts an [`ErlangBridge`] binding `system` onto a live [`ErlangNode`].
    ///
    /// # Errors
    ///
    /// Returns [`ErlangBridgeError`] if Distribution v6 startup, TLS, or EPMD registration fails.
    pub async fn start(
        system: ActorSystem,
        dist_config: DistConfig,
    ) -> Result<Self, ErlangBridgeError> {
        let inner = Arc::new(BridgeInner {
            system,
            node: OnceLock::new(),
            exports_by_name: Mutex::new(HashMap::new()),
            exports_by_erl_pid: Mutex::new(HashMap::new()),
            ref_erl_pid_for_local: Mutex::new(HashMap::new()),
            barriers: Mutex::new(HashMap::new()),
            inbound_monitors: Mutex::new(HashMap::new()),
            inbound_links: Mutex::new(HashMap::new()),
            inflight_handles: Mutex::new(HashMap::new()),
            next_call_id: AtomicU64::new(1),
            dropped_casts: AtomicU64::new(0),
            shutting_down: AtomicBool::new(false),
        });

        let handler = Arc::new(BridgeDistHandler {
            inner: Arc::downgrade(&inner),
        });
        let inner_ready = Arc::clone(&inner);
        let node = ErlangNode::start_with_ready_hook(dist_config, handler, move |node| {
            let _ = inner_ready.node.set(node.clone());
        })
        .await?;
        let _ = inner.node.set(node);

        let drop_guard = Arc::new(BridgeDropGuard(Arc::clone(&inner)));
        Ok(Self {
            inner,
            _drop_guard: drop_guard,
        })
    }

    /// Underlying [`ErlangNode`] handle.
    ///
    /// # Panics
    ///
    /// Never panics on a constructed `ErlangBridge` (initialized during `start`).
    pub fn node(&self) -> &ErlangNode {
        self.inner
            .node
            .get()
            .expect("ErlangBridge node initialized during start")
    }

    /// Bound [`ActorSystem`] handle.
    #[inline]
    pub fn system(&self) -> &ActorSystem {
        &self.inner.system
    }

    /// Local Erlang node name (`"name@host"`).
    #[inline]
    pub fn node_name(&self) -> &str {
        self.node().node_name()
    }

    /// Local listening socket address.
    #[inline]
    pub fn local_addr(&self) -> SocketAddr {
        self.node().local_addr()
    }

    /// Number of inbound `$gen_cast` / bare `!` messages dropped due to `MailboxFull`.
    #[inline]
    pub fn dropped_casts(&self) -> u64 {
        self.inner.dropped_casts.load(Ordering::Relaxed)
    }

    /// Exports a single physical actor incarnation (`ActorPid<A>`, Tier A OR Tier B `!Send`)
    /// under Erlang registered name `reg_name` using its auto-derived `#[messages(..., erlang(export))]` schema.
    ///
    /// When this physical incarnation terminates, `reg_name` and its exported `ErlPid` are
    /// automatically unregistered and all BEAM monitors/links receive `MONITOR_P_EXIT`/`EXIT`
    /// strictly AFTER any in-flight call replies (`Reply-before-DOWN`).
    ///
    /// # Errors
    ///
    /// Returns [`ErlangBridgeError`] if `reg_name` is invalid, already exported, or the actor is dead.
    pub fn export_pid<A: ErlangActor>(
        &self,
        reg_name: impl Into<String>,
        pid: &ActorPid<A>,
        opts: ExportOptions,
    ) -> Result<ExportedPid, ErlangBridgeError> {
        self.export_pid_with_schema(reg_name, pid, A::erlang_schema(), opts)
    }

    /// Exports a single physical actor incarnation using an explicit [`ErlangSchema<A>`].
    ///
    /// # Errors
    ///
    /// Returns [`ErlangBridgeError`] if `reg_name` is invalid, already exported, or the actor is dead.
    pub fn export_pid_with_schema<A, S>(
        &self,
        reg_name: impl Into<String>,
        pid: &ActorPid<A>,
        schema: S,
        opts: ExportOptions,
    ) -> Result<ExportedPid, ErlangBridgeError>
    where
        A: Actor,
        S: ErlangSchema<A>,
    {
        if self.inner.shutting_down.load(Ordering::Acquire) {
            return Err(ErlangBridgeError::ShuttingDown);
        }
        let reg_name = reg_name.into();
        if reg_name.is_empty() || erlang_dist::term::validate_atom(&reg_name).is_err() {
            return Err(ErlangBridgeError::InvalidRegName(reg_name));
        }
        let local_pid = pid.pid().clone();
        if !self.inner.system.is_pid_alive(&local_pid) {
            return Err(ErlangBridgeError::TargetDead);
        }

        let erl_pid = self.node().alloc_pid();
        let lifecycle_slot = Arc::new(Mutex::new(None));
        let erased: Arc<dyn ErasedErlangSchema> = Arc::new(TypedSchemaAdapter::new(schema));

        let entry = ExportEntry {
            reg_name: reg_name.clone(),
            target: ExportTarget::Pid {
                local_pid: local_pid.clone(),
                erl_pid: erl_pid.clone(),
                _lifecycle_monitor: Arc::clone(&lifecycle_slot),
            },
            schema: erased,
            opts,
        };

        {
            let mut by_name = self
                .inner
                .exports_by_name
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if by_name.contains_key(&reg_name) {
                return Err(ErlangBridgeError::AlreadyExported(reg_name));
            }
            by_name.insert(reg_name.clone(), entry.clone());
        }
        let prev_by_pid = {
            let mut by_pid = self
                .inner
                .exports_by_erl_pid
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            by_pid.insert(erl_pid.clone(), entry)
        };
        drop(prev_by_pid);

        // Attach lifecycle monitor to automatically unregister when this physical incarnation stops!
        let done = Arc::new(AtomicBool::new(false));
        let done_cb = Arc::clone(&done);
        let weak_inner = Arc::downgrade(&self.inner);
        let reg_clean = reg_name.clone();
        let erl_clean = erl_pid.clone();
        let local_clean = local_pid.clone();
        if let Ok(mon) = self.inner.system.attach_remote_monitor(
            &local_pid,
            Box::new(move |_reason| {
                done_cb.store(true, Ordering::Release);
                if let Some(strong) = weak_inner.upgrade() {
                    strong.remove_pid_export_if_matching(&reg_clean, &local_clean, &erl_clean);
                }
            }),
        ) {
            let unused_mon = {
                let mut slot = lifecycle_slot
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if done.load(Ordering::Acquire) || self.inner.shutting_down.load(Ordering::Acquire) {
                    Some(mon)
                } else {
                    slot.replace(mon)
                }
            };
            drop(unused_mon);
        } else {
            // Race: actor stopped immediately during export -> rollback ONLY our own entry outside locks.
            self.inner
                .remove_pid_export_if_matching(&reg_name, &local_pid, &erl_pid);
            return Err(ErlangBridgeError::TargetDead);
        }

        Ok(ExportedPid {
            reg_name,
            erl_pid,
            local_pid,
        })
    }

    /// Exports a stable logical [`ActorRef<A>`] (Tier A OR Tier B `!Send`) under
    /// Erlang registered name `reg_name` using its auto-derived `#[messages(..., erlang(export))]` schema.
    ///
    /// - `REG_SEND` (`gen_server:call({reg_name, Node}, ...)` / `cast`) automatically
    ///   routes to the newest supervised incarnation across restarts!
    /// - `MONITOR_P` / `LINK` bind strictly to the CURRENT physical `Pid` incarnation!
    ///
    /// # Errors
    ///
    /// Returns [`ErlangBridgeError`] if `reg_name` is invalid or already exported.
    pub fn export_ref<A: ErlangActor>(
        &self,
        reg_name: impl Into<String>,
        actor_ref: &ActorRef<A>,
        opts: ExportOptions,
    ) -> Result<ExportedRef, ErlangBridgeError> {
        self.export_ref_with_schema(reg_name, actor_ref, A::erlang_schema(), opts)
    }

    /// Exports a stable logical [`ActorRef<A>`] using an explicit [`ErlangSchema<A>`].
    ///
    /// # Errors
    ///
    /// Returns [`ErlangBridgeError`] if `reg_name` is invalid or already exported.
    pub fn export_ref_with_schema<A, S>(
        &self,
        reg_name: impl Into<String>,
        actor_ref: &ActorRef<A>,
        schema: S,
        opts: ExportOptions,
    ) -> Result<ExportedRef, ErlangBridgeError>
    where
        A: Actor,
        S: ErlangSchema<A>,
    {
        if self.inner.shutting_down.load(Ordering::Acquire) {
            return Err(ErlangBridgeError::ShuttingDown);
        }
        let reg_name = reg_name.into();
        if reg_name.is_empty() || erlang_dist::term::validate_atom(&reg_name).is_err() {
            return Err(ErlangBridgeError::InvalidRegName(reg_name));
        }
        let logical_ref = actor_ref.addr().clone();
        let erased: Arc<dyn ErasedErlangSchema> = Arc::new(TypedSchemaAdapter::new(schema));
        let entry = ExportEntry {
            reg_name: reg_name.clone(),
            target: ExportTarget::Ref {
                logical_ref: logical_ref.clone(),
            },
            schema: erased,
            opts,
        };

        let inserted = {
            let mut by_name = self
                .inner
                .exports_by_name
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if self.inner.shutting_down.load(Ordering::Acquire) {
                Err(ErlangBridgeError::ShuttingDown)
            } else if by_name.contains_key(&reg_name) {
                Err(ErlangBridgeError::AlreadyExported(reg_name.clone()))
            } else {
                by_name.insert(reg_name.clone(), entry);
                Ok(())
            }
        };
        inserted?;

        Ok(ExportedRef {
            reg_name,
            logical_ref,
        })
    }

    /// Unregisters a previously exported name (and ALL `ErlPid` incarnations minted for it) from this bridge.
    pub fn unexport(&self, reg_name: &str) -> bool {
        let removed_name = self
            .inner
            .exports_by_name
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(reg_name);
        let removed_pids: Vec<ExportEntry> = {
            let mut by_pid = self
                .inner
                .exports_by_erl_pid
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let keys: Vec<ErlPid> = by_pid
                .iter()
                .filter(|(_, e)| e.reg_name == reg_name)
                .map(|(k, _)| k.clone())
                .collect();
            keys.into_iter().filter_map(|k| by_pid.remove(&k)).collect()
        };
        {
            let mut ref_map = self
                .inner
                .ref_erl_pid_for_local
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            ref_map.retain(|(name, _), _| name != reg_name);
        }
        let found = removed_name.is_some();
        drop(removed_pids);
        drop(removed_name);
        found
    }

    /// Connects to a remote BEAM node.
    ///
    /// # Errors
    ///
    /// Returns [`ErlangBridgeError::Dist`] on resolution, transport, or handshake error.
    pub async fn connect(&self, peer_node: &str) -> Result<PeerHandshakeInfo, ErlangBridgeError> {
        Ok(self.node().connect(peer_node).await?)
    }

    /// Pings a remote BEAM node (`net_adm:ping/1` equivalent).
    ///
    /// # Errors
    ///
    /// Returns [`ErlangBridgeError::Dist`] on failure or timeout.
    pub async fn ping(&self, peer_node: &str, timeout: Duration) -> Result<bool, ErlangBridgeError> {
        Ok(self.node().ping(peer_node, timeout).await?)
    }

    /// Executes an outbound OTP `gen_server:call` targeting a BEAM process.
    ///
    /// # Errors
    ///
    /// Returns [`ErlangBridgeError::Dist`] if the call fails, target exits, or timeout expires.
    pub async fn gen_call(
        &self,
        peer_node: &str,
        target: GenTarget,
        request: Term,
        timeout: Duration,
    ) -> Result<Term, ErlangBridgeError> {
        Ok(self.node().gen_call(peer_node, target, request, timeout).await?)
    }

    /// Executes an outbound OTP `gen_server:cast` targeting a BEAM process.
    ///
    /// # Errors
    ///
    /// Returns [`ErlangBridgeError::Dist`] if connecting or sending fails.
    pub async fn gen_cast(
        &self,
        peer_node: &str,
        target: GenTarget,
        request: Term,
    ) -> Result<(), ErlangBridgeError> {
        Ok(self.node().gen_cast(peer_node, target, request).await?)
    }

    /// Gracefully shuts down the bridge and its underlying [`ErlangNode`].
    pub async fn shutdown(&self) {
        self.inner.shutdown();
        self.node().shutdown().await;
    }
}
