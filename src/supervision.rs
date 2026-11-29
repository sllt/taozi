#![forbid(unsafe_code)]

//! Cross-mode supervision trees (`L2.2`) and observation primitives (`L2.3`):
//!
//! - [`Strategy`], [`RestartPolicy`], [`MailboxRestartPolicy`]
//! - `ObserveState`: pre-reserved inbound monitors, bounded outbound monitors
//!   with deterministic synchronous `demonitor` flush, bounded bidirectional links
//!   (enforcing quota on both endpoints and race-free `unlink` suppression), and
//!   `trap_exit` (`Signal::Down` / `Signal::Exit`), with strictly lock-outside
//!   notification and drop.
//! - `SupervisorCore`: unified parent supervision state shared across Tier A
//!   (`Shared`) and Tier B (`Pinned`) parents & children, exact sliding-window
//!   restart budgets (`VecDeque<Instant>`), `OneForOne` / `OneForAll` / `RestForOne`,
//!   `Temporary` immediate removal, `PreserveRef` lossless mailbox handoff,
//!   strict reverse-order async child shutdown, and `Unresponsive` path freezing.

use std::any::Any;
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use tokio::sync::Notify;

use crate::addr::Pid;
use crate::error::{CapacityError, SpawnError, StopReason};
use crate::mailbox::MailboxItem;
use crate::registry::ErasedProcess;
use crate::remote::RemoteObserver;
use crate::system::{SpawnOptions, SystemInner, WeakSystemInner};
use crate::traits::{Actor, Down, MonitorRef, Signal};

/// Default maximum restarts allowed inside [`DEFAULT_RESTART_WINDOW`].
pub const DEFAULT_MAX_RESTARTS: usize = 5;

/// Default sliding time window for supervisor restart budgets.
pub const DEFAULT_RESTART_WINDOW: Duration = Duration::from_secs(10);

/// Default per-child graceful shutdown timeout before freezing as `Unresponsive`.
pub const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// Default bounded outbound monitor quota per actor.
pub const DEFAULT_MAX_MONITORS: usize = 1024;

/// Default bounded bidirectional link quota per actor.
pub const DEFAULT_MAX_LINKS: usize = 1024;

/// Supervisor failure-recovery strategy for child actors.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Strategy {
    /// Restart only the child that terminated.
    #[default]
    OneForOne,
    /// Stop all sibling children in reverse creation order, then restart all in forward order.
    OneForAll,
    /// Stop all children started after the failed child in reverse order, then restart from it onward.
    RestForOne,
}

/// Per-child restart policy governing when a supervisor restarts an exited child.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RestartPolicy {
    /// Always restart unless stopped by parent/system shutdown.
    #[default]
    Permanent,
    /// Restart only on abnormal exit (`Fault`, `Panicked`, `MaxRestartsExceeded`, `Unresponsive`).
    Transient,
    /// Never restart; immediately removed from the supervisor's child list on exit.
    Temporary,
}

/// Policy for handling unexecuted mailbox items when a supervised child restarts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum MailboxRestartPolicy {
    /// Drain and fail/notify undelivered messages on exit (default).
    #[default]
    DropMailbox,
    /// Seal dying bridge as `ClosedForRefSwap`, atomically swap `Ref` routing to the
    /// replacement incarnation, and transfer queued `via_ref == true` items in FIFO order.
    PreserveRef,
}

/// Outcome of removing a peer from `ObserveState::links`.
pub(crate) enum RemovedLink {
    NotPresent,
    Remote,
    Local(Weak<dyn ErasedProcess>),
}

impl RemovedLink {
    #[inline]
    pub(crate) const fn is_present(&self) -> bool {
        !matches!(self, Self::NotPresent)
    }
}

/// Error returned when establishing an inbound bidirectional link on a peer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum AddLinkError {
    /// Peer has already terminated with `StopReason`.
    Terminated(StopReason),
    /// Peer reached its bounded `max_links` quota.
    Capacity(CapacityError),
    /// An inbound remote link with this peer is already active.
    AlreadyLinked,
}

/// Type-erased `VecDeque<MailboxItem<C>>` carrying `via_ref == true` messages
/// across a `PreserveRef` supervised restart.
pub(crate) type PreservedMailbox = Box<dyn Any + Send + 'static>;

/// Self-contained preserved mailbox wrapper that always knows how to discard its
/// typed items (failing `call` replies with `CallFailure::ProcessCrashed` and
/// invoking `on_undelivered(None)` inside `catch_unwind`), even if the child's
/// `ChildEntry` has already been removed from the supervisor.
pub(crate) struct PreservedBox {
    payload: PreservedMailbox,
    discard_fn: fn(PreservedMailbox, &StopReason),
}

impl PreservedBox {
    pub(crate) fn new<C: Actor>(items: VecDeque<MailboxItem<C>>) -> Self {
        Self {
            payload: Box::new(items),
            discard_fn: crate::process::discard_preserved_items::<C>,
        }
    }

    /// Downcasts into the concrete typed `VecDeque<MailboxItem<C>>`; on mismatch,
    /// safely discards with `discard_fn` instead of dropping raw.
    pub(crate) fn into_typed<C: Actor>(self) -> Option<VecDeque<MailboxItem<C>>> {
        let discard_fn = self.discard_fn;
        match self.payload.downcast::<VecDeque<MailboxItem<C>>>() {
            Ok(boxed) => Some(*boxed),
            Err(other) => {
                discard_fn(other, &StopReason::Shutdown);
                None
            }
        }
    }

    /// Safely discards all contained messages outside every lock.
    pub(crate) fn discard(self, reason: &StopReason) {
        (self.discard_fn)(self.payload, reason);
    }
}

/// Lightweight completion barrier signaled when a child incarnation finishes termination.
pub(crate) struct ChildTermSignal {
    done: AtomicBool,
    notify: Notify,
}

impl ChildTermSignal {
    pub(crate) fn new() -> Self {
        Self {
            done: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    #[inline]
    pub(crate) fn is_done(&self) -> bool {
        self.done.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn mark_done(&self) {
        self.done.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    pub(crate) async fn wait_done(&self) {
        if self.done.load(Ordering::Acquire) {
            return;
        }
        let notified = self.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.done.load(Ordering::Acquire) {
            return;
        }
        notified.await;
    }
}

/// Link held by a child incarnation pointing back to its supervising parent.
#[derive(Clone)]
pub(crate) struct ParentChildLink {
    pub(crate) parent: Weak<dyn ErasedProcess>,
    pub(crate) child_key: u64,
    pub(crate) term_signal: Arc<ChildTermSignal>,
    pub(crate) preserve_ref: bool,
}

/// Event sent by a terminating child incarnation to its supervising parent.
pub(crate) struct ChildExitEvent {
    pub(crate) child_key: u64,
    pub(crate) pid: Pid,
    pub(crate) path: Option<Arc<str>>,
    pub(crate) reason: StopReason,
    pub(crate) preserved: Option<PreservedBox>,
    /// True if the child kept its old `PidRegistry` / `refs` entry sealed in
    /// `ClosedForRefSwap` waiting for the supervisor to either swap or release it.
    pub(crate) held_ref_swap: bool,
}

/// Result of spawning a replacement child incarnation inside [`ChildRestarter`].
pub(crate) struct RestartedIncarnation {
    pub(crate) pid: Pid,
    pub(crate) stop_handle: Arc<dyn ErasedProcess>,
    pub(crate) term_signal: Arc<ChildTermSignal>,
}

/// Parameters bundled for [`ChildRestarter::restart`].
pub(crate) struct RestartRequest {
    pub(crate) sys: Arc<SystemInner>,
    pub(crate) parent_link: ParentChildLink,
    pub(crate) parent_pid: Pid,
    pub(crate) full_path: Option<Arc<str>>,
    pub(crate) old_id_for_swap: Option<u64>,
    pub(crate) preserved: Option<PreservedBox>,
    pub(crate) restart_count: u64,
    pub(crate) opts: SpawnOptions,
}

/// Object-safe child factory/restarter stored inside a supervisor's child table.
///
/// - For Tier A (`Shared`) children: holds `Mutex<F>` (`F: Factory<C>: Send`).
/// - For Tier B (`Pinned`) children: holds ONLY `(shard, factory_key, factory_gen,
///   shard_handle)` while the factory itself lives in the target core's `FACTORY_SLAB`!
pub(crate) trait ChildRestarter: Send + Sync + 'static {
    fn restart(
        self: Arc<Self>,
        req: RestartRequest,
    ) -> Pin<Box<dyn Future<Output = Result<RestartedIncarnation, SpawnError>> + Send>>;

    /// Releases any target-core `FACTORY_SLAB` slot when the child is permanently removed.
    fn cleanup_factory(&self);
}

// ============================================================================
// Observation state (`L2.3`: Monitor / Demonitor(flush) / Link / Unlink / TrapExit)
// ============================================================================

enum LinkEntry {
    Local(Weak<dyn ErasedProcess>),
    RemoteOutbound,
    RemoteInbound {
        token: u64,
        proxy: Weak<dyn ErasedProcess>,
    },
}

struct ObserveInner {
    terminated: Option<StopReason>,
    inbound_monitors: Vec<(MonitorRef, Weak<dyn ErasedProcess>)>,
    outbound_monitors: HashMap<MonitorRef, (Pid, Option<Weak<dyn ErasedProcess>>)>,
    links: HashMap<Pid, LinkEntry>,
}

/// Per-actor observation table embedded in both `SharedProcess<A>` and
/// `PinnedInboxBridge<A>`. Strictly enforces drop-outside-lock and zero `Arc` cycles.
pub(crate) struct ObserveState {
    trap_exit: AtomicBool,
    max_monitors: usize,
    max_links: usize,
    inner: Mutex<ObserveInner>,
}

impl ObserveState {
    pub(crate) fn new(max_monitors: usize, max_links: usize) -> Self {
        Self {
            trap_exit: AtomicBool::new(false),
            max_monitors: max_monitors.max(1),
            max_links: max_links.max(1),
            inner: Mutex::new(ObserveInner {
                terminated: None,
                inbound_monitors: Vec::new(),
                outbound_monitors: HashMap::new(),
                links: HashMap::new(),
            }),
        }
    }

    #[inline]
    pub(crate) fn set_trap_exit(&self, enabled: bool) {
        self.trap_exit.store(enabled, Ordering::Release);
    }

    #[inline]
    pub(crate) fn is_trapping_exit(&self) -> bool {
        self.trap_exit.load(Ordering::Acquire)
    }

    /// Registers a watcher monitoring THIS actor.
    ///
    /// Returns `Some(reason)` if this actor has already terminated (caller
    /// should immediately deliver `Signal::Down` outside locks).
    pub(crate) fn add_inbound_monitor(
        &self,
        mref: MonitorRef,
        watcher: Weak<dyn ErasedProcess>,
    ) -> Option<StopReason> {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(ref reason) = guard.terminated {
            return Some(reason.clone());
        }
        guard.inbound_monitors.push((mref, watcher));
        None
    }

    pub(crate) fn remove_inbound_monitor(&self, mref: MonitorRef) {
        let removed: Vec<(MonitorRef, Weak<dyn ErasedProcess>)> = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut out = Vec::new();
            let mut i = 0;
            while i < guard.inbound_monitors.len() {
                if guard.inbound_monitors[i].0 == mref {
                    out.push(guard.inbound_monitors.swap_remove(i));
                } else {
                    i += 1;
                }
            }
            out
        };
        drop(removed);
    }

    pub(crate) fn reserve_outbound_monitor(
        &self,
        mref: MonitorRef,
        target_pid: Pid,
        target: Option<Weak<dyn ErasedProcess>>,
    ) -> Result<(), CapacityError> {
        let displaced = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.outbound_monitors.len() >= self.max_monitors {
                return Err(CapacityError {
                    kind: "monitors",
                    limit: self.max_monitors,
                });
            }
            guard.outbound_monitors.insert(mref, (target_pid, target))
        };
        drop(displaced);
        Ok(())
    }

    /// Removes an outbound monitor (used by `demonitor` and one-shot `Down` consumption).
    pub(crate) fn take_outbound_monitor(
        &self,
        mref: MonitorRef,
    ) -> Option<(Pid, Option<Weak<dyn ErasedProcess>>)> {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.outbound_monitors.remove(&mref)
    }

    /// Returns `true` if `mref` was active (consuming it once); `false` if already
    /// demonitored (ensuring 100% deterministic `demonitor` flush even under concurrent exit!).
    pub(crate) fn consume_outbound_monitor(&self, mref: MonitorRef) -> bool {
        let taken = self.take_outbound_monitor(mref);
        let was_active = taken.is_some();
        drop(taken);
        was_active
    }

    /// Returns `Ok(true)` if a new outbound link was inserted, or `Ok(false)` if
    /// `peer_pid` was already linked (making repeated `ctx.link` idempotent).
    pub(crate) fn add_outbound_link(
        &self,
        peer_pid: Pid,
        peer: Option<Weak<dyn ErasedProcess>>,
    ) -> Result<bool, CapacityError> {
        let displaced = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.links.contains_key(&peer_pid) {
                return Ok(false);
            }
            if guard.links.len() >= self.max_links {
                return Err(CapacityError {
                    kind: "links",
                    limit: self.max_links,
                });
            }
            let entry = match peer {
                Some(w) => LinkEntry::Local(w),
                None => LinkEntry::RemoteOutbound,
            };
            guard.links.insert(peer_pid, entry)
        };
        drop(displaced);
        Ok(true)
    }

    pub(crate) fn add_inbound_link(
        &self,
        peer_pid: Pid,
        peer: Weak<dyn ErasedProcess>,
    ) -> Result<(), AddLinkError> {
        let displaced = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(ref reason) = guard.terminated {
                return Err(AddLinkError::Terminated(reason.clone()));
            }
            if guard.links.contains_key(&peer_pid) {
                return Ok(());
            }
            if guard.links.len() >= self.max_links {
                return Err(AddLinkError::Capacity(CapacityError {
                    kind: "links",
                    limit: self.max_links,
                }));
            }
            guard.links.insert(peer_pid, LinkEntry::Local(peer))
        };
        drop(displaced);
        Ok(())
    }

    /// Installs an inbound remote link tagged with locally unique `token`.
    ///
    /// - If `peer_pid` is already present as `LinkEntry::RemoteOutbound` (from a
    ///   simultaneous local `ctx.link`), upgrades it in-place to `RemoteInbound`
    ///   without consuming additional quota!
    /// - If `peer_pid` is already `RemoteInbound` (duplicate `LinkReq`), returns
    ///   `Err(AddLinkError::AlreadyLinked)` so the existing handle is never displaced.
    pub(crate) fn add_remote_inbound_link(
        &self,
        peer_pid: Pid,
        token: u64,
        proxy: Weak<dyn ErasedProcess>,
    ) -> Result<(), AddLinkError> {
        let displaced = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(ref reason) = guard.terminated {
                return Err(AddLinkError::Terminated(reason.clone()));
            }
            match guard.links.get(&peer_pid) {
                Some(LinkEntry::RemoteInbound { .. } | LinkEntry::Local(_)) => {
                    return Err(AddLinkError::AlreadyLinked);
                }
                Some(LinkEntry::RemoteOutbound) => {
                    guard
                        .links
                        .insert(peer_pid, LinkEntry::RemoteInbound { token, proxy })
                }
                None => {
                    if guard.links.len() >= self.max_links {
                        return Err(AddLinkError::Capacity(CapacityError {
                            kind: "links",
                            limit: self.max_links,
                        }));
                    }
                    guard
                        .links
                        .insert(peer_pid, LinkEntry::RemoteInbound { token, proxy })
                }
            }
        };
        drop(displaced);
        Ok(())
    }

    pub(crate) fn remove_link(&self, peer_pid: &Pid) -> RemovedLink {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match guard.links.remove(peer_pid) {
            None => RemovedLink::NotPresent,
            Some(LinkEntry::RemoteOutbound) => RemovedLink::Remote,
            Some(LinkEntry::Local(w) | LinkEntry::RemoteInbound { proxy: w, .. }) => {
                RemovedLink::Local(w)
            }
        }
    }

    /// Removes `peer_pid` ONLY if the stored entry is `RemoteInbound` with exact `token`.
    pub(crate) fn remove_link_by_token(&self, peer_pid: &Pid, token: u64) -> bool {
        let removed = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let matches = matches!(
                guard.links.get(peer_pid),
                Some(LinkEntry::RemoteInbound { token: t, .. }) if *t == token
            );
            if matches {
                guard.links.remove(peer_pid)
            } else {
                None
            }
        };
        let was_present = removed.is_some();
        drop(removed);
        was_present
    }

    /// Marks this incarnation terminated and delivers all pre-reserved `Down` and
    /// `Exit` notifications strictly **outside** all mutexes (catching panics from
    /// external `RemoteObserver` callbacks so pinned shard threads stay isolated).
    pub(crate) fn fire_on_terminate(
        &self,
        self_pid: &Pid,
        reason: &StopReason,
        remote_observer: Option<&dyn RemoteObserver>,
    ) {
        let (inbound_monitors, outbound_monitors, links) = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.terminated.is_some() {
                return;
            }
            guard.terminated = Some(reason.clone());
            (
                std::mem::take(&mut guard.inbound_monitors),
                std::mem::take(&mut guard.outbound_monitors),
                std::mem::take(&mut guard.links),
            )
        };

        // 1. Notify all watchers monitoring us (`Signal::Down`).
        for (mref, weak_watcher) in inbound_monitors {
            if let Some(watcher) = weak_watcher.upgrade() {
                let _ = catch_unwind(AssertUnwindSafe(|| {
                    watcher.deliver_signal(Signal::Down(Down {
                        monitor_ref: mref,
                        pid: self_pid.clone(),
                        reason: reason.clone(),
                    }));
                }));
            }
        }

        // 2. Propagate `Exit` to still-linked bidirectional peers (only if peer
        //    still holds the reverse link — preventing stale exits after `unlink`!).
        for (peer_pid, entry) in links {
            match entry {
                LinkEntry::Local(weak_peer)
                | LinkEntry::RemoteInbound {
                    proxy: weak_peer, ..
                } => {
                    if let Some(peer) = weak_peer.upgrade()
                        && peer.remove_link(self_pid)
                    {
                        let _ = catch_unwind(AssertUnwindSafe(|| {
                            peer.deliver_link_exit(self_pid.clone(), reason.clone());
                        }));
                    }
                }
                LinkEntry::RemoteOutbound => {
                    if let Some(obs) = remote_observer {
                        let _ = catch_unwind(AssertUnwindSafe(|| {
                            obs.on_local_linked_exit(
                                self_pid.clone(),
                                peer_pid.clone(),
                                reason.clone(),
                            );
                        }));
                    }
                }
            }
        }

        // 3. Clean up our outbound monitor registrations on still-alive targets.
        for (mref, (target_pid, weak_target)) in outbound_monitors {
            if let Some(target) = weak_target.and_then(|w| w.upgrade()) {
                target.remove_monitor(mref);
            } else if target_pid.node != self_pid.node
                && let Some(obs) = remote_observer
            {
                let _ = catch_unwind(AssertUnwindSafe(|| {
                    obs.demonitor(self_pid.clone(), mref, target_pid.clone());
                }));
            }
        }
    }
}

// ============================================================================
// Supervision tree core (`L2.2`)
// ============================================================================

pub(crate) struct ChildEntry {
    pub(crate) child_key: u64,
    pub(crate) current_pid: Pid,
    pub(crate) path: Option<Arc<str>>,
    pub(crate) opts: SpawnOptions,
    pub(crate) stop_handle: Arc<dyn ErasedProcess>,
    pub(crate) term_signal: Arc<ChildTermSignal>,
    pub(crate) restarter: Arc<dyn ChildRestarter>,
    pub(crate) restart_count: u64,
}

struct SupervisorInner {
    strategy: Strategy,
    max_restarts: usize,
    window: Duration,
    next_child_key: u64,
    children: Vec<ChildEntry>,
    pending_spawns: HashSet<u64>,
    restart_timestamps: VecDeque<Instant>,
    shutting_down: bool,
    reconciling: bool,
    pending_exits: VecDeque<ChildExitEvent>,
}

/// Cross-mode supervision core shared between Tier A (`SharedProcess`) and
/// Tier B (`PinnedInboxBridge`) parents.
pub(crate) struct SupervisorCore {
    parent_pid: Pid,
    parent_weak: Weak<dyn ErasedProcess>,
    system: WeakSystemInner,
    inner: Mutex<SupervisorInner>,
}

impl SupervisorCore {
    pub(crate) fn new(
        parent_pid: Pid,
        parent_weak: Weak<dyn ErasedProcess>,
        system: WeakSystemInner,
    ) -> Arc<Self> {
        Arc::new(Self {
            parent_pid,
            parent_weak,
            system,
            inner: Mutex::new(SupervisorInner {
                strategy: Strategy::OneForOne,
                max_restarts: DEFAULT_MAX_RESTARTS,
                window: DEFAULT_RESTART_WINDOW,
                next_child_key: 1,
                children: Vec::new(),
                pending_spawns: HashSet::new(),
                restart_timestamps: VecDeque::new(),
                shutting_down: false,
                reconciling: false,
                pending_exits: VecDeque::new(),
            }),
        })
    }

    pub(crate) fn set_strategy(&self, strategy: Strategy, max_restarts: usize, window: Duration) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.strategy = strategy;
        guard.max_restarts = max_restarts;
        guard.window = window;
    }

    /// Reserves a `child_key` before spawning so any early `ChildExitEvent` is
    /// held in `pending_exits` until [`Self::finish_child_spawn`] inserts the entry.
    /// Returns `None` if this supervisor is already shutting down.
    pub(crate) fn begin_child_spawn(&self) -> Option<u64> {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.shutting_down {
            return None;
        }
        let key = guard.next_child_key;
        guard.next_child_key += 1;
        guard.pending_spawns.insert(key);
        Some(key)
    }

    /// Commits a spawned child entry and launches the reconciler if an early exit
    /// already arrived while the spawn was in flight.
    pub(crate) fn finish_child_spawn(self: &Arc<Self>, entry: ChildEntry) -> bool {
        let (added, should_reconcile) = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.pending_spawns.remove(&entry.child_key);
            if guard.shutting_down {
                (false, false)
            } else {
                guard.children.push(entry);
                let has_ready_exit = guard
                    .pending_exits
                    .iter()
                    .any(|e| !guard.pending_spawns.contains(&e.child_key));
                let start = if has_ready_exit && !guard.reconciling {
                    guard.reconciling = true;
                    true
                } else {
                    false
                };
                (true, start)
            }
        };

        if should_reconcile {
            self.spawn_reconciler_task();
        }
        added
    }

    /// Aborts a reserved child spawn (e.g., `on_start` failed before `finish_child_spawn`),
    /// safely discarding any early exit event for `child_key` strictly outside locks.
    pub(crate) fn cancel_child_spawn(self: &Arc<Self>, child_key: u64) {
        let (aborted, should_reconcile) = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.pending_spawns.remove(&child_key);
            let mut matched = Vec::new();
            let mut i = 0;
            while i < guard.pending_exits.len() {
                if guard.pending_exits[i].child_key == child_key {
                    if let Some(ev) = guard.pending_exits.remove(i) {
                        matched.push(ev);
                    }
                } else {
                    i += 1;
                }
            }
            let has_ready_exit = !guard.shutting_down
                && guard
                    .pending_exits
                    .iter()
                    .any(|e| !guard.pending_spawns.contains(&e.child_key));
            let start = if has_ready_exit && !guard.reconciling {
                guard.reconciling = true;
                true
            } else {
                false
            };
            (matched, start)
        };

        let sys_opt = self.system.upgrade();
        for ev in aborted {
            cleanup_aborted_exit(sys_opt.as_deref(), ev);
        }
        if should_reconcile {
            self.spawn_reconciler_task();
        }
    }

    #[inline]
    pub(crate) fn has_children(&self) -> bool {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        !guard.children.is_empty()
    }

    /// Returns a point-in-time snapshot of direct supervised children physical `Pid`s
    /// in creation order (read-side diagnostics only; zero user drops under lock).
    pub(crate) fn children_pids(&self) -> Vec<Pid> {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .children
            .iter()
            .map(|c| c.current_pid.clone())
            .collect()
    }

    /// Atomically seals this supervisor against any further `spawn_child*` calls
    /// (preventing orphan leaks from `on_stop` / failed `on_start`) and returns
    /// whether any supervised children currently need reverse-order shutdown.
    pub(crate) fn mark_shutting_down(&self) -> bool {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.shutting_down = true;
        !guard.children.is_empty()
    }

    #[inline]
    pub(crate) fn parent_weak(&self) -> Weak<dyn ErasedProcess> {
        Weak::clone(&self.parent_weak)
    }

    fn spawn_reconciler_task(self: &Arc<Self>) {
        if let Some(sys) = self.system.upgrade() {
            let sup = Arc::clone(self);
            sys.executor.rt().spawn(async move {
                reconcile_child_exits(sup).await;
            });
        } else {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.reconciling = false;
        }
    }

    /// Handles a child exit event without blocking the calling thread.
    pub(crate) fn on_child_exited(self: &Arc<Self>, ev: ChildExitEvent) {
        let should_spawn_reconciler = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.shutting_down {
                drop(guard);
                let sys_opt = self.system.upgrade();
                cleanup_aborted_exit(sys_opt.as_deref(), ev);
                return;
            }
            let is_pending_spawn = guard.pending_spawns.contains(&ev.child_key);
            guard.pending_exits.push_back(ev);
            if guard.reconciling || is_pending_spawn {
                false
            } else {
                guard.reconciling = true;
                true
            }
        };

        if should_spawn_reconciler {
            self.spawn_reconciler_task();
        }
    }

    fn record_restart_within_budget(&self) -> bool {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = Instant::now();
        let window = guard.window;
        while let Some(&front) = guard.restart_timestamps.front() {
            if now.saturating_duration_since(front) > window {
                guard.restart_timestamps.pop_front();
            } else {
                break;
            }
        }
        guard.restart_timestamps.push_back(now);
        guard.restart_timestamps.len() <= guard.max_restarts
    }
}

/// Releases any `ClosedForRefSwap` reservation and safely discards preserved
/// messages strictly outside every runtime lock.
fn cleanup_aborted_exit(sys_opt: Option<&SystemInner>, ev: ChildExitEvent) {
    if ev.held_ref_swap
        && let Some(sys) = sys_opt
    {
        sys.finish_ref_swap_abort(ev.path.as_deref(), ev.pid.id);
    }
    if let Some(preserved) = ev.preserved {
        preserved.discard(&ev.reason);
    }
}

fn should_restart_for_policy(policy: RestartPolicy, reason: &StopReason) -> bool {
    match policy {
        RestartPolicy::Permanent => !matches!(reason, StopReason::Shutdown),
        RestartPolicy::Transient => matches!(
            reason,
            StopReason::Fault(_)
                | StopReason::Panicked(_)
                | StopReason::MaxRestartsExceeded
                | StopReason::Unresponsive
        ),
        RestartPolicy::Temporary => false,
    }
}

/// Stops a single child, using the zero-hop inline fast path when the child is
/// an idle Tier A leaf actor, or awaiting asynchronously with `shutdown_timeout`
/// and freezing its logical path as `Unresponsive` on timeout.
async fn stop_child_with_timeout(
    sys: &SystemInner,
    child_pid: &Pid,
    child_path: Option<&str>,
    stop_handle: &Arc<dyn ErasedProcess>,
    term_signal: &ChildTermSignal,
    shutdown_timeout: Duration,
) {
    if term_signal.is_done() {
        return;
    }
    // Fast path for idle Tier A leaf actors: executes `on_stop` & drop strictly
    // in reverse order inline with 0 cross-thread hops (100k wide tree < 0.1s!).
    if stop_handle.try_terminate_idle_leaf_inline(&StopReason::Shutdown) {
        return;
    }
    stop_handle.stop(StopReason::Shutdown);
    if term_signal.is_done() {
        return;
    }
    if tokio::time::timeout(shutdown_timeout, term_signal.wait_done())
        .await
        .is_err()
    {
        sys.mark_unresponsive(child_pid.id, child_path, stop_handle.as_ref());
    }
}

/// Strictly reverse-order asynchronous shutdown of all supervised children.
///
/// Guarantees `child[i]` finishes stopping before `child[i - 1]` begins stopping,
/// without blocking any OS thread.
pub(crate) async fn shutdown_all_children_reverse(sup: Arc<SupervisorCore>) {
    let (children, pending) = {
        let mut guard = sup
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.shutting_down = true;
        (
            std::mem::take(&mut guard.children),
            std::mem::take(&mut guard.pending_exits),
        )
    };

    let sys_opt = sup.system.upgrade();

    // Discard any pending exit preserved mailboxes & ref swaps cleanly outside locks.
    for ev in pending {
        cleanup_aborted_exit(sys_opt.as_deref(), ev);
    }

    let mut inline_since_yield = 0usize;
    for child in children.into_iter().rev() {
        if let Some(ref sys) = sys_opt {
            stop_child_with_timeout(
                sys,
                &child.current_pid,
                child.path.as_deref(),
                &child.stop_handle,
                &child.term_signal,
                child.opts.shutdown_timeout,
            )
            .await;
        } else {
            child.stop_handle.stop(StopReason::Shutdown);
        }
        child.restarter.cleanup_factory();

        inline_since_yield += 1;
        if inline_since_yield >= 64 {
            inline_since_yield = 0;
            tokio::task::yield_now().await;
        }
    }
}

struct SiblingToStop {
    pid: Pid,
    path: Option<Arc<str>>,
    stop_handle: Arc<dyn ErasedProcess>,
    term_signal: Arc<ChildTermSignal>,
    shutdown_timeout: Duration,
}

struct ChildToRestart {
    child_key: u64,
    path: Option<Arc<str>>,
    opts: SpawnOptions,
    restarter: Arc<dyn ChildRestarter>,
    next_restart_count: u64,
}

struct CoalescedSwap {
    old_id: u64,
    path: Option<Arc<str>>,
    reason: StopReason,
    held_ref_swap: bool,
    preserved: Option<PreservedBox>,
}

impl CoalescedSwap {
    fn abort(self, sys: &SystemInner) {
        if self.held_ref_swap {
            sys.finish_ref_swap_abort(self.path.as_deref(), self.old_id);
        }
        if let Some(p) = self.preserved {
            p.discard(&self.reason);
        }
    }
}

/// RAII guard guaranteeing `reconciling` is ALWAYS reset on every return or
/// unwind path of `reconcile_child_exits`, and draining any leftover pending
/// exits if the supervisor is shutting down.
struct ReconcileGuard<'a> {
    sup: &'a SupervisorCore,
}

impl Drop for ReconcileGuard<'_> {
    fn drop(&mut self) {
        let leftover = {
            let mut guard = self
                .sup
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.reconciling = false;
            if guard.shutting_down {
                std::mem::take(&mut guard.pending_exits)
            } else {
                VecDeque::new()
            }
        };
        if !leftover.is_empty() {
            let sys_opt = self.sup.system.upgrade();
            for ev in leftover {
                cleanup_aborted_exit(sys_opt.as_deref(), ev);
            }
        }
    }
}

fn pop_next_ready_exit(guard: &mut SupervisorInner) -> Option<ChildExitEvent> {
    let pos = guard
        .pending_exits
        .iter()
        .position(|e| !guard.pending_spawns.contains(&e.child_key))?;
    guard.pending_exits.remove(pos)
}

#[allow(clippy::too_many_lines)]
async fn reconcile_child_exits(sup: Arc<SupervisorCore>) {
    let _guard = ReconcileGuard { sup: &sup };

    loop {
        let ev = {
            let mut guard = sup
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.shutting_down {
                return;
            }
            let Some(next) = pop_next_ready_exit(&mut guard) else {
                return;
            };
            next
        };

        let Some(sys) = sup.system.upgrade() else {
            cleanup_aborted_exit(None, ev);
            return;
        };
        if sys.is_shutting_down() {
            cleanup_aborted_exit(Some(&sys), ev);
            return;
        }

        // Inspect matching child slot and verify `ev.pid` matches the current incarnation
        // (ignoring stale exit events from an already-replaced incarnation).
        let (idx_opt, strategy, policy) = {
            let guard = sup
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.shutting_down {
                drop(guard);
                cleanup_aborted_exit(Some(&sys), ev);
                return;
            }
            let pos = guard
                .children
                .iter()
                .position(|c| c.child_key == ev.child_key && c.current_pid == ev.pid);
            let pol = pos.map(|i| guard.children[i].opts.restart_policy);
            (pos, guard.strategy, pol)
        };

        let (Some(failed_idx), Some(policy)) = (idx_opt, policy) else {
            // Stale exit event (e.g. from an older incarnation already stopped by OneForAll).
            cleanup_aborted_exit(Some(&sys), ev);
            continue;
        };

        // 1. Check `RestartPolicy`: Temporary (or Transient + Normal) -> remove immediately!
        if !should_restart_for_policy(policy, &ev.reason) {
            let removed = {
                let mut guard = sup
                    .inner
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if failed_idx < guard.children.len()
                    && guard.children[failed_idx].child_key == ev.child_key
                {
                    Some(guard.children.remove(failed_idx))
                } else {
                    None
                }
            };
            cleanup_aborted_exit(Some(&sys), ev);
            if let Some(entry) = removed {
                entry.restarter.cleanup_factory();
                drop(entry);
            }
            continue;
        }

        // 2. Check exact sliding-window restart budget (`VecDeque<Instant>`).
        if !sup.record_restart_within_budget() {
            cleanup_aborted_exit(Some(&sys), ev);
            // Escalate to supervisor itself -> triggers reverse shutdown of all children
            // and cascades `StopReason::MaxRestartsExceeded` to grandparent!
            if let Some(parent) = sup.parent_weak.upgrade() {
                parent.stop(StopReason::MaxRestartsExceeded);
            }
            return;
        }

        // 3. Determine range of children to stop (reverse) & restart (forward) per Strategy.
        let restart_start = match strategy {
            Strategy::OneForAll => 0,
            Strategy::OneForOne | Strategy::RestForOne => failed_idx,
        };

        // Snapshot sibling targets to stop in reverse creation order (skipping already-dead `failed_idx`).
        let siblings_to_stop: Vec<SiblingToStop> = {
            let guard = sup
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.shutting_down {
                drop(guard);
                cleanup_aborted_exit(Some(&sys), ev);
                return;
            }
            let end = match strategy {
                Strategy::OneForOne => (failed_idx + 1).min(guard.children.len()),
                Strategy::OneForAll | Strategy::RestForOne => guard.children.len(),
            };
            (restart_start..end)
                .rev()
                .filter(|&i| i != failed_idx)
                .map(|i| {
                    let c = &guard.children[i];
                    SiblingToStop {
                        pid: c.current_pid.clone(),
                        path: c.path.clone(),
                        stop_handle: Arc::clone(&c.stop_handle),
                        term_signal: Arc::clone(&c.term_signal),
                        shutdown_timeout: c.opts.shutdown_timeout,
                    }
                })
                .collect()
        };

        for sib in siblings_to_stop {
            stop_child_with_timeout(
                &sys,
                &sib.pid,
                sib.path.as_deref(),
                &sib.stop_handle,
                &sib.term_signal,
                sib.shutdown_timeout,
            )
            .await;
            drop(sib);
        }

        // 4. Snapshot surviving non-Temporary children in range to restart in forward
        //    order, removing any Temporary siblings AND coalescing any concurrent
        //    sibling `PreserveRef` exit events from `pending_exits` so we never hit
        //    `DuplicatePath` or lose sibling preserved messages!
        let mut swaps: HashMap<u64, CoalescedSwap> = HashMap::new();
        swaps.insert(
            ev.child_key,
            CoalescedSwap {
                old_id: ev.pid.id,
                path: ev.path,
                reason: ev.reason,
                held_ref_swap: ev.held_ref_swap,
                preserved: ev.preserved,
            },
        );

        let (to_restart, removed_temporaries, aborted_temp_exits) = {
            let mut guard = sup
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.shutting_down {
                drop(guard);
                for (_, sw) in swaps {
                    sw.abort(&sys);
                }
                return;
            }

            let cur_failed_idx = guard
                .children
                .iter()
                .position(|c| c.child_key == ev.child_key);
            let Some(cur_idx) = cur_failed_idx else {
                drop(guard);
                for (_, sw) in swaps {
                    sw.abort(&sys);
                }
                continue;
            };

            let start = match strategy {
                Strategy::OneForAll => 0,
                Strategy::OneForOne | Strategy::RestForOne => cur_idx,
            };
            let end = match strategy {
                Strategy::OneForOne => (cur_idx + 1).min(guard.children.len()),
                Strategy::OneForAll | Strategy::RestForOne => guard.children.len(),
            };

            // Partition range: remove `Temporary` children (never restart them!), keep rest.
            let mut removed_temps = Vec::new();
            let mut range_keys = HashSet::new();
            let mut temp_keys = HashSet::new();
            let mut keep_children = Vec::with_capacity(guard.children.len());
            let old_children = std::mem::take(&mut guard.children);

            for (idx, child) in old_children.into_iter().enumerate() {
                if idx >= start && idx < end {
                    if child.opts.restart_policy == RestartPolicy::Temporary {
                        temp_keys.insert(child.child_key);
                        removed_temps.push(child);
                        continue;
                    }
                    range_keys.insert(child.child_key);
                }
                keep_children.push(child);
            }
            guard.children = keep_children;

            // Coalesce matching `pending_exits` for children in `range_keys` / `temp_keys`.
            let mut temp_exits = Vec::new();
            let mut i = 0;
            while i < guard.pending_exits.len() {
                let ck = guard.pending_exits[i].child_key;
                if temp_keys.contains(&ck) {
                    if let Some(te) = guard.pending_exits.remove(i) {
                        temp_exits.push(te);
                    }
                } else if range_keys.contains(&ck) {
                    if let Some(se) = guard.pending_exits.remove(i) {
                        let prev = swaps.insert(
                            ck,
                            CoalescedSwap {
                                old_id: se.pid.id,
                                path: se.path,
                                reason: se.reason,
                                held_ref_swap: se.held_ref_swap,
                                preserved: se.preserved,
                            },
                        );
                        if let Some(old_sw) = prev {
                            // Keep any previous swap to abort outside lock.
                            temp_exits.push(ChildExitEvent {
                                child_key: ck,
                                pid: Pid::new(
                                    sys.node_name.clone(),
                                    sys.boot_id,
                                    old_sw.old_id,
                                    None,
                                ),
                                path: old_sw.path,
                                reason: old_sw.reason,
                                preserved: old_sw.preserved,
                                held_ref_swap: old_sw.held_ref_swap,
                            });
                        }
                    }
                } else {
                    i += 1;
                }
            }

            let list: Vec<ChildToRestart> = guard
                .children
                .iter()
                .filter(|c| range_keys.contains(&c.child_key))
                .map(|c| ChildToRestart {
                    child_key: c.child_key,
                    path: c.path.clone(),
                    opts: c.opts.clone(),
                    restarter: Arc::clone(&c.restarter),
                    next_restart_count: c.restart_count.saturating_add(1),
                })
                .collect();

            (list, removed_temps, temp_exits)
        };

        // Drop removed Temporary children & clean up their factories strictly outside lock!
        for te in aborted_temp_exits {
            cleanup_aborted_exit(Some(&sys), te);
        }
        for entry in removed_temporaries {
            entry.restarter.cleanup_factory();
            drop(entry);
        }

        // 5. Restart children in forward creation order, retrying transient startup
        //    failures within the exact sliding-window budget and escalating cleanly
        //    on budget exhaustion or unrecoverable `PathUnresponsive`.
        let mut escalate = false;

        'restart_children: for child in to_restart {
            let mut swap_opt = swaps.remove(&child.child_key);

            loop {
                if sys.is_shutting_down() {
                    if let Some(sw) = swap_opt.take() {
                        sw.abort(&sys);
                    }
                    for (_, sw) in swaps {
                        sw.abort(&sys);
                    }
                    return;
                }

                let (old_swap_id, pass_preserved, swap_path, swap_reason) = match swap_opt.take() {
                    Some(sw) => (
                        sw.held_ref_swap.then_some(sw.old_id),
                        sw.preserved,
                        sw.path,
                        sw.reason,
                    ),
                    None => (None, None, child.path.clone(), StopReason::Shutdown),
                };

                let term_signal = Arc::new(ChildTermSignal::new());
                let link = ParentChildLink {
                    parent: Weak::clone(&sup.parent_weak),
                    child_key: child.child_key,
                    term_signal: Arc::clone(&term_signal),
                    preserve_ref: child.opts.mailbox_restart_policy
                        == MailboxRestartPolicy::PreserveRef
                        && child.path.is_some(),
                };

                let req = RestartRequest {
                    sys: Arc::clone(&sys),
                    parent_link: link,
                    parent_pid: sup.parent_pid.clone(),
                    full_path: child.path.clone(),
                    old_id_for_swap: old_swap_id,
                    preserved: pass_preserved,
                    restart_count: child.next_restart_count,
                    opts: child.opts.clone(),
                };

                match Arc::clone(&child.restarter).restart(req).await {
                    Ok(new_inc) => {
                        let (shutting_down_now, old_pid, displaced_handle) = {
                            let mut guard = sup
                                .inner
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            if guard.shutting_down {
                                (true, None, None)
                            } else {
                                let res = guard
                                    .children
                                    .iter_mut()
                                    .find(|c| c.child_key == child.child_key)
                                    .map(|slot| {
                                        let prev_pid = std::mem::replace(
                                            &mut slot.current_pid,
                                            new_inc.pid.clone(),
                                        );
                                        slot.restart_count = child.next_restart_count;
                                        slot.term_signal = Arc::clone(&new_inc.term_signal);
                                        let old_handle = std::mem::replace(
                                            &mut slot.stop_handle,
                                            Arc::clone(&new_inc.stop_handle),
                                        );
                                        (prev_pid, old_handle)
                                    });
                                match res {
                                    Some((prev_pid, old_handle)) => {
                                        (false, Some(prev_pid), Some(old_handle))
                                    }
                                    None => (false, None, None),
                                }
                            }
                        };
                        drop(displaced_handle);
                        if shutting_down_now {
                            for (_, sw) in swaps {
                                sw.abort(&sys);
                            }
                            stop_child_with_timeout(
                                &sys,
                                &new_inc.pid,
                                child.path.as_deref(),
                                &new_inc.stop_handle,
                                &new_inc.term_signal,
                                child.opts.shutdown_timeout,
                            )
                            .await;
                            return;
                        }
                        sys.diagnostics.record_restart(
                            old_pid.as_ref(),
                            &new_inc.pid,
                            child.path.as_deref(),
                        );
                        break;
                    }
                    Err(err) => {
                        if let Some(old_id) = old_swap_id {
                            sys.finish_ref_swap_abort(
                                swap_path.as_deref().or(child.path.as_deref()),
                                old_id,
                            );
                        }
                        let _ = swap_reason;

                        if matches!(
                            err,
                            SpawnError::SystemShutdown
                                | SpawnError::PathUnresponsive(_)
                                | SpawnError::InvalidShard(_)
                        ) || !sup.record_restart_within_budget()
                        {
                            escalate = !matches!(err, SpawnError::SystemShutdown);
                            break 'restart_children;
                        }
                        // Retry restarting this child within remaining restart budget!
                    }
                }
            }
        }

        for (_, sw) in swaps {
            sw.abort(&sys);
        }

        if escalate {
            if let Some(parent) = sup.parent_weak.upgrade() {
                parent.stop(StopReason::MaxRestartsExceeded);
            }
            return;
        }
    }
}
