#![forbid(unsafe_code)]

//! Read/write lock-separated diagnostics, sync wait-cycle deadlock detection,
//! cross-mode serial boundary `Inspector` types, and zero-overhead `ObserverHook`
//! extension traits (`O1.1`).
//!
//! Design invariants:
//! - **Zero hot-path timing overhead when disabled**: turn timing is gated behind
//!   a single `AtomicBool` (`timing_enabled`, default `false`) so `Instant::now()`
//!   is never invoked on hot message turns unless explicitly enabled.
//! - **Lock-separated reads**: actor stats snapshots iterate the lock-free `CoW`
//!   `PidRegistry` and read per-actor atomic counters without ever locking a
//!   business mailbox or scheduler run queue.
//! - **Panic-isolated hooks**: every [`ObserverHook`] invocation is wrapped in
//!   `catch_unwind` so a buggy observer can never crash a pinned OS thread, kill
//!   a shared worker, or hang `ActorSystem::shutdown()`.
//! - **Zero global singletons**: all diagnostic state lives inside [`ActorSystem`](crate::ActorSystem).

use std::collections::{HashMap, HashSet};
use std::num::NonZeroU64;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Instant;

use arc_swap::ArcSwapOption;
use thiserror::Error;

use crate::addr::{Pid, ShardId};
use crate::error::StopReason;
use crate::registry::PidRegistry;
use crate::system::SystemInner;

/// Number of independent shards in the wait graph (eliminates single-lock contention across cores).
const WAIT_GRAPH_SHARDS: usize = 16;

/// Maximum elementary deadlock cycles reported per scan (bounds pathological dense graphs).
const MAX_REPORTED_CYCLES: usize = 64;

/// Maximum DFS path length explored while searching for wait cycles.
const MAX_CYCLE_DEPTH: usize = 256;

/// Hard upper bound on DFS edge visits per deadlock scan (guarantees bounded CPU even on dense cliques).
const MAX_DFS_STEPS: usize = 10_000;

/// Maximum concurrent in-flight `SysCmd::Inspect` requests queued per actor.
pub(crate) const MAX_PENDING_INSPECTS_PER_ACTOR: usize = 16;

/// Execution tier hosting a live actor.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ActorMode {
    /// Tier A elastic work-stealing pool.
    Shared,
    /// Tier B CPU-pinned thread-per-core shard (`!Send` actors allowed).
    Pinned(ShardId),
}

/// Lightweight causal trace link identifier passed across asynchronous boundaries
/// such as `send_after` timers without ever retaining a parent `Span` handle.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TraceLinkId(pub NonZeroU64);

impl TraceLinkId {
    /// Constructs a [`TraceLinkId`] from a non-zero `u64`.
    #[inline]
    pub const fn new(raw: u64) -> Option<Self> {
        match NonZeroU64::new(raw) {
            Some(nz) => Some(Self(nz)),
            None => None,
        }
    }

    /// Returns the underlying non-zero `u64`.
    #[inline]
    pub const fn get(self) -> u64 {
        self.0.get()
    }
}

/// Metadata supplied to [`ObserverHook::on_turn_enter`] when an actor handles a message.
#[derive(Clone, Copy, Debug)]
pub struct TurnSpanContext<'a> {
    /// Executing actor's physical incarnation [`Pid`].
    pub pid: &'a Pid,
    /// Optional logical path bound to this actor.
    pub path: Option<&'a str>,
    /// Static Rust type name of the actor.
    pub type_name: &'static str,
    /// Hosting Tier B shard (`None` for Tier A `Shared` pool).
    pub shard: Option<ShardId>,
    /// Optional causal link captured when a `send_after` timer was scheduled
    /// (used to link a fresh Root Span via `follows_from` with zero parent nesting!).
    pub cause_link: Option<TraceLinkId>,
    /// True if this message originated from a scheduled `send_after` timer.
    pub is_timer: bool,
}

/// Zero-dependency observability extension hook registered per [`ActorSystem`](crate::ActorSystem).
///
/// Implemented by `taozi-observer::TracingObserver` to create flat Root-Span + Link
/// `tracing` spans (guaranteeing `O(1)` span depth across 1,000,000+ `send_after` loops)
/// while keeping core `taozi` free of `tracing` / UI dependencies.
pub trait ObserverHook: Send + Sync + 'static {
    /// Captures a lightweight causal link ID from the caller's active trace context
    /// without cloning or retaining any parent span handle.
    fn capture_link(&self, _actor_pid: &Pid) -> Option<TraceLinkId> {
        None
    }

    /// Invoked right before an actor executes a message turn; returns an opaque
    /// token passed back to [`Self::on_turn_exit`] on completion or panic unwind.
    fn on_turn_enter(&self, _ctx: &TurnSpanContext<'_>) -> u64 {
        0
    }

    /// Invoked unconditionally (including panic unwind) when the turn finishes.
    fn on_turn_exit(&self, _token: u64) {}

    /// Invoked after a new actor incarnation starts and publishes.
    fn on_actor_spawn(&self, _pid: &Pid, _path: Option<&str>, _type_name: &'static str) {}

    /// Invoked when an actor incarnation finishes terminating.
    fn on_actor_stop(&self, _pid: &Pid, _reason: &StopReason) {}

    /// Invoked when a supervisor successfully restarts a child incarnation.
    fn on_actor_restart(&self, _old_pid: Option<&Pid>, _new_pid: &Pid, _path: Option<&str>) {}
}

/// Read-side point-in-time metrics snapshot for a single live actor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActorStatsSnapshot {
    /// Physical actor incarnation identifier.
    pub pid: Pid,
    /// Optional logical path (e.g. `"engine/book_0"`).
    pub path: Option<String>,
    /// Static Rust type name (`Actor::name()`).
    pub type_name: &'static str,
    /// Execution tier (`Shared` or `Pinned(shard)`).
    pub mode: ActorMode,
    /// Supervising parent's physical `Pid`, if spawned as a child.
    pub parent_pid: Option<Pid>,
    /// Currently supervised direct children physical `Pid`s (in creation order).
    pub children_pids: Vec<Pid>,
    /// Approximate queued business messages (including Tier B same-core local & preserved queues).
    pub mailbox_len: usize,
    /// Configured bounded business mailbox capacity.
    pub mailbox_capacity: usize,
    /// Approximate pending isolated `sys_queue` commands.
    pub sys_queue_len: usize,
    /// Total business messages processed by this incarnation.
    pub messages_processed: u64,
    /// Total supervised restarts accumulated across this supervised child slot.
    pub restarts: u64,
    /// Cumulative turn execution nanoseconds (strictly `0` while timing is disabled).
    pub total_turn_nanos: u64,
    /// Maximum observed single-turn execution nanoseconds (`0` while timing is disabled).
    pub max_turn_nanos: u64,
    /// Whether this actor is currently checked out inside an `async` / `local_async` handler.
    pub is_async_busy: bool,
}

/// Aggregated load and mailbox watermark snapshot for one Tier B (`Pinned`) core shard.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PinnedShardSnapshot {
    /// Shard identifier (`0..pinned_shard_count`).
    pub shard: ShardId,
    /// Number of currently live actors pinned to this core.
    pub actor_count: usize,
    /// Sum of queued business messages across actors on this shard.
    pub total_mailbox_len: usize,
    /// Sum of mailbox capacities across actors on this shard.
    pub total_mailbox_capacity: usize,
    /// Highest mailbox fill percentage (`0..=100`) among actors on this shard.
    pub max_watermark_pct: u8,
    /// Cumulative cross-thread coalesced `Notify` wakeups delivered to this shard.
    pub remote_wakeups: u64,
    /// Cumulative same-core zero-atomic fast enqueues on this shard.
    pub local_fast_enqueues: u64,
}

/// Complete lock-separated diagnostic snapshot of an [`ActorSystem`](crate::ActorSystem).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SystemStatsSnapshot {
    /// Local node name.
    pub node_name: String,
    /// Elapsed milliseconds since this `ActorSystem` started.
    pub uptime_millis: u64,
    /// Whether hot-path turn latency timing is currently enabled.
    pub timing_enabled: bool,
    /// Configured Tier A (`Shared`) worker count.
    pub shared_worker_count: usize,
    /// Currently live Tier A (`Shared`) actors.
    pub shared_actor_count: usize,
    /// Currently live Tier B (`Pinned`) actors across all pinned shards.
    pub pinned_actor_count: usize,
    /// Total currently live actors (`shared_actor_count + pinned_actor_count`).
    pub total_live_actors: usize,
    /// Cumulative actor spawns on this system.
    pub total_spawns: u64,
    /// Cumulative actor stops on this system.
    pub total_stops: u64,
    /// Cumulative supervision restarts on this system.
    pub total_restarts: u64,
    /// Sum of `messages_processed` across currently live actors.
    pub total_messages_processed: u64,
    /// Per-core Tier B (`Pinned`) shard load and watermark summaries.
    pub pinned_shards: Vec<PinnedShardSnapshot>,
    /// Per-actor snapshots sorted deterministically by `pid.id`.
    pub actors: Vec<ActorStatsSnapshot>,
}

/// Single participant in a detected synchronous actor-to-actor wait cycle.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeadlockHop {
    /// Physical incarnation waiting on the next hop in the cycle.
    pub pid: Pid,
    /// Optional logical path.
    pub path: Option<String>,
    /// Actor type name.
    pub type_name: &'static str,
    /// Execution tier (`Shared` or `Pinned(shard)`).
    pub mode: ActorMode,
    /// Milliseconds this wait edge has been active.
    pub waiting_millis: u64,
}

/// Elementary synchronous call wait cycle (`hops[i]` is blocked awaiting `hops[(i + 1) % len]`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeadlockCycle {
    /// Ordered cycle participants starting at the minimum `pid.id` (canonical, deduplicated).
    pub hops: Vec<DeadlockHop>,
}

/// Result returned by cross-mode serial boundary inspection
/// ([`ActorSystem::inspect_actor`](crate::ActorSystem::inspect_actor)).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActorInspectReport {
    /// Point-in-time actor metrics snapshot.
    pub stats: ActorStatsSnapshot,
    /// Custom JSON state returned by `Actor::inspect(&self)` inside the actor's
    /// own serial turn (works transparently for Tier B `!Send` actors).
    pub state_json: Option<String>,
}

/// Error returned when serial-boundary inspection fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum InspectError {
    /// Target `Pid` does not exist in this local `ActorSystem` (or belongs to another node/boot).
    #[error("actor not found")]
    NotFound,
    /// Target actor terminated or entered `Poisoned` state before completing inspection.
    #[error("actor stopped or poisoned before inspection completed")]
    TargetStopped,
    /// Inspection did not complete within the requested timeout (e.g. actor blocked in slow async call).
    #[error("actor inspection timed out")]
    Timeout,
    /// Target actor already reached its bounded in-flight inspection queue limit.
    #[error("actor inspection queue is full")]
    Overloaded,
    /// Actor attempted to inspect itself synchronously from within its own turn.
    #[error("actor cannot inspect itself from within its own executing turn")]
    SelfInspect,
    /// System is shutting down.
    #[error("actor system is shutting down")]
    SystemShutdown,
}

/// Lightweight shared flags cloned onto every `SharedProcess` and `PinnedInboxBridge`
/// so hot paths check enabled state with a single relaxed atomic load (zero lock, zero `Weak::upgrade`).
pub(crate) struct DiagFlags {
    pub(crate) timing_enabled: AtomicBool,
    pub(crate) hook_installed: AtomicBool,
}

impl DiagFlags {
    pub(crate) const fn new(timing_enabled: bool, hook_installed: bool) -> Self {
        Self {
            timing_enabled: AtomicBool::new(timing_enabled),
            hook_installed: AtomicBool::new(hook_installed),
        }
    }
}

/// Per-actor raw snapshot returned by `ErasedProcess::diag_snapshot`.
pub(crate) struct RawActorDiag {
    pub(crate) pid: Pid,
    pub(crate) path: Option<String>,
    pub(crate) type_name: &'static str,
    pub(crate) mode: ActorMode,
    pub(crate) parent_pid: Option<Pid>,
    pub(crate) children_pids: Vec<Pid>,
    pub(crate) mailbox_len: usize,
    pub(crate) mailbox_capacity: usize,
    pub(crate) sys_queue_len: usize,
    pub(crate) messages_processed: u64,
    pub(crate) restarts: u64,
    pub(crate) total_turn_nanos: u64,
    pub(crate) max_turn_nanos: u64,
    pub(crate) is_async_busy: bool,
}

/// Panic-isolated RAII guard invoking [`ObserverHook::on_turn_exit`] unconditionally
/// whenever `on_turn_enter` succeeded (never allows a panicking hook to kill a worker
/// or pinned OS thread!).
pub(crate) struct TurnHookGuard {
    hook: Arc<dyn ObserverHook>,
    token: Option<u64>,
}

impl TurnHookGuard {
    #[inline]
    pub(crate) fn enter(hook: Arc<dyn ObserverHook>, ctx: &TurnSpanContext<'_>) -> Self {
        let token = catch_unwind(AssertUnwindSafe(|| hook.on_turn_enter(ctx))).ok();
        Self { hook, token }
    }
}

impl Drop for TurnHookGuard {
    #[inline]
    fn drop(&mut self) {
        if let Some(tok) = self.token.take() {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                self.hook.on_turn_exit(tok);
            }));
        }
    }
}

#[derive(Clone, Copy)]
struct WaitEdgeEntry {
    count: usize,
    first_wait_at: Instant,
}

type WaitGraphShard = RwLock<HashMap<(u64, u64), WaitEdgeEntry>>;

/// Per-`ActorSystem` read/write lock-separated diagnostics coordinator.
pub(crate) struct DiagnosticsState {
    started_at: Instant,
    flags: Arc<DiagFlags>,
    total_spawns: AtomicU64,
    total_stops: AtomicU64,
    total_restarts: AtomicU64,
    wait_shards: Box<[WaitGraphShard; WAIT_GRAPH_SHARDS]>,
    hook_write_lock: Mutex<()>,
    observer_hook: ArcSwapOption<Arc<dyn ObserverHook>>,
}

impl DiagnosticsState {
    pub(crate) fn new(timing_enabled: bool, initial_hook: Option<Arc<dyn ObserverHook>>) -> Self {
        let has_hook = initial_hook.is_some();
        let observer_hook = ArcSwapOption::new(initial_hook.map(Arc::new));
        let wait_shards: Box<[WaitGraphShard; WAIT_GRAPH_SHARDS]> =
            (0..WAIT_GRAPH_SHARDS)
                .map(|_| RwLock::new(HashMap::new()))
                .collect::<Vec<_>>()
                .into_boxed_slice()
                .try_into()
                .unwrap_or_else(|_| unreachable!("exact shard count"));
        Self {
            started_at: Instant::now(),
            flags: Arc::new(DiagFlags::new(timing_enabled, has_hook)),
            total_spawns: AtomicU64::new(0),
            total_stops: AtomicU64::new(0),
            total_restarts: AtomicU64::new(0),
            wait_shards,
            hook_write_lock: Mutex::new(()),
            observer_hook,
        }
    }

    #[inline]
    pub(crate) fn flags(&self) -> Arc<DiagFlags> {
        Arc::clone(&self.flags)
    }

    #[inline]
    pub(crate) fn set_timing_enabled(&self, enabled: bool) {
        self.flags.timing_enabled.store(enabled, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn timing_enabled(&self) -> bool {
        self.flags.timing_enabled.load(Ordering::Relaxed)
    }

    pub(crate) fn set_observer_hook(&self, hook: Arc<dyn ObserverHook>) {
        let prev = {
            let _w = self
                .hook_write_lock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let old = self.observer_hook.swap(Some(Arc::new(hook)));
            self.flags.hook_installed.store(true, Ordering::Release);
            old
        };
        drop(prev);
    }

    pub(crate) fn clear_observer_hook(&self) {
        let prev = {
            let _w = self
                .hook_write_lock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            self.flags.hook_installed.store(false, Ordering::Release);
            self.observer_hook.swap(None)
        };
        drop(prev);
    }

    #[inline]
    pub(crate) fn observer_hook(&self) -> Option<Arc<dyn ObserverHook>> {
        if !self.flags.hook_installed.load(Ordering::Acquire) {
            return None;
        }
        self.observer_hook
            .load()
            .as_ref()
            .map(|boxed| Arc::clone(boxed.as_ref()))
    }

    #[inline]
    pub(crate) fn capture_link(&self, actor_pid: &Pid) -> Option<TraceLinkId> {
        let hook = self.observer_hook()?;
        catch_unwind(AssertUnwindSafe(|| hook.capture_link(actor_pid)))
            .ok()
            .flatten()
    }

    #[inline]
    pub(crate) fn record_spawn(&self, pid: &Pid, path: Option<&str>, type_name: &'static str) {
        self.total_spawns.fetch_add(1, Ordering::Relaxed);
        if let Some(hook) = self.observer_hook() {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                hook.on_actor_spawn(pid, path, type_name);
            }));
        }
    }

    #[inline]
    pub(crate) fn record_stop(&self, pid: &Pid, reason: &StopReason) {
        self.total_stops.fetch_add(1, Ordering::Relaxed);
        if let Some(hook) = self.observer_hook() {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                hook.on_actor_stop(pid, reason);
            }));
        }
    }

    pub(crate) fn record_restart(&self, old_pid: Option<&Pid>, new_pid: &Pid, path: Option<&str>) {
        self.total_restarts.fetch_add(1, Ordering::Relaxed);
        if let Some(hook) = self.observer_hook() {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                hook.on_actor_restart(old_pid, new_pid, path);
            }));
        }
    }

    #[inline]
    fn wait_shard_idx(from_id: u64) -> usize {
        usize::try_from(from_id & ((WAIT_GRAPH_SHARDS as u64) - 1)).unwrap_or(0)
    }

    #[inline]
    pub(crate) fn enter_wait(&self, from_id: u64, target_id: u64) {
        if from_id == 0 || target_id == 0 || from_id == target_id {
            return;
        }
        let shard = &self.wait_shards[Self::wait_shard_idx(from_id)];
        let mut guard = shard
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .entry((from_id, target_id))
            .and_modify(|e| e.count = e.count.saturating_add(1))
            .or_insert(WaitEdgeEntry {
                count: 1,
                first_wait_at: Instant::now(),
            });
    }

    #[inline]
    pub(crate) fn exit_wait(&self, from_id: u64, target_id: u64) {
        if from_id == 0 || target_id == 0 || from_id == target_id {
            return;
        }
        let shard = &self.wait_shards[Self::wait_shard_idx(from_id)];
        let mut guard = shard
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = guard.get_mut(&(from_id, target_id)) {
            if entry.count <= 1 {
                guard.remove(&(from_id, target_id));
            } else {
                entry.count -= 1;
            }
        }
    }

    /// Snapshots all live actors & shard watermarks using lock-free `PidRegistry`
    /// reads without cloning global maps or locking any business mailbox.
    pub(crate) fn collect_stats_snapshot(&self, sys: &SystemInner) -> SystemStatsSnapshot {
        let procs = sys.registry.collect_live_processes();

        let shard_count = sys.pinned.shard_count();
        let mut shard_snaps: Vec<PinnedShardSnapshot> = (0..shard_count)
            .map(|idx| {
                #[allow(clippy::cast_possible_truncation)]
                let shard = ShardId(idx as u16);
                let metrics = sys.pinned.metrics(shard).unwrap_or_default();
                PinnedShardSnapshot {
                    shard,
                    actor_count: 0,
                    total_mailbox_len: 0,
                    total_mailbox_capacity: 0,
                    max_watermark_pct: 0,
                    remote_wakeups: metrics.remote_wakeups,
                    local_fast_enqueues: metrics.local_fast_enqueues,
                }
            })
            .collect();

        let mut actors = Vec::with_capacity(procs.len());
        let mut shared_actor_count = 0usize;
        let mut pinned_actor_count = 0usize;
        let mut total_messages_processed = 0u64;

        for proc in procs {
            let Some(raw) = proc.diag_snapshot() else {
                continue;
            };
            total_messages_processed =
                total_messages_processed.saturating_add(raw.messages_processed);

            match raw.mode {
                ActorMode::Shared => {
                    shared_actor_count += 1;
                }
                ActorMode::Pinned(shard) => {
                    pinned_actor_count += 1;
                    if let Some(slot) = shard_snaps.get_mut(usize::from(shard.0)) {
                        slot.actor_count += 1;
                        slot.total_mailbox_len =
                            slot.total_mailbox_len.saturating_add(raw.mailbox_len);
                        slot.total_mailbox_capacity = slot
                            .total_mailbox_capacity
                            .saturating_add(raw.mailbox_capacity);
                        let pct = watermark_pct(raw.mailbox_len, raw.mailbox_capacity);
                        if pct > slot.max_watermark_pct {
                            slot.max_watermark_pct = pct;
                        }
                    }
                }
            }

            actors.push(ActorStatsSnapshot {
                pid: raw.pid,
                path: raw.path,
                type_name: raw.type_name,
                mode: raw.mode,
                parent_pid: raw.parent_pid,
                children_pids: raw.children_pids,
                mailbox_len: raw.mailbox_len,
                mailbox_capacity: raw.mailbox_capacity,
                sys_queue_len: raw.sys_queue_len,
                messages_processed: raw.messages_processed,
                restarts: raw.restarts,
                total_turn_nanos: raw.total_turn_nanos,
                max_turn_nanos: raw.max_turn_nanos,
                is_async_busy: raw.is_async_busy,
            });
        }

        actors.sort_unstable_by_key(|a| a.pid.id);

        SystemStatsSnapshot {
            node_name: sys.node_name.as_str().to_owned(),
            uptime_millis: u64::try_from(self.started_at.elapsed().as_millis()).unwrap_or(u64::MAX),
            timing_enabled: self.timing_enabled(),
            shared_worker_count: sys.executor.worker_count(),
            shared_actor_count,
            pinned_actor_count,
            total_live_actors: shared_actor_count + pinned_actor_count,
            total_spawns: self.total_spawns.load(Ordering::Relaxed),
            total_stops: self.total_stops.load(Ordering::Relaxed),
            total_restarts: self.total_restarts.load(Ordering::Relaxed),
            total_messages_processed,
            pinned_shards: shard_snaps,
            actors,
        }
    }

    /// Runs read-side deadlock cycle detection using linear Tarjan SCC pre-filtering
    /// (`O(V + E)` immediate exit on acyclic DAGs!) followed by Johnson's algorithm
    /// (`blocked`/`B` pruning) with a hard `MAX_DFS_STEPS` budget.
    pub(crate) fn detect_deadlock_cycles(&self, registry: &PidRegistry) -> Vec<DeadlockCycle> {
        let mut edges: Vec<((u64, u64), Instant)> = Vec::new();
        for shard in self.wait_shards.iter() {
            let guard = shard
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !guard.is_empty() {
                edges.extend(guard.iter().map(|(&k, v)| (k, v.first_wait_at)));
            }
        }
        if edges.is_empty() {
            return Vec::new();
        }

        let raw_cycles = find_elementary_cycles(&edges);
        if raw_cycles.is_empty() {
            return Vec::new();
        }

        // Resolve live actor metadata strictly outside all wait_graph locks!
        let now = Instant::now();
        let mut meta_cache: HashMap<u64, RawActorDiag> = HashMap::new();
        let mut result = Vec::with_capacity(raw_cycles.len());

        for cycle in raw_cycles {
            let mut hops = Vec::with_capacity(cycle.len());
            let mut all_live = true;
            for (actor_id, since) in cycle {
                let diag = if let Some(cached) = meta_cache.get(&actor_id) {
                    cached
                } else {
                    let Some(proc) = registry.get(actor_id) else {
                        all_live = false;
                        break;
                    };
                    let Some(raw) = proc.diag_snapshot() else {
                        all_live = false;
                        break;
                    };
                    meta_cache.entry(actor_id).or_insert(raw)
                };
                let waiting_millis =
                    u64::try_from(now.saturating_duration_since(since).as_millis())
                        .unwrap_or(u64::MAX);
                hops.push(DeadlockHop {
                    pid: diag.pid.clone(),
                    path: diag.path.clone(),
                    type_name: diag.type_name,
                    mode: diag.mode,
                    waiting_millis,
                });
            }
            if all_live && hops.len() >= 2 {
                result.push(DeadlockCycle { hops });
            }
        }

        result
    }
}

/// Linear-time iterative Tarjan SCC (`O(V + E)`) + Johnson elementary cycle search
/// bounded by `MAX_REPORTED_CYCLES`, `MAX_CYCLE_DEPTH`, and `MAX_DFS_STEPS`.
///
/// Acyclic DAGs (including arbitrarily deep diamond fan-outs) exit immediately after
/// Tarjan SCC with zero DFS cycle-enumeration work.
fn find_elementary_cycles(edges: &[((u64, u64), Instant)]) -> Vec<Vec<(u64, Instant)>> {
    let mut adj: HashMap<u64, Vec<(u64, Instant)>> = HashMap::new();
    let mut nodes_set: HashSet<u64> = HashSet::new();
    for &((from, to), since) in edges {
        adj.entry(from).or_default().push((to, since));
        nodes_set.insert(from);
        nodes_set.insert(to);
    }
    for neighbors in adj.values_mut() {
        neighbors.sort_unstable_by_key(|(to, _)| *to);
    }
    let mut nodes: Vec<u64> = nodes_set.into_iter().collect();
    nodes.sort_unstable();

    // 1. Iterative Tarjan SCC to discard all acyclic vertices in strictly O(V + E).
    let sccs = tarjan_scc_iterative(&nodes, &adj);
    let mut raw_cycles: Vec<Vec<(u64, Instant)>> = Vec::new();
    let mut steps_left = MAX_DFS_STEPS;

    for mut scc in sccs {
        if scc.len() < 2 || raw_cycles.len() >= MAX_REPORTED_CYCLES || steps_left == 0 {
            continue;
        }
        scc.sort_unstable();
        let scc_set: HashSet<u64> = scc.iter().copied().collect();

        // Restrict adjacency to this SCC.
        let mut sub_adj: HashMap<u64, Vec<(u64, Instant)>> = HashMap::with_capacity(scc.len());
        for &u in &scc {
            if let Some(nbrs) = adj.get(&u) {
                let filtered: Vec<(u64, Instant)> = nbrs
                    .iter()
                    .copied()
                    .filter(|(v, _)| scc_set.contains(v))
                    .collect();
                if !filtered.is_empty() {
                    sub_adj.insert(u, filtered);
                }
            }
        }

        // 2. Johnson's algorithm with `blocked` + `b_map` unblocking inside this SCC.
        let mut blocked: HashSet<u64> = HashSet::with_capacity(scc.len());
        let mut b_map: HashMap<u64, HashSet<u64>> = HashMap::with_capacity(scc.len());
        let mut path: Vec<(u64, Instant)> = Vec::new();

        for &start in &scc {
            if raw_cycles.len() >= MAX_REPORTED_CYCLES || steps_left == 0 {
                break;
            }
            blocked.clear();
            b_map.clear();
            path.clear();
            let mut ctx = JohnsonCtx {
                start,
                adj: &sub_adj,
                blocked: &mut blocked,
                b_map: &mut b_map,
                path: &mut path,
                out: &mut raw_cycles,
                steps_left: &mut steps_left,
            };
            let _ = johnson_circuit(start, &mut ctx);
        }
    }

    raw_cycles
}

fn tarjan_scc_iterative(
    nodes: &[u64],
    adj: &HashMap<u64, Vec<(u64, Instant)>>,
) -> Vec<Vec<u64>> {
    struct Frame {
        node: u64,
        next_idx: usize,
    }

    let mut index_counter = 0usize;
    let mut indices: HashMap<u64, usize> = HashMap::with_capacity(nodes.len());
    let mut lowlink: HashMap<u64, usize> = HashMap::with_capacity(nodes.len());
    let mut on_stack: HashSet<u64> = HashSet::with_capacity(nodes.len());
    let mut tarjan_stack: Vec<u64> = Vec::with_capacity(nodes.len());
    let mut call_stack: Vec<Frame> = Vec::new();
    let mut sccs: Vec<Vec<u64>> = Vec::new();

    for &root in nodes {
        if indices.contains_key(&root) {
            continue;
        }
        indices.insert(root, index_counter);
        lowlink.insert(root, index_counter);
        index_counter += 1;
        tarjan_stack.push(root);
        on_stack.insert(root);
        call_stack.push(Frame {
            node: root,
            next_idx: 0,
        });

        while let Some(top) = call_stack.last_mut() {
            let u = top.node;
            let next_neighbor = adj.get(&u).and_then(|nbrs| nbrs.get(top.next_idx)).map(|&(v, _)| v);
            if let Some(v) = next_neighbor {
                top.next_idx += 1;
                if let std::collections::hash_map::Entry::Vacant(e) = indices.entry(v) {
                    e.insert(index_counter);
                    lowlink.insert(v, index_counter);
                    index_counter += 1;
                    tarjan_stack.push(v);
                    on_stack.insert(v);
                    call_stack.push(Frame {
                        node: v,
                        next_idx: 0,
                    });
                } else if on_stack.contains(&v) {
                    let v_idx = indices[&v];
                    let u_low = lowlink.get_mut(&u).expect("u in lowlink");
                    if v_idx < *u_low {
                        *u_low = v_idx;
                    }
                }
            } else {
                call_stack.pop();
                let u_low = lowlink[&u];
                if u_low == indices[&u] {
                    let mut comp = Vec::new();
                    while let Some(w) = tarjan_stack.pop() {
                        on_stack.remove(&w);
                        comp.push(w);
                        if w == u {
                            break;
                        }
                    }
                    if comp.len() >= 2 {
                        sccs.push(comp);
                    }
                }
                if let Some(parent) = call_stack.last() {
                    let p = parent.node;
                    let p_low = lowlink.get_mut(&p).expect("p in lowlink");
                    if u_low < *p_low {
                        *p_low = u_low;
                    }
                }
            }
        }
    }

    sccs
}

struct JohnsonCtx<'a> {
    start: u64,
    adj: &'a HashMap<u64, Vec<(u64, Instant)>>,
    blocked: &'a mut HashSet<u64>,
    b_map: &'a mut HashMap<u64, HashSet<u64>>,
    path: &'a mut Vec<(u64, Instant)>,
    out: &'a mut Vec<Vec<(u64, Instant)>>,
    steps_left: &'a mut usize,
}

fn johnson_unblock(
    start_u: u64,
    blocked: &mut HashSet<u64>,
    b_map: &mut HashMap<u64, HashSet<u64>>,
) {
    let mut stack = vec![start_u];
    while let Some(u) = stack.pop() {
        if blocked.remove(&u)
            && let Some(dependents) = b_map.remove(&u)
        {
            for w in dependents {
                if blocked.contains(&w) {
                    stack.push(w);
                }
            }
        }
    }
}

fn johnson_circuit(v: u64, ctx: &mut JohnsonCtx<'_>) -> bool {
    if *ctx.steps_left == 0
        || ctx.out.len() >= MAX_REPORTED_CYCLES
        || ctx.path.len() >= MAX_CYCLE_DEPTH
    {
        return false;
    }
    let mut found_cycle = false;
    ctx.blocked.insert(v);

    if let Some(neighbors) = ctx.adj.get(&v) {
        for &(w, since) in neighbors {
            if *ctx.steps_left == 0 || ctx.out.len() >= MAX_REPORTED_CYCLES {
                break;
            }
            if w < ctx.start {
                continue;
            }
            *ctx.steps_left = ctx.steps_left.saturating_sub(1);

            ctx.path.push((v, since));
            if w == ctx.start {
                ctx.out.push(ctx.path.clone());
                found_cycle = true;
            } else if !ctx.blocked.contains(&w) && johnson_circuit(w, ctx) {
                found_cycle = true;
            }
            ctx.path.pop();
        }
    }

    if found_cycle {
        johnson_unblock(v, ctx.blocked, ctx.b_map);
    } else if let Some(neighbors) = ctx.adj.get(&v) {
        for &(w, _) in neighbors {
            if w >= ctx.start {
                ctx.b_map.entry(w).or_default().insert(v);
            }
        }
    }

    found_cycle
}

/// RAII guard tracking an active synchronous actor-to-actor `call` wait edge.
///
/// Zero-cost (`None`) when invoked outside any actor context!
pub(crate) struct WaitEdgeGuard {
    edge: Option<(Arc<SystemInner>, u64, u64)>,
}

impl WaitEdgeGuard {
    #[inline]
    pub(crate) fn enter(sys: &Arc<SystemInner>, from_id: Option<u64>, target_id: u64) -> Self {
        match from_id {
            Some(fid) if fid != 0 && target_id != 0 && fid != target_id => {
                sys.diagnostics.enter_wait(fid, target_id);
                Self {
                    edge: Some((Arc::clone(sys), fid, target_id)),
                }
            }
            _ => Self { edge: None },
        }
    }
}

impl Drop for WaitEdgeGuard {
    #[inline]
    fn drop(&mut self) {
        if let Some((sys, fid, target_id)) = self.edge.take() {
            sys.diagnostics.exit_wait(fid, target_id);
        }
    }
}

/// Updates `max_turn_nanos` monotonically without RMW when only one turn executes at a time.
#[inline]
pub(crate) fn record_turn_duration(
    total_nanos: &AtomicU64,
    max_nanos: &AtomicU64,
    elapsed_nanos: u64,
) {
    let prev_total = total_nanos.load(Ordering::Relaxed);
    total_nanos.store(prev_total.saturating_add(elapsed_nanos), Ordering::Relaxed);
    let prev_max = max_nanos.load(Ordering::Relaxed);
    if elapsed_nanos > prev_max {
        max_nanos.store(elapsed_nanos, Ordering::Relaxed);
    }
}

#[inline]
fn watermark_pct(len: usize, capacity: usize) -> u8 {
    if capacity == 0 || len == 0 {
        return 0;
    }
    let pct = len.saturating_mul(100) / capacity;
    u8::try_from(pct.min(100)).unwrap_or(100)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dag_diamond_finishes_in_linear_time_with_zero_cycles() {
        // 50-stage diamond DAG has 2^50 (~10^15) simple paths; Tarjan SCC must return [] instantly!
        let now = Instant::now();
        let mut edges = Vec::new();
        for stage in 0u64..50 {
            let base = stage * 3 + 1;
            let left = base + 1;
            let right = base + 2;
            let next = base + 3;
            edges.push(((base, left), now));
            edges.push(((base, right), now));
            edges.push(((left, next), now));
            edges.push(((right, next), now));
        }
        let start = Instant::now();
        let cycles = find_elementary_cycles(&edges);
        assert!(cycles.is_empty());
        assert!(
            start.elapsed() < std::time::Duration::from_millis(200),
            "50-stage diamond DAG must complete in O(V+E), took {:?}",
            start.elapsed()
        );
    }

    #[test]
    fn dense_clique_is_strictly_bounded_by_max_cycles_and_step_budget() {
        let now = Instant::now();
        let mut edges = Vec::new();
        for i in 1u64..=20 {
            for j in 1u64..=20 {
                if i != j {
                    edges.push(((i, j), now));
                }
            }
        }
        let start = Instant::now();
        let cycles = find_elementary_cycles(&edges);
        assert!(!cycles.is_empty());
        assert!(cycles.len() <= MAX_REPORTED_CYCLES);
        assert!(start.elapsed() < std::time::Duration::from_millis(200));
    }
}
