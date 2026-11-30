#![forbid(unsafe_code)]

//! Explicit [`ActorSystem`] container, [`SystemBuilder`], [`SpawnOptions`],
//! logical `Ref` directory, `begin_call`, and graceful shutdown (`L0.4`).
//!
//! Strictly adheres to `DESIGN.md` redline #4: zero process-wide global
//! singletons — multiple isolated `ActorSystem` instances can coexist freely.

use std::any::TypeId;
use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, VecDeque};
use std::hash::{Hash, Hasher};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arc_swap::ArcSwapOption;
use tokio::runtime::Handle;
use tokio::sync::Notify;

use crate::addr::{Addr, NodeName, Pid, Ref, ShardId, parse_ref};
use crate::call::{CallSlotPool, SlotOutcome};
use crate::diagnostics::{
    ActorInspectReport, ActorStatsSnapshot, DeadlockCycle, DiagnosticsState, InspectError,
    ObserverHook, SystemStatsSnapshot,
};
use crate::error::{
    CallFailure, ParseNodeNameError, ParseRefError, SendError, ShutdownError, SpawnError,
    StopReason,
};
use crate::handle::{
    ActorPid, ActorRef, CallCompletion, CallHandle, EndpointBox, FastTarget, IntoTarget,
    ProcessEndpoint,
};
use crate::mailbox::MailboxItem;
use crate::pinned::{PinnedShardMetrics, PinnedShards};
use crate::process::{ProcessRuntime, SharedProcess, panic_payload_to_string};
use crate::registry::{ErasedProcess, PidRegistry};
use crate::remote::{
    RemoteLinkError, RemoteLinkHandle, RemoteLinkProxy, RemoteMonitorHandle, RemoteMonitorProxy,
    RemoteObserver,
};
use crate::scheduler::{SharedExecutor, SyncTurnGuard};
use crate::supervision::{
    AddLinkError, DEFAULT_MAX_LINKS, DEFAULT_MAX_MONITORS, DEFAULT_SHUTDOWN_TIMEOUT,
    MailboxRestartPolicy, ParentChildLink, RestartPolicy,
};
use crate::timer::ShardedTimers;
use crate::traits::{
    Actor, ActorCtxState, AsyncReplyOk, AsyncReplyReject, Down, Factory, LocalAsyncReplyOk,
    LocalAsyncReplyReject, MonitorRef, PackAsyncEnvelope, PackEnvelope, PackLocalAsyncEnvelope,
    ReplyOk, ReplyReject, Signal,
};

/// Default bounded business mailbox capacity per actor.
pub const DEFAULT_MAILBOX_CAPACITY: usize = 256;

/// Default bounded `CallSlotPool` idle cache size per `ActorSystem`.
pub const DEFAULT_CALL_SLOT_POOL_CAPACITY: usize = 4096;

/// Default bounded concurrent `ctx.request` / `ctx.pipe` operations per actor.
pub const DEFAULT_MAX_INFLIGHT_REQUESTS: usize = 1024;

/// Configuration options when spawning an actor.
#[derive(Clone, Debug)]
pub struct SpawnOptions {
    /// Optional logical path segment (joined with parent's path if spawned as a child).
    pub name: Option<String>,
    /// Bounded business mailbox capacity (default: 256).
    pub mailbox_capacity: usize,
    /// Maximum concurrent `ctx.request` / `ctx.pipe` operations (default: 1024).
    pub max_inflight_requests: usize,
    /// Supervision restart policy when spawned as a child (default: `Permanent`).
    pub restart_policy: RestartPolicy,
    /// Mailbox handling policy across supervised restarts (default: `DropMailbox`).
    pub mailbox_restart_policy: MailboxRestartPolicy,
    /// Per-child graceful shutdown deadline before marking `Unresponsive` (default: 5s).
    pub shutdown_timeout: Duration,
    /// Bounded outbound `ctx.monitor` quota per actor (default: 1024).
    pub max_monitors: usize,
    /// Bounded bidirectional `ctx.link` quota per actor (default: 1024).
    pub max_links: usize,
}

impl Default for SpawnOptions {
    fn default() -> Self {
        Self {
            name: None,
            mailbox_capacity: DEFAULT_MAILBOX_CAPACITY,
            max_inflight_requests: DEFAULT_MAX_INFLIGHT_REQUESTS,
            restart_policy: RestartPolicy::Permanent,
            mailbox_restart_policy: MailboxRestartPolicy::DropMailbox,
            shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT,
            max_monitors: DEFAULT_MAX_MONITORS,
            max_links: DEFAULT_MAX_LINKS,
        }
    }
}

impl SpawnOptions {
    /// Creates default [`SpawnOptions`].
    #[inline]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the logical actor name / path segment.
    #[inline]
    #[must_use]
    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Sets the bounded business mailbox capacity (clamped to `>= 1`).
    #[inline]
    #[must_use]
    pub fn with_mailbox_capacity(mut self, capacity: usize) -> Self {
        self.mailbox_capacity = capacity.max(1);
        self
    }

    /// Sets the bounded maximum in-flight `ctx.request` / `ctx.pipe` quota.
    #[inline]
    #[must_use]
    pub fn with_max_inflight_requests(mut self, limit: usize) -> Self {
        self.max_inflight_requests = limit.max(1);
        self
    }

    /// Sets the child restart policy (`Permanent`, `Transient`, or `Temporary`).
    #[inline]
    #[must_use]
    pub const fn with_restart_policy(mut self, policy: RestartPolicy) -> Self {
        self.restart_policy = policy;
        self
    }

    /// Sets the mailbox handling policy across supervised restarts (`DropMailbox` or `PreserveRef`).
    #[inline]
    #[must_use]
    pub const fn with_mailbox_restart_policy(mut self, policy: MailboxRestartPolicy) -> Self {
        self.mailbox_restart_policy = policy;
        self
    }

    /// Sets the child graceful shutdown timeout before freezing as `Unresponsive`.
    #[inline]
    #[must_use]
    pub const fn with_shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = timeout;
        self
    }

    /// Sets the bounded outbound `ctx.monitor` quota (clamped to `>= 1`).
    #[inline]
    #[must_use]
    pub fn with_max_monitors(mut self, limit: usize) -> Self {
        self.max_monitors = limit.max(1);
        self
    }

    /// Sets the bounded bidirectional `ctx.link` quota (clamped to `>= 1`).
    #[inline]
    #[must_use]
    pub fn with_max_links(mut self, limit: usize) -> Self {
        self.max_links = limit.max(1);
        self
    }
}

/// Builder for configuring and creating an [`ActorSystem`].
pub struct SystemBuilder {
    node_name: NodeName,
    worker_count: Option<usize>,
    pinned_shards: usize,
    call_slot_pool_capacity: usize,
    runtime_handle: Option<Handle>,
    diagnostics_timing: bool,
    observer_hook: Option<Arc<dyn ObserverHook>>,
}

impl std::fmt::Debug for SystemBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SystemBuilder")
            .field("node_name", &self.node_name)
            .field("worker_count", &self.worker_count)
            .field("pinned_shards", &self.pinned_shards)
            .field("call_slot_pool_capacity", &self.call_slot_pool_capacity)
            .field("diagnostics_timing", &self.diagnostics_timing)
            .field("has_observer_hook", &self.observer_hook.is_some())
            .finish_non_exhaustive()
    }
}

impl SystemBuilder {
    fn new(node_name: NodeName) -> Self {
        Self {
            node_name,
            worker_count: None,
            pinned_shards: 0,
            call_slot_pool_capacity: DEFAULT_CALL_SLOT_POOL_CAPACITY,
            runtime_handle: None,
            diagnostics_timing: false,
            observer_hook: None,
        }
    }

    /// Sets the number of Tier A hot worker tasks (and timer shards).
    #[inline]
    #[must_use]
    pub fn worker_count(mut self, count: usize) -> Self {
        self.worker_count = Some(count.max(1));
        self
    }

    /// Sets the number of Tier B (`Pinned`) CPU-pinned OS thread shards (default: `0`).
    #[inline]
    #[must_use]
    pub fn pinned_shards(mut self, count: usize) -> Self {
        self.pinned_shards = count;
        self
    }

    /// Sets the bounded idle capacity of the `CallSlotPool`.
    #[inline]
    #[must_use]
    pub fn call_slot_pool_capacity(mut self, capacity: usize) -> Self {
        self.call_slot_pool_capacity = capacity;
        self
    }

    /// Explicitly binds the Tokio runtime [`Handle`] instead of using `Handle::current()`.
    #[inline]
    #[must_use]
    pub fn runtime_handle(mut self, handle: Handle) -> Self {
        self.runtime_handle = Some(handle);
        self
    }

    /// Enables or disables hot-path per-turn latency timing (default: `false` = zero timing overhead).
    #[inline]
    #[must_use]
    pub const fn diagnostics_timing(mut self, enabled: bool) -> Self {
        self.diagnostics_timing = enabled;
        self
    }

    /// Installs an explicit per-system [`ObserverHook`] (e.g. `taozi-observer::TracingObserver`).
    #[inline]
    #[must_use]
    pub fn observer_hook(mut self, hook: Arc<dyn ObserverHook>) -> Self {
        self.observer_hook = Some(hook);
        self
    }

    /// Builds and starts the [`ActorSystem`] on the configured (or current) Tokio runtime.
    ///
    /// # Panics
    ///
    /// Panics if neither [`Self::runtime_handle`] was set nor a Tokio runtime is
    /// active on the calling thread.
    pub fn build(self) -> ActorSystem {
        let rt = self.runtime_handle.unwrap_or_else(Handle::current);
        let workers = self.worker_count.unwrap_or_else(|| {
            std::thread::available_parallelism().map_or(2, std::num::NonZeroUsize::get)
        });

        let system_id = next_system_id();
        let boot_id = generate_boot_id();
        let executor = SharedExecutor::start(&rt, workers);
        let timers = ShardedTimers::start(&rt, workers);
        let pinned = PinnedShards::start(system_id, self.pinned_shards);
        let diagnostics = DiagnosticsState::new(self.diagnostics_timing, self.observer_hook);

        let inner = Arc::new(SystemInner {
            system_id,
            node_name: self.node_name,
            boot_id,
            registry: PidRegistry::new(),
            refs: RwLock::new(HashMap::new()),
            ref_swap_notify: Notify::new(),
            next_monitor_id: AtomicU64::new(1),
            next_remote_link_token: AtomicU64::new(1),
            executor,
            pinned,
            timers,
            call_pool: CallSlotPool::new(self.call_slot_pool_capacity),
            diagnostics,
            remote_observer: ArcSwapOption::empty(),
            shutting_down: AtomicBool::new(false),
            active_actors: AtomicUsize::new(0),
            all_stopped_notify: Notify::new(),
            shutdown_lock: Mutex::new(()),
        });

        ActorSystem { inner }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PathEntry {
    Reserved,
    Bound(u64),
    Unresponsive,
}

pub(crate) type WeakSystemInner = Weak<SystemInner>;

pub(crate) struct SystemInner {
    pub(crate) system_id: u64,
    pub(crate) node_name: NodeName,
    pub(crate) boot_id: [u8; 16],
    pub(crate) registry: PidRegistry,
    refs: RwLock<HashMap<Arc<str>, PathEntry>>,
    ref_swap_notify: Notify,
    next_monitor_id: AtomicU64,
    next_remote_link_token: AtomicU64,
    pub(crate) executor: Arc<SharedExecutor>,
    pub(crate) pinned: PinnedShards,
    pub(crate) timers: ShardedTimers,
    pub(crate) call_pool: CallSlotPool,
    pub(crate) diagnostics: DiagnosticsState,
    remote_observer: ArcSwapOption<Arc<dyn RemoteObserver>>,
    shutting_down: AtomicBool,
    active_actors: AtomicUsize,
    all_stopped_notify: Notify,
    shutdown_lock: Mutex<()>,
}

impl SystemInner {
    #[inline]
    pub(crate) fn remote_observer(&self) -> Option<Arc<dyn RemoteObserver>> {
        self.remote_observer
            .load()
            .as_ref()
            .map(|boxed| Arc::clone(boxed.as_ref()))
    }

    #[inline]
    pub(crate) fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn next_monitor_ref(&self) -> MonitorRef {
        MonitorRef(self.next_monitor_id.fetch_add(1, Ordering::Relaxed))
    }

    #[inline]
    pub(crate) fn increment_active_actors(&self) {
        self.active_actors.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn bind_published_path(&self, path: Option<&Arc<str>>, id: u64) {
        if let Some(p) = path {
            let mut refs = self
                .refs
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if refs.get(p).copied() == Some(PathEntry::Reserved) {
                refs.insert(Arc::clone(p), PathEntry::Bound(id));
            }
        }
    }

    /// Atomically swaps `refs[path]` from `Bound(old_id)` to `Bound(new_id)`, removes
    /// `old_id` from `PidRegistry`, and wakes all `ActorRef` callers retrying on `ClosedForRefSwap`.
    pub(crate) fn swap_ref_path(&self, path: Option<&Arc<str>>, old_id: u64, new_id: u64) {
        if let Some(p) = path {
            let mut refs = self
                .refs
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if refs.get(p).copied() != Some(PathEntry::Unresponsive) {
                refs.insert(Arc::clone(p), PathEntry::Bound(new_id));
            }
        }
        let removed = self.registry.remove(old_id);
        drop(removed);
        self.ref_swap_notify.notify_waiters();
    }

    /// Releases a `ClosedForRefSwap` placeholder when a supervisor decides not to
    /// restart (or replacement startup failed).
    pub(crate) fn finish_ref_swap_abort(&self, path: Option<&str>, old_id: u64) {
        self.unregister_process(old_id, path);
        self.ref_swap_notify.notify_waiters();
    }

    /// Waits asynchronously until `refs[path]` changes away from `old_id` or the
    /// system begins shutting down (zero lost wakeups via `notified().enable()`).
    pub(crate) async fn wait_ref_swap_change(&self, path: &str, old_id: u64) {
        let notified = self.ref_swap_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.is_shutting_down() || self.lookup_ref_id(path) != Some(old_id) {
            return;
        }
        notified.await;
    }

    /// Atomically revokes routing, freezes `path` as `PathEntry::Unresponsive` so no
    /// new incarnation can race for underlying resources, and fails pending calls on `proc`.
    pub(crate) fn mark_unresponsive(
        &self,
        id: u64,
        path: Option<&str>,
        proc: &dyn ErasedProcess,
    ) {
        if let Some(p) = path {
            let mut refs = self
                .refs
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            refs.insert(Arc::from(p), PathEntry::Unresponsive);
        }
        let removed = self.registry.remove(id);
        drop(removed);
        self.ref_swap_notify.notify_waiters();
        proc.mark_unresponsive();
    }

    pub(crate) fn lookup_ref_id(&self, path: &str) -> Option<u64> {
        let guard = self
            .refs
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match guard.get(path).copied() {
            Some(PathEntry::Bound(id)) => Some(id),
            _ => None,
        }
    }

    pub(crate) fn unregister_process(&self, id: u64, path: Option<&str>) {
        if let Some(p) = path {
            let mut guard = self
                .refs
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.get(p).copied() == Some(PathEntry::Bound(id)) {
                guard.remove(p);
            }
        }
        let removed = self.registry.remove(id);
        drop(removed);
    }

    pub(crate) fn on_actor_terminated(&self) {
        if self.active_actors.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.all_stopped_notify.notify_waiters();
        }
    }

    pub(crate) fn reserve_path(
        &self,
        parent_path: Option<&str>,
        name: Option<&str>,
    ) -> Result<Option<Arc<str>>, SpawnError> {
        let Some(name) = name else {
            return Ok(None);
        };
        let validated = if let Some(pp) = parent_path {
            Ref::local(pp)?.child(name)?
        } else {
            Ref::local(name)?
        };
        let arc_path = Arc::clone(validated.path_arc());
        let mut refs = self
            .refs
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match refs.get(&arc_path).copied() {
            Some(PathEntry::Unresponsive) => {
                return Err(SpawnError::PathUnresponsive(arc_path.to_string()));
            }
            Some(PathEntry::Reserved | PathEntry::Bound(_)) => {
                return Err(SpawnError::DuplicatePath(arc_path.to_string()));
            }
            None => {}
        }
        refs.insert(Arc::clone(&arc_path), PathEntry::Reserved);
        Ok(Some(arc_path))
    }

    pub(crate) fn release_reserved_path(&self, path: Option<&Arc<str>>) {
        if let Some(p) = path {
            let mut refs = self
                .refs
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if refs.get(p).copied() == Some(PathEntry::Reserved) {
                refs.remove(p);
            }
        }
    }

    /// Spawns a Tier A (`Shared`) actor synchronously on the current stack inside
    /// a `SyncTurnGuard` (safe inside `current_thread` Tokio runtimes without deadlocking).
    pub(crate) fn spawn_shared_inline<A, F>(
        self: &Arc<Self>,
        parent: Option<Pid>,
        parent_path: Option<&str>,
        mut factory: F,
        opts: &SpawnOptions,
    ) -> Result<ActorPid<A>, SpawnError>
    where
        A: Actor + Send,
        F: Factory<A>,
    {
        if self.is_shutting_down() {
            return Err(SpawnError::SystemShutdown);
        }
        let full_path = self.reserve_path(parent_path, opts.name.as_deref())?;
        let (actor_pid, _) = self.spawn_shared_core(
            parent,
            None,
            full_path.as_ref(),
            None,
            None,
            0,
            || factory.create(),
            opts,
        )?;
        Ok(actor_pid)
    }

    /// Core Tier A (`Shared`) incarnation initializer shared by top-level `spawn`,
    /// supervised `spawn_child`, and `SharedRestarter` restarts (including `PreserveRef` swap).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn_shared_core<A, F>(
        self: &Arc<Self>,
        parent: Option<Pid>,
        parent_link: Option<ParentChildLink>,
        full_path: Option<&Arc<str>>,
        old_id_for_swap: Option<u64>,
        preserved: Option<VecDeque<MailboxItem<A>>>,
        restart_count: u64,
        create_actor: F,
        opts: &SpawnOptions,
    ) -> Result<(ActorPid<A>, Arc<SharedProcess<A>>), SpawnError>
    where
        A: Actor + Send,
        F: FnOnce() -> A,
    {
        if self.is_shutting_down() {
            if let Some(items) = preserved {
                crate::process::discard_preserved_items::<A>(
                    Box::new(items),
                    &StopReason::Shutdown,
                );
            }
            if old_id_for_swap.is_none() {
                self.release_reserved_path(full_path);
            }
            return Err(SpawnError::SystemShutdown);
        }

        // Construct actor instance via Factory inside `catch_unwind`.
        let mut actor = match catch_unwind(AssertUnwindSafe(create_actor)) {
            Ok(a) => a,
            Err(payload) => {
                let msg = panic_payload_to_string(&*payload);
                if let Some(items) = preserved {
                    crate::process::discard_preserved_items::<A>(
                        Box::new(items),
                        &StopReason::Panicked(msg.clone()),
                    );
                }
                if old_id_for_swap.is_none() {
                    self.release_reserved_path(full_path);
                }
                return Err(SpawnError::InitPanicked(msg));
            }
        };

        let id = self.registry.alloc_id();
        let pid = Pid::new(self.node_name.clone(), self.boot_id, id, None);
        let process = SharedProcess::<A>::new(
            pid.clone(),
            full_path.cloned(),
            parent,
            parent_link,
            Arc::downgrade(self),
            self.diagnostics.flags(),
            restart_count,
            opts,
        );
        if let Some(items) = preserved {
            process.prepend_preserved(items);
        }

        let erased: Arc<dyn ErasedProcess> = Arc::clone(&process) as Arc<dyn ErasedProcess>;
        self.registry.insert_unpublished(id, erased);

        // Execute `Actor::on_start` inline inside a nested `SyncTurnGuard` (0 OS blocking).
        let mut ctx_state = ActorCtxState::with_runtime(
            pid.clone(),
            None,
            Arc::clone(&process) as Arc<dyn ProcessRuntime<A>>,
        );
        let start_res = {
            let _guard = SyncTurnGuard::enter(&pid);
            catch_unwind(AssertUnwindSafe(|| actor.on_start(&mut ctx_state.as_ctx())))
        };

        match start_res {
            Ok(Ok(())) => {
                process.install_actor(actor);
                self.active_actors.fetch_add(1, Ordering::AcqRel);
                let _ = self.registry.publish(id);
                if let Some(old_id) = old_id_for_swap {
                    self.swap_ref_path(full_path, old_id, id);
                } else {
                    self.bind_published_path(full_path, id);
                }
                self.diagnostics
                    .record_spawn(&pid, full_path.map(Arc::as_ref), A::name());

                if ctx_state.stop_requested {
                    process.request_stop(StopReason::Normal);
                } else if self.is_shutting_down() {
                    // Close TOCTOU window if `shutdown()` ran `snapshot_all()` before `publish(id)`.
                    process.request_stop(StopReason::Shutdown);
                }
                process.finish_startup();

                let fast =
                    FastTarget::Shared(Arc::downgrade(&process) as Weak<dyn ProcessEndpoint<A>>);
                Ok((ActorPid::from_parts(pid, Arc::downgrade(self), fast), process))
            }
            Ok(Err(fault)) => {
                let msg = format!("{fault:?}");
                let reason = StopReason::Fault(msg.clone());
                let _ = catch_unwind(AssertUnwindSafe(|| drop(actor)));
                process.abort_startup(&reason);
                if old_id_for_swap.is_none() {
                    self.release_reserved_path(full_path);
                }
                let _ = self.registry.remove(id);
                Err(SpawnError::InitFailed(msg))
            }
            Err(payload) => {
                let msg = panic_payload_to_string(&*payload);
                let reason = StopReason::Panicked(msg.clone());
                let _ = catch_unwind(AssertUnwindSafe(|| drop(actor)));
                process.abort_startup(&reason);
                if old_id_for_swap.is_none() {
                    self.release_reserved_path(full_path);
                }
                let _ = self.registry.remove(id);
                Err(SpawnError::InitPanicked(msg))
            }
        }
    }
}

/// Explicit, isolated container owning an actor runtime instance.
#[derive(Clone)]
pub struct ActorSystem {
    inner: Arc<SystemInner>,
}

impl std::fmt::Debug for ActorSystem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActorSystem")
            .field("node_name", &self.inner.node_name)
            .field("live_actors", &self.live_actor_count())
            .finish()
    }
}

impl ActorSystem {
    /// Creates a [`SystemBuilder`] with an already validated [`NodeName`].
    #[inline]
    pub fn builder(name: NodeName) -> SystemBuilder {
        SystemBuilder::new(name)
    }

    /// Validates `name` and creates a [`SystemBuilder`].
    ///
    /// # Errors
    ///
    /// Returns [`ParseNodeNameError`] if `name` is invalid.
    #[inline]
    pub fn try_builder(name: impl AsRef<str>) -> Result<SystemBuilder, ParseNodeNameError> {
        Ok(SystemBuilder::new(NodeName::try_new(name)?))
    }

    /// Creates a default local [`ActorSystem`] named `"local"` using the current
    /// Tokio runtime (no hidden global singletons — each call builds an isolated system).
    #[inline]
    #[allow(clippy::missing_panics_doc)]
    pub fn local() -> Self {
        SystemBuilder::new(NodeName::try_new("local").expect("static valid node name")).build()
    }

    /// Validates `name` and builds an [`ActorSystem`] with default settings.
    ///
    /// # Errors
    ///
    /// Returns [`ParseNodeNameError`] if `name` is invalid.
    #[inline]
    pub fn try_new(name: impl AsRef<str>) -> Result<Self, ParseNodeNameError> {
        Ok(Self::try_builder(name)?.build())
    }

    /// Returns this system's [`NodeName`].
    #[inline]
    pub fn node_name(&self) -> &NodeName {
        &self.inner.node_name
    }

    /// Returns this system's per-boot unique 128-bit identifier.
    #[inline]
    pub fn boot_id(&self) -> [u8; 16] {
        self.inner.boot_id
    }

    /// Returns a clone of the Tokio runtime [`Handle`] backing this system.
    #[inline]
    pub fn runtime_handle(&self) -> Handle {
        self.inner.executor.rt().clone()
    }

    /// Returns the number of currently active actors in this system.
    #[inline]
    pub fn live_actor_count(&self) -> usize {
        self.inner.active_actors.load(Ordering::Acquire)
    }

    /// Returns the configured number of Tier B (`Pinned`) shards in this system.
    #[inline]
    pub fn pinned_shard_count(&self) -> usize {
        self.inner.pinned.shard_count()
    }

    /// Returns lightweight diagnostic metrics for the specified Tier B (`Pinned`) shard.
    #[inline]
    pub fn pinned_shard_metrics(&self, shard: ShardId) -> Option<PinnedShardMetrics> {
        self.inner.pinned.metrics(shard)
    }

    /// Spawns a Tier A (`Shared`) actor onto the elastic work-stealing pool.
    ///
    /// # Errors
    ///
    /// Returns [`SpawnError`] if shutting down, path invalid/duplicated, or
    /// `Actor::on_start` fails or panics.
    #[allow(
        unknown_lints,
        clippy::unused_async,
        clippy::unused_async_trait_impl,
        clippy::needless_pass_by_value
    )]
    pub async fn spawn<A, F>(
        &self,
        factory: F,
        opts: SpawnOptions,
    ) -> Result<ActorPid<A>, SpawnError>
    where
        A: Actor + Send,
        F: Factory<A>,
    {
        self.inner.spawn_shared_inline(None, None, factory, &opts)
    }

    /// Convenience shorthand to spawn a single Tier A (`Shared`) actor value with
    /// default [`SpawnOptions`] (no factory closure boilerplate needed).
    ///
    /// # Errors
    ///
    /// Returns [`SpawnError`] if shutting down or `Actor::on_start` fails or panics.
    #[allow(unknown_lints, clippy::unused_async, clippy::unused_async_trait_impl)]
    pub async fn spawn_actor<A>(&self, actor: A) -> Result<ActorPid<A>, SpawnError>
    where
        A: Actor + Send,
    {
        let opts = SpawnOptions::new();
        let (pid, _) = self.inner.spawn_shared_core(
            None,
            None,
            None,
            None,
            None,
            0,
            move || actor,
            &opts,
        )?;
        Ok(pid)
    }

    /// Convenience shorthand to spawn a [`Default`] Tier A (`Shared`) actor with
    /// default [`SpawnOptions`].
    ///
    /// # Errors
    ///
    /// Returns [`SpawnError`] if shutting down or `Actor::on_start` fails or panics.
    pub async fn spawn_default<A>(&self) -> Result<ActorPid<A>, SpawnError>
    where
        A: Actor + Send + Default,
    {
        self.spawn_actor(A::default()).await
    }

    /// Convenience shorthand to spawn a named Tier A (`Shared`) actor value with
    /// default [`SpawnOptions`].
    ///
    /// # Errors
    ///
    /// Returns [`SpawnError`] if shutting down, `name` is invalid/duplicated, or
    /// `Actor::on_start` fails or panics.
    #[allow(unknown_lints, clippy::unused_async, clippy::unused_async_trait_impl)]
    pub async fn spawn_named<A>(
        &self,
        name: impl Into<String>,
        actor: A,
    ) -> Result<ActorPid<A>, SpawnError>
    where
        A: Actor + Send,
    {
        if self.inner.is_shutting_down() {
            return Err(SpawnError::SystemShutdown);
        }
        let opts = SpawnOptions::new().with_name(name);
        let full_path = self.inner.reserve_path(None, opts.name.as_deref())?;
        let (pid, _) = self.inner.spawn_shared_core(
            None,
            None,
            full_path.as_ref(),
            None,
            None,
            0,
            move || actor,
            &opts,
        )?;
        Ok(pid)
    }

    /// Spawns a Tier B (`Pinned`) actor onto the specified CPU-pinned shard.
    ///
    /// `A` does **not** require `Send` (e.g. it may hold `Rc<RefCell<...>>`);
    /// only the factory `F: Factory<A>` is sent to construct `A` directly on the
    /// target shard thread.
    ///
    /// # Errors
    ///
    /// Returns [`SpawnError`] if shutting down, `shard` does not exist, path is
    /// invalid/duplicated, or `Actor::on_start` fails or panics.
    pub async fn spawn_pinned<A, F>(
        &self,
        shard: ShardId,
        factory: F,
        opts: SpawnOptions,
    ) -> Result<ActorPid<A>, SpawnError>
    where
        A: Actor,
        F: Factory<A>,
    {
        crate::pinned::spawn_pinned(&self.inner, shard, factory, opts).await
    }

    /// Deterministically hashes `key` to one of the configured Tier B (`Pinned`)
    /// shards and spawns the actor onto that shard.
    ///
    /// # Errors
    ///
    /// Returns [`SpawnError::InvalidShard`] if `pinned_shards == 0`, or any error
    /// returned by [`Self::spawn_pinned`].
    pub async fn spawn_sharded<A, F, K>(
        &self,
        key: &K,
        factory: F,
        opts: SpawnOptions,
    ) -> Result<ActorPid<A>, SpawnError>
    where
        A: Actor,
        F: Factory<A>,
        K: Hash + ?Sized,
    {
        let count = self.inner.pinned.shard_count();
        if count == 0 {
            return Err(SpawnError::InvalidShard(ShardId(0)));
        }
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        let hash = hasher.finish();
        #[allow(clippy::cast_possible_truncation)]
        let shard_idx = (hash % (count as u64)) as u16;
        self.spawn_pinned(ShardId(shard_idx), factory, opts).await
    }

    /// Parses `path` and constructs a typed logical [`ActorRef<A>`] bound to this system.
    ///
    /// # Errors
    ///
    /// Returns [`ParseRefError`] if `path` fails strict validation.
    pub fn actor_ref<A: Actor>(&self, path: &str) -> Result<ActorRef<A>, ParseRefError> {
        let addr = parse_ref(path)?;
        Ok(ActorRef::from_parts(addr, Arc::downgrade(&self.inner)))
    }

    /// Resolves a local logical [`Ref`] to its currently live [`ActorPid<A>`],
    /// working uniformly for both Tier A (`Send`) and Tier B (`!Send`) actors.
    pub fn resolve_ref<A: Actor>(&self, addr: &Ref) -> Option<ActorPid<A>> {
        if addr.node().is_some_and(|n| n != &self.inner.node_name) {
            return None;
        }
        let id = self.inner.lookup_ref_id(addr.path())?;
        let erased = self.inner.registry.get_typed(id, TypeId::of::<A>())?;
        let boxed = erased.as_endpoint_box().downcast::<EndpointBox<A>>().ok()?;
        Some(ActorPid::from_parts(
            boxed.pid.clone(),
            Arc::downgrade(&self.inner),
            boxed.fast_target.clone(),
        ))
    }

    /// Resolves a local physical [`Pid`] to its currently live typed [`ActorPid<A>`],
    /// verifying `node`, `boot_id`, published state, and exact `TypeId::<A>()`.
    pub fn resolve_pid<A: Actor>(&self, pid: &Pid) -> Option<ActorPid<A>> {
        if pid.node != self.inner.node_name || pid.boot_id != self.inner.boot_id {
            return None;
        }
        let erased = self.inner.registry.get_typed(pid.id, TypeId::of::<A>())?;
        let boxed = erased.as_endpoint_box().downcast::<EndpointBox<A>>().ok()?;
        Some(ActorPid::from_parts(
            boxed.pid.clone(),
            Arc::downgrade(&self.inner),
            boxed.fast_target.clone(),
        ))
    }

    /// Looks up the untyped live [`Pid`] currently bound to a local logical [`Ref`].
    pub fn lookup_ref_pid(&self, addr: &Ref) -> Option<Pid> {
        if addr.node().is_some_and(|n| n != &self.inner.node_name) {
            return None;
        }
        let id = self.inner.lookup_ref_id(addr.path())?;
        let erased = self.inner.registry.get(id)?;
        erased.process_pid()
    }

    /// Returns `true` if `pid` refers to a currently live published actor on this system.
    #[inline]
    pub fn is_pid_alive(&self, pid: &Pid) -> bool {
        pid.node == self.inner.node_name
            && pid.boot_id == self.inner.boot_id
            && self.inner.registry.get(pid.id).is_some()
    }

    /// Requests termination of a local actor identified by `pid` with `reason`
    /// via its isolated `sys_queue`.
    ///
    /// Returns `true` if `pid` belonged to this system incarnation and was found.
    pub fn stop_pid(&self, pid: &Pid, reason: StopReason) -> bool {
        if pid.node != self.inner.node_name || pid.boot_id != self.inner.boot_id {
            return false;
        }
        let Some(proc) = self.inner.registry.get_for_observe(pid.id) else {
            return false;
        };
        proc.stop(reason);
        true
    }

    /// Non-blocking gateway fire-and-forget send carrying an optional remote
    /// `sender` address (surfaces via `ctx.sender()` on the receiving actor).
    ///
    /// # Errors
    ///
    /// Returns [`SendError<M>`] (preserving `msg`) if enqueue fails immediately.
    pub fn send_from<A, M>(
        &self,
        target: impl IntoTarget<A>,
        msg: M,
        sender: Option<Addr>,
    ) -> Result<(), SendError<M>>
    where
        A: PackEnvelope<M>,
        M: Send + 'static,
    {
        if self.inner.is_shutting_down() {
            return Err(SendError::SystemShutdown(msg));
        }
        target
            .try_send_with_addr(msg, None, sender)
            .map_err(|(err, _)| err)
    }

    /// Non-blocking gateway fire-and-forget send targeting an [`AsyncMessage<M>`](crate::AsyncMessage)
    /// handler and carrying an optional remote `sender`.
    ///
    /// # Errors
    ///
    /// Returns [`SendError<M>`] if enqueue fails immediately.
    pub fn send_async_from<A, M>(
        &self,
        target: impl IntoTarget<A>,
        msg: M,
        sender: Option<Addr>,
    ) -> Result<(), SendError<M>>
    where
        A: PackAsyncEnvelope<M>,
        M: Send + 'static,
    {
        if self.inner.is_shutting_down() {
            return Err(SendError::SystemShutdown(msg));
        }
        target
            .try_send_async_with_addr(msg, None, sender)
            .map_err(|(err, _)| err)
    }

    /// Non-blocking gateway fire-and-forget send targeting a
    /// [`LocalAsyncMessage<M>`](crate::LocalAsyncMessage) handler on a Tier B actor.
    ///
    /// # Errors
    ///
    /// Returns [`SendError<M>`] if enqueue fails immediately.
    pub fn send_local_async_from<A, M>(
        &self,
        target: impl IntoTarget<A>,
        msg: M,
        sender: Option<Addr>,
    ) -> Result<(), SendError<M>>
    where
        A: PackLocalAsyncEnvelope<M>,
        M: Send + 'static,
    {
        if self.inner.is_shutting_down() {
            return Err(SendError::SystemShutdown(msg));
        }
        target
            .try_send_local_async_with_addr(msg, None, sender)
            .map_err(|(err, _)| err)
    }

    /// Synchronous wire-order mailbox admission for protocol gateways (e.g.
    /// cluster inbox streams and Erlang `$gen_call` bridges).
    ///
    /// Synchronously resolves `target`, allocates a pooled `RawCallSlot`, and
    /// enqueues `msg` without blocking the caller; invokes `on_complete` strictly
    /// outside all runtime locks when the reply arrives, fails, or hits `deadline`.
    ///
    /// # Errors
    ///
    /// Returns [`SendError<M>`] (preserving `msg`) if enqueue fails immediately.
    pub fn begin_call<A, M, F>(
        &self,
        target: impl IntoTarget<A>,
        msg: M,
        deadline: Option<Instant>,
        on_complete: F,
    ) -> Result<CallHandle, SendError<M>>
    where
        A: PackEnvelope<M>,
        M: Send + 'static,
        F: FnOnce(CallCompletion<ReplyOk<A, M>, ReplyReject<A, M>>) + Send + 'static,
    {
        if self.inner.is_shutting_down() {
            return Err(SendError::SystemShutdown(msg));
        }
        let (call_fut, raw_reply) = self
            .inner
            .call_pool
            .alloc::<ReplyOk<A, M>, ReplyReject<A, M>>();
        let sender = crate::scheduler::current_actor_id_and_shard();
        if let Err((err, returned_reply)) =
            target.try_send_with_reply(msg, Some(raw_reply), sender)
        {
            drop(call_fut);
            drop(returned_reply);
            return Err(err);
        }
        Ok(self.spawn_call_watcher(call_fut, deadline, on_complete))
    }

    /// Synchronous wire-order `begin_call` carrying an explicit remote `sender` address.
    ///
    /// # Errors
    ///
    /// Returns [`SendError<M>`] (preserving `msg`) if enqueue fails immediately.
    pub fn begin_call_from<A, M, F>(
        &self,
        target: impl IntoTarget<A>,
        msg: M,
        sender: Option<Addr>,
        deadline: Option<Instant>,
        on_complete: F,
    ) -> Result<CallHandle, SendError<M>>
    where
        A: PackEnvelope<M>,
        M: Send + 'static,
        F: FnOnce(CallCompletion<ReplyOk<A, M>, ReplyReject<A, M>>) + Send + 'static,
    {
        if self.inner.is_shutting_down() {
            return Err(SendError::SystemShutdown(msg));
        }
        let (call_fut, raw_reply) = self
            .inner
            .call_pool
            .alloc::<ReplyOk<A, M>, ReplyReject<A, M>>();
        if let Err((err, returned_reply)) =
            target.try_send_with_addr(msg, Some(raw_reply), sender)
        {
            drop(call_fut);
            drop(returned_reply);
            return Err(err);
        }
        Ok(self.spawn_call_watcher(call_fut, deadline, on_complete))
    }

    /// Synchronous wire-order `begin_call` targeting an [`AsyncMessage<M>`](crate::AsyncMessage)
    /// handler with an optional remote `sender`.
    ///
    /// # Errors
    ///
    /// Returns [`SendError<M>`] if enqueue fails immediately.
    pub fn begin_call_async_from<A, M, F>(
        &self,
        target: impl IntoTarget<A>,
        msg: M,
        sender: Option<Addr>,
        deadline: Option<Instant>,
        on_complete: F,
    ) -> Result<CallHandle, SendError<M>>
    where
        A: PackAsyncEnvelope<M>,
        M: Send + 'static,
        F: FnOnce(CallCompletion<AsyncReplyOk<A, M>, AsyncReplyReject<A, M>>) + Send + 'static,
    {
        if self.inner.is_shutting_down() {
            return Err(SendError::SystemShutdown(msg));
        }
        let (call_fut, raw_reply) = self
            .inner
            .call_pool
            .alloc::<AsyncReplyOk<A, M>, AsyncReplyReject<A, M>>();
        if let Err((err, returned_reply)) =
            target.try_send_async_with_addr(msg, Some(raw_reply), sender)
        {
            drop(call_fut);
            drop(returned_reply);
            return Err(err);
        }
        Ok(self.spawn_call_watcher(call_fut, deadline, on_complete))
    }

    /// Synchronous wire-order `begin_call` targeting a
    /// [`LocalAsyncMessage<M>`](crate::LocalAsyncMessage) handler on a Tier B actor.
    ///
    /// # Errors
    ///
    /// Returns [`SendError<M>`] if enqueue fails immediately.
    pub fn begin_call_local_async_from<A, M, F>(
        &self,
        target: impl IntoTarget<A>,
        msg: M,
        sender: Option<Addr>,
        deadline: Option<Instant>,
        on_complete: F,
    ) -> Result<CallHandle, SendError<M>>
    where
        A: PackLocalAsyncEnvelope<M>,
        M: Send + 'static,
        F: FnOnce(CallCompletion<LocalAsyncReplyOk<A, M>, LocalAsyncReplyReject<A, M>>)
            + Send
            + 'static,
    {
        if self.inner.is_shutting_down() {
            return Err(SendError::SystemShutdown(msg));
        }
        let (call_fut, raw_reply) = self
            .inner
            .call_pool
            .alloc::<LocalAsyncReplyOk<A, M>, LocalAsyncReplyReject<A, M>>();
        if let Err((err, returned_reply)) =
            target.try_send_local_async_with_addr(msg, Some(raw_reply), sender)
        {
            drop(call_fut);
            drop(returned_reply);
            return Err(err);
        }
        Ok(self.spawn_call_watcher(call_fut, deadline, on_complete))
    }

    fn spawn_call_watcher<Ok, Reject, F>(
        &self,
        call_fut: crate::call::CallFuture<Ok, Reject>,
        deadline: Option<Instant>,
        on_complete: F,
    ) -> CallHandle
    where
        Ok: Send + 'static,
        Reject: Send + 'static,
        F: FnOnce(CallCompletion<Ok, Reject>) + Send + 'static,
    {
        let canceled = Arc::new(AtomicBool::new(false));
        let notify = Arc::new(Notify::new());
        let handle = CallHandle::new(Arc::clone(&canceled), Arc::clone(&notify));

        self.inner.executor.rt().spawn(async move {
            let cancel_wait = notify.notified();
            tokio::pin!(cancel_wait);
            cancel_wait.as_mut().enable();
            if canceled.load(Ordering::Acquire) {
                return;
            }

            let completion = if let Some(dl) = deadline {
                let remaining = dl.saturating_duration_since(Instant::now());
                tokio::select! {
                    biased;
                    () = cancel_wait => None,
                    outcome = call_fut => Some(slot_to_completion(outcome)),
                    () = tokio::time::sleep(remaining) => Some(CallCompletion::Timeout),
                }
            } else {
                tokio::select! {
                    biased;
                    () = cancel_wait => None,
                    outcome = call_fut => Some(slot_to_completion(outcome)),
                }
            };

            if let Some(comp) = completion
                && !canceled.load(Ordering::Acquire)
            {
                on_complete(comp);
            }
        });

        handle
    }

    /// Installs an explicit per-system [`RemoteObserver`] bridge (used by
    /// `taozi-cluster` / `taozi-erlang` to bridge cross-node `monitor`/`link`).
    pub fn set_remote_observer(&self, observer: Arc<dyn RemoteObserver>) {
        let prev = self.inner.remote_observer.swap(Some(Arc::new(observer)));
        drop(prev);
    }

    /// Removes any installed [`RemoteObserver`] bridge from this system.
    pub fn clear_remote_observer(&self) {
        let prev = self.inner.remote_observer.swap(None);
        drop(prev);
    }

    /// Enables or disables hot-path per-turn latency timing at runtime.
    ///
    /// When `false` (the default), hot message turns perform zero clock calls.
    #[inline]
    pub fn set_diagnostics_timing(&self, enabled: bool) {
        self.inner.diagnostics.set_timing_enabled(enabled);
    }

    /// Returns whether hot-path per-turn latency timing is currently enabled.
    #[inline]
    pub fn diagnostics_timing_enabled(&self) -> bool {
        self.inner.diagnostics.timing_enabled()
    }

    /// Installs or replaces this system's [`ObserverHook`] (e.g. `taozi-observer::TracingObserver`).
    pub fn set_observer_hook(&self, hook: Arc<dyn ObserverHook>) {
        self.inner.diagnostics.set_observer_hook(hook);
    }

    /// Removes any installed [`ObserverHook`] from this system.
    pub fn clear_observer_hook(&self) {
        self.inner.diagnostics.clear_observer_hook();
    }

    /// Captures a lock-separated read-side diagnostic snapshot of all live Tier A
    /// (`Shared`) and Tier B (`Pinned`) actors, mailbox watermarks, and supervision edges.
    pub fn stats_snapshot(&self) -> SystemStatsSnapshot {
        self.inner.diagnostics.collect_stats_snapshot(&self.inner)
    }

    /// Detects active synchronous actor-to-actor call wait cycles (deadlocks)
    /// across both Tier A and Tier B actors without locking any business mailbox.
    pub fn detect_deadlock_cycles(&self) -> Vec<DeadlockCycle> {
        self.inner
            .diagnostics
            .detect_deadlock_cycles(&self.inner.registry)
    }

    /// Inspects a live local actor's metrics and serial-boundary JSON state
    /// (`Actor::inspect`) by physical [`Pid`].
    ///
    /// Executes strictly inside the target actor's own serial turn (and on the
    /// owning Tier B pinned OS thread for `!Send` actors).
    ///
    /// # Errors
    ///
    /// Returns [`InspectError`] if the actor is not found, belongs to another node,
    /// stops/poisons before responding, or exceeds `timeout`.
    pub async fn inspect_actor(
        &self,
        pid: &Pid,
        timeout: Duration,
    ) -> Result<ActorInspectReport, InspectError> {
        if pid.node != self.inner.node_name || pid.boot_id != self.inner.boot_id {
            return Err(InspectError::NotFound);
        }
        self.inspect_actor_by_id(pid.id, timeout).await
    }

    /// Inspects a live local actor's metrics and serial-boundary JSON state
    /// (`Actor::inspect`) by local incarnation `id`.
    ///
    /// # Errors
    ///
    /// Returns [`InspectError`] if shutting down, self-inspecting, not found,
    /// overloaded, stopped/poisoned, or timed out.
    pub async fn inspect_actor_by_id(
        &self,
        id: u64,
        timeout: Duration,
    ) -> Result<ActorInspectReport, InspectError> {
        if self.inner.is_shutting_down() {
            return Err(InspectError::SystemShutdown);
        }
        if crate::scheduler::current_actor_id_for_boot(self.inner.boot_id) == Some(id) {
            return Err(InspectError::SelfInspect);
        }
        let Some(proc) = self.inner.registry.get(id) else {
            return Err(InspectError::NotFound);
        };
        let rx = proc.request_inspect()?;
        let state_json = match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(json)) => json,
            Ok(Err(_)) => return Err(InspectError::TargetStopped),
            Err(_) => return Err(InspectError::Timeout),
        };
        let Some(raw) = proc.diag_snapshot() else {
            return Err(InspectError::TargetStopped);
        };
        let stats = ActorStatsSnapshot {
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
        };
        Ok(ActorInspectReport { stats, state_json })
    }

    /// Attaches an inbound remote monitor callback onto a local actor `target`.
    ///
    /// Allocates a locally unique [`MonitorRef`] so remote peers' monitor IDs
    /// can never collide with each other or with local monitors. Returns
    /// `Ok(RemoteMonitorHandle)` if the target is alive, or `Err(StopReason)`
    /// immediately if `target` is already terminated or not present.
    ///
    /// # Errors
    ///
    /// Returns the immediate [`StopReason`] if `target` is already terminated
    /// or not present on this system.
    pub fn attach_remote_monitor(
        &self,
        target: &Pid,
        on_down: Box<dyn FnOnce(StopReason) + Send + 'static>,
    ) -> Result<RemoteMonitorHandle, StopReason> {
        if target.node != self.inner.node_name || target.boot_id != self.inner.boot_id {
            return Err(StopReason::Normal);
        }
        let Some(proc) = self.inner.registry.get_for_observe(target.id) else {
            return Err(StopReason::Normal);
        };
        let local_mref = self.inner.next_monitor_ref();
        let proxy = RemoteMonitorProxy::new(on_down);
        let weak_proxy: Weak<dyn ErasedProcess> =
            Arc::downgrade(&proxy) as Weak<dyn ErasedProcess>;
        if let Some(reason) = proc.add_monitor(local_mref, weak_proxy) {
            return Err(reason);
        }
        Ok(RemoteMonitorHandle::new(
            proxy,
            Arc::downgrade(&proc),
            local_mref,
        ))
    }

    /// Attaches an inbound remote bidirectional link onto a local actor
    /// `local_target` for `remote_peer`.
    ///
    /// Rejects `remote_peer` with `remote_peer.node == self.node_name()`.
    ///
    /// # Errors
    ///
    /// Returns [`RemoteLinkError`] if `local_target` does not exist, `remote_peer`
    /// is local, `local_target` has already terminated, is already linked, or
    /// has reached its bounded `max_links` quota.
    pub fn attach_remote_link(
        &self,
        local_target: &Pid,
        remote_peer: Pid,
        on_exit: Box<dyn FnOnce(StopReason) + Send + 'static>,
    ) -> Result<RemoteLinkHandle, RemoteLinkError> {
        if remote_peer.node == self.inner.node_name
            || local_target.node != self.inner.node_name
            || local_target.boot_id != self.inner.boot_id
        {
            return Err(RemoteLinkError::NotFound);
        }
        let Some(proc) = self.inner.registry.get_for_observe(local_target.id) else {
            return Err(RemoteLinkError::NotFound);
        };
        let token = self
            .inner
            .next_remote_link_token
            .fetch_add(1, Ordering::Relaxed);
        let proxy = RemoteLinkProxy::new(on_exit);
        let weak_proxy: Weak<dyn ErasedProcess> =
            Arc::downgrade(&proxy) as Weak<dyn ErasedProcess>;
        match proc.add_remote_inbound_link(remote_peer.clone(), token, weak_proxy) {
            Ok(()) => Ok(RemoteLinkHandle::new(
                proxy,
                Arc::downgrade(&proc),
                remote_peer,
                token,
            )),
            Err(AddLinkError::Terminated(reason)) => Err(RemoteLinkError::Terminated(reason)),
            Err(AddLinkError::Capacity(cap)) => Err(RemoteLinkError::Capacity(cap)),
            Err(AddLinkError::AlreadyLinked) => Err(RemoteLinkError::AlreadyLinked),
        }
    }

    /// Delivers a remote `Down` signal to a local watcher actor.
    ///
    /// Rejects targets claiming to belong to this local node; if the watcher
    /// already called `demonitor(mref)`, the signal is deterministically suppressed.
    pub fn deliver_remote_down(
        &self,
        local_watcher: &Pid,
        mref: MonitorRef,
        target: Pid,
        reason: StopReason,
    ) -> bool {
        if target.node == self.inner.node_name
            || local_watcher.node != self.inner.node_name
            || local_watcher.boot_id != self.inner.boot_id
        {
            return false;
        }
        let Some(watcher) = self.inner.registry.get_for_observe(local_watcher.id) else {
            return false;
        };
        watcher.deliver_signal(Signal::Down(Down {
            monitor_ref: mref,
            pid: target,
            reason,
        }));
        true
    }

    /// Delivers a remote bidirectional link exit to `local_actor` if the link
    /// with `from_remote` is still active (rejects local-node `from_remote` and
    /// suppresses races against `unlink`).
    pub fn deliver_remote_link_exit(
        &self,
        local_actor: &Pid,
        from_remote: Pid,
        reason: StopReason,
    ) -> bool {
        if from_remote.node == self.inner.node_name
            || local_actor.node != self.inner.node_name
            || local_actor.boot_id != self.inner.boot_id
        {
            return false;
        }
        let Some(proc) = self.inner.registry.get_for_observe(local_actor.id) else {
            return false;
        };
        if proc.remove_link(&from_remote) {
            proc.deliver_link_exit(from_remote, reason);
            true
        } else {
            false
        }
    }

    /// Removes a remote peer entry from `local_actor`'s link table (used on
    /// inbound `UnlinkReq` for outbound-initiated links; rejects local `from_remote`).
    pub fn remove_remote_link_on_local(&self, local_actor: &Pid, from_remote: &Pid) -> bool {
        if from_remote.node == self.inner.node_name
            || local_actor.node != self.inner.node_name
            || local_actor.boot_id != self.inner.boot_id
        {
            return false;
        }
        let Some(proc) = self.inner.registry.get_for_observe(local_actor.id) else {
            return false;
        };
        proc.remove_link(from_remote)
    }

    /// Gracefully shuts down all actors, workers, and sharded timers within `timeout`.
    ///
    /// # Errors
    ///
    /// Returns [`ShutdownError::Timeout`] if any actors remain active when
    /// `timeout` expires.
    pub async fn shutdown(&self, timeout: Duration) -> Result<(), ShutdownError> {
        {
            let _guard = self
                .inner
                .shutdown_lock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            self.inner.shutting_down.store(true, Ordering::Release);
            self.inner.ref_swap_notify.notify_waiters();
        }

        // Send StopReason::Shutdown to every currently registered actor via `sys_queue`.
        let snapshot = self.inner.registry.snapshot_all();
        for proc in snapshot {
            proc.stop(StopReason::Shutdown);
        }

        // Wait asynchronously until all actors terminate or timeout elapses.
        let wait_all = async {
            loop {
                let notified = self.inner.all_stopped_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.inner.active_actors.load(Ordering::Acquire) == 0 {
                    return;
                }
                notified.await;
            }
        };

        let timed_out = tokio::time::timeout(timeout, wait_all).await.is_err();
        // Capture remaining active actor count BEFORE `pinned.shutdown()` force-drains
        // `PINNED_SLAB` cells so a hung pinned actor is never masked as `Ok(())`.
        let remaining_at_timeout = self.inner.active_actors.load(Ordering::Acquire);

        self.inner.timers.shutdown().await;
        self.inner.executor.shutdown().await;
        self.inner.pinned.shutdown(self.inner.executor.rt()).await;

        if timed_out && remaining_at_timeout > 0 {
            Err(ShutdownError::Timeout {
                remaining: remaining_at_timeout,
            })
        } else {
            Ok(())
        }
    }
}

#[inline]
fn slot_to_completion<Ok, Reject>(outcome: SlotOutcome<Ok, Reject>) -> CallCompletion<Ok, Reject> {
    match outcome {
        SlotOutcome::Replied(Ok(val)) => CallCompletion::Ok(val),
        SlotOutcome::Replied(Err(rej)) => CallCompletion::Rejected(rej),
        SlotOutcome::Failed(f) => CallCompletion::Failed(f),
    }
}

fn next_system_id() -> u64 {
    static NEXT_SYS_ID: AtomicU64 = AtomicU64::new(1);
    NEXT_SYS_ID.fetch_add(1, Ordering::Relaxed)
}

fn generate_boot_id() -> [u8; 16] {
    static COUNTER: AtomicU64 = AtomicU64::new(1);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0u128, |d| d.as_nanos());
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = u64::from(std::process::id());
    #[allow(clippy::cast_possible_truncation)]
    let hi = (nanos as u64) ^ pid.rotate_left(17);
    let lo = ((nanos >> 64) as u64) ^ seq.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    let mut out = [0u8; 16];
    out[..8].copy_from_slice(&hi.to_le_bytes());
    out[8..].copy_from_slice(&lo.to_le_bytes());
    out
}

#[allow(dead_code)]
fn _check_call_failure_used(_: CallFailure) {}
