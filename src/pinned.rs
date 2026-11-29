#![forbid(unsafe_code)]

//! Tier B (`Pinned`) Thread-per-Core runtime, zero-unsafe `!Send` isolation
//! bridge, thread-local `Slab<Rc<PinnedCell<A>>>`, thread-local `FACTORY_SLAB`
//! for in-place `!Send` supervision restarts, zero-atomic same-core fast path,
//! coalesced cross-core wakeup driver, and full `Monitor`/`Link`/`PreserveRef`
//! support (`L1.1`, `L1.2`, `L2.2`, `L2.3`).

use std::any::{Any, TypeId};
use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::Future;
use std::marker::PhantomData;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context as TaskContext, Poll, Waker};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crossbeam_queue::SegQueue;
use slab::Slab;
use tokio::runtime::Handle;
use tokio::sync::{Notify, oneshot};
use tokio::task::LocalSet;

use crate::addr::{Pid, ShardId};
use crate::call::RawReplyHandle;
use crate::diagnostics::{
    ActorMode, DiagFlags, InspectError, MAX_PENDING_INSPECTS_PER_ACTOR, ObserverHook,
    RawActorDiag, TurnHookGuard, TurnSpanContext, record_turn_duration,
};
use crate::error::{CallFailure, CapacityError, SpawnError, StopReason};
use crate::handle::{ActorPid, EndpointBox, FastTarget, ProcessEndpoint};
use crate::mailbox::{
    ActorCallback, CompactSender, DEFAULT_BATCH_LIMIT, InspectReq, Mailbox, MailboxItem,
    SendErrorKind, SysCmd,
};
use crate::process::{
    ActorSlot, AsyncPollHook, CatchUnwindFuture, InflightTracker, ProcessRuntime,
    discard_preserved_items, observe_demonitor, observe_link, observe_monitor, observe_unlink,
    panic_payload_to_string,
};
use crate::registry::ErasedProcess;
use crate::scheduler::state::PinnedWakeState;
use crate::scheduler::{FastQueue, SyncTurnGuard};
use crate::supervision::{
    AddLinkError, ChildEntry, ChildExitEvent, ChildRestarter, ChildTermSignal,
    MailboxRestartPolicy, ObserveState, ParentChildLink, PreservedBox, RestartRequest,
    RestartedIncarnation, Strategy, SupervisorCore, shutdown_all_children_reverse,
};
use crate::system::{SpawnOptions, SystemInner, WeakSystemInner};
use crate::timer::TimerRef;
use crate::traits::{
    Actor, ActorCtxState, Envelope, Exit, Factory, LocalAsyncStepFuture, MonitorRef,
    PanicSafeActorDrop, RequestId, Signal,
};

const SYS_BATCH_LIMIT: usize = 32;
const LOCAL_BATCH_LIMIT: usize = 64;
const SHARD_YIELD_BUDGET_MSGS: usize = 4096;
const SHARD_CLOCK_CHECK_STRIDE: usize = 256;
const SHARD_YIELD_BUDGET_TIME: Duration = Duration::from_millis(1);
const PINNED_REMOTE_FAST_CAP: usize = 4096;
const PINNED_ADAPTIVE_SPINS: usize = 256;

const UNASSIGNED_SLAB_KEY: u32 = u32::MAX;
const UNASSIGNED_FACTORY_KEY: usize = usize::MAX;

static NEXT_FACTORY_GEN: AtomicU64 = AtomicU64::new(1);

#[inline]
fn next_factory_gen() -> u64 {
    NEXT_FACTORY_GEN.fetch_add(1, Ordering::Relaxed)
}

/// Lightweight diagnostic counters for a single Tier B (`Pinned`) shard.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PinnedShardMetrics {
    /// Number of cross-thread `Notify::notify_one()` wakeups issued to this shard.
    pub remote_wakeups: u64,
    /// Number of same-core zero-atomic enqueues pushed directly into `local_queue`.
    pub local_fast_enqueues: u64,
}

type ShardCmd = Box<dyn FnOnce() + Send + 'static>;

trait ErasedPinnedBridge: Send + Sync + 'static {
    fn on_remote_scheduled(&self);
}

trait ErasedPinnedCell: Any {
    fn as_any_ref(&self) -> &dyn Any;
    fn mark_remote_dirty(&self);
    fn mark_local_scheduled(&self) -> bool;
    fn run_turn(self: Rc<Self>) -> usize;
    fn force_abort_on_shard_exit(self: Rc<Self>);
    fn mark_unresponsive_on_shard(&self);
}

struct SlabEntry {
    generation: u64,
    cell: Rc<dyn ErasedPinnedCell>,
}

/// Thread-local factory stored in target core's `FACTORY_SLAB` (isolated from
/// `ActorState<C>`, permitting in-place `!Send` supervision restarts even for
/// `spawn_child_local` closures capturing `Rc`!).
trait ErasedLocalFactory {
    fn create_and_start(
        &mut self,
        shard: ShardId,
        shard_handle: &Arc<PinnedShardHandle>,
        req: RestartRequest,
    ) -> Result<RestartedIncarnation, SpawnError>;
}

struct FactorySlot {
    generation: u64,
    factory: Option<Box<dyn ErasedLocalFactory>>,
}

struct LocalFactoryImpl<C: Actor, F: FnMut() -> C + 'static> {
    factory: F,
    _marker: PhantomData<fn() -> C>,
}

impl<C: Actor, F: FnMut() -> C + 'static> ErasedLocalFactory for LocalFactoryImpl<C, F> {
    fn create_and_start(
        &mut self,
        shard: ShardId,
        shard_handle: &Arc<PinnedShardHandle>,
        req: RestartRequest,
    ) -> Result<RestartedIncarnation, SpawnError> {
        let RestartRequest {
            sys,
            parent_link,
            parent_pid,
            full_path,
            old_id_for_swap,
            preserved,
            restart_count,
            opts,
        } = req;

        let preserved_deque = preserved.and_then(PreservedBox::into_typed::<C>);
        let reserved_path = if old_id_for_swap.is_some() {
            full_path
        } else if let Some(ref p) = full_path {
            match sys.reserve_path(None, Some(p.as_ref())) {
                Ok(res) => res,
                Err(err) => {
                    if let Some(items) = preserved_deque {
                        discard_preserved_items::<C>(Box::new(items), &StopReason::Shutdown);
                    }
                    return Err(err);
                }
            }
        } else {
            None
        };
        let term_signal = Arc::clone(&parent_link.term_signal);
        let (actor_pid, bridge) = spawn_on_current_shard_core::<C, _>(
            &sys,
            shard,
            shard_handle,
            Some(parent_pid),
            Some(parent_link),
            reserved_path.as_ref(),
            old_id_for_swap,
            preserved_deque,
            restart_count,
            || (self.factory)(),
            &opts,
        )?;
        Ok(RestartedIncarnation {
            pid: actor_pid.pid().clone(),
            stop_handle: bridge as Arc<dyn ErasedProcess>,
            term_signal,
        })
    }
}

/// Consolidated thread-local state for a Tier B (`Pinned`) shard thread.
///
/// Each field owns an independent `Cell`/`RefCell` so no outer borrow is ever
/// held across user callbacks or re-entrant `spawn_child_local` / same-core
/// `send`, while collapsing 6+ TLS key lookups into a single `SHARD_TLS.with`.
struct ShardTls {
    ctx: Cell<Option<(u64, ShardId)>>,
    fast_enqueues: Cell<u64>,
    driver_waker: Cell<Option<Waker>>,
    active_local_tasks: Cell<usize>,
    local_ready: RefCell<VecDeque<usize>>,
    slab: RefCell<Slab<SlabEntry>>,
    factories: RefCell<Slab<FactorySlot>>,
}

impl ShardTls {
    const fn new() -> Self {
        Self {
            ctx: Cell::new(None),
            fast_enqueues: Cell::new(0),
            driver_waker: Cell::new(None),
            active_local_tasks: Cell::new(0),
            local_ready: RefCell::new(VecDeque::new()),
            slab: RefCell::new(Slab::new()),
            factories: RefCell::new(Slab::new()),
        }
    }

    #[inline]
    fn enqueue_local_ready(&self, slab_key: usize) {
        let was_empty = {
            let mut q = self.local_ready.borrow_mut();
            let empty = q.is_empty();
            q.push_back(slab_key);
            empty
        };
        if was_empty && let Some(waker) = self.driver_waker.take() {
            waker.wake();
        }
    }
}

thread_local! {
    static SHARD_TLS: ShardTls = const { ShardTls::new() };
}

struct LocalTaskGuard;

impl LocalTaskGuard {
    #[inline]
    fn enter() -> Self {
        SHARD_TLS.with(|tls| {
            tls.active_local_tasks
                .set(tls.active_local_tasks.get().saturating_add(1));
        });
        Self
    }
}

impl Drop for LocalTaskGuard {
    fn drop(&mut self) {
        SHARD_TLS.with(|tls| {
            tls.active_local_tasks
                .set(tls.active_local_tasks.get().saturating_sub(1));
        });
    }
}

#[inline]
fn is_on_shard(system_id: u64, shard: ShardId) -> bool {
    SHARD_TLS.with(|tls| tls.ctx.get() == Some((system_id, shard)))
}

#[inline]
fn current_shard_for_system(system_id: u64) -> Option<ShardId> {
    SHARD_TLS.with(|tls| match tls.ctx.get() {
        Some((sid, shard)) if sid == system_id => Some(shard),
        _ => None,
    })
}

#[inline]
fn enqueue_local_ready(slab_key: usize) {
    SHARD_TLS.with(|tls| tls.enqueue_local_ready(slab_key));
}

fn remove_local_factory_now(factory_key: usize, expected_gen: u64) {
    let removed = SHARD_TLS.with(|tls| {
        let mut slab = tls.factories.borrow_mut();
        let matches = slab
            .get(factory_key)
            .is_some_and(|slot| slot.generation == expected_gen);
        if matches {
            slab.remove(factory_key).factory
        } else {
            None
        }
    });
    if let Some(f) = removed {
        let _ = catch_unwind(AssertUnwindSafe(|| drop(f)));
    }
}

/// Shared handle to one Tier B (`Pinned`) OS thread shard.
pub(crate) struct PinnedShardHandle {
    shard: ShardId,
    spawn_cmds: SegQueue<ShardCmd>,
    remote_ready: FastQueue<Weak<dyn ErasedPinnedBridge>>,
    wake_state: PinnedWakeState,
    shutting_down: AtomicBool,
    exited: AtomicBool,
    wake: Notify,
    remote_wakeups: AtomicU64,
    local_fast_enqueues: AtomicU64,
}

impl PinnedShardHandle {
    fn new(shard: ShardId) -> Self {
        Self {
            shard,
            spawn_cmds: SegQueue::new(),
            remote_ready: FastQueue::new(PINNED_REMOTE_FAST_CAP),
            wake_state: PinnedWakeState::new(),
            shutting_down: AtomicBool::new(false),
            exited: AtomicBool::new(false),
            wake: Notify::new(),
            remote_wakeups: AtomicU64::new(0),
            local_fast_enqueues: AtomicU64::new(0),
        }
    }

    #[inline]
    fn signal_wake(&self) {
        if self.wake_state.signal() {
            self.remote_wakeups.fetch_add(1, Ordering::Relaxed);
            self.wake.notify_one();
        }
    }

    #[inline]
    fn push_cmd(&self, cmd: ShardCmd) {
        self.spawn_cmds.push(cmd);
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.exited.load(Ordering::Acquire) {
            while let Some(c) = self.spawn_cmds.pop() {
                let _ = catch_unwind(AssertUnwindSafe(|| drop(c)));
            }
            return;
        }
        self.signal_wake();
    }

    #[inline]
    fn push_remote_ready(&self, bridge: Weak<dyn ErasedPinnedBridge>) {
        self.remote_ready.push(bridge);
        std::sync::atomic::fence(Ordering::SeqCst);
        if self.exited.load(Ordering::Acquire) {
            while self.remote_ready.pop().is_some() {}
            return;
        }
        self.signal_wake();
    }

    fn request_shutdown(&self) {
        self.shutting_down.store(true, Ordering::Release);
        self.signal_wake();
    }

    #[inline]
    fn metrics(&self) -> PinnedShardMetrics {
        PinnedShardMetrics {
            remote_wakeups: self.remote_wakeups.load(Ordering::Relaxed),
            local_fast_enqueues: self.local_fast_enqueues.load(Ordering::Relaxed),
        }
    }
}

/// Manages `N` CPU-pinned Tier B (`Pinned`) OS threads, each running a
/// `tokio::runtime::Builder::new_current_thread()` + `LocalSet`.
pub(crate) struct PinnedShards {
    handles: Box<[Arc<PinnedShardHandle>]>,
    threads: Mutex<Vec<JoinHandle<()>>>,
}

impl PinnedShards {
    pub(crate) fn start(system_id: u64, count: usize) -> Self {
        if count == 0 {
            return Self {
                handles: Box::new([]),
                threads: Mutex::new(Vec::new()),
            };
        }

        let core_ids = core_affinity::get_core_ids().unwrap_or_default();
        let mut handles = Vec::with_capacity(count);
        let mut threads = Vec::with_capacity(count);

        for idx in 0..count {
            let shard_idx = u16::try_from(idx).expect("pinned shard count must fit in u16");
            let shard = ShardId(shard_idx);
            let handle = Arc::new(PinnedShardHandle::new(shard));
            let thread_handle = Arc::clone(&handle);
            let core_id = if core_ids.is_empty() {
                None
            } else {
                Some(core_ids[idx % core_ids.len()])
            };

            let join = std::thread::Builder::new()
                .name(format!("taozi-pinned-{idx}"))
                .spawn(move || {
                    pinned_thread_main(system_id, core_id, &thread_handle);
                })
                .expect("failed to spawn taozi pinned shard thread");

            handles.push(handle);
            threads.push(join);
        }

        Self {
            handles: handles.into_boxed_slice(),
            threads: Mutex::new(threads),
        }
    }

    #[inline]
    pub(crate) fn shard_count(&self) -> usize {
        self.handles.len()
    }

    #[inline]
    pub(crate) fn handle(&self, shard: ShardId) -> Option<&Arc<PinnedShardHandle>> {
        self.handles.get(usize::from(shard.0))
    }

    #[inline]
    pub(crate) fn metrics(&self, shard: ShardId) -> Option<PinnedShardMetrics> {
        self.handle(shard).map(|h| h.metrics())
    }

    pub(crate) async fn shutdown(&self, rt: &Handle) {
        for h in &self.handles {
            h.request_shutdown();
        }
        let joins = {
            let mut guard = self
                .threads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            std::mem::take(&mut *guard)
        };
        if joins.is_empty() {
            return;
        }
        let _ = rt
            .spawn_blocking(move || {
                for j in joins {
                    let _ = j.join();
                }
            })
            .await;
    }
}

impl Drop for PinnedShards {
    fn drop(&mut self) {
        for h in &self.handles {
            h.request_shutdown();
        }
    }
}

struct ShardTlsGuard;

impl Drop for ShardTlsGuard {
    fn drop(&mut self) {
        drain_remaining_slab_cells_on_exit();
        drain_factory_slab_on_exit();
        SHARD_TLS.with(|tls| {
            tls.ctx.set(None);
            tls.driver_waker.set(None);
            tls.local_ready.borrow_mut().clear();
            tls.fast_enqueues.set(0);
        });
    }
}

fn drain_remaining_slab_cells_on_exit() {
    loop {
        let cells: Vec<Rc<dyn ErasedPinnedCell>> = SHARD_TLS.with(|tls| {
            let mut slab = tls.slab.borrow_mut();
            let keys: Vec<usize> = slab.iter().map(|(k, _)| k).collect();
            keys.into_iter()
                .filter_map(|k| slab.try_remove(k).map(|e| e.cell))
                .collect()
        });
        if cells.is_empty() {
            break;
        }
        for cell in cells {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                cell.force_abort_on_shard_exit();
            }));
        }
    }
}

fn drain_factory_slab_on_exit() {
    let factories: Vec<Box<dyn ErasedLocalFactory>> = SHARD_TLS.with(|tls| {
        let mut slab = tls.factories.borrow_mut();
        let keys: Vec<usize> = slab.iter().map(|(k, _)| k).collect();
        keys.into_iter()
            .filter_map(|k| slab.try_remove(k).and_then(|slot| slot.factory))
            .collect()
    });
    for f in factories {
        let _ = catch_unwind(AssertUnwindSafe(|| drop(f)));
    }
}

fn pinned_thread_main(
    system_id: u64,
    core_id: Option<core_affinity::CoreId>,
    handle: &Arc<PinnedShardHandle>,
) {
    if let Some(core) = core_id {
        let _ = core_affinity::set_for_current(core);
    }

    SHARD_TLS.with(|tls| {
        tls.ctx.set(Some((system_id, handle.shard)));
        tls.fast_enqueues.set(0);
    });
    let _tls_guard = ShardTlsGuard;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("failed to build pinned shard current_thread Tokio runtime");
    let local = LocalSet::new();

    local.block_on(&rt, shard_driver_loop(Arc::clone(handle)));

    let _ = catch_unwind(AssertUnwindSafe(|| drop(local)));
    let _ = catch_unwind(AssertUnwindSafe(|| drop(rt)));
}

#[inline]
fn flush_local_metrics(handle: &PinnedShardHandle) {
    let delta = SHARD_TLS.with(|tls| tls.fast_enqueues.replace(0));
    if delta > 0 {
        handle.local_fast_enqueues.fetch_add(delta, Ordering::Relaxed);
    }
}

struct ShardParkFuture<'a, 'b> {
    handle: &'a PinnedShardHandle,
    remote_notified: Pin<&'b mut tokio::sync::futures::Notified<'a>>,
    registered: bool,
}

impl Future for ShardParkFuture<'_, '_> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<()> {
        let has_local = SHARD_TLS.with(|tls| !tls.local_ready.borrow().is_empty());
        if has_local {
            SHARD_TLS.with(|tls| tls.driver_waker.set(None));
            return Poll::Ready(());
        }

        if !self.registered {
            self.remote_notified.as_mut().enable();
            if !self.handle.wake_state.try_park() {
                SHARD_TLS.with(|tls| tls.driver_waker.set(None));
                return Poll::Ready(());
            }
            self.registered = true;
        }

        if self.remote_notified.as_mut().poll(cx).is_ready() {
            SHARD_TLS.with(|tls| tls.driver_waker.set(None));
            return Poll::Ready(());
        }

        SHARD_TLS.with(|tls| tls.driver_waker.set(Some(cx.waker().clone())));
        Poll::Pending
    }
}

impl Drop for ShardParkFuture<'_, '_> {
    fn drop(&mut self) {
        SHARD_TLS.with(|tls| tls.driver_waker.set(None));
        if self.registered {
            self.handle.wake_state.unpark_if_parked();
        }
    }
}

#[allow(clippy::too_many_lines)]
async fn shard_driver_loop(handle: Arc<PinnedShardHandle>) {
    let mut shutdown_grace_start: Option<Instant> = None;
    // Hoisted across outer iterations so adaptive spin hits NEVER reset yield budgets
    // or starve `LocalSet` tasks (`LocalAsyncMessage`, timers, child shutdowns).
    let mut msgs_since_yield = 0usize;
    let mut msgs_since_clock = 0usize;
    let mut slice_start: Option<Instant> = None;

    loop {
        handle.wake_state.begin_drain();

        loop {
            let mut did_work = false;

            while let Some(cmd) = handle.spawn_cmds.pop() {
                did_work = true;
                let _ = catch_unwind(AssertUnwindSafe(cmd));
            }

            while let Some(weak_bridge) = handle.remote_ready.pop() {
                did_work = true;
                if let Some(bridge) = weak_bridge.upgrade() {
                    bridge.on_remote_scheduled();
                }
            }

            // Pop `slab_key` and fetch `Rc<dyn ErasedPinnedCell>` in ONE `SHARD_TLS.with`.
            while let Some(cell_opt) = SHARD_TLS.with(|tls| {
                let slab_key = tls.local_ready.borrow_mut().pop_front()?;
                Some(tls.slab.borrow().get(slab_key).map(|e| Rc::clone(&e.cell)))
            }) {
                did_work = true;
                if let Some(cell) = cell_opt {
                    let count = cell.run_turn();
                    let delta = count.max(1);
                    msgs_since_yield += delta;
                    msgs_since_clock += delta;
                }

                let time_exceeded = if msgs_since_clock >= SHARD_CLOCK_CHECK_STRIDE {
                    msgs_since_clock = 0;
                    slice_start
                        .get_or_insert_with(Instant::now)
                        .elapsed()
                        >= SHARD_YIELD_BUDGET_TIME
                } else {
                    false
                };

                if msgs_since_yield >= SHARD_YIELD_BUDGET_MSGS || time_exceeded {
                    flush_local_metrics(&handle);
                    tokio::task::yield_now().await;
                    msgs_since_yield = 0;
                    msgs_since_clock = 0;
                    slice_start = None;
                    break;
                }
            }

            if !did_work {
                break;
            }
        }

        flush_local_metrics(&handle);

        if handle.shutting_down.load(Ordering::Acquire) {
            let mut drained_any = false;
            while let Some(cmd) = handle.spawn_cmds.pop() {
                drained_any = true;
                let _ = catch_unwind(AssertUnwindSafe(cmd));
            }
            while let Some(weak_bridge) = handle.remote_ready.pop() {
                drained_any = true;
                if let Some(bridge) = weak_bridge.upgrade() {
                    bridge.on_remote_scheduled();
                }
            }
            if SHARD_TLS.with(|tls| !tls.local_ready.borrow().is_empty()) || drained_any {
                continue;
            }
            // Give in-flight `LocalSet` child-shutdown continuations a brief grace
            // window to finish cleanly before dropping `LocalSet`!
            if SHARD_TLS.with(|tls| tls.active_local_tasks.get()) > 0 {
                let start = *shutdown_grace_start.get_or_insert_with(Instant::now);
                if start.elapsed() < Duration::from_millis(250) {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                    continue;
                }
            }
            handle.exited.store(true, Ordering::Release);
            std::sync::atomic::fence(Ordering::SeqCst);
            while let Some(cmd) = handle.spawn_cmds.pop() {
                let _ = catch_unwind(AssertUnwindSafe(cmd));
            }
            while handle.remote_ready.pop().is_some() {}
            drain_remaining_slab_cells_on_exit();
            drain_factory_slab_on_exit();
            return;
        }

        // If `LocalSet` tasks are active or the yield time/msg budget is reached,
        // yield cooperatively to Tokio `LocalSet` BEFORE any adaptive spinning.
        let has_local_tasks = SHARD_TLS.with(|tls| tls.active_local_tasks.get() > 0);
        let budget_hit = msgs_since_yield >= SHARD_YIELD_BUDGET_MSGS
            || (msgs_since_yield > 0
                && slice_start
                    .get_or_insert_with(Instant::now)
                    .elapsed()
                    >= SHARD_YIELD_BUDGET_TIME);
        if has_local_tasks || budget_hit {
            if msgs_since_yield > 0 {
                tokio::task::yield_now().await;
                msgs_since_yield = 0;
                msgs_since_clock = 0;
                slice_start = None;
                continue;
            }
        } else {
            // Brief adaptive spin on the dedicated pinned core catches rapid cross-core
            // replies/hops (~100-300 ns) before paying Linux `epoll_wait` park/wake latency;
            // falls through to 0% CPU `ShardParkFuture` when truly idle.
            let mut woke_during_spin = false;
            for _ in 0..PINNED_ADAPTIVE_SPINS {
                if !handle.remote_ready.is_empty()
                    || !handle.spawn_cmds.is_empty()
                    || handle.shutting_down.load(Ordering::Relaxed)
                    || SHARD_TLS.with(|tls| !tls.local_ready.borrow().is_empty())
                {
                    woke_during_spin = true;
                    break;
                }
                std::hint::spin_loop();
            }
            if woke_during_spin {
                continue;
            }
        }

        msgs_since_yield = 0;
        msgs_since_clock = 0;
        slice_start = None;

        let remote_notified = handle.wake.notified();
        tokio::pin!(remote_notified);
        ShardParkFuture {
            handle: &handle,
            remote_notified,
            registered: false,
        }
        .await;
    }
}

/// Cross-thread control bridge for a Tier B (`Pinned`) actor (`100% Send + Sync`).
pub(crate) struct PinnedInboxBridge<A: Actor> {
    self_weak: Weak<Self>,
    system_id: u64,
    shard: ShardId,
    slab_key: AtomicU32,
    generation: u64,
    pid: Pid,
    path: Option<Arc<str>>,
    parent: Option<Pid>,
    parent_link: Option<ParentChildLink>,
    system: WeakSystemInner,
    shard_handle: Arc<PinnedShardHandle>,
    remote_inbox: Mailbox<A>,
    remote_queued: AtomicBool,
    alive: AtomicBool,
    ref_swap: AtomicBool,
    unresponsive: AtomicBool,
    terminated_finalized: AtomicBool,
    local_space_notify: Notify,
    inflight: Mutex<InflightTracker>,
    incarnation_canceled: Arc<AtomicBool>,
    incarnation_notify: Arc<Notify>,
    observe: ObserveState,
    supervisor: Arc<SupervisorCore>,
    diag_flags: Arc<DiagFlags>,
    restart_count: u64,
    pending_inspects: Arc<AtomicUsize>,
    messages_processed: AtomicU64,
    total_turn_nanos: AtomicU64,
    max_turn_nanos: AtomicU64,
    local_depth_hint: AtomicUsize,
    async_busy_flag: AtomicBool,
}

impl<A: Actor> PinnedInboxBridge<A> {
    #[allow(clippy::too_many_arguments)]
    fn new(
        system_id: u64,
        shard: ShardId,
        slab_key: u32,
        pid: Pid,
        path: Option<Arc<str>>,
        parent: Option<Pid>,
        parent_link: Option<ParentChildLink>,
        system: WeakSystemInner,
        shard_handle: Arc<PinnedShardHandle>,
        diag_flags: Arc<DiagFlags>,
        restart_count: u64,
        opts: &SpawnOptions,
    ) -> Arc<Self> {
        let generation = pid.id;
        Arc::<Self>::new_cyclic(|weak| {
            let parent_erased: Weak<dyn ErasedProcess> = weak.clone();
            let supervisor = SupervisorCore::new(pid.clone(), parent_erased, system.clone());
            Self {
                self_weak: weak.clone(),
                system_id,
                shard,
                slab_key: AtomicU32::new(slab_key),
                generation,
                pid,
                path,
                parent,
                parent_link,
                system,
                shard_handle,
                remote_inbox: Mailbox::new(opts.mailbox_capacity),
                remote_queued: AtomicBool::new(false),
                alive: AtomicBool::new(true),
                ref_swap: AtomicBool::new(false),
                unresponsive: AtomicBool::new(false),
                terminated_finalized: AtomicBool::new(false),
                local_space_notify: Notify::new(),
                inflight: Mutex::new(InflightTracker::new(opts.max_inflight_requests)),
                incarnation_canceled: Arc::new(AtomicBool::new(false)),
                incarnation_notify: Arc::new(Notify::new()),
                observe: ObserveState::new(opts.max_monitors, opts.max_links),
                supervisor,
                diag_flags,
                restart_count,
                pending_inspects: Arc::new(AtomicUsize::new(0)),
                messages_processed: AtomicU64::new(0),
                total_turn_nanos: AtomicU64::new(0),
                max_turn_nanos: AtomicU64::new(0),
                local_depth_hint: AtomicUsize::new(0),
                async_busy_flag: AtomicBool::new(false),
            }
        })
    }

    #[inline]
    fn request_stop(&self, reason: StopReason) {
        if !self.alive.load(Ordering::Acquire) {
            return;
        }
        if self.remote_inbox.push_sys(SysCmd::Stop(reason)).is_ok() {
            self.schedule_same_core_or_remote();
        }
    }

    #[inline]
    fn notify_remote(&self) {
        if !self.remote_queued.swap(true, Ordering::AcqRel) {
            let weak: Weak<dyn ErasedPinnedBridge> = self.self_weak.clone();
            self.shard_handle.push_remote_ready(weak);
        }
    }

    #[inline]
    fn schedule_same_core_or_remote(&self) {
        let handled = SHARD_TLS.with(|tls| {
            if tls.ctx.get() != Some((self.system_id, self.shard)) {
                return false;
            }
            let key = self.slab_key.load(Ordering::Relaxed);
            if key == UNASSIGNED_SLAB_KEY {
                return false;
            }
            let slab = tls.slab.borrow();
            if let Some(entry) = slab.get(key as usize)
                && entry.generation == self.generation
            {
                entry.cell.mark_remote_dirty();
                if entry.cell.mark_local_scheduled() {
                    tls.enqueue_local_ready(key as usize);
                }
                return true;
            }
            false
        });
        if !handled {
            self.notify_remote();
        }
    }

    fn cancel_all_inflight(&self) {
        self.incarnation_canceled.store(true, Ordering::Release);
        let entries = self
            .inflight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .drain_all();
        for entry in entries {
            entry.canceled.store(true, Ordering::Release);
            entry.notify.notify_waiters();
        }
        self.incarnation_notify.notify_waiters();
    }

    fn abort_bridge(&self, reason: &StopReason) {
        self.alive.store(false, Ordering::Release);
        self.cancel_all_inflight();
        self.local_space_notify.notify_waiters();
        let (drained_remote, drained_sys) = self.remote_inbox.close_and_drain();
        for item in drained_remote {
            if let Some(reply) = item.reply {
                reply.fail(CallFailure::ProcessCrashed);
                let _ = catch_unwind(AssertUnwindSafe(|| drop(item.envelope)));
            } else {
                let _ = catch_unwind(AssertUnwindSafe(|| {
                    item.envelope.notify_undelivered(None, reason);
                }));
            }
        }
        for cmd in drained_sys {
            let _ = catch_unwind(AssertUnwindSafe(|| drop(cmd)));
        }
        let remote_obs = self.system.upgrade().and_then(|s| s.remote_observer());
        self.observe
            .fire_on_terminate(&self.pid, reason, remote_obs.as_deref());
    }

    fn is_local_full_on_current_shard(&self) -> bool {
        let key = self.slab_key.load(Ordering::Relaxed);
        if key == UNASSIGNED_SLAB_KEY {
            return false;
        }
        SHARD_TLS.with(|tls| {
            let slab = tls.slab.borrow();
            let Some(entry) = slab.get(key as usize) else {
                return false;
            };
            if entry.generation != self.generation {
                return false;
            }
            let Some(cell) = entry.cell.as_any_ref().downcast_ref::<PinnedCell<A>>() else {
                return false;
            };
            if cell.local_closed.get() {
                return false;
            }
            let full = cell.local_queue.borrow().len() >= cell.local_capacity;
            if full {
                cell.local_full_hit.set(true);
            }
            full
        })
    }

    #[inline]
    fn closed_kind(&self) -> SendErrorKind {
        if self.ref_swap.load(Ordering::Acquire) || self.remote_inbox.is_ref_swap_closed() {
            SendErrorKind::ClosedForRefSwap
        } else {
            SendErrorKind::Closed
        }
    }
}

impl<A: Actor> ErasedPinnedBridge for PinnedInboxBridge<A> {
    fn on_remote_scheduled(&self) {
        self.remote_queued.swap(false, Ordering::AcqRel);

        let key = self.slab_key.load(Ordering::Relaxed);
        if key == UNASSIGNED_SLAB_KEY {
            return;
        }
        SHARD_TLS.with(|tls| {
            let slab = tls.slab.borrow();
            if let Some(entry) = slab.get(key as usize)
                && entry.generation == self.generation
            {
                entry.cell.mark_remote_dirty();
                if entry.cell.mark_local_scheduled() {
                    tls.enqueue_local_ready(key as usize);
                }
            }
        });
    }
}

impl<A: Actor> ErasedProcess for PinnedInboxBridge<A> {
    #[inline]
    fn actor_type_id(&self) -> TypeId {
        TypeId::of::<A>()
    }

    fn process_pid(&self) -> Option<Pid> {
        Some(self.pid.clone())
    }

    #[inline]
    fn stop(&self, reason: StopReason) {
        self.request_stop(reason);
    }

    #[inline]
    fn as_endpoint_box(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        let pid = self.pid.clone();
        let fast_target = FastTarget::Pinned(self as Arc<dyn ProcessEndpoint<A>>);
        Arc::new(EndpointBox { pid, fast_target })
    }

    fn add_monitor(&self, mref: MonitorRef, watcher: Weak<dyn ErasedProcess>) -> Option<StopReason> {
        self.observe.add_inbound_monitor(mref, watcher)
    }

    fn remove_monitor(&self, mref: MonitorRef) {
        self.observe.remove_inbound_monitor(mref);
    }

    fn add_link(
        &self,
        peer_pid: Pid,
        peer: Weak<dyn ErasedProcess>,
    ) -> Result<(), AddLinkError> {
        self.observe.add_inbound_link(peer_pid, peer)
    }

    fn add_remote_inbound_link(
        &self,
        peer_pid: Pid,
        token: u64,
        peer: Weak<dyn ErasedProcess>,
    ) -> Result<(), AddLinkError> {
        self.observe.add_remote_inbound_link(peer_pid, token, peer)
    }

    fn remove_link(&self, peer_pid: &Pid) -> bool {
        self.observe.remove_link(peer_pid).is_present()
    }

    fn remove_link_by_token(&self, peer_pid: &Pid, token: u64) -> bool {
        self.observe.remove_link_by_token(peer_pid, token)
    }

    fn deliver_signal(&self, sig: Signal) {
        if !self.alive.load(Ordering::Acquire) {
            return;
        }
        if self.remote_inbox.push_sys(SysCmd::Signal(sig)).is_ok() {
            self.schedule_same_core_or_remote();
        }
    }

    fn deliver_link_exit(&self, from_pid: Pid, reason: StopReason) {
        if self.observe.is_trapping_exit() {
            self.deliver_signal(Signal::Exit(Exit {
                pid: from_pid,
                reason,
            }));
        } else if reason != StopReason::Normal {
            self.request_stop(reason);
        }
    }

    fn on_child_exited(&self, ev: ChildExitEvent) {
        self.supervisor.on_child_exited(ev);
    }

    fn mark_unresponsive(&self) {
        self.unresponsive.store(true, Ordering::Release);
        self.alive.store(false, Ordering::Release);
        self.cancel_all_inflight();
        self.local_space_notify.notify_waiters();
        let (drained_remote, drained_sys) = self.remote_inbox.close_unresponsive_and_drain();
        for item in drained_remote {
            if let Some(reply) = item.reply {
                reply.fail(CallFailure::Unresponsive);
                let _ = catch_unwind(AssertUnwindSafe(|| drop(item.envelope)));
            } else {
                let _ = catch_unwind(AssertUnwindSafe(|| {
                    item.envelope
                        .notify_undelivered(None, &StopReason::Unresponsive);
                }));
            }
        }
        for cmd in drained_sys {
            let _ = catch_unwind(AssertUnwindSafe(|| drop(cmd)));
        }
        let remote_obs = self.system.upgrade().and_then(|s| s.remote_observer());
        self.observe.fire_on_terminate(
            &self.pid,
            &StopReason::Unresponsive,
            remote_obs.as_deref(),
        );

        // Also close and drain the same-core `local_queue` & `preserved_queue` on
        // the target pinned shard so queued same-core `call`s receive `Unresponsive`!
        let slab_key = self.slab_key.load(Ordering::Acquire);
        let generation = self.generation;
        if slab_key != UNASSIGNED_SLAB_KEY {
            let drain_local = move || {
                let cell = SHARD_TLS.with(|tls| {
                    tls.slab
                        .borrow()
                        .get(slab_key as usize)
                        .filter(|e| e.generation == generation)
                        .map(|e| Rc::clone(&e.cell))
                });
                if let Some(c) = cell {
                    c.mark_unresponsive_on_shard();
                }
            };
            if is_on_shard(self.system_id, self.shard) {
                drain_local();
            } else {
                self.shard_handle.push_cmd(Box::new(drain_local));
            }
        }
    }

    fn diag_snapshot(&self) -> Option<RawActorDiag> {
        let remote_len = self.remote_inbox.business_len();
        let local_len = self.local_depth_hint.load(Ordering::Relaxed);
        Some(RawActorDiag {
            pid: self.pid.clone(),
            path: self.path.as_deref().map(str::to_owned),
            type_name: A::name(),
            mode: ActorMode::Pinned(self.shard),
            parent_pid: self.parent.clone(),
            children_pids: self.supervisor.children_pids(),
            mailbox_len: remote_len.saturating_add(local_len),
            mailbox_capacity: self.remote_inbox.capacity(),
            sys_queue_len: self.remote_inbox.sys_queue_len(),
            messages_processed: self.messages_processed.load(Ordering::Relaxed),
            restarts: self.restart_count,
            total_turn_nanos: self.total_turn_nanos.load(Ordering::Relaxed),
            max_turn_nanos: self.max_turn_nanos.load(Ordering::Relaxed),
            is_async_busy: self.async_busy_flag.load(Ordering::Relaxed),
        })
    }

    fn request_inspect(&self) -> Result<oneshot::Receiver<Option<String>>, InspectError> {
        if !self.alive.load(Ordering::Acquire) {
            return Err(InspectError::TargetStopped);
        }
        let mut cur = self.pending_inspects.load(Ordering::Acquire);
        loop {
            if cur >= MAX_PENDING_INSPECTS_PER_ACTOR {
                return Err(InspectError::Overloaded);
            }
            match self.pending_inspects.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        let (tx, rx) = oneshot::channel();
        let req = InspectReq::new(tx, Arc::clone(&self.pending_inspects));
        if self.remote_inbox.push_sys(SysCmd::Inspect(req)).is_ok() {
            self.schedule_same_core_or_remote();
            Ok(rx)
        } else {
            Err(InspectError::TargetStopped)
        }
    }
}

impl<A: Actor> ProcessEndpoint<A> for PinnedInboxBridge<A> {
    #[inline]
    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Acquire)
    }

    #[inline]
    fn stop(&self, reason: StopReason) {
        ErasedProcess::stop(self, reason);
    }

    #[inline]
    fn try_send_with(
        &self,
        mut reply: Option<RawReplyHandle>,
        mut sender: Option<CompactSender>,
        via_ref: bool,
        pack: &mut dyn FnMut() -> A::Envelope,
    ) -> Result<(), (SendErrorKind, Option<RawReplyHandle>)> {
        // 1. Unified routing: same-core takes 1-TLS-lookup, 0-atomic, 0-lock, 0-Rc::clone fast path!
        //    Drop all `RefCell` borrows (`tls.slab`, `cell.local_queue`) BEFORE invoking
        //    `pack()` so custom `PackEnvelope::pack` / `Drop` can never trigger `BorrowMutError`.
        let local_attempt = SHARD_TLS.with(|tls| {
            if tls.ctx.get() != Some((self.system_id, self.shard)) {
                return None;
            }
            let key = self.slab_key.load(Ordering::Relaxed);
            if key == UNASSIGNED_SLAB_KEY {
                return None;
            }
            // Phase 1: Validate open & capacity under brief immutable borrows, then release!
            {
                let slab = tls.slab.borrow();
                let Some(entry) = slab.get(key as usize) else {
                    return Some(Err((self.closed_kind(), reply.take())));
                };
                if entry.generation != self.generation {
                    return Some(Err((self.closed_kind(), reply.take())));
                }
                let Some(cell) = entry.cell.as_any_ref().downcast_ref::<PinnedCell<A>>() else {
                    return Some(Err((self.closed_kind(), reply.take())));
                };
                if cell.local_closed.get() {
                    return Some(Err((self.closed_kind(), reply.take())));
                }
                if cell.local_queue.borrow().len() >= cell.local_capacity {
                    // Slow full branch: check `alive` so `send_wait` never spins if
                    // another thread concurrently marked this actor `Unresponsive`!
                    if !self.alive.load(Ordering::Acquire) {
                        return Some(Err((self.closed_kind(), reply.take())));
                    }
                    cell.local_full_hit.set(true);
                    return Some(Err((SendErrorKind::MailboxFull, reply.take())));
                }
            }

            // Phase 2: Invoke `pack()` with ZERO `RefCell` borrows held!
            let envelope = pack();

            // Phase 3: Re-borrow `slab` and enqueue; handle rare re-entrant close outside borrows.
            let mut rejected_after_pack: Option<(A::Envelope, Option<RawReplyHandle>)> = None;
            let mut need_enqueue = false;
            {
                let slab = tls.slab.borrow();
                if let Some(entry) = slab.get(key as usize)
                    && entry.generation == self.generation
                    && let Some(cell) = entry.cell.as_any_ref().downcast_ref::<PinnedCell<A>>()
                    && !cell.local_closed.get()
                {
                    cell.local_queue.borrow_mut().push_back(MailboxItem {
                        envelope,
                        reply: reply.take(),
                        sender: sender.take(),
                        via_ref,
                        is_timer: false,
                        trace_link: None,
                    });
                    tls.fast_enqueues
                        .set(tls.fast_enqueues.get().wrapping_add(1));
                    need_enqueue = !cell.local_scheduled.replace(true);
                } else {
                    rejected_after_pack = Some((envelope, reply.take()));
                }
            }

            if let Some((env, rep)) = rejected_after_pack {
                if let Some(r) = rep {
                    r.fail(CallFailure::TargetStopped);
                    let _ = catch_unwind(AssertUnwindSafe(|| drop(env)));
                } else {
                    let _ = catch_unwind(AssertUnwindSafe(|| {
                        env.notify_undelivered(None, &StopReason::Shutdown);
                    }));
                }
                return Some(Ok(()));
            }
            if need_enqueue {
                tls.enqueue_local_ready(key as usize);
            }
            Some(Ok(()))
        });
        if let Some(res) = local_attempt {
            return res;
        }

        // 2. Cross-core / Shared-pool path: bounded `remote_inbox` + coalesced wakeup.
        if !self.alive.load(Ordering::Acquire) {
            return Err((self.closed_kind(), reply));
        }
        self.remote_inbox
            .try_push_with(reply, sender, via_ref, pack)?;
        self.notify_remote();
        Ok(())
    }

    fn wait_for_space<'a>(&'a self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let local_notified = self.local_space_notify.notified();
            tokio::pin!(local_notified);
            local_notified.as_mut().enable();

            if !self.alive.load(Ordering::Acquire) {
                return;
            }
            if is_on_shard(self.system_id, self.shard) {
                if !self.is_local_full_on_current_shard() {
                    return;
                }
                local_notified.await;
            } else {
                self.remote_inbox.wait_for_space().await;
            }
        })
    }
}

impl<A: Actor> ProcessRuntime<A> for PinnedInboxBridge<A> {
    #[inline]
    fn pid(&self) -> &Pid {
        &self.pid
    }

    #[inline]
    fn path(&self) -> Option<&str> {
        self.path.as_deref()
    }

    #[inline]
    fn parent(&self) -> Option<&Pid> {
        self.parent.as_ref()
    }

    #[inline]
    fn self_pid(&self) -> ActorPid<A> {
        let ep = self
            .self_weak
            .upgrade()
            .expect("self_pid invoked while PinnedInboxBridge is alive");
        let fast = FastTarget::Pinned(ep as Arc<dyn ProcessEndpoint<A>>);
        ActorPid::from_parts(self.pid.clone(), self.system.clone(), fast)
    }

    #[inline]
    fn system(&self) -> Option<Arc<SystemInner>> {
        self.system.upgrade()
    }

    #[inline]
    fn supervisor(&self) -> &Arc<SupervisorCore> {
        &self.supervisor
    }

    fn push_callback(&self, cb: ActorCallback<A>) -> bool {
        if !self.alive.load(Ordering::Acquire) {
            return false;
        }
        if self.remote_inbox.push_sys(SysCmd::Callback(cb)).is_ok() {
            self.schedule_same_core_or_remote();
            true
        } else {
            false
        }
    }

    fn reserve_inflight(&self) -> Result<(RequestId, Arc<AtomicBool>, Arc<Notify>), CapacityError> {
        self.inflight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .reserve()
    }

    fn finish_inflight(&self, id: RequestId) -> bool {
        self.inflight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .finish(id)
    }

    fn cancel_request(&self, id: RequestId) -> bool {
        let removed = self
            .inflight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(id);
        if let Some(entry) = removed {
            entry.canceled.store(true, Ordering::Release);
            entry.notify.notify_waiters();
            true
        } else {
            false
        }
    }

    fn incarnation_cancel(&self) -> (Arc<AtomicBool>, Arc<Notify>) {
        (
            Arc::clone(&self.incarnation_canceled),
            Arc::clone(&self.incarnation_notify),
        )
    }

    fn schedule_self_after(
        &self,
        delay: Duration,
        pack: Box<dyn FnOnce() -> A::Envelope + Send + 'static>,
    ) -> Result<TimerRef, Box<dyn FnOnce() -> A::Envelope + Send + 'static>> {
        let Some(sys) = self.system.upgrade() else {
            return Err(pack);
        };
        let target_id = self.pid.id;
        let target_shard = self.pid.shard;
        let weak_self = self.self_weak.clone();
        let inc_canceled = Arc::clone(&self.incarnation_canceled);
        let trace_link = if self.diag_flags.hook_installed.load(Ordering::Relaxed) {
            sys.diagnostics.capture_link(&self.pid)
        } else {
            None
        };

        let mut pack_slot = Some(pack);
        let action: Box<dyn FnOnce() + Send + 'static> = Box::new(move || {
            if inc_canceled.load(Ordering::Acquire) {
                return;
            }
            let Some(bridge) = weak_self.upgrade() else {
                return;
            };
            if let Some(pack_fn) = pack_slot.take() {
                let mut f_opt = Some(pack_fn);
                let mut closure = || (f_opt.take().expect("pack once"))();
                let sender = Some(CompactSender::LocalPid {
                    id: target_id,
                    shard: target_shard,
                });
                if bridge.alive.load(Ordering::Acquire)
                    && bridge
                        .remote_inbox
                        .try_push_with_timer(None, sender, false, true, trace_link, &mut closure)
                        .is_ok()
                {
                    bridge.schedule_same_core_or_remote();
                }
            }
        });

        match sys.timers.schedule(target_id, delay, action) {
            Ok(timer_ref) => Ok(timer_ref),
            Err(_) => Err(Box::new(|| unreachable!("timer system shutting down"))),
        }
    }

    fn set_strategy(&self, strategy: Strategy, max_restarts: usize, window: Duration) {
        self.supervisor.set_strategy(strategy, max_restarts, window);
    }

    fn monitor(&self, target: &Pid) -> Result<MonitorRef, CapacityError> {
        let Some(sys) = self.system.upgrade() else {
            return Err(CapacityError {
                kind: "system_shutdown",
                limit: 0,
            });
        };
        let Some(this) = self.self_weak.upgrade() else {
            return Err(CapacityError {
                kind: "monitors",
                limit: 0,
            });
        };
        let self_erased: Arc<dyn ErasedProcess> = this;
        observe_monitor(&self.pid, &self_erased, &self.observe, &sys, target)
    }

    fn demonitor(&self, mref: MonitorRef) {
        let sys_opt = self.system.upgrade();
        observe_demonitor(
            &self.pid,
            &self.observe,
            &self.remote_inbox,
            sys_opt.as_deref(),
            mref,
        );
    }

    fn link(&self, target: &Pid) -> Result<(), CapacityError> {
        let Some(sys) = self.system.upgrade() else {
            return Err(CapacityError {
                kind: "system_shutdown",
                limit: 0,
            });
        };
        let Some(this) = self.self_weak.upgrade() else {
            return Err(CapacityError {
                kind: "links",
                limit: 0,
            });
        };
        let self_erased: Arc<dyn ErasedProcess> = this;
        observe_link(&self.pid, &self_erased, &self.observe, &sys, target)
    }

    fn unlink(&self, target: &Pid) {
        let sys_opt = self.system.upgrade();
        observe_unlink(&self.pid, &self.observe, sys_opt.as_deref(), target);
    }

    fn set_trap_exit(&self, enabled: bool) {
        self.observe.set_trap_exit(enabled);
    }

    fn is_trapping_exit(&self) -> bool {
        self.observe.is_trapping_exit()
    }
}

/// Thread-local actor cell stored **exclusively** inside the target shard's
/// `PINNED_SLAB` (`Rc<PinnedCell<A>>`, never crosses OS thread boundaries).
/// Drained mailbox artifacts produced when closing a pinned actor for termination.
struct PinnedTerminatedDrain<A: Actor> {
    held_ref_swap: bool,
    drained_b: Vec<MailboxItem<A>>,
    preserved: Option<PreservedBox>,
    drained_sys: Vec<SysCmd<A>>,
}

struct PinnedCell<A: Actor> {
    slab_key: usize,
    generation: u64,
    local_capacity: usize,
    state: RefCell<Option<ActorSlot<A>>>,
    preserved_queue: RefCell<VecDeque<MailboxItem<A>>>,
    local_queue: RefCell<VecDeque<MailboxItem<A>>>,
    has_preserved: Cell<bool>,
    remote_dirty: Cell<bool>,
    local_closed: Cell<bool>,
    termination_started: Cell<bool>,
    local_scheduled: Cell<bool>,
    local_full_hit: Cell<bool>,
    async_busy: Cell<bool>,
    pending_after_async: Cell<bool>,
    ctx_state: RefCell<Option<ActorCtxState<A>>>,
    bridge: Arc<PinnedInboxBridge<A>>,
}

enum SysDrainOutcome {
    Continue,
    Stop(StopReason),
    Panicked(String),
}

enum BatchStep<A: Actor> {
    Continue,
    AsyncCheckout(MailboxItem<A>),
    Stop(StopReason),
    Panicked(String),
}

impl<A: Actor> PinnedCell<A> {
    fn new(
        slab_key: usize,
        local_capacity: usize,
        bridge: Arc<PinnedInboxBridge<A>>,
    ) -> Rc<Self> {
        let generation = bridge.generation;
        let runtime: Arc<dyn ProcessRuntime<A>> =
            Arc::clone(&bridge) as Arc<dyn ProcessRuntime<A>>;
        let ctx_state = ActorCtxState::with_runtime(bridge.pid.clone(), None, runtime);
        Rc::new(Self {
            slab_key,
            generation,
            local_capacity: local_capacity.max(1),
            state: RefCell::new(None),
            preserved_queue: RefCell::new(VecDeque::new()),
            local_queue: RefCell::new(VecDeque::with_capacity(local_capacity.clamp(1, 16))),
            has_preserved: Cell::new(false),
            remote_dirty: Cell::new(true),
            local_closed: Cell::new(false),
            termination_started: Cell::new(false),
            local_scheduled: Cell::new(false),
            local_full_hit: Cell::new(false),
            async_busy: Cell::new(false),
            pending_after_async: Cell::new(false),
            ctx_state: RefCell::new(Some(ctx_state)),
            bridge,
        })
    }

    fn prepend_preserved(&self, mut items: VecDeque<MailboxItem<A>>) {
        if items.is_empty() {
            return;
        }
        let mut q = self.preserved_queue.borrow_mut();
        while let Some(item) = items.pop_back() {
            q.push_front(item);
        }
        self.has_preserved.set(true);
    }

    #[inline]
    fn has_pending_work(&self) -> bool {
        (self.has_preserved.get() && !self.preserved_queue.borrow().is_empty())
            || !self.local_queue.borrow().is_empty()
            || (self.remote_dirty.get() && self.bridge.remote_inbox.has_pending_work())
    }

    #[inline]
    fn schedule_self(&self) {
        if !self.local_closed.get() && !self.local_scheduled.replace(true) {
            enqueue_local_ready(self.slab_key);
        }
    }

    fn take_actor_checked_out(&self) -> Option<A> {
        let mut slot = self.state.borrow_mut();
        match slot.take() {
            Some(ActorSlot::Alive(actor)) => Some(actor),
            other => {
                *slot = other;
                None
            }
        }
    }

    fn return_actor_checked_in(&self, actor: A) {
        *self.state.borrow_mut() = Some(ActorSlot::Alive(actor));
    }

    fn remove_from_slab(&self) {
        let removed = SHARD_TLS.with(|tls| {
            let mut slab = tls.slab.borrow_mut();
            let matches = slab
                .get(self.slab_key)
                .is_some_and(|e| e.generation == self.generation);
            if matches {
                Some(slab.remove(self.slab_key))
            } else {
                None
            }
        });
        drop(removed);
    }

    fn should_hold_ref_swap(&self, reason: &StopReason) -> bool {
        self.bridge.path.is_some()
            && !matches!(reason, StopReason::Shutdown)
            && !self.bridge.unresponsive.load(Ordering::Acquire)
            && self
                .bridge
                .parent_link
                .as_ref()
                .is_some_and(|l| l.preserve_ref && l.parent.upgrade().is_some())
    }

    fn close_mailboxes_and_partition(&self, reason: &StopReason) -> PinnedTerminatedDrain<A> {
        let hold_ref_swap = self.should_hold_ref_swap(reason);
        if hold_ref_swap {
            // Set `ref_swap = true` BEFORE `local_closed = true`, `alive = false`,
            // or `remove_from_slab()` so concurrent `ActorRef` callers ALWAYS see
            // `ClosedForRefSwap` instead of spurious `Closed`!
            self.bridge.ref_swap.store(true, Ordering::Release);
            self.bridge.remote_inbox.set_ref_swap();
            self.local_closed.set(true);
            self.bridge.alive.store(false, Ordering::Release);
            self.bridge.cancel_all_inflight();
            self.bridge.local_space_notify.notify_waiters();
            self.remove_from_slab();

            let drained_preserved = std::mem::take(&mut *self.preserved_queue.borrow_mut());
            let drained_local = std::mem::take(&mut *self.local_queue.borrow_mut());
            let (drained_remote, drained_sys) =
                self.bridge.remote_inbox.close_for_ref_swap_and_drain();
            let mut drop_items = Vec::new();
            let mut preserved = VecDeque::new();
            for item in drained_preserved
                .into_iter()
                .chain(drained_local)
                .chain(drained_remote)
            {
                if item.via_ref {
                    preserved.push_back(item);
                } else {
                    drop_items.push(item);
                }
            }
            let preserved_box = if preserved.is_empty() {
                None
            } else {
                Some(PreservedBox::new(preserved))
            };
            PinnedTerminatedDrain {
                held_ref_swap: true,
                drained_b: drop_items,
                preserved: preserved_box,
                drained_sys,
            }
        } else {
            self.local_closed.set(true);
            self.bridge.alive.store(false, Ordering::Release);
            self.bridge.cancel_all_inflight();
            self.bridge.local_space_notify.notify_waiters();
            self.remove_from_slab();

            if let Some(sys) = self.bridge.system.upgrade() {
                sys.unregister_process(self.bridge.pid.id, self.bridge.path.as_deref());
            }
            let drained_preserved = std::mem::take(&mut *self.preserved_queue.borrow_mut());
            let drained_local = std::mem::take(&mut *self.local_queue.borrow_mut());
            let (drained_remote, drained_sys) = self.bridge.remote_inbox.close_and_drain();
            let drop_items: Vec<MailboxItem<A>> = drained_preserved
                .into_iter()
                .chain(drained_local)
                .chain(drained_remote)
                .collect();
            PinnedTerminatedDrain {
                held_ref_swap: false,
                drained_b: drop_items,
                preserved: None,
                drained_sys,
            }
        }
    }

    fn drain_sys_commands(
        &self,
        actor: &mut A,
        ctx_state: &mut ActorCtxState<A>,
    ) -> SysDrainOutcome {
        let mut sys_cmds = Vec::new();
        self.bridge
            .remote_inbox
            .pop_sys_batch(&mut sys_cmds, SYS_BATCH_LIMIT);
        let mut iter = sys_cmds.into_iter();
        let mut outcome = SysDrainOutcome::Continue;
        for cmd in iter.by_ref() {
            match cmd {
                SysCmd::Stop(reason) => {
                    outcome = SysDrainOutcome::Stop(reason);
                    break;
                }
                SysCmd::Callback(cb) => {
                    ctx_state.compact_sender = None;
                    ctx_state.cached_sender = None;
                    if let Err(payload) = catch_unwind(AssertUnwindSafe(|| {
                        cb(actor, &mut ctx_state.as_ctx());
                    })) {
                        outcome = SysDrainOutcome::Panicked(panic_payload_to_string(&*payload));
                        break;
                    }
                    if let Some(fault) = ctx_state.fault.take() {
                        outcome = SysDrainOutcome::Stop(StopReason::Fault(format!("{fault:?}")));
                        break;
                    }
                    if ctx_state.stop_requested {
                        outcome = SysDrainOutcome::Stop(StopReason::Normal);
                        break;
                    }
                }
                SysCmd::Signal(sig) => {
                    if let Signal::Down(ref d) = sig
                        && !self.bridge.observe.consume_outbound_monitor(d.monitor_ref)
                    {
                        continue;
                    }
                    ctx_state.compact_sender = None;
                    ctx_state.cached_sender = None;
                    match catch_unwind(AssertUnwindSafe(|| {
                        actor.on_signal(sig, &mut ctx_state.as_ctx())
                    })) {
                        Err(payload) => {
                            outcome = SysDrainOutcome::Panicked(panic_payload_to_string(&*payload));
                            break;
                        }
                        Ok(Err(fault)) => {
                            outcome =
                                SysDrainOutcome::Stop(StopReason::Fault(format!("{fault:?}")));
                            break;
                        }
                        Ok(Ok(())) => {
                            if ctx_state.stop_requested {
                                outcome = SysDrainOutcome::Stop(StopReason::Normal);
                                break;
                            }
                        }
                    }
                }
                SysCmd::Inspect(req) => {
                    if req.is_closed() {
                        continue;
                    }
                    // Runs strictly on THIS pinned OS thread with exclusive access to `!Send` `&A`!
                    match catch_unwind(AssertUnwindSafe(|| actor.inspect())) {
                        Ok(state_json) => req.send(state_json),
                        Err(payload) => {
                            drop(req);
                            outcome = SysDrainOutcome::Panicked(panic_payload_to_string(&*payload));
                            break;
                        }
                    }
                }
            }
        }
        for leftover in iter {
            let _ = catch_unwind(AssertUnwindSafe(|| drop(leftover)));
        }
        outcome
    }

    fn terminate_normal(self: &Rc<Self>, actor: A, reason: StopReason) {
        if self.termination_started.replace(true) {
            let _ = catch_unwind(AssertUnwindSafe(|| drop(actor)));
            return;
        }
        *self.state.borrow_mut() = Some(ActorSlot::Stopped);
        let drain = self.close_mailboxes_and_partition(&reason);
        // Always seal supervisor BEFORE `on_stop` so `on_stop` cannot leak orphans!
        let has_children = self.bridge.supervisor.mark_shutting_down();

        if has_children {
            let cell = Rc::clone(self);
            let sup = Arc::clone(&self.bridge.supervisor);
            let actor_guard = PanicSafeActorDrop(Some(actor));
            let local_guard = LocalTaskGuard::enter();
            // Drive reverse-order child shutdown on `LocalSet` so `!Send` `actor`
            // stays strictly on this pinned OS thread without blocking it!
            tokio::task::spawn_local(async move {
                let _local_guard = local_guard;
                shutdown_all_children_reverse(sup).await;
                let a = actor_guard.take();
                cell.finish_terminate_normal(a, reason, drain);
            });
            return;
        }

        self.finish_terminate_normal(actor, reason, drain);
    }

    fn finish_terminate_normal(
        &self,
        actor: A,
        reason: StopReason,
        drain: PinnedTerminatedDrain<A>,
    ) {
        let mut actor_opt = Some(actor);
        let stop_panicked = {
            let _guard = SyncTurnGuard::enter(&self.bridge.pid);
            let mut ctx_state = self.ctx_state.borrow_mut().take().unwrap_or_else(|| {
                ActorCtxState::with_runtime(
                    self.bridge.pid.clone(),
                    None,
                    Arc::clone(&self.bridge) as Arc<dyn ProcessRuntime<A>>,
                )
            });
            ctx_state.compact_sender = None;
            ctx_state.cached_sender = None;
            ctx_state.stop_requested = false;
            ctx_state.fault = None;
            let res = catch_unwind(AssertUnwindSafe(|| {
                if let Some(a) = actor_opt.as_mut() {
                    a.on_stop(&reason, &mut ctx_state.as_ctx());
                }
            }));
            res.is_err()
        };

        if stop_panicked {
            let poisoned = actor_opt.take();
            let _ = catch_unwind(AssertUnwindSafe(|| drop(poisoned)));
        }

        let call_fail = match &reason {
            StopReason::Fault(_) | StopReason::Panicked(_) => CallFailure::ProcessCrashed,
            StopReason::Unresponsive => CallFailure::Unresponsive,
            _ => CallFailure::TargetStopped,
        };

        for item in drain.drained_b {
            if let Some(reply) = item.reply {
                reply.fail(call_fail);
                let _ = catch_unwind(AssertUnwindSafe(|| drop(item.envelope)));
            } else if catch_unwind(AssertUnwindSafe(|| {
                item.envelope
                    .notify_undelivered(actor_opt.as_mut(), &reason);
            }))
            .is_err()
                && let Some(poisoned) = actor_opt.take()
            {
                let _ = catch_unwind(AssertUnwindSafe(|| drop(poisoned)));
            }
        }

        if let Some(a) = actor_opt {
            let _ = catch_unwind(AssertUnwindSafe(|| drop(a)));
        }
        for cmd in drain.drained_sys {
            let _ = catch_unwind(AssertUnwindSafe(|| drop(cmd)));
        }
        let _ = self.ctx_state.borrow_mut().take();

        self.finalize_termination(reason, drain.held_ref_swap, drain.preserved);
    }

    fn terminate_poisoned(self: &Rc<Self>, actor: Option<A>, panic_msg: String) {
        if self.termination_started.replace(true) {
            if let Some(a) = actor {
                let _ = catch_unwind(AssertUnwindSafe(|| drop(a)));
            }
            return;
        }
        let reason = StopReason::Panicked(panic_msg);
        *self.state.borrow_mut() = Some(ActorSlot::Poisoned);
        let drain = self.close_mailboxes_and_partition(&reason);
        let has_children = self.bridge.supervisor.mark_shutting_down();

        // Drop poisoned `!Send` actor on this pinned OS thread BEFORE stopping children/dead-letters.
        if let Some(a) = actor {
            let _ = catch_unwind(AssertUnwindSafe(|| drop(a)));
        }

        if has_children {
            let cell = Rc::clone(self);
            let sup = Arc::clone(&self.bridge.supervisor);
            let local_guard = LocalTaskGuard::enter();
            tokio::task::spawn_local(async move {
                let _local_guard = local_guard;
                shutdown_all_children_reverse(sup).await;
                cell.finish_terminate_poisoned(reason, drain);
            });
            return;
        }

        self.finish_terminate_poisoned(reason, drain);
    }

    fn finish_terminate_poisoned(&self, reason: StopReason, drain: PinnedTerminatedDrain<A>) {
        for item in drain.drained_b {
            if let Some(reply) = item.reply {
                reply.fail(CallFailure::ProcessCrashed);
                let _ = catch_unwind(AssertUnwindSafe(|| drop(item.envelope)));
            } else {
                let _ = catch_unwind(AssertUnwindSafe(|| {
                    item.envelope.notify_undelivered(None, &reason);
                }));
            }
        }

        for cmd in drain.drained_sys {
            let _ = catch_unwind(AssertUnwindSafe(|| drop(cmd)));
        }
        let _ = self.ctx_state.borrow_mut().take();

        self.finalize_termination(reason, drain.held_ref_swap, drain.preserved);
    }

    fn finalize_termination(
        &self,
        reason: StopReason,
        held_ref_swap: bool,
        preserved: Option<PreservedBox>,
    ) {
        if self
            .bridge
            .terminated_finalized
            .swap(true, Ordering::AcqRel)
        {
            if let Some(p) = preserved {
                p.discard(&reason);
            }
            return;
        }

        let remote_obs = self
            .bridge
            .system
            .upgrade()
            .and_then(|s| s.remote_observer());
        self.bridge
            .observe
            .fire_on_terminate(&self.bridge.pid, &reason, remote_obs.as_deref());

        let stop_reason_for_diag = reason.clone();
        if let Some(ref link) = self.bridge.parent_link {
            link.term_signal.mark_done();
            if let Some(parent) = link.parent.upgrade() {
                parent.on_child_exited(ChildExitEvent {
                    child_key: link.child_key,
                    pid: self.bridge.pid.clone(),
                    path: self.bridge.path.clone(),
                    reason,
                    preserved,
                    held_ref_swap,
                });
            } else {
                if held_ref_swap
                    && let Some(sys) = self.bridge.system.upgrade()
                {
                    sys.finish_ref_swap_abort(self.bridge.path.as_deref(), self.bridge.pid.id);
                }
                if let Some(p) = preserved {
                    p.discard(&reason);
                }
            }
        } else if let Some(p) = preserved {
            p.discard(&reason);
        }

        if let Some(sys) = self.bridge.system.upgrade() {
            sys.diagnostics
                .record_stop(&self.bridge.pid, &stop_reason_for_diag);
            sys.on_actor_terminated();
        }
    }

    fn drive_local_async_checkout(self: Rc<Self>, actor: A, item: MailboxItem<A>) {
        self.async_busy.set(true);
        self.bridge.async_busy_flag.store(true, Ordering::Relaxed);
        let sender = item
            .sender
            .as_ref()
            .map(|c| c.materialize(&self.bridge.pid.node, self.bridge.pid.boot_id));
        let pid = self.bridge.pid.clone();
        let is_timer = item.is_timer;
        let trace_link = item.trace_link;

        let fut: LocalAsyncStepFuture<A> = if item.envelope.is_local_async() {
            item.envelope
                .dispatch_local_async(item.reply, actor, pid.clone(), sender)
        } else {
            let send_fut = item
                .envelope
                .dispatch_async(item.reply, actor, pid.clone(), sender);
            Box::pin(send_fut)
        };

        let cell = Rc::clone(&self);
        let local_guard = LocalTaskGuard::enter();
        tokio::task::spawn_local(async move {
            let _local_guard = local_guard;
            let turn_start = cell
                .bridge
                .diag_flags
                .timing_enabled
                .load(Ordering::Relaxed)
                .then(Instant::now);
            let hook_meta = if cell.bridge.diag_flags.hook_installed.load(Ordering::Relaxed) {
                cell.bridge
                    .system
                    .upgrade()
                    .and_then(|s| s.diagnostics.observer_hook())
                    .map(|hook| AsyncPollHook {
                        hook,
                        path: cell.bridge.path.clone(),
                        type_name: A::name(),
                        shard: Some(cell.bridge.shard),
                        is_timer,
                        cause_link: trace_link,
                    })
            } else {
                None
            };
            let res = CatchUnwindFuture::with_hook(pid, fut, hook_meta).await;
            cell.async_busy.set(false);
            cell.bridge.async_busy_flag.store(false, Ordering::Relaxed);
            let prev = cell.bridge.messages_processed.load(Ordering::Relaxed);
            cell.bridge
                .messages_processed
                .store(prev.saturating_add(1), Ordering::Relaxed);
            if let Some(t0) = turn_start {
                record_turn_duration(
                    &cell.bridge.total_turn_nanos,
                    &cell.bridge.max_turn_nanos,
                    u64::try_from(t0.elapsed().as_nanos()).unwrap_or(u64::MAX),
                );
            }
            match res {
                Ok(out) => {
                    if cell.bridge.unresponsive.load(Ordering::Acquire) {
                        cell.terminate_normal(out.actor, StopReason::Unresponsive);
                        return;
                    }
                    if cell.termination_started.get() {
                        let _ = catch_unwind(AssertUnwindSafe(|| drop(out.actor)));
                        return;
                    }
                    if let Err(fault) = out.result {
                        cell.terminate_normal(out.actor, StopReason::Fault(format!("{fault:?}")));
                    } else if out.stop_requested {
                        cell.terminate_normal(out.actor, StopReason::Normal);
                    } else {
                        cell.return_actor_checked_in(out.actor);
                        if cell.pending_after_async.replace(false) || cell.has_pending_work() {
                            cell.schedule_self();
                        }
                    }
                }
                Err(panic_msg) => {
                    cell.terminate_poisoned(None, panic_msg);
                }
            }
        });
    }

    fn dispatch_sync_item(
        &self,
        actor: &mut A,
        ctx_state: &mut ActorCtxState<A>,
        item: MailboxItem<A>,
        hook: Option<&Arc<dyn ObserverHook>>,
    ) -> BatchStep<A> {
        if item.envelope.is_local_async() || item.envelope.is_async() {
            return BatchStep::AsyncCheckout(item);
        }

        ctx_state.compact_sender = item.sender;
        ctx_state.cached_sender = None;
        let span_guard = hook.map(|h| {
            TurnHookGuard::enter(
                Arc::clone(h),
                &TurnSpanContext {
                    pid: &self.bridge.pid,
                    path: self.bridge.path.as_deref(),
                    type_name: A::name(),
                    shard: Some(self.bridge.shard),
                    cause_link: item.trace_link,
                    is_timer: item.is_timer,
                },
            )
        });
        let step = match catch_unwind(AssertUnwindSafe(|| {
            item.envelope
                .dispatch_sync(item.reply, actor, &mut ctx_state.as_ctx())
        })) {
            Err(payload) => BatchStep::Panicked(panic_payload_to_string(&*payload)),
            Ok(Err(fault)) => BatchStep::Stop(StopReason::Fault(format!("{fault:?}"))),
            Ok(Ok(())) if ctx_state.stop_requested => BatchStep::Stop(StopReason::Normal),
            Ok(Ok(())) => BatchStep::Continue,
        };
        drop(span_guard);
        step
    }

    fn drain_preserved_batch(
        &self,
        actor: &mut A,
        ctx_state: &mut ActorCtxState<A>,
        processed: &mut usize,
        hook: Option<&Arc<dyn ObserverHook>>,
    ) -> (BatchStep<A>, bool) {
        let mut drained_any = false;
        for _ in 0..LOCAL_BATCH_LIMIT {
            let Some(item) = self.preserved_queue.borrow_mut().pop_front() else {
                break;
            };
            drained_any = true;
            *processed += 1;
            let step = self.dispatch_sync_item(actor, ctx_state, item, hook);
            if !matches!(step, BatchStep::Continue) {
                return (step, true);
            }
        }
        let still_has_preserved = !self.preserved_queue.borrow().is_empty();
        if !still_has_preserved {
            self.has_preserved.set(false);
        }
        (BatchStep::Continue, drained_any && still_has_preserved)
    }

    #[inline]
    fn drain_local_batch(
        &self,
        actor: &mut A,
        ctx_state: &mut ActorCtxState<A>,
        processed: &mut usize,
        hook: Option<&Arc<dyn ObserverHook>>,
    ) -> (BatchStep<A>, bool) {
        for _ in 0..LOCAL_BATCH_LIMIT {
            let Some(item) = self.local_queue.borrow_mut().pop_front() else {
                return (BatchStep::Continue, false);
            };
            if self.local_full_hit.get() {
                self.local_full_hit.set(false);
                self.bridge.local_space_notify.notify_waiters();
            }
            *processed += 1;
            let step = self.dispatch_sync_item(actor, ctx_state, item, hook);
            if !matches!(step, BatchStep::Continue) {
                return (step, true);
            }
        }
        (BatchStep::Continue, true)
    }

    fn drain_remote_batch(
        &self,
        actor: &mut A,
        ctx_state: &mut ActorCtxState<A>,
        processed: &mut usize,
        hook: Option<&Arc<dyn ObserverHook>>,
    ) -> BatchStep<A> {
        if let Some(mut batch) = self.bridge.remote_inbox.pop_batch(DEFAULT_BATCH_LIMIT) {
            while let Some(item) = batch.pop_next() {
                *processed += 1;
                let step = self.dispatch_sync_item(actor, ctx_state, item, hook);
                if !matches!(step, BatchStep::Continue) {
                    return step;
                }
            }
        }
        BatchStep::Continue
    }
}

impl<A: Actor> ErasedPinnedCell for PinnedCell<A> {
    #[inline]
    fn as_any_ref(&self) -> &dyn Any {
        self
    }

    #[inline]
    fn mark_remote_dirty(&self) {
        self.remote_dirty.set(true);
    }

    #[inline]
    fn mark_local_scheduled(&self) -> bool {
        !self.local_closed.get() && !self.local_scheduled.replace(true)
    }

    fn mark_unresponsive_on_shard(&self) {
        self.local_closed.set(true);
        self.has_preserved.set(false);
        self.bridge.local_space_notify.notify_waiters();
        let drained_preserved = std::mem::take(&mut *self.preserved_queue.borrow_mut());
        let drained_local = std::mem::take(&mut *self.local_queue.borrow_mut());
        for item in drained_preserved.into_iter().chain(drained_local) {
            if let Some(reply) = item.reply {
                reply.fail(CallFailure::Unresponsive);
                let _ = catch_unwind(AssertUnwindSafe(|| drop(item.envelope)));
            } else {
                let _ = catch_unwind(AssertUnwindSafe(|| {
                    item.envelope
                        .notify_undelivered(None, &StopReason::Unresponsive);
                }));
            }
        }
    }

    #[allow(clippy::too_many_lines)]
    fn run_turn(self: Rc<Self>) -> usize {
        self.local_scheduled.set(false);
        if self.termination_started.get() || self.local_closed.get() {
            return 0;
        }
        if self.async_busy.get() {
            self.pending_after_async.set(true);
            // Publish local + preserved queue depth even while checked out in `local_async`
            // so Web/TUI watermarks never show 0% for a saturated async-blocked Pinned actor!
            self.bridge.local_depth_hint.store(
                self.local_queue
                    .borrow()
                    .len()
                    .saturating_add(self.preserved_queue.borrow().len()),
                Ordering::Relaxed,
            );
            return 0;
        }

        let Some(mut actor) = self.take_actor_checked_out() else {
            return 0;
        };

        // Zero timing overhead when disabled: `Instant::now()` is skipped completely!
        let turn_start = self
            .bridge
            .diag_flags
            .timing_enabled
            .load(Ordering::Relaxed)
            .then(Instant::now);
        let hook = if self.bridge.diag_flags.hook_installed.load(Ordering::Relaxed) {
            self.bridge
                .system
                .upgrade()
                .and_then(|s| s.diagnostics.observer_hook())
        } else {
            None
        };

        let mut processed = 0usize;
        let remote_dirty = self.remote_dirty.get();
        let mut local_maybe_more = false;
        let mut preserved_more = false;

        // Borrow `ActorCtxState<A>` IN PLACE to avoid moving 160B in & out on every hop;
        // drop `ctx_guard` explicitly BEFORE `terminate_normal` / `terminate_poisoned`.
        let step = {
            let mut ctx_guard = self.ctx_state.borrow_mut();
            let ctx_state = ctx_guard.get_or_insert_with(|| {
                ActorCtxState::with_runtime(
                    self.bridge.pid.clone(),
                    None,
                    Arc::clone(&self.bridge) as Arc<dyn ProcessRuntime<A>>,
                )
            });
            ctx_state.compact_sender = None;
            ctx_state.cached_sender = None;
            ctx_state.stop_requested = false;
            ctx_state.fault = None;

            let _turn_guard = SyncTurnGuard::enter(&self.bridge.pid);

            let sys_outcome = if remote_dirty && self.bridge.remote_inbox.has_sys_work() {
                self.drain_sys_commands(&mut actor, ctx_state)
            } else {
                SysDrainOutcome::Continue
            };

            let step = match sys_outcome {
                SysDrainOutcome::Continue => {
                    // Strictly drain ALL `PreserveRef` items in FIFO order before touching
                    // `local_queue` or `remote_inbox` (even when `preserved.len() > 64`)!
                    let (pstep, more_preserved) = if self.has_preserved.get() {
                        self.drain_preserved_batch(&mut actor, ctx_state, &mut processed, hook.as_ref())
                    } else {
                        (BatchStep::Continue, false)
                    };
                    preserved_more = more_preserved;
                    if !matches!(pstep, BatchStep::Continue) || more_preserved {
                        pstep
                    } else {
                        let (lstep, lmore) =
                            self.drain_local_batch(&mut actor, ctx_state, &mut processed, hook.as_ref());
                        local_maybe_more = lmore;
                        match lstep {
                            BatchStep::Continue if remote_dirty => {
                                self.drain_remote_batch(&mut actor, ctx_state, &mut processed, hook.as_ref())
                            }
                            other => other,
                        }
                    }
                }
                SysDrainOutcome::Stop(reason) => BatchStep::Stop(reason),
                SysDrainOutcome::Panicked(msg) => BatchStep::Panicked(msg),
            };

            ctx_state.compact_sender = None;
            ctx_state.cached_sender = None;
            step
        };

        // Single-writer relaxed stores (zero RMW / zero `lock` prefix!).
        if processed > 0 {
            let sync_done = if matches!(step, BatchStep::AsyncCheckout(_)) {
                processed.saturating_sub(1)
            } else {
                processed
            };
            if sync_done > 0 {
                let prev = self.bridge.messages_processed.load(Ordering::Relaxed);
                self.bridge
                    .messages_processed
                    .store(prev.saturating_add(sync_done as u64), Ordering::Relaxed);
            }
        }
        self.bridge.local_depth_hint.store(
            self.local_queue
                .borrow()
                .len()
                .saturating_add(self.preserved_queue.borrow().len()),
            Ordering::Relaxed,
        );
        if let Some(t0) = turn_start {
            record_turn_duration(
                &self.bridge.total_turn_nanos,
                &self.bridge.max_turn_nanos,
                u64::try_from(t0.elapsed().as_nanos()).unwrap_or(u64::MAX),
            );
        }

        match step {
            BatchStep::Stop(reason) => self.terminate_normal(actor, reason),
            BatchStep::Panicked(msg) => self.terminate_poisoned(Some(actor), msg),
            BatchStep::AsyncCheckout(item) => {
                if self.bridge.unresponsive.load(Ordering::Acquire) {
                    if let Some(reply) = item.reply {
                        reply.fail(CallFailure::Unresponsive);
                        let _ = catch_unwind(AssertUnwindSafe(|| drop(item.envelope)));
                    } else {
                        let _ = catch_unwind(AssertUnwindSafe(|| {
                            item.envelope
                                .notify_undelivered(None, &StopReason::Unresponsive);
                        }));
                    }
                    self.terminate_normal(actor, StopReason::Unresponsive);
                } else {
                    self.drive_local_async_checkout(actor, item);
                }
            }
            BatchStep::Continue => {
                if self.bridge.unresponsive.load(Ordering::Acquire) {
                    self.terminate_normal(actor, StopReason::Unresponsive);
                } else {
                    self.return_actor_checked_in(actor);
                    let remote_more = if remote_dirty {
                        let has_remote = self.bridge.remote_inbox.has_pending_work();
                        if !has_remote {
                            self.remote_dirty.set(false);
                        }
                        has_remote
                    } else {
                        false
                    };
                    let has_more = preserved_more
                        || remote_more
                        || (local_maybe_more && !self.local_queue.borrow().is_empty());
                    if has_more {
                        self.schedule_self();
                    }
                }
            }
        }
        processed
    }

    fn force_abort_on_shard_exit(self: Rc<Self>) {
        if self.termination_started.get() {
            return;
        }
        if let Some(actor) = self.take_actor_checked_out() {
            self.terminate_normal(actor, StopReason::Shutdown);
        } else {
            self.terminate_poisoned(
                None,
                String::from("pinned shard exited while async handler was checked out"),
            );
        }
    }
}

/// Cross-thread `Send + Sync` restarter handle pointing at a target pinned core's
/// `FACTORY_SLAB` slot (`C` and `F` may both be `!Send`!), guarded by monotonic
/// `factory_gen` against slab index ABA reuse.
struct PinnedRestarter<C: Actor> {
    system_id: u64,
    shard: ShardId,
    factory_key: AtomicUsize,
    factory_gen: AtomicU64,
    shard_handle: Arc<PinnedShardHandle>,
    _marker: PhantomData<fn() -> C>,
}

impl<C: Actor> Drop for PinnedRestarter<C> {
    fn drop(&mut self) {
        self.cleanup_factory();
    }
}

impl<C: Actor> ChildRestarter for PinnedRestarter<C> {
    fn restart(
        self: Arc<Self>,
        req: RestartRequest,
    ) -> Pin<Box<dyn Future<Output = Result<RestartedIncarnation, SpawnError>> + Send>> {
        Box::pin(async move {
            let key = self.factory_key.load(Ordering::Acquire);
            let expected_gen = self.factory_gen.load(Ordering::Acquire);
            if key == UNASSIGNED_FACTORY_KEY || expected_gen == 0 {
                if let Some(p) = req.preserved {
                    p.discard(&StopReason::Shutdown);
                }
                return Err(SpawnError::SystemShutdown);
            }

            let (tx, rx) = oneshot::channel();
            let handle_weak = Arc::downgrade(&self.shard_handle);
            let shard = self.shard;
            self.shard_handle.push_cmd(Box::new(move || {
                let res = if let Some(handle_arc) = handle_weak.upgrade() {
                    // Temporarily take factory out of `FACTORY_SLAB` (verifying `generation`
                    // against ABA!) so `on_start` can re-entrantly call `spawn_child_local`
                    // without `BorrowMutError`!
                    let mut factory_opt = SHARD_TLS.with(|tls| {
                        tls.factories
                            .borrow_mut()
                            .get_mut(key)
                            .filter(|slot| slot.generation == expected_gen)
                            .and_then(|slot| slot.factory.take())
                    });
                    let res = if let Some(ref mut f) = factory_opt {
                        f.create_and_start(shard, &handle_arc, req)
                    } else {
                        if let Some(p) = req.preserved {
                            p.discard(&StopReason::Shutdown);
                        }
                        Err(SpawnError::SystemShutdown)
                    };
                    // Restore factory back ONLY if the slot still matches `expected_gen`;
                    // drop any displaced factory strictly OUTSIDE `FACTORY_SLAB` borrow!
                    let displaced = factory_opt.and_then(|f| {
                        SHARD_TLS.with(|tls| {
                            let mut slab = tls.factories.borrow_mut();
                            if let Some(slot) = slab
                                .get_mut(key)
                                .filter(|slot| slot.generation == expected_gen)
                            {
                                slot.factory = Some(f);
                                None
                            } else {
                                Some(f)
                            }
                        })
                    });
                    if let Some(f) = displaced {
                        let _ = catch_unwind(AssertUnwindSafe(|| drop(f)));
                    }
                    res
                } else {
                    if let Some(p) = req.preserved {
                        p.discard(&StopReason::Shutdown);
                    }
                    Err(SpawnError::SystemShutdown)
                };
                let _ = tx.send(res);
            }));

            rx.await.unwrap_or(Err(SpawnError::SystemShutdown))
        })
    }

    fn cleanup_factory(&self) {
        let key = self.factory_key.swap(UNASSIGNED_FACTORY_KEY, Ordering::AcqRel);
        let expected_gen = self.factory_gen.load(Ordering::Acquire);
        if key == UNASSIGNED_FACTORY_KEY || expected_gen == 0 {
            return;
        }
        if is_on_shard(self.system_id, self.shard) {
            remove_local_factory_now(key, expected_gen);
        } else {
            self.shard_handle.push_cmd(Box::new(move || {
                remove_local_factory_now(key, expected_gen);
            }));
        }
    }
}

fn abort_failed_pinned_start<A: Actor>(
    sys: &SystemInner,
    cell: &PinnedCell<A>,
    actor: A,
    reason: &StopReason,
    release_path: bool,
) {
    cell.local_closed.set(true);
    cell.termination_started.set(true);
    SHARD_TLS.with(|tls| {
        let _ = tls.slab.borrow_mut().try_remove(cell.slab_key);
    });
    let _ = catch_unwind(AssertUnwindSafe(|| drop(actor)));
    if cell.bridge.supervisor.mark_shutting_down() {
        let sup = Arc::clone(&cell.bridge.supervisor);
        let local_guard = LocalTaskGuard::enter();
        tokio::task::spawn_local(async move {
            let _local_guard = local_guard;
            shutdown_all_children_reverse(sup).await;
        });
    }
    let drained_preserved = std::mem::take(&mut *cell.preserved_queue.borrow_mut());
    let drained_local = std::mem::take(&mut *cell.local_queue.borrow_mut());
    for item in drained_preserved.into_iter().chain(drained_local) {
        if let Some(reply) = item.reply {
            reply.fail(CallFailure::ProcessCrashed);
            let _ = catch_unwind(AssertUnwindSafe(|| drop(item.envelope)));
        } else {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                item.envelope.notify_undelivered(None, reason);
            }));
        }
    }
    cell.bridge.abort_bridge(reason);
    if release_path {
        sys.release_reserved_path(cell.bridge.path.as_ref());
    }
    let _ = sys.registry.remove(cell.bridge.pid.id);
}

#[allow(clippy::too_many_arguments)]
fn spawn_on_current_shard_core<A, F>(
    sys: &Arc<SystemInner>,
    shard: ShardId,
    shard_handle: &Arc<PinnedShardHandle>,
    parent: Option<Pid>,
    parent_link: Option<ParentChildLink>,
    full_path: Option<&Arc<str>>,
    old_id_for_swap: Option<u64>,
    preserved: Option<VecDeque<MailboxItem<A>>>,
    restart_count: u64,
    create_actor: F,
    opts: &SpawnOptions,
) -> Result<(ActorPid<A>, Arc<PinnedInboxBridge<A>>), SpawnError>
where
    A: Actor,
    F: FnOnce() -> A,
{
    if sys.is_shutting_down() {
        if let Some(items) = preserved {
            discard_preserved_items::<A>(Box::new(items), &StopReason::Shutdown);
        }
        if old_id_for_swap.is_none() {
            sys.release_reserved_path(full_path);
        }
        return Err(SpawnError::SystemShutdown);
    }

    let mut actor = match catch_unwind(AssertUnwindSafe(create_actor)) {
        Ok(a) => a,
        Err(payload) => {
            let msg = panic_payload_to_string(&*payload);
            if let Some(items) = preserved {
                discard_preserved_items::<A>(Box::new(items), &StopReason::Panicked(msg.clone()));
            }
            if old_id_for_swap.is_none() {
                sys.release_reserved_path(full_path);
            }
            return Err(SpawnError::InitPanicked(msg));
        }
    };

    let id = sys.registry.alloc_id();
    let pid = Pid::new(sys.node_name.clone(), sys.boot_id, id, Some(shard));

    let (bridge, cell) = SHARD_TLS.with(|tls| {
        let mut slab = tls.slab.borrow_mut();
        let vacant = slab.vacant_entry();
        let key = vacant.key();
        let key_u32 = u32::try_from(key).expect("pinned slab key overflowed u32");
        let bridge = PinnedInboxBridge::<A>::new(
            sys.system_id,
            shard,
            key_u32,
            pid.clone(),
            full_path.cloned(),
            parent,
            parent_link,
            Arc::downgrade(sys),
            Arc::clone(shard_handle),
            sys.diagnostics.flags(),
            restart_count,
            opts,
        );
        let cell = PinnedCell::new(key, opts.mailbox_capacity, Arc::clone(&bridge));
        vacant.insert(SlabEntry {
            generation: bridge.generation,
            cell: Rc::clone(&cell) as Rc<dyn ErasedPinnedCell>,
        });
        (bridge, cell)
    });

    if let Some(items) = preserved {
        cell.prepend_preserved(items);
    }

    let erased: Arc<dyn ErasedProcess> = Arc::clone(&bridge) as Arc<dyn ErasedProcess>;
    sys.registry.insert_unpublished(id, erased);

    let runtime: Arc<dyn ProcessRuntime<A>> = Arc::clone(&bridge) as Arc<dyn ProcessRuntime<A>>;
    let mut ctx_state = ActorCtxState::with_runtime(pid.clone(), None, runtime);
    let start_res = {
        let _guard = SyncTurnGuard::enter(&pid);
        catch_unwind(AssertUnwindSafe(|| actor.on_start(&mut ctx_state.as_ctx())))
    };

    match start_res {
        Ok(Ok(())) => {
            cell.return_actor_checked_in(actor);
            sys.increment_active_actors();
            let _ = sys.registry.publish(id);
            if let Some(old_id) = old_id_for_swap {
                sys.swap_ref_path(full_path, old_id, id);
            } else {
                sys.bind_published_path(full_path, id);
            }
            sys.diagnostics
                .record_spawn(&pid, full_path.map(Arc::as_ref), A::name());

            if ctx_state.stop_requested {
                bridge.request_stop(StopReason::Normal);
            } else if sys.is_shutting_down() {
                bridge.request_stop(StopReason::Shutdown);
            } else if cell.has_pending_work() {
                cell.schedule_self();
            }

            let fast = FastTarget::Pinned(Arc::clone(&bridge) as Arc<dyn ProcessEndpoint<A>>);
            Ok((ActorPid::from_parts(pid, Arc::downgrade(sys), fast), bridge))
        }
        Ok(Err(fault)) => {
            let msg = format!("{fault:?}");
            let reason = StopReason::Fault(msg.clone());
            abort_failed_pinned_start(sys, &cell, actor, &reason, old_id_for_swap.is_none());
            Err(SpawnError::InitFailed(msg))
        }
        Err(payload) => {
            let msg = panic_payload_to_string(&*payload);
            let reason = StopReason::Panicked(msg.clone());
            abort_failed_pinned_start(sys, &cell, actor, &reason, old_id_for_swap.is_none());
            Err(SpawnError::InitPanicked(msg))
        }
    }
}

/// Async spawn onto a specific Tier B (`Pinned`) shard (`ActorSystem::spawn_pinned`).
pub(crate) async fn spawn_pinned<A, F>(
    sys: &Arc<SystemInner>,
    shard: ShardId,
    mut factory: F,
    opts: SpawnOptions,
) -> Result<ActorPid<A>, SpawnError>
where
    A: Actor,
    F: Factory<A>,
{
    if sys.is_shutting_down() {
        return Err(SpawnError::SystemShutdown);
    }
    let Some(shard_handle) = sys.pinned.handle(shard).cloned() else {
        return Err(SpawnError::InvalidShard(shard));
    };

    let full_path = sys.reserve_path(None, opts.name.as_deref())?;

    if is_on_shard(sys.system_id, shard) {
        let (pid, _) = spawn_on_current_shard_core(
            sys,
            shard,
            &shard_handle,
            None,
            None,
            full_path.as_ref(),
            None,
            None,
            0,
            move || factory.create(),
            &opts,
        )?;
        return Ok(pid);
    }

    let (tx, rx) = oneshot::channel();
    let sys_weak = Arc::downgrade(sys);
    let handle_weak = Arc::downgrade(&shard_handle);
    shard_handle.push_cmd(Box::new(move || {
        let res = match (sys_weak.upgrade(), handle_weak.upgrade()) {
            (Some(sys_arc), Some(handle_arc)) => spawn_on_current_shard_core(
                &sys_arc,
                shard,
                &handle_arc,
                None,
                None,
                full_path.as_ref(),
                None,
                None,
                0,
                move || factory.create(),
                &opts,
            )
            .map(|(pid, _)| pid),
            _ => Err(SpawnError::SystemShutdown),
        };
        let _ = tx.send(res);
    }));

    rx.await.unwrap_or(Err(SpawnError::SystemShutdown))
}

/// Synchronous, zero-OS-blocking `ActorCtx::spawn_child_local`:
/// inserts the `!Send` factory into this core's `FACTORY_SLAB` so supervised
/// restarts run cleanly in-place on this exact pinned OS thread!
pub(crate) fn spawn_child_local<C, F>(
    sys: &Arc<SystemInner>,
    sup: &Arc<SupervisorCore>,
    parent_pid: Pid,
    parent_path: Option<&str>,
    mut factory: F,
    opts: &SpawnOptions,
) -> Result<ActorPid<C>, SpawnError>
where
    C: Actor,
    F: FnMut() -> C + 'static,
{
    let Some(shard) = current_shard_for_system(sys.system_id) else {
        return Err(SpawnError::NotPinnedThread);
    };
    let Some(shard_handle) = sys.pinned.handle(shard).cloned() else {
        return Err(SpawnError::InvalidShard(shard));
    };
    if sys.is_shutting_down() {
        return Err(SpawnError::SystemShutdown);
    }

    let Some(child_key) = sup.begin_child_spawn() else {
        return Err(SpawnError::SystemShutdown);
    };
    let full_path = match sys.reserve_path(parent_path, opts.name.as_deref()) {
        Ok(p) => p,
        Err(err) => {
            sup.cancel_child_spawn(child_key);
            return Err(err);
        }
    };
    let term_signal = Arc::new(ChildTermSignal::new());
    let link = ParentChildLink {
        parent: sup.parent_weak(),
        child_key,
        term_signal: Arc::clone(&term_signal),
        preserve_ref: opts.mailbox_restart_policy == MailboxRestartPolicy::PreserveRef
            && full_path.is_some(),
    };

    let (child_pid, bridge) = match spawn_on_current_shard_core(
        sys,
        shard,
        &shard_handle,
        Some(parent_pid),
        Some(link),
        full_path.as_ref(),
        None,
        None,
        0,
        &mut factory,
        opts,
    ) {
        Ok(res) => res,
        Err(err) => {
            sup.cancel_child_spawn(child_key);
            return Err(err);
        }
    };

    // Store `!Send` factory with monotonic generation tag in target core's `FACTORY_SLAB`!
    let factory_gen = next_factory_gen();
    let factory_key = SHARD_TLS.with(|tls| {
        tls.factories.borrow_mut().insert(FactorySlot {
            generation: factory_gen,
            factory: Some(Box::new(LocalFactoryImpl::<C, F> {
                factory,
                _marker: PhantomData,
            })),
        })
    });
    let restarter = Arc::new(PinnedRestarter::<C> {
        system_id: sys.system_id,
        shard,
        factory_key: AtomicUsize::new(factory_key),
        factory_gen: AtomicU64::new(factory_gen),
        shard_handle,
        _marker: PhantomData,
    });
    let stop_handle: Arc<dyn ErasedProcess> = bridge;
    let entry = ChildEntry {
        child_key,
        current_pid: child_pid.pid().clone(),
        path: full_path,
        opts: opts.clone(),
        stop_handle: Arc::clone(&stop_handle),
        term_signal,
        restarter: Arc::clone(&restarter) as Arc<dyn ChildRestarter>,
        restart_count: 0,
    };
    if !sup.finish_child_spawn(entry) {
        stop_handle.stop(StopReason::Shutdown);
        restarter.cleanup_factory();
        return Err(SpawnError::SystemShutdown);
    }
    Ok(child_pid)
}

/// RAII safety net ensuring a pre-allocated cross-thread `spawn_child_pinned`
/// never leaks `active_actors`, `refs`, `registry`, or `ChildEntry` if the
/// target shard exits before executing the queued `ShardCmd`!
struct PreallocAbortGuard<C: Actor> {
    armed: bool,
    sys_weak: WeakSystemInner,
    sup: Weak<SupervisorCore>,
    id: u64,
    pid: Pid,
    full_path: Option<Arc<str>>,
    bridge: Arc<PinnedInboxBridge<C>>,
}

impl<C: Actor> PreallocAbortGuard<C> {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl<C: Actor> Drop for PreallocAbortGuard<C> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.bridge.abort_bridge(&StopReason::Shutdown);
        if let Some(sys) = self.sys_weak.upgrade() {
            sys.release_reserved_path(self.full_path.as_ref());
            let _ = sys.registry.remove(self.id);
            sys.on_actor_terminated();
        }
        if let Some(ref link) = self.bridge.parent_link {
            link.term_signal.mark_done();
            if let Some(parent) = link.parent.upgrade() {
                parent.on_child_exited(ChildExitEvent {
                    child_key: link.child_key,
                    pid: self.pid.clone(),
                    path: self.full_path.clone(),
                    reason: StopReason::Shutdown,
                    preserved: None,
                    held_ref_swap: false,
                });
            }
        }
        let _ = &self.sup;
    }
}

fn notify_preallocated_child_failed<C: Actor>(
    bridge: &PinnedInboxBridge<C>,
    pid: Pid,
    full_path: Option<&Arc<str>>,
    reason: StopReason,
) {
    if let Some(ref link) = bridge.parent_link {
        link.term_signal.mark_done();
        if let Some(parent) = link.parent.upgrade() {
            parent.on_child_exited(ChildExitEvent {
                child_key: link.child_key,
                pid,
                path: full_path.cloned(),
                reason,
                preserved: None,
                held_ref_swap: false,
            });
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn install_preallocated_pinned_child<C, F>(
    sys: &SystemInner,
    id: u64,
    pid: Pid,
    bridge: &Arc<PinnedInboxBridge<C>>,
    full_path: Option<&Arc<str>>,
    mailbox_cap: usize,
    mut factory: F,
    restarter: &Arc<PinnedRestarter<C>>,
) where
    C: Actor,
    F: Factory<C>,
{
    if sys.is_shutting_down() || !bridge.alive.load(Ordering::Acquire) {
        bridge.abort_bridge(&StopReason::Shutdown);
        sys.release_reserved_path(full_path);
        let _ = sys.registry.remove(id);
        notify_preallocated_child_failed(bridge, pid, full_path, StopReason::Shutdown);
        sys.on_actor_terminated();
        return;
    }

    let mut actor = match catch_unwind(AssertUnwindSafe(|| factory.create())) {
        Ok(a) => a,
        Err(payload) => {
            let reason = StopReason::Panicked(panic_payload_to_string(&*payload));
            bridge.abort_bridge(&reason);
            sys.release_reserved_path(full_path);
            let _ = sys.registry.remove(id);
            notify_preallocated_child_failed(bridge, pid, full_path, reason);
            sys.on_actor_terminated();
            return;
        }
    };

    // Persist `F` in this target core's `FACTORY_SLAB` with a unique generation tag
    // so supervision restarts construct fresh `!Send` `C` directly on this exact core!
    let fgen = next_factory_gen();
    let fkey = SHARD_TLS.with(|tls| {
        tls.factories.borrow_mut().insert(FactorySlot {
            generation: fgen,
            factory: Some(Box::new(LocalFactoryImpl::<C, _> {
                factory: move || factory.create(),
                _marker: PhantomData,
            })),
        })
    });
    restarter.factory_gen.store(fgen, Ordering::Release);
    restarter.factory_key.store(fkey, Ordering::Release);

    let cell = SHARD_TLS.with(|tls| {
        let mut slab = tls.slab.borrow_mut();
        let vacant = slab.vacant_entry();
        let key = vacant.key();
        let key_u32 = u32::try_from(key).expect("pinned slab key overflowed u32");
        bridge.slab_key.store(key_u32, Ordering::Release);
        let cell = PinnedCell::new(key, mailbox_cap, Arc::clone(bridge));
        vacant.insert(SlabEntry {
            generation: bridge.generation,
            cell: Rc::clone(&cell) as Rc<dyn ErasedPinnedCell>,
        });
        cell
    });

    let runtime: Arc<dyn ProcessRuntime<C>> = Arc::clone(bridge) as Arc<dyn ProcessRuntime<C>>;
    let mut ctx_state = ActorCtxState::with_runtime(pid.clone(), None, runtime);
    let start_res = {
        let _guard = SyncTurnGuard::enter(&pid);
        catch_unwind(AssertUnwindSafe(|| actor.on_start(&mut ctx_state.as_ctx())))
    };

    match start_res {
        Ok(Ok(())) => {
            cell.return_actor_checked_in(actor);
            let _ = sys.registry.publish(id);
            sys.bind_published_path(full_path, id);
            sys.diagnostics
                .record_spawn(&pid, full_path.map(Arc::as_ref), C::name());

            if ctx_state.stop_requested {
                bridge.request_stop(StopReason::Normal);
            } else if sys.is_shutting_down() {
                bridge.request_stop(StopReason::Shutdown);
            } else if cell.has_pending_work() {
                cell.schedule_self();
            }
        }
        Ok(Err(fault)) => {
            let reason = StopReason::Fault(format!("{fault:?}"));
            abort_failed_pinned_start(sys, &cell, actor, &reason, true);
            notify_preallocated_child_failed(bridge, pid, full_path, reason);
            sys.on_actor_terminated();
        }
        Err(payload) => {
            let reason = StopReason::Panicked(panic_payload_to_string(&*payload));
            abort_failed_pinned_start(sys, &cell, actor, &reason, true);
            notify_preallocated_child_failed(bridge, pid, full_path, reason);
            sys.on_actor_terminated();
        }
    }
}

/// Synchronous, zero-OS-blocking `ActorCtx::spawn_child_pinned` across tiers/shards.
///
/// Persists `factory` into target core's `FACTORY_SLAB` so supervision restarts
/// (including Tier A `Shared` parent supervising Tier B `!Send` child!) always
/// construct fresh incarnations directly on the target pinned OS thread!
#[allow(clippy::too_many_lines)]
pub(crate) fn spawn_child_pinned<C, F>(
    sys: &Arc<SystemInner>,
    sup: &Arc<SupervisorCore>,
    shard: ShardId,
    parent_pid: Pid,
    parent_path: Option<&str>,
    mut factory: F,
    opts: &SpawnOptions,
) -> Result<ActorPid<C>, SpawnError>
where
    C: Actor,
    F: Factory<C>,
{
    if sys.is_shutting_down() {
        return Err(SpawnError::SystemShutdown);
    }
    let Some(shard_handle) = sys.pinned.handle(shard).cloned() else {
        return Err(SpawnError::InvalidShard(shard));
    };

    if is_on_shard(sys.system_id, shard) {
        return spawn_child_local(
            sys,
            sup,
            parent_pid,
            parent_path,
            move || factory.create(),
            opts,
        );
    }

    let Some(child_key) = sup.begin_child_spawn() else {
        return Err(SpawnError::SystemShutdown);
    };
    let full_path = match sys.reserve_path(parent_path, opts.name.as_deref()) {
        Ok(p) => p,
        Err(err) => {
            sup.cancel_child_spawn(child_key);
            return Err(err);
        }
    };
    let term_signal = Arc::new(ChildTermSignal::new());
    let link = ParentChildLink {
        parent: sup.parent_weak(),
        child_key,
        term_signal: Arc::clone(&term_signal),
        preserve_ref: opts.mailbox_restart_policy == MailboxRestartPolicy::PreserveRef
            && full_path.is_some(),
    };

    let id = sys.registry.alloc_id();
    let pid = Pid::new(sys.node_name.clone(), sys.boot_id, id, Some(shard));
    let bridge = PinnedInboxBridge::<C>::new(
        sys.system_id,
        shard,
        UNASSIGNED_SLAB_KEY,
        pid.clone(),
        full_path.clone(),
        Some(parent_pid),
        Some(link),
        Arc::downgrade(sys),
        Arc::clone(&shard_handle),
        sys.diagnostics.flags(),
        0,
        opts,
    );

    let erased: Arc<dyn ErasedProcess> = Arc::clone(&bridge) as Arc<dyn ErasedProcess>;
    sys.registry.insert_unpublished(id, erased);
    sys.increment_active_actors();

    let restarter = Arc::new(PinnedRestarter::<C> {
        system_id: sys.system_id,
        shard,
        factory_key: AtomicUsize::new(UNASSIGNED_FACTORY_KEY),
        factory_gen: AtomicU64::new(0),
        shard_handle: Arc::clone(&shard_handle),
        _marker: PhantomData,
    });

    let stop_handle: Arc<dyn ErasedProcess> = Arc::clone(&bridge) as Arc<dyn ErasedProcess>;
    let entry = ChildEntry {
        child_key,
        current_pid: pid.clone(),
        path: full_path.clone(),
        opts: opts.clone(),
        stop_handle: Arc::clone(&stop_handle),
        term_signal,
        restarter: Arc::clone(&restarter) as Arc<dyn ChildRestarter>,
        restart_count: 0,
    };
    if !sup.finish_child_spawn(entry) {
        bridge.abort_bridge(&StopReason::Shutdown);
        sys.release_reserved_path(full_path.as_ref());
        let _ = sys.registry.remove(id);
        sys.on_actor_terminated();
        return Err(SpawnError::SystemShutdown);
    }

    let sys_weak = Arc::downgrade(sys);
    let bridge_clone = Arc::clone(&bridge);
    let mailbox_cap = opts.mailbox_capacity;
    let pid_clone = pid.clone();
    let abort_guard = PreallocAbortGuard {
        armed: true,
        sys_weak: Weak::clone(&sys_weak),
        sup: Arc::downgrade(sup),
        id,
        pid: pid.clone(),
        full_path: full_path.clone(),
        bridge: Arc::clone(&bridge),
    };

    shard_handle.push_cmd(Box::new(move || {
        let mut abort_guard = abort_guard;
        if let Some(sys_arc) = sys_weak.upgrade() {
            abort_guard.disarm();
            install_preallocated_pinned_child(
                &sys_arc,
                id,
                pid_clone,
                &bridge_clone,
                full_path.as_ref(),
                mailbox_cap,
                factory,
                &restarter,
            );
        }
    }));

    let fast = FastTarget::Pinned(bridge as Arc<dyn ProcessEndpoint<C>>);
    Ok(ActorPid::from_parts(pid, Arc::downgrade(sys), fast))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::envelope::DynEnvelope;
    use crate::handle::ActorRef;

    struct NonSendBook {
        _bids: Rc<RefCell<Vec<u64>>>,
    }

    impl Actor for NonSendBook {
        type Envelope = DynEnvelope<Self>;
        type Fault = &'static str;
    }

    #[test]
    fn non_send_bridge_and_handles_are_send_sync_in_safe_rust() {
        fn assert_send_sync<T: Send + Sync>() {}
        fn assert_clone_send_sync<T: Clone + Send + Sync>() {}

        assert_send_sync::<PinnedInboxBridge<NonSendBook>>();
        assert_clone_send_sync::<ActorPid<NonSendBook>>();
        assert_clone_send_sync::<ActorRef<NonSendBook>>();
    }
}
