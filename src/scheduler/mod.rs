#![forbid(unsafe_code)]

//! Tier A (`Shared`) elastic work-stealing executor, stealable `run-next` slot,
//! zero-allocation `FastQueue` ring + `SegQueue` overflow, cache-line-padded
//! per-shard queues with executor-scoped thread-sticky targeted wakeup and
//! `SeqCst` multi-word `idle_words` / `stealable_words` bitmasks (supporting
//! arbitrary `worker_count` with zero cross-core scan invalidations and full
//! ARMv8.3/RISC-V Dekker immunity), blocking-starvation stall-guarded overflow
//! workers, and zero-clone scalar `SyncTurnGuard` (`L0.3`).

pub mod state;

use std::cell::{Cell, RefCell};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crossbeam_queue::{ArrayQueue, SegQueue};
use tokio::runtime::Handle;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::addr::{Pid, ShardId};
use state::RunNextSlot;

/// Maximum consecutive turns executed on a single hot worker before yielding
/// cooperatively back to Tokio (prevents starving `current_thread` timers/calls).
const WORKER_YIELD_BUDGET_TURNS: usize = 128;

/// Maximum continuous wall-clock time before a hot worker yields to Tokio.
const WORKER_YIELD_BUDGET_TIME: Duration = Duration::from_millis(1);

/// Pre-allocated lock-free ring capacity per worker shard (zero heap allocation
/// in steady state; spills seamlessly into `SegQueue` only if depth exceeds 4096).
const FAST_QUEUE_CAP: usize = 4096;

/// Delay before the stall watcher spawns a blocking-starvation overflow worker
/// when all hot workers are simultaneously busy with non-empty queues.
const STALL_WATCHER_INTERVAL: Duration = Duration::from_millis(1);

/// Monotonic executor identifier isolating `WORKER_SHARD` and `PREFERRED_SHARD`
/// TLS entries across multiple coexisting `ActorSystem` instances.
static NEXT_EXEC_ID: AtomicU64 = AtomicU64::new(1);

/// Lock-free zero-steady-state-allocation MPMC queue backed by a fixed
/// [`ArrayQueue`] fast ring with an unbounded [`SegQueue`] overflow fallback.
pub(crate) struct FastQueue<T> {
    fast: ArrayQueue<T>,
    overflow: SegQueue<T>,
    overflow_len: AtomicUsize,
}

impl<T> FastQueue<T> {
    pub(crate) fn new(fast_cap: usize) -> Self {
        Self {
            fast: ArrayQueue::new(fast_cap.max(1)),
            overflow: SegQueue::new(),
            overflow_len: AtomicUsize::new(0),
        }
    }

    #[inline]
    pub(crate) fn push(&self, item: T) {
        if let Err(returned) = self.fast.push(item) {
            // Increment `overflow_len` BEFORE pushing into `SegQueue` so
            // `overflow_len >= actual overflow count` always holds (zero
            // transient underflow and zero false-empty reads).
            self.overflow_len.fetch_add(1, Ordering::AcqRel);
            self.overflow.push(returned);
        }
    }

    #[inline]
    pub(crate) fn pop(&self) -> Option<T> {
        if let Some(item) = self.fast.pop() {
            return Some(item);
        }
        if self.overflow_len.load(Ordering::Acquire) > 0
            && let Some(item) = self.overflow.pop()
        {
            self.overflow_len.fetch_sub(1, Ordering::AcqRel);
            return Some(item);
        }
        None
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.fast.is_empty() && self.overflow_len.load(Ordering::SeqCst) == 0
    }
}

/// Trait implemented by any schedulable Tier A actor process.
pub(crate) trait Schedulable: Send + Sync + 'static {
    /// Executes one synchronous turn (or checks out an async handler onto Tokio).
    fn run_turn(self: Arc<Self>);
}

/// Compact `Copy` actor identity stored in thread-local storage for zero-clone
/// self-call detection and sender capture.
#[derive(Clone, Copy)]
struct TurnFrame {
    boot_id: [u8; 16],
    id: u64,
    shard: Option<ShardId>,
}

impl TurnFrame {
    #[inline]
    const fn from_pid(pid: &Pid) -> Self {
        Self {
            boot_id: pid.boot_id,
            id: pid.id,
            shard: pid.shard,
        }
    }

    #[inline]
    fn matches_pid(self, pid: &Pid) -> bool {
        self.id == pid.id && self.boot_id == pid.boot_id
    }
}

thread_local! {
    /// Scoped `(exec_id, shard_idx)` preventing cross-`ActorSystem` `run_next` collisions.
    static WORKER_SHARD: Cell<Option<(u64, usize)>> = const { Cell::new(None) };
    /// Sticky `(exec_id, preferred_shard_idx)` for Tokio LIFO & L1 cache locality.
    static PREFERRED_SHARD: Cell<(u64, usize)> = const { Cell::new((0, 0)) };
    static ACTIVE_FRAME: Cell<Option<TurnFrame>> = const { Cell::new(None) };
    static ACTIVE_OVERFLOW: RefCell<Vec<TurnFrame>> = const { RefCell::new(Vec::new()) };
}

/// RAII guard recording the currently executing actor [`Pid`] on this thread.
///
/// Supports arbitrary nesting (e.g. inline `spawn_child` executing child's
/// `on_start` on the parent's stack without OS blocking) with **zero `Pid::clone()`**
/// and **zero `RefCell` borrow** for the common depth-1 turn case.
pub(crate) struct SyncTurnGuard {
    prev: Option<TurnFrame>,
}

impl SyncTurnGuard {
    #[inline]
    pub(crate) fn enter(pid: &Pid) -> Self {
        let frame = TurnFrame::from_pid(pid);
        let prev = ACTIVE_FRAME.with(|c| c.replace(Some(frame)));
        if let Some(outer) = prev {
            ACTIVE_OVERFLOW.with(|s| s.borrow_mut().push(outer));
        }
        Self { prev }
    }
}

impl Drop for SyncTurnGuard {
    #[inline]
    fn drop(&mut self) {
        ACTIVE_FRAME.with(|c| c.set(self.prev));
        if self.prev.is_some() {
            ACTIVE_OVERFLOW.with(|s| {
                let _ = s.borrow_mut().pop();
            });
        }
    }
}

/// Returns `true` if `pid` is currently executing on the calling thread's active turn stack.
#[inline]
pub(crate) fn is_current_actor(pid: &Pid) -> bool {
    let Some(top) = ACTIVE_FRAME.with(Cell::get) else {
        return false;
    };
    if top.matches_pid(pid) {
        return true;
    }
    ACTIVE_OVERFLOW.with(|s| {
        let stack = s.borrow();
        !stack.is_empty() && stack.iter().any(|f| f.matches_pid(pid))
    })
}

/// Returns `(id, shard)` of the innermost executing actor on the calling thread
/// with a single `Cell::get` (strictly 0 atomics, 0 clones, 0 `RefCell` borrows).
#[inline]
pub(crate) fn current_actor_id_and_shard() -> Option<(u64, Option<ShardId>)> {
    ACTIVE_FRAME.with(Cell::get).map(|f| (f.id, f.shard))
}

/// Returns the innermost executing actor's local incarnation ID if and only if
/// it belongs to the `ActorSystem` identified by `boot_id` (0 atomics, 0 clones).
#[inline]
pub(crate) fn current_actor_id_for_boot(boot_id: [u8; 16]) -> Option<u64> {
    ACTIVE_FRAME
        .with(Cell::get)
        .filter(|f| f.boot_id == boot_id)
        .map(|f| f.id)
}

struct WorkerShardGuard {
    prev: Option<(u64, usize)>,
}

impl WorkerShardGuard {
    #[inline]
    fn enter(exec_id: u64, shard: usize) -> Self {
        let prev = WORKER_SHARD.with(|c| c.replace(Some((exec_id, shard))));
        Self { prev }
    }
}

impl Drop for WorkerShardGuard {
    #[inline]
    fn drop(&mut self) {
        WORKER_SHARD.with(|c| c.set(self.prev));
    }
}

/// Cache-line padded per-worker shard (eliminating false sharing across cores).
#[repr(align(64))]
struct WorkerShard {
    queue: FastQueue<Arc<dyn Schedulable>>,
    run_next: RunNextSlot<Arc<dyn Schedulable>>,
    wake: Notify,
    /// Single-writer turn sequence: odd = currently inside `run_turn()`, even = outside.
    turn_seq: AtomicU64,
}

impl WorkerShard {
    fn new() -> Self {
        Self {
            queue: FastQueue::new(FAST_QUEUE_CAP),
            run_next: RunNextSlot::new(),
            wake: Notify::new(),
            turn_seq: AtomicU64::new(0),
        }
    }
}

/// Cache-line aligned 64-bit bitmask word preventing false sharing between
/// `idle_words` and `stealable_words`.
#[repr(align(64))]
struct CachePaddedU64(AtomicU64);

/// Shared elastic Tokio hot-worker executor for Tier A (`Shared`) actors.
pub(crate) struct SharedExecutor {
    exec_id: u64,
    rt: Handle,
    shards: Box<[WorkerShard]>,
    rr_cursor: AtomicUsize,
    /// Multi-word bitmask of currently parked/idle hot worker shards (`count.div_ceil(64)`).
    idle_words: Box<[CachePaddedU64]>,
    /// Multi-word bitmask of shards holding unclaimed/stealable work (`count.div_ceil(64)`).
    /// Stays `0` on targeted idle-shard dispatches so active workers skip cross-core scans.
    stealable_words: Box<[CachePaddedU64]>,
    stall_watcher_active: AtomicBool,
    overflow_active: AtomicUsize,
    max_overflow: usize,
    shutting_down: AtomicBool,
    handles: Mutex<Vec<JoinHandle<()>>>,
}

impl SharedExecutor {
    /// Starts `worker_count.max(1)` hot worker tasks on `rt`.
    pub(crate) fn start(rt: &Handle, worker_count: usize) -> Arc<Self> {
        let count = worker_count.max(1);
        let words = count.div_ceil(64);
        let exec_id = NEXT_EXEC_ID.fetch_add(1, Ordering::Relaxed);
        let shards: Vec<WorkerShard> = (0..count).map(|_| WorkerShard::new()).collect();
        let idle_words: Vec<CachePaddedU64> = (0..words)
            .map(|_| CachePaddedU64(AtomicU64::new(0)))
            .collect();
        let stealable_words: Vec<CachePaddedU64> = (0..words)
            .map(|_| CachePaddedU64(AtomicU64::new(0)))
            .collect();

        let exec = Arc::new(Self {
            exec_id,
            rt: rt.clone(),
            shards: shards.into_boxed_slice(),
            rr_cursor: AtomicUsize::new(0),
            idle_words: idle_words.into_boxed_slice(),
            stealable_words: stealable_words.into_boxed_slice(),
            stall_watcher_active: AtomicBool::new(false),
            overflow_active: AtomicUsize::new(0),
            max_overflow: (count * 2).max(2),
            shutting_down: AtomicBool::new(false),
            handles: Mutex::new(Vec::with_capacity(count)),
        });

        let mut handles = Vec::with_capacity(count);
        for shard_idx in 0..count {
            let e = Arc::clone(&exec);
            handles.push(rt.spawn(async move {
                e.worker_loop(shard_idx).await;
            }));
        }
        *exec
            .handles
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = handles;
        exec
    }

    #[inline]
    pub(crate) fn rt(&self) -> &Handle {
        &self.rt
    }

    #[inline]
    pub(crate) const fn worker_count(&self) -> usize {
        self.shards.len()
    }

    /// Enqueues a newly `SCHEDULED` actor.
    pub(crate) fn enqueue(self: &Arc<Self>, task: Arc<dyn Schedulable>) {
        if let Some((tls_exec_id, shard_idx)) = WORKER_SHARD.with(Cell::get)
            && tls_exec_id == self.exec_id
            && !self.shutting_down.load(Ordering::Acquire)
        {
            if let Some(evicted) = self.shards[shard_idx].run_next.push_or_evict(task) {
                self.dispatch_external(evicted, Some(shard_idx));
            }
            return;
        }

        self.dispatch_external(task, None);
    }

    /// Enqueues a rescheduled actor directly into a shard queue (used when
    /// an async checkout finishes to avoid monopolizing `run-next`).
    pub(crate) fn enqueue_global(self: &Arc<Self>, task: Arc<dyn Schedulable>) {
        self.dispatch_external(task, None);
    }

    /// Claims an idle shard bit from `idle_words` (`SeqCst` Dekker symmetry),
    /// preferring the OS thread's sticky `PREFERRED_SHARD` for Tokio LIFO & L1 locality.
    #[inline]
    fn claim_idle_shard(&self) -> Option<usize> {
        let (pref_exec, pref_idx) = PREFERRED_SHARD.with(Cell::get);
        let use_pref = pref_exec == self.exec_id && pref_idx < self.shards.len();

        // Try preferred word first for 1-word fast hit.
        let start_word = if use_pref { pref_idx / 64 } else { 0 };
        let n_words = self.idle_words.len();

        for offset in 0..n_words {
            let w_idx = (start_word + offset) % n_words;
            let word_atom = &self.idle_words[w_idx].0;
            let mut mask = word_atom.load(Ordering::SeqCst);
            while mask != 0 {
                let bit_pos = if offset == 0 && use_pref {
                    let pb = pref_idx % 64;
                    if (mask & (1u64 << pb)) != 0 {
                        pb
                    } else {
                        mask.trailing_zeros() as usize
                    }
                } else {
                    mask.trailing_zeros() as usize
                };
                let bit = 1u64 << bit_pos;
                match word_atom.compare_exchange_weak(
                    mask,
                    mask & !bit,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                ) {
                    Ok(_) => {
                        let idx = w_idx * 64 + bit_pos;
                        if !use_pref || idx != pref_idx {
                            PREFERRED_SHARD.with(|c| c.set((self.exec_id, idx)));
                        }
                        return Some(idx);
                    }
                    Err(actual) => mask = actual,
                }
            }
        }
        None
    }

    #[inline]
    fn mark_stealable(&self, idx: usize) {
        let w = idx / 64;
        let bit = 1u64 << (idx % 64);
        self.stealable_words[w].0.fetch_or(bit, Ordering::SeqCst);
    }

    fn dispatch_external(
        self: &Arc<Self>,
        task: Arc<dyn Schedulable>,
        preferred_fallback: Option<usize>,
    ) {
        // Fast path: targeted idle-shard dispatch (does NOT set `stealable_words`,
        // so other active workers never touch or invalidate this shard's cache lines!).
        if let Some(idle_idx) = self.claim_idle_shard() {
            self.shards[idle_idx].queue.push(task);
            self.shards[idle_idx].wake.notify_one();
            return;
        }

        // Fallback: all hot workers are currently executing. Push to a shard and
        // mark it stealable (`SeqCst`), then check `claim_idle_shard()` (`SeqCst`).
        let idx = preferred_fallback
            .unwrap_or_else(|| self.rr_cursor.fetch_add(1, Ordering::Relaxed) % self.shards.len());
        self.shards[idx].queue.push(task);
        self.mark_stealable(idx);

        if let Some(wake_idx) = self.claim_idle_shard() {
            self.shards[wake_idx].wake.notify_one();
            return;
        }

        self.maybe_arm_stall_watcher();
    }

    /// Signals all workers to drain any remaining `run-next` & shard queues and exit.
    pub(crate) async fn shutdown(&self) {
        self.shutting_down.store(true, Ordering::Release);
        for shard in &self.shards {
            shard.wake.notify_waiters();
        }

        let handles = {
            let mut guard = self
                .handles
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            std::mem::take(&mut *guard)
        };
        for h in handles {
            let _ = h.await;
        }

        // Final safety drain in case any task was enqueued right as the last worker exited.
        self.drain_all_inline();
    }

    /// Lazily arms a single coalesced stall watcher when all hot workers appear
    /// busy, spawning an `overflow_loop` worker ONLY if a hot worker remains stuck
    /// inside a blocking synchronous turn for `>= STALL_WATCHER_INTERVAL`.
    #[inline]
    fn maybe_arm_stall_watcher(self: &Arc<Self>) {
        if self.shutting_down.load(Ordering::Acquire) {
            for shard in &self.shards {
                shard.wake.notify_waiters();
            }
            return;
        }
        if !self.stall_watcher_active.swap(true, Ordering::SeqCst) {
            let exec = Arc::clone(self);
            self.rt.spawn(async move {
                exec.stall_watcher_loop().await;
            });
        }
    }

    async fn stall_watcher_loop(self: Arc<Self>) {
        struct WatcherGuard<'a> {
            active: &'a AtomicBool,
            armed: bool,
        }
        impl Drop for WatcherGuard<'_> {
            fn drop(&mut self) {
                if self.armed {
                    self.active.store(false, Ordering::SeqCst);
                }
            }
        }

        let mut guard = WatcherGuard {
            active: &self.stall_watcher_active,
            armed: true,
        };
        let mut snapshot: Vec<u64> = Vec::with_capacity(self.shards.len());

        loop {
            if self.shutting_down.load(Ordering::Acquire) {
                return;
            }
            if !self.has_any_work_all() {
                // Clear `stall_watcher_active` BEFORE final recheck (SeqCst) to
                // close the exit TOCTOU race with concurrent `maybe_arm_stall_watcher`.
                self.stall_watcher_active.store(false, Ordering::SeqCst);
                guard.armed = false;
                if !self.shutting_down.load(Ordering::Acquire)
                    && self.has_any_work_all()
                    && !self.stall_watcher_active.swap(true, Ordering::SeqCst)
                {
                    guard.armed = true;
                    continue;
                }
                return;
            }

            snapshot.clear();
            for shard in &self.shards {
                snapshot.push(shard.turn_seq.load(Ordering::Acquire));
            }

            tokio::time::sleep(STALL_WATCHER_INTERVAL).await;

            if self.shutting_down.load(Ordering::Acquire) {
                return;
            }
            if !self.has_any_work_all() {
                continue;
            }

            let any_stalled = self.shards.iter().enumerate().any(|(i, shard)| {
                let before = snapshot[i];
                let after = shard.turn_seq.load(Ordering::Acquire);
                (before & 1) == 1 && before == after
            });

            if any_stalled {
                self.spawn_overflow_worker();
                continue;
            }

            // Work is still present (possibly a worker just entered a blocking turn):
            // wake any idle shard (across all words) and keep monitoring until drained!
            if let Some(wake_idx) = self.claim_idle_shard() {
                self.shards[wake_idx].wake.notify_one();
            }
        }
    }

    fn spawn_overflow_worker(self: &Arc<Self>) {
        let prev = self.overflow_active.fetch_add(1, Ordering::AcqRel);
        if prev < self.max_overflow {
            let exec = Arc::clone(self);
            self.rt.spawn(async move {
                exec.overflow_loop().await;
            });
        } else {
            self.overflow_active.fetch_sub(1, Ordering::AcqRel);
        }
    }

    #[inline]
    fn pop_next(&self, shard_idx: usize) -> Option<Arc<dyn Schedulable>> {
        let own = &self.shards[shard_idx];
        // 1. Own `run-next` slot (hot CPU cache handoff).
        if let Some(task) = own.run_next.take() {
            return Some(task);
        }
        // 2. Own shard queue (hit immediately on targeted idle-shard wakeup!).
        if let Some(task) = own.queue.pop() {
            return Some(task);
        }
        // 3. Steal ONLY from shards with bits set in `stealable_words`!
        for (w_idx, word_atom) in self.stealable_words.iter().enumerate() {
            let mut mask = word_atom.0.load(Ordering::SeqCst);
            while mask != 0 {
                let bit_pos = mask.trailing_zeros() as usize;
                let bit = 1u64 << bit_pos;
                mask &= !bit;
                let victim = w_idx * 64 + bit_pos;
                let v = &self.shards[victim];
                if victim != shard_idx {
                    if let Some(task) = v.queue.pop() {
                        return Some(task);
                    }
                    if let Some(task) = v.run_next.take() {
                        return Some(task);
                    }
                }
                // Victim appeared empty: clear bit (`SeqCst`) and re-check to prevent lost bit!
                word_atom.0.fetch_and(!bit, Ordering::SeqCst);
                if !v.queue.is_empty() {
                    word_atom.0.fetch_or(bit, Ordering::SeqCst);
                }
            }
        }
        None
    }

    fn pop_any_unconditional(&self, start_shard: usize) -> Option<Arc<dyn Schedulable>> {
        let n = self.shards.len();
        for offset in 0..n {
            let idx = (start_shard + offset) % n;
            let s = &self.shards[idx];
            if let Some(task) = s.run_next.take().or_else(|| s.queue.pop()) {
                return Some(task);
            }
        }
        None
    }

    #[inline]
    fn mark_idle(&self, shard_idx: usize) {
        let w = shard_idx / 64;
        let bit = 1u64 << (shard_idx % 64);
        self.idle_words[w].0.fetch_or(bit, Ordering::SeqCst);
    }

    #[inline]
    fn clear_idle(&self, shard_idx: usize) {
        let w = shard_idx / 64;
        let bit = 1u64 << (shard_idx % 64);
        if self.idle_words[w].0.load(Ordering::Acquire) & bit != 0 {
            self.idle_words[w].0.fetch_and(!bit, Ordering::AcqRel);
        }
    }

    #[inline]
    fn has_work_for_park(&self, shard_idx: usize) -> bool {
        let own = &self.shards[shard_idx];
        if !own.queue.is_empty() {
            return true;
        }
        if let Some(task) = own.run_next.take() {
            own.queue.push(task);
            return true;
        }
        let own_w = shard_idx / 64;
        let own_bit = 1u64 << (shard_idx % 64);
        for (w_idx, word_atom) in self.stealable_words.iter().enumerate() {
            let sm = word_atom.0.load(Ordering::SeqCst);
            if sm != 0 {
                if w_idx == own_w && (sm & own_bit) != 0 {
                    word_atom.0.fetch_and(!own_bit, Ordering::SeqCst);
                    if !own.queue.is_empty() {
                        word_atom.0.fetch_or(own_bit, Ordering::SeqCst);
                        return true;
                    }
                    if word_atom.0.load(Ordering::SeqCst) != 0 {
                        return true;
                    }
                } else {
                    return true;
                }
            }
        }
        false
    }

    async fn worker_loop(self: Arc<Self>, shard_idx: usize) {
        let mut local_seq = 0u64;

        loop {
            let mut turns = 0usize;
            let mut slice_start: Option<Instant> = None;

            while let Some(task) = self.pop_next(shard_idx) {
                local_seq = local_seq.wrapping_add(1);
                self.shards[shard_idx]
                    .turn_seq
                    .store(local_seq, Ordering::Release);
                {
                    let _shard_guard = WorkerShardGuard::enter(self.exec_id, shard_idx);
                    task.run_turn();
                }
                local_seq = local_seq.wrapping_add(1);
                self.shards[shard_idx]
                    .turn_seq
                    .store(local_seq, Ordering::Release);

                turns += 1;
                if turns >= WORKER_YIELD_BUDGET_TURNS
                    || (turns.is_multiple_of(16)
                        && slice_start
                            .get_or_insert_with(Instant::now)
                            .elapsed()
                            >= WORKER_YIELD_BUDGET_TIME)
                {
                    // Flush `run-next` and expose remaining queue work before yielding.
                    if let Some(next) = self.shards[shard_idx].run_next.take() {
                        self.dispatch_external(next, Some(shard_idx));
                    } else if !self.shards[shard_idx].queue.is_empty() {
                        self.mark_stealable(shard_idx);
                    }
                    tokio::task::yield_now().await;
                    break;
                }
            }

            if self.shutting_down.load(Ordering::Acquire) {
                if let Some(task) = self.pop_any_unconditional(shard_idx) {
                    let _shard_guard = WorkerShardGuard::enter(self.exec_id, shard_idx);
                    task.run_turn();
                    continue;
                }
                return;
            }

            // Enable per-shard notification BEFORE publishing idle bit (`SeqCst`)
            // and re-checking own queue + `stealable_words` (`SeqCst`) -> full
            // Dekker zero-lost-wakeup immunity on x86-64, ARMv8.3+, and RISC-V.
            let notified = self.shards[shard_idx].wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            self.mark_idle(shard_idx);

            if self.has_work_for_park(shard_idx) || self.shutting_down.load(Ordering::Acquire) {
                self.clear_idle(shard_idx);
                continue;
            }

            notified.await;
            self.clear_idle(shard_idx);
        }
    }

    async fn overflow_loop(self: Arc<Self>) {
        struct OverflowGuard<'a>(&'a AtomicUsize);
        impl Drop for OverflowGuard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::AcqRel);
            }
        }

        let _guard = OverflowGuard(&self.overflow_active);
        let start_shard = self.rr_cursor.fetch_add(1, Ordering::Relaxed) % self.shards.len();
        let mut turns = 0usize;
        let mut slice_start: Option<Instant> = None;

        while let Some(task) = self.pop_any_unconditional(start_shard) {
            task.run_turn();
            turns += 1;
            if turns >= WORKER_YIELD_BUDGET_TURNS
                || (turns.is_multiple_of(16)
                    && slice_start
                        .get_or_insert_with(Instant::now)
                        .elapsed()
                        >= WORKER_YIELD_BUDGET_TIME)
            {
                tokio::task::yield_now().await;
                turns = 0;
                slice_start = None;
            }
        }
    }

    fn has_any_work_all(&self) -> bool {
        self.shards
            .iter()
            .any(|s| !s.queue.is_empty() || !s.run_next.is_empty())
    }

    fn drain_all_inline(&self) {
        let n = self.shards.len();
        loop {
            let mut ran = false;
            for idx in 0..n {
                while let Some(task) = self.shards[idx]
                    .run_next
                    .take()
                    .or_else(|| self.shards[idx].queue.pop())
                {
                    task.run_turn();
                    ran = true;
                }
            }
            if !ran {
                break;
            }
        }
    }
}
