#![forbid(unsafe_code)]

//! Tri-channel isolated, dual-layer bounded mailbox (`L0.2`).
//!
//! - **Control channel (`sys_queue`)**: Physically isolated from the bounded
//!   business mailbox so a 100% full business queue never blocks `Stop`,
//!   `request`/`pipe` callbacks, or lifecycle signals.
//! - **Dual-layer bounded business queue**:
//!   - `capacity <= 64`: doubling small ring (`VecDeque` growing from <=8 to `cap`).
//!   - `capacity > 64`: 256-slot chunked ring with a single cached empty chunk to
//!     eliminate allocation churn while keeping idle memory minimal.
//! - **Pre-CAS `batch_state`**: Lock-free `MailboxFull` / `Closed` fast rejection
//!   and lock-free empty check + batch reservation before touching the storage lock.
//! - **`BatchGuard`**: Re-inserts unexecuted items in exact FIFO order on early
//!   exit (`Stop`, `Fault`, `Async` handoff) or panic unwind, and releases capacity
//!   / wakes `send_wait` waiters outside all locks.
//! - **Drop-outside-lock**: Closing and draining moves all queued items out of
//!   the mutex before dropping or invoking `on_undelivered`.

use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use tokio::sync::{Notify, oneshot};

use crate::addr::{Addr, NodeName, Pid, ShardId};
use crate::call::RawReplyHandle;
use crate::diagnostics::TraceLinkId;
use crate::error::{CallFailure, SendError, StopReason};
use crate::traits::{Actor, ActorCtx, Envelope, MonitorRef, Signal};

/// Threshold below which the mailbox uses a doubling small ring instead of 256-slot chunks.
pub const SMALL_RING_THRESHOLD: usize = 64;

/// Fixed slot capacity per chunk for large (`> 64`) mailboxes.
pub const CHUNK_SIZE: usize = 256;

/// Default maximum messages claimed per synchronous batch.
pub const DEFAULT_BATCH_LIMIT: usize = 16;

// Packed `batch_state` layout (AtomicU64):
//   bit 63:     CLOSED (1 = closed for new business messages)
//   bits 31..62: READY_COUNT (32 bits: items pushed into storage and ready to pop)
//   bits 0..30:  RESERVED_COUNT (31 bits: items reserved in-flight + in storage <= cap)
const CLOSED_BIT: u64 = 1 << 63;
const READY_SHIFT: u32 = 31;
const RESERVED_MASK: u64 = (1u64 << READY_SHIFT) - 1;
const READY_MASK: u64 = (1u64 << 32) - 1;

#[inline]
const fn decode_reserved(state: u64) -> usize {
    (state & RESERVED_MASK) as usize
}

#[inline]
const fn decode_ready(state: u64) -> usize {
    ((state >> READY_SHIFT) & READY_MASK) as usize
}

/// Non-generic reason why a mailbox enqueue was rejected, converted back into
/// [`SendError<M>`] by the caller without moving `M`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SendErrorKind {
    MailboxFull,
    Closed,
    /// Target `PreserveRef` actor is being swapped to a restarted incarnation;
    /// `ActorRef` callers should re-resolve and retry seamlessly.
    ClosedForRefSwap,
}

impl SendErrorKind {
    #[inline]
    pub(crate) fn into_send_error<M>(self, msg: M) -> SendError<M> {
        match self {
            Self::MailboxFull => SendError::MailboxFull(msg),
            Self::Closed | Self::ClosedForRefSwap => SendError::Closed(msg),
        }
    }
}

/// Zero-allocation compact sender representation materialized into [`Addr`]
/// lazily only when the receiver calls `ctx.sender()`.
#[derive(Clone, Debug)]
pub(crate) enum CompactSender {
    LocalPid {
        id: u64,
        shard: Option<ShardId>,
    },
    /// Remote sender address supplied by a cluster or Erlang/OTP gateway.
    Remote(Box<Addr>),
}

impl CompactSender {
    #[inline]
    pub(crate) fn materialize(&self, local_node: &NodeName, local_boot_id: [u8; 16]) -> Addr {
        match self {
            Self::LocalPid { id, shard } => {
                Addr::Pid(Pid::new(local_node.clone(), local_boot_id, *id, *shard))
            }
            Self::Remote(addr) => (**addr).clone(),
        }
    }
}

/// A single business mailbox entry with reply handle hoisted out of the SBO envelope.
pub(crate) struct MailboxItem<A: Actor> {
    pub(crate) envelope: A::Envelope,
    pub(crate) reply: Option<RawReplyHandle>,
    pub(crate) sender: Option<CompactSender>,
    /// True if enqueued via a logical [`ActorRef`](crate::handle::ActorRef) so
    /// `MailboxRestartPolicy::PreserveRef` can transfer it across restarts.
    pub(crate) via_ref: bool,
    /// True if originated from `ActorCtx::send_after` timer delivery (fits in padding after `via_ref`).
    pub(crate) is_timer: bool,
    /// Optional lightweight causal trace link captured on `send_after` timer scheduling.
    pub(crate) trace_link: Option<TraceLinkId>,
}

/// Bounded serial-boundary inspection ticket whose `Drop` unconditionally releases
/// its per-actor pending inspection slot.
pub(crate) struct InspectReq {
    tx: Option<oneshot::Sender<Option<String>>>,
    pending_counter: Arc<AtomicUsize>,
}

impl InspectReq {
    pub(crate) const fn new(
        tx: oneshot::Sender<Option<String>>,
        pending_counter: Arc<AtomicUsize>,
    ) -> Self {
        Self {
            tx: Some(tx),
            pending_counter,
        }
    }

    #[inline]
    pub(crate) fn is_closed(&self) -> bool {
        self.tx.as_ref().is_none_or(oneshot::Sender::is_closed)
    }

    #[inline]
    pub(crate) fn send(mut self, value: Option<String>) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(value);
        }
    }
}

impl Drop for InspectReq {
    fn drop(&mut self) {
        self.pending_counter.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Boxed actor callback executed on the actor's turn via `sys_queue`.
pub(crate) type ActorCallback<A> = Box<dyn FnOnce(&mut A, &mut ActorCtx<'_, A>) + Send + 'static>;

/// System control command delivered via the isolated `sys_queue`.
pub(crate) enum SysCmd<A: Actor> {
    Stop(StopReason),
    Callback(ActorCallback<A>),
    Signal(Signal),
    /// Serial-boundary diagnostic state inspection request (`O1.1`).
    Inspect(InspectReq),
}

/// Dual-layer storage backing the bounded business mailbox.
enum RingStorage<T> {
    Small(VecDeque<T>),
    Chunked {
        chunks: VecDeque<VecDeque<T>>,
        cached_chunk: Option<VecDeque<T>>,
    },
}

impl<T> RingStorage<T> {
    fn new(capacity: usize) -> Self {
        if capacity <= SMALL_RING_THRESHOLD {
            let init_cap = capacity.min(8);
            Self::Small(VecDeque::with_capacity(init_cap))
        } else {
            Self::Chunked {
                chunks: VecDeque::new(),
                cached_chunk: None,
            }
        }
    }

    fn push_back(&mut self, item: T) {
        match self {
            Self::Small(deque) => deque.push_back(item),
            Self::Chunked {
                chunks,
                cached_chunk,
            } => {
                let need_new = chunks.back().is_none_or(|c| c.len() >= CHUNK_SIZE);
                if need_new {
                    let chunk = cached_chunk
                        .take()
                        .unwrap_or_else(|| VecDeque::with_capacity(CHUNK_SIZE));
                    chunks.push_back(chunk);
                }
                if let Some(back) = chunks.back_mut() {
                    back.push_back(item);
                }
            }
        }
    }

    fn pop_front(&mut self) -> Option<T> {
        match self {
            Self::Small(deque) => deque.pop_front(),
            Self::Chunked {
                chunks,
                cached_chunk,
            } => {
                while let Some(front) = chunks.front_mut() {
                    if let Some(item) = front.pop_front() {
                        if front.is_empty()
                            && let Some(empty) = chunks.pop_front()
                            && cached_chunk.is_none()
                        {
                            *cached_chunk = Some(empty);
                        }
                        return Some(item);
                    }
                    let empty = chunks.pop_front();
                    if cached_chunk.is_none() {
                        *cached_chunk = empty;
                    }
                }
                None
            }
        }
    }

    /// Re-inserts a single item at the front of the ring (zero extra heap allocation).
    #[inline]
    fn push_front_one(&mut self, item: T) {
        match self {
            Self::Small(deque) => deque.push_front(item),
            Self::Chunked {
                chunks,
                cached_chunk,
            } => {
                let need_new = chunks.front().is_none_or(|c| c.len() >= CHUNK_SIZE);
                if need_new {
                    let chunk = cached_chunk
                        .take()
                        .unwrap_or_else(|| VecDeque::with_capacity(CHUNK_SIZE));
                    chunks.push_front(chunk);
                }
                if let Some(front) = chunks.front_mut() {
                    front.push_front(item);
                }
            }
        }
    }

    /// Re-inserts unexecuted items at the front in exact original FIFO order.
    fn push_front_fifo(&mut self, mut items: VecDeque<T>) {
        while let Some(item) = items.pop_back() {
            self.push_front_one(item);
        }
    }

    fn drain_all(&mut self, out: &mut Vec<T>) {
        match self {
            Self::Small(deque) => {
                out.extend(deque.drain(..));
            }
            Self::Chunked {
                chunks,
                cached_chunk,
            } => {
                while let Some(mut chunk) = chunks.pop_front() {
                    out.extend(chunk.drain(..));
                }
                *cached_chunk = None;
            }
        }
    }

    #[cfg(test)]
    fn is_chunked(&self) -> bool {
        matches!(self, Self::Chunked { .. })
    }
}

struct BusinessInner<T> {
    closed: bool,
    storage: RingStorage<T>,
}

struct SysInner<A: Actor> {
    closed: bool,
    queue: VecDeque<SysCmd<A>>,
}

struct ReserveRollback<'a, A: Actor> {
    mailbox: &'a Mailbox<A>,
    armed: bool,
}

impl<A: Actor> Drop for ReserveRollback<'_, A> {
    fn drop(&mut self) {
        if self.armed {
            self.mailbox.batch_state.fetch_sub(1, Ordering::SeqCst);
            if self.mailbox.waiters.load(Ordering::SeqCst) > 0 {
                self.mailbox.space_notify.notify_waiters();
            }
        }
    }
}

/// Tri-channel isolated mailbox for a Tier A (`Shared`) actor (and Tier B `remote_inbox`).
pub(crate) struct Mailbox<A: Actor> {
    capacity: usize,
    batch_state: AtomicU64,
    ref_swap: AtomicBool,
    unresponsive: AtomicBool,
    sys_len: AtomicUsize,
    waiters: AtomicUsize,
    space_notify: Notify,
    business: Mutex<BusinessInner<MailboxItem<A>>>,
    sys: Mutex<SysInner<A>>,
}

impl<A: Actor> Mailbox<A> {
    /// Creates a mailbox with bounded business capacity `capacity.max(1)`.
    pub(crate) fn new(capacity: usize) -> Self {
        let max_cap = usize::try_from(RESERVED_MASK).unwrap_or(usize::MAX);
        let cap = capacity.max(1).min(max_cap);
        Self {
            capacity: cap,
            batch_state: AtomicU64::new(0),
            ref_swap: AtomicBool::new(false),
            unresponsive: AtomicBool::new(false),
            sys_len: AtomicUsize::new(0),
            waiters: AtomicUsize::new(0),
            space_notify: Notify::new(),
            business: Mutex::new(BusinessInner {
                closed: false,
                storage: RingStorage::new(cap),
            }),
            sys: Mutex::new(SysInner {
                closed: false,
                queue: VecDeque::new(),
            }),
        }
    }

    #[inline]
    pub(crate) fn set_ref_swap(&self) {
        self.ref_swap.store(true, Ordering::Release);
    }

    #[inline]
    pub(crate) fn is_ref_swap_closed(&self) -> bool {
        self.ref_swap.load(Ordering::Acquire)
    }

    /// Synchronously flushes any queued `Signal::Down` matching `mref` from `sys_queue`,
    /// dropping removed items strictly outside the `sys` mutex.
    pub(crate) fn flush_down_signal(&self, mref: MonitorRef) {
        let removed: Vec<SysCmd<A>> = {
            let mut guard = self
                .sys
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut flushed = Vec::new();
            let mut retained = VecDeque::with_capacity(guard.queue.len());
            while let Some(cmd) = guard.queue.pop_front() {
                if matches!(&cmd, SysCmd::Signal(Signal::Down(d)) if d.monitor_ref == mref) {
                    flushed.push(cmd);
                } else {
                    retained.push_back(cmd);
                }
            }
            guard.queue = retained;
            if !flushed.is_empty() {
                self.sys_len.fetch_sub(flushed.len(), Ordering::AcqRel);
            }
            flushed
        };
        for cmd in removed {
            let _ = catch_unwind(AssertUnwindSafe(|| drop(cmd)));
        }
    }

    /// Prepends preserved `via_ref == true` items at the front of a freshly
    /// created actor's mailbox (before external traffic) for `PreserveRef` restarts.
    pub(crate) fn push_front_preserved(&self, items: VecDeque<MailboxItem<A>>) {
        let count = items.len();
        if count == 0 {
            return;
        }
        let mut guard = self
            .business
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.storage.push_front_fifo(items);
        let delta = (count as u64) | ((count as u64) << READY_SHIFT);
        self.batch_state.fetch_add(delta, Ordering::AcqRel);
    }

    #[inline]
    pub(crate) const fn capacity(&self) -> usize {
        self.capacity
    }

    /// Lock-free approximate queued business messages count for diagnostics.
    #[inline]
    pub(crate) fn business_len(&self) -> usize {
        decode_ready(self.batch_state.load(Ordering::Relaxed))
    }

    /// Lock-free approximate pending `sys_queue` command count for diagnostics.
    #[inline]
    pub(crate) fn sys_queue_len(&self) -> usize {
        self.sys_len.load(Ordering::Relaxed)
    }

    /// Lock-free check for whether any system command is pending (`SeqCst` pairs
    /// with `SchedState::try_schedule` on ARMv8.3+ / RISC-V).
    #[inline]
    pub(crate) fn has_sys_work(&self) -> bool {
        self.sys_len.load(Ordering::SeqCst) > 0
    }

    /// Lock-free check for whether any business or system command is pending.
    #[inline]
    pub(crate) fn has_pending_work(&self) -> bool {
        self.sys_len.load(Ordering::SeqCst) > 0
            || decode_ready(self.batch_state.load(Ordering::SeqCst)) > 0
    }

    /// Returns the approximate number of queued + in-flight business items.
    #[cfg(test)]
    #[inline]
    pub(crate) fn business_reserved_len(&self) -> usize {
        decode_reserved(self.batch_state.load(Ordering::Acquire))
    }

    /// Enqueues a system control command into the physically isolated `sys_queue`.
    ///
    /// Returns `Err(cmd)` if the mailbox is already closed (dropping `cmd` outside lock).
    pub(crate) fn push_sys(&self, cmd: SysCmd<A>) -> Result<(), SysCmd<A>> {
        let rejected = {
            let mut guard = self
                .sys
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.closed {
                Some(cmd)
            } else {
                guard.queue.push_back(cmd);
                self.sys_len.fetch_add(1, Ordering::SeqCst);
                None
            }
        };
        match rejected {
            None => Ok(()),
            Some(cmd) => Err(cmd),
        }
    }

    /// Pops up to `limit` pending system commands. Lock-free empty fast path.
    pub(crate) fn pop_sys_batch(&self, out: &mut Vec<SysCmd<A>>, limit: usize) -> usize {
        if self.sys_len.load(Ordering::Acquire) == 0 || limit == 0 {
            return 0;
        }
        let mut guard = self
            .sys
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let take = guard.queue.len().min(limit);
        for _ in 0..take {
            if let Some(cmd) = guard.queue.pop_front() {
                out.push(cmd);
            }
        }
        if take > 0 {
            self.sys_len.fetch_sub(take, Ordering::AcqRel);
        }
        take
    }

    /// Non-blocking business enqueue with lock-free `batch_state` pre-CAS gate.
    ///
    /// Only invokes `pack` once capacity is reserved and the mailbox is verified
    /// open, allowing callers to return the original `M` untouched on failure.
    pub(crate) fn try_push_with(
        &self,
        reply: Option<RawReplyHandle>,
        sender: Option<CompactSender>,
        via_ref: bool,
        pack: &mut dyn FnMut() -> A::Envelope,
    ) -> Result<(), (SendErrorKind, Option<RawReplyHandle>)> {
        self.try_push_with_timer(reply, sender, via_ref, false, None, pack)
    }

    pub(crate) fn try_push_with_timer(
        &self,
        reply: Option<RawReplyHandle>,
        sender: Option<CompactSender>,
        via_ref: bool,
        is_timer: bool,
        trace_link: Option<TraceLinkId>,
        pack: &mut dyn FnMut() -> A::Envelope,
    ) -> Result<(), (SendErrorKind, Option<RawReplyHandle>)> {
        // Phase 1: Lock-free capacity & closed check + slot reservation.
        let mut cur = self.batch_state.load(Ordering::Acquire);
        loop {
            if cur & CLOSED_BIT != 0 {
                let kind = if self.ref_swap.load(Ordering::Acquire) {
                    SendErrorKind::ClosedForRefSwap
                } else {
                    SendErrorKind::Closed
                };
                return Err((kind, reply));
            }
            if decode_reserved(cur) >= self.capacity {
                return Err((SendErrorKind::MailboxFull, reply));
            }
            let next = cur + 1;
            match self.batch_state.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }

        // Phase 2: Brief mutex push into dual-layer storage (only packing once open).
        // RAII guard ensures `RESERVED` is rolled back even if a custom `PackEnvelope::pack`
        // panics, preventing permanent capacity leaks.
        let mut rollback = ReserveRollback {
            mailbox: self,
            armed: true,
        };
        let closed_race = {
            let mut guard = self
                .business
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.closed {
                Some(reply)
            } else {
                let envelope = pack();
                guard.storage.push_back(MailboxItem {
                    envelope,
                    reply,
                    sender,
                    via_ref,
                    is_timer,
                    trace_link,
                });
                // `SeqCst` pairs with `has_pending_work` & `SchedState::try_schedule`.
                self.batch_state
                    .fetch_add(1u64 << READY_SHIFT, Ordering::SeqCst);
                rollback.armed = false;
                None
            }
        };

        if let Some(returned_reply) = closed_race {
            drop(rollback);
            let kind = if self.ref_swap.load(Ordering::Acquire) {
                SendErrorKind::ClosedForRefSwap
            } else {
                SendErrorKind::Closed
            };
            return Err((kind, returned_reply));
        }

        Ok(())
    }

    /// Waits until space becomes available or the mailbox closes, without holding
    /// any lock across `.await`.
    pub(crate) async fn wait_for_space(&self) {
        struct WaiterGuard<'a>(&'a AtomicUsize);
        impl Drop for WaiterGuard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::AcqRel);
            }
        }

        let notified = self.space_notify.notified();
        tokio::pin!(notified);
        // Enable waiter BEFORE `SeqCst` waiter registration & `batch_state` check
        // so `BatchGuard` can never miss waking us (immune to ARMv8.3 Store-Buffering).
        notified.as_mut().enable();
        let _waiter_guard = {
            self.waiters.fetch_add(1, Ordering::SeqCst);
            WaiterGuard(&self.waiters)
        };

        let st = self.batch_state.load(Ordering::SeqCst);
        if st & CLOSED_BIT != 0 || decode_reserved(st) < self.capacity {
            return;
        }
        notified.await;
    }

    #[cfg(test)]
    pub(crate) fn try_push_business(
        &self,
        item: MailboxItem<A>,
    ) -> Result<(), SendError<MailboxItem<A>>> {
        let MailboxItem {
            envelope,
            reply,
            sender,
            via_ref,
            is_timer,
            trace_link,
        } = item;
        let mut env_slot = Some(envelope);
        let sender_clone = sender.clone();
        let mut pack = || env_slot.take().expect("pack called once");
        match self.try_push_with_timer(reply, sender, via_ref, is_timer, trace_link, &mut pack) {
            Ok(()) => Ok(()),
            Err((kind, reply)) => {
                let envelope = env_slot.take().expect("envelope untouched on error");
                Err(kind.into_send_error(MailboxItem {
                    envelope,
                    reply,
                    sender: sender_clone,
                    via_ref,
                    is_timer,
                    trace_link,
                }))
            }
        }
    }

    #[cfg(test)]
    pub(crate) async fn push_business_wait(
        &self,
        mut item: MailboxItem<A>,
    ) -> Result<(), SendError<MailboxItem<A>>> {
        loop {
            match self.try_push_business(item) {
                Ok(()) => return Ok(()),
                Err(SendError::MailboxFull(returned)) => {
                    item = returned;
                    self.wait_for_space().await;
                }
                Err(other) => return Err(other),
            }
        }
    }

    /// Lock-free empty check followed by single-lock stack-inline batch pop
    /// returning a zero-allocation [`BatchGuard`] holding up to
    /// `max_batch.min(DEFAULT_BATCH_LIMIT)` items for lock-free execution.
    ///
    /// Returns `None` with zero mutex acquisition when no business items are ready.
    pub(crate) fn pop_batch(&self, max_batch: usize) -> Option<BatchGuard<'_, A>> {
        let limit = max_batch.min(DEFAULT_BATCH_LIMIT);
        if limit == 0 {
            return None;
        }

        // Fast lock-free empty/closed gate before touching the business mutex.
        let cur = self.batch_state.load(Ordering::Acquire);
        if cur & CLOSED_BIT != 0 || decode_ready(cur) == 0 {
            return None;
        }

        let mut items: [Option<MailboxItem<A>>; DEFAULT_BATCH_LIMIT] =
            [const { None }; DEFAULT_BATCH_LIMIT];
        let mut count = 0usize;
        {
            let mut guard = self
                .business
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.closed {
                return None;
            }
            for slot in items.iter_mut().take(limit) {
                if let Some(item) = guard.storage.pop_front() {
                    *slot = Some(item);
                    count += 1;
                } else {
                    break;
                }
            }
            if count > 0 {
                self.batch_state
                    .fetch_sub((count as u64) << READY_SHIFT, Ordering::AcqRel);
            }
        }

        if count == 0 {
            return None;
        }

        Some(BatchGuard {
            mailbox: self,
            items,
            head: 0,
            tail: count,
        })
    }

    /// Closes the mailbox in `ClosedForRefSwap` mode so concurrent `ActorRef`
    /// callers re-resolve and retry seamlessly against the replacement incarnation.
    pub(crate) fn close_for_ref_swap_and_drain(&self) -> (Vec<MailboxItem<A>>, Vec<SysCmd<A>>) {
        self.ref_swap.store(true, Ordering::Release);
        self.close_and_drain()
    }

    /// Closes the mailbox because the actor timed out during shutdown (`Unresponsive`),
    /// ensuring any concurrently popped `BatchGuard` items settle with `CallFailure::Unresponsive`.
    pub(crate) fn close_unresponsive_and_drain(&self) -> (Vec<MailboxItem<A>>, Vec<SysCmd<A>>) {
        self.unresponsive.store(true, Ordering::Release);
        self.close_and_drain()
    }

    /// Closes both business and system queues and moves all remaining items out
    /// of the locks so the caller can run `on_undelivered` and drop user types
    /// strictly outside every runtime mutex.
    pub(crate) fn close_and_drain(&self) -> (Vec<MailboxItem<A>>, Vec<SysCmd<A>>) {
        self.batch_state.fetch_or(CLOSED_BIT, Ordering::AcqRel);

        let mut drained_business = Vec::new();
        {
            let mut guard = self
                .business
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.closed = true;
            guard.storage.drain_all(&mut drained_business);
            // Under `business` lock, `READY == drained_business.len()` exactly,
            // and `RESERVED >= drained_business.len()` (plus any active BatchGuard items).
            if !drained_business.is_empty() {
                let n = drained_business.len() as u64;
                let delta = (n << READY_SHIFT) + n;
                self.batch_state.fetch_sub(delta, Ordering::AcqRel);
            }
        }

        let mut drained_sys = Vec::new();
        {
            let mut guard = self
                .sys
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.closed = true;
            drained_sys.extend(guard.queue.drain(..));
            self.sys_len.store(0, Ordering::Release);
        }

        // Wake any `send_wait` producers outside all locks so they observe `Closed`.
        self.space_notify.notify_waiters();

        (drained_business, drained_sys)
    }

    #[cfg(test)]
    fn is_chunked(&self) -> bool {
        self.business.lock().unwrap().storage.is_chunked()
    }
}

/// RAII batch consumer guard.
///
/// Consumes popped items lock-free one by one (releasing each consumed item's
/// capacity slot immediately so a capacity-1 mailbox can accept 1 queued item
/// while 1 item is executing). When dropped (normal end, early break on
/// `Stop`/`Fault`/`Async`, or panic unwind), any unexecuted items are returned
/// to the **front** of the mailbox in exact original FIFO order, and all drops
/// occur strictly outside every runtime lock.
pub(crate) struct BatchGuard<'a, A: Actor> {
    mailbox: &'a Mailbox<A>,
    items: [Option<MailboxItem<A>>; DEFAULT_BATCH_LIMIT],
    head: usize,
    tail: usize,
}

impl<A: Actor> BatchGuard<'_, A> {
    #[inline]
    pub(crate) fn pop_next(&mut self) -> Option<MailboxItem<A>> {
        if self.head >= self.tail {
            return None;
        }
        let item = self.items[self.head].take()?;
        self.head += 1;
        self.mailbox.batch_state.fetch_sub(1, Ordering::SeqCst);
        if self.mailbox.waiters.load(Ordering::SeqCst) > 0 {
            self.mailbox.space_notify.notify_waiters();
        }
        Some(item)
    }
}

impl<A: Actor> Drop for BatchGuard<'_, A> {
    fn drop(&mut self) {
        if self.head >= self.tail {
            return;
        }
        let remaining = self.tail - self.head;
        let mut is_orphaned = false;

        {
            let mut guard = self
                .mailbox
                .business
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.closed {
                // Mailbox closed concurrently: leave items in stack array to settle outside lock.
                is_orphaned = true;
            } else {
                let mut returned_count = 0u64;
                for idx in (self.head..self.tail).rev() {
                    if let Some(item) = self.items[idx].take() {
                        guard.storage.push_front_one(item);
                        returned_count += 1;
                    }
                }
                // Update READY under `business` lock to preserve `READY == storage.len()`.
                if returned_count > 0 {
                    self.mailbox
                        .batch_state
                        .fetch_add(returned_count << READY_SHIFT, Ordering::Release);
                }
            }
        }

        if is_orphaned {
            self.mailbox
                .batch_state
                .fetch_sub(remaining as u64, Ordering::SeqCst);
            if self.mailbox.waiters.load(Ordering::SeqCst) > 0 {
                self.mailbox.space_notify.notify_waiters();
            }

            let is_unresponsive = self.mailbox.unresponsive.load(Ordering::Acquire);
            let call_fail = if is_unresponsive {
                CallFailure::Unresponsive
            } else {
                CallFailure::TargetStopped
            };
            let reason = if is_unresponsive {
                StopReason::Unresponsive
            } else {
                StopReason::Shutdown
            };
            // Settle replies and drop orphaned envelopes strictly outside every lock!
            for idx in self.head..self.tail {
                if let Some(item) = self.items[idx].take() {
                    if let Some(reply) = item.reply {
                        reply.fail(call_fail);
                        let _ = catch_unwind(AssertUnwindSafe(|| drop(item.envelope)));
                    } else {
                        let _ = catch_unwind(AssertUnwindSafe(|| {
                            item.envelope.notify_undelivered(None, &reason);
                        }));
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Arc;

    use super::*;
    use crate::envelope::DynEnvelope;
    use crate::error::Infallible;
    use crate::traits::{Context, Envelope, Message, PackEnvelope, ReplyOutcome};

    struct SeqActor(Vec<u64>);

    impl Actor for SeqActor {
        type Envelope = DynEnvelope<Self>;
        type Fault = Infallible;
    }

    impl Message<u64> for SeqActor {
        type Ok = ();
        type Reject = Infallible;

        fn handle(
            &mut self,
            msg: u64,
            _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
        ) -> ReplyOutcome<Self::Ok, Self::Reject> {
            self.0.push(msg);
            ReplyOutcome::ok(())
        }
    }

    fn mk_item(val: u64) -> MailboxItem<SeqActor> {
        MailboxItem {
            envelope: SeqActor::pack(val),
            reply: None,
            sender: None,
            via_ref: false,
            is_timer: false,
            trace_link: None,
        }
    }

    #[test]
    fn dual_layer_storage_selection_and_capacity_enforcement() {
        let small = Mailbox::<SeqActor>::new(64);
        assert!(!small.is_chunked());
        assert_eq!(small.capacity(), 64);

        let large = Mailbox::<SeqActor>::new(300);
        assert!(large.is_chunked());
        assert_eq!(large.capacity(), 300);

        // Fill small mailbox to exact capacity; next push returns MailboxFull with ownership.
        let mb = Mailbox::<SeqActor>::new(4);
        for i in 0..4 {
            assert!(mb.try_push_business(mk_item(i)).is_ok());
        }
        assert!(matches!(
            mb.try_push_business(mk_item(99)),
            Err(SendError::MailboxFull(_))
        ));

        // System channel remains 100% unblocked even when business mailbox is full!
        assert!(mb.push_sys(SysCmd::Stop(StopReason::Normal)).is_ok());
        let mut sys_out = Vec::new();
        assert_eq!(mb.pop_sys_batch(&mut sys_out, 8), 1);
    }

    #[test]
    fn batch_guard_preserves_exact_fifo_order_on_panic_and_early_exit() {
        let mb = Mailbox::<SeqActor>::new(300); // test chunked layer across chunk boundary!
        for i in 0..270 {
            assert!(mb.try_push_business(mk_item(i)).is_ok());
        }
        assert_eq!(mb.business_reserved_len(), 270);

        // Pop batch of 16, process 3, then panic -> remaining 13 must return to front in exact order!
        let mut actor = SeqActor(Vec::new());
        let mut ctx_state = crate::traits::ActorCtxState::<SeqActor>::new(
            Pid::new(NodeName::try_new("n").unwrap(), [0; 16], 1, None),
            None,
        );
        let panicked = catch_unwind(AssertUnwindSafe(|| {
            let mut batch = mb.pop_batch(16).unwrap();
            for _ in 0..3 {
                let item = batch.pop_next().unwrap();
                item.envelope
                    .dispatch_sync(item.reply, &mut actor, &mut ctx_state.as_ctx())
                    .unwrap();
            }
            panic!("abort mid-batch");
        }));
        assert!(panicked.is_err());
        assert_eq!(actor.0, vec![0, 1, 2]);
        assert_eq!(mb.business_reserved_len(), 267);

        // Drain everything and verify strict 0..270 FIFO ordering!
        while let Some(mut batch) = mb.pop_batch(16) {
            while let Some(item) = batch.pop_next() {
                item.envelope
                    .dispatch_sync(item.reply, &mut actor, &mut ctx_state.as_ctx())
                    .unwrap();
            }
        }
        let expected: Vec<u64> = (0..270).collect();
        assert_eq!(actor.0, expected);
        assert_eq!(mb.business_reserved_len(), 0);
    }

    #[tokio::test]
    async fn send_wait_blocks_until_batch_releases_or_closes() {
        let mb = Arc::new(Mailbox::<SeqActor>::new(2));
        assert!(mb.try_push_business(mk_item(1)).is_ok());
        assert!(mb.try_push_business(mk_item(2)).is_ok());

        let mb_sender = Arc::clone(&mb);
        let waiter = tokio::spawn(async move { mb_sender.push_business_wait(mk_item(3)).await });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());

        // Consuming 1 item wakes `send_wait`.
        {
            let mut batch = mb.pop_batch(1).unwrap();
            let _ = batch.pop_next().unwrap();
        }
        assert!(waiter.await.unwrap().is_ok());
        assert_eq!(mb.business_reserved_len(), 2);

        // Fill again and close -> waiter must receive Closed(item).
        let mb_sender2 = Arc::clone(&mb);
        let waiter2 = tokio::spawn(async move { mb_sender2.push_business_wait(mk_item(4)).await });
        tokio::task::yield_now().await;
        let (drained_b, _) = mb.close_and_drain();
        assert_eq!(drained_b.len(), 2);
        assert!(matches!(
            waiter2.await.unwrap(),
            Err(SendError::Closed(_))
        ));
    }
}
