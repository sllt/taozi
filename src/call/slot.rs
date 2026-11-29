//! Single-atomic 6-bit `RawCallSlot`, typed `ReplyTicket` / `CallFuture`, and
//! bounded deterministic recycling `CallSlotPool`.
//!
//! This is the second of only two modules in `taozi` permitted to contain `unsafe`
//! code. Every state transition is verified exhaustively under Loom and checked
//! for UB and leaks under Miri.

#![allow(unsafe_code)]

use std::any::TypeId;
use std::cell::Cell;
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::mem::ManuallyDrop;
use std::pin::Pin;
use std::ptr::{self, NonNull};
use std::task::{Context as TaskContext, Poll, Waker};

use crate::envelope::{SBO_ALIGN, SBO_SIZE, SboStorage, fits_inline};
use crate::error::{CallError, CallFailure, Infallible};

#[cfg(not(loom))]
mod sync {
    use crossbeam_queue::ArrayQueue;

    pub use std::sync::atomic::{AtomicU8, Ordering, fence};

    use super::PooledSlot;

    #[repr(transparent)]
    pub struct UnsafeCell<T>(std::cell::UnsafeCell<T>);

    impl<T> UnsafeCell<T> {
        #[inline]
        pub const fn new(value: T) -> Self {
            Self(std::cell::UnsafeCell::new(value))
        }

        #[inline]
        pub fn with<R>(&self, f: impl FnOnce(*const T) -> R) -> R {
            f(self.0.get().cast_const())
        }

        #[inline]
        pub fn with_mut<R>(&self, f: impl FnOnce(*mut T) -> R) -> R {
            f(self.0.get())
        }
    }

    struct PoolInner {
        queue: Option<ArrayQueue<PooledSlot>>,
    }

    impl Drop for PoolInner {
        fn drop(&mut self) {
            if let Some(queue) = &self.queue {
                while let Some(PooledSlot(ptr)) = queue.pop() {
                    // SAFETY: Every idle slot in `queue` is exclusively owned by
                    // the pool and was allocated via `Box::new`.
                    drop(unsafe { Box::from_raw(ptr.as_ptr()) });
                }
            }
        }
    }

    #[derive(Clone)]
    pub struct PoolHandle(std::sync::Arc<PoolInner>);

    pub struct WeakPool(std::sync::Weak<PoolInner>);

    impl PoolHandle {
        pub fn new(capacity: usize) -> Self {
            let queue = (capacity > 0).then(|| ArrayQueue::new(capacity));
            Self(std::sync::Arc::new(PoolInner { queue }))
        }

        #[inline]
        pub fn capacity(&self) -> usize {
            self.0.queue.as_ref().map_or(0, ArrayQueue::capacity)
        }

        #[inline]
        pub fn idle_len(&self) -> usize {
            self.0.queue.as_ref().map_or(0, ArrayQueue::len)
        }

        #[inline]
        pub fn pop(&self) -> Option<PooledSlot> {
            self.0.queue.as_ref().and_then(ArrayQueue::pop)
        }

        #[inline]
        pub fn downgrade(&self) -> WeakPool {
            if self.0.queue.is_none() {
                // Zero-capacity pool: hand out a dangling `Weak` so `upgrade()`
                // immediately returns `None` with zero atomic ops or re-boxing.
                WeakPool(std::sync::Weak::new())
            } else {
                WeakPool(std::sync::Arc::downgrade(&self.0))
            }
        }
    }

    impl WeakPool {
        #[inline]
        pub fn upgrade(&self) -> Option<UpgradedPool> {
            self.0.upgrade().map(UpgradedPool)
        }
    }

    pub struct UpgradedPool(std::sync::Arc<PoolInner>);

    impl UpgradedPool {
        #[inline]
        pub fn push(&self, slot: PooledSlot) -> Result<(), PooledSlot> {
            if let Some(queue) = &self.0.queue {
                return queue.push(slot);
            }
            Err(slot)
        }
    }
}

#[cfg(loom)]
mod sync {
    pub use loom::cell::UnsafeCell;
    pub use loom::sync::atomic::{AtomicU8, Ordering, fence};

    use super::PooledSlot;

    struct PoolState {
        closed: bool,
        slots: Vec<PooledSlot>,
    }

    struct PoolInner {
        cap: usize,
        state: loom::sync::Mutex<PoolState>,
    }

    struct PoolOwner(loom::sync::Arc<PoolInner>);

    impl Drop for PoolOwner {
        fn drop(&mut self) {
            let drained: Vec<PooledSlot> = {
                let mut guard = self.0.state.lock().expect("loom pool mutex poisoned");
                guard.closed = true;
                std::mem::take(&mut guard.slots)
            };
            for PooledSlot(ptr) in drained {
                // SAFETY: Every idle slot in `drained` is exclusively owned by
                // the pool and was allocated via `Box::new`.
                drop(unsafe { Box::from_raw(ptr.as_ptr()) });
            }
        }
    }

    #[derive(Clone)]
    pub struct PoolHandle(loom::sync::Arc<PoolOwner>);

    pub struct WeakPool(loom::sync::Arc<PoolInner>);

    impl PoolHandle {
        pub fn new(capacity: usize) -> Self {
            let inner = loom::sync::Arc::new(PoolInner {
                cap: capacity,
                state: loom::sync::Mutex::new(PoolState {
                    closed: false,
                    slots: Vec::with_capacity(capacity),
                }),
            });
            Self(loom::sync::Arc::new(PoolOwner(inner)))
        }

        pub fn capacity(&self) -> usize {
            self.0.0.cap
        }

        pub fn idle_len(&self) -> usize {
            self.0
                .0
                .state
                .lock()
                .expect("loom pool mutex poisoned")
                .slots
                .len()
        }

        pub fn pop(&self) -> Option<PooledSlot> {
            if self.0.0.cap == 0 {
                return None;
            }
            self.0
                .0
                .state
                .lock()
                .expect("loom pool mutex poisoned")
                .slots
                .pop()
        }

        pub fn downgrade(&self) -> WeakPool {
            WeakPool(loom::sync::Arc::clone(&self.0.0))
        }
    }

    impl WeakPool {
        pub fn upgrade(&self) -> Option<UpgradedPool> {
            (self.0.cap > 0).then(|| UpgradedPool(loom::sync::Arc::clone(&self.0)))
        }
    }

    pub struct UpgradedPool(loom::sync::Arc<PoolInner>);

    impl UpgradedPool {
        pub fn push(&self, slot: PooledSlot) -> Result<(), PooledSlot> {
            let mut guard = self.0.state.lock().expect("loom pool mutex poisoned");
            if guard.closed || guard.slots.len() >= self.0.cap {
                return Err(slot);
            }
            guard.slots.push(slot);
            Ok(())
        }
    }
}

use sync::{AtomicU8, Ordering, PoolHandle, UnsafeCell, WeakPool, fence};

// 6-bit single-atomic state machine flags (DESIGN.md §4.3).
const WAKER_REGISTERING: u8 = 1 << 0;
const WAKER_SET: u8 = 1 << 1;
const WRITER_CLAIMED: u8 = 1 << 2;
const REPLIED: u8 = 1 << 3;
const FAILED: u8 = 1 << 4;
const CANCELED: u8 = 1 << 5;

const _: () = {
    assert!(size_of::<SboStorage>() == SBO_SIZE);
    assert!(align_of::<SboStorage>() == SBO_ALIGN);
    assert!(size_of::<*mut ()>() <= SBO_SIZE);
    assert!(align_of::<*mut ()>() <= SBO_ALIGN);
    #[cfg(target_pointer_width = "64")]
    assert!(size_of::<Option<RawReplyHandle>>() == 8);
};

struct PooledSlot(NonNull<RawCallSlot>);

// SAFETY: A `PooledSlot` sitting in `CallSlotPool` has exclusive ownership
// (`refs` reset to 2 for next allocation, no active handles exist) and stores
// no unconsumed user payload.
unsafe impl Send for PooledSlot {}

/// Bounded lock-free pool of reusable `RawCallSlot` allocations.
///
/// Cloning `CallSlotPool` is an `O(1)` handle clone. Slots hold only a weak
/// back-reference to the pool, so dropping all `CallSlotPool` handles frees all
/// idle slots immediately and allows any still in-flight slots to deallocate
/// cleanly upon completion without reference cycles or leaks.
#[derive(Clone)]
pub struct CallSlotPool(PoolHandle);

impl fmt::Debug for CallSlotPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CallSlotPool")
            .field("capacity", &self.capacity())
            .field("idle", &self.idle_len())
            .finish()
    }
}

impl CallSlotPool {
    /// Creates a bounded slot pool caching up to `capacity` idle slots.
    ///
    /// A `capacity` of `0` disables caching (every slot is allocated and freed
    /// individually).
    pub fn new(capacity: usize) -> Self {
        Self(PoolHandle::new(capacity))
    }

    /// Returns the configured maximum number of cached idle slots.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.0.capacity()
    }

    /// Returns the current number of idle slots waiting in the pool.
    #[inline]
    pub fn idle_len(&self) -> usize {
        self.0.idle_len()
    }

    /// Acquires a matched `(CallFuture<Ok, Reject>, RawReplyHandle)` pair from the pool.
    ///
    /// Steady-state calls reuse a cached slot with zero heap allocation.
    #[inline]
    pub fn alloc<Ok, Reject>(&self) -> (CallFuture<Ok, Reject>, RawReplyHandle)
    where
        Ok: Send + 'static,
        Reject: Send + 'static,
    {
        let type_id = TypeId::of::<Result<Ok, Reject>>();
        let ptr = self.acquire_raw(type_id);
        (
            CallFuture {
                slot: Some(ptr),
                _marker: PhantomData,
            },
            RawReplyHandle(ptr),
        )
    }

    /// Acquires a matched `(CallFuture<Ok, Reject>, ReplyTicket<Ok, Reject>)` pair.
    #[inline]
    pub fn alloc_ticket<Ok, Reject>(&self) -> (CallFuture<Ok, Reject>, ReplyTicket<Ok, Reject>)
    where
        Ok: Send + 'static,
        Reject: Send + 'static,
    {
        let (fut, raw) = self.alloc::<Ok, Reject>();
        let ticket = ReplyTicket {
            raw,
            _marker: PhantomData,
        };
        (fut, ticket)
    }

    fn acquire_raw(&self, reply_type_id: TypeId) -> NonNull<RawCallSlot> {
        if let Some(PooledSlot(ptr)) = self.0.pop() {
            // SAFETY: Popping from the pool transfers exclusive ownership of this
            // reset slot (`state == 0`, `refs == 2`) before sharing with any peer.
            let slot = unsafe { ptr.as_ref() };
            slot.reply_type_id.with_mut(|p| {
                // SAFETY: Exclusive ownership prior to creating caller/writer handles.
                unsafe { *p = reply_type_id };
            });
            return ptr;
        }

        let boxed = Box::new(RawCallSlot {
            state: AtomicU8::new(0),
            refs: AtomicU8::new(2),
            reply_type_id: UnsafeCell::new(reply_type_id),
            waker: UnsafeCell::new(None),
            storage: UnsafeCell::new(SboStorage::uninit()),
            drop_payload: UnsafeCell::new(None),
            failure: UnsafeCell::new(None),
            pool: self.0.downgrade(),
        });
        NonNull::from(Box::leak(boxed))
    }
}

type DropStorageFn = unsafe fn(*mut SboStorage);

/// Intrusive single-atomic 6-bit request-response slot.
struct RawCallSlot {
    state: AtomicU8,
    refs: AtomicU8,
    reply_type_id: UnsafeCell<TypeId>,
    waker: UnsafeCell<Option<Waker>>,
    storage: UnsafeCell<SboStorage>,
    drop_payload: UnsafeCell<Option<DropStorageFn>>,
    failure: UnsafeCell<Option<CallFailure>>,
    pool: WeakPool,
}

// SAFETY: Concurrent access to all interior `UnsafeCell` fields is strictly
// mediated by the 6-bit `state` atomic state machine and the 2-ref `refs`
// lifecycle counter (`Release` decrement + `Acquire` fence before reset/drop).
unsafe impl Send for RawCallSlot {}
unsafe impl Sync for RawCallSlot {}

impl RawCallSlot {
    /// Decrements the slot's reference count. The last holder cleans up any
    /// unconsumed payload/waker, resets the slot, and recycles it into the pool
    /// (or frees it if the pool is full or dropped).
    ///
    /// # Safety
    ///
    /// Caller must surrender one valid outstanding reference to `ptr` and must
    /// never dereference `ptr` again after calling this function.
    #[inline]
    unsafe fn release_ref(ptr: NonNull<Self>) {
        // SAFETY: Caller holds a live ref count on `ptr`.
        let is_last = unsafe { ptr.as_ref() }
            .refs
            .fetch_sub(1, Ordering::Release)
            == 1;
        if !is_last {
            return;
        }

        // Synchronize with the peer's `Release` decrement so all prior reads and
        // writes on the slot happen-before our cleanup and reset.
        fence(Ordering::Acquire);

        // SAFETY: `refs` reached 0 after an `Acquire` fence; we now hold unique
        // ownership of the `Box<RawCallSlot>`. Taking ownership via `Box::from_raw`
        // before running user `drop_payload` / `waker` drop also ensures the slot
        // allocation is freed cleanly if either user `Drop` panics.
        let boxed = unsafe { Box::from_raw(ptr.as_ptr()) };

        let waker = boxed.waker.with_mut(|p| {
            // SAFETY: Unique ownership of `boxed`.
            unsafe { (*p).take() }
        });
        let _failure = boxed.failure.with_mut(|p| {
            // SAFETY: Unique ownership of `boxed`.
            unsafe { (*p).take() }
        });
        let drop_fn = boxed.drop_payload.with_mut(|p| {
            // SAFETY: Unique ownership of `boxed`.
            unsafe { (*p).take() }
        });

        if let Some(drop_payload) = drop_fn {
            boxed.storage.with_mut(|p| {
                // SAFETY: `drop_payload` matches the initialized payload stored in
                // `storage` and was just removed from `self.drop_payload`, ensuring
                // it executes at most once.
                unsafe { drop_payload(p) };
            });
        }
        drop(waker);

        boxed.state.store(0, Ordering::Relaxed);
        boxed.refs.store(2, Ordering::Relaxed);

        // Upgrade the pool handle BEFORE leaking `boxed` so no reference into
        // `RawCallSlot` remains live while `push` publishes `raw_ptr` to peers.
        if let Some(pool) = boxed.pool.upgrade() {
            let raw_ptr = NonNull::from(Box::leak(boxed));
            if let Err(PooledSlot(returned)) = pool.push(PooledSlot(raw_ptr)) {
                // Pool was closed, disabled, or at capacity: free cleanly.
                // SAFETY: `push` failed and returned exclusive ownership of `returned`.
                drop(unsafe { Box::from_raw(returned.as_ptr()) });
            }
        }
    }

    /// Registers `cx.waker()` or returns `Poll::Ready(state_bits)` if the slot
    /// already transitioned to `REPLIED` or `FAILED`.
    fn poll_register_check(&self, cx: &mut TaskContext<'_>) -> Poll<u8> {
        /// Clears `WAKER_REGISTERING` if user `Waker::will_wake` or `Waker::clone` panics.
        struct RegisterUnwindGuard<'a> {
            state: &'a AtomicU8,
            armed: bool,
        }

        impl Drop for RegisterUnwindGuard<'_> {
            fn drop(&mut self) {
                if self.armed {
                    self.state.fetch_and(!WAKER_REGISTERING, Ordering::Release);
                }
            }
        }

        let st = self.state.load(Ordering::Acquire);
        if st & (REPLIED | FAILED) != 0 {
            return Poll::Ready(st);
        }

        let prev = self.state.fetch_or(WAKER_REGISTERING, Ordering::Acquire);
        if prev & (REPLIED | FAILED) != 0 {
            // Writer published before our `WAKER_REGISTERING` bit became visible.
            // Do not touch `self.waker` because writer may be taking it right now.
            return Poll::Ready(prev);
        }
        debug_assert_eq!(prev & WAKER_REGISTERING, 0);

        let mut unwind_guard = RegisterUnwindGuard {
            state: &self.state,
            armed: true,
        };

        let mut old_waker = None;
        self.waker.with_mut(|p| {
            // SAFETY: `WAKER_REGISTERING` is 1 and `REPLIED | FAILED` was 0 when
            // we set it, so any concurrent writer publishing a terminal bit will
            // observe `WAKER_REGISTERING != 0` and refrain from touching `self.waker`.
            let slot_waker = unsafe { &mut *p };
            let needs_update = match slot_waker {
                Some(existing) => !existing.will_wake(cx.waker()),
                None => true,
            };
            if needs_update {
                old_waker = slot_waker.replace(cx.waker().clone());
            }
        });

        // Entering the CAS loop, which takes over clearing `WAKER_REGISTERING`.
        unwind_guard.armed = false;

        let mut cur = prev | WAKER_REGISTERING;
        let poll = loop {
            if cur & (REPLIED | FAILED) != 0 {
                break Poll::Ready(cur);
            }
            let next = (cur & !WAKER_REGISTERING) | WAKER_SET;
            match self.state.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break Poll::Pending,
                Err(actual) => cur = actual,
            }
        };

        // Drop any replaced waker outside the `WAKER_REGISTERING` window.
        drop(old_waker);
        poll
    }

    /// Publishes `FAILED` with `reason` if no writer has claimed the slot and
    /// the caller has not already canceled, then releases the writer's ref.
    unsafe fn settle_failed(ptr: NonNull<Self>, reason: CallFailure) {
        let mut wake_waker = None;
        {
            // SAFETY: Caller surrenders the writer reference to `ptr`.
            let slot = unsafe { ptr.as_ref() };
            let prev = slot.state.fetch_or(WRITER_CLAIMED, Ordering::AcqRel);
            if prev & (WRITER_CLAIMED | CANCELED) == 0 {
                slot.failure.with_mut(|p| {
                    // SAFETY: Winning `WRITER_CLAIMED` grants exclusive write access.
                    unsafe { *p = Some(reason) };
                });
                let pub_prev = slot.state.fetch_or(FAILED, Ordering::AcqRel);
                if pub_prev & CANCELED == 0
                    && pub_prev & WAKER_SET != 0
                    && pub_prev & WAKER_REGISTERING == 0
                {
                    wake_waker = slot.waker.with_mut(|p| {
                        // SAFETY: `WAKER_SET` is 1 and `WAKER_REGISTERING` was 0
                        // when we published `FAILED`, so caller will not mutate `waker`.
                        unsafe { (*p).take() }
                    });
                }
            }
        }
        // Release the slot reference before running arbitrary user `Waker::wake`.
        // SAFETY: Surrenders writer's reference; `slot` is no longer borrowed.
        unsafe { Self::release_ref(ptr) };
        if let Some(w) = wake_waker {
            w.wake();
        }
    }
}

/// Niche-optimized 8-byte untyped reply handle hoisted outside `DynEnvelope`.
///
/// Dropping a `RawReplyHandle` without completing or failing it automatically
/// settles the caller's [`CallFuture`] with [`CallFailure::NoReply`].
pub struct RawReplyHandle(NonNull<RawCallSlot>);

// SAFETY: `RawReplyHandle` owns the unique writer-side reference to `RawCallSlot`.
unsafe impl Send for RawReplyHandle {}

impl fmt::Debug for RawReplyHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RawReplyHandle")
            .field("canceled", &self.is_canceled())
            .finish()
    }
}

impl RawReplyHandle {
    /// Returns `true` if the caller dropped its [`CallFuture`] and canceled the call.
    #[inline]
    pub fn is_canceled(&self) -> bool {
        // SAFETY: `self` holds a live writer reference to the slot.
        let slot = unsafe { self.0.as_ref() };
        slot.state.load(Ordering::Acquire) & CANCELED != 0
    }

    /// Fails the call with an infrastructure [`CallFailure`].
    #[inline]
    pub fn fail(self, reason: CallFailure) {
        let ptr = self.into_raw();
        // SAFETY: Surrenders the writer reference extracted via `into_raw`.
        unsafe { RawCallSlot::settle_failed(ptr, reason) };
    }

    /// Attempts to convert this untyped handle into a typed [`ReplyTicket`],
    /// returning `Err(self)` if the slot's reply `TypeId` does not match
    /// `Result<Ok, Reject>`.
    ///
    /// # Errors
    ///
    /// Returns `Err(self)` if `(Ok, Reject)` does not match the types used when
    /// allocating the slot.
    #[inline]
    pub fn try_into_ticket<Ok, Reject>(self) -> Result<ReplyTicket<Ok, Reject>, Self>
    where
        Ok: Send + 'static,
        Reject: Send + 'static,
    {
        if self.reply_type_id() == TypeId::of::<Result<Ok, Reject>>() {
            Ok(ReplyTicket {
                raw: self,
                _marker: PhantomData,
            })
        } else {
            Err(self)
        }
    }

    /// Converts this untyped handle into a typed [`ReplyTicket`].
    ///
    /// # Panics
    ///
    /// Panics if `(Ok, Reject)` does not match the types used when allocating the slot.
    #[inline]
    pub fn into_ticket<Ok, Reject>(self) -> ReplyTicket<Ok, Reject>
    where
        Ok: Send + 'static,
        Reject: Send + 'static,
    {
        self.try_into_ticket()
            .expect("RawReplyHandle reply type mismatch")
    }

    #[inline]
    fn reply_type_id(&self) -> TypeId {
        // SAFETY: `reply_type_id` is initialized once before creating handles and
        // stays immutable while any handle exists.
        let slot = unsafe { self.0.as_ref() };
        slot.reply_type_id.with(|p| unsafe { *p })
    }

    #[inline]
    fn into_raw(self) -> NonNull<RawCallSlot> {
        let this = ManuallyDrop::new(self);
        this.0
    }
}

impl Drop for RawReplyHandle {
    #[inline]
    fn drop(&mut self) {
        // SAFETY: `Drop` runs at most once and surrenders the writer reference.
        unsafe { RawCallSlot::settle_failed(self.0, CallFailure::NoReply) };
    }
}

/// Typed reply handle for completing a `call` with `Result<Ok, Reject>`.
///
/// Dropping a `ReplyTicket` without calling [`Self::complete`], [`Self::reply`],
/// [`Self::reject`], or [`Self::fail`] automatically settles the caller with
/// [`CallFailure::NoReply`].
pub struct ReplyTicket<Ok, Reject = Infallible> {
    raw: RawReplyHandle,
    // `Cell<T>` is `Send` iff `T: Send` and always `!Sync`.
    _marker: PhantomData<Cell<Result<Ok, Reject>>>,
}

impl<Ok, Reject> fmt::Debug for ReplyTicket<Ok, Reject> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReplyTicket")
            .field("canceled", &self.raw.is_canceled())
            .finish()
    }
}

impl<Ok, Reject> ReplyTicket<Ok, Reject> {
    /// Returns `true` if the caller already canceled the request.
    #[inline]
    pub fn is_canceled(&self) -> bool {
        self.raw.is_canceled()
    }

    /// Converts back into an untyped [`RawReplyHandle`] (e.g. for forwarding).
    #[inline]
    pub fn into_raw(self) -> RawReplyHandle {
        self.raw
    }

    /// Fails the call with an infrastructure [`CallFailure`].
    #[inline]
    pub fn fail(self, reason: CallFailure) {
        self.raw.fail(reason);
    }
}

impl<Ok: Send + 'static, Reject: Send + 'static> ReplyTicket<Ok, Reject> {
    /// Completes the call with `Result<Ok, Reject>`.
    pub fn complete(self, res: Result<Ok, Reject>) {
        let ptr = self.raw.into_raw();
        let mut wake_waker = None;
        let mut unused_res = None;

        {
            // SAFETY: `ptr` carries the live writer reference.
            let slot = unsafe { ptr.as_ref() };
            let prev = slot.state.fetch_or(WRITER_CLAIMED, Ordering::AcqRel);
            if prev & (WRITER_CLAIMED | CANCELED) == 0 {
                // Exclusive write access to `storage` & `drop_payload` granted.
                let drop_fn = slot.storage.with_mut(|p| {
                    // SAFETY: Exclusive writer ownership until `REPLIED` is published.
                    unsafe { write_result::<Ok, Reject>(p, res) }
                });
                slot.drop_payload.with_mut(|p| {
                    // SAFETY: Exclusive writer ownership until `REPLIED` is published.
                    unsafe { *p = Some(drop_fn) };
                });

                let pub_prev = slot.state.fetch_or(REPLIED, Ordering::AcqRel);
                if pub_prev & CANCELED == 0
                    && pub_prev & WAKER_SET != 0
                    && pub_prev & WAKER_REGISTERING == 0
                {
                    wake_waker = slot.waker.with_mut(|p| {
                        // SAFETY: `WAKER_SET` is 1 and `WAKER_REGISTERING` was 0
                        // when we published `REPLIED`, so caller will not touch `waker`.
                        unsafe { (*p).take() }
                    });
                }
            } else {
                // Caller already canceled (or slot claimed): drop `res` after
                // releasing our slot reference so user `Drop` panics cannot leak the slot.
                unused_res = Some(res);
            }
        }

        // SAFETY: Surrenders writer's reference; `slot` borrow has ended.
        unsafe { RawCallSlot::release_ref(ptr) };
        drop(unused_res);
        if let Some(w) = wake_waker {
            w.wake();
        }
    }

    /// Completes the call with `Ok(val)`.
    #[inline]
    pub fn reply(self, val: Ok) {
        self.complete(Ok(val));
    }

    /// Completes the call with a business rejection `Err(err)`.
    #[inline]
    pub fn reject(self, err: Reject) {
        self.complete(Err(err));
    }
}

/// Terminal outcome produced by [`CallFuture`].
#[derive(Debug, PartialEq, Eq)]
pub enum SlotOutcome<Ok, Reject = Infallible> {
    /// Target handler produced a business `Ok` or `Reject` result.
    Replied(Result<Ok, Reject>),
    /// Infrastructure failure occurred before a reply was produced.
    Failed(CallFailure),
}

impl<Ok, Reject> SlotOutcome<Ok, Reject> {
    /// Converts this slot outcome into `Result<Ok, CallError<M, Reject>>`.
    ///
    /// # Errors
    ///
    /// Returns [`CallError::Rejected`] on business rejection or
    /// [`CallError::Failed`] on infrastructure failure.
    #[inline]
    pub fn into_call_result<M>(self) -> Result<Ok, CallError<M, Reject>> {
        match self {
            Self::Replied(Ok(val)) => Ok(val),
            Self::Replied(Err(rej)) => Err(CallError::Rejected(rej)),
            Self::Failed(failure) => Err(CallError::Failed(failure)),
        }
    }
}

/// Future waiting on a `RawCallSlot` response.
///
/// Dropping `CallFuture` before completion sets `CANCELED` atomically and
/// releases the caller's reference so the slot deterministically cleans up any
/// late reply and recycles back to its [`CallSlotPool`].
pub struct CallFuture<Ok, Reject = Infallible> {
    slot: Option<NonNull<RawCallSlot>>,
    _marker: PhantomData<fn() -> Result<Ok, Reject>>,
}

// SAFETY: `CallFuture` owns the unique caller-side reference to `RawCallSlot`,
// and `Ok`/`Reject` are `Send + 'static`.
unsafe impl<Ok: Send + 'static, Reject: Send + 'static> Send for CallFuture<Ok, Reject> {}

impl<Ok, Reject> fmt::Debug for CallFuture<Ok, Reject> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CallFuture")
            .field("active", &self.slot.is_some())
            .finish()
    }
}

impl<Ok: Send + 'static, Reject: Send + 'static> Future for CallFuture<Ok, Reject> {
    type Output = SlotOutcome<Ok, Reject>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        let ptr = self.slot.expect("CallFuture polled after completion");

        let st = {
            // SAFETY: `self.slot` holds the live caller reference.
            let slot = unsafe { ptr.as_ref() };
            match slot.poll_register_check(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(st) => st,
            }
        };

        // Mark consumed before releasing so `Drop` will not double-release.
        self.slot = None;

        let outcome = {
            // SAFETY: `ptr` still holds the live caller reference until `release_ref`.
            let slot = unsafe { ptr.as_ref() };
            if st & REPLIED != 0 {
                // Clear `drop_payload` before moving out of `storage` so `release_ref`
                // will not double-drop the consumed value.
                slot.drop_payload.with_mut(|p| {
                    // SAFETY: `REPLIED` was observed with `Acquire`, writer no longer
                    // accesses `drop_payload`, and finalizer waits for our `release_ref`.
                    unsafe { *p = None };
                });
                let res = slot.storage.with_mut(|p| {
                    // SAFETY: `REPLIED` was written by `ReplyTicket::<Ok, Reject>::complete`
                    // using identical `fits_inline` layout.
                    unsafe { read_result::<Ok, Reject>(p) }
                });
                SlotOutcome::Replied(res)
            } else {
                debug_assert!(st & FAILED != 0);
                let reason = slot.failure.with_mut(|p| {
                    // SAFETY: `FAILED` was observed with `Acquire` and writer no longer
                    // accesses `failure`.
                    unsafe { (*p).take() }
                });
                SlotOutcome::Failed(reason.expect("FAILED bit set without CallFailure"))
            }
        };

        // SAFETY: Surrenders caller's reference; `slot` borrow has ended.
        unsafe { RawCallSlot::release_ref(ptr) };
        Poll::Ready(outcome)
    }
}

impl<Ok, Reject> Drop for CallFuture<Ok, Reject> {
    fn drop(&mut self) {
        if let Some(ptr) = self.slot.take() {
            {
                // SAFETY: `self.slot` held the live caller reference.
                let slot = unsafe { ptr.as_ref() };
                slot.state.fetch_or(CANCELED, Ordering::AcqRel);
            }
            // SAFETY: Surrenders caller's reference; `slot` borrow has ended.
            unsafe { RawCallSlot::release_ref(ptr) };
        }
    }
}

#[inline]
unsafe fn write_result<Ok, Reject>(
    storage: *mut SboStorage,
    res: Result<Ok, Reject>,
) -> DropStorageFn {
    if const { fits_inline::<Result<Ok, Reject>>() } {
        unsafe fn drop_inline<T>(ptr: *mut SboStorage) {
            // SAFETY: `ptr` is 8-byte aligned and holds an initialized inline `T`.
            unsafe { ptr::drop_in_place(ptr.cast::<T>()) };
        }
        // SAFETY: `storage` is 24 bytes with alignment 8; `fits_inline` holds.
        unsafe { storage.cast::<Result<Ok, Reject>>().write(res) };
        drop_inline::<Result<Ok, Reject>>
    } else {
        unsafe fn drop_boxed<T>(ptr: *mut SboStorage) {
            // SAFETY: `ptr` is 8-byte aligned and holds a raw `Box<T>` pointer created by `Box::into_raw`.
            let _ = unsafe { Box::from_raw(ptr.cast::<*mut T>().read()) };
        }
        let raw_box = Box::into_raw(Box::new(res));
        // SAFETY: `storage` has size 24 and align 8, sufficient for `*mut T`.
        unsafe { storage.cast::<*mut Result<Ok, Reject>>().write(raw_box) };
        drop_boxed::<Result<Ok, Reject>>
    }
}

#[inline]
unsafe fn read_result<Ok, Reject>(storage: *mut SboStorage) -> Result<Ok, Reject> {
    if const { fits_inline::<Result<Ok, Reject>>() } {
        // SAFETY: Caller synchronized with `REPLIED` and took ownership of inline value.
        unsafe { storage.cast::<Result<Ok, Reject>>().read() }
    } else {
        // SAFETY: Caller synchronized with `REPLIED` and took ownership of boxed value.
        let boxed = unsafe { Box::from_raw(storage.cast::<*mut Result<Ok, Reject>>().read()) };
        *boxed
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Arc as StdArc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as StdOrdering};
    use std::task::{RawWaker, RawWakerVTable, Wake, Waker};
    use std::thread;

    use super::*;

    struct FlagWaker {
        woken: AtomicBool,
        count: AtomicUsize,
    }

    impl FlagWaker {
        fn new() -> StdArc<Self> {
            StdArc::new(Self {
                woken: AtomicBool::new(false),
                count: AtomicUsize::new(0),
            })
        }

        fn is_woken(&self) -> bool {
            self.woken.load(StdOrdering::Acquire)
        }

        fn wake_count(&self) -> usize {
            self.count.load(StdOrdering::Acquire)
        }
    }

    impl Wake for FlagWaker {
        fn wake(self: StdArc<Self>) {
            self.woken.store(true, StdOrdering::Release);
            self.count.fetch_add(1, StdOrdering::AcqRel);
        }

        fn wake_by_ref(self: &StdArc<Self>) {
            self.woken.store(true, StdOrdering::Release);
            self.count.fetch_add(1, StdOrdering::AcqRel);
        }
    }

    fn panic_clone_waker() -> Waker {
        unsafe fn clone_panic(_: *const ()) -> RawWaker {
            panic!("Waker::clone panicked");
        }
        unsafe fn noop(_: *const ()) {}
        static VTABLE: RawWakerVTable = RawWakerVTable::new(clone_panic, noop, noop, noop);
        // SAFETY: All vtable functions are valid and never dereference the null data pointer.
        unsafe { Waker::from_raw(RawWaker::new(ptr::null(), &VTABLE)) }
    }

    fn panic_drop_waker() -> Waker {
        unsafe fn clone_ok(data: *const ()) -> RawWaker {
            RawWaker::new(data, &VTABLE)
        }
        unsafe fn noop(_: *const ()) {}
        unsafe fn drop_panic(_: *const ()) {
            panic!("Waker::drop panicked");
        }
        static VTABLE: RawWakerVTable = RawWakerVTable::new(clone_ok, noop, noop, drop_panic);
        // SAFETY: All vtable functions are valid and never dereference the null data pointer.
        unsafe { Waker::from_raw(RawWaker::new(ptr::null(), &VTABLE)) }
    }

    struct DropTracker {
        _pad: [u64; 4], // 32B -> forces heap path in RawCallSlot
        drops: StdArc<AtomicUsize>,
    }

    impl Drop for DropTracker {
        fn drop(&mut self) {
            self.drops.fetch_add(1, StdOrdering::AcqRel);
        }
    }

    struct InlineDropTracker {
        drops: StdArc<AtomicUsize>,
    }

    impl Drop for InlineDropTracker {
        fn drop(&mut self) {
            self.drops.fetch_add(1, StdOrdering::AcqRel);
        }
    }

    #[repr(align(32))]
    struct OverAlignedReply {
        val: u64,
        drops: StdArc<AtomicUsize>,
    }

    impl Drop for OverAlignedReply {
        fn drop(&mut self) {
            self.drops.fetch_add(1, StdOrdering::AcqRel);
        }
    }

    #[repr(align(16))]
    #[derive(Debug, PartialEq, Eq)]
    struct OverAlignedZst;

    struct PanicOnDrop;
    impl Drop for PanicOnDrop {
        fn drop(&mut self) {
            panic!("user payload drop panicked");
        }
    }

    #[test]
    fn sbo_heap_zst_and_overaligned_replies_recycle_deterministically() {
        let pool = CallSlotPool::new(4);
        assert_eq!(pool.capacity(), 4);
        assert_eq!(pool.idle_len(), 0);
        let w = Waker::noop();
        let mut cx = TaskContext::from_waker(w);

        // ZST reply
        let (mut fut, ticket) = pool.alloc_ticket::<(), Infallible>();
        ticket.reply(());
        assert_eq!(
            Pin::new(&mut fut).poll(&mut cx),
            Poll::Ready(SlotOutcome::Replied(Ok(())))
        );
        assert_eq!(pool.idle_len(), 1);

        // Over-aligned ZST reply (size == 0, align == 16 -> boxed path)
        let (mut fut, ticket) = pool.alloc_ticket::<OverAlignedZst, Infallible>();
        ticket.reply(OverAlignedZst);
        assert_eq!(
            Pin::new(&mut fut).poll(&mut cx),
            Poll::Ready(SlotOutcome::Replied(Ok(OverAlignedZst)))
        );
        assert_eq!(pool.idle_len(), 1);

        // Inline 24B String reply (reuses cached slot)
        let (mut fut, ticket) = pool.alloc_ticket::<String, Infallible>();
        assert_eq!(pool.idle_len(), 0);
        ticket.reply(String::from("inline-24-bytes"));
        assert_eq!(
            Pin::new(&mut fut).poll(&mut cx),
            Poll::Ready(SlotOutcome::Replied(Ok(String::from("inline-24-bytes"))))
        );
        assert_eq!(pool.idle_len(), 1);

        // Over-aligned u128 reply (heap fallback)
        let (mut fut, ticket) = pool.alloc_ticket::<u128, Infallible>();
        ticket.reply(0xdead_beef_cafe_babe_1234_5678_9abc_def0);
        assert_eq!(
            Pin::new(&mut fut).poll(&mut cx),
            Poll::Ready(SlotOutcome::Replied(Ok(
                0xdead_beef_cafe_babe_1234_5678_9abc_def0
            )))
        );
        assert_eq!(pool.idle_len(), 1);

        // Custom align(32) reply with Drop tracking (consumed & canceled)
        let align_drops = StdArc::new(AtomicUsize::new(0));
        let (mut fut, ticket) = pool.alloc_ticket::<OverAlignedReply, Infallible>();
        ticket.reply(OverAlignedReply {
            val: 32,
            drops: StdArc::clone(&align_drops),
        });
        match Pin::new(&mut fut).poll(&mut cx) {
            Poll::Ready(SlotOutcome::Replied(Ok(r))) => assert_eq!(r.val, 32),
            _ => panic!("expected OverAlignedReply"),
        }
        assert_eq!(align_drops.load(StdOrdering::Acquire), 1);

        let (fut, ticket) = pool.alloc_ticket::<OverAlignedReply, Infallible>();
        ticket.reply(OverAlignedReply {
            val: 64,
            drops: StdArc::clone(&align_drops),
        });
        drop(fut);
        assert_eq!(align_drops.load(StdOrdering::Acquire), 2);
        assert_eq!(pool.idle_len(), 1);

        // Large >24B heap reply + Reject path + SlotOutcome::into_call_result
        let (mut fut, ticket) = pool.alloc_ticket::<[u64; 5], String>();
        let raw = ticket.into_raw();
        let ticket = raw.into_ticket::<[u64; 5], String>();
        ticket.reject(String::from("out_of_stock"));
        let outcome = match Pin::new(&mut fut).poll(&mut cx) {
            Poll::Ready(o) => o,
            Poll::Pending => panic!("expected ready"),
        };
        assert_eq!(
            outcome.into_call_result::<()>(),
            Err(CallError::Rejected(String::from("out_of_stock")))
        );
        assert_eq!(pool.idle_len(), 1);
    }

    #[test]
    fn raw_reply_handle_drop_settles_no_reply_and_type_checks() {
        let pool = CallSlotPool::new(4);
        let (mut fut, raw) = pool.alloc::<u64, Infallible>();

        // Mismatched try_into_ticket fails safely without UB or leaking the handle.
        let raw = raw
            .try_into_ticket::<String, Infallible>()
            .expect_err("type mismatch must be rejected");
        assert!(!raw.is_canceled());

        // Dropping raw handle settles caller with NoReply and wakes waker.
        let flag = FlagWaker::new();
        let waker = Waker::from(StdArc::clone(&flag));
        let mut cx = TaskContext::from_waker(&waker);
        assert!(Pin::new(&mut fut).poll(&mut cx).is_pending());
        drop(raw);
        assert!(flag.is_woken());
        let outcome = match Pin::new(&mut fut).poll(&mut cx) {
            Poll::Ready(o) => o,
            Poll::Pending => panic!("expected ready"),
        };
        assert_eq!(
            outcome.into_call_result::<()>(),
            Err(CallError::Failed(CallFailure::NoReply))
        );
        assert_eq!(pool.idle_len(), 1);

        // `into_ticket` panic on mismatch still drops `RawReplyHandle` and settles `NoReply`.
        let (mut fut2, raw2) = pool.alloc::<u64, Infallible>();
        let mismatch = catch_unwind(AssertUnwindSafe(|| {
            let _ = raw2.into_ticket::<String, Infallible>();
        }));
        assert!(mismatch.is_err());
        let w = Waker::noop();
        let mut cx_noop = TaskContext::from_waker(w);
        assert_eq!(
            Pin::new(&mut fut2).poll(&mut cx_noop),
            Poll::Ready(SlotOutcome::Failed(CallFailure::NoReply))
        );
        assert_eq!(pool.idle_len(), 1);

        // Polling a completed CallFuture panics cleanly and dropping it does not double-release.
        let repoll_completed = catch_unwind(AssertUnwindSafe(|| {
            let _ = Pin::new(&mut fut2).poll(&mut cx_noop);
        }));
        assert!(repoll_completed.is_err());
        drop(fut2);
        assert_eq!(pool.idle_len(), 1);
    }

    #[test]
    fn spurious_repoll_preserves_waker_set_bit_and_recovers_from_waker_clone_panic() {
        let pool = CallSlotPool::new(4);
        let (mut fut, ticket) = pool.alloc_ticket::<u64, Infallible>();

        let flag1 = FlagWaker::new();
        let waker1 = Waker::from(StdArc::clone(&flag1));
        let mut cx1 = TaskContext::from_waker(&waker1);
        assert!(Pin::new(&mut fut).poll(&mut cx1).is_pending());

        // Second poll with same waker must NOT flip WAKER_SET to 0!
        assert!(Pin::new(&mut fut).poll(&mut cx1).is_pending());

        // Panicking Waker::clone during re-poll must clear WAKER_REGISTERING on unwind
        // so that the previously registered waker (waker1) still wakes AND future re-polls work!
        let bad_waker = panic_clone_waker();
        let mut bad_cx = TaskContext::from_waker(&bad_waker);
        let panicked = catch_unwind(AssertUnwindSafe(|| {
            let _ = Pin::new(&mut fut).poll(&mut bad_cx);
        }));
        assert!(panicked.is_err());

        // Third poll with a different valid waker replaces waker1 with waker2 cleanly.
        let flag2 = FlagWaker::new();
        let waker2 = Waker::from(StdArc::clone(&flag2));
        let mut cx2 = TaskContext::from_waker(&waker2);
        assert!(Pin::new(&mut fut).poll(&mut cx2).is_pending());

        ticket.reply(777);
        assert!(!flag1.is_woken());
        assert!(flag2.is_woken());
        assert_eq!(flag2.wake_count(), 1);
        assert_eq!(
            Pin::new(&mut fut).poll(&mut cx2),
            Poll::Ready(SlotOutcome::Replied(Ok(777)))
        );
        assert_eq!(pool.idle_len(), 1);

        // Also verify that if a re-poll panics and NO further poll occurs,
        // the previously registered waker1 is STILL woken when writer completes.
        let (mut fut2, ticket2) = pool.alloc_ticket::<u64, Infallible>();
        let flag3 = FlagWaker::new();
        let waker3 = Waker::from(StdArc::clone(&flag3));
        let mut cx3 = TaskContext::from_waker(&waker3);
        assert!(Pin::new(&mut fut2).poll(&mut cx3).is_pending());
        let panicked2 = catch_unwind(AssertUnwindSafe(|| {
            let _ = Pin::new(&mut fut2).poll(&mut bad_cx);
        }));
        assert!(panicked2.is_err());
        ticket2.reply(888);
        assert!(flag3.is_woken());
        assert_eq!(
            Pin::new(&mut fut2).poll(&mut cx3),
            Poll::Ready(SlotOutcome::Replied(Ok(888)))
        );
    }

    #[test]
    fn cancel_before_and_after_reply_drops_payload_once_and_recycles() {
        let pool = CallSlotPool::new(4);

        // Cancel BEFORE reply (both inline and heap payloads).
        let drops_heap = StdArc::new(AtomicUsize::new(0));
        let (fut, ticket) = pool.alloc_ticket::<DropTracker, Infallible>();
        drop(fut);
        assert!(ticket.is_canceled());
        ticket.reply(DropTracker {
            _pad: [0; 4],
            drops: StdArc::clone(&drops_heap),
        });
        assert_eq!(drops_heap.load(StdOrdering::Acquire), 1);
        assert_eq!(pool.idle_len(), 1);

        // Cancel AFTER reply (caller never polls after reply).
        let drops_inline = StdArc::new(AtomicUsize::new(0));
        let (fut, ticket) = pool.alloc_ticket::<InlineDropTracker, Infallible>();
        ticket.reply(InlineDropTracker {
            drops: StdArc::clone(&drops_inline),
        });
        assert_eq!(drops_inline.load(StdOrdering::Acquire), 0);
        drop(fut);
        assert_eq!(drops_inline.load(StdOrdering::Acquire), 1);
        assert_eq!(pool.idle_len(), 1);

        // Cancel AFTER heap reply.
        let (fut, ticket) = pool.alloc_ticket::<DropTracker, Infallible>();
        ticket.reply(DropTracker {
            _pad: [1; 4],
            drops: StdArc::clone(&drops_heap),
        });
        drop(fut);
        assert_eq!(drops_heap.load(StdOrdering::Acquire), 2);
        assert_eq!(pool.idle_len(), 1);
    }

    #[test]
    fn pool_capacity_overflow_zero_cap_and_pool_drop_while_in_flight() {
        // Capacity overflow: 5 simultaneous slots into capacity-2 pool frees excess without leaks.
        let pool = CallSlotPool::new(2);
        let pairs: Vec<_> = (0..5)
            .map(|_| pool.alloc_ticket::<u64, Infallible>())
            .collect();
        let w = Waker::noop();
        let mut cx = TaskContext::from_waker(w);
        for (i, (mut fut, ticket)) in pairs.into_iter().enumerate() {
            ticket.reply(i as u64);
            assert_eq!(
                Pin::new(&mut fut).poll(&mut cx),
                Poll::Ready(SlotOutcome::Replied(Ok(i as u64)))
            );
        }
        assert_eq!(pool.idle_len(), 2);

        // Zero-capacity pool never caches.
        let zero_pool = CallSlotPool::new(0);
        let (mut fut, ticket) = zero_pool.alloc_ticket::<u32, Infallible>();
        ticket.reply(12);
        assert_eq!(
            Pin::new(&mut fut).poll(&mut cx),
            Poll::Ready(SlotOutcome::Replied(Ok(12)))
        );
        assert_eq!(zero_pool.idle_len(), 0);

        // Pool dropped while slots are still live: slots free themselves cleanly.
        let pool = CallSlotPool::new(2);
        let (mut fut1, ticket1) = pool.alloc_ticket::<String, Infallible>();
        let (fut2, ticket2) = pool.alloc_ticket::<String, Infallible>();
        drop(pool);

        ticket1.reply(String::from("after-pool-drop"));
        assert_eq!(
            Pin::new(&mut fut1).poll(&mut cx),
            Poll::Ready(SlotOutcome::Replied(Ok(String::from("after-pool-drop"))))
        );
        drop(fut2);
        ticket2.reply(String::from("canceled-after-pool-drop"));
    }

    #[test]
    fn panicking_payload_and_waker_drop_do_not_leak_slot() {
        let pool = CallSlotPool::new(2);
        let (fut, ticket) = pool.alloc_ticket::<PanicOnDrop, Infallible>();
        ticket.reply(PanicOnDrop);
        let res = catch_unwind(AssertUnwindSafe(|| {
            drop(fut);
        }));
        assert!(res.is_err());
        // Slot was freed instead of pushed back in dirty state.
        assert_eq!(pool.idle_len(), 0);

        // Panicking Waker::drop during release_ref frees slot cleanly without leaking payload.
        let payload_drops = StdArc::new(AtomicUsize::new(0));
        let (mut fut2, ticket2) = pool.alloc_ticket::<DropTracker, Infallible>();
        let bad_drop_waker = panic_drop_waker();
        {
            let mut cx = TaskContext::from_waker(&bad_drop_waker);
            assert!(Pin::new(&mut fut2).poll(&mut cx).is_pending());
        }
        // Prevent outer `bad_drop_waker` itself from panicking when dropped; only the
        // clone stored inside `RawCallSlot::waker` will drop inside `release_ref`.
        std::mem::forget(bad_drop_waker);
        drop(fut2);
        let res2 = catch_unwind(AssertUnwindSafe(|| {
            ticket2.reply(DropTracker {
                _pad: [5; 4],
                drops: StdArc::clone(&payload_drops),
            });
        }));
        assert!(res2.is_err());
        assert_eq!(payload_drops.load(StdOrdering::Acquire), 1);
        assert_eq!(pool.idle_len(), 0);
    }

    #[test]
    fn concurrent_reply_vs_cancel_and_repoll_under_miri() {
        let pool = CallSlotPool::new(8);
        // Keep iterations modest so Miri finishes quickly while exercising many interleavings.
        let iters: u64 = if cfg!(miri) { 24 } else { 500 };

        for i in 0..iters {
            let drops = StdArc::new(AtomicUsize::new(0));
            let (mut fut, ticket) = pool.alloc_ticket::<DropTracker, Infallible>();

            let drops_w = StdArc::clone(&drops);
            let mode = i % 4;
            let writer = thread::spawn(move || match mode {
                0 | 1 => ticket.reply(DropTracker {
                    _pad: [i; 4],
                    drops: drops_w,
                }),
                2 => ticket.fail(CallFailure::TargetStopped),
                _ => drop(ticket), // NoReply
            });

            if mode == 0 {
                // Concurrent cancel while writer replies.
                let flag = FlagWaker::new();
                let waker = Waker::from(flag);
                let mut cx = TaskContext::from_waker(&waker);
                let _ = Pin::new(&mut fut).poll(&mut cx);
                drop(fut);
            } else {
                // Spin-poll with waker registration until ready.
                let flag = FlagWaker::new();
                let waker = Waker::from(StdArc::clone(&flag));
                let mut cx = TaskContext::from_waker(&waker);
                loop {
                    match Pin::new(&mut fut).poll(&mut cx) {
                        Poll::Ready(out) => {
                            match mode {
                                1 => assert!(matches!(out, SlotOutcome::Replied(Ok(_)))),
                                2 => assert!(matches!(
                                    out,
                                    SlotOutcome::Failed(CallFailure::TargetStopped)
                                )),
                                _ => assert!(matches!(
                                    out,
                                    SlotOutcome::Failed(CallFailure::NoReply)
                                )),
                            }
                            break;
                        }
                        Poll::Pending => thread::yield_now(),
                    }
                }
            }

            writer.join().unwrap();
            if matches!(mode, 0 | 1) {
                assert_eq!(drops.load(StdOrdering::Acquire), 1);
            }
        }

        // All slots returned cleanly to the pool (0 pool leakage).
        assert!(pool.idle_len() >= 1);
        assert!(pool.idle_len() <= pool.capacity());
    }
}
