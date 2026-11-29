//! 32-byte Small-Buffer-Optimized (SBO) dynamic mailbox envelope.
//!
//! This is one of only two modules in `taozi` permitted to contain `unsafe` code.
//! All memory safety invariants are verified with Miri across alignment boundaries,
//! normal dispatch, panic unwinding, dead-letter delivery, and unconsumed drop paths.

#![allow(unsafe_code)]

use std::cell::Cell;
use std::marker::PhantomData;
use std::mem::{ManuallyDrop, MaybeUninit};
use std::ptr;

use crate::addr::{Addr, Pid};
use crate::call::RawReplyHandle;
use crate::error::StopReason;
use crate::traits::{
    Actor, ActorCtx, AsyncMessage, AsyncStepFuture, Envelope, LocalAsyncMessage,
    LocalAsyncStepFuture, Message, PackAsyncEnvelope, PackEnvelope, PackLocalAsyncEnvelope,
    run_async_message, run_local_async_message, run_message,
};

/// Inline payload capacity in bytes (24 bytes, matching `String` / `Vec<T>`).
pub const SBO_SIZE: usize = 24;

/// Maximum inline payload alignment in bytes.
pub const SBO_ALIGN: usize = 8;

/// Explicitly 8-byte-aligned 24-byte inline SBO backing buffer shared by
/// [`DynEnvelope`] and [`RawCallSlot`](crate::call::slot).
///
/// Using `#[repr(C, align(8))]` guarantees 8-byte alignment even on 32-bit
/// targets where `align_of::<u64>()` is 4 (e.g. `i686`).
#[repr(C, align(8))]
pub(crate) struct SboStorage([MaybeUninit<u8>; SBO_SIZE]);

impl SboStorage {
    #[inline]
    pub(crate) const fn uninit() -> Self {
        Self([MaybeUninit::uninit(); SBO_SIZE])
    }

    #[inline]
    pub(crate) const fn as_mut_ptr(&mut self) -> *mut Self {
        ptr::from_mut(self)
    }
}

/// Returns `true` if `M` fits inline inside [`DynEnvelope`]'s 24-byte SBO storage.
#[inline]
pub const fn fits_inline<M>() -> bool {
    size_of::<M>() <= SBO_SIZE && align_of::<M>() <= SBO_ALIGN
}

const _: () = {
    assert!(size_of::<SboStorage>() == SBO_SIZE);
    assert!(align_of::<SboStorage>() == SBO_ALIGN);
    assert!(size_of::<*mut ()>() <= SBO_SIZE);
    assert!(align_of::<*mut ()>() <= SBO_ALIGN);
};

type DispatchFn<A> = unsafe fn(
    *mut SboStorage,
    Option<RawReplyHandle>,
    &mut A,
    &mut ActorCtx<'_, A>,
) -> Result<(), <A as Actor>::Fault>;

type AsyncDispatchFn<A> = unsafe fn(
    *mut SboStorage,
    Option<RawReplyHandle>,
    A,
    Pid,
    Option<Addr>,
) -> AsyncStepFuture<A>;

type LocalAsyncDispatchFn<A> = unsafe fn(
    *mut SboStorage,
    Option<RawReplyHandle>,
    A,
    Pid,
    Option<Addr>,
) -> LocalAsyncStepFuture<A>;

struct DynVTable<A: Actor> {
    dispatch: DispatchFn<A>,
    async_dispatch: Option<AsyncDispatchFn<A>>,
    local_async_dispatch: Option<LocalAsyncDispatchFn<A>>,
    undelivered: unsafe fn(*mut SboStorage, Option<&mut A>, &StopReason),
    drop_storage: unsafe fn(*mut SboStorage),
}

struct InlineVTable<A, M>(PhantomData<fn(A, M)>);

impl<A, M> InlineVTable<A, M>
where
    A: Message<M>,
    M: Send + 'static,
{
    const VTABLE: DynVTable<A> = DynVTable {
        dispatch: Self::dispatch,
        async_dispatch: None,
        local_async_dispatch: None,
        undelivered: Self::undelivered,
        drop_storage: Self::drop_storage,
    };

    unsafe fn dispatch(
        storage: *mut SboStorage,
        reply: Option<RawReplyHandle>,
        actor: &mut A,
        base: &mut ActorCtx<'_, A>,
    ) -> Result<(), A::Fault> {
        // SAFETY: `storage` is 8-byte aligned, holds an initialized inline `M`
        // (`size <= 24`, `align <= 8`), and `DynEnvelope` was wrapped in `ManuallyDrop`.
        let msg = unsafe { storage.cast::<M>().read() };
        run_message::<A, M>(msg, reply, actor, base)
    }

    unsafe fn undelivered(
        storage: *mut SboStorage,
        state: Option<&mut A>,
        reason: &StopReason,
    ) {
        // SAFETY: `storage` holds an initialized inline `M` and ownership is transferred here.
        let msg = unsafe { storage.cast::<M>().read() };
        <A as Message<M>>::on_undelivered(state, msg, reason);
    }

    unsafe fn drop_storage(storage: *mut SboStorage) {
        // SAFETY: Called only from `DynEnvelope::drop` when payload was not consumed.
        unsafe { ptr::drop_in_place(storage.cast::<M>()) };
    }
}

struct HeapVTable<A, M>(PhantomData<fn(A, M)>);

impl<A, M> HeapVTable<A, M>
where
    A: Message<M>,
    M: Send + 'static,
{
    const VTABLE: DynVTable<A> = DynVTable {
        dispatch: Self::dispatch,
        async_dispatch: None,
        local_async_dispatch: None,
        undelivered: Self::undelivered,
        drop_storage: Self::drop_storage,
    };

    unsafe fn dispatch(
        storage: *mut SboStorage,
        reply: Option<RawReplyHandle>,
        actor: &mut A,
        base: &mut ActorCtx<'_, A>,
    ) -> Result<(), A::Fault> {
        // SAFETY: `storage` is 8-byte aligned and holds a raw `Box<M>` pointer from
        // `Box::into_raw`; ownership is transferred here via `ManuallyDrop`.
        let boxed = unsafe { Box::from_raw(storage.cast::<*mut M>().read()) };
        run_message::<A, M>(*boxed, reply, actor, base)
    }

    unsafe fn undelivered(
        storage: *mut SboStorage,
        state: Option<&mut A>,
        reason: &StopReason,
    ) {
        // SAFETY: `storage` holds a raw `Box<M>` pointer; ownership is transferred here.
        let boxed = unsafe { Box::from_raw(storage.cast::<*mut M>().read()) };
        <A as Message<M>>::on_undelivered(state, *boxed, reason);
    }

    unsafe fn drop_storage(storage: *mut SboStorage) {
        // SAFETY: Called only from `DynEnvelope::drop` when payload was not consumed.
        let _ = unsafe { Box::from_raw(storage.cast::<*mut M>().read()) };
    }
}

struct InlineAsyncVTable<A, M>(PhantomData<fn(A, M)>);

impl<A, M> InlineAsyncVTable<A, M>
where
    A: AsyncMessage<M>,
    M: Send + 'static,
{
    const VTABLE: DynVTable<A> = DynVTable {
        dispatch: Self::dispatch_sync_unreachable,
        async_dispatch: Some(Self::dispatch_async),
        local_async_dispatch: None,
        undelivered: Self::undelivered,
        drop_storage: Self::drop_storage,
    };

    unsafe fn dispatch_sync_unreachable(
        storage: *mut SboStorage,
        _reply: Option<RawReplyHandle>,
        _actor: &mut A,
        _base: &mut ActorCtx<'_, A>,
    ) -> Result<(), A::Fault> {
        // SAFETY: Drop payload before panicking so misuse cannot leak `M`.
        unsafe { ptr::drop_in_place(storage.cast::<M>()) };
        unreachable!("dispatch_sync called on async DynEnvelope")
    }

    unsafe fn dispatch_async(
        storage: *mut SboStorage,
        reply: Option<RawReplyHandle>,
        actor: A,
        pid: Pid,
        sender: Option<Addr>,
    ) -> AsyncStepFuture<A> {
        // SAFETY: `storage` holds an initialized inline `M` and ownership was
        // transferred via `ManuallyDrop`.
        let msg = unsafe { storage.cast::<M>().read() };
        run_async_message::<A, M>(msg, reply, actor, pid, sender)
    }

    unsafe fn undelivered(
        storage: *mut SboStorage,
        _state: Option<&mut A>,
        _reason: &StopReason,
    ) {
        // SAFETY: Drop unexecuted inline async payload cleanly.
        unsafe { ptr::drop_in_place(storage.cast::<M>()) };
    }

    unsafe fn drop_storage(storage: *mut SboStorage) {
        // SAFETY: Called only from `DynEnvelope::drop` when payload was not consumed.
        unsafe { ptr::drop_in_place(storage.cast::<M>()) };
    }
}

struct HeapAsyncVTable<A, M>(PhantomData<fn(A, M)>);

impl<A, M> HeapAsyncVTable<A, M>
where
    A: AsyncMessage<M>,
    M: Send + 'static,
{
    const VTABLE: DynVTable<A> = DynVTable {
        dispatch: Self::dispatch_sync_unreachable,
        async_dispatch: Some(Self::dispatch_async),
        local_async_dispatch: None,
        undelivered: Self::undelivered,
        drop_storage: Self::drop_storage,
    };

    unsafe fn dispatch_sync_unreachable(
        storage: *mut SboStorage,
        _reply: Option<RawReplyHandle>,
        _actor: &mut A,
        _base: &mut ActorCtx<'_, A>,
    ) -> Result<(), A::Fault> {
        // SAFETY: Free heap payload before panicking so misuse cannot leak `M`.
        let _ = unsafe { Box::from_raw(storage.cast::<*mut M>().read()) };
        unreachable!("dispatch_sync called on async DynEnvelope")
    }

    unsafe fn dispatch_async(
        storage: *mut SboStorage,
        reply: Option<RawReplyHandle>,
        actor: A,
        pid: Pid,
        sender: Option<Addr>,
    ) -> AsyncStepFuture<A> {
        // SAFETY: `storage` holds a raw `Box<M>` pointer; ownership transferred via `ManuallyDrop`.
        let boxed = unsafe { Box::from_raw(storage.cast::<*mut M>().read()) };
        run_async_message::<A, M>(*boxed, reply, actor, pid, sender)
    }

    unsafe fn undelivered(
        storage: *mut SboStorage,
        _state: Option<&mut A>,
        _reason: &StopReason,
    ) {
        // SAFETY: Free unexecuted heap async payload cleanly.
        let _ = unsafe { Box::from_raw(storage.cast::<*mut M>().read()) };
    }

    unsafe fn drop_storage(storage: *mut SboStorage) {
        // SAFETY: Called only from `DynEnvelope::drop` when payload was not consumed.
        let _ = unsafe { Box::from_raw(storage.cast::<*mut M>().read()) };
    }
}

struct InlineLocalAsyncVTable<A, M>(PhantomData<fn(A, M)>);

impl<A, M> InlineLocalAsyncVTable<A, M>
where
    A: LocalAsyncMessage<M>,
    M: Send + 'static,
{
    const VTABLE: DynVTable<A> = DynVTable {
        dispatch: Self::dispatch_sync_unreachable,
        async_dispatch: None,
        local_async_dispatch: Some(Self::dispatch_local_async),
        undelivered: Self::undelivered,
        drop_storage: Self::drop_storage,
    };

    unsafe fn dispatch_sync_unreachable(
        storage: *mut SboStorage,
        _reply: Option<RawReplyHandle>,
        _actor: &mut A,
        _base: &mut ActorCtx<'_, A>,
    ) -> Result<(), A::Fault> {
        // SAFETY: Drop payload before panicking so misuse cannot leak `M`.
        unsafe { ptr::drop_in_place(storage.cast::<M>()) };
        unreachable!("dispatch_sync called on local-async DynEnvelope")
    }

    unsafe fn dispatch_local_async(
        storage: *mut SboStorage,
        reply: Option<RawReplyHandle>,
        actor: A,
        pid: Pid,
        sender: Option<Addr>,
    ) -> LocalAsyncStepFuture<A> {
        // SAFETY: `storage` holds an initialized inline `M`; ownership transferred via `ManuallyDrop`.
        let msg = unsafe { storage.cast::<M>().read() };
        run_local_async_message::<A, M>(msg, reply, actor, pid, sender)
    }

    unsafe fn undelivered(
        storage: *mut SboStorage,
        _state: Option<&mut A>,
        _reason: &StopReason,
    ) {
        // SAFETY: Drop unexecuted inline local-async payload cleanly.
        unsafe { ptr::drop_in_place(storage.cast::<M>()) };
    }

    unsafe fn drop_storage(storage: *mut SboStorage) {
        // SAFETY: Called only from `DynEnvelope::drop` when payload was not consumed.
        unsafe { ptr::drop_in_place(storage.cast::<M>()) };
    }
}

struct HeapLocalAsyncVTable<A, M>(PhantomData<fn(A, M)>);

impl<A, M> HeapLocalAsyncVTable<A, M>
where
    A: LocalAsyncMessage<M>,
    M: Send + 'static,
{
    const VTABLE: DynVTable<A> = DynVTable {
        dispatch: Self::dispatch_sync_unreachable,
        async_dispatch: None,
        local_async_dispatch: Some(Self::dispatch_local_async),
        undelivered: Self::undelivered,
        drop_storage: Self::drop_storage,
    };

    unsafe fn dispatch_sync_unreachable(
        storage: *mut SboStorage,
        _reply: Option<RawReplyHandle>,
        _actor: &mut A,
        _base: &mut ActorCtx<'_, A>,
    ) -> Result<(), A::Fault> {
        // SAFETY: Free heap payload before panicking so misuse cannot leak `M`.
        let _ = unsafe { Box::from_raw(storage.cast::<*mut M>().read()) };
        unreachable!("dispatch_sync called on local-async DynEnvelope")
    }

    unsafe fn dispatch_local_async(
        storage: *mut SboStorage,
        reply: Option<RawReplyHandle>,
        actor: A,
        pid: Pid,
        sender: Option<Addr>,
    ) -> LocalAsyncStepFuture<A> {
        // SAFETY: `storage` holds a raw `Box<M>` pointer; ownership transferred via `ManuallyDrop`.
        let boxed = unsafe { Box::from_raw(storage.cast::<*mut M>().read()) };
        run_local_async_message::<A, M>(*boxed, reply, actor, pid, sender)
    }

    unsafe fn undelivered(
        storage: *mut SboStorage,
        _state: Option<&mut A>,
        _reason: &StopReason,
    ) {
        // SAFETY: Free unexecuted heap local-async payload cleanly.
        let _ = unsafe { Box::from_raw(storage.cast::<*mut M>().read()) };
    }

    unsafe fn drop_storage(storage: *mut SboStorage) {
        // SAFETY: Called only from `DynEnvelope::drop` when payload was not consumed.
        let _ = unsafe { Box::from_raw(storage.cast::<*mut M>().read()) };
    }
}

/// Fixed-size 32-byte type-erased mailbox envelope with 24-byte inline SBO.
///
/// Because [`RawReplyHandle`] is hoisted outside the envelope into parallel
/// metadata, all 24 inline bytes belong exclusively to the message payload `M`
/// (so `String`, `Vec<T>`, and common small structs incur zero heap allocation
/// even on dynamic `call` paths). Messages larger than 24 bytes or with alignment
/// greater than 8 (such as `u128`) transparently fall back to heap `Box`.
#[repr(C)]
pub struct DynEnvelope<A: Actor> {
    storage: SboStorage,
    vtable: &'static DynVTable<A>,
    // Conservatively mark `!Sync` because `M` is only guaranteed `Send`, not `Sync`.
    // Zero-sized; preserves exact 32-byte layout and `Send` auto-trait.
    _not_sync: PhantomData<Cell<()>>,
}

impl<A: Actor> Drop for DynEnvelope<A> {
    #[inline]
    fn drop(&mut self) {
        // SAFETY: `self.vtable.drop_storage` matches the representation written
        // into `self.storage` during `DynEnvelope::new`, and `dispatch_sync` /
        // `notify_undelivered` suppress this `Drop` via `ManuallyDrop`.
        unsafe { (self.vtable.drop_storage)(self.storage.as_mut_ptr()) };
    }
}

impl<A: Actor> DynEnvelope<A> {
    /// Packs `msg` into a 32-byte [`DynEnvelope`], storing it inline if
    /// [`fits_inline::<M>()`] is true and boxing it otherwise.
    #[inline]
    pub fn new<M>(msg: M) -> Self
    where
        A: Message<M>,
        M: Send + 'static,
    {
        let mut storage = SboStorage::uninit();
        if const { fits_inline::<M>() } {
            // SAFETY: `storage` is 24 bytes with alignment 8; `fits_inline::<M>()`
            // guarantees `size_of::<M>() <= 24` and `align_of::<M>() <= 8`.
            unsafe {
                storage.as_mut_ptr().cast::<M>().write(msg);
            }
            Self {
                storage,
                vtable: &InlineVTable::<A, M>::VTABLE,
                _not_sync: PhantomData,
            }
        } else {
            let raw = Box::into_raw(Box::new(msg));
            // SAFETY: `storage` is 24 bytes with alignment 8, which always holds `*mut M`.
            unsafe {
                storage.as_mut_ptr().cast::<*mut M>().write(raw);
            }
            Self {
                storage,
                vtable: &HeapVTable::<A, M>::VTABLE,
                _not_sync: PhantomData,
            }
        }
    }
    /// Packs an asynchronous `msg` into a 32-byte [`DynEnvelope`] for [`AsyncMessage`].
    #[inline]
    pub fn new_async<M>(msg: M) -> Self
    where
        A: AsyncMessage<M>,
        M: Send + 'static,
    {
        let mut storage = SboStorage::uninit();
        if const { fits_inline::<M>() } {
            // SAFETY: `storage` is 24 bytes with alignment 8; `fits_inline::<M>()` holds.
            unsafe {
                storage.as_mut_ptr().cast::<M>().write(msg);
            }
            Self {
                storage,
                vtable: &InlineAsyncVTable::<A, M>::VTABLE,
                _not_sync: PhantomData,
            }
        } else {
            let raw = Box::into_raw(Box::new(msg));
            // SAFETY: `storage` is 24 bytes with alignment 8, which always holds `*mut M`.
            unsafe {
                storage.as_mut_ptr().cast::<*mut M>().write(raw);
            }
            Self {
                storage,
                vtable: &HeapAsyncVTable::<A, M>::VTABLE,
                _not_sync: PhantomData,
            }
        }
    }
    /// Packs a pinned `!Send` asynchronous `msg` into a 32-byte [`DynEnvelope`] for [`LocalAsyncMessage`].
    #[inline]
    pub fn new_local_async<M>(msg: M) -> Self
    where
        A: LocalAsyncMessage<M>,
        M: Send + 'static,
    {
        let mut storage = SboStorage::uninit();
        if const { fits_inline::<M>() } {
            // SAFETY: `storage` is 24 bytes with alignment 8; `fits_inline::<M>()` holds.
            unsafe {
                storage.as_mut_ptr().cast::<M>().write(msg);
            }
            Self {
                storage,
                vtable: &InlineLocalAsyncVTable::<A, M>::VTABLE,
                _not_sync: PhantomData,
            }
        } else {
            let raw = Box::into_raw(Box::new(msg));
            // SAFETY: `storage` is 24 bytes with alignment 8, which always holds `*mut M`.
            unsafe {
                storage.as_mut_ptr().cast::<*mut M>().write(raw);
            }
            Self {
                storage,
                vtable: &HeapLocalAsyncVTable::<A, M>::VTABLE,
                _not_sync: PhantomData,
            }
        }
    }
}

impl<A: Actor> Envelope<A> for DynEnvelope<A> {
    #[inline]
    fn is_async(&self) -> bool {
        self.vtable.async_dispatch.is_some()
    }

    #[inline]
    fn is_local_async(&self) -> bool {
        self.vtable.local_async_dispatch.is_some()
    }

    #[inline]
    fn dispatch_sync(
        self,
        reply: Option<RawReplyHandle>,
        actor: &mut A,
        base: &mut ActorCtx<'_, A>,
    ) -> Result<(), A::Fault> {
        let mut this = ManuallyDrop::new(self);
        // SAFETY: `this` is wrapped in `ManuallyDrop`, so `DynEnvelope::drop` will
        // not run; `dispatch` moves ownership of `M` out of `this.storage`.
        unsafe { (this.vtable.dispatch)(this.storage.as_mut_ptr(), reply, actor, base) }
    }

    #[inline]
    fn dispatch_async(
        self,
        reply: Option<RawReplyHandle>,
        actor: A,
        pid: Pid,
        sender: Option<Addr>,
    ) -> AsyncStepFuture<A> {
        let async_fn = self
            .vtable
            .async_dispatch
            .expect("dispatch_async called on non-async DynEnvelope");
        let mut this = ManuallyDrop::new(self);
        // SAFETY: `this` is wrapped in `ManuallyDrop`; `async_fn` moves `M` out
        // of `this.storage` before returning the async future.
        unsafe { async_fn(this.storage.as_mut_ptr(), reply, actor, pid, sender) }
    }

    #[inline]
    fn dispatch_local_async(
        self,
        reply: Option<RawReplyHandle>,
        actor: A,
        pid: Pid,
        sender: Option<Addr>,
    ) -> LocalAsyncStepFuture<A> {
        let local_fn = self
            .vtable
            .local_async_dispatch
            .expect("dispatch_local_async called on non-local-async DynEnvelope");
        let mut this = ManuallyDrop::new(self);
        // SAFETY: `this` is wrapped in `ManuallyDrop`; `local_fn` moves `M` out
        // of `this.storage` before returning the local async future.
        unsafe { local_fn(this.storage.as_mut_ptr(), reply, actor, pid, sender) }
    }

    #[inline]
    fn notify_undelivered(self, state: Option<&mut A>, reason: &StopReason) {
        let mut this = ManuallyDrop::new(self);
        // SAFETY: `this` is wrapped in `ManuallyDrop`; `undelivered` moves ownership
        // of `M` out of `this.storage` and invokes `Message::on_undelivered`.
        unsafe { (this.vtable.undelivered)(this.storage.as_mut_ptr(), state, reason) };
    }
}

impl<A, M> PackEnvelope<M> for A
where
    A: Actor<Envelope = DynEnvelope<A>> + Message<M>,
    M: Send + 'static,
{
    #[inline]
    fn pack(msg: M) -> DynEnvelope<A> {
        DynEnvelope::new(msg)
    }
}

impl<A, M> PackAsyncEnvelope<M> for A
where
    A: Actor<Envelope = DynEnvelope<A>> + AsyncMessage<M>,
    M: Send + 'static,
{
    #[inline]
    fn pack_async(msg: M) -> DynEnvelope<A> {
        DynEnvelope::new_async(msg)
    }
}

impl<A, M> PackLocalAsyncEnvelope<M> for A
where
    A: Actor<Envelope = DynEnvelope<A>> + LocalAsyncMessage<M>,
    M: Send + 'static,
{
    #[inline]
    fn pack_local_async(msg: M) -> DynEnvelope<A> {
        DynEnvelope::new_local_async(msg)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::rc::Rc;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context as TaskContext, Poll, Waker};

    use super::*;
    use crate::addr::{NodeName, Pid};
    use crate::call::{CallSlotPool, ReplyTicket, SlotOutcome};
    use crate::error::{CallFailure, Infallible};
    use crate::traits::{ActorCtxState, Context, ReplyOutcome};

    /// `!Send` actor holding `Rc<RefCell<...>>` to verify `DynEnvelope<A>` is still `Send`.
    struct TestActor {
        log: Rc<RefCell<Vec<String>>>,
        deferred: Option<ReplyTicket<u64, Infallible>>,
        undelivered_count: usize,
    }

    impl TestActor {
        fn new() -> Self {
            Self {
                log: Rc::new(RefCell::new(Vec::new())),
                deferred: None,
                undelivered_count: 0,
            }
        }
    }

    impl Actor for TestActor {
        type Envelope = DynEnvelope<Self>;
        type Fault = &'static str;
    }

    // ZST message (inline)
    struct Ping;
    impl Message<Ping> for TestActor {
        type Ok = &'static str;
        type Reject = Infallible;

        fn handle(
            &mut self,
            _msg: Ping,
            _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
        ) -> ReplyOutcome<Self::Ok, Self::Reject> {
            self.log.borrow_mut().push("ping".into());
            ReplyOutcome::ok("pong")
        }
    }

    // Over-aligned ZST (size == 0, align == 16 > SBO_ALIGN -> takes heap Box path)
    #[repr(align(16))]
    struct OverAlignedZst;
    impl Message<OverAlignedZst> for TestActor {
        type Ok = u32;
        type Reject = Infallible;

        fn handle(
            &mut self,
            _msg: OverAlignedZst,
            _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
        ) -> ReplyOutcome<Self::Ok, Self::Reject> {
            ReplyOutcome::ok(16)
        }
    }

    // Deferred-reply message testing `ctx.defer()`
    struct DeferCmd {
        store_ticket: bool,
    }
    impl Message<DeferCmd> for TestActor {
        type Ok = u64;
        type Reject = Infallible;

        fn handle(
            &mut self,
            msg: DeferCmd,
            ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
        ) -> ReplyOutcome<Self::Ok, Self::Reject> {
            let (outcome, ticket) = ctx.defer();
            if msg.store_ticket {
                self.deferred = ticket;
            }
            // If `store_ticket == false`, `ticket` drops here -> settles NoReply.
            outcome
        }
    }

    // 24-byte inline message (`String` on 64-bit)
    impl Message<String> for TestActor {
        type Ok = usize;
        type Reject = &'static str;

        fn handle(
            &mut self,
            msg: String,
            ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
        ) -> ReplyOutcome<Self::Ok, Self::Reject> {
            if msg == "fault" {
                return ctx.fail("fatal_fault");
            }
            assert!(msg != "panic", "boom in handler");
            if msg == "reject" {
                return ReplyOutcome::reject("bad_input");
            }
            if msg == "forgot_reply" {
                return ReplyOutcome::Delegated;
            }
            let len = msg.len();
            self.log.borrow_mut().push(msg);
            ReplyOutcome::ok(len)
        }

        fn on_undelivered(state: Option<&mut Self>, msg: String, _reason: &StopReason) {
            assert!(msg != "panic_undelivered", "boom in on_undelivered");
            if let Some(actor) = state {
                actor.undelivered_count += 1;
                actor.log.borrow_mut().push(format!("undelivered:{msg}"));
            }
        }
    }

    // Align > 8 message (`u128`, heap fallback)
    impl Message<u128> for TestActor {
        type Ok = u128;
        type Reject = Infallible;

        fn handle(
            &mut self,
            msg: u128,
            _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
        ) -> ReplyOutcome<Self::Ok, Self::Reject> {
            ReplyOutcome::ok(msg.wrapping_add(1))
        }
    }

    // Over-aligned custom message (align 32 > 8 -> heap fallback)
    #[repr(align(32))]
    struct OverAligned {
        val: u64,
        drops: Arc<AtomicUsize>,
    }

    impl Drop for OverAligned {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::Relaxed);
        }
    }

    impl Message<OverAligned> for TestActor {
        type Ok = u64;
        type Reject = Infallible;

        fn handle(
            &mut self,
            msg: OverAligned,
            _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
        ) -> ReplyOutcome<Self::Ok, Self::Reject> {
            ReplyOutcome::ok(msg.val)
        }
    }

    // Exact 25B heap payload (size == SBO_SIZE + 1) with Drop tracking & optional panic
    #[repr(C)]
    struct Exact25Bytes {
        drops: Arc<AtomicUsize>, // 8B
        pad: [u8; 17],           // +17B = 25B (aligned to 8 -> 32B)
    }

    impl Drop for Exact25Bytes {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::Relaxed);
        }
    }

    impl Message<Exact25Bytes> for TestActor {
        type Ok = u8;
        type Reject = Infallible;

        fn handle(
            &mut self,
            msg: Exact25Bytes,
            _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
        ) -> ReplyOutcome<Self::Ok, Self::Reject> {
            assert!(msg.pad[0] != 0xff, "boom in heap handler");
            ReplyOutcome::ok(msg.pad[0])
        }

        fn on_undelivered(state: Option<&mut Self>, msg: Exact25Bytes, _reason: &StopReason) {
            assert!(msg.pad[0] != 0xfe, "boom in heap undelivered");
            if let Some(actor) = state {
                actor.undelivered_count += 1;
            }
        }
    }

    // Inline payload with Drop tracking (16 bytes, align 8)
    struct InlineTracked {
        id: u64,
        drops: Arc<AtomicUsize>,
    }

    impl Drop for InlineTracked {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::Relaxed);
        }
    }

    impl Message<InlineTracked> for TestActor {
        type Ok = u64;
        type Reject = Infallible;

        fn handle(
            &mut self,
            msg: InlineTracked,
            _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
        ) -> ReplyOutcome<Self::Ok, Self::Reject> {
            ReplyOutcome::ok(msg.id)
        }
    }

    // Inline & heap payloads whose Drop panics
    struct PanicDropInline(Arc<AtomicUsize>);
    impl Drop for PanicDropInline {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
            panic!("inline drop panic");
        }
    }
    impl Message<PanicDropInline> for TestActor {
        type Ok = ();
        type Reject = Infallible;
        fn handle(
            &mut self,
            _msg: PanicDropInline,
            _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
        ) -> ReplyOutcome<Self::Ok, Self::Reject> {
            ReplyOutcome::ok(())
        }
    }

    struct PanicDropHeap {
        _pad: [u64; 4],
        drops: Arc<AtomicUsize>,
    }
    impl Drop for PanicDropHeap {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::Relaxed);
            panic!("heap drop panic");
        }
    }
    impl Message<PanicDropHeap> for TestActor {
        type Ok = ();
        type Reject = Infallible;
        fn handle(
            &mut self,
            _msg: PanicDropHeap,
            _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
        ) -> ReplyOutcome<Self::Ok, Self::Reject> {
            ReplyOutcome::ok(())
        }
    }

    fn test_pid() -> Pid {
        Pid::new(NodeName::try_new("test").unwrap(), [0; 16], 1, None)
    }

    fn poll_ready<F: std::future::Future + Unpin>(mut fut: F) -> F::Output {
        let waker = Waker::noop();
        let mut cx = TaskContext::from_waker(waker);
        match std::pin::Pin::new(&mut fut).poll(&mut cx) {
            Poll::Ready(out) => out,
            Poll::Pending => panic!("expected future to be immediately ready"),
        }
    }

    #[test]
    fn layout_and_inline_classification() {
        fn assert_send<T: Send>() {}

        assert_eq!(align_of::<DynEnvelope<TestActor>>(), SBO_ALIGN);
        #[cfg(target_pointer_width = "64")]
        assert_eq!(size_of::<DynEnvelope<TestActor>>(), 32);

        // `DynEnvelope<TestActor>` must be `Send` even though `TestActor` is `!Send`.
        assert_send::<DynEnvelope<TestActor>>();

        assert!(fits_inline::<Ping>());
        assert!(fits_inline::<u64>());
        assert!(fits_inline::<[u8; 24]>());
        assert!(fits_inline::<InlineTracked>());
        assert!(fits_inline::<PanicDropInline>());
        #[cfg(target_pointer_width = "64")]
        {
            assert!(fits_inline::<String>());
            assert!(fits_inline::<Vec<u8>>());
        }

        assert!(!fits_inline::<[u8; 25]>());
        assert!(!fits_inline::<Exact25Bytes>());
        assert!(!fits_inline::<OverAligned>());
        assert!(!fits_inline::<OverAlignedZst>());
        assert!(!fits_inline::<PanicDropHeap>());
        if align_of::<u128>() > SBO_ALIGN {
            assert!(!fits_inline::<u128>());
        }
    }

    #[test]
    fn dispatch_inline_zst_string_defer_and_heap_payloads() {
        let pool = CallSlotPool::new(16);
        let mut actor = TestActor::new();
        let mut state = ActorCtxState::<TestActor>::new(test_pid(), None);

        // ZST inline
        let (fut, raw) = pool.alloc::<&'static str, Infallible>();
        TestActor::pack(Ping)
            .dispatch_sync(Some(raw), &mut actor, &mut state.as_ctx())
            .unwrap();
        assert_eq!(poll_ready(fut), SlotOutcome::Replied(Ok("pong")));

        // Over-aligned ZST (heap Box path)
        let (fut, raw) = pool.alloc::<u32, Infallible>();
        TestActor::pack(OverAlignedZst)
            .dispatch_sync(Some(raw), &mut actor, &mut state.as_ctx())
            .unwrap();
        assert_eq!(poll_ready(fut), SlotOutcome::Replied(Ok(16)));

        // Deferred reply via `ctx.defer()` -> later completed
        let (fut, raw) = pool.alloc::<u64, Infallible>();
        TestActor::pack(DeferCmd { store_ticket: true })
            .dispatch_sync(Some(raw), &mut actor, &mut state.as_ctx())
            .unwrap();
        actor.deferred.take().unwrap().reply(2026);
        assert_eq!(poll_ready(fut), SlotOutcome::Replied(Ok(2026)));

        // Deferred ticket dropped without replying -> settles NoReply
        let (fut, raw) = pool.alloc::<u64, Infallible>();
        TestActor::pack(DeferCmd {
            store_ticket: false,
        })
        .dispatch_sync(Some(raw), &mut actor, &mut state.as_ctx())
        .unwrap();
        assert_eq!(poll_ready(fut), SlotOutcome::Failed(CallFailure::NoReply));

        // 24B String inline
        let (fut, raw) = pool.alloc::<usize, &'static str>();
        TestActor::pack(String::from("hello taozi"))
            .dispatch_sync(Some(raw), &mut actor, &mut state.as_ctx())
            .unwrap();
        assert_eq!(poll_ready(fut), SlotOutcome::Replied(Ok(11)));

        // Business rejection
        let (fut, raw) = pool.alloc::<usize, &'static str>();
        TestActor::pack(String::from("reject"))
            .dispatch_sync(Some(raw), &mut actor, &mut state.as_ctx())
            .unwrap();
        assert_eq!(poll_ready(fut), SlotOutcome::Replied(Err("bad_input")));

        // u128 (align 16 -> heap)
        let (fut, raw) = pool.alloc::<u128, Infallible>();
        TestActor::pack(u128::MAX - 1)
            .dispatch_sync(Some(raw), &mut actor, &mut state.as_ctx())
            .unwrap();
        assert_eq!(poll_ready(fut), SlotOutcome::Replied(Ok(u128::MAX)));

        // Over-aligned custom struct (align 32 -> heap)
        let drops = Arc::new(AtomicUsize::new(0));
        let (fut, raw) = pool.alloc::<u64, Infallible>();
        TestActor::pack(OverAligned {
            val: 99,
            drops: Arc::clone(&drops),
        })
        .dispatch_sync(Some(raw), &mut actor, &mut state.as_ctx())
        .unwrap();
        assert_eq!(poll_ready(fut), SlotOutcome::Replied(Ok(99)));
        assert_eq!(drops.load(Ordering::Relaxed), 1);

        // Exact >24B payload (heap)
        let large_drops = Arc::new(AtomicUsize::new(0));
        let (fut, raw) = pool.alloc::<u8, Infallible>();
        TestActor::pack(Exact25Bytes {
            drops: Arc::clone(&large_drops),
            pad: [7; 17],
        })
        .dispatch_sync(Some(raw), &mut actor, &mut state.as_ctx())
        .unwrap();
        assert_eq!(poll_ready(fut), SlotOutcome::Replied(Ok(7)));
        assert_eq!(large_drops.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn fault_panic_and_forgot_reply_settlement() {
        let pool = CallSlotPool::new(16);
        let mut actor = TestActor::new();
        let mut state = ActorCtxState::<TestActor>::new(test_pid(), None);

        // Fault settles call as ProcessCrashed and returns Err(fault).
        let (fut, raw) = pool.alloc::<usize, &'static str>();
        let res = TestActor::pack(String::from("fault")).dispatch_sync(
            Some(raw),
            &mut actor,
            &mut state.as_ctx(),
        );
        assert_eq!(res, Err("fatal_fault"));
        assert_eq!(
            poll_ready(fut),
            SlotOutcome::Failed(CallFailure::ProcessCrashed)
        );

        // Panic on inline payload settles call as ProcessCrashed without double-drop.
        let (fut, raw) = pool.alloc::<usize, &'static str>();
        let env = TestActor::pack(String::from("panic"));
        let panic_res = catch_unwind(AssertUnwindSafe(|| {
            let _ = env.dispatch_sync(Some(raw), &mut actor, &mut state.as_ctx());
        }));
        assert!(panic_res.is_err());
        assert_eq!(
            poll_ready(fut),
            SlotOutcome::Failed(CallFailure::ProcessCrashed)
        );

        // Panic on heap payload settles call as ProcessCrashed and drops Box once.
        let heap_drops = Arc::new(AtomicUsize::new(0));
        let (fut, raw) = pool.alloc::<u8, Infallible>();
        let env = TestActor::pack(Exact25Bytes {
            drops: Arc::clone(&heap_drops),
            pad: [0xff; 17],
        });
        let panic_res = catch_unwind(AssertUnwindSafe(|| {
            let _ = env.dispatch_sync(Some(raw), &mut actor, &mut state.as_ctx());
        }));
        assert!(panic_res.is_err());
        assert_eq!(heap_drops.load(Ordering::Relaxed), 1);
        assert_eq!(
            poll_ready(fut),
            SlotOutcome::Failed(CallFailure::ProcessCrashed)
        );

        // Returning Delegated without taking ticket settles call as NoReply.
        let (fut, raw) = pool.alloc::<usize, &'static str>();
        TestActor::pack(String::from("forgot_reply"))
            .dispatch_sync(Some(raw), &mut actor, &mut state.as_ctx())
            .unwrap();
        assert_eq!(poll_ready(fut), SlotOutcome::Failed(CallFailure::NoReply));
    }

    #[test]
    fn unconsumed_drop_undelivered_and_drop_panics_zero_leaks() {
        let inline_drops = Arc::new(AtomicUsize::new(0));
        let over_drops = Arc::new(AtomicUsize::new(0));
        let large_drops = Arc::new(AtomicUsize::new(0));

        // Drop without dispatching (inline + over-aligned + over-aligned ZST + heap).
        {
            let _e1: DynEnvelope<TestActor> = DynEnvelope::new(InlineTracked {
                id: 1,
                drops: Arc::clone(&inline_drops),
            });
            let _e2: DynEnvelope<TestActor> = DynEnvelope::new(OverAligned {
                val: 2,
                drops: Arc::clone(&over_drops),
            });
            let _e3: DynEnvelope<TestActor> = DynEnvelope::new(Exact25Bytes {
                drops: Arc::clone(&large_drops),
                pad: [3; 17],
            });
            let _e4: DynEnvelope<TestActor> = DynEnvelope::new(String::from("dropped-inline"));
            let _e5: DynEnvelope<TestActor> = DynEnvelope::new(OverAlignedZst);
        }
        assert_eq!(inline_drops.load(Ordering::Relaxed), 1);
        assert_eq!(over_drops.load(Ordering::Relaxed), 1);
        assert_eq!(large_drops.load(Ordering::Relaxed), 1);

        // Dead-letter delivery with Some(&mut actor) and None (poisoned actor).
        let mut actor = TestActor::new();
        DynEnvelope::new(String::from("late"))
            .notify_undelivered(Some(&mut actor), &StopReason::Normal);
        assert_eq!(actor.undelivered_count, 1);

        DynEnvelope::<TestActor>::new(Exact25Bytes {
            drops: Arc::clone(&large_drops),
            pad: [9; 17],
        })
        .notify_undelivered(None, &StopReason::Panicked("boom".into()));
        assert_eq!(large_drops.load(Ordering::Relaxed), 2);

        // Panics inside `on_undelivered` (inline & heap) do not leak or double-drop.
        let p_in = catch_unwind(AssertUnwindSafe(|| {
            DynEnvelope::<TestActor>::new(String::from("panic_undelivered"))
                .notify_undelivered(Some(&mut actor), &StopReason::Shutdown);
        }));
        assert!(p_in.is_err());

        let p_heap = catch_unwind(AssertUnwindSafe(|| {
            DynEnvelope::<TestActor>::new(Exact25Bytes {
                drops: Arc::clone(&large_drops),
                pad: [0xfe; 17],
            })
            .notify_undelivered(Some(&mut actor), &StopReason::Shutdown);
        }));
        assert!(p_heap.is_err());
        assert_eq!(large_drops.load(Ordering::Relaxed), 3);

        // Panics inside `M::drop` when dropping unconsumed envelopes (inline & heap) do not leak.
        let p_drop_in_cnt = Arc::new(AtomicUsize::new(0));
        let p_drop_in = catch_unwind(AssertUnwindSafe(|| {
            let env: DynEnvelope<TestActor> =
                DynEnvelope::new(PanicDropInline(Arc::clone(&p_drop_in_cnt)));
            drop(env);
        }));
        assert!(p_drop_in.is_err());
        assert_eq!(p_drop_in_cnt.load(Ordering::Relaxed), 1);

        let p_drop_heap_cnt = Arc::new(AtomicUsize::new(0));
        let p_drop_heap = catch_unwind(AssertUnwindSafe(|| {
            let env: DynEnvelope<TestActor> = DynEnvelope::new(PanicDropHeap {
                _pad: [0; 4],
                drops: Arc::clone(&p_drop_heap_cnt),
            });
            drop(env);
        }));
        assert!(p_drop_heap.is_err());
        assert_eq!(p_drop_heap_cnt.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn async_dyn_envelope_sbo_heap_dispatch_and_drop_zero_leaks() {
        struct SendActor(u64);
        impl Actor for SendActor {
            type Envelope = DynEnvelope<Self>;
            type Fault = &'static str;
        }
        struct AsyncInline(u64, Arc<AtomicUsize>);
        impl Drop for AsyncInline {
            fn drop(&mut self) {
                self.1.fetch_add(1, Ordering::Relaxed);
            }
        }
        impl AsyncMessage<AsyncInline> for SendActor {
            type Ok = u64;
            type Reject = Infallible;
            fn handle_async<'a>(
                &'a mut self,
                msg: AsyncInline,
                _ctx: &'a mut crate::traits::AsyncContext<Self, Self::Ok, Self::Reject>,
            ) -> std::pin::Pin<
                Box<
                    dyn std::future::Future<Output = ReplyOutcome<Self::Ok, Self::Reject>>
                        + Send
                        + 'a,
                >,
            > {
                Box::pin(async move {
                    self.0 += msg.0;
                    ReplyOutcome::ok(self.0)
                })
            }
        }
        struct AsyncHeap {
            pad: [u64; 4],
            drops: Arc<AtomicUsize>,
        }
        impl Drop for AsyncHeap {
            fn drop(&mut self) {
                self.drops.fetch_add(1, Ordering::Relaxed);
            }
        }
        impl AsyncMessage<AsyncHeap> for SendActor {
            type Ok = u64;
            type Reject = Infallible;
            fn handle_async<'a>(
                &'a mut self,
                msg: AsyncHeap,
                _ctx: &'a mut crate::traits::AsyncContext<Self, Self::Ok, Self::Reject>,
            ) -> std::pin::Pin<
                Box<
                    dyn std::future::Future<Output = ReplyOutcome<Self::Ok, Self::Reject>>
                        + Send
                        + 'a,
                >,
            > {
                Box::pin(async move {
                    self.0 += msg.pad[0];
                    ReplyOutcome::ok(self.0)
                })
            }
        }

        let d_in = Arc::new(AtomicUsize::new(0));
        let d_heap = Arc::new(AtomicUsize::new(0));
        let pool = CallSlotPool::new(4);

        // Unconsumed drop + undelivered (inline & heap async envelopes).
        {
            let e1: DynEnvelope<SendActor> = DynEnvelope::new_async(AsyncInline(1, Arc::clone(&d_in)));
            assert!(e1.is_async());
            let e2: DynEnvelope<SendActor> = DynEnvelope::new_async(AsyncHeap {
                pad: [2; 4],
                drops: Arc::clone(&d_heap),
            });
            assert!(e2.is_async());
        }
        assert_eq!(d_in.load(Ordering::Relaxed), 1);
        assert_eq!(d_heap.load(Ordering::Relaxed), 1);

        DynEnvelope::<SendActor>::new_async(AsyncInline(3, Arc::clone(&d_in)))
            .notify_undelivered(None, &StopReason::Normal);
        DynEnvelope::<SendActor>::new_async(AsyncHeap {
            pad: [4; 4],
            drops: Arc::clone(&d_heap),
        })
        .notify_undelivered(None, &StopReason::Normal);
        assert_eq!(d_in.load(Ordering::Relaxed), 2);
        assert_eq!(d_heap.load(Ordering::Relaxed), 2);

        // Dispatch inline & heap async envelopes synchronously with noop waker (Miri-safe!).
        let (fut1, raw1) = pool.alloc::<u64, Infallible>();
        let env1 = SendActor::pack_async(AsyncInline(10, Arc::clone(&d_in)));
        let step1 = poll_ready(env1.dispatch_async(Some(raw1), SendActor(5), test_pid(), None));
        assert!(step1.result.is_ok());
        assert_eq!(step1.actor.0, 15);
        assert_eq!(poll_ready(fut1), SlotOutcome::Replied(Ok(15)));
        assert_eq!(d_in.load(Ordering::Relaxed), 3);

        let (fut2, raw2) = pool.alloc::<u64, Infallible>();
        let env2 = SendActor::pack_async(AsyncHeap {
            pad: [20; 4],
            drops: Arc::clone(&d_heap),
        });
        let step2 = poll_ready(env2.dispatch_async(Some(raw2), step1.actor, test_pid(), None));
        assert!(step2.result.is_ok());
        assert_eq!(step2.actor.0, 35);
        assert_eq!(poll_ready(fut2), SlotOutcome::Replied(Ok(35)));
        assert_eq!(d_heap.load(Ordering::Relaxed), 3);
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn local_async_dyn_envelope_sbo_heap_dispatch_and_drop_zero_leaks() {
        fn assert_send<T: Send>() {}

        struct LocalInline(String, Arc<AtomicUsize>);
        impl Drop for LocalInline {
            fn drop(&mut self) {
                self.1.fetch_add(1, Ordering::Relaxed);
            }
        }
        // `LocalInline` is 32 bytes (String 24B + Arc 8B -> heap), so also test a small 16B inline type!
        struct LocalSmall(u64, Arc<AtomicUsize>);
        impl Drop for LocalSmall {
            fn drop(&mut self) {
                self.1.fetch_add(1, Ordering::Relaxed);
            }
        }
        impl LocalAsyncMessage<LocalSmall> for TestActor {
            type Ok = usize;
            type Reject = Infallible;
            fn handle_local_async<'a>(
                &'a mut self,
                msg: LocalSmall,
                _ctx: &'a mut crate::traits::AsyncContext<Self, Self::Ok, Self::Reject>,
            ) -> crate::traits::LocalAsyncHandlerFuture<'a, Self::Ok, Self::Reject> {
                // Capture `!Send` `Rc` across async block!
                let log = Rc::clone(&self.log);
                Box::pin(async move {
                    log.borrow_mut().push(format!("local_small:{}", msg.0));
                    ReplyOutcome::ok(log.borrow().len())
                })
            }
        }
        impl LocalAsyncMessage<LocalInline> for TestActor {
            type Ok = usize;
            type Reject = Infallible;
            fn handle_local_async<'a>(
                &'a mut self,
                msg: LocalInline,
                _ctx: &'a mut crate::traits::AsyncContext<Self, Self::Ok, Self::Reject>,
            ) -> crate::traits::LocalAsyncHandlerFuture<'a, Self::Ok, Self::Reject> {
                let log = Rc::clone(&self.log);
                Box::pin(async move {
                    assert!(msg.0 != "panic_local", "boom in local async");
                    log.borrow_mut().push(msg.0.clone());
                    ReplyOutcome::ok(log.borrow().len())
                })
            }
        }

        assert!(fits_inline::<LocalSmall>());
        assert!(!fits_inline::<LocalInline>());
        // `DynEnvelope<TestActor>` stays `Send` even for `!Send` `TestActor` + `LocalAsyncMessage`!
        assert_send::<DynEnvelope<TestActor>>();

        let d_small = Arc::new(AtomicUsize::new(0));
        let d_heap = Arc::new(AtomicUsize::new(0));
        let pool = CallSlotPool::new(4);

        // Unconsumed drop + undelivered (inline & heap local-async envelopes).
        {
            let e1: DynEnvelope<TestActor> =
                DynEnvelope::new_local_async(LocalSmall(1, Arc::clone(&d_small)));
            assert!(e1.is_local_async());
            assert!(!e1.is_async());
            let e2: DynEnvelope<TestActor> =
                DynEnvelope::new_local_async(LocalInline("drop".into(), Arc::clone(&d_heap)));
            assert!(e2.is_local_async());
            assert!(!e2.is_async());
        }
        assert_eq!(d_small.load(Ordering::Relaxed), 1);
        assert_eq!(d_heap.load(Ordering::Relaxed), 1);

        DynEnvelope::<TestActor>::new_local_async(LocalSmall(2, Arc::clone(&d_small)))
            .notify_undelivered(None, &StopReason::Normal);
        DynEnvelope::<TestActor>::new_local_async(LocalInline("undel".into(), Arc::clone(&d_heap)))
            .notify_undelivered(None, &StopReason::Normal);
        assert_eq!(d_small.load(Ordering::Relaxed), 2);
        assert_eq!(d_heap.load(Ordering::Relaxed), 2);

        // Dispatch inline & heap local-async envelopes on `!Send` TestActor (Miri-safe!).
        let (fut1, raw1) = pool.alloc::<usize, Infallible>();
        let env1 = TestActor::pack_local_async(LocalSmall(7, Arc::clone(&d_small)));
        let step1 = poll_ready(env1.dispatch_local_async(
            Some(raw1),
            TestActor::new(),
            test_pid(),
            None,
        ));
        assert!(step1.result.is_ok());
        assert_eq!(poll_ready(fut1), SlotOutcome::Replied(Ok(1)));
        assert_eq!(d_small.load(Ordering::Relaxed), 3);

        let (fut2, raw2) = pool.alloc::<usize, Infallible>();
        let env2 = TestActor::pack_local_async(LocalInline("hello".into(), Arc::clone(&d_heap)));
        let step2 = poll_ready(env2.dispatch_local_async(
            Some(raw2),
            step1.actor,
            test_pid(),
            None,
        ));
        assert!(step2.result.is_ok());
        assert_eq!(poll_ready(fut2), SlotOutcome::Replied(Ok(2)));
        assert_eq!(d_heap.load(Ordering::Relaxed), 3);

        // Panic inside local-async future settles caller as ProcessCrashed and drops cleanly.
        let (fut3, raw3) = pool.alloc::<usize, Infallible>();
        let env3 =
            TestActor::pack_local_async(LocalInline("panic_local".into(), Arc::clone(&d_heap)));
        let panicked = catch_unwind(AssertUnwindSafe(|| {
            let mut local_fut =
                env3.dispatch_local_async(Some(raw3), step2.actor, test_pid(), None);
            let waker = Waker::noop();
            let mut cx = TaskContext::from_waker(waker);
            let _ = local_fut.as_mut().poll(&mut cx);
        }));
        assert!(panicked.is_err());
        assert_eq!(
            poll_ready(fut3),
            SlotOutcome::Failed(CallFailure::ProcessCrashed)
        );
        assert_eq!(d_heap.load(Ordering::Relaxed), 4);
    }
}
