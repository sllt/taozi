#![forbid(unsafe_code)]

//! Unified typed & polymorphic actor handles (`ActorPid`, `ActorRef`,
//! `Recipient`, `ReplyRecipient`) and `begin_call` completion types (`L0.4` & `L1.2`).

use std::any::TypeId;
use std::fmt;
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use tokio::sync::Notify;

use crate::addr::{Pid, Ref};
use crate::call::RawReplyHandle;
use crate::diagnostics::WaitEdgeGuard;
use crate::error::{CallError, CallFailure, Infallible, SendError, StopReason};
use crate::mailbox::{CompactSender, SendErrorKind};
use crate::scheduler::{
    current_actor_id_and_shard, current_actor_id_for_boot, is_current_actor,
};
use crate::system::WeakSystemInner;
use crate::traits::{
    Actor, AsyncReplyOk, AsyncReplyReject, LocalAsyncReplyOk, LocalAsyncReplyReject,
    PackAsyncEnvelope, PackEnvelope, PackLocalAsyncEnvelope, ReplyOk, ReplyReject,
};

/// Object-safe delivery endpoint shared by Tier A (`SharedProcess<A>`) and
/// Tier B (`PinnedInboxBridge<A>`).
pub(crate) trait ProcessEndpoint<A: Actor>: Send + Sync + 'static {
    fn is_alive(&self) -> bool;
    fn stop(&self, reason: StopReason);
    fn try_send_with(
        &self,
        reply: Option<RawReplyHandle>,
        sender: Option<CompactSender>,
        via_ref: bool,
        pack: &mut dyn FnMut() -> A::Envelope,
    ) -> Result<(), (SendErrorKind, Option<RawReplyHandle>)>;
    fn wait_for_space<'a>(&'a self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
}

/// Fast-path endpoint reference stored inside [`ActorPid<A>`].
///
/// - Tier A (`Shared`) holds a `Weak` pointer so dropping handles never keeps
///   the process allocation alive.
/// - Tier B (`Pinned`) holds an `Arc` to the lightweight `PinnedInboxBridge<A>`
///   (which **never** owns `A: !Send` — `A` lives exclusively in the target
///   shard's thread-local `Slab`), allowing same-core sends to bypass
///   `Weak::upgrade` and run with **zero atomic instructions**.
pub(crate) enum FastTarget<A: Actor> {
    Shared(Weak<dyn ProcessEndpoint<A>>),
    Pinned(Arc<dyn ProcessEndpoint<A>>),
}

impl<A: Actor> Clone for FastTarget<A> {
    #[inline]
    fn clone(&self) -> Self {
        match self {
            Self::Shared(w) => Self::Shared(Weak::clone(w)),
            Self::Pinned(a) => Self::Pinned(Arc::clone(a)),
        }
    }
}

impl<A: Actor> FastTarget<A> {
    #[inline]
    fn with_endpoint<R>(&self, f: impl FnOnce(&dyn ProcessEndpoint<A>) -> R) -> Option<R> {
        match self {
            Self::Pinned(ep) => Some(f(ep.as_ref())),
            Self::Shared(weak) => weak.upgrade().map(|ep| f(ep.as_ref())),
        }
    }

    #[inline]
    fn upgrade_arc(&self) -> Option<Arc<dyn ProcessEndpoint<A>>> {
        match self {
            Self::Pinned(ep) => Some(Arc::clone(ep)),
            Self::Shared(weak) => weak.upgrade(),
        }
    }
}

/// Type-erased wrapper returned by `ErasedProcess::as_endpoint_box()` so
/// [`ActorRef<A>`] and `ActorSystem::resolve_ref` work identically for both
/// Tier A (`Send`) and Tier B (`!Send`) actors without requiring `A: Send`.
pub(crate) struct EndpointBox<A: Actor> {
    pub(crate) pid: Pid,
    pub(crate) fast_target: FastTarget<A>,
}

/// Typed physical incarnation handle (`Clone + Send + Sync` unconditionally,
/// even when `A: !Send`).
///
/// Dropping all `ActorPid<A>` clones **never** stops the actor.
pub struct ActorPid<A: Actor> {
    pid: Pid,
    sys: WeakSystemInner,
    fast_target: FastTarget<A>,
    _marker: PhantomData<fn() -> A>,
}

impl<A: Actor> Clone for ActorPid<A> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            pid: self.pid.clone(),
            sys: self.sys.clone(),
            fast_target: self.fast_target.clone(),
            _marker: PhantomData,
        }
    }
}

impl<A: Actor> PartialEq for ActorPid<A> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.pid == other.pid
    }
}

impl<A: Actor> Eq for ActorPid<A> {}

impl<A: Actor> Hash for ActorPid<A> {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.pid.hash(state);
    }
}

impl<A: Actor> fmt::Debug for ActorPid<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ActorPid")
            .field("pid", &self.pid)
            .field("actor", &A::name())
            .finish_non_exhaustive()
    }
}

impl<A: Actor> fmt::Display for ActorPid<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.pid, f)
    }
}

impl<A: Actor> ActorPid<A> {
    #[inline]
    pub(crate) fn from_parts(
        pid: Pid,
        sys: WeakSystemInner,
        fast_target: FastTarget<A>,
    ) -> Self {
        Self {
            pid,
            sys,
            fast_target,
            _marker: PhantomData,
        }
    }

    /// Returns the underlying untyped [`Pid`].
    #[inline]
    pub const fn pid(&self) -> &Pid {
        &self.pid
    }

    /// Returns `true` if this actor incarnation is still alive.
    #[inline]
    pub fn is_alive(&self) -> bool {
        self.fast_target
            .with_endpoint(ProcessEndpoint::is_alive)
            .unwrap_or(false)
    }

    /// Sends a graceful [`StopReason::Normal`] signal via the isolated `sys_queue`.
    #[inline]
    pub fn stop(&self) {
        let _ = self
            .fast_target
            .with_endpoint(|ep| ep.stop(StopReason::Normal));
    }

    /// Non-blocking synchronous fire-and-forget send.
    ///
    /// Returns `Err(SendError::MailboxFull(msg))` immediately if full, returning
    /// ownership of `msg` without blocking. On same-core Tier B (`Pinned`) actors,
    /// executes with zero locks and zero atomic instructions.
    ///
    /// # Errors
    ///
    /// Returns [`SendError<M>`] if the target is full, closed, or shutting down.
    #[inline]
    pub fn send<M>(&self, msg: M) -> Result<(), SendError<M>>
    where
        A: PackEnvelope<M>,
        M: Send + 'static,
    {
        self.try_send_internal(msg, None, capture_local_sender())
            .map_err(|(err, _)| err)
    }

    /// Async backpressure send that waits until mailbox space is available or
    /// the target closes.
    ///
    /// # Errors
    ///
    /// Returns [`SendError<M>`] if the target closes or system shuts down.
    #[allow(clippy::missing_panics_doc)]
    pub async fn send_wait<M>(&self, mut msg: M) -> Result<(), SendError<M>>
    where
        A: PackEnvelope<M>,
        M: Send + 'static,
    {
        let sender = capture_local_sender();
        loop {
            let Some(ep) = self.fast_target.upgrade_arc() else {
                return Err(SendError::Closed(msg));
            };
            let mut msg_slot = Some(msg);
            let mut pack = || A::pack(msg_slot.take().expect("pack once"));
            match ep.try_send_with(None, sender.clone(), false, &mut pack) {
                Ok(()) => return Ok(()),
                Err((SendErrorKind::MailboxFull, _)) => {
                    msg = msg_slot.take().expect("msg untouched on MailboxFull");
                    ep.wait_for_space().await;
                }
                Err((kind, _)) => {
                    let m = msg_slot.take().expect("msg untouched on failure");
                    return Err(kind.into_send_error(m));
                }
            }
        }
    }

    /// Sends a `Send` asynchronous message (`AsyncMessage<M>`) non-blockingly.
    ///
    /// # Errors
    ///
    /// Returns [`SendError<M>`] if the target is full or closed.
    #[allow(clippy::missing_panics_doc)]
    pub fn send_async<M>(&self, msg: M) -> Result<(), SendError<M>>
    where
        A: PackAsyncEnvelope<M>,
        M: Send + 'static,
    {
        let mut msg_slot = Some(msg);
        let mut pack = || A::pack_async(msg_slot.take().expect("pack once"));
        let res = self
            .fast_target
            .with_endpoint(|ep| ep.try_send_with(None, capture_local_sender(), false, &mut pack));
        match res {
            Some(Ok(())) => Ok(()),
            Some(Err((kind, _))) => {
                let m = msg_slot.take().expect("msg untouched");
                Err(kind.into_send_error(m))
            }
            None => Err(SendError::Closed(msg_slot.take().expect("msg untouched"))),
        }
    }

    /// Sends a pinned `!Send` asynchronous message (`LocalAsyncMessage<M>`) non-blockingly.
    ///
    /// # Errors
    ///
    /// Returns [`SendError<M>`] if the target is full or closed.
    #[allow(clippy::missing_panics_doc)]
    pub fn send_local_async<M>(&self, msg: M) -> Result<(), SendError<M>>
    where
        A: PackLocalAsyncEnvelope<M>,
        M: Send + 'static,
    {
        let mut msg_slot = Some(msg);
        let mut pack = || A::pack_local_async(msg_slot.take().expect("pack once"));
        let res = self
            .fast_target
            .with_endpoint(|ep| ep.try_send_with(None, capture_local_sender(), false, &mut pack));
        match res {
            Some(Ok(())) => Ok(()),
            Some(Err((kind, _))) => {
                let m = msg_slot.take().expect("msg untouched");
                Err(kind.into_send_error(m))
            }
            None => Err(SendError::Closed(msg_slot.take().expect("msg untouched"))),
        }
    }

    /// Request-response synchronous-handler `call` using a pooled zero-alloc `RawCallSlot`.
    ///
    /// Immediately returns [`CallError::SelfCall`] if invoked synchronously on
    /// the calling thread's currently executing actor.
    ///
    /// # Errors
    ///
    /// Returns [`CallError<M, ReplyReject<A, M>>`] on self-call, send error, business
    /// rejection, or infrastructure failure.
    pub async fn call<M>(&self, msg: M) -> Result<ReplyOk<A, M>, CallError<M, ReplyReject<A, M>>>
    where
        A: PackEnvelope<M>,
        M: Send + 'static,
    {
        if is_current_actor(&self.pid) {
            return Err(CallError::SelfCall);
        }
        let Some(sys) = self.sys.upgrade() else {
            return Err(CallError::Send(SendError::SystemShutdown(msg)));
        };
        let (fut, raw_reply) = sys.call_pool.alloc::<ReplyOk<A, M>, ReplyReject<A, M>>();
        if let Err((err, returned_reply)) =
            self.try_send_internal(msg, Some(raw_reply), capture_local_sender())
        {
            drop(fut);
            drop(returned_reply);
            return Err(CallError::Send(err));
        }
        let _wait_guard = WaitEdgeGuard::enter(
            &sys,
            current_actor_id_for_boot(sys.boot_id),
            self.pid.id,
        );
        fut.await.into_call_result()
    }

    /// Request-response `call` bounded by `timeout`.
    ///
    /// # Errors
    ///
    /// Returns [`CallError::Timeout`] if `timeout` elapses before a reply arrives.
    pub async fn call_timeout<M>(
        &self,
        msg: M,
        timeout: Duration,
    ) -> Result<ReplyOk<A, M>, CallError<M, ReplyReject<A, M>>>
    where
        A: PackEnvelope<M>,
        M: Send + 'static,
    {
        if is_current_actor(&self.pid) {
            return Err(CallError::SelfCall);
        }
        let Some(sys) = self.sys.upgrade() else {
            return Err(CallError::Send(SendError::SystemShutdown(msg)));
        };
        let (fut, raw_reply) = sys.call_pool.alloc::<ReplyOk<A, M>, ReplyReject<A, M>>();
        if let Err((err, returned_reply)) =
            self.try_send_internal(msg, Some(raw_reply), capture_local_sender())
        {
            drop(fut);
            drop(returned_reply);
            return Err(CallError::Send(err));
        }
        let _wait_guard = WaitEdgeGuard::enter(
            &sys,
            current_actor_id_for_boot(sys.boot_id),
            self.pid.id,
        );
        match tokio::time::timeout(timeout, fut).await {
            Ok(outcome) => outcome.into_call_result(),
            Err(_) => Err(CallError::Timeout),
        }
    }

    /// Request-response `call` targeting an [`AsyncMessage<M>`](crate::traits::AsyncMessage) handler.
    ///
    /// # Errors
    ///
    /// Returns [`CallError<M, AsyncReplyReject<A, M>>`] on self-call, send error, rejection, or failure.
    #[allow(clippy::missing_panics_doc)]
    pub async fn call_async<M>(
        &self,
        msg: M,
    ) -> Result<AsyncReplyOk<A, M>, CallError<M, AsyncReplyReject<A, M>>>
    where
        A: PackAsyncEnvelope<M>,
        M: Send + 'static,
    {
        if is_current_actor(&self.pid) {
            return Err(CallError::SelfCall);
        }
        let Some(sys) = self.sys.upgrade() else {
            return Err(CallError::Send(SendError::SystemShutdown(msg)));
        };
        let (fut, raw_reply) = sys
            .call_pool
            .alloc::<AsyncReplyOk<A, M>, AsyncReplyReject<A, M>>();
        let mut msg_slot = Some(msg);
        let mut pack = || A::pack_async(msg_slot.take().expect("pack once"));
        let res = self.fast_target.with_endpoint(|ep| {
            ep.try_send_with(Some(raw_reply), capture_local_sender(), false, &mut pack)
        });
        match res {
            Some(Ok(())) => {
                let _wait_guard = WaitEdgeGuard::enter(
                    &sys,
                    current_actor_id_for_boot(sys.boot_id),
                    self.pid.id,
                );
                fut.await.into_call_result()
            }
            Some(Err((kind, returned_reply))) => {
                drop(fut);
                drop(returned_reply);
                let m = msg_slot.take().expect("msg untouched");
                Err(CallError::Send(kind.into_send_error(m)))
            }
            None => {
                drop(fut);
                let m = msg_slot.take().expect("msg untouched");
                Err(CallError::Send(SendError::Closed(m)))
            }
        }
    }

    /// Request-response `call` targeting a [`LocalAsyncMessage<M>`](crate::traits::LocalAsyncMessage)
    /// handler on a Tier B (`Pinned`) actor.
    ///
    /// # Errors
    ///
    /// Returns [`CallError<M, LocalAsyncReplyReject<A, M>>`] on self-call, send error, rejection, or failure.
    #[allow(clippy::missing_panics_doc)]
    pub async fn call_local_async<M>(
        &self,
        msg: M,
    ) -> Result<LocalAsyncReplyOk<A, M>, CallError<M, LocalAsyncReplyReject<A, M>>>
    where
        A: PackLocalAsyncEnvelope<M>,
        M: Send + 'static,
    {
        if is_current_actor(&self.pid) {
            return Err(CallError::SelfCall);
        }
        let Some(sys) = self.sys.upgrade() else {
            return Err(CallError::Send(SendError::SystemShutdown(msg)));
        };
        let (fut, raw_reply) = sys
            .call_pool
            .alloc::<LocalAsyncReplyOk<A, M>, LocalAsyncReplyReject<A, M>>();
        let mut msg_slot = Some(msg);
        let mut pack = || A::pack_local_async(msg_slot.take().expect("pack once"));
        let res = self.fast_target.with_endpoint(|ep| {
            ep.try_send_with(Some(raw_reply), capture_local_sender(), false, &mut pack)
        });
        match res {
            Some(Ok(())) => {
                let _wait_guard = WaitEdgeGuard::enter(
                    &sys,
                    current_actor_id_for_boot(sys.boot_id),
                    self.pid.id,
                );
                fut.await.into_call_result()
            }
            Some(Err((kind, returned_reply))) => {
                drop(fut);
                drop(returned_reply);
                let m = msg_slot.take().expect("msg untouched");
                Err(CallError::Send(kind.into_send_error(m)))
            }
            None => {
                drop(fut);
                let m = msg_slot.take().expect("msg untouched");
                Err(CallError::Send(SendError::Closed(m)))
            }
        }
    }

    /// Request-response `call` targeting a [`LocalAsyncMessage<M>`](crate::traits::LocalAsyncMessage)
    /// handler, bounded by `timeout`.
    ///
    /// # Errors
    ///
    /// Returns [`CallError::Timeout`] if `timeout` elapses before a reply arrives.
    #[allow(clippy::missing_panics_doc)]
    pub async fn call_local_async_timeout<M>(
        &self,
        msg: M,
        timeout: Duration,
    ) -> Result<LocalAsyncReplyOk<A, M>, CallError<M, LocalAsyncReplyReject<A, M>>>
    where
        A: PackLocalAsyncEnvelope<M>,
        M: Send + 'static,
    {
        if is_current_actor(&self.pid) {
            return Err(CallError::SelfCall);
        }
        let Some(sys) = self.sys.upgrade() else {
            return Err(CallError::Send(SendError::SystemShutdown(msg)));
        };
        let (fut, raw_reply) = sys
            .call_pool
            .alloc::<LocalAsyncReplyOk<A, M>, LocalAsyncReplyReject<A, M>>();
        let mut msg_slot = Some(msg);
        let mut pack = || A::pack_local_async(msg_slot.take().expect("pack once"));
        let res = self.fast_target.with_endpoint(|ep| {
            ep.try_send_with(Some(raw_reply), capture_local_sender(), false, &mut pack)
        });
        match res {
            Some(Ok(())) => {
                let _wait_guard = WaitEdgeGuard::enter(
                    &sys,
                    current_actor_id_for_boot(sys.boot_id),
                    self.pid.id,
                );
                match tokio::time::timeout(timeout, fut).await {
                    Ok(outcome) => outcome.into_call_result(),
                    Err(_) => Err(CallError::Timeout),
                }
            }
            Some(Err((kind, returned_reply))) => {
                drop(fut);
                drop(returned_reply);
                let m = msg_slot.take().expect("msg untouched");
                Err(CallError::Send(kind.into_send_error(m)))
            }
            None => {
                drop(fut);
                let m = msg_slot.take().expect("msg untouched");
                Err(CallError::Send(SendError::Closed(m)))
            }
        }
    }

    /// Converts this typed handle into a polymorphic one-way [`Recipient<M>`].
    pub fn recipient<M>(&self) -> Recipient<M>
    where
        A: PackEnvelope<M>,
        M: Send + 'static,
    {
        let pid_clone = self.clone();
        Recipient {
            inner: Arc::new(move |msg: M| pid_clone.send(msg)),
        }
    }

    /// Converts this typed handle into a polymorphic request-response [`ReplyRecipient`].
    pub fn reply_recipient<M>(&self) -> ReplyRecipient<M, ReplyOk<A, M>, ReplyReject<A, M>>
    where
        A: PackEnvelope<M>,
        M: Send + 'static,
    {
        let pid_clone = self.clone();
        ReplyRecipient {
            inner: Arc::new(
                move |msg: M, reply: Option<RawReplyHandle>, sender: Option<CompactSender>| {
                    pid_clone.try_send_internal(msg, reply, sender)
                },
            ),
            sys: self.sys.clone(),
            target_pid: self.pid.clone(),
            _marker: PhantomData,
        }
    }

    #[inline]
    pub(crate) fn try_send_internal<M>(
        &self,
        msg: M,
        reply: Option<RawReplyHandle>,
        sender: Option<CompactSender>,
    ) -> Result<(), (SendError<M>, Option<RawReplyHandle>)>
    where
        A: PackEnvelope<M>,
        M: Send + 'static,
    {
        self.try_send_kind(msg, reply, sender, false)
            .map_err(|(kind, m, r)| (kind.into_send_error(m), r))
    }

    #[inline]
    pub(crate) fn try_send_kind<M>(
        &self,
        msg: M,
        reply: Option<RawReplyHandle>,
        sender: Option<CompactSender>,
        via_ref: bool,
    ) -> Result<(), (SendErrorKind, M, Option<RawReplyHandle>)>
    where
        A: PackEnvelope<M>,
        M: Send + 'static,
    {
        let mut msg_slot = Some(msg);
        let mut reply_slot = reply;
        let mut pack = || A::pack(msg_slot.take().expect("pack once"));
        let res = self
            .fast_target
            .with_endpoint(|ep| ep.try_send_with(reply_slot.take(), sender, via_ref, &mut pack));
        match res {
            Some(Ok(())) => Ok(()),
            Some(Err((kind, returned_reply))) => {
                let m = msg_slot.take().expect("msg untouched on error");
                Err((kind, m, returned_reply))
            }
            None => {
                let m = msg_slot.take().expect("msg untouched on closed");
                Err((SendErrorKind::Closed, m, reply_slot))
            }
        }
    }

    pub(crate) fn try_send_async_kind<M>(
        &self,
        msg: M,
        reply: Option<RawReplyHandle>,
        sender: Option<CompactSender>,
        via_ref: bool,
    ) -> Result<(), (SendErrorKind, M, Option<RawReplyHandle>)>
    where
        A: PackAsyncEnvelope<M>,
        M: Send + 'static,
    {
        let mut msg_slot = Some(msg);
        let mut reply_slot = reply;
        let mut pack = || A::pack_async(msg_slot.take().expect("pack once"));
        let res = self
            .fast_target
            .with_endpoint(|ep| ep.try_send_with(reply_slot.take(), sender, via_ref, &mut pack));
        match res {
            Some(Ok(())) => Ok(()),
            Some(Err((kind, returned_reply))) => {
                let m = msg_slot.take().expect("msg untouched on error");
                Err((kind, m, returned_reply))
            }
            None => {
                let m = msg_slot.take().expect("msg untouched on closed");
                Err((SendErrorKind::Closed, m, reply_slot))
            }
        }
    }

    pub(crate) fn try_send_local_async_kind<M>(
        &self,
        msg: M,
        reply: Option<RawReplyHandle>,
        sender: Option<CompactSender>,
        via_ref: bool,
    ) -> Result<(), (SendErrorKind, M, Option<RawReplyHandle>)>
    where
        A: PackLocalAsyncEnvelope<M>,
        M: Send + 'static,
    {
        let mut msg_slot = Some(msg);
        let mut reply_slot = reply;
        let mut pack = || A::pack_local_async(msg_slot.take().expect("pack once"));
        let res = self
            .fast_target
            .with_endpoint(|ep| ep.try_send_with(reply_slot.take(), sender, via_ref, &mut pack));
        match res {
            Some(Ok(())) => Ok(()),
            Some(Err((kind, returned_reply))) => {
                let m = msg_slot.take().expect("msg untouched on error");
                Err((kind, m, returned_reply))
            }
            None => {
                let m = msg_slot.take().expect("msg untouched on closed");
                Err((SendErrorKind::Closed, m, reply_slot))
            }
        }
    }
}

/// Typed stable logical path handle (`Clone + Send + Sync` unconditionally,
/// even when `A: !Send`).
///
/// Resolves dynamically against the `ActorSystem`'s logical `Ref` directory so
/// communication stays valid across supervised restarts and across Tier A/Tier B.
pub struct ActorRef<A: Actor> {
    addr: Ref,
    sys: WeakSystemInner,
    _marker: PhantomData<fn() -> A>,
}

impl<A: Actor> Clone for ActorRef<A> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            addr: self.addr.clone(),
            sys: self.sys.clone(),
            _marker: PhantomData,
        }
    }
}

impl<A: Actor> PartialEq for ActorRef<A> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.addr == other.addr
    }
}

impl<A: Actor> Eq for ActorRef<A> {}

impl<A: Actor> Hash for ActorRef<A> {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.addr.hash(state);
    }
}

impl<A: Actor> fmt::Debug for ActorRef<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ActorRef")
            .field("addr", &self.addr)
            .field("actor", &A::name())
            .finish_non_exhaustive()
    }
}

impl<A: Actor> fmt::Display for ActorRef<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.addr, f)
    }
}

impl<A: Actor> ActorRef<A> {
    #[inline]
    pub(crate) const fn from_parts(addr: Ref, sys: WeakSystemInner) -> Self {
        Self {
            addr,
            sys,
            _marker: PhantomData,
        }
    }

    /// Returns the underlying logical [`Ref`].
    #[inline]
    pub const fn addr(&self) -> &Ref {
        &self.addr
    }

    /// Resolves this logical reference to the currently registered [`ActorPid<A>`]
    /// (works transparently for both Tier A `Send` and Tier B `!Send` actors).
    pub fn resolve(&self) -> Option<ActorPid<A>> {
        let sys = self.sys.upgrade()?;
        if self.addr.node().is_some_and(|n| n != &sys.node_name) {
            return None;
        }
        let id = sys.lookup_ref_id(self.addr.path())?;
        let erased = sys.registry.get_typed(id, TypeId::of::<A>())?;
        let boxed = erased.as_endpoint_box().downcast::<EndpointBox<A>>().ok()?;
        Some(ActorPid::from_parts(
            boxed.pid.clone(),
            self.sys.clone(),
            boxed.fast_target.clone(),
        ))
    }

    /// Non-blocking fire-and-forget send to the actor currently bound at this `Ref`.
    ///
    /// Automatically marks messages `via_ref = true` and retries seamlessly across
    /// `MailboxRestartPolicy::PreserveRef` incarnation swaps (`ClosedForRefSwap`).
    ///
    /// # Errors
    ///
    /// Returns [`SendError::NotFound`] if the path is unregistered, or
    /// [`SendError::MailboxFull`] / [`SendError::Closed`] / [`SendError::SystemShutdown`].
    pub fn send<M>(&self, mut msg: M) -> Result<(), SendError<M>>
    where
        A: PackEnvelope<M>,
        M: Send + 'static,
    {
        let sender = capture_local_sender();
        for attempt in 0..64 {
            let Some(sys) = self.sys.upgrade() else {
                return Err(SendError::SystemShutdown(msg));
            };
            if sys.is_shutting_down() {
                return Err(SendError::SystemShutdown(msg));
            }
            let Some(pid) = self.resolve() else {
                return Err(SendError::NotFound(msg));
            };
            match pid.try_send_kind(msg, None, sender.clone(), true) {
                Ok(()) => return Ok(()),
                Err((SendErrorKind::ClosedForRefSwap, m, _)) if attempt < 63 => {
                    msg = m;
                    std::thread::yield_now();
                }
                Err((kind, m, _)) => return Err(kind.into_send_error(m)),
            }
        }
        Err(SendError::Closed(msg))
    }

    /// Async backpressure send to the actor currently bound at this `Ref`.
    ///
    /// # Errors
    ///
    /// Returns [`SendError<M>`] if not found, closed, or shutting down.
    #[allow(clippy::missing_panics_doc)]
    pub async fn send_wait<M>(&self, mut msg: M) -> Result<(), SendError<M>>
    where
        A: PackEnvelope<M>,
        M: Send + 'static,
    {
        let sender = capture_local_sender();
        loop {
            let Some(sys) = self.sys.upgrade() else {
                return Err(SendError::SystemShutdown(msg));
            };
            if sys.is_shutting_down() {
                return Err(SendError::SystemShutdown(msg));
            }
            let Some(pid) = self.resolve() else {
                return Err(SendError::NotFound(msg));
            };
            let old_id = pid.pid().id;
            match pid.try_send_kind(msg, None, sender.clone(), true) {
                Ok(()) => return Ok(()),
                Err((SendErrorKind::MailboxFull, m, _)) => {
                    msg = m;
                    if let Some(ep) = pid.fast_target.upgrade_arc() {
                        ep.wait_for_space().await;
                    }
                }
                Err((SendErrorKind::ClosedForRefSwap, m, _)) => {
                    msg = m;
                    sys.wait_ref_swap_change(self.addr.path(), old_id).await;
                }
                Err((kind, m, _)) => return Err(kind.into_send_error(m)),
            }
        }
    }

    /// Sends a `Send` async message to the actor currently bound at this `Ref`.
    ///
    /// # Errors
    ///
    /// Returns [`SendError<M>`] if not found, full, closed, or shutting down.
    pub fn send_async<M>(&self, mut msg: M) -> Result<(), SendError<M>>
    where
        A: PackAsyncEnvelope<M>,
        M: Send + 'static,
    {
        let sender = capture_local_sender();
        for attempt in 0..64 {
            let Some(sys) = self.sys.upgrade() else {
                return Err(SendError::SystemShutdown(msg));
            };
            if sys.is_shutting_down() {
                return Err(SendError::SystemShutdown(msg));
            }
            let Some(pid) = self.resolve() else {
                return Err(SendError::NotFound(msg));
            };
            match pid.try_send_async_kind(msg, None, sender.clone(), true) {
                Ok(()) => return Ok(()),
                Err((SendErrorKind::ClosedForRefSwap, m, _)) if attempt < 63 => {
                    msg = m;
                    std::thread::yield_now();
                }
                Err((kind, m, _)) => return Err(kind.into_send_error(m)),
            }
        }
        Err(SendError::Closed(msg))
    }

    /// Sends a pinned `!Send` local-async message to the actor currently bound at this `Ref`.
    ///
    /// # Errors
    ///
    /// Returns [`SendError<M>`] if not found, full, closed, or shutting down.
    pub fn send_local_async<M>(&self, mut msg: M) -> Result<(), SendError<M>>
    where
        A: PackLocalAsyncEnvelope<M>,
        M: Send + 'static,
    {
        let sender = capture_local_sender();
        for attempt in 0..64 {
            let Some(sys) = self.sys.upgrade() else {
                return Err(SendError::SystemShutdown(msg));
            };
            if sys.is_shutting_down() {
                return Err(SendError::SystemShutdown(msg));
            }
            let Some(pid) = self.resolve() else {
                return Err(SendError::NotFound(msg));
            };
            match pid.try_send_local_async_kind(msg, None, sender.clone(), true) {
                Ok(()) => return Ok(()),
                Err((SendErrorKind::ClosedForRefSwap, m, _)) if attempt < 63 => {
                    msg = m;
                    std::thread::yield_now();
                }
                Err((kind, m, _)) => return Err(kind.into_send_error(m)),
            }
        }
        Err(SendError::Closed(msg))
    }

    /// Request-response `call` to the actor currently bound at this `Ref`.
    ///
    /// Transparently bridges across `MailboxRestartPolicy::PreserveRef` restarts.
    ///
    /// # Errors
    ///
    /// Returns [`CallError<M, ReplyReject<A, M>>`] on missing path, self-call, rejection, or failure.
    pub async fn call<M>(&self, mut msg: M) -> Result<ReplyOk<A, M>, CallError<M, ReplyReject<A, M>>>
    where
        A: PackEnvelope<M>,
        M: Send + 'static,
    {
        let sender = capture_local_sender();
        loop {
            let Some(sys) = self.sys.upgrade() else {
                return Err(CallError::Send(SendError::SystemShutdown(msg)));
            };
            if sys.is_shutting_down() {
                return Err(CallError::Send(SendError::SystemShutdown(msg)));
            }
            let Some(pid) = self.resolve() else {
                return Err(CallError::Send(SendError::NotFound(msg)));
            };
            if is_current_actor(pid.pid()) {
                return Err(CallError::SelfCall);
            }
            let old_id = pid.pid().id;
            let (fut, raw_reply) = sys.call_pool.alloc::<ReplyOk<A, M>, ReplyReject<A, M>>();
            match pid.try_send_kind(msg, Some(raw_reply), sender.clone(), true) {
                Ok(()) => {
                    let _wait_guard = WaitEdgeGuard::enter(
                        &sys,
                        current_actor_id_for_boot(sys.boot_id),
                        old_id,
                    );
                    return fut.await.into_call_result();
                }
                Err((SendErrorKind::ClosedForRefSwap, m, returned_reply)) => {
                    drop(fut);
                    drop(returned_reply);
                    msg = m;
                    sys.wait_ref_swap_change(self.addr.path(), old_id).await;
                }
                Err((kind, m, returned_reply)) => {
                    drop(fut);
                    drop(returned_reply);
                    return Err(CallError::Send(kind.into_send_error(m)));
                }
            }
        }
    }

    /// Request-response `call` bounded by `timeout`.
    ///
    /// # Errors
    ///
    /// Returns [`CallError::Timeout`] if `timeout` elapses before a reply arrives.
    pub async fn call_timeout<M>(
        &self,
        msg: M,
        timeout: Duration,
    ) -> Result<ReplyOk<A, M>, CallError<M, ReplyReject<A, M>>>
    where
        A: PackEnvelope<M>,
        M: Send + 'static,
    {
        match tokio::time::timeout(timeout, self.call(msg)).await {
            Ok(res) => res,
            Err(_) => Err(CallError::Timeout),
        }
    }

    /// Request-response `call_async` to the actor currently bound at this `Ref`.
    ///
    /// # Errors
    ///
    /// Returns [`CallError<M, AsyncReplyReject<A, M>>`] on missing path, self-call, rejection, or failure.
    pub async fn call_async<M>(
        &self,
        mut msg: M,
    ) -> Result<AsyncReplyOk<A, M>, CallError<M, AsyncReplyReject<A, M>>>
    where
        A: PackAsyncEnvelope<M>,
        M: Send + 'static,
    {
        let sender = capture_local_sender();
        loop {
            let Some(sys) = self.sys.upgrade() else {
                return Err(CallError::Send(SendError::SystemShutdown(msg)));
            };
            if sys.is_shutting_down() {
                return Err(CallError::Send(SendError::SystemShutdown(msg)));
            }
            let Some(pid) = self.resolve() else {
                return Err(CallError::Send(SendError::NotFound(msg)));
            };
            if is_current_actor(pid.pid()) {
                return Err(CallError::SelfCall);
            }
            let old_id = pid.pid().id;
            let (fut, raw_reply) = sys
                .call_pool
                .alloc::<AsyncReplyOk<A, M>, AsyncReplyReject<A, M>>();
            match pid.try_send_async_kind(msg, Some(raw_reply), sender.clone(), true) {
                Ok(()) => {
                    let _wait_guard = WaitEdgeGuard::enter(
                        &sys,
                        current_actor_id_for_boot(sys.boot_id),
                        old_id,
                    );
                    return fut.await.into_call_result();
                }
                Err((SendErrorKind::ClosedForRefSwap, m, returned_reply)) => {
                    drop(fut);
                    drop(returned_reply);
                    msg = m;
                    sys.wait_ref_swap_change(self.addr.path(), old_id).await;
                }
                Err((kind, m, returned_reply)) => {
                    drop(fut);
                    drop(returned_reply);
                    return Err(CallError::Send(kind.into_send_error(m)));
                }
            }
        }
    }

    /// Request-response `call_local_async` to the actor currently bound at this `Ref`.
    ///
    /// # Errors
    ///
    /// Returns [`CallError<M, LocalAsyncReplyReject<A, M>>`] on missing path, self-call, rejection, or failure.
    pub async fn call_local_async<M>(
        &self,
        mut msg: M,
    ) -> Result<LocalAsyncReplyOk<A, M>, CallError<M, LocalAsyncReplyReject<A, M>>>
    where
        A: PackLocalAsyncEnvelope<M>,
        M: Send + 'static,
    {
        let sender = capture_local_sender();
        loop {
            let Some(sys) = self.sys.upgrade() else {
                return Err(CallError::Send(SendError::SystemShutdown(msg)));
            };
            if sys.is_shutting_down() {
                return Err(CallError::Send(SendError::SystemShutdown(msg)));
            }
            let Some(pid) = self.resolve() else {
                return Err(CallError::Send(SendError::NotFound(msg)));
            };
            if is_current_actor(pid.pid()) {
                return Err(CallError::SelfCall);
            }
            let old_id = pid.pid().id;
            let (fut, raw_reply) = sys
                .call_pool
                .alloc::<LocalAsyncReplyOk<A, M>, LocalAsyncReplyReject<A, M>>();
            match pid.try_send_local_async_kind(msg, Some(raw_reply), sender.clone(), true) {
                Ok(()) => {
                    let _wait_guard = WaitEdgeGuard::enter(
                        &sys,
                        current_actor_id_for_boot(sys.boot_id),
                        old_id,
                    );
                    return fut.await.into_call_result();
                }
                Err((SendErrorKind::ClosedForRefSwap, m, returned_reply)) => {
                    drop(fut);
                    drop(returned_reply);
                    msg = m;
                    sys.wait_ref_swap_change(self.addr.path(), old_id).await;
                }
                Err((kind, m, returned_reply)) => {
                    drop(fut);
                    drop(returned_reply);
                    return Err(CallError::Send(kind.into_send_error(m)));
                }
            }
        }
    }

    /// Sends a graceful stop signal to the actor currently bound at this `Ref`.
    pub fn stop(&self) {
        if let Some(pid) = self.resolve() {
            pid.stop();
        }
    }
}

/// Polymorphic one-way message recipient (for heterogeneous event buses & registries).
pub struct Recipient<M: Send + 'static> {
    inner: Arc<dyn Fn(M) -> Result<(), SendError<M>> + Send + Sync>,
}

impl<M: Send + 'static> Clone for Recipient<M> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<M: Send + 'static> fmt::Debug for Recipient<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Recipient")
            .field("msg", &std::any::type_name::<M>())
            .finish()
    }
}

impl<M: Send + 'static> Recipient<M> {
    /// Sends `msg` non-blockingly to the underlying actor.
    ///
    /// # Errors
    ///
    /// Returns [`SendError<M>`] on full mailbox, closed target, or shutdown.
    #[inline]
    pub fn send(&self, msg: M) -> Result<(), SendError<M>> {
        (self.inner)(msg)
    }
}

type ReplySendFn<M> = dyn Fn(
        M,
        Option<RawReplyHandle>,
        Option<CompactSender>,
    ) -> Result<(), (SendError<M>, Option<RawReplyHandle>)>
    + Send
    + Sync;

/// Polymorphic request-response recipient accepting message `M` and replying
/// with `Result<Ok, Reject>`.
pub struct ReplyRecipient<M: Send + 'static, Ok: Send + 'static, Reject: Send + 'static = Infallible>
{
    inner: Arc<ReplySendFn<M>>,
    sys: WeakSystemInner,
    target_pid: Pid,
    _marker: PhantomData<fn() -> Result<Ok, Reject>>,
}

impl<M: Send + 'static, Ok: Send + 'static, Reject: Send + 'static> Clone
    for ReplyRecipient<M, Ok, Reject>
{
    #[inline]
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            sys: self.sys.clone(),
            target_pid: self.target_pid.clone(),
            _marker: PhantomData,
        }
    }
}

impl<M: Send + 'static, Ok: Send + 'static, Reject: Send + 'static>
    ReplyRecipient<M, Ok, Reject>
{
    /// Sends `msg` and awaits the typed response.
    ///
    /// # Errors
    ///
    /// Returns [`CallError<M, Reject>`] on self-call, send error, rejection, or failure.
    pub async fn call(&self, msg: M) -> Result<Ok, CallError<M, Reject>> {
        if is_current_actor(&self.target_pid) {
            return Err(CallError::SelfCall);
        }
        let Some(sys) = self.sys.upgrade() else {
            return Err(CallError::Send(SendError::SystemShutdown(msg)));
        };
        let (fut, raw_reply) = sys.call_pool.alloc::<Ok, Reject>();
        if let Err((err, returned_reply)) =
            (self.inner)(msg, Some(raw_reply), capture_local_sender())
        {
            drop(fut);
            drop(returned_reply);
            return Err(CallError::Send(err));
        }
        let target_id = if self.target_pid.node == sys.node_name
            && self.target_pid.boot_id == sys.boot_id
        {
            self.target_pid.id
        } else {
            0
        };
        let _wait_guard =
            WaitEdgeGuard::enter(&sys, current_actor_id_for_boot(sys.boot_id), target_id);
        fut.await.into_call_result()
    }
}

pub(crate) mod sealed {
    use crate::addr::{Addr, ShardId};
    use crate::traits::{PackAsyncEnvelope, PackLocalAsyncEnvelope};

    use super::{Actor, PackEnvelope, RawReplyHandle, SendError};

    pub trait IntoTargetSealed<A: Actor> {
        fn try_send_with_reply<M>(
            self,
            msg: M,
            reply: Option<RawReplyHandle>,
            sender: Option<(u64, Option<ShardId>)>,
        ) -> Result<(), (SendError<M>, Option<RawReplyHandle>)>
        where
            A: PackEnvelope<M>,
            M: Send + 'static;

        fn try_send_with_addr<M>(
            self,
            msg: M,
            reply: Option<RawReplyHandle>,
            sender: Option<Addr>,
        ) -> Result<(), (SendError<M>, Option<RawReplyHandle>)>
        where
            A: PackEnvelope<M>,
            M: Send + 'static;

        fn try_send_async_with_addr<M>(
            self,
            msg: M,
            reply: Option<RawReplyHandle>,
            sender: Option<Addr>,
        ) -> Result<(), (SendError<M>, Option<RawReplyHandle>)>
        where
            A: PackAsyncEnvelope<M>,
            M: Send + 'static;

        fn try_send_local_async_with_addr<M>(
            self,
            msg: M,
            reply: Option<RawReplyHandle>,
            sender: Option<Addr>,
        ) -> Result<(), (SendError<M>, Option<RawReplyHandle>)>
        where
            A: PackLocalAsyncEnvelope<M>,
            M: Send + 'static;
    }
}

/// Sealed target abstraction unifying `&ActorPid<A>`, `ActorPid<A>`,
/// `&ActorRef<A>`, and `ActorRef<A>` for `ctx.request`, `ctx.try_forward`, and
/// `ActorSystem::begin_call` (works for both Tier A `Send` and Tier B `!Send` actors).
#[allow(private_bounds)]
pub trait IntoTarget<A: Actor>: sealed::IntoTargetSealed<A> {}

impl<A: Actor> sealed::IntoTargetSealed<A> for &ActorPid<A> {
    #[inline]
    fn try_send_with_reply<M>(
        self,
        msg: M,
        reply: Option<RawReplyHandle>,
        sender: Option<(u64, Option<crate::addr::ShardId>)>,
    ) -> Result<(), (SendError<M>, Option<RawReplyHandle>)>
    where
        A: PackEnvelope<M>,
        M: Send + 'static,
    {
        let compact = sender.map(|(id, shard)| CompactSender::LocalPid { id, shard });
        self.try_send_internal(msg, reply, compact)
    }

    #[inline]
    fn try_send_with_addr<M>(
        self,
        msg: M,
        reply: Option<RawReplyHandle>,
        sender: Option<crate::addr::Addr>,
    ) -> Result<(), (SendError<M>, Option<RawReplyHandle>)>
    where
        A: PackEnvelope<M>,
        M: Send + 'static,
    {
        let compact = sender.map(|a| CompactSender::Remote(Box::new(a)));
        self.try_send_internal(msg, reply, compact)
    }

    #[inline]
    fn try_send_async_with_addr<M>(
        self,
        msg: M,
        reply: Option<RawReplyHandle>,
        sender: Option<crate::addr::Addr>,
    ) -> Result<(), (SendError<M>, Option<RawReplyHandle>)>
    where
        A: PackAsyncEnvelope<M>,
        M: Send + 'static,
    {
        let compact = sender.map(|a| CompactSender::Remote(Box::new(a)));
        self.try_send_async_kind(msg, reply, compact, false)
            .map_err(|(kind, m, r)| (kind.into_send_error(m), r))
    }

    #[inline]
    fn try_send_local_async_with_addr<M>(
        self,
        msg: M,
        reply: Option<RawReplyHandle>,
        sender: Option<crate::addr::Addr>,
    ) -> Result<(), (SendError<M>, Option<RawReplyHandle>)>
    where
        A: PackLocalAsyncEnvelope<M>,
        M: Send + 'static,
    {
        let compact = sender.map(|a| CompactSender::Remote(Box::new(a)));
        self.try_send_local_async_kind(msg, reply, compact, false)
            .map_err(|(kind, m, r)| (kind.into_send_error(m), r))
    }
}
impl<A: Actor> IntoTarget<A> for &ActorPid<A> {}

impl<A: Actor> sealed::IntoTargetSealed<A> for ActorPid<A> {
    #[inline]
    fn try_send_with_reply<M>(
        self,
        msg: M,
        reply: Option<RawReplyHandle>,
        sender: Option<(u64, Option<crate::addr::ShardId>)>,
    ) -> Result<(), (SendError<M>, Option<RawReplyHandle>)>
    where
        A: PackEnvelope<M>,
        M: Send + 'static,
    {
        let compact = sender.map(|(id, shard)| CompactSender::LocalPid { id, shard });
        self.try_send_internal(msg, reply, compact)
    }

    #[inline]
    fn try_send_with_addr<M>(
        self,
        msg: M,
        reply: Option<RawReplyHandle>,
        sender: Option<crate::addr::Addr>,
    ) -> Result<(), (SendError<M>, Option<RawReplyHandle>)>
    where
        A: PackEnvelope<M>,
        M: Send + 'static,
    {
        (&self).try_send_with_addr(msg, reply, sender)
    }

    #[inline]
    fn try_send_async_with_addr<M>(
        self,
        msg: M,
        reply: Option<RawReplyHandle>,
        sender: Option<crate::addr::Addr>,
    ) -> Result<(), (SendError<M>, Option<RawReplyHandle>)>
    where
        A: PackAsyncEnvelope<M>,
        M: Send + 'static,
    {
        (&self).try_send_async_with_addr(msg, reply, sender)
    }

    #[inline]
    fn try_send_local_async_with_addr<M>(
        self,
        msg: M,
        reply: Option<RawReplyHandle>,
        sender: Option<crate::addr::Addr>,
    ) -> Result<(), (SendError<M>, Option<RawReplyHandle>)>
    where
        A: PackLocalAsyncEnvelope<M>,
        M: Send + 'static,
    {
        (&self).try_send_local_async_with_addr(msg, reply, sender)
    }
}
impl<A: Actor> IntoTarget<A> for ActorPid<A> {}

impl<A: Actor> sealed::IntoTargetSealed<A> for &ActorRef<A> {
    #[inline]
    fn try_send_with_reply<M>(
        self,
        mut msg: M,
        mut reply: Option<RawReplyHandle>,
        sender: Option<(u64, Option<crate::addr::ShardId>)>,
    ) -> Result<(), (SendError<M>, Option<RawReplyHandle>)>
    where
        A: PackEnvelope<M>,
        M: Send + 'static,
    {
        let compact = sender.map(|(id, shard)| CompactSender::LocalPid { id, shard });
        for attempt in 0..64 {
            let Some(sys) = self.sys.upgrade() else {
                return Err((SendError::SystemShutdown(msg), reply));
            };
            if sys.is_shutting_down() {
                return Err((SendError::SystemShutdown(msg), reply));
            }
            let Some(pid) = self.resolve() else {
                return Err((SendError::NotFound(msg), reply));
            };
            match pid.try_send_kind(msg, reply.take(), compact.clone(), true) {
                Ok(()) => return Ok(()),
                Err((SendErrorKind::ClosedForRefSwap, m, r)) if attempt < 63 => {
                    msg = m;
                    reply = r;
                    std::thread::yield_now();
                }
                Err((kind, m, r)) => return Err((kind.into_send_error(m), r)),
            }
        }
        Err((SendError::Closed(msg), reply))
    }

    #[inline]
    fn try_send_with_addr<M>(
        self,
        mut msg: M,
        mut reply: Option<RawReplyHandle>,
        sender: Option<crate::addr::Addr>,
    ) -> Result<(), (SendError<M>, Option<RawReplyHandle>)>
    where
        A: PackEnvelope<M>,
        M: Send + 'static,
    {
        let compact = sender.map(|a| CompactSender::Remote(Box::new(a)));
        for attempt in 0..64 {
            let Some(sys) = self.sys.upgrade() else {
                return Err((SendError::SystemShutdown(msg), reply));
            };
            if sys.is_shutting_down() {
                return Err((SendError::SystemShutdown(msg), reply));
            }
            let Some(pid) = self.resolve() else {
                return Err((SendError::NotFound(msg), reply));
            };
            match pid.try_send_kind(msg, reply.take(), compact.clone(), true) {
                Ok(()) => return Ok(()),
                Err((SendErrorKind::ClosedForRefSwap, m, r)) if attempt < 63 => {
                    msg = m;
                    reply = r;
                    std::thread::yield_now();
                }
                Err((kind, m, r)) => return Err((kind.into_send_error(m), r)),
            }
        }
        Err((SendError::Closed(msg), reply))
    }

    #[inline]
    fn try_send_async_with_addr<M>(
        self,
        mut msg: M,
        mut reply: Option<RawReplyHandle>,
        sender: Option<crate::addr::Addr>,
    ) -> Result<(), (SendError<M>, Option<RawReplyHandle>)>
    where
        A: PackAsyncEnvelope<M>,
        M: Send + 'static,
    {
        let compact = sender.map(|a| CompactSender::Remote(Box::new(a)));
        for attempt in 0..64 {
            let Some(sys) = self.sys.upgrade() else {
                return Err((SendError::SystemShutdown(msg), reply));
            };
            if sys.is_shutting_down() {
                return Err((SendError::SystemShutdown(msg), reply));
            }
            let Some(pid) = self.resolve() else {
                return Err((SendError::NotFound(msg), reply));
            };
            match pid.try_send_async_kind(msg, reply.take(), compact.clone(), true) {
                Ok(()) => return Ok(()),
                Err((SendErrorKind::ClosedForRefSwap, m, r)) if attempt < 63 => {
                    msg = m;
                    reply = r;
                    std::thread::yield_now();
                }
                Err((kind, m, r)) => return Err((kind.into_send_error(m), r)),
            }
        }
        Err((SendError::Closed(msg), reply))
    }

    #[inline]
    fn try_send_local_async_with_addr<M>(
        self,
        mut msg: M,
        mut reply: Option<RawReplyHandle>,
        sender: Option<crate::addr::Addr>,
    ) -> Result<(), (SendError<M>, Option<RawReplyHandle>)>
    where
        A: PackLocalAsyncEnvelope<M>,
        M: Send + 'static,
    {
        let compact = sender.map(|a| CompactSender::Remote(Box::new(a)));
        for attempt in 0..64 {
            let Some(sys) = self.sys.upgrade() else {
                return Err((SendError::SystemShutdown(msg), reply));
            };
            if sys.is_shutting_down() {
                return Err((SendError::SystemShutdown(msg), reply));
            }
            let Some(pid) = self.resolve() else {
                return Err((SendError::NotFound(msg), reply));
            };
            match pid.try_send_local_async_kind(msg, reply.take(), compact.clone(), true) {
                Ok(()) => return Ok(()),
                Err((SendErrorKind::ClosedForRefSwap, m, r)) if attempt < 63 => {
                    msg = m;
                    reply = r;
                    std::thread::yield_now();
                }
                Err((kind, m, r)) => return Err((kind.into_send_error(m), r)),
            }
        }
        Err((SendError::Closed(msg), reply))
    }
}
impl<A: Actor> IntoTarget<A> for &ActorRef<A> {}

impl<A: Actor> sealed::IntoTargetSealed<A> for ActorRef<A> {
    #[inline]
    fn try_send_with_reply<M>(
        self,
        msg: M,
        reply: Option<RawReplyHandle>,
        sender: Option<(u64, Option<crate::addr::ShardId>)>,
    ) -> Result<(), (SendError<M>, Option<RawReplyHandle>)>
    where
        A: PackEnvelope<M>,
        M: Send + 'static,
    {
        (&self).try_send_with_reply(msg, reply, sender)
    }

    #[inline]
    fn try_send_with_addr<M>(
        self,
        msg: M,
        reply: Option<RawReplyHandle>,
        sender: Option<crate::addr::Addr>,
    ) -> Result<(), (SendError<M>, Option<RawReplyHandle>)>
    where
        A: PackEnvelope<M>,
        M: Send + 'static,
    {
        (&self).try_send_with_addr(msg, reply, sender)
    }

    #[inline]
    fn try_send_async_with_addr<M>(
        self,
        msg: M,
        reply: Option<RawReplyHandle>,
        sender: Option<crate::addr::Addr>,
    ) -> Result<(), (SendError<M>, Option<RawReplyHandle>)>
    where
        A: PackAsyncEnvelope<M>,
        M: Send + 'static,
    {
        (&self).try_send_async_with_addr(msg, reply, sender)
    }

    #[inline]
    fn try_send_local_async_with_addr<M>(
        self,
        msg: M,
        reply: Option<RawReplyHandle>,
        sender: Option<crate::addr::Addr>,
    ) -> Result<(), (SendError<M>, Option<RawReplyHandle>)>
    where
        A: PackLocalAsyncEnvelope<M>,
        M: Send + 'static,
    {
        (&self).try_send_local_async_with_addr(msg, reply, sender)
    }
}
impl<A: Actor> IntoTarget<A> for ActorRef<A> {}

/// Completion result delivered to `ActorSystem::begin_call` callbacks strictly
/// outside all runtime locks.
#[derive(Debug, PartialEq, Eq)]
pub enum CallCompletion<Ok, Reject = Infallible> {
    /// Target handler replied with business `Ok(val)`.
    Ok(Ok),
    /// Target handler returned business rejection `Err(reject)`.
    Rejected(Reject),
    /// Target failed before replying (`NoReply`, `TargetStopped`, `ProcessCrashed`, `Unresponsive`).
    Failed(CallFailure),
    /// Deadline elapsed before a reply arrived.
    Timeout,
}

/// Cancellation handle returned by [`ActorSystem::begin_call`](crate::system::ActorSystem::begin_call).
#[derive(Clone, Debug)]
pub struct CallHandle {
    canceled: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

impl CallHandle {
    #[inline]
    pub(crate) fn new(canceled: Arc<AtomicBool>, notify: Arc<Notify>) -> Self {
        Self { canceled, notify }
    }

    /// Cancels the in-flight `begin_call`, dropping its `CallFuture` (setting
    /// `CANCELED` on the underlying `RawCallSlot`) and suppressing callback invocation.
    pub fn cancel(&self) -> bool {
        if self.canceled.swap(true, Ordering::AcqRel) {
            false
        } else {
            self.notify.notify_waiters();
            true
        }
    }

    /// Returns `true` if [`Self::cancel`] has already been called.
    #[inline]
    pub fn is_canceled(&self) -> bool {
        self.canceled.load(Ordering::Acquire)
    }
}

#[inline]
pub(crate) fn capture_local_sender() -> Option<CompactSender> {
    current_actor_id_and_shard().map(|(id, shard)| CompactSender::LocalPid { id, shard })
}
