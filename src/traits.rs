#![forbid(unsafe_code)]

//! Core actor, message, async message, factory, signal, context, and envelope traits.

use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use crate::addr::{Addr, Pid, ShardId};
use crate::call::{RawReplyHandle, ReplyTicket};
use crate::error::{
    CallError, CallFailure, CapacityError, Infallible, SendError, SpawnError, StopReason,
};
use crate::handle::{ActorPid, IntoTarget};
use crate::mailbox::CompactSender;
use crate::process::ProcessRuntime;
use crate::reply::Reply;
use crate::supervision::Strategy;
use crate::system::SpawnOptions;
use crate::timer::TimerRef;

/// Opaque token identifying an in-flight `ctx.request` or `ctx.pipe` operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RequestId(pub u64);

/// Opaque token returned when monitoring a target [`Pid`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MonitorRef(pub u64);

/// Notification delivered when a monitored actor terminates or becomes unreachable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Down {
    /// Monitor token created by `ActorCtx::monitor`.
    pub monitor_ref: MonitorRef,
    /// Physical incarnation that terminated.
    pub pid: Pid,
    /// Reason for termination.
    pub reason: StopReason,
}

/// Notification delivered when a linked actor exits while `trap_exit` is enabled.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Exit {
    /// Physical incarnation that exited.
    pub pid: Pid,
    /// Reason for exit.
    pub reason: StopReason,
}

/// Lifecycle control signal delivered via [`Actor::on_signal`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Signal {
    /// Monitored target terminated or its hosting node became unreachable.
    Down(Down),
    /// Linked peer exited (delivered only when `trap_exit == true`).
    Exit(Exit),
}

/// Actor factory capable of constructing clean actor incarnations (supports
/// repeated invocation across supervision restarts).
pub trait Factory<A: Actor>: Send + 'static {
    /// Constructs a fresh actor instance.
    fn create(&mut self) -> A;
}

impl<A: Actor, F> Factory<A> for F
where
    F: FnMut() -> A + Send + 'static,
{
    #[inline]
    fn create(&mut self) -> A {
        self()
    }
}

/// Core actor behavior trait.
///
/// Notice that `Actor` deliberately does **not** require `Send`: both Tier A
/// (`Shared`, `A: Actor + Send`) and Tier B (`Pinned`, `A: Actor`, `!Send` allowed)
/// implement the exact same trait.
pub trait Actor: Sized + 'static {
    /// Envelope type stored in this actor's mailbox (`DynEnvelope<Self>` or a
    /// macro-generated closed monomorphic enum).
    type Envelope: Envelope<Self>;

    /// Unrecoverable process fault type that triggers supervision recovery.
    type Fault: std::fmt::Debug + Send + Sync + 'static;

    /// Returns a human-readable type name for diagnostics and logging.
    #[inline]
    fn name() -> &'static str {
        std::any::type_name::<Self>()
    }

    /// Invoked once when an incarnation starts.
    ///
    /// # Errors
    ///
    /// Returning `Err(fault)` fails initialization and aborts startup.
    fn on_start(&mut self, _ctx: &mut ActorCtx<'_, Self>) -> Result<(), Self::Fault> {
        Ok(())
    }

    /// Invoked on [`Signal::Down`] or [`Signal::Exit`].
    ///
    /// # Errors
    ///
    /// Returning `Err(fault)` terminates this incarnation with [`StopReason::Fault`].
    fn on_signal(
        &mut self,
        _sig: Signal,
        _ctx: &mut ActorCtx<'_, Self>,
    ) -> Result<(), Self::Fault> {
        Ok(())
    }

    /// Invoked during graceful or faulted shutdown after all children have stopped.
    ///
    /// **Never** called if the actor panicked and entered `Poisoned` state.
    fn on_stop(&mut self, _reason: &StopReason, _ctx: &mut ActorCtx<'_, Self>) {}

    /// Optional serial-boundary diagnostic state inspector (`O1.1`).
    ///
    /// Always executed strictly inside this actor's own turn (and on the owning
    /// Tier B pinned OS thread for `!Send` actors), never called on `Poisoned`
    /// instances. Return a JSON string representing the actor's live state, or
    /// `None` if state inspection is not implemented.
    fn inspect(&self) -> Option<String> {
        None
    }
}

/// Outcome returned when a handler needs explicit reply delegation (`defer`,
/// `try_forward`, or `fail`), or returned indirectly via [`Reply::into_outcome`].
#[must_use = "ReplyOutcome must be returned from message handler"]
#[derive(Debug, PartialEq, Eq)]
pub enum ReplyOutcome<Ok = (), Reject = Infallible> {
    /// Reply immediately with a business `Ok` or `Reject` result.
    Ready(Result<Ok, Reject>),
    /// Reply responsibility was deferred or forwarded (or the handler faulted).
    Delegated,
}

impl<Ok, Reject> ReplyOutcome<Ok, Reject> {
    /// Shorthand for `ReplyOutcome::Ready(Ok(val))`.
    #[inline]
    pub const fn ok(val: Ok) -> Self {
        Self::Ready(Ok(val))
    }

    /// Shorthand for `ReplyOutcome::Ready(Err(err))`.
    #[inline]
    pub const fn reject(err: Reject) -> Self {
        Self::Ready(Err(err))
    }
}

impl<Ok, Reject> From<Ok> for ReplyOutcome<Ok, Reject> {
    #[inline]
    fn from(val: Ok) -> Self {
        Self::Ready(Ok(val))
    }
}

impl<Ok, Reject> From<Result<Ok, Reject>> for ReplyOutcome<Ok, Reject> {
    #[inline]
    fn from(res: Result<Ok, Reject>) -> Self {
        Self::Ready(res)
    }
}

/// Internal per-turn state borrowed by [`ActorCtx`].
pub(crate) struct ActorCtxState<A: Actor> {
    pub(crate) pid: Pid,
    pub(crate) compact_sender: Option<CompactSender>,
    pub(crate) cached_sender: Option<Addr>,
    pub(crate) stop_requested: bool,
    pub(crate) fault: Option<A::Fault>,
    pub(crate) runtime: Option<Arc<dyn ProcessRuntime<A>>>,
}

impl<A: Actor> ActorCtxState<A> {
    #[inline]
    pub(crate) fn with_runtime(
        pid: Pid,
        compact_sender: Option<CompactSender>,
        runtime: Arc<dyn ProcessRuntime<A>>,
    ) -> Self {
        Self {
            pid,
            compact_sender,
            cached_sender: None,
            stop_requested: false,
            fault: None,
            runtime: Some(runtime),
        }
    }

    #[inline]
    #[cfg(test)]
    pub(crate) fn new(pid: Pid, sender: Option<Addr>) -> Self {
        Self {
            pid,
            compact_sender: None,
            cached_sender: sender,
            stop_requested: false,
            fault: None,
            runtime: None,
        }
    }

    #[inline]
    pub(crate) fn as_ctx(&mut self) -> ActorCtx<'_, A> {
        ActorCtx { state: self }
    }
}

/// Non-reply actor execution context shared across `on_start`, `on_signal`,
/// `on_stop`, async callbacks, and (via `DerefMut`) [`Context`].
pub struct ActorCtx<'a, A: Actor> {
    state: &'a mut ActorCtxState<A>,
}

impl<A: Actor> ActorCtx<'_, A> {
    /// Reborrows this context for a shorter lifetime without copying fields.
    #[inline]
    pub(crate) fn reborrow(&mut self) -> ActorCtx<'_, A> {
        ActorCtx {
            state: &mut *self.state,
        }
    }

    /// Returns the physical [`Pid`] of the current actor incarnation.
    #[inline]
    pub const fn pid(&self) -> &Pid {
        &self.state.pid
    }

    /// Returns a typed [`ActorPid`] handle pointing to this incarnation.
    ///
    /// # Panics
    ///
    /// Panics if called outside a live `ActorSystem` turn.
    #[inline]
    pub fn self_pid(&self) -> ActorPid<A> {
        self.state
            .runtime
            .as_ref()
            .expect("self_pid requires a live ActorSystem context")
            .self_pid()
    }

    /// Parses `path` and constructs a typed logical [`ActorRef<B>`](crate::handle::ActorRef)
    /// bound to this actor's [`ActorSystem`](crate::ActorSystem).
    ///
    /// # Errors
    ///
    /// Returns [`ParseRefError`](crate::error::ParseRefError) if `path` fails strict validation.
    ///
    /// # Panics
    ///
    /// Panics if called outside a live `ActorSystem` turn.
    pub fn actor_ref<B: Actor>(
        &self,
        path: &str,
    ) -> Result<crate::handle::ActorRef<B>, crate::error::ParseRefError> {
        let addr = crate::addr::parse_ref(path)?;
        let sys_weak = self
            .state
            .runtime
            .as_ref()
            .expect("ctx.actor_ref requires a live ActorSystem context")
            .system()
            .map_or_else(std::sync::Weak::new, |s| Arc::downgrade(&s));
        Ok(crate::handle::ActorRef::from_parts(addr, sys_weak))
    }

    /// Returns the pinned shard ID if this actor runs on Tier B (`Pinned`).
    #[inline]
    pub const fn shard(&self) -> Option<ShardId> {
        self.state.pid.shard
    }

    /// Returns the logical registered path of this actor, if any.
    #[inline]
    pub fn path(&self) -> Option<&str> {
        self.state.runtime.as_deref().and_then(ProcessRuntime::path)
    }

    /// Returns the parent [`Pid`] if this actor was spawned as a child.
    #[inline]
    pub fn parent(&self) -> Option<&Pid> {
        self.state
            .runtime
            .as_deref()
            .and_then(ProcessRuntime::parent)
    }

    /// Returns the address of the sender of the current message, lazily
    /// materializing `CompactSender` only on demand (zero-clone local fast path).
    #[inline]
    pub fn sender(&mut self) -> Option<&Addr> {
        if self.state.cached_sender.is_none()
            && let Some(compact) = self.state.compact_sender.as_ref()
        {
            let addr = compact.materialize(&self.state.pid.node, self.state.pid.boot_id);
            self.state.cached_sender = Some(addr);
        }
        self.state.cached_sender.as_ref()
    }

    /// Requests a graceful stop of the current actor incarnation.
    #[inline]
    pub fn stop(&mut self) {
        self.state.stop_requested = true;
    }

    /// Returns whether [`Self::stop`] has been requested.
    #[inline]
    pub const fn is_stopping(&self) -> bool {
        self.state.stop_requested
    }

    /// Initiates a non-blocking request to `target`, delivering `on_result` back
    /// onto this actor's isolated `sys_queue` once the reply arrives, fails, or times out.
    ///
    /// Automatically bound to this actor incarnation: if this actor stops or
    /// `cancel_request` is called first, the pending call is canceled cleanly.
    ///
    /// # Errors
    ///
    /// Returns [`SendError<M2>`] (preserving ownership of `msg`) if enqueueing
    /// to `target` fails or this actor's in-flight request quota is exhausted.
    ///
    /// # Panics
    ///
    /// Panics if invoked outside a live `ActorSystem` turn.
    pub fn request<B, M2, F>(
        &mut self,
        target: impl IntoTarget<B>,
        msg: M2,
        timeout: Option<Duration>,
        on_result: F,
    ) -> Result<RequestId, SendError<M2>>
    where
        B: PackEnvelope<M2>,
        M2: Send + 'static,
        F: FnOnce(&mut A, Result<ReplyOk<B, M2>, CallError<M2, ReplyReject<B, M2>>>, &mut ActorCtx<'_, A>)
            + Send
            + 'static,
    {
        let rt = self
            .state
            .runtime
            .as_ref()
            .expect("ctx.request requires a live ActorSystem context");
        crate::process::ctx_request(rt, &self.state.pid, target, msg, timeout, on_result)
    }

    /// Cancels an in-flight [`Self::request`] or [`Self::pipe`] operation.
    ///
    /// Returns `true` if the operation was still active and is now canceled.
    pub fn cancel_request(&mut self, id: RequestId) -> bool {
        self.state
            .runtime
            .as_ref()
            .is_some_and(|rt| rt.cancel_request(id))
    }

    /// Spawns an external `Future` bound to this actor incarnation and delivers
    /// its output via `on_complete` on this actor's isolated `sys_queue`.
    ///
    /// # Errors
    ///
    /// Returns [`CapacityError`] if `max_inflight_requests` has been reached.
    ///
    /// # Panics
    ///
    /// Panics if invoked outside a live `ActorSystem` turn.
    pub fn pipe<Fut, Out, F>(&mut self, fut: Fut, on_complete: F) -> Result<RequestId, CapacityError>
    where
        Fut: Future<Output = Out> + Send + 'static,
        Out: Send + 'static,
        F: FnOnce(&mut A, Out, &mut ActorCtx<'_, A>) + Send + 'static,
    {
        let rt = self
            .state
            .runtime
            .as_ref()
            .expect("ctx.pipe requires a live ActorSystem context");
        crate::process::ctx_pipe(rt, fut, on_complete)
    }

    /// Schedules a delayed message to `self` via the system's sharded `DelayQueue`.
    ///
    /// Bound to this incarnation; dropping the returned [`TimerRef`] detaches it.
    ///
    /// # Errors
    ///
    /// Returns [`SendError<M2>`] (returning ownership of `msg`) if the system is
    /// shutting down.
    ///
    /// # Panics
    ///
    /// Panics if invoked outside a live `ActorSystem` turn.
    pub fn send_after<M2>(&mut self, delay: Duration, msg: M2) -> Result<TimerRef, SendError<M2>>
    where
        A: PackEnvelope<M2>,
        M2: Send + 'static,
    {
        let rt = self
            .state
            .runtime
            .as_ref()
            .expect("ctx.send_after requires a live ActorSystem context");
        crate::process::ctx_send_after(rt.as_ref(), delay, msg)
    }

    /// Spawns a Tier A (`Shared`) child actor inline on the current turn stack
    /// (executing `C::on_start` inside a nested `SyncTurnGuard` with zero OS
    /// thread blocking — safe even under `tokio` `current_thread` runtimes).
    ///
    /// # Errors
    ///
    /// Returns [`SpawnError`] if the system is shutting down, the path is
    /// invalid/duplicated, or `C::on_start` fails or panics.
    ///
    /// # Panics
    ///
    /// Panics if invoked outside a live `ActorSystem` turn.
    #[allow(clippy::needless_pass_by_value)]
    pub fn spawn_child<C, F>(
        &mut self,
        factory: F,
        opts: SpawnOptions,
    ) -> Result<ActorPid<C>, SpawnError>
    where
        C: Actor + Send,
        F: Factory<C>,
    {
        let rt = self
            .state
            .runtime
            .as_ref()
            .expect("ctx.spawn_child requires a live ActorSystem context");
        crate::process::ctx_spawn_child(rt.as_ref(), factory, &opts)
    }

    /// Spawns a Tier B (`Pinned`) child actor onto `shard` without blocking the
    /// calling OS thread (allowing `C: !Send` while requiring `F: Factory<C>`).
    ///
    /// If already executing on `shard`, initializes inline inside a nested
    /// `SyncTurnGuard`. Otherwise pre-allocates the child's [`Pid`] and
    /// `PinnedInboxBridge` immediately so messages sent to the returned handle
    /// buffer in FIFO order until the target core completes `C::on_start`.
    ///
    /// # Errors
    ///
    /// Returns [`SpawnError`] if shutting down, `shard` is invalid, path is
    /// invalid/duplicated, or (when inline on the same shard) `C::on_start` fails.
    ///
    /// # Panics
    ///
    /// Panics if invoked outside a live `ActorSystem` turn.
    #[allow(clippy::needless_pass_by_value)]
    pub fn spawn_child_pinned<C, F>(
        &mut self,
        shard: ShardId,
        factory: F,
        opts: SpawnOptions,
    ) -> Result<ActorPid<C>, SpawnError>
    where
        C: Actor,
        F: Factory<C>,
    {
        let rt = self
            .state
            .runtime
            .as_ref()
            .expect("ctx.spawn_child_pinned requires a live ActorSystem context");
        crate::process::ctx_spawn_child_pinned(rt.as_ref(), shard, factory, &opts)
    }

    /// Spawns a Tier B (`Pinned`) `!Send` child actor inline on the **current**
    /// pinned shard thread.
    ///
    /// Unlike [`Self::spawn_child_pinned`], the factory closure does **not** need
    /// to be `Send`, permitting direct capture of same-core `Rc<RefCell<...>>` state.
    ///
    /// # Errors
    ///
    /// Returns [`SpawnError::NotPinnedThread`] if called from a Tier A (`Shared`)
    /// actor, or other [`SpawnError`] variants if path validation or `C::on_start` fails.
    ///
    /// # Panics
    ///
    /// Panics if invoked outside a live `ActorSystem` turn.
    #[allow(clippy::needless_pass_by_value)]
    pub fn spawn_child_local<C, F>(
        &mut self,
        factory: F,
        opts: SpawnOptions,
    ) -> Result<ActorPid<C>, SpawnError>
    where
        C: Actor,
        F: FnMut() -> C + 'static,
    {
        let rt = self
            .state
            .runtime
            .as_ref()
            .expect("ctx.spawn_child_local requires a live ActorSystem context");
        crate::process::ctx_spawn_child_local(rt.as_ref(), factory, &opts)
    }

    /// Configures this actor's child supervision strategy and sliding-window
    /// restart budget (`max_restarts` within `window`).
    ///
    /// # Panics
    ///
    /// Panics if invoked outside a live `ActorSystem` turn.
    pub fn set_strategy(&mut self, strategy: Strategy, max_restarts: usize, window: Duration) {
        let rt = self
            .state
            .runtime
            .as_ref()
            .expect("ctx.set_strategy requires a live ActorSystem context");
        rt.set_strategy(strategy, max_restarts, window);
    }

    /// Monitors `target` with a pre-reserved termination slot; when `target` exits
    /// (or if it has already exited), delivers [`Signal::Down`] via `Actor::on_signal`.
    ///
    /// # Errors
    ///
    /// Returns [`CapacityError`] if this actor's `max_monitors` quota is reached.
    ///
    /// # Panics
    ///
    /// Panics if invoked outside a live `ActorSystem` turn.
    pub fn monitor(&mut self, target: &Pid) -> Result<MonitorRef, CapacityError> {
        let rt = self
            .state
            .runtime
            .as_ref()
            .expect("ctx.monitor requires a live ActorSystem context");
        rt.monitor(target)
    }

    /// Cancels `mref` and synchronously flushes any unexecuted [`Signal::Down`]
    /// for `mref` from this actor's `sys_queue`.
    pub fn demonitor(&mut self, mref: MonitorRef) {
        if let Some(rt) = self.state.runtime.as_ref() {
            rt.demonitor(mref);
        }
    }

    /// Establishes a bidirectional link with `target`.
    ///
    /// If either actor exits abnormally, the peer terminates unless `trap_exit`
    /// is enabled (in which case it receives [`Signal::Exit`] via `Actor::on_signal`).
    ///
    /// # Errors
    ///
    /// Returns [`CapacityError`] if this actor's `max_links` quota is reached.
    ///
    /// # Panics
    ///
    /// Panics if invoked outside a live `ActorSystem` turn.
    pub fn link(&mut self, target: &Pid) -> Result<(), CapacityError> {
        let rt = self
            .state
            .runtime
            .as_ref()
            .expect("ctx.link requires a live ActorSystem context");
        rt.link(target)
    }

    /// Removes the bidirectional link with `target`.
    pub fn unlink(&mut self, target: &Pid) {
        if let Some(rt) = self.state.runtime.as_ref() {
            rt.unlink(target);
        }
    }

    /// Enables or disables trapping linked exit notifications as [`Signal::Exit`].
    pub fn set_trap_exit(&mut self, enabled: bool) {
        if let Some(rt) = self.state.runtime.as_ref() {
            rt.set_trap_exit(enabled);
        }
    }

    /// Returns whether this actor currently traps linked exits as [`Signal::Exit`].
    #[inline]
    pub fn is_trapping_exit(&self) -> bool {
        self.state
            .runtime
            .as_ref()
            .is_some_and(|rt| rt.is_trapping_exit())
    }

    #[inline]
    pub(crate) fn set_fault(&mut self, fault: A::Fault) {
        self.state.fault = Some(fault);
    }

    #[inline]
    pub(crate) fn take_fault(&mut self) -> Option<A::Fault> {
        self.state.fault.take()
    }
}

/// Return tuple of [`Context::defer`] and [`AsyncContext::defer`].
pub type DeferredReply<R> = (
    ReplyOutcome<<R as Reply>::Ok, <R as Reply>::Reject>,
    Option<ReplyTicket<<R as Reply>::Ok, <R as Reply>::Reject>>,
);

/// Per-message execution context passed to [`Message::handle`].
///
/// Dereferences mutably to [`ActorCtx`] and owns the optional typed
/// [`ReplyTicket`] for request-response `call` messages.
pub struct Context<'a, A: Actor, R: Reply = ()> {
    base: ActorCtx<'a, A>,
    ticket: Option<ReplyTicket<R::Ok, R::Reject>>,
}

impl<'a, A: Actor, R: Reply> Deref for Context<'a, A, R> {
    type Target = ActorCtx<'a, A>;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.base
    }
}

impl<A: Actor, R: Reply> DerefMut for Context<'_, A, R> {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.base
    }
}

impl<A: Actor, R: Reply> Context<'_, A, R> {
    /// Marks the current incarnation as faulted with an unrecoverable
    /// [`Actor::Fault`] and returns [`ReplyOutcome::Delegated`].
    #[inline]
    pub fn fail(&mut self, fault: A::Fault) -> ReplyOutcome<R::Ok, R::Reject> {
        self.base.set_fault(fault);
        ReplyOutcome::Delegated
    }

    /// Defers replying to this `call`, returning [`ReplyOutcome::Delegated`]
    /// alongside the optional [`ReplyTicket`] (`None` for one-way `send`).
    #[inline]
    pub fn defer(&mut self) -> DeferredReply<R> {
        (ReplyOutcome::Delegated, self.ticket.take())
    }

    /// Zero-allocation forwarding of the current message's reply responsibility
    /// to `target`.
    ///
    /// If enqueueing to `target` fails (e.g. `MailboxFull`), the reply ticket is
    /// **losslessly restored** back into `self` so the current handler can still
    /// reply or reject normally, and `Err(SendError<M2>)` returns ownership of `msg`.
    ///
    /// # Errors
    ///
    /// Returns [`SendError<M2>`] if `target` cannot accept `msg`.
    pub fn try_forward<B, M2>(
        &mut self,
        target: impl IntoTarget<B>,
        msg: M2,
    ) -> Result<ReplyOutcome<R::Ok, R::Reject>, SendError<M2>>
    where
        B: PackEnvelope<M2>,
        B::Reply: Reply<Ok = R::Ok, Reject = R::Reject>,
        M2: Send + 'static,
    {
        let raw_reply = self.ticket.take().map(ReplyTicket::into_raw);
        let sender = Some((self.base.state.pid.id, self.base.state.pid.shard));
        match target.try_send_with_reply(msg, raw_reply, sender) {
            Ok(()) => Ok(ReplyOutcome::Delegated),
            Err((err, returned_reply)) => {
                // Losslessly restore reply handle back into `self.ticket`!
                self.ticket = returned_reply.map(RawReplyHandle::into_ticket);
                Err(err)
            }
        }
    }

    /// Reborrows `self` as a compatible `Context<'_, A, R2>` sharing `(Ok, Reject)`
    /// while preserving unwind-safe ticket ownership. Used by `#[messages]`.
    #[doc(hidden)]
    #[inline]
    pub fn __reborrow_compatible<R2, Out>(
        &mut self,
        f: impl FnOnce(&mut Context<'_, A, R2>) -> Out,
    ) -> Out
    where
        R2: Reply<Ok = R::Ok, Reject = R::Reject>,
    {
        struct ReborrowGuard<'b, 'c, A: Actor, R: Reply, R2: Reply<Ok = R::Ok, Reject = R::Reject>> {
            orig_ticket: &'b mut Option<ReplyTicket<R::Ok, R::Reject>>,
            tmp: Context<'c, A, R2>,
        }

        impl<A: Actor, R: Reply, R2: Reply<Ok = R::Ok, Reject = R::Reject>> Drop
            for ReborrowGuard<'_, '_, A, R, R2>
        {
            #[inline]
            fn drop(&mut self) {
                *self.orig_ticket = self.tmp.ticket.take();
            }
        }

        let ticket = self.ticket.take();
        let mut guard = ReborrowGuard::<A, R, R2> {
            orig_ticket: &mut self.ticket,
            tmp: Context {
                base: self.base.reborrow(),
                ticket,
            },
        };
        f(&mut guard.tmp)
    }
}

/// Execution context passed to [`AsyncMessage::handle_async`] and
/// [`LocalAsyncMessage::handle_local_async`].
///
/// Checked out with ownership of the actor onto a Tokio task so asynchronous
/// handlers never block synchronous hot workers.
pub struct AsyncContext<A: Actor, R: Reply = ()> {
    pid: Pid,
    sender: Option<Addr>,
    stop_requested: bool,
    fault: Option<A::Fault>,
    ticket: Option<ReplyTicket<R::Ok, R::Reject>>,
    completed: bool,
}

/// Panic- and cancellation-safe reborrow guard for [`AsyncContext`].
#[doc(hidden)]
pub struct AsyncContextReborrow<'a, A: Actor, R: Reply, R2: Reply<Ok = R::Ok, Reject = R::Reject>> {
    outer: &'a mut AsyncContext<A, R>,
    inner: AsyncContext<A, R2>,
}

impl<A: Actor, R: Reply, R2: Reply<Ok = R::Ok, Reject = R::Reject>> Deref
    for AsyncContextReborrow<'_, A, R, R2>
{
    type Target = AsyncContext<A, R2>;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<A: Actor, R: Reply, R2: Reply<Ok = R::Ok, Reject = R::Reject>> DerefMut
    for AsyncContextReborrow<'_, A, R, R2>
{
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

impl<A: Actor, R: Reply, R2: Reply<Ok = R::Ok, Reject = R::Reject>> Drop
    for AsyncContextReborrow<'_, A, R, R2>
{
    #[inline]
    fn drop(&mut self) {
        self.inner.completed = true;
        if self.inner.stop_requested {
            self.outer.stop_requested = true;
        }
        if let Some(fault) = self.inner.fault.take() {
            self.outer.fault = Some(fault);
        }
        self.outer.ticket = self.inner.ticket.take();
    }
}

impl<A: Actor, R: Reply> AsyncContext<A, R> {
    #[inline]
    pub(crate) fn new(
        pid: Pid,
        sender: Option<Addr>,
        ticket: Option<ReplyTicket<R::Ok, R::Reject>>,
    ) -> Self {
        Self {
            pid,
            sender,
            stop_requested: false,
            fault: None,
            ticket,
            completed: false,
        }
    }

    /// Returns the physical [`Pid`] of the current actor incarnation.
    #[inline]
    pub const fn pid(&self) -> &Pid {
        &self.pid
    }

    /// Returns the sender address of this message, if available.
    #[inline]
    pub const fn sender(&self) -> Option<&Addr> {
        self.sender.as_ref()
    }

    /// Requests graceful termination after this async handler finishes.
    #[inline]
    pub fn stop(&mut self) {
        self.stop_requested = true;
    }

    /// Marks the actor as faulted and returns [`ReplyOutcome::Delegated`].
    #[inline]
    pub fn fail(&mut self, fault: A::Fault) -> ReplyOutcome<R::Ok, R::Reject> {
        self.fault = Some(fault);
        ReplyOutcome::Delegated
    }

    /// Defers replying, transferring the typed [`ReplyTicket`] to the caller.
    #[inline]
    pub fn defer(&mut self) -> DeferredReply<R> {
        (ReplyOutcome::Delegated, self.ticket.take())
    }

    /// Reborrows `self` as a compatible `AsyncContext<A, R2>` across `.await` points.
    #[doc(hidden)]
    #[inline]
    pub fn __reborrow_compatible<R2>(&mut self) -> AsyncContextReborrow<'_, A, R, R2>
    where
        R2: Reply<Ok = R::Ok, Reject = R::Reject>,
    {
        let inner = AsyncContext {
            pid: self.pid.clone(),
            sender: self.sender.clone(),
            stop_requested: false,
            fault: None,
            ticket: self.ticket.take(),
            completed: false,
        };
        AsyncContextReborrow { outer: self, inner }
    }

    #[inline]
    pub(crate) fn finish(
        mut self,
        out: ReplyOutcome<R::Ok, R::Reject>,
    ) -> (Result<(), A::Fault>, bool) {
        self.completed = true;
        if let Some(fault) = self.fault.take() {
            if let Some(ticket) = self.ticket.take() {
                ticket.fail(CallFailure::ProcessCrashed);
            }
            return (Err(fault), self.stop_requested);
        }
        if let (ReplyOutcome::Ready(res), Some(ticket)) = (out, self.ticket.take()) {
            ticket.complete(res);
        }
        // Any remaining ticket (Delegated without defer) drops here -> NoReply.
        (Ok(()), self.stop_requested)
    }
}

impl<A: Actor, R: Reply> Drop for AsyncContext<A, R> {
    fn drop(&mut self) {
        if !self.completed
            && let Some(ticket) = self.ticket.take()
        {
            // Dropped before `finish` (panic or canceled async task): report ProcessCrashed.
            ticket.into_raw().fail(CallFailure::ProcessCrashed);
        }
    }
}

/// Synchronous message handler contract.
///
/// Cross-actor messages always require `M: Send + 'static`.
pub trait Message<M: Send + 'static>: Actor {
    /// Reply returned to callers (e.g. `()`, `i64`, `String`, `Result<T, E>`,
    /// [`Val<T>`](crate::reply::Val), or [`ReplyOutcome<T, E>`]).
    type Reply: Reply;

    /// Handles a single message synchronously on the actor's turn.
    fn handle(&mut self, msg: M, ctx: &mut Context<'_, Self, Self::Reply>) -> Self::Reply;

    /// Dead-letter hook called when an unexecuted one-way message is drained on termination.
    ///
    /// `state` is `None` if the actor panicked and its poisoned state was already
    /// isolated and destroyed; otherwise `Some(&mut Self)`.
    fn on_undelivered(_state: Option<&mut Self>, _msg: M, _reason: &StopReason) {}
}

/// Success payload type (`Ok`) returned when `A` handles synchronous message `M`.
pub type ReplyOk<A, M> = <<A as Message<M>>::Reply as Reply>::Ok;

/// Business rejection type (`Reject`) returned when `A` handles synchronous message `M`.
pub type ReplyReject<A, M> = <<A as Message<M>>::Reply as Reply>::Reject;

/// Success payload type (`Ok`) returned when `A` handles asynchronous message `M`.
pub type AsyncReplyOk<A, M> = <<A as AsyncMessage<M>>::Reply as Reply>::Ok;

/// Business rejection type (`Reject`) returned when `A` handles asynchronous message `M`.
pub type AsyncReplyReject<A, M> = <<A as AsyncMessage<M>>::Reply as Reply>::Reject;

/// Success payload type (`Ok`) returned when `A` handles pinned local-async message `M`.
pub type LocalAsyncReplyOk<A, M> = <<A as LocalAsyncMessage<M>>::Reply as Reply>::Ok;

/// Business rejection type (`Reject`) returned when `A` handles pinned local-async message `M`.
pub type LocalAsyncReplyReject<A, M> = <<A as LocalAsyncMessage<M>>::Reply as Reply>::Reject;

/// Asynchronous message escape hatch for Tier A (`Shared`) actors (`Self: Send`).
///
/// Checked out onto a Tokio task with ownership of `Self`, ensuring async I/O
/// never blocks synchronous hot workers and requires zero self-referential `unsafe`.
pub trait AsyncMessage<M: Send + 'static>: Actor + Send {
    /// Reply returned to callers.
    type Reply: Reply;

    /// Handles a single message asynchronously.
    fn handle_async(
        &mut self,
        msg: M,
        ctx: &mut AsyncContext<Self, Self::Reply>,
    ) -> impl Future<Output = Self::Reply> + Send;
}

/// Asynchronous message escape hatch for Tier B (`Pinned`) actors (`Self` may be `!Send`).
///
/// Driven on the target pinned shard's `tokio::task::LocalSet`, permitting both
/// `!Send` actor state (e.g. `Rc<RefCell<...>>`) and `!Send` futures held across `.await`.
pub trait LocalAsyncMessage<M: Send + 'static>: Actor {
    /// Reply returned to callers.
    type Reply: Reply;

    /// Handles a single message asynchronously on the actor's pinned core `LocalSet`.
    fn handle_local_async(
        &mut self,
        msg: M,
        ctx: &mut AsyncContext<Self, Self::Reply>,
    ) -> impl Future<Output = Self::Reply>;
}

/// Output returned by an [`Envelope::dispatch_async`] or
/// [`Envelope::dispatch_local_async`] checkout future.
pub struct AsyncStepOutput<A: Actor> {
    /// Returned actor state ownership.
    pub actor: A,
    /// Handler fault result (`Ok(())` or `Err(fault)`).
    pub result: Result<(), A::Fault>,
    /// Whether `ctx.stop()` was invoked inside the async handler.
    pub stop_requested: bool,
}

/// Boxed `Send` future produced when checking out an async envelope onto Tokio.
pub type AsyncStepFuture<A> = Pin<Box<dyn Future<Output = AsyncStepOutput<A>> + Send>>;

/// Boxed `!Send` future produced when checking out a local-async envelope onto a pinned `LocalSet`.
pub type LocalAsyncStepFuture<A> = Pin<Box<dyn Future<Output = AsyncStepOutput<A>>>>;

/// Mailbox envelope dispatched onto an [`Actor`].
///
/// Reply handles are hoisted out of the envelope into parallel metadata so that
/// [`DynEnvelope`](crate::envelope::DynEnvelope) reserves all 24 inline SBO bytes
/// exclusively for the business message payload.
pub trait Envelope<A: Actor>: Send + Sized + 'static {
    /// Returns `true` if this envelope requires `Send` async checkout via [`Self::dispatch_async`].
    #[inline]
    fn is_async(&self) -> bool {
        false
    }

    /// Returns `true` if this envelope requires pinned `LocalSet` checkout via [`Self::dispatch_local_async`].
    #[inline]
    fn is_local_async(&self) -> bool {
        false
    }

    /// Executes this envelope synchronously against `actor`.
    ///
    /// # Errors
    ///
    /// Returns `Err(fault)` if the handler invoked `ctx.fail(fault)`.
    fn dispatch_sync(
        self,
        reply: Option<RawReplyHandle>,
        actor: &mut A,
        base: &mut ActorCtx<'_, A>,
    ) -> Result<(), A::Fault>;

    /// Executes a `Send` async envelope by taking ownership of `actor` inside the returned future.
    ///
    /// # Panics
    ///
    /// Panics if called when [`Self::is_async`] is `false`.
    fn dispatch_async(
        self,
        _reply: Option<RawReplyHandle>,
        _actor: A,
        _pid: Pid,
        _sender: Option<Addr>,
    ) -> AsyncStepFuture<A> {
        unreachable!("dispatch_async called on non-async envelope")
    }

    /// Executes a `!Send` local-async envelope on a pinned core `LocalSet`.
    ///
    /// # Panics
    ///
    /// Panics if called when [`Self::is_local_async`] is `false`.
    fn dispatch_local_async(
        self,
        _reply: Option<RawReplyHandle>,
        _actor: A,
        _pid: Pid,
        _sender: Option<Addr>,
    ) -> LocalAsyncStepFuture<A> {
        unreachable!("dispatch_local_async called on non-local-async envelope")
    }

    /// Notifies the message type's dead-letter hook when drained without execution.
    fn notify_undelivered(self, state: Option<&mut A>, reason: &StopReason);
}

/// Packs a concrete synchronous message `M` into `Self::Envelope`.
pub trait PackEnvelope<M: Send + 'static>: Message<M> {
    /// Packs `msg` into this actor's mailbox envelope.
    fn pack(msg: M) -> Self::Envelope;
}

/// Packs a concrete `Send` asynchronous message `M` into `Self::Envelope`.
pub trait PackAsyncEnvelope<M: Send + 'static>: AsyncMessage<M> {
    /// Packs an async `msg` into this actor's mailbox envelope.
    fn pack_async(msg: M) -> Self::Envelope;
}

/// Packs a concrete pinned `!Send` asynchronous message `M` into `Self::Envelope`.
pub trait PackLocalAsyncEnvelope<M: Send + 'static>: LocalAsyncMessage<M> {
    /// Packs a local-async `msg` into this actor's mailbox envelope.
    fn pack_local_async(msg: M) -> Self::Envelope;
}

/// Drives [`Message::handle`] with deterministic panic settlement for the
/// hoisted [`RawReplyHandle`].
///
/// # Errors
///
/// Returns `Err(fault)` if the handler called `ctx.fail(fault)`.
#[inline]
pub fn run_message<A, M>(
    msg: M,
    reply: Option<RawReplyHandle>,
    actor: &mut A,
    base: &mut ActorCtx<'_, A>,
) -> Result<(), A::Fault>
where
    A: Message<M>,
    M: Send + 'static,
{
    struct UnwindGuard<'a, A: Actor, R: Reply> {
        ctx: Context<'a, A, R>,
        completed: bool,
    }

    impl<A: Actor, R: Reply> Drop for UnwindGuard<'_, A, R> {
        fn drop(&mut self) {
            if !self.completed
                && let Some(ticket) = self.ctx.ticket.take()
            {
                // Handler panicked before returning: settle caller with ProcessCrashed
                // rather than letting RawReplyHandle::drop report NoReply.
                ticket.fail(CallFailure::ProcessCrashed);
            }
        }
    }

    let mut guard = UnwindGuard::<A, A::Reply> {
        ctx: Context {
            base: base.reborrow(),
            ticket: reply.map(RawReplyHandle::into_ticket),
        },
        completed: false,
    };

    let out = <A as Message<M>>::handle(actor, msg, &mut guard.ctx).into_outcome();
    guard.completed = true;

    if let Some(fault) = guard.ctx.base.take_fault() {
        if let Some(ticket) = guard.ctx.ticket.take() {
            ticket.fail(CallFailure::ProcessCrashed);
        }
        return Err(fault);
    }

    if let (ReplyOutcome::Ready(res), Some(ticket)) = (out, guard.ctx.ticket.take()) {
        ticket.complete(res);
    }
    // If `out` was `Delegated` without calling `ctx.defer()`, `ticket` taken above
    // drops immediately at the end of the `if let` -> settles `CallFailure::NoReply`.
    Ok(())
}

/// Wraps an owned `actor` inside an async checkout future so that if the user
/// async handler panics AND `A::drop` also panics during stack unwinding, the
/// destructor panic is caught before escaping `Drop` (preventing a double-panic
/// process abort on either Tier A workers or Tier B pinned threads).
pub(crate) struct PanicSafeActorDrop<A>(pub(crate) Option<A>);

impl<A> PanicSafeActorDrop<A> {
    #[inline]
    pub(crate) fn as_mut(&mut self) -> &mut A {
        self.0.as_mut().expect("actor still owned")
    }

    #[inline]
    pub(crate) fn take(mut self) -> A {
        self.0.take().expect("actor still owned")
    }
}

impl<A> Drop for PanicSafeActorDrop<A> {
    fn drop(&mut self) {
        if let Some(actor) = self.0.take() {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(actor)));
        }
    }
}

/// Drives [`AsyncMessage::handle_async`] by moving `actor` by value into a `Send`
/// future (zero self-referential `unsafe`).
pub fn run_async_message<A, M>(
    msg: M,
    reply: Option<RawReplyHandle>,
    actor: A,
    pid: Pid,
    sender: Option<Addr>,
) -> AsyncStepFuture<A>
where
    A: AsyncMessage<M>,
    M: Send + 'static,
{
    Box::pin(async move {
        let mut actor = PanicSafeActorDrop(Some(actor));
        let mut ctx =
            AsyncContext::<A, A::Reply>::new(pid, sender, reply.map(RawReplyHandle::into_ticket));
        let out = <A as AsyncMessage<M>>::handle_async(actor.as_mut(), msg, &mut ctx)
            .await
            .into_outcome();
        let (result, stop_requested) = ctx.finish(out);
        AsyncStepOutput {
            actor: actor.take(),
            result,
            stop_requested,
        }
    })
}

/// Drives [`LocalAsyncMessage::handle_local_async`] by moving `!Send` `actor`
/// by value into a `!Send` local future on a pinned core `LocalSet`.
pub fn run_local_async_message<A, M>(
    msg: M,
    reply: Option<RawReplyHandle>,
    actor: A,
    pid: Pid,
    sender: Option<Addr>,
) -> LocalAsyncStepFuture<A>
where
    A: LocalAsyncMessage<M>,
    M: Send + 'static,
{
    Box::pin(async move {
        let mut actor = PanicSafeActorDrop(Some(actor));
        let mut ctx = AsyncContext::<A, A::Reply>::new(
            pid,
            sender,
            reply.map(RawReplyHandle::into_ticket),
        );
        let out = <A as LocalAsyncMessage<M>>::handle_local_async(actor.as_mut(), msg, &mut ctx)
            .await
            .into_outcome();
        let (result, stop_requested) = ctx.finish(out);
        AsyncStepOutput {
            actor: actor.take(),
            result,
            stop_requested,
        }
    })
}
