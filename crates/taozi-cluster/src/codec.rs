#![forbid(unsafe_code)]

//! Explicit per-node [`CodecRegistry`] mapping `(WIRE_NAME, WIRE_VERSION)` to
//! typed `taozi` sync, async, and pinned local-async actor dispatch handlers.
//!
//! Strictly adheres to `DESIGN.md` redline #4: zero process-wide global
//! registries (`linkme`), enabling multiple isolated nodes with independent
//! schema versions inside one OS process.

use std::collections::HashMap;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Instant;

use serde::Serialize;
use serde::de::DeserializeOwned;
use taozi::wire::{FixedWidthWire, WireMessage};
use taozi::{
    Actor, ActorSystem, Addr, AsyncReplyOk, AsyncReplyReject, CallCompletion, CallHandle,
    Infallible, LocalAsyncReplyOk, LocalAsyncReplyReject, PackAsyncEnvelope, PackEnvelope,
    PackLocalAsyncEnvelope, Reply, ReplyOk, ReplyReject, SendError,
};

use crate::protocol::{WireCallFailure, WireReplyOutcome, decode_postcard_exact};

/// Trait implemented by actors that wish to bundle all of their remote message
/// registrations into a single [`CodecRegistry::register_actor`] call.
pub trait ClusterActor: Actor {
    /// Registers this actor's remote wire messages into `registry`.
    fn register_messages(registry: &mut CodecRegistry);
}

/// Immediate admission result of [`ErasedWireHandler::dispatch_call`].
pub enum InboundCallAdmit {
    /// Message was admitted non-blockingly into the local actor mailbox.
    Admitted(CallHandle),
    /// Admission or decoding failed immediately without entering the mailbox.
    Immediate(WireReplyOutcome),
}

/// Type-erased wire dispatch handler stored inside [`CodecRegistry`].
///
/// Users can also implement this trait directly (e.g. for `rkyv` zero-copy or
/// custom binary codecs) and register via [`CodecRegistry::register_raw`].
pub trait ErasedWireHandler: Send + Sync + 'static {
    /// Non-blocking fire-and-forget admission into `system`.
    ///
    /// # Errors
    ///
    /// Returns [`WireReplyOutcome`] describing why local admission or decode failed.
    fn dispatch_send(
        &self,
        system: &ActorSystem,
        target: &Addr,
        sender: Option<Addr>,
        payload: &[u8],
    ) -> Result<(), WireReplyOutcome>;

    /// Non-blocking request-response admission into `system` via `begin_call_*`.
    fn dispatch_call(
        &self,
        system: &ActorSystem,
        target: &Addr,
        sender: Option<Addr>,
        payload: &[u8],
        deadline: Option<Instant>,
        on_complete: Box<dyn FnOnce(WireReplyOutcome) + Send + 'static>,
    ) -> InboundCallAdmit;
}

/// Explicit per-node `(wire_name, version)` dispatch registry.
#[derive(Clone, Default)]
pub struct CodecRegistry {
    handlers: HashMap<(String, u16), Arc<dyn ErasedWireHandler>>,
}

impl std::fmt::Debug for CodecRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut keys: Vec<(&str, u16)> = self
            .handlers
            .keys()
            .map(|(name, ver)| (name.as_str(), *ver))
            .collect();
        keys.sort_unstable();
        f.debug_struct("CodecRegistry")
            .field("entries", &keys)
            .finish()
    }
}

impl CodecRegistry {
    /// Creates an empty [`CodecRegistry`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers all remote messages declared by [`ClusterActor`] `A`.
    pub fn register_actor<A: ClusterActor>(&mut self) -> &mut Self {
        A::register_messages(self);
        self
    }

    /// Registers a custom [`ErasedWireHandler`] (e.g. `rkyv` zero-copy codec).
    pub fn register_raw(
        &mut self,
        wire_name: impl Into<String>,
        version: u16,
        handler: Arc<dyn ErasedWireHandler>,
    ) -> &mut Self {
        self.handlers.insert((wire_name.into(), version), handler);
        self
    }

    /// Registers an infallible synchronous [`Message`](taozi::Message) handler
    /// (`ReplyReject<A, M> = taozi::Infallible`) using `postcard` v1 + [`FixedWidthWire`].
    pub fn register_message<A, M>(&mut self) -> &mut Self
    where
        A: PackEnvelope<M>,
        A::Reply: Reply<Reject = Infallible>,
        M: WireMessage + FixedWidthWire + DeserializeOwned,
        ReplyOk<A, M>: FixedWidthWire + Serialize,
    {
        self.register_raw(
            M::WIRE_NAME,
            M::WIRE_VERSION,
            Arc::new(SyncInfallibleHandler::<A, M>(PhantomData)),
        )
    }

    /// Registers a fallible synchronous [`Message`](taozi::Message) handler
    /// (`Result<ReplyOk<A, M>, ReplyReject<A, M>>`) using `postcard` v1 + [`FixedWidthWire`].
    pub fn register_fallible_message<A, M>(&mut self) -> &mut Self
    where
        A: PackEnvelope<M>,
        M: WireMessage + FixedWidthWire + DeserializeOwned,
        ReplyOk<A, M>: FixedWidthWire + Serialize,
        ReplyReject<A, M>: FixedWidthWire + Serialize,
    {
        self.register_raw(
            M::WIRE_NAME,
            M::WIRE_VERSION,
            Arc::new(SyncFallibleHandler::<A, M>(PhantomData)),
        )
    }

    /// Registers an infallible Tier A [`AsyncMessage`](taozi::AsyncMessage) handler.
    pub fn register_async_message<A, M>(&mut self) -> &mut Self
    where
        A: PackAsyncEnvelope<M>,
        A::Reply: Reply<Reject = Infallible>,
        M: WireMessage + FixedWidthWire + DeserializeOwned,
        AsyncReplyOk<A, M>: FixedWidthWire + Serialize,
    {
        self.register_raw(
            M::WIRE_NAME,
            M::WIRE_VERSION,
            Arc::new(AsyncInfallibleHandler::<A, M>(PhantomData)),
        )
    }

    /// Registers a fallible Tier A [`AsyncMessage`](taozi::AsyncMessage) handler.
    pub fn register_fallible_async_message<A, M>(&mut self) -> &mut Self
    where
        A: PackAsyncEnvelope<M>,
        M: WireMessage + FixedWidthWire + DeserializeOwned,
        AsyncReplyOk<A, M>: FixedWidthWire + Serialize,
        AsyncReplyReject<A, M>: FixedWidthWire + Serialize,
    {
        self.register_raw(
            M::WIRE_NAME,
            M::WIRE_VERSION,
            Arc::new(AsyncFallibleHandler::<A, M>(PhantomData)),
        )
    }

    /// Registers an infallible Tier B (`Pinned`, `!Send`)
    /// [`LocalAsyncMessage`](taozi::LocalAsyncMessage) handler.
    pub fn register_local_async_message<A, M>(&mut self) -> &mut Self
    where
        A: PackLocalAsyncEnvelope<M>,
        A::Reply: Reply<Reject = Infallible>,
        M: WireMessage + FixedWidthWire + DeserializeOwned,
        LocalAsyncReplyOk<A, M>: FixedWidthWire + Serialize,
    {
        self.register_raw(
            M::WIRE_NAME,
            M::WIRE_VERSION,
            Arc::new(LocalAsyncInfallibleHandler::<A, M>(PhantomData)),
        )
    }

    /// Registers a fallible Tier B (`Pinned`, `!Send`)
    /// [`LocalAsyncMessage`](taozi::LocalAsyncMessage) handler.
    pub fn register_fallible_local_async_message<A, M>(&mut self) -> &mut Self
    where
        A: PackLocalAsyncEnvelope<M>,
        M: WireMessage + FixedWidthWire + DeserializeOwned,
        LocalAsyncReplyOk<A, M>: FixedWidthWire + Serialize,
        LocalAsyncReplyReject<A, M>: FixedWidthWire + Serialize,
    {
        self.register_raw(
            M::WIRE_NAME,
            M::WIRE_VERSION,
            Arc::new(LocalAsyncFallibleHandler::<A, M>(PhantomData)),
        )
    }

    /// Looks up a handler by `(wire_name, version)`.
    #[inline]
    pub fn get(&self, wire_name: &str, version: u16) -> Option<&Arc<dyn ErasedWireHandler>> {
        self.handlers
            .get(&(wire_name.to_owned(), version))
    }

    /// Returns the number of registered wire message handlers.
    #[inline]
    pub fn len(&self) -> usize {
        self.handlers.len()
    }

    /// Returns `true` if no handlers are registered.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.handlers.is_empty()
    }
}

#[inline]
fn map_send_err<M>(err: &SendError<M>) -> WireReplyOutcome {
    match err {
        SendError::MailboxFull(_) => WireReplyOutcome::MailboxFull,
        SendError::Closed(_) => WireReplyOutcome::Closed,
        SendError::NotFound(_) => WireReplyOutcome::NotFound,
        SendError::SystemShutdown(_) => WireReplyOutcome::SystemShutdown,
    }
}

#[inline]
fn encode_ok_outcome<Ok: Serialize>(val: &Ok) -> WireReplyOutcome {
    match postcard::to_allocvec(val) {
        Ok(bytes) => WireReplyOutcome::Ok(bytes),
        Err(e) => WireReplyOutcome::DecodeError(format!("reply encode error: {e}")),
    }
}

#[inline]
fn encode_reject_outcome<Reject: Serialize>(rej: &Reject) -> WireReplyOutcome {
    match postcard::to_allocvec(rej) {
        Ok(bytes) => WireReplyOutcome::Rejected(bytes),
        Err(e) => WireReplyOutcome::DecodeError(format!("reject encode error: {e}")),
    }
}

fn map_infallible_completion<Ok: Serialize>(
    comp: CallCompletion<Ok, Infallible>,
) -> WireReplyOutcome {
    match comp {
        CallCompletion::Ok(val) => encode_ok_outcome(&val),
        CallCompletion::Rejected(never) => match never {},
        CallCompletion::Failed(f) => WireReplyOutcome::Failed(WireCallFailure::from(f)),
        CallCompletion::Timeout => WireReplyOutcome::Timeout,
    }
}

fn map_fallible_completion<Ok: Serialize, Reject: Serialize>(
    comp: CallCompletion<Ok, Reject>,
) -> WireReplyOutcome {
    match comp {
        CallCompletion::Ok(val) => encode_ok_outcome(&val),
        CallCompletion::Rejected(rej) => encode_reject_outcome(&rej),
        CallCompletion::Failed(f) => WireReplyOutcome::Failed(WireCallFailure::from(f)),
        CallCompletion::Timeout => WireReplyOutcome::Timeout,
    }
}

fn resolve_local_ref<A: Actor>(
    system: &ActorSystem,
    r: &taozi::Ref,
) -> Result<taozi::ActorRef<A>, WireReplyOutcome> {
    if r.node().is_some_and(|n| n != system.node_name()) {
        return Err(WireReplyOutcome::NotFound);
    }
    system
        .actor_ref::<A>(r.path())
        .map_err(|e| WireReplyOutcome::DecodeError(e.to_string()))
}

struct SyncInfallibleHandler<A, M>(PhantomData<fn() -> (A, M)>);

impl<A, M> ErasedWireHandler for SyncInfallibleHandler<A, M>
where
    A: PackEnvelope<M>,
    A::Reply: Reply<Reject = Infallible>,
    M: WireMessage + FixedWidthWire + DeserializeOwned,
    ReplyOk<A, M>: FixedWidthWire + Serialize,
{
    fn dispatch_send(
        &self,
        system: &ActorSystem,
        target: &Addr,
        sender: Option<Addr>,
        payload: &[u8],
    ) -> Result<(), WireReplyOutcome> {
        let msg: M = decode_postcard_exact(payload)
            .map_err(|e| WireReplyOutcome::DecodeError(e.to_string()))?;
        match target {
            Addr::Pid(pid) => {
                let Some(actor_pid) = system.resolve_pid::<A>(pid) else {
                    return Err(WireReplyOutcome::Closed);
                };
                system
                    .send_from(&actor_pid, msg, sender)
                    .map_err(|e| map_send_err(&e))
            }
            Addr::Ref(r) => {
                let actor_ref = resolve_local_ref::<A>(system, r)?;
                system
                    .send_from(&actor_ref, msg, sender)
                    .map_err(|e| map_send_err(&e))
            }
        }
    }

    fn dispatch_call(
        &self,
        system: &ActorSystem,
        target: &Addr,
        sender: Option<Addr>,
        payload: &[u8],
        deadline: Option<Instant>,
        on_complete: Box<dyn FnOnce(WireReplyOutcome) + Send + 'static>,
    ) -> InboundCallAdmit {
        let msg: M = match decode_postcard_exact(payload) {
            Ok(m) => m,
            Err(e) => return InboundCallAdmit::Immediate(WireReplyOutcome::DecodeError(e.to_string())),
        };
        let cb = move |comp: CallCompletion<ReplyOk<A, M>, Infallible>| {
            on_complete(map_infallible_completion(comp));
        };
        let res = match target {
            Addr::Pid(pid) => {
                let Some(actor_pid) = system.resolve_pid::<A>(pid) else {
                    return InboundCallAdmit::Immediate(WireReplyOutcome::Closed);
                };
                system.begin_call_from(&actor_pid, msg, sender, deadline, cb)
            }
            Addr::Ref(r) => match resolve_local_ref::<A>(system, r) {
                Ok(actor_ref) => system.begin_call_from(&actor_ref, msg, sender, deadline, cb),
                Err(outcome) => return InboundCallAdmit::Immediate(outcome),
            },
        };
        match res {
            Ok(handle) => InboundCallAdmit::Admitted(handle),
            Err(e) => InboundCallAdmit::Immediate(map_send_err(&e)),
        }
    }
}

struct SyncFallibleHandler<A, M>(PhantomData<fn() -> (A, M)>);

impl<A, M> ErasedWireHandler for SyncFallibleHandler<A, M>
where
    A: PackEnvelope<M>,
    M: WireMessage + FixedWidthWire + DeserializeOwned,
    ReplyOk<A, M>: FixedWidthWire + Serialize,
    ReplyReject<A, M>: FixedWidthWire + Serialize,
{
    fn dispatch_send(
        &self,
        system: &ActorSystem,
        target: &Addr,
        sender: Option<Addr>,
        payload: &[u8],
    ) -> Result<(), WireReplyOutcome> {
        let msg: M = decode_postcard_exact(payload)
            .map_err(|e| WireReplyOutcome::DecodeError(e.to_string()))?;
        match target {
            Addr::Pid(pid) => {
                let Some(actor_pid) = system.resolve_pid::<A>(pid) else {
                    return Err(WireReplyOutcome::Closed);
                };
                system
                    .send_from(&actor_pid, msg, sender)
                    .map_err(|e| map_send_err(&e))
            }
            Addr::Ref(r) => {
                let actor_ref = resolve_local_ref::<A>(system, r)?;
                system
                    .send_from(&actor_ref, msg, sender)
                    .map_err(|e| map_send_err(&e))
            }
        }
    }

    fn dispatch_call(
        &self,
        system: &ActorSystem,
        target: &Addr,
        sender: Option<Addr>,
        payload: &[u8],
        deadline: Option<Instant>,
        on_complete: Box<dyn FnOnce(WireReplyOutcome) + Send + 'static>,
    ) -> InboundCallAdmit {
        let msg: M = match decode_postcard_exact(payload) {
            Ok(m) => m,
            Err(e) => return InboundCallAdmit::Immediate(WireReplyOutcome::DecodeError(e.to_string())),
        };
        let cb = move |comp: CallCompletion<ReplyOk<A, M>, ReplyReject<A, M>>| {
            on_complete(map_fallible_completion(comp));
        };
        let res = match target {
            Addr::Pid(pid) => {
                let Some(actor_pid) = system.resolve_pid::<A>(pid) else {
                    return InboundCallAdmit::Immediate(WireReplyOutcome::Closed);
                };
                system.begin_call_from(&actor_pid, msg, sender, deadline, cb)
            }
            Addr::Ref(r) => match resolve_local_ref::<A>(system, r) {
                Ok(actor_ref) => system.begin_call_from(&actor_ref, msg, sender, deadline, cb),
                Err(outcome) => return InboundCallAdmit::Immediate(outcome),
            },
        };
        match res {
            Ok(handle) => InboundCallAdmit::Admitted(handle),
            Err(e) => InboundCallAdmit::Immediate(map_send_err(&e)),
        }
    }
}

struct AsyncInfallibleHandler<A, M>(PhantomData<fn() -> (A, M)>);

impl<A, M> ErasedWireHandler for AsyncInfallibleHandler<A, M>
where
    A: PackAsyncEnvelope<M>,
    A::Reply: Reply<Reject = Infallible>,
    M: WireMessage + FixedWidthWire + DeserializeOwned,
    AsyncReplyOk<A, M>: FixedWidthWire + Serialize,
{
    fn dispatch_send(
        &self,
        system: &ActorSystem,
        target: &Addr,
        sender: Option<Addr>,
        payload: &[u8],
    ) -> Result<(), WireReplyOutcome> {
        let msg: M = decode_postcard_exact(payload)
            .map_err(|e| WireReplyOutcome::DecodeError(e.to_string()))?;
        match target {
            Addr::Pid(pid) => {
                let Some(actor_pid) = system.resolve_pid::<A>(pid) else {
                    return Err(WireReplyOutcome::Closed);
                };
                system
                    .send_async_from(&actor_pid, msg, sender)
                    .map_err(|e| map_send_err(&e))
            }
            Addr::Ref(r) => {
                let actor_ref = resolve_local_ref::<A>(system, r)?;
                system
                    .send_async_from(&actor_ref, msg, sender)
                    .map_err(|e| map_send_err(&e))
            }
        }
    }

    fn dispatch_call(
        &self,
        system: &ActorSystem,
        target: &Addr,
        sender: Option<Addr>,
        payload: &[u8],
        deadline: Option<Instant>,
        on_complete: Box<dyn FnOnce(WireReplyOutcome) + Send + 'static>,
    ) -> InboundCallAdmit {
        let msg: M = match decode_postcard_exact(payload) {
            Ok(m) => m,
            Err(e) => return InboundCallAdmit::Immediate(WireReplyOutcome::DecodeError(e.to_string())),
        };
        let cb = move |comp: CallCompletion<AsyncReplyOk<A, M>, Infallible>| {
            on_complete(map_infallible_completion(comp));
        };
        let res = match target {
            Addr::Pid(pid) => {
                let Some(actor_pid) = system.resolve_pid::<A>(pid) else {
                    return InboundCallAdmit::Immediate(WireReplyOutcome::Closed);
                };
                system.begin_call_async_from(&actor_pid, msg, sender, deadline, cb)
            }
            Addr::Ref(r) => match resolve_local_ref::<A>(system, r) {
                Ok(actor_ref) => {
                    system.begin_call_async_from(&actor_ref, msg, sender, deadline, cb)
                }
                Err(outcome) => return InboundCallAdmit::Immediate(outcome),
            },
        };
        match res {
            Ok(handle) => InboundCallAdmit::Admitted(handle),
            Err(e) => InboundCallAdmit::Immediate(map_send_err(&e)),
        }
    }
}

struct AsyncFallibleHandler<A, M>(PhantomData<fn() -> (A, M)>);

impl<A, M> ErasedWireHandler for AsyncFallibleHandler<A, M>
where
    A: PackAsyncEnvelope<M>,
    M: WireMessage + FixedWidthWire + DeserializeOwned,
    AsyncReplyOk<A, M>: FixedWidthWire + Serialize,
    AsyncReplyReject<A, M>: FixedWidthWire + Serialize,
{
    fn dispatch_send(
        &self,
        system: &ActorSystem,
        target: &Addr,
        sender: Option<Addr>,
        payload: &[u8],
    ) -> Result<(), WireReplyOutcome> {
        let msg: M = decode_postcard_exact(payload)
            .map_err(|e| WireReplyOutcome::DecodeError(e.to_string()))?;
        match target {
            Addr::Pid(pid) => {
                let Some(actor_pid) = system.resolve_pid::<A>(pid) else {
                    return Err(WireReplyOutcome::Closed);
                };
                system
                    .send_async_from(&actor_pid, msg, sender)
                    .map_err(|e| map_send_err(&e))
            }
            Addr::Ref(r) => {
                let actor_ref = resolve_local_ref::<A>(system, r)?;
                system
                    .send_async_from(&actor_ref, msg, sender)
                    .map_err(|e| map_send_err(&e))
            }
        }
    }

    fn dispatch_call(
        &self,
        system: &ActorSystem,
        target: &Addr,
        sender: Option<Addr>,
        payload: &[u8],
        deadline: Option<Instant>,
        on_complete: Box<dyn FnOnce(WireReplyOutcome) + Send + 'static>,
    ) -> InboundCallAdmit {
        let msg: M = match decode_postcard_exact(payload) {
            Ok(m) => m,
            Err(e) => return InboundCallAdmit::Immediate(WireReplyOutcome::DecodeError(e.to_string())),
        };
        let cb = move |comp: CallCompletion<AsyncReplyOk<A, M>, AsyncReplyReject<A, M>>| {
            on_complete(map_fallible_completion(comp));
        };
        let res = match target {
            Addr::Pid(pid) => {
                let Some(actor_pid) = system.resolve_pid::<A>(pid) else {
                    return InboundCallAdmit::Immediate(WireReplyOutcome::Closed);
                };
                system.begin_call_async_from(&actor_pid, msg, sender, deadline, cb)
            }
            Addr::Ref(r) => match resolve_local_ref::<A>(system, r) {
                Ok(actor_ref) => {
                    system.begin_call_async_from(&actor_ref, msg, sender, deadline, cb)
                }
                Err(outcome) => return InboundCallAdmit::Immediate(outcome),
            },
        };
        match res {
            Ok(handle) => InboundCallAdmit::Admitted(handle),
            Err(e) => InboundCallAdmit::Immediate(map_send_err(&e)),
        }
    }
}

struct LocalAsyncInfallibleHandler<A, M>(PhantomData<fn() -> (A, M)>);

impl<A, M> ErasedWireHandler for LocalAsyncInfallibleHandler<A, M>
where
    A: PackLocalAsyncEnvelope<M>,
    A::Reply: Reply<Reject = Infallible>,
    M: WireMessage + FixedWidthWire + DeserializeOwned,
    LocalAsyncReplyOk<A, M>: FixedWidthWire + Serialize,
{
    fn dispatch_send(
        &self,
        system: &ActorSystem,
        target: &Addr,
        sender: Option<Addr>,
        payload: &[u8],
    ) -> Result<(), WireReplyOutcome> {
        let msg: M = decode_postcard_exact(payload)
            .map_err(|e| WireReplyOutcome::DecodeError(e.to_string()))?;
        match target {
            Addr::Pid(pid) => {
                let Some(actor_pid) = system.resolve_pid::<A>(pid) else {
                    return Err(WireReplyOutcome::Closed);
                };
                system
                    .send_local_async_from(&actor_pid, msg, sender)
                    .map_err(|e| map_send_err(&e))
            }
            Addr::Ref(r) => {
                let actor_ref = resolve_local_ref::<A>(system, r)?;
                system
                    .send_local_async_from(&actor_ref, msg, sender)
                    .map_err(|e| map_send_err(&e))
            }
        }
    }

    fn dispatch_call(
        &self,
        system: &ActorSystem,
        target: &Addr,
        sender: Option<Addr>,
        payload: &[u8],
        deadline: Option<Instant>,
        on_complete: Box<dyn FnOnce(WireReplyOutcome) + Send + 'static>,
    ) -> InboundCallAdmit {
        let msg: M = match decode_postcard_exact(payload) {
            Ok(m) => m,
            Err(e) => return InboundCallAdmit::Immediate(WireReplyOutcome::DecodeError(e.to_string())),
        };
        let cb = move |comp: CallCompletion<LocalAsyncReplyOk<A, M>, Infallible>| {
            on_complete(map_infallible_completion(comp));
        };
        let res = match target {
            Addr::Pid(pid) => {
                let Some(actor_pid) = system.resolve_pid::<A>(pid) else {
                    return InboundCallAdmit::Immediate(WireReplyOutcome::Closed);
                };
                system.begin_call_local_async_from(&actor_pid, msg, sender, deadline, cb)
            }
            Addr::Ref(r) => match resolve_local_ref::<A>(system, r) {
                Ok(actor_ref) => {
                    system.begin_call_local_async_from(&actor_ref, msg, sender, deadline, cb)
                }
                Err(outcome) => return InboundCallAdmit::Immediate(outcome),
            },
        };
        match res {
            Ok(handle) => InboundCallAdmit::Admitted(handle),
            Err(e) => InboundCallAdmit::Immediate(map_send_err(&e)),
        }
    }
}

struct LocalAsyncFallibleHandler<A, M>(PhantomData<fn() -> (A, M)>);

impl<A, M> ErasedWireHandler for LocalAsyncFallibleHandler<A, M>
where
    A: PackLocalAsyncEnvelope<M>,
    M: WireMessage + FixedWidthWire + DeserializeOwned,
    LocalAsyncReplyOk<A, M>: FixedWidthWire + Serialize,
    LocalAsyncReplyReject<A, M>: FixedWidthWire + Serialize,
{
    fn dispatch_send(
        &self,
        system: &ActorSystem,
        target: &Addr,
        sender: Option<Addr>,
        payload: &[u8],
    ) -> Result<(), WireReplyOutcome> {
        let msg: M = decode_postcard_exact(payload)
            .map_err(|e| WireReplyOutcome::DecodeError(e.to_string()))?;
        match target {
            Addr::Pid(pid) => {
                let Some(actor_pid) = system.resolve_pid::<A>(pid) else {
                    return Err(WireReplyOutcome::Closed);
                };
                system
                    .send_local_async_from(&actor_pid, msg, sender)
                    .map_err(|e| map_send_err(&e))
            }
            Addr::Ref(r) => {
                let actor_ref = resolve_local_ref::<A>(system, r)?;
                system
                    .send_local_async_from(&actor_ref, msg, sender)
                    .map_err(|e| map_send_err(&e))
            }
        }
    }

    fn dispatch_call(
        &self,
        system: &ActorSystem,
        target: &Addr,
        sender: Option<Addr>,
        payload: &[u8],
        deadline: Option<Instant>,
        on_complete: Box<dyn FnOnce(WireReplyOutcome) + Send + 'static>,
    ) -> InboundCallAdmit {
        let msg: M = match decode_postcard_exact(payload) {
            Ok(m) => m,
            Err(e) => return InboundCallAdmit::Immediate(WireReplyOutcome::DecodeError(e.to_string())),
        };
        let cb =
            move |comp: CallCompletion<LocalAsyncReplyOk<A, M>, LocalAsyncReplyReject<A, M>>| {
                on_complete(map_fallible_completion(comp));
            };
        let res = match target {
            Addr::Pid(pid) => {
                let Some(actor_pid) = system.resolve_pid::<A>(pid) else {
                    return InboundCallAdmit::Immediate(WireReplyOutcome::Closed);
                };
                system.begin_call_local_async_from(&actor_pid, msg, sender, deadline, cb)
            }
            Addr::Ref(r) => match resolve_local_ref::<A>(system, r) {
                Ok(actor_ref) => {
                    system.begin_call_local_async_from(&actor_ref, msg, sender, deadline, cb)
                }
                Err(outcome) => return InboundCallAdmit::Immediate(outcome),
            },
        };
        match res {
            Ok(handle) => InboundCallAdmit::Admitted(handle),
            Err(e) => InboundCallAdmit::Immediate(map_send_err(&e)),
        }
    }
}
