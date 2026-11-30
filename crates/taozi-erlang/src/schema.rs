#![forbid(unsafe_code)]

//! Zero-boilerplate `#[messages(erlang(export))]` schema auto-mapping AND custom
//! legacy [`ErlangSchema`] dispatch for both Tier A (`Shared`) and Tier B (`Pinned` `!Send`) actors.

use std::collections::HashMap;
use std::marker::PhantomData;
use std::sync::Arc;

use erlang_dist::{Term, from_tuple_args, to_term};
use serde::Serialize;
use serde::de::DeserializeOwned;
use taozi::wire::WireMessage;
use taozi::{
    Actor, ActorSystem, Addr, AsyncReplyOk, AsyncReplyReject, CallCompletion, CallFailure,
    CallHandle, LocalAsyncReplyOk, LocalAsyncReplyReject, PackAsyncEnvelope, PackEnvelope,
    PackLocalAsyncEnvelope, ReplyOk, ReplyReject, SendError,
};

/// Result of synchronous wire-order admission for an inbound `$gen_cast` or bare `!` message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ErlangCastOutcome {
    /// Enqueued into the target actor's mailbox in strict wire order.
    Enqueued,
    /// Target mailbox is full (handled by [`CastOverloadPolicy`](crate::CastOverloadPolicy)).
    MailboxFull,
    /// Target actor is closed, not found, or system is shutting down.
    TargetGone,
    /// Request tag did not match any registered Erlang handler.
    UnknownMessage,
    /// Request payload failed `serde_etf` deserialization.
    DecodeError(String),
}

/// Result of synchronous wire-order admission for an inbound `$gen_call`.
pub enum ErlangCallAdmit {
    /// Request was synchronously enqueued via `ActorSystem::begin_call*`; `on_reply`
    /// will fire outside all runtime locks when the actor settles the call.
    InFlight(CallHandle),
    /// Target physical incarnation was already closed/not found at admission time.
    /// Allows `ErlangBridge` to retry resolution once for `export_ref` before replying `{error, noproc}`.
    TargetClosed,
    /// Request settled immediately at admission (e.g. `{error, overloaded}`,
    /// `{error, unknown_message}`, `{error, {badarg, ...}}`, or custom sync shortcut).
    Immediate(Term),
}

/// Type-erased schema dispatcher stored by [`ErlangBridge`](crate::ErlangBridge).
///
/// Works identically for Tier A (`Send`) AND Tier B (`!Send`) actors without
/// ever storing or touching `A` across threads!
pub trait ErasedErlangSchema: Send + Sync + 'static {
    /// Synchronously admits an inbound `$gen_call` in wire order onto `target`.
    fn dispatch_call(
        &self,
        system: &ActorSystem,
        target: &Addr,
        sender: Option<Addr>,
        request: &Term,
        on_reply: Box<dyn FnOnce(Term) + Send + 'static>,
    ) -> ErlangCallAdmit;

    /// Synchronously admits an inbound `$gen_cast` or bare message in wire order onto `target`.
    fn dispatch_cast(
        &self,
        system: &ActorSystem,
        target: &Addr,
        sender: Option<Addr>,
        request: &Term,
    ) -> ErlangCastOutcome;
}

/// Typed custom Erlang protocol schema for legacy or hand-crafted Erlang terms.
///
/// Implement this directly when you need full control over non-standard Erlang
/// tuples/maps, or use [`ErlangRouter<A>`] / `#[messages(..., erlang(export))]`
/// for automatic zero-boilerplate mapping!
pub trait ErlangSchema<A: Actor>: Send + Sync + 'static {
    /// Dispatches an inbound `$gen_call` term onto `target` (`Addr::Pid` or `Addr::Ref`).
    fn handle_call(
        &self,
        system: &ActorSystem,
        target: &Addr,
        sender: Option<Addr>,
        request: &Term,
        on_reply: Box<dyn FnOnce(Term) + Send + 'static>,
    ) -> ErlangCallAdmit;

    /// Dispatches an inbound `$gen_cast` / bare `!` term onto `target`.
    fn handle_cast(
        &self,
        system: &ActorSystem,
        target: &Addr,
        sender: Option<Addr>,
        request: &Term,
    ) -> ErlangCastOutcome;
}

/// Adapter wrapping any typed [`ErlangSchema<A>`] into [`ErasedErlangSchema`].
pub(crate) struct TypedSchemaAdapter<A: Actor, S: ErlangSchema<A>> {
    inner: S,
    _marker: PhantomData<fn() -> A>,
}

impl<A: Actor, S: ErlangSchema<A>> TypedSchemaAdapter<A, S> {
    pub(crate) fn new(inner: S) -> Self {
        Self {
            inner,
            _marker: PhantomData,
        }
    }
}

impl<A: Actor, S: ErlangSchema<A>> ErasedErlangSchema for TypedSchemaAdapter<A, S> {
    fn dispatch_call(
        &self,
        system: &ActorSystem,
        target: &Addr,
        sender: Option<Addr>,
        request: &Term,
        on_reply: Box<dyn FnOnce(Term) + Send + 'static>,
    ) -> ErlangCallAdmit {
        self.inner
            .handle_call(system, target, sender, request, on_reply)
    }

    fn dispatch_cast(
        &self,
        system: &ActorSystem,
        target: &Addr,
        sender: Option<Addr>,
        request: &Term,
    ) -> ErlangCastOutcome {
        self.inner.handle_cast(system, target, sender, request)
    }
}

/// Trait automatically implemented by `#[messages(..., erlang(export))]` so an
/// Actor can be exported to BEAM with zero hand-written conversion code!
pub trait ErlangActor: Actor {
    /// Builds the [`ErlangRouter`] mapping Erlang atoms/tagged tuples to this actor's handlers.
    fn erlang_schema() -> ErlangRouter<Self>;
}

type CallDispatchFn = Arc<
    dyn Fn(
            &ActorSystem,
            &Addr,
            Option<Addr>,
            &[Term],
            Box<dyn FnOnce(Term) + Send + 'static>,
        ) -> ErlangCallAdmit
        + Send
        + Sync,
>;

type CastDispatchFn =
    Arc<dyn Fn(&ActorSystem, &Addr, Option<Addr>, &[Term]) -> ErlangCastOutcome + Send + Sync>;

type RawCallFn = Arc<
    dyn Fn(
            &ActorSystem,
            &Addr,
            Option<Addr>,
            &Term,
            Box<dyn FnOnce(Term) + Send + 'static>,
        ) -> ErlangCallAdmit
        + Send
        + Sync,
>;

type RawCastFn =
    Arc<dyn Fn(&ActorSystem, &Addr, Option<Addr>, &Term) -> ErlangCastOutcome + Send + Sync>;

struct TagEntry {
    call: CallDispatchFn,
    cast: CastDispatchFn,
}

/// Automatic zero-boilerplate Erlang `gen_server` message router for Actor `A`
/// (works for both Tier A `Send` and Tier B `!Send` actors!).
///
/// Maps:
/// - `atom_tag` -> 0-arg message struct (e.g. `depth` -> `Depth`)
/// - `{atom_tag, arg1, arg2, ...}` -> N-arg message struct (e.g. `{place_bid, 65000, 2}` -> `PlaceBid { price: 65000, qty: 2 }`)
/// - Replies:
///   - `#[message(erlang_reply = "raw")]`: returns `to_term(&ok)` directly
///   - Default unit `()`: returns `ok`
///   - Default non-unit `T` / `Result::Ok(T)`: returns `{ok, to_term(&ok)}`
///   - `Result::Err(Reject)`: returns `{error, to_term(&reject)}` (e.g. `{error, no_liquidity}`)
///   - Full mailbox: returns `{error, overloaded}` immediately without blocking!
pub struct ErlangRouter<A: Actor> {
    by_tag: HashMap<String, TagEntry>,
    raw_call: Option<RawCallFn>,
    raw_cast: Option<RawCastFn>,
    _marker: PhantomData<fn() -> A>,
}

impl<A: Actor> Default for ErlangRouter<A> {
    fn default() -> Self {
        Self::new()
    }
}

impl<A: Actor> ErlangRouter<A> {
    /// Creates an empty [`ErlangRouter`] for actor type `A`.
    pub fn new() -> Self {
        Self {
            by_tag: HashMap::new(),
            raw_call: None,
            raw_cast: None,
            _marker: PhantomData,
        }
    }

    /// Registers an infallible synchronous [`Message<M>`](taozi::Message) handler.
    pub fn register_sync<M>(&mut self) -> &mut Self
    where
        A: PackEnvelope<M>,
        M: WireMessage + DeserializeOwned + Send + 'static,
        ReplyOk<A, M>: Serialize,
    {
        let tag = resolve_tag::<M>();
        let raw_reply = M::ERLANG_REPLY_RAW;
        let call: CallDispatchFn = Arc::new(move |system, target, sender, args, on_reply| {
            let msg: M = match from_tuple_args(args) {
                Ok(m) => m,
                Err(e) => return ErlangCallAdmit::Immediate(badarg_term(&e.to_string())),
            };
            let res =
                dispatch_begin_call_sync::<A, M, _>(system, target, sender, msg, move |comp| {
                on_reply(encode_infallible_completion(comp, raw_reply));
            });
            map_admit_result(res)
        });
        let cast: CastDispatchFn = Arc::new(move |system, target, sender, args| {
            let msg: M = match from_tuple_args(args) {
                Ok(m) => m,
                Err(e) => return ErlangCastOutcome::DecodeError(e.to_string()),
            };
            map_send_result(&dispatch_send_sync::<A, M>(system, target, sender, msg))
        });
        self.by_tag.insert(tag, TagEntry { call, cast });
        self
    }

    /// Registers a fallible synchronous [`Message<M>`](taozi::Message) handler (`Reject: Serialize`).
    pub fn register_fallible_sync<M>(&mut self) -> &mut Self
    where
        A: PackEnvelope<M>,
        M: WireMessage + DeserializeOwned + Send + 'static,
        ReplyOk<A, M>: Serialize,
        ReplyReject<A, M>: Serialize,
    {
        let tag = resolve_tag::<M>();
        let raw_reply = M::ERLANG_REPLY_RAW;
        let call: CallDispatchFn = Arc::new(move |system, target, sender, args, on_reply| {
            let msg: M = match from_tuple_args(args) {
                Ok(m) => m,
                Err(e) => return ErlangCallAdmit::Immediate(badarg_term(&e.to_string())),
            };
            let res =
                dispatch_begin_call_sync::<A, M, _>(system, target, sender, msg, move |comp| {
                on_reply(encode_fallible_completion(comp, raw_reply));
            });
            map_admit_result(res)
        });
        let cast: CastDispatchFn = Arc::new(move |system, target, sender, args| {
            let msg: M = match from_tuple_args(args) {
                Ok(m) => m,
                Err(e) => return ErlangCastOutcome::DecodeError(e.to_string()),
            };
            map_send_result(&dispatch_send_sync::<A, M>(system, target, sender, msg))
        });
        self.by_tag.insert(tag, TagEntry { call, cast });
        self
    }

    /// Registers an infallible Tier A [`AsyncMessage<M>`](taozi::AsyncMessage) handler.
    pub fn register_async<M>(&mut self) -> &mut Self
    where
        A: PackAsyncEnvelope<M>,
        M: WireMessage + DeserializeOwned + Send + 'static,
        AsyncReplyOk<A, M>: Serialize,
    {
        let tag = resolve_tag::<M>();
        let raw_reply = M::ERLANG_REPLY_RAW;
        let call: CallDispatchFn = Arc::new(move |system, target, sender, args, on_reply| {
            let msg: M = match from_tuple_args(args) {
                Ok(m) => m,
                Err(e) => return ErlangCallAdmit::Immediate(badarg_term(&e.to_string())),
            };
            let res =
                dispatch_begin_call_async::<A, M, _>(system, target, sender, msg, move |comp| {
                on_reply(encode_infallible_completion(comp, raw_reply));
            });
            map_admit_result(res)
        });
        let cast: CastDispatchFn = Arc::new(move |system, target, sender, args| {
            let msg: M = match from_tuple_args(args) {
                Ok(m) => m,
                Err(e) => return ErlangCastOutcome::DecodeError(e.to_string()),
            };
            map_send_result(&dispatch_send_async::<A, M>(system, target, sender, msg))
        });
        self.by_tag.insert(tag, TagEntry { call, cast });
        self
    }

    /// Registers a fallible Tier A [`AsyncMessage<M>`](taozi::AsyncMessage) handler (`Reject: Serialize`).
    pub fn register_fallible_async<M>(&mut self) -> &mut Self
    where
        A: PackAsyncEnvelope<M>,
        M: WireMessage + DeserializeOwned + Send + 'static,
        AsyncReplyOk<A, M>: Serialize,
        AsyncReplyReject<A, M>: Serialize,
    {
        let tag = resolve_tag::<M>();
        let raw_reply = M::ERLANG_REPLY_RAW;
        let call: CallDispatchFn = Arc::new(move |system, target, sender, args, on_reply| {
            let msg: M = match from_tuple_args(args) {
                Ok(m) => m,
                Err(e) => return ErlangCallAdmit::Immediate(badarg_term(&e.to_string())),
            };
            let res =
                dispatch_begin_call_async::<A, M, _>(system, target, sender, msg, move |comp| {
                on_reply(encode_fallible_completion(comp, raw_reply));
            });
            map_admit_result(res)
        });
        let cast: CastDispatchFn = Arc::new(move |system, target, sender, args| {
            let msg: M = match from_tuple_args(args) {
                Ok(m) => m,
                Err(e) => return ErlangCastOutcome::DecodeError(e.to_string()),
            };
            map_send_result(&dispatch_send_async::<A, M>(system, target, sender, msg))
        });
        self.by_tag.insert(tag, TagEntry { call, cast });
        self
    }

    /// Registers an infallible Tier B `!Send` [`LocalAsyncMessage<M>`](taozi::LocalAsyncMessage) handler.
    pub fn register_local_async<M>(&mut self) -> &mut Self
    where
        A: PackLocalAsyncEnvelope<M>,
        M: WireMessage + DeserializeOwned + Send + 'static,
        LocalAsyncReplyOk<A, M>: Serialize,
    {
        let tag = resolve_tag::<M>();
        let raw_reply = M::ERLANG_REPLY_RAW;
        let call: CallDispatchFn = Arc::new(move |system, target, sender, args, on_reply| {
            let msg: M = match from_tuple_args(args) {
                Ok(m) => m,
                Err(e) => return ErlangCallAdmit::Immediate(badarg_term(&e.to_string())),
            };
            let res =
                dispatch_begin_call_local_async::<A, M, _>(system, target, sender, msg, move |comp| {
                    on_reply(encode_infallible_completion(comp, raw_reply));
                });
            map_admit_result(res)
        });
        let cast: CastDispatchFn = Arc::new(move |system, target, sender, args| {
            let msg: M = match from_tuple_args(args) {
                Ok(m) => m,
                Err(e) => return ErlangCastOutcome::DecodeError(e.to_string()),
            };
            map_send_result(&dispatch_send_local_async::<A, M>(system, target, sender, msg))
        });
        self.by_tag.insert(tag, TagEntry { call, cast });
        self
    }

    /// Registers a fallible Tier B `!Send` [`LocalAsyncMessage<M>`](taozi::LocalAsyncMessage) handler (`Reject: Serialize`).
    pub fn register_fallible_local_async<M>(&mut self) -> &mut Self
    where
        A: PackLocalAsyncEnvelope<M>,
        M: WireMessage + DeserializeOwned + Send + 'static,
        LocalAsyncReplyOk<A, M>: Serialize,
        LocalAsyncReplyReject<A, M>: Serialize,
    {
        let tag = resolve_tag::<M>();
        let raw_reply = M::ERLANG_REPLY_RAW;
        let call: CallDispatchFn = Arc::new(move |system, target, sender, args, on_reply| {
            let msg: M = match from_tuple_args(args) {
                Ok(m) => m,
                Err(e) => return ErlangCallAdmit::Immediate(badarg_term(&e.to_string())),
            };
            let res =
                dispatch_begin_call_local_async::<A, M, _>(system, target, sender, msg, move |comp| {
                    on_reply(encode_fallible_completion(comp, raw_reply));
                });
            map_admit_result(res)
        });
        let cast: CastDispatchFn = Arc::new(move |system, target, sender, args| {
            let msg: M = match from_tuple_args(args) {
                Ok(m) => m,
                Err(e) => return ErlangCastOutcome::DecodeError(e.to_string()),
            };
            map_send_result(&dispatch_send_local_async::<A, M>(system, target, sender, msg))
        });
        self.by_tag.insert(tag, TagEntry { call, cast });
        self
    }

    /// Installs a custom fallback handler for unmatched `$gen_call` terms (legacy Erlang protocol compat).
    pub fn with_raw_call_fallback<F>(&mut self, f: F) -> &mut Self
    where
        F: Fn(
                &ActorSystem,
                &Addr,
                Option<Addr>,
                &Term,
                Box<dyn FnOnce(Term) + Send + 'static>,
            ) -> ErlangCallAdmit
            + Send
            + Sync
            + 'static,
    {
        self.raw_call = Some(Arc::new(f));
        self
    }

    /// Installs a custom fallback handler for unmatched `$gen_cast` / bare `!` terms.
    pub fn with_raw_cast_fallback<F>(&mut self, f: F) -> &mut Self
    where
        F: Fn(&ActorSystem, &Addr, Option<Addr>, &Term) -> ErlangCastOutcome
            + Send
            + Sync
            + 'static,
    {
        self.raw_cast = Some(Arc::new(f));
        self
    }
}

impl<A: Actor> ErlangSchema<A> for ErlangRouter<A> {
    fn handle_call(
        &self,
        system: &ActorSystem,
        target: &Addr,
        sender: Option<Addr>,
        request: &Term,
        on_reply: Box<dyn FnOnce(Term) + Send + 'static>,
    ) -> ErlangCallAdmit {
        if let Some((tag, args)) = extract_erlang_tag_and_args(request)
            && let Some(entry) = self.by_tag.get(tag)
        {
            return (entry.call)(system, target, sender, args, on_reply);
        }
        if let Some(ref raw) = self.raw_call {
            return raw(system, target, sender, request, on_reply);
        }
        ErlangCallAdmit::Immediate(Term::Tuple(vec![
            Term::atom("error"),
            Term::atom("unknown_message"),
        ]))
    }

    fn handle_cast(
        &self,
        system: &ActorSystem,
        target: &Addr,
        sender: Option<Addr>,
        request: &Term,
    ) -> ErlangCastOutcome {
        if let Some((tag, args)) = extract_erlang_tag_and_args(request)
            && let Some(entry) = self.by_tag.get(tag)
        {
            return (entry.cast)(system, target, sender, args);
        }
        if let Some(ref raw) = self.raw_cast {
            return raw(system, target, sender, request);
        }
        ErlangCastOutcome::UnknownMessage
    }
}

fn resolve_tag<M: WireMessage>() -> String {
    if !M::ERLANG_TAG.is_empty() {
        return M::ERLANG_TAG.to_owned();
    }
    // Fallback: last segment after `::` or `.`, converted to snake_case.
    let base = M::WIRE_NAME
        .rsplit("::")
        .next()
        .unwrap_or(M::WIRE_NAME)
        .rsplit('.')
        .next()
        .unwrap_or(M::WIRE_NAME);
    erlang_dist::to_snake_case(base)
}

fn extract_erlang_tag_and_args(term: &Term) -> Option<(&str, &[Term])> {
    match term {
        Term::Atom(s) => Some((s.as_str(), &[])),
        Term::Tuple(elems) if !elems.is_empty() => {
            let tag = elems[0].as_atom()?;
            Some((tag, &elems[1..]))
        }
        _ => None,
    }
}

fn badarg_term(detail: &str) -> Term {
    Term::Tuple(vec![
        Term::atom("error"),
        Term::Tuple(vec![Term::atom("badarg"), Term::Binary(detail.as_bytes().to_vec())]),
    ])
}

fn call_failure_term(failure: CallFailure) -> Term {
    let reason = match failure {
        CallFailure::NoReply => "no_reply",
        CallFailure::TargetStopped => "noproc",
        CallFailure::ProcessCrashed => "crashed",
        CallFailure::Unresponsive => "unresponsive",
    };
    Term::Tuple(vec![Term::atom("error"), Term::atom(reason)])
}

fn encode_ok_term<Ok: Serialize + 'static>(val: &Ok, raw_reply: bool) -> Term {
    if !raw_reply && std::any::TypeId::of::<Ok>() == std::any::TypeId::of::<()>() {
        return Term::atom("ok");
    }
    match to_term(val) {
        Ok(encoded) => {
            if raw_reply {
                encoded
            } else {
                Term::Tuple(vec![Term::atom("ok"), encoded])
            }
        }
        Err(e) => Term::Tuple(vec![
            Term::atom("error"),
            Term::Tuple(vec![
                Term::atom("encode_error"),
                Term::Binary(e.to_string().as_bytes().to_vec()),
            ]),
        ]),
    }
}

fn encode_infallible_completion<Ok: Serialize + 'static, Reject>(
    comp: CallCompletion<Ok, Reject>,
    raw_reply: bool,
) -> Term {
    match comp {
        CallCompletion::Ok(val) => encode_ok_term(&val, raw_reply),
        CallCompletion::Rejected(_) => {
            Term::Tuple(vec![Term::atom("error"), Term::atom("rejected")])
        }
        CallCompletion::Failed(f) => call_failure_term(f),
        CallCompletion::Timeout => Term::Tuple(vec![Term::atom("error"), Term::atom("timeout")]),
    }
}

fn encode_fallible_completion<Ok: Serialize + 'static, Reject: Serialize>(
    comp: CallCompletion<Ok, Reject>,
    raw_reply: bool,
) -> Term {
    match comp {
        CallCompletion::Ok(val) => encode_ok_term(&val, raw_reply),
        CallCompletion::Rejected(rej) => match to_term(&rej) {
            Ok(t) => Term::Tuple(vec![Term::atom("error"), t]),
            Err(e) => Term::Tuple(vec![
                Term::atom("error"),
                Term::Tuple(vec![
                    Term::atom("encode_error"),
                    Term::Binary(e.to_string().as_bytes().to_vec()),
                ]),
            ]),
        },
        CallCompletion::Failed(f) => call_failure_term(f),
        CallCompletion::Timeout => Term::Tuple(vec![Term::atom("error"), Term::atom("timeout")]),
    }
}

fn map_admit_result<M>(res: Result<CallHandle, SendError<M>>) -> ErlangCallAdmit {
    match res {
        Ok(handle) => ErlangCallAdmit::InFlight(handle),
        Err(SendError::MailboxFull(_)) => ErlangCallAdmit::Immediate(Term::Tuple(vec![
            Term::atom("error"),
            Term::atom("overloaded"),
        ])),
        Err(SendError::Closed(_) | SendError::NotFound(_) | SendError::SystemShutdown(_)) => {
            ErlangCallAdmit::TargetClosed
        }
    }
}

fn map_send_result<M>(res: &Result<(), SendError<M>>) -> ErlangCastOutcome {
    match res {
        Ok(()) => ErlangCastOutcome::Enqueued,
        Err(SendError::MailboxFull(_)) => ErlangCastOutcome::MailboxFull,
        Err(SendError::Closed(_) | SendError::NotFound(_) | SendError::SystemShutdown(_)) => {
            ErlangCastOutcome::TargetGone
        }
    }
}

fn dispatch_send_sync<A, M>(
    system: &ActorSystem,
    target: &Addr,
    sender: Option<Addr>,
    msg: M,
) -> Result<(), SendError<M>>
where
    A: PackEnvelope<M>,
    M: Send + 'static,
{
    match target {
        Addr::Pid(pid) => match system.resolve_pid::<A>(pid) {
            Some(ap) => system.send_from(&ap, msg, sender),
            None => Err(SendError::Closed(msg)),
        },
        Addr::Ref(r) => match system.resolve_ref::<A>(r) {
            Some(ap) => system.send_from(&ap, msg, sender),
            None => Err(SendError::NotFound(msg)),
        },
    }
}

fn dispatch_send_async<A, M>(
    system: &ActorSystem,
    target: &Addr,
    sender: Option<Addr>,
    msg: M,
) -> Result<(), SendError<M>>
where
    A: PackAsyncEnvelope<M>,
    M: Send + 'static,
{
    match target {
        Addr::Pid(pid) => match system.resolve_pid::<A>(pid) {
            Some(ap) => system.send_async_from(&ap, msg, sender),
            None => Err(SendError::Closed(msg)),
        },
        Addr::Ref(r) => match system.resolve_ref::<A>(r) {
            Some(ap) => system.send_async_from(&ap, msg, sender),
            None => Err(SendError::NotFound(msg)),
        },
    }
}

fn dispatch_send_local_async<A, M>(
    system: &ActorSystem,
    target: &Addr,
    sender: Option<Addr>,
    msg: M,
) -> Result<(), SendError<M>>
where
    A: PackLocalAsyncEnvelope<M>,
    M: Send + 'static,
{
    match target {
        Addr::Pid(pid) => match system.resolve_pid::<A>(pid) {
            Some(ap) => system.send_local_async_from(&ap, msg, sender),
            None => Err(SendError::Closed(msg)),
        },
        Addr::Ref(r) => match system.resolve_ref::<A>(r) {
            Some(ap) => system.send_local_async_from(&ap, msg, sender),
            None => Err(SendError::NotFound(msg)),
        },
    }
}

fn dispatch_begin_call_sync<A, M, F>(
    system: &ActorSystem,
    target: &Addr,
    sender: Option<Addr>,
    msg: M,
    on_complete: F,
) -> Result<CallHandle, SendError<M>>
where
    A: PackEnvelope<M>,
    M: Send + 'static,
    F: FnOnce(CallCompletion<ReplyOk<A, M>, ReplyReject<A, M>>) + Send + 'static,
{
    match target {
        Addr::Pid(pid) => match system.resolve_pid::<A>(pid) {
            Some(ap) => system.begin_call_from(&ap, msg, sender, None, on_complete),
            None => Err(SendError::Closed(msg)),
        },
        Addr::Ref(r) => match system.resolve_ref::<A>(r) {
            Some(ap) => system.begin_call_from(&ap, msg, sender, None, on_complete),
            None => Err(SendError::NotFound(msg)),
        },
    }
}

fn dispatch_begin_call_async<A, M, F>(
    system: &ActorSystem,
    target: &Addr,
    sender: Option<Addr>,
    msg: M,
    on_complete: F,
) -> Result<CallHandle, SendError<M>>
where
    A: PackAsyncEnvelope<M>,
    M: Send + 'static,
    F: FnOnce(CallCompletion<AsyncReplyOk<A, M>, AsyncReplyReject<A, M>>) + Send + 'static,
{
    match target {
        Addr::Pid(pid) => match system.resolve_pid::<A>(pid) {
            Some(ap) => system.begin_call_async_from(&ap, msg, sender, None, on_complete),
            None => Err(SendError::Closed(msg)),
        },
        Addr::Ref(r) => match system.resolve_ref::<A>(r) {
            Some(ap) => system.begin_call_async_from(&ap, msg, sender, None, on_complete),
            None => Err(SendError::NotFound(msg)),
        },
    }
}

fn dispatch_begin_call_local_async<A, M, F>(
    system: &ActorSystem,
    target: &Addr,
    sender: Option<Addr>,
    msg: M,
    on_complete: F,
) -> Result<CallHandle, SendError<M>>
where
    A: PackLocalAsyncEnvelope<M>,
    M: Send + 'static,
    F: FnOnce(CallCompletion<LocalAsyncReplyOk<A, M>, LocalAsyncReplyReject<A, M>>)
        + Send
        + 'static,
{
    match target {
        Addr::Pid(pid) => match system.resolve_pid::<A>(pid) {
            Some(ap) => system.begin_call_local_async_from(&ap, msg, sender, None, on_complete),
            None => Err(SendError::Closed(msg)),
        },
        Addr::Ref(r) => match system.resolve_ref::<A>(r) {
            Some(ap) => system.begin_call_local_async_from(&ap, msg, sender, None, on_complete),
            None => Err(SendError::NotFound(msg)),
        },
    }
}
