#![forbid(unsafe_code)]

//! Non-blocking outbound BEAM RPC extension trait ([`ErlangCtxExt`]) built purely
//! on top of [`taozi::ActorCtx::pipe`].
//!
//! Keeps `taozi` core 100% Erlang-dependency-free while enabling reentrant
//! **`Rust Actor -> BEAM GenServer -> Rust Actor`** callback loops (on BOTH
//! Tier A `Shared` AND Tier B `Pinned` `!Send` actors!) with zero deadlock!

use std::time::Duration;

use erlang_dist::{GenTarget, Term, from_term, to_term};
use serde::Serialize;
use serde::de::DeserializeOwned;
use taozi::{Actor, ActorCtx, CapacityError, RequestId};

use crate::bridge::ErlangBridge;
use crate::error::ErlangBridgeError;

/// Extension trait adding non-blocking outbound BEAM `gen_server:call` to
/// [`ActorCtx<'_, A>`] (and automatically [`Context<'_, A, Ok, Reject>`](taozi::Context)
/// via `DerefMut`).
pub trait ErlangCtxExt<A: Actor> {
    /// Non-blockingly invokes a remote BEAM `gen_server:call` using [`ActorCtx::pipe`],
    /// delivering the decoded response back onto this actor's own thread/shard via
    /// its isolated `sys_queue`.
    ///
    /// Because the actor is NOT blocked while awaiting BEAM, the remote BEAM
    /// `gen_server` may freely call BACK into this exact Rust actor (even on a
    /// Tier B `!Send` pinned core!) without deadlocking!
    ///
    /// # Errors
    ///
    /// Returns [`CapacityError`] if this actor's bounded `max_inflight_requests`
    /// async quota is currently full.
    fn request_erlang<Req, Resp, F>(
        &mut self,
        bridge: &ErlangBridge,
        peer_node: impl Into<String>,
        target: GenTarget,
        request: Req,
        timeout: Duration,
        on_reply: F,
    ) -> Result<RequestId, CapacityError>
    where
        Req: Serialize + Send + 'static,
        Resp: DeserializeOwned + Send + 'static,
        F: FnOnce(&mut A, Result<Resp, ErlangBridgeError>, &mut ActorCtx<'_, A>) + Send + 'static;

    /// Raw [`Term`] variant of [`Self::request_erlang`] for arbitrary Erlang terms.
    ///
    /// # Errors
    ///
    /// Returns [`CapacityError`] if this actor's bounded `max_inflight_requests`
    /// async quota is currently full.
    fn request_erlang_term<F>(
        &mut self,
        bridge: &ErlangBridge,
        peer_node: impl Into<String>,
        target: GenTarget,
        request: Term,
        timeout: Duration,
        on_reply: F,
    ) -> Result<RequestId, CapacityError>
    where
        F: FnOnce(&mut A, Result<Term, ErlangBridgeError>, &mut ActorCtx<'_, A>) + Send + 'static;
}

impl<A: Actor> ErlangCtxExt<A> for ActorCtx<'_, A> {
    fn request_erlang<Req, Resp, F>(
        &mut self,
        bridge: &ErlangBridge,
        peer_node: impl Into<String>,
        target: GenTarget,
        request: Req,
        timeout: Duration,
        on_reply: F,
    ) -> Result<RequestId, CapacityError>
    where
        Req: Serialize + Send + 'static,
        Resp: DeserializeOwned + Send + 'static,
        F: FnOnce(&mut A, Result<Resp, ErlangBridgeError>, &mut ActorCtx<'_, A>) + Send + 'static,
    {
        let bridge = bridge.clone();
        let peer_node = peer_node.into();
        let fut = async move {
            let req_term = to_term(&request)?;
            let resp_term = bridge.gen_call(&peer_node, target, req_term, timeout).await?;
            let decoded: Resp = from_term(&resp_term)?;
            Ok(decoded)
        };
        self.pipe(fut, on_reply)
    }

    fn request_erlang_term<F>(
        &mut self,
        bridge: &ErlangBridge,
        peer_node: impl Into<String>,
        target: GenTarget,
        request: Term,
        timeout: Duration,
        on_reply: F,
    ) -> Result<RequestId, CapacityError>
    where
        F: FnOnce(&mut A, Result<Term, ErlangBridgeError>, &mut ActorCtx<'_, A>) + Send + 'static,
    {
        let bridge = bridge.clone();
        let peer_node = peer_node.into();
        let fut = async move { bridge.gen_call(&peer_node, target, request, timeout).await };
        self.pipe(fut, on_reply)
    }
}
