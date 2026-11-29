#![forbid(unsafe_code)]

//! Native Erlang/OTP `gen_server` bidirectional bridge for `taozi` (`E1.2`).
//!
//! Exports ANY local Rust `taozi` actor — whether running in Tier A (`Shared`) or
//! Tier B (`Pinned` `!Send` holding `Rc<RefCell<...>>`) — as a transparent native
//! Erlang/OTP `gen_server` process with:
//! - Zero-boilerplate `#[messages(..., erlang(export))]` auto-mapping + custom [`ErlangSchema`]
//! - Dual export modes: [`ErlangBridge::export_pid`] (single incarnation) and
//!   [`ErlangBridge::export_ref`] (stable logical path surviving supervision restarts while
//!   binding `MONITOR_P`/`LINK` to the exact current physical `Pid`)
//! - Strict wire-order admission via `ActorSystem::begin_call*` (non-blocking network reader)
//! - Deterministic **`Reply-before-DOWN`** ordering barrier
//! - Configurable [`CastOverloadPolicy`] (`DropWithDeadLetter` / `StopActor`)
//! - Reentrant-safe [`ErlangCtxExt::request_erlang`] (via `ActorCtx::pipe`)
//!
//! # Example: Exporting a Tier B (`Pinned` `!Send`) Actor as an Erlang `gen_server`
//!
//! ```rust
//! use std::cell::RefCell;
//! use std::collections::HashMap;
//! use std::net::{IpAddr, Ipv4Addr, SocketAddr};
//! use std::rc::Rc;
//! use std::time::Duration;
//! use serde::{Deserialize, Serialize};
//! use taozi::prelude::*;
//! use taozi_erlang::{
//!     DistConfig, ErlangBridge, ErlangNode, ExportOptions, GenTarget, NodeDirectory, Term,
//! };
//!
//! #[derive(Actor)]
//! struct Counter {
//!     total: Rc<RefCell<u64>>,
//! }
//!
//! #[messages(erlang(export), derive(Serialize, Deserialize))]
//! impl Counter {
//!     #[message(erlang_reply = "raw")]
//!     pub fn add(&mut self, delta: u64) -> u64 {
//!         let mut t = self.total.borrow_mut();
//!         *t += delta;
//!         *t
//!     }
//! }
//!
//! # #[tokio::main(flavor = "multi_thread", worker_threads = 2)]
//! # async fn main() {
//! let dir = NodeDirectory::static_map(HashMap::new(), 1);
//! let sys = ActorSystem::try_builder("rust_doc").unwrap().pinned_shards(1).build();
//! let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
//!
//! let bridge = ErlangBridge::start(
//!     sys.clone(),
//!     DistConfig::new("rust@127.0.0.1", "secret", bind).with_directory(dir.clone()),
//! ).await.unwrap();
//! let (peer, _rx) = ErlangNode::start_with_channel(
//!     DistConfig::new("beam@127.0.0.1", "secret", bind).with_directory(dir.clone()),
//! ).await.unwrap();
//! dir.insert_static_peer(bridge.node_name(), bridge.local_addr());
//! dir.insert_static_peer(peer.node_name(), peer.local_addr());
//!
//! let pid = sys.spawn_pinned(
//!     ShardId(0),
//!     || Counter { total: Rc::new(RefCell::new(0)) },
//!     SpawnOptions::new().with_name("counter"),
//! ).await.unwrap();
//! bridge.export_pid("counter", &pid, ExportOptions::default()).unwrap();
//!
//! let reply = peer.gen_call(
//!     bridge.node_name(),
//!     GenTarget::Registered("counter".to_owned()),
//!     Term::Tuple(vec![Term::atom("add"), Term::FixInt(7)]),
//!     Duration::from_secs(2),
//! ).await.unwrap();
//! assert_eq!(reply, Term::FixInt(7));
//!
//! peer.shutdown().await;
//! bridge.shutdown().await;
//! sys.shutdown(Duration::from_secs(2)).await.unwrap();
//! # }
//! ```

pub mod bridge;
pub mod error;
pub mod ext;
pub mod schema;

pub use bridge::{
    CastOverloadPolicy, DeadLetterHook, ErlangBridge, ExportOptions, ExportedPid, ExportedRef,
};
pub use error::ErlangBridgeError;
pub use ext::ErlangCtxExt;
pub use schema::{
    ErasedErlangSchema, ErlangActor, ErlangCallAdmit, ErlangCastOutcome, ErlangRouter, ErlangSchema,
};

/// Re-exports from `erlang-dist` for ergonomic single-crate imports.
pub use erlang_dist::{
    DistConfig, DistError, DistTlsConfig, ErlPid, ErlPort, ErlRef, ErlangNode, EtfError,
    EtfLimits, GenTarget, NodeDirectory, ProcTarget, Term, from_term, from_tuple_args,
    to_tagged_tuple, to_term,
};
