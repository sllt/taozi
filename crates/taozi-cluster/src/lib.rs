#![forbid(unsafe_code)]

//! Pure-Rust distributed QUIC cluster layer for [`taozi`] (`C1.1`).
//!
//! - Transport: `quinn` QUIC + `rustls` mTLS 1.3 (ALPN `"taozi/1"`), zero TCP HOL blocking.
//! - 3-class streams:
//!   - Stream 0 (Bi-Directional Control): `Hello`, `Heartbeat`, remote `Monitor`/`Down`/`Link`/`Exit`,
//!     and watermarked `CancelFrame { canceled_req_id, min_inflight_req_id }`.
//!   - Streams `1..=K` (Unidirectional Sharded Inbox): deterministic `hash(target_addr) % K`
//!     (aligning with `Pid.shard`) with strictly non-blocking mailbox admission.
//!   - Reply Stream (Unidirectional Batched Reply): independent reply channel bypassing
//!     the caller's business mailbox.
//! - Explicit per-node [`CodecRegistry`] (`postcard` v1 + [`taozi::FixedWidthWire`], zero global singletons).
//! - Pluggable [`ClusterDirectory`] with built-in [`StaticDirectory`].
//!
//! # Example: Explicit Per-Node `CodecRegistry` & Deterministic Inbox Sharding
//!
//! ```rust
//! use serde::{Deserialize, Serialize};
//! use taozi::prelude::*;
//! use taozi_cluster::{ClusterActor, CodecRegistry, inbox_shard_for_target};
//!
//! #[derive(Actor)]
//! struct EchoActor;
//!
//! #[messages(remote, derive(Serialize, Deserialize))]
//! impl EchoActor {
//!     #[message(remote = "echo.ping", version = 1)]
//!     pub fn ping(&self, value: u64) -> u64 {
//!         value + 1
//!     }
//! }
//!
//! impl ClusterActor for EchoActor {
//!     fn register_messages(reg: &mut CodecRegistry) {
//!         reg.register_message::<Self, Ping>();
//!     }
//! }
//!
//! let mut registry = CodecRegistry::new();
//! registry.register_actor::<EchoActor>();
//!
//! let target = Addr::Ref(parse_ref("node://node_b/echo").unwrap());
//! let shard = inbox_shard_for_target(&target, 8);
//! assert!(shard < 8);
//! ```

pub mod cancel;
pub mod codec;
pub mod directory;
pub mod error;
pub mod node;
pub mod protocol;
pub mod tls;

pub use cancel::{CancelTombstones, DEFAULT_MAX_TOMBSTONES, InflightReqSet};
pub use codec::{ClusterActor, CodecRegistry, ErasedWireHandler, InboundCallAdmit};
pub use directory::{ClusterDirectory, DirFuture, RouteRecord, RouteState, StaticDirectory};
pub use error::{
    ClusterCallError, ClusterError, ClusterRawCallError, ClusterSendError, DirectoryError,
    WireCodecError,
};
pub use node::{
    ClusterConfig, ClusterNode, DEFAULT_INBOX_SHARDS, DEFAULT_MAX_PENDING_INBOX_PER_SHARD,
    DEFAULT_MAX_PENDING_REPLIES, MIN_HEARTBEAT_INTERVAL, MIN_IDLE_TIMEOUT, PeerCancelStats,
    RemotePid, RemoteRef,
};
pub use protocol::{
    CallReplyFrame, ControlFrame, DEFAULT_MAX_FRAME_BYTES, HARD_MAX_FRAME_BYTES, InboxFrame,
    MAX_INBOX_SHARDS, MAX_REASON_BYTES, MAX_REPLY_BATCH_LEN, MAX_WIRE_NAME_BYTES, PROTOCOL_VERSION,
    ReplyBatchFrame, STREAM_KIND_INBOX, STREAM_KIND_REPLY, WireAddr, WireCallFailure, WirePid,
    WireRef, WireReplyOutcome, WireStopReason, decode_framed_control, decode_framed_inbox,
    decode_framed_reply_batch, decode_postcard_exact, encode_frame, inbox_shard_for_target,
    split_framed_slice,
};
pub use tls::{
    ALPN_TAOZI_V1, ClusterTlsConfig, DEFAULT_CLUSTER_SERVER_NAME, NODE_URI_SAN_PREFIX,
    cert_der_authorizes_node,
};

#[cfg(any(test, feature = "test-pki"))]
pub use tls::TestClusterPki;
