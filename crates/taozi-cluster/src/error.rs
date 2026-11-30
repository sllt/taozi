#![forbid(unsafe_code)]

//! Error types for `taozi-cluster`.

use taozi::{CallFailure, Infallible, NodeName, ParseNodeNameError, ParseRefError, SendError};

/// Errors produced when encoding or decoding wire frames and payloads.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum WireCodecError {
    /// Length prefix exceeded the configured maximum frame size.
    #[error("wire frame length {len} exceeds maximum allowed {max}")]
    FrameTooLarge { len: usize, max: usize },
    /// Frame or payload ended unexpectedly before all bytes were read.
    #[error("unexpected EOF while reading wire frame")]
    UnexpectedEof,
    /// Underlying `postcard` serialization or deserialization failed.
    #[error("postcard codec error: {0}")]
    Postcard(String),
    /// Decoded payload contained unexpected trailing bytes.
    #[error("wire payload contained {0} trailing byte(s)")]
    TrailingBytes(usize),
    /// Wire `NodeName` failed strict validation.
    #[error("invalid wire node name: {0}")]
    InvalidNodeName(#[from] ParseNodeNameError),
    /// Wire `Ref` failed strict `parse_ref` validation.
    #[error("invalid wire ref: {0}")]
    InvalidRef(#[from] ParseRefError),
    /// Wire `Pid` contained invalid `id == 0`.
    #[error("invalid wire pid: id must be non-zero")]
    InvalidPidId,
    /// Wire `Call` contained invalid `req_id == 0`.
    #[error("invalid wire call: req_id must be non-zero")]
    InvalidReqId,
    /// Wire metadata string (`wire_name` or reason) exceeded bounded length.
    #[error("wire string `{field}` length {len} exceeds maximum {max}")]
    StringTooLong {
        field: &'static str,
        len: usize,
        max: usize,
    },
    /// Wire protocol version mismatch during handshake.
    #[error("unsupported cluster protocol version {got} (expected {expected})")]
    UnsupportedProtocolVersion { expected: u16, got: u16 },
    /// Wire `Hello` frame had invalid `inbox_shards == 0`.
    #[error("invalid inbox_shards value {0} (must be 1..=64)")]
    InvalidInboxShards(u16),
    /// Unrecognized unidirectional stream kind discriminator byte.
    #[error("unknown unidirectional stream kind byte 0x{0:02x}")]
    UnknownStreamKind(u8),
    /// Handshake expected `ControlFrame::Hello` as the first frame.
    #[error("expected ControlFrame::Hello as first control frame")]
    ExpectedHello,
    /// Frame stream hit an I/O or QUIC transport error.
    #[error("stream transport I/O error: {0}")]
    Io(String),
}

/// Errors produced by [`ClusterDirectory`](crate::directory::ClusterDirectory) implementations.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DirectoryError {
    /// Underlying storage / RPC backend failed.
    #[error("cluster directory backend error: {0}")]
    Backend(String),
    /// Route or node metadata failed deserialization or validation.
    #[error("invalid cluster directory record: {0}")]
    InvalidRecord(String),
    /// Requested route exists as a tombstone and has no live owner.
    #[error("route `{path}` is tombstoned at epoch {epoch}")]
    Tombstoned { path: String, epoch: u64 },
}

/// Top-level cluster lifecycle, TLS, and transport errors.
#[derive(Debug, thiserror::Error)]
pub enum ClusterError {
    /// TLS / mTLS certificate or key configuration failed.
    #[error("mTLS 1.3 configuration error: {0}")]
    Tls(String),
    /// Failed to bind local UDP socket for QUIC endpoint.
    #[error("QUIC bind error: {0}")]
    Bind(String),
    /// Target node could not be resolved in [`ClusterDirectory`](crate::directory::ClusterDirectory).
    #[error("target node `{0}` not found in cluster directory")]
    NodeNotFound(NodeName),
    /// Target route could not be resolved in [`ClusterDirectory`](crate::directory::ClusterDirectory).
    #[error("target route `{0}` not found in cluster directory")]
    RouteNotFound(String),
    /// Failed to establish or maintain QUIC connection to peer.
    #[error("peer `{node}` unreachable: {detail}")]
    PeerUnreachable { node: NodeName, detail: String },
    /// Cluster directory operation failed.
    #[error(transparent)]
    Directory(#[from] DirectoryError),
    /// Wire encoding or decoding failed.
    #[error(transparent)]
    Codec(#[from] WireCodecError),
    /// Cluster node is shutting down or already stopped.
    #[error("cluster node is shutting down")]
    ShuttingDown,
    /// Outbound inbox shard queue is full (backpressure).
    #[error("outbound cluster inbox queue is full")]
    OutboundBackpressure,
}

/// Error returned by one-way remote [`ClusterNode::send`](crate::ClusterNode::send),
/// preserving ownership of `M` when rejected prior to wire transmission.
#[derive(thiserror::Error)]
pub enum ClusterSendError<M> {
    /// Local or remote enqueue failed cleanly before transmission.
    #[error(transparent)]
    Send(#[from] SendError<M>),
    /// Cluster transport, codec, or directory error (message returned).
    #[error("{error}")]
    Cluster {
        /// Underlying cluster error.
        error: ClusterError,
        /// Undelivered message returned to caller.
        msg: M,
    },
}

impl<M> std::fmt::Debug for ClusterSendError<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Send(e) => f.debug_tuple("Send").field(e).finish(),
            Self::Cluster { error, .. } => f
                .debug_struct("Cluster")
                .field("error", error)
                .finish_non_exhaustive(),
        }
    }
}

impl<M> ClusterSendError<M> {
    /// Extracts the undelivered message `M`.
    #[inline]
    pub fn into_inner(self) -> M {
        match self {
            Self::Send(e) => e.into_inner(),
            Self::Cluster { msg, .. } => msg,
        }
    }
}

/// Error returned by a remote request-response call.
#[derive(thiserror::Error)]
pub enum ClusterCallError<M, Reject = Infallible> {
    /// Request was rejected at admission (`MailboxFull`, `Closed`, `NotFound`, `SystemShutdown`).
    #[error("remote send error: {0}")]
    Send(SendError<M>),
    /// Remote handler returned an expected business rejection `Err(Reject)`.
    #[error("remote call rejected: {0:?}")]
    Rejected(Reject),
    /// Remote infrastructure failure (`NoReply`, `TargetStopped`, `ProcessCrashed`, `Unresponsive`).
    #[error(transparent)]
    Failed(#[from] CallFailure),
    /// Remote call exceeded its timeout deadline.
    #[error("remote call timed out")]
    Timeout,
    /// Remote node did not recognize `(wire_name, version)` in its `CodecRegistry`.
    #[error("remote node does not recognize wire message")]
    UnknownMessage,
    /// Remote node failed to decode the request payload or local failed to decode reply.
    #[error("remote codec error: {0}")]
    Codec(String),
    /// Underlying transport / peer disconnect / directory error.
    #[error(transparent)]
    Cluster(#[from] ClusterError),
}

impl<M, Reject: std::fmt::Debug> std::fmt::Debug for ClusterCallError<M, Reject> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Send(e) => f.debug_tuple("Send").field(e).finish(),
            Self::Rejected(r) => f.debug_tuple("Rejected").field(r).finish(),
            Self::Failed(fail) => f.debug_tuple("Failed").field(fail).finish(),
            Self::Timeout => f.write_str("Timeout"),
            Self::UnknownMessage => f.write_str("UnknownMessage"),
            Self::Codec(s) => f.debug_tuple("Codec").field(s).finish(),
            Self::Cluster(e) => f.debug_tuple("Cluster").field(e).finish(),
        }
    }
}

/// Untyped error returned by [`ClusterNode::call_raw`](crate::ClusterNode::call_raw).
#[derive(Debug, thiserror::Error)]
pub enum ClusterRawCallError {
    /// Remote target mailbox was full (non-blocking rejection).
    #[error("remote actor mailbox is full")]
    MailboxFull,
    /// Remote target actor was closed.
    #[error("remote actor is closed")]
    Closed,
    /// Remote target `Ref` path was not found.
    #[error("remote actor ref not found")]
    NotFound,
    /// Remote `ActorSystem` is shutting down.
    #[error("remote actor system is shutting down")]
    SystemShutdown,
    /// Remote handler returned a serialized business rejection payload.
    #[error("remote call rejected ({} bytes)", .0.len())]
    Rejected(Vec<u8>),
    /// Remote infrastructure failure.
    #[error(transparent)]
    Failed(#[from] CallFailure),
    /// Remote call timed out.
    #[error("remote call timed out")]
    Timeout,
    /// Remote node did not recognize `(wire_name, version)`.
    #[error("remote node does not recognize wire message")]
    UnknownMessage,
    /// Remote or local payload decode failed.
    #[error("remote codec error: {0}")]
    Decode(String),
    /// Underlying transport / peer disconnect / directory error.
    #[error(transparent)]
    Cluster(#[from] ClusterError),
}
