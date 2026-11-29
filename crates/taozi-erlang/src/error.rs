#![forbid(unsafe_code)]

//! Error types for [`taozi-erlang`](crate).

use erlang_dist::{DistError, EtfError};

/// Errors produced by [`ErlangBridge`](crate::ErlangBridge) exports and outbound BEAM calls.
#[derive(Debug, thiserror::Error)]
pub enum ErlangBridgeError {
    /// Underlying Erlang Distribution v6 transport / handshake / EPMD error.
    #[error(transparent)]
    Dist(#[from] DistError),
    /// ETF / `serde_etf` encoding or decoding error.
    #[error(transparent)]
    Etf(#[from] EtfError),
    /// Exported Erlang registered name is already in use on this bridge.
    #[error("Erlang registered name `{0}` is already exported")]
    AlreadyExported(String),
    /// Local actor target is not alive or could not be resolved.
    #[error("local taozi actor target is not alive")]
    TargetDead,
    /// Invalid Erlang atom name for process registration.
    #[error("invalid Erlang registered process name `{0}`")]
    InvalidRegName(String),
    /// Bridge is shutting down.
    #[error("Erlang bridge is shutting down")]
    ShuttingDown,
}
