#![forbid(unsafe_code)]

//! Error types for `taozi-etcd`.

use taozi::ParseRefError;
use taozi_cluster::{DirectoryError, RouteRecord};

/// Errors returned by [`EtcdDirectory`](crate::EtcdDirectory) and [`EtcdBackend`](crate::EtcdBackend).
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum EtcdError {
    /// Architectural redline violation: Lease MUST NEVER be attached to `/routes/`.
    #[error("forbidden operation: attaching a Lease to route key `{0}` is prohibited (DESIGN.md redline #5)")]
    ForbiddenLeaseOnRoute(String),
    /// Architectural redline violation: `/routes/` keys MUST NEVER be physically deleted.
    #[error("forbidden operation: physically deleting route key `{0}` is prohibited; write a RouteTombstone instead")]
    ForbiddenDeleteOnRoute(String),
    /// Route path failed strict `taozi::parse_ref` validation.
    #[error("invalid route path: {0}")]
    InvalidPath(#[from] ParseRefError),
    /// Attempted to claim a route that is currently [`RouteState::Active`](taozi_cluster::RouteState::Active).
    #[error("route `{}` is already active at epoch {}", current.path, current.epoch)]
    RouteAlreadyActive {
        /// Currently stored active route record.
        current: Box<RouteRecord>,
    },
    /// Route does not exist in etcd yet.
    #[error("route `{0}` not found")]
    RouteNotFound(String),
    /// Stale-epoch fencing rejection (prevents split-brain writes/releases after partition).
    #[error("fenced on route `{path}`: expected epoch {expected}, actual epoch {actual}")]
    Fenced {
        path: String,
        expected: u64,
        actual: u64,
    },
    /// Route is already tombstoned (not active).
    #[error("route `{path}` is already tombstoned at epoch {epoch}")]
    AlreadyTombstoned { path: String, epoch: u64 },
    /// Optimistic CAS transaction conflicted with a concurrent writer.
    #[error("CAS transaction conflict on route `{0}`")]
    CasConflict(String),
    /// Lease ID was not found or already expired.
    #[error("etcd lease {0} not found or expired")]
    LeaseNotFound(i64),
    /// Serialization or record decoding error.
    #[error("etcd record codec error: {0}")]
    Codec(String),
    /// Transport / HTTP / backend error.
    #[error("etcd backend error: {0}")]
    Backend(String),
}

impl From<EtcdError> for DirectoryError {
    fn from(err: EtcdError) -> Self {
        match err {
            EtcdError::Codec(s) => Self::InvalidRecord(s),
            EtcdError::AlreadyTombstoned { path, epoch } => Self::Tombstoned { path, epoch },
            other => Self::Backend(other.to_string()),
        }
    }
}
