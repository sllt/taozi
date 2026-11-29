#![forbid(unsafe_code)]

//! Pluggable [`ClusterDirectory`] trait and built-in zero-dependency [`StaticDirectory`].
//!
//! Supports both:
//! - Lightweight node-qualified routing (`"node://node_b/engine/book_0"`) via
//!   node address discovery (`/nodes/`).
//! - Strong-consistency global singleton routing (`"engine/book_0"`) via
//!   monotonic `Epoch` + `RouteTombstone` records (`/routes/`, implemented by
//!   `taozi-etcd`).

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, RwLock};

use serde::{Deserialize, Serialize};
use taozi::{NodeName, Pid, ShardId};

use crate::error::DirectoryError;

/// Boxed `Send` future returned by object-safe [`ClusterDirectory`] methods.
pub type DirFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, DirectoryError>> + Send + 'a>>;

/// Ownership state of a globally routed logical singleton `Ref`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RouteState {
    /// Route is currently owned by a live actor incarnation on `owner_node`.
    Active {
        /// Validated owning node name.
        owner_node: String,
        /// Per-boot 128-bit ID of the owning node incarnation.
        boot_id: [u8; 16],
        /// Local physical actor incarnation ID (`1..=u64::MAX`).
        pid_id: u64,
        /// Optional Tier B pinned shard hint.
        shard: Option<u16>,
    },
    /// Route was released or fenced and replaced by a tombstone (NEVER physically deleted!).
    Tombstone {
        /// Previous owning node name.
        prev_owner: String,
        /// Diagnostic reason for step-down / fencing.
        reason: String,
    },
}

/// Monotonically versioned singleton route entry stored under `/routes/<path>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteRecord {
    /// Logical validated actor path (e.g. `"engine/book_0"`).
    pub path: String,
    /// Strictly monotonically increasing fencing epoch (`>= 1`).
    pub epoch: u64,
    /// Current route ownership or tombstone state.
    pub state: RouteState,
}

impl RouteRecord {
    /// Extracts the active owning [`Pid`] if this route is [`RouteState::Active`].
    ///
    /// # Errors
    ///
    /// Returns [`DirectoryError::Tombstoned`] if the route is tombstoned, or
    /// [`DirectoryError::InvalidRecord`] if `owner_node` or `pid_id` is invalid.
    pub fn active_pid(&self) -> Result<Pid, DirectoryError> {
        match &self.state {
            RouteState::Active {
                owner_node,
                boot_id,
                pid_id,
                shard,
            } => {
                if *pid_id == 0 {
                    return Err(DirectoryError::InvalidRecord(String::from(
                        "route active pid_id must be non-zero",
                    )));
                }
                let node = NodeName::try_new(owner_node)
                    .map_err(|e| DirectoryError::InvalidRecord(e.to_string()))?;
                Ok(Pid::new(node, *boot_id, *pid_id, shard.map(ShardId)))
            }
            RouteState::Tombstone { .. } => Err(DirectoryError::Tombstoned {
                path: self.path.clone(),
                epoch: self.epoch,
            }),
        }
    }
}

/// Pluggable node discovery and global singleton route directory.
pub trait ClusterDirectory: Send + Sync + 'static {
    /// Registers or refreshes this node's reachable QUIC socket address.
    fn register_node<'a>(&'a self, node: &'a NodeName, addr: SocketAddr) -> DirFuture<'a, ()>;

    /// Removes this node's registration during graceful shutdown.
    fn unregister_node<'a>(&'a self, node: &'a NodeName) -> DirFuture<'a, ()>;

    /// Resolves a peer node name to its reachable QUIC socket address.
    fn resolve_node<'a>(&'a self, node: &'a NodeName) -> DirFuture<'a, Option<SocketAddr>>;

    /// Lists all currently known cluster nodes and their addresses.
    fn list_nodes(&self) -> DirFuture<'_, Vec<(NodeName, SocketAddr)>>;

    /// Resolves a global singleton logical path (e.g. `"engine/book_0"`) to its
    /// versioned [`RouteRecord`], if present.
    fn resolve_route<'a>(&'a self, _path: &'a str) -> DirFuture<'a, Option<RouteRecord>> {
        Box::pin(async { Ok(None) })
    }
}

/// Zero-external-dependency in-memory / seed-list [`ClusterDirectory`].
///
/// Can be shared across co-located in-process nodes (zero global singletons!)
/// or pre-populated with static peer seed addresses for multi-process clusters.
#[derive(Clone, Debug, Default)]
pub struct StaticDirectory {
    inner: Arc<RwLock<StaticDirInner>>,
}

#[derive(Debug, Default)]
struct StaticDirInner {
    nodes: HashMap<NodeName, SocketAddr>,
    routes: HashMap<String, RouteRecord>,
}

impl StaticDirectory {
    /// Creates an empty [`StaticDirectory`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts or updates a node's socket address synchronously.
    pub fn insert_node(&self, node: NodeName, addr: SocketAddr) {
        let mut guard = self
            .inner
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.nodes.insert(node, addr);
    }

    /// Removes a node synchronously.
    pub fn remove_node(&self, node: &NodeName) -> Option<SocketAddr> {
        let mut guard = self
            .inner
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.nodes.remove(node)
    }

    /// Inserts or updates a static singleton [`RouteRecord`] synchronously.
    pub fn set_route(&self, record: RouteRecord) {
        let mut guard = self
            .inner
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.routes.insert(record.path.clone(), record);
    }
}

impl ClusterDirectory for StaticDirectory {
    fn register_node<'a>(&'a self, node: &'a NodeName, addr: SocketAddr) -> DirFuture<'a, ()> {
        self.insert_node(node.clone(), addr);
        Box::pin(async { Ok(()) })
    }

    fn unregister_node<'a>(&'a self, node: &'a NodeName) -> DirFuture<'a, ()> {
        let _ = self.remove_node(node);
        Box::pin(async { Ok(()) })
    }

    fn resolve_node<'a>(&'a self, node: &'a NodeName) -> DirFuture<'a, Option<SocketAddr>> {
        let addr = {
            let guard = self
                .inner
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.nodes.get(node).copied()
        };
        Box::pin(async move { Ok(addr) })
    }

    fn list_nodes(&self) -> DirFuture<'_, Vec<(NodeName, SocketAddr)>> {
        let out = {
            let guard = self
                .inner
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard
                .nodes
                .iter()
                .map(|(k, v)| (k.clone(), *v))
                .collect::<Vec<_>>()
        };
        Box::pin(async move { Ok(out) })
    }

    fn resolve_route<'a>(&'a self, path: &'a str) -> DirFuture<'a, Option<RouteRecord>> {
        let rec = {
            let guard = self
                .inner
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.routes.get(path).cloned()
        };
        Box::pin(async move { Ok(rec) })
    }
}
