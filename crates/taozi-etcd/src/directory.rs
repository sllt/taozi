#![forbid(unsafe_code)]

//! Strong-consistency anti-split-brain [`EtcdDirectory`] implementing
//! [`taozi_cluster::ClusterDirectory`] (`C1.2`).
//!
//! Strictly enforces `DESIGN.md` §6 and redline #5:
//! - **`<prefix>/nodes/<node_name>`**: ephemeral node address discovery ALWAYS
//!   backed by an etcd Lease + background keepalive loop (with lost-wakeup-free
//!   `watch` stop signals, per-node registration serialization, and automatic
//!   keepalive teardown on final [`EtcdDirectory`] drop).
//! - **`<prefix>/routes/<path>`**: global singleton logical `Ref` ownership
//!   table using **NON-Lease CAS transactions + strictly monotonic `Epoch` +
//!   `RouteTombstone`**. NEVER attaches a Lease and NEVER physically deletes a
//!   route key, eliminating dual-active split-brain on network jitter!

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use taozi::{NodeName, Pid, Ref};
use taozi_cluster::{ClusterDirectory, DirFuture, DirectoryError, RouteRecord, RouteState};
use tokio::sync::watch;

use crate::backend::{CompareTarget, EtcdBackend};
use crate::error::EtcdError;

/// Default keyspace prefix inside etcd.
pub const DEFAULT_ETCD_PREFIX: &str = "/taozi";

/// Default node discovery Lease TTL in seconds.
pub const DEFAULT_NODE_LEASE_TTL_SECS: i64 = 10;

/// Minimum permitted Lease keepalive interval (prevents `interval(ZERO)` panic).
pub const MIN_KEEPALIVE_INTERVAL: Duration = Duration::from_millis(10);

/// Configuration for [`EtcdDirectory`].
#[derive(Clone, Debug)]
pub struct EtcdConfig {
    /// Normalized keyspace prefix (default: `"/taozi"`; root `"/"` normalizes to `""`).
    pub prefix: String,
    /// Lease TTL in seconds for `/nodes/<node_name>` registrations (default: 10s).
    pub node_lease_ttl_secs: i64,
    /// Interval between Lease keepalive heartbeats (clamped `>= 10ms`, default: 3s).
    pub keepalive_interval: Duration,
}

impl Default for EtcdConfig {
    fn default() -> Self {
        Self {
            prefix: String::from(DEFAULT_ETCD_PREFIX),
            node_lease_ttl_secs: DEFAULT_NODE_LEASE_TTL_SECS,
            keepalive_interval: Duration::from_secs(3),
        }
    }
}

impl EtcdConfig {
    /// Creates an [`EtcdConfig`] with a custom keyspace prefix.
    ///
    /// Normalizes `"/"` or `""` to `""` so keys are `"/nodes/..."` and `"/routes/..."`
    /// without double slashes.
    pub fn with_prefix(prefix: impl Into<String>) -> Self {
        let mut p = prefix.into();
        while p.ends_with('/') {
            p.pop();
        }
        if !p.is_empty() && !p.starts_with('/') {
            p.insert(0, '/');
        }
        Self {
            prefix: p,
            ..Self::default()
        }
    }

    /// Sets the Lease TTL (in seconds) for `/nodes/` registrations.
    #[must_use]
    pub fn with_node_lease_ttl_secs(mut self, ttl_secs: i64) -> Self {
        let ttl = ttl_secs.max(1);
        self.node_lease_ttl_secs = ttl;
        let interval = u64::try_from((ttl / 3).max(1)).unwrap_or(1);
        self.keepalive_interval = Duration::from_secs(interval);
        self
    }

    /// Overrides the background Lease keepalive interval (clamped `>= 10ms`).
    #[must_use]
    pub fn with_keepalive_interval(mut self, interval: Duration) -> Self {
        self.keepalive_interval = interval.max(MIN_KEEPALIVE_INTERVAL);
        self
    }
}

#[derive(Serialize, Deserialize)]
struct NodeRecord {
    node: String,
    addr: SocketAddr,
}

struct ActiveNodeLease {
    lease_id: i64,
    stop_tx: watch::Sender<bool>,
}

struct EtcdDirectoryInner {
    backend: Arc<dyn EtcdBackend>,
    config: EtcdConfig,
    active_leases: Mutex<HashMap<NodeName, ActiveNodeLease>>,
    node_op_locks: Mutex<HashMap<NodeName, Arc<tokio::sync::Mutex<()>>>>,
}

impl Drop for EtcdDirectoryInner {
    fn drop(&mut self) {
        // Automatically stop all background keepalive tasks when the final
        // `EtcdDirectory` handle drops (even if `.shutdown().await` wasn't called!).
        let leases: Vec<ActiveNodeLease> = {
            let mut guard = self
                .active_leases
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.drain().map(|(_, v)| v).collect()
        };
        for lease in leases {
            let _ = lease.stop_tx.send(true);
        }
    }
}

impl EtcdDirectoryInner {
    fn node_lock_for(&self, node: &NodeName) -> Arc<tokio::sync::Mutex<()>> {
        let mut guard = self
            .node_op_locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Arc::clone(
            guard
                .entry(node.clone())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    fn prune_node_lock(&self, node: &NodeName, lock_arc: &Arc<tokio::sync::Mutex<()>>) {
        let mut guard = self
            .node_op_locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if Arc::strong_count(lock_arc) == 2
            && guard
                .get(node)
                .is_some_and(|existing| Arc::ptr_eq(existing, lock_arc))
        {
            guard.remove(node);
        }
    }
}

/// Strong-consistency etcd v3 cluster directory and singleton route fencer.
#[derive(Clone)]
pub struct EtcdDirectory {
    inner: Arc<EtcdDirectoryInner>,
}

impl std::fmt::Debug for EtcdDirectory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EtcdDirectory")
            .field("prefix", &self.inner.config.prefix)
            .field("node_lease_ttl_secs", &self.inner.config.node_lease_ttl_secs)
            .finish_non_exhaustive()
    }
}

impl EtcdDirectory {
    /// Creates a new [`EtcdDirectory`] backed by `backend` and `config`.
    pub fn new(backend: Arc<dyn EtcdBackend>, mut config: EtcdConfig) -> Self {
        config.keepalive_interval = config.keepalive_interval.max(MIN_KEEPALIVE_INTERVAL);
        config.node_lease_ttl_secs = config.node_lease_ttl_secs.max(1);
        while config.prefix.ends_with('/') {
            config.prefix.pop();
        }
        if !config.prefix.is_empty() && !config.prefix.starts_with('/') {
            config.prefix.insert(0, '/');
        }
        Self {
            inner: Arc::new(EtcdDirectoryInner {
                backend,
                config,
                active_leases: Mutex::new(HashMap::new()),
                node_op_locks: Mutex::new(HashMap::new()),
            }),
        }
    }

    /// Returns the full etcd key path for a node registration (`/nodes/<node>`).
    pub fn node_key(&self, node: &NodeName) -> String {
        format!("{}/nodes/{}", self.inner.config.prefix, node.as_str())
    }

    /// Returns the full etcd key prefix for all node registrations (`/nodes/`).
    pub fn nodes_prefix(&self) -> String {
        format!("{}/nodes/", self.inner.config.prefix)
    }

    /// Returns the full etcd key path for a singleton route (`/routes/<path>`).
    pub fn route_key(&self, path: &str) -> String {
        format!("{}/routes/{path}", self.inner.config.prefix)
    }

    /// Returns the full etcd key prefix for all singleton routes (`/routes/`).
    pub fn routes_prefix(&self) -> String {
        format!("{}/routes/", self.inner.config.prefix)
    }

    /// Returns the currently active Lease ID held by this directory handle for `node`.
    pub fn active_node_lease_id(&self, node: &NodeName) -> Option<i64> {
        let guard = self
            .inner
            .active_leases
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.get(node).map(|rec| rec.lease_id)
    }

    /// Claims ownership of a global singleton logical path (`"engine/book_0"`)
    /// using a **NON-Lease CAS transaction** and strictly monotonic `Epoch`.
    ///
    /// - Validates `owner_pid.id != 0` before committing.
    /// - If the route has never existed (`create_revision == 0`), creates it at `epoch = 1`.
    /// - If the route is currently [`RouteState::Tombstone`], advances to `epoch + 1`.
    /// - If the route is currently [`RouteState::Active`], refuses with
    ///   [`EtcdError::RouteAlreadyActive`].
    ///
    /// # Errors
    ///
    /// Returns [`EtcdError`] on invalid path/pid, already-active route, CAS conflict,
    /// or backend failure.
    pub async fn claim_route(&self, path: &str, owner_pid: &Pid) -> Result<RouteRecord, EtcdError> {
        if owner_pid.id == 0 {
            return Err(EtcdError::Codec(String::from(
                "owner_pid.id must be non-zero",
            )));
        }
        let validated = Ref::local(path)?;
        let key = self.route_key(validated.path());

        let (compare, next_epoch) = match self.inner.backend.get(&key).await? {
            None => (CompareTarget::CreateRevision(0), 1u64),
            Some(entry) => {
                let current = decode_route(&entry.value)?;
                match current.state {
                    RouteState::Active { .. } => {
                        return Err(EtcdError::RouteAlreadyActive {
                            current: Box::new(current),
                        });
                    }
                    RouteState::Tombstone { .. } => {
                        let next = current
                            .epoch
                            .checked_add(1)
                            .ok_or_else(|| EtcdError::Codec(String::from("route epoch overflow")))?;
                        (CompareTarget::ModRevision(entry.mod_revision), next)
                    }
                }
            }
        };

        let record = RouteRecord {
            path: validated.path().to_owned(),
            epoch: next_epoch,
            state: RouteState::Active {
                owner_node: owner_pid.node.as_str().to_owned(),
                boot_id: owner_pid.boot_id,
                pid_id: owner_pid.id,
                shard: owner_pid.shard.map(|s| s.0),
            },
        };
        let encoded = encode_route(&record)?;

        // REDLINE #5: `lease_id` is ALWAYS `None` on `/routes/`!
        let committed = self
            .inner
            .backend
            .txn_put(&key, compare, encoded, None)
            .await?;
        if committed.is_none() {
            return Err(EtcdError::CasConflict(validated.path().to_owned()));
        }
        Ok(record)
    }

    /// Explicitly fences a previous owner at `expected_epoch` and atomically
    /// takes over the singleton route at `expected_epoch + 1` via **NON-Lease CAS**.
    ///
    /// # Errors
    ///
    /// Returns [`EtcdError::RouteNotFound`], [`EtcdError::Fenced`], [`EtcdError::CasConflict`],
    /// or [`EtcdError::Codec`] if `new_owner_pid.id == 0`.
    pub async fn fenced_takeover_route(
        &self,
        path: &str,
        expected_epoch: u64,
        new_owner_pid: &Pid,
    ) -> Result<RouteRecord, EtcdError> {
        if new_owner_pid.id == 0 {
            return Err(EtcdError::Codec(String::from(
                "new_owner_pid.id must be non-zero",
            )));
        }
        let validated = Ref::local(path)?;
        let key = self.route_key(validated.path());

        let Some(entry) = self.inner.backend.get(&key).await? else {
            return Err(EtcdError::RouteNotFound(validated.path().to_owned()));
        };
        let current = decode_route(&entry.value)?;
        if current.epoch != expected_epoch {
            return Err(EtcdError::Fenced {
                path: validated.path().to_owned(),
                expected: expected_epoch,
                actual: current.epoch,
            });
        }
        let next_epoch = current
            .epoch
            .checked_add(1)
            .ok_or_else(|| EtcdError::Codec(String::from("route epoch overflow")))?;

        let record = RouteRecord {
            path: validated.path().to_owned(),
            epoch: next_epoch,
            state: RouteState::Active {
                owner_node: new_owner_pid.node.as_str().to_owned(),
                boot_id: new_owner_pid.boot_id,
                pid_id: new_owner_pid.id,
                shard: new_owner_pid.shard.map(|s| s.0),
            },
        };
        let encoded = encode_route(&record)?;

        // REDLINE #5: NEVER attach a Lease to `/routes/`!
        let committed = self
            .inner
            .backend
            .txn_put(
                &key,
                CompareTarget::ModRevision(entry.mod_revision),
                encoded,
                None,
            )
            .await?;
        if committed.is_none() {
            return Err(EtcdError::CasConflict(validated.path().to_owned()));
        }
        Ok(record)
    }

    /// Gracefully releases a singleton route by atomically writing a
    /// [`RouteState::Tombstone`] at `expected_epoch + 1` via **NON-Lease CAS**.
    ///
    /// **NEVER physically deletes the `/routes/` key** (`DESIGN.md` redline #5),
    /// preserving the monotonic `Epoch` so stale partitioned nodes stay fenced forever!
    ///
    /// # Errors
    ///
    /// Returns [`EtcdError::RouteNotFound`], [`EtcdError::Fenced`],
    /// [`EtcdError::AlreadyTombstoned`], or [`EtcdError::CasConflict`].
    pub async fn release_route(
        &self,
        path: &str,
        expected_epoch: u64,
        reason: impl Into<String>,
    ) -> Result<RouteRecord, EtcdError> {
        let validated = Ref::local(path)?;
        let key = self.route_key(validated.path());

        let Some(entry) = self.inner.backend.get(&key).await? else {
            return Err(EtcdError::RouteNotFound(validated.path().to_owned()));
        };
        let current = decode_route(&entry.value)?;
        if current.epoch != expected_epoch {
            return Err(EtcdError::Fenced {
                path: validated.path().to_owned(),
                expected: expected_epoch,
                actual: current.epoch,
            });
        }
        let prev_owner = match current.state {
            RouteState::Active { owner_node, .. } => owner_node,
            RouteState::Tombstone { .. } => {
                return Err(EtcdError::AlreadyTombstoned {
                    path: validated.path().to_owned(),
                    epoch: current.epoch,
                });
            }
        };
        let next_epoch = current
            .epoch
            .checked_add(1)
            .ok_or_else(|| EtcdError::Codec(String::from("route epoch overflow")))?;

        let tombstone = RouteRecord {
            path: validated.path().to_owned(),
            epoch: next_epoch,
            state: RouteState::Tombstone {
                prev_owner,
                reason: reason.into(),
            },
        };
        let encoded = encode_route(&tombstone)?;

        // REDLINE #5: NEVER physically delete `/routes/` and NEVER attach a Lease!
        let committed = self
            .inner
            .backend
            .txn_put(
                &key,
                CompareTarget::ModRevision(entry.mod_revision),
                encoded,
                None,
            )
            .await?;
        if committed.is_none() {
            return Err(EtcdError::CasConflict(validated.path().to_owned()));
        }
        Ok(tombstone)
    }

    /// Linearizable fencing check verifying that `path` is currently
    /// [`RouteState::Active`] at exact `expected_epoch`.
    ///
    /// # Errors
    ///
    /// Returns [`EtcdError::RouteNotFound`], [`EtcdError::Fenced`], or
    /// [`EtcdError::AlreadyTombstoned`].
    pub async fn verify_route_epoch(
        &self,
        path: &str,
        expected_epoch: u64,
    ) -> Result<RouteRecord, EtcdError> {
        let validated = Ref::local(path)?;
        let key = self.route_key(validated.path());
        let Some(entry) = self.inner.backend.get(&key).await? else {
            return Err(EtcdError::RouteNotFound(validated.path().to_owned()));
        };
        let current = decode_route(&entry.value)?;
        if current.epoch != expected_epoch {
            return Err(EtcdError::Fenced {
                path: validated.path().to_owned(),
                expected: expected_epoch,
                actual: current.epoch,
            });
        }
        if matches!(current.state, RouteState::Tombstone { .. }) {
            return Err(EtcdError::AlreadyTombstoned {
                path: validated.path().to_owned(),
                epoch: current.epoch,
            });
        }
        Ok(current)
    }

    /// Lists all stored `/routes/` entries (both active and tombstoned).
    ///
    /// # Errors
    ///
    /// Returns [`EtcdError`] on backend or decode failure.
    pub async fn list_routes(&self) -> Result<Vec<RouteRecord>, EtcdError> {
        let entries = self.inner.backend.get_prefix(&self.routes_prefix()).await?;
        let mut out = Vec::with_capacity(entries.len());
        for entry in entries {
            out.push(decode_route(&entry.value)?);
        }
        Ok(out)
    }

    /// Stops all background Lease keepalive tasks and revokes all node Leases
    /// owned by this directory handle (never touches `/routes/`!).
    pub async fn shutdown(&self) {
        let leases: Vec<ActiveNodeLease> = {
            let mut guard = self
                .inner
                .active_leases
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.drain().map(|(_, v)| v).collect()
        };
        for lease in leases {
            let _ = lease.stop_tx.send(true);
            let _ = self.inner.backend.lease_revoke(lease.lease_id).await;
        }
        {
            let mut guard = self
                .inner
                .node_op_locks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.clear();
        }
    }
}

impl ClusterDirectory for EtcdDirectory {
    fn register_node<'a>(&'a self, node: &'a NodeName, addr: SocketAddr) -> DirFuture<'a, ()> {
        Box::pin(async move {
            // Serialize per-node register/unregister so concurrent re-registration
            // can never revoke the winning newer Lease and delete `/nodes/<node>`!
            let node_lock = self.inner.node_lock_for(node);
            let res = {
                let _guard = node_lock.lock().await;

                let lease_id = self
                    .inner
                    .backend
                    .lease_grant(self.inner.config.node_lease_ttl_secs)
                    .await
                    .map_err(DirectoryError::from)?;

                let payload = serde_json::to_vec(&NodeRecord {
                    node: node.as_str().to_owned(),
                    addr,
                })
                .map_err(|e| DirectoryError::InvalidRecord(e.to_string()))?;

                let key = self.node_key(node);
                if let Err(err) = self
                    .inner
                    .backend
                    .put(&key, payload, Some(lease_id))
                    .await
                {
                    let _ = self.inner.backend.lease_revoke(lease_id).await;
                    return Err(DirectoryError::from(err));
                }

                // Use `watch::channel(false)` (100% immune to lost wakeups!).
                let (stop_tx, mut stop_rx) = watch::channel(false);
                let prev = {
                    let mut guard = self
                        .inner
                        .active_leases
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard.insert(
                        node.clone(),
                        ActiveNodeLease { lease_id, stop_tx },
                    )
                };
                if let Some(old) = prev {
                    let _ = old.stop_tx.send(true);
                    let _ = self.inner.backend.lease_revoke(old.lease_id).await;
                }

                let backend = Arc::clone(&self.inner.backend);
                let interval = self.inner.config.keepalive_interval;
                tokio::spawn(async move {
                    if *stop_rx.borrow() {
                        return;
                    }
                    let mut tick = tokio::time::interval(interval);
                    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                    let _ = tick.tick().await;
                    loop {
                        tokio::select! {
                            biased;
                            res = stop_rx.changed() => {
                                if res.is_err() || *stop_rx.borrow() {
                                    return;
                                }
                            }
                            _ = tick.tick() => {
                                if *stop_rx.borrow() {
                                    return;
                                }
                                if backend.lease_keep_alive_once(lease_id).await.is_err() {
                                    return;
                                }
                            }
                        }
                    }
                });

                Ok(())
            };
            self.inner.prune_node_lock(node, &node_lock);
            res
        })
    }

    fn unregister_node<'a>(&'a self, node: &'a NodeName) -> DirFuture<'a, ()> {
        Box::pin(async move {
            let node_lock = self.inner.node_lock_for(node);
            let res = {
                let _guard = node_lock.lock().await;
                let active = {
                    let mut guard = self
                        .inner
                        .active_leases
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard.remove(node)
                };
                if let Some(lease) = active {
                    let _ = lease.stop_tx.send(true);
                    self.inner
                        .backend
                        .lease_revoke(lease.lease_id)
                        .await
                        .map_err(DirectoryError::from)?;
                } else {
                    let key = self.node_key(node);
                    let _ = self
                        .inner
                        .backend
                        .delete(&key)
                        .await
                        .map_err(DirectoryError::from)?;
                }
                Ok(())
            };
            self.inner.prune_node_lock(node, &node_lock);
            res
        })
    }

    fn resolve_node<'a>(&'a self, node: &'a NodeName) -> DirFuture<'a, Option<SocketAddr>> {
        Box::pin(async move {
            let key = self.node_key(node);
            let Some(entry) = self
                .inner
                .backend
                .get(&key)
                .await
                .map_err(DirectoryError::from)?
            else {
                return Ok(None);
            };
            let rec: NodeRecord = serde_json::from_slice(&entry.value)
                .map_err(|e| DirectoryError::InvalidRecord(e.to_string()))?;
            Ok(Some(rec.addr))
        })
    }

    fn list_nodes(&self) -> DirFuture<'_, Vec<(NodeName, SocketAddr)>> {
        Box::pin(async move {
            let entries = self
                .inner
                .backend
                .get_prefix(&self.nodes_prefix())
                .await
                .map_err(DirectoryError::from)?;
            let mut out = Vec::with_capacity(entries.len());
            for entry in entries {
                let rec: NodeRecord = serde_json::from_slice(&entry.value)
                    .map_err(|e| DirectoryError::InvalidRecord(e.to_string()))?;
                let node = NodeName::try_new(rec.node)
                    .map_err(|e| DirectoryError::InvalidRecord(e.to_string()))?;
                out.push((node, rec.addr));
            }
            Ok(out)
        })
    }

    fn resolve_route<'a>(&'a self, path: &'a str) -> DirFuture<'a, Option<RouteRecord>> {
        Box::pin(async move {
            let validated =
                Ref::local(path).map_err(|e| DirectoryError::InvalidRecord(e.to_string()))?;
            let key = self.route_key(validated.path());
            let Some(entry) = self
                .inner
                .backend
                .get(&key)
                .await
                .map_err(DirectoryError::from)?
            else {
                return Ok(None);
            };
            let rec = decode_route(&entry.value).map_err(DirectoryError::from)?;
            Ok(Some(rec))
        })
    }
}

fn encode_route(record: &RouteRecord) -> Result<Vec<u8>, EtcdError> {
    serde_json::to_vec(record).map_err(|e| EtcdError::Codec(e.to_string()))
}

fn decode_route(bytes: &[u8]) -> Result<RouteRecord, EtcdError> {
    let rec: RouteRecord =
        serde_json::from_slice(bytes).map_err(|e| EtcdError::Codec(e.to_string()))?;
    if rec.epoch == 0 {
        return Err(EtcdError::Codec(String::from("route epoch must be >= 1")));
    }
    Ok(rec)
}
