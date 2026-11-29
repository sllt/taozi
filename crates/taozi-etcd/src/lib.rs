#![forbid(unsafe_code)]

//! Optional strong-consistency etcd v3 cluster directory for [`taozi-cluster`](taozi_cluster) (`C1.2`).
//!
//! Strictly enforces `DESIGN.md` redline #5:
//! - `/nodes/<node_name>` uses etcd Leases + background keepalive for ephemeral node discovery.
//! - `/routes/<path>` uses **NON-Lease CAS + strictly monotonic `Epoch` + `RouteTombstone`**,
//!   NEVER attaching a Lease and NEVER physically deleting route keys!
//!
//! # Example: Anti-Split-Brain Redline Enforcement & Monotonic Route Ownership
//!
//! ```rust
//! use std::net::{IpAddr, Ipv4Addr, SocketAddr};
//! use std::sync::Arc;
//! use taozi::NodeName;
//! use taozi_cluster::ClusterDirectory;
//! use taozi_etcd::{EtcdBackend, EtcdConfig, EtcdDirectory, EtcdError, InMemoryEtcdStore};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let store = Arc::new(InMemoryEtcdStore::new());
//! let lease = store.lease_grant(10).await.unwrap();
//!
//! // Redline #5: attaching a Lease or deleting `/routes/` is unconditionally rejected.
//! assert!(matches!(
//!     store.put("/taozi/routes/singleton", b"v".to_vec(), Some(lease)).await,
//!     Err(EtcdError::ForbiddenLeaseOnRoute(_))
//! ));
//! assert!(matches!(
//!     store.delete("/taozi/routes/singleton").await,
//!     Err(EtcdError::ForbiddenDeleteOnRoute(_))
//! ));
//!
//! let dir = EtcdDirectory::new(store as Arc<dyn EtcdBackend>, EtcdConfig::default());
//! let node = NodeName::try_new("node_a").unwrap();
//! let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9001);
//! dir.register_node(&node, addr).await.unwrap();
//! assert_eq!(dir.resolve_node(&node).await.unwrap(), Some(addr));
//! dir.shutdown().await;
//! # }
//! ```

pub mod backend;
pub mod directory;
pub mod error;

pub use backend::{
    CompareTarget, EtcdBackend, EtcdFuture, HttpEtcdBackend, InMemoryEtcdStore, KvEntry,
    is_route_key,
};
pub use directory::{
    DEFAULT_ETCD_PREFIX, DEFAULT_NODE_LEASE_TTL_SECS, EtcdConfig, EtcdDirectory,
    MIN_KEEPALIVE_INTERVAL,
};
pub use error::EtcdError;
