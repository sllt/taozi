#![forbid(unsafe_code)]

//! Two-node mTLS 1.3 QUIC cluster example (`cargo run -p taozi-cluster --features test-pki --example quic_cluster`):
//! - Starts two completely isolated `ActorSystem` + `ClusterNode` instances in one process
//!   (demonstrating zero global singletons).
//! - Hosts a Tier B (`Pinned` `!Send`) `PinnedBook` actor on `node_b`.
//! - Calls `PinnedBook` from `node_a` over mTLS 1.3 QUIC via `RemoteRef<PinnedBook>`.

use std::cell::RefCell;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use taozi::prelude::*;
use taozi_cluster::{
    ClusterActor, ClusterConfig, ClusterDirectory, ClusterNode, CodecRegistry, StaticDirectory,
    TestClusterPki,
};

#[derive(Debug, Clone, PartialEq, Eq, WireSchema, Serialize, Deserialize)]
pub struct EmptyQty;

#[derive(Actor)]
#[actor(closed)]
pub struct PinnedBook {
    bids: Rc<RefCell<Vec<(u64, u64)>>>,
}

#[messages(closed, remote, derive(Serialize, Deserialize))]
impl PinnedBook {
    /// Places a bid on the pinned order book.
    ///
    /// # Errors
    /// Returns [`EmptyQty`] when `qty == 0`.
    #[message(remote = "book.place_bid", version = 1)]
    pub fn place_bid(&mut self, price: u64, qty: u64) -> Result<u64, EmptyQty> {
        if qty == 0 {
            return Err(EmptyQty);
        }
        let mut bids = self.bids.borrow_mut();
        bids.push((price, qty));
        Ok(bids.len() as u64)
    }

    #[message(remote = "book.best_bid", version = 1)]
    pub fn best_bid(&self) -> Option<u64> {
        self.bids.borrow().iter().map(|(p, _)| *p).max()
    }
}

impl ClusterActor for PinnedBook {
    fn register_messages(reg: &mut CodecRegistry) {
        reg.register_fallible_message::<Self, PlaceBid>()
            .register_message::<Self, BestBid>();
    }
}

fn localhost_ephemeral() -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pki = TestClusterPki::generate("taozi-example-ca")?;
    let directory = Arc::new(StaticDirectory::new());

    let sys_a = ActorSystem::try_builder("node_a")?.worker_count(2).build();
    let sys_b = ActorSystem::try_builder("node_b")?
        .worker_count(2)
        .pinned_shards(1)
        .build();

    let mut reg_a = CodecRegistry::new();
    reg_a.register_actor::<PinnedBook>();
    let mut reg_b = CodecRegistry::new();
    reg_b.register_actor::<PinnedBook>();

    let node_a = ClusterNode::start(
        sys_a.clone(),
        reg_a,
        Arc::clone(&directory) as Arc<dyn ClusterDirectory>,
        ClusterConfig::new(localhost_ephemeral(), pki.issue_node("node_a")?),
    )
    .await?;
    let node_b = ClusterNode::start(
        sys_b.clone(),
        reg_b,
        Arc::clone(&directory) as Arc<dyn ClusterDirectory>,
        ClusterConfig::new(localhost_ephemeral(), pki.issue_node("node_b")?),
    )
    .await?;

    // Host a Tier B `!Send` actor on `node_b`.
    let _local_book = sys_b
        .spawn_pinned(
            ShardId(0),
            || PinnedBook {
                bids: Rc::new(RefCell::new(Vec::new())),
            },
            SpawnOptions::new().with_name("book_btc"),
        )
        .await?;

    // Call `node_b`'s Tier B actor from `node_a` over mTLS 1.3 QUIC!
    let remote_book = node_a.remote_ref::<PinnedBook>("node://node_b/book_btc")?;
    let seq = remote_book
        .call_fallible(PlaceBid { price: 68_500, qty: 3 }, Duration::from_secs(3))
        .await?;
    let best = remote_book.call(BestBid, Duration::from_secs(3)).await?;

    println!(
        "mTLS QUIC cluster call node_a ({}) -> node_b ({}): seq={seq}, best_bid={best:?}",
        node_a.local_addr(),
        node_b.local_addr(),
    );
    assert_eq!(seq, 1);
    assert_eq!(best, Some(68_500));

    node_a.shutdown().await?;
    node_b.shutdown().await?;
    sys_a.shutdown(Duration::from_secs(3)).await?;
    sys_b.shutdown(Duration::from_secs(3)).await?;
    Ok(())
}
