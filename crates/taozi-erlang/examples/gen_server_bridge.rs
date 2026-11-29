#![forbid(unsafe_code)]

//! Native Erlang/OTP Distribution v6 `gen_server` bridge example:
//! - Exports a Tier B (`Pinned` `!Send`) `OrderBook` actor using `#[messages(erlang(export))]`
//!   and `ErlangBridge::export_ref`.
//! - Sends idiomatic `$gen_cast` and `$gen_call` messages over Distribution v6 from a peer
//!   `ErlangNode` (no external BEAM installation needed to run locally!).

use std::cell::RefCell;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::rc::Rc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use taozi::prelude::*;
use taozi_erlang::{
    DistConfig, ErlangBridge, ErlangNode, ExportOptions, GenTarget, NodeDirectory, Term,
};

#[derive(Debug, Clone, PartialEq, Eq, WireSchema, Serialize, Deserialize)]
pub struct EmptyQty;

#[derive(Actor)]
#[actor(closed)]
pub struct OrderBook {
    bids: Rc<RefCell<Vec<(u64, u64)>>>,
}

#[messages(closed, erlang(export), derive(Serialize, Deserialize))]
impl OrderBook {
    /// Places a bid on the pinned order book.
    ///
    /// # Errors
    /// Returns [`EmptyQty`] when `qty == 0`.
    pub fn place_bid(&mut self, price: u64, qty: u64) -> Result<u64, EmptyQty> {
        if qty == 0 {
            return Err(EmptyQty);
        }
        let mut bids = self.bids.borrow_mut();
        bids.push((price, qty));
        Ok(bids.len() as u64)
    }

    #[message(erlang_reply = "raw")]
    pub fn depth(&self) -> u64 {
        self.bids.borrow().len() as u64
    }
}

fn localhost_ephemeral() -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = NodeDirectory::static_map(HashMap::new(), 1);
    let sys = ActorSystem::try_builder("rust_engine")?
        .worker_count(2)
        .pinned_shards(1)
        .build();

    let bridge = ErlangBridge::start(
        sys.clone(),
        DistConfig::new("rust@127.0.0.1", "demo_cookie", localhost_ephemeral())
            .with_directory(dir.clone()),
    )
    .await?;

    let (beam_peer, _rx) = ErlangNode::start_with_channel(
        DistConfig::new("beam@127.0.0.1", "demo_cookie", localhost_ephemeral())
            .with_directory(dir.clone()),
    )
    .await?;

    dir.insert_static_peer(bridge.node_name(), bridge.local_addr());
    dir.insert_static_peer(beam_peer.node_name(), beam_peer.local_addr());

    let _book_pid = sys
        .spawn_pinned(
            ShardId(0),
            || OrderBook {
                bids: Rc::new(RefCell::new(Vec::new())),
            },
            SpawnOptions::new().with_name("book_btc"),
        )
        .await?;
    let book_ref = sys.actor_ref::<OrderBook>("book_btc")?;
    bridge.export_ref("book_btc", &book_ref, ExportOptions::default())?;

    // 1. Cast then Call (guaranteed strict FIFO order via `begin_call`!).
    beam_peer
        .gen_cast(
            bridge.node_name(),
            GenTarget::Registered(String::from("book_btc")),
            Term::Tuple(vec![Term::atom("place_bid"), Term::FixInt(64_000), Term::FixInt(2)]),
        )
        .await?;

    let ok_reply = beam_peer
        .gen_call(
            bridge.node_name(),
            GenTarget::Registered(String::from("book_btc")),
            Term::Tuple(vec![Term::atom("place_bid"), Term::FixInt(65_000), Term::FixInt(4)]),
            Duration::from_secs(3),
        )
        .await?;
    assert_eq!(ok_reply, Term::Tuple(vec![Term::atom("ok"), Term::FixInt(2)]));

    let err_reply = beam_peer
        .gen_call(
            bridge.node_name(),
            GenTarget::Registered(String::from("book_btc")),
            Term::Tuple(vec![Term::atom("place_bid"), Term::FixInt(65_000), Term::FixInt(0)]),
            Duration::from_secs(3),
        )
        .await?;
    assert_eq!(
        err_reply,
        Term::Tuple(vec![Term::atom("error"), Term::atom("empty_qty")])
    );

    let depth_reply = beam_peer
        .gen_call(
            bridge.node_name(),
            GenTarget::Registered(String::from("book_btc")),
            Term::atom("depth"),
            Duration::from_secs(3),
        )
        .await?;
    assert_eq!(depth_reply, Term::FixInt(2));

    println!("Erlang gen_server replies: ok={ok_reply:?}, reject={err_reply:?}, depth={depth_reply:?}");

    beam_peer.shutdown().await;
    bridge.shutdown().await;
    sys.shutdown(Duration::from_secs(3)).await?;
    Ok(())
}
