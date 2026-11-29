#![forbid(unsafe_code)]

//! Dual-mode (`Shared` + `Pinned !Send`) `OrderBook` example:
//! - Tier A (`Shared`) `MarketSupervisor` supervises a Tier B (`Pinned`) `!Send` `OrderBook`
//!   holding `Rc<RefCell<...>>` on `ShardId(0)`.
//! - Demonstrates business `Reject` (`InsufficientQty`) vs. fatal `ctx.fail(...)` restart.
//! - Demonstrates stable logical `ActorRef<OrderBook>` seamlessly routing to the restarted
//!   incarnation after a crash.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use taozi::prelude::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InsufficientQty;

/// Tier B (`Pinned`) `!Send` actor holding thread-local `Rc<RefCell<...>>` state.
#[derive(Actor)]
#[actor(closed, fault = &'static str)]
pub struct OrderBook {
    symbol: String,
    bids: Rc<RefCell<Vec<(u64, u64)>>>,
    incarnation: u64,
}

#[messages(closed)]
impl OrderBook {
    /// Places a bid on the pinned order book.
    ///
    /// # Errors
    /// Returns [`InsufficientQty`] when `qty == 0`.
    pub fn place_bid(&mut self, price: u64, qty: u64) -> Result<usize, InsufficientQty> {
        if qty == 0 {
            return Err(InsufficientQty);
        }
        let mut bids = self.bids.borrow_mut();
        bids.push((price, qty));
        Ok(bids.len())
    }

    pub fn summary(&self) -> (String, u64, Option<u64>, usize) {
        let bids = self.bids.borrow();
        let best = bids.iter().map(|(p, _)| *p).max();
        (self.symbol.clone(), self.incarnation, best, bids.len())
    }

    pub fn simulate_fault(
        &mut self,
        ctx: &mut Context<'_, Self, (), Infallible>,
    ) -> ReplyOutcome<(), Infallible> {
        ctx.fail("simulated_matching_engine_fault")
    }
}

/// Tier A (`Shared`) supervisor managing a supervised Tier B `!Send` `OrderBook`.
#[derive(Actor)]
pub struct MarketSupervisor {
    next_incarnation: Arc<AtomicU64>,
}

#[messages]
impl MarketSupervisor {
    /// Spawns a supervised Tier B `!Send` `OrderBook` on `ShardId(0)`.
    ///
    /// # Panics
    /// Panics if spawning the child fails.
    pub fn start_book(
        &mut self,
        symbol: String,
        ctx: &mut ActorCtx<'_, Self>,
    ) -> ActorPid<OrderBook> {
        ctx.set_strategy(Strategy::OneForOne, 5, Duration::from_secs(10));
        let counter = Arc::clone(&self.next_incarnation);
        ctx.spawn_child_pinned(
            ShardId(0),
            move || {
                let inc = counter.fetch_add(1, Ordering::AcqRel) + 1;
                OrderBook {
                    symbol: symbol.clone(),
                    bids: Rc::new(RefCell::new(Vec::new())),
                    incarnation: inc,
                }
            },
            SpawnOptions::new()
                .with_name("book_btc")
                .with_restart_policy(RestartPolicy::Permanent),
        )
        .expect("spawn_child_pinned")
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sys = ActorSystem::try_builder("exchange_node")?
        .worker_count(2)
        .pinned_shards(2)
        .build();

    let next_inc = Arc::new(AtomicU64::new(0));
    let next_inc_c = Arc::clone(&next_inc);
    let sup = sys
        .spawn(
            move || MarketSupervisor {
                next_incarnation: Arc::clone(&next_inc_c),
            },
            SpawnOptions::new().with_name("market"),
        )
        .await?;

    let book_pid = sup
        .call(StartBook {
            symbol: String::from("BTC-USD"),
        })
        .await?;
    let book_ref = sys.actor_ref::<OrderBook>("market/book_btc")?;

    // Normal call & business rejection (never crashes the actor!).
    assert_eq!(book_pid.call(PlaceBid { price: 65_000, qty: 2 }).await?, 1);
    assert!(matches!(
        book_pid.call(PlaceBid { price: 65_000, qty: 0 }).await,
        Err(CallError::Rejected(InsufficientQty))
    ));
    println!("Incarnation 1 summary: {:?}", book_ref.call(Summary).await?);

    // Fault triggers automatic in-place restart on ShardId(0).
    let _ = book_pid.call(SimulateFault).await;
    while next_inc.load(Ordering::Acquire) < 2 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Physical `book_pid` is permanently dead, while logical `book_ref` routes to incarnation 2!
    assert!(book_pid.call(Summary).await.is_err());
    assert_eq!(book_ref.call(PlaceBid { price: 66_000, qty: 5 }).await?, 1);
    let summary2 = book_ref.call(Summary).await?;
    assert_eq!(summary2.1, 2);
    println!("Incarnation 2 summary (via stable ActorRef): {summary2:?}");

    sys.shutdown(Duration::from_secs(3)).await?;
    Ok(())
}
