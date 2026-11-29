#![forbid(unsafe_code)]

//! Heterogeneous `PubSub` fan-out across Tier A (`Shared`) AND Tier B (`Pinned !Send`) actors
//! using type-erased [`Recipient<M>`].
//!
//! Notice how `PubSub<TradeEvent>` doesn't know or care whether a subscriber is a `Shared`
//! `Send` actor or a CPU-pinned `!Send` actor holding `Rc<RefCell<...>>`!

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use taozi::prelude::*;

#[derive(Clone, Debug)]
struct TradeEvent {
    symbol: &'static str,
    price: u64,
}

/// Tier A (`Shared`) metrics subscriber.
#[derive(Actor)]
struct MetricsSubscriber {
    seen: Arc<AtomicU64>,
}

impl Message<TradeEvent> for MetricsSubscriber {
    type Ok = ();
    type Reject = Infallible;

    fn handle(
        &mut self,
        msg: TradeEvent,
        _ctx: &mut Context<'_, Self, (), Infallible>,
    ) -> ReplyOutcome<(), Infallible> {
        let n = self.seen.fetch_add(1, Ordering::AcqRel) + 1;
        println!("[Shared Metrics] saw {msg:?} (total={n})");
        ReplyOutcome::Ready(Ok(()))
    }
}

/// Tier B (`Pinned`) `!Send` strategy subscriber holding `Rc<RefCell<...>>`.
#[derive(Actor)]
struct PinnedStrategySubscriber {
    prices: Rc<RefCell<Vec<u64>>>,
    seen: Arc<AtomicU64>,
}

impl Message<TradeEvent> for PinnedStrategySubscriber {
    type Ok = ();
    type Reject = Infallible;

    fn handle(
        &mut self,
        msg: TradeEvent,
        _ctx: &mut Context<'_, Self, (), Infallible>,
    ) -> ReplyOutcome<(), Infallible> {
        self.prices.borrow_mut().push(msg.price);
        let n = self.seen.fetch_add(1, Ordering::AcqRel) + 1;
        println!("[Pinned !Send Strategy] recorded {} @ {} (total={n})", msg.symbol, msg.price);
        ReplyOutcome::Ready(Ok(()))
    }
}

/// Generic `PubSub<E>` actor holding heterogeneous `Recipient<E>` handles.
#[derive(Actor)]
struct PubSub<E: Clone + Send + 'static> {
    subscribers: Vec<Recipient<E>>,
}

#[derive(Debug)]
struct Subscribe<E: Send + 'static>(Recipient<E>);
#[derive(Debug)]
struct Publish<E: Send + 'static>(E);

impl<E: Clone + Send + 'static> Message<Subscribe<E>> for PubSub<E> {
    type Ok = usize;
    type Reject = Infallible;

    fn handle(
        &mut self,
        Subscribe(recipient): Subscribe<E>,
        _ctx: &mut Context<'_, Self, usize, Infallible>,
    ) -> ReplyOutcome<usize, Infallible> {
        self.subscribers.push(recipient);
        ReplyOutcome::Ready(Ok(self.subscribers.len()))
    }
}

impl<E: Clone + Send + 'static> Message<Publish<E>> for PubSub<E> {
    type Ok = usize;
    type Reject = Infallible;

    fn handle(
        &mut self,
        Publish(event): Publish<E>,
        _ctx: &mut Context<'_, Self, usize, Infallible>,
    ) -> ReplyOutcome<usize, Infallible> {
        let mut delivered = 0;
        self.subscribers.retain(|sub| {
            let ok = sub.send(event.clone()).is_ok();
            if ok {
                delivered += 1;
            }
            ok
        });
        ReplyOutcome::Ready(Ok(delivered))
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sys = ActorSystem::try_builder("pubsub_node")?
        .worker_count(2)
        .pinned_shards(1)
        .build();

    let shared_seen = Arc::new(AtomicU64::new(0));
    let pinned_seen = Arc::new(AtomicU64::new(0));

    let pubsub = sys
        .spawn_actor(PubSub::<TradeEvent> {
            subscribers: Vec::new(),
        })
        .await?;

    let metrics = sys
        .spawn_actor(MetricsSubscriber {
            seen: Arc::clone(&shared_seen),
        })
        .await?;

    let pinned_seen_c = Arc::clone(&pinned_seen);
    let strategy = sys
        .spawn_pinned(
            ShardId(0),
            move || PinnedStrategySubscriber {
                prices: Rc::new(RefCell::new(Vec::new())),
                seen: Arc::clone(&pinned_seen_c),
            },
            SpawnOptions::new(),
        )
        .await?;

    // Both `Shared` and `Pinned !Send` actors convert seamlessly into `Recipient<TradeEvent>`!
    assert_eq!(pubsub.call(Subscribe(metrics.recipient::<TradeEvent>())).await?, 1);
    assert_eq!(pubsub.call(Subscribe(strategy.recipient::<TradeEvent>())).await?, 2);

    let delivered = pubsub
        .call(Publish(TradeEvent {
            symbol: "BTC-USD",
            price: 67_500,
        }))
        .await?;
    assert_eq!(delivered, 2);

    while shared_seen.load(Ordering::Acquire) < 1 || pinned_seen.load(Ordering::Acquire) < 1 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    sys.shutdown(Duration::from_secs(2)).await?;
    Ok(())
}
