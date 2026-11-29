#![forbid(unsafe_code)]

//! Topic wildcard `Broker` (`"orders.*"` / `"orders.btc"`) with polymorphic `Recipient<M>`.
//!
//! Demonstrates topic-based routing where subscribers register exact topics or prefix
//! wildcard patterns and receive typed messages without tight coupling to the publisher.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use taozi::prelude::*;

#[derive(Clone, Debug)]
struct TopicEvent {
    topic: String,
    payload: String,
}

#[derive(Actor)]
struct AuditListener {
    label: &'static str,
    received: Arc<AtomicU64>,
}

impl Message<TopicEvent> for AuditListener {
    type Ok = ();
    type Reject = Infallible;

    fn handle(
        &mut self,
        msg: TopicEvent,
        _ctx: &mut Context<'_, Self, (), Infallible>,
    ) -> ReplyOutcome<(), Infallible> {
        self.received.fetch_add(1, Ordering::AcqRel);
        println!("[{}] topic={} payload={}", self.label, msg.topic, msg.payload);
        ReplyOutcome::Ready(Ok(()))
    }
}

fn topic_matches(pattern: &str, topic: &str) -> bool {
    if let Some(prefix) = pattern.strip_suffix('*') {
        topic.starts_with(prefix)
    } else {
        pattern == topic
    }
}

#[derive(Actor, Default)]
struct TopicBroker {
    routes: Vec<(String, Recipient<TopicEvent>)>,
}

#[messages]
impl TopicBroker {
    fn subscribe(&mut self, pattern: String, recipient: Recipient<TopicEvent>) -> usize {
        self.routes.push((pattern, recipient));
        self.routes.len()
    }

    fn publish(&mut self, topic: String, payload: String) -> usize {
        let mut count = 0;
        let event = TopicEvent {
            topic: topic.clone(),
            payload,
        };
        for (pattern, sub) in &self.routes {
            if topic_matches(pattern, &topic) && sub.send(event.clone()).is_ok() {
                count += 1;
            }
        }
        count
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sys = ActorSystem::local();
    let broker = sys.spawn_default::<TopicBroker>().await?;

    let btc_hits = Arc::new(AtomicU64::new(0));
    let all_hits = Arc::new(AtomicU64::new(0));

    let btc_sub = sys
        .spawn_actor(AuditListener {
            label: "btc-exact",
            received: Arc::clone(&btc_hits),
        })
        .await?;
    let wildcard_sub = sys
        .spawn_actor(AuditListener {
            label: "orders-wildcard",
            received: Arc::clone(&all_hits),
        })
        .await?;

    broker
        .call(Subscribe {
            pattern: String::from("orders.btc"),
            recipient: btc_sub.recipient::<TopicEvent>(),
        })
        .await?;
    broker
        .call(Subscribe {
            pattern: String::from("orders.*"),
            recipient: wildcard_sub.recipient::<TopicEvent>(),
        })
        .await?;

    assert_eq!(
        broker
            .call(Publish {
                topic: String::from("orders.btc"),
                payload: String::from("buy 2 BTC"),
            })
            .await?,
        2
    );
    assert_eq!(
        broker
            .call(Publish {
                topic: String::from("orders.eth"),
                payload: String::from("sell 5 ETH"),
            })
            .await?,
        1
    );

    while btc_hits.load(Ordering::Acquire) < 1 || all_hits.load(Ordering::Acquire) < 2 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(btc_hits.load(Ordering::Acquire), 1);
    assert_eq!(all_hits.load(Ordering::Acquire), 2);

    sys.shutdown(Duration::from_secs(2)).await?;
    Ok(())
}
