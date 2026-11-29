#![forbid(unsafe_code)]

//! Attaching multiple concurrent async streams into an actor via `ctx.pipe` + backpressure.
//!
//! Demonstrates feeding two asynchronous `tokio::sync::mpsc` streams into a single actor
//! without blocking the actor's mailbox, with explicit stream `Started` / `Item` / `Finished`
//! lifecycle notifications and graceful shutdown once all streams complete.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use taozi::prelude::*;
use tokio::sync::{Notify, mpsc};

#[derive(Actor)]
struct StreamConsumer {
    sum: Arc<AtomicU64>,
    active_streams: usize,
    all_done: Arc<Notify>,
}

#[messages]
impl StreamConsumer {
    /// Attaches an async stream receiver to this actor using `ctx.pipe` (bound to incarnation lifetime!).
    fn attach_stream(
        &mut self,
        name: &'static str,
        mut rx: mpsc::Receiver<u64>,
        ctx: &mut ActorCtx<'_, Self>,
    ) {
        self.active_streams += 1;
        let self_pid = ctx.self_pid();
        println!("Attached stream `{name}` (active={})", self.active_streams);

        ctx.pipe(
            async move {
                while let Some(item) = rx.recv().await {
                    // Explicit backpressure (`send_wait`) ensures fast streams never drop items!
                    if self_pid
                        .send_wait(StreamItem { name, value: item })
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
                // Send `StreamFinished` on the SAME business mailbox so it is strictly FIFO-ordered
                // after the final `StreamItem` (never racing ahead on `sys_queue`!).
                let _ = self_pid.send_wait(StreamFinished { name }).await;
            },
            |_actor, (), _ctx| {},
        )
        .expect("pipe quota");
    }

    fn stream_item(&mut self, name: &'static str, value: u64) {
        let total = self.sum.fetch_add(value, Ordering::AcqRel) + value;
        println!("  [{name}] +{value} -> total={total}");
    }

    fn stream_finished(&mut self, name: &'static str) {
        self.active_streams = self.active_streams.saturating_sub(1);
        println!(
            "Stream `{name}` finished (remaining={})",
            self.active_streams
        );
        if self.active_streams == 0 {
            self.all_done.notify_waiters();
        }
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sys = ActorSystem::local();
    let sum = Arc::new(AtomicU64::new(0));
    let all_done = Arc::new(Notify::new());

    let consumer = sys
        .spawn_actor(StreamConsumer {
            sum: Arc::clone(&sum),
            active_streams: 0,
            all_done: Arc::clone(&all_done),
        })
        .await?;

    let (tx1, rx1) = mpsc::channel(4);
    let (tx2, rx2) = mpsc::channel(4);

    let notified = all_done.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();

    consumer.call(AttachStream { name: "fast", rx: rx1 }).await?;
    consumer.call(AttachStream { name: "paced", rx: rx2 }).await?;

    tokio::spawn(async move {
        for v in 1..=5 {
            let _ = tx1.send(v).await;
        }
    });
    tokio::spawn(async move {
        for v in [10, 20, 30] {
            tokio::time::sleep(Duration::from_millis(5)).await;
            let _ = tx2.send(v).await;
        }
    });

    tokio::time::timeout(Duration::from_secs(3), notified).await?;
    assert_eq!(sum.load(Ordering::Acquire), 15 + 60);
    println!("All attached streams drained cleanly; final sum = {}", sum.load(Ordering::Acquire));

    sys.shutdown(Duration::from_secs(2)).await?;
    Ok(())
}
