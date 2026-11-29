#![forbid(unsafe_code)]

//! Sharded `ctx.send_after` timers (`TimerRef` detach vs. cancel) and zero-copy `ctx.sender()`.
//!
//! Demonstrates:
//! - Scheduling periodic/delayed self-messages backed by Taozi's constant-task sharded `DelayQueue`
//! - Canceling a scheduled timer via `TimerRef::cancel()` before it fires
//! - Inspecting `ctx.sender()` on incoming messages without manually stuffing a handle in every payload

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use taozi::prelude::*;
use tokio::sync::Notify;

#[derive(Actor)]
struct HeartbeatActor {
    ticks: Arc<AtomicU64>,
    canceled_fired: Arc<AtomicU64>,
    done: Arc<Notify>,
    last_sender: Option<String>,
}

#[messages]
impl HeartbeatActor {
    fn start_schedule(&mut self, ctx: &mut ActorCtx<'_, Self>) {
        // Detaching a `TimerRef` (dropping it) keeps the timer active.
        let _ = ctx.send_after(Duration::from_millis(15), Tick { seq: 1 });

        // Explicitly canceling a `TimerRef` guarantees the message never fires.
        let cancel_me = ctx
            .send_after(Duration::from_millis(20), ShouldNotFire)
            .expect("schedule cancelable timer");
        assert!(cancel_me.cancel());
    }

    fn tick(&mut self, seq: u64, ctx: &mut ActorCtx<'_, Self>) {
        let count = self.ticks.fetch_add(1, Ordering::AcqRel) + 1;
        println!("Timer tick #{seq} (total={count}) on {}", ctx.pid());
        if seq < 3 {
            let _ = ctx.send_after(Duration::from_millis(10), Tick { seq: seq + 1 });
        } else {
            self.done.notify_waiters();
        }
    }

    fn should_not_fire(&mut self) {
        self.canceled_fired.fetch_add(1, Ordering::AcqRel);
    }

    fn greet(&mut self, ctx: &mut ActorCtx<'_, Self>) -> Option<String> {
        let seen = ctx.sender().map(ToString::to_string);
        self.last_sender.clone_from(&seen);
        seen
    }
}

#[derive(Actor)]
struct CallerActor {
    target: ActorPid<HeartbeatActor>,
}

#[messages]
impl CallerActor {
    fn ping_target(
        &mut self,
        ctx: &mut Context<'_, Self, Option<String>, Infallible>,
    ) -> ReplyOutcome<Option<String>, Infallible> {
        let (outcome, ticket) = ctx.defer();
        let target = self.target.clone();
        ctx.request(&target, Greet, Some(Duration::from_secs(2)), move |_a, res, _c| {
            if let Some(ticket) = ticket {
                ticket.reply(res.ok().flatten());
            }
        })
        .expect("request quota");
        outcome
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sys = ActorSystem::try_new("timer_node")?;

    let ticks = Arc::new(AtomicU64::new(0));
    let canceled_fired = Arc::new(AtomicU64::new(0));
    let done = Arc::new(Notify::new());

    let hb = sys
        .spawn_named(
            "heartbeat",
            HeartbeatActor {
                ticks: Arc::clone(&ticks),
                canceled_fired: Arc::clone(&canceled_fired),
                done: Arc::clone(&done),
                last_sender: None,
            },
        )
        .await?;

    let caller = sys
        .spawn_named("caller", CallerActor { target: hb.clone() })
        .await?;

    // Zero-copy `ctx.sender()` automatically identifies the sending actor!
    let seen_sender = caller.call(PingTarget).await?;
    println!("HeartbeatActor observed ctx.sender() = {seen_sender:?}");
    assert!(seen_sender.is_some());

    // Drive 3 chained timer ticks while verifying the canceled timer never fires.
    let notified = done.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    hb.send(StartSchedule)?;
    tokio::time::timeout(Duration::from_secs(2), notified).await?;
    tokio::time::sleep(Duration::from_millis(30)).await;

    assert_eq!(ticks.load(Ordering::Acquire), 3);
    assert_eq!(canceled_fired.load(Ordering::Acquire), 0);

    sys.shutdown(Duration::from_secs(2)).await?;
    Ok(())
}
