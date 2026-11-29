#![forbid(unsafe_code)]

//! Cross-mode supervision (`PreserveRef`) + `Monitor` / `Link` / `TrapExit` example:
//! - Demonstrates `Actor::on_signal(Signal::Down | Signal::Exit)`.
//! - Demonstrates `MailboxRestartPolicy::PreserveRef` preserving `ActorRef`-routed messages
//!   across an actor restart.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use taozi::prelude::*;
use tokio::sync::Notify;

#[derive(Actor)]
#[actor(fault = &'static str)]
pub struct Worker {
    incarnation: u64,
    processed: Arc<AtomicU64>,
}

#[messages]
impl Worker {
    pub fn work(&mut self, value: u64) -> (u64, u64) {
        self.processed.fetch_add(value, Ordering::AcqRel);
        (self.incarnation, value)
    }

    pub fn crash(
        &mut self,
        ctx: &mut Context<'_, Self, (), Infallible>,
    ) -> ReplyOutcome<(), Infallible> {
        ctx.fail("worker_boom")
    }
}

#[derive(Actor)]
#[actor(on_signal = Self::handle_signal)]
pub struct Watcher {
    downs: Arc<AtomicU64>,
    exits: Arc<AtomicU64>,
    done: Arc<Notify>,
}

impl Watcher {
    #[allow(clippy::unnecessary_wraps)]
    fn handle_signal(
        &mut self,
        sig: Signal,
        _ctx: &mut ActorCtx<'_, Self>,
    ) -> Result<(), Infallible> {
        match sig {
            Signal::Down(down) => {
                println!(
                    "Watcher received Signal::Down for {} ({:?})",
                    down.pid, down.reason
                );
                self.downs.fetch_add(1, Ordering::AcqRel);
            }
            Signal::Exit(exit) => {
                println!(
                    "Watcher trapped Signal::Exit from {} ({:?})",
                    exit.pid, exit.reason
                );
                self.exits.fetch_add(1, Ordering::AcqRel);
            }
        }
        if self.downs.load(Ordering::Acquire) >= 1 && self.exits.load(Ordering::Acquire) >= 1 {
            self.done.notify_waiters();
        }
        Ok(())
    }
}

#[messages]
impl Watcher {
    /// Monitors and links to `target` with `trap_exit` enabled.
    ///
    /// # Panics
    /// Panics if monitor or link capacity is exceeded.
    #[allow(clippy::needless_pass_by_value)]
    pub fn watch_both(&mut self, target: Pid, ctx: &mut ActorCtx<'_, Self>) {
        ctx.set_trap_exit(true);
        ctx.monitor(&target).expect("monitor quota");
        ctx.link(&target).expect("link quota");
    }
}

#[derive(Actor)]
pub struct RootSupervisor {
    next_inc: Arc<AtomicU64>,
    processed: Arc<AtomicU64>,
}

#[messages]
impl RootSupervisor {
    /// Spawns a supervised `Worker` with `MailboxRestartPolicy::PreserveRef`.
    ///
    /// # Panics
    /// Panics if spawning the child fails.
    pub fn spawn_worker(&mut self, ctx: &mut ActorCtx<'_, Self>) -> ActorPid<Worker> {
        ctx.set_strategy(Strategy::OneForOne, 5, Duration::from_secs(10));
        let next_inc = Arc::clone(&self.next_inc);
        let processed = Arc::clone(&self.processed);
        ctx.spawn_child(
            move || {
                let inc = next_inc.fetch_add(1, Ordering::AcqRel) + 1;
                Worker {
                    incarnation: inc,
                    processed: Arc::clone(&processed),
                }
            },
            SpawnOptions::new()
                .with_name("worker")
                .with_restart_policy(RestartPolicy::Permanent)
                .with_mailbox_restart_policy(MailboxRestartPolicy::PreserveRef),
        )
        .expect("spawn_child")
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sys = ActorSystem::try_builder("supervision_node")?
        .worker_count(2)
        .build();

    let next_inc = Arc::new(AtomicU64::new(0));
    let processed = Arc::new(AtomicU64::new(0));
    let downs = Arc::new(AtomicU64::new(0));
    let exits = Arc::new(AtomicU64::new(0));
    let done = Arc::new(Notify::new());

    let sup = sys
        .spawn(
            {
                let next_inc = Arc::clone(&next_inc);
                let processed = Arc::clone(&processed);
                move || RootSupervisor {
                    next_inc: Arc::clone(&next_inc),
                    processed: Arc::clone(&processed),
                }
            },
            SpawnOptions::new().with_name("root"),
        )
        .await?;

    let watcher = sys
        .spawn(
            {
                let downs = Arc::clone(&downs);
                let exits = Arc::clone(&exits);
                let done = Arc::clone(&done);
                move || Watcher {
                    downs: Arc::clone(&downs),
                    exits: Arc::clone(&exits),
                    done: Arc::clone(&done),
                }
            },
            SpawnOptions::new().with_name("watcher"),
        )
        .await?;

    let worker_pid = sup.call(SpawnWorker).await?;
    let worker_ref = sys.actor_ref::<Worker>("root/worker")?;
    watcher
        .call(WatchBoth {
            target: worker_pid.pid().clone(),
        })
        .await?;

    assert_eq!(worker_ref.call(Work { value: 10 }).await?, (1, 10));

    let notified = done.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();

    let _ = worker_pid.call(Crash).await;
    tokio::time::timeout(Duration::from_secs(3), notified).await?;
    while next_inc.load(Ordering::Acquire) < 2 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    assert_eq!(worker_ref.call(Work { value: 32 }).await?, (2, 32));
    assert_eq!(processed.load(Ordering::Acquire), 42);
    println!(
        "Supervision restart complete: downs={}, exits={}, total_processed={}",
        downs.load(Ordering::Acquire),
        exits.load(Ordering::Acquire),
        processed.load(Ordering::Acquire),
    );

    sys.shutdown(Duration::from_secs(3)).await?;
    Ok(())
}
