#![forbid(unsafe_code)]

//! Supervised round-robin `WorkerPool` with `Dispatch` and `Broadcast`.
//!
//! Demonstrates how easily a self-healing worker pool can be composed in ~50 lines
//! using `spawn_child` + `ActorRef` + `Strategy::OneForOne` (zero extra crates required!).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use taozi::prelude::*;

#[derive(Actor)]
#[actor(fault = &'static str)]
struct PoolWorker {
    slot: usize,
    incarnation: u64,
    handled: Arc<AtomicU64>,
}

#[messages]
impl PoolWorker {
    fn execute(&mut self, job_id: u64) -> (usize, u64, u64) {
        self.handled.fetch_add(1, Ordering::AcqRel);
        (self.slot, self.incarnation, job_id)
    }

    fn crash_worker(&mut self, ctx: &mut Context<'_, Self, (), Infallible>) -> ReplyOutcome<(), Infallible> {
        ctx.fail("worker_fault")
    }
}

#[derive(Actor)]
struct WorkerPool {
    size: usize,
    next: usize,
    workers: Vec<ActorRef<PoolWorker>>,
    restarts: Arc<AtomicU64>,
    handled: Arc<AtomicU64>,
}

#[messages]
impl WorkerPool {
    fn init_pool(&mut self, ctx: &mut ActorCtx<'_, Self>) {
        ctx.set_strategy(Strategy::OneForOne, 20, Duration::from_secs(10));
        for slot in 0..self.size {
            let name = format!("w_{slot}");
            let inc = Arc::new(AtomicU64::new(0));
            let restarts = Arc::clone(&self.restarts);
            let handled = Arc::clone(&self.handled);
            ctx.spawn_child(
                move || {
                    let incarnation = inc.fetch_add(1, Ordering::AcqRel) + 1;
                    if incarnation > 1 {
                        restarts.fetch_add(1, Ordering::AcqRel);
                    }
                    PoolWorker {
                        slot,
                        incarnation,
                        handled: Arc::clone(&handled),
                    }
                },
                SpawnOptions::new()
                    .with_name(name.clone())
                    .with_restart_policy(RestartPolicy::Permanent),
            )
            .expect("spawn pool worker");
            let wref = ctx
                .actor_ref::<PoolWorker>(&format!("pool/{name}"))
                .expect("valid child ref");
            self.workers.push(wref);
        }
    }

    /// Round-robin zero-allocation forwarding to the next worker!
    fn dispatch(
        &mut self,
        job_id: u64,
        ctx: &mut Context<'_, Self, (usize, u64, u64), Infallible>,
    ) -> ReplyOutcome<(usize, u64, u64), Infallible> {
        let worker = &self.workers[self.next % self.workers.len()];
        self.next = self.next.wrapping_add(1);
        ctx.try_forward(worker, Execute { job_id })
            .expect("forward to healthy worker")
    }

    /// Broadcasts a fault across every worker to verify automatic pool self-healing.
    fn broadcast_crash(&mut self) {
        for w in &self.workers {
            let _ = w.send(CrashWorker);
        }
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sys = ActorSystem::local();
    let restarts = Arc::new(AtomicU64::new(0));
    let handled = Arc::new(AtomicU64::new(0));

    let pool = sys
        .spawn_named(
            "pool",
            WorkerPool {
                size: 4,
                next: 0,
                workers: Vec::new(),
                restarts: Arc::clone(&restarts),
                handled: Arc::clone(&handled),
            },
        )
        .await?;
    pool.call(InitPool).await?;

    // Dispatch 4 jobs -> round-robin across slots 0..4, incarnation 1.
    for job_id in 0..4 {
        let (slot, inc, id) = pool.call(Dispatch { job_id }).await?;
        assert_eq!((slot, inc, id), (usize::try_from(job_id)?, 1, job_id));
    }

    // Crash all 4 workers -> supervisor automatically rebuilds all 4 to incarnation 2!
    pool.send(BroadcastCrash)?;
    while restarts.load(Ordering::Acquire) < 4 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    for job_id in 10..14 {
        let (slot, inc, id) = pool.call(Dispatch { job_id }).await?;
        assert_eq!(inc, 2);
        println!("Recovered worker slot={slot} inc={inc} handled job={id}");
    }
    assert_eq!(handled.load(Ordering::Acquire), 8);

    sys.shutdown(Duration::from_secs(2)).await?;
    Ok(())
}
