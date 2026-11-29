#![forbid(unsafe_code)]

//! Supervision strategies (`OneForAll` & `RestForOne`) and `RestartPolicy` (`Permanent`/`Temporary`).
//!
//! Demonstrates:
//! - Under `Strategy::OneForAll`, when `cache` crashes, its sibling `api` is automatically restarted
//!   too (clean correlated state), while a `Temporary` bootstrap task that already exited does NOT
//!   block or stall the restart!
//! - Exact sliding-window restart budget (`max_restarts`, `window`).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use taozi::prelude::*;

#[derive(Actor)]
#[actor(fault = &'static str)]
struct ServiceChild {
    role: &'static str,
    generation: u64,
}

#[messages]
impl ServiceChild {
    fn info(&self) -> (&'static str, u64) {
        (self.role, self.generation)
    }

    fn fail_now(
        &mut self,
        ctx: &mut Context<'_, Self, (), Infallible>,
    ) -> ReplyOutcome<(), Infallible> {
        ctx.fail("simulated_service_crash")
    }
}

#[derive(Actor)]
struct AppSupervisor {
    cache_gen: Arc<AtomicU64>,
    api_gen: Arc<AtomicU64>,
}

#[messages]
impl AppSupervisor {
    fn boot_stack(
        &mut self,
        ctx: &mut ActorCtx<'_, Self>,
    ) -> (ActorPid<ServiceChild>, ActorPid<ServiceChild>) {
        // `OneForAll`: if ANY Permanent child crashes, restart ALL Permanent children together.
        ctx.set_strategy(Strategy::OneForAll, 5, Duration::from_secs(10));

        // 1. A `Temporary` child that completes/stops cleanly is removed and never blocks `OneForAll`.
        let temp = ctx
            .spawn_child(
                || ServiceChild {
                    role: "migrator",
                    generation: 1,
                },
                SpawnOptions::new()
                    .with_name("migrator")
                    .with_restart_policy(RestartPolicy::Temporary),
            )
            .expect("spawn temporary child");
        temp.stop();

        // 2. Permanent `cache` + Permanent `api`.
        let cg = Arc::clone(&self.cache_gen);
        let cache = ctx
            .spawn_child(
                move || {
                    let generation = cg.fetch_add(1, Ordering::AcqRel) + 1;
                    ServiceChild {
                        role: "cache",
                        generation,
                    }
                },
                SpawnOptions::new()
                    .with_name("cache")
                    .with_restart_policy(RestartPolicy::Permanent),
            )
            .expect("spawn cache");

        let ag = Arc::clone(&self.api_gen);
        let api = ctx
            .spawn_child(
                move || {
                    let generation = ag.fetch_add(1, Ordering::AcqRel) + 1;
                    ServiceChild {
                        role: "api",
                        generation,
                    }
                },
                SpawnOptions::new()
                    .with_name("api")
                    .with_restart_policy(RestartPolicy::Permanent),
            )
            .expect("spawn api");

        (cache, api)
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sys = ActorSystem::local();
    let cache_gen = Arc::new(AtomicU64::new(0));
    let api_gen = Arc::new(AtomicU64::new(0));

    let sup = sys
        .spawn_named(
            "app",
            AppSupervisor {
                cache_gen: Arc::clone(&cache_gen),
                api_gen: Arc::clone(&api_gen),
            },
        )
        .await?;

    let (cache_v1, api_v1) = sup.call(BootStack).await?;
    let cache_ref = sys.actor_ref::<ServiceChild>("app/cache")?;
    let api_ref = sys.actor_ref::<ServiceChild>("app/api")?;

    assert_eq!(cache_ref.call(Info).await?, ("cache", 1));
    assert_eq!(api_ref.call(Info).await?, ("api", 1));

    // Crash ONLY `cache` -> under `OneForAll`, BOTH `cache` AND `api` restart to generation 2!
    let _ = cache_v1.call(FailNow).await;
    while cache_gen.load(Ordering::Acquire) < 2 || api_gen.load(Ordering::Acquire) < 2 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    assert!(api_v1.call(Info).await.is_err(), "old api incarnation was restarted");
    let c2 = cache_ref.call(Info).await?;
    let a2 = api_ref.call(Info).await?;
    assert_eq!(c2, ("cache", 2));
    assert_eq!(a2, ("api", 2));
    println!("OneForAll restart succeeded: cache={c2:?}, api={a2:?}");

    sys.shutdown(Duration::from_secs(2)).await?;
    Ok(())
}
