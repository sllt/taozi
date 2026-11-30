#![forbid(unsafe_code)]

//! Minimal hello-world actor using manual `Message<M>` trait implementations.
//!
//! Demonstrates:
//! - `ActorSystem::local()` + `sys.spawn_default::<Counter>()` (zero global singletons!)
//! - Zero-allocation `call` (request/reply) vs. synchronous non-blocking `send` & `send_wait`
//! - Orthogonal error model: business `Reject` (`Err(e)`) NEVER crashes the actor,
//!   whereas explicit `ctx.fail(...)` terminates the actor cleanly.

use std::time::Duration;

use taozi::prelude::*;

#[derive(Actor, Default)]
#[actor(fault = &'static str)]
struct Counter {
    count: i64,
}

#[derive(Debug)]
struct Inc {
    amount: u32,
}

impl Message<Inc> for Counter {
    type Reply = i64;

    fn handle(&mut self, msg: Inc, _ctx: &mut Context<'_, Self, Self::Reply>) -> Self::Reply {
        self.count += i64::from(msg.amount);
        println!("Incrementing count by {} -> {}", msg.amount, self.count);
        self.count
    }
}

/// Returns a business rejection (`Result::Err`) — does NOT kill the actor!
#[derive(Debug)]
struct DivideBy(i64);

impl Message<DivideBy> for Counter {
    type Reply = Result<i64, &'static str>;

    fn handle(
        &mut self,
        DivideBy(divisor): DivideBy,
        _ctx: &mut Context<'_, Self, Self::Reply>,
    ) -> Self::Reply {
        if divisor == 0 {
            Err("division by zero")
        } else {
            Ok(self.count / divisor)
        }
    }
}

/// Triggers an explicit fatal actor fault via `ctx.fail(...)`.
struct ForceFault;

impl Message<ForceFault> for Counter {
    type Reply = ReplyOutcome;

    fn handle(&mut self, _msg: ForceFault, ctx: &mut Context<'_, Self, Self::Reply>) -> Self::Reply {
        ctx.fail("fatal_hardware_error")
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sys = ActorSystem::local();
    let counter = sys.spawn_default::<Counter>().await?;

    // 1. Synchronous request/reply (`call`)
    let count = counter.call(Inc { amount: 3 }).await?;
    assert_eq!(count, 3);

    // 2. Non-blocking fire-and-forget (`send`) & explicit backpressure (`send_wait`)
    counter.send(Inc { amount: 50 })?;
    counter.send_wait(Inc { amount: 7 }).await?;

    let count = counter.call(Inc { amount: 0 }).await?;
    assert_eq!(count, 60);
    println!("Count is {count}");

    // 3. Business rejection never kills the actor (both on `call` and `send`!).
    let rej = counter.call(DivideBy(0)).await;
    assert!(matches!(rej, Err(CallError::Rejected("division by zero"))));
    counter.send(DivideBy(0))?;
    assert_eq!(counter.call(DivideBy(3)).await?, 20);
    println!("Actor survived business rejection cleanly; 60 / 3 = 20");

    // 4. Only `ctx.fail(...)` (or panic) stops the actor with a fault.
    let _ = counter.call(ForceFault).await;
    assert!(counter.call(Inc { amount: 1 }).await.is_err());
    println!("Actor stopped after explicit ctx.fail(...)");

    sys.shutdown(Duration::from_secs(2)).await?;
    Ok(())
}
