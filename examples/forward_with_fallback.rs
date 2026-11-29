#![forbid(unsafe_code)]

//! Lossless `ctx.try_forward` with graceful fallback when the primary actor is absent OR overloaded!
//!
//! When `ctx.try_forward(&primary, msg)` fails (e.g., `SendError::MailboxFull(msg)` or stopped),
//! Taozi **losslessly restores both the `msg` ownership AND the caller's `ReplyHandle` back to `ctx`**
//! so the gateway can transparently compute and return a fallback reply without ever leaking or panicking.

use std::sync::Arc;
use std::time::Duration;

use taozi::prelude::*;
use tokio::sync::Notify;

#[derive(Debug, PartialEq, Eq)]
struct ComputeError(&'static str);

#[derive(Actor)]
struct PrimaryCompute {
    stall_gate: Arc<Notify>,
}

#[messages]
impl PrimaryCompute {
    #[message(async)]
    async fn stall(&mut self) {
        self.stall_gate.notified().await;
    }

    fn compute(&self, value: i32) -> Result<i32, ComputeError> {
        if value > 0 {
            Ok(value * 2)
        } else {
            Err(ComputeError("primary requires positive value"))
        }
    }
}

#[derive(Actor, Default)]
struct Gateway {
    primary: Option<ActorPid<PrimaryCompute>>,
}

#[messages]
impl Gateway {
    fn set_primary(&mut self, primary: Option<ActorPid<PrimaryCompute>>) {
        self.primary = primary;
    }
}

impl Message<Compute> for Gateway {
    type Ok = i32;
    type Reject = ComputeError;

    fn handle(
        &mut self,
        msg: Compute,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        if let Some(ref primary) = self.primary {
            match ctx.try_forward(primary, msg) {
                Ok(delegated) => return delegated,
                Err(send_err) => {
                    // Ownership of `msg` AND the reply handle are BOTH seamlessly restored!
                    let recovered = send_err.into_inner();
                    println!("Primary overloaded ({recovered:?} recovered) -> using fallback (x3)");
                    return fallback_compute(recovered.value);
                }
            }
        }
        println!("No primary configured -> using fallback (x3) for {}", msg.value);
        fallback_compute(msg.value)
    }
}

fn fallback_compute(value: i32) -> ReplyOutcome<i32, ComputeError> {
    match value.cmp(&0) {
        std::cmp::Ordering::Greater => ReplyOutcome::Ready(Ok(value * 3)),
        std::cmp::Ordering::Equal => ReplyOutcome::Ready(Ok(1)),
        std::cmp::Ordering::Less => {
            ReplyOutcome::Ready(Err(ComputeError("fallback rejects negative value")))
        }
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sys = ActorSystem::local();
    let gateway = sys.spawn_default::<Gateway>().await?;

    // 1. No primary -> fallback (5 * 3 = 15)
    assert_eq!(gateway.call(Compute { value: 5 }).await?, 15);
    assert_eq!(gateway.call(Compute { value: 0 }).await?, 1);

    // 2. Attach primary with 1-slot mailbox -> normal forwarding (5 * 2 = 10)
    let gate = Arc::new(Notify::new());
    let gate_c = Arc::clone(&gate);
    let primary = sys
        .spawn(
            move || PrimaryCompute {
                stall_gate: Arc::clone(&gate_c),
            },
            SpawnOptions::new().with_mailbox_capacity(1),
        )
        .await?;
    gateway
        .call(SetPrimary {
            primary: Some(primary.clone()),
        })
        .await?;
    assert_eq!(gateway.call(Compute { value: 5 }).await?, 10);

    // 3. Stall & saturate primary's 1-slot mailbox -> `try_forward` recovers `msg` + ticket and runs fallback!
    let stall_task = tokio::spawn({
        let p = primary.clone();
        async move { p.call_async(Stall).await }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    primary.send(Compute { value: 1 })?; // fills the 1-slot mailbox
    assert_eq!(gateway.call(Compute { value: 7 }).await?, 21);

    gate.notify_waiters();
    stall_task.await??;
    sys.shutdown(Duration::from_secs(2)).await?;
    Ok(())
}
