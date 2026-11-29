#![forbid(unsafe_code)]

//! Ergonomic `#[derive(Actor)]` + `#[messages]` macro showcase.
//!
//! Demonstrates:
//! - Closed monomorphic enum (`#[actor(closed)]` + `#[messages(closed)]`) with 0 vtable & 0 boxing
//! - Returning arbitrary third-party / custom structs WITHOUT `#[derive(Reply)]` or `Debug`
//! - Mixing default fast synchronous methods with opt-in `#[message(async)]` handlers
//! - Business `Result<Ok, Reject>` and accessing `ctx: &mut ActorCtx<'_, Self>`

use std::time::Duration;

use taozi::prelude::*;

/// Plain external-style struct with NO `#[derive(Reply)]` and NO `taozi` traits!
#[derive(Debug, PartialEq, Eq)]
struct Invoice {
    id: u64,
    total_cents: u64,
}

#[derive(Debug, PartialEq, Eq)]
struct NegativeDiscount;

#[derive(Actor, Default)]
#[actor(closed)]
struct BillingActor {
    next_id: u64,
}

#[messages(closed)]
impl BillingActor {
    fn create_invoice(&mut self, amount_cents: u64, discount: i64) -> Result<Invoice, NegativeDiscount> {
        if discount < 0 {
            return Err(NegativeDiscount);
        }
        self.next_id += 1;
        let discount_u64 = u64::try_from(discount).unwrap_or(0);
        Ok(Invoice {
            id: self.next_id,
            total_cents: amount_cents.saturating_sub(discount_u64),
        })
    }

    #[message(async)]
    async fn fetch_tax_rate(&mut self, region: String) -> u64 {
        tokio::time::sleep(Duration::from_millis(5)).await;
        if region == "EU" { 20 } else { 8 }
    }

    fn shutdown_self(&mut self, ctx: &mut ActorCtx<'_, Self>) {
        println!("BillingActor {} stopping gracefully", ctx.pid());
        ctx.stop();
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sys = ActorSystem::local();
    let billing = sys.spawn_default::<BillingActor>().await?;

    let inv = billing
        .call(CreateInvoice {
            amount_cents: 1_000,
            discount: 150,
        })
        .await?;
    assert_eq!(inv, Invoice { id: 1, total_cents: 850 });
    println!("Created {inv:?}");

    let err = billing
        .call(CreateInvoice {
            amount_cents: 500,
            discount: -10,
        })
        .await;
    assert!(matches!(err, Err(CallError::Rejected(NegativeDiscount))));

    let rate = billing
        .call_async(FetchTaxRate {
            region: String::from("EU"),
        })
        .await?;
    assert_eq!(rate, 20);
    println!("Async tax rate for EU: {rate}%");

    billing.send(ShutdownSelf)?;
    sys.shutdown(Duration::from_secs(2)).await?;
    Ok(())
}
