#![forbid(unsafe_code)]

//! Non-blocking async orchestration with `ctx.defer()`, `ctx.request()`, and `ctx.pipe()`.
//!
//! Unlike `#[message(async)]` (which serializes the actor until `.await` finishes),
//! `ctx.defer()` + `ctx.request()` / `ctx.pipe()` let a synchronous actor stay 100% responsive
//! to other messages while multiple background RPCs and async I/O futures run concurrently!

use std::time::Duration;

use taozi::prelude::*;

#[derive(Actor)]
struct PriceFeed;

#[messages]
impl PriceFeed {
    fn spot_price(&self, symbol: String) -> u64 {
        if symbol == "BTC" { 65_000 } else { 3_200 }
    }
}

#[derive(Actor)]
struct QuoteAggregator {
    feed: ActorPid<PriceFeed>,
    cache_hits: u64,
}

#[messages]
impl QuoteAggregator {
    /// Stays responsive while awaiting a downstream actor via `ctx.request(...)` + `ctx.defer()`.
    fn quoted_usd(
        &mut self,
        symbol: String,
        qty: u64,
        ctx: &mut Context<'_, Self, u64, Infallible>,
    ) -> ReplyOutcome<u64, Infallible> {
        let (outcome, ticket) = ctx.defer();
        let feed = self.feed.clone();
        ctx.request(
            &feed,
            SpotPrice { symbol },
            Some(Duration::from_secs(2)),
            move |actor, res, _ctx| {
                actor.cache_hits += 1;
                let total = res.unwrap_or(0) * qty;
                if let Some(ticket) = ticket {
                    ticket.reply(total);
                }
            },
        )
        .expect("request quota");
        outcome
    }

    /// Runs an arbitrary external async `Future` via `ctx.pipe(...)` and delivers the result
    /// back into the actor's isolated `sys_queue` callback.
    fn fetch_external_fee(
        &mut self,
        order_usd: u64,
        ctx: &mut Context<'_, Self, u64, Infallible>,
    ) -> ReplyOutcome<u64, Infallible> {
        let (outcome, ticket) = ctx.defer();
        ctx.pipe(
            async move {
                tokio::time::sleep(Duration::from_millis(10)).await;
                order_usd / 1_000 // 10 bps fee
            },
            move |_actor, fee_usd, _ctx| {
                if let Some(ticket) = ticket {
                    ticket.reply(fee_usd);
                }
            },
        )
        .expect("pipe quota");
        outcome
    }

    fn stats(&self) -> u64 {
        self.cache_hits
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sys = ActorSystem::local();
    let feed = sys.spawn_actor(PriceFeed).await?;
    let agg = sys
        .spawn_actor(QuoteAggregator {
            feed,
            cache_hits: 0,
        })
        .await?;

    let usd = agg
        .call(QuotedUsd {
            symbol: String::from("BTC"),
            qty: 2,
        })
        .await?;
    let fee = agg.call(FetchExternalFee { order_usd: usd }).await?;
    let hits = agg.call(Stats).await?;

    println!("2 BTC = ${usd}, external fee = ${fee}, requests served = {hits}");
    assert_eq!(usd, 130_000);
    assert_eq!(fee, 130);
    assert_eq!(hits, 1);

    sys.shutdown(Duration::from_secs(2)).await?;
    Ok(())
}
