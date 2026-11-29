#![forbid(unsafe_code)]

//! Tier B (`Pinned`) `!Send` thread-per-core example (Taozi's signature dual-mode feature).
//!
//! Demonstrates:
//! - Spawning `!Send` actors holding `Rc<RefCell<...>>` on CPU-pinned shards (`spawn_sharded`)
//! - `#[message(local_async)]` awaiting `!Send` futures directly on the shard's `LocalSet`
//! - `ctx.spawn_child_local(...)` spawning a child whose factory closure captures the parent's `Rc`!
//! - Same-core 0-lock / 0-atomic message delivery while external threads use the exact same `Send + Sync` `ActorPid<A>`

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use taozi::prelude::*;

/// Child actor sharing the exact same thread-local `Rc<RefCell<Vec<String>>>` with its parent!
#[derive(Actor)]
struct LocalAuditLog {
    shared_log: Rc<RefCell<Vec<String>>>,
}

#[messages]
impl LocalAuditLog {
    fn append(&mut self, entry: String) -> usize {
        let mut log = self.shared_log.borrow_mut();
        log.push(entry);
        log.len()
    }
}

#[derive(Actor)]
struct AccountShard {
    account_id: String,
    balance: Rc<RefCell<i64>>,
    audit_log: Rc<RefCell<Vec<String>>>,
    auditor: Option<ActorPid<LocalAuditLog>>,
}

#[messages]
impl AccountShard {
    /// Spawns a `!Send` child on the EXACT same pinned core capturing `Rc::clone(&self.audit_log)`!
    fn init_local_auditor(&mut self, ctx: &mut ActorCtx<'_, Self>) {
        let shared = Rc::clone(&self.audit_log);
        let child = ctx
            .spawn_child_local(
                move || LocalAuditLog {
                    shared_log: Rc::clone(&shared),
                },
                SpawnOptions::new().with_name("auditor"),
            )
            .expect("spawn_child_local on pinned shard");
        self.auditor = Some(child);
    }

    fn deposit(&mut self, amount: i64) -> i64 {
        let mut bal = self.balance.borrow_mut();
        *bal += amount;
        // Same-core `send` to `self.auditor` takes the 0-lock, 0-atomic local queue fast path!
        if let Some(ref auditor) = self.auditor {
            let _ = auditor.send(Append {
                entry: format!("{}:+{amount}", self.account_id),
            });
        }
        *bal
    }

    /// `#[message(local_async)]` can hold `Rc` across `.await` points on the pinned `LocalSet`!
    #[message(local_async)]
    async fn async_balance_check(&mut self) -> (i64, usize) {
        let bal_rc = Rc::clone(&self.balance);
        let log_rc = Rc::clone(&self.audit_log);
        tokio::time::sleep(Duration::from_millis(5)).await;
        (*bal_rc.borrow(), log_rc.borrow().len())
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sys = ActorSystem::try_builder("pinned_demo")?
        .worker_count(2)
        .pinned_shards(2)
        .build();

    // Consistently hash `"acct-42"` to a Tier B pinned shard.
    let acct = sys
        .spawn_sharded(
            "acct-42",
            || AccountShard {
                account_id: String::from("acct-42"),
                balance: Rc::new(RefCell::new(100)),
                audit_log: Rc::new(RefCell::new(Vec::new())),
                auditor: None,
            },
            SpawnOptions::new().with_name("acct_42"),
        )
        .await?;

    acct.call(InitLocalAuditor).await?;
    assert_eq!(acct.call(Deposit { amount: 50 }).await?, 150);
    assert_eq!(acct.call(Deposit { amount: 25 }).await?, 175);

    let (balance, log_len) = acct.call_local_async(AsyncBalanceCheck).await?;
    assert_eq!(balance, 175);
    assert_eq!(log_len, 2);
    println!(
        "Account pinned on {:?}: balance={balance}, local audit entries={log_len}",
        acct.pid().shard
    );

    sys.shutdown(Duration::from_secs(2)).await?;
    Ok(())
}
