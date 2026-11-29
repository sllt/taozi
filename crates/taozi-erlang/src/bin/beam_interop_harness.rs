#![forbid(unsafe_code)]

//! Real Erlang/OTP 27/28/29 BEAM node interop harness (`E1.1` + `E1.2` verification gate).
//!
//! Connects over REAL EPMD v4 (`127.0.0.1:4369`) to a genuine OTP BEAM node and exports:
//! - `book_btc` (`export_ref` -> supervised Tier B `!Send` `Pinned` actor with `Rc<RefCell<...>>`)
//! - `shared_echo` (`export_pid` -> Tier A `Shared` actor echoing large 256 KiB fragmented payloads)
//! - `slow_svc` (`export_pid` -> mailbox capacity 1 actor for `{error, overloaded}` + `DropWithDeadLetter`)
//! - `reent_svc` (`export_pid` -> Tier B `!Send` actor calling back into BEAM `beam_coord` via `ErlangCtxExt::request_erlang`)

use std::cell::RefCell;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use erlang_dist::{DistConfig, GenTarget, NodeDirectory, Term};
use serde::{Deserialize, Serialize};
use taozi::prelude::*;
use taozi_erlang::{CastOverloadPolicy, ErlangBridge, ErlangCtxExt, ExportOptions};
use tokio::sync::Notify;

#[derive(Debug, Clone, PartialEq, Eq, WireSchema, Serialize, Deserialize)]
struct NoLiquidity;

#[derive(Actor)]
#[actor(closed, fault = &'static str)]
struct PinnedBook {
    bids: Rc<RefCell<Vec<(u64, u64)>>>,
    seq_log: Rc<RefCell<Vec<u64>>>,
    incarnation: u64,
}

#[allow(clippy::unused_self)]
#[messages(closed, remote, erlang(export), derive(Serialize, Deserialize))]
impl PinnedBook {
    #[message(remote = "book.place_bid", version = 1)]
    pub fn place_bid(&mut self, price: u64, qty: u64) -> Result<u64, NoLiquidity> {
        if qty == 0 {
            return Err(NoLiquidity);
        }
        let mut bids = self.bids.borrow_mut();
        bids.push((price, qty));
        Ok(bids.len() as u64)
    }

    #[message(erlang_reply = "raw")]
    pub fn depth(&self) -> u64 {
        self.bids.borrow().len() as u64
    }

    #[message(erlang_reply = "raw")]
    pub fn incarnation(&self) -> u64 {
        self.incarnation
    }

    pub fn push_seq(&mut self, seq: u64) {
        self.seq_log.borrow_mut().push(seq);
    }

    #[message(erlang_reply = "raw")]
    pub fn snapshot_seq(&self) -> Vec<u64> {
        self.seq_log.borrow().clone()
    }

    pub fn reply_and_crash(
        &mut self,
        tag: String,
        ctx: &mut Context<'_, Self, String, Infallible>,
    ) -> ReplyOutcome<String, Infallible> {
        // Reply first via deferred ticket AND immediately fail this incarnation so
        // `Reply-before-DOWN` delivers `{ok, tag}` strictly before `{'DOWN', ...}`
        // AND the supervisor immediately restarts a fresh incarnation!
        let (_outcome, maybe_ticket) = ctx.defer();
        if let Some(ticket) = maybe_ticket {
            ticket.reply(tag);
        }
        ctx.fail("intentional_beam_crash_test")
    }
}

#[derive(Actor)]
struct BookSup {
    inc: Arc<AtomicU64>,
}

#[messages]
impl BookSup {
    pub fn start_book(&mut self, ctx: &mut ActorCtx<'_, Self>) -> ActorPid<PinnedBook> {
        ctx.set_strategy(Strategy::OneForOne, 10, Duration::from_secs(30));
        let inc = Arc::clone(&self.inc);
        ctx.spawn_child_pinned(
            ShardId(0),
            move || {
                let n = inc.fetch_add(1, Ordering::AcqRel) + 1;
                PinnedBook {
                    bids: Rc::new(RefCell::new(Vec::new())),
                    seq_log: Rc::new(RefCell::new(Vec::new())),
                    incarnation: n,
                }
            },
            SpawnOptions::new()
                .with_name("book_btc")
                .with_restart_policy(RestartPolicy::Permanent),
        )
        .expect("spawn_child_pinned")
    }
}

#[derive(Actor)]
struct SharedEcho {
    slow_gate: Arc<Notify>,
}

#[allow(clippy::unused_self)]
#[messages(erlang(export), derive(Serialize, Deserialize))]
impl SharedEcho {
    #[message(erlang_reply = "raw")]
    pub fn echo_blob(&self, data: Vec<u8>) -> Vec<u8> {
        data
    }

    #[message(erlang_reply = "raw")]
    pub fn release_slow_gate(&self) -> u64 {
        self.slow_gate.notify_waiters();
        1
    }
}

#[derive(Actor)]
struct SlowSvc {
    gate: Arc<Notify>,
}

#[allow(clippy::unused_self)]
#[messages(erlang(export), derive(Serialize, Deserialize))]
impl SlowSvc {
    #[message(async)]
    pub async fn hold(&mut self) -> u64 {
        self.gate.notified().await;
        1
    }

    #[message(erlang_reply = "raw")]
    pub fn quick(&self, x: u64) -> u64 {
        x + 1
    }
}

#[derive(Actor)]
#[actor(closed)]
struct ReentSvc {
    value: Rc<RefCell<u64>>,
    bridge: ErlangBridge,
    beam_node: String,
}

#[messages(closed, erlang(export), derive(Serialize, Deserialize))]
impl ReentSvc {
    #[message(erlang_reply = "raw")]
    pub fn get_value(&self) -> u64 {
        *self.value.borrow()
    }

    #[message(erlang_reply = "raw")]
    pub fn roundtrip_beam(
        &mut self,
        delta: u64,
        ctx: &mut Context<'_, Self, u64, Infallible>,
    ) -> ReplyOutcome<u64, Infallible> {
        let (outcome, Some(ticket)) = ctx.defer() else {
            return ReplyOutcome::ok(0);
        };
        let bridge = self.bridge.clone();
        let peer = self.beam_node.clone();
        let req = Term::Tuple(vec![Term::atom("add_with_rust"), Term::from_u64(delta)]);
        ctx.request_erlang_term(
            &bridge,
            peer,
            GenTarget::Registered(String::from("beam_coord")),
            req,
            Duration::from_secs(5),
            move |actor, res, _ctx| {
                let v = res.ok().and_then(|t| t.as_u64()).unwrap_or(0);
                *actor.value.borrow_mut() = v;
                ticket.reply(v);
            },
        )
        .expect("pipe quota");
        outcome
    }
}

#[allow(clippy::too_many_lines)]
#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let rust_node = args
        .get(1)
        .cloned()
        .unwrap_or_else(|| String::from("rust@127.0.0.1"));
    let beam_node = args
        .get(2)
        .cloned()
        .unwrap_or_else(|| String::from("beam@127.0.0.1"));
    let cookie = args
        .get(3)
        .cloned()
        .unwrap_or_else(|| String::from("taozi_otp_cookie"));
    let epmd_port: u16 = args.get(4).and_then(|s| s.parse().ok()).unwrap_or(4369);

    let epmd_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), epmd_port);
    let sys = ActorSystem::try_builder("taozi_beam_interop")
        .unwrap()
        .worker_count(2)
        .pinned_shards(1)
        .build();

    let dist_cfg = DistConfig::new(
        &rust_node,
        &cookie,
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    )
    .with_directory(NodeDirectory::epmd(epmd_addr));

    let bridge = ErlangBridge::start(sys.clone(), dist_cfg)
        .await
        .expect("start ErlangBridge against EPMD");

    // 1. Supervised Tier B `!Send` `book_btc` via `export_ref`
    let inc = Arc::new(AtomicU64::new(0));
    let sup = sys
        .spawn(
            move || BookSup {
                inc: Arc::clone(&inc),
            },
            SpawnOptions::new().with_name("sup"),
        )
        .await
        .unwrap();
    let _ = sup.call(StartBook).await.unwrap();
    let book_ref = sys.actor_ref::<PinnedBook>("sup/book_btc").unwrap();
    bridge
        .export_ref("book_btc", &book_ref, ExportOptions::new())
        .unwrap();

    let gate = Arc::new(Notify::new());

    // 2. Tier A `SharedEcho` for large fragmented binaries + slow gate controller
    let gate_echo = Arc::clone(&gate);
    let echo = sys
        .spawn(
            move || SharedEcho {
                slow_gate: Arc::clone(&gate_echo),
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();
    bridge
        .export_pid("shared_echo", &echo, ExportOptions::new())
        .unwrap();

    // 3. Tier A `SlowSvc` (mailbox capacity 1) for overload tests
    let gate_c = Arc::clone(&gate);
    let slow = sys
        .spawn(
            move || SlowSvc {
                gate: Arc::clone(&gate_c),
            },
            SpawnOptions::new().with_mailbox_capacity(1),
        )
        .await
        .unwrap();
    bridge
        .export_pid(
            "slow_svc",
            &slow,
            ExportOptions::new().with_cast_overload(CastOverloadPolicy::DropWithDeadLetter),
        )
        .unwrap();

    // 4. Tier B `!Send` `ReentSvc` for `Rust -> BEAM -> Rust` reentrant callback test
    let bridge_c = bridge.clone();
    let beam_c = beam_node.clone();
    let reent = sys
        .spawn_pinned(
            ShardId(0),
            move || ReentSvc {
                value: Rc::new(RefCell::new(100)),
                bridge: bridge_c.clone(),
                beam_node: beam_c.clone(),
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();
    bridge
        .export_pid("reent_svc", &reent, ExportOptions::new())
        .unwrap();

    // Signal readiness on stdout (flush immediately!) so the orchestrator can start BEAM!
    println!(
        "READY node={} creation={} addr={}",
        bridge.node_name(),
        bridge.node().creation(),
        bridge.local_addr()
    );
    let _ = std::io::Write::flush(&mut std::io::stdout());

    // Stay alive until terminated by orchestrator or 60s safety timeout.
    tokio::time::sleep(Duration::from_secs(60)).await;

    println!("STATS dropped_casts={}", bridge.dropped_casts());
    bridge.shutdown().await;
    sys.shutdown(Duration::from_secs(2)).await.unwrap();
}
