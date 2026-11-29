#![forbid(unsafe_code)]

//! Phase 6 (`E1.2`) end-to-end integration tests for `taozi-erlang`:
//! - Zero-boilerplate `#[messages(closed, remote, erlang(export), derive(Serialize, Deserialize))]`
//! - Tier A (`Shared`) AND Tier B (`Pinned` `!Send` holding `Rc<RefCell<...>>`) exported as `gen_server`
//! - Strict wire-order FIFO admission (`cast` before `call`) via `begin_call`
//! - Deterministic `Reply-before-DOWN` ordering barrier
//! - `export_ref` surviving supervision restarts while `MONITOR_P` binds to physical `Pid`
//! - Overload protection: `$gen_call -> {error, overloaded}`, `CastOverloadPolicy::{DropWithDeadLetter, StopActor}`
//! - Reentrant `Rust Actor -> BEAM GenServer -> Rust Actor` via `ErlangCtxExt::request_erlang` (zero deadlock!)

use std::cell::RefCell;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use erlang_dist::{
    DistConfig, DistEvent, DistMessage, ErlangNode, GenTarget, NodeDirectory, ProcTarget, Term,
    node::parse_gen_call,
};
use serde::{Deserialize, Serialize};
use taozi::prelude::*;
use taozi_erlang::{
    CastOverloadPolicy, ErlangBridge, ErlangCtxExt, ExportOptions,
};
use tokio::sync::Notify;

fn localhost_ephemeral() -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[derive(Debug, Clone, PartialEq, Eq, WireSchema, Serialize, Deserialize)]
struct NoLiquidity;

/// Tier B (`Pinned`) `!Send` actor exported with ZERO boilerplate via `erlang(export)`!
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

    /// Replies `val` AND stops immediately in the SAME handler turn to prove `Reply-before-DOWN`!
    pub fn reply_and_stop(&mut self, val: u64, ctx: &mut ActorCtx<'_, Self>) -> u64 {
        ctx.stop();
        val
    }

    /// Faults to trigger supervisor restart while `export_ref` stays registered!
    pub fn crash_me(&mut self, ctx: &mut Context<'_, Self, (), Infallible>) -> ReplyOutcome<(), Infallible> {
        ctx.fail("simulated_book_fault")
    }
}

/// Supervisor hosting a supervised Tier B `!Send` `PinnedBook` under `export_ref`.
#[derive(Actor)]
struct BookSupervisor {
    next_inc: Arc<AtomicU64>,
}

#[messages]
impl BookSupervisor {
    pub fn spawn_book(&mut self, ctx: &mut ActorCtx<'_, Self>) -> ActorPid<PinnedBook> {
        ctx.set_strategy(Strategy::OneForOne, 5, Duration::from_secs(10));
        let counter = Arc::clone(&self.next_inc);
        ctx.spawn_child_pinned(
            ShardId(0),
            move || {
                let inc = counter.fetch_add(1, Ordering::AcqRel) + 1;
                PinnedBook {
                    bids: Rc::new(RefCell::new(Vec::new())),
                    seq_log: Rc::new(RefCell::new(Vec::new())),
                    incarnation: inc,
                }
            },
            SpawnOptions::new()
                .with_name("book_btc")
                .with_restart_policy(RestartPolicy::Permanent),
        )
        .expect("spawn_child_pinned")
    }
}

/// Tier A (`Shared`) actor for overload testing (`{error, overloaded}` + `CastOverloadPolicy`).
#[derive(Actor)]
struct SlowGateActor {
    gate: Arc<Notify>,
    hits: Arc<AtomicU64>,
}

#[messages(erlang(export), derive(Serialize, Deserialize))]
impl SlowGateActor {
    #[message(async)]
    pub async fn block_until_open(&mut self) -> u64 {
        self.gate.notified().await;
        self.hits.fetch_add(1, Ordering::AcqRel) + 1
    }

    #[message(erlang_reply = "raw")]
    pub fn ping(&mut self, x: u64) -> u64 {
        self.hits.fetch_add(1, Ordering::AcqRel);
        x + 1
    }
}

/// Tier B (`Pinned` `!Send`) actor proving `Rust Actor -> BEAM GenServer -> Rust Actor`
/// reentrant callback via `ErlangCtxExt::request_erlang` with ZERO deadlock!
#[derive(Actor)]
#[actor(closed)]
struct ReentrantPinnedActor {
    secret: Rc<RefCell<u64>>,
    bridge: ErlangBridge,
    beam_node: String,
}

#[messages(closed, erlang(export), derive(Serialize, Deserialize))]
impl ReentrantPinnedActor {
    #[message(erlang_reply = "raw")]
    pub fn read_secret(&self) -> u64 {
        *self.secret.borrow()
    }

    pub fn call_beam_roundtrip(
        &mut self,
        delta: u64,
        ctx: &mut Context<'_, Self, u64, Infallible>,
    ) -> ReplyOutcome<u64, Infallible> {
        let (outcome, Some(ticket)) = ctx.defer() else {
            return ReplyOutcome::ok(0);
        };
        let req = Term::Tuple(vec![Term::atom("callback_me"), Term::FixInt(delta.cast_signed())]);
        let bridge = self.bridge.clone();
        let peer = self.beam_node.clone();
        ctx.request_erlang_term(
            &bridge,
            peer,
            GenTarget::Registered(String::from("beam_coord")),
            req,
            Duration::from_secs(3),
            move |actor, res, _ctx| {
                let sum = match res {
                    Ok(term) => {
                        let base = term.as_u64().unwrap_or(0);
                        *actor.secret.borrow_mut() = base;
                        base
                    }
                    Err(_) => 0,
                };
                ticket.reply(sum);
            },
        )
        .expect("pipe quota");
        outcome
    }
}

async fn wait_until<F>(timeout: Duration, mut pred: F) -> bool
where
    F: FnMut() -> bool,
{
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if pred() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    pred()
}

#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pinned_export_ref_fifo_reply_before_down_restart_and_overload() {
    let dir = NodeDirectory::static_map(HashMap::new(), 1);
    let sys = ActorSystem::try_builder("rust_sys")
        .unwrap()
        .worker_count(2)
        .pinned_shards(1)
        .build();

    let bridge = ErlangBridge::start(
        sys.clone(),
        DistConfig::new("rust@127.0.0.1", "bridge_cookie", localhost_ephemeral())
            .with_directory(dir.clone()),
    )
    .await
    .unwrap();

    let (beam_mock, mut beam_rx) = ErlangNode::start_with_channel(
        DistConfig::new("beam@127.0.0.1", "bridge_cookie", localhost_ephemeral())
            .with_directory(dir.clone()),
    )
    .await
    .unwrap();

    dir.insert_static_peer(bridge.node_name(), bridge.local_addr());
    dir.insert_static_peer(beam_mock.node_name(), beam_mock.local_addr());

    // 1. Spawn supervised Tier B `!Send` `PinnedBook` & export via `export_ref`!
    let next_inc = Arc::new(AtomicU64::new(0));
    let next_inc_c = Arc::clone(&next_inc);
    let sup = sys
        .spawn(
            move || BookSupervisor {
                next_inc: Arc::clone(&next_inc_c),
            },
            SpawnOptions::new().with_name("sup"),
        )
        .await
        .unwrap();
    let _book_pid = sup.call(SpawnBook).await.unwrap();
    let book_ref = sys.actor_ref::<PinnedBook>("sup/book_btc").unwrap();
    bridge
        .export_ref("book_btc", &book_ref, ExportOptions::new())
        .unwrap();

    // 2. BEAM `net_adm:ping` -> `true`, fallible `place_bid` `{ok, 1}` / `{error, no_liquidity}`, raw `depth`!
    assert!(
        beam_mock
            .ping(bridge.node_name(), Duration::from_secs(2))
            .await
            .unwrap()
    );
    let r1 = beam_mock
        .gen_call(
            bridge.node_name(),
            GenTarget::Registered(String::from("book_btc")),
            Term::Tuple(vec![
                Term::atom("place_bid"),
                Term::FixInt(65_000),
                Term::FixInt(2),
            ]),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(r1, Term::Tuple(vec![Term::atom("ok"), Term::FixInt(1)]));

    let r_err = beam_mock
        .gen_call(
            bridge.node_name(),
            GenTarget::Registered(String::from("book_btc")),
            Term::Tuple(vec![
                Term::atom("place_bid"),
                Term::FixInt(65_000),
                Term::FixInt(0),
            ]),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(
        r_err,
        Term::Tuple(vec![Term::atom("error"), Term::atom("no_liquidity")])
    );

    let raw_depth = beam_mock
        .gen_call(
            bridge.node_name(),
            GenTarget::Registered(String::from("book_btc")),
            Term::atom("depth"),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(raw_depth, Term::FixInt(1));

    // 3. Strict wire-order FIFO: 100 `$gen_cast`s followed by `$gen_call` snapshot on Tier B `!Send` actor!
    for seq in 0i64..100 {
        beam_mock
            .gen_cast(
                bridge.node_name(),
                GenTarget::Registered(String::from("book_btc")),
                Term::Tuple(vec![Term::atom("push_seq"), Term::FixInt(seq)]),
            )
            .await
            .unwrap();
    }
    let snap = beam_mock
        .gen_call(
            bridge.node_name(),
            GenTarget::Registered(String::from("book_btc")),
            Term::atom("snapshot_seq"),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    let expected_list = Term::List((0i64..100).map(Term::FixInt).collect());
    assert_eq!(snap, expected_list, "strict wire-order cast->call FIFO MUST hold");

    // 4. `Reply-before-DOWN` barrier test on a standalone `export_pid` Tier B actor!
    let ep_actor = sys
        .spawn_pinned(
            ShardId(0),
            || PinnedBook {
                bids: Rc::new(RefCell::new(Vec::new())),
                seq_log: Rc::new(RefCell::new(Vec::new())),
                incarnation: 99,
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();
    let exported = bridge
        .export_pid("ephemeral_book", &ep_actor, ExportOptions::new())
        .unwrap();

    // Drain any prior events on `beam_rx`.
    while beam_rx.try_recv().is_ok() {}

    let watcher_erl_pid = beam_mock.alloc_pid();
    let mref = beam_mock
        .monitor(
            bridge.node_name(),
            watcher_erl_pid.clone(),
            ProcTarget::Pid(exported.erl_pid.clone()),
        )
        .await
        .unwrap();

    // Send raw `$gen_call` `{reply_and_stop, 777}` using a dedicated tag (NOT `beam_mock.gen_call`)
    // so BOTH the reply AND the `MONITOR_P_EXIT` arrive in exact wire order on `beam_rx`!
    let call_tag = Term::Reference(beam_mock.alloc_ref());
    beam_mock
        .send_pid(
            Some(watcher_erl_pid.clone()),
            exported.erl_pid.clone(),
            Term::Tuple(vec![
                Term::atom("$gen_call"),
                Term::Tuple(vec![Term::Pid(watcher_erl_pid.clone()), call_tag.clone()]),
                Term::Tuple(vec![Term::atom("reply_and_stop"), Term::FixInt(777)]),
            ]),
        )
        .await
        .unwrap();

    let mut wire_order = Vec::new();
    tokio::time::timeout(Duration::from_secs(2), async {
        while wire_order.len() < 2 {
            if let Some(DistEvent::Message { message, .. }) = beam_rx.recv().await {
                match message {
                    DistMessage::Send { payload, .. } if payload == Term::Tuple(vec![call_tag.clone(), Term::Tuple(vec![Term::atom("ok"), Term::FixInt(777)])]) => {
                        wire_order.push("reply");
                    }
                    DistMessage::MonitorPExit { monitor_ref, .. } if monitor_ref == mref => {
                        wire_order.push("down");
                    }
                    _ => {}
                }
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(
        wire_order,
        vec!["reply", "down"],
        "Reply-before-DOWN barrier MUST deliver reply strictly before MONITOR_P_EXIT"
    );

    // 5. `export_ref` survives supervisor restart while `MONITOR_P` fires on the crashed incarnation!
    let mref_ref = beam_mock
        .monitor(
            bridge.node_name(),
            watcher_erl_pid.clone(),
            ProcTarget::Name(String::from("book_btc")),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    let _ = beam_mock
        .gen_call(
            bridge.node_name(),
            GenTarget::Registered(String::from("book_btc")),
            Term::atom("crash_me"),
            Duration::from_secs(2),
        )
        .await;

    // Wait for MONITOR_P_EXIT for incarnation 1!
    tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(ev) = beam_rx.recv().await {
            if let DistEvent::Message {
                message: DistMessage::MonitorPExit { monitor_ref, .. },
                ..
            } = ev
                && monitor_ref == mref_ref
            {
                return;
            }
        }
        panic!("expected MONITOR_P_EXIT for crashed export_ref incarnation");
    })
    .await
    .unwrap();

    // `book_btc` automatically routes to incarnation 2 after supervision restart!
    assert!(
        wait_until(Duration::from_secs(2), || next_inc.load(Ordering::Acquire) >= 2).await
    );
    let inc2 = beam_mock
        .gen_call(
            bridge.node_name(),
            GenTarget::Registered(String::from("book_btc")),
            Term::atom("incarnation"),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(inc2, Term::FixInt(2));

    // 6. Overload protection: `{error, overloaded}` on `$gen_call` + `DropWithDeadLetter` / `StopActor` on `$gen_cast`!
    let gate = Arc::new(Notify::new());
    let gate_c = Arc::clone(&gate);
    let slow_drop = sys
        .spawn(
            move || SlowGateActor {
                gate: Arc::clone(&gate_c),
                hits: Arc::new(AtomicU64::new(0)),
            },
            SpawnOptions::new().with_mailbox_capacity(1),
        )
        .await
        .unwrap();

    let dead_letters = Arc::new(AtomicU64::new(0));
    let dl_c = Arc::clone(&dead_letters);
    bridge
        .export_pid(
            "slow_drop",
            &slow_drop,
            ExportOptions::new()
                .with_cast_overload(CastOverloadPolicy::DropWithDeadLetter)
                .with_dead_letter_hook(Arc::new(move |_, _, _| {
                    dl_c.fetch_add(1, Ordering::AcqRel);
                })),
        )
        .unwrap();

    // Occupy async handler + fill 1-slot mailbox.
    let bm1 = beam_mock.clone();
    let bn1 = bridge.node_name().to_owned();
    let h1 = tokio::spawn(async move {
        bm1.gen_call(
            &bn1,
            GenTarget::Registered(String::from("slow_drop")),
            Term::atom("block_until_open"),
            Duration::from_secs(5),
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    let bm2 = beam_mock.clone();
    let bn2 = bridge.node_name().to_owned();
    let h2 = tokio::spawn(async move {
        bm2.gen_call(
            &bn2,
            GenTarget::Registered(String::from("slow_drop")),
            Term::Tuple(vec![Term::atom("ping"), Term::FixInt(1)]),
            Duration::from_secs(5),
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;

    // 3rd `$gen_call` MUST immediately return `{error, overloaded}`!
    let overloaded = beam_mock
        .gen_call(
            bridge.node_name(),
            GenTarget::Registered(String::from("slow_drop")),
            Term::Tuple(vec![Term::atom("ping"), Term::FixInt(2)]),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(
        overloaded,
        Term::Tuple(vec![Term::atom("error"), Term::atom("overloaded")])
    );

    // Overflowing `$gen_cast` under `DropWithDeadLetter` invokes hook and keeps actor alive!
    beam_mock
        .gen_cast(
            bridge.node_name(),
            GenTarget::Registered(String::from("slow_drop")),
            Term::Tuple(vec![Term::atom("ping"), Term::FixInt(3)]),
        )
        .await
        .unwrap();
    assert!(
        wait_until(Duration::from_secs(2), || {
            dead_letters.load(Ordering::Acquire) == 1 && bridge.dropped_casts() >= 1
        })
        .await
    );
    assert!(sys.is_pid_alive(slow_drop.pid()));

    gate.notify_waiters();
    assert!(h1.await.unwrap().is_ok());
    assert_eq!(h2.await.unwrap().unwrap(), Term::FixInt(2));

    // Also verify `CastOverloadPolicy::StopActor` stops an overloaded actor!
    let stop_gate = Arc::new(Notify::new());
    let stop_gate_c = Arc::clone(&stop_gate);
    let slow_stop = sys
        .spawn(
            move || SlowGateActor {
                gate: Arc::clone(&stop_gate_c),
                hits: Arc::new(AtomicU64::new(0)),
            },
            SpawnOptions::new().with_mailbox_capacity(1),
        )
        .await
        .unwrap();
    bridge
        .export_pid(
            "slow_stop",
            &slow_stop,
            ExportOptions::new().with_cast_overload(CastOverloadPolicy::StopActor),
        )
        .unwrap();
    let bm3 = beam_mock.clone();
    let bn3 = bridge.node_name().to_owned();
    let _h3 = tokio::spawn(async move {
        let _ = bm3
            .gen_call(
                &bn3,
                GenTarget::Registered(String::from("slow_stop")),
                Term::atom("block_until_open"),
                Duration::from_secs(5),
            )
            .await;
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    beam_mock
        .gen_cast(
            bridge.node_name(),
            GenTarget::Registered(String::from("slow_stop")),
            Term::Tuple(vec![Term::atom("ping"), Term::FixInt(10)]),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let before_drop = bridge.dropped_casts();
    beam_mock
        .gen_cast(
            bridge.node_name(),
            GenTarget::Registered(String::from("slow_stop")),
            Term::Tuple(vec![Term::atom("ping"), Term::FixInt(11)]),
        )
        .await
        .unwrap();
    assert!(
        wait_until(Duration::from_secs(2), || bridge.dropped_casts() > before_drop).await,
        "overflowing cast MUST trigger StopActor overload handler before releasing gate"
    );
    stop_gate.notify_waiters();
    assert!(
        wait_until(Duration::from_secs(2), || !sys.is_pid_alive(slow_stop.pid())).await,
        "CastOverloadPolicy::StopActor MUST terminate the overloaded incarnation"
    );

    beam_mock.shutdown().await;
    bridge.shutdown().await;
    sys.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reentrant_rust_pinned_actor_to_beam_to_rust_callback_no_deadlock() {
    let dir = NodeDirectory::static_map(HashMap::new(), 1);
    let sys = ActorSystem::try_builder("reent_sys")
        .unwrap()
        .worker_count(2)
        .pinned_shards(1)
        .build();

    let bridge = ErlangBridge::start(
        sys.clone(),
        DistConfig::new("rust_r@127.0.0.1", "reent_cookie", localhost_ephemeral())
            .with_directory(dir.clone()),
    )
    .await
    .unwrap();

    let (beam_mock, mut beam_rx) = ErlangNode::start_with_channel(
        DistConfig::new("beam_r@127.0.0.1", "reent_cookie", localhost_ephemeral())
            .with_directory(dir.clone()),
    )
    .await
    .unwrap();

    dir.insert_static_peer(bridge.node_name(), bridge.local_addr());
    dir.insert_static_peer(beam_mock.node_name(), beam_mock.local_addr());

    let bridge_for_actor = bridge.clone();
    let beam_name = beam_mock.node_name().to_owned();
    let reent = sys
        .spawn_pinned(
            ShardId(0),
            move || ReentrantPinnedActor {
                secret: Rc::new(RefCell::new(40)),
                bridge: bridge_for_actor.clone(),
                beam_node: beam_name.clone(),
            },
            SpawnOptions::new().with_name("reent"),
        )
        .await
        .unwrap();
    bridge
        .export_pid("reent_actor", &reent, ExportOptions::new())
        .unwrap();

    // Simulated BEAM `beam_coord` gen_server: upon receiving `{callback_me, Delta}` from
    // Rust `reent_actor`, it calls BACK into Rust `reent_actor` (`read_secret`) BEFORE replying!
    let bm_srv = beam_mock.clone();
    let rust_name = bridge.node_name().to_owned();
    let coord_task = tokio::spawn(async move {
        while let Some(ev) = beam_rx.recv().await {
            if let DistEvent::Message {
                peer_node,
                message: DistMessage::RegSend { to_name, payload, .. },
                ..
            } = ev
                && to_name == "beam_coord"
                && let Some((caller, tag, req)) = parse_gen_call(&payload)
            {
                let delta = req
                    .as_tuple()
                    .and_then(|t| t.get(1))
                    .and_then(Term::as_u64)
                    .unwrap_or(0);
                // Reentrant callback into the EXACT SAME Rust Tier B `!Send` actor!
                let secret = bm_srv
                    .gen_call(
                        &rust_name,
                        GenTarget::Registered(String::from("reent_actor")),
                        Term::atom("read_secret"),
                        Duration::from_secs(2),
                    )
                    .await
                    .unwrap()
                    .as_u64()
                    .unwrap();
                let from = bm_srv.alloc_pid();
                bm_srv
                    .try_reply_gen_call(
                        &peer_node,
                        from,
                        caller,
                        &tag,
                        Term::from_u64(secret + delta),
                    )
                    .unwrap();
                return;
            }
        }
    });

    // Trigger `Rust Pinned Actor -> BEAM beam_coord -> Rust Pinned Actor (read_secret) -> BEAM -> Rust`!
    let total = reent.call(CallBeamRoundtrip { delta: 2 }).await.unwrap();
    assert_eq!(total, 42);
    assert_eq!(reent.call(ReadSecret).await.unwrap(), 42);

    coord_task.await.unwrap();
    beam_mock.shutdown().await;
    bridge.shutdown().await;
    sys.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum HealthStatus {
    Ok,
    Degraded,
}

#[derive(Actor)]
struct ReviewRegressionActor {
    gate: Arc<Notify>,
}

#[allow(clippy::unused_self)]
#[messages(erlang(export), derive(Serialize, Deserialize))]
impl ReviewRegressionActor {
    #[message(async)]
    pub async fn wait_reply_and_stop(
        &mut self,
        val: u64,
        ctx: &mut AsyncContext<Self, u64>,
    ) -> u64 {
        self.gate.notified().await;
        ctx.stop();
        val
    }

    pub fn check_health(&self) -> HealthStatus {
        HealthStatus::Ok
    }

    pub fn unit_ack(&self) {}
}

#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn regression_phase6_review_fixes_bridge_barrier_unexport_exit2_and_ok_enum() {
    let dir = NodeDirectory::static_map(HashMap::new(), 1);
    let sys = ActorSystem::try_builder("reg_sys")
        .unwrap()
        .worker_count(2)
        .pinned_shards(1)
        .build();

    let bridge = ErlangBridge::start(
        sys.clone(),
        DistConfig::new("rust_reg@127.0.0.1", "reg_cookie", localhost_ephemeral())
            .with_directory(dir.clone()),
    )
    .await
    .unwrap();

    let (beam_mock, mut beam_rx) = ErlangNode::start_with_channel(
        DistConfig::new("beam_reg@127.0.0.1", "reg_cookie", localhost_ephemeral())
            .with_directory(dir.clone()),
    )
    .await
    .unwrap();

    dir.insert_static_peer(bridge.node_name(), bridge.local_addr());
    dir.insert_static_peer(beam_mock.node_name(), beam_mock.local_addr());

    // 1. P2-6: Enum variant `HealthStatus::Ok` MUST encode as `{ok, ok}` (NOT bare `ok`),
    //    while unit `()` MUST encode as bare `ok`!
    let gate = Arc::new(Notify::new());
    let gate_c = Arc::clone(&gate);
    let actor = sys
        .spawn(
            move || ReviewRegressionActor {
                gate: Arc::clone(&gate_c),
            },
            SpawnOptions::new().with_name("health_svc"),
        )
        .await
        .unwrap();
    let exported = bridge
        .export_pid("health_svc", &actor, ExportOptions::new())
        .unwrap();

    let status_reply = beam_mock
        .gen_call(
            bridge.node_name(),
            GenTarget::Registered(String::from("health_svc")),
            Term::atom("check_health"),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(
        status_reply,
        Term::Tuple(vec![Term::atom("ok"), Term::atom("ok")]),
        "non-unit enum variant `Ok` must wrap as {{ok, ok}}"
    );

    let unit_reply = beam_mock
        .gen_call(
            bridge.node_name(),
            GenTarget::Registered(String::from("health_svc")),
            Term::atom("unit_ack"),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(unit_reply, Term::atom("ok"));

    // 2. P2-1: `EXIT2` with reason `normal` from another process MUST NOT kill the actor!
    let outsider = beam_mock.alloc_pid();
    beam_mock
        .try_send_connected(
            bridge.node_name(),
            DistMessage::Exit2 {
                from: outsider.clone(),
                to: exported.erl_pid.clone(),
                reason: Term::atom("normal"),
            },
        )
        .unwrap();
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(
        sys.is_pid_alive(actor.pid()),
        "EXIT2 with reason `normal` from another pid must be ignored"
    );

    // 3. P0-4: Immediate errors (`unknown_message` + `badarg`) concurrent with an in-flight
    //    `$gen_call` MUST NOT double-decrement `IncarnationBarrier` or break `Reply-before-DOWN`!
    while beam_rx.try_recv().is_ok() {}
    let watcher = beam_mock.alloc_pid();
    let mref = beam_mock
        .monitor(
            bridge.node_name(),
            watcher.clone(),
            ProcTarget::Pid(exported.erl_pid.clone()),
        )
        .await
        .unwrap();

    let call_tag = Term::Reference(beam_mock.alloc_ref());
    beam_mock
        .send_pid(
            Some(watcher.clone()),
            exported.erl_pid.clone(),
            Term::Tuple(vec![
                Term::atom("$gen_call"),
                Term::Tuple(vec![Term::Pid(watcher.clone()), call_tag.clone()]),
                Term::Tuple(vec![Term::atom("wait_reply_and_stop"), Term::FixInt(999)]),
            ]),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;

    // Fire TWO immediate-error `$gen_call`s while `wait_reply_and_stop` is in-flight!
    let unk = beam_mock
        .gen_call(
            bridge.node_name(),
            GenTarget::Pid(exported.erl_pid.clone()),
            Term::atom("definitely_unknown"),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(
        unk,
        Term::Tuple(vec![Term::atom("error"), Term::atom("unknown_message")])
    );
    let bad = beam_mock
        .gen_call(
            bridge.node_name(),
            GenTarget::Pid(exported.erl_pid.clone()),
            Term::Tuple(vec![
                Term::atom("wait_reply_and_stop"),
                Term::atom("not_a_number"),
            ]),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(bad.as_tuple().and_then(|t| t[0].as_atom()), Some("error"));

    // Release gate so in-flight call replies AND stops actor: barrier MUST still be 1 (NOT 0!),
    // guaranteeing wire order `["reply", "down"]`!
    gate.notify_waiters();
    let mut wire_order = Vec::new();
    tokio::time::timeout(Duration::from_secs(2), async {
        while wire_order.len() < 2 {
            if let Some(DistEvent::Message { message, .. }) = beam_rx.recv().await {
                match message {
                    DistMessage::Send { payload, .. }
                        if payload
                            == Term::Tuple(vec![
                                call_tag.clone(),
                                Term::Tuple(vec![Term::atom("ok"), Term::FixInt(999)]),
                            ]) =>
                    {
                        wire_order.push("reply");
                    }
                    DistMessage::MonitorPExit { monitor_ref, .. } if monitor_ref == mref => {
                        wire_order.push("down");
                    }
                    _ => {}
                }
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(
        wire_order,
        vec!["reply", "down"],
        "Immediate errors must NEVER double-decrement IncarnationBarrier"
    );

    // 4. P1-3 + P2-1 (`kill`): `unexport` on `export_ref` revokes minted `ErlPid`, and `EXIT2 kill` terminates actor!
    let ref_actor = sys
        .spawn_pinned(
            ShardId(0),
            || PinnedBook {
                bids: Rc::new(RefCell::new(Vec::new())),
                seq_log: Rc::new(RefCell::new(Vec::new())),
                incarnation: 5,
            },
            SpawnOptions::new().with_name("unexport_book"),
        )
        .await
        .unwrap();
    let ref_handle = sys.actor_ref::<PinnedBook>("unexport_book").unwrap();
    bridge
        .export_ref("unexport_book", &ref_handle, ExportOptions::new())
        .unwrap();

    // Send a raw call to observe the minted `ErlPid` for this `export_ref` incarnation!
    let ref_tag = Term::Reference(beam_mock.alloc_ref());
    beam_mock
        .send_reg(
            watcher.clone(),
            bridge.node_name(),
            "unexport_book",
            Term::Tuple(vec![
                Term::atom("$gen_call"),
                Term::Tuple(vec![Term::Pid(watcher.clone()), ref_tag.clone()]),
                Term::atom("incarnation"),
            ]),
        )
        .await
        .unwrap();
    let minted_erl_pid = tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(ev) = beam_rx.recv().await {
            if let DistEvent::Message {
                message:
                    DistMessage::Send {
                        from: Some(from_pid),
                        payload,
                        ..
                    },
                ..
            } = ev
                && payload == Term::Tuple(vec![ref_tag.clone(), Term::FixInt(5)])
            {
                return from_pid;
            }
        }
        panic!("expected reply from export_ref");
    })
    .await
    .unwrap();

    // Unexport `"unexport_book"` -> MUST revoke BOTH reg_name AND minted `ErlPid`!
    assert!(bridge.unexport("unexport_book"));
    let mref_revoked = beam_mock
        .monitor(
            bridge.node_name(),
            watcher.clone(),
            ProcTarget::Pid(minted_erl_pid),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(ev) = beam_rx.recv().await {
            if let DistEvent::Message {
                message:
                    DistMessage::MonitorPExit {
                        monitor_ref,
                        reason,
                        ..
                    },
                ..
            } = ev
                && monitor_ref == mref_revoked
            {
                assert_eq!(reason, Term::atom("noproc"));
                return;
            }
        }
        panic!("expected noproc MONITOR_P_EXIT for revoked export_ref ErlPid");
    })
    .await
    .unwrap();

    // Re-export by pid and verify `EXIT2` with `kill` terminates the actor!
    let kill_exp = bridge
        .export_pid("kill_target", &ref_actor, ExportOptions::new())
        .unwrap();
    beam_mock
        .try_send_connected(
            bridge.node_name(),
            DistMessage::Exit2 {
                from: outsider,
                to: kill_exp.erl_pid,
                reason: Term::atom("kill"),
            },
        )
        .unwrap();
    assert!(
        wait_until(Duration::from_secs(2), || !sys.is_pid_alive(ref_actor.pid())).await,
        "EXIT2 with reason `kill` must terminate target actor"
    );

    beam_mock.shutdown().await;
    bridge.shutdown().await;
    sys.shutdown(Duration::from_secs(2)).await.unwrap();
}
