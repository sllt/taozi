#![forbid(unsafe_code)]

//! Phase 2 (`L1`) integration tests: Tier B (`Pinned`) Thread-per-Core runtime,
//! `!Send` isolation bridge, zero-atomic same-core fast path, coalesced
//! cross-core wakeups, `LocalAsyncMessage`, and dual-mode Tier A <-> Tier B interop.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::ThreadId;
use std::time::{Duration, Instant};

use taozi::prelude::*;
use tokio::sync::oneshot;

// ============================================================================
// Test 1: `!Send` OrderBook (`Rc<RefCell<...>>`) + cross-thread concurrent
//         send/call/ref/recipient/begin_call/request/pipe/send_after +
//         deterministic same-thread Drop proof
// ============================================================================

struct ThreadDropProof {
    spawn_thread: Arc<Mutex<Option<ThreadId>>>,
    drop_thread: Arc<Mutex<Option<ThreadId>>>,
    dropped: Arc<AtomicBool>,
    panic_on_drop: bool,
}

impl Drop for ThreadDropProof {
    fn drop(&mut self) {
        *self.drop_thread.lock().unwrap() = Some(std::thread::current().id());
        self.dropped.store(true, Ordering::Release);
        assert!(!self.panic_on_drop, "intentional drop panic on pinned core");
    }
}

/// Pure `!Send` + `!Sync` actor holding `Rc<RefCell<Vec<u64>>>`.
struct OrderBook {
    bids: Rc<RefCell<Vec<u64>>>,
    proof: ThreadDropProof,
    on_stop_called: Arc<AtomicBool>,
    undelivered_seen: Arc<Mutex<Vec<(u64, bool)>>>,
}

impl Actor for OrderBook {
    type Envelope = DynEnvelope<Self>;
    type Fault = &'static str;

    fn on_start(&mut self, _ctx: &mut ActorCtx<'_, Self>) -> Result<(), Self::Fault> {
        *self.proof.spawn_thread.lock().unwrap() = Some(std::thread::current().id());
        Ok(())
    }

    fn on_stop(&mut self, _reason: &StopReason, _ctx: &mut ActorCtx<'_, Self>) {
        self.on_stop_called.store(true, Ordering::Release);
    }
}

#[derive(Debug, PartialEq, Eq)]
struct PlaceBid(u64);
#[derive(Debug, PartialEq, Eq)]
struct ZeroBid;

impl Message<PlaceBid> for OrderBook {
    type Ok = usize;
    type Reject = ZeroBid;

    fn handle(
        &mut self,
        msg: PlaceBid,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        if msg.0 == 0 {
            return ReplyOutcome::reject(ZeroBid);
        }
        let mut b = self.bids.borrow_mut();
        b.push(msg.0);
        ReplyOutcome::ok(b.len())
    }

    fn on_undelivered(state: Option<&mut Self>, msg: PlaceBid, _reason: &StopReason) {
        if let Some(actor) = state {
            actor.undelivered_seen.lock().unwrap().push((msg.0, true));
        }
    }
}

#[derive(Debug)]
struct SumBids;
impl Message<SumBids> for OrderBook {
    type Ok = (usize, u64, ThreadId);
    type Reject = Infallible;

    fn handle(
        &mut self,
        _msg: SumBids,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        let b = self.bids.borrow();
        let sum: u64 = b.iter().copied().sum();
        ReplyOutcome::ok((b.len(), sum, std::thread::current().id()))
    }
}

#[derive(Debug)]
struct PipeAdd {
    val: u64,
    done: oneshot::Sender<u64>,
}
impl Message<PipeAdd> for OrderBook {
    type Ok = ();
    type Reject = Infallible;

    fn handle(
        &mut self,
        msg: PipeAdd,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        let val = msg.val;
        let done = msg.done;
        let _ = ctx.pipe(
            async move {
                tokio::time::sleep(Duration::from_millis(5)).await;
                val * 2
            },
            move |book, computed, _ctx| {
                book.bids.borrow_mut().push(computed);
                let total: u64 = book.bids.borrow().iter().copied().sum();
                let _ = done.send(total);
            },
        );
        ReplyOutcome::ok(())
    }
}

#[derive(Debug)]
struct ScheduleBid {
    delay: Duration,
    val: u64,
}
impl Message<ScheduleBid> for OrderBook {
    type Ok = ();
    type Reject = Infallible;

    fn handle(
        &mut self,
        msg: ScheduleBid,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        let _ = ctx.send_after(msg.delay, PlaceBid(msg.val));
        ReplyOutcome::ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn non_send_order_book_cross_thread_concurrent_and_same_thread_drop() {
    fn assert_clone_send_sync<T: Clone + Send + Sync>() {}
    assert_clone_send_sync::<ActorPid<OrderBook>>();
    assert_clone_send_sync::<ActorRef<OrderBook>>();
    assert_clone_send_sync::<Recipient<PlaceBid>>();
    assert_clone_send_sync::<ReplyRecipient<PlaceBid, usize, ZeroBid>>();

    let main_tid = std::thread::current().id();
    let spawn_tid = Arc::new(Mutex::new(None));
    let drop_tid = Arc::new(Mutex::new(None));
    let dropped = Arc::new(AtomicBool::new(false));
    let on_stop_called = Arc::new(AtomicBool::new(false));

    let sys = ActorSystem::try_builder("pinned_node")
        .unwrap()
        .worker_count(2)
        .pinned_shards(2)
        .build();
    assert_eq!(sys.pinned_shard_count(), 2);

    let spawn_tid_c = Arc::clone(&spawn_tid);
    let drop_tid_c = Arc::clone(&drop_tid);
    let dropped_c = Arc::clone(&dropped);
    let on_stop_c = Arc::clone(&on_stop_called);

    let book_pid = sys
        .spawn_pinned(
            ShardId(0),
            move || OrderBook {
                bids: Rc::new(RefCell::new(Vec::new())),
                proof: ThreadDropProof {
                    spawn_thread: Arc::clone(&spawn_tid_c),
                    drop_thread: Arc::clone(&drop_tid_c),
                    dropped: Arc::clone(&dropped_c),
                    panic_on_drop: false,
                },
                on_stop_called: Arc::clone(&on_stop_c),
                undelivered_seen: Arc::new(Mutex::new(Vec::new())),
            },
            SpawnOptions::new()
                .with_name("book_btc")
                .with_mailbox_capacity(2048),
        )
        .await
        .expect("spawn_pinned succeeds");

    assert_eq!(book_pid.pid().shard, Some(ShardId(0)));

    let book_ref: ActorRef<OrderBook> = sys.actor_ref("book_btc").unwrap();
    assert_eq!(book_ref.resolve().unwrap().pid(), book_pid.pid());
    assert_eq!(
        sys.resolve_ref::<OrderBook>(book_ref.addr()).unwrap().pid(),
        book_pid.pid()
    );

    // Business Reject must NOT crash the pinned `!Send` actor.
    assert_eq!(
        book_ref.call(PlaceBid(0)).await,
        Err(CallError::Rejected(ZeroBid))
    );
    assert!(book_pid.is_alive());

    // Spawn 4 raw OS threads hammering `ActorPid`, `ActorRef`, `Recipient`, and `begin_call`.
    let recip = book_pid.recipient::<PlaceBid>();
    let reply_recip = book_pid.reply_recipient::<PlaceBid>();
    let mut os_threads = Vec::new();
    for t in 0..4u64 {
        let p = book_pid.clone();
        let r = book_ref.clone();
        let rec = recip.clone();
        let sys_c = sys.clone();
        os_threads.push(std::thread::spawn(move || {
            for i in 1..=50u64 {
                let v = t * 100 + i;
                match i % 4 {
                    0 => p.send(PlaceBid(v)).unwrap(),
                    1 => r.send(PlaceBid(v)).unwrap(),
                    2 => rec.send(PlaceBid(v)).unwrap(),
                    _ => {
                        let (tx, rx) = std::sync::mpsc::channel();
                        sys_c
                            .begin_call(&r, PlaceBid(v), Some(Instant::now() + Duration::from_secs(2)), move |comp| {
                                let _ = tx.send(comp);
                            })
                            .unwrap();
                        assert!(matches!(rx.recv().unwrap(), CallCompletion::Ok(_)));
                    }
                }
            }
        }));
    }
    for j in os_threads {
        j.join().unwrap();
    }

    // Exercise `ReplyRecipient::call`, `ctx.pipe`, and `ctx.send_after` on `!Send` actor.
    assert!(reply_recip.call(PlaceBid(1000)).await.is_ok());

    let (pipe_tx, pipe_rx) = oneshot::channel();
    book_pid.send(PipeAdd { val: 250, done: pipe_tx }).unwrap();
    let total_after_pipe = pipe_rx.await.unwrap();
    assert!(total_after_pipe >= 1500);

    book_pid
        .send(ScheduleBid {
            delay: Duration::from_millis(15),
            val: 777,
        })
        .unwrap();
    tokio::time::sleep(Duration::from_millis(45)).await;

    let (count, sum, exec_tid) = book_ref.call(SumBids).await.unwrap();
    let expected_os_sum: u64 = (0..4u64).flat_map(|t| (1..=50u64).map(move |i| t * 100 + i)).sum();
    assert_eq!(count, 200 + 1 + 1 + 1);
    assert_eq!(sum, expected_os_sum + 1000 + 500 + 777);
    assert_ne!(exec_tid, main_tid);
    assert_eq!(*spawn_tid.lock().unwrap(), Some(exec_tid));

    // Drop all external handles BEFORE shutdown? Keep a clone across shutdown to prove
    // dropping the last `ActorPid<OrderBook>` on main thread does NOT drop `OrderBook` off-thread!
    let surviving_handle = book_pid.clone();
    sys.shutdown(Duration::from_secs(2)).await.unwrap();

    assert!(on_stop_called.load(Ordering::Acquire));
    assert!(dropped.load(Ordering::Acquire));
    // Deterministically dropped on the EXACT pinned OS thread where it was spawned!
    assert_eq!(*drop_tid.lock().unwrap(), Some(exec_tid));
    assert!(!surviving_handle.is_alive());
    assert!(matches!(
        surviving_handle.send(PlaceBid(1)),
        Err(SendError::Closed(_))
    ));
    drop(surviving_handle);
}

// ============================================================================
// Test 2: Same-core 0-atomic fast path, `spawn_child_local` sharing `Rc`,
//         strict FIFO `local_queue` full (no overflow to `remote_inbox`),
//         and `spawn_local` waking parked driver via `local_driver_waker`
// ============================================================================

struct PongActor {
    shared_rc: Rc<RefCell<u64>>,
}

impl Actor for PongActor {
    type Envelope = DynEnvelope<Self>;
    type Fault = &'static str;
}

#[derive(Debug)]
struct Hop {
    remaining: u64,
    peer: ActorPid<PingActor>,
    done: Option<oneshot::Sender<u64>>,
}

impl Message<Hop> for PongActor {
    type Ok = ();
    type Reject = Infallible;

    fn handle(
        &mut self,
        msg: Hop,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        *self.shared_rc.borrow_mut() += 1;
        if msg.remaining == 0 {
            if let Some(tx) = msg.done {
                let _ = tx.send(*self.shared_rc.borrow());
            }
        } else {
            msg.peer
                .send(PingHop {
                    remaining: msg.remaining - 1,
                    pong: ctx.self_pid(),
                    done: msg.done,
                })
                .unwrap();
        }
        ReplyOutcome::ok(())
    }
}

struct PingActor {
    shared_rc: Rc<RefCell<u64>>,
    child: Option<ActorPid<PongActor>>,
}

impl Actor for PingActor {
    type Envelope = DynEnvelope<Self>;
    type Fault = &'static str;
}

#[derive(Debug)]
struct PingHop {
    remaining: u64,
    pong: ActorPid<PongActor>,
    done: Option<oneshot::Sender<u64>>,
}

impl Message<PingHop> for PingActor {
    type Ok = ();
    type Reject = Infallible;

    fn handle(
        &mut self,
        msg: PingHop,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        *self.shared_rc.borrow_mut() += 1;
        if msg.remaining == 0 {
            if let Some(tx) = msg.done {
                let _ = tx.send(*self.shared_rc.borrow());
            }
        } else {
            msg.pong
                .send(Hop {
                    remaining: msg.remaining - 1,
                    peer: ctx.self_pid(),
                    done: msg.done,
                })
                .unwrap();
        }
        ReplyOutcome::ok(())
    }
}

#[derive(Debug)]
struct StartLocalPingPong {
    hops: u64,
    done: oneshot::Sender<u64>,
}

impl Message<StartLocalPingPong> for PingActor {
    type Ok = ();
    type Reject = Infallible;

    fn handle(
        &mut self,
        msg: StartLocalPingPong,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        // Spawn child `!Send` PongActor inline on THIS core, directly sharing `Rc<RefCell<u64>>`!
        let rc_for_child = Rc::clone(&self.shared_rc);
        let pong = ctx
            .spawn_child_local(
                move || PongActor {
                    shared_rc: Rc::clone(&rc_for_child),
                },
                SpawnOptions::new().with_name("pong").with_mailbox_capacity(64),
            )
            .expect("spawn_child_local succeeds on pinned shard");
        self.child = Some(pong.clone());
        pong.send(Hop {
            remaining: msg.hops,
            peer: ctx.self_pid(),
            done: Some(msg.done),
        })
        .unwrap();
        ReplyOutcome::ok(())
    }
}

#[derive(Debug)]
struct FloodLocalChild {
    cap: usize,
}
impl Message<FloodLocalChild> for PingActor {
    type Ok = (usize, u64);
    type Reject = Infallible;

    fn handle(
        &mut self,
        msg: FloodLocalChild,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        let rc = Rc::clone(&self.shared_rc);
        let tiny = ctx
            .spawn_child_local(
                move || PongActor {
                    shared_rc: Rc::clone(&rc),
                },
                SpawnOptions::new().with_mailbox_capacity(msg.cap),
            )
            .unwrap();
        let mut accepted = 0usize;
        let mut rejected_val = 0u64;
        for i in 1..=(msg.cap as u64 + 3) {
            match tiny.send(Hop {
                remaining: 0,
                peer: ctx.self_pid(),
                done: None,
            }) {
                Ok(()) => accepted += 1,
                Err(SendError::MailboxFull(_)) => {
                    rejected_val = i;
                    break;
                }
                Err(other) => panic!("unexpected error: {other:?}"),
            }
        }
        ReplyOutcome::ok((accepted, rejected_val))
    }
}

// Clean helper message on PongActor for simple wake test without needing a PingActor peer.
#[derive(Debug)]
struct BumpAndReply(oneshot::Sender<u64>);
impl Message<BumpAndReply> for PongActor {
    type Ok = ();
    type Reject = Infallible;

    fn handle(
        &mut self,
        msg: BumpAndReply,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        *self.shared_rc.borrow_mut() += 10;
        let _ = msg.0.send(*self.shared_rc.borrow());
        ReplyOutcome::ok(())
    }
}

#[derive(Debug)]
struct WakeSiblingClean {
    delay: Duration,
}
impl LocalAsyncMessage<WakeSiblingClean> for PingActor {
    type Ok = u64;
    type Reject = Infallible;

    fn handle_local_async<'a>(
        &'a mut self,
        msg: WakeSiblingClean,
        _ctx: &'a mut AsyncContext<Self, Self::Ok, Self::Reject>,
    ) -> LocalAsyncHandlerFuture<'a, Self::Ok, Self::Reject> {
        let child = self.child.clone().expect("child exists");
        Box::pin(async move {
            tokio::time::sleep(msg.delay).await;
            let (tx, rx) = oneshot::channel();
            child.send(BumpAndReply(tx)).unwrap();
            let after = rx.await.expect("sibling woken via local_driver_waker");
            ReplyOutcome::ok(after)
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_core_zero_atomic_fast_path_fifo_full_and_local_driver_waker() {
    let sys = ActorSystem::try_builder("fastpath")
        .unwrap()
        .worker_count(1)
        .pinned_shards(1)
        .build();

    let ping = sys
        .spawn_pinned(
            ShardId(0),
            || PingActor {
                shared_rc: Rc::new(RefCell::new(0)),
                child: None,
            },
            SpawnOptions::new().with_name("ping").with_mailbox_capacity(64),
        )
        .await
        .unwrap();

    // 1. 20,000-hop same-core PingPong with shared `!Send` `Rc<RefCell<u64>>`!
    let before = sys.pinned_shard_metrics(ShardId(0)).unwrap();
    let (tx, rx) = oneshot::channel();
    ping.send(StartLocalPingPong {
        hops: 20_000,
        done: tx,
    })
    .unwrap();
    let final_hops = tokio::time::timeout(Duration::from_secs(5), rx)
        .await
        .expect("20k same-core hops completed promptly")
        .unwrap();
    assert_eq!(final_hops, 20_001);

    // The shard driver flushes its zero-atomic TLS enqueue counter to `PinnedShardMetrics`
    // at the end of the turn batch; wait briefly for that final flush to become visible.
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut after = sys.pinned_shard_metrics(ShardId(0)).unwrap();
    while after.local_fast_enqueues - before.local_fast_enqueues < 20_001
        && Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(2)).await;
        after = sys.pinned_shard_metrics(ShardId(0)).unwrap();
    }
    let local_delta = after.local_fast_enqueues - before.local_fast_enqueues;
    let wake_delta = after.remote_wakeups - before.remote_wakeups;
    assert!(
        local_delta >= 20_001,
        "expected >= 20_001 zero-atomic local_fast_enqueues, got {local_delta}"
    );
    assert!(
        wake_delta <= 2,
        "same-core ping-pong should trigger ~1 initial cross-core wakeup, got {wake_delta}"
    );

    // Verify hierarchical path from `spawn_child_local`: `"ping/pong"`.
    let pong_ref: ActorRef<PongActor> = sys.actor_ref("ping/pong").unwrap();
    assert!(pong_ref.resolve().is_some());

    // 2. Same-core `local_queue` full MUST return `MailboxFull` strictly at `cap`, never overflowing to `remote_inbox`!
    let (accepted, rejected_at) = ping.call(FloodLocalChild { cap: 2 }).await.unwrap();
    assert_eq!(accepted, 2);
    assert_eq!(rejected_at, 3);

    // 3. `spawn_local` task waking a parked shard driver via `local_driver_waker` (zero lost wakeup!).
    let val = ping
        .call_local_async_timeout(
            WakeSiblingClean {
                delay: Duration::from_millis(30),
            },
            Duration::from_secs(2),
        )
        .await
        .expect("spawn_local woke parked driver via DRIVER_WAKER");
    assert!(val >= 20_011);

    sys.shutdown(Duration::from_secs(2)).await.unwrap();
}

// ============================================================================
// Test 3: Cross-core burst wakeup coalescing (`remote_wakeups << message count`)
// ============================================================================

struct BurstCounter {
    count: Rc<RefCell<usize>>,
    target: usize,
    done: Option<oneshot::Sender<usize>>,
}

impl Actor for BurstCounter {
    type Envelope = DynEnvelope<Self>;
    type Fault = Infallible;
}

#[derive(Debug)]
struct Tick(usize);
impl Message<Tick> for BurstCounter {
    type Ok = ();
    type Reject = Infallible;

    fn handle(
        &mut self,
        msg: Tick,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        let mut c = self.count.borrow_mut();
        *c += msg.0;
        if *c == self.target
            && let Some(tx) = self.done.take()
        {
            let _ = tx.send(*c);
        }
        ReplyOutcome::ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cross_core_burst_coalesces_remote_wakeups() {
    const TOTAL_MSGS: usize = 40_000;
    const SENDERS: usize = 4;
    const PER_SENDER: usize = TOTAL_MSGS / SENDERS;

    let sys = ActorSystem::try_builder("coalesce")
        .unwrap()
        .worker_count(2)
        .pinned_shards(1)
        .build();

    let (done_tx, done_rx) = oneshot::channel();
    let tx_slot = Arc::new(Mutex::new(Some(done_tx)));
    let counter = sys
        .spawn_pinned(
            ShardId(0),
            move || BurstCounter {
                count: Rc::new(RefCell::new(0)),
                target: TOTAL_MSGS,
                done: tx_slot.lock().unwrap().take(),
            },
            SpawnOptions::new().with_mailbox_capacity(8192),
        )
        .await
        .unwrap();

    let before = sys.pinned_shard_metrics(ShardId(0)).unwrap();

    let mut tasks = Vec::new();
    for _ in 0..SENDERS {
        let pid = counter.clone();
        tasks.push(tokio::spawn(async move {
            for _ in 0..PER_SENDER {
                pid.send_wait(Tick(1)).await.unwrap();
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }

    let got = tokio::time::timeout(Duration::from_secs(5), done_rx)
        .await
        .expect("all 40k burst messages processed")
        .unwrap();
    assert_eq!(got, TOTAL_MSGS);

    let after = sys.pinned_shard_metrics(ShardId(0)).unwrap();
    let wakeups = after.remote_wakeups - before.remote_wakeups;
    assert!(
        wakeups < (TOTAL_MSGS as u64) / 4,
        "expected strong cross-core wakeup coalescing (got {wakeups} wakeups for {TOTAL_MSGS} msgs)"
    );

    sys.shutdown(Duration::from_secs(2)).await.unwrap();
}

// ============================================================================
// Test 4: `LocalAsyncMessage` holding `!Send` `Rc` across `.await`, strict
//         sequentiality, `CallError::SelfCall` (sync + local_async), and
//         `Poisoned` isolation (skips `on_stop`, `on_undelivered(None)`, survives
//         panicking `Drop` without killing sibling actors on same pinned shard!)
// ============================================================================

struct LocalAsyncActor {
    log: Rc<RefCell<Vec<String>>>,
    proof: ThreadDropProof,
    on_stop_called: Arc<AtomicBool>,
    undelivered_state_was_some: Arc<AtomicUsize>,
}

impl Actor for LocalAsyncActor {
    type Envelope = DynEnvelope<Self>;
    type Fault = &'static str;

    fn on_start(&mut self, _ctx: &mut ActorCtx<'_, Self>) -> Result<(), Self::Fault> {
        *self.proof.spawn_thread.lock().unwrap() = Some(std::thread::current().id());
        Ok(())
    }

    fn on_stop(&mut self, _reason: &StopReason, _ctx: &mut ActorCtx<'_, Self>) {
        self.on_stop_called.store(true, Ordering::Release);
    }
}

#[derive(Debug)]
struct AppendSync(String);
impl Message<AppendSync> for LocalAsyncActor {
    type Ok = Vec<String>;
    type Reject = Infallible;

    fn handle(
        &mut self,
        msg: AppendSync,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        self.log.borrow_mut().push(msg.0);
        ReplyOutcome::ok(self.log.borrow().clone())
    }

    fn on_undelivered(state: Option<&mut Self>, _msg: AppendSync, _reason: &StopReason) {
        if let Some(actor) = state {
            actor
                .undelivered_state_was_some
                .fetch_add(1, Ordering::AcqRel);
        }
    }
}

#[derive(Debug)]
struct AppendWithTracker {
    none_counter: Arc<AtomicUsize>,
}
impl Message<AppendWithTracker> for LocalAsyncActor {
    type Ok = ();
    type Reject = Infallible;

    fn handle(
        &mut self,
        _msg: AppendWithTracker,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        ReplyOutcome::ok(())
    }

    fn on_undelivered(state: Option<&mut Self>, msg: AppendWithTracker, _reason: &StopReason) {
        if state.is_none() {
            msg.none_counter.fetch_add(1, Ordering::AcqRel);
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct SlowLocalAsync {
    tag: String,
    delay: Duration,
    panic_after: bool,
    self_call_target: Option<ActorPid<LocalAsyncActor>>,
}

impl LocalAsyncMessage<SlowLocalAsync> for LocalAsyncActor {
    type Ok = Result<Vec<String>, &'static str>;
    type Reject = Infallible;

    fn handle_local_async<'a>(
        &'a mut self,
        msg: SlowLocalAsync,
        _ctx: &'a mut AsyncContext<Self, Self::Ok, Self::Reject>,
    ) -> LocalAsyncHandlerFuture<'a, Self::Ok, Self::Reject> {
        // Hold `!Send` `Rc<RefCell<...>>` directly across `.await` points!
        let log = Rc::clone(&self.log);
        Box::pin(async move {
            log.borrow_mut().push(format!("begin:{}", msg.tag));
            if let Some(self_pid) = msg.self_call_target {
                let err = self_pid.call(AppendSync("nope".into())).await;
                if matches!(err, Err(CallError::SelfCall)) {
                    return ReplyOutcome::ok(Err("self_call_detected"));
                }
                return ReplyOutcome::ok(Err("unexpected_self_call_result"));
            }
            tokio::time::sleep(msg.delay).await;
            assert!(!msg.panic_after, "boom inside handle_local_async");
            log.borrow_mut().push(format!("end:{}", msg.tag));
            ReplyOutcome::ok(Ok(log.borrow().clone()))
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn local_async_non_send_sequentiality_self_call_and_poison_drop_panic_isolation() {
    let sys = ActorSystem::try_builder("local_async_node")
        .unwrap()
        .worker_count(1)
        .pinned_shards(1)
        .build();

    let spawn_tid = Arc::new(Mutex::new(None));
    let drop_tid = Arc::new(Mutex::new(None));
    let dropped = Arc::new(AtomicBool::new(false));
    let on_stop_called = Arc::new(AtomicBool::new(false));
    let undel_some = Arc::new(AtomicUsize::new(0));
    let undel_none = Arc::new(AtomicUsize::new(0));

    let s_tid = Arc::clone(&spawn_tid);
    let d_tid = Arc::clone(&drop_tid);
    let drp = Arc::clone(&dropped);
    let ost = Arc::clone(&on_stop_called);
    let us = Arc::clone(&undel_some);

    let pid = sys
        .spawn_pinned(
            ShardId(0),
            move || LocalAsyncActor {
                log: Rc::new(RefCell::new(Vec::new())),
                proof: ThreadDropProof {
                    spawn_thread: Arc::clone(&s_tid),
                    drop_thread: Arc::clone(&d_tid),
                    dropped: Arc::clone(&drp),
                    panic_on_drop: true, // Even Drop itself panics -> must NOT kill shard thread!
                },
                on_stop_called: Arc::clone(&ost),
                undelivered_state_was_some: Arc::clone(&us),
            },
            SpawnOptions::new().with_name("local_async_victim"),
        )
        .await
        .unwrap();

    // Also spawn a healthy sibling on the SAME ShardId(0) to prove panic + Drop panic
    // isolation keeps the pinned shard thread completely healthy!
    let sibling = sys
        .spawn_pinned(
            ShardId(0),
            || BurstCounter {
                count: Rc::new(RefCell::new(0)),
                target: usize::MAX,
                done: None,
            },
            SpawnOptions::new().with_name("healthy_sibling"),
        )
        .await
        .unwrap();

    // 1. SelfCall inside `LocalAsyncMessage` is immediately rejected with `CallError::SelfCall`.
    let self_res = pid
        .call_local_async(SlowLocalAsync {
            tag: "self".into(),
            delay: Duration::from_millis(1),
            panic_after: false,
            self_call_target: Some(pid.clone()),
        })
        .await
        .unwrap();
    assert_eq!(self_res, Err("self_call_detected"));

    // 2. Strict sequentiality: queue a sync message right behind a slow `LocalAsyncMessage`;
    //    the sync message MUST observe BOTH `begin:slow` and `end:slow` before running!
    let actor_ref: ActorRef<LocalAsyncActor> = sys.actor_ref("local_async_victim").unwrap();
    let slow_call = tokio::spawn({
        let r = actor_ref.clone();
        async move {
            r.call_local_async(SlowLocalAsync {
                tag: "slow".into(),
                delay: Duration::from_millis(35),
                panic_after: false,
                self_call_target: None,
            })
            .await
        }
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    let log_after_sync = pid.call(AppendSync("after_slow".into())).await.unwrap();
    let slow_log = slow_call.await.unwrap().unwrap().unwrap();
    assert_eq!(slow_log, vec!["begin:self", "begin:slow", "end:slow"]);
    assert_eq!(
        log_after_sync,
        vec!["begin:self", "begin:slow", "end:slow", "after_slow"]
    );

    // 3. Panic inside `LocalAsyncMessage` with queued trailing message:
    //    - Caller receives `CallFailure::ProcessCrashed`
    //    - `on_stop` is SKIPPED (Poisoned!)
    //    - `on_undelivered` receives `state: None`
    //    - Panicking `Drop` runs on the EXACT pinned OS thread and is caught safely
    //    - Sibling actor on ShardId(0) remains 100% responsive!
    let crash_fut = tokio::spawn({
        let p = pid.clone();
        async move {
            p.call_local_async(SlowLocalAsync {
                tag: "crash".into(),
                delay: Duration::from_millis(25),
                panic_after: true,
                self_call_target: None,
            })
            .await
        }
    });
    tokio::time::sleep(Duration::from_millis(5)).await;
    // Queue a trailing one-way message behind the panicking local_async turn.
    pid.send(AppendWithTracker {
        none_counter: Arc::clone(&undel_none),
    })
    .unwrap();

    let crash_res = crash_fut.await.unwrap();
    assert_eq!(
        crash_res,
        Err(CallError::Failed(CallFailure::ProcessCrashed))
    );

    // Wait briefly for termination cleanup to finish.
    for _ in 0..50 {
        if dropped.load(Ordering::Acquire) && undel_none.load(Ordering::Acquire) == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    assert!(dropped.load(Ordering::Acquire));
    assert_eq!(*drop_tid.lock().unwrap(), *spawn_tid.lock().unwrap());
    assert!(!on_stop_called.load(Ordering::Acquire), "Poisoned actor MUST skip on_stop");
    assert_eq!(undel_some.load(Ordering::Acquire), 0);
    assert_eq!(undel_none.load(Ordering::Acquire), 1);
    assert!(!pid.is_alive());

    // Sibling actor on the SAME ShardId(0) is completely unaffected!
    sibling.call(Tick(1)).await.unwrap();

    sys.shutdown(Duration::from_secs(2)).await.unwrap();
}

// ============================================================================
// Test 5: Dual-mode Tier A <-> Tier B interop, `spawn_sharded`, `InvalidShard`,
//         `NotPinnedThread`, `current_thread` non-blocking `spawn_child_pinned`
//         (with `on_start` self-send priority), `try_forward` across tiers, and
//         multi-`ActorSystem` TLS isolation!
// ============================================================================

struct PinnedWorker {
    events: Rc<RefCell<Vec<&'static str>>>,
    shared_peer: Option<ActorPid<SharedCoordinator>>,
}

impl Actor for PinnedWorker {
    type Envelope = DynEnvelope<Self>;
    type Fault = &'static str;

    fn on_start(&mut self, ctx: &mut ActorCtx<'_, Self>) -> Result<(), Self::Fault> {
        self.events.borrow_mut().push("on_start");
        // Self-send during `on_start` MUST run BEFORE pre-buffered external messages!
        ctx.self_pid().send(RecordEvent("on_start_self")).unwrap();
        Ok(())
    }
}

#[derive(Debug)]
struct RecordEvent(&'static str);
impl Message<RecordEvent> for PinnedWorker {
    type Ok = Vec<&'static str>;
    type Reject = Infallible;

    fn handle(
        &mut self,
        msg: RecordEvent,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        self.events.borrow_mut().push(msg.0);
        ReplyOutcome::ok(self.events.borrow().clone())
    }
}

#[derive(Debug)]
struct AskSharedViaRequest(oneshot::Sender<u64>);
impl Message<AskSharedViaRequest> for PinnedWorker {
    type Ok = ();
    type Reject = Infallible;

    fn handle(
        &mut self,
        msg: AskSharedViaRequest,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        let peer = self.shared_peer.clone().unwrap();
        let done = msg.0;
        ctx.request(&peer, DoubleVal(21), Some(Duration::from_secs(2)), move |w, res, _ctx| {
            w.events.borrow_mut().push("got_shared_reply");
            let _ = done.send(res.unwrap());
        })
        .unwrap();
        ReplyOutcome::ok(())
    }
}

struct SharedCoordinator {
    pinned_child: Option<ActorPid<PinnedWorker>>,
}

impl Actor for SharedCoordinator {
    type Envelope = DynEnvelope<Self>;
    type Fault = &'static str;
}

#[derive(Debug)]
struct DoubleVal(u64);
impl Message<DoubleVal> for SharedCoordinator {
    type Ok = u64;
    type Reject = Infallible;

    fn handle(
        &mut self,
        msg: DoubleVal,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        ReplyOutcome::ok(msg.0 * 2)
    }
}

#[derive(Debug)]
struct SpawnPinnedChildAndSend;
impl Message<SpawnPinnedChildAndSend> for SharedCoordinator {
    type Ok = ActorPid<PinnedWorker>;
    type Reject = Infallible;

    fn handle(
        &mut self,
        _msg: SpawnPinnedChildAndSend,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        // Calling `spawn_child_local` from Tier A MUST fail with `NotPinnedThread`!
        let local_err = ctx.spawn_child_local(
            || PinnedWorker {
                events: Rc::new(RefCell::new(Vec::new())),
                shared_peer: None,
            },
            SpawnOptions::new(),
        );
        assert_eq!(local_err.unwrap_err(), SpawnError::NotPinnedThread);

        // Non-blocking cross-tier `spawn_child_pinned` (safe even on `current_thread` Tokio!).
        let self_pid = ctx.self_pid();
        let child = ctx
            .spawn_child_pinned(
                ShardId(1),
                move || PinnedWorker {
                    events: Rc::new(RefCell::new(Vec::new())),
                    shared_peer: Some(self_pid.clone()),
                },
                SpawnOptions::new().with_name("worker_1"),
            )
            .expect("spawn_child_pinned succeeds non-blockingly");

        // Immediately send an external message right after non-blocking spawn!
        child.send(RecordEvent("external_prebuffered")).unwrap();
        self.pinned_child = Some(child.clone());
        ReplyOutcome::ok(child)
    }
}

#[derive(Debug)]
struct ForwardToPinned(&'static str);
impl Message<ForwardToPinned> for SharedCoordinator {
    type Ok = Vec<&'static str>;
    type Reject = Infallible;

    fn handle(
        &mut self,
        msg: ForwardToPinned,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        let child = self.pinned_child.clone().unwrap();
        ctx.try_forward(&child, RecordEvent(msg.0)).unwrap()
    }
}

#[tokio::test(flavor = "current_thread")]
async fn dual_mode_shared_pinned_interop_current_thread_and_multi_system_isolation() {
    let sys = ActorSystem::try_builder("dual_a")
        .unwrap()
        .worker_count(1)
        .pinned_shards(3)
        .build();

    // Invalid shard returns `SpawnError::InvalidShard`.
    let bad = sys
        .spawn_pinned(
            ShardId(99),
            || PinnedWorker {
                events: Rc::new(RefCell::new(Vec::new())),
                shared_peer: None,
            },
            SpawnOptions::new(),
        )
        .await;
    assert_eq!(bad.unwrap_err(), SpawnError::InvalidShard(ShardId(99)));

    // `spawn_sharded` deterministically routes identical keys to the same shard.
    let s1 = sys
        .spawn_sharded(
            "BTC-USDT",
            || PinnedWorker {
                events: Rc::new(RefCell::new(Vec::new())),
                shared_peer: None,
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();
    let s2 = sys
        .spawn_sharded(
            "BTC-USDT",
            || PinnedWorker {
                events: Rc::new(RefCell::new(Vec::new())),
                shared_peer: None,
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();
    assert_eq!(s1.pid().shard, s2.pid().shard);

    // Tier A Shared parent spawns Tier B Pinned child non-blockingly under `current_thread` Tokio!
    let coord = sys
        .spawn(
            || SharedCoordinator { pinned_child: None },
            SpawnOptions::new().with_name("coord"),
        )
        .await
        .unwrap();

    let child = coord.call(SpawnPinnedChildAndSend).await.unwrap();
    assert_eq!(child.pid().shard, Some(ShardId(1)));

    // Forward call from Tier A -> Tier B via `ctx.try_forward`!
    let events = coord.call(ForwardToPinned("forwarded")).await.unwrap();
    assert_eq!(
        events,
        vec!["on_start", "on_start_self", "external_prebuffered", "forwarded"]
    );

    // Logical hierarchical path `"coord/worker_1"` works across Tier A -> Tier B!
    let child_ref: ActorRef<PinnedWorker> = sys.actor_ref("coord/worker_1").unwrap();
    assert_eq!(child_ref.resolve().unwrap().pid(), child.pid());

    // Tier B -> Tier A `ctx.request`!
    let (req_tx, req_rx) = oneshot::channel();
    child.send(AskSharedViaRequest(req_tx)).unwrap();
    assert_eq!(req_rx.await.unwrap(), 42);

    // Second isolated `ActorSystem` in the same process also using `ShardId(0)`!
    let sys_b = ActorSystem::try_builder("dual_b")
        .unwrap()
        .worker_count(1)
        .pinned_shards(1)
        .build();
    let wb = sys_b
        .spawn_pinned(
            ShardId(0),
            || PinnedWorker {
                events: Rc::new(RefCell::new(Vec::new())),
                shared_peer: None,
            },
            SpawnOptions::new().with_name("coord/worker_1"),
        )
        .await
        .unwrap();
    let events_b = wb.call(RecordEvent("isolated_b")).await.unwrap();
    assert_eq!(events_b, vec!["on_start", "on_start_self", "isolated_b"]);

    sys.shutdown(Duration::from_secs(2)).await.unwrap();
    sys_b.shutdown(Duration::from_secs(2)).await.unwrap();
    assert_eq!(sys.live_actor_count(), 0);
    assert_eq!(sys_b.live_actor_count(), 0);
}

// ============================================================================
// Test 6: Review regression suite:
//         - `shutdown()` returns `Err(ShutdownError::Timeout)` for hung pinned actor
//         - `on_undelivered` panic poisons actor so subsequent dead-letters get `None`
//         - `NodeName > 23B` same-core fast path + drop without explicit shutdown
// ============================================================================

struct HungPinnedActor {
    _rc: Rc<RefCell<u32>>,
    drop_thread: Arc<Mutex<Option<ThreadId>>>,
    spawn_thread: Arc<Mutex<Option<ThreadId>>>,
}

impl Actor for HungPinnedActor {
    type Envelope = DynEnvelope<Self>;
    type Fault = Infallible;

    fn on_start(&mut self, _ctx: &mut ActorCtx<'_, Self>) -> Result<(), Self::Fault> {
        *self.spawn_thread.lock().unwrap() = Some(std::thread::current().id());
        Ok(())
    }
}

impl Drop for HungPinnedActor {
    fn drop(&mut self) {
        *self.drop_thread.lock().unwrap() = Some(std::thread::current().id());
    }
}

#[derive(Debug)]
struct HangForever(oneshot::Sender<()>);
impl LocalAsyncMessage<HangForever> for HungPinnedActor {
    type Ok = ();
    type Reject = Infallible;

    fn handle_local_async<'a>(
        &'a mut self,
        msg: HangForever,
        _ctx: &'a mut AsyncContext<Self, Self::Ok, Self::Reject>,
    ) -> LocalAsyncHandlerFuture<'a, Self::Ok, Self::Reject> {
        let _ = msg.0.send(());
        Box::pin(std::future::pending())
    }
}

struct UndeliveredPoisonActor {
    _rc: Rc<RefCell<usize>>,
}

impl Actor for UndeliveredPoisonActor {
    type Envelope = DynEnvelope<Self>;
    type Fault = &'static str;
}

#[derive(Debug)]
struct UndelMsg {
    panic_on_undelivered: bool,
    observed: Arc<Mutex<Vec<bool>>>,
    stop_immediately: bool,
}

impl Message<UndelMsg> for UndeliveredPoisonActor {
    type Ok = ();
    type Reject = Infallible;

    fn handle(
        &mut self,
        msg: UndelMsg,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        if msg.stop_immediately {
            ctx.stop();
        }
        ReplyOutcome::ok(())
    }

    fn on_undelivered(state: Option<&mut Self>, msg: UndelMsg, _reason: &StopReason) {
        msg.observed.lock().unwrap().push(state.is_some());
        assert!(!msg.panic_on_undelivered, "boom in on_undelivered");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_timeout_not_masked_on_undelivered_panic_poisons_and_long_node_name() {
    // 1. Hung pinned `LocalAsyncMessage` actor MUST cause `shutdown()` to return
    //    `Err(ShutdownError::Timeout { remaining: 1 })` (never masked as `Ok(())`),
    //    and MUST still drop its `!Send` state on its exact pinned OS thread!
    let spawn_tid = Arc::new(Mutex::new(None));
    let drop_tid = Arc::new(Mutex::new(None));
    let sys = ActorSystem::try_builder("very_long_node_name_exceeding_23_bytes_heap_arc")
        .unwrap()
        .worker_count(1)
        .pinned_shards(1)
        .build();

    let s_c = Arc::clone(&spawn_tid);
    let d_c = Arc::clone(&drop_tid);
    let hung = sys
        .spawn_pinned(
            ShardId(0),
            move || HungPinnedActor {
                _rc: Rc::new(RefCell::new(1)),
                spawn_thread: Arc::clone(&s_c),
                drop_thread: Arc::clone(&d_c),
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();

    let (entered_tx, entered_rx) = oneshot::channel();
    hung.send_local_async(HangForever(entered_tx)).unwrap();
    entered_rx.await.unwrap();

    let shutdown_res = sys.shutdown(Duration::from_millis(40)).await;
    assert_eq!(shutdown_res, Err(ShutdownError::Timeout { remaining: 1 }));
    // Even after timeout, pinned shard exit dropped the `!Send` actor on-thread!
    assert_eq!(*drop_tid.lock().unwrap(), *spawn_tid.lock().unwrap());
    assert!(drop_tid.lock().unwrap().is_some());

    // 2. If `on_undelivered` panics on message #1 during normal stop, actor state
    //    MUST be poisoned & dropped so message #2 receives `state: None`!
    let sys2 = ActorSystem::try_builder("undel_poison_check")
        .unwrap()
        .worker_count(1)
        .pinned_shards(1)
        .build();

    let observed = Arc::new(Mutex::new(Vec::new()));
    let actor = sys2
        .spawn_pinned(
            ShardId(0),
            || UndeliveredPoisonActor {
                _rc: Rc::new(RefCell::new(0)),
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();

    // Queue stop trigger + two trailing one-way messages in the same batch:
    // message #1 panics in `on_undelivered` (saw `Some`), message #2 MUST see `None`!
    actor
        .send(UndelMsg {
            panic_on_undelivered: false,
            observed: Arc::clone(&observed),
            stop_immediately: true,
        })
        .unwrap();
    actor
        .send(UndelMsg {
            panic_on_undelivered: true,
            observed: Arc::clone(&observed),
            stop_immediately: false,
        })
        .unwrap();
    actor
        .send(UndelMsg {
            panic_on_undelivered: false,
            observed: Arc::clone(&observed),
            stop_immediately: false,
        })
        .unwrap();

    for _ in 0..50 {
        if !actor.is_alive() && observed.lock().unwrap().len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(*observed.lock().unwrap(), vec![true, false]);
    sys2.shutdown(Duration::from_secs(2)).await.unwrap();
}
