#![forbid(unsafe_code)]
#![allow(clippy::missing_panics_doc, clippy::unnecessary_wraps, clippy::unused_self)]

//! Phase 7 (`O1.1`) comprehensive observability verification suite:
//! 1. Gate 1: Zero hot-path timing overhead when diagnostics disabled + lock-separated `Stats`
//! 2. Gate 2: 1,000,000 `send_after` self-loops under real `tracing_subscriber::Layer`
//!    proving ZERO parent-span nesting (`max_depth <= 1`, `live_spans == 0`, 1,000,000 causal links)
//! 3. Gate 3: Cross-tier sync wait-cycle deadlock detection (`Shared <-> Pinned` & 3-cycle),
//!    cross-mode serial-boundary `Inspector` on `!Send` (`Rc<RefCell<...>>`) actor + full mailbox +
//!    `Poisoned` isolation, live embedded HTTP Web Observer endpoints, and Ratatui `TestBackend` TUI!

use std::cell::{Cell, RefCell};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use ratatui::Terminal;
use ratatui::backend::TestBackend;
use taozi::prelude::*;
use taozi::{ActorMode, InspectError};
use taozi_observer::{
    ObserverViewState, TracingObserver, WebObserverConfig, WebObserverServer,
    render_observer_frame,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tracing::span;
use tracing_subscriber::layer::{Context as LayerContext, SubscriberExt};
use tracing_subscriber::{Layer, Registry};

// ============================================================================
// Actors used across Phase 7 verification gates
// ============================================================================

/// Tier B (`Pinned`) `!Send` actor holding `Rc<RefCell<...>>` with serial-boundary `Inspector`.
#[derive(Actor)]
#[actor(fault = &'static str, inspect = Self::inspect_state)]
struct PinnedOrderBook {
    symbol: String,
    bids: Rc<RefCell<Vec<u64>>>,
    incarnation: u64,
}

impl PinnedOrderBook {
    fn inspect_state(&self) -> Option<String> {
        let bids = self.bids.borrow();
        Some(
            serde_json::json!({
                "symbol": self.symbol,
                "bid_count": bids.len(),
                "best_bid": bids.iter().copied().max(),
                "incarnation": self.incarnation,
            })
            .to_string(),
        )
    }
}

#[messages]
impl PinnedOrderBook {
    pub fn add_bid(&mut self, price: u64) -> usize {
        let mut b = self.bids.borrow_mut();
        b.push(price);
        b.len()
    }

    pub fn crash(&mut self, ctx: &mut Context<'_, Self, (), Infallible>) -> ReplyOutcome<(), Infallible> {
        ctx.fail("simulated_book_crash")
    }

    pub fn trigger_panic(&mut self) {
        panic!("intentional_poison_panic");
    }
}

/// Tier A (`Shared`) supervisor managing a supervised Tier B `!Send` child.
#[derive(Actor)]
struct EngineSupervisor {
    next_inc: Arc<AtomicU64>,
}

#[messages]
impl EngineSupervisor {
    pub fn start_book(&mut self, ctx: &mut ActorCtx<'_, Self>) -> ActorPid<PinnedOrderBook> {
        ctx.set_strategy(Strategy::OneForOne, 5, Duration::from_secs(10));
        let counter = Arc::clone(&self.next_inc);
        ctx.spawn_child_pinned(
            ShardId(0),
            move || {
                let inc = counter.fetch_add(1, Ordering::AcqRel) + 1;
                PinnedOrderBook {
                    symbol: String::from("BTC-USD"),
                    bids: Rc::new(RefCell::new(Vec::new())),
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

/// Tier A (`Shared`) actor whose async handler calls a peer actor (for deadlock cycle tests).
#[derive(Actor)]
#[actor(inspect = Self::inspect_state)]
pub struct SharedDeadlockNode {
    label: String,
    peer: Option<ActorRef<PinnedDeadlockNode>>,
    gate: Arc<Notify>,
}

impl SharedDeadlockNode {
    fn inspect_state(&self) -> Option<String> {
        Some(serde_json::json!({ "label": self.label, "tier": "shared" }).to_string())
    }
}

#[messages]
impl SharedDeadlockNode {
    pub fn set_peer(&mut self, peer: ActorRef<PinnedDeadlockNode>) {
        self.peer = Some(peer);
    }

    #[message(async)]
    pub async fn call_peer_deadlock(&mut self, timeout_ms: u64) -> bool {
        self.gate.notified().await;
        let peer = self.peer.clone().expect("peer set");
        matches!(
            peer.call_timeout(PingPinned, Duration::from_millis(timeout_ms))
                .await,
            Err(CallError::Timeout)
        )
    }

    pub fn ping_shared(&self) -> u64 {
        1
    }
}

/// Tier B (`Pinned` `!Send`) actor whose `local_async` handler calls back into `SharedDeadlockNode`.
#[derive(Actor)]
#[actor(inspect = Self::inspect_state)]
pub struct PinnedDeadlockNode {
    label: Rc<RefCell<String>>,
    peer: Option<ActorRef<SharedDeadlockNode>>,
    gate: Arc<Notify>,
}

impl PinnedDeadlockNode {
    fn inspect_state(&self) -> Option<String> {
        Some(
            serde_json::json!({
                "label": self.label.borrow().as_str(),
                "tier": "pinned",
            })
            .to_string(),
        )
    }
}

#[messages]
impl PinnedDeadlockNode {
    pub fn set_shared_peer(&mut self, peer: ActorRef<SharedDeadlockNode>) {
        self.peer = Some(peer);
    }

    #[message(local_async)]
    pub async fn call_back_shared(&mut self, timeout_ms: u64) -> bool {
        self.gate.notified().await;
        let peer = self.peer.clone().expect("shared peer set");
        matches!(
            peer.call_timeout(PingShared, Duration::from_millis(timeout_ms))
                .await,
            Err(CallError::Timeout)
        )
    }

    pub fn ping_pinned(&self) -> u64 {
        2
    }
}

/// 3-node deadlock ring actor (`A -> B -> C -> A`).
#[derive(Actor)]
pub struct RingDeadlockActor {
    next: Option<ActorRef<RingDeadlockActor>>,
    gate: Arc<Notify>,
}

#[messages]
impl RingDeadlockActor {
    pub fn link_next(&mut self, next: ActorRef<RingDeadlockActor>) {
        self.next = Some(next);
    }

    #[message(async)]
    pub async fn hold_and_call_next(&mut self, timeout_ms: u64) -> bool {
        self.gate.notified().await;
        let next = self.next.clone().expect("next set");
        matches!(
            next.call_timeout(RingPing, Duration::from_millis(timeout_ms))
                .await,
            Err(CallError::Timeout)
        )
    }

    pub fn ring_ping(&self) -> u64 {
        42
    }
}

/// Actor with 1-slot mailbox proving `Inspector` bypasses 100% full business mailbox via `sys_queue`!
#[derive(Actor)]
#[actor(inspect = Self::inspect_state)]
struct FullMailboxActor {
    counter: u64,
    gate: Arc<Notify>,
}

impl FullMailboxActor {
    fn inspect_state(&self) -> Option<String> {
        Some(serde_json::json!({ "counter": self.counter, "inspectable_when_full": true }).to_string())
    }
}

#[messages]
impl FullMailboxActor {
    #[message(async)]
    pub async fn wait_gate(&mut self) {
        self.gate.notified().await;
    }

    pub fn bump(&mut self) -> u64 {
        self.counter += 1;
        self.counter
    }
}

/// Self-looping timer actor for the 1,000,000 `send_after` zero-span-nesting gate!
#[derive(Actor)]
struct SelfTimerLooper {
    remaining: u64,
    total_done: Arc<AtomicU64>,
    finished_actors: Arc<AtomicUsize>,
    done_notify: Arc<Notify>,
    target_actors: usize,
}

#[messages]
impl SelfTimerLooper {
    pub fn tick(&mut self, ctx: &mut ActorCtx<'_, Self>) {
        self.total_done.fetch_add(1, Ordering::Relaxed);
        if self.remaining > 1 {
            self.remaining -= 1;
            let _ = ctx.send_after(Duration::ZERO, Tick);
        } else if self.finished_actors.fetch_add(1, Ordering::AcqRel) + 1 == self.target_actors {
            self.done_notify.notify_waiters();
        }
    }
}

// ============================================================================
// Real `tracing_subscriber::Layer` proving Root-Span + Link invariants!
// ============================================================================

thread_local! {
    static THREAD_SPAN_DEPTH: Cell<usize> = const { Cell::new(0) };
}

struct RootSpanAuditState {
    turn_spans_created: AtomicU64,
    non_root_turn_spans: AtomicU64,
    follows_from_links: AtomicU64,
    live_spans: AtomicUsize,
    max_live_spans: AtomicUsize,
    max_enter_depth: AtomicUsize,
}

impl RootSpanAuditState {
    fn new() -> Self {
        Self {
            turn_spans_created: AtomicU64::new(0),
            non_root_turn_spans: AtomicU64::new(0),
            follows_from_links: AtomicU64::new(0),
            live_spans: AtomicUsize::new(0),
            max_live_spans: AtomicUsize::new(0),
            max_enter_depth: AtomicUsize::new(0),
        }
    }

    fn bump_max(target: &AtomicUsize, val: usize) {
        let mut cur = target.load(Ordering::Relaxed);
        while val > cur {
            match target.compare_exchange_weak(cur, val, Ordering::AcqRel, Ordering::Relaxed) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }
}

struct RootSpanAuditLayer {
    state: Arc<RootSpanAuditState>,
}

impl<S> Layer<S> for RootSpanAuditLayer
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &span::Attributes<'_>, _id: &span::Id, _ctx: LayerContext<'_, S>) {
        if attrs.metadata().name() == "taozi.turn" {
            self.state.turn_spans_created.fetch_add(1, Ordering::Relaxed);
            if !attrs.is_root() {
                self.state.non_root_turn_spans.fetch_add(1, Ordering::Relaxed);
            }
            let live = self.state.live_spans.fetch_add(1, Ordering::AcqRel) + 1;
            RootSpanAuditState::bump_max(&self.state.max_live_spans, live);
        }
    }

    fn on_follows_from(
        &self,
        _span: &span::Id,
        _follows: &span::Id,
        _ctx: LayerContext<'_, S>,
    ) {
        self.state.follows_from_links.fetch_add(1, Ordering::Relaxed);
    }

    fn on_enter(&self, id: &span::Id, ctx: LayerContext<'_, S>) {
        if ctx
            .span(id)
            .is_some_and(|s| s.metadata().name() == "taozi.turn")
        {
            let depth = THREAD_SPAN_DEPTH.with(|d| {
                let next = d.get() + 1;
                d.set(next);
                next
            });
            RootSpanAuditState::bump_max(&self.state.max_enter_depth, depth);
        }
    }

    fn on_exit(&self, id: &span::Id, ctx: LayerContext<'_, S>) {
        if ctx
            .span(id)
            .is_some_and(|s| s.metadata().name() == "taozi.turn")
        {
            THREAD_SPAN_DEPTH.with(|d| d.set(d.get().saturating_sub(1)));
        }
    }

    fn on_close(&self, id: span::Id, ctx: LayerContext<'_, S>) {
        if ctx
            .span(&id)
            .is_some_and(|s| s.metadata().name() == "taozi.turn")
        {
            self.state.live_spans.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

async fn http_request_with_headers(
    addr: SocketAddr,
    method: &str,
    path: &str,
    extra_headers: &str,
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\n{extra_headers}Connection: close\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8(raw).unwrap();
    let (head, body) = text.split_once("\r\n\r\n").unwrap();
    let status = head
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<u16>()
        .unwrap();
    (status, body.to_owned())
}

async fn http_request(addr: SocketAddr, method: &str, path: &str) -> (u16, String) {
    http_request_with_headers(addr, method, path, "").await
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
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    pred()
}

// ============================================================================
// Gate 1 + Gate 3: Stats, Zero Timing Overhead, Deadlocks, Inspector, Web, TUI
// ============================================================================

#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gate_1_and_3_stats_deadlock_inspector_web_and_ratatui() {
    let sys = ActorSystem::try_builder("observer_node")
        .unwrap()
        .worker_count(2)
        .pinned_shards(2)
        .build();

    // 1. Default timing MUST be disabled (zero hot-path clock calls!).
    assert!(!sys.diagnostics_timing_enabled());

    let next_inc = Arc::new(AtomicU64::new(0));
    let next_inc_c = Arc::clone(&next_inc);
    let sup = sys
        .spawn(
            move || EngineSupervisor {
                next_inc: Arc::clone(&next_inc_c),
            },
            SpawnOptions::new().with_name("engine"),
        )
        .await
        .unwrap();
    let book_pid = sup.call(StartBook).await.unwrap();
    assert_eq!(book_pid.call(AddBid { price: 64_000 }).await.unwrap(), 1);
    assert_eq!(book_pid.call(AddBid { price: 65_500 }).await.unwrap(), 2);

    let snap_disabled = sys.stats_snapshot();
    assert!(!snap_disabled.timing_enabled);
    assert_eq!(snap_disabled.shared_actor_count, 1);
    assert_eq!(snap_disabled.pinned_actor_count, 1);
    assert_eq!(snap_disabled.pinned_shards.len(), 2);
    for a in &snap_disabled.actors {
        assert_eq!(
            a.total_turn_nanos, 0,
            "when diagnostics timing is OFF, hot path MUST record 0 nanos (no Instant::now)"
        );
        assert_eq!(a.max_turn_nanos, 0);
    }

    // 2. Cross-mode serial-boundary Inspector on Tier B `!Send` (`Rc<RefCell<...>>`) actor!
    let report = sys
        .inspect_actor(book_pid.pid(), Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(report.stats.mode, ActorMode::Pinned(ShardId(0)));
    assert_eq!(report.stats.path.as_deref(), Some("engine/book_btc"));
    assert_eq!(report.stats.messages_processed, 2);
    let parsed: serde_json::Value =
        serde_json::from_str(report.state_json.as_deref().unwrap()).unwrap();
    assert_eq!(parsed["symbol"], "BTC-USD");
    assert_eq!(parsed["bid_count"], 2);
    assert_eq!(parsed["best_bid"], 65_500);
    assert_eq!(parsed["incarnation"], 1);

    // 3. Crash supervised child -> restart counter increments & supervision tree stays accurate!
    let _ = book_pid.call(Crash).await;
    assert!(
        wait_until(Duration::from_secs(2), || {
            next_inc.load(Ordering::Acquire) >= 2 && sys.stats_snapshot().total_restarts >= 1
        })
        .await
    );
    let book_ref = sys.actor_ref::<PinnedOrderBook>("engine/book_btc").unwrap();
    assert_eq!(book_ref.call(AddBid { price: 70_000 }).await.unwrap(), 1);
    let restarted_book = book_ref.resolve().unwrap();
    let snap_after_restart = sys.stats_snapshot();
    let book_after_stats = snap_after_restart
        .actors
        .iter()
        .find(|a| a.pid == *restarted_book.pid())
        .unwrap();
    assert_eq!(book_after_stats.restarts, 1);
    assert_eq!(book_after_stats.parent_pid.as_ref(), Some(sup.pid()));

    // 4. Poisoned actor MUST never expose `&self` to `inspect_actor`!
    let doomed = sys
        .spawn_pinned(
            ShardId(1),
            || PinnedOrderBook {
                symbol: String::from("DOOMED"),
                bids: Rc::new(RefCell::new(Vec::new())),
                incarnation: 1,
            },
            SpawnOptions::new().with_name("doomed_book"),
        )
        .await
        .unwrap();
    let _ = doomed.call(TriggerPanic).await;
    assert!(wait_until(Duration::from_secs(2), || !sys.is_pid_alive(doomed.pid())).await);
    let dead_inspect = sys
        .inspect_actor(doomed.pid(), Duration::from_secs(1))
        .await;
    assert!(matches!(
        dead_inspect,
        Err(InspectError::NotFound | InspectError::TargetStopped)
    ));

    // 5. Full business mailbox MUST NOT block serial-boundary `Inspector` (isolated `sys_queue`
    //    bypasses 100% full business queue AND executes ahead of queued business messages)!
    let full_gate = Arc::new(Notify::new());
    let full_gate_c = Arc::clone(&full_gate);
    let full_actor = sys
        .spawn(
            move || FullMailboxActor {
                counter: 0,
                gate: Arc::clone(&full_gate_c),
            },
            SpawnOptions::new().with_mailbox_capacity(1),
        )
        .await
        .unwrap();
    let wait_handle = tokio::spawn({
        let p = full_actor.clone();
        async move { p.call_async(WaitGate).await }
    });
    assert!(
        wait_until(Duration::from_secs(2), || {
            sys.stats_snapshot()
                .actors
                .iter()
                .any(|a| a.pid == *full_actor.pid() && a.is_async_busy)
        })
        .await
    );
    // Fill the 1-slot business mailbox completely (`Bump` queued, 2nd send MUST fail `MailboxFull`).
    full_actor.send(Bump).unwrap();
    assert!(matches!(
        full_actor.send(Bump),
        Err(SendError::MailboxFull(_))
    ));
    let inspect_task = tokio::spawn({
        let s = sys.clone();
        let pid = full_actor.pid().clone();
        async move { s.inspect_actor(&pid, Duration::from_secs(2)).await }
    });
    assert!(
        wait_until(Duration::from_secs(2), || {
            sys.stats_snapshot()
                .actors
                .iter()
                .any(|a| a.pid == *full_actor.pid() && a.sys_queue_len >= 1)
        })
        .await
    );
    full_gate.notify_waiters();
    wait_handle.await.unwrap().unwrap();
    let full_rep = inspect_task.await.unwrap().unwrap();
    let full_json: serde_json::Value =
        serde_json::from_str(full_rep.state_json.as_deref().unwrap()).unwrap();
    assert_eq!(full_json["inspectable_when_full"], true);
    assert_eq!(
        full_json["counter"], 0,
        "isolated sys_queue Inspector MUST run ahead of the full business mailbox's queued Bump"
    );

    // 6. Start Embedded Web Observer HTTP server & verify endpoints!
    let web_cfg = WebObserverConfig::new(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0));
    let web = WebObserverServer::start(sys.clone(), web_cfg).await.unwrap();

    // Toggle timing ON via `POST /api/timing?enabled=true` (with required CSRF header) and prove non-zero turn nanos!
    let (st, timing_body) = http_request_with_headers(
        web.local_addr(),
        "POST",
        "/api/timing?enabled=true",
        "X-Taozi-Observer: 1\r\n",
    )
    .await;
    assert_eq!(st, 200);
    let timing_val: serde_json::Value = serde_json::from_str(&timing_body).unwrap();
    assert_eq!(timing_val["timing_enabled"], true);
    assert!(sys.diagnostics_timing_enabled());

    assert_eq!(book_ref.call(AddBid { price: 71_000 }).await.unwrap(), 2);
    assert!(
        wait_until(Duration::from_secs(2), || {
            sys.stats_snapshot()
                .actors
                .iter()
                .find(|a| a.pid == *restarted_book.pid())
                .is_some_and(|a| a.total_turn_nanos > 0 && a.max_turn_nanos > 0)
        })
        .await,
        "enabling diagnostics timing MUST record real turn nanos"
    );

    // 7. Live cross-tier deadlock cycle (`Shared <-> Pinned !Send`) + 3-node deadlock ring (`R1 -> R2 -> R3 -> R1`)!
    let dl_gate = Arc::new(Notify::new());
    let dl_gate_a = Arc::clone(&dl_gate);
    let dl_gate_b = Arc::clone(&dl_gate);
    let node_a = sys
        .spawn(
            move || SharedDeadlockNode {
                label: String::from("shared_a"),
                peer: None,
                gate: Arc::clone(&dl_gate_a),
            },
            SpawnOptions::new().with_name("deadlock_a"),
        )
        .await
        .unwrap();
    let node_b = sys
        .spawn_pinned(
            ShardId(1),
            move || PinnedDeadlockNode {
                label: Rc::new(RefCell::new(String::from("pinned_b"))),
                peer: None,
                gate: Arc::clone(&dl_gate_b),
            },
            SpawnOptions::new().with_name("deadlock_b"),
        )
        .await
        .unwrap();
    let ref_a = sys.actor_ref::<SharedDeadlockNode>("deadlock_a").unwrap();
    let ref_b = sys.actor_ref::<PinnedDeadlockNode>("deadlock_b").unwrap();
    node_a.call(SetPeer { peer: ref_b }).await.unwrap();
    node_b.call(SetSharedPeer { peer: ref_a }).await.unwrap();

    // 3-node cycle R1 -> R2 -> R3 -> R1
    let ring_gate = Arc::new(Notify::new());
    let mut ring_pids = Vec::new();
    for i in 0..3 {
        let g = Arc::clone(&ring_gate);
        let p = sys
            .spawn(
                move || RingDeadlockActor {
                    next: None,
                    gate: Arc::clone(&g),
                },
                SpawnOptions::new().with_name(format!("ring_{i}")),
            )
            .await
            .unwrap();
        ring_pids.push(p);
    }
    for (i, pid) in ring_pids.iter().enumerate() {
        let next_ref = sys
            .actor_ref::<RingDeadlockActor>(&format!("ring_{}", (i + 1) % ring_pids.len()))
            .unwrap();
        pid.call(LinkNext { next: next_ref }).await.unwrap();
    }

    // Trigger BOTH deadlocks simultaneously with a bounded timeout so the test cleanly recovers!
    let a_call = tokio::spawn({
        let p = node_a.clone();
        async move { p.call_async(CallPeerDeadlock { timeout_ms: 800 }).await }
    });
    let b_call = tokio::spawn({
        let p = node_b.clone();
        async move { p.call_local_async(CallBackShared { timeout_ms: 800 }).await }
    });
    let mut ring_tasks = Vec::new();
    for p in &ring_pids {
        let pc = p.clone();
        ring_tasks.push(tokio::spawn(async move {
            pc.call_async(HoldAndCallNext { timeout_ms: 800 }).await
        }));
    }
    tokio::time::sleep(Duration::from_millis(40)).await;
    dl_gate.notify_waiters();
    ring_gate.notify_waiters();

    // Wait for BOTH deadlock cycles (2-cycle & 3-cycle) to be detected!
    assert!(
        wait_until(Duration::from_secs(2), || {
            sys.detect_deadlock_cycles().len() >= 2
        })
        .await,
        "deadlock detector MUST find both 2-node cross-tier cycle and 3-node ring cycle"
    );

    let cycles = sys.detect_deadlock_cycles();
    assert!(
        cycles.iter().any(|c| {
            c.hops.len() == 2
                && c.hops.iter().any(|h| h.path.as_deref() == Some("deadlock_a"))
                && c.hops.iter().any(|h| h.path.as_deref() == Some("deadlock_b"))
        }),
        "expected Shared<->Pinned 2-node cycle in {cycles:?}"
    );
    assert!(
        cycles.iter().any(|c| {
            c.hops.len() == 3
                && c.hops.iter().any(|h| h.path.as_deref() == Some("ring_0"))
                && c.hops.iter().any(|h| h.path.as_deref() == Some("ring_1"))
                && c.hops.iter().any(|h| h.path.as_deref() == Some("ring_2"))
        }),
        "expected 3-node ring cycle in {cycles:?}"
    );

    // 8. Verify ALL HTTP Web Observer endpoints while deadlock is LIVE!
    let (st_html, html_body) = http_request(web.local_addr(), "GET", "/").await;
    assert_eq!(st_html, 200);
    assert!(html_body.contains("Taozi Observer"));
    assert!(html_body.contains("/api/snapshot"));

    let (st_snap, snap_body) = http_request(web.local_addr(), "GET", "/api/snapshot").await;
    assert_eq!(st_snap, 200);
    let snap_json: serde_json::Value = serde_json::from_str(&snap_body).unwrap();
    assert_eq!(snap_json["node_name"], "observer_node");
    assert_eq!(snap_json["pinned_shards"].as_array().unwrap().len(), 2);
    assert!(
        snap_json["supervision_tree"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["label"] == "engine/book_btc")
    );

    let (st_dl, dl_body) = http_request(web.local_addr(), "GET", "/api/deadlocks").await;
    assert_eq!(st_dl, 200);
    let dl_json: serde_json::Value = serde_json::from_str(&dl_body).unwrap();
    assert!(dl_json.as_array().unwrap().len() >= 2);

    let (st_ins, ins_body) = http_request(
        web.local_addr(),
        "GET",
        &format!("/api/inspect/{}", restarted_book.pid().id),
    )
    .await;
    assert_eq!(st_ins, 200);
    let ins_json: serde_json::Value = serde_json::from_str(&ins_body).unwrap();
    assert_eq!(ins_json["state"]["symbol"], "BTC-USD");
    assert_eq!(ins_json["state"]["incarnation"], 2);
    assert_eq!(ins_json["state"]["bid_count"], 2);

    let (st_404, _) = http_request(web.local_addr(), "GET", "/api/inspect/999999999").await;
    assert_eq!(st_404, 404);
    let (st_400, _) = http_request(web.local_addr(), "GET", "/api/inspect/not_a_num").await;
    assert_eq!(st_400, 400);

    // 9. Verify Ratatui TUI rendering via `TestBackend` (Shared + Pinned shards, supervision tree,
    //    live deadlock cycle alert, AND serial-boundary `!Send` actor JSON inspection)!
    let mut view = ObserverViewState::capture(&sys);
    view.inspected = Some(
        sys.inspect_actor(restarted_book.pid(), Duration::from_secs(2))
            .await
            .unwrap(),
    );
    let backend = TestBackend::new(140, 36);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal
        .draw(|frame| render_observer_frame(frame, &view))
        .unwrap();
    let rendered: String = terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(ratatui::buffer::Cell::symbol)
        .collect();
    assert!(rendered.contains("observer_node"), "TUI must show node name");
    assert!(rendered.contains("Tier A Shared"), "TUI must show Shared pool");
    assert!(
        rendered.contains("Tier B Pinned#0") && rendered.contains("Tier B Pinned#1"),
        "TUI must show every Pinned shard watermark"
    );
    assert!(
        rendered.contains("engine/book_btc"),
        "TUI must render supervision tree child"
    );
    assert!(
        rendered.contains("DEADLOCKS: 2") && rendered.contains("deadlock_a"),
        "TUI must highlight detected deadlock cycles"
    );
    assert!(
        rendered.contains("BTC-USD"),
        "TUI must render inspected !Send actor JSON state"
    );

    // 10. Wait for bounded call timeouts to resolve -> WaitEdgeGuard MUST clear wait graph completely!
    let _ = a_call.await.unwrap();
    let _ = b_call.await.unwrap();
    for t in ring_tasks {
        let _ = t.await.unwrap();
    }
    assert!(
        wait_until(Duration::from_secs(2), || sys.detect_deadlock_cycles().is_empty()).await,
        "WaitEdgeGuard MUST remove all wait edges once calls settle/timeout"
    );

    web.shutdown().await;
    sys.shutdown(Duration::from_secs(3)).await.unwrap();
}

// ============================================================================
// Gate 2: 1,000,000 `send_after` Self-Loops -> ZERO Span Nesting Leak!
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gate_2_one_million_send_after_self_loops_zero_span_nesting_leak() {
    let audit = Arc::new(RootSpanAuditState::new());
    tracing::subscriber::set_global_default(Registry::default().with(RootSpanAuditLayer {
        state: Arc::clone(&audit),
    }))
    .expect("install RootSpanAuditLayer global tracing subscriber");

    let tracing_obs = Arc::new(TracingObserver::new());
    let sys = ActorSystem::try_builder("million_timer_node")
        .unwrap()
        .worker_count(4)
        .pinned_shards(1)
        .observer_hook(Arc::clone(&tracing_obs) as Arc<dyn taozi::ObserverHook>)
        .build();

    // 20 actors (16 Tier A Shared + 4 Tier B Pinned) × 50,000 chained `send_after` self-loops
    // = 1,000,000 consecutive `send_after` timer hops!
    let actor_count: usize = 20;
    let loops_per_actor: u64 = 50_000;
    let expected_total: u64 = (actor_count as u64) * loops_per_actor;

    let total_done = Arc::new(AtomicU64::new(0));
    let finished_actors = Arc::new(AtomicUsize::new(0));
    let done_notify = Arc::new(Notify::new());

    let mut pids = Vec::with_capacity(actor_count);
    for i in 0..actor_count {
        let td = Arc::clone(&total_done);
        let fa = Arc::clone(&finished_actors);
        let dn = Arc::clone(&done_notify);
        let factory = move || SelfTimerLooper {
            remaining: loops_per_actor,
            total_done: Arc::clone(&td),
            finished_actors: Arc::clone(&fa),
            done_notify: Arc::clone(&dn),
            target_actors: actor_count,
        };
        let pid = if i < 16 {
            sys.spawn(factory, SpawnOptions::new()).await.unwrap()
        } else {
            sys.spawn_pinned(ShardId(0), factory, SpawnOptions::new())
                .await
                .unwrap()
        };
        pids.push(pid);
    }

    let notified = done_notify.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();

    for pid in &pids {
        pid.send(Tick).unwrap();
    }

    tokio::time::timeout(Duration::from_secs(60), notified)
        .await
        .expect("1,000,000 send_after self-loops must finish cleanly within timeout");

    assert_eq!(total_done.load(Ordering::Acquire), expected_total);

    let obs_metrics = tracing_obs.metrics();
    let expected_timer_hops = expected_total - (actor_count as u64);

    // 1. Every single one of the 1,000,000 turns created a flat Root Span!
    assert_eq!(audit.turn_spans_created.load(Ordering::Acquire), expected_total);
    assert_eq!(obs_metrics.root_spans_created, expected_total);

    // 2. ZERO parent-nested turn spans across all 1,000,000 self-loops!
    assert_eq!(
        audit.non_root_turn_spans.load(Ordering::Acquire),
        0,
        "EVERY actor turn span MUST be a Root Span (`parent: None`)"
    );
    assert!(
        audit.max_enter_depth.load(Ordering::Acquire) <= 1,
        "thread-local span enter depth MUST stay <= 1 (observed {})",
        audit.max_enter_depth.load(Ordering::Acquire)
    );

    // 3. Every chained `send_after` hop recorded a causal `follows_from` link!
    assert_eq!(obs_metrics.links_captured, expected_timer_hops);
    assert_eq!(obs_metrics.causal_links_attached, expected_timer_hops);
    assert_eq!(
        audit.follows_from_links.load(Ordering::Acquire),
        expected_timer_hops
    );

    // 4. Zero leaked live spans! (Wait briefly for the final `on_turn_exit` after `notify_waiters`)
    assert!(
        wait_until(Duration::from_secs(2), || {
            audit.live_spans.load(Ordering::Acquire) == 0
                && tracing_obs.metrics().active_spans == 0
        })
        .await,
        "all Root Spans MUST close immediately with zero leaks"
    );
    assert!(
        audit.max_live_spans.load(Ordering::Acquire) <= actor_count,
        "peak concurrent live spans MUST be O(workers), not O(1,000,000) (observed {})",
        audit.max_live_spans.load(Ordering::Acquire)
    );

    sys.shutdown(Duration::from_secs(3)).await.unwrap();
}
