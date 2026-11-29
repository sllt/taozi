#![forbid(unsafe_code)]
#![allow(clippy::missing_panics_doc, clippy::unnecessary_wraps, clippy::unused_self)]

//! Phase 7 (`O1.1`) adversarial review regression suite:
//! - P0-2: Panicking `ObserverHook` is isolated via `catch_unwind` across Tier A & Tier B.
//! - P0-3: Panicking `Actor::inspect` marks the actor `Poisoned` (skips `on_stop`, dies cleanly).
//! - P1-1: `TurnSpanContext.is_timer` accuracy + zero forged `follows_from` links when `send_after`
//!   is scheduled outside an active tracing span (e.g. `on_start`).
//! - P1-3: `ReplyRecipient::call` deadlock cycle detection.
//! - P1-8 + P2-3: Per-actor bounded concurrent `Inspector` quota (`Overloaded` / HTTP `429`) +
//!   `SelfInspect` fast-fail.
//! - P1-9 + P2-6: Embedded Web Observer DNS-rebinding `Host` guard (`403`), CSRF header guard
//!   (`403`), truncated HTTP request rejection (`400`), malformed request line (`400`), and
//!   `X-Content-Type-Options: nosniff`.

use std::cell::RefCell;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use taozi::prelude::*;
use taozi::{InspectError, ObserverHook, TraceLinkId, TurnSpanContext};
use taozi_observer::{TracingObserver, WebObserverConfig, WebObserverServer};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tracing::field::{Field, Visit};
use tracing::span;
use tracing_subscriber::layer::{Context as LayerContext, SubscriberExt};
use tracing_subscriber::{Layer, Registry};

// ============================================================================
// Helpers
// ============================================================================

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

async fn raw_http_exchange(addr: SocketAddr, request_bytes: &[u8], half_close: bool) -> (u16, String, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(request_bytes).await.unwrap();
    if half_close {
        stream.shutdown().await.unwrap();
    }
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
    (status, head.to_owned(), body.to_owned())
}

// ============================================================================
// P0-2: Panicking ObserverHook MUST NOT crash Tier A / Tier B or hang shutdown
// ============================================================================

struct PanickingObserverHook {
    enters: AtomicU64,
    spawns: AtomicU64,
    stops: AtomicU64,
}

impl ObserverHook for PanickingObserverHook {
    fn capture_link(&self, _actor_pid: &Pid) -> Option<TraceLinkId> {
        panic!("intentional capture_link panic");
    }

    fn on_turn_enter(&self, _ctx: &TurnSpanContext<'_>) -> u64 {
        self.enters.fetch_add(1, Ordering::Relaxed);
        panic!("intentional on_turn_enter panic");
    }

    fn on_turn_exit(&self, _token: u64) {
        panic!("on_turn_exit MUST NOT run when on_turn_enter panicked");
    }

    fn on_actor_spawn(&self, _pid: &Pid, _path: Option<&str>, _type_name: &'static str) {
        self.spawns.fetch_add(1, Ordering::Relaxed);
        panic!("intentional on_actor_spawn panic");
    }

    fn on_actor_stop(&self, _pid: &Pid, _reason: &StopReason) {
        self.stops.fetch_add(1, Ordering::Relaxed);
        panic!("intentional on_actor_stop panic");
    }
}

#[derive(Actor)]
struct ResilientSharedActor {
    count: u64,
    timer_hits: Arc<AtomicU64>,
}

#[messages]
impl ResilientSharedActor {
    pub fn bump(&mut self, ctx: &mut ActorCtx<'_, Self>) -> u64 {
        self.count += 1;
        let _ = ctx.send_after(Duration::ZERO, TimerPing);
        self.count
    }

    pub fn timer_ping(&mut self) {
        self.timer_hits.fetch_add(1, Ordering::AcqRel);
    }
}

#[derive(Actor)]
struct ResilientPinnedActor {
    local: Rc<RefCell<u64>>,
}

#[messages]
impl ResilientPinnedActor {
    pub fn add_local(&mut self, delta: u64) -> u64 {
        let mut guard = self.local.borrow_mut();
        *guard += delta;
        *guard
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn regression_p0_2_panicking_observer_hook_is_isolated() {
    let hook = Arc::new(PanickingObserverHook {
        enters: AtomicU64::new(0),
        spawns: AtomicU64::new(0),
        stops: AtomicU64::new(0),
    });

    let sys = ActorSystem::try_builder("panic_hook_node")
        .unwrap()
        .worker_count(2)
        .pinned_shards(1)
        .observer_hook(Arc::clone(&hook) as Arc<dyn ObserverHook>)
        .build();

    let timer_hits = Arc::new(AtomicU64::new(0));
    let timer_hits_c = Arc::clone(&timer_hits);
    let shared = sys
        .spawn(
            move || ResilientSharedActor {
                count: 0,
                timer_hits: Arc::clone(&timer_hits_c),
            },
            SpawnOptions::new().with_name("resilient_shared"),
        )
        .await
        .unwrap();

    let pinned = sys
        .spawn_pinned(
            ShardId(0),
            || ResilientPinnedActor {
                local: Rc::new(RefCell::new(10)),
            },
            SpawnOptions::new().with_name("resilient_pinned"),
        )
        .await
        .unwrap();

    assert_eq!(shared.call(Bump).await.unwrap(), 1);
    assert_eq!(pinned.call(AddLocal { delta: 5 }).await.unwrap(), 15);
    assert!(
        wait_until(Duration::from_secs(2), || timer_hits.load(Ordering::Acquire) == 1).await,
        "send_after timer MUST still deliver even when capture_link panics"
    );

    sys.shutdown(Duration::from_secs(3)).await.unwrap();
    assert!(hook.enters.load(Ordering::Acquire) >= 3);
    assert_eq!(hook.spawns.load(Ordering::Acquire), 2);
    assert_eq!(hook.stops.load(Ordering::Acquire), 2);
}

// ============================================================================
// P0-3: Panicking Actor::inspect MUST poison the actor (skip on_stop!)
// ============================================================================

#[derive(Actor)]
#[actor(on_stop = Self::on_stop_hook, inspect = Self::panicking_inspect)]
struct PanickingInspectShared {
    on_stop_ran: Arc<AtomicBool>,
}

impl PanickingInspectShared {
    fn on_stop_hook(&mut self, _reason: &StopReason, _ctx: &mut ActorCtx<'_, Self>) {
        self.on_stop_ran.store(true, Ordering::SeqCst);
    }

    fn panicking_inspect(&self) -> Option<String> {
        panic!("shared inspect boom");
    }
}

#[messages]
impl PanickingInspectShared {
    pub fn noop(&self) -> u8 {
        1
    }
}

#[derive(Actor)]
#[actor(on_stop = Self::on_stop_hook, inspect = Self::panicking_inspect)]
struct PanickingInspectPinned {
    _local: Rc<RefCell<u64>>,
    on_stop_ran: Arc<AtomicBool>,
}

impl PanickingInspectPinned {
    fn on_stop_hook(&mut self, _reason: &StopReason, _ctx: &mut ActorCtx<'_, Self>) {
        self.on_stop_ran.store(true, Ordering::SeqCst);
    }

    fn panicking_inspect(&self) -> Option<String> {
        panic!("pinned inspect boom");
    }
}

#[messages]
impl PanickingInspectPinned {
    pub fn noop_pinned(&self) -> u8 {
        2
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn regression_p0_3_panicking_inspect_poisons_shared_and_pinned_actors() {
    let sys = ActorSystem::try_builder("inspect_poison_node")
        .unwrap()
        .worker_count(2)
        .pinned_shards(1)
        .build();

    let shared_stop_ran = Arc::new(AtomicBool::new(false));
    let shared_stop_ran_c = Arc::clone(&shared_stop_ran);
    let shared = sys
        .spawn(
            move || PanickingInspectShared {
                on_stop_ran: Arc::clone(&shared_stop_ran_c),
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();

    let pinned_stop_ran = Arc::new(AtomicBool::new(false));
    let pinned_stop_ran_c = Arc::clone(&pinned_stop_ran);
    let pinned = sys
        .spawn_pinned(
            ShardId(0),
            move || PanickingInspectPinned {
                _local: Rc::new(RefCell::new(0)),
                on_stop_ran: Arc::clone(&pinned_stop_ran_c),
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();

    assert_eq!(shared.call(Noop).await.unwrap(), 1);
    assert_eq!(pinned.call(NoopPinned).await.unwrap(), 2);

    let err_s = sys.inspect_actor(shared.pid(), Duration::from_secs(2)).await;
    assert!(
        matches!(err_s, Err(InspectError::TargetStopped)),
        "panicking shared inspect must drop reply channel -> TargetStopped, got {err_s:?}"
    );
    assert!(wait_until(Duration::from_secs(2), || !sys.is_pid_alive(shared.pid())).await);
    assert!(
        !shared_stop_ran.load(Ordering::SeqCst),
        "Axiom #5: poisoned Shared actor MUST NOT run on_stop"
    );

    let err_p = sys.inspect_actor(pinned.pid(), Duration::from_secs(2)).await;
    assert!(
        matches!(err_p, Err(InspectError::TargetStopped)),
        "panicking pinned inspect must drop reply channel -> TargetStopped, got {err_p:?}"
    );
    assert!(wait_until(Duration::from_secs(2), || !sys.is_pid_alive(pinned.pid())).await);
    assert!(
        !pinned_stop_ran.load(Ordering::SeqCst),
        "Axiom #5: poisoned Pinned actor MUST NOT run on_stop"
    );

    sys.shutdown(Duration::from_secs(3)).await.unwrap();
}

// ============================================================================
// P1-3: ReplyRecipient::call deadlock detection
// ============================================================================

#[derive(Actor)]
struct RecipDeadlockActor {
    peer: Option<ReplyRecipient<RecipPing, u64>>,
    gate: Arc<Notify>,
}

#[messages]
impl RecipDeadlockActor {
    pub fn set_recip_peer(&mut self, peer: ReplyRecipient<RecipPing, u64>) {
        self.peer = Some(peer);
    }

    #[message(async)]
    pub async fn start_recip_deadlock(&mut self, timeout_ms: u64) -> bool {
        self.gate.notified().await;
        let peer = self.peer.clone().expect("peer set");
        tokio::time::timeout(Duration::from_millis(timeout_ms), peer.call(RecipPing))
            .await
            .is_err()
    }

    pub fn recip_ping(&self) -> u64 {
        7
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn regression_p1_3_reply_recipient_deadlock_detected() {
    let sys = ActorSystem::try_builder("recip_deadlock_node")
        .unwrap()
        .worker_count(2)
        .pinned_shards(1)
        .build();

    let gate = Arc::new(Notify::new());
    let g1 = Arc::clone(&gate);
    let g2 = Arc::clone(&gate);
    let a = sys
        .spawn(
            move || RecipDeadlockActor {
                peer: None,
                gate: Arc::clone(&g1),
            },
            SpawnOptions::new().with_name("recip_a"),
        )
        .await
        .unwrap();
    let b = sys
        .spawn(
            move || RecipDeadlockActor {
                peer: None,
                gate: Arc::clone(&g2),
            },
            SpawnOptions::new().with_name("recip_b"),
        )
        .await
        .unwrap();

    a.call(SetRecipPeer {
        peer: b.reply_recipient::<RecipPing>(),
    })
    .await
    .unwrap();
    b.call(SetRecipPeer {
        peer: a.reply_recipient::<RecipPing>(),
    })
    .await
    .unwrap();

    let t1 = tokio::spawn({
        let p = a.clone();
        async move { p.call_async(StartRecipDeadlock { timeout_ms: 600 }).await }
    });
    let t2 = tokio::spawn({
        let p = b.clone();
        async move { p.call_async(StartRecipDeadlock { timeout_ms: 600 }).await }
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    gate.notify_waiters();

    assert!(
        wait_until(Duration::from_secs(2), || {
            sys.detect_deadlock_cycles().iter().any(|c| {
                c.hops.len() == 2
                    && c.hops.iter().any(|h| h.path.as_deref() == Some("recip_a"))
                    && c.hops.iter().any(|h| h.path.as_deref() == Some("recip_b"))
            })
        })
        .await,
        "ReplyRecipient::call deadlock MUST be recorded in the wait graph"
    );

    let _ = t1.await.unwrap();
    let _ = t2.await.unwrap();
    assert!(
        wait_until(Duration::from_secs(2), || sys.detect_deadlock_cycles().is_empty()).await,
        "wait graph MUST clear once ReplyRecipient::call futures drop"
    );

    sys.shutdown(Duration::from_secs(3)).await.unwrap();
}

// ============================================================================
// P1-8 + P2-3 + P1-9 + P2-6: Inspect Overload, SelfInspect & Web HTTP Security
// ============================================================================

#[derive(Actor)]
#[actor(on_start = Self::on_start_hook, inspect = Self::inspect_state)]
struct GateAndSelfInspectActor {
    sys: ActorSystem,
    self_pid: Option<Pid>,
    gate: Arc<Notify>,
}

impl GateAndSelfInspectActor {
    fn on_start_hook(&mut self, ctx: &mut ActorCtx<'_, Self>) -> Result<(), Infallible> {
        self.self_pid = Some(ctx.pid().clone());
        Ok(())
    }

    fn inspect_state(&self) -> Option<String> {
        Some(String::from(r#"{"ok":true}"#))
    }
}

#[messages]
impl GateAndSelfInspectActor {
    #[message(async)]
    pub async fn hold_gate(&mut self) {
        self.gate.notified().await;
    }

    #[message(async)]
    pub async fn inspect_myself(&mut self) -> String {
        let pid = self.self_pid.clone().expect("self_pid initialized");
        match self.sys.inspect_actor(&pid, Duration::from_secs(5)).await {
            Ok(_) => String::from("unexpected_ok"),
            Err(InspectError::SelfInspect) => String::from("self_inspect"),
            Err(other) => format!("other:{other:?}"),
        }
    }
}

#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn regression_p1_8_p2_3_p1_9_inspect_overload_self_inspect_and_web_security() {
    let sys = ActorSystem::try_builder("security_node")
        .unwrap()
        .worker_count(2)
        .pinned_shards(1)
        .build();

    let gate = Arc::new(Notify::new());
    let gate_c = Arc::clone(&gate);
    let sys_c = sys.clone();
    let actor = sys
        .spawn(
            move || GateAndSelfInspectActor {
                sys: sys_c.clone(),
                self_pid: None,
                gate: Arc::clone(&gate_c),
            },
            SpawnOptions::new().with_name("guard_actor"),
        )
        .await
        .unwrap();

    // P2-3: SelfInspect MUST fast-fail immediately (not wait 5s for timeout!).
    let started = Instant::now();
    let self_res = actor.call_async(InspectMyself).await.unwrap();
    assert_eq!(self_res, "self_inspect");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "SelfInspect must fail immediately without waiting for timeout"
    );

    // Start Web Observer on loopback.
    let web_cfg = WebObserverConfig::new(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0));
    let web = WebObserverServer::start(sys.clone(), web_cfg).await.unwrap();

    // P1-9: POST /api/timing without X-Taozi-Observer: 1 -> 403 Forbidden, state unchanged!
    let (st_csrf, head_csrf, _) = raw_http_exchange(
        web.local_addr(),
        b"POST /api/timing?enabled=true HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        false,
    )
    .await;
    assert_eq!(st_csrf, 403);
    assert!(
        head_csrf.contains("X-Content-Type-Options: nosniff"),
        "responses must set X-Content-Type-Options: nosniff"
    );
    assert!(!sys.diagnostics_timing_enabled());

    // P1-9: DNS-rebinding non-loopback Host header -> 403 Forbidden!
    let (st_host, _, _) = raw_http_exchange(
        web.local_addr(),
        b"GET /api/snapshot HTTP/1.1\r\nHost: evil.example.com\r\nConnection: close\r\n\r\n",
        false,
    )
    .await;
    assert_eq!(st_host, 403);

    // P1-9: Truncated HTTP request (EOF before `\r\n\r\n`) -> 400 Bad Request, state unchanged!
    let (st_trunc, _, _) = raw_http_exchange(
        web.local_addr(),
        b"POST /api/timing?enabled=true HTTP/1.1\r\nHost: localhost\r\nX-Taozi-Observer: 1\r\n",
        true,
    )
    .await;
    assert_eq!(st_trunc, 400);
    assert!(!sys.diagnostics_timing_enabled());

    // P1-9: Malformed request line (missing HTTP version) -> 400 Bad Request!
    let (st_bad_line, _, _) = raw_http_exchange(
        web.local_addr(),
        b"POST /api/timing?enabled=true\r\nHost: localhost\r\nX-Taozi-Observer: 1\r\n\r\n",
        false,
    )
    .await;
    assert_eq!(st_bad_line, 400);
    assert!(!sys.diagnostics_timing_enabled());

    // P1-8: Bound per-actor concurrent pending inspect requests to 16 -> 17th returns Overloaded / 429!
    let hold_task = tokio::spawn({
        let p = actor.clone();
        async move { p.call_async(HoldGate).await }
    });
    assert!(
        wait_until(Duration::from_secs(2), || {
            sys.stats_snapshot()
                .actors
                .iter()
                .any(|a| a.pid == *actor.pid() && a.is_async_busy)
        })
        .await
    );

    let mut pending_inspects = Vec::with_capacity(16);
    for _ in 0..16 {
        let s = sys.clone();
        let pid = actor.pid().clone();
        pending_inspects.push(tokio::spawn(async move {
            s.inspect_actor(&pid, Duration::from_secs(3)).await
        }));
    }
    assert!(
        wait_until(Duration::from_secs(2), || {
            sys.stats_snapshot()
                .actors
                .iter()
                .any(|a| a.pid == *actor.pid() && a.sys_queue_len >= 16)
        })
        .await
    );

    let overflow = sys.inspect_actor(actor.pid(), Duration::from_secs(2)).await;
    assert!(
        matches!(overflow, Err(InspectError::Overloaded)),
        "17th concurrent inspect MUST return Overloaded, got {overflow:?}"
    );

    let req_429 = format!(
        "GET /api/inspect/{} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        actor.pid().id
    );
    let (st_429, _, _) = raw_http_exchange(web.local_addr(), req_429.as_bytes(), false).await;
    assert_eq!(st_429, 429);

    // Release gate -> all 16 inspects complete cleanly and RAII counter returns to 0!
    gate.notify_waiters();
    hold_task.await.unwrap().unwrap();
    for h in pending_inspects {
        assert!(h.await.unwrap().is_ok());
    }

    // Subsequent inspect MUST succeed (proving no counter leak!).
    let post_rep = sys.inspect_actor(actor.pid(), Duration::from_secs(2)).await.unwrap();
    assert_eq!(post_rep.state_json.as_deref(), Some(r#"{"ok":true}"#));

    web.shutdown().await;
    sys.shutdown(Duration::from_secs(3)).await.unwrap();
}

// ============================================================================
// P1-1: `is_timer` accuracy & zero forged `follows_from` from `on_start`
// ============================================================================

#[derive(Clone, Debug)]
struct RecordedTurnSpan {
    is_timer: bool,
    cause_link: u64,
}

#[derive(Default)]
struct TurnFieldVisitor {
    is_timer: Option<bool>,
    cause_link: Option<u64>,
}

impl Visit for TurnFieldVisitor {
    fn record_bool(&mut self, field: &Field, value: bool) {
        if field.name() == "is_timer" {
            self.is_timer = Some(value);
        }
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == "cause_link" {
            self.cause_link = Some(value);
        }
    }

    fn record_debug(&mut self, _field: &Field, _value: &dyn std::fmt::Debug) {}
}

struct TurnRecordLayer {
    recorded: Arc<Mutex<Vec<RecordedTurnSpan>>>,
    follows_from_count: Arc<AtomicU64>,
}

impl<S> Layer<S> for TurnRecordLayer
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &span::Attributes<'_>, _id: &span::Id, _ctx: LayerContext<'_, S>) {
        if attrs.metadata().name() == "taozi.turn" {
            let mut v = TurnFieldVisitor::default();
            attrs.record(&mut v);
            self.recorded.lock().unwrap().push(RecordedTurnSpan {
                is_timer: v.is_timer.unwrap_or(false),
                cause_link: v.cause_link.unwrap_or(0),
            });
        }
    }

    fn on_follows_from(
        &self,
        _span: &span::Id,
        _follows: &span::Id,
        _ctx: LayerContext<'_, S>,
    ) {
        self.follows_from_count.fetch_add(1, Ordering::AcqRel);
    }
}

#[derive(Actor)]
#[actor(on_start = Self::on_start_schedule)]
struct StartTimerActor {
    done: Arc<Notify>,
}

impl StartTimerActor {
    fn on_start_schedule(&mut self, ctx: &mut ActorCtx<'_, Self>) -> Result<(), Infallible> {
        // Scheduled outside any `taozi.turn` span -> `capture_link` MUST return `None`,
        // yet `TurnSpanContext.is_timer` MUST still be `true`!
        let _ = ctx.send_after(Duration::ZERO, FirstTimerTick);
        Ok(())
    }
}

#[messages]
impl StartTimerActor {
    pub fn first_timer_tick(&mut self, ctx: &mut ActorCtx<'_, Self>) {
        // Scheduled INSIDE `taozi.turn` -> genuine `TraceLinkId` captured & linked!
        let _ = ctx.send_after(Duration::ZERO, SecondTimerTick);
    }

    pub fn second_timer_tick(&mut self) {
        self.done.notify_waiters();
    }

    pub fn normal_ping(&self) -> u8 {
        99
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn regression_p1_1_is_timer_and_no_forged_follows_from_from_on_start() {
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let follows_from_count = Arc::new(AtomicU64::new(0));
    tracing::subscriber::set_global_default(Registry::default().with(TurnRecordLayer {
        recorded: Arc::clone(&recorded),
        follows_from_count: Arc::clone(&follows_from_count),
    }))
    .expect("install TurnRecordLayer global subscriber");

    let obs = Arc::new(TracingObserver::new());
    let sys = ActorSystem::try_builder("timer_trace_node")
        .unwrap()
        .worker_count(2)
        .pinned_shards(1)
        .observer_hook(Arc::clone(&obs) as Arc<dyn ObserverHook>)
        .build();

    let done = Arc::new(Notify::new());
    let done_c = Arc::clone(&done);
    let notified = done.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();

    let actor = sys
        .spawn(
            move || StartTimerActor {
                done: Arc::clone(&done_c),
            },
            SpawnOptions::new().with_name("start_timer_actor"),
        )
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(3), notified)
        .await
        .expect("both timer hops must complete");

    assert_eq!(actor.call(NormalPing).await.unwrap(), 99);

    let spans = recorded.lock().unwrap().clone();
    assert_eq!(spans.len(), 3, "expected 2 timer turns + 1 normal turn, got {spans:?}");

    // 1. First timer turn (scheduled in `on_start`, outside any tracing span):
    //    `is_timer == true`, `cause_link == 0` (NO forged synthetic ID!).
    let unlinked_timer_turns = spans.iter().filter(|s| s.is_timer && s.cause_link == 0).count();
    let linked_timer_turns = spans.iter().filter(|s| s.is_timer && s.cause_link != 0).count();
    let normal_turns = spans.iter().filter(|s| !s.is_timer && s.cause_link == 0).count();

    assert_eq!(unlinked_timer_turns, 1, "on_start timer must have is_timer=true, cause_link=0: {spans:?}");
    assert_eq!(linked_timer_turns, 1, "in-turn timer must have is_timer=true, cause_link!=0: {spans:?}");
    assert_eq!(normal_turns, 1, "normal call must have is_timer=false, cause_link=0: {spans:?}");

    let metrics = obs.metrics();
    assert_eq!(metrics.links_captured, 1);
    assert_eq!(metrics.causal_links_attached, 1);
    assert_eq!(follows_from_count.load(Ordering::Acquire), 1);

    sys.shutdown(Duration::from_secs(3)).await.unwrap();
}
