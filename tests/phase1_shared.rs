#![forbid(unsafe_code)]

//! Phase 1 (`L0`) Tier A (`Shared`) end-to-end integration tests & mandatory
//! verification gates (`DESIGN.md` §9):
//! - `send`, `send_wait`, `call`, `call_timeout`, `begin_call` (with cancel & deadline)
//! - `ctx.defer()`, `ctx.try_forward()` (success + lossless ticket restore on `MailboxFull`)
//! - `ctx.request()` (normal, timeout, `cancel_request`), `ctx.pipe()` (normal & cancel)
//! - `ctx.send_after()` via sharded `DelayQueue` (detach & cancel)
//! - `AsyncMessage` checkout driving (normal, rejection, fault, panic poisoning)
//! - `SyncTurnGuard` synchronous self-call interception (`CallError::SelfCall`)
//! - `ActorRef`, `Recipient`, `ReplyRecipient`, `ctx.sender()` lazy materialization
//! - Gate: `current_thread` runtime inline `ctx.spawn_child` zero deadlock
//! - Gate: `Drop` re-entrant `send` zero deadlock
//! - Gate: Panic `Poisoned` skips `on_stop` and passes `state: None` to `on_undelivered`
//! - Blocking-starvation overflow worker verification

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use taozi::prelude::*;
use tokio::sync::oneshot;

// ---------------------------------------------------------------------------
// Counter Actor (sync + async + business reject + fault + panic + defer)
// ---------------------------------------------------------------------------

struct Counter {
    val: i64,
    stopped: Arc<AtomicBool>,
    undelivered_with_state: Arc<AtomicUsize>,
    deferred: Option<ReplyTicket<i64, &'static str>>,
}

impl Counter {
    fn new(stopped: Arc<AtomicBool>, undelivered_with_state: Arc<AtomicUsize>) -> Self {
        Self {
            val: 0,
            stopped,
            undelivered_with_state,
            deferred: None,
        }
    }
}

impl Actor for Counter {
    type Envelope = DynEnvelope<Self>;
    type Fault = &'static str;

    fn on_stop(&mut self, _reason: &StopReason, _ctx: &mut ActorCtx<'_, Self>) {
        self.stopped.store(true, Ordering::Release);
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Inc(i64);
impl Message<Inc> for Counter {
    type Ok = i64;
    type Reject = &'static str;

    fn handle(
        &mut self,
        msg: Inc,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        if msg.0 < 0 {
            return ReplyOutcome::reject("negative_delta");
        }
        self.val += msg.0;
        ReplyOutcome::ok(self.val)
    }

    fn on_undelivered(state: Option<&mut Self>, _msg: Inc, _reason: &StopReason) {
        if let Some(actor) = state {
            actor.undelivered_with_state.fetch_add(1, Ordering::AcqRel);
        }
    }
}

#[derive(Debug)]
struct UndeliveredProbe(Arc<AtomicUsize>, Arc<AtomicUsize>);
impl Message<UndeliveredProbe> for Counter {
    type Ok = ();
    type Reject = Infallible;

    fn handle(
        &mut self,
        _msg: UndeliveredProbe,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        ReplyOutcome::ok(())
    }

    fn on_undelivered(state: Option<&mut Self>, msg: UndeliveredProbe, _reason: &StopReason) {
        if state.is_some() {
            msg.0.fetch_add(1, Ordering::AcqRel);
        } else {
            msg.1.fetch_add(1, Ordering::AcqRel);
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct PanicNow;
impl Message<PanicNow> for Counter {
    type Ok = ();
    type Reject = Infallible;

    fn handle(
        &mut self,
        _msg: PanicNow,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        panic!("intentional actor panic");
    }
}

#[derive(Debug, PartialEq, Eq)]
struct FaultNow;
impl Message<FaultNow> for Counter {
    type Ok = ();
    type Reject = Infallible;

    fn handle(
        &mut self,
        _msg: FaultNow,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        ctx.fail("disk_corrupted")
    }
}

#[derive(Debug, PartialEq, Eq)]
struct DeferReply;
impl Message<DeferReply> for Counter {
    type Ok = i64;
    type Reject = &'static str;

    fn handle(
        &mut self,
        _msg: DeferReply,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        let (out, ticket) = ctx.defer();
        self.deferred = ticket;
        out
    }
}

#[derive(Debug, PartialEq, Eq)]
struct FlushDeferred(i64);
impl Message<FlushDeferred> for Counter {
    type Ok = ();
    type Reject = Infallible;

    fn handle(
        &mut self,
        msg: FlushDeferred,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        if let Some(t) = self.deferred.take() {
            t.reply(self.val + msg.0);
        }
        ReplyOutcome::ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
struct SlowAsyncAdd {
    delta: i64,
    delay: Duration,
    should_panic: bool,
}

impl AsyncMessage<SlowAsyncAdd> for Counter {
    type Ok = i64;
    type Reject = &'static str;

    fn handle_async<'a>(
        &'a mut self,
        msg: SlowAsyncAdd,
        _ctx: &'a mut AsyncContext<Self, Self::Ok, Self::Reject>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = ReplyOutcome<Self::Ok, Self::Reject>> + Send + 'a>,
    > {
        Box::pin(async move {
            tokio::time::sleep(msg.delay).await;
            assert!(!msg.should_panic, "intentional async handler panic");
            if msg.delta < 0 {
                return ReplyOutcome::reject("async_negative");
            }
            self.val += msg.delta;
            ReplyOutcome::ok(self.val)
        })
    }
}

#[tokio::test]
async fn basic_send_call_reject_defer_ref_recipient_and_begin_call() {
    let sys = ActorSystem::try_builder("node_a")
        .unwrap()
        .worker_count(2)
        .build();

    let stopped = Arc::new(AtomicBool::new(false));
    let u_with = Arc::new(AtomicUsize::new(0));
    let (s, uw) = (Arc::clone(&stopped), Arc::clone(&u_with));

    let pid = sys
        .spawn(
            move || Counter::new(Arc::clone(&s), Arc::clone(&uw)),
            SpawnOptions::new().with_name("counters/main"),
        )
        .await
        .unwrap();

    // Sync send + call + business rejection (rejection MUST NOT crash actor!).
    pid.send(Inc(10)).unwrap();
    assert_eq!(pid.call(Inc(5)).await, Ok(15));
    assert_eq!(pid.call(Inc(-1)).await, Err(CallError::Rejected("negative_delta")));
    assert!(pid.is_alive());
    assert_eq!(pid.call(Inc(1)).await, Ok(16));

    // ActorRef dynamic resolution.
    let aref = sys.actor_ref::<Counter>("counters/main").unwrap();
    assert_eq!(aref.call(Inc(4)).await, Ok(20));

    // Polymorphic Recipient & ReplyRecipient.
    let recip = pid.recipient::<Inc>();
    recip.send(Inc(2)).unwrap();
    let reply_recip = pid.reply_recipient::<Inc>();
    assert_eq!(reply_recip.call(Inc(3)).await, Ok(25));

    // Deferred reply via `ctx.defer()`.
    let pid_c = pid.clone();
    let defer_task = tokio::spawn(async move { pid_c.call(DeferReply).await });
    tokio::time::sleep(Duration::from_millis(15)).await;
    pid.send(FlushDeferred(100)).unwrap();
    assert_eq!(defer_task.await.unwrap(), Ok(125));

    // `begin_call` synchronous wire-order admission + completion callback.
    let (tx, rx) = oneshot::channel();
    let _handle = sys
        .begin_call(&aref, Inc(5), Some(Instant::now() + Duration::from_secs(2)), move |comp| {
            let _ = tx.send(comp);
        })
        .unwrap();
    assert_eq!(rx.await.unwrap(), CallCompletion::Ok(30));

    sys.shutdown(Duration::from_secs(2)).await.unwrap();
    assert!(stopped.load(Ordering::Acquire));
    assert_eq!(sys.live_actor_count(), 0);
}

#[tokio::test]
async fn panic_poisoned_skips_on_stop_and_passes_none_to_on_undelivered() {
    let sys = ActorSystem::try_builder("poison_node")
        .unwrap()
        .worker_count(1)
        .build();

    let stopped = Arc::new(AtomicBool::new(false));
    let u_with = Arc::new(AtomicUsize::new(0));
    let u_without = Arc::new(AtomicUsize::new(0));
    let (s, uw) = (Arc::clone(&stopped), Arc::clone(&u_with));

    let pid = sys
        .spawn(
            move || Counter::new(Arc::clone(&s), Arc::clone(&uw)),
            SpawnOptions::new().with_mailbox_capacity(32),
        )
        .await
        .unwrap();

    // Queue PanicNow followed immediately by two one-way UndeliveredProbes and a call.
    // Because worker runs batch, PanicNow aborts mid-batch, BatchGuard returns remaining
    // items, and terminate_poisoned skips `on_stop` & calls `on_undelivered(None, ...)`.
    let call_task = {
        let pid_c = pid.clone();
        pid.send(PanicNow).unwrap();
        pid.send(UndeliveredProbe(Arc::clone(&u_with), Arc::clone(&u_without)))
            .unwrap();
        pid.send(UndeliveredProbe(Arc::clone(&u_with), Arc::clone(&u_without)))
            .unwrap();
        tokio::spawn(async move { pid_c.call(Inc(1)).await })
    };

    let call_res = call_task.await.unwrap();
    assert!(matches!(
        call_res,
        Err(CallError::Failed(CallFailure::ProcessCrashed) | CallError::Send(SendError::Closed(_)))
    ));

    // Wait briefly for termination cleanup.
    for _ in 0..50 {
        if sys.live_actor_count() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    assert_eq!(sys.live_actor_count(), 0);
    // CRITICAL GATE: Poisoned actor MUST skip `on_stop`!
    assert!(!stopped.load(Ordering::Acquire), "Poisoned actor must skip on_stop!");
    // CRITICAL GATE: `on_undelivered` MUST receive `state: None` (never dirty `&mut Self`)!
    assert_eq!(u_with.load(Ordering::Acquire), 0);
    assert_eq!(u_without.load(Ordering::Acquire), 2);

    sys.shutdown(Duration::from_secs(1)).await.unwrap();
}

#[tokio::test]
async fn async_message_checkout_normal_reject_and_panic_poison() {
    let sys = ActorSystem::try_builder("async_node")
        .unwrap()
        .worker_count(2)
        .build();

    let stopped = Arc::new(AtomicBool::new(false));
    let u_with = Arc::new(AtomicUsize::new(0));
    let (s, uw) = (Arc::clone(&stopped), Arc::clone(&u_with));

    let pid = sys
        .spawn(
            move || Counter::new(Arc::clone(&s), Arc::clone(&uw)),
            SpawnOptions::new(),
        )
        .await
        .unwrap();

    // Async call preserves ordering with subsequent sync call!
    let pid1 = pid.clone();
    let async_fut = tokio::spawn(async move {
        pid1.call_async(SlowAsyncAdd {
            delta: 10,
            delay: Duration::from_millis(25),
            should_panic: false,
        })
        .await
    });
    tokio::time::sleep(Duration::from_millis(5)).await;
    let sync_res = pid.call(Inc(5)).await.unwrap();
    assert_eq!(async_fut.await.unwrap(), Ok(10));
    assert_eq!(sync_res, 15);

    // Async business rejection does not kill actor.
    assert_eq!(
        pid.call_async(SlowAsyncAdd {
            delta: -1,
            delay: Duration::from_millis(5),
            should_panic: false,
        })
        .await,
        Err(CallError::Rejected("async_negative"))
    );
    assert!(pid.is_alive());

    // Async handler panic marks Poisoned (skips on_stop) and settles ProcessCrashed!
    let res = pid
        .call_async(SlowAsyncAdd {
            delta: 1,
            delay: Duration::from_millis(5),
            should_panic: true,
        })
        .await;
    assert_eq!(res, Err(CallError::Failed(CallFailure::ProcessCrashed)));

    for _ in 0..50 {
        if sys.live_actor_count() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(!stopped.load(Ordering::Acquire));

    sys.shutdown(Duration::from_secs(1)).await.unwrap();
}

// ---------------------------------------------------------------------------
// Gate: `current_thread` runtime inline `spawn_child`, `SelfCall`, `Drop` re-entrant send
// ---------------------------------------------------------------------------

struct ReentrantDropGuard {
    target: Option<ActorPid<ParentActor>>,
    peer: Option<ActorPid<EchoActor>>,
    dropped: Arc<AtomicBool>,
}

impl Drop for ReentrantDropGuard {
    fn drop(&mut self) {
        // Re-entrant sends inside `Drop` MUST NOT deadlock!
        if let Some(t) = &self.target {
            let _ = t.send(Noop);
        }
        if let Some(p) = &self.peer {
            let _ = p.send(Echo(String::from("from-drop")));
        }
        self.dropped.store(true, Ordering::Release);
    }
}

struct EchoActor {
    seen: Arc<std::sync::Mutex<Vec<String>>>,
    last_sender: Arc<std::sync::Mutex<Option<Addr>>>,
}

impl Actor for EchoActor {
    type Envelope = DynEnvelope<Self>;
    type Fault = Infallible;
}

#[derive(Debug, PartialEq, Eq)]
struct Echo(String);
impl Message<Echo> for EchoActor {
    type Ok = String;
    type Reject = Infallible;

    fn handle(
        &mut self,
        msg: Echo,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        if let Some(sender) = ctx.sender().cloned() {
            *self.last_sender.lock().unwrap() = Some(sender);
        }
        self.seen.lock().unwrap().push(msg.0.clone());
        ReplyOutcome::ok(msg.0)
    }
}

struct ParentActor {
    child: Option<ActorPid<EchoActor>>,
    drop_guard: ReentrantDropGuard,
    seen: Arc<std::sync::Mutex<Vec<String>>>,
    last_sender: Arc<std::sync::Mutex<Option<Addr>>>,
    self_call_detected: Arc<AtomicBool>,
    pipe_val: Arc<AtomicUsize>,
    req_val: Arc<std::sync::Mutex<Option<String>>>,
    timer_hits: Arc<AtomicUsize>,
}

impl Actor for ParentActor {
    type Envelope = DynEnvelope<Self>;
    type Fault = Infallible;

    fn on_start(&mut self, ctx: &mut ActorCtx<'_, Self>) -> Result<(), Self::Fault> {
        self.drop_guard.target = Some(ctx.self_pid());
        let seen = Arc::clone(&self.seen);
        let ls = Arc::clone(&self.last_sender);
        // Inline `spawn_child` inside `on_start` under `current_thread` runtime!
        let child = ctx
            .spawn_child(
                move || EchoActor {
                    seen: Arc::clone(&seen),
                    last_sender: Arc::clone(&ls),
                },
                SpawnOptions::new().with_name("echo_child"),
            )
            .expect("inline spawn_child must succeed under current_thread");
        self.child = Some(child);
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Noop;
impl Message<Noop> for ParentActor {
    type Ok = ();
    type Reject = Infallible;
    fn handle(
        &mut self,
        _msg: Noop,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        ReplyOutcome::ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
struct TestSelfCall;
impl Message<TestSelfCall> for ParentActor {
    type Ok = bool;
    type Reject = Infallible;

    fn handle(
        &mut self,
        _msg: TestSelfCall,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        // Polling `self_pid.call(...)` inside our own turn must immediately return `SelfCall`!
        let me = ctx.self_pid();
        let fut = me.call(Noop);
        let mut boxed = Box::pin(fut);
        let w = std::task::Waker::noop();
        let mut tcx = std::task::Context::from_waker(w);
        let detected = matches!(
            boxed.as_mut().poll(&mut tcx),
            std::task::Poll::Ready(Err(CallError::SelfCall))
        );
        self.self_call_detected.store(detected, Ordering::Release);
        ReplyOutcome::ok(detected)
    }
}

#[derive(Debug, PartialEq, Eq)]
struct ForwardToChild(String);
impl Message<ForwardToChild> for ParentActor {
    type Ok = String;
    type Reject = Infallible;

    fn handle(
        &mut self,
        msg: ForwardToChild,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        let child = self.child.as_ref().unwrap().clone();
        match ctx.try_forward(&child, Echo(msg.0)) {
            Ok(out) => out,
            Err(err) => {
                // If forwarding failed, ticket was losslessly restored so we can still reply!
                ReplyOutcome::ok(format!("fallback:{}", err.into_inner().0))
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct TriggerRequestPipeAndTimer;
impl Message<TriggerRequestPipeAndTimer> for ParentActor {
    type Ok = ();
    type Reject = Infallible;

    fn handle(
        &mut self,
        _msg: TriggerRequestPipeAndTimer,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        let child = self.child.as_ref().unwrap().clone();
        ctx.request(&child, Echo(String::from("via-request")), None, |actor, res, _| {
            *actor.req_val.lock().unwrap() = Some(res.unwrap());
        })
        .unwrap();

        let _ = ctx
            .pipe(
                async {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    42usize
                },
                |actor, val, _| {
                    actor.pipe_val.store(val, Ordering::Release);
                },
            )
            .unwrap();

        // Schedule two timers: one detached (fires), one canceled (does not fire).
        let _detached = ctx.send_after(Duration::from_millis(15), TimerTick).unwrap();
        let canceled = ctx.send_after(Duration::from_millis(20), TimerTick).unwrap();
        assert!(canceled.cancel());

        ReplyOutcome::ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
struct TimerTick;
impl Message<TimerTick> for ParentActor {
    type Ok = ();
    type Reject = Infallible;

    fn handle(
        &mut self,
        _msg: TimerTick,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        self.timer_hits.fetch_add(1, Ordering::AcqRel);
        ReplyOutcome::ok(())
    }
}

#[tokio::test(flavor = "current_thread")]
async fn current_thread_inline_spawn_child_forward_request_pipe_timer_and_reentrant_drop() {
    let sys = ActorSystem::try_builder("single_thread_node")
        .unwrap()
        .worker_count(2)
        .build();

    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let last_sender = Arc::new(std::sync::Mutex::new(None));
    let self_call_detected = Arc::new(AtomicBool::new(false));
    let pipe_val = Arc::new(AtomicUsize::new(0));
    let req_val = Arc::new(std::sync::Mutex::new(None));
    let timer_hits = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicBool::new(false));

    let peer_seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let peer_last_sender = Arc::new(std::sync::Mutex::new(None));
    let ps = Arc::clone(&peer_seen);
    let pls = Arc::clone(&peer_last_sender);
    let independent_peer = sys
        .spawn(
            move || EchoActor {
                seen: Arc::clone(&ps),
                last_sender: Arc::clone(&pls),
            },
            SpawnOptions::new().with_name("independent_peer"),
        )
        .await
        .unwrap();

    let (s, ls, sc, pv, rv, th, dr) = (
        Arc::clone(&seen),
        Arc::clone(&last_sender),
        Arc::clone(&self_call_detected),
        Arc::clone(&pipe_val),
        Arc::clone(&req_val),
        Arc::clone(&timer_hits),
        Arc::clone(&dropped),
    );

    let parent = sys
        .spawn(
            move || ParentActor {
                child: None,
                drop_guard: ReentrantDropGuard {
                    target: None,
                    peer: Some(independent_peer.clone()),
                    dropped: Arc::clone(&dr),
                },
                seen: Arc::clone(&s),
                last_sender: Arc::clone(&ls),
                self_call_detected: Arc::clone(&sc),
                pipe_val: Arc::clone(&pv),
                req_val: Arc::clone(&rv),
                timer_hits: Arc::clone(&th),
            },
            SpawnOptions::new().with_name("engine"),
        )
        .await
        .unwrap();

    // Hierarchical child path automatically became `"engine/echo_child"`!
    let child_ref = sys.actor_ref::<EchoActor>("engine/echo_child").unwrap();
    assert_eq!(child_ref.call(Echo(String::from("direct"))).await, Ok(String::from("direct")));

    // Sync self-call intercepted immediately.
    assert_eq!(parent.call(TestSelfCall).await, Ok(true));
    assert!(self_call_detected.load(Ordering::Acquire));

    // Zero-alloc `ctx.try_forward` forwards reply ticket to child and preserves `ctx.sender()`.
    assert_eq!(
        parent.call(ForwardToChild(String::from("forwarded"))).await,
        Ok(String::from("forwarded"))
    );
    assert_eq!(
        *last_sender.lock().unwrap(),
        Some(Addr::Pid(parent.pid().clone()))
    );

    // Trigger `ctx.request`, `ctx.pipe`, and `ctx.send_after` (detached + canceled).
    parent.call(TriggerRequestPipeAndTimer).await.unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(*req_val.lock().unwrap(), Some(String::from("via-request")));
    assert_eq!(pipe_val.load(Ordering::Acquire), 42);
    assert_eq!(timer_hits.load(Ordering::Acquire), 1);

    // Stop parent: supervised child stops BEFORE parent drops; `ReentrantDropGuard::drop`
    // sends back to parent AND to independent_peer strictly outside all locks -> ZERO deadlock!
    parent.stop();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(dropped.load(Ordering::Acquire));
    assert!(peer_seen.lock().unwrap().iter().any(|m| m == "from-drop"));
    assert!(child_ref.call(Echo(String::from("after-parent-stop"))).await.is_err());

    sys.shutdown(Duration::from_secs(2)).await.unwrap();
}

struct GateSignal {
    entered: AtomicBool,
    release: std::sync::Mutex<bool>,
    cv: std::sync::Condvar,
}

struct ReleaseGuard(Arc<GateSignal>);
impl Drop for ReleaseGuard {
    fn drop(&mut self) {
        *self.0.release.lock().unwrap() = true;
        self.0.cv.notify_all();
    }
}

struct GateActor(Arc<GateSignal>);
impl Actor for GateActor {
    type Envelope = DynEnvelope<Self>;
    type Fault = Infallible;
}

#[derive(Debug, PartialEq, Eq)]
struct BlockOnce;
impl Message<BlockOnce> for GateActor {
    type Ok = ();
    type Reject = Infallible;
    fn handle(
        &mut self,
        _msg: BlockOnce,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        self.0.entered.store(true, Ordering::Release);
        let mut released = self.0.release.lock().unwrap();
        while !*released {
            let (g, res) = self
                .0
                .cv
                .wait_timeout(released, Duration::from_secs(3))
                .unwrap();
            released = g;
            if res.timed_out() {
                break;
            }
        }
        ReplyOutcome::ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Probe(String);
impl Message<Probe> for GateActor {
    type Ok = String;
    type Reject = Infallible;
    fn handle(
        &mut self,
        msg: Probe,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        ReplyOutcome::ok(msg.0)
    }
}

struct Forwarder(ActorPid<GateActor>);
impl Actor for Forwarder {
    type Envelope = DynEnvelope<Self>;
    type Fault = Infallible;
}
impl Message<Probe> for Forwarder {
    type Ok = String;
    type Reject = Infallible;
    fn handle(
        &mut self,
        msg: Probe,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        match ctx.try_forward(&self.0, msg) {
            Ok(out) => out,
            Err(SendError::MailboxFull(m)) => ReplyOutcome::ok(format!("restored:{}", m.0)),
            Err(other) => ReplyOutcome::ok(format!("other:{}", other.into_inner().0)),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn try_forward_losslessly_restores_ticket_on_mailbox_full() {
    let sys = ActorSystem::try_builder("fwd_node")
        .unwrap()
        .worker_count(1)
        .build();

    let sig = Arc::new(GateSignal {
        entered: AtomicBool::new(false),
        release: std::sync::Mutex::new(false),
        cv: std::sync::Condvar::new(),
    });
    let release_guard = ReleaseGuard(Arc::clone(&sig));
    let s_clone = Arc::clone(&sig);
    let gate = sys
        .spawn(
            move || GateActor(Arc::clone(&s_clone)),
            SpawnOptions::new().with_mailbox_capacity(1),
        )
        .await
        .unwrap();
    let gate_clone = gate.clone();
    let fwd = sys
        .spawn(move || Forwarder(gate_clone.clone()), SpawnOptions::new())
        .await
        .unwrap();

    // Occupy `gate`'s turn on worker 0 and wait until `gate` has entered `BlockOnce`.
    gate.send(BlockOnce).unwrap();
    for _ in 0..100 {
        if sig.entered.load(Ordering::Acquire) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(sig.entered.load(Ordering::Acquire));

    // Fill `gate`'s 1-slot mailbox while `BlockOnce` is executing.
    gate.send(Probe(String::from("filling"))).unwrap();

    // Now `gate`'s mailbox is full AND worker 0 is blocked in `BlockOnce`!
    // Overflow worker picks up `fwd`, `try_forward` fails with `MailboxFull`,
    // restores the reply ticket losslessly, and replies `"restored:hello"`!
    let res = fwd.call(Probe(String::from("hello"))).await.unwrap();
    assert_eq!(res, "restored:hello");

    drop(release_guard);
    sys.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn fault_runs_on_stop_and_passes_state_to_on_undelivered() {
    let sys = ActorSystem::try_builder("fault_node")
        .unwrap()
        .worker_count(1)
        .build();

    let stopped = Arc::new(AtomicBool::new(false));
    let u_with = Arc::new(AtomicUsize::new(0));
    let u_without = Arc::new(AtomicUsize::new(0));
    let (s, uw) = (Arc::clone(&stopped), Arc::clone(&u_with));

    let pid = sys
        .spawn(
            move || Counter::new(Arc::clone(&s), Arc::clone(&uw)),
            SpawnOptions::new(),
        )
        .await
        .unwrap();

    pid.send(FaultNow).unwrap();
    pid.send(UndeliveredProbe(Arc::clone(&u_with), Arc::clone(&u_without)))
        .unwrap();

    for _ in 0..50 {
        if sys.live_actor_count() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    assert_eq!(sys.live_actor_count(), 0);
    // Non-panic `Fault` MUST call `on_stop` AND pass `Some(&mut Self)` to `on_undelivered`!
    assert!(stopped.load(Ordering::Acquire));
    assert_eq!(u_with.load(Ordering::Acquire), 1);
    assert_eq!(u_without.load(Ordering::Acquire), 0);

    sys.shutdown(Duration::from_secs(1)).await.unwrap();
}

struct InitFailActor(bool);
impl Actor for InitFailActor {
    type Envelope = DynEnvelope<Self>;
    type Fault = &'static str;

    fn on_start(&mut self, _ctx: &mut ActorCtx<'_, Self>) -> Result<(), Self::Fault> {
        assert!(!self.0, "init_panic");
        Err("init_err")
    }
}

#[tokio::test]
async fn spawn_init_failure_panic_rollback_and_duplicate_path() {
    let sys = ActorSystem::try_builder("init_node")
        .unwrap()
        .worker_count(1)
        .build();

    // `on_start` returning Err rolls back path reservation cleanly.
    let err = sys
        .spawn(|| InitFailActor(false), SpawnOptions::new().with_name("svc/a"))
        .await
        .unwrap_err();
    assert!(matches!(err, SpawnError::InitFailed(_)));

    // `on_start` panicking also rolls back path reservation cleanly.
    let err2 = sys
        .spawn(|| InitFailActor(true), SpawnOptions::new().with_name("svc/a"))
        .await
        .unwrap_err();
    assert!(matches!(err2, SpawnError::InitPanicked(_)));
    assert_eq!(sys.live_actor_count(), 0);

    // Path `"svc/a"` is now free to register; a second live registration rejects DuplicatePath.
    let stopped = Arc::new(AtomicBool::new(false));
    let u_with = Arc::new(AtomicUsize::new(0));
    let (s, uw) = (Arc::clone(&stopped), Arc::clone(&u_with));
    let _live = sys
        .spawn(
            move || Counter::new(Arc::clone(&s), Arc::clone(&uw)),
            SpawnOptions::new().with_name("svc/a"),
        )
        .await
        .unwrap();

    let dup = sys
        .spawn(
            || Counter::new(Arc::new(AtomicBool::new(false)), Arc::new(AtomicUsize::new(0))),
            SpawnOptions::new().with_name("svc/a"),
        )
        .await
        .unwrap_err();
    assert_eq!(dup, SpawnError::DuplicatePath(String::from("svc/a")));

    sys.shutdown(Duration::from_secs(1)).await.unwrap();
}

struct CancelAndQuotaActor {
    hits: Arc<AtomicUsize>,
}
impl Actor for CancelAndQuotaActor {
    type Envelope = DynEnvelope<Self>;
    type Fault = Infallible;
}
#[derive(Debug, PartialEq, Eq)]
struct ImmediateCancelPipe;
impl Message<ImmediateCancelPipe> for CancelAndQuotaActor {
    type Ok = bool;
    type Reject = Infallible;
    fn handle(
        &mut self,
        _msg: ImmediateCancelPipe,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        let id = ctx
            .pipe(
                async {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    1usize
                },
                |actor, v, _| {
                    actor.hits.fetch_add(v, Ordering::AcqRel);
                },
            )
            .unwrap();
        // Cancel immediately before the spawned task even polls!
        ReplyOutcome::ok(ctx.cancel_request(id))
    }
}
#[derive(Debug, PartialEq, Eq)]
struct PanicPipe;
impl Message<PanicPipe> for CancelAndQuotaActor {
    type Ok = Result<(), CapacityError>;
    type Reject = Infallible;
    fn handle(
        &mut self,
        _msg: PanicPipe,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        let res = ctx
            .pipe(
                async {
                    panic!("external future panicked");
                },
                |_, (): (), _| {},
            )
            .map(|_| ());
        ReplyOutcome::ok(res)
    }
}

#[tokio::test]
async fn call_timeout_begin_call_cancel_and_inflight_quota_recovery() {
    let sys = ActorSystem::try_builder("cancel_node")
        .unwrap()
        .worker_count(2)
        .build();

    let counter = sys
        .spawn(
            || Counter::new(Arc::new(AtomicBool::new(false)), Arc::new(AtomicUsize::new(0))),
            SpawnOptions::new(),
        )
        .await
        .unwrap();

    // `call_timeout` expires cleanly on deferred reply.
    let timeout_res = counter
        .call_timeout(DeferReply, Duration::from_millis(15))
        .await;
    assert_eq!(timeout_res, Err(CallError::Timeout));

    // `begin_call` immediate cancel suppresses callback, and deadline produces Timeout.
    let called = Arc::new(AtomicBool::new(false));
    let called_c = Arc::clone(&called);
    let h = sys
        .begin_call(&counter, DeferReply, None, move |_| {
            called_c.store(true, Ordering::Release);
        })
        .unwrap();
    assert!(h.cancel());
    assert!(!h.cancel());
    assert!(h.is_canceled());

    let (tx, rx) = oneshot::channel();
    let _h2 = sys
        .begin_call(
            &counter,
            DeferReply,
            Some(Instant::now() + Duration::from_millis(15)),
            move |c| {
                let _ = tx.send(c);
            },
        )
        .unwrap();
    assert_eq!(rx.await.unwrap(), CallCompletion::Timeout);
    assert!(!called.load(Ordering::Acquire));

    // `ctx.cancel_request` immediate cancel + quota recovery after panicking `pipe` future.
    let hits = Arc::new(AtomicUsize::new(0));
    let h_clone = Arc::clone(&hits);
    let actor = sys
        .spawn(
            move || CancelAndQuotaActor {
                hits: Arc::clone(&h_clone),
            },
            SpawnOptions::new().with_max_inflight_requests(1),
        )
        .await
        .unwrap();

    assert_eq!(actor.call(ImmediateCancelPipe).await, Ok(true));
    assert_eq!(actor.call(PanicPipe).await, Ok(Ok(())));
    tokio::time::sleep(Duration::from_millis(30)).await;
    // Quota slot (limit == 1) MUST have been released by InflightCleanupGuard!
    assert_eq!(actor.call(ImmediateCancelPipe).await, Ok(true));
    assert_eq!(hits.load(Ordering::Acquire), 0);

    sys.shutdown(Duration::from_secs(2)).await.unwrap();
}

struct CrossSysSender {
    target: ActorPid<Counter>,
    done: Option<oneshot::Sender<i64>>,
}

impl Actor for CrossSysSender {
    type Envelope = DynEnvelope<Self>;
    type Fault = Infallible;
}

#[derive(Debug)]
struct FireCrossSys;

impl Message<FireCrossSys> for CrossSysSender {
    type Ok = ();
    type Reject = Infallible;

    fn handle(
        &mut self,
        _msg: FireCrossSys,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        let done = self.done.take();
        let _ = ctx.request(&self.target, Inc(42), Some(Duration::from_secs(2)), move |_, res, _| {
            if let Some(tx) = done {
                let _ = tx.send(res.unwrap());
            }
        });
        ReplyOutcome::ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_system_worker_shard_isolation_and_over_64_workers() {
    // P0-1 regression: Actor on `sys_a` (worker_count = 8) sending to `sys_b`
    // (worker_count = 2) and idle `sys_c` (worker_count = 4) MUST NOT hit OOB
    // shard index or deadlock by pushing into `sys_b`'s `run_next` slot!
    let sys_a = ActorSystem::try_builder("iso_a")
        .unwrap()
        .worker_count(8)
        .build();
    let sys_b = ActorSystem::try_builder("iso_b")
        .unwrap()
        .worker_count(2)
        .build();
    let sys_c = ActorSystem::try_builder("iso_c")
        .unwrap()
        .worker_count(4)
        .build();
    // P0-3 regression: `worker_count = 70` (> 64 multi-word idle/stealable bitmask).
    let sys_wide = ActorSystem::try_builder("iso_wide")
        .unwrap()
        .worker_count(70)
        .build();

    let target_b = sys_b
        .spawn(
            || Counter::new(Arc::new(AtomicBool::new(false)), Arc::new(AtomicUsize::new(0))),
            SpawnOptions::new(),
        )
        .await
        .unwrap();
    let target_c = sys_c
        .spawn(
            || Counter::new(Arc::new(AtomicBool::new(false)), Arc::new(AtomicUsize::new(0))),
            SpawnOptions::new(),
        )
        .await
        .unwrap();
    let target_wide = sys_wide
        .spawn(
            || Counter::new(Arc::new(AtomicBool::new(false)), Arc::new(AtomicUsize::new(0))),
            SpawnOptions::new(),
        )
        .await
        .unwrap();

    // Send 16 cross-system requests from `sys_a` workers to `sys_b` and `sys_c`.
    for i in 0..16 {
        let target = if i % 2 == 0 {
            target_b.clone()
        } else {
            target_c.clone()
        };
        let (tx, rx) = oneshot::channel();
        let tx_cell = std::sync::Mutex::new(Some(tx));
        let sender = sys_a
            .spawn(
                move || CrossSysSender {
                    target: target.clone(),
                    done: tx_cell.lock().unwrap().take(),
                },
                SpawnOptions::new(),
            )
            .await
            .unwrap();
        sender.send(FireCrossSys).unwrap();
        let val = tokio::time::timeout(Duration::from_secs(2), rx)
            .await
            .expect("cross-system request did not deadlock")
            .unwrap();
        assert!(val >= 42);
    }

    // Exercise 70-worker system across 200 calls to cover words 0 and 1.
    for i in 1..=200i64 {
        assert_eq!(target_wide.call(Inc(1)).await, Ok(i));
    }

    sys_a.shutdown(Duration::from_secs(2)).await.unwrap();
    sys_b.shutdown(Duration::from_secs(2)).await.unwrap();
    sys_c.shutdown(Duration::from_secs(2)).await.unwrap();
    sys_wide.shutdown(Duration::from_secs(2)).await.unwrap();
}

struct OnStartBurstActor {
    hits: Arc<AtomicUsize>,
    done: Arc<tokio::sync::Notify>,
}

#[derive(Debug)]
struct BootHit;

impl Actor for OnStartBurstActor {
    type Envelope = DynEnvelope<Self>;
    type Fault = Infallible;

    fn on_start(&mut self, ctx: &mut ActorCtx<'_, Self>) -> Result<(), Self::Fault> {
        let _ = ctx.self_pid().send(BootHit);
        let _ = ctx.send_after(Duration::ZERO, BootHit);
        // Deliberately yield to maximize race pressure between background timer/worker
        // threads and `install_actor` + `finish_startup`.
        std::thread::yield_now();
        Ok(())
    }
}

impl Message<BootHit> for OnStartBurstActor {
    type Ok = ();
    type Reject = Infallible;

    fn handle(
        &mut self,
        _msg: BootHit,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        if self.hits.fetch_add(1, Ordering::AcqRel) + 1 >= 2 {
            self.done.notify_waiters();
        }
        ReplyOutcome::ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn on_start_self_send_and_zero_delay_timer_never_bricks_sched_state() {
    let sys = ActorSystem::try_builder("on_start_race")
        .unwrap()
        .worker_count(4)
        .build();

    for _ in 0..32 {
        let hits = Arc::new(AtomicUsize::new(0));
        let done = Arc::new(tokio::sync::Notify::new());
        let notified = done.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let _pid = sys
            .spawn_actor(OnStartBurstActor {
                hits: Arc::clone(&hits),
                done: Arc::clone(&done),
            })
            .await
            .unwrap();

        tokio::time::timeout(Duration::from_secs(2), notified)
            .await
            .expect("both on_start self_send and zero-delay timer must run");
        assert_eq!(hits.load(Ordering::Acquire), 2);
    }

    sys.shutdown(Duration::from_secs(2)).await.unwrap();
}
