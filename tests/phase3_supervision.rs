#![forbid(unsafe_code)]
#![allow(clippy::too_many_lines, clippy::similar_names)]

//! Phase 3 (`L2.2`) cross-mode supervision integration tests:
//! - Tier A (`Shared`) parent supervising Tier B (`Pinned` `!Send`) child via `FACTORY_SLAB`
//! - Tier B (`Pinned` `!Send`) parent supervising `spawn_child_local` (`!Send` closure capturing `Rc`)
//!   AND Tier A (`Shared`) children
//! - `OneForOne`, `OneForAll` (with dead `Temporary` child removed so siblings never hang!),
//!   `RestForOne`, `Permanent` / `Transient` / `Temporary`
//! - Exact sliding-window restart budget (`VecDeque<Instant>`) & grandparent cascade
//! - `PreserveRef` lossless `ClosedForRefSwap` handoff (for BOTH `Shared` & `Pinned` `!Send`)
//! - Strict reverse-order async shutdown & `Unresponsive` path freeze
//! - 100,000-wide supervision tree reverse shutdown performance (`< 0.5s` in release!)

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::ThreadId;
use std::time::{Duration, Instant};

use taozi::prelude::*;
use taozi::{
    ActorRef, AsyncMessage, CallError, CallFailure, MailboxRestartPolicy, RestartPolicy, ShardId,
    SpawnError, StopReason, Strategy,
};

async fn wait_until<F: Fn() -> bool>(cond: F) {
    for _ in 0..400 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("condition not satisfied within timeout");
}

// ============================================================================
// Common worker actors (Shared & Pinned !Send)
// ============================================================================

#[derive(Debug)]
struct GetInfo;
#[derive(Debug)]
struct CrashPanic;
#[derive(Debug)]
struct CrashFault;
#[derive(Debug)]
struct StopNormally;
#[derive(Debug)]
struct AppendSeq(u32);
#[derive(Debug, PartialEq, Eq)]
struct EchoSeq(u32);
#[derive(Debug)]
struct WaitGateThenPanic(Arc<SyncGate>);

#[derive(Clone, Debug)]
struct SyncGate {
    entered: Arc<AtomicBool>,
    release: Arc<(Mutex<bool>, Condvar)>,
}

impl SyncGate {
    fn new() -> Self {
        Self {
            entered: Arc::new(AtomicBool::new(false)),
            release: Arc::new((Mutex::new(false), Condvar::new())),
        }
    }

    fn wait_here(&self) {
        self.entered.store(true, Ordering::Release);
        let (lock, cv) = &*self.release;
        let mut g = lock.lock().unwrap();
        while !*g {
            g = cv.wait(g).unwrap();
        }
    }

    async fn wait_entered(&self) {
        wait_until(|| self.entered.load(Ordering::Acquire)).await;
    }

    fn open(&self) {
        let (lock, cv) = &*self.release;
        *lock.lock().unwrap() = true;
        cv.notify_all();
    }
}

struct SharedWorker {
    id: u32,
    generation: usize,
    log: Arc<Mutex<Vec<u32>>>,
    stop_order: Arc<Mutex<Vec<u32>>>,
    undelivered: Arc<Mutex<Vec<u32>>>,
}

impl Actor for SharedWorker {
    type Envelope = DynEnvelope<Self>;
    type Fault = String;

    fn on_stop(&mut self, _reason: &StopReason, _ctx: &mut ActorCtx<'_, Self>) {
        self.stop_order.lock().unwrap().push(self.id);
    }
}

impl Message<GetInfo> for SharedWorker {
    type Ok = (Pid, usize, ThreadId);
    type Reject = Infallible;
    fn handle(
        &mut self,
        _msg: GetInfo,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        ReplyOutcome::ok((ctx.pid().clone(), self.generation, std::thread::current().id()))
    }
}

impl Message<CrashPanic> for SharedWorker {
    type Ok = ();
    type Reject = Infallible;
    fn handle(
        &mut self,
        _msg: CrashPanic,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        panic!("shared worker {} panicked", self.id);
    }
}

impl Message<CrashFault> for SharedWorker {
    type Ok = ();
    type Reject = Infallible;
    fn handle(
        &mut self,
        _msg: CrashFault,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        ctx.fail(format!("shared worker {} faulted", self.id))
    }
}

impl Message<StopNormally> for SharedWorker {
    type Ok = ();
    type Reject = Infallible;
    fn handle(
        &mut self,
        _msg: StopNormally,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        ctx.stop();
        ReplyOutcome::ok(())
    }
}

impl Message<AppendSeq> for SharedWorker {
    type Ok = ();
    type Reject = Infallible;
    fn handle(
        &mut self,
        msg: AppendSeq,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        self.log.lock().unwrap().push(msg.0);
        ReplyOutcome::ok(())
    }

    fn on_undelivered(self_state: Option<&mut Self>, msg: AppendSeq, _reason: &StopReason) {
        if let Some(actor) = self_state {
            actor.undelivered.lock().unwrap().push(msg.0);
        }
    }
}

impl Message<EchoSeq> for SharedWorker {
    type Ok = (u32, usize);
    type Reject = Infallible;
    fn handle(
        &mut self,
        msg: EchoSeq,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        self.log.lock().unwrap().push(msg.0);
        ReplyOutcome::ok((msg.0, self.generation))
    }
}

impl Message<WaitGateThenPanic> for SharedWorker {
    type Ok = ();
    type Reject = Infallible;
    fn handle(
        &mut self,
        msg: WaitGateThenPanic,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        msg.0.wait_here();
        panic!("gate panic");
    }
}

/// `!Send` Tier B worker holding `Rc<RefCell<usize>>`.
struct PinnedWorker {
    id: u32,
    generation: usize,
    local_rc: Rc<RefCell<usize>>,
    log: Arc<Mutex<Vec<u32>>>,
    stop_order: Arc<Mutex<Vec<u32>>>,
}

impl Actor for PinnedWorker {
    type Envelope = DynEnvelope<Self>;
    type Fault = String;

    fn on_stop(&mut self, _reason: &StopReason, _ctx: &mut ActorCtx<'_, Self>) {
        self.stop_order.lock().unwrap().push(self.id);
    }
}

impl Message<GetInfo> for PinnedWorker {
    type Ok = (Pid, usize, ThreadId, usize);
    type Reject = Infallible;
    fn handle(
        &mut self,
        _msg: GetInfo,
        ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        ReplyOutcome::ok((
            ctx.pid().clone(),
            self.generation,
            std::thread::current().id(),
            *self.local_rc.borrow(),
        ))
    }
}

impl Message<CrashPanic> for PinnedWorker {
    type Ok = ();
    type Reject = Infallible;
    fn handle(
        &mut self,
        _msg: CrashPanic,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        panic!("pinned worker {} panicked", self.id);
    }
}

impl Message<AppendSeq> for PinnedWorker {
    type Ok = ();
    type Reject = Infallible;
    fn handle(
        &mut self,
        msg: AppendSeq,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        self.log.lock().unwrap().push(msg.0);
        ReplyOutcome::ok(())
    }
}

impl Message<EchoSeq> for PinnedWorker {
    type Ok = (u32, usize);
    type Reject = Infallible;
    fn handle(
        &mut self,
        msg: EchoSeq,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        self.log.lock().unwrap().push(msg.0);
        ReplyOutcome::ok((msg.0, self.generation))
    }
}

impl Message<WaitGateThenPanic> for PinnedWorker {
    type Ok = ();
    type Reject = Infallible;
    fn handle(
        &mut self,
        msg: WaitGateThenPanic,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        msg.0.wait_here();
        panic!("pinned gate panic");
    }
}

// ============================================================================
// Test 1: Cross-mode supervision (Shared->Pinned, Pinned->LocalRc + Shared)
// ============================================================================

struct SharedParentOfPinned {
    pinned_gen: Arc<AtomicUsize>,
    pinned_pid: Arc<Mutex<Option<ActorPid<PinnedWorker>>>>,
}

impl Actor for SharedParentOfPinned {
    type Envelope = DynEnvelope<Self>;
    type Fault = Infallible;

    fn on_start(&mut self, ctx: &mut ActorCtx<'_, Self>) -> Result<(), Self::Fault> {
        let gen_counter = Arc::clone(&self.pinned_gen);
        let child = ctx
            .spawn_child_pinned(
                ShardId(0),
                move || {
                    let g = gen_counter.fetch_add(1, Ordering::AcqRel) + 1;
                    PinnedWorker {
                        id: 1,
                        generation: g,
                        local_rc: Rc::new(RefCell::new(g * 10)),
                        log: Arc::new(Mutex::new(Vec::new())),
                        stop_order: Arc::new(Mutex::new(Vec::new())),
                    }
                },
                SpawnOptions::new().with_name("pinned_worker"),
            )
            .expect("spawn_child_pinned must succeed");
        *self.pinned_pid.lock().unwrap() = Some(child);
        Ok(())
    }
}

struct PinnedParentMixed {
    shared_rc: Rc<RefCell<usize>>,
    shared_gen: Arc<AtomicUsize>,
}

impl Actor for PinnedParentMixed {
    type Envelope = DynEnvelope<Self>;
    type Fault = Infallible;

    fn on_start(&mut self, ctx: &mut ActorCtx<'_, Self>) -> Result<(), Self::Fault> {
        // 1. `!Send` local child capturing `Rc<RefCell<usize>>` directly!
        let rc_capture = Rc::clone(&self.shared_rc);
        let _local_child = ctx
            .spawn_child_local(
                move || {
                    *rc_capture.borrow_mut() += 1;
                    let g = *rc_capture.borrow();
                    PinnedWorker {
                        id: 10,
                        generation: g,
                        local_rc: Rc::clone(&rc_capture),
                        log: Arc::new(Mutex::new(Vec::new())),
                        stop_order: Arc::new(Mutex::new(Vec::new())),
                    }
                },
                SpawnOptions::new().with_name("local_rc"),
            )
            .expect("spawn_child_local must succeed");

        // 2. Tier A (`Shared`) child supervised by Tier B (`Pinned`) parent!
        let sgen = Arc::clone(&self.shared_gen);
        let _shared_child = ctx
            .spawn_child(
                move || {
                    let g = sgen.fetch_add(1, Ordering::AcqRel) + 1;
                    SharedWorker {
                        id: 20,
                        generation: g,
                        log: Arc::new(Mutex::new(Vec::new())),
                        stop_order: Arc::new(Mutex::new(Vec::new())),
                        undelivered: Arc::new(Mutex::new(Vec::new())),
                    }
                },
                SpawnOptions::new().with_name("shared_sub"),
            )
            .expect("Pinned parent spawn_child(Shared) must succeed");
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_mode_supervision_restarts_pinned_factory_slab_and_local_rc_in_place() {
    let sys = ActorSystem::try_builder("sup_cross_mode")
        .unwrap()
        .pinned_shards(2)
        .build();

    // --- 1. Tier A (Shared) supervising Tier B (Pinned !Send) ---
    let pinned_gen = Arc::new(AtomicUsize::new(0));
    let pinned_pid_slot = Arc::new(Mutex::new(None));
    let pg_c = Arc::clone(&pinned_gen);
    let pp_c = Arc::clone(&pinned_pid_slot);
    let _shared_parent = sys
        .spawn(
            move || SharedParentOfPinned {
                pinned_gen: Arc::clone(&pg_c),
                pinned_pid: Arc::clone(&pp_c),
            },
            SpawnOptions::new().with_name("sup_a"),
        )
        .await
        .unwrap();

    let old_pid = pinned_pid_slot.lock().unwrap().clone().unwrap();
    // `ActorPid` returned by `spawn_child_pinned` buffers messages immediately even
    // before the target pinned core finishes `on_start`!
    let (pid1, gen1, tid1, rc1) = old_pid.call(GetInfo).await.unwrap();
    assert_eq!(gen1, 1);
    assert_eq!(rc1, 10);
    assert_eq!(pid1.shard, Some(ShardId(0)));
    assert_eq!(old_pid.pid(), &pid1);

    let worker_ref: ActorRef<PinnedWorker> = sys.actor_ref("sup_a/pinned_worker").unwrap();
    assert_eq!(worker_ref.call(GetInfo).await.unwrap().0, pid1);

    // Crash the `!Send` pinned child -> supervisor restarts it in-place on ShardId(0) via FACTORY_SLAB!
    worker_ref.send(CrashPanic).unwrap();
    let (pid2, gen2, tid2, rc2) = loop {
        if let Ok(info) = worker_ref.call(GetInfo).await
            && info.1 == 2
        {
            break info;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    assert_eq!(gen2, 2);
    assert_eq!(rc2, 20);
    assert_ne!(pid2, pid1);
    assert_eq!(tid2, tid1, "restarted pinned child must stay on exact same pinned OS thread");
    assert!(matches!(
        old_pid.send(CrashPanic),
        Err(taozi::SendError::Closed(_))
    ));

    // --- 2. Tier B (Pinned !Send) supervising `spawn_child_local` (`Rc`) AND `Shared` ---
    let shared_gen = Arc::new(AtomicUsize::new(0));
    let sg_c = Arc::clone(&shared_gen);
    let _pinned_parent = sys
        .spawn_pinned(
            ShardId(1),
            move || PinnedParentMixed {
                shared_rc: Rc::new(RefCell::new(0)),
                shared_gen: Arc::clone(&sg_c),
            },
            SpawnOptions::new().with_name("sup_b"),
        )
        .await
        .unwrap();

    let local_ref: ActorRef<PinnedWorker> = sys.actor_ref("sup_b/local_rc").unwrap();
    let shared_ref: ActorRef<SharedWorker> = sys.actor_ref("sup_b/shared_sub").unwrap();

    let (lpid1, lgen1, ltid1, lrc1) = local_ref.call(GetInfo).await.unwrap();
    assert_eq!((lgen1, lrc1), (1, 1));
    let (spid1, sgen1, _) = shared_ref.call(GetInfo).await.unwrap();
    assert_eq!(sgen1, 1);

    // Crash both children!
    local_ref.send(CrashPanic).unwrap();
    shared_ref.send(CrashPanic).unwrap();

    // Verify `local_rc` restarted using the EXACT same `!Send` `Rc<RefCell<usize>>` on the same thread!
    let (lpid2, lgen2, ltid2, lrc2) = loop {
        if let Ok(info) = local_ref.call(GetInfo).await
            && info.1 == 2
        {
            break info;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    assert_ne!(lpid2, lpid1);
    assert_eq!(lgen2, 2);
    assert_eq!(lrc2, 2, "restarted spawn_child_local must reuse parent's !Send Rc closure");
    assert_eq!(ltid2, ltid1);

    let (spid2, sgen2, _) = loop {
        if let Ok(info) = shared_ref.call(GetInfo).await
            && info.1 == 2
        {
            break info;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    assert_ne!(spid2, spid1);
    assert_eq!(sgen2, 2);

    sys.shutdown(Duration::from_secs(2)).await.unwrap();
}

// ============================================================================
// Test 2: Strategies (OneForOne, OneForAll + Temporary, RestForOne, Transient)
// ============================================================================

struct StrategySup {
    strategy: Strategy,
    specs: Vec<(&'static str, u32, RestartPolicy, Arc<AtomicUsize>)>,
    stop_order: Arc<Mutex<Vec<u32>>>,
}

impl Actor for StrategySup {
    type Envelope = DynEnvelope<Self>;
    type Fault = Infallible;

    fn on_start(&mut self, ctx: &mut ActorCtx<'_, Self>) -> Result<(), Self::Fault> {
        ctx.set_strategy(self.strategy, 10, Duration::from_secs(10));
        for (name, id, policy, gen_counter) in &self.specs {
            let gc = Arc::clone(gen_counter);
            let so = Arc::clone(&self.stop_order);
            let cid = *id;
            ctx.spawn_child(
                move || {
                    let g = gc.fetch_add(1, Ordering::AcqRel) + 1;
                    SharedWorker {
                        id: cid,
                        generation: g,
                        log: Arc::new(Mutex::new(Vec::new())),
                        stop_order: Arc::clone(&so),
                        undelivered: Arc::new(Mutex::new(Vec::new())),
                    }
                },
                SpawnOptions::new()
                    .with_name(*name)
                    .with_restart_policy(*policy),
            )
            .expect("spawn child");
        }
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn strategies_one_for_one_one_for_all_with_temporary_rest_for_one_and_transient() {
    let sys = ActorSystem::try_builder("sup_strategies").unwrap().build();

    // --- A. OneForOne ---
    let g0 = Arc::new(AtomicUsize::new(0));
    let g1 = Arc::new(AtomicUsize::new(0));
    let _s1 = sys
        .spawn(
            {
                let (g0, g1) = (Arc::clone(&g0), Arc::clone(&g1));
                move || StrategySup {
                    strategy: Strategy::OneForOne,
                    specs: vec![
                        ("c0", 0, RestartPolicy::Permanent, Arc::clone(&g0)),
                        ("c1", 1, RestartPolicy::Permanent, Arc::clone(&g1)),
                    ],
                    stop_order: Arc::new(Mutex::new(Vec::new())),
                }
            },
            SpawnOptions::new().with_name("ofo"),
        )
        .await
        .unwrap();

    let c0: ActorRef<SharedWorker> = sys.actor_ref("ofo/c0").unwrap();
    let c1: ActorRef<SharedWorker> = sys.actor_ref("ofo/c1").unwrap();
    let (c0_pid1, _, _) = c0.call(GetInfo).await.unwrap();
    let (c1_pid1, _, _) = c1.call(GetInfo).await.unwrap();
    c0.send(CrashPanic).unwrap();
    let (c0_pid2, c0_gen2, _) = loop {
        if let Ok(info) = c0.call(GetInfo).await
            && info.1 == 2
        {
            break info;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    let (c1_pid2, c1_gen2, _) = c1.call(GetInfo).await.unwrap();
    assert_ne!(c0_pid2, c0_pid1);
    assert_eq!(c0_gen2, 2);
    assert_eq!(c1_pid2, c1_pid1, "OneForOne must not restart unaffected sibling");
    assert_eq!(c1_gen2, 1);

    // --- B. OneForAll + dead Temporary child (DESIGN.md §9 gate #2!) ---
    let oa0 = Arc::new(AtomicUsize::new(0));
    let oa1 = Arc::new(AtomicUsize::new(0));
    let oa2 = Arc::new(AtomicUsize::new(0));
    let oa_stops = Arc::new(Mutex::new(Vec::new()));
    let _s2 = sys
        .spawn(
            {
                let (oa0, oa1, oa2, oa_stops) = (
                    Arc::clone(&oa0),
                    Arc::clone(&oa1),
                    Arc::clone(&oa2),
                    Arc::clone(&oa_stops),
                );
                move || StrategySup {
                    strategy: Strategy::OneForAll,
                    specs: vec![
                        ("c0", 0, RestartPolicy::Permanent, Arc::clone(&oa0)),
                        ("c1_temp", 1, RestartPolicy::Temporary, Arc::clone(&oa1)),
                        ("c2", 2, RestartPolicy::Permanent, Arc::clone(&oa2)),
                    ],
                    stop_order: Arc::clone(&oa_stops),
                }
            },
            SpawnOptions::new().with_name("ofa"),
        )
        .await
        .unwrap();

    let ofa_c0: ActorRef<SharedWorker> = sys.actor_ref("ofa/c0").unwrap();
    let ofa_c1: ActorRef<SharedWorker> = sys.actor_ref("ofa/c1_temp").unwrap();
    let ofa_c2: ActorRef<SharedWorker> = sys.actor_ref("ofa/c2").unwrap();

    // First, Temporary child `c1_temp` exits -> immediately removed from child list!
    ofa_c1.send(CrashPanic).unwrap();
    wait_until(|| matches!(ofa_c1.send(StopNormally), Err(taozi::SendError::NotFound(_)))).await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(oa1.load(Ordering::Acquire), 1, "Temporary child must never restart");

    // Next, `c0` crashes -> OneForAll stops `c2` (NOT hanging on dead `c1_temp`!) and restarts `[c0, c2]`!
    ofa_c0.send(CrashPanic).unwrap();
    let ofa_c0_gen2 = loop {
        if let Ok(info) = ofa_c0.call(GetInfo).await
            && info.1 == 2
        {
            break info.1;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    let ofa_c2_gen2 = loop {
        if let Ok(info) = ofa_c2.call(GetInfo).await
            && info.1 == 2
        {
            break info.1;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    assert_eq!(oa1.load(Ordering::Acquire), 1, "Temporary child must remain removed");
    assert_eq!(ofa_c0_gen2, 2);
    assert_eq!(ofa_c2_gen2, 2);

    // --- C. RestForOne + Transient ---
    let rf0 = Arc::new(AtomicUsize::new(0));
    let rf1 = Arc::new(AtomicUsize::new(0));
    let rf2 = Arc::new(AtomicUsize::new(0));
    let rf3 = Arc::new(AtomicUsize::new(0));
    let _s3 = sys
        .spawn(
            {
                let (rf0, rf1, rf2, rf3) = (
                    Arc::clone(&rf0),
                    Arc::clone(&rf1),
                    Arc::clone(&rf2),
                    Arc::clone(&rf3),
                );
                move || StrategySup {
                    strategy: Strategy::RestForOne,
                    specs: vec![
                        ("c0", 0, RestartPolicy::Permanent, Arc::clone(&rf0)),
                        ("c1", 1, RestartPolicy::Transient, Arc::clone(&rf1)),
                        ("c2", 2, RestartPolicy::Permanent, Arc::clone(&rf2)),
                        ("c3_trans", 3, RestartPolicy::Transient, Arc::clone(&rf3)),
                    ],
                    stop_order: Arc::new(Mutex::new(Vec::new())),
                }
            },
            SpawnOptions::new().with_name("rfo"),
        )
        .await
        .unwrap();

    let r0: ActorRef<SharedWorker> = sys.actor_ref("rfo/c0").unwrap();
    let r1: ActorRef<SharedWorker> = sys.actor_ref("rfo/c1").unwrap();
    let r2: ActorRef<SharedWorker> = sys.actor_ref("rfo/c2").unwrap();
    let r3: ActorRef<SharedWorker> = sys.actor_ref("rfo/c3_trans").unwrap();

    // `c3_trans` (Transient) stops Normally -> NOT restarted, removed cleanly!
    r3.send(StopNormally).unwrap();
    wait_until(|| matches!(r3.send(StopNormally), Err(taozi::SendError::NotFound(_)))).await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(rf3.load(Ordering::Acquire), 1);

    // `c1` (Transient) Faults -> RestForOne keeps `c0` untouched, restarts `[c1, c2]`!
    let (r0_pid_before, _, _) = r0.call(GetInfo).await.unwrap();
    r1.send(CrashFault).unwrap();
    loop {
        if let Ok(i1) = r1.call(GetInfo).await
            && let Ok(i2) = r2.call(GetInfo).await
            && i1.1 == 2
            && i2.1 == 2
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(r0.call(GetInfo).await.unwrap().0, r0_pid_before);
    assert_eq!(rf0.load(Ordering::Acquire), 1);
    assert_eq!(rf3.load(Ordering::Acquire), 1);

    sys.shutdown(Duration::from_secs(2)).await.unwrap();
}

// ============================================================================
// Test 3: Exact sliding-window restart budget & grandparent escalation
// ============================================================================

struct MidSupervisor {
    child_gen: Arc<AtomicUsize>,
    parent_stop_reason: Arc<Mutex<Option<StopReason>>>,
}

impl Actor for MidSupervisor {
    type Envelope = DynEnvelope<Self>;
    type Fault = Infallible;

    fn on_start(&mut self, ctx: &mut ActorCtx<'_, Self>) -> Result<(), Self::Fault> {
        // Exact budget: at most 2 restarts inside a 150ms sliding window!
        ctx.set_strategy(Strategy::OneForOne, 2, Duration::from_millis(150));
        let cg = Arc::clone(&self.child_gen);
        ctx.spawn_child(
            move || {
                let g = cg.fetch_add(1, Ordering::AcqRel) + 1;
                SharedWorker {
                    id: 99,
                    generation: g,
                    log: Arc::new(Mutex::new(Vec::new())),
                    stop_order: Arc::new(Mutex::new(Vec::new())),
                    undelivered: Arc::new(Mutex::new(Vec::new())),
                }
            },
            SpawnOptions::new().with_name("leaf"),
        )
        .expect("spawn leaf");
        Ok(())
    }

    fn on_stop(&mut self, reason: &StopReason, _ctx: &mut ActorCtx<'_, Self>) {
        *self.parent_stop_reason.lock().unwrap() = Some(reason.clone());
    }
}

struct GrandSupervisor {
    parent_gen: Arc<AtomicUsize>,
    child_gen: Arc<AtomicUsize>,
    parent_stop_reason: Arc<Mutex<Option<StopReason>>>,
}

impl Actor for GrandSupervisor {
    type Envelope = DynEnvelope<Self>;
    type Fault = Infallible;

    fn on_start(&mut self, ctx: &mut ActorCtx<'_, Self>) -> Result<(), Self::Fault> {
        ctx.set_strategy(Strategy::OneForOne, 5, Duration::from_secs(10));
        let (pg, cg, sr) = (
            Arc::clone(&self.parent_gen),
            Arc::clone(&self.child_gen),
            Arc::clone(&self.parent_stop_reason),
        );
        ctx.spawn_child(
            move || {
                pg.fetch_add(1, Ordering::AcqRel);
                MidSupervisor {
                    child_gen: Arc::clone(&cg),
                    parent_stop_reason: Arc::clone(&sr),
                }
            },
            SpawnOptions::new()
                .with_name("mid")
                .with_restart_policy(RestartPolicy::Transient),
        )
        .expect("spawn mid");
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exact_sliding_window_budget_and_grandparent_cascade() {
    let sys = ActorSystem::try_builder("sup_budget").unwrap().build();

    let parent_gen = Arc::new(AtomicUsize::new(0));
    let child_gen = Arc::new(AtomicUsize::new(0));
    let parent_stop_reason = Arc::new(Mutex::new(None));

    let _grand = sys
        .spawn(
            {
                let (pg, cg, sr) = (
                    Arc::clone(&parent_gen),
                    Arc::clone(&child_gen),
                    Arc::clone(&parent_stop_reason),
                );
                move || GrandSupervisor {
                    parent_gen: Arc::clone(&pg),
                    child_gen: Arc::clone(&cg),
                    parent_stop_reason: Arc::clone(&sr),
                }
            },
            SpawnOptions::new().with_name("grand"),
        )
        .await
        .unwrap();

    let leaf: ActorRef<SharedWorker> = sys.actor_ref("grand/mid/leaf").unwrap();
    assert_eq!(parent_gen.load(Ordering::Acquire), 1);
    assert_eq!(leaf.call(GetInfo).await.unwrap().1, 1);

    // Crash 1 & 2 inside 150ms window -> BOTH allowed!
    leaf.send(CrashPanic).unwrap();
    loop {
        if let Ok(info) = leaf.call(GetInfo).await
            && info.1 == 2
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    leaf.send(CrashPanic).unwrap();
    loop {
        if let Ok(info) = leaf.call(GetInfo).await
            && info.1 == 3
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(parent_gen.load(Ordering::Acquire), 1);

    // Wait 190ms (> 150ms sliding window) -> old timestamps expire!
    tokio::time::sleep(Duration::from_millis(190)).await;

    // Crash 3 & 4 inside new window -> BOTH allowed!
    leaf.send(CrashPanic).unwrap();
    loop {
        if let Ok(info) = leaf.call(GetInfo).await
            && info.1 == 4
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    leaf.send(CrashPanic).unwrap();
    loop {
        if let Ok(info) = leaf.call(GetInfo).await
            && info.1 == 5
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(parent_gen.load(Ordering::Acquire), 1);

    // Crash 5 immediately inside the same 150ms window (3rd restart in window > max_restarts=2)!
    // MidSupervisor stops with `MaxRestartsExceeded` -> GrandSupervisor restarts MidSupervisor (gen 2) + fresh leaf (gen 6)!
    leaf.send(CrashPanic).unwrap();
    let gen6 = loop {
        if let Ok(info) = leaf.call(GetInfo).await
            && info.1 == 6
        {
            break info.1;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    assert_eq!(parent_gen.load(Ordering::Acquire), 2);
    assert_eq!(
        *parent_stop_reason.lock().unwrap(),
        Some(StopReason::MaxRestartsExceeded)
    );
    assert_eq!(gen6, 6);

    sys.shutdown(Duration::from_secs(2)).await.unwrap();
}

// ============================================================================
// Test 4: `PreserveRef` lossless handoff (`ClosedForRefSwap`) for Shared & Pinned
// ============================================================================

struct PreserveSup {
    shared_gen: Arc<AtomicUsize>,
    shared_log: Arc<Mutex<Vec<u32>>>,
    shared_pid: Arc<Mutex<Option<ActorPid<SharedWorker>>>>,
    pinned_gen: Arc<AtomicUsize>,
    pinned_log: Arc<Mutex<Vec<u32>>>,
    pinned_pid: Arc<Mutex<Option<ActorPid<PinnedWorker>>>>,
}

impl Actor for PreserveSup {
    type Envelope = DynEnvelope<Self>;
    type Fault = Infallible;

    fn on_start(&mut self, ctx: &mut ActorCtx<'_, Self>) -> Result<(), Self::Fault> {
        let (sg, sl) = (Arc::clone(&self.shared_gen), Arc::clone(&self.shared_log));
        let sp = ctx
            .spawn_child(
                move || {
                    let g = sg.fetch_add(1, Ordering::AcqRel) + 1;
                    SharedWorker {
                        id: 1,
                        generation: g,
                        log: Arc::clone(&sl),
                        stop_order: Arc::new(Mutex::new(Vec::new())),
                        undelivered: Arc::new(Mutex::new(Vec::new())),
                    }
                },
                SpawnOptions::new()
                    .with_name("pshared")
                    .with_mailbox_restart_policy(MailboxRestartPolicy::PreserveRef),
            )
            .expect("spawn preserve shared");
        *self.shared_pid.lock().unwrap() = Some(sp);

        let (pg, pl) = (Arc::clone(&self.pinned_gen), Arc::clone(&self.pinned_log));
        let pp = ctx
            .spawn_child_pinned(
                ShardId(0),
                move || {
                    let g = pg.fetch_add(1, Ordering::AcqRel) + 1;
                    PinnedWorker {
                        id: 2,
                        generation: g,
                        local_rc: Rc::new(RefCell::new(g)),
                        log: Arc::clone(&pl),
                        stop_order: Arc::new(Mutex::new(Vec::new())),
                    }
                },
                SpawnOptions::new()
                    .with_name("ppinned")
                    .with_mailbox_restart_policy(MailboxRestartPolicy::PreserveRef),
            )
            .expect("spawn preserve pinned");
        *self.pinned_pid.lock().unwrap() = Some(pp);
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn preserve_ref_lossless_handoff_fifo_for_shared_and_pinned() {
    let sys = ActorSystem::try_builder("sup_preserve")
        .unwrap()
        .pinned_shards(2)
        .build();

    let sgen = Arc::new(AtomicUsize::new(0));
    let slog = Arc::new(Mutex::new(Vec::new()));
    let spid = Arc::new(Mutex::new(None));
    let pgen = Arc::new(AtomicUsize::new(0));
    let plog = Arc::new(Mutex::new(Vec::new()));
    let ppid = Arc::new(Mutex::new(None));

    let _sup = sys
        .spawn(
            {
                let (sgen, slog, spid, pgen, plog, ppid) = (
                    Arc::clone(&sgen),
                    Arc::clone(&slog),
                    Arc::clone(&spid),
                    Arc::clone(&pgen),
                    Arc::clone(&plog),
                    Arc::clone(&ppid),
                );
                move || PreserveSup {
                    shared_gen: Arc::clone(&sgen),
                    shared_log: Arc::clone(&slog),
                    shared_pid: Arc::clone(&spid),
                    pinned_gen: Arc::clone(&pgen),
                    pinned_log: Arc::clone(&plog),
                    pinned_pid: Arc::clone(&ppid),
                }
            },
            SpawnOptions::new().with_name("psup"),
        )
        .await
        .unwrap();

    // --- 1. Tier A (Shared) PreserveRef ---
    let sref: ActorRef<SharedWorker> = sys.actor_ref("psup/pshared").unwrap();
    let old_spid = spid.lock().unwrap().clone().unwrap();
    assert_eq!(sref.call(GetInfo).await.unwrap().1, 1);

    let sgate = Arc::new(SyncGate::new());
    sref.send(WaitGateThenPanic(Arc::clone(&sgate))).unwrap();
    sgate.wait_entered().await;

    // Queue mixed `ActorRef` sends/calls AND `ActorPid` sends while incarnation 1 is blocked before panicking!
    sref.send(AppendSeq(1)).unwrap();
    old_spid.send(AppendSeq(999)).unwrap(); // via_ref == false -> MUST NOT transfer!
    let call_s2 = tokio::spawn({
        let sref = sref.clone();
        async move { sref.call(EchoSeq(2)).await }
    });
    tokio::time::sleep(Duration::from_millis(15)).await;
    sref.send(AppendSeq(3)).unwrap();

    // Release gate -> incarnation 1 panics -> seals `ClosedForRefSwap` -> transfers `[1, 2, 3]` FIFO to gen 2!
    sgate.open();
    assert_eq!(call_s2.await.unwrap(), Ok((2, 2)));
    assert_eq!(sref.call(EchoSeq(4)).await, Ok((4, 2)));
    assert_eq!(*slog.lock().unwrap(), vec![1, 2, 3, 4]);

    // --- 2. Tier B (Pinned !Send) PreserveRef ---
    let pref: ActorRef<PinnedWorker> = sys.actor_ref("psup/ppinned").unwrap();
    let old_ppid = ppid.lock().unwrap().clone().unwrap();
    assert_eq!(pref.call(GetInfo).await.unwrap().1, 1);

    let pgate = Arc::new(SyncGate::new());
    pref.send(WaitGateThenPanic(Arc::clone(&pgate))).unwrap();
    pgate.wait_entered().await;

    pref.send(AppendSeq(10)).unwrap();
    old_ppid.send(AppendSeq(888)).unwrap(); // via_ref == false -> MUST NOT transfer!
    let call_p20 = tokio::spawn({
        let pref = pref.clone();
        async move { pref.call(EchoSeq(20)).await }
    });
    tokio::time::sleep(Duration::from_millis(15)).await;
    pref.send(AppendSeq(30)).unwrap();

    pgate.open();
    assert_eq!(call_p20.await.unwrap(), Ok((20, 2)));
    assert_eq!(pref.call(EchoSeq(40)).await, Ok((40, 2)));
    assert_eq!(*plog.lock().unwrap(), vec![10, 20, 30, 40]);

    sys.shutdown(Duration::from_secs(2)).await.unwrap();
}

// ============================================================================
// Test 5: Strict reverse-order async shutdown & `Unresponsive` path freeze
// ============================================================================

struct OrderedSup {
    stop_order: Arc<Mutex<Vec<u32>>>,
    parent_id: u32,
    is_pinned: bool,
}

impl Actor for OrderedSup {
    type Envelope = DynEnvelope<Self>;
    type Fault = Infallible;

    fn on_start(&mut self, ctx: &mut ActorCtx<'_, Self>) -> Result<(), Self::Fault> {
        for i in 0..5u32 {
            let so = Arc::clone(&self.stop_order);
            if self.is_pinned {
                ctx.spawn_child_local(
                    move || PinnedWorker {
                        id: i,
                        generation: 1,
                        local_rc: Rc::new(RefCell::new(0)),
                        log: Arc::new(Mutex::new(Vec::new())),
                        stop_order: Arc::clone(&so),
                    },
                    SpawnOptions::new(),
                )
                .unwrap();
            } else {
                ctx.spawn_child(
                    move || SharedWorker {
                        id: i,
                        generation: 1,
                        log: Arc::new(Mutex::new(Vec::new())),
                        stop_order: Arc::clone(&so),
                        undelivered: Arc::new(Mutex::new(Vec::new())),
                    },
                    SpawnOptions::new(),
                )
                .unwrap();
            }
        }
        Ok(())
    }

    fn on_stop(&mut self, _reason: &StopReason, _ctx: &mut ActorCtx<'_, Self>) {
        self.stop_order.lock().unwrap().push(self.parent_id);
    }
}

struct HungAsyncActor;

impl Actor for HungAsyncActor {
    type Envelope = DynEnvelope<Self>;
    type Fault = Infallible;
}

#[derive(Debug, PartialEq, Eq)]
struct HangForever;

impl AsyncMessage<HangForever> for HungAsyncActor {
    type Ok = ();
    type Reject = Infallible;

    fn handle_async<'a>(
        &'a mut self,
        _msg: HangForever,
        _ctx: &'a mut taozi::AsyncContext<Self, Self::Ok, Self::Reject>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = ReplyOutcome<Self::Ok, Self::Reject>> + Send + 'a>,
    > {
        Box::pin(async move {
            std::future::pending::<()>().await;
            ReplyOutcome::ok(())
        })
    }
}

struct HungParent {
    hung_pid: Arc<Mutex<Option<ActorPid<HungAsyncActor>>>>,
    parent_stopped: Arc<AtomicBool>,
}

impl Actor for HungParent {
    type Envelope = DynEnvelope<Self>;
    type Fault = Infallible;

    fn on_start(&mut self, ctx: &mut ActorCtx<'_, Self>) -> Result<(), Self::Fault> {
        let child = ctx
            .spawn_child(
                || HungAsyncActor,
                SpawnOptions::new()
                    .with_name("hung_child")
                    .with_shutdown_timeout(Duration::from_millis(60)),
            )
            .unwrap();
        *self.hung_pid.lock().unwrap() = Some(child);
        Ok(())
    }

    fn on_stop(&mut self, _reason: &StopReason, _ctx: &mut ActorCtx<'_, Self>) {
        self.parent_stopped.store(true, Ordering::Release);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn strict_reverse_order_shutdown_and_unresponsive_path_freeze() {
    let sys = ActorSystem::try_builder("sup_shutdown")
        .unwrap()
        .pinned_shards(1)
        .build();

    // 1. Tier A (Shared) strict reverse-order shutdown: `[4, 3, 2, 1, 0, 99]`
    let s_order = Arc::new(Mutex::new(Vec::new()));
    let sp = sys
        .spawn(
            {
                let so = Arc::clone(&s_order);
                move || OrderedSup {
                    stop_order: Arc::clone(&so),
                    parent_id: 99,
                    is_pinned: false,
                }
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();
    sp.stop();
    wait_until(|| s_order.lock().unwrap().len() == 6).await;
    assert_eq!(*s_order.lock().unwrap(), vec![4, 3, 2, 1, 0, 99]);

    // 2. Tier B (Pinned !Send) strict reverse-order shutdown: `[4, 3, 2, 1, 0, 88]`
    let p_order = Arc::new(Mutex::new(Vec::new()));
    let pp = sys
        .spawn_pinned(
            ShardId(0),
            {
                let po = Arc::clone(&p_order);
                move || OrderedSup {
                    stop_order: Arc::clone(&po),
                    parent_id: 88,
                    is_pinned: true,
                }
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();
    pp.stop();
    wait_until(|| p_order.lock().unwrap().len() == 6).await;
    assert_eq!(*p_order.lock().unwrap(), vec![4, 3, 2, 1, 0, 88]);

    // 3. Hung child exceeding `shutdown_timeout` -> `Unresponsive` path freeze!
    let hung_pid_slot = Arc::new(Mutex::new(None));
    let parent_stopped = Arc::new(AtomicBool::new(false));
    let hp = sys
        .spawn(
            {
                let hp = Arc::clone(&hung_pid_slot);
                let ps = Arc::clone(&parent_stopped);
                move || HungParent {
                    hung_pid: Arc::clone(&hp),
                    parent_stopped: Arc::clone(&ps),
                }
            },
            SpawnOptions::new().with_name("hparent"),
        )
        .await
        .unwrap();

    let hung_child = hung_pid_slot.lock().unwrap().clone().unwrap();
    // Put child into infinite async checkout, plus enqueue a second pending `call_async`!
    hung_child.send_async(HangForever).unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let pending_call = tokio::spawn({
        let hc = hung_child.clone();
        async move { hc.call_async(HangForever).await }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;

    // Stop parent: child exceeds 60ms `shutdown_timeout` -> marked `Unresponsive` & frozen!
    let t0 = Instant::now();
    hp.stop();
    wait_until(|| parent_stopped.load(Ordering::Acquire)).await;
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "parent shutdown must not hang forever on unresponsive child"
    );

    // Queued call failed immediately with `Unresponsive`!
    let call_res = pending_call.await.unwrap();
    assert_eq!(call_res, Err(CallError::Failed(CallFailure::Unresponsive)));

    // Attempting to reuse the frozen logical path `"hparent/hung_child"` returns `PathUnresponsive`!
    let dup_err = sys
        .spawn(
            || HungAsyncActor,
            SpawnOptions::new().with_name("hparent/hung_child"),
        )
        .await
        .unwrap_err();
    assert_eq!(
        dup_err,
        SpawnError::PathUnresponsive(String::from("hparent/hung_child"))
    );

    // Note: the detached `HangForever` checkout task still holds one active actor count;
    // system shutdown returns `ShutdownError::Timeout { remaining: 1 }` as designed.
    let shut = sys.shutdown(Duration::from_millis(100)).await;
    assert!(shut.is_err());
}

// ============================================================================
// Test 6: 100,000-wide supervision tree reverse shutdown (`DESIGN.md` §9 gate #2)
// ============================================================================

struct TinyLeaf {
    stopped: Arc<AtomicUsize>,
}

impl Actor for TinyLeaf {
    type Envelope = DynEnvelope<Self>;
    type Fault = Infallible;

    fn on_stop(&mut self, _reason: &StopReason, _ctx: &mut ActorCtx<'_, Self>) {
        self.stopped.fetch_add(1, Ordering::Relaxed);
    }
}

struct WideSupervisor {
    count: usize,
    stopped: Arc<AtomicUsize>,
    parent_done: Arc<AtomicBool>,
}

impl Actor for WideSupervisor {
    type Envelope = DynEnvelope<Self>;
    type Fault = Infallible;

    fn on_start(&mut self, ctx: &mut ActorCtx<'_, Self>) -> Result<(), Self::Fault> {
        for _ in 0..self.count {
            let s = Arc::clone(&self.stopped);
            ctx.spawn_child(
                move || TinyLeaf {
                    stopped: Arc::clone(&s),
                },
                SpawnOptions::new().with_mailbox_capacity(4),
            )
            .expect("spawn leaf");
        }
        Ok(())
    }

    fn on_stop(&mut self, _reason: &StopReason, _ctx: &mut ActorCtx<'_, Self>) {
        self.parent_done.store(true, Ordering::Release);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hundred_thousand_wide_supervision_tree_reverse_shutdown() {
    const N: usize = 100_000;
    let sys = ActorSystem::try_builder("sup_100k")
        .unwrap()
        .worker_count(4)
        .build();

    let stopped = Arc::new(AtomicUsize::new(0));
    let parent_done = Arc::new(AtomicBool::new(false));
    let s_c = Arc::clone(&stopped);
    let pd_c = Arc::clone(&parent_done);

    let sup = sys
        .spawn(
            move || WideSupervisor {
                count: N,
                stopped: Arc::clone(&s_c),
                parent_done: Arc::clone(&pd_c),
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();

    assert_eq!(sys.live_actor_count(), N + 1);

    let start = Instant::now();
    sup.stop();
    wait_until(|| parent_done.load(Ordering::Acquire)).await;
    let elapsed = start.elapsed();

    assert_eq!(stopped.load(Ordering::Acquire), N);
    wait_until(|| sys.live_actor_count() == 0).await;

    eprintln!(
        "[L2.2 100k wide supervision tree] reverse shutdown of {N} leaves finished in {elapsed:?}"
    );
    // In release mode (`!cfg!(debug_assertions)`), strictly enforce DESIGN.md §9 `< 0.5s` gate!
    if !cfg!(debug_assertions) {
        assert!(
            elapsed < Duration::from_millis(500),
            "100k wide tree reverse shutdown took {elapsed:?}, exceeding 0.5s gate"
        );
    }

    sys.shutdown(Duration::from_secs(2)).await.unwrap();
}

// ============================================================================
// Test 7: Adversarial review regressions:
//  - Tier B `PreserveRef` FIFO with > 16 messages (25 queued) vs new traffic
//  - `OneForAll` removes live `Temporary` sibling (never restarts it!)
//  - Slow handler finishing AFTER `Unresponsive` cleans up (no zombie / active_actors leak)
//  - Remote-node `ActorRef` does NOT resolve local actor of same path
// ============================================================================

struct SlowThenExitActor {
    gate: Arc<SyncGate>,
    stopped: Arc<AtomicBool>,
}

impl Actor for SlowThenExitActor {
    type Envelope = DynEnvelope<Self>;
    type Fault = Infallible;

    fn on_stop(&mut self, _reason: &StopReason, _ctx: &mut ActorCtx<'_, Self>) {
        self.stopped.store(true, Ordering::Release);
    }
}

#[derive(Debug)]
struct BlockOnGate;

impl Message<BlockOnGate> for SlowThenExitActor {
    type Ok = ();
    type Reject = Infallible;
    fn handle(
        &mut self,
        _msg: BlockOnGate,
        _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
    ) -> ReplyOutcome<Self::Ok, Self::Reject> {
        self.gate.wait_here();
        ReplyOutcome::ok(())
    }
}

struct SlowChildSup {
    gate: Arc<SyncGate>,
    child_stopped: Arc<AtomicBool>,
    child_pid: Arc<Mutex<Option<ActorPid<SlowThenExitActor>>>>,
}

impl Actor for SlowChildSup {
    type Envelope = DynEnvelope<Self>;
    type Fault = Infallible;

    fn on_start(&mut self, ctx: &mut ActorCtx<'_, Self>) -> Result<(), Self::Fault> {
        let g = Arc::clone(&self.gate);
        let st = Arc::clone(&self.child_stopped);
        let child = ctx
            .spawn_child(
                move || SlowThenExitActor {
                    gate: Arc::clone(&g),
                    stopped: Arc::clone(&st),
                },
                SpawnOptions::new()
                    .with_name("slow_leaf")
                    .with_shutdown_timeout(Duration::from_millis(50)),
            )
            .unwrap();
        *self.child_pid.lock().unwrap() = Some(child);
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn regression_pinned_preserve_over_16_fifo_live_temp_one_for_all_late_unresponsive_and_remote_ref()
{
    let sys = ActorSystem::try_builder("sup_regressions")
        .unwrap()
        .pinned_shards(1)
        .build();

    // 1. Remote-node `ActorRef` must NEVER resolve a local actor of the same path!
    let _local_target = sys
        .spawn(
            || SharedWorker {
                id: 1,
                generation: 1,
                log: Arc::new(Mutex::new(Vec::new())),
                stop_order: Arc::new(Mutex::new(Vec::new())),
                undelivered: Arc::new(Mutex::new(Vec::new())),
            },
            SpawnOptions::new().with_name("local_only"),
        )
        .await
        .unwrap();
    let local_ref: ActorRef<SharedWorker> = sys.actor_ref("local_only").unwrap();
    let remote_ref: ActorRef<SharedWorker> = sys.actor_ref("node://other_node/local_only").unwrap();
    assert!(local_ref.resolve().is_some());
    assert!(remote_ref.resolve().is_none());
    assert!(sys.resolve_ref::<SharedWorker>(remote_ref.addr()).is_none());

    // 2. Tier B (`Pinned`) `PreserveRef` with 25 queued items (> LOCAL_BATCH_LIMIT=16!)
    //    must execute all 25 preserved items strictly BEFORE any newly sent item `999`!
    let plog = Arc::new(Mutex::new(Vec::new()));
    let pgen = Arc::new(AtomicUsize::new(0));
    let _psup = sys
        .spawn(
            {
                let (pl, pg) = (Arc::clone(&plog), Arc::clone(&pgen));
                move || PreserveSup {
                    shared_gen: Arc::new(AtomicUsize::new(0)),
                    shared_log: Arc::new(Mutex::new(Vec::new())),
                    shared_pid: Arc::new(Mutex::new(None)),
                    pinned_gen: Arc::clone(&pg),
                    pinned_log: Arc::clone(&pl),
                    pinned_pid: Arc::new(Mutex::new(None)),
                }
            },
            SpawnOptions::new().with_name("p25"),
        )
        .await
        .unwrap();

    let pref: ActorRef<PinnedWorker> = sys.actor_ref("p25/ppinned").unwrap();
    loop {
        if pref.call(GetInfo).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let gate = Arc::new(SyncGate::new());
    pref.send(WaitGateThenPanic(Arc::clone(&gate))).unwrap();
    gate.wait_entered().await;

    for i in 1..=25u32 {
        pref.send(AppendSeq(i)).unwrap();
    }
    gate.open();
    assert_eq!(pref.call(EchoSeq(999)).await, Ok((999, 2)));
    let expected: Vec<u32> = (1..=25).chain(std::iter::once(999)).collect();
    assert_eq!(
        *plog.lock().unwrap(),
        expected,
        "Pinned PreserveRef must drain ALL >16 preserved items in FIFO order before new traffic"
    );

    // 3. `OneForAll` with a LIVE `Temporary` sibling stops and removes it (NEVER restarts it!).
    let oa0 = Arc::new(AtomicUsize::new(0));
    let oa_temp = Arc::new(AtomicUsize::new(0));
    let oa2 = Arc::new(AtomicUsize::new(0));
    let _s_ofa = sys
        .spawn(
            {
                let (a, b, c) = (Arc::clone(&oa0), Arc::clone(&oa_temp), Arc::clone(&oa2));
                move || StrategySup {
                    strategy: Strategy::OneForAll,
                    specs: vec![
                        ("c0", 0, RestartPolicy::Permanent, Arc::clone(&a)),
                        ("live_temp", 1, RestartPolicy::Temporary, Arc::clone(&b)),
                        ("c2", 2, RestartPolicy::Permanent, Arc::clone(&c)),
                    ],
                    stop_order: Arc::new(Mutex::new(Vec::new())),
                }
            },
            SpawnOptions::new().with_name("ofa_live_temp"),
        )
        .await
        .unwrap();
    let c0_ref: ActorRef<SharedWorker> = sys.actor_ref("ofa_live_temp/c0").unwrap();
    let temp_ref: ActorRef<SharedWorker> = sys.actor_ref("ofa_live_temp/live_temp").unwrap();
    let c2_ref: ActorRef<SharedWorker> = sys.actor_ref("ofa_live_temp/c2").unwrap();
    assert_eq!(temp_ref.call(GetInfo).await.unwrap().1, 1);

    c0_ref.send(CrashPanic).unwrap();
    loop {
        if let Ok(i0) = c0_ref.call(GetInfo).await
            && let Ok(i2) = c2_ref.call(GetInfo).await
            && i0.1 == 2
            && i2.1 == 2
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(
        oa_temp.load(Ordering::Acquire),
        1,
        "OneForAll must NEVER restart a Temporary sibling"
    );
    assert!(temp_ref.resolve().is_none());

    // 4. Slow sync handler that finishes AFTER `Unresponsive` cleans up instead of leaking zombie!
    let slow_gate = Arc::new(SyncGate::new());
    let slow_stopped = Arc::new(AtomicBool::new(false));
    let slow_pid = Arc::new(Mutex::new(None));
    let slow_sup = sys
        .spawn(
            {
                let (g, st, sp) = (
                    Arc::clone(&slow_gate),
                    Arc::clone(&slow_stopped),
                    Arc::clone(&slow_pid),
                );
                move || SlowChildSup {
                    gate: Arc::clone(&g),
                    child_stopped: Arc::clone(&st),
                    child_pid: Arc::clone(&sp),
                }
            },
            SpawnOptions::new().with_name("slow_sup"),
        )
        .await
        .unwrap();

    let leaf_pid = slow_pid.lock().unwrap().clone().unwrap();
    leaf_pid.send(BlockOnGate).unwrap();
    slow_gate.wait_entered().await;

    // Stop parent: child exceeds 50ms timeout -> marked `Unresponsive` & path frozen.
    slow_sup.stop();
    wait_until(|| {
        sys.actor_ref::<SlowThenExitActor>("slow_sup/slow_leaf")
            .unwrap()
            .resolve()
            .is_none()
    })
    .await;
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Now unblock the slow handler -> actor MUST terminate cleanly (no zombie / active_actors leak!).
    slow_gate.open();
    wait_until(|| slow_stopped.load(Ordering::Acquire)).await;

    // Clean shutdown succeeds with `Ok(())` (zero leaked `active_actors`!)
    sys.shutdown(Duration::from_secs(2)).await.unwrap();
}
