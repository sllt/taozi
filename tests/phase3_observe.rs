#![forbid(unsafe_code)]
#![allow(clippy::too_many_lines, clippy::similar_names, clippy::type_complexity)]

//! Phase 3 (`L2.3`) integration tests:
//! - Cross-mode `Monitor` (`Shared <-> Pinned`, `Pinned <-> Pinned`, dead `Pid`, quota)
//! - Deterministic `Demonitor(flush)` even when `Signal::Down` is already queued
//!   behind a blocked actor or full business mailbox
//! - Bidirectional `Link` / `Unlink` / `TrapExit` across Tier A & Tier B
//! - `Actor::on_signal` `Err(fault)` graceful stop vs `panic!` poisoned isolation

use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use taozi::prelude::*;
use taozi::{CapacityError, Down, Exit, MonitorRef, ShardId, Signal, StopReason};

// ============================================================================
// Shared test helpers & actors
// ============================================================================

#[derive(Clone, Debug)]
struct Gate {
    entered: Arc<AtomicBool>,
    release: Arc<(Mutex<bool>, Condvar)>,
}

impl Gate {
    fn new() -> Self {
        Self {
            entered: Arc::new(AtomicBool::new(false)),
            release: Arc::new((Mutex::new(false), Condvar::new())),
        }
    }

    fn wait_in_handler(&self) {
        self.entered.store(true, Ordering::Release);
        let (lock, cv) = &*self.release;
        let mut guard = lock.lock().unwrap();
        while !*guard {
            guard = cv.wait(guard).unwrap();
        }
    }

    async fn wait_entered(&self) {
        for _ in 0..200 {
            if self.entered.load(Ordering::Acquire) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("timed out waiting for actor to enter gate");
    }

    fn open(&self) {
        let (lock, cv) = &*self.release;
        *lock.lock().unwrap() = true;
        cv.notify_all();
    }
}

/// Target actor that can stop normally, fault, or panic (usable on both Shared and Pinned!).
struct TargetActor {
    _not_send: Option<Rc<()>>,
    stopped_with: Arc<Mutex<Option<StopReason>>>,
}

impl TargetActor {
    fn shared(stopped_with: Arc<Mutex<Option<StopReason>>>) -> SharedTarget {
        SharedTarget { stopped_with }
    }

    fn pinned(stopped_with: Arc<Mutex<Option<StopReason>>>) -> Self {
        Self {
            _not_send: Some(Rc::new(())),
            stopped_with,
        }
    }
}

struct SharedTarget {
    stopped_with: Arc<Mutex<Option<StopReason>>>,
}

#[derive(Debug)]
struct StopNormal;
#[derive(Debug)]
struct TriggerFault(String);
#[derive(Debug)]
struct TriggerPanic(String);
#[derive(Debug)]
struct Ping;

macro_rules! impl_target_actor {
    ($ty:ty) => {
        impl Actor for $ty {
            type Envelope = DynEnvelope<Self>;
            type Fault = String;

            fn on_stop(&mut self, reason: &StopReason, _ctx: &mut ActorCtx<'_, Self>) {
                *self.stopped_with.lock().unwrap() = Some(reason.clone());
            }
        }

        impl Message<Ping> for $ty {
            type Ok = ();
            type Reject = Infallible;
            fn handle(
                &mut self,
                _msg: Ping,
                _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
            ) -> ReplyOutcome<Self::Ok, Self::Reject> {
                ReplyOutcome::ok(())
            }
        }

        impl Message<StopNormal> for $ty {
            type Ok = ();
            type Reject = Infallible;
            fn handle(
                &mut self,
                _msg: StopNormal,
                ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
            ) -> ReplyOutcome<Self::Ok, Self::Reject> {
                ctx.stop();
                ReplyOutcome::ok(())
            }
        }

        impl Message<TriggerFault> for $ty {
            type Ok = ();
            type Reject = Infallible;
            fn handle(
                &mut self,
                msg: TriggerFault,
                ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
            ) -> ReplyOutcome<Self::Ok, Self::Reject> {
                ctx.fail(msg.0)
            }
        }

        impl Message<TriggerPanic> for $ty {
            type Ok = ();
            type Reject = Infallible;
            fn handle(
                &mut self,
                msg: TriggerPanic,
                _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
            ) -> ReplyOutcome<Self::Ok, Self::Reject> {
                panic!("{}", msg.0);
            }
        }
    };
}

impl_target_actor!(SharedTarget);
impl_target_actor!(TargetActor);

/// Shared observer actor.
#[derive(Clone)]
struct SharedWatcher {
    signals: Arc<Mutex<Vec<Signal>>>,
    stopped_with: Arc<Mutex<Option<StopReason>>>,
    on_signal_fault: Arc<AtomicBool>,
    on_signal_panic: Arc<AtomicBool>,
    on_stop_called: Arc<AtomicUsize>,
}

/// `!Send` Pinned observer actor.
struct PinnedWatcher {
    _not_send: Rc<()>,
    signals: Arc<Mutex<Vec<Signal>>>,
    stopped_with: Arc<Mutex<Option<StopReason>>>,
    on_signal_fault: Arc<AtomicBool>,
    on_signal_panic: Arc<AtomicBool>,
    on_stop_called: Arc<AtomicUsize>,
}

#[derive(Debug)]
struct WatchPid(Pid);
#[derive(Debug)]
struct Unwatch(MonitorRef);
#[derive(Debug)]
struct LinkPid(Pid);
#[derive(Debug)]
struct UnlinkPid(Pid);
#[derive(Debug)]
struct SetTrapExit(bool);
#[derive(Debug)]
struct BlockThenDemonitor {
    gate: Gate,
    mref: MonitorRef,
}
#[derive(Debug)]
struct HoldGate(Gate);

macro_rules! impl_watcher_actor {
    ($ty:ty) => {
        impl Actor for $ty {
            type Envelope = DynEnvelope<Self>;
            type Fault = String;

            fn on_signal(
                &mut self,
                sig: Signal,
                _ctx: &mut ActorCtx<'_, Self>,
            ) -> Result<(), Self::Fault> {
                self.signals.lock().unwrap().push(sig);
                if self.on_signal_panic.load(Ordering::Acquire) {
                    panic!("on_signal exploded");
                }
                if self.on_signal_fault.load(Ordering::Acquire) {
                    return Err(String::from("signal-fault"));
                }
                Ok(())
            }

            fn on_stop(&mut self, reason: &StopReason, _ctx: &mut ActorCtx<'_, Self>) {
                self.on_stop_called.fetch_add(1, Ordering::AcqRel);
                *self.stopped_with.lock().unwrap() = Some(reason.clone());
            }
        }

        impl Message<Ping> for $ty {
            type Ok = ();
            type Reject = Infallible;
            fn handle(
                &mut self,
                _msg: Ping,
                _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
            ) -> ReplyOutcome<Self::Ok, Self::Reject> {
                ReplyOutcome::ok(())
            }
        }

        impl Message<WatchPid> for $ty {
            type Ok = Result<MonitorRef, CapacityError>;
            type Reject = Infallible;
            fn handle(
                &mut self,
                msg: WatchPid,
                ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
            ) -> ReplyOutcome<Self::Ok, Self::Reject> {
                ReplyOutcome::ok(ctx.monitor(&msg.0))
            }
        }

        impl Message<Unwatch> for $ty {
            type Ok = ();
            type Reject = Infallible;
            fn handle(
                &mut self,
                msg: Unwatch,
                ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
            ) -> ReplyOutcome<Self::Ok, Self::Reject> {
                ctx.demonitor(msg.0);
                ReplyOutcome::ok(())
            }
        }

        impl Message<LinkPid> for $ty {
            type Ok = Result<(), CapacityError>;
            type Reject = Infallible;
            fn handle(
                &mut self,
                msg: LinkPid,
                ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
            ) -> ReplyOutcome<Self::Ok, Self::Reject> {
                ReplyOutcome::ok(ctx.link(&msg.0))
            }
        }

        impl Message<UnlinkPid> for $ty {
            type Ok = ();
            type Reject = Infallible;
            fn handle(
                &mut self,
                msg: UnlinkPid,
                ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
            ) -> ReplyOutcome<Self::Ok, Self::Reject> {
                ctx.unlink(&msg.0);
                ReplyOutcome::ok(())
            }
        }

        impl Message<SetTrapExit> for $ty {
            type Ok = bool;
            type Reject = Infallible;
            fn handle(
                &mut self,
                msg: SetTrapExit,
                ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
            ) -> ReplyOutcome<Self::Ok, Self::Reject> {
                ctx.set_trap_exit(msg.0);
                ReplyOutcome::ok(ctx.is_trapping_exit())
            }
        }

        impl Message<BlockThenDemonitor> for $ty {
            type Ok = ();
            type Reject = Infallible;
            fn handle(
                &mut self,
                msg: BlockThenDemonitor,
                ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
            ) -> ReplyOutcome<Self::Ok, Self::Reject> {
                msg.gate.wait_in_handler();
                ctx.demonitor(msg.mref);
                ReplyOutcome::ok(())
            }
        }

        impl Message<HoldGate> for $ty {
            type Ok = ();
            type Reject = Infallible;
            fn handle(
                &mut self,
                msg: HoldGate,
                _ctx: &mut Context<'_, Self, Self::Ok, Self::Reject>,
            ) -> ReplyOutcome<Self::Ok, Self::Reject> {
                msg.0.wait_in_handler();
                ReplyOutcome::ok(())
            }
        }
    };
}

impl_watcher_actor!(SharedWatcher);
impl_watcher_actor!(PinnedWatcher);

fn make_shared_watcher() -> (
    SharedWatcher,
    Arc<Mutex<Vec<Signal>>>,
    Arc<Mutex<Option<StopReason>>>,
    Arc<AtomicBool>,
    Arc<AtomicBool>,
    Arc<AtomicUsize>,
) {
    let signals = Arc::new(Mutex::new(Vec::new()));
    let stopped_with = Arc::new(Mutex::new(None));
    let fault = Arc::new(AtomicBool::new(false));
    let panic_flag = Arc::new(AtomicBool::new(false));
    let on_stop_called = Arc::new(AtomicUsize::new(0));
    let w = SharedWatcher {
        signals: Arc::clone(&signals),
        stopped_with: Arc::clone(&stopped_with),
        on_signal_fault: Arc::clone(&fault),
        on_signal_panic: Arc::clone(&panic_flag),
        on_stop_called: Arc::clone(&on_stop_called),
    };
    (w, signals, stopped_with, fault, panic_flag, on_stop_called)
}

async fn wait_until<F: Fn() -> bool>(cond: F) {
    for _ in 0..200 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("condition not satisfied within timeout");
}

// ============================================================================
// Tests
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_mode_monitor_dead_pid_and_quota_enforcement() {
    let sys = ActorSystem::try_builder("obs_monitor")
        .unwrap()
        .pinned_shards(2)
        .build();

    // Shared watcher with max_monitors = 2
    let (sw, sw_signals, _, _, _, _) = make_shared_watcher();
    let shared_watcher = sys
        .spawn(move || sw.clone(), SpawnOptions::new().with_max_monitors(2))
        .await
        .unwrap();

    // Pinned (!Send) watcher on shard 0
    let pw_signals = Arc::new(Mutex::new(Vec::new()));
    let pw_stopped = Arc::new(Mutex::new(None));
    let pw_sig_c = Arc::clone(&pw_signals);
    let pw_stop_c = Arc::clone(&pw_stopped);
    let pinned_watcher = sys
        .spawn_pinned(
            ShardId(0),
            move || PinnedWatcher {
                _not_send: Rc::new(()),
                signals: Arc::clone(&pw_sig_c),
                stopped_with: Arc::clone(&pw_stop_c),
                on_signal_fault: Arc::new(AtomicBool::new(false)),
                on_signal_panic: Arc::new(AtomicBool::new(false)),
                on_stop_called: Arc::new(AtomicUsize::new(0)),
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();

    // Targets: one Pinned (!Send) on shard 1, one Shared, one Pinned on shard 0.
    let t1_stop = Arc::new(Mutex::new(None));
    let t1_stop_c = Arc::clone(&t1_stop);
    let pinned_target = sys
        .spawn_pinned(
            ShardId(1),
            move || TargetActor::pinned(Arc::clone(&t1_stop_c)),
            SpawnOptions::new(),
        )
        .await
        .unwrap();

    let t2_stop = Arc::new(Mutex::new(None));
    let t2_stop_c = Arc::clone(&t2_stop);
    let shared_target = sys
        .spawn(
            move || TargetActor::shared(Arc::clone(&t2_stop_c)),
            SpawnOptions::new(),
        )
        .await
        .unwrap();

    let t3_stop = Arc::new(Mutex::new(None));
    let t3_stop_c = Arc::clone(&t3_stop);
    let extra_target = sys
        .spawn(
            move || TargetActor::shared(Arc::clone(&t3_stop_c)),
            SpawnOptions::new(),
        )
        .await
        .unwrap();

    // Shared watcher monitors Pinned target & Shared target (hits quota of 2).
    let mref_p = shared_watcher
        .call(WatchPid(pinned_target.pid().clone()))
        .await
        .unwrap()
        .unwrap();
    let mref_s = shared_watcher
        .call(WatchPid(shared_target.pid().clone()))
        .await
        .unwrap()
        .unwrap();

    // 3rd monitor exceeds max_monitors = 2 -> CapacityError!
    let cap_err = shared_watcher
        .call(WatchPid(extra_target.pid().clone()))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(cap_err.kind, "monitors");
    assert_eq!(cap_err.limit, 2);

    // Pinned watcher monitors both Shared target and Pinned target (cross-shard!).
    let pmref_s = pinned_watcher
        .call(WatchPid(shared_target.pid().clone()))
        .await
        .unwrap()
        .unwrap();
    let pmref_p = pinned_watcher
        .call(WatchPid(pinned_target.pid().clone()))
        .await
        .unwrap()
        .unwrap();

    // Crash Pinned target (panic) and fault Shared target.
    let _ = pinned_target.send(TriggerPanic(String::from("boom-pinned")));
    let _ = shared_target.send(TriggerFault(String::from("bad-shared")));

    wait_until(|| sw_signals.lock().unwrap().len() == 2).await;
    wait_until(|| pw_signals.lock().unwrap().len() == 2).await;

    let sw_got = sw_signals.lock().unwrap().clone();
    assert!(sw_got.iter().any(|s| matches!(
        s,
        Signal::Down(Down {
            monitor_ref,
            pid,
            reason: StopReason::Panicked(msg),
        }) if *monitor_ref == mref_p && pid == pinned_target.pid() && msg.contains("boom-pinned")
    )));
    assert!(sw_got.iter().any(|s| matches!(
        s,
        Signal::Down(Down {
            monitor_ref,
            pid,
            reason: StopReason::Fault(msg),
        }) if *monitor_ref == mref_s && pid == shared_target.pid() && msg.contains("bad-shared")
    )));

    let pw_got = pw_signals.lock().unwrap().clone();
    assert!(pw_got.iter().any(|s| matches!(
        s,
        Signal::Down(Down { monitor_ref, pid, .. })
        if *monitor_ref == pmref_p && pid == pinned_target.pid()
    )));
    assert!(pw_got.iter().any(|s| matches!(
        s,
        Signal::Down(Down { monitor_ref, pid, .. })
        if *monitor_ref == pmref_s && pid == shared_target.pid()
    )));

    // After Down signals were consumed, shared_watcher's quota slots are freed!
    // Monitoring already-dead `pinned_target` must immediately deliver `Signal::Down`.
    let dead_mref = shared_watcher
        .call(WatchPid(pinned_target.pid().clone()))
        .await
        .unwrap()
        .unwrap();
    wait_until(|| sw_signals.lock().unwrap().len() == 3).await;
    assert_eq!(
        sw_signals.lock().unwrap()[2],
        Signal::Down(Down {
            monitor_ref: dead_mref,
            pid: pinned_target.pid().clone(),
            reason: StopReason::Normal,
        })
    );

    sys.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn demonitor_synchronously_flushes_already_queued_down_on_shared_and_pinned() {
    let sys = ActorSystem::try_builder("obs_demonitor")
        .unwrap()
        .pinned_shards(2)
        .build();

    // --- 1. Tier A (Shared) watcher ---
    let (sw, sw_signals, _, _, _, _) = make_shared_watcher();
    let shared_watcher = sys.spawn(move || sw.clone(), SpawnOptions::new()).await.unwrap();
    let target_a = sys
        .spawn(
            || TargetActor::shared(Arc::new(Mutex::new(None))),
            SpawnOptions::new(),
        )
        .await
        .unwrap();

    let mref_a = shared_watcher
        .call(WatchPid(target_a.pid().clone()))
        .await
        .unwrap()
        .unwrap();

    // Block Shared watcher inside a handler, kill target_a so `Signal::Down` is
    // ALREADY queued in `shared_watcher.sys_queue`, then unblock so handler calls `demonitor`.
    let gate_a = Gate::new();
    let sw_clone = shared_watcher.clone();
    let gate_a_c = gate_a.clone();
    let call_task_a = tokio::spawn(async move {
        sw_clone
            .call(BlockThenDemonitor {
                gate: gate_a_c,
                mref: mref_a,
            })
            .await
    });
    gate_a.wait_entered().await;

    target_a.send(StopNormal).unwrap();
    wait_until(|| target_a.call_sync_dead_check()).await;
    // Give `fire_on_terminate` a moment to push `Signal::Down` into `sys_queue`.
    tokio::time::sleep(Duration::from_millis(25)).await;

    gate_a.open();
    call_task_a.await.unwrap().unwrap();
    // Process one more round-trip to be 100% certain `sys_queue` has been drained.
    shared_watcher.call(Ping).await.unwrap();
    assert_eq!(
        sw_signals.lock().unwrap().len(),
        0,
        "demonitor(flush) must suppress already-queued Signal::Down on Shared actor"
    );

    // --- 2. Tier B (Pinned !Send) watcher ---
    let pw_signals = Arc::new(Mutex::new(Vec::new()));
    let pw_sig_c = Arc::clone(&pw_signals);
    let pinned_watcher = sys
        .spawn_pinned(
            ShardId(0),
            move || PinnedWatcher {
                _not_send: Rc::new(()),
                signals: Arc::clone(&pw_sig_c),
                stopped_with: Arc::new(Mutex::new(None)),
                on_signal_fault: Arc::new(AtomicBool::new(false)),
                on_signal_panic: Arc::new(AtomicBool::new(false)),
                on_stop_called: Arc::new(AtomicUsize::new(0)),
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();
    let target_b = sys
        .spawn_pinned(
            ShardId(1),
            || TargetActor::pinned(Arc::new(Mutex::new(None))),
            SpawnOptions::new(),
        )
        .await
        .unwrap();

    let mref_b = pinned_watcher
        .call(WatchPid(target_b.pid().clone()))
        .await
        .unwrap()
        .unwrap();

    let gate_b = Gate::new();
    let pw_clone = pinned_watcher.clone();
    let gate_b_c = gate_b.clone();
    let call_task_b = tokio::spawn(async move {
        pw_clone
            .call(BlockThenDemonitor {
                gate: gate_b_c,
                mref: mref_b,
            })
            .await
    });
    gate_b.wait_entered().await;

    target_b.send(TriggerPanic(String::from("die-while-blocked"))).unwrap();
    wait_until(|| target_b.call_sync_dead_check()).await;
    tokio::time::sleep(Duration::from_millis(25)).await;

    gate_b.open();
    call_task_b.await.unwrap().unwrap();
    pinned_watcher.call(Ping).await.unwrap();
    assert_eq!(
        pw_signals.lock().unwrap().len(),
        0,
        "demonitor(flush) must suppress already-queued Signal::Down on Pinned actor"
    );

    sys.shutdown(Duration::from_secs(2)).await.unwrap();
}

trait DeadCheck {
    fn call_sync_dead_check(&self) -> bool;
}

impl<A: Actor> DeadCheck for ActorPid<A>
where
    A: Message<Ping, Ok = (), Reject = Infallible> + taozi::PackEnvelope<Ping>,
{
    fn call_sync_dead_check(&self) -> bool {
        matches!(self.send(Ping), Err(taozi::SendError::Closed(_)))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_mode_link_unlink_trap_exit_full_mailbox_and_on_signal_fault_panic() {
    let sys = ActorSystem::try_builder("obs_link")
        .unwrap()
        .pinned_shards(2)
        .build();

    // 1. Non-trapping Shared linked to Pinned: Normal exit does NOT kill peer!
    let (sw1, _, sw1_stopped, _, _, _) = make_shared_watcher();
    let shared_a = sys
        .spawn(move || sw1.clone(), SpawnOptions::new().with_max_links(1))
        .await
        .unwrap();
    let pinned_norm = sys
        .spawn_pinned(
            ShardId(0),
            || TargetActor::pinned(Arc::new(Mutex::new(None))),
            SpawnOptions::new(),
        )
        .await
        .unwrap();
    let pinned_extra = sys
        .spawn_pinned(
            ShardId(1),
            || TargetActor::pinned(Arc::new(Mutex::new(None))),
            SpawnOptions::new(),
        )
        .await
        .unwrap();

    shared_a
        .call(LinkPid(pinned_norm.pid().clone()))
        .await
        .unwrap()
        .unwrap();

    // Link quota = 1 enforced!
    let link_cap = shared_a
        .call(LinkPid(pinned_extra.pid().clone()))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(link_cap.kind, "links");
    assert_eq!(link_cap.limit, 1);

    pinned_norm.send(StopNormal).unwrap();
    wait_until(|| pinned_norm.call_sync_dead_check()).await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    // `shared_a` must still be alive after normal exit of linked peer!
    shared_a.call(Ping).await.unwrap();
    assert!(sw1_stopped.lock().unwrap().is_none());

    // Now link `shared_a` to `pinned_extra` (slot freed when `pinned_norm` exited),
    // then `unlink` -> crashing `pinned_extra` must NOT kill `shared_a`!
    shared_a
        .call(LinkPid(pinned_extra.pid().clone()))
        .await
        .unwrap()
        .unwrap();
    shared_a
        .call(UnlinkPid(pinned_extra.pid().clone()))
        .await
        .unwrap();
    pinned_extra
        .send(TriggerPanic(String::from("unlinked-crash")))
        .unwrap();
    wait_until(|| pinned_extra.call_sync_dead_check()).await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    shared_a.call(Ping).await.unwrap();

    // 2. Non-trapping cross-mode crash propagation: Pinned crash kills linked Shared!
    let pinned_crasher = sys
        .spawn_pinned(
            ShardId(0),
            || TargetActor::pinned(Arc::new(Mutex::new(None))),
            SpawnOptions::new(),
        )
        .await
        .unwrap();
    shared_a
        .call(LinkPid(pinned_crasher.pid().clone()))
        .await
        .unwrap()
        .unwrap();
    pinned_crasher
        .send(TriggerPanic(String::from("link-kill")))
        .unwrap();
    wait_until(|| shared_a.call_sync_dead_check()).await;
    assert!(matches!(
        *sw1_stopped.lock().unwrap(),
        Some(StopReason::Panicked(ref m)) if m.contains("link-kill")
    ));

    // 3. `trap_exit == true` with 100% FULL business mailbox: `Signal::Exit` STILL
    //    arrives via isolated `sys_queue` and actor survives!
    let pw_signals = Arc::new(Mutex::new(Vec::new()));
    let pw_stopped = Arc::new(Mutex::new(None));
    let pw_fault = Arc::new(AtomicBool::new(false));
    let pw_panic = Arc::new(AtomicBool::new(false));
    let pw_on_stop = Arc::new(AtomicUsize::new(0));
    let (s_c, st_c, f_c, p_c, os_c) = (
        Arc::clone(&pw_signals),
        Arc::clone(&pw_stopped),
        Arc::clone(&pw_fault),
        Arc::clone(&pw_panic),
        Arc::clone(&pw_on_stop),
    );
    let trapping_pinned = sys
        .spawn_pinned(
            ShardId(1),
            move || PinnedWatcher {
                _not_send: Rc::new(()),
                signals: Arc::clone(&s_c),
                stopped_with: Arc::clone(&st_c),
                on_signal_fault: Arc::clone(&f_c),
                on_signal_panic: Arc::clone(&p_c),
                on_stop_called: Arc::clone(&os_c),
            },
            SpawnOptions::new().with_mailbox_capacity(2),
        )
        .await
        .unwrap();

    assert!(trapping_pinned.call(SetTrapExit(true)).await.unwrap());

    let shared_partner = sys
        .spawn(
            || TargetActor::shared(Arc::new(Mutex::new(None))),
            SpawnOptions::new(),
        )
        .await
        .unwrap();
    trapping_pinned
        .call(LinkPid(shared_partner.pid().clone()))
        .await
        .unwrap()
        .unwrap();

    // Fill `trapping_pinned`'s business mailbox to 100% capacity while blocked on gate.
    let gate = Gate::new();
    let tp_c = trapping_pinned.clone();
    let gate_c = gate.clone();
    let hold_task = tokio::spawn(async move { tp_c.call(HoldGate(gate_c)).await });
    gate.wait_entered().await;
    trapping_pinned.send(Ping).unwrap();
    trapping_pinned.send(Ping).unwrap();
    assert!(matches!(
        trapping_pinned.send(Ping),
        Err(taozi::SendError::MailboxFull(_))
    ));

    // Crash partner while trapping_pinned's business mailbox is 100% full!
    shared_partner
        .send(TriggerFault(String::from("trapped-fault")))
        .unwrap();
    wait_until(|| shared_partner.call_sync_dead_check()).await;
    tokio::time::sleep(Duration::from_millis(20)).await;

    gate.open();
    hold_task.await.unwrap().unwrap();
    wait_until(|| pw_signals.lock().unwrap().len() == 1).await;
    assert!(matches!(
        &pw_signals.lock().unwrap()[0],
        Signal::Exit(Exit {
            pid,
            reason: StopReason::Fault(msg),
        }) if pid == shared_partner.pid() && msg.contains("trapped-fault")
    ));
    // Trapping actor survived!
    trapping_pinned.call(Ping).await.unwrap();

    // 4. `on_signal` returning `Err(fault)` terminates cleanly & calls `on_stop`.
    pw_fault.store(true, Ordering::Release);
    let fault_trigger = sys
        .spawn(
            || TargetActor::shared(Arc::new(Mutex::new(None))),
            SpawnOptions::new(),
        )
        .await
        .unwrap();
    let _ = trapping_pinned
        .call(WatchPid(fault_trigger.pid().clone()))
        .await
        .unwrap()
        .unwrap();
    fault_trigger.send(StopNormal).unwrap();
    wait_until(|| trapping_pinned.call_sync_dead_check()).await;
    assert_eq!(pw_on_stop.load(Ordering::Acquire), 1);
    assert!(matches!(
        *pw_stopped.lock().unwrap(),
        Some(StopReason::Fault(ref m)) if m.contains("signal-fault")
    ));

    // 5. `on_signal` panicking poisons actor and SKIPS `on_stop`!
    let (sw_pan, _, sw_pan_stopped, _, sw_pan_flag, sw_pan_on_stop) = make_shared_watcher();
    sw_pan_flag.store(true, Ordering::Release);
    let panic_watcher = sys.spawn(move || sw_pan.clone(), SpawnOptions::new()).await.unwrap();
    let doom_target = sys
        .spawn(
            || TargetActor::shared(Arc::new(Mutex::new(None))),
            SpawnOptions::new(),
        )
        .await
        .unwrap();
    let _ = panic_watcher
        .call(WatchPid(doom_target.pid().clone()))
        .await
        .unwrap()
        .unwrap();
    doom_target.send(StopNormal).unwrap();
    wait_until(|| panic_watcher.call_sync_dead_check()).await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        sw_pan_on_stop.load(Ordering::Acquire),
        0,
        "Poisoned actor from panicking on_signal must NEVER call on_stop"
    );
    assert!(sw_pan_stopped.lock().unwrap().is_none());

    // 6. Inbound `max_links` quota is enforced symmetrically on the target!
    let limited_target = sys
        .spawn(
            || TargetActor::shared(Arc::new(Mutex::new(None))),
            SpawnOptions::new().with_max_links(1),
        )
        .await
        .unwrap();
    let (l1, _, _, _, _, _) = make_shared_watcher();
    let (l2, _, _, _, _, _) = make_shared_watcher();
    let linker1 = sys
        .spawn(move || l1.clone(), SpawnOptions::new())
        .await
        .unwrap();
    let linker2 = sys
        .spawn(move || l2.clone(), SpawnOptions::new())
        .await
        .unwrap();
    linker1
        .call(LinkPid(limited_target.pid().clone()))
        .await
        .unwrap()
        .unwrap();
    let inbound_cap = linker2
        .call(LinkPid(limited_target.pid().clone()))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(inbound_cap.kind, "links");
    assert_eq!(inbound_cap.limit, 1);

    sys.shutdown(Duration::from_secs(2)).await.unwrap();
}
