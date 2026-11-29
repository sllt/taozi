//! Exhaustive Loom concurrency verification for Tier A scheduling state
//! (`SchedState`: `Idle <-> Scheduled <-> Running <-> RunningNotified <-> Closed`)
//! and stealable `RunNextSlot` (second-send flush, sibling stealing, shutdown drain).
//!
//! Run with:
//! `RUSTFLAGS="--cfg loom" cargo test --test loom_scheduler --release`

#![cfg(loom)]
#![forbid(unsafe_code)]

use loom::sync::Arc;
use loom::sync::atomic::{AtomicUsize, Ordering};
use loom::thread;
use taozi::scheduler::state::{PinnedWakeState, RunNextSlot, SchedState, TurnNext};

#[test]
fn loom_sched_state_zero_lost_wakeups_two_producers() {
    loom::model(|| {
        let sched = Arc::new(SchedState::new());
        let pending_msgs = Arc::new(AtomicUsize::new(0));
        let processed = Arc::new(AtomicUsize::new(0));
        let in_worker = Arc::new(AtomicUsize::new(0));

        // Helper simulating a single worker draining until `TurnNext::Idle`.
        let run_worker_drain = |sched: &SchedState,
                                pending: &AtomicUsize,
                                processed: &AtomicUsize,
                                active: &AtomicUsize| {
            loop {
                if !sched.begin_turn() {
                    return;
                }
                // Exclusivity check: at most ONE thread can be inside `RUNNING`.
                assert_eq!(active.fetch_add(1, Ordering::AcqRel), 0, "concurrent turns!");

                let taken = pending.swap(0, Ordering::AcqRel);
                processed.fetch_add(taken, Ordering::AcqRel);

                assert_eq!(active.fetch_sub(1, Ordering::AcqRel), 1);

                let more = pending.load(Ordering::Acquire) > 0;
                match sched.finish_turn(more) {
                    TurnNext::Idle | TurnNext::Closed => return,
                    TurnNext::Reschedule => {}
                }
            }
        };

        let s1 = Arc::clone(&sched);
        let p1 = Arc::clone(&pending_msgs);
        let pr1 = Arc::clone(&processed);
        let a1 = Arc::clone(&in_worker);
        let t1 = thread::spawn(move || {
            p1.fetch_add(1, Ordering::AcqRel);
            if s1.try_schedule() {
                run_worker_drain(&s1, &p1, &pr1, &a1);
            }
        });

        let s2 = Arc::clone(&sched);
        let p2 = Arc::clone(&pending_msgs);
        let pr2 = Arc::clone(&processed);
        let a2 = Arc::clone(&in_worker);
        let t2 = thread::spawn(move || {
            p2.fetch_add(1, Ordering::AcqRel);
            if s2.try_schedule() {
                run_worker_drain(&s2, &p2, &pr2, &a2);
            }
        });

        t1.join().unwrap();
        t2.join().unwrap();

        // Zero-lost-wakeup invariant: EVERY enqueued message MUST have been processed!
        assert_eq!(pending_msgs.load(Ordering::Acquire), 0, "lost wakeup!");
        assert_eq!(processed.load(Ordering::Acquire), 2, "missed message!");
    });
}

#[test]
fn loom_sched_state_close_during_running_and_schedule() {
    loom::model(|| {
        let sched = Arc::new(SchedState::new());
        assert!(sched.try_schedule());

        let s_prod = Arc::clone(&sched);
        let producer = thread::spawn(move || {
            // Producer races with running turn & close.
            let _ = s_prod.try_schedule();
        });

        assert!(sched.begin_turn());
        sched.mark_closed();
        assert_eq!(sched.finish_turn(false), TurnNext::Closed);
        assert_eq!(sched.finish_turn(true), TurnNext::Closed);

        producer.join().unwrap();
        assert!(sched.is_closed());
        assert!(!sched.try_schedule());
    });
}

#[test]
fn loom_run_next_second_send_flush_sibling_steal_and_shutdown_drain() {
    loom::model(|| {
        let run_next = Arc::new(RunNextSlot::<usize>::new());
        let shared_queue = Arc::new(loom::sync::Mutex::new(Vec::<usize>::new()));
        let executed_mask = Arc::new(AtomicUsize::new(0));

        // Owner worker pushes task 1 into run-next, then second-sends task 2
        // (evicting task 1 to shared_queue if not already stolen).
        let rn_owner = Arc::clone(&run_next);
        let sq_owner = Arc::clone(&shared_queue);
        let ex_owner = Arc::clone(&executed_mask);
        let owner = thread::spawn(move || {
            if let Some(ev) = rn_owner.push_or_evict(1) {
                sq_owner.lock().unwrap().push(ev);
            }
            if let Some(ev) = rn_owner.push_or_evict(2) {
                sq_owner.lock().unwrap().push(ev);
            }
            // End-of-turn / shutdown drain of own `run_next` + `shared_queue`.
            while let Some(t) = rn_owner.take() {
                let bit = 1usize << t;
                assert_eq!(
                    ex_owner.fetch_or(bit, Ordering::AcqRel) & bit,
                    0,
                    "duplicate task execution!"
                );
            }
            loop {
                let next = sq_owner.lock().unwrap().pop();
                let Some(t) = next else { break };
                let bit = 1usize << t;
                assert_eq!(
                    ex_owner.fetch_or(bit, Ordering::AcqRel) & bit,
                    0,
                    "duplicate task execution!"
                );
            }
        });

        // Sibling worker steals concurrently from `run_next` and `shared_queue`.
        let rn_steal = Arc::clone(&run_next);
        let sq_steal = Arc::clone(&shared_queue);
        let ex_steal = Arc::clone(&executed_mask);
        let stealer = thread::spawn(move || {
            if let Some(t) = rn_steal.take() {
                let bit = 1usize << t;
                assert_eq!(
                    ex_steal.fetch_or(bit, Ordering::AcqRel) & bit,
                    0,
                    "duplicate stolen execution!"
                );
            }
            if let Some(t) = sq_steal.lock().unwrap().pop() {
                let bit = 1usize << t;
                assert_eq!(
                    ex_steal.fetch_or(bit, Ordering::AcqRel) & bit,
                    0,
                    "duplicate stolen execution!"
                );
            }
        });

        owner.join().unwrap();
        stealer.join().unwrap();

        // Both task 1 and task 2 MUST execute exactly once (zero loss, zero duplicate)!
        assert_eq!(
            executed_mask.load(Ordering::Acquire),
            (1 << 1) | (1 << 2),
            "task lost in run-next/steal/flush!"
        );
    });
}

#[test]
fn loom_pinned_wake_state_zero_lost_wakeups_producer_vs_park() {
    loom::model(|| {
        let wake_state = Arc::new(PinnedWakeState::new());
        let pending = Arc::new(AtomicUsize::new(0));
        let notify = Arc::new(loom::sync::Notify::new());
        let wake_calls = Arc::new(AtomicUsize::new(0));
        let processed = Arc::new(AtomicUsize::new(0));

        // Producer thread races with consumer's `begin_drain -> drain -> try_park`.
        let ws = Arc::clone(&wake_state);
        let p = Arc::clone(&pending);
        let n = Arc::clone(&notify);
        let wc = Arc::clone(&wake_calls);
        let producer = thread::spawn(move || {
            p.fetch_add(1, Ordering::Release);
            if ws.signal() {
                wc.fetch_add(1, Ordering::Relaxed);
                n.notify();
            }
        });

        // Consumer runs `begin_drain -> drain -> try_park` until the item is consumed.
        loop {
            wake_state.begin_drain();
            let taken = pending.swap(0, Ordering::AcqRel);
            let total = processed.fetch_add(taken, Ordering::AcqRel) + taken;
            if total == 1 {
                break;
            }
            if wake_state.try_park() {
                notify.wait();
                wake_state.unpark_if_parked();
            }
        }

        producer.join().unwrap();

        assert_eq!(pending.load(Ordering::Acquire), 0, "lost wakeup!");
        assert_eq!(processed.load(Ordering::Acquire), 1, "missed message!");
        assert!(wake_calls.load(Ordering::Relaxed) <= 1);
    });
}

#[test]
fn loom_pinned_wake_state_two_producers_coalesce_single_wakeup() {
    loom::model(|| {
        let wake_state = Arc::new(PinnedWakeState::new());
        let pending = Arc::new(AtomicUsize::new(0));
        let notify = Arc::new(loom::sync::Notify::new());
        let wake_calls = Arc::new(AtomicUsize::new(0));

        // Consumer transitions to PARKED first, then two cross-core producers race `signal()`.
        assert!(wake_state.try_park());

        let mut producers = Vec::new();
        for _ in 0..2 {
            let ws = Arc::clone(&wake_state);
            let p = Arc::clone(&pending);
            let n = Arc::clone(&notify);
            let wc = Arc::clone(&wake_calls);
            producers.push(thread::spawn(move || {
                p.fetch_add(1, Ordering::Release);
                if ws.signal() {
                    wc.fetch_add(1, Ordering::Relaxed);
                    n.notify();
                }
            }));
        }

        for p in producers {
            p.join().unwrap();
        }
        // `loom::sync::Notify` permits spurious wakeups, so we join both producers
        // first and then assert that the parked state coalesced their two concurrent
        // `signal()` calls into EXACTLY ONE wakeup (`wake_calls == 1`).
        wake_state.begin_drain();
        let taken = pending.swap(0, Ordering::AcqRel);
        assert_eq!(taken, 2, "both messages must be visible after coalesced wakeup");
        assert_eq!(
            wake_calls.load(Ordering::Acquire),
            1,
            "concurrent producers must coalesce into a single wakeup"
        );
    });
}

#[test]
fn loom_sched_state_two_channel_readonly_check_zero_lost_wakeups() {
    // Directly verifies P0-5: business channel (`biz_pending`) and isolated
    // control channel (`sys_pending`) with read-only empty check on the other
    // channel during `finish_turn`, ensuring `SeqCst` prevents lost wakeups.
    loom::model(|| {
        let sched = Arc::new(SchedState::new());
        let biz_pending = Arc::new(AtomicUsize::new(1));
        let sys_pending = Arc::new(AtomicUsize::new(0));
        let biz_done = Arc::new(AtomicUsize::new(0));
        let sys_done = Arc::new(AtomicUsize::new(0));

        // Pre-schedule initial business turn.
        assert!(sched.try_schedule());

        let drain_all = |sched: &SchedState,
                         biz: &AtomicUsize,
                         sys: &AtomicUsize,
                         bd: &AtomicUsize,
                         sd: &AtomicUsize| {
            loop {
                if !sched.begin_turn() {
                    return;
                }
                // Read-only fast-path check on `sys` (matches `has_sys_work()`).
                if sys.load(Ordering::SeqCst) > 0 {
                    let s = sys.swap(0, Ordering::SeqCst);
                    sd.fetch_add(s, Ordering::AcqRel);
                }
                if biz.load(Ordering::SeqCst) > 0 {
                    let b = biz.swap(0, Ordering::SeqCst);
                    bd.fetch_add(b, Ordering::AcqRel);
                }
                let more = sys.load(Ordering::SeqCst) > 0 || biz.load(Ordering::SeqCst) > 0;
                match sched.finish_turn(more) {
                    TurnNext::Idle | TurnNext::Closed => return,
                    TurnNext::Reschedule => {}
                }
            }
        };

        let sched_prod = Arc::clone(&sched);
        let biz_prod = Arc::clone(&biz_pending);
        let sys_prod = Arc::clone(&sys_pending);
        let biz_done_prod = Arc::clone(&biz_done);
        let sys_done_prod = Arc::clone(&sys_done);
        let sys_producer = thread::spawn(move || {
            sys_prod.fetch_add(1, Ordering::SeqCst);
            if sched_prod.try_schedule() {
                drain_all(
                    &sched_prod,
                    &biz_prod,
                    &sys_prod,
                    &biz_done_prod,
                    &sys_done_prod,
                );
            }
        });

        drain_all(&sched, &biz_pending, &sys_pending, &biz_done, &sys_done);
        sys_producer.join().unwrap();

        assert_eq!(biz_done.load(Ordering::Acquire), 1, "lost business item!");
        assert_eq!(sys_done.load(Ordering::Acquire), 1, "lost sys command!");
    });
}
