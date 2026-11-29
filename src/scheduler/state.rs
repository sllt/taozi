#![forbid(unsafe_code)]

//! Lock-free actor scheduling state machine (`SchedState`) and stealable
//! `RunNextSlot` primitive, shared between production runtime and exhaustive
//! Loom concurrency model tests.

#[cfg(not(loom))]
mod sync {
    use crossbeam_queue::ArrayQueue;

    pub use std::sync::atomic::{AtomicU8, Ordering};

    /// Lock-free 1-element stealable `run-next` slot (0 heap alloc on push/pop).
    pub struct RunNextSlot<T>(ArrayQueue<T>);

    impl<T> Default for RunNextSlot<T> {
        fn default() -> Self {
            Self::new()
        }
    }

    impl<T> RunNextSlot<T> {
        pub fn new() -> Self {
            Self(ArrayQueue::new(1))
        }

        /// Places `item` into the slot. If an older item was already sitting in
        /// the slot (second-send flush), evicts and returns the older item so
        /// the caller flushes it to the shared queue.
        #[inline]
        pub fn push_or_evict(&self, mut item: T) -> Option<T> {
            match self.0.push(item) {
                Ok(()) => None,
                Err(returned) => {
                    item = returned;
                    let evicted = self.0.pop();
                    match self.0.push(item) {
                        Ok(()) => evicted,
                        Err(still_rejected) => {
                            // Extremely rare race where a sibling refilled immediately
                            // after pop: caller flushes `still_rejected` to shared queue.
                            debug_assert!(evicted.is_none());
                            Some(still_rejected)
                        }
                    }
                }
            }
        }

        /// Atomically takes the item (used by owner worker, sibling stealer, or shutdown drain).
        #[inline]
        pub fn take(&self) -> Option<T> {
            self.0.pop()
        }

        /// Returns `true` if the slot currently holds no item.
        #[inline]
        pub fn is_empty(&self) -> bool {
            self.0.is_empty()
        }
    }
}

#[cfg(loom)]
mod sync {
    pub use loom::sync::atomic::{AtomicU8, Ordering};

    pub struct RunNextSlot<T>(loom::sync::Mutex<Option<T>>);

    impl<T> Default for RunNextSlot<T> {
        fn default() -> Self {
            Self::new()
        }
    }

    impl<T> RunNextSlot<T> {
        pub fn new() -> Self {
            Self(loom::sync::Mutex::new(None))
        }

        #[allow(clippy::missing_panics_doc)]
        pub fn push_or_evict(&self, item: T) -> Option<T> {
            self.0
                .lock()
                .expect("loom run_next mutex poisoned")
                .replace(item)
        }

        #[allow(clippy::missing_panics_doc)]
        pub fn take(&self) -> Option<T> {
            self.0
                .lock()
                .expect("loom run_next mutex poisoned")
                .take()
        }

        #[allow(clippy::missing_panics_doc)]
        pub fn is_empty(&self) -> bool {
            self.0
                .lock()
                .expect("loom run_next mutex poisoned")
                .is_none()
        }
    }
}

use sync::{AtomicU8, Ordering};
pub use sync::RunNextSlot;

const IDLE: u8 = 0;
const SCHEDULED: u8 = 1;
const RUNNING: u8 = 2;
const RUNNING_NOTIFIED: u8 = 3;
const CLOSED: u8 = 4;

/// Action returned by [`SchedState::finish_turn`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TurnNext {
    /// Actor cleanly transitioned `RUNNING -> IDLE`; no further scheduling needed.
    Idle,
    /// More work exists or arrived concurrently (`RUNNING_NOTIFIED -> SCHEDULED`);
    /// caller MUST re-enqueue the actor (e.g. via `run-next` or shard queue).
    Reschedule,
    /// Actor was permanently closed; caller MUST NOT reschedule.
    Closed,
}

/// Single-atomic `Idle <-> Scheduled <-> Running <-> RunningNotified <-> Closed`
/// actor scheduling state machine guaranteeing zero lost wakeups and at-most-once
/// concurrent execution.
pub struct SchedState {
    state: AtomicU8,
}

impl Default for SchedState {
    fn default() -> Self {
        Self::new()
    }
}

impl SchedState {
    /// Creates a new scheduling state initialized to `IDLE`.
    #[inline]
    pub fn new() -> Self {
        Self {
            state: AtomicU8::new(IDLE),
        }
    }

    /// Creates a new scheduling state initialized to `RUNNING` (used while
    /// `Actor::on_start` executes before `install_actor` completes, preventing
    /// any concurrent self-send / zero-delay timer from scheduling `run_turn`
    /// before the actor state is installed).
    #[inline]
    pub fn new_running() -> Self {
        Self {
            state: AtomicU8::new(RUNNING),
        }
    }

    /// Attempts to schedule the actor after enqueueing new work.
    ///
    /// Returns `true` if the caller won the `IDLE -> SCHEDULED` transition and
    /// MUST push the actor into the executor. Returns `false` if the actor is
    /// already scheduled, running (promoted to `RUNNING_NOTIFIED`), or closed.
    ///
    /// Uses `SeqCst` ordering to form a total order with two-channel mailbox
    /// (`sys_len` + `batch_state`) publishes and read-only empty checks, making
    /// Store-Buffering lost wakeups impossible on ARMv8.3 (`LDAPR`) / RISC-V.
    #[inline]
    pub fn try_schedule(&self) -> bool {
        // C++20 §31.4 guarantees `SeqCst` loads participate in the global total
        // order `S` with `sys_len`/`batch_state` `SeqCst` RMWs and `begin_turn()`
        // `SeqCst` CAS without writing to the cache line. Loom 0.7 only models
        // `SeqCst` total order via explicit `fence(SeqCst)`.
        #[cfg(loom)]
        loom::sync::atomic::fence(Ordering::SeqCst);
        let mut cur = self.state.load(Ordering::SeqCst);
        loop {
            match cur {
                IDLE => {
                    match self.state.compare_exchange_weak(
                        IDLE,
                        SCHEDULED,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    ) {
                        Ok(_) => return true,
                        Err(actual) => cur = actual,
                    }
                }
                RUNNING => {
                    match self.state.compare_exchange_weak(
                        RUNNING,
                        RUNNING_NOTIFIED,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    ) {
                        Ok(_) => return false,
                        Err(actual) => cur = actual,
                    }
                }
                SCHEDULED | RUNNING_NOTIFIED | CLOSED => return false,
                _ => unreachable!("invalid SchedState value"),
            }
        }
    }

    /// Transitions `SCHEDULED -> RUNNING` when a worker begins executing a turn.
    ///
    /// Returns `false` if the actor is already `CLOSED` (or not `SCHEDULED`).
    #[inline]
    pub fn begin_turn(&self) -> bool {
        let ok = self
            .state
            .compare_exchange(SCHEDULED, RUNNING, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok();
        #[cfg(loom)]
        if ok {
            loom::sync::atomic::fence(Ordering::SeqCst);
        }
        ok
    }

    /// Completes a turn and transitions out of `RUNNING` / `RUNNING_NOTIFIED`.
    ///
    /// If `has_more_work` is `true`, transitions directly to `SCHEDULED` unless
    /// closed. Otherwise attempts `RUNNING -> IDLE`; if a concurrent producer
    /// set `RUNNING_NOTIFIED`, atomically promotes to `SCHEDULED` so the wakeup
    /// is never lost.
    #[inline]
    pub fn finish_turn(&self, has_more_work: bool) -> TurnNext {
        if has_more_work {
            return self.transition_running_to_scheduled();
        }

        match self
            .state
            .compare_exchange(RUNNING, IDLE, Ordering::SeqCst, Ordering::SeqCst)
        {
            Ok(_) => TurnNext::Idle,
            Err(RUNNING_NOTIFIED) => self.transition_running_to_scheduled(),
            Err(CLOSED) => TurnNext::Closed,
            Err(other) => unreachable!("unexpected SchedState {other} in finish_turn"),
        }
    }

    /// Permanently marks this actor `CLOSED`.
    #[inline]
    pub fn mark_closed(&self) {
        self.state.swap(CLOSED, Ordering::SeqCst);
    }

    /// Returns `true` if permanently `CLOSED`.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.state.load(Ordering::Acquire) == CLOSED
    }

    #[inline]
    fn transition_running_to_scheduled(&self) -> TurnNext {
        let mut cur = self.state.load(Ordering::SeqCst);
        loop {
            match cur {
                RUNNING | RUNNING_NOTIFIED => {
                    match self.state.compare_exchange_weak(
                        cur,
                        SCHEDULED,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    ) {
                        Ok(_) => return TurnNext::Reschedule,
                        Err(actual) => cur = actual,
                    }
                }
                CLOSED => return TurnNext::Closed,
                other => unreachable!("unexpected SchedState {other} while rescheduling"),
            }
        }
    }
}

const PINNED_AWAKE: u8 = 0;
const PINNED_NOTIFIED: u8 = 1;
const PINNED_PARKED: u8 = 2;

/// Single-atomic wake coalescing state machine (`AWAKE <-> NOTIFIED <-> PARKED`)
/// for Tier B (`Pinned`) shard drivers.
///
/// Every producer (`signal`) and the shard driver (`begin_drain`, `try_park`,
/// `unpark`) performs `AcqRel` RMWs on this single `AtomicU8`, forming a total
/// modification order that makes Store-Buffering lost wakeups impossible without
/// needing `SeqCst` fences.
pub struct PinnedWakeState {
    state: AtomicU8,
}

impl Default for PinnedWakeState {
    fn default() -> Self {
        Self::new()
    }
}

impl PinnedWakeState {
    /// Creates a new wake state initialized to `AWAKE`.
    #[inline]
    pub fn new() -> Self {
        Self {
            state: AtomicU8::new(PINNED_AWAKE),
        }
    }

    /// Signals newly arrived cross-core work.
    ///
    /// Returns `true` **only** if the driver was `PARKED` (meaning the caller
    /// MUST invoke `Notify::notify_one()`). Concurrent bursts coalesce into a
    /// single `true` return.
    #[inline]
    pub fn signal(&self) -> bool {
        self.state.swap(PINNED_NOTIFIED, Ordering::AcqRel) == PINNED_PARKED
    }

    /// Resets state to `AWAKE` before draining queues at the top of a driver turn.
    #[inline]
    pub fn begin_drain(&self) {
        self.state.swap(PINNED_AWAKE, Ordering::AcqRel);
    }

    /// Attempts to transition `AWAKE -> PARKED` after queues appeared empty.
    ///
    /// Returns `true` if safe to park; returns `false` if a producer raced and
    /// set `NOTIFIED` (caller MUST re-drain without parking).
    #[inline]
    pub fn try_park(&self) -> bool {
        self.state
            .compare_exchange(
                PINNED_AWAKE,
                PINNED_PARKED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    /// Restores `PARKED -> AWAKE` if woken locally (e.g. via `DRIVER_WAKER`).
    #[inline]
    pub fn unpark_if_parked(&self) {
        let _ = self.state.compare_exchange(
            PINNED_PARKED,
            PINNED_AWAKE,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}
