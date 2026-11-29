//! Exhaustive Loom concurrency tests for the 6-bit single-atomic `RawCallSlot`.
//!
//! Run with:
//! `RUSTFLAGS="--cfg loom" cargo test --test loom_call_slot --release`

#![cfg(loom)]
#![forbid(unsafe_code)]

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc as StdArc;
use std::task::{Context, Poll, Wake, Waker};

use loom::sync::Arc;
use loom::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use loom::thread;
use taozi::call::{CallSlotPool, SlotOutcome};
use taozi::error::{CallFailure, Infallible};

struct LoomWaker {
    woken: AtomicBool,
    wake_count: AtomicUsize,
}

impl LoomWaker {
    fn new() -> StdArc<Self> {
        StdArc::new(Self {
            woken: AtomicBool::new(false),
            wake_count: AtomicUsize::new(0),
        })
    }

    fn is_woken(&self) -> bool {
        self.woken.load(Ordering::Acquire)
    }
}

impl Wake for LoomWaker {
    fn wake(self: StdArc<Self>) {
        self.woken.store(true, Ordering::Release);
        self.wake_count.fetch_add(1, Ordering::AcqRel);
    }

    fn wake_by_ref(self: &StdArc<Self>) {
        self.woken.store(true, Ordering::Release);
        self.wake_count.fetch_add(1, Ordering::AcqRel);
    }
}

struct InlineTracked {
    drops: Arc<AtomicUsize>,
}

impl Drop for InlineTracked {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::AcqRel);
    }
}

struct HeapTracked {
    _pad: [u64; 4], // > 24B -> exercises boxed payload path
    drops: Arc<AtomicUsize>,
}

impl Drop for HeapTracked {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::AcqRel);
    }
}

#[test]
fn loom_reply_vs_poll_zero_lost_wakeups() {
    loom::model(|| {
        let pool = CallSlotPool::new(2);
        let (mut fut, ticket) = pool.alloc_ticket::<u64, Infallible>();

        let writer = thread::spawn(move || {
            ticket.reply(42);
        });

        let waker_state = LoomWaker::new();
        let waker = Waker::from(StdArc::clone(&waker_state));
        let mut cx = Context::from_waker(&waker);

        match Pin::new(&mut fut).poll(&mut cx) {
            Poll::Ready(out) => {
                assert_eq!(out, SlotOutcome::Replied(Ok(42)));
                writer.join().unwrap();
            }
            Poll::Pending => {
                writer.join().unwrap();
                assert!(waker_state.is_woken(), "lost wakeup detected!");
                assert_eq!(
                    Pin::new(&mut fut).poll(&mut cx),
                    Poll::Ready(SlotOutcome::Replied(Ok(42)))
                );
            }
        }

        assert_eq!(pool.idle_len(), 1);
    });
}

#[test]
fn loom_spurious_repoll_different_waker_vs_reply() {
    loom::model(|| {
        let pool = CallSlotPool::new(2);
        let (mut fut, ticket) = pool.alloc_ticket::<u64, Infallible>();

        let waker1_state = LoomWaker::new();
        let waker1 = Waker::from(StdArc::clone(&waker1_state));
        let mut cx1 = Context::from_waker(&waker1);
        assert!(Pin::new(&mut fut).poll(&mut cx1).is_pending());

        let writer = thread::spawn(move || {
            ticket.reply(99);
        });

        let waker2_state = LoomWaker::new();
        let waker2 = Waker::from(StdArc::clone(&waker2_state));
        let mut cx2 = Context::from_waker(&waker2);

        match Pin::new(&mut fut).poll(&mut cx2) {
            Poll::Ready(out) => {
                assert_eq!(out, SlotOutcome::Replied(Ok(99)));
                writer.join().unwrap();
            }
            Poll::Pending => {
                writer.join().unwrap();
                assert!(
                    waker2_state.is_woken(),
                    "lost wakeup after spurious re-poll with new waker!"
                );
                assert_eq!(
                    Pin::new(&mut fut).poll(&mut cx2),
                    Poll::Ready(SlotOutcome::Replied(Ok(99)))
                );
            }
        }

        assert_eq!(pool.idle_len(), 1);
    });
}

#[test]
fn loom_spurious_repoll_same_waker_vs_reply() {
    loom::model(|| {
        let pool = CallSlotPool::new(2);
        let (mut fut, ticket) = pool.alloc_ticket::<u64, Infallible>();

        let waker_state = LoomWaker::new();
        let waker = Waker::from(StdArc::clone(&waker_state));
        let mut cx = Context::from_waker(&waker);
        assert!(Pin::new(&mut fut).poll(&mut cx).is_pending());

        let writer = thread::spawn(move || {
            ticket.reply(101);
        });

        // Spurious re-poll with identical waker (`will_wake == true` branch).
        match Pin::new(&mut fut).poll(&mut cx) {
            Poll::Ready(out) => {
                assert_eq!(out, SlotOutcome::Replied(Ok(101)));
                writer.join().unwrap();
            }
            Poll::Pending => {
                writer.join().unwrap();
                assert!(
                    waker_state.is_woken(),
                    "lost wakeup after spurious re-poll with same waker!"
                );
                assert_eq!(
                    Pin::new(&mut fut).poll(&mut cx),
                    Poll::Ready(SlotOutcome::Replied(Ok(101)))
                );
            }
        }

        assert_eq!(pool.idle_len(), 1);
    });
}

#[test]
fn loom_concurrent_reply_vs_cancel_with_prior_poll_heap_payload() {
    loom::model(|| {
        let pool = CallSlotPool::new(2);
        let drops = Arc::new(AtomicUsize::new(0));
        let (mut fut, ticket) = pool.alloc_ticket::<HeapTracked, Infallible>();

        let waker_state = LoomWaker::new();
        let waker = Waker::from(StdArc::clone(&waker_state));
        let mut cx = Context::from_waker(&waker);
        assert!(Pin::new(&mut fut).poll(&mut cx).is_pending());

        let drops_w = Arc::clone(&drops);
        let writer = thread::spawn(move || {
            ticket.reply(HeapTracked {
                _pad: [7; 4],
                drops: drops_w,
            });
        });

        drop(fut);
        writer.join().unwrap();

        assert_eq!(drops.load(Ordering::Acquire), 1);
        assert_eq!(pool.idle_len(), 1);
    });
}

#[test]
fn loom_concurrent_reply_vs_cancel_without_prior_poll() {
    loom::model(|| {
        let pool = CallSlotPool::new(2);

        // Inline Drop payload with WAKER_SET == 0
        let drops_in = Arc::new(AtomicUsize::new(0));
        let (fut_in, ticket_in) = pool.alloc_ticket::<InlineTracked, Infallible>();
        let drops_in_w = Arc::clone(&drops_in);
        let t1 = thread::spawn(move || {
            ticket_in.reply(InlineTracked { drops: drops_in_w });
        });
        drop(fut_in);
        t1.join().unwrap();
        assert_eq!(drops_in.load(Ordering::Acquire), 1);
        assert_eq!(pool.idle_len(), 1);

        // Heap Drop payload with WAKER_SET == 0 (reusing slot!)
        let drops_heap = Arc::new(AtomicUsize::new(0));
        let (fut_heap, ticket_heap) = pool.alloc_ticket::<HeapTracked, Infallible>();
        let drops_heap_w = Arc::clone(&drops_heap);
        let t2 = thread::spawn(move || {
            ticket_heap.reply(HeapTracked {
                _pad: [3; 4],
                drops: drops_heap_w,
            });
        });
        drop(fut_heap);
        t2.join().unwrap();
        assert_eq!(drops_heap.load(Ordering::Acquire), 1);
        assert_eq!(pool.idle_len(), 1);
    });
}

#[test]
fn loom_raw_reply_drop_no_reply_vs_poll() {
    loom::model(|| {
        let pool = CallSlotPool::new(2);
        let (mut fut, raw) = pool.alloc::<u64, Infallible>();

        let writer = thread::spawn(move || {
            drop(raw);
        });

        let waker_state = LoomWaker::new();
        let waker = Waker::from(StdArc::clone(&waker_state));
        let mut cx = Context::from_waker(&waker);

        match Pin::new(&mut fut).poll(&mut cx) {
            Poll::Ready(out) => {
                assert_eq!(out, SlotOutcome::Failed(CallFailure::NoReply));
                writer.join().unwrap();
            }
            Poll::Pending => {
                writer.join().unwrap();
                assert!(waker_state.is_woken(), "lost wakeup on NoReply drop!");
                assert_eq!(
                    Pin::new(&mut fut).poll(&mut cx),
                    Poll::Ready(SlotOutcome::Failed(CallFailure::NoReply))
                );
            }
        }

        assert_eq!(pool.idle_len(), 1);
    });
}

#[test]
fn loom_raw_reply_drop_no_reply_vs_cancel() {
    loom::model(|| {
        let pool = CallSlotPool::new(2);

        // Without prior poll
        let (fut1, raw1) = pool.alloc::<u64, Infallible>();
        let t1 = thread::spawn(move || {
            drop(raw1);
        });
        drop(fut1);
        t1.join().unwrap();
        assert_eq!(pool.idle_len(), 1);

        // With prior poll (WAKER_SET == 1)
        let (mut fut2, raw2) = pool.alloc::<u64, Infallible>();
        let waker_state = LoomWaker::new();
        let waker = Waker::from(StdArc::clone(&waker_state));
        let mut cx = Context::from_waker(&waker);
        assert!(Pin::new(&mut fut2).poll(&mut cx).is_pending());

        let t2 = thread::spawn(move || {
            drop(raw2);
        });
        drop(fut2);
        t2.join().unwrap();
        assert_eq!(pool.idle_len(), 1);
    });
}

#[test]
fn loom_fail_vs_poll_and_spurious_repoll() {
    loom::model(|| {
        let pool = CallSlotPool::new(2);
        let (mut fut, raw) = pool.alloc::<u64, Infallible>();

        let waker1_state = LoomWaker::new();
        let waker1 = Waker::from(StdArc::clone(&waker1_state));
        let mut cx1 = Context::from_waker(&waker1);
        assert!(Pin::new(&mut fut).poll(&mut cx1).is_pending());

        let writer = thread::spawn(move || {
            raw.fail(CallFailure::TargetStopped);
        });

        let waker2_state = LoomWaker::new();
        let waker2 = Waker::from(StdArc::clone(&waker2_state));
        let mut cx2 = Context::from_waker(&waker2);

        match Pin::new(&mut fut).poll(&mut cx2) {
            Poll::Ready(out) => {
                assert_eq!(out, SlotOutcome::Failed(CallFailure::TargetStopped));
                writer.join().unwrap();
            }
            Poll::Pending => {
                writer.join().unwrap();
                assert!(waker2_state.is_woken(), "lost wakeup on fail + re-poll!");
                assert_eq!(
                    Pin::new(&mut fut).poll(&mut cx2),
                    Poll::Ready(SlotOutcome::Failed(CallFailure::TargetStopped))
                );
            }
        }

        assert_eq!(pool.idle_len(), 1);
    });
}

#[test]
fn loom_is_canceled_vs_drop() {
    loom::model(|| {
        let pool = CallSlotPool::new(2);
        let (fut, ticket) = pool.alloc_ticket::<u64, Infallible>();

        let writer = thread::spawn(move || {
            let canceled = ticket.is_canceled();
            if !canceled {
                ticket.reply(7);
            }
        });

        drop(fut);
        writer.join().unwrap();
        assert_eq!(pool.idle_len(), 1);
    });
}

#[test]
fn loom_pool_overflow_and_concurrent_recycle() {
    loom::model(|| {
        // Capacity 1 with 2 in-flight calls racing to recycle into the same pool.
        let pool = CallSlotPool::new(1);
        let (fut1, ticket1) = pool.alloc_ticket::<u64, Infallible>();
        let (fut2, ticket2) = pool.alloc_ticket::<u64, Infallible>();

        let pool_c = pool.clone();
        let t1 = thread::spawn(move || {
            ticket1.reply(1);
            drop(fut1);
            // Concurrent alloc racing with thread 2's recycle!
            let (mut f3, tk3) = pool_c.alloc_ticket::<u64, Infallible>();
            tk3.reply(3);
            let w = Waker::from(LoomWaker::new());
            let mut cx = Context::from_waker(&w);
            assert_eq!(
                Pin::new(&mut f3).poll(&mut cx),
                Poll::Ready(SlotOutcome::Replied(Ok(3)))
            );
        });

        ticket2.reply(2);
        drop(fut2);
        t1.join().unwrap();

        assert_eq!(pool.idle_len(), 1);
    });
}

#[test]
fn loom_fail_vs_cancel_and_concurrent_pool_drop() {
    loom::model(|| {
        let pool = CallSlotPool::new(1);

        // First cycle: fail vs cancel.
        let (fut, raw) = pool.alloc::<u64, Infallible>();
        let writer = thread::spawn(move || {
            raw.fail(CallFailure::ProcessCrashed);
        });
        drop(fut);
        writer.join().unwrap();
        assert_eq!(pool.idle_len(), 1);

        // Second cycle reuses the exact same pooled slot while dropping the pool concurrently.
        let (mut fut2, ticket2) = pool.alloc_ticket::<u64, Infallible>();
        assert_eq!(pool.idle_len(), 0);

        let pool_dropper = thread::spawn(move || {
            drop(pool);
        });

        let writer2 = thread::spawn(move || {
            ticket2.reply(123);
        });

        let waker_state = LoomWaker::new();
        let waker = Waker::from(StdArc::clone(&waker_state));
        let mut cx = Context::from_waker(&waker);
        match Pin::new(&mut fut2).poll(&mut cx) {
            Poll::Ready(out) => {
                assert_eq!(out, SlotOutcome::Replied(Ok(123)));
                writer2.join().unwrap();
            }
            Poll::Pending => {
                writer2.join().unwrap();
                assert!(waker_state.is_woken());
                assert_eq!(
                    Pin::new(&mut fut2).poll(&mut cx),
                    Poll::Ready(SlotOutcome::Replied(Ok(123)))
                );
            }
        }
        pool_dropper.join().unwrap();
    });
}
