#![forbid(unsafe_code)]

//! Sharded `DelayQueue` timer wheel (`L0.4`).
//!
//! Each scheduler shard owns ONE background Tokio task driving a
//! `tokio_util::time::DelayQueue`, so 100,000 idle actors with pending timers
//! consume only `O(shards)` (constant) Tokio background tasks.

use std::collections::HashMap;
use std::future::poll_fn;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use tokio::runtime::Handle;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::time::{DelayQueue, delay_queue};

type TimerCallback = Box<dyn FnOnce() + Send + 'static>;

enum TimerCmd {
    Insert {
        id: u64,
        delay: Duration,
        flag: Arc<AtomicBool>,
        action: TimerCallback,
    },
    Cancel {
        id: u64,
    },
    Shutdown,
}

/// Handle to a scheduled `send_after` timer.
///
/// Dropping `TimerRef` **detaches** the timer (it remains armed and will fire
/// on schedule unless the actor incarnation stops first or [`Self::cancel`] is called).
#[derive(Clone, Debug)]
pub struct TimerRef {
    id: u64,
    active: Arc<AtomicBool>,
    cmd_tx: mpsc::UnboundedSender<TimerCmd>,
}

impl TimerRef {
    /// Attempts to cancel the pending timer.
    ///
    /// Returns `true` if this call successfully canceled an unfired timer, or
    /// `false` if it had already fired or been canceled.
    pub fn cancel(&self) -> bool {
        if self.active.swap(false, Ordering::AcqRel) {
            let _ = self.cmd_tx.send(TimerCmd::Cancel { id: self.id });
            true
        } else {
            false
        }
    }

    /// Returns `true` if the timer is still pending (neither fired nor canceled).
    #[inline]
    pub fn is_pending(&self) -> bool {
        self.active.load(Ordering::Acquire)
    }
}

struct TimerShard {
    tx: mpsc::UnboundedSender<TimerCmd>,
}

/// Constant-task-count sharded timer wheel backed by `tokio_util::time::DelayQueue`.
pub(crate) struct ShardedTimers {
    shards: Box<[TimerShard]>,
    next_id: AtomicU64,
    #[cfg(test)]
    pending_count: Arc<AtomicUsize>,
    handles: Mutex<Vec<JoinHandle<()>>>,
}

impl ShardedTimers {
    pub(crate) fn start(rt: &Handle, shard_count: usize) -> Self {
        let count = shard_count.max(1);
        let pending_count = Arc::new(AtomicUsize::new(0));
        let mut shards = Vec::with_capacity(count);
        let mut handles = Vec::with_capacity(count);

        for _ in 0..count {
            let (tx, rx) = mpsc::unbounded_channel();
            let pending = Arc::clone(&pending_count);
            handles.push(rt.spawn(async move {
                timer_shard_loop(rx, pending).await;
            }));
            shards.push(TimerShard { tx });
        }

        Self {
            shards: shards.into_boxed_slice(),
            next_id: AtomicU64::new(1),
            #[cfg(test)]
            pending_count,
            handles: Mutex::new(handles),
        }
    }

    /// Schedules `action` to fire after `delay` on the shard selected by `routing_key`.
    pub(crate) fn schedule(
        &self,
        routing_key: u64,
        delay: Duration,
        action: TimerCallback,
    ) -> Result<TimerRef, TimerCallback> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let shard_count = self.shards.len() as u64;
        let shard_idx = usize::try_from(routing_key % shard_count).unwrap_or(0);
        let active = Arc::new(AtomicBool::new(true));
        let cmd = TimerCmd::Insert {
            id,
            delay,
            flag: Arc::clone(&active),
            action,
        };

        if let Err(mpsc::error::SendError(TimerCmd::Insert { action, .. })) =
            self.shards[shard_idx].tx.send(cmd)
        {
            return Err(action);
        }

        Ok(TimerRef {
            id,
            active,
            cmd_tx: self.shards[shard_idx].tx.clone(),
        })
    }

    /// Number of currently live timer shards (constant regardless of actor count).
    #[cfg(test)]
    #[inline]
    pub(crate) fn shard_count(&self) -> usize {
        self.shards.len()
    }

    #[cfg(test)]
    pub(crate) fn pending_count(&self) -> usize {
        self.pending_count.load(Ordering::Acquire)
    }

    pub(crate) async fn shutdown(&self) {
        for shard in &self.shards {
            let _ = shard.tx.send(TimerCmd::Shutdown);
        }
        let handles = {
            let mut guard = self
                .handles
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            std::mem::take(&mut *guard)
        };
        for h in handles {
            let _ = h.await;
        }
    }
}

struct TimerEntry {
    id: u64,
    active: Arc<AtomicBool>,
    action: TimerCallback,
}

fn drop_timer_action_safely(action: TimerCallback) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(action)));
}

enum TimerCmdOutcome {
    Continue,
    YieldZeroBurst,
    Shutdown,
}

fn handle_timer_cmd(
    cmd: Option<TimerCmd>,
    queue: &mut DelayQueue<TimerEntry>,
    keys: &mut HashMap<u64, delay_queue::Key>,
    pending_count: &AtomicUsize,
    zero_burst: &mut usize,
) -> TimerCmdOutcome {
    match cmd {
        Some(TimerCmd::Insert {
            id,
            delay,
            flag,
            action,
        }) => {
            if delay.is_zero() {
                if flag.swap(false, Ordering::AcqRel) {
                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(action));
                } else {
                    drop_timer_action_safely(action);
                }
                *zero_burst += 1;
                if *zero_burst >= 32 {
                    *zero_burst = 0;
                    return TimerCmdOutcome::YieldZeroBurst;
                }
            } else if flag.load(Ordering::Acquire) {
                let key = queue.insert(
                    TimerEntry {
                        id,
                        active: flag,
                        action,
                    },
                    delay,
                );
                keys.insert(id, key);
                pending_count.fetch_add(1, Ordering::Relaxed);
                *zero_burst = 0;
            } else {
                drop_timer_action_safely(action);
            }
            TimerCmdOutcome::Continue
        }
        Some(TimerCmd::Cancel { id }) => {
            if let Some(key) = keys.remove(&id) {
                let removed = queue.remove(&key);
                pending_count.fetch_sub(1, Ordering::Relaxed);
                drop_timer_action_safely(removed.into_inner().action);
            }
            TimerCmdOutcome::Continue
        }
        Some(TimerCmd::Shutdown) | None => TimerCmdOutcome::Shutdown,
    }
}

async fn timer_shard_loop(
    mut rx: mpsc::UnboundedReceiver<TimerCmd>,
    pending_count: Arc<AtomicUsize>,
) {
    let mut queue: DelayQueue<TimerEntry> = DelayQueue::new();
    let mut keys: HashMap<u64, delay_queue::Key> = HashMap::new();
    let mut zero_burst: usize = 0;

    loop {
        if queue.is_empty() {
            match handle_timer_cmd(
                rx.recv().await,
                &mut queue,
                &mut keys,
                &pending_count,
                &mut zero_burst,
            ) {
                TimerCmdOutcome::Continue => {}
                TimerCmdOutcome::YieldZeroBurst => tokio::task::yield_now().await,
                TimerCmdOutcome::Shutdown => break,
            }
            continue;
        }

        tokio::select! {
            cmd = rx.recv() => {
                match handle_timer_cmd(
                    cmd,
                    &mut queue,
                    &mut keys,
                    &pending_count,
                    &mut zero_burst,
                ) {
                    TimerCmdOutcome::Continue => {}
                    TimerCmdOutcome::YieldZeroBurst => tokio::task::yield_now().await,
                    TimerCmdOutcome::Shutdown => break,
                }
            }
            expired = poll_fn(|cx| match queue.poll_expired(cx) {
                Poll::Ready(Some(item)) => Poll::Ready(Some(item.into_inner())),
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            }) => {
                zero_burst = 0;
                if let Some(entry) = expired {
                    keys.remove(&entry.id);
                    pending_count.fetch_sub(1, Ordering::Relaxed);
                    if entry.active.swap(false, Ordering::AcqRel) {
                        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                            entry.action,
                        ));
                    } else {
                        drop_timer_action_safely(entry.action);
                    }
                }
            }
        }
    }

    // Drain any remaining entries cleanly on shutdown inside `catch_unwind`.
    let remaining = keys.len();
    for (_, key) in keys.drain() {
        let removed = queue.remove(&key);
        drop_timer_action_safely(removed.into_inner().action);
    }
    queue.clear();
    if remaining > 0 {
        pending_count.fetch_sub(remaining, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;

    #[tokio::test]
    async fn sharded_timers_fire_detach_and_cancel() {
        let timers = ShardedTimers::start(&Handle::current(), 2);
        assert_eq!(timers.shard_count(), 2);

        let fired = Arc::new(AtomicUsize::new(0));

        // Detached timer (TimerRef dropped) still fires!
        let f1 = Arc::clone(&fired);
        let t1 = timers
            .schedule(1, Duration::from_millis(15), Box::new(move || {
                f1.fetch_add(1, Ordering::AcqRel);
            }))
            .ok()
            .unwrap();
        drop(t1);

        // Canceled timer must NOT fire!
        let f2 = Arc::clone(&fired);
        let t2 = timers
            .schedule(2, Duration::from_millis(20), Box::new(move || {
                f2.fetch_add(100, Ordering::AcqRel);
            }))
            .ok()
            .unwrap();
        assert!(t2.is_pending());
        assert!(t2.cancel());
        assert!(!t2.cancel());
        assert!(!t2.is_pending());

        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(fired.load(Ordering::Acquire), 1);
        assert_eq!(timers.pending_count(), 0);

        timers.shutdown().await;
    }
}
