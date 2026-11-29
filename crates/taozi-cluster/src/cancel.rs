#![forbid(unsafe_code)]

//! Bounded watermark call-cancellation tracker (`CancelFrame` tombstone GC).
//!
//! Solves the classic QUIC multi-stream race where a `CancelFrame` traveling on
//! Stream 0 (Control) arrives **before** its corresponding `InboxFrame::Call` on
//! Streams `1..=K`:
//! - Sender tracks all active `req_id`s in a `BTreeSet<u64>` and attaches
//!   `min_inflight_req_id` to every `CancelFrame` and periodic `Heartbeat`.
//! - Receiver retains exact tombstones in a **`BTreeSet<u64>`** (`O(log N)`
//!   oldest-entry eviction and `split_off` watermark GC — zero `O(N)` scans
//!   under mutex!) and rejects duplicate in-flight `req_id`s cleanly.

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};

use taozi::CallHandle;

/// Default hard upper bound on per-peer receiver tombstones (defense-in-depth).
pub const DEFAULT_MAX_TOMBSTONES: usize = 65_536;

/// Outbound per-connection active `req_id` tracker computing exact
/// `min_inflight_req_id` watermarks for `ControlFrame::CancelFrame` and `Heartbeat`.
#[derive(Debug)]
pub struct InflightReqSet {
    next_id: u64,
    active: BTreeSet<u64>,
}

impl Default for InflightReqSet {
    fn default() -> Self {
        Self::new()
    }
}

impl InflightReqSet {
    /// Creates a new tracker starting at `req_id = 1`.
    pub const fn new() -> Self {
        Self {
            next_id: 1,
            active: BTreeSet::new(),
        }
    }

    /// Allocates a strictly monotonic non-zero `req_id` and records it in-flight.
    ///
    /// # Panics
    ///
    /// Panics if the 64-bit `req_id` space is exhausted.
    pub fn alloc(&mut self) -> u64 {
        let id = self.next_id;
        assert!(id != 0 && id != u64::MAX, "cluster req_id u64 space exhausted");
        self.next_id += 1;
        self.active.insert(id);
        id
    }

    /// Marks `req_id` as completed normally. Returns `true` if it was active.
    pub fn complete(&mut self, req_id: u64) -> bool {
        self.active.remove(&req_id)
    }

    /// Marks `req_id` as canceled and returns `Some(min_inflight_req_id)` if it
    /// was still active (meaning the caller should transmit `CancelFrame`).
    pub fn cancel(&mut self, req_id: u64) -> Option<u64> {
        if !self.active.remove(&req_id) {
            return None;
        }
        Some(self.min_inflight_req_id())
    }

    /// Returns the smallest `req_id` still in flight, or `next_id` if none are active.
    #[inline]
    pub fn min_inflight_req_id(&self) -> u64 {
        self.active.first().copied().unwrap_or(self.next_id)
    }

    /// Returns the number of currently active in-flight requests.
    #[inline]
    pub fn len(&self) -> usize {
        self.active.len()
    }

    /// Returns `true` if no requests are currently in flight.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.active.is_empty()
    }
}

/// Inbound per-connection cancellation & `O(log N)` bounded watermark tombstone table.
#[derive(Debug)]
pub struct CancelTombstones {
    inflight: HashMap<u64, CallHandle>,
    tombstones: BTreeSet<u64>,
    watermark: u64,
    max_tombstones: usize,
}

impl CancelTombstones {
    /// Creates an empty cancellation table with the specified defense-in-depth cap.
    pub fn new(max_tombstones: usize) -> Self {
        Self {
            inflight: HashMap::new(),
            tombstones: BTreeSet::new(),
            watermark: 0,
            max_tombstones: max_tombstones.max(1),
        }
    }

    /// Advances the monotonic `watermark` (e.g. from `Heartbeat` or `CancelFrame`),
    /// reclaiming all tombstones `< watermark` in `O(log N)` and returning any
    /// already-admitted `inflight` handles `< watermark` to be canceled outside the lock.
    pub fn advance_watermark(&mut self, min_inflight_req_id: u64) -> Vec<CallHandle> {
        if min_inflight_req_id <= self.watermark {
            return Vec::new();
        }
        self.watermark = min_inflight_req_id;
        // `split_off(&watermark)` retains only elements `>= watermark` in O(log N)!
        self.tombstones = self.tombstones.split_off(&self.watermark);

        let stale_keys: Vec<u64> = self
            .inflight
            .keys()
            .copied()
            .filter(|&id| id < self.watermark)
            .collect();
        let mut to_cancel = Vec::with_capacity(stale_keys.len());
        for k in stale_keys {
            if let Some(h) = self.inflight.remove(&k) {
                to_cancel.push(h);
            }
        }
        to_cancel
    }

    /// Applies an incoming `ControlFrame::CancelFrame { canceled_req_id, min_inflight_req_id }`.
    ///
    /// Returns all [`CallHandle`]s that must be canceled strictly **outside** the mutex.
    pub fn apply_cancel(
        &mut self,
        canceled_req_id: u64,
        min_inflight_req_id: u64,
    ) -> Vec<CallHandle> {
        let mut to_cancel = self.advance_watermark(min_inflight_req_id);

        if let Some(handle) = self.inflight.remove(&canceled_req_id) {
            to_cancel.push(handle);
            return to_cancel;
        }

        if canceled_req_id >= self.watermark && !self.tombstones.contains(&canceled_req_id) {
            if self.tombstones.len() >= self.max_tombstones {
                // O(log N) eviction of oldest tombstone!
                let _ = self.tombstones.pop_first();
            }
            self.tombstones.insert(canceled_req_id);
        }
        to_cancel
    }

    /// Checked on the Inbox stream right before admitting `InboxFrame::Call { req_id }`.
    ///
    /// Returns `true` if `req_id` should proceed to local `begin_call` admission,
    /// or `false` if `req_id` was canceled before arrival, falls strictly below
    /// `watermark`, or duplicates an already-active in-flight `req_id`.
    pub fn should_admit(&mut self, req_id: u64) -> bool {
        if self.tombstones.remove(&req_id) {
            return false;
        }
        if req_id < self.watermark {
            return false;
        }
        if self.inflight.contains_key(&req_id) {
            return false;
        }
        true
    }

    /// Registers an already-admitted [`CallHandle`] after `begin_call` returned.
    ///
    /// Closes both races cleanly without holding any mutex during `begin_call`:
    /// - If `completed` is already `true`, skips insertion (zero leaked entries!).
    /// - If a `CancelFrame` arrived *during* admission (present in `tombstones`
    ///   or `< watermark`), consumes it and returns `Some(handle)` so the caller
    ///   cancels it immediately outside the mutex!
    pub fn register_admitted(
        &mut self,
        req_id: u64,
        handle: CallHandle,
        completed: &AtomicBool,
    ) -> Option<CallHandle> {
        if completed.load(Ordering::Acquire) {
            self.tombstones.remove(&req_id);
            return None;
        }
        if self.tombstones.remove(&req_id) || req_id < self.watermark {
            return Some(handle);
        }
        // Reject duplicate overwrite if a second identical req_id raced admission.
        if self.inflight.contains_key(&req_id) {
            return Some(handle);
        }
        self.inflight.insert(req_id, handle);
        None
    }

    /// Removes `req_id` from `inflight` when its completion callback runs.
    pub fn finish_admitted(&mut self, req_id: u64) -> Option<CallHandle> {
        self.inflight.remove(&req_id)
    }

    /// Drains all in-flight [`CallHandle`]s on peer disconnect so they can be
    /// canceled strictly outside the mutex.
    pub fn drain_all_inflight(&mut self) -> Vec<CallHandle> {
        self.tombstones.clear();
        self.inflight.drain().map(|(_, h)| h).collect()
    }

    /// Current number of active cancel-before-arrival tombstones.
    #[inline]
    pub fn tombstone_count(&self) -> usize {
        self.tombstones.len()
    }

    /// Current monotonic `min_inflight_req_id` watermark.
    #[inline]
    pub const fn watermark(&self) -> u64 {
        self.watermark
    }

    /// Current number of tracked admitted in-flight calls.
    #[inline]
    pub fn inflight_count(&self) -> usize {
        self.inflight.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancel_before_arrival_tombstone_and_watermark_gc() {
        let mut sender = InflightReqSet::new();
        let mut receiver = CancelTombstones::new(1024);

        let r1 = sender.alloc();
        let r2 = sender.alloc();
        let r3 = sender.alloc();
        assert_eq!((r1, r2, r3), (1, 2, 3));

        // Cancel r2 while r1 is still in flight -> min_inflight == 1.
        let wm = sender.cancel(r2).unwrap();
        assert_eq!(wm, 1);
        assert!(receiver.apply_cancel(r2, wm).is_empty());
        assert_eq!(receiver.tombstone_count(), 1);
        assert_eq!(receiver.watermark(), 1);

        // Now r2 arrives late on an Inbox stream -> MUST be skipped & tombstone consumed!
        assert!(!receiver.should_admit(r2));
        assert_eq!(receiver.tombstone_count(), 0);

        // r1 arrives normally -> admitted!
        assert!(receiver.should_admit(r1));
        assert!(sender.complete(r1));

        // Cancel r3 (now active set is empty -> watermark jumps to next_id = 4).
        let wm2 = sender.cancel(r3).unwrap();
        assert_eq!(wm2, 4);
        assert!(receiver.apply_cancel(r3, wm2).is_empty());
        // r3 < watermark (4), so no tombstone even needs to be stored!
        assert_eq!(receiver.tombstone_count(), 0);
        assert_eq!(receiver.watermark(), 4);
        // Late r3 arrival is rejected directly by watermark!
        assert!(!receiver.should_admit(r3));

        // New r4 >= watermark is admitted cleanly.
        let r4 = sender.alloc();
        assert_eq!(r4, 4);
        assert!(receiver.should_admit(r4));
    }

    #[test]
    fn watermark_gc_sweeps_unarrived_tombstones_and_cap_evicts_oldest() {
        let mut receiver = CancelTombstones::new(4);
        for id in 5..=10 {
            assert!(receiver.apply_cancel(id, 1).is_empty());
        }
        // Bounded to max_tombstones = 4 (retaining newest 7, 8, 9, 10 via O(log N) pop_first).
        assert_eq!(receiver.tombstone_count(), 4);
        assert!(!receiver.should_admit(10));
        assert_eq!(receiver.tombstone_count(), 3);

        // Heartbeat watermark advance sweeps all remaining tombstones < 11!
        assert!(receiver.advance_watermark(11).is_empty());
        assert_eq!(receiver.tombstone_count(), 0);
        assert_eq!(receiver.watermark(), 11);
    }
}
