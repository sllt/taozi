#![forbid(unsafe_code)]

//! Root-Span + Link `tracing` integration (`O1.1`).
//!
//! Why Root-Span + Link instead of parent-nested spans?
//! In an actor runtime where an actor loops indefinitely via `ctx.send_after(...)`
//! (e.g. a 1,000,000-tick periodic heartbeat/orderbook timer), propagating or
//! nesting parent `tracing::Span` handles across timer hops creates an unbounded
//! chain of parent references (`O(N)` memory growth and stack-overflow risk on drop).
//!
//! [`TracingObserver`] instead:
//! 1. Captures ONLY a genuine lightweight 8-byte `TraceLinkId` (`NonZeroU64` from
//!    `tracing::Span::current().id()`) on `send_after` scheduling — **never**
//!    cloning or holding a parent `tracing::Span` and **never** forging synthetic
//!    IDs into `span.follows_from(...)`.
//! 2. Enters a brand-new **Root Span (`parent: None`)** on every message/timer turn
//!    and links it causally via `span.follows_from(id)` + `cause_link` field.
//! 3. Exits and drops the entered guard strictly at the end of the synchronous
//!    turn or single async `poll()`, guaranteeing **`O(1)` span depth and `O(1)`
//!    memory across 1,000,000+ chained `send_after` self-loops**.

use std::cell::RefCell;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use taozi::{ObserverHook, Pid, StopReason, TraceLinkId, TurnSpanContext};
use tracing::span::EnteredSpan;

static NEXT_OBSERVER_ID: AtomicU64 = AtomicU64::new(1);

thread_local! {
    /// Per-OS-thread stack of currently entered Root Spans keyed by `(observer_id, token)`
    /// so multiple isolated `ActorSystem`s interleaving on the same OS thread never collide.
    static ACTIVE_TURN_SPANS: RefCell<Vec<(u64, u64, EnteredSpan)>> =
        const { RefCell::new(Vec::new()) };
}

/// Point-in-time counters exposed by [`TracingObserver::metrics`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TracingMetrics {
    /// Total flat Root Spans created across all actor turns.
    pub root_spans_created: u64,
    /// Total genuine causal span IDs captured on `send_after` timer scheduling.
    pub links_captured: u64,
    /// Total Root Spans linked to a prior genuine `TraceLinkId` via `follows_from`.
    pub causal_links_attached: u64,
    /// Currently active entered Root Spans across all threads (returns to `0` at rest).
    pub active_spans: usize,
    /// Peak simultaneously entered Root Spans observed.
    pub max_active_spans: usize,
    /// Total actor lifecycle events emitted (`spawn` / `stop` / `restart`).
    pub lifecycle_events: u64,
}

/// Per-`ActorSystem` Root-Span + Link [`ObserverHook`] (zero global singletons!).
#[derive(Debug)]
pub struct TracingObserver {
    observer_id: u64,
    next_token: AtomicU64,
    root_spans_created: AtomicU64,
    links_captured: AtomicU64,
    causal_links_attached: AtomicU64,
    active_spans: AtomicUsize,
    max_active_spans: AtomicUsize,
    lifecycle_events: AtomicU64,
}

impl Default for TracingObserver {
    fn default() -> Self {
        Self::new()
    }
}

impl TracingObserver {
    /// Creates an isolated [`TracingObserver`] instance for one [`taozi::ActorSystem`].
    pub fn new() -> Self {
        Self {
            observer_id: NEXT_OBSERVER_ID.fetch_add(1, Ordering::Relaxed),
            next_token: AtomicU64::new(1),
            root_spans_created: AtomicU64::new(0),
            links_captured: AtomicU64::new(0),
            causal_links_attached: AtomicU64::new(0),
            active_spans: AtomicUsize::new(0),
            max_active_spans: AtomicUsize::new(0),
            lifecycle_events: AtomicU64::new(0),
        }
    }

    /// Returns a snapshot of this observer's metrics.
    pub fn metrics(&self) -> TracingMetrics {
        TracingMetrics {
            root_spans_created: self.root_spans_created.load(Ordering::Relaxed),
            links_captured: self.links_captured.load(Ordering::Relaxed),
            causal_links_attached: self.causal_links_attached.load(Ordering::Relaxed),
            active_spans: self.active_spans.load(Ordering::Acquire),
            max_active_spans: self.max_active_spans.load(Ordering::Acquire),
            lifecycle_events: self.lifecycle_events.load(Ordering::Relaxed),
        }
    }

    #[inline]
    fn record_active_enter(&self) {
        let now = self.active_spans.fetch_add(1, Ordering::AcqRel) + 1;
        let mut peak = self.max_active_spans.load(Ordering::Relaxed);
        while now > peak {
            match self.max_active_spans.compare_exchange_weak(
                peak,
                now,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => peak = actual,
            }
        }
    }
}

impl ObserverHook for TracingObserver {
    fn capture_link(&self, _actor_pid: &Pid) -> Option<TraceLinkId> {
        // ONLY capture a genuine active `tracing::Id` — never forge synthetic IDs that
        // could collide with real `tracing_subscriber::Registry` slab slots!
        let id = tracing::Span::current().id()?;
        self.links_captured.fetch_add(1, Ordering::Relaxed);
        Some(TraceLinkId(id.into_non_zero_u64()))
    }

    fn on_turn_enter(&self, ctx: &TurnSpanContext<'_>) -> u64 {
        let cause_id = ctx.cause_link.map_or(0, TraceLinkId::get);
        let tier = if ctx.shard.is_some() {
            "pinned"
        } else {
            "shared"
        };
        let shard = ctx.shard.map_or(-1_i32, |s| i32::from(s.0));

        // CRITICAL: `parent: None` guarantees a flat Root Span with ZERO parent nesting!
        let span = tracing::info_span!(
            parent: None,
            "taozi.turn",
            actor_pid = %ctx.pid,
            actor_path = ctx.path.unwrap_or(""),
            actor_type = ctx.type_name,
            tier = tier,
            shard = shard,
            is_timer = ctx.is_timer,
            cause_link = cause_id,
        );

        if let Some(link) = ctx.cause_link {
            let cause_tracing_id = tracing::Id::from_non_zero_u64(link.0);
            span.follows_from(cause_tracing_id);
            self.causal_links_attached.fetch_add(1, Ordering::Relaxed);
        }

        self.root_spans_created.fetch_add(1, Ordering::Relaxed);

        let token = self.next_token.fetch_add(1, Ordering::Relaxed);
        let obs_id = self.observer_id;
        let entered = span.entered();
        ACTIVE_TURN_SPANS.with(|stack| {
            stack.borrow_mut().push((obs_id, token, entered));
        });
        // Increment AFTER `entered` is safely pushed so a subscriber panic inside
        // `on_enter` never leaks `active_spans`!
        self.record_active_enter();
        token
    }

    fn on_turn_exit(&self, token: u64) {
        let obs_id = self.observer_id;
        let popped = ACTIVE_TURN_SPANS.with(|stack| {
            let mut s = stack.borrow_mut();
            if s.last().is_some_and(|(o, t, _)| *o == obs_id && *t == token) {
                s.pop().map(|(_, _, guard)| guard)
            } else {
                s.iter()
                    .rposition(|(o, t, _)| *o == obs_id && *t == token)
                    .map(|pos| s.remove(pos).2)
            }
        });
        if let Some(guard) = popped {
            // Decrement BEFORE dropping `guard` so a subscriber panic in `on_exit`/`on_close`
            // never leaks `active_spans`!
            self.active_spans.fetch_sub(1, Ordering::AcqRel);
            drop(guard);
        }
    }

    fn on_actor_spawn(&self, pid: &Pid, path: Option<&str>, type_name: &'static str) {
        self.lifecycle_events.fetch_add(1, Ordering::Relaxed);
        tracing::info!(
            target: "taozi::lifecycle",
            parent: None,
            event = "spawn",
            actor_pid = %pid,
            actor_path = path.unwrap_or(""),
            actor_type = type_name,
        );
    }

    fn on_actor_stop(&self, pid: &Pid, reason: &StopReason) {
        self.lifecycle_events.fetch_add(1, Ordering::Relaxed);
        tracing::info!(
            target: "taozi::lifecycle",
            parent: None,
            event = "stop",
            actor_pid = %pid,
            reason = %reason,
        );
    }

    fn on_actor_restart(&self, old_pid: Option<&Pid>, new_pid: &Pid, path: Option<&str>) {
        self.lifecycle_events.fetch_add(1, Ordering::Relaxed);
        if tracing::enabled!(target: "taozi::lifecycle", tracing::Level::WARN) {
            tracing::warn!(
                target: "taozi::lifecycle",
                parent: None,
                event = "restart",
                old_pid = old_pid.map(tracing::field::display),
                new_pid = %new_pid,
                actor_path = path.unwrap_or(""),
            );
        }
    }
}
