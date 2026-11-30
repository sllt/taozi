#![forbid(unsafe_code)]

//! Tier A (`Shared`) actor process runtime (`SharedProcess<A>`), panic poison
//! isolation, async checkout driving, `ObserveState` (`L2.3`), `SupervisorCore`
//! (`L2.2`), and `ActorCtx` runtime hooks.

use std::any::{Any, TypeId};
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::marker::PhantomData;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context as TaskContext, Poll};
use std::time::{Duration, Instant};

use tokio::sync::{Notify, oneshot};

use crate::addr::{Pid, ShardId};
use crate::call::RawReplyHandle;
use crate::diagnostics::{
    ActorMode, DiagFlags, InspectError, MAX_PENDING_INSPECTS_PER_ACTOR, ObserverHook,
    RawActorDiag, TraceLinkId, TurnHookGuard, TurnSpanContext, record_turn_duration,
};
use crate::error::{CallError, CallFailure, CapacityError, SendError, SpawnError, StopReason};
use crate::handle::{ActorPid, EndpointBox, FastTarget, IntoTarget, ProcessEndpoint};
use crate::mailbox::{
    ActorCallback, CompactSender, DEFAULT_BATCH_LIMIT, InspectReq, Mailbox, MailboxItem,
    SendErrorKind, SysCmd,
};
use crate::registry::ErasedProcess;
use crate::scheduler::state::{SchedState, TurnNext};
use crate::scheduler::{Schedulable, SyncTurnGuard};
use crate::supervision::{
    AddLinkError, ChildEntry, ChildExitEvent, ChildRestarter, ChildTermSignal,
    MailboxRestartPolicy, ObserveState, ParentChildLink, PreservedBox, PreservedMailbox,
    RestartRequest, RestartedIncarnation, Strategy, SupervisorCore, shutdown_all_children_reverse,
};
use crate::system::{SpawnOptions, SystemInner, WeakSystemInner};
use crate::timer::TimerRef;
use crate::traits::{
    Actor, ActorCtx, ActorCtxState, Down, Envelope, Exit, Factory, MonitorRef, PackEnvelope,
    PanicSafeActorDrop, ReplyOk, ReplyReject, RequestId, Signal,
};

/// Maximum system commands drained per turn before proceeding to business messages.
const SYS_BATCH_LIMIT: usize = 32;

/// Object-safe runtime bridge stored inside [`ActorCtxState`] so [`ActorCtx`]
/// methods remain independent of whether the actor runs on Tier A (`Shared`) or
/// Tier B (`Pinned`).
pub(crate) trait ProcessRuntime<A: Actor>: Send + Sync + 'static {
    fn pid(&self) -> &Pid;
    fn path(&self) -> Option<&str>;
    fn parent(&self) -> Option<&Pid>;
    fn self_pid(&self) -> ActorPid<A>;
    fn system(&self) -> Option<Arc<SystemInner>>;
    fn supervisor(&self) -> &Arc<SupervisorCore>;
    fn push_callback(&self, cb: ActorCallback<A>) -> bool;
    fn reserve_inflight(&self) -> Result<(RequestId, Arc<AtomicBool>, Arc<Notify>), CapacityError>;
    fn finish_inflight(&self, id: RequestId) -> bool;
    fn cancel_request(&self, id: RequestId) -> bool;
    fn incarnation_cancel(&self) -> (Arc<AtomicBool>, Arc<Notify>);
    fn schedule_self_after(
        &self,
        delay: Duration,
        pack: Box<dyn FnOnce() -> A::Envelope + Send + 'static>,
    ) -> Result<TimerRef, Box<dyn FnOnce() -> A::Envelope + Send + 'static>>;
    fn set_strategy(&self, strategy: Strategy, max_restarts: usize, window: Duration);
    fn monitor(&self, target: &Pid) -> Result<MonitorRef, CapacityError>;
    fn demonitor(&self, mref: MonitorRef);
    fn link(&self, target: &Pid) -> Result<(), CapacityError>;
    fn unlink(&self, target: &Pid);
    fn set_trap_exit(&self, enabled: bool);
    fn is_trapping_exit(&self) -> bool;
}

pub(crate) enum ActorSlot<A> {
    Alive(A),
    Poisoned,
    Stopped,
}

pub(crate) struct InflightEntry {
    pub(crate) canceled: Arc<AtomicBool>,
    pub(crate) notify: Arc<Notify>,
}

pub(crate) struct InflightTracker {
    max_inflight: usize,
    next_id: u64,
    active: HashMap<RequestId, InflightEntry>,
}

impl InflightTracker {
    pub(crate) fn new(max_inflight: usize) -> Self {
        Self {
            max_inflight: max_inflight.max(1),
            next_id: 1,
            active: HashMap::new(),
        }
    }

    pub(crate) fn reserve(
        &mut self,
    ) -> Result<(RequestId, Arc<AtomicBool>, Arc<Notify>), CapacityError> {
        if self.active.len() >= self.max_inflight {
            return Err(CapacityError {
                kind: "inflight_requests",
                limit: self.max_inflight,
            });
        }
        let id = RequestId(self.next_id);
        self.next_id += 1;
        let canceled = Arc::new(AtomicBool::new(false));
        let notify = Arc::new(Notify::new());
        self.active.insert(
            id,
            InflightEntry {
                canceled: Arc::clone(&canceled),
                notify: Arc::clone(&notify),
            },
        );
        Ok((id, canceled, notify))
    }

    pub(crate) fn finish(&mut self, id: RequestId) -> bool {
        self.active.remove(&id).is_some()
    }

    pub(crate) fn remove(&mut self, id: RequestId) -> Option<InflightEntry> {
        self.active.remove(&id)
    }

    pub(crate) fn drain_all(&mut self) -> Vec<InflightEntry> {
        self.active.drain().map(|(_, v)| v).collect()
    }
}

/// Shared `monitor` helper used identically by Tier A (`SharedProcess`) and
/// Tier B (`PinnedInboxBridge`).
pub(crate) fn observe_monitor(
    self_pid: &Pid,
    self_proc: &Arc<dyn ErasedProcess>,
    self_observe: &ObserveState,
    sys: &SystemInner,
    target_pid: &Pid,
) -> Result<MonitorRef, CapacityError> {
    let mref = sys.next_monitor_ref();
    if target_pid.node != sys.node_name {
        self_observe.reserve_outbound_monitor(mref, target_pid.clone(), None)?;
        if let Some(obs) = sys.remote_observer() {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                obs.monitor(self_pid.clone(), mref, target_pid.clone());
            }));
        } else {
            self_proc.deliver_signal(Signal::Down(Down {
                monitor_ref: mref,
                pid: target_pid.clone(),
                reason: StopReason::Normal,
            }));
        }
        return Ok(mref);
    }

    let target_opt = if target_pid.boot_id == sys.boot_id {
        sys.registry.get_for_observe(target_pid.id)
    } else {
        None
    };

    if let Some(target) = target_opt {
        self_observe.reserve_outbound_monitor(
            mref,
            target_pid.clone(),
            Some(Arc::downgrade(&target)),
        )?;
        if let Some(reason) = target.add_monitor(mref, Arc::downgrade(self_proc)) {
            self_proc.deliver_signal(Signal::Down(Down {
                monitor_ref: mref,
                pid: target_pid.clone(),
                reason,
            }));
        }
    } else {
        // Target already terminated or nonexistent: reserve outbound slot so
        // `demonitor(mref)` still flushes deterministically, and deliver immediate `Down`.
        self_observe.reserve_outbound_monitor(mref, target_pid.clone(), None)?;
        self_proc.deliver_signal(Signal::Down(Down {
            monitor_ref: mref,
            pid: target_pid.clone(),
            reason: StopReason::Normal,
        }));
    }
    Ok(mref)
}

/// Shared `demonitor` helper with synchronous `sys_queue` flush.
pub(crate) fn observe_demonitor<A: Actor>(
    self_pid: &Pid,
    self_observe: &ObserveState,
    mailbox: &Mailbox<A>,
    sys_opt: Option<&SystemInner>,
    mref: MonitorRef,
) {
    if let Some((target_pid, weak_target)) = self_observe.take_outbound_monitor(mref) {
        if let Some(target) = weak_target.and_then(|w| w.upgrade()) {
            target.remove_monitor(mref);
        } else if let Some(sys) = sys_opt
            && target_pid.node != sys.node_name
            && let Some(obs) = sys.remote_observer()
        {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                obs.demonitor(self_pid.clone(), mref, target_pid);
            }));
        }
    }
    mailbox.flush_down_signal(mref);
}

/// Shared bidirectional `link` helper used identically by Tier A & Tier B.
pub(crate) fn observe_link(
    self_pid: &Pid,
    self_proc: &Arc<dyn ErasedProcess>,
    self_observe: &ObserveState,
    sys: &SystemInner,
    target_pid: &Pid,
) -> Result<(), CapacityError> {
    if target_pid == self_pid {
        return Ok(());
    }
    if target_pid.node != sys.node_name {
        if let Some(obs) = sys.remote_observer() {
            // Only send `LinkReq` if this link is newly established (idempotent `ctx.link`).
            if self_observe.add_outbound_link(target_pid.clone(), None)? {
                let _ = catch_unwind(AssertUnwindSafe(|| {
                    obs.link(self_pid.clone(), target_pid.clone());
                }));
            }
        } else {
            self_proc.deliver_link_exit(
                target_pid.clone(),
                StopReason::Fault(String::from("noproc")),
            );
        }
        return Ok(());
    }

    let target_opt = if target_pid.boot_id == sys.boot_id {
        sys.registry.get_for_observe(target_pid.id)
    } else {
        None
    };

    if let Some(target) = target_opt {
        if self_observe.add_outbound_link(target_pid.clone(), Some(Arc::downgrade(&target)))? {
            match target.add_link(self_pid.clone(), Arc::downgrade(self_proc)) {
                Ok(()) | Err(AddLinkError::AlreadyLinked) => {}
                Err(AddLinkError::Terminated(reason)) => {
                    let _ = self_observe.remove_link(target_pid);
                    self_proc.deliver_link_exit(target_pid.clone(), reason);
                }
                Err(AddLinkError::Capacity(cap)) => {
                    let _ = self_observe.remove_link(target_pid);
                    return Err(cap);
                }
            }
        }
    } else {
        // Per Erlang/OTP semantics, linking to a dead process delivers an immediate `noproc` exit.
        self_proc.deliver_link_exit(target_pid.clone(), StopReason::Fault(String::from("noproc")));
    }
    Ok(())
}

/// Shared bidirectional `unlink` helper.
pub(crate) fn observe_unlink(
    self_pid: &Pid,
    self_observe: &ObserveState,
    sys_opt: Option<&SystemInner>,
    target_pid: &Pid,
) {
    if let crate::supervision::RemovedLink::Local(weak_peer) = self_observe.remove_link(target_pid)
        && let Some(peer) = weak_peer.upgrade()
    {
        let _ = peer.remove_link(self_pid);
    }
    if let Some(sys) = sys_opt
        && target_pid.node != sys.node_name
        && let Some(obs) = sys.remote_observer()
    {
        let _ = catch_unwind(AssertUnwindSafe(|| {
            obs.unlink(self_pid.clone(), target_pid.clone());
        }));
    }
}

/// Drops a `PreservedMailbox` (`VecDeque<MailboxItem<C>>`) outside all locks,
/// failing `call` replies with `CallFailure::ProcessCrashed` and notifying
/// dead-letter hooks with `state: None`.
pub(crate) fn discard_preserved_items<C: Actor>(preserved: PreservedMailbox, reason: &StopReason) {
    match preserved.downcast::<VecDeque<MailboxItem<C>>>() {
        Ok(items) => {
            for item in *items {
                if let Some(reply) = item.reply {
                    reply.fail(CallFailure::ProcessCrashed);
                    let _ = catch_unwind(AssertUnwindSafe(|| drop(item.envelope)));
                } else {
                    let _ = catch_unwind(AssertUnwindSafe(|| {
                        item.envelope.notify_undelivered(None, reason);
                    }));
                }
            }
        }
        Err(other) => {
            let _ = catch_unwind(AssertUnwindSafe(|| drop(other)));
        }
    }
}

/// Drained mailbox artifacts produced when closing a process for termination.
struct TerminatedDrain<A: Actor> {
    held_ref_swap: bool,
    drained_b: Vec<MailboxItem<A>>,
    preserved: Option<PreservedBox>,
    drained_sys: Vec<SysCmd<A>>,
}

/// Tier A (`Shared`) actor process hosted on Tokio's work-stealing executor.
pub(crate) struct SharedProcess<A: Actor + Send> {
    self_weak: Weak<Self>,
    pid: Pid,
    path: Option<Arc<str>>,
    parent: Option<Pid>,
    parent_link: Option<ParentChildLink>,
    system: WeakSystemInner,
    mailbox: Mailbox<A>,
    sched: SchedState,
    alive: AtomicBool,
    unresponsive: AtomicBool,
    terminated_finalized: AtomicBool,
    actor_state: Mutex<Option<ActorSlot<A>>>,
    inflight: Mutex<InflightTracker>,
    incarnation_canceled: Arc<AtomicBool>,
    incarnation_notify: Arc<Notify>,
    observe: ObserveState,
    supervisor: Arc<SupervisorCore>,
    diag_flags: Arc<DiagFlags>,
    restart_count: u64,
    pending_inspects: Arc<AtomicUsize>,
    messages_processed: AtomicU64,
    total_turn_nanos: AtomicU64,
    max_turn_nanos: AtomicU64,
    async_busy: AtomicBool,
}

impl<A: Actor + Send> SharedProcess<A> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        pid: Pid,
        path: Option<Arc<str>>,
        parent: Option<Pid>,
        parent_link: Option<ParentChildLink>,
        system: WeakSystemInner,
        diag_flags: Arc<DiagFlags>,
        restart_count: u64,
        opts: &SpawnOptions,
    ) -> Arc<Self> {
        Arc::<Self>::new_cyclic(|weak| {
            let parent_erased: Weak<dyn ErasedProcess> = weak.clone();
            let supervisor = SupervisorCore::new(pid.clone(), parent_erased, system.clone());
            Self {
                self_weak: weak.clone(),
                pid,
                path,
                parent,
                parent_link,
                system,
                mailbox: Mailbox::new(opts.mailbox_capacity),
                sched: SchedState::new_running(),
                alive: AtomicBool::new(true),
                unresponsive: AtomicBool::new(false),
                terminated_finalized: AtomicBool::new(false),
                actor_state: Mutex::new(None),
                inflight: Mutex::new(InflightTracker::new(opts.max_inflight_requests)),
                incarnation_canceled: Arc::new(AtomicBool::new(false)),
                incarnation_notify: Arc::new(Notify::new()),
                observe: ObserveState::new(opts.max_monitors, opts.max_links),
                supervisor,
                diag_flags,
                restart_count,
                pending_inspects: Arc::new(AtomicUsize::new(0)),
                messages_processed: AtomicU64::new(0),
                total_turn_nanos: AtomicU64::new(0),
                max_turn_nanos: AtomicU64::new(0),
                async_busy: AtomicBool::new(false),
            }
        })
    }

    pub(crate) fn prepend_preserved(&self, items: VecDeque<MailboxItem<A>>) {
        self.mailbox.push_front_preserved(items);
    }

    /// Installs the initialized actor state after `on_start` succeeds.
    pub(crate) fn install_actor(&self, actor: A) {
        let mut guard = self
            .actor_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = Some(ActorSlot::Alive(actor));
    }

    /// Marks the process failed during startup, shuts down any children spawned
    /// inside `on_start` before failure, and drains any self-sent messages
    /// strictly outside all locks.
    pub(crate) fn abort_startup(&self, reason: &StopReason) {
        self.alive.store(false, Ordering::Release);
        self.sched.mark_closed();
        self.cancel_all_inflight();
        {
            let mut guard = self
                .actor_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            *guard = Some(ActorSlot::Poisoned);
        }
        if self.supervisor.mark_shutting_down()
            && let Some(sys) = self.system.upgrade()
        {
            let sup = Arc::clone(&self.supervisor);
            sys.executor.rt().spawn(async move {
                shutdown_all_children_reverse(sup).await;
            });
        }
        let (drained_b, drained_sys) = self.mailbox.close_and_drain();
        for item in drained_b {
            if let Some(reply) = item.reply {
                reply.fail(CallFailure::ProcessCrashed);
                let _ = catch_unwind(AssertUnwindSafe(|| drop(item.envelope)));
            } else {
                let _ = catch_unwind(AssertUnwindSafe(|| {
                    item.envelope.notify_undelivered(None, reason);
                }));
            }
        }
        for cmd in drained_sys {
            let _ = catch_unwind(AssertUnwindSafe(|| drop(cmd)));
        }
        let remote_obs = self.system.upgrade().and_then(|s| s.remote_observer());
        self.observe
            .fire_on_terminate(&self.pid, reason, remote_obs.as_deref());
    }

    /// Triggers scheduling on the shared executor if `SchedState` transitions `IDLE -> SCHEDULED`.
    #[inline]
    pub(crate) fn schedule_if_needed(self: &Arc<Self>) {
        if self.sched.try_schedule()
            && let Some(sys) = self.system.upgrade()
        {
            let task: Arc<dyn Schedulable> = Arc::clone(self) as Arc<dyn Schedulable>;
            sys.executor.enqueue(task);
        }
    }

    #[inline]
    fn schedule_from_ref(&self) {
        if self.sched.try_schedule()
            && let Some(sys) = self.system.upgrade()
            && let Some(this) = self.self_weak.upgrade()
        {
            let task: Arc<dyn Schedulable> = this;
            sys.executor.enqueue(task);
        }
    }

    /// Releases the initial `RUNNING` scheduling state held during `on_start`
    /// (after `install_actor` + registry publish) and schedules this process if
    /// any work arrived during `on_start`, via `PreserveRef`, or concurrently.
    pub(crate) fn finish_startup(self: &Arc<Self>) {
        if matches!(
            self.sched.finish_turn(self.mailbox.has_pending_work()),
            TurnNext::Reschedule
        ) && let Some(sys) = self.system.upgrade()
        {
            let task: Arc<dyn Schedulable> = Arc::clone(self) as Arc<dyn Schedulable>;
            sys.executor.enqueue(task);
        }
    }

    /// Requests graceful or faulted stop via the isolated `sys_queue`.
    pub(crate) fn request_stop(self: &Arc<Self>, reason: StopReason) {
        if !self.alive.load(Ordering::Acquire) {
            return;
        }
        if self.mailbox.push_sys(SysCmd::Stop(reason)).is_ok() {
            self.schedule_if_needed();
        }
    }

    fn take_actor_checked_out(&self) -> Option<A> {
        let mut guard = self
            .actor_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match guard.take() {
            Some(ActorSlot::Alive(actor)) => Some(actor),
            other => {
                *guard = other;
                None
            }
        }
    }

    fn return_actor_checked_in(&self, actor: A) {
        let mut guard = self
            .actor_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = Some(ActorSlot::Alive(actor));
    }

    fn cancel_all_inflight(&self) {
        self.incarnation_canceled.store(true, Ordering::Release);
        let entries = self
            .inflight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .drain_all();
        for entry in entries {
            entry.canceled.store(true, Ordering::Release);
            entry.notify.notify_waiters();
        }
        self.incarnation_notify.notify_waiters();
    }

    fn finish_and_reschedule(self: Arc<Self>, use_global: bool) {
        let has_more = self.mailbox.has_pending_work();
        match self.sched.finish_turn(has_more) {
            TurnNext::Idle => {
                // Close narrow TOCTOU window where `mark_unresponsive()` ran right
                // between pre-check and `return_actor_checked_in`: reclaim & finalize.
                if self.unresponsive.load(Ordering::Acquire)
                    && !self.terminated_finalized.load(Ordering::Acquire)
                    && self.sched.try_schedule()
                    && self.sched.begin_turn()
                    && let Some(late_actor) = self.take_actor_checked_out()
                {
                    self.terminate_normal(late_actor, StopReason::Unresponsive);
                }
            }
            TurnNext::Closed => {}
            TurnNext::Reschedule => {
                if let Some(sys) = self.system.upgrade() {
                    let task: Arc<dyn Schedulable> = self;
                    if use_global {
                        sys.executor.enqueue_global(task);
                    } else {
                        sys.executor.enqueue(task);
                    }
                }
            }
        }
    }

    fn should_hold_ref_swap(&self, reason: &StopReason) -> bool {
        self.path.is_some()
            && !matches!(reason, StopReason::Shutdown)
            && !self.unresponsive.load(Ordering::Acquire)
            && self
                .parent_link
                .as_ref()
                .is_some_and(|l| l.preserve_ref && l.parent.upgrade().is_some())
    }

    fn close_mailbox_and_partition(&self, reason: &StopReason) -> TerminatedDrain<A> {
        let hold_ref_swap = self.should_hold_ref_swap(reason);
        if hold_ref_swap {
            // Set `ref_swap = true` BEFORE `alive = false` so concurrent `ActorRef`
            // callers ALWAYS observe `ClosedForRefSwap` instead of spurious `Closed`!
            self.mailbox.set_ref_swap();
            self.alive.store(false, Ordering::Release);
            self.sched.mark_closed();
            self.cancel_all_inflight();

            let (drained_b, drained_sys) = self.mailbox.close_for_ref_swap_and_drain();
            let mut drop_items = Vec::new();
            let mut preserved = VecDeque::new();
            for item in drained_b {
                if item.via_ref {
                    preserved.push_back(item);
                } else {
                    drop_items.push(item);
                }
            }
            let preserved_box = if preserved.is_empty() {
                None
            } else {
                Some(PreservedBox::new(preserved))
            };
            TerminatedDrain {
                held_ref_swap: true,
                drained_b: drop_items,
                preserved: preserved_box,
                drained_sys,
            }
        } else {
            self.alive.store(false, Ordering::Release);
            self.sched.mark_closed();
            self.cancel_all_inflight();
            if let Some(sys) = self.system.upgrade() {
                sys.unregister_process(self.pid.id, self.path.as_deref());
            }
            let (drained_b, drained_sys) = self.mailbox.close_and_drain();
            TerminatedDrain {
                held_ref_swap: false,
                drained_b,
                preserved: None,
                drained_sys,
            }
        }
    }

    /// Graceful or faulted shutdown: stops any children asynchronously in strict
    /// reverse creation order (zero OS blocking), runs `on_stop` (unless it panics),
    /// passes `Some(&mut actor)` to `on_undelivered`, drops `actor` strictly outside
    /// locks, fires `Down`/`Exit` signals, and notifies parent supervisor.
    fn terminate_normal(self: &Arc<Self>, actor: A, reason: StopReason) {
        {
            let mut guard = self
                .actor_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            *guard = Some(ActorSlot::Stopped);
        }

        let drain = self.close_mailbox_and_partition(&reason);
        // Always seal supervisor BEFORE `on_stop` so `on_stop` cannot spawn leaked orphans!
        let has_children = self.supervisor.mark_shutting_down();

        if has_children
            && let Some(sys) = self.system.upgrade()
        {
            let proc = Arc::clone(self);
            let sup = Arc::clone(&self.supervisor);
            let actor_guard = PanicSafeActorDrop(Some(actor));
            sys.executor.rt().spawn(async move {
                shutdown_all_children_reverse(sup).await;
                let a = actor_guard.take();
                proc.finish_terminate_normal(a, reason, drain);
            });
            return;
        }

        self.finish_terminate_normal(actor, reason, drain);
    }

    fn finish_terminate_normal(
        self: &Arc<Self>,
        actor: A,
        reason: StopReason,
        drain: TerminatedDrain<A>,
    ) {
        let mut actor_opt = Some(actor);
        let stop_panicked = {
            let _guard = SyncTurnGuard::enter(&self.pid);
            let mut ctx_state = ActorCtxState::with_runtime(
                self.pid.clone(),
                None,
                Arc::clone(self) as Arc<dyn ProcessRuntime<A>>,
            );
            let res = catch_unwind(AssertUnwindSafe(|| {
                if let Some(a) = actor_opt.as_mut() {
                    a.on_stop(&reason, &mut ctx_state.as_ctx());
                }
            }));
            res.is_err()
        };

        if stop_panicked {
            let poisoned = actor_opt.take();
            let _ = catch_unwind(AssertUnwindSafe(|| drop(poisoned)));
        }

        let call_fail = match &reason {
            StopReason::Fault(_) | StopReason::Panicked(_) => CallFailure::ProcessCrashed,
            StopReason::Unresponsive => CallFailure::Unresponsive,
            _ => CallFailure::TargetStopped,
        };

        for item in drain.drained_b {
            if let Some(reply) = item.reply {
                reply.fail(call_fail);
                let _ = catch_unwind(AssertUnwindSafe(|| drop(item.envelope)));
            } else if catch_unwind(AssertUnwindSafe(|| {
                item.envelope
                    .notify_undelivered(actor_opt.as_mut(), &reason);
            }))
            .is_err()
                && let Some(poisoned) = actor_opt.take()
            {
                let _ = catch_unwind(AssertUnwindSafe(|| drop(poisoned)));
            }
        }

        // Drop actor and drained system callbacks strictly outside every lock.
        if let Some(a) = actor_opt {
            let _ = catch_unwind(AssertUnwindSafe(|| drop(a)));
        }
        for cmd in drain.drained_sys {
            let _ = catch_unwind(AssertUnwindSafe(|| drop(cmd)));
        }

        self.finalize_termination(reason, drain.held_ref_swap, drain.preserved);
    }

    /// Panic shutdown: marks `Poisoned`, drops `actor` immediately outside all
    /// locks (with `catch_unwind`), stops any children in reverse order, **skips
    /// `on_stop`**, and passes `state: None` to `on_undelivered`.
    fn terminate_poisoned(self: &Arc<Self>, actor: Option<A>, panic_msg: String) {
        let reason = StopReason::Panicked(panic_msg);
        {
            let mut guard = self
                .actor_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            *guard = Some(ActorSlot::Poisoned);
        }

        let drain = self.close_mailbox_and_partition(&reason);
        let has_children = self.supervisor.mark_shutting_down();

        // Drop half-mutated poisoned actor strictly outside all locks BEFORE dead-letter sweep.
        if let Some(a) = actor {
            let _ = catch_unwind(AssertUnwindSafe(|| drop(a)));
        }

        if has_children
            && let Some(sys) = self.system.upgrade()
        {
            let proc = Arc::clone(self);
            let sup = Arc::clone(&self.supervisor);
            sys.executor.rt().spawn(async move {
                shutdown_all_children_reverse(sup).await;
                proc.finish_terminate_poisoned(reason, drain);
            });
            return;
        }

        self.finish_terminate_poisoned(reason, drain);
    }

    fn finish_terminate_poisoned(
        self: &Arc<Self>,
        reason: StopReason,
        drain: TerminatedDrain<A>,
    ) {
        // `on_stop` is deliberately SKIPPED for Poisoned actors!
        for item in drain.drained_b {
            if let Some(reply) = item.reply {
                reply.fail(CallFailure::ProcessCrashed);
                let _ = catch_unwind(AssertUnwindSafe(|| drop(item.envelope)));
            } else {
                let _ = catch_unwind(AssertUnwindSafe(|| {
                    item.envelope.notify_undelivered(None, &reason);
                }));
            }
        }

        for cmd in drain.drained_sys {
            let _ = catch_unwind(AssertUnwindSafe(|| drop(cmd)));
        }

        self.finalize_termination(reason, drain.held_ref_swap, drain.preserved);
    }

    fn finalize_termination(
        &self,
        reason: StopReason,
        held_ref_swap: bool,
        preserved: Option<PreservedBox>,
    ) {
        if self.terminated_finalized.swap(true, Ordering::AcqRel) {
            if let Some(p) = preserved {
                p.discard(&reason);
            }
            return;
        }

        let remote_obs = self.system.upgrade().and_then(|s| s.remote_observer());
        self.observe
            .fire_on_terminate(&self.pid, &reason, remote_obs.as_deref());

        let stop_reason_for_diag = reason.clone();
        if let Some(ref link) = self.parent_link {
            link.term_signal.mark_done();
            if let Some(parent) = link.parent.upgrade() {
                parent.on_child_exited(ChildExitEvent {
                    child_key: link.child_key,
                    pid: self.pid.clone(),
                    path: self.path.clone(),
                    reason,
                    preserved,
                    held_ref_swap,
                });
            } else {
                if held_ref_swap
                    && let Some(sys) = self.system.upgrade()
                {
                    sys.finish_ref_swap_abort(self.path.as_deref(), self.pid.id);
                }
                if let Some(p) = preserved {
                    p.discard(&reason);
                }
            }
        } else if let Some(p) = preserved {
            p.discard(&reason);
        }

        if let Some(sys) = self.system.upgrade() {
            sys.diagnostics.record_stop(&self.pid, &stop_reason_for_diag);
            sys.on_actor_terminated();
        }
    }

    fn drive_async_checkout(self: Arc<Self>, actor: A, item: MailboxItem<A>) {
        let Some(sys) = self.system.upgrade() else {
            self.terminate_normal(actor, StopReason::Shutdown);
            return;
        };

        self.async_busy.store(true, Ordering::Relaxed);
        let sender = item
            .sender
            .as_ref()
            .map(|c| c.materialize(&self.pid.node, self.pid.boot_id));
        let pid = self.pid.clone();
        let is_timer = item.is_timer;
        let trace_link = item.trace_link;
        let fut = item
            .envelope
            .dispatch_async(item.reply, actor, pid, sender);

        let proc = Arc::clone(&self);
        let poll_pid = self.pid.clone();
        sys.executor.rt().spawn(async move {
            let turn_start = proc
                .diag_flags
                .timing_enabled
                .load(Ordering::Relaxed)
                .then(Instant::now);
            let hook_meta = if proc.diag_flags.hook_installed.load(Ordering::Relaxed) {
                proc.system
                    .upgrade()
                    .and_then(|s| s.diagnostics.observer_hook())
                    .map(|hook| AsyncPollHook {
                        hook,
                        path: proc.path.clone(),
                        type_name: A::name(),
                        shard: None,
                        is_timer,
                        cause_link: trace_link,
                    })
            } else {
                None
            };
            let res = CatchUnwindFuture::with_hook(poll_pid, fut, hook_meta).await;
            proc.async_busy.store(false, Ordering::Relaxed);
            let prev = proc.messages_processed.load(Ordering::Relaxed);
            proc.messages_processed
                .store(prev.saturating_add(1), Ordering::Relaxed);
            if let Some(t0) = turn_start {
                record_turn_duration(
                    &proc.total_turn_nanos,
                    &proc.max_turn_nanos,
                    u64::try_from(t0.elapsed().as_nanos()).unwrap_or(u64::MAX),
                );
            }
            match res {
                Ok(out) => {
                    if proc.unresponsive.load(Ordering::Acquire) {
                        proc.terminate_normal(out.actor, StopReason::Unresponsive);
                    } else if let Err(fault) = out.result {
                        proc.terminate_normal(
                            out.actor,
                            StopReason::Fault(format!("{fault:?}")),
                        );
                    } else if out.stop_requested {
                        proc.terminate_normal(out.actor, StopReason::Normal);
                    } else {
                        proc.return_actor_checked_in(out.actor);
                        proc.finish_and_reschedule(true);
                    }
                }
                Err(panic_msg) => {
                    proc.terminate_poisoned(None, panic_msg);
                }
            }
        });
    }

    fn drain_sys_commands(
        self: &Arc<Self>,
        actor: &mut A,
        ctx_state: &mut ActorCtxState<A>,
    ) -> SysDrainOutcome {
        let mut sys_cmds = Vec::new();
        self.mailbox.pop_sys_batch(&mut sys_cmds, SYS_BATCH_LIMIT);
        let mut iter = sys_cmds.into_iter();
        let mut outcome = SysDrainOutcome::Continue;
        for cmd in iter.by_ref() {
            match cmd {
                SysCmd::Stop(reason) => {
                    outcome = SysDrainOutcome::Stop(reason);
                    break;
                }
                SysCmd::Callback(cb) => {
                    ctx_state.compact_sender = None;
                    ctx_state.cached_sender = None;
                    if let Err(payload) = catch_unwind(AssertUnwindSafe(|| {
                        cb(actor, &mut ctx_state.as_ctx());
                    })) {
                        outcome = SysDrainOutcome::Panicked(panic_payload_to_string(&*payload));
                        break;
                    }
                    if let Some(fault) = ctx_state.fault.take() {
                        outcome = SysDrainOutcome::Stop(StopReason::Fault(format!("{fault:?}")));
                        break;
                    }
                    if ctx_state.stop_requested {
                        outcome = SysDrainOutcome::Stop(StopReason::Normal);
                        break;
                    }
                }
                SysCmd::Signal(sig) => {
                    if let Signal::Down(ref d) = sig
                        && !self.observe.consume_outbound_monitor(d.monitor_ref)
                    {
                        // Demonitored before dispatch: deterministically suppress stale Down!
                        continue;
                    }
                    ctx_state.compact_sender = None;
                    ctx_state.cached_sender = None;
                    match catch_unwind(AssertUnwindSafe(|| {
                        actor.on_signal(sig, &mut ctx_state.as_ctx())
                    })) {
                        Err(payload) => {
                            outcome = SysDrainOutcome::Panicked(panic_payload_to_string(&*payload));
                            break;
                        }
                        Ok(Err(fault)) => {
                            outcome =
                                SysDrainOutcome::Stop(StopReason::Fault(format!("{fault:?}")));
                            break;
                        }
                        Ok(Ok(())) => {
                            if ctx_state.stop_requested {
                                outcome = SysDrainOutcome::Stop(StopReason::Normal);
                                break;
                            }
                        }
                    }
                }
                SysCmd::Inspect(req) => {
                    if req.is_closed() {
                        continue;
                    }
                    match catch_unwind(AssertUnwindSafe(|| actor.inspect())) {
                        Ok(state_json) => req.send(state_json),
                        Err(payload) => {
                            drop(req);
                            outcome = SysDrainOutcome::Panicked(panic_payload_to_string(&*payload));
                            break;
                        }
                    }
                }
            }
        }
        for leftover in iter {
            let _ = catch_unwind(AssertUnwindSafe(|| drop(leftover)));
        }
        outcome
    }

    #[inline]
    fn flush_turn_stats(&self, processed: u64, turn_start: Option<Instant>) {
        if processed > 0 {
            let prev = self.messages_processed.load(Ordering::Relaxed);
            self.messages_processed
                .store(prev.saturating_add(processed), Ordering::Relaxed);
        }
        if let Some(t0) = turn_start {
            record_turn_duration(
                &self.total_turn_nanos,
                &self.max_turn_nanos,
                u64::try_from(t0.elapsed().as_nanos()).unwrap_or(u64::MAX),
            );
        }
    }
}

enum SysDrainOutcome {
    Continue,
    Stop(StopReason),
    Panicked(String),
}

impl<A: Actor + Send> Schedulable for SharedProcess<A> {
    #[allow(clippy::too_many_lines)]
    fn run_turn(self: Arc<Self>) {
        if !self.sched.begin_turn() {
            return;
        }

        let Some(mut actor) = self.take_actor_checked_out() else {
            self.sched.mark_closed();
            return;
        };

        // Zero timing overhead when disabled: `Instant::now()` is skipped completely!
        let turn_start = self
            .diag_flags
            .timing_enabled
            .load(Ordering::Relaxed)
            .then(Instant::now);
        let hook = if self.diag_flags.hook_installed.load(Ordering::Relaxed) {
            self.system
                .upgrade()
                .and_then(|s| s.diagnostics.observer_hook())
        } else {
            None
        };
        let mut processed = 0u64;

        let turn_guard = SyncTurnGuard::enter(&self.pid);
        let mut ctx_state_opt: Option<ActorCtxState<A>> = None;

        // 1. Drain isolated `sys_queue` (fast lock-free empty check skips Vec + Arc clone).
        if self.mailbox.has_sys_work() {
            let ctx_state = ctx_state_opt.get_or_insert_with(|| {
                ActorCtxState::with_runtime(
                    self.pid.clone(),
                    None,
                    Arc::clone(&self) as Arc<dyn ProcessRuntime<A>>,
                )
            });
            match self.drain_sys_commands(&mut actor, ctx_state) {
                SysDrainOutcome::Continue => {}
                SysDrainOutcome::Stop(reason) => {
                    drop(ctx_state_opt);
                    drop(turn_guard);
                    self.flush_turn_stats(processed, turn_start);
                    self.terminate_normal(actor, reason);
                    return;
                }
                SysDrainOutcome::Panicked(msg) => {
                    drop(ctx_state_opt);
                    drop(turn_guard);
                    self.flush_turn_stats(processed, turn_start);
                    self.terminate_poisoned(Some(actor), msg);
                    return;
                }
            }
        }

        // 2. Process up to 16 business messages via stack-inline zero-alloc `BatchGuard`.
        let mut async_item = None;
        if let Some(mut batch) = self.mailbox.pop_batch(DEFAULT_BATCH_LIMIT) {
            let ctx_state = ctx_state_opt.get_or_insert_with(|| {
                ActorCtxState::with_runtime(
                    self.pid.clone(),
                    None,
                    Arc::clone(&self) as Arc<dyn ProcessRuntime<A>>,
                )
            });
            while let Some(item) = batch.pop_next() {
                if item.envelope.is_async() {
                    async_item = Some(item);
                    break;
                }
                if item.envelope.is_local_async() {
                    if let Some(reply) = item.reply {
                        reply.fail(CallFailure::ProcessCrashed);
                    }
                    let _ = catch_unwind(AssertUnwindSafe(|| drop(item.envelope)));
                    continue;
                }

                ctx_state.compact_sender = item.sender;
                ctx_state.cached_sender = None;
                let span_guard = hook.as_ref().map(|h| {
                    TurnHookGuard::enter(
                        Arc::clone(h),
                        &TurnSpanContext {
                            pid: &self.pid,
                            path: self.path.as_deref(),
                            type_name: A::name(),
                            shard: None,
                            cause_link: item.trace_link,
                            is_timer: item.is_timer,
                        },
                    )
                });
                let res = catch_unwind(AssertUnwindSafe(|| {
                    item.envelope
                        .dispatch_sync(item.reply, &mut actor, &mut ctx_state.as_ctx())
                }));
                drop(span_guard);
                processed = processed.saturating_add(1);

                match res {
                    Err(payload) => {
                        drop(batch);
                        drop(ctx_state_opt);
                        drop(turn_guard);
                        self.flush_turn_stats(processed, turn_start);
                        self.terminate_poisoned(Some(actor), panic_payload_to_string(&*payload));
                        return;
                    }
                    Ok(Err(fault)) => {
                        drop(batch);
                        drop(ctx_state_opt);
                        drop(turn_guard);
                        self.flush_turn_stats(processed, turn_start);
                        self.terminate_normal(actor, StopReason::Fault(format!("{fault:?}")));
                        return;
                    }
                    Ok(Ok(())) => {
                        if ctx_state.stop_requested {
                            drop(batch);
                            drop(ctx_state_opt);
                            drop(turn_guard);
                            self.flush_turn_stats(processed, turn_start);
                            self.terminate_normal(actor, StopReason::Normal);
                            return;
                        }
                    }
                }
            }
        }
        drop(ctx_state_opt);

        if let Some(item) = async_item {
            drop(turn_guard);
            self.flush_turn_stats(processed, turn_start);
            if self.unresponsive.load(Ordering::Acquire) {
                if let Some(reply) = item.reply {
                    reply.fail(CallFailure::Unresponsive);
                    let _ = catch_unwind(AssertUnwindSafe(|| drop(item.envelope)));
                } else {
                    let _ = catch_unwind(AssertUnwindSafe(|| {
                        item.envelope
                            .notify_undelivered(None, &StopReason::Unresponsive);
                    }));
                }
                self.terminate_normal(actor, StopReason::Unresponsive);
                return;
            }
            self.drive_async_checkout(actor, item);
            return;
        }

        // 3. If marked `Unresponsive` while executing a slow sync handler, clean up
        //    immediately instead of resurrecting as a zombie actor!
        drop(turn_guard);
        self.flush_turn_stats(processed, turn_start);
        if self.unresponsive.load(Ordering::Acquire) {
            self.terminate_normal(actor, StopReason::Unresponsive);
            return;
        }
        self.return_actor_checked_in(actor);
        self.finish_and_reschedule(false);
    }
}

impl<A: Actor + Send> ErasedProcess for SharedProcess<A> {
    #[inline]
    fn actor_type_id(&self) -> TypeId {
        TypeId::of::<A>()
    }

    fn process_pid(&self) -> Option<Pid> {
        Some(self.pid.clone())
    }

    #[inline]
    fn stop(&self, reason: StopReason) {
        if let Some(this) = self.self_weak.upgrade() {
            this.request_stop(reason);
        }
    }

    #[inline]
    fn as_endpoint_box(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        let pid = self.pid.clone();
        let fast_target = FastTarget::Shared(Arc::downgrade(&self) as Weak<dyn ProcessEndpoint<A>>);
        Arc::new(EndpointBox { pid, fast_target })
    }

    fn add_monitor(&self, mref: MonitorRef, watcher: Weak<dyn ErasedProcess>) -> Option<StopReason> {
        self.observe.add_inbound_monitor(mref, watcher)
    }

    fn remove_monitor(&self, mref: MonitorRef) {
        self.observe.remove_inbound_monitor(mref);
    }

    fn add_link(
        &self,
        peer_pid: Pid,
        peer: Weak<dyn ErasedProcess>,
    ) -> Result<(), AddLinkError> {
        self.observe.add_inbound_link(peer_pid, peer)
    }

    fn add_remote_inbound_link(
        &self,
        peer_pid: Pid,
        token: u64,
        peer: Weak<dyn ErasedProcess>,
    ) -> Result<(), AddLinkError> {
        self.observe.add_remote_inbound_link(peer_pid, token, peer)
    }

    fn remove_link(&self, peer_pid: &Pid) -> bool {
        self.observe.remove_link(peer_pid).is_present()
    }

    fn remove_link_by_token(&self, peer_pid: &Pid, token: u64) -> bool {
        self.observe.remove_link_by_token(peer_pid, token)
    }

    fn deliver_signal(&self, sig: Signal) {
        if !self.alive.load(Ordering::Acquire) {
            return;
        }
        if self.mailbox.push_sys(SysCmd::Signal(sig)).is_ok() {
            self.schedule_from_ref();
        }
    }

    fn deliver_link_exit(&self, from_pid: Pid, reason: StopReason) {
        if self.observe.is_trapping_exit() {
            self.deliver_signal(Signal::Exit(Exit {
                pid: from_pid,
                reason,
            }));
        } else if reason != StopReason::Normal
            && let Some(this) = self.self_weak.upgrade()
        {
            this.request_stop(reason);
        }
    }

    fn on_child_exited(&self, ev: ChildExitEvent) {
        self.supervisor.on_child_exited(ev);
    }

    fn mark_unresponsive(&self) {
        self.unresponsive.store(true, Ordering::Release);
        self.alive.store(false, Ordering::Release);
        self.cancel_all_inflight();
        let (drained_b, drained_sys) = self.mailbox.close_unresponsive_and_drain();
        for item in drained_b {
            if let Some(reply) = item.reply {
                reply.fail(CallFailure::Unresponsive);
                let _ = catch_unwind(AssertUnwindSafe(|| drop(item.envelope)));
            } else {
                let _ = catch_unwind(AssertUnwindSafe(|| {
                    item.envelope
                        .notify_undelivered(None, &StopReason::Unresponsive);
                }));
            }
        }
        for cmd in drained_sys {
            let _ = catch_unwind(AssertUnwindSafe(|| drop(cmd)));
        }
        let remote_obs = self.system.upgrade().and_then(|s| s.remote_observer());
        self.observe.fire_on_terminate(
            &self.pid,
            &StopReason::Unresponsive,
            remote_obs.as_deref(),
        );
    }

    fn try_terminate_idle_leaf_inline(&self, reason: &StopReason) -> bool {
        if self.supervisor.has_children() {
            return false;
        }
        let Some(this) = self.self_weak.upgrade() else {
            return true;
        };
        if !this.sched.try_schedule() {
            return false;
        }
        if !this.sched.begin_turn() {
            return false;
        }
        let Some(actor) = this.take_actor_checked_out() else {
            this.sched.mark_closed();
            return true;
        };
        // Re-check `has_children()` AFTER acquiring exclusive ownership via `begin_turn()`,
        // closing the TOCTOU window where the actor spawned a child right before going IDLE!
        if this.supervisor.has_children() {
            this.return_actor_checked_in(actor);
            let _ = this.mailbox.push_sys(SysCmd::Stop(reason.clone()));
            this.finish_and_reschedule(false);
            return false;
        }
        this.terminate_normal(actor, reason.clone());
        true
    }

    fn diag_snapshot(&self) -> Option<RawActorDiag> {
        Some(RawActorDiag {
            pid: self.pid.clone(),
            path: self.path.as_deref().map(str::to_owned),
            type_name: A::name(),
            mode: ActorMode::Shared,
            parent_pid: self.parent.clone(),
            children_pids: self.supervisor.children_pids(),
            mailbox_len: self.mailbox.business_len(),
            mailbox_capacity: self.mailbox.capacity(),
            sys_queue_len: self.mailbox.sys_queue_len(),
            messages_processed: self.messages_processed.load(Ordering::Relaxed),
            restarts: self.restart_count,
            total_turn_nanos: self.total_turn_nanos.load(Ordering::Relaxed),
            max_turn_nanos: self.max_turn_nanos.load(Ordering::Relaxed),
            is_async_busy: self.async_busy.load(Ordering::Relaxed),
        })
    }

    fn request_inspect(&self) -> Result<oneshot::Receiver<Option<String>>, InspectError> {
        if !self.alive.load(Ordering::Acquire) {
            return Err(InspectError::TargetStopped);
        }
        let mut cur = self.pending_inspects.load(Ordering::Acquire);
        loop {
            if cur >= MAX_PENDING_INSPECTS_PER_ACTOR {
                return Err(InspectError::Overloaded);
            }
            match self.pending_inspects.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        let (tx, rx) = oneshot::channel();
        let req = InspectReq::new(tx, Arc::clone(&self.pending_inspects));
        if self.mailbox.push_sys(SysCmd::Inspect(req)).is_ok() {
            self.schedule_from_ref();
            Ok(rx)
        } else {
            Err(InspectError::TargetStopped)
        }
    }
}

impl<A: Actor + Send> ProcessEndpoint<A> for SharedProcess<A> {
    #[inline]
    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Acquire)
    }

    #[inline]
    fn stop(&self, reason: StopReason) {
        if let Some(this) = self.self_weak.upgrade() {
            this.request_stop(reason);
        }
    }

    #[inline]
    fn try_send_with(
        &self,
        reply: Option<RawReplyHandle>,
        sender: Option<CompactSender>,
        via_ref: bool,
        pack: &mut dyn FnMut() -> A::Envelope,
    ) -> Result<(), (SendErrorKind, Option<RawReplyHandle>)> {
        if !self.alive.load(Ordering::Acquire) {
            let kind = if self.mailbox.is_ref_swap_closed() {
                SendErrorKind::ClosedForRefSwap
            } else {
                SendErrorKind::Closed
            };
            return Err((kind, reply));
        }
        self.mailbox.try_push_with(reply, sender, via_ref, pack)?;
        self.schedule_from_ref();
        Ok(())
    }

    fn wait_for_space<'a>(&'a self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(self.mailbox.wait_for_space())
    }
}

impl<A: Actor + Send> ProcessRuntime<A> for SharedProcess<A> {
    #[inline]
    fn pid(&self) -> &Pid {
        &self.pid
    }

    #[inline]
    fn path(&self) -> Option<&str> {
        self.path.as_deref()
    }

    #[inline]
    fn parent(&self) -> Option<&Pid> {
        self.parent.as_ref()
    }

    #[inline]
    fn self_pid(&self) -> ActorPid<A> {
        let fast = FastTarget::Shared(self.self_weak.clone() as Weak<dyn ProcessEndpoint<A>>);
        ActorPid::from_parts(self.pid.clone(), self.system.clone(), fast)
    }

    #[inline]
    fn system(&self) -> Option<Arc<SystemInner>> {
        self.system.upgrade()
    }

    #[inline]
    fn supervisor(&self) -> &Arc<SupervisorCore> {
        &self.supervisor
    }

    fn push_callback(&self, cb: ActorCallback<A>) -> bool {
        let Some(this) = self.self_weak.upgrade() else {
            return false;
        };
        if !this.alive.load(Ordering::Acquire) {
            return false;
        }
        if this.mailbox.push_sys(SysCmd::Callback(cb)).is_ok() {
            this.schedule_if_needed();
            true
        } else {
            false
        }
    }

    fn reserve_inflight(&self) -> Result<(RequestId, Arc<AtomicBool>, Arc<Notify>), CapacityError> {
        self.inflight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .reserve()
    }

    fn finish_inflight(&self, id: RequestId) -> bool {
        self.inflight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .finish(id)
    }

    fn cancel_request(&self, id: RequestId) -> bool {
        let removed = self
            .inflight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(id);
        if let Some(entry) = removed {
            entry.canceled.store(true, Ordering::Release);
            entry.notify.notify_waiters();
            true
        } else {
            false
        }
    }

    fn incarnation_cancel(&self) -> (Arc<AtomicBool>, Arc<Notify>) {
        (
            Arc::clone(&self.incarnation_canceled),
            Arc::clone(&self.incarnation_notify),
        )
    }

    fn schedule_self_after(
        &self,
        delay: Duration,
        pack: Box<dyn FnOnce() -> A::Envelope + Send + 'static>,
    ) -> Result<TimerRef, Box<dyn FnOnce() -> A::Envelope + Send + 'static>> {
        let Some(sys) = self.system.upgrade() else {
            return Err(pack);
        };
        let target_id = self.pid.id;
        let target_shard = self.pid.shard;
        let weak_self = self.self_weak.clone();
        let inc_canceled = Arc::clone(&self.incarnation_canceled);
        let trace_link = if self.diag_flags.hook_installed.load(Ordering::Relaxed) {
            sys.diagnostics.capture_link(&self.pid)
        } else {
            None
        };

        let mut pack_slot = Some(pack);
        let action: Box<dyn FnOnce() + Send + 'static> = Box::new(move || {
            if inc_canceled.load(Ordering::Acquire) {
                return;
            }
            let Some(proc) = weak_self.upgrade() else {
                return;
            };
            if let Some(pack_fn) = pack_slot.take() {
                let mut f_opt = Some(pack_fn);
                let mut closure = || (f_opt.take().expect("pack once"))();
                let sender = Some(CompactSender::LocalPid {
                    id: target_id,
                    shard: target_shard,
                });
                if proc
                    .mailbox
                    .try_push_with_timer(None, sender, false, true, trace_link, &mut closure)
                    .is_ok()
                {
                    proc.schedule_from_ref();
                }
            }
        });

        match sys.timers.schedule(target_id, delay, action) {
            Ok(timer_ref) => Ok(timer_ref),
            Err(_) => Err(Box::new(|| unreachable!("timer system shutting down"))),
        }
    }

    fn set_strategy(&self, strategy: Strategy, max_restarts: usize, window: Duration) {
        self.supervisor.set_strategy(strategy, max_restarts, window);
    }

    fn monitor(&self, target: &Pid) -> Result<MonitorRef, CapacityError> {
        let Some(sys) = self.system.upgrade() else {
            return Err(CapacityError {
                kind: "system_shutdown",
                limit: 0,
            });
        };
        let Some(this) = self.self_weak.upgrade() else {
            return Err(CapacityError {
                kind: "monitors",
                limit: 0,
            });
        };
        let self_erased: Arc<dyn ErasedProcess> = this;
        observe_monitor(&self.pid, &self_erased, &self.observe, &sys, target)
    }

    fn demonitor(&self, mref: MonitorRef) {
        let sys_opt = self.system.upgrade();
        observe_demonitor(&self.pid, &self.observe, &self.mailbox, sys_opt.as_deref(), mref);
    }

    fn link(&self, target: &Pid) -> Result<(), CapacityError> {
        let Some(sys) = self.system.upgrade() else {
            return Err(CapacityError {
                kind: "system_shutdown",
                limit: 0,
            });
        };
        let Some(this) = self.self_weak.upgrade() else {
            return Err(CapacityError {
                kind: "links",
                limit: 0,
            });
        };
        let self_erased: Arc<dyn ErasedProcess> = this;
        observe_link(&self.pid, &self_erased, &self.observe, &sys, target)
    }

    fn unlink(&self, target: &Pid) {
        let sys_opt = self.system.upgrade();
        observe_unlink(&self.pid, &self.observe, sys_opt.as_deref(), target);
    }

    fn set_trap_exit(&self, enabled: bool) {
        self.observe.set_trap_exit(enabled);
    }

    fn is_trapping_exit(&self) -> bool {
        self.observe.is_trapping_exit()
    }
}

/// Supervised Tier A (`Shared`) child restarter stored in the parent's `SupervisorCore`.
struct SharedRestarter<C: Actor + Send, F: Factory<C>> {
    factory: Mutex<F>,
    _marker: PhantomData<fn() -> C>,
}

impl<C: Actor + Send, F: Factory<C>> ChildRestarter for SharedRestarter<C, F> {
    fn restart(
        self: Arc<Self>,
        req: RestartRequest,
    ) -> Pin<Box<dyn Future<Output = Result<RestartedIncarnation, SpawnError>> + Send>> {
        Box::pin(async move {
            let RestartRequest {
                sys,
                parent_link,
                parent_pid,
                full_path,
                old_id_for_swap,
                preserved,
                restart_count,
                opts,
            } = req;

            let preserved_deque = preserved.and_then(PreservedBox::into_typed::<C>);

            // Re-reserve path if it wasn't held across a `PreserveRef` swap.
            let reserved_path = if old_id_for_swap.is_some() {
                full_path
            } else if let Some(ref p) = full_path {
                match sys.reserve_path(None, Some(p.as_ref())) {
                    Ok(res) => res,
                    Err(err) => {
                        if let Some(items) = preserved_deque {
                            discard_preserved_items::<C>(Box::new(items), &StopReason::Shutdown);
                        }
                        return Err(err);
                    }
                }
            } else {
                None
            };

            let term_signal = Arc::clone(&parent_link.term_signal);
            let this_ref = Arc::clone(&self);
            let (actor_pid, proc) = sys.spawn_shared_core::<C, _>(
                Some(parent_pid),
                Some(parent_link),
                reserved_path.as_ref(),
                old_id_for_swap,
                preserved_deque,
                restart_count,
                move || {
                    let mut guard = this_ref
                        .factory
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard.create()
                },
                &opts,
            )?;

            Ok(RestartedIncarnation {
                pid: actor_pid.pid().clone(),
                stop_handle: proc as Arc<dyn ErasedProcess>,
                term_signal,
            })
        })
    }

    fn cleanup_factory(&self) {}
}

/// Optional per-poll observer hook metadata attached to [`CatchUnwindFuture`] so
/// `on_turn_enter` / `on_turn_exit` ALWAYS run symmetrically inside a single `poll()`
/// call on the same OS thread (never held across `.await`!).
pub(crate) struct AsyncPollHook {
    pub(crate) hook: Arc<dyn ObserverHook>,
    pub(crate) path: Option<Arc<str>>,
    pub(crate) type_name: &'static str,
    pub(crate) shard: Option<ShardId>,
    pub(crate) is_timer: bool,
    pub(crate) cause_link: Option<TraceLinkId>,
}

/// Safe `Future` wrapper catching panics during `AsyncMessage::handle_async` /
/// `LocalAsyncMessage::handle_local_async`, entering `SyncTurnGuard` on every
/// `poll` (for `CallError::SelfCall` & sender propagation), and dropping any
/// future (on panic OR cancellation) inside `catch_unwind` strictly outside all locks.
pub(crate) struct CatchUnwindFuture<F: ?Sized> {
    pid: Pid,
    fut: Option<Pin<Box<F>>>,
    hook_meta: Option<AsyncPollHook>,
}

impl<F: ?Sized> Drop for CatchUnwindFuture<F> {
    fn drop(&mut self) {
        if let Some(fut) = self.fut.take() {
            let _ = catch_unwind(AssertUnwindSafe(|| drop(fut)));
        }
    }
}

impl<F: Future + ?Sized> CatchUnwindFuture<F> {
    pub(crate) fn with_hook(
        pid: Pid,
        fut: Pin<Box<F>>,
        hook_meta: Option<AsyncPollHook>,
    ) -> Self {
        Self {
            pid,
            fut: Some(fut),
            hook_meta,
        }
    }
}

impl<F: Future + ?Sized> Future for CatchUnwindFuture<F> {
    type Output = Result<F::Output, String>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        let _poll_guard = SyncTurnGuard::enter(&self.pid);
        let _span_guard = self.hook_meta.as_ref().map(|m| {
            TurnHookGuard::enter(
                Arc::clone(&m.hook),
                &TurnSpanContext {
                    pid: &self.pid,
                    path: m.path.as_deref(),
                    type_name: m.type_name,
                    shard: m.shard,
                    cause_link: m.cause_link,
                    is_timer: m.is_timer,
                },
            )
        });
        let res = catch_unwind(AssertUnwindSafe(|| {
            self.fut
                .as_mut()
                .expect("CatchUnwindFuture polled after completion")
                .as_mut()
                .poll(cx)
        }));
        match res {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(out)) => {
                self.fut = None;
                Poll::Ready(Ok(out))
            }
            Err(payload) => {
                let poisoned_fut = self.fut.take();
                let _ = catch_unwind(AssertUnwindSafe(|| drop(poisoned_fut)));
                Poll::Ready(Err(panic_payload_to_string(&*payload)))
            }
        }
    }
}

pub(crate) fn panic_payload_to_string(payload: &(dyn Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_owned()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        String::from("non-string panic payload")
    }
}

type RequestOutcome<B, M2> = Result<ReplyOk<B, M2>, CallError<M2, ReplyReject<B, M2>>>;

struct InflightCleanupGuard<A: Actor> {
    rt: Weak<dyn ProcessRuntime<A>>,
    id: RequestId,
    armed: bool,
}

impl<A: Actor> Drop for InflightCleanupGuard<A> {
    fn drop(&mut self) {
        if self.armed
            && let Some(rt) = self.rt.upgrade()
        {
            let _ = rt.finish_inflight(self.id);
        }
    }
}

/// Helper backing `ActorCtx::request`.
pub(crate) fn ctx_request<A, B, M2, F>(
    rt: &Arc<dyn ProcessRuntime<A>>,
    caller_pid: &Pid,
    target: impl IntoTarget<B>,
    msg: M2,
    timeout: Option<Duration>,
    on_result: F,
) -> Result<RequestId, SendError<M2>>
where
    A: Actor,
    B: PackEnvelope<M2>,
    M2: Send + 'static,
    F: FnOnce(&mut A, Result<ReplyOk<B, M2>, CallError<M2, ReplyReject<B, M2>>>, &mut ActorCtx<'_, A>)
        + Send
        + 'static,
{
    let Some(sys) = rt.system() else {
        return Err(SendError::SystemShutdown(msg));
    };

    let Ok((req_id, req_canceled, req_notify)) = rt.reserve_inflight() else {
        return Err(SendError::MailboxFull(msg));
    };

    let (call_fut, raw_reply) = sys.call_pool.alloc::<ReplyOk<B, M2>, ReplyReject<B, M2>>();
    let sender = Some((caller_pid.id, caller_pid.shard));

    if let Err((send_err, returned_reply)) =
        target.try_send_with_reply(msg, Some(raw_reply), sender)
    {
        drop(call_fut);
        drop(returned_reply);
        rt.finish_inflight(req_id);
        return Err(send_err);
    }

    let weak_rt = Arc::downgrade(rt);
    let (inc_canceled, inc_notify) = rt.incarnation_cancel();

    sys.executor.rt().spawn(async move {
        let mut cleanup = InflightCleanupGuard {
            rt: Weak::clone(&weak_rt),
            id: req_id,
            armed: true,
        };

        let inc_wait = inc_notify.notified();
        let req_wait = req_notify.notified();
        tokio::pin!(inc_wait);
        tokio::pin!(req_wait);
        inc_wait.as_mut().enable();
        req_wait.as_mut().enable();
        if inc_canceled.load(Ordering::Acquire) || req_canceled.load(Ordering::Acquire) {
            return;
        }

        let result: Option<RequestOutcome<B, M2>> = if let Some(dur) = timeout {
            tokio::select! {
                biased;
                () = inc_wait => None,
                () = req_wait => None,
                outcome = call_fut => Some(outcome.into_call_result()),
                () = tokio::time::sleep(dur) => Some(Err(CallError::Timeout)),
            }
        } else {
            tokio::select! {
                biased;
                () = inc_wait => None,
                () = req_wait => None,
                outcome = call_fut => Some(outcome.into_call_result()),
            }
        };

        let Some(outcome) = result else {
            return;
        };
        if req_canceled.load(Ordering::Acquire) || inc_canceled.load(Ordering::Acquire) {
            return;
        }
        cleanup.armed = false;
        if let Some(rt) = weak_rt.upgrade()
            && rt.finish_inflight(req_id)
        {
            let _ = rt.push_callback(Box::new(move |actor, ctx| {
                on_result(actor, outcome, ctx);
            }));
        }
    });

    Ok(req_id)
}

/// Helper backing `ActorCtx::pipe`.
pub(crate) fn ctx_pipe<A, Fut, Out, F>(
    rt: &Arc<dyn ProcessRuntime<A>>,
    fut: Fut,
    on_complete: F,
) -> Result<RequestId, CapacityError>
where
    A: Actor,
    Fut: Future<Output = Out> + Send + 'static,
    Out: Send + 'static,
    F: FnOnce(&mut A, Out, &mut ActorCtx<'_, A>) + Send + 'static,
{
    let Some(sys) = rt.system() else {
        return Err(CapacityError {
            kind: "system_shutdown",
            limit: 0,
        });
    };

    let (req_id, req_canceled, req_notify) = rt.reserve_inflight()?;
    let weak_rt = Arc::downgrade(rt);
    let (inc_canceled, inc_notify) = rt.incarnation_cancel();

    sys.executor.rt().spawn(async move {
        let mut cleanup = InflightCleanupGuard {
            rt: Weak::clone(&weak_rt),
            id: req_id,
            armed: true,
        };

        let inc_wait = inc_notify.notified();
        let req_wait = req_notify.notified();
        tokio::pin!(inc_wait);
        tokio::pin!(req_wait);
        inc_wait.as_mut().enable();
        req_wait.as_mut().enable();
        if inc_canceled.load(Ordering::Acquire) || req_canceled.load(Ordering::Acquire) {
            return;
        }

        let output = tokio::select! {
            biased;
            () = inc_wait => None,
            () = req_wait => None,
            val = fut => Some(val),
        };

        let Some(val) = output else {
            return;
        };
        if req_canceled.load(Ordering::Acquire) || inc_canceled.load(Ordering::Acquire) {
            return;
        }
        cleanup.armed = false;
        if let Some(rt) = weak_rt.upgrade()
            && rt.finish_inflight(req_id)
        {
            let _ = rt.push_callback(Box::new(move |actor, ctx| {
                on_complete(actor, val, ctx);
            }));
        }
    });

    Ok(req_id)
}

/// Helper backing `ActorCtx::send_after`.
pub(crate) fn ctx_send_after<A, M2>(
    rt: &dyn ProcessRuntime<A>,
    delay: Duration,
    msg: M2,
) -> Result<TimerRef, SendError<M2>>
where
    A: PackEnvelope<M2>,
    M2: Send + 'static,
{
    let Some(sys) = rt.system() else {
        return Err(SendError::SystemShutdown(msg));
    };
    if sys.is_shutting_down() {
        return Err(SendError::SystemShutdown(msg));
    }

    let msg_holder = Arc::new(Mutex::new(Some(msg)));
    let holder_clone = Arc::clone(&msg_holder);
    let pack: Box<dyn FnOnce() -> A::Envelope + Send + 'static> = Box::new(move || {
        let m = holder_clone
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
            .expect("timer message still present");
        A::pack(m)
    });

    if let Ok(timer_ref) = rt.schedule_self_after(delay, pack) {
        Ok(timer_ref)
    } else {
        let returned = msg_holder
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
            .expect("timer message recovered on failure");
        Err(SendError::SystemShutdown(returned))
    }
}

/// Helper backing `ActorCtx::spawn_child` (inline on current turn stack, zero OS
/// blocking, registered in parent's `SupervisorCore` for restarts & reverse shutdown).
pub(crate) fn ctx_spawn_child<A, C, F>(
    rt: &dyn ProcessRuntime<A>,
    factory: F,
    opts: &SpawnOptions,
) -> Result<ActorPid<C>, SpawnError>
where
    A: Actor,
    C: Actor + Send,
    F: Factory<C>,
{
    let Some(sys) = rt.system() else {
        return Err(SpawnError::SystemShutdown);
    };
    if sys.is_shutting_down() {
        return Err(SpawnError::SystemShutdown);
    }

    let sup = rt.supervisor();
    let Some(child_key) = sup.begin_child_spawn() else {
        return Err(SpawnError::SystemShutdown);
    };
    let full_path = match sys.reserve_path(rt.path(), opts.name.as_deref()) {
        Ok(p) => p,
        Err(err) => {
            sup.cancel_child_spawn(child_key);
            return Err(err);
        }
    };
    let term_signal = Arc::new(ChildTermSignal::new());
    let link = ParentChildLink {
        parent: sup.parent_weak(),
        child_key,
        term_signal: Arc::clone(&term_signal),
        preserve_ref: opts.mailbox_restart_policy == MailboxRestartPolicy::PreserveRef
            && full_path.is_some(),
    };

    let restarter = Arc::new(SharedRestarter::<C, F> {
        factory: Mutex::new(factory),
        _marker: PhantomData,
    });
    let restarter_for_create = Arc::clone(&restarter);
    let (child_pid, proc) = match sys.spawn_shared_core::<C, _>(
        Some(rt.pid().clone()),
        Some(link),
        full_path.as_ref(),
        None,
        None,
        0,
        move || {
            let mut guard = restarter_for_create
                .factory
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.create()
        },
        opts,
    ) {
        Ok(res) => res,
        Err(err) => {
            sup.cancel_child_spawn(child_key);
            return Err(err);
        }
    };

    let stop_handle: Arc<dyn ErasedProcess> = proc;
    let entry = ChildEntry {
        child_key,
        current_pid: child_pid.pid().clone(),
        path: full_path,
        opts: opts.clone(),
        stop_handle: Arc::clone(&stop_handle),
        term_signal,
        restarter,
        restart_count: 0,
    };
    if !sup.finish_child_spawn(entry) {
        stop_handle.stop(StopReason::Shutdown);
        return Err(SpawnError::SystemShutdown);
    }
    Ok(child_pid)
}

/// Helper backing `ActorCtx::spawn_child_pinned` (zero OS blocking across tiers/shards,
/// factory resident in target core's `FACTORY_SLAB` for in-place `!Send` restarts).
pub(crate) fn ctx_spawn_child_pinned<A, C, F>(
    rt: &dyn ProcessRuntime<A>,
    shard: ShardId,
    factory: F,
    opts: &SpawnOptions,
) -> Result<ActorPid<C>, SpawnError>
where
    A: Actor,
    C: Actor,
    F: Factory<C>,
{
    let Some(sys) = rt.system() else {
        return Err(SpawnError::SystemShutdown);
    };
    crate::pinned::spawn_child_pinned(
        &sys,
        rt.supervisor(),
        shard,
        rt.pid().clone(),
        rt.path(),
        factory,
        opts,
    )
}

/// Helper backing `ActorCtx::spawn_child_local` (inline on current pinned shard,
/// `!Send` closure resident in this core's `FACTORY_SLAB` for supervised restarts!).
pub(crate) fn ctx_spawn_child_local<A, C, F>(
    rt: &dyn ProcessRuntime<A>,
    factory: F,
    opts: &SpawnOptions,
) -> Result<ActorPid<C>, SpawnError>
where
    A: Actor,
    C: Actor,
    F: FnMut() -> C + 'static,
{
    let Some(sys) = rt.system() else {
        return Err(SpawnError::SystemShutdown);
    };
    crate::pinned::spawn_child_local(
        &sys,
        rt.supervisor(),
        rt.pid().clone(),
        rt.path(),
        factory,
        opts,
    )
}
