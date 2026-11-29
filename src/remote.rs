#![forbid(unsafe_code)]

//! Zero-dependency remote transport & observation hooks for external cluster
//! and Erlang/OTP gateways (`taozi-cluster`, `taozi-erlang`).
//!
//! Core `taozi` deliberately carries zero network or serialization crate
//! dependencies; external gateways attach an explicit [`RemoteObserver`]
//! instance per [`ActorSystem`](crate::ActorSystem) (zero global singletons).

use std::any::{Any, TypeId};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

use crate::addr::Pid;
use crate::error::{CapacityError, StopReason};
use crate::registry::ErasedProcess;
use crate::traits::{MonitorRef, Signal};

/// Callback hook installed on an [`ActorSystem`](crate::ActorSystem) by a
/// remote cluster or BEAM transport (`taozi-cluster` / `taozi-erlang`) to
/// bridge outbound `ctx.monitor` / `ctx.demonitor` / `ctx.link` / `ctx.unlink`
/// and local exit propagation for remote peers.
pub trait RemoteObserver: Send + Sync + 'static {
    /// Called outside all runtime locks when a local actor starts monitoring a
    /// `target` hosted on another node.
    fn monitor(&self, watcher: Pid, mref: MonitorRef, target: Pid);

    /// Called outside all runtime locks when a local actor demonitors (or
    /// terminates while monitoring) a `target` hosted on another node.
    fn demonitor(&self, watcher: Pid, mref: MonitorRef, target: Pid);

    /// Called outside all runtime locks when a local actor establishes a
    /// bidirectional link to a `target` hosted on another node (OTP async style).
    fn link(&self, local_actor: Pid, target: Pid);

    /// Called outside all runtime locks when a local actor unlinks a `target`
    /// hosted on another node.
    fn unlink(&self, local_actor: Pid, target: Pid);

    /// Called outside all runtime locks when a local actor terminates while
    /// holding an outbound link to `remote_peer`.
    fn on_local_linked_exit(&self, local_actor: Pid, remote_peer: Pid, reason: StopReason);
}

/// Error returned when attaching an inbound remote link onto a local actor.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum RemoteLinkError {
    /// Target local `Pid` does not exist on this system (or invalid `node` / `boot_id`).
    #[error("target local actor not found")]
    NotFound,
    /// Target local actor has already terminated with `StopReason`.
    #[error("target local actor already terminated: {0}")]
    Terminated(StopReason),
    /// Target local actor reached its bounded `max_links` quota.
    #[error(transparent)]
    Capacity(#[from] CapacityError),
    /// An active inbound remote link for this `(remote_peer, local_target)` pair already exists.
    #[error("remote link is already active")]
    AlreadyLinked,
}

type StopCallback = Box<dyn FnOnce(StopReason) + Send + 'static>;

pub(crate) struct RemoteMonitorProxy {
    on_down: Mutex<Option<StopCallback>>,
}

impl RemoteMonitorProxy {
    pub(crate) fn new(on_down: StopCallback) -> Arc<Self> {
        Arc::new(Self {
            on_down: Mutex::new(Some(on_down)),
        })
    }

    fn disarm(&self) {
        let cb = self
            .on_down
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(f) = cb {
            let _ = catch_unwind(AssertUnwindSafe(|| drop(f)));
        }
    }
}

impl ErasedProcess for RemoteMonitorProxy {
    fn actor_type_id(&self) -> TypeId {
        TypeId::of::<Self>()
    }

    fn stop(&self, _reason: StopReason) {}

    fn as_endpoint_box(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }

    fn deliver_signal(&self, sig: Signal) {
        if let Signal::Down(down) = sig {
            let cb = self
                .on_down
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            if let Some(f) = cb {
                let _ = catch_unwind(AssertUnwindSafe(|| f(down.reason)));
            }
        }
    }
}

/// RAII registration handle for an inbound remote monitor attached to a local
/// actor via [`ActorSystem::attach_remote_monitor`](crate::ActorSystem::attach_remote_monitor).
///
/// Uses a fresh local [`MonitorRef`] so remote peers' monitor IDs can never
/// collide with each other or with local monitors. Dropping this handle disarms
/// the callback and removes ONLY this exact monitor registration strictly outside locks.
pub struct RemoteMonitorHandle {
    proxy: Arc<RemoteMonitorProxy>,
    target: Weak<dyn ErasedProcess>,
    local_mref: MonitorRef,
}

impl std::fmt::Debug for RemoteMonitorHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteMonitorHandle")
            .field("local_mref", &self.local_mref)
            .finish_non_exhaustive()
    }
}

impl RemoteMonitorHandle {
    pub(crate) fn new(
        proxy: Arc<RemoteMonitorProxy>,
        target: Weak<dyn ErasedProcess>,
        local_mref: MonitorRef,
    ) -> Self {
        Self {
            proxy,
            target,
            local_mref,
        }
    }

    /// Returns the locally unique monitor token associated with this registration.
    #[inline]
    pub const fn local_monitor_ref(&self) -> MonitorRef {
        self.local_mref
    }
}

impl Drop for RemoteMonitorHandle {
    fn drop(&mut self) {
        self.proxy.disarm();
        if let Some(target) = self.target.upgrade() {
            target.remove_monitor(self.local_mref);
        }
    }
}

pub(crate) struct RemoteLinkProxy {
    active: AtomicBool,
    on_exit: Mutex<Option<StopCallback>>,
}

impl RemoteLinkProxy {
    pub(crate) fn new(on_exit: StopCallback) -> Arc<Self> {
        Arc::new(Self {
            active: AtomicBool::new(true),
            on_exit: Mutex::new(Some(on_exit)),
        })
    }

    fn disarm(&self) {
        self.active.store(false, Ordering::Release);
        let cb = self
            .on_exit
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(f) = cb {
            let _ = catch_unwind(AssertUnwindSafe(|| drop(f)));
        }
    }
}

impl ErasedProcess for RemoteLinkProxy {
    fn actor_type_id(&self) -> TypeId {
        TypeId::of::<Self>()
    }

    fn stop(&self, _reason: StopReason) {}

    fn as_endpoint_box(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }

    fn remove_link(&self, _peer_pid: &Pid) -> bool {
        self.active.swap(false, Ordering::AcqRel)
    }

    fn deliver_link_exit(&self, _from_pid: Pid, reason: StopReason) {
        let cb = self
            .on_exit
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(f) = cb {
            let _ = catch_unwind(AssertUnwindSafe(|| f(reason)));
        }
    }
}

/// RAII registration handle for an inbound remote bidirectional link attached
/// to a local actor via [`ActorSystem::attach_remote_link`](crate::ActorSystem::attach_remote_link).
///
/// Tagged with a locally unique `token` so dropping this handle removes ONLY
/// its own registration and can never wipe out another link.
pub struct RemoteLinkHandle {
    proxy: Arc<RemoteLinkProxy>,
    target: Weak<dyn ErasedProcess>,
    remote_peer: Pid,
    token: u64,
    detached: bool,
}

impl std::fmt::Debug for RemoteLinkHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteLinkHandle")
            .field("remote_peer", &self.remote_peer)
            .field("token", &self.token)
            .finish_non_exhaustive()
    }
}

impl RemoteLinkHandle {
    pub(crate) fn new(
        proxy: Arc<RemoteLinkProxy>,
        target: Weak<dyn ErasedProcess>,
        remote_peer: Pid,
        token: u64,
    ) -> Self {
        Self {
            proxy,
            target,
            remote_peer,
            token,
            detached: false,
        }
    }

    /// Delivers a remote exit signal (`reason`) to the linked local actor if
    /// this link registration is still active (honoring `trap_exit` and race-free `unlink`).
    ///
    /// Returns `true` if the link was still active and exit was delivered.
    pub fn deliver_exit(mut self, reason: StopReason) -> bool {
        self.proxy.disarm();
        self.detached = true;
        if let Some(target) = self.target.upgrade()
            && target.remove_link_by_token(&self.remote_peer, self.token)
        {
            target.deliver_link_exit(self.remote_peer.clone(), reason);
            true
        } else {
            false
        }
    }

    /// Cleanly detaches this link registration without firing an exit signal.
    pub fn unlink(mut self) {
        self.proxy.disarm();
        self.detached = true;
        if let Some(target) = self.target.upgrade() {
            let _ = target.remove_link_by_token(&self.remote_peer, self.token);
        }
    }
}

impl Drop for RemoteLinkHandle {
    fn drop(&mut self) {
        self.proxy.disarm();
        if !self.detached
            && let Some(target) = self.target.upgrade()
        {
            let _ = target.remove_link_by_token(&self.remote_peer, self.token);
        }
    }
}
