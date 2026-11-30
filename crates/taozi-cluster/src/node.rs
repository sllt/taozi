#![forbid(unsafe_code)]

//! [`ClusterNode`], 3-class QUIC stream session manager, remote typed handles
//! ([`RemoteRef`], [`RemotePid`]), and transparent [`RemoteObserver`] bridge.

use std::collections::{HashMap, HashSet};
use std::marker::PhantomData;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use serde::Serialize;
use serde::de::DeserializeOwned;
use taozi::remote::{RemoteLinkError, RemoteLinkHandle, RemoteMonitorHandle, RemoteObserver};
use taozi::wire::{FixedWidthWire, WireMessage};
use taozi::{
    Actor, ActorSystem, Addr, AsyncReplyOk, CallFailure, Infallible, LocalAsyncReplyOk, Message,
    MonitorRef, NodeName, ParseRefError, Pid, Ref, Reply, ReplyOk, ReplyReject, SendError,
    StopReason, parse_ref,
};
use tokio::sync::{Notify, mpsc, oneshot};

use crate::cancel::{CancelTombstones, DEFAULT_MAX_TOMBSTONES, InflightReqSet};
use crate::codec::{CodecRegistry, InboundCallAdmit};
use crate::directory::ClusterDirectory;
use crate::error::{
    ClusterCallError, ClusterError, ClusterRawCallError, ClusterSendError, WireCodecError,
};
use crate::protocol::{
    CallReplyFrame, ControlFrame, DEFAULT_MAX_FRAME_BYTES, HARD_MAX_FRAME_BYTES, InboxFrame,
    MAX_INBOX_SHARDS, MAX_REPLY_BATCH_LEN, PROTOCOL_VERSION, ReplyBatchFrame, STREAM_KIND_INBOX,
    STREAM_KIND_REPLY, WireAddr, WireCallFailure, WirePid, WireReplyOutcome, WireStopReason,
    decode_postcard_exact, encode_frame, inbox_shard_for_target, read_quic_frame_bytes,
    write_quic_frame,
};
use crate::tls::{
    ClusterTlsConfig, build_transport_config, verify_peer_identity_node_name,
};

/// Default number of persistent unidirectional Inbox streams (`K`) per peer.
pub const DEFAULT_INBOX_SHARDS: u16 = 8;

/// Default per-shard outbound Inbox queue capacity.
pub const DEFAULT_MAX_PENDING_INBOX_PER_SHARD: usize = 2048;

/// Default bounded pending replies per peer Reply stream (prevents OOM on stalled peer).
pub const DEFAULT_MAX_PENDING_REPLIES: usize = 4096;

/// Minimum permitted heartbeat interval (prevents `tokio::time::interval(ZERO)` panic).
pub const MIN_HEARTBEAT_INTERVAL: Duration = Duration::from_millis(10);

/// Minimum permitted idle timeout.
pub const MIN_IDLE_TIMEOUT: Duration = Duration::from_millis(50);

/// Configuration for starting a [`ClusterNode`].
#[derive(Clone, Debug)]
pub struct ClusterConfig {
    /// Local UDP socket address to bind for QUIC.
    pub bind_addr: SocketAddr,
    /// Optional advertised address registered in [`ClusterDirectory`] (defaults to actual bound local addr).
    pub advertise_addr: Option<SocketAddr>,
    /// Mutual TLS 1.3 credentials and trusted CA roots (`ALPN = "taozi/1"`).
    pub tls: ClusterTlsConfig,
    /// Number of persistent unidirectional sharded Inbox streams `K` (`1..=64`, default: 8).
    pub inbox_shards: u16,
    /// Periodic Stream 0 application heartbeat interval (clamped `>= 10ms`, default: 2s).
    pub heartbeat_interval: Duration,
    /// QUIC & control-plane idle timeout before declaring peer unreachable (clamped `>= 50ms`, default: 10s).
    pub idle_timeout: Duration,
    /// Maximum allowed wire frame payload size (default: 4 MiB, capped at 16 MiB).
    pub max_frame_bytes: usize,
    /// Bounded outbound queue depth per Inbox shard stream (default: 2048).
    pub max_pending_inbox_per_shard: usize,
    /// Bounded outbound Reply stream queue depth per peer (default: 4096).
    pub max_pending_replies: usize,
    /// Defense-in-depth cap on per-peer receiver cancel tombstones (default: 65,536).
    pub max_tombstones_per_peer: usize,
    /// Timeout for establishing an outbound QUIC connection + Stream 0 Hello (default: 5s).
    pub connect_timeout: Duration,
    /// QUIC per-stream receive window in bytes (default: 2 MiB).
    pub stream_receive_window: u32,
    /// QUIC connection-wide receive window in bytes (default: 8 MiB).
    pub connection_receive_window: u32,
}

impl ClusterConfig {
    /// Creates a [`ClusterConfig`] with production-safe defaults for `bind_addr` and `tls`.
    pub fn new(bind_addr: SocketAddr, tls: ClusterTlsConfig) -> Self {
        Self {
            bind_addr,
            advertise_addr: None,
            tls,
            inbox_shards: DEFAULT_INBOX_SHARDS,
            heartbeat_interval: Duration::from_secs(2),
            idle_timeout: Duration::from_secs(10),
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            max_pending_inbox_per_shard: DEFAULT_MAX_PENDING_INBOX_PER_SHARD,
            max_pending_replies: DEFAULT_MAX_PENDING_REPLIES,
            max_tombstones_per_peer: DEFAULT_MAX_TOMBSTONES,
            connect_timeout: Duration::from_secs(5),
            stream_receive_window: 2 * 1024 * 1024,
            connection_receive_window: 8 * 1024 * 1024,
        }
    }

    /// Sets the advertised socket address registered in [`ClusterDirectory`].
    #[must_use]
    pub const fn with_advertise_addr(mut self, addr: SocketAddr) -> Self {
        self.advertise_addr = Some(addr);
        self
    }

    /// Sets the number of persistent sharded Inbox streams `K` (clamped to `1..=64`).
    #[must_use]
    pub fn with_inbox_shards(mut self, k: u16) -> Self {
        self.inbox_shards = k.clamp(1, MAX_INBOX_SHARDS);
        self
    }

    /// Sets the Stream 0 heartbeat interval (clamped `>= 10ms`).
    #[must_use]
    pub fn with_heartbeat_interval(mut self, interval: Duration) -> Self {
        self.heartbeat_interval = interval.max(MIN_HEARTBEAT_INTERVAL);
        self
    }

    /// Sets the QUIC and control-plane idle timeout (clamped `>= 50ms`).
    #[must_use]
    pub fn with_idle_timeout(mut self, timeout: Duration) -> Self {
        self.idle_timeout = timeout.max(MIN_IDLE_TIMEOUT);
        self
    }

    /// Sets the outbound QUIC connect + Hello handshake timeout.
    #[must_use]
    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout.max(MIN_IDLE_TIMEOUT);
        self
    }

    /// Sets the maximum allowed wire frame size (clamped to `256..=16 MiB`).
    #[must_use]
    pub fn with_max_frame_bytes(mut self, bytes: usize) -> Self {
        self.max_frame_bytes = bytes.clamp(256, HARD_MAX_FRAME_BYTES);
        self
    }

    /// Sets the QUIC receive windows (useful for backpressure stress testing).
    #[must_use]
    pub const fn with_receive_windows(mut self, stream_bytes: u32, conn_bytes: u32) -> Self {
        self.stream_receive_window = stream_bytes;
        self.connection_receive_window = conn_bytes;
        self
    }
}

/// Diagnostic snapshot of a peer session's cancellation & in-flight state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeerCancelStats {
    /// Active receiver-side cancel-before-arrival tombstones.
    pub tombstones: usize,
    /// Receiver-side monotonic `min_inflight_req_id` watermark.
    pub watermark: u64,
    /// Currently admitted local calls tracked for cancellation.
    pub inbound_inflight: usize,
    /// Currently pending outbound calls awaiting replies from this peer.
    pub outbound_inflight: usize,
}

struct PendingOutboundCalls {
    req_set: InflightReqSet,
    waiters: HashMap<u64, oneshot::Sender<WireReplyOutcome>>,
    closed: bool,
}

impl PendingOutboundCalls {
    fn new() -> Self {
        Self {
            req_set: InflightReqSet::new(),
            waiters: HashMap::new(),
            closed: false,
        }
    }
}

struct InboundRegistry<K, V> {
    closed: bool,
    entries: HashMap<K, V>,
}

impl<K, V> InboundRegistry<K, V> {
    fn new() -> Self {
        Self {
            closed: false,
            entries: HashMap::new(),
        }
    }
}

#[derive(Clone)]
struct OutboundMonitorRec {
    mref: MonitorRef,
    watcher: Pid,
    target: Pid,
}

struct PeerSession {
    session_id: u64,
    remote_node: NodeName,
    remote_boot_id: [u8; 16],
    is_outbound: bool,
    negotiated_shards: u16,
    conn: quinn::Connection,
    /// Unbounded reliable control queue (bounded naturally by actor monitor/link/call quotas).
    control_tx: mpsc::UnboundedSender<ControlFrame>,
    inbox_txs: Vec<mpsc::Sender<InboxFrame>>,
    /// Bounded batched reply queue (stalled peer overflow closes session instead of OOM).
    reply_tx: mpsc::Sender<CallReplyFrame>,
    pending_calls: Arc<Mutex<PendingOutboundCalls>>,
    cancel_state: Arc<Mutex<CancelTombstones>>,
    inbound_monitors: Arc<Mutex<InboundRegistry<(Pid, u64), RemoteMonitorHandle>>>,
    inbound_links: Arc<Mutex<InboundRegistry<(Pid, Pid), RemoteLinkHandle>>>,
    accepted_inbox_shards: Mutex<HashSet<u16>>,
    reply_stream_accepted: AtomicBool,
    last_control_activity: Mutex<Instant>,
    replaced_same_boot: AtomicBool,
    cleaned_up: AtomicBool,
}

impl PeerSession {
    fn inbox_shards(&self) -> u16 {
        self.negotiated_shards
    }

    fn send_control(&self, frame: ControlFrame) {
        let _ = self.control_tx.send(frame);
    }

    fn record_control_activity(&self) {
        let mut guard = self
            .last_control_activity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = Instant::now();
    }

    fn elapsed_since_control_activity(&self) -> Duration {
        let guard = self
            .last_control_activity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.elapsed()
    }

    fn enqueue_reply_or_close(&self, inner: &ClusterInner, frame: CallReplyFrame) {
        if let Err(mpsc::error::TrySendError::Full(_)) = self.reply_tx.try_send(frame) {
            self.conn
                .close(quinn::VarInt::from_u32(10), b"reply queue overflow");
            inner.cleanup_session(self);
        }
    }
}

struct ClusterInner {
    system: ActorSystem,
    registry: Arc<CodecRegistry>,
    directory: Arc<dyn ClusterDirectory>,
    config: ClusterConfig,
    endpoint: quinn::Endpoint,
    local_addr: SocketAddr,
    advertise_addr: SocketAddr,
    next_session_id: AtomicU64,
    shutting_down: AtomicBool,
    peers: Mutex<HashMap<NodeName, Arc<PeerSession>>>,
    peer_connected_notify: Notify,
    dial_locks: Mutex<HashMap<NodeName, Arc<tokio::sync::Mutex<()>>>>,
    outbound_monitors: Mutex<HashMap<NodeName, HashMap<u64, OutboundMonitorRec>>>,
    outbound_links: Mutex<HashMap<NodeName, HashSet<(Pid, Pid)>>>,
}

impl ClusterInner {
    fn dial_lock_for(&self, node: &NodeName) -> Arc<tokio::sync::Mutex<()>> {
        let mut guard = self
            .dial_locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Arc::clone(
            guard
                .entry(node.clone())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    fn prune_dial_lock(&self, node: &NodeName, lock_arc: &Arc<tokio::sync::Mutex<()>>) {
        let mut guard = self
            .dial_locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Strong count == 2 means ONLY `guard` map + caller's `lock_arc` reference it.
        if Arc::strong_count(lock_arc) == 2
            && guard
                .get(node)
                .is_some_and(|existing| Arc::ptr_eq(existing, lock_arc))
        {
            guard.remove(node);
        }
    }

    fn get_peer(&self, node: &NodeName) -> Option<Arc<PeerSession>> {
        let guard = self
            .peers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.get(node).cloned()
    }

    fn shutdown_sync_resources(&self) {
        self.shutting_down.store(true, Ordering::Release);
        self.system.clear_remote_observer();
        let sessions: Vec<Arc<PeerSession>> = {
            let mut guard = self
                .peers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.drain().map(|(_, s)| s).collect()
        };
        for s in sessions {
            s.conn.close(quinn::VarInt::from_u32(0), b"cluster shutdown");
            self.cleanup_session(&s);
        }
        {
            let mut guard = self
                .dial_locks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.clear();
        }
        self.endpoint
            .close(quinn::VarInt::from_u32(0), b"cluster shutdown");
    }

    async fn get_or_connect(
        self: &Arc<Self>,
        target_node: &NodeName,
    ) -> Result<Arc<PeerSession>, ClusterError> {
        if self.shutting_down.load(Ordering::Acquire) {
            return Err(ClusterError::ShuttingDown);
        }
        if let Some(session) = self.get_peer(target_node) {
            return Ok(session);
        }

        let dial_lock = self.dial_lock_for(target_node);
        let result = {
            let _dial_guard = dial_lock.lock().await;

            if self.shutting_down.load(Ordering::Acquire) {
                Err(ClusterError::ShuttingDown)
            } else if let Some(session) = self.get_peer(target_node) {
                Ok(session)
            } else {
                self.dial_once_locked(target_node).await
            }
        };
        self.prune_dial_lock(target_node, &dial_lock);
        result
    }

    async fn dial_once_locked(
        self: &Arc<Self>,
        target_node: &NodeName,
    ) -> Result<Arc<PeerSession>, ClusterError> {
        let addr = self
            .directory
            .resolve_node(target_node)
            .await?
            .ok_or_else(|| ClusterError::NodeNotFound(target_node.clone()))?;

        let connecting = self
            .endpoint
            .connect(addr, &self.config.tls.server_name)
            .map_err(|e| ClusterError::PeerUnreachable {
                node: target_node.clone(),
                detail: e.to_string(),
            })?;

        let conn = tokio::time::timeout(self.config.connect_timeout, connecting)
            .await
            .map_err(|_| ClusterError::PeerUnreachable {
                node: target_node.clone(),
                detail: String::from("QUIC connect timed out"),
            })?
            .map_err(|e| ClusterError::PeerUnreachable {
                node: target_node.clone(),
                detail: e.to_string(),
            })?;

        match self
            .handshake_and_install(conn, true, Some(target_node))
            .await
        {
            Ok(session) => Ok(session),
            Err(err) => {
                // Simultaneous bidirectional dial tie-breaker: peer may have
                // closed our losing outbound connection right as its winning
                // inbound connection arrived at our accept loop.
                if let Some(session) = self.get_peer(target_node) {
                    return Ok(session);
                }
                let deadline = Instant::now() + Duration::from_millis(500);
                while Instant::now() < deadline {
                    let notified = self.peer_connected_notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if let Some(session) = self.get_peer(target_node) {
                        return Ok(session);
                    }
                    let rem = deadline.saturating_duration_since(Instant::now());
                    if tokio::time::timeout(rem, notified).await.is_err() {
                        break;
                    }
                }
                if let Some(session) = self.get_peer(target_node) {
                    return Ok(session);
                }
                Err(err)
            }
        }
    }

    #[allow(clippy::too_many_lines)]
    async fn handshake_and_install(
        self: &Arc<Self>,
        conn: quinn::Connection,
        is_outbound: bool,
        expected_node: Option<&NodeName>,
    ) -> Result<Arc<PeerSession>, ClusterError> {
        let local_node = self.system.node_name().clone();
        let local_boot_id = self.system.boot_id();
        let local_shards = self.config.inbox_shards.clamp(1, MAX_INBOX_SHARDS);
        let max_frame = self.config.max_frame_bytes;

        let local_hello = ControlFrame::Hello {
            protocol_version: PROTOCOL_VERSION,
            node_name: local_node.as_str().to_owned(),
            boot_id: local_boot_id,
            inbox_shards: local_shards,
        };

        let (mut ctrl_send, mut ctrl_recv) = if is_outbound {
            let (mut s, r) = tokio::time::timeout(self.config.connect_timeout, conn.open_bi())
                .await
                .map_err(|_| ClusterError::PeerUnreachable {
                    node: expected_node.cloned().unwrap_or_else(|| local_node.clone()),
                    detail: String::from("control stream open timed out"),
                })?
                .map_err(|e| ClusterError::PeerUnreachable {
                    node: expected_node.cloned().unwrap_or_else(|| local_node.clone()),
                    detail: e.to_string(),
                })?;
            write_quic_frame(&mut s, &local_hello, max_frame).await?;
            (s, r)
        } else {
            tokio::time::timeout(self.config.connect_timeout, conn.accept_bi())
                .await
                .map_err(|_| ClusterError::PeerUnreachable {
                    node: local_node.clone(),
                    detail: String::from("inbound control stream accept timed out"),
                })?
                .map_err(|e| ClusterError::PeerUnreachable {
                    node: local_node.clone(),
                    detail: e.to_string(),
                })?
        };

        let peer_hello_bytes = tokio::time::timeout(
            self.config.connect_timeout,
            read_quic_frame_bytes(&mut ctrl_recv, max_frame),
        )
        .await
        .map_err(|_| ClusterError::PeerUnreachable {
            node: expected_node.cloned().unwrap_or_else(|| local_node.clone()),
            detail: String::from("peer Hello timed out"),
        })??
        .ok_or(WireCodecError::UnexpectedEof)?;

        let peer_hello: ControlFrame = decode_postcard_exact(&peer_hello_bytes)?;
        peer_hello.validate()?;

        let (remote_node, remote_boot_id, peer_shards) = match peer_hello {
            ControlFrame::Hello {
                node_name,
                boot_id,
                inbox_shards,
                ..
            } => (
                NodeName::try_new(node_name).map_err(WireCodecError::from)?,
                boot_id,
                inbox_shards,
            ),
            _ => return Err(ClusterError::Codec(WireCodecError::ExpectedHello)),
        };

        if remote_node == local_node {
            conn.close(quinn::VarInt::from_u32(1), b"self connection rejected");
            return Err(ClusterError::PeerUnreachable {
                node: remote_node,
                detail: String::from("refusing cluster connection to own node name"),
            });
        }

        if let Some(exp) = expected_node
            && exp != &remote_node
        {
            conn.close(quinn::VarInt::from_u32(2), b"node name mismatch");
            return Err(ClusterError::PeerUnreachable {
                node: exp.clone(),
                detail: format!("peer identified as `{remote_node}`, expected `{exp}`"),
            });
        }

        // Enforce X.509 certificate binding against `Hello.node_name` (prevents same-CA impersonation!).
        if self.config.tls.verify_peer_node_name
            && let Err(err) = verify_peer_identity_node_name(&conn, remote_node.as_str())
        {
            conn.close(quinn::VarInt::from_u32(8), b"peer cert node_name mismatch");
            return Err(err);
        }

        // For inbound connections, check BEFORE replying `Hello` if an existing
        // opposite-direction outbound winner for the same `boot_id` already exists.
        if !is_outbound {
            let local_lt_remote =
                (local_node.as_str(), local_boot_id) < (remote_node.as_str(), remote_boot_id);
            let existing_wins = {
                let guard = self
                    .peers
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                guard.get(&remote_node).and_then(|ex| {
                    if ex.remote_boot_id == remote_boot_id && local_lt_remote && ex.is_outbound {
                        Some(Arc::clone(ex))
                    } else {
                        None
                    }
                })
            };
            if let Some(winner) = existing_wins {
                conn.close(quinn::VarInt::from_u32(3), b"duplicate connection tiebreak");
                return Ok(winner);
            }
            write_quic_frame(&mut ctrl_send, &local_hello, max_frame).await?;
        }

        // Negotiate effective Inbox shards cleanly across asymmetric peer configs!
        let negotiated_shards = local_shards.min(peer_shards).clamp(1, MAX_INBOX_SHARDS);

        let session_id = self.next_session_id.fetch_add(1, Ordering::Relaxed);
        let (control_tx, control_rx) = mpsc::unbounded_channel();
        let (reply_tx, reply_rx) = mpsc::channel(self.config.max_pending_replies.max(1));

        let mut inbox_senders = Vec::with_capacity(usize::from(negotiated_shards));
        let mut inbox_receivers = Vec::with_capacity(usize::from(negotiated_shards));
        for _ in 0..negotiated_shards {
            let (tx, rx) = mpsc::channel(self.config.max_pending_inbox_per_shard.max(1));
            inbox_senders.push(tx);
            inbox_receivers.push(rx);
        }

        let session = Arc::new(PeerSession {
            session_id,
            remote_node: remote_node.clone(),
            remote_boot_id,
            is_outbound,
            negotiated_shards,
            conn: conn.clone(),
            control_tx,
            inbox_txs: inbox_senders,
            reply_tx,
            pending_calls: Arc::new(Mutex::new(PendingOutboundCalls::new())),
            cancel_state: Arc::new(Mutex::new(CancelTombstones::new(
                self.config.max_tombstones_per_peer,
            ))),
            inbound_monitors: Arc::new(Mutex::new(InboundRegistry::new())),
            inbound_links: Arc::new(Mutex::new(InboundRegistry::new())),
            accepted_inbox_shards: Mutex::new(HashSet::new()),
            reply_stream_accepted: AtomicBool::new(false),
            last_control_activity: Mutex::new(Instant::now()),
            replaced_same_boot: AtomicBool::new(false),
            cleaned_up: AtomicBool::new(false),
        });

        // Deterministic simultaneous-dial tie-breaking (ONLY when opposite directions race!)
        // + same-direction reconnect replacement + boot_id reboot detection.
        let mut replaced_old: Option<(Arc<PeerSession>, bool)> = None;
        let winner_session = {
            let mut guard = self
                .peers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if self.shutting_down.load(Ordering::Acquire) {
                drop(guard);
                conn.close(quinn::VarInt::from_u32(0), b"shutting down");
                return Err(ClusterError::ShuttingDown);
            }
            if let Some(existing) = guard.get(&remote_node) {
                if existing.remote_boot_id == remote_boot_id {
                    if is_outbound == existing.is_outbound {
                        // Same-direction reconnect from same boot_id (e.g. peer dropped old conn
                        // or NAT rebound): supersede stale session cleanly and replay observers!
                        existing.replaced_same_boot.store(true, Ordering::Release);
                        let old = guard
                            .insert(remote_node.clone(), Arc::clone(&session))
                            .expect("existing peer");
                        replaced_old = Some((old, true));
                        Arc::clone(&session)
                    } else {
                        // Opposite-direction simultaneous dial tie-breaker:
                        // smaller (node_name, boot_id) prefers outbound; larger prefers inbound.
                        let local_lt_remote = (local_node.as_str(), local_boot_id)
                            < (remote_node.as_str(), remote_boot_id);
                        let prefer_new = if local_lt_remote {
                            is_outbound
                        } else {
                            !is_outbound
                        };
                        if prefer_new {
                            existing.replaced_same_boot.store(true, Ordering::Release);
                            let old = guard
                                .insert(remote_node.clone(), Arc::clone(&session))
                                .expect("existing peer");
                            replaced_old = Some((old, true));
                            Arc::clone(&session)
                        } else {
                            session.replaced_same_boot.store(true, Ordering::Release);
                            let existing_clone = Arc::clone(existing);
                            drop(guard);
                            conn.close(
                                quinn::VarInt::from_u32(3),
                                b"duplicate connection tiebreak",
                            );
                            return Ok(existing_clone);
                        }
                    }
                } else {
                    // Peer rebooted: always replace old session and fire NodeUnreachable on old!
                    let old = guard
                        .insert(remote_node.clone(), Arc::clone(&session))
                        .expect("existing peer");
                    replaced_old = Some((old, false));
                    Arc::clone(&session)
                }
            } else {
                guard.insert(remote_node.clone(), Arc::clone(&session));
                Arc::clone(&session)
            }
        };

        let mut need_replay_same_boot = false;
        if let Some((old, same_boot)) = replaced_old {
            need_replay_same_boot = same_boot;
            old.conn.close(
                quinn::VarInt::from_u32(if same_boot { 3 } else { 4 }),
                if same_boot {
                    b"superseded by tiebreak or reconnect"
                } else {
                    b"peer rebooted with new boot_id"
                },
            );
            self.cleanup_session(&old);
        }

        // Spawn persistent Stream 0 writer + heartbeat, Stream 0 reader, negotiated_shards
        // Inbox writers, bounded Reply writer, and inbound unidirectional accept loop.
        let rt = self.system.runtime_handle();

        // 1. Stream 0 control writer + watermark-carrying heartbeat + liveness check.
        {
            let inner = Arc::clone(self);
            let sess = Arc::clone(&winner_session);
            let hb_interval = self.config.heartbeat_interval.max(MIN_HEARTBEAT_INTERVAL);
            let idle_timeout = self.config.idle_timeout.max(MIN_IDLE_TIMEOUT);
            rt.spawn(async move {
                run_control_writer(
                    Arc::clone(&sess),
                    ctrl_send,
                    control_rx,
                    hb_interval,
                    idle_timeout,
                    max_frame,
                )
                .await;
                inner.cleanup_session(&sess);
            });
        }

        // 2. Stream 0 control reader.
        {
            let inner = Arc::clone(self);
            let sess = Arc::clone(&winner_session);
            rt.spawn(async move {
                run_control_reader(Arc::clone(&inner), Arc::clone(&sess), ctrl_recv, max_frame)
                    .await;
                inner.cleanup_session(&sess);
            });
        }

        // 3. Negotiated K persistent unidirectional sharded Inbox writers (Streams 1..=K).
        for (shard_idx, rx) in inbox_receivers.into_iter().enumerate() {
            let inner = Arc::clone(self);
            let sess = Arc::clone(&winner_session);
            #[allow(clippy::cast_possible_truncation)]
            let shard_u16 = shard_idx as u16;
            rt.spawn(async move {
                run_inbox_writer(Arc::clone(&sess), shard_u16, rx, max_frame).await;
                inner.cleanup_session(&sess);
            });
        }

        // 4. Persistent unidirectional byte-budgeted batched Reply writer.
        {
            let inner = Arc::clone(self);
            let sess = Arc::clone(&winner_session);
            rt.spawn(async move {
                run_reply_writer(Arc::clone(&sess), reply_rx, max_frame).await;
                inner.cleanup_session(&sess);
            });
        }

        // 5. Inbound unidirectional stream acceptor (dispatches Inbox & Reply streams).
        {
            let inner = Arc::clone(self);
            let sess = Arc::clone(&winner_session);
            rt.spawn(async move {
                run_uni_accept_loop(Arc::clone(&inner), Arc::clone(&sess), max_frame).await;
                inner.cleanup_session(&sess);
            });
        }

        // If we superseded a same-boot session (tie-break or same-direction reconnect),
        // replay all active outbound monitors and links onto the winning session so
        // zero observation registrations are ever silently dropped!
        if need_replay_same_boot {
            self.replay_outbound_observations(&winner_session);
        }

        self.peer_connected_notify.notify_waiters();
        Ok(winner_session)
    }

    fn replay_outbound_observations(&self, session: &Arc<PeerSession>) {
        let monitors: Vec<OutboundMonitorRec> = {
            let guard = self
                .outbound_monitors
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard
                .get(&session.remote_node)
                .map(|m| {
                    m.values()
                        .filter(|r| r.target.boot_id == session.remote_boot_id)
                        .cloned()
                        .collect()
                })
                .unwrap_or_default()
        };
        for rec in monitors {
            session.send_control(ControlFrame::MonitorReq {
                monitor_id: rec.mref.0,
                watcher: WirePid::from(&rec.watcher),
                target: WirePid::from(&rec.target),
            });
        }

        let links: Vec<(Pid, Pid)> = {
            let guard = self
                .outbound_links
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard
                .get(&session.remote_node)
                .map(|s| {
                    s.iter()
                        .filter(|(_, t)| t.boot_id == session.remote_boot_id)
                        .cloned()
                        .collect()
                })
                .unwrap_or_default()
        };
        for (local_actor, target) in links {
            session.send_control(ControlFrame::LinkReq {
                peer: WirePid::from(&local_actor),
                target: WirePid::from(&target),
            });
        }
    }

    #[allow(clippy::too_many_lines)]
    fn cleanup_session(&self, session: &PeerSession) {
        if session.cleaned_up.swap(true, Ordering::AcqRel) {
            return;
        }

        // Always close the underlying QUIC connection first so all writer/reader tasks
        // wake immediately via `session.conn.closed()` and drop `Arc<PeerSession>`!
        session
            .conn
            .close(quinn::VarInt::from_u32(0), b"session closed");

        // 1. Remove from active peers map ONLY if this session is still current.
        {
            let mut peers = self
                .peers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if peers
                .get(&session.remote_node)
                .is_some_and(|cur| cur.session_id == session.session_id)
            {
                peers.remove(&session.remote_node);
            }
        }

        // 2. Wake all pending outbound calls with disconnect (outside mutex!).
        let waiters = {
            let mut pending = session
                .pending_calls
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            pending.closed = true;
            std::mem::take(&mut pending.waiters)
        };
        drop(waiters);

        // 3. Cancel all admitted inbound local CallHandles outside mutex.
        let handles = {
            let mut cancel = session
                .cancel_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            cancel.drain_all_inflight()
        };
        for handle in handles {
            handle.cancel();
        }

        // 4. Mark inbound monitors closed and detach strictly outside mutex.
        let in_monitors: Vec<RemoteMonitorHandle> = {
            let mut guard = session
                .inbound_monitors
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.closed = true;
            guard.entries.drain().map(|(_, h)| h).collect()
        };
        drop(in_monitors);

        let same_boot_replaced = session.replaced_same_boot.load(Ordering::Acquire);

        // 5. Mark inbound links closed and handle strictly outside mutex.
        let in_links: Vec<RemoteLinkHandle> = {
            let mut guard = session
                .inbound_links
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.closed = true;
            guard.entries.drain().map(|(_, h)| h).collect()
        };
        if same_boot_replaced {
            // Superseded by same-boot tie-break / reconnect: detach cleanly without NodeUnreachable;
            // remote peer will replay its active monitors/links onto the winning session.
            drop(in_links);
            return;
        }
        for link_handle in in_links {
            let _ = link_handle.deliver_exit(StopReason::NodeUnreachable);
        }

        // 6. Deliver StopReason::NodeUnreachable to outbound remote monitors on this boot_id.
        let down_recs: Vec<OutboundMonitorRec> = {
            let mut guard = self
                .outbound_monitors
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut fired = Vec::new();
            if let Some(map) = guard.get_mut(&session.remote_node) {
                let keys: Vec<u64> = map
                    .iter()
                    .filter_map(|(&k, rec)| {
                        (rec.target.boot_id == session.remote_boot_id).then_some(k)
                    })
                    .collect();
                for k in keys {
                    if let Some(rec) = map.remove(&k) {
                        fired.push(rec);
                    }
                }
                if map.is_empty() {
                    guard.remove(&session.remote_node);
                }
            }
            fired
        };
        for rec in down_recs {
            let _ = self.system.deliver_remote_down(
                &rec.watcher,
                rec.mref,
                rec.target,
                StopReason::NodeUnreachable,
            );
        }

        // 7. Deliver StopReason::NodeUnreachable to outbound remote links on this boot_id.
        let exit_pairs: Vec<(Pid, Pid)> = {
            let mut guard = self
                .outbound_links
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut fired = Vec::new();
            if let Some(set) = guard.get_mut(&session.remote_node) {
                set.retain(|(local_actor, target)| {
                    if target.boot_id == session.remote_boot_id {
                        fired.push((local_actor.clone(), target.clone()));
                        false
                    } else {
                        true
                    }
                });
                if set.is_empty() {
                    guard.remove(&session.remote_node);
                }
            }
            fired
        };
        for (local_actor, target) in exit_pairs {
            let _ = self.system.deliver_remote_link_exit(
                &local_actor,
                target,
                StopReason::NodeUnreachable,
            );
        }
    }

    async fn resolve_target_node_and_wire_addr(
        &self,
        target: &Addr,
    ) -> Result<(NodeName, Addr), ClusterError> {
        match target {
            Addr::Pid(pid) => Ok((pid.node.clone(), target.clone())),
            Addr::Ref(r) => {
                if let Some(node) = r.node() {
                    Ok((node.clone(), target.clone()))
                } else {
                    // Unqualified Ref: resolve via ClusterDirectory global singleton route table!
                    let record = self
                        .directory
                        .resolve_route(r.path())
                        .await?
                        .ok_or_else(|| ClusterError::RouteNotFound(r.path().to_owned()))?;
                    let active_pid = record.active_pid()?;
                    Ok((active_pid.node.clone(), Addr::Pid(active_pid)))
                }
            }
        }
    }
}

#[inline]
fn is_remote_session_pid(pid: &Pid, session: &PeerSession) -> bool {
    pid.node == session.remote_node && pid.boot_id == session.remote_boot_id
}

#[inline]
fn is_local_system_pid(pid: &Pid, system: &ActorSystem) -> bool {
    pid.node == *system.node_name() && pid.boot_id == system.boot_id()
}

async fn run_control_writer(
    session: Arc<PeerSession>,
    mut send: quinn::SendStream,
    mut rx: mpsc::UnboundedReceiver<ControlFrame>,
    hb_interval: Duration,
    idle_timeout: Duration,
    max_frame: usize,
) {
    let mut hb_tick = tokio::time::interval(hb_interval);
    hb_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let _ = hb_tick.tick().await;
    let mut seq = 1u64;

    loop {
        tokio::select! {
            biased;
            _ = session.conn.closed() => return,
            maybe_frame = rx.recv() => {
                let Some(frame) = maybe_frame else {
                    let _ = send.finish();
                    return;
                };
                if write_quic_frame(&mut send, &frame, max_frame).await.is_err() {
                    return;
                }
            }
            _ = hb_tick.tick() => {
                if session.elapsed_since_control_activity() > idle_timeout {
                    return;
                }
                let min_inflight_req_id = {
                    let guard = session
                        .pending_calls
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard.req_set.min_inflight_req_id()
                };
                let hb = ControlFrame::Heartbeat {
                    seq,
                    min_inflight_req_id,
                };
                seq = seq.wrapping_add(1);
                if write_quic_frame(&mut send, &hb, max_frame).await.is_err() {
                    return;
                }
            }
        }
    }
}

#[allow(clippy::too_many_lines)]
async fn run_control_reader(
    inner: Arc<ClusterInner>,
    session: Arc<PeerSession>,
    mut recv: quinn::RecvStream,
    max_frame: usize,
) {
    loop {
        let Ok(Some(bytes)) = read_quic_frame_bytes(&mut recv, max_frame).await else {
            return;
        };
        let Ok(frame) = decode_postcard_exact::<ControlFrame>(&bytes) else {
            return;
        };
        if frame.validate().is_err() {
            return;
        }
        session.record_control_activity();

        match frame {
            ControlFrame::Hello { .. } => {
                // Unexpected duplicate Hello -> protocol error.
                return;
            }
            ControlFrame::Heartbeat {
                seq,
                min_inflight_req_id,
            } => {
                if min_inflight_req_id > 0 {
                    let to_cancel = {
                        let mut guard = session
                            .cancel_state
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        guard.advance_watermark(min_inflight_req_id)
                    };
                    for h in to_cancel {
                        h.cancel();
                    }
                }
                session.send_control(ControlFrame::HeartbeatAck { seq });
            }
            ControlFrame::HeartbeatAck { .. } => {}
            ControlFrame::MonitorReq {
                monitor_id,
                watcher,
                target,
            } => {
                let (Ok(watcher_pid), Ok(target_pid)) =
                    (Pid::try_from(watcher), Pid::try_from(target))
                else {
                    return;
                };
                // Enforce origin identity: watcher MUST belong to this authenticated peer!
                if !is_remote_session_pid(&watcher_pid, &session) {
                    return;
                }
                // Idempotent duplicate MonitorReq check (safe on tie-break replay!).
                {
                    let guard = session
                        .inbound_monitors
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if guard.closed || guard.entries.contains_key(&(watcher_pid.clone(), monitor_id))
                    {
                        continue;
                    }
                }

                let ctrl_tx = session.control_tx.clone();
                let in_monitors = Arc::clone(&session.inbound_monitors);
                let fired = Arc::new(AtomicBool::new(false));
                let fired_cb = Arc::clone(&fired);
                let watcher_for_cb = watcher_pid.clone();
                let target_for_cb = target_pid.clone();
                let on_down = Box::new(move |reason: StopReason| {
                    fired_cb.store(true, Ordering::Release);
                    let removed = {
                        let mut guard = in_monitors
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        guard.entries.remove(&(watcher_for_cb.clone(), monitor_id))
                    };
                    drop(removed);
                    let _ = ctrl_tx.send(ControlFrame::DownFrame {
                        monitor_id,
                        watcher: WirePid::from(&watcher_for_cb),
                        target: WirePid::from(&target_for_cb),
                        reason: WireStopReason::from(&reason),
                    });
                });

                match inner.system.attach_remote_monitor(&target_pid, on_down) {
                    Ok(handle) => {
                        let rejected_handle = {
                            let mut guard = session
                                .inbound_monitors
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            if guard.closed
                                || fired.load(Ordering::Acquire)
                                || guard
                                    .entries
                                    .contains_key(&(watcher_pid.clone(), monitor_id))
                            {
                                Some(handle)
                            } else {
                                guard.entries.insert((watcher_pid, monitor_id), handle);
                                None
                            }
                        };
                        drop(rejected_handle);
                    }
                    Err(reason) => {
                        session.send_control(ControlFrame::DownFrame {
                            monitor_id,
                            watcher: WirePid::from(&watcher_pid),
                            target: WirePid::from(&target_pid),
                            reason: WireStopReason::from(&reason),
                        });
                    }
                }
            }
            ControlFrame::DemonitorReq {
                monitor_id,
                watcher,
                ..
            } => {
                let Ok(watcher_pid) = Pid::try_from(watcher) else {
                    return;
                };
                if !is_remote_session_pid(&watcher_pid, &session) {
                    return;
                }
                let removed = {
                    let mut guard = session
                        .inbound_monitors
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard.entries.remove(&(watcher_pid, monitor_id))
                };
                drop(removed);
            }
            ControlFrame::DownFrame {
                monitor_id,
                watcher,
                target,
                reason,
            } => {
                let (Ok(watcher_pid), Ok(target_pid), Ok(stop_reason)) = (
                    Pid::try_from(watcher),
                    Pid::try_from(target),
                    StopReason::try_from(reason),
                ) else {
                    return;
                };
                // Enforce origin identity: target MUST belong to this peer & watcher to us!
                if !is_remote_session_pid(&target_pid, &session)
                    || !is_local_system_pid(&watcher_pid, &inner.system)
                {
                    return;
                }
                // Deliver ONLY if we actually registered this exact `(monitor_id, watcher, target)`!
                let matched = {
                    let mut guard = inner
                        .outbound_monitors
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let mut found = false;
                    if let Some(map) = guard.get_mut(&target_pid.node) {
                        if map.get(&monitor_id).is_some_and(|r| {
                            r.watcher == watcher_pid && r.target == target_pid
                        }) {
                            map.remove(&monitor_id);
                            found = true;
                        }
                        if map.is_empty() {
                            guard.remove(&target_pid.node);
                        }
                    }
                    found
                };
                if matched {
                    let _ = inner.system.deliver_remote_down(
                        &watcher_pid,
                        MonitorRef(monitor_id),
                        target_pid,
                        stop_reason,
                    );
                }
            }
            ControlFrame::LinkReq { peer, target } => {
                let (Ok(peer_pid), Ok(target_pid)) = (Pid::try_from(peer), Pid::try_from(target))
                else {
                    return;
                };
                if !is_remote_session_pid(&peer_pid, &session) {
                    return;
                }
                // Idempotent duplicate LinkReq check.
                {
                    let guard = session
                        .inbound_links
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if guard.closed
                        || guard
                            .entries
                            .contains_key(&(peer_pid.clone(), target_pid.clone()))
                    {
                        continue;
                    }
                }

                let ctrl_tx = session.control_tx.clone();
                let in_links = Arc::clone(&session.inbound_links);
                let fired = Arc::new(AtomicBool::new(false));
                let fired_cb = Arc::clone(&fired);
                let peer_for_cb = peer_pid.clone();
                let target_for_cb = target_pid.clone();
                let on_exit = Box::new(move |reason: StopReason| {
                    fired_cb.store(true, Ordering::Release);
                    let removed = {
                        let mut guard = in_links
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        guard
                            .entries
                            .remove(&(peer_for_cb.clone(), target_for_cb.clone()))
                    };
                    drop(removed);
                    let _ = ctrl_tx.send(ControlFrame::ExitFrame {
                        from: WirePid::from(&target_for_cb),
                        target: WirePid::from(&peer_for_cb),
                        reason: WireStopReason::from(&reason),
                    });
                });

                match inner
                    .system
                    .attach_remote_link(&target_pid, peer_pid.clone(), on_exit)
                {
                    Ok(handle) => {
                        enum PostAttach {
                            Stored,
                            DeliverUnreachable(RemoteLinkHandle),
                            Discard(RemoteLinkHandle),
                        }
                        let action = {
                            let mut guard = session
                                .inbound_links
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            if fired.load(Ordering::Acquire) {
                                PostAttach::Discard(handle)
                            } else if guard.closed {
                                PostAttach::DeliverUnreachable(handle)
                            } else if guard
                                .entries
                                .contains_key(&(peer_pid.clone(), target_pid.clone()))
                            {
                                PostAttach::Discard(handle)
                            } else {
                                guard.entries.insert((peer_pid, target_pid), handle);
                                PostAttach::Stored
                            }
                        };
                        match action {
                            PostAttach::Stored => {}
                            PostAttach::DeliverUnreachable(h) => {
                                let _ = h.deliver_exit(StopReason::NodeUnreachable);
                            }
                            PostAttach::Discard(h) => drop(h),
                        }
                    }
                    Err(RemoteLinkError::AlreadyLinked) => {}
                    Err(err) => {
                        let reason = match err {
                            RemoteLinkError::NotFound => StopReason::Fault(String::from("noproc")),
                            RemoteLinkError::Terminated(r) => r,
                            RemoteLinkError::Capacity(_) => {
                                StopReason::Fault(String::from("link_capacity"))
                            }
                            RemoteLinkError::AlreadyLinked => unreachable!(),
                        };
                        session.send_control(ControlFrame::ExitFrame {
                            from: WirePid::from(&target_pid),
                            target: WirePid::from(&peer_pid),
                            reason: WireStopReason::from(&reason),
                        });
                    }
                }
            }
            ControlFrame::UnlinkReq { peer, target } => {
                let (Ok(peer_pid), Ok(target_pid)) = (Pid::try_from(peer), Pid::try_from(target))
                else {
                    return;
                };
                if !is_remote_session_pid(&peer_pid, &session)
                    || !is_local_system_pid(&target_pid, &inner.system)
                {
                    return;
                }
                let in_handle = {
                    let mut guard = session
                        .inbound_links
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard
                        .entries
                        .remove(&(peer_pid.clone(), target_pid.clone()))
                };
                if let Some(h) = in_handle {
                    h.unlink();
                }
                remove_outbound_link(&inner, &peer_pid.node, &target_pid, &peer_pid);
                let _ = inner
                    .system
                    .remove_remote_link_on_local(&target_pid, &peer_pid);
            }
            ControlFrame::ExitFrame {
                from,
                target,
                reason,
            } => {
                let (Ok(from_pid), Ok(target_pid), Ok(stop_reason)) = (
                    Pid::try_from(from),
                    Pid::try_from(target),
                    StopReason::try_from(reason),
                ) else {
                    return;
                };
                if !is_remote_session_pid(&from_pid, &session)
                    || !is_local_system_pid(&target_pid, &inner.system)
                {
                    return;
                }
                remove_outbound_link(&inner, &from_pid.node, &target_pid, &from_pid);
                let in_handle = {
                    let mut guard = session
                        .inbound_links
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard
                        .entries
                        .remove(&(from_pid.clone(), target_pid.clone()))
                };
                if let Some(h) = in_handle {
                    let _ = h.deliver_exit(stop_reason);
                } else {
                    let _ = inner
                        .system
                        .deliver_remote_link_exit(&target_pid, from_pid, stop_reason);
                }
            }
            ControlFrame::CancelFrame {
                canceled_req_id,
                min_inflight_req_id,
            } => {
                let handles_to_cancel = {
                    let mut guard = session
                        .cancel_state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard.apply_cancel(canceled_req_id, min_inflight_req_id)
                };
                for handle in handles_to_cancel {
                    handle.cancel();
                }
            }
        }
    }
}

async fn run_inbox_writer(
    session: Arc<PeerSession>,
    shard: u16,
    mut rx: mpsc::Receiver<InboxFrame>,
    max_frame: usize,
) {
    let stream_res = tokio::select! {
        biased;
        _ = session.conn.closed() => return,
        res = session.conn.open_uni() => res,
    };
    let Ok(mut stream) = stream_res else {
        return;
    };
    let mut hdr = [0u8; 3];
    hdr[0] = STREAM_KIND_INBOX;
    hdr[1..3].copy_from_slice(&shard.to_be_bytes());
    if stream.write_all(&hdr).await.is_err() {
        return;
    }

    loop {
        tokio::select! {
            biased;
            _ = session.conn.closed() => return,
            maybe_frame = rx.recv() => {
                let Some(frame) = maybe_frame else {
                    let _ = stream.finish();
                    return;
                };
                if write_quic_frame(&mut stream, &frame, max_frame).await.is_err() {
                    return;
                }
            }
        }
    }
}

/// Conservative serialized byte estimate for batching replies within `max_frame_bytes`.
#[inline]
fn estimate_reply_wire_bytes(item: &CallReplyFrame) -> usize {
    let payload_len = match &item.outcome {
        WireReplyOutcome::Ok(b) | WireReplyOutcome::Rejected(b) => b.len(),
        WireReplyOutcome::DecodeError(s) => s.len(),
        _ => 0,
    };
    // 10B varint req_id + 2B enum tag + 5B length varint + payload
    24usize.saturating_add(payload_len)
}

async fn run_reply_writer(
    session: Arc<PeerSession>,
    mut rx: mpsc::Receiver<CallReplyFrame>,
    max_frame: usize,
) {
    let stream_res = tokio::select! {
        biased;
        _ = session.conn.closed() => return,
        res = session.conn.open_uni() => res,
    };
    let Ok(mut stream) = stream_res else {
        return;
    };
    if stream.write_all(&[STREAM_KIND_REPLY]).await.is_err() {
        return;
    }

    let cap = max_frame.min(HARD_MAX_FRAME_BYTES);
    let mut batch: Vec<CallReplyFrame> = Vec::with_capacity(64);
    let mut deferred: Option<CallReplyFrame> = None;

    loop {
        let first = if let Some(item) = deferred.take() {
            item
        } else {
            tokio::select! {
                biased;
                _ = session.conn.closed() => return,
                maybe_item = rx.recv() => if let Some(item) = maybe_item {
                    item
                } else {
                    let _ = stream.finish();
                    return;
                }
            }
        };

        batch.clear();
        // Sanitize any single reply that alone exceeds `max_frame_bytes` so it never
        // kills the whole peer session!
        let first = sanitize_reply_for_cap(first, cap);
        let mut est_bytes = 8usize + estimate_reply_wire_bytes(&first);
        batch.push(first);

        while batch.len() < MAX_REPLY_BATCH_LEN.min(128) {
            match rx.try_recv() {
                Ok(raw_item) => {
                    let item = sanitize_reply_for_cap(raw_item, cap);
                    let item_est = estimate_reply_wire_bytes(&item);
                    if est_bytes.saturating_add(item_est) > cap {
                        deferred = Some(item);
                        break;
                    }
                    est_bytes = est_bytes.saturating_add(item_est);
                    batch.push(item);
                }
                Err(_) => break,
            }
        }

        let frame = ReplyBatchFrame {
            replies: std::mem::take(&mut batch),
        };
        if write_quic_frame(&mut stream, &frame, cap).await.is_err() {
            return;
        }
    }
}

fn sanitize_reply_for_cap(mut item: CallReplyFrame, max_frame_bytes: usize) -> CallReplyFrame {
    // Verify single-item ReplyBatchFrame fits within `max_frame_bytes`.
    if estimate_reply_wire_bytes(&item) + 16 > max_frame_bytes
        && encode_frame(
            &ReplyBatchFrame {
                replies: vec![item.clone()],
            },
            max_frame_bytes,
        )
        .is_err()
    {
        item.outcome = WireReplyOutcome::DecodeError(String::from(
            "serialized reply exceeds peer max_frame_bytes",
        ));
    }
    item
}

async fn run_uni_accept_loop(
    inner: Arc<ClusterInner>,
    session: Arc<PeerSession>,
    max_frame: usize,
) {
    let rt = inner.system.runtime_handle();
    let hdr_timeout = inner.config.connect_timeout;
    loop {
        let Ok(mut recv) = session.conn.accept_uni().await else {
            return;
        };
        // Spawn immediately so a slow/malicious peer cannot Slowloris-block `accept_uni`!
        let inner_c = Arc::clone(&inner);
        let sess_c = Arc::clone(&session);
        rt.spawn(async move {
            let mut kind = [0u8; 1];
            let read_kind = tokio::time::timeout(hdr_timeout, recv.read_exact(&mut kind)).await;
            if !matches!(read_kind, Ok(Ok(()))) {
                sess_c
                    .conn
                    .close(quinn::VarInt::from_u32(5), b"uni stream header timeout");
                inner_c.cleanup_session(&sess_c);
                return;
            }
            match kind[0] {
                STREAM_KIND_INBOX => {
                    let mut shard_buf = [0u8; 2];
                    let read_shard =
                        tokio::time::timeout(hdr_timeout, recv.read_exact(&mut shard_buf)).await;
                    if !matches!(read_shard, Ok(Ok(()))) {
                        sess_c
                            .conn
                            .close(quinn::VarInt::from_u32(5), b"inbox shard header timeout");
                        inner_c.cleanup_session(&sess_c);
                        return;
                    }
                    let shard_id = u16::from_be_bytes(shard_buf);
                    let shard_ok = {
                        let mut guard = sess_c
                            .accepted_inbox_shards
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        shard_id < sess_c.negotiated_shards && guard.insert(shard_id)
                    };
                    if !shard_ok {
                        sess_c
                            .conn
                            .close(quinn::VarInt::from_u32(5), b"duplicate or invalid inbox shard");
                        inner_c.cleanup_session(&sess_c);
                        return;
                    }
                    run_inbox_reader(Arc::clone(&inner_c), Arc::clone(&sess_c), recv, max_frame)
                        .await;
                    inner_c.cleanup_session(&sess_c);
                }
                STREAM_KIND_REPLY => {
                    if sess_c.reply_stream_accepted.swap(true, Ordering::AcqRel) {
                        sess_c
                            .conn
                            .close(quinn::VarInt::from_u32(5), b"duplicate reply stream");
                        inner_c.cleanup_session(&sess_c);
                        return;
                    }
                    run_reply_reader(Arc::clone(&sess_c), recv, max_frame).await;
                    inner_c.cleanup_session(&sess_c);
                }
                _ => {
                    sess_c
                        .conn
                        .close(quinn::VarInt::from_u32(5), b"unknown uni stream kind");
                    inner_c.cleanup_session(&sess_c);
                }
            }
        });
    }
}

/// Strictly non-blocking sharded Inbox reader: admits every frame via
/// `send_from` / `begin_call_from` and immediately writes `MailboxFull` on the
/// independent Reply stream if a single actor is overloaded, never blocking
/// healthy sibling actors sharing this stream!
#[allow(clippy::too_many_lines)]
async fn run_inbox_reader(
    inner: Arc<ClusterInner>,
    session: Arc<PeerSession>,
    mut recv: quinn::RecvStream,
    max_frame: usize,
) {
    loop {
        let Ok(Some(bytes)) = read_quic_frame_bytes(&mut recv, max_frame).await else {
            return;
        };
        let Ok(frame) = decode_postcard_exact::<InboxFrame>(&bytes) else {
            session
                .conn
                .close(quinn::VarInt::from_u32(6), b"malformed inbox frame");
            return;
        };
        if frame.validate().is_err() {
            session
                .conn
                .close(quinn::VarInt::from_u32(6), b"invalid inbox frame");
            return;
        }

        match frame {
            InboxFrame::Send {
                target,
                sender,
                wire_name,
                version,
                payload,
            } => {
                let Ok(target_addr) = Addr::try_from(target) else {
                    return;
                };
                let sender_addr = match sender {
                    Some(s) => match Addr::try_from(s) {
                        Ok(a) => Some(a),
                        Err(_) => return,
                    },
                    None => None,
                };
                if let Some(handler) = inner.registry.get(&wire_name, version) {
                    let _ = handler.dispatch_send(
                        &inner.system,
                        &target_addr,
                        sender_addr,
                        &payload,
                    );
                }
            }
            InboxFrame::Call {
                req_id,
                target,
                sender,
                wire_name,
                version,
                timeout_ms,
                payload,
            } => {
                // Check cancel-before-arrival tombstones, watermark, & duplicate req_id FIRST!
                let should_admit = {
                    let mut guard = session
                        .cancel_state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard.should_admit(req_id)
                };
                if !should_admit {
                    continue;
                }

                let Ok(target_addr) = Addr::try_from(target) else {
                    return;
                };
                let sender_addr = match sender {
                    Some(s) => match Addr::try_from(s) {
                        Ok(a) => Some(a),
                        Err(_) => return,
                    },
                    None => None,
                };

                let Some(handler) = inner.registry.get(&wire_name, version) else {
                    session.enqueue_reply_or_close(
                        &inner,
                        CallReplyFrame {
                            req_id,
                            outcome: WireReplyOutcome::UnknownMessage,
                        },
                    );
                    continue;
                };

                // Checked Instant arithmetic (prevents remote panic DoS on `timeout_ms = u64::MAX`!).
                let deadline = if timeout_ms > 0 {
                    Instant::now().checked_add(Duration::from_millis(timeout_ms))
                } else {
                    None
                };
                let completed = Arc::new(AtomicBool::new(false));
                let completed_cb = Arc::clone(&completed);
                let cancel_state_cb = Arc::clone(&session.cancel_state);
                let inner_cb = Arc::clone(&inner);
                let sess_cb = Arc::clone(&session);

                let on_complete = Box::new(move |outcome: WireReplyOutcome| {
                    completed_cb.store(true, Ordering::Release);
                    let removed = {
                        let mut guard = cancel_state_cb
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        guard.finish_admitted(req_id)
                    };
                    drop(removed);
                    sess_cb.enqueue_reply_or_close(&inner_cb, CallReplyFrame { req_id, outcome });
                });

                match handler.dispatch_call(
                    &inner.system,
                    &target_addr,
                    sender_addr,
                    &payload,
                    deadline,
                    on_complete,
                ) {
                    InboundCallAdmit::Admitted(handle) => {
                        let late_cancel = {
                            let mut guard = session
                                .cancel_state
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            guard.register_admitted(req_id, handle, &completed)
                        };
                        if let Some(h) = late_cancel {
                            h.cancel();
                        }
                    }
                    InboundCallAdmit::Immediate(outcome) => {
                        session.enqueue_reply_or_close(
                            &inner,
                            CallReplyFrame { req_id, outcome },
                        );
                    }
                }
            }
        }
    }
}

async fn run_reply_reader(
    session: Arc<PeerSession>,
    mut recv: quinn::RecvStream,
    max_frame: usize,
) {
    loop {
        let Ok(Some(bytes)) = read_quic_frame_bytes(&mut recv, max_frame).await else {
            return;
        };
        let Ok(batch) = decode_postcard_exact::<ReplyBatchFrame>(&bytes) else {
            session
                .conn
                .close(quinn::VarInt::from_u32(7), b"malformed reply batch");
            return;
        };
        if batch.validate().is_err() {
            session
                .conn
                .close(quinn::VarInt::from_u32(7), b"invalid reply batch");
            return;
        }

        // Pop all matched oneshot senders under one short lock, then deliver outside lock!
        let mut to_deliver = Vec::with_capacity(batch.replies.len());
        {
            let mut guard = session
                .pending_calls
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for item in batch.replies {
                guard.req_set.complete(item.req_id);
                if let Some(tx) = guard.waiters.remove(&item.req_id) {
                    to_deliver.push((tx, item.outcome));
                }
            }
        }
        for (tx, outcome) in to_deliver {
            let _ = tx.send(outcome);
        }
    }
}

struct CancelOnDropGuard {
    req_id: u64,
    pending_calls: Arc<Mutex<PendingOutboundCalls>>,
    control_tx: mpsc::UnboundedSender<ControlFrame>,
    armed: bool,
}

impl CancelOnDropGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }

    fn abort_unsent(&mut self) {
        self.armed = false;
        let waiter = {
            let mut guard = self
                .pending_calls
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.req_set.complete(self.req_id);
            guard.waiters.remove(&self.req_id)
        };
        drop(waiter);
    }
}

impl Drop for CancelOnDropGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let cancel_wm = {
            let mut guard = self
                .pending_calls
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let _ = guard.waiters.remove(&self.req_id);
            guard.req_set.cancel(self.req_id)
        };
        if let Some(min_inflight_req_id) = cancel_wm {
            let _ = self.control_tx.send(ControlFrame::CancelFrame {
                canceled_req_id: self.req_id,
                min_inflight_req_id,
            });
        }
    }
}

struct ClusterRemoteObserver {
    inner: Weak<ClusterInner>,
}

impl RemoteObserver for ClusterRemoteObserver {
    fn monitor(&self, watcher: Pid, mref: MonitorRef, target: Pid) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        {
            let mut guard = inner
                .outbound_monitors
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.entry(target.node.clone()).or_default().insert(
                mref.0,
                OutboundMonitorRec {
                    mref,
                    watcher: watcher.clone(),
                    target: target.clone(),
                },
            );
        }

        // Fast-path synchronous enqueue when already connected (preserves exact FIFO
        // order against an immediate subsequent `demonitor`!).
        if let Some(session) = inner.get_peer(&target.node) {
            if session.remote_boot_id == target.boot_id {
                session.send_control(ControlFrame::MonitorReq {
                    monitor_id: mref.0,
                    watcher: WirePid::from(&watcher),
                    target: WirePid::from(&target),
                });
            } else {
                remove_outbound_monitor(&inner, &target.node, mref.0);
                let _ = inner.system.deliver_remote_down(
                    &watcher,
                    mref,
                    target,
                    StopReason::NodeUnreachable,
                );
            }
            return;
        }

        let rt = inner.system.runtime_handle();
        rt.spawn(async move {
            match inner.get_or_connect(&target.node).await {
                Ok(session) if session.remote_boot_id == target.boot_id => {
                    // Re-verify still registered (not demonitored while dialing!).
                    let still_active = {
                        let guard = inner
                            .outbound_monitors
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        guard
                            .get(&target.node)
                            .is_some_and(|m| m.contains_key(&mref.0))
                    };
                    if still_active {
                        session.send_control(ControlFrame::MonitorReq {
                            monitor_id: mref.0,
                            watcher: WirePid::from(&watcher),
                            target: WirePid::from(&target),
                        });
                    }
                }
                Ok(_) | Err(_) => {
                    if remove_outbound_monitor(&inner, &target.node, mref.0) {
                        let _ = inner.system.deliver_remote_down(
                            &watcher,
                            mref,
                            target,
                            StopReason::NodeUnreachable,
                        );
                    }
                }
            }
        });
    }

    fn demonitor(&self, watcher: Pid, mref: MonitorRef, target: Pid) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        let _ = remove_outbound_monitor(&inner, &target.node, mref.0);
        if let Some(session) = inner.get_peer(&target.node) {
            session.send_control(ControlFrame::DemonitorReq {
                monitor_id: mref.0,
                watcher: WirePid::from(&watcher),
                target: WirePid::from(&target),
            });
        }
    }

    fn link(&self, local_actor: Pid, target: Pid) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        {
            let mut guard = inner
                .outbound_links
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard
                .entry(target.node.clone())
                .or_default()
                .insert((local_actor.clone(), target.clone()));
        }

        // Fast-path synchronous enqueue when already connected (preserves exact FIFO
        // order against an immediate subsequent `unlink` or local crash `ExitFrame`!).
        if let Some(session) = inner.get_peer(&target.node) {
            if session.remote_boot_id == target.boot_id {
                session.send_control(ControlFrame::LinkReq {
                    peer: WirePid::from(&local_actor),
                    target: WirePid::from(&target),
                });
            } else {
                let _ = remove_outbound_link(&inner, &target.node, &local_actor, &target);
                let _ = inner.system.deliver_remote_link_exit(
                    &local_actor,
                    target,
                    StopReason::NodeUnreachable,
                );
            }
            return;
        }

        let rt = inner.system.runtime_handle();
        rt.spawn(async move {
            match inner.get_or_connect(&target.node).await {
                Ok(session) if session.remote_boot_id == target.boot_id => {
                    // Re-verify still registered (not unlinked or crashed while dialing!).
                    let still_active = {
                        let guard = inner
                            .outbound_links
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        guard.get(&target.node).is_some_and(|s| {
                            s.contains(&(local_actor.clone(), target.clone()))
                        })
                    };
                    if still_active {
                        session.send_control(ControlFrame::LinkReq {
                            peer: WirePid::from(&local_actor),
                            target: WirePid::from(&target),
                        });
                    }
                }
                Ok(_) | Err(_) => {
                    if remove_outbound_link(&inner, &target.node, &local_actor, &target) {
                        let _ = inner.system.deliver_remote_link_exit(
                            &local_actor,
                            target,
                            StopReason::NodeUnreachable,
                        );
                    }
                }
            }
        });
    }

    fn unlink(&self, local_actor: Pid, target: Pid) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        let _ = remove_outbound_link(&inner, &target.node, &local_actor, &target);
        if let Some(session) = inner.get_peer(&target.node) {
            let in_handle = {
                let mut guard = session
                    .inbound_links
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                guard
                    .entries
                    .remove(&(target.clone(), local_actor.clone()))
            };
            if let Some(h) = in_handle {
                h.unlink();
            }
            session.send_control(ControlFrame::UnlinkReq {
                peer: WirePid::from(&local_actor),
                target: WirePid::from(&target),
            });
        }
    }

    fn on_local_linked_exit(&self, local_actor: Pid, remote_peer: Pid, reason: StopReason) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        let _ = remove_outbound_link(&inner, &remote_peer.node, &local_actor, &remote_peer);
        if let Some(session) = inner.get_peer(&remote_peer.node) {
            session.send_control(ControlFrame::ExitFrame {
                from: WirePid::from(&local_actor),
                target: WirePid::from(&remote_peer),
                reason: WireStopReason::from(&reason),
            });
        }
    }
}

fn remove_outbound_monitor(inner: &ClusterInner, node: &NodeName, monitor_id: u64) -> bool {
    let mut guard = inner
        .outbound_monitors
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut removed = false;
    if let Some(map) = guard.get_mut(node) {
        removed = map.remove(&monitor_id).is_some();
        if map.is_empty() {
            guard.remove(node);
        }
    }
    removed
}

fn remove_outbound_link(inner: &ClusterInner, node: &NodeName, local: &Pid, remote: &Pid) -> bool {
    let mut guard = inner
        .outbound_links
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut removed = false;
    if let Some(set) = guard.get_mut(node) {
        removed = set.remove(&(local.clone(), remote.clone()));
        if set.is_empty() {
            guard.remove(node);
        }
    }
    removed
}

/// Ensures dropping the final [`ClusterNode`] handle closes the QUIC endpoint,
/// stops the accept loop, and clears `RemoteObserver` even if `.shutdown().await`
/// was not explicitly called.
struct ClusterDropGuard {
    inner: Weak<ClusterInner>,
}

impl Drop for ClusterDropGuard {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.upgrade()
            && !inner.shutting_down.load(Ordering::Acquire)
        {
            inner.shutdown_sync_resources();
        }
    }
}

/// Active pure-Rust QUIC + mTLS 1.3 cluster node bound to an [`ActorSystem`].
#[derive(Clone)]
pub struct ClusterNode {
    inner: Arc<ClusterInner>,
    _drop_guard: Arc<ClusterDropGuard>,
}

impl std::fmt::Debug for ClusterNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterNode")
            .field("node_name", self.inner.system.node_name())
            .field("local_addr", &self.inner.local_addr)
            .finish_non_exhaustive()
    }
}

impl ClusterNode {
    /// Starts a QUIC + mTLS 1.3 cluster node, attaches remote observation hooks
    /// to `system`, registers this node in `directory`, and begins accepting
    /// inbound peer connections.
    ///
    /// # Errors
    ///
    /// Returns [`ClusterError`] if mTLS config, UDP bind, or directory registration fails.
    pub async fn start(
        system: ActorSystem,
        registry: CodecRegistry,
        directory: Arc<dyn ClusterDirectory>,
        mut config: ClusterConfig,
    ) -> Result<Self, ClusterError> {
        config.inbox_shards = config.inbox_shards.clamp(1, MAX_INBOX_SHARDS);
        config.heartbeat_interval = config.heartbeat_interval.max(MIN_HEARTBEAT_INTERVAL);
        config.idle_timeout = config.idle_timeout.max(MIN_IDLE_TIMEOUT);
        config.connect_timeout = config.connect_timeout.max(MIN_IDLE_TIMEOUT);
        config.max_frame_bytes = config.max_frame_bytes.clamp(256, HARD_MAX_FRAME_BYTES);

        // Always grant >= MAX_INBOX_SHARDS + 8 uni-stream credits so asymmetric
        // `inbox_shards` across peers can never starve `open_uni()`.
        let max_uni = u32::from(MAX_INBOX_SHARDS) + 8;
        let transport = build_transport_config(
            config.idle_timeout,
            Some(config.heartbeat_interval),
            config.stream_receive_window,
            config.connection_receive_window,
            max_uni,
        )?;
        let server_cfg = config.tls.build_server_config(Arc::clone(&transport))?;
        let client_cfg = config.tls.build_client_config(transport)?;

        let mut endpoint = quinn::Endpoint::server(server_cfg, config.bind_addr)
            .map_err(|e| ClusterError::Bind(e.to_string()))?;
        endpoint.set_default_client_config(client_cfg);

        let local_addr = endpoint
            .local_addr()
            .map_err(|e| ClusterError::Bind(e.to_string()))?;
        let advertise_addr = config.advertise_addr.unwrap_or(local_addr);

        let inner = Arc::new(ClusterInner {
            system: system.clone(),
            registry: Arc::new(registry),
            directory: Arc::clone(&directory),
            config,
            endpoint: endpoint.clone(),
            local_addr,
            advertise_addr,
            next_session_id: AtomicU64::new(1),
            shutting_down: AtomicBool::new(false),
            peers: Mutex::new(HashMap::new()),
            peer_connected_notify: Notify::new(),
            dial_locks: Mutex::new(HashMap::new()),
            outbound_monitors: Mutex::new(HashMap::new()),
            outbound_links: Mutex::new(HashMap::new()),
        });

        let observer = Arc::new(ClusterRemoteObserver {
            inner: Arc::downgrade(&inner),
        });
        system.set_remote_observer(observer);

        if let Err(err) = directory.register_node(system.node_name(), advertise_addr).await {
            system.clear_remote_observer();
            endpoint.close(quinn::VarInt::from_u32(0), b"directory registration failed");
            return Err(ClusterError::Directory(err));
        }

        // Spawn QUIC inbound accept loop holding ONLY `Weak<ClusterInner>` + `Endpoint`
        // so dropping the final `ClusterNode` handle terminates the loop cleanly!
        let weak_inner = Arc::downgrade(&inner);
        let accept_endpoint = endpoint;
        system.runtime_handle().spawn(async move {
            while let Some(incoming) = accept_endpoint.accept().await {
                let Some(inner_c) = weak_inner.upgrade() else {
                    incoming.refuse();
                    break;
                };
                if inner_c.shutting_down.load(Ordering::Acquire) {
                    incoming.refuse();
                    break;
                }
                let rt = inner_c.system.runtime_handle();
                rt.spawn(async move {
                    if let Ok(conn) = incoming.await {
                        let _ = inner_c.handshake_and_install(conn, false, None).await;
                    }
                });
            }
        });

        let drop_guard = Arc::new(ClusterDropGuard {
            inner: Arc::downgrade(&inner),
        });
        Ok(Self {
            inner,
            _drop_guard: drop_guard,
        })
    }

    /// Returns the actual bound local UDP socket address.
    #[inline]
    pub fn local_addr(&self) -> SocketAddr {
        self.inner.local_addr
    }

    /// Returns the advertised UDP socket address registered in the directory.
    #[inline]
    pub fn advertise_addr(&self) -> SocketAddr {
        self.inner.advertise_addr
    }

    /// Returns the underlying local [`ActorSystem`].
    #[inline]
    pub fn system(&self) -> &ActorSystem {
        &self.inner.system
    }

    /// Returns the local [`NodeName`].
    #[inline]
    pub fn node_name(&self) -> &NodeName {
        self.inner.system.node_name()
    }

    /// Proactively connects to `peer` (otherwise connections are opened lazily on demand).
    ///
    /// # Errors
    ///
    /// Returns [`ClusterError`] if the peer cannot be resolved or mTLS handshake fails.
    pub async fn connect(&self, peer: &NodeName) -> Result<(), ClusterError> {
        let _ = self.inner.get_or_connect(peer).await?;
        Ok(())
    }

    /// Returns `true` if a live QUIC session to `peer` is currently established.
    pub fn is_connected(&self, peer: &NodeName) -> bool {
        self.inner.get_peer(peer).is_some()
    }

    /// Returns the list of currently connected peer node names.
    pub fn connected_peers(&self) -> Vec<NodeName> {
        let guard = self
            .inner
            .peers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.keys().cloned().collect()
    }

    /// Force-closes the QUIC session with `peer` and runs full disconnect
    /// cleanup (including firing `StopReason::NodeUnreachable` on remote
    /// monitors/links and failing pending calls). Useful for fault injection!
    pub fn disconnect_peer(&self, peer: &NodeName) -> bool {
        if let Some(session) = self.inner.get_peer(peer) {
            session
                .conn
                .close(quinn::VarInt::from_u32(9), b"forced peer disconnect");
            self.inner.cleanup_session(&session);
            true
        } else {
            false
        }
    }

    /// Returns diagnostic cancel tombstone & in-flight metrics for `peer`.
    pub fn peer_cancel_stats(&self, peer: &NodeName) -> Option<PeerCancelStats> {
        let session = self.inner.get_peer(peer)?;
        let (tombstones, watermark, inbound_inflight) = {
            let guard = session
                .cancel_state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (
                guard.tombstone_count(),
                guard.watermark(),
                guard.inflight_count(),
            )
        };
        let outbound_inflight = {
            let guard = session
                .pending_calls
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.req_set.len()
        };
        Some(PeerCancelStats {
            tombstones,
            watermark,
            inbound_inflight,
            outbound_inflight,
        })
    }

    /// Directly sends a `ControlFrame::CancelFrame` to `peer` on Stream 0
    /// (useful for deterministic cancel-before-arrival & watermark GC tests).
    ///
    /// # Errors
    ///
    /// Returns [`ClusterError`] if `peer` is not reachable.
    pub async fn send_cancel_frame(
        &self,
        peer: &NodeName,
        canceled_req_id: u64,
        min_inflight_req_id: u64,
    ) -> Result<(), ClusterError> {
        let session = self.inner.get_or_connect(peer).await?;
        session
            .control_tx
            .send(ControlFrame::CancelFrame {
                canceled_req_id,
                min_inflight_req_id,
            })
            .map_err(|_| ClusterError::PeerUnreachable {
                node: peer.clone(),
                detail: String::from("control channel closed"),
            })
    }

    /// Sends a pre-encoded raw wire message over the sharded Inbox stream
    /// (`hash(target) % K`) preserving per-target causal FIFO ordering.
    ///
    /// Short-circuits locally via `CodecRegistry` when `target` resolves to this
    /// own node (100% location-transparent global singleton routing!).
    ///
    /// # Errors
    ///
    /// Returns [`ClusterError`] on directory, connection, or frame-size failure.
    pub async fn send_raw(
        &self,
        target: &Addr,
        sender: Option<Addr>,
        wire_name: &str,
        version: u16,
        payload: Vec<u8>,
    ) -> Result<(), ClusterError> {
        let (peer_node, wire_target) = self.inner.resolve_target_node_and_wire_addr(target).await?;

        // Location-transparent local short-circuit when target resolves to self!
        if peer_node == *self.inner.system.node_name() {
            if let Some(handler) = self.inner.registry.get(wire_name, version) {
                let _ = handler.dispatch_send(&self.inner.system, &wire_target, sender, &payload);
            }
            return Ok(());
        }

        let frame = InboxFrame::Send {
            target: WireAddr::from(&wire_target),
            sender: sender.as_ref().map(WireAddr::from),
            wire_name: wire_name.to_owned(),
            version,
            payload,
        };
        // Pre-validate frame size BEFORE pushing to `inbox_txs` so an oversized payload
        // returns an error to this caller instead of killing the peer connection!
        let _ = encode_frame(&frame, self.inner.config.max_frame_bytes)?;

        let session = self.inner.get_or_connect(&peer_node).await?;
        let shard = usize::from(inbox_shard_for_target(&wire_target, session.inbox_shards()));
        session.inbox_txs[shard]
            .send(frame)
            .await
            .map_err(|_| ClusterError::PeerUnreachable {
                node: peer_node,
                detail: String::from("inbox shard channel closed"),
            })
    }

    /// Sends a typed [`WireMessage`] one-way over `hash(target) % K`.
    ///
    /// # Errors
    ///
    /// Returns [`ClusterSendError<M>`] (preserving `msg`) on failure.
    pub async fn send<M>(&self, target: &Addr, msg: M) -> Result<(), ClusterSendError<M>>
    where
        M: WireMessage + FixedWidthWire + Serialize,
    {
        self.send_with_sender(target, None, msg).await
    }

    /// Sends a typed [`WireMessage`] one-way carrying an explicit `sender` address.
    ///
    /// # Errors
    ///
    /// Returns [`ClusterSendError<M>`] (preserving `msg`) on failure.
    pub async fn send_with_sender<M>(
        &self,
        target: &Addr,
        sender: Option<Addr>,
        msg: M,
    ) -> Result<(), ClusterSendError<M>>
    where
        M: WireMessage + FixedWidthWire + Serialize,
    {
        let payload = match postcard::to_allocvec(&msg) {
            Ok(p) => p,
            Err(e) => {
                return Err(ClusterSendError::Cluster {
                    error: ClusterError::Codec(WireCodecError::Postcard(e.to_string())),
                    msg,
                });
            }
        };
        if let Err(error) = self
            .send_raw(target, sender, M::WIRE_NAME, M::WIRE_VERSION, payload)
            .await
        {
            return Err(ClusterSendError::Cluster { error, msg });
        }
        Ok(())
    }

    /// Performs a raw wire request-response call over `hash(target) % K`,
    /// receiving its result on the independent batched Reply stream and
    /// automatically sending a watermarked `CancelFrame` on timeout or early drop!
    ///
    /// Short-circuits locally via `CodecRegistry` when `target` resolves to this own node.
    ///
    /// # Errors
    ///
    /// Returns [`ClusterRawCallError`] on admission rejection, failure, timeout,
    /// business rejection, decode error, or peer disconnect.
    pub async fn call_raw(
        &self,
        target: &Addr,
        sender: Option<Addr>,
        wire_name: &str,
        version: u16,
        payload: Vec<u8>,
        timeout: Duration,
    ) -> Result<Vec<u8>, ClusterRawCallError> {
        let (peer_node, wire_target) = self.inner.resolve_target_node_and_wire_addr(target).await?;

        // Location-transparent local short-circuit when target resolves to self!
        if peer_node == *self.inner.system.node_name() {
            return self
                .call_raw_local(&wire_target, sender, wire_name, version, &payload, timeout)
                .await;
        }

        let timeout_ms = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX);
        // Pre-validate serialized frame size before allocating `req_id` or touching peer stream!
        let probe_frame = InboxFrame::Call {
            req_id: 1,
            target: WireAddr::from(&wire_target),
            sender: sender.as_ref().map(WireAddr::from),
            wire_name: wire_name.to_owned(),
            version,
            timeout_ms,
            payload,
        };
        // Reserve 10 bytes headroom for a larger varint `req_id`.
        let max_probe = self.inner.config.max_frame_bytes.saturating_sub(10);
        encode_frame(&probe_frame, max_probe).map_err(ClusterError::from)?;

        let session = self.inner.get_or_connect(&peer_node).await?;
        let shard = usize::from(inbox_shard_for_target(&wire_target, session.inbox_shards()));

        let (reply_tx, reply_rx) = oneshot::channel();
        let req_id = {
            let mut guard = session
                .pending_calls
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.closed {
                return Err(ClusterRawCallError::Cluster(ClusterError::PeerUnreachable {
                    node: peer_node,
                    detail: String::from("peer session closed"),
                }));
            }
            let id = guard.req_set.alloc();
            guard.waiters.insert(id, reply_tx);
            id
        };

        let mut cancel_guard = CancelOnDropGuard {
            req_id,
            pending_calls: Arc::clone(&session.pending_calls),
            control_tx: session.control_tx.clone(),
            armed: true,
        };

        let mut frame = probe_frame;
        if let InboxFrame::Call {
            req_id: ref mut fid,
            ..
        } = frame
        {
            *fid = req_id;
        }

        if session.inbox_txs[shard].send(frame).await.is_err() {
            cancel_guard.abort_unsent();
            return Err(ClusterRawCallError::Cluster(ClusterError::PeerUnreachable {
                node: peer_node,
                detail: String::from("inbox shard channel closed"),
            }));
        }

        match tokio::time::timeout(timeout, reply_rx).await {
            Ok(Ok(outcome)) => {
                cancel_guard.disarm();
                map_wire_reply_outcome(outcome)
            }
            Ok(Err(_)) => {
                cancel_guard.disarm();
                Err(ClusterRawCallError::Cluster(ClusterError::PeerUnreachable {
                    node: peer_node,
                    detail: String::from("peer disconnected while call in flight"),
                }))
            }
            Err(_) => {
                // Dropping `cancel_guard` emits `CancelFrame { canceled_req_id, min_inflight_req_id }`.
                drop(cancel_guard);
                Err(ClusterRawCallError::Timeout)
            }
        }
    }

    async fn call_raw_local(
        &self,
        target: &Addr,
        sender: Option<Addr>,
        wire_name: &str,
        version: u16,
        payload: &[u8],
        timeout: Duration,
    ) -> Result<Vec<u8>, ClusterRawCallError> {
        let Some(handler) = self.inner.registry.get(wire_name, version) else {
            return Err(ClusterRawCallError::UnknownMessage);
        };
        let (tx, rx) = oneshot::channel();
        let deadline = Instant::now().checked_add(timeout);
        let on_complete = Box::new(move |outcome: WireReplyOutcome| {
            let _ = tx.send(outcome);
        });
        match handler.dispatch_call(
            &self.inner.system,
            target,
            sender,
            payload,
            deadline,
            on_complete,
        ) {
            InboundCallAdmit::Immediate(outcome) => map_wire_reply_outcome(outcome),
            InboundCallAdmit::Admitted(handle) => match tokio::time::timeout(timeout, rx).await {
                Ok(Ok(outcome)) => map_wire_reply_outcome(outcome),
                Ok(Err(_)) => Err(ClusterRawCallError::Failed(CallFailure::TargetStopped)),
                Err(_) => {
                    handle.cancel();
                    Err(ClusterRawCallError::Timeout)
                }
            },
        }
    }

    /// Performs a typed infallible remote call (`ReplyReject<A, M> = taozi::Infallible`).
    ///
    /// # Errors
    ///
    /// Returns [`ClusterCallError<M, Infallible>`] on admission rejection,
    /// timeout, failure, codec error, or transport error.
    pub async fn call<A, M>(
        &self,
        target: &Addr,
        msg: M,
        timeout: Duration,
    ) -> Result<ReplyOk<A, M>, ClusterCallError<M, Infallible>>
    where
        A: Message<M>,
        A::Reply: Reply<Reject = Infallible>,
        M: WireMessage + FixedWidthWire + Serialize,
        ReplyOk<A, M>: FixedWidthWire + DeserializeOwned,
    {
        self.call_wire_infallible::<M, ReplyOk<A, M>>(target, None, msg, timeout)
            .await
    }

    /// Performs a typed fallible remote call (`Result<ReplyOk<A, M>, ReplyReject<A, M>>`).
    ///
    /// # Errors
    ///
    /// Returns [`ClusterCallError<M, ReplyReject<A, M>>`] on admission rejection,
    /// business rejection, timeout, failure, codec error, or transport error.
    pub async fn call_fallible<A, M>(
        &self,
        target: &Addr,
        msg: M,
        timeout: Duration,
    ) -> Result<ReplyOk<A, M>, ClusterCallError<M, ReplyReject<A, M>>>
    where
        A: Message<M>,
        M: WireMessage + FixedWidthWire + Serialize,
        ReplyOk<A, M>: FixedWidthWire + DeserializeOwned,
        ReplyReject<A, M>: FixedWidthWire + DeserializeOwned,
    {
        self.call_wire_fallible::<M, ReplyOk<A, M>, ReplyReject<A, M>>(target, None, msg, timeout)
            .await
    }

    /// Performs a typed infallible remote call with explicit `sender`, `Ok` type,
    /// and wire message `M` (works for sync, `AsyncMessage`, and `LocalAsyncMessage` targets!).
    ///
    /// # Errors
    ///
    /// Returns [`ClusterCallError<M, Infallible>`].
    pub async fn call_wire_infallible<M, Ok>(
        &self,
        target: &Addr,
        sender: Option<Addr>,
        msg: M,
        timeout: Duration,
    ) -> Result<Ok, ClusterCallError<M, Infallible>>
    where
        M: WireMessage + FixedWidthWire + Serialize,
        Ok: FixedWidthWire + DeserializeOwned + Send + 'static,
    {
        let payload = postcard::to_allocvec(&msg)
            .map_err(|e| ClusterCallError::Codec(e.to_string()))?;
        match self
            .call_raw(target, sender, M::WIRE_NAME, M::WIRE_VERSION, payload, timeout)
            .await
        {
            Ok(bytes) => decode_postcard_exact::<Ok>(&bytes)
                .map_err(|e| ClusterCallError::Codec(e.to_string())),
            Err(ClusterRawCallError::MailboxFull) => {
                Err(ClusterCallError::Send(SendError::MailboxFull(msg)))
            }
            Err(ClusterRawCallError::Closed) => {
                Err(ClusterCallError::Send(SendError::Closed(msg)))
            }
            Err(ClusterRawCallError::NotFound) => {
                Err(ClusterCallError::Send(SendError::NotFound(msg)))
            }
            Err(ClusterRawCallError::SystemShutdown) => {
                Err(ClusterCallError::Send(SendError::SystemShutdown(msg)))
            }
            Err(ClusterRawCallError::Rejected(_)) => Err(ClusterCallError::Codec(String::from(
                "received business rejection for infallible message",
            ))),
            Err(ClusterRawCallError::Failed(f)) => Err(ClusterCallError::Failed(f)),
            Err(ClusterRawCallError::Timeout) => Err(ClusterCallError::Timeout),
            Err(ClusterRawCallError::UnknownMessage) => Err(ClusterCallError::UnknownMessage),
            Err(ClusterRawCallError::Decode(e)) => Err(ClusterCallError::Codec(e)),
            Err(ClusterRawCallError::Cluster(e)) => Err(ClusterCallError::Cluster(e)),
        }
    }

    /// Performs a typed fallible remote call with explicit `sender`, `Ok`, and `Reject`
    /// (works for sync, `AsyncMessage`, and `LocalAsyncMessage` targets!).
    ///
    /// # Errors
    ///
    /// Returns [`ClusterCallError<M, Reject>`].
    pub async fn call_wire_fallible<M, Ok, Reject>(
        &self,
        target: &Addr,
        sender: Option<Addr>,
        msg: M,
        timeout: Duration,
    ) -> Result<Ok, ClusterCallError<M, Reject>>
    where
        M: WireMessage + FixedWidthWire + Serialize,
        Ok: FixedWidthWire + DeserializeOwned + Send + 'static,
        Reject: FixedWidthWire + DeserializeOwned + Send + 'static,
    {
        let payload = postcard::to_allocvec(&msg)
            .map_err(|e| ClusterCallError::Codec(e.to_string()))?;
        match self
            .call_raw(target, sender, M::WIRE_NAME, M::WIRE_VERSION, payload, timeout)
            .await
        {
            Ok(bytes) => decode_postcard_exact::<Ok>(&bytes)
                .map_err(|e| ClusterCallError::Codec(e.to_string())),
            Err(ClusterRawCallError::Rejected(bytes)) => {
                let rej = decode_postcard_exact::<Reject>(&bytes)
                    .map_err(|e| ClusterCallError::Codec(e.to_string()))?;
                Err(ClusterCallError::Rejected(rej))
            }
            Err(ClusterRawCallError::MailboxFull) => {
                Err(ClusterCallError::Send(SendError::MailboxFull(msg)))
            }
            Err(ClusterRawCallError::Closed) => {
                Err(ClusterCallError::Send(SendError::Closed(msg)))
            }
            Err(ClusterRawCallError::NotFound) => {
                Err(ClusterCallError::Send(SendError::NotFound(msg)))
            }
            Err(ClusterRawCallError::SystemShutdown) => {
                Err(ClusterCallError::Send(SendError::SystemShutdown(msg)))
            }
            Err(ClusterRawCallError::Failed(f)) => Err(ClusterCallError::Failed(f)),
            Err(ClusterRawCallError::Timeout) => Err(ClusterCallError::Timeout),
            Err(ClusterRawCallError::UnknownMessage) => Err(ClusterCallError::UnknownMessage),
            Err(ClusterRawCallError::Decode(e)) => Err(ClusterCallError::Codec(e)),
            Err(ClusterRawCallError::Cluster(e)) => Err(ClusterCallError::Cluster(e)),
        }
    }

    /// Parses `path` (`"node://node_b/engine/book_0"` or global singleton `"engine/book_0"`)
    /// into a typed remote [`RemoteRef<A>`] bound to this [`ClusterNode`].
    ///
    /// # Errors
    ///
    /// Returns [`ParseRefError`] if `path` fails strict validation.
    pub fn remote_ref<A: Actor>(&self, path: &str) -> Result<RemoteRef<A>, ParseRefError> {
        let r = parse_ref(path)?;
        Ok(RemoteRef {
            cluster: self.clone(),
            addr: r,
            _marker: PhantomData,
        })
    }

    /// Creates a typed remote [`RemotePid<A>`] bound to this [`ClusterNode`].
    pub fn remote_pid<A: Actor>(&self, pid: Pid) -> RemotePid<A> {
        RemotePid {
            cluster: self.clone(),
            pid,
            _marker: PhantomData,
        }
    }

    /// Gracefully shuts down this [`ClusterNode`]: unregisters from directory,
    /// clears remote observation hooks from `ActorSystem`, closes all peer QUIC
    /// sessions, and drains the QUIC endpoint.
    ///
    /// # Errors
    ///
    /// Returns [`ClusterError::Directory`] if directory unregistration fails.
    pub async fn shutdown(&self) -> Result<(), ClusterError> {
        if self.inner.shutting_down.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let dir_res = self
            .inner
            .directory
            .unregister_node(self.inner.system.node_name())
            .await;

        self.inner.shutdown_sync_resources();
        let _ = tokio::time::timeout(Duration::from_millis(500), self.inner.endpoint.wait_idle())
            .await;

        dir_res.map_err(ClusterError::Directory)
    }
}

#[inline]
fn map_wire_reply_outcome(outcome: WireReplyOutcome) -> Result<Vec<u8>, ClusterRawCallError> {
    match outcome {
        WireReplyOutcome::Ok(bytes) => Ok(bytes),
        WireReplyOutcome::Rejected(bytes) => Err(ClusterRawCallError::Rejected(bytes)),
        WireReplyOutcome::Failed(f) => Err(ClusterRawCallError::Failed(f.into())),
        WireReplyOutcome::MailboxFull => Err(ClusterRawCallError::MailboxFull),
        WireReplyOutcome::Closed => Err(ClusterRawCallError::Closed),
        WireReplyOutcome::NotFound => Err(ClusterRawCallError::NotFound),
        WireReplyOutcome::SystemShutdown => Err(ClusterRawCallError::SystemShutdown),
        WireReplyOutcome::UnknownMessage => Err(ClusterRawCallError::UnknownMessage),
        WireReplyOutcome::DecodeError(e) => Err(ClusterRawCallError::Decode(e)),
        WireReplyOutcome::Timeout => Err(ClusterRawCallError::Timeout),
    }
}

/// Typed logical remote actor handle (`Clone + Send + Sync` unconditionally,
/// even when `A: !Send`).
pub struct RemoteRef<A: Actor> {
    cluster: ClusterNode,
    addr: Ref,
    _marker: PhantomData<fn() -> A>,
}

impl<A: Actor> Clone for RemoteRef<A> {
    fn clone(&self) -> Self {
        Self {
            cluster: self.cluster.clone(),
            addr: self.addr.clone(),
            _marker: PhantomData,
        }
    }
}

impl<A: Actor> RemoteRef<A> {
    /// Returns the underlying logical [`Ref`].
    #[inline]
    pub const fn addr(&self) -> &Ref {
        &self.addr
    }

    /// One-way fire-and-forget send to this remote `Ref`.
    ///
    /// # Errors
    ///
    /// Returns [`ClusterSendError<M>`].
    pub async fn send<M>(&self, msg: M) -> Result<(), ClusterSendError<M>>
    where
        M: WireMessage + FixedWidthWire + Serialize,
    {
        self.cluster.send(&Addr::Ref(self.addr.clone()), msg).await
    }

    /// Typed infallible sync request-response call.
    ///
    /// # Errors
    ///
    /// Returns [`ClusterCallError<M, Infallible>`].
    pub async fn call<M>(
        &self,
        msg: M,
        timeout: Duration,
    ) -> Result<ReplyOk<A, M>, ClusterCallError<M, Infallible>>
    where
        A: Message<M>,
        A::Reply: Reply<Reject = Infallible>,
        M: WireMessage + FixedWidthWire + Serialize,
        ReplyOk<A, M>: FixedWidthWire + DeserializeOwned,
    {
        self.cluster
            .call::<A, M>(&Addr::Ref(self.addr.clone()), msg, timeout)
            .await
    }

    /// Typed fallible sync request-response call (`Result<ReplyOk<A, M>, ReplyReject<A, M>>`).
    ///
    /// # Errors
    ///
    /// Returns [`ClusterCallError<M, ReplyReject<A, M>>`].
    pub async fn call_fallible<M>(
        &self,
        msg: M,
        timeout: Duration,
    ) -> Result<ReplyOk<A, M>, ClusterCallError<M, ReplyReject<A, M>>>
    where
        A: Message<M>,
        M: WireMessage + FixedWidthWire + Serialize,
        ReplyOk<A, M>: FixedWidthWire + DeserializeOwned,
        ReplyReject<A, M>: FixedWidthWire + DeserializeOwned,
    {
        self.cluster
            .call_fallible::<A, M>(&Addr::Ref(self.addr.clone()), msg, timeout)
            .await
    }

    /// Typed infallible `AsyncMessage<M>` call.
    ///
    /// # Errors
    ///
    /// Returns [`ClusterCallError<M, Infallible>`].
    pub async fn call_async<M>(
        &self,
        msg: M,
        timeout: Duration,
    ) -> Result<AsyncReplyOk<A, M>, ClusterCallError<M, Infallible>>
    where
        A: taozi::AsyncMessage<M>,
        A::Reply: Reply<Reject = Infallible>,
        M: WireMessage + FixedWidthWire + Serialize,
        AsyncReplyOk<A, M>: FixedWidthWire + DeserializeOwned,
    {
        self.cluster
            .call_wire_infallible::<M, AsyncReplyOk<A, M>>(
                &Addr::Ref(self.addr.clone()),
                None,
                msg,
                timeout,
            )
            .await
    }

    /// Typed infallible `LocalAsyncMessage<M>` call (targeting remote Tier B `!Send` actor!).
    ///
    /// # Errors
    ///
    /// Returns [`ClusterCallError<M, Infallible>`].
    pub async fn call_local_async<M>(
        &self,
        msg: M,
        timeout: Duration,
    ) -> Result<LocalAsyncReplyOk<A, M>, ClusterCallError<M, Infallible>>
    where
        A: taozi::LocalAsyncMessage<M>,
        A::Reply: Reply<Reject = Infallible>,
        M: WireMessage + FixedWidthWire + Serialize,
        LocalAsyncReplyOk<A, M>: FixedWidthWire + DeserializeOwned,
    {
        self.cluster
            .call_wire_infallible::<M, LocalAsyncReplyOk<A, M>>(
                &Addr::Ref(self.addr.clone()),
                None,
                msg,
                timeout,
            )
            .await
    }
}

/// Typed physical remote actor handle (`Clone + Send + Sync` unconditionally,
/// even when `A: !Send`).
pub struct RemotePid<A: Actor> {
    cluster: ClusterNode,
    pid: Pid,
    _marker: PhantomData<fn() -> A>,
}

impl<A: Actor> Clone for RemotePid<A> {
    fn clone(&self) -> Self {
        Self {
            cluster: self.cluster.clone(),
            pid: self.pid.clone(),
            _marker: PhantomData,
        }
    }
}

impl<A: Actor> RemotePid<A> {
    /// Returns the underlying physical [`Pid`].
    #[inline]
    pub const fn pid(&self) -> &Pid {
        &self.pid
    }

    /// One-way fire-and-forget send to this remote `Pid`.
    ///
    /// # Errors
    ///
    /// Returns [`ClusterSendError<M>`].
    pub async fn send<M>(&self, msg: M) -> Result<(), ClusterSendError<M>>
    where
        M: WireMessage + FixedWidthWire + Serialize,
    {
        self.cluster.send(&Addr::Pid(self.pid.clone()), msg).await
    }

    /// Typed infallible sync request-response call.
    ///
    /// # Errors
    ///
    /// Returns [`ClusterCallError<M, Infallible>`].
    pub async fn call<M>(
        &self,
        msg: M,
        timeout: Duration,
    ) -> Result<ReplyOk<A, M>, ClusterCallError<M, Infallible>>
    where
        A: Message<M>,
        A::Reply: Reply<Reject = Infallible>,
        M: WireMessage + FixedWidthWire + Serialize,
        ReplyOk<A, M>: FixedWidthWire + DeserializeOwned,
    {
        self.cluster
            .call::<A, M>(&Addr::Pid(self.pid.clone()), msg, timeout)
            .await
    }

    /// Typed fallible sync request-response call (`Result<ReplyOk<A, M>, ReplyReject<A, M>>`).
    ///
    /// # Errors
    ///
    /// Returns [`ClusterCallError<M, ReplyReject<A, M>>`].
    pub async fn call_fallible<M>(
        &self,
        msg: M,
        timeout: Duration,
    ) -> Result<ReplyOk<A, M>, ClusterCallError<M, ReplyReject<A, M>>>
    where
        A: Message<M>,
        M: WireMessage + FixedWidthWire + Serialize,
        ReplyOk<A, M>: FixedWidthWire + DeserializeOwned,
        ReplyReject<A, M>: FixedWidthWire + DeserializeOwned,
    {
        self.cluster
            .call_fallible::<A, M>(&Addr::Pid(self.pid.clone()), msg, timeout)
            .await
    }

    /// Typed infallible `LocalAsyncMessage<M>` call (targeting remote Tier B `!Send` actor!).
    ///
    /// # Errors
    ///
    /// Returns [`ClusterCallError<M, Infallible>`].
    pub async fn call_local_async<M>(
        &self,
        msg: M,
        timeout: Duration,
    ) -> Result<LocalAsyncReplyOk<A, M>, ClusterCallError<M, Infallible>>
    where
        A: taozi::LocalAsyncMessage<M>,
        A::Reply: Reply<Reject = Infallible>,
        M: WireMessage + FixedWidthWire + Serialize,
        LocalAsyncReplyOk<A, M>: FixedWidthWire + DeserializeOwned,
    {
        self.cluster
            .call_wire_infallible::<M, LocalAsyncReplyOk<A, M>>(
                &Addr::Pid(self.pid.clone()),
                None,
                msg,
                timeout,
            )
            .await
    }
}

#[allow(dead_code)]
fn _check_call_failure_import(_: CallFailure, _: WireCallFailure) {}
