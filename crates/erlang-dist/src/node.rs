#![forbid(unsafe_code)]

//! Pure-Rust Erlang/OTP Distribution v6 node runtime (`ErlangNode`):
//! - Zero process-global singletons (multiple isolated nodes per process)
//! - Plain TCP (`packet-2` -> `packet-4`) AND `inet_tls` (`packet-4` throughout)
//! - EPMD v4 (`ALIVE2_X_RESP` 32-bit `Creation` + race-free auto-offline on EPMD disconnect) AND static EPMD-less routing
//! - Atomic lexicographic simultaneous-dial tie-breaker with losing-dial cancellation
//! - Built-in `net_kernel` (`net_adm:ping` -> `pong`, including `MONITOR_P`/`DEMONITOR_P`)
//! - Bidirectional 2048-slot Atom Cache (`131, 68`) & aggregate-bounded fragmentation/reassembly (`131, 69/70`)
//! - Bounded outbound queue, `net_ticktime` reader/writer deadlines, and bounded unauthenticated handshake concurrency

use std::collections::HashMap;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::task::{Context as TaskContext, Poll};
use std::time::{Duration, Instant};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, Semaphore, mpsc, oneshot, watch};

use crate::control::{DistMessage, ProcTarget};
use crate::epmd::{EpmdRegistration, NodeDirectory, epmd_register_alive2, split_node_name};
use crate::error::{DistError, EtfError};
use crate::etf::{
    AtomCache, DIST_PASS_THROUGH, DistAtomTable, ETF_VERSION, EtfLimits, TAG_DIST_FRAG_CONT,
    TAG_DIST_FRAG_HEADER, TAG_DIST_HEADER, decode_dist_atom_table, decode_term_body,
    encode_dist_frames_fragmented, encode_pass_through_frame,
};
use crate::handshake::{
    DFLAG_ALIAS, DFLAG_DIST_HDR_ATOM_CACHE, DFLAG_FRAGMENTS, HandshakeFrameMode,
    InboundAcceptDecision, LocalIdentity, PeerHandshakeInfo, default_local_flags,
    handshake_inbound, handshake_outbound, simultaneous_tie_break,
};
use crate::term::{ErlPid, ErlRef, Term};
use crate::tls::DistTlsConfig;

/// Default fragmentation threshold (64 KiB, matching BEAM's fragment default).
pub const DEFAULT_FRAGMENT_SIZE: usize = 64 * 1024;
/// Default maximum single wire frame size (16 MiB).
pub const DEFAULT_MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;
/// Default maximum aggregate buffered fragment bytes per peer (16 MiB).
pub const DEFAULT_MAX_FRAGMENT_BYTES: usize = 16 * 1024 * 1024;
/// Default maximum concurrent in-flight fragmented messages per peer.
pub const DEFAULT_MAX_INFLIGHT_FRAGMENTS: usize = 64;
/// Default bounded outbound queue depth per peer session (stalled peer closes on overflow).
pub const DEFAULT_MAX_OUTBOUND_QUEUE: usize = 8192;
/// Default cap on concurrent unauthenticated inbound handshakes.
pub const DEFAULT_MAX_CONCURRENT_HANDSHAKES: usize = 128;
/// Minimum tick interval (prevents `interval(ZERO)` panic).
pub const MIN_TICK_INTERVAL: Duration = Duration::from_millis(50);

/// Target specification for outbound `gen_server:call` / `gen_server:cast`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GenTarget {
    /// Locally registered process name atom on the target BEAM node (e.g. `"my_server"`).
    Registered(String),
    /// Exact Erlang PID on the target BEAM node.
    Pid(ErlPid),
}

impl GenTarget {
    fn to_proc_target(&self) -> ProcTarget {
        match self {
            Self::Registered(name) => ProcTarget::Name(name.clone()),
            Self::Pid(pid) => ProcTarget::Pid(pid.clone()),
        }
    }
}

/// Configuration for starting an [`ErlangNode`].
#[derive(Clone, Debug)]
pub struct DistConfig {
    /// Full Erlang node name (`"name@host"`, e.g. `"rust@127.0.0.1"`).
    pub node_name: String,
    /// Shared Erlang distribution cookie.
    pub cookie: String,
    /// Local TCP listen address (port `0` selects an ephemeral OS port).
    pub listen_addr: SocketAddr,
    /// Advertise as a hidden node (`-hidden` / omits `DFLAG_PUBLISHED`).
    pub hidden: bool,
    /// Node discovery backend (EPMD v4 or EPMD-less static map).
    pub directory: NodeDirectory,
    /// Optional `inet_tls` TLS configuration (`packet-4` throughout handshake and data).
    pub tls: Option<DistTlsConfig>,
    /// Bounded ETF decode limits (depth, memory budget, zlib cap).
    pub etf_limits: EtfLimits,
    /// Outbound payload byte threshold above which messages split into `131, 69/70` fragments.
    pub fragment_size: usize,
    /// Maximum single packet-4 wire frame length.
    pub max_frame_bytes: usize,
    /// Maximum aggregate buffered fragment bytes across all incomplete sequences per peer.
    pub max_fragment_bytes: usize,
    /// Maximum concurrent incomplete fragmented sequences per peer.
    pub max_inflight_fragments: usize,
    /// Maximum bounded outbound queue depth per peer before closing a stalled peer.
    pub max_outbound_queue: usize,
    /// Maximum concurrent unauthenticated inbound handshakes.
    pub max_concurrent_handshakes: usize,
    /// Periodic tick interval (default 15s, matching Erlang's default `net_ticktime / 4`).
    pub tick_interval: Duration,
    /// Peer inactivity / write timeout before declaring `nodedown` (default 60s).
    pub net_ticktime: Duration,
    /// Handshake and TCP/TLS connect timeout (default 10s).
    pub connect_timeout: Duration,
}

impl DistConfig {
    /// Creates a [`DistConfig`] with sensible OTP-compatible defaults.
    pub fn new(
        node_name: impl Into<String>,
        cookie: impl Into<String>,
        listen_addr: SocketAddr,
    ) -> Self {
        Self {
            node_name: node_name.into(),
            cookie: cookie.into(),
            listen_addr,
            hidden: false,
            directory: NodeDirectory::default(),
            tls: None,
            etf_limits: EtfLimits::default(),
            fragment_size: DEFAULT_FRAGMENT_SIZE,
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            max_fragment_bytes: DEFAULT_MAX_FRAGMENT_BYTES,
            max_inflight_fragments: DEFAULT_MAX_INFLIGHT_FRAGMENTS,
            max_outbound_queue: DEFAULT_MAX_OUTBOUND_QUEUE,
            max_concurrent_handshakes: DEFAULT_MAX_CONCURRENT_HANDSHAKES,
            tick_interval: Duration::from_secs(15),
            net_ticktime: Duration::from_secs(60),
            connect_timeout: Duration::from_secs(10),
        }
    }

    #[must_use]
    pub fn with_directory(mut self, dir: NodeDirectory) -> Self {
        self.directory = dir;
        self
    }

    #[must_use]
    pub fn with_tls(mut self, tls: DistTlsConfig) -> Self {
        self.tls = Some(tls);
        self
    }

    #[must_use]
    pub const fn with_hidden(mut self, hidden: bool) -> Self {
        self.hidden = hidden;
        self
    }

    #[must_use]
    pub fn with_fragment_size(mut self, bytes: usize) -> Self {
        self.fragment_size = bytes.max(64);
        self
    }

    #[must_use]
    pub const fn with_etf_limits(mut self, limits: EtfLimits) -> Self {
        self.etf_limits = limits;
        self
    }

    #[must_use]
    pub fn with_tick_interval(mut self, d: Duration) -> Self {
        self.tick_interval = d.max(MIN_TICK_INTERVAL);
        self
    }

    #[must_use]
    pub fn with_net_ticktime(mut self, d: Duration) -> Self {
        self.net_ticktime = d.max(Duration::from_millis(200));
        self
    }

    #[must_use]
    pub fn with_connect_timeout(mut self, d: Duration) -> Self {
        self.connect_timeout = d.max(Duration::from_millis(100));
        self
    }
}

/// Inbound distribution event emitted to [`DistHandler`] or [`ChannelDistHandler`].
#[derive(Clone, Debug)]
pub enum DistEvent {
    /// A peer completed Distribution v6 handshake (`nodeup`).
    PeerConnected(PeerHandshakeInfo),
    /// A peer disconnected (`nodedown`).
    PeerDisconnected { node_name: String, creation: u32 },
    /// An inbound distribution control/data message arrived in strict wire order.
    Message {
        peer_node: String,
        peer_creation: u32,
        message: DistMessage,
    },
    /// Local EPMD connection dropped, forcing the node offline to prevent `Creation` reuse.
    EpmdOffline,
}

/// Synchronous wire-order callback trait invoked directly on each peer's ordered
/// read loop (MUST NOT block the async runtime!).
pub trait DistHandler: Send + Sync + 'static {
    /// Called immediately when a peer completes the Distribution v6 handshake.
    fn on_peer_up(&self, _peer: &PeerHandshakeInfo) {}
    /// Called when a peer disconnects (`nodedown`).
    fn on_peer_down(&self, _peer_node: &str, _creation: u32) {}
    /// Called in **strict TCP/TLS wire order** for every inbound distribution message
    /// (excluding built-in `net_kernel` `is_auth` pings and completed outbound `gen_call` replies).
    fn on_message(&self, peer_node: &str, peer_creation: u32, msg: DistMessage);
    /// Called if the local EPMD registration socket drops unexpectedly.
    fn on_epmd_offline(&self) {}
}

/// Default [`DistHandler`] forwarding all [`DistEvent`]s onto a Tokio unbounded channel.
pub struct ChannelDistHandler {
    tx: mpsc::UnboundedSender<DistEvent>,
}

impl ChannelDistHandler {
    /// Creates a `(ChannelDistHandler, UnboundedReceiver<DistEvent>)` pair.
    pub fn channel() -> (Self, mpsc::UnboundedReceiver<DistEvent>) {
        let (tx, rx) = mpsc::unbounded_channel();
        (Self { tx }, rx)
    }
}

impl DistHandler for ChannelDistHandler {
    fn on_peer_up(&self, peer: &PeerHandshakeInfo) {
        let _ = self.tx.send(DistEvent::PeerConnected(peer.clone()));
    }

    fn on_peer_down(&self, peer_node: &str, creation: u32) {
        let _ = self.tx.send(DistEvent::PeerDisconnected {
            node_name: peer_node.to_owned(),
            creation,
        });
    }

    fn on_message(&self, peer_node: &str, peer_creation: u32, msg: DistMessage) {
        let _ = self.tx.send(DistEvent::Message {
            peer_node: peer_node.to_owned(),
            peer_creation,
            message: msg,
        });
    }

    fn on_epmd_offline(&self) {
        let _ = self.tx.send(DistEvent::EpmdOffline);
    }
}

// ============================================================================
// Unified TCP / `inet_tls` Async Stream
// ============================================================================

enum DistStream {
    Tcp(TcpStream),
    TlsServer(Box<tokio_rustls::server::TlsStream<TcpStream>>),
    TlsClient(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl AsyncRead for DistStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(s) => Pin::new(s).poll_read(cx, buf),
            Self::TlsServer(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
            Self::TlsClient(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for DistStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Tcp(s) => Pin::new(s).poll_write(cx, buf),
            Self::TlsServer(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
            Self::TlsClient(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(s) => Pin::new(s).poll_flush(cx),
            Self::TlsServer(s) => Pin::new(s.as_mut()).poll_flush(cx),
            Self::TlsClient(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(s) => Pin::new(s).poll_shutdown(cx),
            Self::TlsServer(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
            Self::TlsClient(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

// ============================================================================
// Peer Table, Pending Calls, and Aggregate-Bounded Fragment Reassembler
// ============================================================================

struct PendingCall {
    session_id: u64,
    peer_node: String,
    caller_pid: ErlPid,
    tx: oneshot::Sender<Result<Term, DistError>>,
}

struct PendingCallGuard<'a> {
    inner: &'a NodeInner,
    key: ErlRef,
    /// When `Some`, sends `DEMONITOR_P` on drop (handles timeout & future cancellation!).
    demonitor: Option<(Arc<PeerSession>, ErlPid, ProcTarget)>,
}

impl PendingCallGuard<'_> {
    fn disarm_demonitor(&mut self) {
        self.demonitor = None;
    }
}

impl Drop for PendingCallGuard<'_> {
    fn drop(&mut self) {
        let removed = {
            let mut guard = self
                .inner
                .pending_calls
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.remove(&self.key)
        };
        drop(removed);
        if let Some((sess, caller_pid, proc_target)) = self.demonitor.take() {
            let _ = sess.try_enqueue(
                self.inner,
                DistMessage::DemonitorP {
                    from: caller_pid,
                    to_proc: proc_target,
                    monitor_ref: self.key.clone(),
                },
            );
        }
    }
}

struct PendingDialGuard<'a> {
    inner: &'a NodeInner,
    peer: String,
    dial_id: u64,
}

impl Drop for PendingDialGuard<'_> {
    fn drop(&mut self) {
        let mut table = self
            .inner
            .peer_table
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if table
            .pending_outbound
            .get(&self.peer)
            .is_some_and(|(id, _)| *id == self.dial_id)
        {
            table.pending_outbound.remove(&self.peer);
        }
    }
}

struct FragmentBuffer {
    atom_table: DistAtomTable,
    expected_next_frag_id: u64,
    bytes: Vec<u8>,
    created_at: Instant,
}

struct FragmentReassembler {
    entries: HashMap<u64, FragmentBuffer>,
    total_bytes: usize,
    max_aggregate_bytes: usize,
    max_inflight: usize,
    ttl: Duration,
}

impl FragmentReassembler {
    fn new(max_aggregate_bytes: usize, max_inflight: usize, ttl: Duration) -> Self {
        Self {
            entries: HashMap::new(),
            total_bytes: 0,
            max_aggregate_bytes,
            max_inflight,
            ttl,
        }
    }

    fn prune_expired(&mut self) {
        let now = Instant::now();
        let ttl = self.ttl;
        let mut freed = 0usize;
        self.entries.retain(|_, buf| {
            let keep = now.saturating_duration_since(buf.created_at) <= ttl;
            if !keep {
                freed = freed.saturating_add(buf.bytes.len());
            }
            keep
        });
        self.total_bytes = self.total_bytes.saturating_sub(freed);
    }

    fn insert_header(
        &mut self,
        seq_id: u64,
        frag_id: u64,
        table: DistAtomTable,
        chunk: &[u8],
    ) -> Result<(), DistError> {
        self.prune_expired();
        if self.entries.contains_key(&seq_id) {
            return Err(DistError::FragmentReassembly(format!(
                "duplicate active fragment sequence_id {seq_id}"
            )));
        }
        if self.entries.len() >= self.max_inflight {
            return Err(DistError::FragmentReassembly(format!(
                "too many concurrent fragments (>= {})",
                self.max_inflight
            )));
        }
        if self.total_bytes.saturating_add(chunk.len()) > self.max_aggregate_bytes {
            return Err(DistError::FragmentReassembly(format!(
                "aggregate fragment buffer exceeds {} bytes",
                self.max_aggregate_bytes
            )));
        }
        self.total_bytes = self.total_bytes.saturating_add(chunk.len());
        self.entries.insert(
            seq_id,
            FragmentBuffer {
                atom_table: table,
                expected_next_frag_id: frag_id - 1,
                bytes: chunk.to_vec(),
                created_at: Instant::now(),
            },
        );
        Ok(())
    }

    fn append_cont(
        &mut self,
        seq_id: u64,
        frag_id: u64,
        chunk: &[u8],
    ) -> Result<Option<(Vec<u8>, DistAtomTable)>, DistError> {
        self.prune_expired();
        let Some(buf) = self.entries.get(&seq_id) else {
            return Err(DistError::FragmentReassembly(format!(
                "unknown or expired fragment sequence_id {seq_id}"
            )));
        };
        if frag_id != buf.expected_next_frag_id {
            let expected = buf.expected_next_frag_id;
            if let Some(removed) = self.entries.remove(&seq_id) {
                self.total_bytes = self.total_bytes.saturating_sub(removed.bytes.len());
            }
            return Err(DistError::FragmentReassembly(format!(
                "out-of-order fragment_id {frag_id} (expected {expected})"
            )));
        }
        if self.total_bytes.saturating_add(chunk.len()) > self.max_aggregate_bytes {
            if let Some(removed) = self.entries.remove(&seq_id) {
                self.total_bytes = self.total_bytes.saturating_sub(removed.bytes.len());
            }
            return Err(DistError::FragmentReassembly(format!(
                "aggregate fragment buffer exceeds {} bytes",
                self.max_aggregate_bytes
            )));
        }
        let buf = self.entries.get_mut(&seq_id).ok_or_else(|| {
            DistError::FragmentReassembly(String::from("missing fragment entry"))
        })?;
        buf.bytes.extend_from_slice(chunk);
        self.total_bytes = self.total_bytes.saturating_add(chunk.len());
        if frag_id == 1 {
            let done = self.entries.remove(&seq_id).ok_or_else(|| {
                DistError::FragmentReassembly(String::from("missing completed fragment"))
            })?;
            self.total_bytes = self.total_bytes.saturating_sub(done.bytes.len());
            return Ok(Some((done.bytes, done.atom_table)));
        }
        buf.expected_next_frag_id -= 1;
        Ok(None)
    }
}

struct PeerSession {
    id: u64,
    info: PeerHandshakeInfo,
    outbound_tx: mpsc::Sender<DistMessage>,
    stop_tx: watch::Sender<bool>,
    cleaned_up: AtomicBool,
}

impl PeerSession {
    fn close(&self) {
        let _ = self.stop_tx.send(true);
    }

    fn try_enqueue(&self, inner: &NodeInner, msg: DistMessage) -> Result<(), DistError> {
        match self.outbound_tx.try_send(msg) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(_)) => {
                // Close stalled peer instead of OOMing!
                self.close();
                inner.cleanup_session(self);
                Err(DistError::PeerDisconnected(self.info.node_name.clone()))
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                Err(DistError::PeerDisconnected(self.info.node_name.clone()))
            }
        }
    }
}

struct PeerTable {
    shutting_down: bool,
    peers: HashMap<String, Arc<PeerSession>>,
    /// Active outbound dial per peer node name: `(dial_id, cancel_tx)`.
    pending_outbound: HashMap<String, (u64, watch::Sender<bool>)>,
}

struct TlsEndpoints {
    acceptor: tokio_rustls::TlsAcceptor,
    connector: tokio_rustls::TlsConnector,
    server_name: rustls::pki_types::ServerName<'static>,
}

struct NodeInner {
    config: DistConfig,
    identity: LocalIdentity,
    local_addr: SocketAddr,
    handler: Arc<dyn DistHandler>,
    tls: Option<TlsEndpoints>,
    epmd_reg: Mutex<Option<EpmdRegistration>>,
    peer_table: Mutex<PeerTable>,
    dial_locks: Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>,
    handshake_permits: Arc<Semaphore>,
    peer_connected_notify: Notify,
    pending_calls: Mutex<HashMap<ErlRef, PendingCall>>,
    next_session_id: AtomicU64,
    next_dial_id: AtomicU64,
    next_pid_id: AtomicU32,
    next_ref_seq: AtomicU64,
    next_unlink_id: AtomicU64,
    shutting_down: AtomicBool,
    shutdown_tx: watch::Sender<bool>,
}

impl NodeInner {
    fn frame_mode(&self) -> HandshakeFrameMode {
        if self.tls.is_some() {
            HandshakeFrameMode::Packet4
        } else {
            HandshakeFrameMode::Packet2
        }
    }

    fn alloc_pid(&self) -> ErlPid {
        let id = self.next_pid_id.fetch_add(1, Ordering::Relaxed);
        ErlPid::new(self.identity.node_name.clone(), id, 0, self.identity.creation)
    }

    fn alloc_ref(&self) -> ErlRef {
        // Strictly unique 64-bit sequence (starts at 1, never clamps `lo` to 1!).
        let seq = self.next_ref_seq.fetch_add(1, Ordering::Relaxed);
        let lo = (seq & 0xFFFF_FFFF) as u32;
        let hi = (seq >> 32) as u32;
        // 5-word NEWER_REFERENCE_EXT (OTP 24+ V4 format).
        ErlRef::new(
            self.identity.node_name.clone(),
            self.identity.creation,
            vec![lo, hi, self.identity.creation, 0, 1],
        )
    }

    fn next_unlink_id(&self) -> u64 {
        self.next_unlink_id.fetch_add(1, Ordering::Relaxed)
    }

    fn net_kernel_pid(&self) -> ErlPid {
        ErlPid::new(self.identity.node_name.clone(), 0, 0, self.identity.creation)
    }

    fn get_peer(&self, peer_node: &str) -> Option<Arc<PeerSession>> {
        let guard = self
            .peer_table
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.peers.get(peer_node).cloned()
    }

    fn dial_lock_for(&self, peer_node: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut guard = self
            .dial_locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(w) = guard.get(peer_node)
            && let Some(strong) = w.upgrade()
        {
            return strong;
        }
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        guard.insert(peer_node.to_owned(), Arc::downgrade(&lock));
        if guard.len() > 64 {
            guard.retain(|_, w| w.strong_count() > 0);
        }
        lock
    }

    fn fail_pending_calls_for_session(&self, session_id: u64, peer_node: &str) {
        let failed_calls: Vec<PendingCall> = {
            let mut guard = self
                .pending_calls
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let keys: Vec<ErlRef> = guard
                .iter()
                .filter(|(_, pc)| pc.session_id == session_id)
                .map(|(k, _)| k.clone())
                .collect();
            keys.into_iter().filter_map(|k| guard.remove(&k)).collect()
        };
        for pc in failed_calls {
            let _ = pc
                .tx
                .send(Err(DistError::PeerDisconnected(peer_node.to_owned())));
        }
    }

    fn cleanup_session(&self, session: &PeerSession) {
        if session.cleaned_up.swap(true, Ordering::AcqRel) {
            return;
        }
        session.close();

        let removed_active = {
            let mut table = self
                .peer_table
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if table
                .peers
                .get(&session.info.node_name)
                .is_some_and(|cur| cur.id == session.id)
            {
                table.peers.remove(&session.info.node_name);
                true
            } else {
                false
            }
        };

        self.fail_pending_calls_for_session(session.id, &session.info.node_name);
        if removed_active {
            self.handler
                .on_peer_down(&session.info.node_name, session.info.creation);
        }
    }

    fn trigger_shutdown(&self, from_epmd_offline: bool) {
        if self.shutting_down.swap(true, Ordering::AcqRel) {
            return;
        }
        let _ = self.shutdown_tx.send(true);
        let reg = self
            .epmd_reg
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(r) = reg {
            r.close();
        }
        let (sessions, pending_dials): (Vec<Arc<PeerSession>>, Vec<watch::Sender<bool>>) = {
            let mut table = self
                .peer_table
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            table.shutting_down = true;
            let s = table.peers.drain().map(|(_, v)| v).collect();
            let d = table
                .pending_outbound
                .drain()
                .map(|(_, (_, tx))| tx)
                .collect();
            (s, d)
        };
        for tx in pending_dials {
            let _ = tx.send(true);
        }
        for s in sessions {
            if !s.cleaned_up.swap(true, Ordering::AcqRel) {
                s.close();
                self.fail_pending_calls_for_session(s.id, &s.info.node_name);
                self.handler
                    .on_peer_down(&s.info.node_name, s.info.creation);
            }
        }
        let leftover: Vec<PendingCall> = {
            let mut guard = self
                .pending_calls
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.drain().map(|(_, v)| v).collect()
        };
        for pc in leftover {
            let _ = pc.tx.send(Err(DistError::ShuttingDown));
        }
        self.peer_connected_notify.notify_waiters();
        if from_epmd_offline {
            self.handler.on_epmd_offline();
        }
    }

    fn install_session(
        self: &Arc<Self>,
        info: &PeerHandshakeInfo,
        stream: DistStream,
    ) -> Option<Arc<PeerSession>> {
        let (outbound_tx, outbound_rx) = mpsc::channel(self.config.max_outbound_queue.max(16));
        let (stop_tx, stop_rx) = watch::channel(false);
        let session = Arc::new(PeerSession {
            id: self.next_session_id.fetch_add(1, Ordering::Relaxed),
            info: info.clone(),
            outbound_tx,
            stop_tx,
            cleaned_up: AtomicBool::new(false),
        });

        // Atomic check-shutdown + peer replacement + pending_outbound removal!
        let (replaced, cancelled_dial) = {
            let mut table = self
                .peer_table
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if table.shutting_down {
                drop(stream);
                return None;
            }
            let cancelled = table.pending_outbound.remove(&info.node_name);
            let old = table.peers.insert(info.node_name.clone(), Arc::clone(&session));
            (old, cancelled)
        };

        if let Some((_, cancel_tx)) = cancelled_dial {
            let _ = cancel_tx.send(true);
        }

        // If a prior session for this peer was superseded (e.g. peer rebooted with new creation),
        // deterministically fail its pending calls and fire `on_peer_down` BEFORE `on_peer_up`!
        if let Some(old) = replaced
            && !old.cleaned_up.swap(true, Ordering::AcqRel)
        {
            old.close();
            self.fail_pending_calls_for_session(old.id, &old.info.node_name);
            self.handler
                .on_peer_down(&old.info.node_name, old.info.creation);
        }

        let (reader, writer) = tokio::io::split(stream);
        let inner_r = Arc::clone(self);
        let sess_r = Arc::clone(&session);
        let stop_r = stop_rx.clone();
        tokio::spawn(async move {
            run_peer_reader(inner_r, sess_r, reader, stop_r).await;
        });

        let inner_w = Arc::clone(self);
        let sess_w = Arc::clone(&session);
        tokio::spawn(async move {
            run_peer_writer(inner_w, sess_w, writer, outbound_rx, stop_rx).await;
        });

        self.handler.on_peer_up(info);
        self.peer_connected_notify.notify_waiters();
        Some(session)
    }

    fn handle_inbound_message(&self, session: &PeerSession, msg: DistMessage) {
        // 1. Intercept built-in `net_kernel` (`net_adm:ping/1` -> `MONITOR_P` + `{is_auth, Node}` -> `yes`).
        match &msg {
            DistMessage::MonitorP {
                to_proc: ProcTarget::Name(n),
                ..
            }
            | DistMessage::DemonitorP {
                to_proc: ProcTarget::Name(n),
                ..
            } if n == "net_kernel" => {
                return;
            }
            DistMessage::RegSend {
                to_name, payload, ..
            } if to_name == "net_kernel" => {
                if let Some((caller_pid, tag, req)) = parse_gen_call(payload)
                    && req
                        .as_tuple()
                        .is_some_and(|t| t.first().and_then(Term::as_atom) == Some("is_auth"))
                {
                    enqueue_gen_reply(
                        self,
                        session,
                        self.net_kernel_pid(),
                        caller_pid,
                        &tag,
                        Term::atom("yes"),
                    );
                    return;
                }
            }
            _ => {}
        }

        // 2. Intercept replies matching our own pending outbound `gen_call` waiters,
        //    strictly validating peer identity (`peer_node`) and target PID (`caller_pid`)!
        match &msg {
            DistMessage::AliasSend { alias, payload, .. } => {
                if let Some((reply_tag, reply_val)) = parse_gen_reply(payload)
                    && (reply_tag.extract_alias_ref() == Some(alias)
                        || reply_tag.as_ref() == Some(alias))
                    && let Some(pc) =
                        self.take_pending_call_validated(alias, &session.info.node_name, None)
                {
                    let _ = pc.tx.send(Ok(reply_val));
                    return;
                }
            }
            DistMessage::Send { to, payload, .. } => {
                if let Some((reply_tag, reply_val)) = parse_gen_reply(payload) {
                    let key = reply_tag
                        .extract_alias_ref()
                        .or_else(|| reply_tag.as_ref());
                    if let Some(k) = key
                        && let Some(pc) =
                            self.take_pending_call_validated(k, &session.info.node_name, Some(to))
                    {
                        let _ = pc.tx.send(Ok(reply_val));
                        return;
                    }
                }
            }
            DistMessage::MonitorPExit {
                to_pid,
                monitor_ref,
                reason,
                ..
            } => {
                if let Some(pc) = self.take_pending_call_validated(
                    monitor_ref,
                    &session.info.node_name,
                    Some(to_pid),
                ) {
                    let _ = pc.tx.send(Err(DistError::Handshake(format!(
                        "remote gen_server exited before reply: {reason:?}"
                    ))));
                    return;
                }
            }
            _ => {}
        }

        // 3. Forward in strict wire order to the registered `DistHandler`.
        //    For OTP 23+ `UNLINK_ID`, send `UNLINK_ID_ACK` strictly AFTER handler unlinks!
        let unlink_ack = if let DistMessage::UnlinkId { id, ref from, ref to } = msg {
            Some(DistMessage::UnlinkIdAck {
                id,
                from: to.clone(),
                to: from.clone(),
            })
        } else {
            None
        };

        self.handler
            .on_message(&session.info.node_name, session.info.creation, msg);

        if let Some(ack) = unlink_ack {
            let _ = session.try_enqueue(self, ack);
        }
    }

    fn take_pending_call_validated(
        &self,
        key: &ErlRef,
        peer_node: &str,
        expected_caller_pid: Option<&ErlPid>,
    ) -> Option<PendingCall> {
        let mut guard = self
            .pending_calls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let matches = guard.get(key).is_some_and(|pc| {
            pc.peer_node == peer_node
                && expected_caller_pid.is_none_or(|p| &pc.caller_pid == p)
        });
        if matches {
            guard.remove(key)
        } else {
            None
        }
    }
}

fn enqueue_gen_reply(
    inner: &NodeInner,
    session: &PeerSession,
    from_pid: ErlPid,
    caller_pid: ErlPid,
    tag: &Term,
    reply: Term,
) {
    let reply_tuple = Term::Tuple(vec![tag.clone(), reply]);
    let use_alias = (session.info.negotiated_flags & DFLAG_ALIAS) != 0;
    let out_msg = if use_alias
        && let Some(alias_ref) = tag.extract_alias_ref()
    {
        DistMessage::AliasSend {
            from: from_pid,
            alias: alias_ref.clone(),
            payload: reply_tuple,
        }
    } else {
        DistMessage::Send {
            from: Some(from_pid),
            to: caller_pid,
            payload: reply_tuple,
        }
    };
    let _ = session.try_enqueue(inner, out_msg);
}

/// Parses an OTP `$gen_call` tuple: `{'$gen_call', {CallerPid, Tag}, Request}`.
pub fn parse_gen_call(term: &Term) -> Option<(ErlPid, Term, Term)> {
    let elems = term.as_tuple()?;
    if elems.len() != 3 || elems[0].as_atom() != Some("$gen_call") {
        return None;
    }
    let from_tuple = elems[1].as_tuple()?;
    if from_tuple.len() != 2 {
        return None;
    }
    let caller_pid = from_tuple[0].as_pid()?.clone();
    let tag = from_tuple[1].clone();
    Some((caller_pid, tag, elems[2].clone()))
}

/// Parses an OTP `$gen_cast` tuple: `{'$gen_cast', Request}`.
pub fn parse_gen_cast(term: &Term) -> Option<Term> {
    let elems = term.as_tuple()?;
    if elems.len() == 2 && elems[0].as_atom() == Some("$gen_cast") {
        Some(elems[1].clone())
    } else {
        None
    }
}

fn parse_gen_reply(term: &Term) -> Option<(Term, Term)> {
    let elems = term.as_tuple()?;
    if elems.len() == 2 {
        Some((elems[0].clone(), elems[1].clone()))
    } else {
        None
    }
}

// ============================================================================
// Peer Reader & Writer Tasks
// ============================================================================

async fn run_peer_reader(
    inner: Arc<NodeInner>,
    session: Arc<PeerSession>,
    mut reader: tokio::io::ReadHalf<DistStream>,
    mut stop_rx: watch::Receiver<bool>,
) {
    let mut inbound_cache = AtomCache::new();
    let max_frame = inner.config.max_frame_bytes;
    let net_ticktime = inner.config.net_ticktime;
    let limits = inner.config.etf_limits;
    let mut fragments = FragmentReassembler::new(
        inner.config.max_fragment_bytes,
        inner.config.max_inflight_fragments,
        net_ticktime,
    );

    loop {
        let mut len_buf = [0u8; 4];
        let read_res = tokio::select! {
            biased;
            _ = stop_rx.changed() => {
                if *stop_rx.borrow() {
                    break;
                }
                continue;
            }
            res = tokio::time::timeout(net_ticktime, reader.read_exact(&mut len_buf)) => res,
        };
        let Ok(Ok(_)) = read_res else {
            break;
        };
        let frame_len = u32::from_be_bytes(len_buf) as usize;
        if frame_len == 0 {
            // Tick (heartbeat) frame `[0, 0, 0, 0]`.
            continue;
        }
        if frame_len > max_frame {
            break;
        }
        let mut frame = vec![0u8; frame_len];
        let body_res = tokio::select! {
            biased;
            _ = stop_rx.changed() => {
                if *stop_rx.borrow() {
                    break;
                }
                continue;
            }
            res = tokio::time::timeout(net_ticktime, reader.read_exact(&mut frame)) => res,
        };
        let Ok(Ok(_)) = body_res else {
            break;
        };

        match decode_distribution_frame(&frame, &mut inbound_cache, &mut fragments, &limits) {
            Ok(Some(msg)) => inner.handle_inbound_message(&session, msg),
            Ok(None) => {}
            Err(_) => break,
        }
    }

    inner.cleanup_session(&session);
}

#[allow(clippy::too_many_lines)]
fn decode_distribution_frame(
    frame: &[u8],
    inbound_cache: &mut AtomCache,
    fragments: &mut FragmentReassembler,
    limits: &EtfLimits,
) -> Result<Option<DistMessage>, DistError> {
    let first = *frame.first().ok_or(EtfError::UnexpectedEof)?;

    if first == DIST_PASS_THROUGH {
        let rest = &frame[1..];
        if rest.first() != Some(&ETF_VERSION) {
            return Err(EtfError::InvalidVersion(rest.first().copied().unwrap_or(0)).into());
        }
        let (control, n1) = decode_term_body(&rest[1..], limits, None)?;
        let after = &rest[1 + n1..];
        let payload = if after.is_empty() {
            None
        } else {
            if after[0] != ETF_VERSION {
                return Err(EtfError::InvalidVersion(after[0]).into());
            }
            let (p, n2) = decode_term_body(&after[1..], limits, None)?;
            if 1 + n2 != after.len() {
                return Err(EtfError::TrailingBytes(after.len() - 1 - n2).into());
            }
            Some(p)
        };
        return Ok(Some(DistMessage::decode(control, payload)?));
    }

    if first != ETF_VERSION || frame.len() < 2 {
        return Err(EtfError::InvalidVersion(first).into());
    }

    match frame[1] {
        TAG_DIST_HEADER => {
            let (table, tbl_len) = decode_dist_atom_table(&frame[2..], inbound_cache, limits)?;
            let body = &frame[2 + tbl_len..];
            let msg = decode_control_and_payload(body, limits, &table)?;
            Ok(Some(msg))
        }
        TAG_DIST_FRAG_HEADER => {
            if frame.len() < 18 {
                return Err(DistError::FragmentReassembly(String::from(
                    "truncated DIST_FRAG_HEADER",
                )));
            }
            let seq_id = u64::from_be_bytes(
                frame[2..10]
                    .try_into()
                    .map_err(|_| DistError::FragmentReassembly(String::from("bad seq_id")))?,
            );
            let frag_id = u64::from_be_bytes(
                frame[10..18]
                    .try_into()
                    .map_err(|_| DistError::FragmentReassembly(String::from("bad frag_id")))?,
            );
            if frag_id == 0 {
                return Err(DistError::FragmentReassembly(String::from(
                    "invalid fragment_id 0",
                )));
            }
            let (table, tbl_len) = decode_dist_atom_table(&frame[18..], inbound_cache, limits)?;
            let chunk = &frame[18 + tbl_len..];
            if frag_id == 1 {
                let msg = decode_control_and_payload(chunk, limits, &table)?;
                return Ok(Some(msg));
            }
            fragments.insert_header(seq_id, frag_id, table, chunk)?;
            Ok(None)
        }
        TAG_DIST_FRAG_CONT => {
            if frame.len() < 18 {
                return Err(DistError::FragmentReassembly(String::from(
                    "truncated DIST_FRAG_CONT",
                )));
            }
            let seq_id = u64::from_be_bytes(
                frame[2..10]
                    .try_into()
                    .map_err(|_| DistError::FragmentReassembly(String::from("bad seq_id")))?,
            );
            let frag_id = u64::from_be_bytes(
                frame[10..18]
                    .try_into()
                    .map_err(|_| DistError::FragmentReassembly(String::from("bad frag_id")))?,
            );
            let chunk = &frame[18..];
            if let Some((full_bytes, table)) = fragments.append_cont(seq_id, frag_id, chunk)? {
                let msg = decode_control_and_payload(&full_bytes, limits, &table)?;
                return Ok(Some(msg));
            }
            Ok(None)
        }
        other => Err(EtfError::UnknownTag(other).into()),
    }
}

fn decode_control_and_payload(
    body: &[u8],
    limits: &EtfLimits,
    table: &DistAtomTable,
) -> Result<DistMessage, EtfError> {
    let (control, n1) = decode_term_body(body, limits, Some(table))?;
    let rest = &body[n1..];
    let payload = if rest.is_empty() {
        None
    } else {
        let (p, n2) = decode_term_body(rest, limits, Some(table))?;
        if n2 != rest.len() {
            return Err(EtfError::TrailingBytes(rest.len() - n2));
        }
        Some(p)
    };
    DistMessage::decode(control, payload)
}

async fn write_frame_bounded(
    writer: &mut tokio::io::WriteHalf<DistStream>,
    stop_rx: &mut watch::Receiver<bool>,
    timeout: Duration,
    len_prefix: [u8; 4],
    body: &[u8],
) -> bool {
    let write_op = async {
        writer.write_all(&len_prefix).await?;
        if !body.is_empty() {
            writer.write_all(body).await?;
        }
        writer.flush().await
    };
    tokio::select! {
        biased;
        _ = stop_rx.changed() => false,
        res = tokio::time::timeout(timeout, write_op) => matches!(res, Ok(Ok(()))),
    }
}

async fn run_peer_writer(
    inner: Arc<NodeInner>,
    session: Arc<PeerSession>,
    mut writer: tokio::io::WriteHalf<DistStream>,
    mut outbound_rx: mpsc::Receiver<DistMessage>,
    mut stop_rx: watch::Receiver<bool>,
) {
    let mut outbound_cache = AtomCache::new();
    let mut frag_seq: u64 = 1;
    let use_dist_hdr = (session.info.negotiated_flags & DFLAG_DIST_HDR_ATOM_CACHE) != 0;
    let use_fragments = (session.info.negotiated_flags & DFLAG_FRAGMENTS) != 0;
    let fragment_size = inner.config.fragment_size;
    let write_timeout = inner.config.net_ticktime;

    let mut tick_timer = tokio::time::interval(inner.config.tick_interval);
    tick_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tick_timer.tick().await;

    loop {
        if *stop_rx.borrow() {
            break;
        }
        // Note: NOT `biased;` between `outbound_rx` and `tick_timer` so steady traffic never starves ticks!
        tokio::select! {
            _ = stop_rx.changed() => {
                if *stop_rx.borrow() {
                    break;
                }
            }
            maybe_msg = outbound_rx.recv() => {
                let Some(msg) = maybe_msg else {
                    break;
                };
                let (ctrl, payload) = msg.encode(session.info.negotiated_flags);
                let frames_res = if use_dist_hdr {
                    let threshold = if use_fragments { fragment_size } else { usize::MAX };
                    let seq = frag_seq;
                    frag_seq = frag_seq.wrapping_add(1).max(1);
                    encode_dist_frames_fragmented(&ctrl, payload.as_ref(), &mut outbound_cache, seq, threshold)
                } else {
                    encode_pass_through_frame(&ctrl, payload.as_ref()).map(|f| vec![f])
                };
                // Because `encode_dist_parts` encodes body BEFORE mutating `outbound_cache`,
                // skipping an unencodable single message keeps the peer session and cache 100% intact!
                let Ok(frames) = frames_res else {
                    continue;
                };

                let mut failed = false;
                for frame in frames {
                    let Ok(len) = u32::try_from(frame.len()) else {
                        failed = true;
                        break;
                    };
                    if !write_frame_bounded(&mut writer, &mut stop_rx, write_timeout, len.to_be_bytes(), &frame).await {
                        failed = true;
                        break;
                    }
                }
                if failed {
                    break;
                }
            }
            _ = tick_timer.tick() => {
                if !write_frame_bounded(&mut writer, &mut stop_rx, write_timeout, 0u32.to_be_bytes(), &[]).await {
                    break;
                }
            }
        }
    }

    let _ = tokio::time::timeout(Duration::from_millis(200), writer.shutdown()).await;
    inner.cleanup_session(&session);
}

// ============================================================================
// Public `ErlangNode` Handle (Zero Global Singletons!)
// ============================================================================

struct NodeDropGuard(Arc<NodeInner>);

impl Drop for NodeDropGuard {
    fn drop(&mut self) {
        self.0.trigger_shutdown(false);
    }
}

/// Live Erlang/OTP Distribution v6 node handle (`Clone + Send + Sync`).
///
/// Automatically stops listening, unregisters from EPMD, and closes all peer
/// sessions when `.shutdown().await` is called OR when the final clone drops.
#[derive(Clone)]
pub struct ErlangNode {
    inner: Arc<NodeInner>,
    _drop_guard: Arc<NodeDropGuard>,
}

impl ErlangNode {
    /// Starts an [`ErlangNode`] with a custom synchronous wire-order [`DistHandler`].
    ///
    /// # Errors
    ///
    /// Returns [`DistError`] if the node name, TLS config, TCP bind, or EPMD registration fails.
    pub async fn start(
        config: DistConfig,
        handler: Arc<dyn DistHandler>,
    ) -> Result<Self, DistError> {
        Self::start_with_ready_hook(config, handler, |_| {}).await
    }

    /// Starts an [`ErlangNode`], invoking `on_ready(&node)` strictly **before** the
    /// TCP/TLS accept loop begins accepting inbound connections (eliminating
    /// startup races for wrapper bridges like `taozi-erlang`).
    ///
    /// # Errors
    ///
    /// Returns [`DistError`] if the node name, TLS config, TCP bind, or EPMD registration fails.
    pub async fn start_with_ready_hook<F>(
        config: DistConfig,
        handler: Arc<dyn DistHandler>,
        on_ready: F,
    ) -> Result<Self, DistError>
    where
        F: FnOnce(&Self),
    {
        let (short_name, _host) = split_node_name(&config.node_name)?;
        let short_owned = short_name.to_owned();

        let tls = match &config.tls {
            Some(cfg) => {
                let (acceptor, connector, server_name) = cfg.build_endpoints()?;
                Some(TlsEndpoints {
                    acceptor,
                    connector,
                    server_name,
                })
            }
            None => None,
        };

        let listener = TcpListener::bind(config.listen_addr).await?;
        let local_addr = listener.local_addr()?;

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let flags = default_local_flags(config.hidden);

        // Register with EPMD BEFORE constructing the single `NodeInner` (eliminates double inner / lost offline!).
        let offline_target: Arc<OnceLock<Weak<NodeInner>>> = Arc::new(OnceLock::new());
        let (creation, epmd_reg) = match &config.directory {
            NodeDirectory::Static { local_creation, .. } => ((*local_creation).max(1), None),
            NodeDirectory::Epmd {
                local_epmd_addr,
                timeout,
                ..
            } => {
                let target_cb = Arc::clone(&offline_target);
                let reg = epmd_register_alive2(
                    *local_epmd_addr,
                    &short_owned,
                    local_addr.port(),
                    config.hidden,
                    *timeout,
                    move || {
                        if let Some(w) = target_cb.get()
                            && let Some(strong) = w.upgrade()
                        {
                            strong.trigger_shutdown(true);
                        }
                    },
                )
                .await?;
                (reg.creation(), Some(reg))
            }
        };

        let offline_rx = epmd_reg.as_ref().map(EpmdRegistration::subscribe_offline);
        let max_handshakes = config.max_concurrent_handshakes.max(1);

        let inner = Arc::new(NodeInner {
            config: config.clone(),
            identity: LocalIdentity {
                node_name: config.node_name,
                cookie: config.cookie,
                creation: creation.max(1),
                flags,
            },
            local_addr,
            handler,
            tls,
            epmd_reg: Mutex::new(epmd_reg),
            peer_table: Mutex::new(PeerTable {
                shutting_down: false,
                peers: HashMap::new(),
                pending_outbound: HashMap::new(),
            }),
            dial_locks: Mutex::new(HashMap::new()),
            handshake_permits: Arc::new(Semaphore::new(max_handshakes)),
            peer_connected_notify: Notify::new(),
            pending_calls: Mutex::new(HashMap::new()),
            next_session_id: AtomicU64::new(1),
            next_dial_id: AtomicU64::new(1),
            next_pid_id: AtomicU32::new(10),
            next_ref_seq: AtomicU64::new(1),
            next_unlink_id: AtomicU64::new(1),
            shutting_down: AtomicBool::new(false),
            shutdown_tx,
        });

        let _ = offline_target.set(Arc::downgrade(&inner));

        // Immediately check if EPMD ALREADY disconnected during `NodeInner` construction!
        if let Some(mut rx) = offline_rx
            && *rx.borrow_and_update()
        {
            inner.trigger_shutdown(true);
            return Err(DistError::Epmd(String::from(
                "EPMD disconnected immediately after ALIVE2 registration",
            )));
        }

        let drop_guard = Arc::new(NodeDropGuard(Arc::clone(&inner)));
        let node = Self {
            inner: Arc::clone(&inner),
            _drop_guard: drop_guard,
        };

        // Invoke caller's pre-accept ready hook BEFORE spawning `run_accept_loop`!
        on_ready(&node);

        let weak_accept = Arc::downgrade(&inner);
        tokio::spawn(async move {
            run_accept_loop(weak_accept, listener, shutdown_rx).await;
        });

        Ok(node)
    }

    /// Starts an [`ErlangNode`] returning `(ErlangNode, UnboundedReceiver<DistEvent>)`.
    ///
    /// # Errors
    ///
    /// Returns [`DistError`] if node startup fails.
    pub async fn start_with_channel(
        config: DistConfig,
    ) -> Result<(Self, mpsc::UnboundedReceiver<DistEvent>), DistError> {
        let (handler, rx) = ChannelDistHandler::channel();
        let node = Self::start(config, Arc::new(handler)).await?;
        Ok((node, rx))
    }

    /// Local Erlang node name (`"name@host"`).
    #[inline]
    pub fn node_name(&self) -> &str {
        &self.inner.identity.node_name
    }

    /// Local 32-bit `Creation` (assigned by EPMD `ALIVE2_X_RESP` or static config).
    #[inline]
    pub fn creation(&self) -> u32 {
        self.inner.identity.creation
    }

    /// Local bound TCP listening address (useful when bound to port `0`).
    #[inline]
    pub fn local_addr(&self) -> SocketAddr {
        self.inner.local_addr
    }

    /// Allocates a unique local [`ErlPid`] belonging to this node incarnation.
    pub fn alloc_pid(&self) -> ErlPid {
        self.inner.alloc_pid()
    }

    /// Allocates a unique 5-word [`ErlRef`] belonging to this node incarnation.
    pub fn alloc_ref(&self) -> ErlRef {
        self.inner.alloc_ref()
    }

    /// Returns `true` if the node has shut down or gone offline (e.g. EPMD lost).
    #[inline]
    pub fn is_shutdown(&self) -> bool {
        self.inner.shutting_down.load(Ordering::Acquire)
    }

    /// Returns currently connected peer node names.
    pub fn connected_peers(&self) -> Vec<String> {
        let guard = self
            .inner
            .peer_table
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.peers.keys().cloned().collect()
    }

    /// Connects to a remote Erlang node (idempotent; handles simultaneous dial tie-breaking).
    ///
    /// # Errors
    ///
    /// Returns [`DistError`] on resolution, TCP/TLS connect, or handshake failure.
    pub async fn connect(&self, peer_node: &str) -> Result<PeerHandshakeInfo, DistError> {
        let sess = self.get_or_connect(peer_node).await?;
        Ok(sess.info.clone())
    }

    /// Explicitly disconnects a peer session (returns `true` if an active peer was closed).
    pub fn disconnect_peer(&self, peer_node: &str) -> bool {
        if let Some(sess) = self.inner.get_peer(peer_node) {
            self.inner.cleanup_session(&sess);
            true
        } else {
            false
        }
    }

    /// Pings a remote BEAM node's `net_kernel` (`net_adm:ping/1` equivalent), returning `true` on `yes`.
    ///
    /// # Errors
    ///
    /// Returns [`DistError`] if connection or `is_auth` RPC fails or times out.
    pub async fn ping(&self, peer_node: &str, timeout: Duration) -> Result<bool, DistError> {
        let req = Term::Tuple(vec![
            Term::atom("is_auth"),
            Term::atom(self.node_name().to_owned()),
        ]);
        let reply = self
            .gen_call(
                peer_node,
                GenTarget::Registered(String::from("net_kernel")),
                req,
                timeout,
            )
            .await?;
        Ok(reply.as_atom() == Some("yes"))
    }

    /// Enqueues a raw [`DistMessage`] to an already-connected peer (non-blocking, strict wire order).
    ///
    /// # Errors
    ///
    /// Returns [`DistError::ShuttingDown`] or [`DistError::PeerDisconnected`].
    pub fn try_send_connected(&self, peer_node: &str, msg: DistMessage) -> Result<(), DistError> {
        if self.is_shutdown() {
            return Err(DistError::ShuttingDown);
        }
        let sess = self
            .inner
            .get_peer(peer_node)
            .ok_or_else(|| DistError::PeerDisconnected(peer_node.to_owned()))?;
        sess.try_enqueue(&self.inner, msg)
    }

    /// Replies to an inbound `$gen_call` on an already-connected peer (non-blocking, strict wire order).
    ///
    /// Automatically uses OTP 24+ `ALIAS_SEND` (`33`) when `tag` carries `[alias | Ref]`
    /// and the peer negotiated `DFLAG_ALIAS`, otherwise falls back to `SEND_SENDER` (`22`).
    ///
    /// # Errors
    ///
    /// Returns [`DistError::ShuttingDown`] or [`DistError::PeerDisconnected`].
    pub fn try_reply_gen_call(
        &self,
        peer_node: &str,
        from_pid: ErlPid,
        caller_pid: ErlPid,
        tag: &Term,
        reply: Term,
    ) -> Result<(), DistError> {
        if self.is_shutdown() {
            return Err(DistError::ShuttingDown);
        }
        let sess = self
            .inner
            .get_peer(peer_node)
            .ok_or_else(|| DistError::PeerDisconnected(peer_node.to_owned()))?;
        enqueue_gen_reply(&self.inner, &sess, from_pid, caller_pid, tag, reply);
        Ok(())
    }

    /// Sends a message to a remote [`ErlPid`] (`SEND_SENDER` / `SEND`), dialing if needed.
    ///
    /// # Errors
    ///
    /// Returns [`DistError`] if connecting or enqueueing fails.
    pub async fn send_pid(
        &self,
        from: Option<ErlPid>,
        to: ErlPid,
        payload: Term,
    ) -> Result<(), DistError> {
        let sess = self.get_or_connect(&to.node).await?;
        sess.try_enqueue(&self.inner, DistMessage::Send { from, to, payload })
    }

    /// Sends a message to a registered process name on `peer_node` (`REG_SEND`).
    ///
    /// # Errors
    ///
    /// Returns [`DistError`] if connecting or enqueueing fails.
    pub async fn send_reg(
        &self,
        from: ErlPid,
        peer_node: &str,
        reg_name: impl Into<String>,
        payload: Term,
    ) -> Result<(), DistError> {
        let sess = self.get_or_connect(peer_node).await?;
        sess.try_enqueue(
            &self.inner,
            DistMessage::RegSend {
                from,
                to_name: reg_name.into(),
                payload,
            },
        )
    }

    /// Sends a message directly to an OTP 24+ alias reference (`ALIAS_SEND`).
    ///
    /// # Errors
    ///
    /// Returns [`DistError`] if connecting or enqueueing fails.
    pub async fn send_alias(
        &self,
        from: ErlPid,
        alias: ErlRef,
        payload: Term,
    ) -> Result<(), DistError> {
        let sess = self.get_or_connect(&alias.node).await?;
        sess.try_enqueue(
            &self.inner,
            DistMessage::AliasSend {
                from,
                alias,
                payload,
            },
        )
    }

    /// Sends an OTP `gen_server:cast` (`{'$gen_cast', request}`) to a remote process.
    ///
    /// # Errors
    ///
    /// Returns [`DistError`] if connecting or enqueueing fails.
    pub async fn gen_cast(
        &self,
        peer_node: &str,
        target: GenTarget,
        request: Term,
    ) -> Result<(), DistError> {
        let from = self.alloc_pid();
        let envelope = Term::Tuple(vec![Term::atom("$gen_cast"), request]);
        match target {
            GenTarget::Registered(name) => self.send_reg(from, peer_node, name, envelope).await,
            GenTarget::Pid(pid) => self.send_pid(Some(from), pid, envelope).await,
        }
    }

    /// Performs a full OTP `gen_server:call` (`{'$gen_call', {CallerPid, [alias | Ref]}, request}`)
    /// with automatic `MONITOR_P` crash/noproc detection and leak-free `DEMONITOR_P` teardown
    /// (even on timeout or future cancellation!).
    ///
    /// # Errors
    ///
    /// Returns [`DistError`] if connecting fails, target exits, peer disconnects, or timeout expires.
    pub async fn gen_call(
        &self,
        peer_node: &str,
        target: GenTarget,
        request: Term,
        timeout: Duration,
    ) -> Result<Term, DistError> {
        let sess = self.get_or_connect(peer_node).await?;
        let caller_pid = self.alloc_pid();
        let call_ref = self.alloc_ref();

        let (tx, rx) = oneshot::channel();
        {
            let mut guard = self
                .inner
                .pending_calls
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.insert(
                call_ref.clone(),
                PendingCall {
                    session_id: sess.id,
                    peer_node: sess.info.node_name.clone(),
                    caller_pid: caller_pid.clone(),
                    tx,
                },
            );
        }

        let proc_target = target.to_proc_target();
        let mut call_guard = PendingCallGuard {
            inner: &self.inner,
            key: call_ref.clone(),
            demonitor: None,
        };

        // Monitor target before sending call (matches OTP `gen:do_call/4`!).
        sess.try_enqueue(
            &self.inner,
            DistMessage::MonitorP {
                from: caller_pid.clone(),
                to_proc: proc_target.clone(),
                monitor_ref: call_ref.clone(),
            },
        )?;
        // Arm automatic `DEMONITOR_P` on drop (covers timeout AND caller cancellation!).
        call_guard.demonitor = Some((Arc::clone(&sess), caller_pid.clone(), proc_target.clone()));

        let tag = if (sess.info.negotiated_flags & DFLAG_ALIAS) != 0 {
            Term::ImproperList {
                elements: vec![Term::atom("alias")],
                tail: Box::new(Term::Reference(call_ref.clone())),
            }
        } else {
            Term::Reference(call_ref.clone())
        };

        let envelope = Term::Tuple(vec![
            Term::atom("$gen_call"),
            Term::Tuple(vec![Term::Pid(caller_pid.clone()), tag]),
            request,
        ]);

        let send_msg = match target {
            GenTarget::Registered(name) => DistMessage::RegSend {
                from: caller_pid.clone(),
                to_name: name,
                payload: envelope,
            },
            GenTarget::Pid(pid) => DistMessage::Send {
                from: Some(caller_pid.clone()),
                to: pid,
                payload: envelope,
            },
        };
        sess.try_enqueue(&self.inner, send_msg)?;

        let result = tokio::time::timeout(timeout, rx)
            .await
            .map_err(|_| DistError::Timeout)?
            .map_err(|_| DistError::PeerDisconnected(sess.info.node_name.clone()))?;

        if result.is_err() {
            // `MonitorPExit` or peer disconnect already terminated the monitor on BEAM.
            call_guard.disarm_demonitor();
        }
        // Dropping `call_guard` sends `DEMONITOR_P` on Ok reply cleanly!
        result
    }

    /// Sends `MONITOR_P` (`19`) from `from` targeting `to_proc` on `peer_node`.
    ///
    /// # Errors
    ///
    /// Returns [`DistError`] if connecting or sending fails.
    pub async fn monitor(
        &self,
        peer_node: &str,
        from: ErlPid,
        to_proc: ProcTarget,
    ) -> Result<ErlRef, DistError> {
        let sess = self.get_or_connect(peer_node).await?;
        let mref = self.alloc_ref();
        sess.try_enqueue(
            &self.inner,
            DistMessage::MonitorP {
                from,
                to_proc,
                monitor_ref: mref.clone(),
            },
        )?;
        Ok(mref)
    }

    /// Sends `DEMONITOR_P` (`20`) to `peer_node`.
    ///
    /// # Errors
    ///
    /// Returns [`DistError`] if connecting or sending fails.
    pub async fn demonitor(
        &self,
        peer_node: &str,
        from: ErlPid,
        to_proc: ProcTarget,
        monitor_ref: ErlRef,
    ) -> Result<(), DistError> {
        let sess = self.get_or_connect(peer_node).await?;
        sess.try_enqueue(
            &self.inner,
            DistMessage::DemonitorP {
                from,
                to_proc,
                monitor_ref,
            },
        )
    }

    /// Sends `MONITOR_P_EXIT` / `PAYLOAD_MONITOR_P_EXIT` (`21`/`28`) on an active peer.
    ///
    /// # Errors
    ///
    /// Returns [`DistError::ShuttingDown`] or [`DistError::PeerDisconnected`].
    pub fn try_send_monitor_exit(
        &self,
        peer_node: &str,
        from_proc: ProcTarget,
        to_pid: ErlPid,
        monitor_ref: ErlRef,
        reason: Term,
    ) -> Result<(), DistError> {
        self.try_send_connected(
            peer_node,
            DistMessage::MonitorPExit {
                from_proc,
                to_pid,
                monitor_ref,
                reason,
            },
        )
    }

    /// Sends `LINK` (`1`) from `from` to remote `to`.
    ///
    /// # Errors
    ///
    /// Returns [`DistError`] if connecting or sending fails.
    pub async fn link(&self, from: ErlPid, to: ErlPid) -> Result<(), DistError> {
        let sess = self.get_or_connect(&to.node).await?;
        sess.try_enqueue(&self.inner, DistMessage::Link { from, to })
    }

    /// Sends OTP 23+ `UNLINK_ID` (`35`) (or legacy `UNLINK` `4`) from `from` to remote `to`.
    ///
    /// # Errors
    ///
    /// Returns [`DistError`] if connecting or sending fails.
    pub async fn unlink(&self, from: ErlPid, to: ErlPid) -> Result<u64, DistError> {
        let sess = self.get_or_connect(&to.node).await?;
        let id = self.inner.next_unlink_id();
        sess.try_enqueue(&self.inner, DistMessage::UnlinkId { id, from, to })?;
        Ok(id)
    }

    /// Sends `EXIT` / `PAYLOAD_EXIT` (`3`/`24`) on an active peer.
    ///
    /// # Errors
    ///
    /// Returns [`DistError::ShuttingDown`] or [`DistError::PeerDisconnected`].
    pub fn try_send_exit(
        &self,
        peer_node: &str,
        from: ErlPid,
        to: ErlPid,
        reason: Term,
    ) -> Result<(), DistError> {
        self.try_send_connected(peer_node, DistMessage::Exit { from, to, reason })
    }

    /// Shuts down the listener, unregisters from EPMD, and disconnects all peers.
    pub async fn shutdown(&self) {
        self.inner.trigger_shutdown(false);
        tokio::task::yield_now().await;
    }

    #[allow(clippy::too_many_lines)]
    async fn get_or_connect(&self, peer_node: &str) -> Result<Arc<PeerSession>, DistError> {
        if self.is_shutdown() {
            return Err(DistError::ShuttingDown);
        }
        if let Some(sess) = self.inner.get_peer(peer_node) {
            return Ok(sess);
        }

        let dial_lock = self.inner.dial_lock_for(peer_node);
        let _guard = dial_lock.lock().await;
        if let Some(sess) = self.inner.get_peer(peer_node) {
            return Ok(sess);
        }
        if self.is_shutdown() {
            return Err(DistError::ShuttingDown);
        }

        let addr = self.inner.config.directory.resolve_peer(peer_node).await?;

        // Atomically register pending outbound dial + cancellation channel!
        let dial_id = self.inner.next_dial_id.fetch_add(1, Ordering::Relaxed);
        let (cancel_tx, mut cancel_rx) = watch::channel(false);
        {
            let mut table = self
                .inner
                .peer_table
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if table.shutting_down {
                return Err(DistError::ShuttingDown);
            }
            if let Some(existing) = table.peers.get(peer_node) {
                return Ok(Arc::clone(existing));
            }
            table
                .pending_outbound
                .insert(peer_node.to_owned(), (dial_id, cancel_tx));
        }
        let _dial_guard = PendingDialGuard {
            inner: &self.inner,
            peer: peer_node.to_owned(),
            dial_id,
        };

        let timeout = self.inner.config.connect_timeout;
        let dial_op = async {
            let tcp = TcpStream::connect(addr).await?;
            let _ = tcp.set_nodelay(true);
            let mut stream = if let Some(ref tls) = self.inner.tls {
                let tls_stream = tls
                    .connector
                    .connect(tls.server_name.clone(), tcp)
                    .await
                    .map_err(|e| DistError::Tls(format!("outbound inet_tls connect: {e}")))?;
                DistStream::TlsClient(Box::new(tls_stream))
            } else {
                DistStream::Tcp(tcp)
            };
            let mode = self.inner.frame_mode();
            let info =
                handshake_outbound(&mut stream, &self.inner.identity, mode, Some(peer_node))
                    .await?;
            Ok::<(PeerHandshakeInfo, DistStream), DistError>((info, stream))
        };

        let hs_res = tokio::select! {
            biased;
            _ = cancel_rx.changed() => Err(DistError::TieBreakLost),
            res = tokio::time::timeout(timeout, dial_op) => {
                match res {
                    Ok(inner_res) => inner_res,
                    Err(_) => Err(DistError::Timeout),
                }
            }
        };

        match hs_res {
            Ok((info, stream)) => self
                .inner
                .install_session(&info, stream)
                .ok_or(DistError::ShuttingDown),
            Err(DistError::TieBreakLost) => {
                // Lost simultaneous dial -> wait with lost-wakeup-free `enable()` for winning inbound!
                let deadline = Instant::now() + timeout;
                loop {
                    let notified = self.inner.peer_connected_notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if let Some(sess) = self.inner.get_peer(peer_node) {
                        return Ok(sess);
                    }
                    if self.is_shutdown() {
                        return Err(DistError::ShuttingDown);
                    }
                    let rem = deadline.saturating_duration_since(Instant::now());
                    if rem.is_zero() {
                        return Err(DistError::TieBreakLost);
                    }
                    let _ = tokio::time::timeout(rem, notified).await;
                }
            }
            Err(e) => Err(e),
        }
    }
}

async fn run_accept_loop(
    weak_inner: Weak<NodeInner>,
    listener: TcpListener,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    loop {
        let accepted = tokio::select! {
            biased;
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    return;
                }
                continue;
            }
            res = listener.accept() => res,
        };
        let Ok((tcp, _)) = accepted else {
            return;
        };
        let Some(inner) = weak_inner.upgrade() else {
            return;
        };
        if inner.shutting_down.load(Ordering::Acquire) {
            return;
        }
        // Bound concurrent unauthenticated handshakes to mitigate connection-flood DoS.
        let Ok(permit) = Arc::clone(&inner.handshake_permits).try_acquire_owned() else {
            drop(tcp);
            continue;
        };
        tokio::spawn(async move {
            let _permit = permit;
            let _ = tcp.set_nodelay(true);
            let timeout = inner.config.connect_timeout;
            let mut stream = if let Some(ref tls) = inner.tls {
                let Ok(Ok(tls_stream)) =
                    tokio::time::timeout(timeout, tls.acceptor.accept(tcp)).await
                else {
                    return;
                };
                DistStream::TlsServer(Box::new(tls_stream))
            } else {
                DistStream::Tcp(tcp)
            };

            let mode = inner.frame_mode();
            let local_name = inner.identity.node_name.clone();
            let inner_dec = Arc::clone(&inner);
            let hs = tokio::time::timeout(
                timeout,
                handshake_inbound(&mut stream, &inner.identity, mode, move |peer_name| {
                    let mut table = inner_dec
                        .peer_table
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if table.shutting_down {
                        return InboundAcceptDecision::NotAllowed;
                    }
                    if let Some((_, cancel_tx)) = table.pending_outbound.get(peer_name) {
                        let decision = simultaneous_tie_break(&local_name, peer_name);
                        if decision == InboundAcceptDecision::OkSimultaneous {
                            // Cancel our losing outbound dial immediately so both don't collide!
                            let _ = cancel_tx.send(true);
                            table.pending_outbound.remove(peer_name);
                        }
                        return decision;
                    }
                    if table.peers.contains_key(peer_name) {
                        InboundAcceptDecision::Alive
                    } else {
                        InboundAcceptDecision::Ok
                    }
                }),
            )
            .await;

            if let Ok(Ok(info)) = hs {
                let _ = inner.install_session(&info, stream);
            }
        });
    }
}
