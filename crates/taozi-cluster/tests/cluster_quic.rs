#![forbid(unsafe_code)]

//! Comprehensive Phase 5 (`C1.1`) integration tests for `taozi-cluster`:
//! - mTLS 1.3 enforcement (valid mutual certs, untrusted CA rejection, wrong ALPN rejection)
//! - Tier A (`Shared`) <-> Tier B (`Pinned` `!Send` holding `Rc<RefCell<...>>`) cross-node
//!   `send`, `call`, `call_fallible`, `call_async`, `call_local_async`, remote `ctx.sender()`
//! - Strict per-target causal FIFO ordering across `Streams 1..=K`
//! - Non-blocking inbox admission (`MailboxFull` without HOL-blocking sibling actor on same stream)
//! - `CancelFrame` exact watermark tombstones (in-flight timeout/drop + cancel-before-arrival!)
//! - Transparent cross-node `Monitor` / `Demonitor` / `Link` / `Unlink` / `TrapExit` + `NodeUnreachable`
//! - Simultaneous bidirectional dial tie-breaking & peer reboot (`boot_id`) recovery

use std::cell::RefCell;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use taozi::prelude::*;
use taozi_cluster::{
    ClusterActor, ClusterCallError, ClusterConfig, ClusterNode, ClusterRawCallError, CodecRegistry,
    ErasedWireHandler, InboundCallAdmit, StaticDirectory, WireReplyOutcome,
};
#[cfg(feature = "test-pki")]
use taozi_cluster::TestClusterPki;
use tokio::sync::Notify;

#[cfg(not(feature = "test-pki"))]
struct TestClusterPki {
    ca_cert: rcgen::Certificate,
    ca_key: rcgen::KeyPair,
}

#[cfg(not(feature = "test-pki"))]
impl TestClusterPki {
    fn generate(ca_common_name: &str) -> Result<Self, taozi_cluster::ClusterError> {
        let mut params = rcgen::CertificateParams::new(Vec::new())
            .map_err(|e| taozi_cluster::ClusterError::Tls(format!("CA params error: {e}")))?;
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, ca_common_name);
        params.key_usages = vec![
            rcgen::KeyUsagePurpose::KeyCertSign,
            rcgen::KeyUsagePurpose::CrlSign,
            rcgen::KeyUsagePurpose::DigitalSignature,
        ];
        let ca_key = rcgen::KeyPair::generate()
            .map_err(|e| taozi_cluster::ClusterError::Tls(format!("CA keygen error: {e}")))?;
        let ca_cert = params
            .self_signed(&ca_key)
            .map_err(|e| taozi_cluster::ClusterError::Tls(format!("CA self-sign error: {e}")))?;
        Ok(Self { ca_cert, ca_key })
    }

    fn ca_der(&self) -> Vec<u8> {
        self.ca_cert.der().to_vec()
    }

    fn issue_node(
        &self,
        node_name: &str,
    ) -> Result<taozi_cluster::ClusterTlsConfig, taozi_cluster::ClusterError> {
        let mut sans = vec![
            String::from(taozi_cluster::tls::DEFAULT_CLUSTER_SERVER_NAME),
            String::from("localhost"),
        ];
        if node_name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '.'))
            && !node_name.is_empty()
            && !node_name.starts_with('-')
            && !node_name.ends_with('-')
        {
            sans.push(node_name.to_owned());
        }
        let mut params = rcgen::CertificateParams::new(sans)
            .map_err(|e| taozi_cluster::ClusterError::Tls(format!("leaf params error: {e}")))?;
        if let Ok(uri) = rcgen::Ia5String::try_from(format!(
            "{}{node_name}",
            taozi_cluster::tls::NODE_URI_SAN_PREFIX
        )) {
            params.subject_alt_names.push(rcgen::SanType::URI(uri));
        }
        params
            .subject_alt_names
            .push(rcgen::SanType::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST)));
        params
            .subject_alt_names
            .push(rcgen::SanType::IpAddress(IpAddr::V6(
                std::net::Ipv6Addr::LOCALHOST,
            )));
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, node_name);
        params.extended_key_usages = vec![
            rcgen::ExtendedKeyUsagePurpose::ServerAuth,
            rcgen::ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let leaf_key = rcgen::KeyPair::generate()
            .map_err(|e| taozi_cluster::ClusterError::Tls(format!("leaf keygen error: {e}")))?;
        let leaf_cert = params
            .signed_by(&leaf_key, &self.ca_cert, &self.ca_key)
            .map_err(|e| taozi_cluster::ClusterError::Tls(format!("leaf sign error: {e}")))?;
        Ok(taozi_cluster::ClusterTlsConfig::new(
            vec![self.ca_der()],
            vec![leaf_cert.der().to_vec()],
            leaf_key.serialize_der(),
        ))
    }
}

fn localhost_ephemeral() -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[derive(Debug, Clone, PartialEq, Eq, WireSchema, Serialize, Deserialize)]
struct NoLiquidity;

#[derive(Debug, Clone, PartialEq, Eq, WireSchema, Serialize, Deserialize)]
struct BidReceipt {
    seq: u64,
    price: u64,
    seen_sender: Option<String>,
}

/// Tier B (`Pinned`) `!Send` actor holding `Rc<RefCell<...>>`, exposed remotely!
#[derive(Actor)]
#[actor(closed)]
struct PinnedOrderBook {
    bids: Rc<RefCell<Vec<(u64, u64)>>>,
    seq_log: Rc<RefCell<Vec<u64>>>,
    exec_count: Arc<AtomicU64>,
}

#[messages(closed, remote, derive(Serialize, Deserialize))]
impl PinnedOrderBook {
    #[message(remote = "book.place_bid", version = 1)]
    pub fn place_bid(
        &mut self,
        price: u64,
        qty: u64,
        ctx: &mut ActorCtx<'_, Self>,
    ) -> Result<BidReceipt, NoLiquidity> {
        self.exec_count.fetch_add(1, Ordering::AcqRel);
        if qty == 0 {
            return Err(NoLiquidity);
        }
        let mut bids = self.bids.borrow_mut();
        bids.push((price, qty));
        let seen_sender = ctx.sender().map(ToString::to_string);
        Ok(BidReceipt {
            seq: bids.len() as u64,
            price,
            seen_sender,
        })
    }

    #[message(remote = "book.push_seq", version = 1)]
    pub fn push_seq(&mut self, seq: u64) {
        self.seq_log.borrow_mut().push(seq);
    }

    #[message(remote = "book.snapshot_seq", version = 1)]
    pub fn snapshot_seq(&self) -> Vec<u64> {
        self.seq_log.borrow().clone()
    }

    #[message(local_async, remote = "book.local_delayed_depth", version = 1)]
    pub async fn local_delayed_depth(&mut self, delay_ms: u64) -> u64 {
        let bids = Rc::clone(&self.bids);
        if delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
        bids.borrow().len() as u64
    }
}

impl ClusterActor for PinnedOrderBook {
    fn register_messages(reg: &mut CodecRegistry) {
        reg.register_fallible_message::<Self, PlaceBid>()
            .register_message::<Self, PushSeq>()
            .register_message::<Self, SnapshotSeq>()
            .register_local_async_message::<Self, LocalDelayedDepth>();
    }
}

/// Tier A (`Shared`) actor that can deliberately stall an async handler to fill its mailbox.
#[derive(Actor)]
struct SlowOrFastActor {
    gate: Arc<Notify>,
    hits: Arc<AtomicU64>,
}

#[messages(remote, derive(Serialize, Deserialize))]
impl SlowOrFastActor {
    #[message(async, remote = "svc.wait_gate", version = 1)]
    pub async fn wait_gate(&mut self) -> u64 {
        self.gate.notified().await;
        self.hits.fetch_add(1, Ordering::AcqRel) + 1
    }

    #[message(remote = "svc.ping", version = 1)]
    pub fn ping(&mut self, val: u64) -> u64 {
        self.hits.fetch_add(1, Ordering::AcqRel);
        val + 1
    }
}

impl ClusterActor for SlowOrFastActor {
    fn register_messages(reg: &mut CodecRegistry) {
        reg.register_async_message::<Self, WaitGate>()
            .register_message::<Self, Ping>();
    }
}

/// Observation test actor supporting remote `monitor`/`demonitor`/`link`/`unlink`/`trap_exit`.
#[derive(Actor)]
#[actor(fault = &'static str, on_signal = Self::handle_signal)]
struct ObserveActor {
    signals: Arc<Mutex<Vec<Signal>>>,
}

impl ObserveActor {
    #[allow(clippy::unnecessary_wraps)]
    fn handle_signal(
        &mut self,
        sig: Signal,
        _ctx: &mut ActorCtx<'_, Self>,
    ) -> Result<(), &'static str> {
        self.signals.lock().unwrap().push(sig);
        Ok(())
    }
}

#[allow(clippy::unused_self, clippy::needless_pass_by_value)]
#[messages]
impl ObserveActor {
    pub fn watch(&mut self, target: Pid, ctx: &mut ActorCtx<'_, Self>) -> MonitorRef {
        ctx.monitor(&target).expect("monitor quota")
    }

    pub fn unwatch(&mut self, mref: MonitorRef, ctx: &mut ActorCtx<'_, Self>) {
        ctx.demonitor(mref);
    }

    pub fn link_to(&mut self, target: Pid, ctx: &mut ActorCtx<'_, Self>) {
        ctx.link(&target).expect("link quota");
    }

    pub fn unlink_from(&mut self, target: Pid, ctx: &mut ActorCtx<'_, Self>) {
        ctx.unlink(&target);
    }

    pub fn trap(&mut self, enabled: bool, ctx: &mut ActorCtx<'_, Self>) {
        ctx.set_trap_exit(enabled);
    }

    pub fn crash(&mut self, ctx: &mut Context<'_, Self>) -> ReplyOutcome {
        ctx.fail("intentional_remote_crash")
    }

    pub fn alive_check(&self) -> bool {
        true
    }
}

async fn wait_until<F>(timeout: Duration, mut pred: F) -> bool
where
    F: FnMut() -> bool,
{
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if pred() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    pred()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mtls_rejects_untrusted_ca_and_wrong_alpn() {
    let trusted_pki = TestClusterPki::generate("trusted-ca").unwrap();
    let rogue_pki = TestClusterPki::generate("rogue-ca").unwrap();
    let dir = Arc::new(StaticDirectory::new());

    let sys_a = ActorSystem::try_builder("node_a").unwrap().build();
    let node_a = ClusterNode::start(
        sys_a.clone(),
        CodecRegistry::new(),
        Arc::clone(&dir) as Arc<dyn taozi_cluster::ClusterDirectory>,
        ClusterConfig::new(localhost_ephemeral(), trusted_pki.issue_node("node_a").unwrap())
            .with_connect_timeout(Duration::from_secs(2)),
    )
    .await
    .unwrap();

    // 1. Rogue CA client MUST be rejected by server's WebPkiClientVerifier AND client's root store.
    let sys_rogue = ActorSystem::try_builder("node_rogue").unwrap().build();
    let node_rogue = ClusterNode::start(
        sys_rogue.clone(),
        CodecRegistry::new(),
        Arc::clone(&dir) as Arc<dyn taozi_cluster::ClusterDirectory>,
        ClusterConfig::new(localhost_ephemeral(), rogue_pki.issue_node("node_rogue").unwrap())
            .with_connect_timeout(Duration::from_secs(2)),
    )
    .await
    .unwrap();

    assert!(
        node_rogue.connect(sys_a.node_name()).await.is_err(),
        "untrusted CA peer MUST be rejected by mTLS 1.3"
    );

    // 2. Trusted CA client with wrong ALPN MUST also be rejected.
    let sys_alpn = ActorSystem::try_builder("node_alpn").unwrap().build();
    let wrong_alpn_tls = trusted_pki
        .issue_node("node_alpn")
        .unwrap()
        .with_alpn(vec![b"wrong-proto/9".to_vec()]);
    let node_alpn = ClusterNode::start(
        sys_alpn.clone(),
        CodecRegistry::new(),
        Arc::clone(&dir) as Arc<dyn taozi_cluster::ClusterDirectory>,
        ClusterConfig::new(localhost_ephemeral(), wrong_alpn_tls)
            .with_connect_timeout(Duration::from_secs(2)),
    )
    .await
    .unwrap();

    assert!(
        node_alpn.connect(sys_a.node_name()).await.is_err(),
        "mismatched ALPN MUST be rejected"
    );

    node_alpn.shutdown().await.unwrap();
    node_rogue.shutdown().await.unwrap();
    node_a.shutdown().await.unwrap();
    sys_alpn.shutdown(Duration::from_secs(2)).await.unwrap();
    sys_rogue.shutdown(Duration::from_secs(2)).await.unwrap();
    sys_a.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dual_mode_cross_node_rpc_fifo_sender_and_local_async() {
    let pki = TestClusterPki::generate("taozi-ca").unwrap();
    let dir = Arc::new(StaticDirectory::new());

    let sys_a = ActorSystem::try_builder("node_a")
        .unwrap()
        .worker_count(2)
        .build();
    let sys_b = ActorSystem::try_builder("node_b")
        .unwrap()
        .worker_count(2)
        .pinned_shards(2)
        .build();

    let mut reg_b = CodecRegistry::new();
    reg_b.register_actor::<PinnedOrderBook>();

    let node_a = ClusterNode::start(
        sys_a.clone(),
        CodecRegistry::new(),
        Arc::clone(&dir) as Arc<dyn taozi_cluster::ClusterDirectory>,
        ClusterConfig::new(localhost_ephemeral(), pki.issue_node("node_a").unwrap()),
    )
    .await
    .unwrap();

    let node_b = ClusterNode::start(
        sys_b.clone(),
        reg_b,
        Arc::clone(&dir) as Arc<dyn taozi_cluster::ClusterDirectory>,
        ClusterConfig::new(localhost_ephemeral(), pki.issue_node("node_b").unwrap()),
    )
    .await
    .unwrap();

    let exec_count = Arc::new(AtomicU64::new(0));
    let exec_count_c = Arc::clone(&exec_count);
    let book_pid = sys_b
        .spawn_pinned(
            ShardId(1),
            move || PinnedOrderBook {
                bids: Rc::new(RefCell::new(Vec::new())),
                seq_log: Rc::new(RefCell::new(Vec::new())),
                exec_count: Arc::clone(&exec_count_c),
            },
            SpawnOptions::new().with_name("engine/book_btc"),
        )
        .await
        .unwrap();

    let remote_ref = node_a
        .remote_ref::<PinnedOrderBook>("node://node_b/engine/book_btc")
        .unwrap();
    let remote_pid = node_a.remote_pid::<PinnedOrderBook>(book_pid.pid().clone());

    // 1. Fallible sync call with explicit remote sender propagated into `ctx.sender()`.
    let caller_addr = Addr::Ref(Ref::remote(sys_a.node_name().clone(), "client/order_router").unwrap());
    let receipt = node_a
        .call_wire_fallible::<PlaceBid, BidReceipt, NoLiquidity>(
            &Addr::Ref(remote_ref.addr().clone()),
            Some(caller_addr.clone()),
            PlaceBid {
                price: 65_000,
                qty: 2,
            },
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(receipt.seq, 1);
    assert_eq!(receipt.price, 65_000);
    assert_eq!(
        receipt.seen_sender.as_deref(),
        Some("node://node_a/client/order_router")
    );

    // 2. Business rejection returns `ClusterCallError::Rejected(NoLiquidity)` cleanly.
    let rej = remote_pid
        .call_fallible(PlaceBid { price: 1, qty: 0 }, Duration::from_secs(2))
        .await;
    assert!(matches!(rej, Err(ClusterCallError::Rejected(NoLiquidity))));

    // 3. Remote `LocalAsyncMessage` targeting Tier B `!Send` actor holding `Rc<RefCell<...>>`!
    let depth = remote_ref
        .call_local_async(LocalDelayedDepth { delay_ms: 15 }, Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(depth, 1);

    // 4. Strict causal FIFO ordering across `Streams 1..=K` (`sender == None`, `Ref` target).
    for seq in 0u64..200 {
        remote_ref.send(PushSeq { seq }).await.unwrap();
    }
    let snapshot = remote_ref
        .call(SnapshotSeq, Duration::from_secs(2))
        .await
        .unwrap();
    let expected: Vec<u64> = (0u64..200).collect();
    assert_eq!(snapshot, expected, "strict per-target FIFO MUST hold");

    node_a.shutdown().await.unwrap();
    node_b.shutdown().await.unwrap();
    sys_a.shutdown(Duration::from_secs(2)).await.unwrap();
    sys_b.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_blocking_inbox_admission_no_hol_blocking_on_shared_stream() {
    let pki = TestClusterPki::generate("hol-ca").unwrap();
    let dir = Arc::new(StaticDirectory::new());

    let sys_a = ActorSystem::try_builder("hol_a").unwrap().worker_count(2).build();
    let sys_b = ActorSystem::try_builder("hol_b").unwrap().worker_count(2).build();

    let mut reg_b = CodecRegistry::new();
    reg_b.register_actor::<SlowOrFastActor>();

    // Force `inbox_shards = 1` so `slow` and `fast` MUST share the exact same QUIC Inbox stream!
    let node_a = ClusterNode::start(
        sys_a.clone(),
        CodecRegistry::new(),
        Arc::clone(&dir) as Arc<dyn taozi_cluster::ClusterDirectory>,
        ClusterConfig::new(localhost_ephemeral(), pki.issue_node("hol_a").unwrap())
            .with_inbox_shards(1),
    )
    .await
    .unwrap();
    let node_b = ClusterNode::start(
        sys_b.clone(),
        reg_b,
        Arc::clone(&dir) as Arc<dyn taozi_cluster::ClusterDirectory>,
        ClusterConfig::new(localhost_ephemeral(), pki.issue_node("hol_b").unwrap())
            .with_inbox_shards(1),
    )
    .await
    .unwrap();

    let gate = Arc::new(Notify::new());
    let slow_hits = Arc::new(AtomicU64::new(0));
    let fast_hits = Arc::new(AtomicU64::new(0));

    let gate_s = Arc::clone(&gate);
    let hits_s = Arc::clone(&slow_hits);
    let _slow = sys_b
        .spawn(
            move || SlowOrFastActor {
                gate: Arc::clone(&gate_s),
                hits: Arc::clone(&hits_s),
            },
            SpawnOptions::new()
                .with_name("slow")
                .with_mailbox_capacity(1),
        )
        .await
        .unwrap();

    let gate_f = Arc::clone(&gate);
    let hits_f = Arc::clone(&fast_hits);
    let _fast = sys_b
        .spawn(
            move || SlowOrFastActor {
                gate: Arc::clone(&gate_f),
                hits: Arc::clone(&fast_hits),
            },
            SpawnOptions::new().with_name("fast"),
        )
        .await
        .unwrap();
    let _ = hits_f;

    let slow_ref = node_a.remote_ref::<SlowOrFastActor>("node://hol_b/slow").unwrap();
    let fast_ref = node_a.remote_ref::<SlowOrFastActor>("node://hol_b/fast").unwrap();

    // Occupy `slow` in its async handler (`WaitGate`) AND fill its 1-slot business mailbox!
    let slow_ref_bg1 = slow_ref.clone();
    let h1 = tokio::spawn(async move {
        slow_ref_bg1.call_async(WaitGate, Duration::from_secs(5)).await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    let slow_ref_bg2 = slow_ref.clone();
    let h2 = tokio::spawn(async move {
        slow_ref_bg2.call(Ping { val: 1 }, Duration::from_secs(5)).await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;

    // Third call to `slow` MUST immediately reject with `MailboxFull` (non-blocking admission!).
    let full_err = slow_ref
        .call(Ping { val: 2 }, Duration::from_secs(2))
        .await;
    assert!(
        matches!(full_err, Err(ClusterCallError::Send(SendError::MailboxFull(_)))),
        "expected non-blocking MailboxFull, got {full_err:?}"
    );

    // Sibling `fast` on the EXACT SAME single QUIC Inbox stream MUST respond immediately!
    let t0 = Instant::now();
    for i in 0..50 {
        let out = fast_ref
            .call(Ping { val: i }, Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(out, i + 1);
    }
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "healthy sibling actor was HOL-blocked!"
    );

    // Release gate so background `slow` calls complete cleanly.
    gate.notify_waiters();
    assert_eq!(h1.await.unwrap().unwrap(), 1);
    assert_eq!(h2.await.unwrap().unwrap(), 2);

    node_a.shutdown().await.unwrap();
    node_b.shutdown().await.unwrap();
    sys_a.shutdown(Duration::from_secs(2)).await.unwrap();
    sys_b.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_frame_before_arrival_and_bounded_watermark_gc() {
    let pki = TestClusterPki::generate("cancel-ca").unwrap();
    let dir = Arc::new(StaticDirectory::new());

    let sys_a = ActorSystem::try_builder("can_a").unwrap().worker_count(2).build();
    let sys_b = ActorSystem::try_builder("can_b")
        .unwrap()
        .worker_count(2)
        .pinned_shards(1)
        .build();

    let mut reg_b = CodecRegistry::new();
    reg_b.register_actor::<PinnedOrderBook>();
    reg_b.register_actor::<SlowOrFastActor>();

    let node_a = ClusterNode::start(
        sys_a.clone(),
        CodecRegistry::new(),
        Arc::clone(&dir) as Arc<dyn taozi_cluster::ClusterDirectory>,
        ClusterConfig::new(localhost_ephemeral(), pki.issue_node("can_a").unwrap()),
    )
    .await
    .unwrap();
    let node_b = ClusterNode::start(
        sys_b.clone(),
        reg_b,
        Arc::clone(&dir) as Arc<dyn taozi_cluster::ClusterDirectory>,
        ClusterConfig::new(localhost_ephemeral(), pki.issue_node("can_b").unwrap()),
    )
    .await
    .unwrap();

    let exec_count = Arc::new(AtomicU64::new(0));
    let exec_count_c = Arc::clone(&exec_count);
    let _book = sys_b
        .spawn_pinned(
            ShardId(0),
            move || PinnedOrderBook {
                bids: Rc::new(RefCell::new(Vec::new())),
                seq_log: Rc::new(RefCell::new(Vec::new())),
                exec_count: Arc::clone(&exec_count_c),
            },
            SpawnOptions::new().with_name("book"),
        )
        .await
        .unwrap();

    let gate = Arc::new(Notify::new());
    let gate_c = Arc::clone(&gate);
    let _slow = sys_b
        .spawn(
            move || SlowOrFastActor {
                gate: Arc::clone(&gate_c),
                hits: Arc::new(AtomicU64::new(0)),
            },
            SpawnOptions::new().with_name("slow"),
        )
        .await
        .unwrap();

    node_a.connect(sys_b.node_name()).await.unwrap();

    // 1. Cancel-before-arrival: pre-inject CancelFrame for req_id=1 (watermark=1) on Stream 0
    //    BEFORE node_a's very first call allocates req_id=1 on an Inbox stream!
    node_a
        .send_cancel_frame(sys_b.node_name(), 1, 1)
        .await
        .unwrap();
    assert!(
        wait_until(Duration::from_secs(2), || {
            node_b
                .peer_cancel_stats(sys_a.node_name())
                .is_some_and(|s| s.tombstones == 1 && s.watermark == 1)
        })
        .await,
        "receiver should record cancel-before-arrival tombstone for req_id=1"
    );

    // Now node_a issues its first call (allocates req_id=1) -> receiver MUST skip admission
    // completely (`exec_count == 0`) and consume the tombstone!
    let book_ref = node_a.remote_ref::<PinnedOrderBook>("node://can_b/book").unwrap();
    let res1 = book_ref
        .call_fallible(PlaceBid { price: 100, qty: 1 }, Duration::from_millis(80))
        .await;
    assert!(matches!(res1, Err(ClusterCallError::Timeout)));
    assert_eq!(
        exec_count.load(Ordering::Acquire),
        0,
        "pre-canceled req_id=1 MUST NOT execute on target actor"
    );

    // 2. Normal call (req_id=2) succeeds cleanly!
    let ok2 = book_ref
        .call_fallible(PlaceBid { price: 200, qty: 3 }, Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(ok2.seq, 1);
    assert_eq!(exec_count.load(Ordering::Acquire), 1);

    // 3. In-flight call timeout emits CancelFrame with advancing `min_inflight_req_id`,
    //    canceling the local CallHandle and keeping receiver tombstones bounded at 0!
    let slow_ref = node_a.remote_ref::<SlowOrFastActor>("node://can_b/slow").unwrap();
    let res_to = slow_ref
        .call_async(WaitGate, Duration::from_millis(40))
        .await;
    assert!(matches!(res_to, Err(ClusterCallError::Timeout)));

    assert!(
        wait_until(Duration::from_secs(2), || {
            node_b
                .peer_cancel_stats(sys_a.node_name())
                .is_some_and(|s| s.tombstones == 0 && s.inbound_inflight == 0 && s.watermark >= 4)
        })
        .await,
        "watermark GC MUST reclaim all tombstones and cancel in-flight call: {:?}",
        node_b.peer_cancel_stats(sys_a.node_name())
    );

    gate.notify_waiters();
    node_a.shutdown().await.unwrap();
    node_b.shutdown().await.unwrap();
    sys_a.shutdown(Duration::from_secs(2)).await.unwrap();
    sys_b.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[allow(clippy::too_many_lines, clippy::similar_names)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_monitor_demonitor_link_unlink_and_node_unreachable_on_disconnect() {
    let pki = TestClusterPki::generate("obs-ca").unwrap();
    let dir = Arc::new(StaticDirectory::new());

    let sys_a = ActorSystem::try_builder("obs_a").unwrap().worker_count(2).build();
    let sys_b = ActorSystem::try_builder("obs_b")
        .unwrap()
        .worker_count(2)
        .pinned_shards(1)
        .build();

    let node_a = ClusterNode::start(
        sys_a.clone(),
        CodecRegistry::new(),
        Arc::clone(&dir) as Arc<dyn taozi_cluster::ClusterDirectory>,
        ClusterConfig::new(localhost_ephemeral(), pki.issue_node("obs_a").unwrap()),
    )
    .await
    .unwrap();
    let node_b = ClusterNode::start(
        sys_b.clone(),
        CodecRegistry::new(),
        Arc::clone(&dir) as Arc<dyn taozi_cluster::ClusterDirectory>,
        ClusterConfig::new(localhost_ephemeral(), pki.issue_node("obs_b").unwrap()),
    )
    .await
    .unwrap();

    // 1. Remote Monitor across nodes (Shared watcher on A -> Pinned target on B).
    let sigs_a1 = Arc::new(Mutex::new(Vec::new()));
    let sigs_a1_c = Arc::clone(&sigs_a1);
    let watcher_a = sys_a
        .spawn(
            move || ObserveActor {
                signals: Arc::clone(&sigs_a1_c),
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();

    let target_b1 = sys_b
        .spawn_pinned(
            ShardId(0),
            || ObserveActor {
                signals: Arc::new(Mutex::new(Vec::new())),
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();

    let mref1 = watcher_a
        .call(Watch {
            target: target_b1.pid().clone(),
        })
        .await
        .unwrap();

    // Give Stream 0 MonitorReq a brief moment to register before crashing target_b1.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let _ = target_b1.call(Crash).await;

    assert!(
        wait_until(Duration::from_secs(2), || !sigs_a1.lock().unwrap().is_empty()).await,
        "remote watcher MUST receive Signal::Down when remote pinned actor crashes"
    );
    {
        let locked = sigs_a1.lock().unwrap();
        assert_eq!(locked.len(), 1);
        match &locked[0] {
            Signal::Down(d) => {
                assert_eq!(d.monitor_ref, mref1);
                assert_eq!(d.pid, *target_b1.pid());
                assert!(matches!(d.reason, StopReason::Fault(_)));
            }
            other @ Signal::Exit(_) => panic!("expected Down, got {other:?}"),
        }
    }

    // 2. Remote Link + TrapExit + Unlink suppression.
    let sigs_a2 = Arc::new(Mutex::new(Vec::new()));
    let sigs_a2_c = Arc::clone(&sigs_a2);
    let linked_a = sys_a
        .spawn(
            move || ObserveActor {
                signals: Arc::clone(&sigs_a2_c),
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();
    linked_a.call(Trap { enabled: true }).await.unwrap();

    let sigs_b2 = Arc::new(Mutex::new(Vec::new()));
    let sigs_b2_c = Arc::clone(&sigs_b2);
    let linked_b = sys_b
        .spawn(
            move || ObserveActor {
                signals: Arc::clone(&sigs_b2_c),
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();
    linked_b.call(Trap { enabled: true }).await.unwrap();

    linked_a
        .call(LinkTo {
            target: linked_b.pid().clone(),
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Unlink and crash linked_b -> linked_a MUST NOT receive Exit!
    linked_a
        .call(UnlinkFrom {
            target: linked_b.pid().clone(),
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(40)).await;
    let _ = linked_b.call(Crash).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        sigs_a2.lock().unwrap().len(),
        0,
        "unlinked peer MUST NOT receive Exit"
    );

    // 3. QUIC disconnect MUST fire `StopReason::NodeUnreachable` on BOTH active remote
    //    monitors and active remote links!
    let target_b3 = sys_b
        .spawn(
            || ObserveActor {
                signals: Arc::new(Mutex::new(Vec::new())),
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();

    let mref3 = watcher_a
        .call(Watch {
            target: target_b3.pid().clone(),
        })
        .await
        .unwrap();
    linked_a
        .call(LinkTo {
            target: target_b3.pid().clone(),
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    assert!(node_a.disconnect_peer(sys_b.node_name()));

    assert!(
        wait_until(Duration::from_secs(2), || sigs_a1.lock().unwrap().len() >= 2).await,
        "disconnect MUST deliver Down(NodeUnreachable)"
    );
    assert!(
        wait_until(Duration::from_secs(2), || !sigs_a2.lock().unwrap().is_empty()).await,
        "disconnect MUST deliver Exit(NodeUnreachable) to trapped link"
    );
    assert!(matches!(
        &sigs_a1.lock().unwrap()[1],
        Signal::Down(Down {
            monitor_ref,
            reason: StopReason::NodeUnreachable,
            ..
        }) if *monitor_ref == mref3
    ));
    assert!(matches!(
        &sigs_a2.lock().unwrap()[0],
        Signal::Exit(Exit {
            reason: StopReason::NodeUnreachable,
            ..
        })
    ));

    // Also verify `demonitor` cleans up cleanly after reconnect.
    node_a.connect(sys_b.node_name()).await.unwrap();
    let mref4 = watcher_a
        .call(Watch {
            target: target_b3.pid().clone(),
        })
        .await
        .unwrap();
    watcher_a.call(Unwatch { mref: mref4 }).await.unwrap();
    assert!(watcher_a.call(AliveCheck).await.unwrap());

    node_a.shutdown().await.unwrap();
    node_b.shutdown().await.unwrap();
    sys_a.shutdown(Duration::from_secs(2)).await.unwrap();
    sys_b.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn simultaneous_bidirectional_dial_tiebreak_and_custom_raw_codec() {
    struct RawEchoHandler;
    impl ErasedWireHandler for RawEchoHandler {
        fn dispatch_send(
            &self,
            _system: &ActorSystem,
            _target: &Addr,
            _sender: Option<Addr>,
            _payload: &[u8],
        ) -> Result<(), WireReplyOutcome> {
            Ok(())
        }

        fn dispatch_call(
            &self,
            _system: &ActorSystem,
            _target: &Addr,
            _sender: Option<Addr>,
            payload: &[u8],
            _deadline: Option<Instant>,
            _on_complete: Box<dyn FnOnce(WireReplyOutcome) + Send + 'static>,
        ) -> InboundCallAdmit {
            let mut rev = payload.to_vec();
            rev.reverse();
            InboundCallAdmit::Immediate(WireReplyOutcome::Ok(rev))
        }
    }

    let pki = TestClusterPki::generate("tie-ca").unwrap();
    let dir = Arc::new(StaticDirectory::new());

    let sys_a = ActorSystem::try_builder("alpha").unwrap().worker_count(2).build();
    let sys_b = ActorSystem::try_builder("beta").unwrap().worker_count(2).build();

    let mut reg_a = CodecRegistry::new();
    reg_a.register_raw("raw.reverse", 1, Arc::new(RawEchoHandler));
    let mut reg_b = CodecRegistry::new();
    reg_b.register_raw("raw.reverse", 1, Arc::new(RawEchoHandler));

    let node_a = ClusterNode::start(
        sys_a.clone(),
        reg_a,
        Arc::clone(&dir) as Arc<dyn taozi_cluster::ClusterDirectory>,
        ClusterConfig::new(localhost_ephemeral(), pki.issue_node("alpha").unwrap()),
    )
    .await
    .unwrap();
    let node_b = ClusterNode::start(
        sys_b.clone(),
        reg_b,
        Arc::clone(&dir) as Arc<dyn taozi_cluster::ClusterDirectory>,
        ClusterConfig::new(localhost_ephemeral(), pki.issue_node("beta").unwrap()),
    )
    .await
    .unwrap();

    // Simultaneous dial from both sides MUST converge without breaking either direction!
    let (ra, rb) = tokio::join!(
        node_a.connect(sys_b.node_name()),
        node_b.connect(sys_a.node_name())
    );
    ra.unwrap();
    rb.unwrap();

    let target_on_b = Addr::Ref(Ref::remote(sys_b.node_name().clone(), "raw").unwrap());
    let target_on_a = Addr::Ref(Ref::remote(sys_a.node_name().clone(), "raw").unwrap());

    let out_ab = node_a
        .call_raw(
            &target_on_b,
            None,
            "raw.reverse",
            1,
            b"taozi".to_vec(),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(out_ab, b"izoat");

    let out_ba = node_b
        .call_raw(
            &target_on_a,
            None,
            "raw.reverse",
            1,
            b"quic13".to_vec(),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(out_ba, b"31ciuq");

    // Unknown wire message returns `ClusterRawCallError::UnknownMessage`.
    let unk = node_a
        .call_raw(
            &target_on_b,
            None,
            "does.not.exist",
            99,
            vec![],
            Duration::from_secs(2),
        )
        .await;
    assert!(matches!(unk, Err(ClusterRawCallError::UnknownMessage)));

    node_a.shutdown().await.unwrap();
    node_b.shutdown().await.unwrap();
    sys_a.shutdown(Duration::from_secs(2)).await.unwrap();
    sys_b.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[allow(clippy::too_many_lines, clippy::similar_names)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn review_p0_1_and_p0_2_multi_node_monitor_isolation_and_bidirectional_links() {
    let pki = TestClusterPki::generate("p0-obs-ca").unwrap();
    let dir = Arc::new(StaticDirectory::new());

    let sys_a = ActorSystem::try_builder("m_a").unwrap().worker_count(2).build();
    let sys_b = ActorSystem::try_builder("m_b").unwrap().worker_count(2).build();
    let sys_c = ActorSystem::try_builder("m_c").unwrap().worker_count(2).build();

    let node_a = ClusterNode::start(
        sys_a.clone(),
        CodecRegistry::new(),
        Arc::clone(&dir) as Arc<dyn taozi_cluster::ClusterDirectory>,
        ClusterConfig::new(localhost_ephemeral(), pki.issue_node("m_a").unwrap()),
    )
    .await
    .unwrap();
    let node_b = ClusterNode::start(
        sys_b.clone(),
        CodecRegistry::new(),
        Arc::clone(&dir) as Arc<dyn taozi_cluster::ClusterDirectory>,
        ClusterConfig::new(localhost_ephemeral(), pki.issue_node("m_b").unwrap()),
    )
    .await
    .unwrap();
    let node_c = ClusterNode::start(
        sys_c.clone(),
        CodecRegistry::new(),
        Arc::clone(&dir) as Arc<dyn taozi_cluster::ClusterDirectory>,
        ClusterConfig::new(localhost_ephemeral(), pki.issue_node("m_c").unwrap()),
    )
    .await
    .unwrap();

    // P0-1: Node A, Node B, AND a local watcher on Node C ALL allocate their very first
    // `MonitorRef(1)` watching the SAME target on Node C!
    let target_c = sys_c
        .spawn(
            || ObserveActor {
                signals: Arc::new(Mutex::new(Vec::new())),
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();

    let sigs_a = Arc::new(Mutex::new(Vec::new()));
    let sigs_a_c = Arc::clone(&sigs_a);
    let watcher_a = sys_a
        .spawn(
            move || ObserveActor {
                signals: Arc::clone(&sigs_a_c),
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();

    let sigs_b = Arc::new(Mutex::new(Vec::new()));
    let sigs_b_c = Arc::clone(&sigs_b);
    let watcher_b = sys_b
        .spawn(
            move || ObserveActor {
                signals: Arc::clone(&sigs_b_c),
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();

    let sigs_local = Arc::new(Mutex::new(Vec::new()));
    let sigs_local_c = Arc::clone(&sigs_local);
    let watcher_local = sys_c
        .spawn(
            move || ObserveActor {
                signals: Arc::clone(&sigs_local_c),
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();

    let mref_local = watcher_local
        .call(Watch {
            target: target_c.pid().clone(),
        })
        .await
        .unwrap();
    let mref_a = watcher_a
        .call(Watch {
            target: target_c.pid().clone(),
        })
        .await
        .unwrap();
    let mref_b = watcher_b
        .call(Watch {
            target: target_c.pid().clone(),
        })
        .await
        .unwrap();
    assert_eq!(mref_a, mref_b, "both remote nodes independently allocate MonitorRef(1)");

    tokio::time::sleep(Duration::from_millis(60)).await;

    // Node A demonitors its MonitorRef(1) -> MUST NOT cancel Node B's or local's monitor!
    watcher_a.call(Unwatch { mref: mref_a }).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Crash target_c -> BOTH local watcher AND remote watcher_b MUST receive Down!
    let _ = target_c.call(Crash).await;
    assert!(
        wait_until(Duration::from_secs(2), || !sigs_local.lock().unwrap().is_empty()).await,
        "local watcher MUST still receive Down after remote Node A demonitored MonitorRef(1)"
    );
    assert!(
        wait_until(Duration::from_secs(2), || !sigs_b.lock().unwrap().is_empty()).await,
        "remote watcher_b MUST still receive Down after remote Node A demonitored MonitorRef(1)"
    );
    assert!(matches!(
        &sigs_local.lock().unwrap()[0],
        Signal::Down(Down { monitor_ref, .. }) if *monitor_ref == mref_local
    ));
    assert!(matches!(
        &sigs_b.lock().unwrap()[0],
        Signal::Down(Down { monitor_ref, .. }) if *monitor_ref == mref_b
    ));
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(
        sigs_a.lock().unwrap().len(),
        0,
        "demonitored watcher_a MUST NOT receive Down"
    );

    // P0-2: Idempotent duplicate `link` + simultaneous bidirectional `A.link(B)` & `B.link(A)`.
    let link_sigs_a = Arc::new(Mutex::new(Vec::new()));
    let link_sigs_a_c = Arc::clone(&link_sigs_a);
    let actor_a = sys_a
        .spawn(
            move || ObserveActor {
                signals: Arc::clone(&link_sigs_a_c),
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();
    actor_a.call(Trap { enabled: true }).await.unwrap();

    let actor_b = sys_b
        .spawn(
            || ObserveActor {
                signals: Arc::new(Mutex::new(Vec::new())),
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();
    actor_b.call(Trap { enabled: true }).await.unwrap();

    // Link twice from A -> B AND simultaneously from B -> A!
    actor_a
        .call(LinkTo {
            target: actor_b.pid().clone(),
        })
        .await
        .unwrap();
    actor_a
        .call(LinkTo {
            target: actor_b.pid().clone(),
        })
        .await
        .unwrap();
    actor_b
        .call(LinkTo {
            target: actor_a.pid().clone(),
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Crash actor_b -> actor_a MUST still receive Exit!
    let _ = actor_b.call(Crash).await;
    assert!(
        wait_until(Duration::from_secs(2), || !link_sigs_a.lock().unwrap().is_empty()).await,
        "bidirectional/duplicate remote link MUST NOT destroy the active link"
    );

    node_a.shutdown().await.unwrap();
    node_b.shutdown().await.unwrap();
    node_c.shutdown().await.unwrap();
    sys_a.shutdown(Duration::from_secs(2)).await.unwrap();
    sys_b.shutdown(Duration::from_secs(2)).await.unwrap();
    sys_c.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn review_p0_5_6_7_and_p1_1_3_8_11_security_limits_reconnect_and_local_shortcircuit() {
    let pki = TestClusterPki::generate("sec-ca").unwrap();
    let dir = Arc::new(StaticDirectory::new());

    // 1. P1-1: Valid CA cert issued for `"impostor"` claiming `Hello.node_name = "victim"`
    //    MUST be rejected by X.509 certificate identity binding!
    let sys_victim = ActorSystem::try_builder("victim").unwrap().build();
    let sys_srv = ActorSystem::try_builder("srv").unwrap().worker_count(2).build();
    let mut reg_srv = CodecRegistry::new();
    reg_srv.register_actor::<SlowOrFastActor>();

    // Asymmetric inbox shards (P0-6): srv=2, client=32!
    let node_srv = ClusterNode::start(
        sys_srv.clone(),
        reg_srv,
        Arc::clone(&dir) as Arc<dyn taozi_cluster::ClusterDirectory>,
        ClusterConfig::new(localhost_ephemeral(), pki.issue_node("srv").unwrap())
            .with_inbox_shards(2)
            .with_max_frame_bytes(4096)
            .with_connect_timeout(Duration::from_secs(2)),
    )
    .await
    .unwrap();

    let node_impostor = ClusterNode::start(
        sys_victim.clone(),
        CodecRegistry::new(),
        Arc::clone(&dir) as Arc<dyn taozi_cluster::ClusterDirectory>,
        ClusterConfig::new(localhost_ephemeral(), pki.issue_node("impostor").unwrap())
            .with_connect_timeout(Duration::from_secs(2)),
    )
    .await
    .unwrap();

    assert!(
        node_impostor.connect(sys_srv.node_name()).await.is_err(),
        "valid CA cert for `impostor` MUST be rejected when claiming node `victim`"
    );
    node_impostor.shutdown().await.unwrap();
    sys_victim.shutdown(Duration::from_secs(2)).await.unwrap();

    // 2. Legitimate client with 32 inbox shards talking to srv with 2 inbox shards (P0-6).
    let sys_cli = ActorSystem::try_builder("cli").unwrap().worker_count(2).build();
    let mut reg_cli = CodecRegistry::new();
    reg_cli.register_actor::<SlowOrFastActor>();

    let node_cli = ClusterNode::start(
        sys_cli.clone(),
        reg_cli,
        Arc::clone(&dir) as Arc<dyn taozi_cluster::ClusterDirectory>,
        ClusterConfig::new(localhost_ephemeral(), pki.issue_node("cli").unwrap())
            .with_inbox_shards(32)
            .with_max_frame_bytes(4096)
            .with_heartbeat_interval(Duration::ZERO)
            .with_idle_timeout(Duration::from_millis(500)),
    )
    .await
    .unwrap();

    let _srv_actor = sys_srv
        .spawn(
            || SlowOrFastActor {
                gate: Arc::new(Notify::new()),
                hits: Arc::new(AtomicU64::new(0)),
            },
            SpawnOptions::new().with_name("echo"),
        )
        .await
        .unwrap();

    let srv_ref = node_cli
        .remote_ref::<SlowOrFastActor>("node://srv/echo")
        .unwrap();

    // Call with Duration::MAX (P0-5: must not overflow Instant + Duration!).
    assert_eq!(srv_ref.call(Ping { val: 41 }, Duration::MAX).await.unwrap(), 42);

    // Oversized payload > max_frame_bytes (P0-7): returns FrameTooLarge WITHOUT killing session!
    let target_addr = Addr::Ref(srv_ref.addr().clone());
    let too_big = node_cli
        .call_raw(
            &target_addr,
            None,
            "svc.ping",
            1,
            vec![0u8; 8192],
            Duration::from_secs(2),
        )
        .await;
    assert!(
        matches!(
            too_big,
            Err(ClusterRawCallError::Cluster(
                taozi_cluster::ClusterError::Codec(taozi_cluster::WireCodecError::FrameTooLarge { .. })
            ))
        ),
        "expected FrameTooLarge, got {too_big:?}"
    );
    // Healthy session MUST remain intact after rejecting local oversized frame!
    assert_eq!(
        srv_ref.call(Ping { val: 99 }, Duration::from_secs(2)).await.unwrap(),
        100
    );

    // 3. P1-3: Same-direction disconnect + immediate reconnect succeeds cleanly!
    assert!(node_cli.disconnect_peer(sys_srv.node_name()));
    assert_eq!(
        srv_ref.call(Ping { val: 123 }, Duration::from_secs(2)).await.unwrap(),
        124
    );

    // 4. P1-8: Calling a locally-owned target via ClusterNode short-circuits locally!
    let _local_actor = sys_cli
        .spawn(
            || SlowOrFastActor {
                gate: Arc::new(Notify::new()),
                hits: Arc::new(AtomicU64::new(0)),
            },
            SpawnOptions::new().with_name("self_echo"),
        )
        .await
        .unwrap();
    let self_ref = node_cli
        .remote_ref::<SlowOrFastActor>("node://cli/self_echo")
        .unwrap();
    assert_eq!(
        self_ref.call(Ping { val: 7 }, Duration::from_secs(2)).await.unwrap(),
        8
    );

    // 5. P1-11: Dropping `ClusterNode` without explicit `.shutdown().await` tears down cleanly!
    drop(node_cli);
    drop(node_srv);
    tokio::time::sleep(Duration::from_millis(50)).await;
    sys_cli.shutdown(Duration::from_secs(2)).await.unwrap();
    sys_srv.shutdown(Duration::from_secs(2)).await.unwrap();
}
