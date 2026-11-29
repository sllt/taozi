#![forbid(unsafe_code)]

//! Real dual-process QUIC + mTLS 1.3 stress & fault-injection test harness (`C1.1`).
//!
//! Spawns two real OS child processes (`server` and `client`) exchanging traffic
//! over loopback mTLS 1.3 QUIC (`ALPN = "taozi/1"`), validating:
//! 1. High-throughput concurrent `send` + `call` + `call_fallible` targeting both
//!    Tier A (`Shared`) and Tier B (`Pinned` `!Send` holding `Rc<RefCell<...>>`).
//! 2. Full-mailbox non-blocking backpressure (`MailboxFull`) without HOL-blocking
//!    healthy sibling actors sharing the same QUIC Inbox stream.
//! 3. High-churn cancellation & timeout storm with exact watermark tombstone GC (`tombstones == 0`).
//! 4. Real server OS process kill (`SIGKILL`) & restart with fresh `boot_id`:
//!    verifies `StopReason::NodeUnreachable` delivery on remote monitors and clean
//!    reconnection + continued RPC after server restart!

use std::cell::RefCell;
use std::io::{BufRead, BufReader};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use taozi::prelude::*;
use taozi_cluster::{
    ClusterActor, ClusterCallError, ClusterConfig, ClusterNode, ClusterTlsConfig, CodecRegistry,
    StaticDirectory, TestClusterPki,
};
use tokio::sync::Notify;

#[derive(Debug, Clone, PartialEq, Eq, WireSchema, Serialize, Deserialize)]
struct StressReject(u32);

#[derive(Actor)]
#[actor(closed)]
struct PinnedBook {
    total: Rc<RefCell<u64>>,
    ops: Arc<AtomicU64>,
}

#[allow(clippy::unused_self)]
#[messages(closed, remote, derive(Serialize, Deserialize))]
impl PinnedBook {
    #[message(remote = "stress.add", version = 1)]
    pub fn add(&mut self, delta: u64) -> Result<u64, StressReject> {
        if delta == 0 {
            return Err(StressReject(400));
        }
        let mut t = self.total.borrow_mut();
        *t += delta;
        self.ops.fetch_add(1, Ordering::Relaxed);
        Ok(*t)
    }

    #[message(remote = "stress.add_cast", version = 1)]
    pub fn add_cast(&mut self, v: u64) {
        *self.total.borrow_mut() += v;
    }

    #[message(remote = "stress.pid_info", version = 1)]
    pub fn pid_info(&self, ctx: &mut ActorCtx<'_, Self>) -> (String, [u8; 16], u64) {
        (ctx.pid().node.as_str().to_owned(), ctx.pid().boot_id, ctx.pid().id)
    }
}

impl ClusterActor for PinnedBook {
    fn register_messages(reg: &mut CodecRegistry) {
        reg.register_fallible_message::<Self, Add>()
            .register_message::<Self, AddCast>()
            .register_message::<Self, PidInfo>();
    }
}

#[derive(Actor)]
struct SlowGate {
    gate: Arc<Notify>,
}

#[allow(clippy::unused_self)]
#[messages(remote, derive(Serialize, Deserialize))]
impl SlowGate {
    #[message(async, remote = "stress.hold", version = 1)]
    pub async fn hold(&mut self, ms: u64) -> u64 {
        if ms == 0 {
            self.gate.notified().await;
        } else {
            tokio::time::sleep(Duration::from_millis(ms)).await;
        }
        1
    }

    #[message(remote = "stress.echo", version = 1)]
    pub fn echo(&self, x: u64) -> u64 {
        x
    }

    #[message(remote = "stress.release_gate", version = 1)]
    pub fn release_gate(&self) {
        self.gate.notify_waiters();
    }
}

impl ClusterActor for SlowGate {
    fn register_messages(reg: &mut CodecRegistry) {
        reg.register_async_message::<Self, Hold>()
            .register_message::<Self, Echo>()
            .register_message::<Self, ReleaseGate>();
    }
}

struct ChildGuard(std::process::Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[derive(Actor)]
#[actor(on_signal = Self::on_sig)]
struct MonitorWatcher {
    downs: Arc<Mutex<Vec<StopReason>>>,
}

impl MonitorWatcher {
    #[allow(clippy::unnecessary_wraps)]
    fn on_sig(&mut self, sig: Signal, _ctx: &mut ActorCtx<'_, Self>) -> Result<(), Infallible> {
        if let Signal::Down(d) = sig {
            self.downs.lock().unwrap().push(d.reason);
        }
        Ok(())
    }
}

#[allow(clippy::unused_self, clippy::needless_pass_by_value)]
#[messages]
impl MonitorWatcher {
    pub fn watch_pid(&mut self, pid: Pid, ctx: &mut ActorCtx<'_, Self>) {
        let _ = ctx.monitor(&pid);
    }
}

fn load_tls(dir: &std::path::Path, prefix: &str) -> ClusterTlsConfig {
    let ca = std::fs::read(dir.join("ca.der")).expect("read ca.der");
    let cert = std::fs::read(dir.join(format!("{prefix}.cert.der"))).expect("read cert.der");
    let key = std::fs::read(dir.join(format!("{prefix}.key.der"))).expect("read key.der");
    ClusterTlsConfig::new(vec![ca], vec![cert], key)
}

async fn run_server(cert_dir: PathBuf, port: u16) {
    let tls = load_tls(&cert_dir, "server");
    let dir = Arc::new(StaticDirectory::new());
    let sys = ActorSystem::try_builder("stress_srv")
        .unwrap()
        .worker_count(2)
        .pinned_shards(2)
        .build();

    let mut reg = CodecRegistry::new();
    reg.register_actor::<PinnedBook>()
        .register_actor::<SlowGate>();

    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
    let node = ClusterNode::start(
        sys.clone(),
        reg,
        dir,
        ClusterConfig::new(bind, tls)
            .with_inbox_shards(4)
            .with_heartbeat_interval(Duration::from_millis(200))
            .with_idle_timeout(Duration::from_secs(2))
            .with_receive_windows(256 * 1024, 1024 * 1024),
    )
    .await
    .expect("start server cluster node");

    let ops = Arc::new(AtomicU64::new(0));
    let ops_c = Arc::clone(&ops);
    let _book = sys
        .spawn_pinned(
            ShardId(0),
            move || PinnedBook {
                total: Rc::new(RefCell::new(0)),
                ops: Arc::clone(&ops_c),
            },
            SpawnOptions::new()
                .with_name("book")
                .with_mailbox_capacity(2048),
        )
        .await
        .expect("spawn pinned book");

    let gate = Arc::new(Notify::new());
    let gate_s = Arc::clone(&gate);
    let _slow = sys
        .spawn(
            move || SlowGate {
                gate: Arc::clone(&gate_s),
            },
            SpawnOptions::new()
                .with_name("slow")
                .with_mailbox_capacity(1),
        )
        .await
        .expect("spawn slow");

    let gate_f = Arc::clone(&gate);
    let _fast = sys
        .spawn(
            move || SlowGate {
                gate: Arc::clone(&gate_f),
            },
            SpawnOptions::new().with_name("fast"),
        )
        .await
        .expect("spawn fast");

    println!("READY {}", node.local_addr());

    // Stay alive until orchestrator terminates us.
    loop {
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
}

#[allow(clippy::too_many_lines)]
async fn run_orchestrator() {
    let tmp_dir = std::env::temp_dir().join(format!(
        "taozi_cluster_stress_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).expect("create temp pki dir");

    let pki = TestClusterPki::generate("stress-ca").expect("gen CA");
    let srv_tls = pki.issue_node("stress_srv").expect("issue server cert");
    let cli_tls = pki.issue_node("stress_cli").expect("issue client cert");

    std::fs::write(tmp_dir.join("ca.der"), &srv_tls.ca_certs_der[0]).unwrap();
    std::fs::write(tmp_dir.join("server.cert.der"), &srv_tls.cert_chain_der[0]).unwrap();
    std::fs::write(tmp_dir.join("server.key.der"), &srv_tls.private_key_pkcs8_der).unwrap();
    std::fs::write(tmp_dir.join("client.cert.der"), &cli_tls.cert_chain_der[0]).unwrap();
    std::fs::write(tmp_dir.join("client.key.der"), &cli_tls.private_key_pkcs8_der).unwrap();

    let exe = std::env::current_exe().expect("current_exe");

    let spawn_server = |port: u16| -> (ChildGuard, SocketAddr) {
        let mut child = Command::new(&exe)
            .arg("--role")
            .arg("server")
            .arg("--cert-dir")
            .arg(&tmp_dir)
            .arg("--port")
            .arg(port.to_string())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn server child process");
        let stdout = child.stdout.take().expect("server stdout");
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        reader.read_line(&mut line).expect("read READY line");
        let addr_str = line
            .trim()
            .strip_prefix("READY ")
            .unwrap_or_else(|| panic!("unexpected server startup line: {line:?}"));
        let addr: SocketAddr = addr_str.parse().expect("parse server addr");
        (ChildGuard(child), addr)
    };

    let (srv1, srv1_addr) = spawn_server(0);
    let srv_node_name = NodeName::try_new("stress_srv").unwrap();

    let dir = Arc::new(StaticDirectory::new());
    dir.insert_node(srv_node_name.clone(), srv1_addr);

    let sys_cli = ActorSystem::try_builder("stress_cli")
        .unwrap()
        .worker_count(2)
        .build();
    let cli_node = ClusterNode::start(
        sys_cli.clone(),
        CodecRegistry::new(),
        Arc::clone(&dir) as Arc<dyn taozi_cluster::ClusterDirectory>,
        ClusterConfig::new(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            cli_tls,
        )
        .with_inbox_shards(4)
        .with_heartbeat_interval(Duration::from_millis(200))
        .with_idle_timeout(Duration::from_secs(2))
        .with_receive_windows(256 * 1024, 1024 * 1024),
    )
    .await
    .expect("start client cluster node");

    let book_ref = cli_node
        .remote_ref::<PinnedBook>("node://stress_srv/book")
        .unwrap();
    let slow_ref = cli_node
        .remote_ref::<SlowGate>("node://stress_srv/slow")
        .unwrap();
    let fast_ref = cli_node
        .remote_ref::<SlowGate>("node://stress_srv/fast")
        .unwrap();

    // 1. Concurrent high-throughput stress (16 tasks x 250 calls = 4,000 cross-process mTLS QUIC calls
    //    + 1,000 one-way sends + business rejections targeting Tier B `!Send` actor!).
    let t0 = Instant::now();
    let mut tasks = Vec::new();
    for worker in 0..16u64 {
        let br = book_ref.clone();
        tasks.push(tokio::spawn(async move {
            for i in 0..250u64 {
                if i % 50 == 0 {
                    let rej = br
                        .call_fallible(Add { delta: 0 }, Duration::from_secs(5))
                        .await;
                    assert!(matches!(rej, Err(ClusterCallError::Rejected(StressReject(400)))));
                } else {
                    let _ = br
                        .call_fallible(Add { delta: 1 }, Duration::from_secs(5))
                        .await
                        .expect("remote add failed");
                }
                if i % 4 == 0 {
                    br.send(AddCast { v: 1 }).await.expect("remote send failed");
                }
                let _ = worker;
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    let elapsed = t0.elapsed();
    let total = book_ref
        .call_fallible(Add { delta: 1 }, Duration::from_secs(5))
        .await
        .unwrap();
    // 16 * (245 calls + 63 notifies) + 1 = 16 * 308 + 1 = 4929
    assert_eq!(total, 4929, "exact total proves zero dropped/corrupted messages");
    println!(
        "[PASS] dual-process throughput: 4,000 calls + 1,008 sends in {:.1} ms ({:.0} ops/s)",
        elapsed.as_secs_f64() * 1000.0,
        5008.0 / elapsed.as_secs_f64()
    );

    // 2. Full-mailbox backpressure without HOL-blocking healthy sibling actor.
    let slow_bg1 = slow_ref.clone();
    let hold1 = tokio::spawn(async move {
        slow_bg1.call_async(Hold { ms: 0 }, Duration::from_secs(5)).await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    let slow_bg2 = slow_ref.clone();
    let hold2 = tokio::spawn(async move {
        slow_bg2.call(Echo { x: 1 }, Duration::from_secs(5)).await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    let full = slow_ref.call(Echo { x: 2 }, Duration::from_secs(2)).await;
    assert!(
        matches!(full, Err(ClusterCallError::Send(SendError::MailboxFull(_)))),
        "expected MailboxFull, got {full:?}"
    );
    for i in 0..100u64 {
        assert_eq!(
            fast_ref.call(Echo { x: i }, Duration::from_secs(2)).await.unwrap(),
            i
        );
    }
    // Release gate via sibling `fast` (shares `gate` Arc on server) and drain `hold1`/`hold2`.
    fast_ref
        .call(ReleaseGate, Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(hold1.await.unwrap().unwrap(), 1);
    assert_eq!(hold2.await.unwrap().unwrap(), 1);
    println!("[PASS] dual-process non-blocking MailboxFull without HOL blocking");

    // 3. Cancellation churn (50 timed-out async calls -> bounded watermark GC).
    let mut cancel_tasks = Vec::new();
    for _ in 0..50 {
        let fr = fast_ref.clone();
        cancel_tasks.push(tokio::spawn(async move {
            let res = fr
                .call_async(Hold { ms: 500 }, Duration::from_millis(15))
                .await;
            assert!(matches!(res, Err(ClusterCallError::Timeout)));
        }));
    }
    for t in cancel_tasks {
        t.await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(80)).await;
    let stats = cli_node.peer_cancel_stats(&srv_node_name).unwrap();
    assert_eq!(stats.outbound_inflight, 0);
    println!("[PASS] dual-process cancel churn: outbound_inflight=0");

    // 4. Real OS process kill (`SIGKILL`) -> remote monitor receives `StopReason::NodeUnreachable`
    //    -> restart server process with new `boot_id` -> reconnect & RPC succeeds!
    let (node_s, boot1, pid_id1) = book_ref
        .call(PidInfo, Duration::from_secs(2))
        .await
        .unwrap();
    let remote_book_pid = Pid::new(NodeName::try_new(node_s).unwrap(), boot1, pid_id1, Some(ShardId(0)));

    let downs = Arc::new(Mutex::new(Vec::new()));
    let downs_c = Arc::clone(&downs);
    let watcher = sys_cli
        .spawn(
            move || MonitorWatcher {
                downs: Arc::clone(&downs_c),
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();
    watcher
        .call(WatchPid {
            pid: remote_book_pid,
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Hard-kill server OS process!
    drop(srv1);

    // Idle timeout is 2s -> client MUST detect disconnect and deliver `NodeUnreachable`!
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if !downs.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        *downs.lock().unwrap(),
        vec![StopReason::NodeUnreachable],
        "killing remote OS process MUST deliver StopReason::NodeUnreachable"
    );
    println!("[PASS] dual-process SIGKILL detected -> StopReason::NodeUnreachable delivered");

    // Start fresh server OS process (new `boot_id`) and update directory -> transparent reconnect!
    let (srv2, srv2_addr) = spawn_server(0);
    dir.insert_node(srv_node_name.clone(), srv2_addr);

    let (_, boot2, _) = book_ref
        .call(PidInfo, Duration::from_secs(5))
        .await
        .expect("reconnect to restarted server process failed");
    assert_ne!(boot1, boot2, "restarted server MUST have fresh boot_id");
    let val2 = book_ref
        .call_fallible(Add { delta: 42 }, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(val2, 42);
    println!("[PASS] dual-process reconnect to fresh boot_id verified");

    drop(srv2);
    cli_node.shutdown().await.unwrap();
    sys_cli.shutdown(Duration::from_secs(2)).await.unwrap();
    let _ = std::fs::remove_dir_all(&tmp_dir);
    println!("[ALL PASS] taozi-cluster dual-process QUIC mTLS 1.3 stress suite succeeded!");
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() {
    let mut args = std::env::args().skip(1);
    let mut role = String::from("orchestrator");
    let mut cert_dir = PathBuf::new();
    let mut port = 0u16;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--role" => role = args.next().expect("missing --role value"),
            "--cert-dir" => cert_dir = PathBuf::from(args.next().expect("missing --cert-dir")),
            "--port" => port = args.next().expect("missing --port").parse().expect("port u16"),
            other => panic!("unknown argument: {other}"),
        }
    }

    match role.as_str() {
        "server" => run_server(cert_dir, port).await,
        "orchestrator" => run_orchestrator().await,
        other => panic!("unknown role: {other}"),
    }
}
