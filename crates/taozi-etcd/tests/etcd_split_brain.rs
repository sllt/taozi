#![forbid(unsafe_code)]

//! Phase 5 (`C1.2`) anti-split-brain, redline #5, HTTP gateway, and end-to-end
//! QUIC cluster failover integration tests for `taozi-etcd`.

use std::cell::RefCell;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::{Deserialize, Serialize};
use taozi::prelude::*;
use taozi_cluster::{
    ClusterActor, ClusterConfig, ClusterDirectory, ClusterNode, CodecRegistry, RouteState,
    TestClusterPki,
};
use taozi_etcd::{
    CompareTarget, EtcdBackend, EtcdConfig, EtcdDirectory, EtcdError, HttpEtcdBackend,
    InMemoryEtcdStore,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn localhost_ephemeral() -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[tokio::test]
async fn redline_5_forbids_lease_and_physical_delete_on_routes() {
    let store = Arc::new(InMemoryEtcdStore::new());
    let lease = store.lease_grant(10).await.unwrap();

    // Attaching a Lease to `/routes/` MUST be rejected!
    let err_put = store
        .put("/taozi/routes/engine/book_0", b"v".to_vec(), Some(lease))
        .await;
    assert!(matches!(err_put, Err(EtcdError::ForbiddenLeaseOnRoute(_))));

    let err_txn = store
        .txn_put(
            "/taozi/routes/engine/book_0",
            CompareTarget::CreateRevision(0),
            b"v".to_vec(),
            Some(lease),
        )
        .await;
    assert!(matches!(err_txn, Err(EtcdError::ForbiddenLeaseOnRoute(_))));

    // Physically deleting a `/routes/` key MUST be rejected!
    let err_del = store.delete("/taozi/routes/engine/book_0").await;
    assert!(matches!(err_del, Err(EtcdError::ForbiddenDeleteOnRoute(_))));

    // `/nodes/` keys CAN use Lease and CAN be deleted / revoked cleanly.
    let node_entry = store
        .put("/taozi/nodes/node_a", b"127.0.0.1:9000".to_vec(), Some(lease))
        .await
        .unwrap();
    assert_eq!(node_entry.lease_id, lease);
    store.lease_revoke(lease).await.unwrap();
    assert!(store.get("/taozi/nodes/node_a").await.unwrap().is_none());
}

#[allow(clippy::too_many_lines)]
#[tokio::test]
async fn split_brain_partition_preserves_routes_and_fences_stale_epoch() {
    let store = Arc::new(InMemoryEtcdStore::new());
    let dir_a = EtcdDirectory::new(
        Arc::clone(&store) as Arc<dyn EtcdBackend>,
        EtcdConfig::default()
            .with_node_lease_ttl_secs(5)
            .with_keepalive_interval(Duration::from_secs(60)),
    );
    let dir_b = EtcdDirectory::new(
        Arc::clone(&store) as Arc<dyn EtcdBackend>,
        EtcdConfig::default()
            .with_node_lease_ttl_secs(5)
            .with_keepalive_interval(Duration::from_secs(60)),
    );

    let node_a = NodeName::try_new("node_a").unwrap();
    let node_b = NodeName::try_new("node_b").unwrap();
    let addr_a: SocketAddr = "127.0.0.1:19001".parse().unwrap();
    let addr_b: SocketAddr = "127.0.0.1:19002".parse().unwrap();

    dir_a.register_node(&node_a, addr_a).await.unwrap();
    dir_b.register_node(&node_b, addr_b).await.unwrap();

    assert_eq!(dir_a.resolve_node(&node_a).await.unwrap(), Some(addr_a));
    assert_eq!(dir_b.resolve_node(&node_b).await.unwrap(), Some(addr_b));

    let pid_a = Pid::new(node_a.clone(), [1u8; 16], 10, Some(ShardId(0)));
    let pid_b = Pid::new(node_b.clone(), [2u8; 16], 20, Some(ShardId(1)));

    // 1. Concurrent claim race across 16 tasks -> strictly ONE winner at epoch=1!
    let mut winners = 0usize;
    let mut claim_tasks = Vec::new();
    for i in 0..16u64 {
        let d = dir_a.clone();
        let p = Pid::new(node_a.clone(), [1u8; 16], 10 + i, Some(ShardId(0)));
        claim_tasks.push(tokio::spawn(async move {
            d.claim_route("engine/book_btc", &p).await
        }));
    }
    let mut winning_epoch = 0u64;
    for t in claim_tasks {
        if let Ok(rec) = t.await.unwrap() {
            winners += 1;
            winning_epoch = rec.epoch;
        }
    }
    assert_eq!(winners, 1, "CAS must allow strictly one singleton claim winner");
    assert_eq!(winning_epoch, 1);

    // Verify raw route key has lease_id == 0 (NON-Lease!).
    let raw_route = store
        .inspect_raw_key(&dir_a.route_key("engine/book_btc"))
        .unwrap();
    assert_eq!(raw_route.lease_id, 0, "route key MUST NEVER carry a Lease");

    // 2. Network partition expires node_a's Lease on `/nodes/node_a`!
    let expired = store.simulate_partition_expire_leases_for_key_prefix(&dir_a.node_key(&node_a));
    assert_eq!(expired, 1);
    assert_eq!(dir_b.resolve_node(&node_a).await.unwrap(), None);

    // CRITICAL: `/routes/engine/book_btc` MUST STILL EXIST UNTOUCHED at epoch=1!
    let still_there = dir_b.resolve_route("engine/book_btc").await.unwrap().unwrap();
    assert_eq!(still_there.epoch, 1);
    assert!(matches!(still_there.state, RouteState::Active { .. }));

    // Blind `claim_route` by node_b MUST be rejected (prevents accidental dual-active!).
    assert!(matches!(
        dir_b.claim_route("engine/book_btc", &pid_b).await,
        Err(EtcdError::RouteAlreadyActive { .. })
    ));

    // 3. Explicit fenced takeover by node_b advances epoch 1 -> 2!
    let rec2 = dir_b
        .fenced_takeover_route("engine/book_btc", 1, &pid_b)
        .await
        .unwrap();
    assert_eq!(rec2.epoch, 2);
    assert_eq!(rec2.active_pid().unwrap(), pid_b);

    // 4. Partition heals: stale node_a (still holding epoch=1) is deterministically FENCED!
    assert_eq!(
        dir_a.verify_route_epoch("engine/book_btc", 1).await,
        Err(EtcdError::Fenced {
            path: String::from("engine/book_btc"),
            expected: 1,
            actual: 2,
        })
    );
    assert_eq!(
        dir_a
            .release_route("engine/book_btc", 1, "stale shutdown")
            .await,
        Err(EtcdError::Fenced {
            path: String::from("engine/book_btc"),
            expected: 1,
            actual: 2,
        })
    );
    assert_eq!(
        dir_a
            .fenced_takeover_route("engine/book_btc", 1, &pid_a)
            .await,
        Err(EtcdError::Fenced {
            path: String::from("engine/book_btc"),
            expected: 1,
            actual: 2,
        })
    );

    // 5. Current owner node_b gracefully releases -> writes RouteTombstone at epoch=3 (NO physical delete!).
    let tomb = dir_b
        .release_route("engine/book_btc", 2, "graceful drain")
        .await
        .unwrap();
    assert_eq!(tomb.epoch, 3);
    assert!(matches!(
        tomb.state,
        RouteState::Tombstone { ref prev_owner, .. } if prev_owner == "node_b"
    ));
    let raw_tomb = store
        .inspect_raw_key(&dir_b.route_key("engine/book_btc"))
        .expect("route key MUST NOT be physically deleted on release");
    assert_eq!(raw_tomb.lease_id, 0);

    // 6. New claim over Tombstone advances monotonically to epoch=4!
    let rec4 = dir_a.claim_route("engine/book_btc", &pid_a).await.unwrap();
    assert_eq!(rec4.epoch, 4);
    assert_eq!(rec4.active_pid().unwrap(), pid_a);

    dir_a.shutdown().await;
    dir_b.shutdown().await;
}

/// Pinned `!Send` singleton actor routed via `EtcdDirectory` across two live QUIC nodes!
#[derive(Actor)]
#[actor(closed)]
struct SingletonBook {
    owner_tag: Rc<RefCell<String>>,
}

#[messages(closed, remote, derive(Serialize, Deserialize))]
impl SingletonBook {
    #[message(remote = "etcd_test.who", version = 1)]
    pub fn who(&self) -> String {
        self.owner_tag.borrow().clone()
    }
}

impl ClusterActor for SingletonBook {
    fn register_messages(reg: &mut CodecRegistry) {
        reg.register_message::<Self, Who>();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_quic_cluster_routes_unqualified_singleton_ref_across_etcd_failover() {
    let store = Arc::new(InMemoryEtcdStore::new());
    let dir = Arc::new(EtcdDirectory::new(
        Arc::clone(&store) as Arc<dyn EtcdBackend>,
        EtcdConfig::default(),
    ));
    let pki = TestClusterPki::generate("etcd-quic-ca").unwrap();

    let sys_cli = ActorSystem::try_builder("client").unwrap().worker_count(2).build();
    let sys_a = ActorSystem::try_builder("srv_a")
        .unwrap()
        .worker_count(2)
        .pinned_shards(1)
        .build();
    let sys_b = ActorSystem::try_builder("srv_b")
        .unwrap()
        .worker_count(2)
        .pinned_shards(1)
        .build();

    let mut reg_a = CodecRegistry::new();
    reg_a.register_actor::<SingletonBook>();
    let mut reg_b = CodecRegistry::new();
    reg_b.register_actor::<SingletonBook>();

    let cli_node = ClusterNode::start(
        sys_cli.clone(),
        CodecRegistry::new(),
        Arc::clone(&dir) as Arc<dyn ClusterDirectory>,
        ClusterConfig::new(localhost_ephemeral(), pki.issue_node("client").unwrap()),
    )
    .await
    .unwrap();
    let node_a = ClusterNode::start(
        sys_a.clone(),
        reg_a,
        Arc::clone(&dir) as Arc<dyn ClusterDirectory>,
        ClusterConfig::new(localhost_ephemeral(), pki.issue_node("srv_a").unwrap()),
    )
    .await
    .unwrap();
    let node_b = ClusterNode::start(
        sys_b.clone(),
        reg_b,
        Arc::clone(&dir) as Arc<dyn ClusterDirectory>,
        ClusterConfig::new(localhost_ephemeral(), pki.issue_node("srv_b").unwrap()),
    )
    .await
    .unwrap();

    let pid_a = sys_a
        .spawn_pinned(
            ShardId(0),
            || SingletonBook {
                owner_tag: Rc::new(RefCell::new(String::from("srv_a_incarnation"))),
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();
    let pid_b = sys_b
        .spawn_pinned(
            ShardId(0),
            || SingletonBook {
                owner_tag: Rc::new(RefCell::new(String::from("srv_b_incarnation"))),
            },
            SpawnOptions::new(),
        )
        .await
        .unwrap();

    // Claim singleton route on `srv_a` at epoch=1.
    let rec1 = dir.claim_route("global/book_btc", pid_a.pid()).await.unwrap();
    assert_eq!(rec1.epoch, 1);

    // Client calls unqualified `"global/book_btc"` (NO `node://` prefix!) -> resolves via etcd!
    let global_ref = cli_node
        .remote_ref::<SingletonBook>("global/book_btc")
        .unwrap();
    assert_eq!(
        global_ref.call(Who, Duration::from_secs(2)).await.unwrap(),
        "srv_a_incarnation"
    );

    // Fenced failover from `srv_a` (epoch=1) -> `srv_b` (epoch=2)!
    let rec2 = dir
        .fenced_takeover_route("global/book_btc", 1, pid_b.pid())
        .await
        .unwrap();
    assert_eq!(rec2.epoch, 2);

    // Same unqualified `RemoteRef` now transparently routes to `srv_b`'s Tier B `!Send` actor!
    assert_eq!(
        global_ref.call(Who, Duration::from_secs(2)).await.unwrap(),
        "srv_b_incarnation"
    );

    cli_node.shutdown().await.unwrap();
    node_a.shutdown().await.unwrap();
    node_b.shutdown().await.unwrap();
    dir.shutdown().await;
    sys_cli.shutdown(Duration::from_secs(2)).await.unwrap();
    sys_a.shutdown(Duration::from_secs(2)).await.unwrap();
    sys_b.shutdown(Duration::from_secs(2)).await.unwrap();
}

/// Spins up a real TCP HTTP/1.1 mock etcd v3 JSON gateway backed by `InMemoryEtcdStore`
/// and verifies `HttpEtcdBackend` end-to-end across `/v3/lease/*` and `/v3/kv/*`!
#[allow(clippy::too_many_lines)]
#[tokio::test]
async fn http_etcd_backend_talks_real_v3_json_gateway_over_tcp() {
    let store = Arc::new(InMemoryEtcdStore::new());
    let listener = TcpListener::bind(localhost_ephemeral()).await.unwrap();
    let addr = listener.local_addr().unwrap();

    let srv_store = Arc::clone(&store);
    let srv_task = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let st = Arc::clone(&srv_store);
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let header_end;
                loop {
                    let Ok(n) = sock.read(&mut tmp).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = pos;
                        break;
                    }
                }
                let header_str = std::str::from_utf8(&buf[..header_end]).unwrap();
                let path = header_str
                    .lines()
                    .next()
                    .unwrap()
                    .split_whitespace()
                    .nth(1)
                    .unwrap()
                    .to_owned();
                let content_len: usize = header_str
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse().ok())
                            .flatten()
                    })
                    .unwrap_or(0);
                while buf.len() < header_end + 4 + content_len {
                    let Ok(n) = sock.read(&mut tmp).await else {
                        return;
                    };
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                }
                let body: serde_json::Value =
                    serde_json::from_slice(&buf[header_end + 4..header_end + 4 + content_len])
                        .unwrap();

                let kv_to_json = |e: taozi_etcd::KvEntry| {
                    serde_json::json!({
                        "key": BASE64.encode(e.key.as_bytes()),
                        "value": BASE64.encode(&e.value),
                        "create_revision": e.create_revision.to_string(),
                        "mod_revision": e.mod_revision.to_string(),
                        "version": e.version.to_string(),
                        "lease": e.lease_id.to_string(),
                    })
                };

                let use_chunked = matches!(path.as_str(), "/v3/kv/range" | "/v3/lease/keepalive");

                let resp_json = match path.as_str() {
                    "/v3/lease/grant" => {
                        let ttl = body["TTL"].as_i64().unwrap_or(10);
                        let id = st.lease_grant(ttl).await.unwrap();
                        serde_json::json!({ "ID": id.to_string(), "TTL": ttl.to_string() })
                    }
                    "/v3/lease/keepalive" => {
                        let id: i64 = body["ID"].as_str().unwrap().parse().unwrap();
                        match st.lease_keep_alive_once(id).await {
                            Ok(ttl) => {
                                serde_json::json!({ "result": { "ID": id.to_string(), "TTL": ttl.to_string() } })
                            }
                            Err(_) => serde_json::json!({ "result": { "TTL": "0" } }),
                        }
                    }
                    "/v3/lease/revoke" => {
                        let id: i64 = body["ID"].as_str().unwrap().parse().unwrap();
                        st.lease_revoke(id).await.unwrap();
                        serde_json::json!({})
                    }
                    "/v3/kv/put" => {
                        let key = String::from_utf8(
                            BASE64.decode(body["key"].as_str().unwrap()).unwrap(),
                        )
                        .unwrap();
                        let val = BASE64.decode(body["value"].as_str().unwrap()).unwrap();
                        let lease = body
                            .get("lease")
                            .and_then(|v| v.as_str())
                            .and_then(|s| s.parse::<i64>().ok());
                        st.put(&key, val, lease).await.unwrap();
                        serde_json::json!({})
                    }
                    "/v3/kv/range" => {
                        let key = String::from_utf8(
                            BASE64.decode(body["key"].as_str().unwrap()).unwrap(),
                        )
                        .unwrap();
                        let kvs = if body.get("range_end").is_some() {
                            st.get_prefix(&key).await.unwrap()
                        } else {
                            st.get(&key).await.unwrap().into_iter().collect()
                        };
                        let arr: Vec<serde_json::Value> = kvs.into_iter().map(kv_to_json).collect();
                        serde_json::json!({ "kvs": arr })
                    }
                    "/v3/kv/deleterange" => {
                        let key = String::from_utf8(
                            BASE64.decode(body["key"].as_str().unwrap()).unwrap(),
                        )
                        .unwrap();
                        let deleted = st.delete(&key).await.unwrap();
                        serde_json::json!({ "deleted": if deleted { "1" } else { "0" } })
                    }
                    "/v3/kv/txn" => {
                        let put = &body["success"][0]["request_put"];
                        let key = String::from_utf8(
                            BASE64.decode(put["key"].as_str().unwrap()).unwrap(),
                        )
                        .unwrap();
                        let val = BASE64.decode(put["value"].as_str().unwrap()).unwrap();
                        let lease = put
                            .get("lease")
                            .and_then(|v| v.as_str())
                            .and_then(|s| s.parse::<i64>().ok());
                        let compares = body["compare"].as_array().cloned().unwrap_or_default();
                        let entry = if compares.is_empty() {
                            Some(st.put(&key, val, lease).await.unwrap())
                        } else {
                            let cmp = &compares[0];
                            let target = match cmp["target"].as_str().unwrap() {
                                "CREATE" => CompareTarget::CreateRevision(
                                    cmp["create_revision"].as_str().unwrap().parse().unwrap(),
                                ),
                                "MOD" => CompareTarget::ModRevision(
                                    cmp["mod_revision"].as_str().unwrap().parse().unwrap(),
                                ),
                                other => panic!("unexpected target {other}"),
                            };
                            st.txn_put(&key, target, val, lease).await.unwrap()
                        };
                        match entry {
                            Some(e) => serde_json::json!({
                                "succeeded": true,
                                "responses": [
                                    {},
                                    { "response_range": { "kvs": [kv_to_json(e)] } }
                                ]
                            }),
                            None => serde_json::json!({ "succeeded": false, "responses": [] }),
                        }
                    }
                    other => panic!("unexpected etcd HTTP endpoint {other}"),
                };

                let resp_bytes = serde_json::to_vec(&resp_json).unwrap();
                if use_chunked {
                    let mid = resp_bytes.len() / 2;
                    let mut framed = Vec::new();
                    framed.extend_from_slice(
                        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
                    );
                    if mid > 0 {
                        framed.extend_from_slice(format!("{mid:x}\r\n").as_bytes());
                        framed.extend_from_slice(&resp_bytes[..mid]);
                        framed.extend_from_slice(b"\r\n");
                    }
                    let tail = resp_bytes.len() - mid;
                    if tail > 0 {
                        framed.extend_from_slice(format!("{tail:x}\r\n").as_bytes());
                        framed.extend_from_slice(&resp_bytes[mid..]);
                        framed.extend_from_slice(b"\r\n");
                    }
                    framed.extend_from_slice(b"0\r\n\r\n");
                    let _ = sock.write_all(&framed).await;
                } else {
                    let resp_hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        resp_bytes.len()
                    );
                    let _ = sock.write_all(resp_hdr.as_bytes()).await;
                    let _ = sock.write_all(&resp_bytes).await;
                }
            });
        }
    });

    let http_backend = Arc::new(
        HttpEtcdBackend::try_new(format!("http://{addr}"), Duration::from_secs(2)).unwrap(),
    );
    let dir = EtcdDirectory::new(
        http_backend,
        EtcdConfig::with_prefix("/cluster1").with_keepalive_interval(Duration::from_millis(20)),
    );

    let node = NodeName::try_new("http_node").unwrap();
    let sock_addr: SocketAddr = "127.0.0.1:21000".parse().unwrap();
    dir.register_node(&node, sock_addr).await.unwrap();
    assert_eq!(dir.resolve_node(&node).await.unwrap(), Some(sock_addr));
    assert_eq!(dir.list_nodes().await.unwrap(), vec![(node.clone(), sock_addr)]);

    // Let at least one chunked `/v3/lease/keepalive` execute cleanly over TCP.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(dir.resolve_node(&node).await.unwrap(), Some(sock_addr));

    let pid = Pid::new(node.clone(), [9u8; 16], 1, None);
    let rec1 = dir.claim_route("orders/btc", &pid).await.unwrap();
    assert_eq!(rec1.epoch, 1);
    let resolved = dir.resolve_route("orders/btc").await.unwrap().unwrap();
    assert_eq!(resolved, rec1);

    let tomb = dir.release_route("orders/btc", 1, "done").await.unwrap();
    assert_eq!(tomb.epoch, 2);
    assert!(matches!(tomb.state, RouteState::Tombstone { .. }));

    dir.unregister_node(&node).await.unwrap();
    assert_eq!(dir.resolve_node(&node).await.unwrap(), None);
    srv_task.abort();
}

#[tokio::test]
async fn review_regressions_prefix_concurrency_drop_and_invalid_pid() {
    let store = Arc::new(InMemoryEtcdStore::new());

    // 1. Prefix `"/"` normalizes cleanly (no `//nodes/`), and prefix containing `"/routes/"`
    //    does NOT false-positive on `/nodes/` while still protecting `/routes/`!
    let root_dir = EtcdDirectory::new(
        Arc::clone(&store) as Arc<dyn EtcdBackend>,
        EtcdConfig::with_prefix("/").with_keepalive_interval(Duration::ZERO),
    );
    let node = NodeName::try_new("n1").unwrap();
    assert_eq!(root_dir.node_key(&node), "/nodes/n1");
    assert_eq!(root_dir.route_key("a/b"), "/routes/a/b");

    let tricky_dir = EtcdDirectory::new(
        Arc::clone(&store) as Arc<dyn EtcdBackend>,
        EtcdConfig::with_prefix("/prod/routes/cluster1")
            .with_keepalive_interval(Duration::from_millis(30)),
    );
    let addr: SocketAddr = "127.0.0.1:22001".parse().unwrap();
    tricky_dir.register_node(&node, addr).await.unwrap();
    assert_eq!(tricky_dir.resolve_node(&node).await.unwrap(), Some(addr));

    // Invalid Pid with id == 0 MUST be rejected on claim and takeover!
    let bad_pid = Pid::new(node.clone(), [1u8; 16], 0, None);
    assert!(matches!(
        tricky_dir.claim_route("svc/x", &bad_pid).await,
        Err(EtcdError::Codec(_))
    ));
    let good_pid = Pid::new(node.clone(), [1u8; 16], 7, None);
    let rec = tricky_dir.claim_route("svc/x", &good_pid).await.unwrap();
    assert_eq!(rec.epoch, 1);
    assert!(matches!(
        tricky_dir.fenced_takeover_route("svc/x", 1, &bad_pid).await,
        Err(EtcdError::Codec(_))
    ));

    // 2. Concurrent `register_node` calls MUST NOT revoke the newer lease and erase `/nodes/<node>`!
    let mut tasks = Vec::new();
    for port in 23000u16..23016 {
        let d = tricky_dir.clone();
        let n = node.clone();
        let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
        tasks.push(tokio::spawn(async move { d.register_node(&n, a).await }));
    }
    for t in tasks {
        t.await.unwrap().unwrap();
    }
    assert!(
        tricky_dir.resolve_node(&node).await.unwrap().is_some(),
        "serialized concurrent register_node must leave node registered"
    );

    // 3. Dropping `EtcdDirectory` without `.shutdown().await` stops keepalive tasks cleanly.
    drop(root_dir);
    drop(tricky_dir);
    tokio::time::sleep(Duration::from_millis(40)).await;
}
