#![forbid(unsafe_code)]

//! Phase 6 (`E1.1`) standalone integration tests for `erlang-dist`:
//! - TCP (`packet-2` -> `packet-4`) & `inet_tls` (`packet-4` throughout) v6 `'N'` handshake
//! - Lexicographic simultaneous-dial tie-breaker
//! - Built-in `net_kernel` (`ping` -> `yes`/`pong`)
//! - 2048-slot Atom Cache reuse & large-message fragmentation/reassembly (`131, 69/70`)
//! - `ALIAS_SEND`, `MONITOR_P`/`DEMONITOR_P`/`MONITOR_P_EXIT`, `LINK`/`UNLINK_ID`/`UNLINK_ID_ACK`
//! - EPMD v4 (`ALIVE2_X_RESP` 32-bit `Creation`, `PORT_PLEASE2_REQ`, `NAMES_REQ`) &
//!   auto-offline shutdown on EPMD disconnect (preventing `Creation` reuse!)

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use erlang_dist::{
    DistConfig, DistEvent, DistMessage, DistTlsConfig, ErlangNode, GenTarget, NodeDirectory,
    ProcTarget, Term, epmd_list_names, epmd_lookup_node,
};
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, KeyPair, SanType};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn localhost_ephemeral() -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn generate_test_tls_configs() -> (DistTlsConfig, DistTlsConfig) {
    let mut ca_params = CertificateParams::new(vec!["erlang-dist-ca".to_owned()]).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca_key = KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let ca_der = CertificateDer::from(ca_cert.der().to_vec());

    let issue = |cn: &str| {
        let mut p = CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        p.distinguished_name.push(DnType::CommonName, cn);
        p.subject_alt_names = vec![SanType::DnsName("localhost".try_into().unwrap())];
        let key = KeyPair::generate().unwrap();
        let cert = p.signed_by(&key, &ca_cert, &ca_key).unwrap();
        let cert_der = CertificateDer::from(cert.der().to_vec());
        let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der()));
        DistTlsConfig::new(vec![cert_der], key_der, vec![ca_der.clone()], "localhost")
    };

    (issue("node_a"), issue("node_b"))
}

#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tcp_and_inet_tls_v6_handshake_ping_fragmentation_monitor_and_unlink_id() {
    for use_tls in [false, true] {
        let dir = NodeDirectory::static_map(HashMap::new(), 7);
        let (tls_a, tls_b) = if use_tls {
            let (a, b) = generate_test_tls_configs();
            (Some(a), Some(b))
        } else {
            (None, None)
        };

        let mut cfg_a = DistConfig::new("alpha@127.0.0.1", "shared_cookie_v6", localhost_ephemeral())
            .with_directory(dir.clone())
            .with_fragment_size(128); // Force multi-fragment `131, 69/70` even on small payloads!
        let mut cfg_b = DistConfig::new("beta@127.0.0.1", "shared_cookie_v6", localhost_ephemeral())
            .with_directory(dir.clone())
            .with_fragment_size(128);
        if let (Some(ta), Some(tb)) = (tls_a, tls_b) {
            cfg_a = cfg_a.with_tls(ta);
            cfg_b = cfg_b.with_tls(tb);
        }

        let (node_a, mut rx_a) = ErlangNode::start_with_channel(cfg_a).await.unwrap();
        let (node_b, mut rx_b) = ErlangNode::start_with_channel(cfg_b).await.unwrap();

        dir.insert_static_peer(node_a.node_name(), node_a.local_addr());
        dir.insert_static_peer(node_b.node_name(), node_b.local_addr());

        // 1. Simultaneous bidirectional dial tie-breaking!
        let (c_a, c_b) = tokio::join!(
            node_a.connect(node_b.node_name()),
            node_b.connect(node_a.node_name())
        );
        c_a.unwrap();
        c_b.unwrap();

        // 2. Built-in `net_kernel` responds to `ping` (`is_auth`) via `ALIAS_SEND`!
        assert!(
            node_a
                .ping(node_b.node_name(), Duration::from_secs(2))
                .await
                .unwrap()
        );
        assert!(
            node_b
                .ping(node_a.node_name(), Duration::from_secs(2))
                .await
                .unwrap()
        );

        // 3. Large fragmented payload (32 KiB split into >250 fragments across `131, 69/70`)!
        let big_bin = vec![0x5Au8; 32 * 1024];
        let sender_pid = node_a.alloc_pid();
        let target_pid = node_b.alloc_pid();
        node_a
            .send_pid(
                Some(sender_pid.clone()),
                target_pid.clone(),
                Term::Tuple(vec![Term::atom("big_payload"), Term::Binary(big_bin.clone())]),
            )
            .await
            .unwrap();

        let got_big = tokio::time::timeout(Duration::from_secs(3), async {
            while let Some(ev) = rx_b.recv().await {
                if let DistEvent::Message {
                    message: DistMessage::Send { payload, .. },
                    ..
                } = ev
                {
                    return payload;
                }
            }
            panic!("channel closed before receiving big payload");
        })
        .await
        .unwrap();
        assert_eq!(
            got_big,
            Term::Tuple(vec![Term::atom("big_payload"), Term::Binary(big_bin)])
        );

        // 4. `MONITOR_P` + `MONITOR_P_EXIT` and `LINK` + `UNLINK_ID` -> auto `UNLINK_ID_ACK`!
        let mref = node_a
            .monitor(
                node_b.node_name(),
                sender_pid.clone(),
                ProcTarget::Pid(target_pid.clone()),
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while let Some(ev) = rx_b.recv().await {
                if let DistEvent::Message {
                    message:
                        DistMessage::MonitorP {
                            monitor_ref,
                            from,
                            to_proc,
                        },
                    ..
                } = ev
                    && monitor_ref == mref
                {
                    node_b
                        .try_send_monitor_exit(
                            node_a.node_name(),
                            to_proc,
                            from,
                            monitor_ref,
                            Term::atom("normal"),
                        )
                        .unwrap();
                    return;
                }
            }
        })
        .await
        .unwrap();

        tokio::time::timeout(Duration::from_secs(2), async {
            while let Some(ev) = rx_a.recv().await {
                if let DistEvent::Message {
                    message:
                        DistMessage::MonitorPExit {
                            monitor_ref,
                            reason,
                            ..
                        },
                    ..
                } = ev
                    && monitor_ref == mref
                {
                    assert_eq!(reason, Term::atom("normal"));
                    return;
                }
            }
        })
        .await
        .unwrap();

        node_a.link(sender_pid.clone(), target_pid.clone()).await.unwrap();
        let unlink_id = node_a
            .unlink(sender_pid.clone(), target_pid.clone())
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while let Some(ev) = rx_a.recv().await {
                if let DistEvent::Message {
                    message: DistMessage::UnlinkIdAck { id, .. },
                    ..
                } = ev
                    && id == unlink_id
                {
                    return;
                }
            }
        })
        .await
        .unwrap();

        // 5. Repeat small messages to verify 2048-slot Atom Cache warm hits across frames.
        for i in 0..20i64 {
            node_a
                .gen_cast(
                    node_b.node_name(),
                    GenTarget::Registered(String::from("sink")),
                    Term::Tuple(vec![Term::atom("tick"), Term::FixInt(i)]),
                )
                .await
                .unwrap();
        }
        let mut received_casts = 0;
        tokio::time::timeout(Duration::from_secs(2), async {
            while received_casts < 20 {
                if let Some(DistEvent::Message {
                    message: DistMessage::RegSend { to_name, .. },
                    ..
                }) = rx_b.recv().await
                    && to_name == "sink"
                {
                    received_casts += 1;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(received_casts, 20);

        node_a.shutdown().await;
        node_b.shutdown().await;
    }
}

#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn epmd_v4_alive2_x_creation_lookup_names_and_auto_offline_on_disconnect() {
    // Minimal real TCP EPMD v4 mock supporting ALIVE2_REQ (120) -> ALIVE2_X_RESP (118, 32-bit Creation),
    // PORT_PLEASE2_REQ (122) -> PORT2_RESP (119), and NAMES_REQ (110).
    let listener = TcpListener::bind(localhost_ephemeral()).await.unwrap();
    let epmd_addr = listener.local_addr().unwrap();

    let registry: Arc<Mutex<HashMap<String, u16>>> = Arc::new(Mutex::new(HashMap::new()));
    let (drop_alive_tx, drop_alive_rx) = tokio::sync::watch::channel(false);

    let reg_srv = Arc::clone(&registry);
    let srv_task = tokio::spawn(async move {
        let mut next_creation = 0x0001_2345u32;
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let reg = Arc::clone(&reg_srv);
            let mut drop_rx = drop_alive_rx.clone();
            let creation = next_creation;
            next_creation += 1;
            tokio::spawn(async move {
                let mut len_b = [0u8; 2];
                if sock.read_exact(&mut len_b).await.is_err() {
                    return;
                }
                let len = usize::from(u16::from_be_bytes(len_b));
                let mut body = vec![0u8; len];
                if sock.read_exact(&mut body).await.is_err() {
                    return;
                }
                match body[0] {
                    120 => {
                        // ALIVE2_REQ
                        let port = u16::from_be_bytes([body[1], body[2]]);
                        let nlen = usize::from(u16::from_be_bytes([body[9], body[10]]));
                        let name = String::from_utf8(body[11..11 + nlen].to_vec()).unwrap();
                        reg.lock().unwrap().insert(name, port);
                        // ALIVE2_X_RESP (118, 0, 32-bit creation)
                        let mut resp = Vec::with_capacity(6);
                        resp.push(118);
                        resp.push(0);
                        resp.extend_from_slice(&creation.to_be_bytes());
                        let _ = sock.write_all(&resp).await;
                        // Hold connection until test triggers EPMD drop!
                        let _ = drop_rx.changed().await;
                        drop(sock);
                    }
                    122 => {
                        // PORT_PLEASE2_REQ
                        let name = String::from_utf8(body[1..].to_vec()).unwrap();
                        let found = reg.lock().unwrap().get(&name).copied();
                        if let Some(port) = found {
                            let mut resp = Vec::new();
                            resp.push(119);
                            resp.push(0);
                            resp.extend_from_slice(&port.to_be_bytes());
                            resp.push(77);
                            resp.push(0);
                            resp.extend_from_slice(&6u16.to_be_bytes());
                            resp.extend_from_slice(&6u16.to_be_bytes());
                            resp.extend_from_slice(
                                &u16::try_from(name.len()).unwrap().to_be_bytes(),
                            );
                            resp.extend_from_slice(name.as_bytes());
                            resp.extend_from_slice(&0u16.to_be_bytes());
                            let _ = sock.write_all(&resp).await;
                        } else {
                            let _ = sock.write_all(&[119, 1]).await;
                        }
                    }
                    110 => {
                        // NAMES_REQ
                        let mut out = Vec::new();
                        out.extend_from_slice(&u32::from(epmd_addr.port()).to_be_bytes());
                        for (k, p) in reg.lock().unwrap().iter() {
                            out.extend_from_slice(format!("name {k} at port {p}\n").as_bytes());
                        }
                        let _ = sock.write_all(&out).await;
                    }
                    _ => {}
                }
            });
        }
    });

    let cfg = DistConfig::new("epmd_node@127.0.0.1", "cookie_epmd", localhost_ephemeral())
        .with_directory(NodeDirectory::epmd(epmd_addr));
    let (node, mut rx) = ErlangNode::start_with_channel(cfg).await.unwrap();

    // Verify 32-bit Creation from ALIVE2_X_RESP!
    assert_eq!(node.creation(), 0x0001_2345);

    // Verify PORT_PLEASE2_REQ & NAMES_REQ against EPMD.
    let info = epmd_lookup_node(&epmd_addr.to_string(), "epmd_node", Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(info.port, node.local_addr().port());
    assert_eq!(info.highest_version, 6);

    let (reported_port, names) = epmd_list_names(epmd_addr, Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(reported_port, u32::from(epmd_addr.port()));
    assert_eq!(
        names,
        vec![(String::from("epmd_node"), node.local_addr().port())]
    );

    // Simulate EPMD crash/disconnect -> ErlangNode MUST immediately go offline!
    let _ = drop_alive_tx.send(true);
    let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(ev, DistEvent::EpmdOffline));
    assert!(
        node.is_shutdown(),
        "node MUST automatically go offline when EPMD disconnects to prevent Creation reuse"
    );

    srv_task.abort();
}

#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn regression_phase6_review_fixes_dist_and_etf() {
    use erlang_dist::etf::{AtomCache, EtfLimits, decode_dist_atom_table, encode_dist_frame};
    use erlang_dist::handshake::{
        HandshakeFrameMode, InboundAcceptDecision, LocalIdentity, default_local_flags,
        handshake_inbound, handshake_outbound,
    };
    use erlang_dist::{EtfError, decode_etf, encode_etf, from_term, from_tuple_args, to_tagged_tuple};
    use serde::{Deserialize, Serialize};

    #[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
    struct MyUnitMarker;

    // 1. P0-1: `"salive"` -> `"strue"` reconnect handshake confirmation on wire.
    let (a, b) = tokio::io::duplex(4096);
    let id1 = LocalIdentity {
        node_name: String::from("n1@127.0.0.1"),
        cookie: String::from("cookie_alive"),
        creation: 2,
        flags: default_local_flags(false),
    };
    let id2 = LocalIdentity {
        node_name: String::from("n2@127.0.0.1"),
        cookie: String::from("cookie_alive"),
        creation: 1,
        flags: default_local_flags(false),
    };
    let out_task = tokio::spawn(async move {
        let mut s = a;
        handshake_outbound(&mut s, &id1, HandshakeFrameMode::Packet2, Some("n2@127.0.0.1")).await
    });
    let in_task = tokio::spawn(async move {
        let mut s = b;
        handshake_inbound(
            &mut s,
            &id2,
            HandshakeFrameMode::Packet2,
            |_| InboundAcceptDecision::Alive, // Peer already connected -> MUST send `salive` and verify `strue`!
        )
        .await
    });
    let (out_res, in_res) = tokio::join!(out_task, in_task);
    assert_eq!(out_res.unwrap().unwrap().node_name, "n2@127.0.0.1");
    assert_eq!(in_res.unwrap().unwrap().node_name, "n1@127.0.0.1");

    // 2. P0-2: Large O(N) map equality + symmetric duplicate-key map equality.
    let mut entries_a = Vec::with_capacity(2000);
    let mut entries_b = Vec::with_capacity(2000);
    for i in 0..2000i64 {
        entries_a.push((Term::FixInt(i), Term::FixInt(i * 3)));
        entries_b.push((Term::FixInt(1999 - i), Term::FixInt((1999 - i) * 3)));
    }
    assert_eq!(Term::Map(entries_a), Term::Map(entries_b));

    let dup_a = Term::Map(vec![
        (Term::FixInt(1), Term::atom("x")),
        (Term::FixInt(1), Term::atom("x")),
    ]);
    let dup_b = Term::Map(vec![
        (Term::FixInt(1), Term::atom("x")),
        (Term::FixInt(2), Term::atom("y")),
    ]);
    assert_ne!(dup_a, dup_b);
    assert_ne!(dup_b, dup_a);

    // 3. P0-3: Inbound atom cache preserves multiple slots for same atom, and encode error never mutates cache.
    let mut in_cache = AtomCache::new();
    let hdr: &[u8] = &[
        2,  // num_atoms = 2
        0x88, // flags byte 0: nibble0=0x8 (new, seg0), nibble1=0x8 (new, seg0)
        0x00, // flags byte 1: long_atoms=0
        1, 3, b'f', b'o', b'o', // slot 1 = "foo"
        2, 3, b'f', b'o', b'o', // slot 2 = "foo"
    ];
    let (table, consumed) = decode_dist_atom_table(hdr, &mut in_cache, &EtfLimits::default()).unwrap();
    assert_eq!(consumed, hdr.len());
    assert_eq!(table.get(0), Some("foo"));
    assert_eq!(table.get(1), Some("foo"));
    assert_eq!(in_cache.get(1), Some("foo"));
    assert_eq!(in_cache.get(2), Some("foo"));

    let mut out_cache = AtomCache::new();
    let bad_encode = encode_dist_frame(
        &Term::Tuple(vec![Term::atom("new_atom_ctrl")]),
        Some(&Term::Float(f64::NAN)),
        &mut out_cache,
    );
    assert!(matches!(bad_encode, Err(EtfError::InvalidFloat(_))));
    // Outbound cache MUST remain completely untouched after failed encode!
    assert!((0..2048u16).all(|slot| out_cache.get(slot).is_none()));

    // 4. P1-1: LIST_EXT normalization on decode & duplicate map key detection.
    let limits = EtfLimits::default();
    let zero_list = [131u8, 108, 0, 0, 0, 0, 97, 5];
    assert_eq!(decode_etf(&zero_list, &limits).unwrap(), Term::FixInt(5));

    let nested_list = [131u8, 108, 0, 0, 0, 1, 97, 1, 108, 0, 0, 0, 1, 97, 2, 106];
    assert_eq!(
        decode_etf(&nested_list, &limits).unwrap(),
        Term::List(vec![Term::FixInt(1), Term::FixInt(2)])
    );

    let dup_map_etf = [
        131u8, 116, 0, 0, 0, 2, // MAP_EXT arity 2
        108, 0, 0, 0, 2, 97, 1, 97, 2, 106, // key1 = [1, 2]
        97, 10, // val1 = 10
        108, 0, 0, 0, 1, 97, 1, 108, 0, 0, 0, 1, 97, 2, 106, // key2 = [1 | [2]]
        97, 20, // val2 = 20
    ];
    assert!(matches!(
        decode_etf(&dup_map_etf, &limits),
        Err(EtfError::DuplicateMapKey)
    ));

    // P2-4: Encoding a manual Term::Map with duplicate keys returns DuplicateMapKey.
    assert!(matches!(encode_etf(&dup_a), Err(EtfError::DuplicateMapKey)));

    // P2-3: Malformed BitBinary hashing inside >8-entry map equality MUST NOT underflow/panic.
    let mut bad_bits_map = Vec::new();
    for i in 0..10i64 {
        bad_bits_map.push((Term::FixInt(i), Term::FixInt(i)));
    }
    bad_bits_map.push((
        Term::BitBinary {
            data: Vec::new(),
            bits: 0,
        },
        Term::atom("empty_bits"),
    ));
    assert_eq!(Term::Map(bad_bits_map.clone()), Term::Map(bad_bits_map));

    // 5. P1-9 + P2-6: i128/u128 tagged tuple, single-arg primitive TupleArgsDeserializer, strict UnitStruct.
    let tagged_u128 = to_tagged_tuple("big", &123_456_789_012_345_678_901u128).unwrap();
    assert_eq!(tagged_u128.as_tuple().map(<[Term]>::len), Some(2));
    let single_u64: u64 = from_tuple_args(&[Term::FixInt(42)]).unwrap();
    assert_eq!(single_u64, 42);

    assert!(from_term::<MyUnitMarker>(&Term::atom("ok")).is_err());
    assert_eq!(
        from_term::<MyUnitMarker>(&Term::atom("my_unit_marker")).unwrap(),
        MyUnitMarker
    );
}
