# `taozi-cluster`

Pure-Rust distributed QUIC + mTLS 1.3 + `postcard` clustering layer for [`taozi`](https://github.com/sllt/taozi) (`#![forbid(unsafe_code)]`).

## Highlights

- **mTLS 1.3 over QUIC (`quinn` + `rustls` `ring`)**: ALPN `"taozi/1"`, bounded pure-Rust ASN.1 DER X.509 node identity verification, zero TCP head-of-line blocking.
- **3-Class Stream Multiplexing**:
  - **Stream 0 (Bi-Directional Control)**: `Hello`, `Heartbeat`, remote `Monitor`/`Down`/`Link`/`Exit`, and watermarked `CancelFrame` tombstone GC.
  - **Streams `1..=K` (Unidirectional Sharded Inbox)**: deterministic `hash(target_addr) % K` (aligning with `Pid.shard`) with strictly non-blocking mailbox admission (`MailboxFull` never HOL-blocks healthy actors).
  - **Reply Stream (Batched Unidirectional)**: independent reply channel bypassing the caller's business mailbox.
- **Zero Global Singletons**: Explicit per-node `CodecRegistry` and pluggable `ClusterDirectory` (`StaticDirectory` built-in, or `taozi-etcd` for anti-split-brain singleton routing).

## Example

```sh
cargo run -p taozi-cluster --features test-pki --example quic_cluster
```

## License

[MIT](https://github.com/sllt/taozi/blob/main/LICENSE)
