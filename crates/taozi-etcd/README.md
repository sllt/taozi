# `taozi-etcd`

Optional strong-consistency, anti-split-brain `etcd` v3 `ClusterDirectory` for [`taozi-cluster`](https://github.com/sllt/taozi/tree/main/crates/taozi-cluster) (`#![forbid(unsafe_code)]`).

## Anti-Split-Brain Invariants

- **`/nodes/<node_name>`** uses `etcd` Leases with serialized background keepalive for ephemeral node address discovery.
- **`/routes/<path>`** strictly **forbids** Leases and physical key deletion — all singleton route mutations use non-Lease optimistic CAS + strictly monotonic `Epoch` + `RouteTombstone` so transient network partitions never cause active-active split brain.
- Includes both `HttpEtcdBackend` (pure-Rust async etcd v3 HTTP/JSON gateway client supporting chunked transfer encoding and atomic `[put, range]` linearizable transactions) and `InMemoryEtcdStore` (deterministic linearizable store with partition fault injection for tests).

## License

[MIT](https://github.com/sllt/taozi/blob/main/LICENSE)
