#![forbid(unsafe_code)]

//! Pluggable etcd v3 KV + Lease backends:
//! - [`HttpEtcdBackend`]: pure-Rust async client for the standard etcd v3 HTTP/JSON
//!   gateway (`/v3/kv/*`, `/v3/lease/*`, zero protoc/C build dependencies), supporting
//!   `Transfer-Encoding: chunked`, `Content-Length`, and atomic linearizable `[put, range]`
//!   transactions with zero post-commit read races.
//! - [`InMemoryEtcdStore`]: linearizable in-memory etcd v3 engine with real global
//!   revisions, CAS `Txn`, Lease TTL expiration, and deterministic partition fault injection.
//!
//! Both backends enforce `DESIGN.md` redline #5 at the storage boundary:
//! attaching a Lease to or physically deleting any `/routes/` key is unconditionally rejected!

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::error::EtcdError;

/// Boxed `Send` future returned by [`EtcdBackend`] methods.
pub type EtcdFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, EtcdError>> + Send + 'a>>;

/// Single key-value entry with etcd v3 revisions and optional Lease attachment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KvEntry {
    pub key: String,
    pub value: Vec<u8>,
    pub create_revision: i64,
    pub mod_revision: i64,
    pub version: i64,
    pub lease_id: i64,
}

/// Optimistic CAS precondition for [`EtcdBackend::txn_put`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompareTarget {
    /// Require key does not currently exist (`create_revision == 0`).
    CreateRevision(i64),
    /// Require key's exact `mod_revision` matches `rev`.
    ModRevision(i64),
}

/// Checks whether `key` belongs to the protected `/routes/` keyspace where
/// Leases and physical deletes are strictly forbidden (`DESIGN.md` redline #5).
///
/// Compares the rightmost occurrence of `/routes/` vs `/nodes/` so even a custom
/// prefix containing `"/routes/"` (e.g. `"/prod/routes/c1/nodes/node_a"`) does
/// not false-positive on node keys while every route key is strictly protected.
#[inline]
pub fn is_route_key(key: &str) -> bool {
    let route_pos = key
        .rfind("/routes/")
        .or_else(|| key.starts_with("routes/").then_some(0));
    let Some(rp) = route_pos else {
        return false;
    };
    let node_pos = key
        .rfind("/nodes/")
        .or_else(|| key.starts_with("nodes/").then_some(0));
    match node_pos {
        Some(np) => rp > np,
        None => true,
    }
}

/// Validates redline #5 before executing any PUT.
#[inline]
fn check_put_redline(key: &str, lease_id: Option<i64>) -> Result<(), EtcdError> {
    if is_route_key(key) && lease_id.is_some_and(|id| id != 0) {
        return Err(EtcdError::ForbiddenLeaseOnRoute(key.to_owned()));
    }
    Ok(())
}

/// Validates redline #5 before executing any DELETE.
#[inline]
fn check_delete_redline(key: &str) -> Result<(), EtcdError> {
    if is_route_key(key) {
        return Err(EtcdError::ForbiddenDeleteOnRoute(key.to_owned()));
    }
    Ok(())
}

/// Linearizable etcd v3 KV + Lease backend abstraction.
pub trait EtcdBackend: Send + Sync + 'static {
    /// Grants a new Lease with time-to-live `ttl_secs`, returning its `lease_id`.
    fn lease_grant(&self, ttl_secs: i64) -> EtcdFuture<'_, i64>;

    /// Refreshes an active Lease's TTL.
    fn lease_keep_alive_once(&self, lease_id: i64) -> EtcdFuture<'_, i64>;

    /// Revokes a Lease and deletes all keys attached to it (NEVER `/routes/`).
    fn lease_revoke(&self, lease_id: i64) -> EtcdFuture<'_, ()>;

    /// Reads a single exact key.
    fn get<'a>(&'a self, key: &'a str) -> EtcdFuture<'a, Option<KvEntry>>;

    /// Reads all keys starting with `prefix` in lexicographic order.
    fn get_prefix<'a>(&'a self, prefix: &'a str) -> EtcdFuture<'a, Vec<KvEntry>>;

    /// Unconditionally puts `key -> value` with optional `lease_id` (forbidden on `/routes/`!).
    fn put<'a>(
        &'a self,
        key: &'a str,
        value: Vec<u8>,
        lease_id: Option<i64>,
    ) -> EtcdFuture<'a, KvEntry>;

    /// Physically deletes `key` (unconditionally forbidden on `/routes/`!).
    fn delete<'a>(&'a self, key: &'a str) -> EtcdFuture<'a, bool>;

    /// Atomic CAS transaction: if `compare` holds on `key`, executes `PUT(key, value, lease_id)`
    /// and returns `Ok(Some(new_entry))`; if `compare` fails, returns `Ok(None)`.
    fn txn_put<'a>(
        &'a self,
        key: &'a str,
        compare: CompareTarget,
        value: Vec<u8>,
        lease_id: Option<i64>,
    ) -> EtcdFuture<'a, Option<KvEntry>>;
}

// ============================================================================
// Deterministic Linearizable In-Memory etcd v3 Engine (with Partition Fault Injection)
// ============================================================================

struct LeaseRecord {
    ttl: Duration,
    expires_at: Instant,
}

struct MemState {
    revision: i64,
    next_lease_id: i64,
    kv: BTreeMap<String, KvEntry>,
    leases: BTreeMap<i64, LeaseRecord>,
}

impl MemState {
    fn sweep_expired(&mut self) {
        let now = Instant::now();
        let expired: Vec<i64> = self
            .leases
            .iter()
            .filter_map(|(&id, rec)| (now >= rec.expires_at).then_some(id))
            .collect();
        for id in expired {
            self.revoke_lease_locked(id);
        }
    }

    fn revoke_lease_locked(&mut self, lease_id: i64) {
        if self.leases.remove(&lease_id).is_some() {
            let doomed: Vec<String> = self
                .kv
                .iter()
                .filter_map(|(k, v)| (v.lease_id == lease_id).then_some(k.clone()))
                .collect();
            if !doomed.is_empty() {
                self.revision += 1;
                for k in doomed {
                    debug_assert!(!is_route_key(&k), "redline #5 invariant violated");
                    self.kv.remove(&k);
                }
            }
        }
    }
}

/// Linearizable in-memory etcd v3 store supporting CAS transactions, Lease TTLs,
/// and deterministic partition / lease-expiry fault injection for split-brain tests.
#[derive(Clone)]
pub struct InMemoryEtcdStore {
    state: Arc<Mutex<MemState>>,
}

impl std::fmt::Debug for InMemoryEtcdStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InMemoryEtcdStore").finish_non_exhaustive()
    }
}

impl Default for InMemoryEtcdStore {
    fn default() -> Self {
        Self::new()
    }
}

impl InMemoryEtcdStore {
    /// Creates an empty [`InMemoryEtcdStore`] starting at revision 1.
    pub fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(MemState {
                revision: 1,
                next_lease_id: 1,
                kv: BTreeMap::new(),
                leases: BTreeMap::new(),
            })),
        }
    }

    /// Fault injection: immediately expires all Leases attached to keys matching
    /// `key_prefix` (e.g. `"/taozi/nodes/node_a"`), simulating a network partition
    /// that drops ONLY that node's Lease while leaving non-Lease `/routes/` intact!
    pub fn simulate_partition_expire_leases_for_key_prefix(&self, key_prefix: &str) -> usize {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let lease_ids: Vec<i64> = guard
            .kv
            .iter()
            .filter_map(|(k, v)| {
                (k.starts_with(key_prefix) && v.lease_id != 0).then_some(v.lease_id)
            })
            .collect();
        let count = lease_ids.len();
        for id in lease_ids {
            guard.revoke_lease_locked(id);
        }
        count
    }

    /// Fault injection: expires a specific Lease ID immediately.
    pub fn simulate_expire_lease(&self, lease_id: i64) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.revoke_lease_locked(lease_id);
    }

    /// Inspects raw key presence and attached `lease_id` (for redline #5 assertions).
    pub fn inspect_raw_key(&self, key: &str) -> Option<KvEntry> {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.sweep_expired();
        guard.kv.get(key).cloned()
    }
}

impl EtcdBackend for InMemoryEtcdStore {
    fn lease_grant(&self, ttl_secs: i64) -> EtcdFuture<'_, i64> {
        let ttl_u64 = u64::try_from(ttl_secs.max(1)).unwrap_or(1);
        let ttl = Duration::from_secs(ttl_u64);
        let id = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.sweep_expired();
            let id = guard.next_lease_id;
            guard.next_lease_id += 1;
            guard.leases.insert(
                id,
                LeaseRecord {
                    ttl,
                    expires_at: Instant::now() + ttl,
                },
            );
            id
        };
        Box::pin(async move { Ok(id) })
    }

    fn lease_keep_alive_once(&self, lease_id: i64) -> EtcdFuture<'_, i64> {
        let res = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.sweep_expired();
            if let Some(rec) = guard.leases.get_mut(&lease_id) {
                rec.expires_at = Instant::now() + rec.ttl;
                Ok(i64::try_from(rec.ttl.as_secs()).unwrap_or(i64::MAX))
            } else {
                Err(EtcdError::LeaseNotFound(lease_id))
            }
        };
        Box::pin(async move { res })
    }

    fn lease_revoke(&self, lease_id: i64) -> EtcdFuture<'_, ()> {
        {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.sweep_expired();
            guard.revoke_lease_locked(lease_id);
        }
        Box::pin(async { Ok(()) })
    }

    fn get<'a>(&'a self, key: &'a str) -> EtcdFuture<'a, Option<KvEntry>> {
        let out = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.sweep_expired();
            guard.kv.get(key).cloned()
        };
        Box::pin(async move { Ok(out) })
    }

    fn get_prefix<'a>(&'a self, prefix: &'a str) -> EtcdFuture<'a, Vec<KvEntry>> {
        let out = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.sweep_expired();
            guard
                .kv
                .iter()
                .filter(|(k, _)| k.starts_with(prefix))
                .map(|(_, v)| v.clone())
                .collect::<Vec<_>>()
        };
        Box::pin(async move { Ok(out) })
    }

    fn put<'a>(
        &'a self,
        key: &'a str,
        value: Vec<u8>,
        lease_id: Option<i64>,
    ) -> EtcdFuture<'a, KvEntry> {
        let res = (|| {
            check_put_redline(key, lease_id)?;
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.sweep_expired();
            let lid = lease_id.unwrap_or(0);
            if lid != 0 && !guard.leases.contains_key(&lid) {
                return Err(EtcdError::LeaseNotFound(lid));
            }
            guard.revision += 1;
            let rev = guard.revision;
            let entry = match guard.kv.get(key) {
                Some(prev) => KvEntry {
                    key: key.to_owned(),
                    value,
                    create_revision: prev.create_revision,
                    mod_revision: rev,
                    version: prev.version + 1,
                    lease_id: lid,
                },
                None => KvEntry {
                    key: key.to_owned(),
                    value,
                    create_revision: rev,
                    mod_revision: rev,
                    version: 1,
                    lease_id: lid,
                },
            };
            guard.kv.insert(key.to_owned(), entry.clone());
            Ok(entry)
        })();
        Box::pin(async move { res })
    }

    fn delete<'a>(&'a self, key: &'a str) -> EtcdFuture<'a, bool> {
        let res = (|| {
            check_delete_redline(key)?;
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.sweep_expired();
            let removed = guard.kv.remove(key).is_some();
            if removed {
                guard.revision += 1;
            }
            Ok(removed)
        })();
        Box::pin(async move { res })
    }

    fn txn_put<'a>(
        &'a self,
        key: &'a str,
        compare: CompareTarget,
        value: Vec<u8>,
        lease_id: Option<i64>,
    ) -> EtcdFuture<'a, Option<KvEntry>> {
        let res = (|| {
            check_put_redline(key, lease_id)?;
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.sweep_expired();
            let lid = lease_id.unwrap_or(0);
            if lid != 0 && !guard.leases.contains_key(&lid) {
                return Err(EtcdError::LeaseNotFound(lid));
            }
            let current = guard.kv.get(key);
            let matched = match compare {
                CompareTarget::CreateRevision(expected) => {
                    current.map_or(0, |e| e.create_revision) == expected
                }
                CompareTarget::ModRevision(expected) => {
                    current.map_or(0, |e| e.mod_revision) == expected
                }
            };
            if !matched {
                return Ok(None);
            }
            let prev_create = current.map(|e| e.create_revision);
            let prev_ver = current.map_or(0, |e| e.version);
            guard.revision += 1;
            let rev = guard.revision;
            let entry = KvEntry {
                key: key.to_owned(),
                value,
                create_revision: prev_create.unwrap_or(rev),
                mod_revision: rev,
                version: prev_ver + 1,
                lease_id: lid,
            };
            guard.kv.insert(key.to_owned(), entry.clone());
            Ok(Some(entry))
        })();
        Box::pin(async move { res })
    }
}

// ============================================================================
// Pure-Rust etcd v3 HTTP/JSON Gateway Client (`HttpEtcdBackend`)
// ============================================================================

/// Maximum HTTP response size accepted from the etcd v3 HTTP/JSON gateway (8 MiB).
const MAX_HTTP_RESPONSE_BYTES: usize = 8 * 1024 * 1024;

/// Pure-Rust async client for the standard etcd v3 HTTP/JSON gateway
/// (`/v3/kv/range`, `/v3/kv/put`, `/v3/kv/deleterange`, `/v3/kv/txn`,
/// `/v3/lease/grant`, `/v3/lease/keepalive`, `/v3/lease/revoke`).
#[derive(Clone, Debug)]
pub struct HttpEtcdBackend {
    endpoint_host_port: Result<String, String>,
    request_timeout: Duration,
}

impl HttpEtcdBackend {
    /// Validates `endpoint` (`"127.0.0.1:2379"` or `"http://127.0.0.1:2379"`)
    /// and constructs an [`HttpEtcdBackend`].
    ///
    /// Rejects `https://`, empty hosts, path suffixes, and control/whitespace
    /// characters to prevent HTTP header injection.
    ///
    /// # Errors
    ///
    /// Returns [`EtcdError::Backend`] if `endpoint` is invalid.
    pub fn try_new(endpoint: impl AsRef<str>, request_timeout: Duration) -> Result<Self, EtcdError> {
        let validated = validate_http_endpoint(endpoint.as_ref())
            .map_err(EtcdError::Backend)?;
        Ok(Self {
            endpoint_host_port: Ok(validated),
            request_timeout,
        })
    }

    /// Convenience constructor accepting `"host:port"` or `"http://host:port"`.
    /// If `endpoint` is invalid (e.g. `https://` or contains CRLF), subsequent
    /// requests deterministically fail with [`EtcdError::Backend`].
    pub fn new(endpoint: impl AsRef<str>, request_timeout: Duration) -> Self {
        Self {
            endpoint_host_port: validate_http_endpoint(endpoint.as_ref()),
            request_timeout,
        }
    }

    async fn post_json<Req: Serialize, Resp: for<'de> Deserialize<'de>>(
        &self,
        path: &str,
        body: &Req,
    ) -> Result<Resp, EtcdError> {
        let host_port = self
            .endpoint_host_port
            .as_ref()
            .map_err(|e| EtcdError::Backend(e.clone()))?;
        let json_bytes = serde_json::to_vec(body)
            .map_err(|e| EtcdError::Codec(format!("request serialize error: {e}")))?;

        let raw_resp = tokio::time::timeout(self.request_timeout, async {
            let mut stream = TcpStream::connect(host_port)
                .await
                .map_err(|e| EtcdError::Backend(format!("connect {host_port}: {e}")))?;
            let req = format!(
                "POST {path} HTTP/1.1\r\nHost: {host_port}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                json_bytes.len()
            );
            stream
                .write_all(req.as_bytes())
                .await
                .map_err(|e| EtcdError::Backend(format!("write headers: {e}")))?;
            stream
                .write_all(&json_bytes)
                .await
                .map_err(|e| EtcdError::Backend(format!("write body: {e}")))?;
            stream
                .flush()
                .await
                .map_err(|e| EtcdError::Backend(format!("flush: {e}")))?;

            let mut buf = Vec::with_capacity(4096);
            let mut chunk = [0u8; 4096];
            loop {
                let n = stream
                    .read(&mut chunk)
                    .await
                    .map_err(|e| EtcdError::Backend(format!("read response: {e}")))?;
                if n == 0 {
                    break;
                }
                if buf.len() + n > MAX_HTTP_RESPONSE_BYTES {
                    return Err(EtcdError::Backend(String::from(
                        "etcd HTTP response exceeded 8 MiB bound",
                    )));
                }
                buf.extend_from_slice(&chunk[..n]);
            }
            Ok::<Vec<u8>, EtcdError>(buf)
        })
        .await
        .map_err(|_| EtcdError::Backend(format!("etcd HTTP request to {path} timed out")))??;

        let (status, decoded_body) = parse_http_response(&raw_resp)?;
        if !(200..300).contains(&status) {
            let snippet = String::from_utf8_lossy(&decoded_body);
            return Err(EtcdError::Backend(format!(
                "etcd HTTP {status} on {path}: {snippet}"
            )));
        }
        serde_json::from_slice(&decoded_body)
            .map_err(|e| EtcdError::Codec(format!("etcd response JSON decode on {path}: {e}")))
    }
}

fn validate_http_endpoint(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.starts_with("https://") {
        return Err(String::from(
            "HttpEtcdBackend only supports plain `http://` endpoints; `https://` is not supported",
        ));
    }
    let stripped = trimmed
        .strip_prefix("http://")
        .unwrap_or(trimmed)
        .trim_end_matches('/');
    if stripped.is_empty() {
        return Err(String::from("etcd endpoint must not be empty"));
    }
    if stripped.contains("://") {
        return Err(format!("unsupported scheme in etcd endpoint `{trimmed}`"));
    }
    if stripped
        .chars()
        .any(|c| c.is_control() || c.is_whitespace() || c == '/')
    {
        return Err(format!(
            "etcd endpoint `{trimmed}` contains forbidden whitespace, control, or path characters"
        ));
    }
    Ok(stripped.to_owned())
}

/// Parses an HTTP/1.1 response, supporting both `Transfer-Encoding: chunked`
/// (used by real etcd v3 gRPC-gateway for `/v3/lease/keepalive` and large ranges)
/// and `Content-Length` / close-delimited bodies.
fn parse_http_response(raw: &[u8]) -> Result<(u16, Vec<u8>), EtcdError> {
    let sep = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| EtcdError::Backend(String::from("malformed HTTP response (no header end)")))?;
    let header_str = std::str::from_utf8(&raw[..sep])
        .map_err(|e| EtcdError::Backend(format!("non-UTF8 HTTP headers: {e}")))?;
    let mut lines = header_str.lines();
    let status_line = lines
        .next()
        .ok_or_else(|| EtcdError::Backend(String::from("missing HTTP status line")))?;
    let status_code: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| EtcdError::Backend(format!("invalid HTTP status line: {status_line}")))?;

    let mut is_chunked = false;
    let mut content_length: Option<usize> = None;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case("transfer-encoding")
                && v.to_ascii_lowercase().contains("chunked")
            {
                is_chunked = true;
            } else if k.trim().eq_ignore_ascii_case("content-length") {
                content_length = v.trim().parse::<usize>().ok();
            }
        }
    }

    let raw_body = &raw[sep + 4..];
    let body = if is_chunked {
        decode_chunked_body(raw_body)?
    } else if let Some(cl) = content_length {
        if raw_body.len() < cl {
            return Err(EtcdError::Backend(format!(
                "truncated HTTP body: expected {cl} bytes, got {}",
                raw_body.len()
            )));
        }
        raw_body[..cl].to_vec()
    } else {
        raw_body.to_vec()
    };

    Ok((status_code, body))
}

fn decode_chunked_body(mut input: &[u8]) -> Result<Vec<u8>, EtcdError> {
    let mut out = Vec::new();
    loop {
        let crlf = input
            .windows(2)
            .position(|w| w == b"\r\n")
            .ok_or_else(|| EtcdError::Backend(String::from("malformed chunked HTTP size line")))?;
        let size_line = std::str::from_utf8(&input[..crlf])
            .map_err(|e| EtcdError::Backend(format!("non-UTF8 chunk size: {e}")))?;
        let hex_part = size_line.split(';').next().unwrap_or("").trim();
        let chunk_len = usize::from_str_radix(hex_part, 16)
            .map_err(|e| EtcdError::Backend(format!("invalid chunk size `{hex_part}`: {e}")))?;
        input = &input[crlf + 2..];
        if chunk_len == 0 {
            return Ok(out);
        }
        if out.len().saturating_add(chunk_len) > MAX_HTTP_RESPONSE_BYTES {
            return Err(EtcdError::Backend(String::from(
                "decoded chunked HTTP body exceeded 8 MiB bound",
            )));
        }
        let needed = chunk_len
            .checked_add(2)
            .ok_or_else(|| EtcdError::Backend(String::from("chunk length overflow")))?;
        if input.len() < needed || &input[chunk_len..needed] != b"\r\n" {
            return Err(EtcdError::Backend(String::from(
                "truncated or malformed HTTP chunk body",
            )));
        }
        out.extend_from_slice(&input[..chunk_len]);
        input = &input[needed..];
    }
}

/// Computes etcd's standard exclusive `range_end` for a prefix scan.
fn prefix_range_end(prefix: &str) -> Vec<u8> {
    let mut end = prefix.as_bytes().to_vec();
    for i in (0..end.len()).rev() {
        if end[i] < 0xFF {
            end[i] += 1;
            end.truncate(i + 1);
            return end;
        }
    }
    vec![0]
}

fn parse_i64_str(s: Option<&str>) -> i64 {
    s.and_then(|v| v.parse::<i64>().ok()).unwrap_or(0)
}

#[derive(Deserialize)]
struct WireKv {
    key: String,
    #[serde(default)]
    value: Option<String>,
    #[serde(default)]
    create_revision: Option<String>,
    #[serde(default)]
    mod_revision: Option<String>,
    #[serde(default)]
    version: Option<String>,
    #[serde(default)]
    lease: Option<String>,
}

impl WireKv {
    fn into_entry(self) -> Result<KvEntry, EtcdError> {
        let key_bytes = BASE64
            .decode(self.key.as_bytes())
            .map_err(|e| EtcdError::Codec(format!("base64 key decode: {e}")))?;
        let key = String::from_utf8(key_bytes)
            .map_err(|e| EtcdError::Codec(format!("utf8 key decode: {e}")))?;
        let value = match self.value {
            Some(v) => BASE64
                .decode(v.as_bytes())
                .map_err(|e| EtcdError::Codec(format!("base64 value decode: {e}")))?,
            None => Vec::new(),
        };
        Ok(KvEntry {
            key,
            value,
            create_revision: parse_i64_str(self.create_revision.as_deref()),
            mod_revision: parse_i64_str(self.mod_revision.as_deref()),
            version: parse_i64_str(self.version.as_deref()),
            lease_id: parse_i64_str(self.lease.as_deref()),
        })
    }
}

#[derive(Deserialize)]
struct RangeResp {
    #[serde(default)]
    kvs: Vec<WireKv>,
}

#[derive(Deserialize)]
struct LeaseGrantResp {
    #[serde(rename = "ID")]
    id: String,
}

#[derive(Deserialize)]
struct LeaseKeepAliveResult {
    #[serde(rename = "TTL")]
    ttl: Option<String>,
}

#[derive(Deserialize)]
struct LeaseKeepAliveResp {
    result: Option<LeaseKeepAliveResult>,
}

#[derive(Deserialize)]
struct DeleteResp {
    #[serde(default)]
    deleted: Option<String>,
}

#[derive(Deserialize)]
struct TxnResponseOp {
    #[serde(default)]
    response_range: Option<RangeResp>,
}

#[derive(Deserialize)]
struct TxnResp {
    #[serde(default)]
    succeeded: bool,
    #[serde(default)]
    responses: Vec<TxnResponseOp>,
}

impl TxnResp {
    fn extract_atomic_range_entry(self) -> Result<KvEntry, EtcdError> {
        for op in self.responses {
            if let Some(range) = op.response_range
                && let Some(kv) = range.kvs.into_iter().next()
            {
                return kv.into_entry();
            }
        }
        Err(EtcdError::Backend(String::from(
            "etcd txn response missing atomic response_range entry",
        )))
    }
}

impl EtcdBackend for HttpEtcdBackend {
    fn lease_grant(&self, ttl_secs: i64) -> EtcdFuture<'_, i64> {
        Box::pin(async move {
            let body = serde_json::json!({ "TTL": ttl_secs.max(1) });
            let resp: LeaseGrantResp = self.post_json("/v3/lease/grant", &body).await?;
            resp.id
                .parse::<i64>()
                .map_err(|e| EtcdError::Codec(format!("invalid lease ID `{}`: {e}", resp.id)))
        })
    }

    fn lease_keep_alive_once(&self, lease_id: i64) -> EtcdFuture<'_, i64> {
        Box::pin(async move {
            let body = serde_json::json!({ "ID": lease_id.to_string() });
            let resp: LeaseKeepAliveResp = self.post_json("/v3/lease/keepalive", &body).await?;
            let ttl = resp
                .result
                .and_then(|r| r.ttl)
                .and_then(|s| s.parse::<i64>().ok())
                .unwrap_or(0);
            if ttl <= 0 {
                return Err(EtcdError::LeaseNotFound(lease_id));
            }
            Ok(ttl)
        })
    }

    fn lease_revoke(&self, lease_id: i64) -> EtcdFuture<'_, ()> {
        Box::pin(async move {
            let body = serde_json::json!({ "ID": lease_id.to_string() });
            let _: serde_json::Value = self.post_json("/v3/lease/revoke", &body).await?;
            Ok(())
        })
    }

    fn get<'a>(&'a self, key: &'a str) -> EtcdFuture<'a, Option<KvEntry>> {
        Box::pin(async move {
            let body = serde_json::json!({ "key": BASE64.encode(key.as_bytes()) });
            let resp: RangeResp = self.post_json("/v3/kv/range", &body).await?;
            match resp.kvs.into_iter().next() {
                Some(kv) => Ok(Some(kv.into_entry()?)),
                None => Ok(None),
            }
        })
    }

    fn get_prefix<'a>(&'a self, prefix: &'a str) -> EtcdFuture<'a, Vec<KvEntry>> {
        Box::pin(async move {
            let body = serde_json::json!({
                "key": BASE64.encode(prefix.as_bytes()),
                "range_end": BASE64.encode(prefix_range_end(prefix)),
            });
            let resp: RangeResp = self.post_json("/v3/kv/range", &body).await?;
            let mut out = Vec::with_capacity(resp.kvs.len());
            for kv in resp.kvs {
                out.push(kv.into_entry()?);
            }
            Ok(out)
        })
    }

    fn put<'a>(
        &'a self,
        key: &'a str,
        value: Vec<u8>,
        lease_id: Option<i64>,
    ) -> EtcdFuture<'a, KvEntry> {
        Box::pin(async move {
            check_put_redline(key, lease_id)?;
            let key_b64 = BASE64.encode(key.as_bytes());
            let val_b64 = BASE64.encode(&value);
            let lid = lease_id.unwrap_or(0);
            let mut put_req = serde_json::json!({
                "key": key_b64,
                "value": val_b64,
            });
            if lid != 0 {
                put_req["lease"] = serde_json::json!(lid.to_string());
            }
            // Linearizable atomic `[put, range]` in a single `/v3/kv/txn`!
            let body = serde_json::json!({
                "compare": [],
                "success": [
                    { "request_put": put_req },
                    { "request_range": { "key": key_b64 } }
                ],
                "failure": [],
            });
            let resp: TxnResp = self.post_json("/v3/kv/txn", &body).await?;
            resp.extract_atomic_range_entry()
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> EtcdFuture<'a, bool> {
        Box::pin(async move {
            check_delete_redline(key)?;
            let body = serde_json::json!({ "key": BASE64.encode(key.as_bytes()) });
            let resp: DeleteResp = self.post_json("/v3/kv/deleterange", &body).await?;
            Ok(parse_i64_str(resp.deleted.as_deref()) > 0)
        })
    }

    fn txn_put<'a>(
        &'a self,
        key: &'a str,
        compare: CompareTarget,
        value: Vec<u8>,
        lease_id: Option<i64>,
    ) -> EtcdFuture<'a, Option<KvEntry>> {
        Box::pin(async move {
            check_put_redline(key, lease_id)?;
            let key_b64 = BASE64.encode(key.as_bytes());
            let val_b64 = BASE64.encode(&value);
            let cmp = match compare {
                CompareTarget::CreateRevision(rev) => serde_json::json!({
                    "key": key_b64,
                    "result": "EQUAL",
                    "target": "CREATE",
                    "create_revision": rev.to_string(),
                }),
                CompareTarget::ModRevision(rev) => serde_json::json!({
                    "key": key_b64,
                    "result": "EQUAL",
                    "target": "MOD",
                    "mod_revision": rev.to_string(),
                }),
            };
            let lid = lease_id.unwrap_or(0);
            let mut put_req = serde_json::json!({
                "key": key_b64,
                "value": val_b64,
            });
            if lid != 0 {
                put_req["lease"] = serde_json::json!(lid.to_string());
            }
            // Linearizable atomic `[put, range]` inside ONE `/v3/kv/txn` (zero post-commit read race!).
            let body = serde_json::json!({
                "compare": [cmp],
                "success": [
                    { "request_put": put_req },
                    { "request_range": { "key": key_b64 } }
                ],
                "failure": [],
            });
            let resp: TxnResp = self.post_json("/v3/kv/txn", &body).await?;
            if !resp.succeeded {
                return Ok(None);
            }
            Ok(Some(resp.extract_atomic_range_entry()?))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn route_key_detection_and_http_chunked_decoding() {
        assert!(is_route_key("/taozi/routes/engine/book"));
        assert!(is_route_key("/routes/book"));
        assert!(is_route_key("routes/book"));
        assert!(!is_route_key("/taozi/nodes/node_a"));
        // Custom prefix containing `/routes/` MUST NOT false-positive on `/nodes/`!
        assert!(!is_route_key("/prod/routes/c1/nodes/node_a"));
        assert!(is_route_key("/prod/routes/c1/routes/book"));

        // Endpoint validation rejects https:// and CRLF injection.
        assert!(HttpEtcdBackend::try_new("https://127.0.0.1:2379", Duration::from_secs(1)).is_err());
        assert!(
            HttpEtcdBackend::try_new("127.0.0.1:2379\r\nX-Injected: 1", Duration::from_secs(1))
                .is_err()
        );
        assert!(HttpEtcdBackend::try_new("http://127.0.0.1:2379/", Duration::from_secs(1)).is_ok());

        // Chunked HTTP/1.1 response decoding (with chunk extension).
        let raw = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n7;ext=1\r\n{\"a\":1,\r\n6\r\n\"b\":2}\r\n0\r\n\r\n";
        let (status, body) = parse_http_response(raw).unwrap();
        assert_eq!(status, 200);
        assert_eq!(body, br#"{"a":1,"b":2}"#);
    }
}
