#![forbid(unsafe_code)]

//! Embedded pure-Rust HTTP/1.1 + JSON + live HTML Web Observer (`O1.1`).
//!
//! Endpoints:
//! - `GET /` -> Self-contained live HTML/CSS/JS monitoring dashboard
//! - `GET /api/snapshot` -> JSON [`SystemSnapshotDto`] (Tier A, Tier B shards, actors, supervision tree)
//! - `GET /api/deadlocks` -> JSON `Vec<DeadlockCycleDto>`
//! - `GET /api/inspect/<id>` -> Cross-mode serial-boundary JSON [`ActorInspectDto`]
//! - `POST /api/timing?enabled=true|false` -> Toggle hot-path turn timing dynamically
//!   (requires non-simple `X-Taozi-Observer: 1` header to prevent cross-origin CSRF)

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use taozi::{ActorSystem, InspectError};
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio::task::{JoinHandle, JoinSet};

use crate::model::{ActorInspectDto, DeadlockCycleDto, SystemSnapshotDto};

/// Hard cap on inbound HTTP request header bytes (prevents OOM from malformed clients).
const MAX_HTTP_HEADER_BYTES: usize = 8 * 1024;

/// Configuration for [`WebObserverServer`].
#[derive(Clone, Debug)]
pub struct WebObserverConfig {
    /// Local TCP socket address to bind (e.g. `127.0.0.1:0` or `127.0.0.1:9090`).
    pub bind_addr: SocketAddr,
    /// Maximum concurrent HTTP connections served simultaneously.
    pub max_connections: usize,
    /// Read/write timeout per HTTP request.
    pub request_timeout: Duration,
    /// Timeout passed to `ActorSystem::inspect_actor_by_id`.
    pub inspect_timeout: Duration,
}

impl WebObserverConfig {
    /// Creates a [`WebObserverConfig`] bound to `bind_addr` with safe defaults.
    pub fn new(bind_addr: SocketAddr) -> Self {
        Self {
            bind_addr,
            max_connections: 64,
            request_timeout: Duration::from_secs(5),
            inspect_timeout: Duration::from_secs(2),
        }
    }

    /// Sets maximum concurrent connections (clamped to `>= 1`).
    #[must_use]
    pub fn with_max_connections(mut self, limit: usize) -> Self {
        self.max_connections = limit.max(1);
        self
    }

    /// Sets per-request I/O timeout.
    #[must_use]
    pub const fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// Sets serial-boundary actor inspection timeout.
    #[must_use]
    pub const fn with_inspect_timeout(mut self, timeout: Duration) -> Self {
        self.inspect_timeout = timeout;
        self
    }
}

/// Errors returned by [`WebObserverServer`].
#[derive(Debug, Error)]
pub enum WebObserverError {
    /// TCP bind failed.
    #[error("failed to bind Web Observer listener: {0}")]
    Bind(#[from] std::io::Error),
}

/// Handle to a running embedded HTTP/JSON + HTML Web Observer bound to one [`ActorSystem`].
pub struct WebObserverServer {
    local_addr: SocketAddr,
    shutdown_tx: watch::Sender<bool>,
    accept_task: Option<JoinHandle<()>>,
}

impl Drop for WebObserverServer {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(h) = self.accept_task.take() {
            h.abort();
        }
    }
}

impl WebObserverServer {
    /// Starts the embedded Web Observer HTTP server on `config.bind_addr`.
    ///
    /// # Errors
    ///
    /// Returns [`WebObserverError::Bind`] if binding the TCP listener fails.
    pub async fn start(
        system: ActorSystem,
        config: WebObserverConfig,
    ) -> Result<Self, WebObserverError> {
        let listener = TcpListener::bind(config.bind_addr).await?;
        let local_addr = listener.local_addr()?;
        let loopback_only = local_addr.ip().is_loopback();
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let conn_sem = Arc::new(Semaphore::new(config.max_connections.max(1)));
        let cfg = Arc::new(config);

        let accept_task = tokio::spawn(async move {
            let mut active_conns: JoinSet<()> = JoinSet::new();
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    Some(_) = active_conns.join_next(), if !active_conns.is_empty() => {}
                    accepted = listener.accept() => {
                        let Ok((stream, _peer)) = accepted else {
                            // Brief backoff prevents 100% CPU busy-spin on `EMFILE` / transient errors.
                            tokio::time::sleep(Duration::from_millis(10)).await;
                            continue;
                        };
                        let Ok(permit) = Arc::clone(&conn_sem).try_acquire_owned() else {
                            drop(stream);
                            continue;
                        };
                        let sys = system.clone();
                        let c = Arc::clone(&cfg);
                        let conn_shutdown = shutdown_rx.clone();
                        active_conns.spawn(async move {
                            let _permit = permit;
                            let _ = handle_http_connection(stream, sys, c, loopback_only, conn_shutdown).await;
                        });
                    }
                }
            }
            // Cancel and drain all in-flight HTTP connections promptly on shutdown!
            active_conns.abort_all();
            while active_conns.join_next().await.is_some() {}
        });

        Ok(Self {
            local_addr,
            shutdown_tx,
            accept_task: Some(accept_task),
        })
    }

    /// Returns the actual bound TCP socket address (useful when bound to port `0`).
    #[inline]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Returns the base HTTP URL (`http://<local_addr>`).
    pub fn url(&self) -> String {
        format!("http://{}", self.local_addr)
    }

    /// Gracefully stops accepting new connections and awaits cancellation of in-flight connections.
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(h) = self.accept_task.take() {
            let _ = h.await;
        }
    }
}

enum HeaderReadOutcome {
    Complete(usize),
    EofEmpty,
    Truncated,
    HeaderTooLarge,
    IoError,
    Timeout,
    Shutdown,
}

async fn read_http_headers(
    stream: &mut TcpStream,
    buf: &mut Vec<u8>,
    timeout: Duration,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> HeaderReadOutcome {
    let mut chunk = [0u8; 1024];
    let read_fut = async {
        loop {
            let n = match stream.read(&mut chunk).await {
                Ok(0) => {
                    return if buf.is_empty() {
                        HeaderReadOutcome::EofEmpty
                    } else {
                        HeaderReadOutcome::Truncated
                    };
                }
                Ok(n) => n,
                Err(_) => return HeaderReadOutcome::IoError,
            };
            let prev_len = buf.len();
            let search_start = prev_len.saturating_sub(3);
            buf.extend_from_slice(&chunk[..n]);
            if let Some(rel) = buf[search_start..].windows(4).position(|w| w == b"\r\n\r\n") {
                let header_end = search_start + rel + 4;
                if header_end > MAX_HTTP_HEADER_BYTES {
                    return HeaderReadOutcome::HeaderTooLarge;
                }
                return HeaderReadOutcome::Complete(header_end);
            }
            if buf.len() > MAX_HTTP_HEADER_BYTES {
                return HeaderReadOutcome::HeaderTooLarge;
            }
        }
    };

    tokio::select! {
        biased;
        _ = shutdown_rx.changed() => HeaderReadOutcome::Shutdown,
        res = tokio::time::timeout(timeout, read_fut) => {
            res.unwrap_or(HeaderReadOutcome::Timeout)
        }
    }
}

async fn handle_http_connection(
    mut stream: TcpStream,
    system: ActorSystem,
    cfg: Arc<WebObserverConfig>,
    loopback_only: bool,
    mut shutdown_rx: watch::Receiver<bool>,
) -> std::io::Result<()> {
    let mut buf = Vec::with_capacity(1024);
    let outcome = read_http_headers(&mut stream, &mut buf, cfg.request_timeout, &mut shutdown_rx).await;

    let (status, content_type, body) = match outcome {
        HeaderReadOutcome::Complete(head_end) => {
            route_request(&buf[..head_end], &system, &cfg, loopback_only).await
        }
        HeaderReadOutcome::EofEmpty | HeaderReadOutcome::IoError | HeaderReadOutcome::Shutdown => {
            return Ok(());
        }
        HeaderReadOutcome::Truncated => (
            "400 Bad Request",
            "application/json",
            br#"{"error":"truncated_request"}"#.to_vec(),
        ),
        HeaderReadOutcome::HeaderTooLarge => (
            "431 Request Header Fields Too Large",
            "application/json",
            br#"{"error":"header_too_large"}"#.to_vec(),
        ),
        HeaderReadOutcome::Timeout => (
            "408 Request Timeout",
            "application/json",
            br#"{"error":"request_timeout"}"#.to_vec(),
        ),
    };

    let header = format!(
        "HTTP/1.1 {status}\r\n\
         Content-Type: {content_type}\r\n\
         Content-Length: {}\r\n\
         Cache-Control: no-store\r\n\
         X-Content-Type-Options: nosniff\r\n\
         Connection: close\r\n\
         \r\n",
        body.len()
    );

    let _ = tokio::time::timeout(cfg.request_timeout, async {
        stream.write_all(header.as_bytes()).await?;
        stream.write_all(&body).await?;
        stream.flush().await
    })
    .await;
    Ok(())
}

fn is_loopback_host(host: &str) -> bool {
    let trimmed = host.trim();
    if trimmed.is_empty() {
        return false;
    }
    // Strip optional `:port`, handling bracketed IPv6 `[::1]:8080`.
    let hostname = if let Some(rest) = trimmed.strip_prefix('[') {
        rest.split_once(']').map_or("", |(h, _)| h)
    } else {
        trimmed.split_once(':').map_or(trimmed, |(h, _)| h)
    };
    hostname.eq_ignore_ascii_case("localhost") || hostname == "127.0.0.1" || hostname == "::1"
}

#[allow(clippy::too_many_lines)]
async fn route_request(
    raw_head: &[u8],
    system: &ActorSystem,
    cfg: &WebObserverConfig,
    loopback_only: bool,
) -> (&'static str, &'static str, Vec<u8>) {
    let Ok(head_str) = std::str::from_utf8(raw_head) else {
        return (
            "400 Bad Request",
            "application/json",
            br#"{"error":"invalid_utf8"}"#.to_vec(),
        );
    };

    let mut lines = head_str.split("\r\n");
    let first_line = lines.next().unwrap_or("");
    let mut parts = first_line.split(' ');
    let (Some(method), Some(target), Some(version), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return (
            "400 Bad Request",
            "application/json",
            br#"{"error":"malformed_request_line"}"#.to_vec(),
        );
    };
    if !matches!(version, "HTTP/1.0" | "HTTP/1.1") || !target.starts_with('/') {
        return (
            "400 Bad Request",
            "application/json",
            br#"{"error":"malformed_request_line"}"#.to_vec(),
        );
    }

    let mut host_header: Option<&str> = None;
    let mut observer_csrf_header = false;
    for line in lines {
        if line.is_empty() {
            break;
        }
        if let Some((name, val)) = line.split_once(':') {
            let key = name.trim();
            let val = val.trim();
            if key.eq_ignore_ascii_case("host") {
                host_header = Some(val);
            } else if key.eq_ignore_ascii_case("x-taozi-observer") && val == "1" {
                observer_csrf_header = true;
            }
        }
    }

    // DNS-rebinding defense: when listening on loopback, reject non-loopback `Host` headers.
    if loopback_only
        && let Some(host) = host_header
        && !is_loopback_host(host)
    {
        return (
            "403 Forbidden",
            "application/json",
            br#"{"error":"forbidden_host"}"#.to_vec(),
        );
    }

    let (path, query) = target.split_once('?').unwrap_or((target, ""));

    match (method, path) {
        ("GET", "/" | "/index.html") => (
            "200 OK",
            "text/html; charset=utf-8",
            DASHBOARD_HTML.as_bytes().to_vec(),
        ),
        ("GET", "/api/snapshot") => {
            let sys = system.clone();
            match tokio::task::spawn_blocking(move || {
                let snap = sys.stats_snapshot();
                SystemSnapshotDto::from(&snap)
            })
            .await
            {
                Ok(dto) => json_ok(&dto),
                Err(_) => (
                    "500 Internal Server Error",
                    "application/json",
                    br#"{"error":"snapshot_failed"}"#.to_vec(),
                ),
            }
        }
        ("GET", "/api/deadlocks") => {
            let sys = system.clone();
            match tokio::task::spawn_blocking(move || {
                let cycles = sys.detect_deadlock_cycles();
                cycles
                    .iter()
                    .map(DeadlockCycleDto::from)
                    .collect::<Vec<_>>()
            })
            .await
            {
                Ok(dtos) => json_ok(&dtos),
                Err(_) => (
                    "500 Internal Server Error",
                    "application/json",
                    br#"{"error":"deadlock_scan_failed"}"#.to_vec(),
                ),
            }
        }
        ("GET", p) if p.starts_with("/api/inspect/") => {
            let id_str = &p["/api/inspect/".len()..];
            let Ok(id) = id_str.parse::<u64>() else {
                return (
                    "400 Bad Request",
                    "application/json",
                    br#"{"error":"invalid_actor_id"}"#.to_vec(),
                );
            };
            match system.inspect_actor_by_id(id, cfg.inspect_timeout).await {
                Ok(report) => {
                    let dto = ActorInspectDto::from(&report);
                    json_ok(&dto)
                }
                Err(InspectError::NotFound) => (
                    "404 Not Found",
                    "application/json",
                    br#"{"error":"not_found"}"#.to_vec(),
                ),
                Err(InspectError::TargetStopped) => (
                    "410 Gone",
                    "application/json",
                    br#"{"error":"target_stopped"}"#.to_vec(),
                ),
                Err(InspectError::Overloaded) => (
                    "429 Too Many Requests",
                    "application/json",
                    br#"{"error":"inspect_overloaded"}"#.to_vec(),
                ),
                Err(InspectError::SelfInspect) => (
                    "409 Conflict",
                    "application/json",
                    br#"{"error":"self_inspect"}"#.to_vec(),
                ),
                Err(InspectError::Timeout) => (
                    "504 Gateway Timeout",
                    "application/json",
                    br#"{"error":"inspect_timeout"}"#.to_vec(),
                ),
                Err(InspectError::SystemShutdown) => (
                    "503 Service Unavailable",
                    "application/json",
                    br#"{"error":"system_shutdown"}"#.to_vec(),
                ),
            }
        }
        ("POST", "/api/timing") => {
            // Require non-simple custom header to prevent cross-origin CSRF via browser forms/fetch.
            if !observer_csrf_header {
                return (
                    "403 Forbidden",
                    "application/json",
                    br#"{"error":"missing_csrf_header"}"#.to_vec(),
                );
            }
            let enabled = query
                .split('&')
                .find_map(|pair| pair.strip_prefix("enabled="))
                .and_then(|v| match v {
                    "true" | "1" => Some(true),
                    "false" | "0" => Some(false),
                    _ => None,
                });
            let Some(flag) = enabled else {
                return (
                    "400 Bad Request",
                    "application/json",
                    br#"{"error":"missing_or_invalid_enabled_param"}"#.to_vec(),
                );
            };
            system.set_diagnostics_timing(flag);
            let payload =
                serde_json::json!({ "timing_enabled": system.diagnostics_timing_enabled() });
            json_ok(&payload)
        }
        _ => (
            "404 Not Found",
            "application/json",
            br#"{"error":"not_found"}"#.to_vec(),
        ),
    }
}

fn json_ok<T: serde::Serialize>(val: &T) -> (&'static str, &'static str, Vec<u8>) {
    match serde_json::to_vec(val) {
        Ok(bytes) => ("200 OK", "application/json", bytes),
        Err(_) => (
            "500 Internal Server Error",
            "application/json",
            br#"{"error":"json_serialize_failed"}"#.to_vec(),
        ),
    }
}

/// Self-contained dark-mode HTML/CSS/JS live Web Observer UI (zero CDN dependencies).
const DASHBOARD_HTML: &str = r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Taozi Observer</title>
<style>
  :root { --bg:#0d1117; --card:#161b22; --border:#30363d; --fg:#e6edf3; --muted:#8b949e; --accent:#58a6ff; --ok:#3fb950; --warn:#d29922; --err:#f85149; }
  body { margin:0; font-family:ui-monospace,SFMono-Regular,Menlo,monospace; background:var(--bg); color:var(--fg); padding:16px; }
  h1,h2 { margin:0 0 10px 0; font-size:16px; }
  .bar { display:flex; gap:16px; align-items:center; flex-wrap:wrap; background:var(--card); border:1px solid var(--border); padding:12px; border-radius:8px; margin-bottom:16px; }
  .grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(320px,1fr)); gap:16px; margin-bottom:16px; }
  .card { background:var(--card); border:1px solid var(--border); border-radius:8px; padding:12px; }
  .badge { padding:2px 8px; border-radius:12px; font-size:12px; background:#21262d; }
  .ok { color:var(--ok); } .err { color:var(--err); font-weight:bold; } .warn { color:var(--warn); }
  table { width:100%; border-collapse:collapse; font-size:12px; }
  th,td { text-align:left; padding:4px 6px; border-bottom:1px solid var(--border); }
  button { background:#21262d; color:var(--fg); border:1px solid var(--border); border-radius:6px; padding:4px 10px; cursor:pointer; font-family:inherit; }
  button:hover { border-color:var(--accent); }
  pre { background:#010409; padding:10px; border-radius:6px; overflow:auto; max-height:280px; font-size:12px; }
  .meter { height:8px; background:#21262d; border-radius:4px; overflow:hidden; }
  .meter > div { height:100%; background:var(--accent); }
</style>
</head>
<body>
<div class="bar">
  <strong>Taozi Observer</strong>
  <span id="node" class="badge">node: -</span>
  <span id="counts" class="badge">actors: 0</span>
  <span id="msgs" class="badge">msgs: 0</span>
  <span id="deadlockBadge" class="badge ok">deadlocks: 0</span>
  <button id="toggleTiming" onclick="toggleTiming()">Timing: OFF</button>
</div>
<div id="deadlockBox" class="card" style="display:none;border-color:var(--err);margin-bottom:16px;">
  <h2 class="err">Detected Sync Wait-Cycle Deadlocks</h2>
  <ul id="deadlockList"></ul>
</div>
<div class="grid">
  <div class="card">
    <h2>Tier A (Shared) &amp; Tier B (Pinned) Shards</h2>
    <div id="shards"></div>
  </div>
  <div class="card">
    <h2>Supervision Tree</h2>
    <table><thead><tr><th>Actor</th><th>Tier</th><th>Mailbox</th><th>Msgs</th><th>Restarts</th><th></th></tr></thead>
    <tbody id="treeBody"></tbody></table>
  </div>
</div>
<div class="card">
  <h2>Serial-Boundary Actor Inspector</h2>
  <pre id="inspectOut">Click "Inspect" on any Shared or Pinned (!Send) actor above...</pre>
</div>
<script>
let currentTiming = false;
let refreshInFlight = false;
async function refresh() {
  if (refreshInFlight) return;
  refreshInFlight = true;
  try {
    const [snapRes, dlRes] = await Promise.all([fetch('/api/snapshot'), fetch('/api/deadlocks')]);
    if (!snapRes.ok || !dlRes.ok) return;
    const snap = await snapRes.json();
    const dls = await dlRes.json();
    currentTiming = snap.timing_enabled;
    document.getElementById('node').textContent = 'node: ' + snap.node_name + ' (' + snap.uptime_millis + 'ms)';
    document.getElementById('counts').textContent = 'live: ' + snap.total_live_actors + ' (shared ' + snap.shared_actor_count + ', pinned ' + snap.pinned_actor_count + ')';
    document.getElementById('msgs').textContent = 'msgs: ' + snap.total_messages_processed + ' | restarts: ' + snap.total_restarts;
    document.getElementById('toggleTiming').textContent = 'Timing: ' + (currentTiming ? 'ON' : 'OFF');
    const dlBadge = document.getElementById('deadlockBadge');
    dlBadge.textContent = 'deadlocks: ' + dls.length;
    dlBadge.className = 'badge ' + (dls.length ? 'err' : 'ok');
    const dlBox = document.getElementById('deadlockBox');
    dlBox.style.display = dls.length ? 'block' : 'none';
    document.getElementById('deadlockList').innerHTML = dls.map(c => '<li>' + escapeHtml(c.summary) + '</li>').join('');
    let shardHtml = '<div style="margin-bottom:8px;">Shared Pool: ' + snap.shared_worker_count + ' workers, ' + snap.shared_actor_count + ' actors</div>';
    for (const sh of snap.pinned_shards) {
      shardHtml += '<div style="margin-bottom:8px;">Pinned#' + sh.shard + ': ' + sh.actor_count + ' actors, queue ' + sh.total_mailbox_len + '/' + sh.total_mailbox_capacity + ' (max ' + sh.max_watermark_pct + '%, wakes=' + sh.remote_wakeups + ', fast=' + sh.local_fast_enqueues + ')<div class="meter"><div style="width:' + sh.max_watermark_pct + '%"></div></div></div>';
    }
    document.getElementById('shards').innerHTML = shardHtml;
    document.getElementById('treeBody').innerHTML = snap.supervision_tree.map(r => {
      const tier = r.shard !== null ? ('pinned#' + r.shard) : 'shared';
      return '<tr><td>' + escapeHtml(r.prefix + r.label) + '</td><td>' + tier + '</td><td>' + r.mailbox_len + '/' + r.mailbox_capacity + '</td><td>' + r.messages_processed + '</td><td>' + r.restarts + '</td><td><button onclick="inspectActor(' + r.id + ')">Inspect</button></td></tr>';
    }).join('');
  } catch (e) {
    console.error('observer refresh failed', e);
  } finally {
    refreshInFlight = false;
  }
}
async function inspectActor(id) {
  try {
    const res = await fetch('/api/inspect/' + id);
    const data = await res.json();
    document.getElementById('inspectOut').textContent = JSON.stringify(data, null, 2);
  } catch (e) {
    document.getElementById('inspectOut').textContent = 'Inspect failed: ' + e;
  }
}
async function toggleTiming() {
  try {
    await fetch('/api/timing?enabled=' + (!currentTiming), {
      method: 'POST',
      headers: { 'X-Taozi-Observer': '1' }
    });
    await refresh();
  } catch (e) {
    console.error('timing toggle failed', e);
  }
}
function escapeHtml(s) {
  return String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}
refresh();
setInterval(refresh, 1000);
</script>
</body>
</html>
"#;
