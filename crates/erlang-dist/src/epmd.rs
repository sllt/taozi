#![forbid(unsafe_code)]

//! EPMD v4 client (`ALIVE2_REQ` / `ALIVE2_X_RESP` 32-bit `Creation`, `PORT_PLEASE2_REQ`,
//! `NAMES_REQ`) with automatic offline notification on EPMD disconnect (preventing
//! `Creation` reuse) AND EPMD-less static node routing mode.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;

use crate::error::DistError;

/// Default EPMD TCP port (`4369`).
pub const DEFAULT_EPMD_PORT: u16 = 4369;

/// EPMD node type: normal Erlang node (`77` = `'M'`).
pub const EPMD_NODE_TYPE_NORMAL: u8 = 77;
/// EPMD node type: hidden node (`72` = `'H'`).
pub const EPMD_NODE_TYPE_HIDDEN: u8 = 72;

/// EPMD protocol tags.
const EPMD_ALIVE2_REQ: u8 = 120;
const EPMD_ALIVE2_RESP: u8 = 121;
const EPMD_ALIVE2_X_RESP: u8 = 118;
const EPMD_PORT_PLEASE2_REQ: u8 = 122;
const EPMD_PORT2_RESP: u8 = 119;
const EPMD_NAMES_REQ: u8 = 110;

/// Distribution protocol version 6 (OTP 23+).
pub const ERL_DIST_VER_6: u16 = 6;

/// Splits a full Erlang node name `"short@host"` into `("short", "host")`.
///
/// # Errors
///
/// Returns [`DistError::InvalidNodeName`] if `full` is not a valid `<short>@<host>` atom.
pub fn split_node_name(full: &str) -> Result<(&str, &str), DistError> {
    let Some((short, host)) = full.split_once('@') else {
        return Err(DistError::InvalidNodeName(full.to_owned()));
    };
    if short.is_empty() || host.is_empty() || host.contains('@') {
        return Err(DistError::InvalidNodeName(full.to_owned()));
    }
    crate::term::validate_atom(full).map_err(|_| DistError::InvalidNodeName(full.to_owned()))?;
    Ok((short, host))
}

/// Information returned by EPMD `PORT_PLEASE2_REQ` (`PORT2_RESP`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EpmdNodeInfo {
    pub name: String,
    pub port: u16,
    pub node_type: u8,
    pub protocol: u8,
    pub highest_version: u16,
    pub lowest_version: u16,
}

/// Node discovery strategy: real EPMD v4 OR EPMD-less static routing table.
#[derive(Clone, Debug)]
pub enum NodeDirectory {
    /// Discover peers via EPMD on each peer's host (default port `4369`) and register
    /// this node with the local EPMD at `local_epmd_addr`.
    Epmd {
        /// Local EPMD daemon address (typically `127.0.0.1:4369`).
        local_epmd_addr: SocketAddr,
        /// Port used to query remote peers' EPMD daemons (typically `4369`).
        remote_epmd_port: u16,
        /// Timeout for EPMD TCP operations.
        timeout: Duration,
    },
    /// EPMD-less static node routing map (`"peer@host" -> SocketAddr`) with
    /// explicit fixed `creation` (no external EPMD process required!).
    Static {
        /// Shared mutable static map of `"node@host" -> SocketAddr`.
        peers: Arc<RwLock<HashMap<String, SocketAddr>>>,
        /// Fixed 32-bit `Creation` for the local node (defaults to `1`, must be non-zero).
        local_creation: u32,
    },
}

impl Default for NodeDirectory {
    fn default() -> Self {
        Self::Epmd {
            local_epmd_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), DEFAULT_EPMD_PORT),
            remote_epmd_port: DEFAULT_EPMD_PORT,
            timeout: Duration::from_secs(5),
        }
    }
}

impl NodeDirectory {
    /// Creates an EPMD-backed directory using the given local EPMD address.
    pub fn epmd(local_epmd_addr: SocketAddr) -> Self {
        Self::Epmd {
            local_epmd_addr,
            remote_epmd_port: local_epmd_addr.port(),
            timeout: Duration::from_secs(5),
        }
    }

    /// Creates an EPMD-less static directory pre-populated with `peers`.
    pub fn static_map(peers: HashMap<String, SocketAddr>, local_creation: u32) -> Self {
        Self::Static {
            peers: Arc::new(RwLock::new(peers)),
            local_creation: local_creation.max(1),
        }
    }

    /// Inserts or updates a peer entry if this directory is `NodeDirectory::Static`.
    pub fn insert_static_peer(&self, node_name: impl Into<String>, addr: SocketAddr) {
        if let Self::Static { peers, .. } = self {
            let mut guard = peers
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.insert(node_name.into(), addr);
        }
    }

    /// Resolves a peer Erlang node name (`"name@host"`) to its distribution `SocketAddr`.
    ///
    /// # Errors
    ///
    /// Returns [`DistError`] if the node name is invalid, lookup fails, or the node is not found.
    pub async fn resolve_peer(&self, full_node_name: &str) -> Result<SocketAddr, DistError> {
        let (short, host) = split_node_name(full_node_name)?;
        match self {
            Self::Static { peers, .. } => {
                let guard = peers
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                guard
                    .get(full_node_name)
                    .copied()
                    .ok_or_else(|| DistError::NodeNotFound(full_node_name.to_owned()))
            }
            Self::Epmd {
                remote_epmd_port,
                timeout,
                ..
            } => {
                let info = epmd_lookup_node_host(host, *remote_epmd_port, short, *timeout).await?;
                let mut addrs = tokio::net::lookup_host((host, info.port))
                    .await
                    .map_err(DistError::Io)?;
                addrs
                    .next()
                    .ok_or_else(|| DistError::NodeNotFound(full_node_name.to_owned()))
            }
        }
    }
}

/// Active EPMD `ALIVE2` registration lease.
///
/// Dropping this handle closes the TCP connection to EPMD, automatically
/// unregistering the node. If EPMD itself closes the socket first, the
/// background watcher sets `offline_rx` to `true` and invokes the node offline
/// trigger immediately so the node NEVER reuses a stale `Creation`!
pub struct EpmdRegistration {
    creation: u32,
    stop_tx: watch::Sender<bool>,
    offline_rx: watch::Receiver<bool>,
}

impl EpmdRegistration {
    /// Returns the 32-bit `Creation` assigned by EPMD (`ALIVE2_X_RESP`).
    #[inline]
    pub const fn creation(&self) -> u32 {
        self.creation
    }

    /// Returns a receiver that transitions to `true` if EPMD disconnects unexpectedly.
    pub fn subscribe_offline(&self) -> watch::Receiver<bool> {
        self.offline_rx.clone()
    }

    /// Explicitly stops the EPMD keepalive connection and unregisters this node.
    pub fn close(&self) {
        let _ = self.stop_tx.send(true);
    }
}

impl Drop for EpmdRegistration {
    fn drop(&mut self) {
        let _ = self.stop_tx.send(true);
    }
}

/// Registers this node with EPMD via `ALIVE2_REQ` (`120`) and parses `ALIVE2_X_RESP`
/// (`118`, 32-bit `Creation`) or legacy `ALIVE2_RESP` (`121`, 16-bit `Creation`).
///
/// Spawns a lightweight keepalive reader that triggers `on_epmd_disconnect`
/// immediately if EPMD drops the connection, preventing unsafe `Creation` reuse.
///
/// # Errors
///
/// Returns [`DistError::Epmd`] or [`DistError::Timeout`] if EPMD rejects registration or I/O fails.
pub async fn epmd_register_alive2<F>(
    epmd_addr: SocketAddr,
    short_name: &str,
    listen_port: u16,
    hidden: bool,
    timeout: Duration,
    on_epmd_disconnect: F,
) -> Result<EpmdRegistration, DistError>
where
    F: FnOnce() + Send + 'static,
{
    let name_bytes = short_name.as_bytes();
    let nlen = u16::try_from(name_bytes.len())
        .map_err(|_| DistError::Epmd(String::from("node short name exceeds u16")))?;

    // ALIVE2_REQ body:
    // [120, port:u16, node_type:u8, protocol:u8(0), hi:u16(6), lo:u16(6), nlen:u16, name, elen:u16(0)]
    let mut body = Vec::with_capacity(13 + name_bytes.len());
    body.push(EPMD_ALIVE2_REQ);
    body.extend_from_slice(&listen_port.to_be_bytes());
    body.push(if hidden {
        EPMD_NODE_TYPE_HIDDEN
    } else {
        EPMD_NODE_TYPE_NORMAL
    });
    body.push(0); // TCP/IPv4
    body.extend_from_slice(&ERL_DIST_VER_6.to_be_bytes());
    body.extend_from_slice(&ERL_DIST_VER_6.to_be_bytes());
    body.extend_from_slice(&nlen.to_be_bytes());
    body.extend_from_slice(name_bytes);
    body.extend_from_slice(&0u16.to_be_bytes()); // extra len = 0

    let body_len = u16::try_from(body.len())
        .map_err(|_| DistError::Epmd(String::from("ALIVE2_REQ exceeds u16 length")))?;

    let mut stream = tokio::time::timeout(timeout, TcpStream::connect(epmd_addr))
        .await
        .map_err(|_| DistError::Timeout)?
        .map_err(|e| DistError::Epmd(format!("connect EPMD {epmd_addr}: {e}")))?;

    let mut frame = Vec::with_capacity(2 + body.len());
    frame.extend_from_slice(&body_len.to_be_bytes());
    frame.extend_from_slice(&body);

    tokio::time::timeout(timeout, stream.write_all(&frame))
        .await
        .map_err(|_| DistError::Timeout)?
        .map_err(|e| DistError::Epmd(format!("write ALIVE2_REQ: {e}")))?;

    let mut hdr = [0u8; 2];
    tokio::time::timeout(timeout, stream.read_exact(&mut hdr))
        .await
        .map_err(|_| DistError::Timeout)?
        .map_err(|e| DistError::Epmd(format!("read ALIVE2 response header: {e}")))?;

    let (resp_tag, result_code) = (hdr[0], hdr[1]);
    if result_code != 0 {
        return Err(DistError::Epmd(format!(
            "EPMD rejected ALIVE2 registration for `{short_name}` with code {result_code} (duplicate node name?)"
        )));
    }

    let creation = match resp_tag {
        EPMD_ALIVE2_X_RESP => {
            let mut c = [0u8; 4];
            tokio::time::timeout(timeout, stream.read_exact(&mut c))
                .await
                .map_err(|_| DistError::Timeout)?
                .map_err(|e| DistError::Epmd(format!("read ALIVE2_X_RESP creation: {e}")))?;
            u32::from_be_bytes(c)
        }
        EPMD_ALIVE2_RESP => {
            let mut c = [0u8; 2];
            tokio::time::timeout(timeout, stream.read_exact(&mut c))
                .await
                .map_err(|_| DistError::Timeout)?
                .map_err(|e| DistError::Epmd(format!("read ALIVE2_RESP creation: {e}")))?;
            u32::from(u16::from_be_bytes(c))
        }
        other => {
            return Err(DistError::Epmd(format!(
                "unexpected EPMD ALIVE2 response tag {other}"
            )));
        }
    };

    let (stop_tx, mut stop_rx) = watch::channel(false);
    let (offline_tx, offline_rx) = watch::channel(false);

    // Keep the EPMD TCP connection open until explicit shutdown OR EPMD disconnect.
    // On unexpected EPMD disconnect, immediately mark node offline so `creation` is NEVER reused!
    tokio::spawn(async move {
        let mut buf = [0u8; 16];
        loop {
            tokio::select! {
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        drop(stream);
                        return;
                    }
                }
                res = stream.read(&mut buf) => {
                    match res {
                        Ok(0) | Err(_) => {
                            let _ = offline_tx.send(true);
                            on_epmd_disconnect();
                            return;
                        }
                        Ok(_) => {}
                    }
                }
            }
        }
    });

    Ok(EpmdRegistration {
        creation: creation.max(1),
        stop_tx,
        offline_rx,
    })
}

/// Queries EPMD at `(epmd_host, epmd_port)` (IPv4, IPv6, or hostname) via
/// `PORT_PLEASE2_REQ` (`122`) for a node's distribution port.
///
/// # Errors
///
/// Returns [`DistError::NodeNotFound`], [`DistError::Epmd`], or [`DistError::Timeout`].
pub async fn epmd_lookup_node_host(
    epmd_host: &str,
    epmd_port: u16,
    short_name: &str,
    timeout: Duration,
) -> Result<EpmdNodeInfo, DistError> {
    let stream = tokio::time::timeout(timeout, TcpStream::connect((epmd_host, epmd_port)))
        .await
        .map_err(|_| DistError::Timeout)?
        .map_err(|e| DistError::Epmd(format!("connect EPMD {epmd_host}:{epmd_port}: {e}")))?;
    epmd_lookup_on_stream(stream, short_name, timeout).await
}

/// Queries EPMD via `PORT_PLEASE2_REQ` (`122`) for a node's distribution port.
///
/// # Errors
///
/// Returns [`DistError::NodeNotFound`], [`DistError::Epmd`], or [`DistError::Timeout`].
pub async fn epmd_lookup_node(
    epmd_host_port: &str,
    short_name: &str,
    timeout: Duration,
) -> Result<EpmdNodeInfo, DistError> {
    let stream = tokio::time::timeout(timeout, TcpStream::connect(epmd_host_port))
        .await
        .map_err(|_| DistError::Timeout)?
        .map_err(|e| DistError::Epmd(format!("connect EPMD {epmd_host_port}: {e}")))?;
    epmd_lookup_on_stream(stream, short_name, timeout).await
}

async fn epmd_lookup_on_stream(
    mut stream: TcpStream,
    short_name: &str,
    timeout: Duration,
) -> Result<EpmdNodeInfo, DistError> {
    let name_bytes = short_name.as_bytes();
    let req_len = u16::try_from(1 + name_bytes.len())
        .map_err(|_| DistError::Epmd(String::from("lookup name too long")))?;

    let mut frame = Vec::with_capacity(3 + name_bytes.len());
    frame.extend_from_slice(&req_len.to_be_bytes());
    frame.push(EPMD_PORT_PLEASE2_REQ);
    frame.extend_from_slice(name_bytes);

    tokio::time::timeout(timeout, stream.write_all(&frame))
        .await
        .map_err(|_| DistError::Timeout)?
        .map_err(|e| DistError::Epmd(format!("write PORT_PLEASE2_REQ: {e}")))?;

    let mut hdr = [0u8; 2];
    tokio::time::timeout(timeout, stream.read_exact(&mut hdr))
        .await
        .map_err(|_| DistError::Timeout)?
        .map_err(|e| DistError::Epmd(format!("read PORT2_RESP header: {e}")))?;

    if hdr[0] != EPMD_PORT2_RESP {
        return Err(DistError::Epmd(format!(
            "unexpected EPMD PORT2_RESP tag {}",
            hdr[0]
        )));
    }
    if hdr[1] != 0 {
        return Err(DistError::NodeNotFound(short_name.to_owned()));
    }

    let mut fixed = [0u8; 10];
    tokio::time::timeout(timeout, stream.read_exact(&mut fixed))
        .await
        .map_err(|_| DistError::Timeout)?
        .map_err(|e| DistError::Epmd(format!("read PORT2_RESP body: {e}")))?;

    let port = u16::from_be_bytes([fixed[0], fixed[1]]);
    let node_type = fixed[2];
    let protocol = fixed[3];
    let highest_version = u16::from_be_bytes([fixed[4], fixed[5]]);
    let lowest_version = u16::from_be_bytes([fixed[6], fixed[7]]);
    let nlen = usize::from(u16::from_be_bytes([fixed[8], fixed[9]]));
    if nlen > 1024 {
        return Err(DistError::Epmd(format!("EPMD node name length {nlen} too large")));
    }
    let mut name_buf = vec![0u8; nlen];
    tokio::time::timeout(timeout, stream.read_exact(&mut name_buf))
        .await
        .map_err(|_| DistError::Timeout)?
        .map_err(|e| DistError::Epmd(format!("read PORT2_RESP name: {e}")))?;
    let name = String::from_utf8(name_buf)
        .map_err(|_| DistError::Epmd(String::from("non-UTF8 EPMD node name")))?;

    Ok(EpmdNodeInfo {
        name,
        port,
        node_type,
        protocol,
        highest_version,
        lowest_version,
    })
}

/// Queries EPMD via `NAMES_REQ` (`110`) and returns `(epmd_port, list_of_(name, port))`.
///
/// # Errors
///
/// Returns [`DistError::Epmd`] or [`DistError::Timeout`] if EPMD cannot be queried.
pub async fn epmd_list_names(
    epmd_addr: SocketAddr,
    timeout: Duration,
) -> Result<(u32, Vec<(String, u16)>), DistError> {
    let mut stream = tokio::time::timeout(timeout, TcpStream::connect(epmd_addr))
        .await
        .map_err(|_| DistError::Timeout)?
        .map_err(|e| DistError::Epmd(format!("connect EPMD {epmd_addr}: {e}")))?;

    let req = [0u8, 1u8, EPMD_NAMES_REQ];
    tokio::time::timeout(timeout, stream.write_all(&req))
        .await
        .map_err(|_| DistError::Timeout)?
        .map_err(|e| DistError::Epmd(format!("write NAMES_REQ: {e}")))?;

    let mut raw = Vec::new();
    let mut limited = stream.take(256 * 1024);
    tokio::time::timeout(timeout, limited.read_to_end(&mut raw))
        .await
        .map_err(|_| DistError::Timeout)?
        .map_err(|e| DistError::Epmd(format!("read NAMES_RESP: {e}")))?;

    if raw.len() < 4 {
        return Err(DistError::Epmd(String::from("truncated NAMES_RESP")));
    }
    let port = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]);
    let text = std::str::from_utf8(&raw[4..])
        .map_err(|_| DistError::Epmd(String::from("non-UTF8 NAMES_RESP")))?;

    let mut nodes = Vec::new();
    for line in text.lines() {
        // Format: "name <node> at port <port>"
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.len() == 5
            && parts[0] == "name"
            && parts[2] == "at"
            && parts[3] == "port"
            && let Ok(p) = parts[4].parse::<u16>()
        {
            nodes.push((parts[1].to_owned(), p));
        }
    }
    Ok((port, nodes))
}
