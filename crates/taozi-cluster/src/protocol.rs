#![forbid(unsafe_code)]

//! Bounded binary wire protocol (`postcard` v1) and deterministic sharded
//! stream routing (`hash(target_addr) % K`) for `taozi-cluster`.
//!
//! All decode entrypoints validate frame lengths, string bounds, trailing bytes,
//! `NodeName`, `Ref` (`parse_ref`), and non-zero `Pid.id` / `req_id` before
//! touching runtime state, and are directly targeted by `cargo fuzz`.

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use taozi::{Addr, CallFailure, NodeName, Pid, Ref, ShardId, StopReason};

use crate::error::WireCodecError;

/// Current wire protocol version negotiated inside `ControlFrame::Hello`.
pub const PROTOCOL_VERSION: u16 = 1;

/// Unidirectional QUIC stream kind discriminator: Sharded Inbox stream (`Streams 1..=K`).
pub const STREAM_KIND_INBOX: u8 = 0x01;

/// Unidirectional QUIC stream kind discriminator: Batched Reply stream.
pub const STREAM_KIND_REPLY: u8 = 0x02;

/// Default maximum serialized frame size (4 MiB).
pub const DEFAULT_MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;

/// Hard upper cap on frame size regardless of user configuration (16 MiB).
pub const HARD_MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// Maximum permitted number of persistent sharded Inbox streams `K` per peer.
pub const MAX_INBOX_SHARDS: u16 = 64;

/// Maximum UTF-8 byte length of a wire message name (`WIRE_NAME`).
pub const MAX_WIRE_NAME_BYTES: usize = 256;

/// Maximum UTF-8 byte length of diagnostic reason strings on the wire.
pub const MAX_REASON_BYTES: usize = 4096;

/// Maximum number of replies permitted in a single [`ReplyBatchFrame`].
pub const MAX_REPLY_BATCH_LEN: usize = 1024;

/// Deterministic inbox stream shard selector (`hash(target_addr) % K`).
///
/// Prioritizes `Pid.shard` when present so Tier B pinned actors map cleanly onto
/// aligned inbox streams, and falls back to a deterministic 64-bit FNV-1a hash
/// of `target` (never randomized `HashMap` state) so every sender (including
/// `sender == None` and `Ref` addressing) preserves strict per-target causal FIFO.
#[inline]
pub fn inbox_shard_for_target(target: &Addr, inbox_shards: u16) -> u16 {
    let k = inbox_shards.clamp(1, MAX_INBOX_SHARDS);
    if let Addr::Pid(pid) = target
        && let Some(shard) = pid.shard
    {
        return shard.0 % k;
    }
    let h = fnv1a_addr(target);
    #[allow(clippy::cast_possible_truncation)]
    {
        (h % u64::from(k)) as u16
    }
}

#[inline]
fn fnv1a_update(mut hash: u64, bytes: &[u8]) -> u64 {
    const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

fn fnv1a_addr(addr: &Addr) -> u64 {
    const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    let mut h = FNV_OFFSET;
    match addr {
        Addr::Pid(pid) => {
            h = fnv1a_update(h, &[1]);
            h = fnv1a_update(h, pid.node.as_str().as_bytes());
            h = fnv1a_update(h, &pid.boot_id);
            h = fnv1a_update(h, &pid.id.to_le_bytes());
        }
        Addr::Ref(r) => {
            h = fnv1a_update(h, &[2]);
            if let Some(node) = r.node() {
                h = fnv1a_update(h, node.as_str().as_bytes());
                h = fnv1a_update(h, &[0]);
            }
            h = fnv1a_update(h, r.path().as_bytes());
        }
    }
    h
}

/// Wire representation of [`Pid`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WirePid {
    pub node: String,
    pub boot_id: [u8; 16],
    pub id: u64,
    pub shard: Option<u16>,
}

impl From<&Pid> for WirePid {
    fn from(pid: &Pid) -> Self {
        Self {
            node: pid.node.as_str().to_owned(),
            boot_id: pid.boot_id,
            id: pid.id,
            shard: pid.shard.map(|s| s.0),
        }
    }
}

impl TryFrom<WirePid> for Pid {
    type Error = WireCodecError;

    fn try_from(value: WirePid) -> Result<Self, Self::Error> {
        if value.id == 0 {
            return Err(WireCodecError::InvalidPidId);
        }
        let node = NodeName::try_new(value.node)?;
        Ok(Self::new(
            node,
            value.boot_id,
            value.id,
            value.shard.map(ShardId),
        ))
    }
}

/// Wire representation of [`Ref`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireRef {
    pub node: Option<String>,
    pub path: String,
}

impl From<&Ref> for WireRef {
    fn from(r: &Ref) -> Self {
        Self {
            node: r.node().map(|n| n.as_str().to_owned()),
            path: r.path().to_owned(),
        }
    }
}

impl TryFrom<WireRef> for Ref {
    type Error = WireCodecError;

    fn try_from(value: WireRef) -> Result<Self, Self::Error> {
        match value.node {
            Some(node_str) => {
                let node = NodeName::try_new(node_str)?;
                Ok(Self::remote(node, &value.path)?)
            }
            None => Ok(Self::local(&value.path)?),
        }
    }
}

/// Wire representation of [`Addr`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WireAddr {
    Pid(WirePid),
    Ref(WireRef),
}

impl From<&Addr> for WireAddr {
    fn from(addr: &Addr) -> Self {
        match addr {
            Addr::Pid(p) => Self::Pid(WirePid::from(p)),
            Addr::Ref(r) => Self::Ref(WireRef::from(r)),
        }
    }
}

impl TryFrom<WireAddr> for Addr {
    type Error = WireCodecError;

    fn try_from(value: WireAddr) -> Result<Self, Self::Error> {
        match value {
            WireAddr::Pid(p) => Ok(Self::Pid(Pid::try_from(p)?)),
            WireAddr::Ref(r) => Ok(Self::Ref(Ref::try_from(r)?)),
        }
    }
}

/// Wire representation of [`StopReason`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WireStopReason {
    Normal,
    Shutdown,
    Panicked(String),
    Fault(String),
    MaxRestartsExceeded,
    NodeUnreachable,
    Unresponsive,
}

impl From<&StopReason> for WireStopReason {
    fn from(reason: &StopReason) -> Self {
        match reason {
            StopReason::Normal => Self::Normal,
            StopReason::Shutdown => Self::Shutdown,
            StopReason::Panicked(s) => Self::Panicked(truncate_utf8(s, MAX_REASON_BYTES)),
            StopReason::Fault(s) => Self::Fault(truncate_utf8(s, MAX_REASON_BYTES)),
            StopReason::MaxRestartsExceeded => Self::MaxRestartsExceeded,
            StopReason::NodeUnreachable => Self::NodeUnreachable,
            StopReason::Unresponsive => Self::Unresponsive,
        }
    }
}

impl TryFrom<WireStopReason> for StopReason {
    type Error = WireCodecError;

    fn try_from(value: WireStopReason) -> Result<Self, Self::Error> {
        match value {
            WireStopReason::Normal => Ok(Self::Normal),
            WireStopReason::Shutdown => Ok(Self::Shutdown),
            WireStopReason::Panicked(s) => {
                validate_bounded_str("stop_reason", &s, MAX_REASON_BYTES)?;
                Ok(Self::Panicked(s))
            }
            WireStopReason::Fault(s) => {
                validate_bounded_str("stop_reason", &s, MAX_REASON_BYTES)?;
                Ok(Self::Fault(s))
            }
            WireStopReason::MaxRestartsExceeded => Ok(Self::MaxRestartsExceeded),
            WireStopReason::NodeUnreachable => Ok(Self::NodeUnreachable),
            WireStopReason::Unresponsive => Ok(Self::Unresponsive),
        }
    }
}

/// Wire representation of [`CallFailure`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WireCallFailure {
    NoReply,
    TargetStopped,
    ProcessCrashed,
    Unresponsive,
}

impl From<CallFailure> for WireCallFailure {
    fn from(f: CallFailure) -> Self {
        match f {
            CallFailure::NoReply => Self::NoReply,
            CallFailure::TargetStopped => Self::TargetStopped,
            CallFailure::ProcessCrashed => Self::ProcessCrashed,
            CallFailure::Unresponsive => Self::Unresponsive,
        }
    }
}

impl From<WireCallFailure> for CallFailure {
    fn from(f: WireCallFailure) -> Self {
        match f {
            WireCallFailure::NoReply => Self::NoReply,
            WireCallFailure::TargetStopped => Self::TargetStopped,
            WireCallFailure::ProcessCrashed => Self::ProcessCrashed,
            WireCallFailure::Unresponsive => Self::Unresponsive,
        }
    }
}

/// Stream 0 bidirectional control plane frames.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ControlFrame {
    /// First frame sent in both directions upon QUIC connection establishment.
    Hello {
        protocol_version: u16,
        node_name: String,
        boot_id: [u8; 16],
        inbox_shards: u16,
    },
    /// Periodic keepalive probe piggybacking sender's `min_inflight_req_id`
    /// watermark so receiver-side cancel tombstones are reclaimed even if no
    /// further `CancelFrame`s are transmitted.
    Heartbeat {
        seq: u64,
        min_inflight_req_id: u64,
    },
    /// Response to [`ControlFrame::Heartbeat`].
    HeartbeatAck { seq: u64 },
    /// Remote `ctx.monitor` request for a target actor on the receiving node.
    MonitorReq {
        monitor_id: u64,
        watcher: WirePid,
        target: WirePid,
    },
    /// Remote `ctx.demonitor` (or watcher exit cleanup) request.
    DemonitorReq {
        monitor_id: u64,
        watcher: WirePid,
        target: WirePid,
    },
    /// Termination notification delivered back to remote watcher.
    DownFrame {
        monitor_id: u64,
        watcher: WirePid,
        target: WirePid,
        reason: WireStopReason,
    },
    /// Non-blocking OTP-style remote bidirectional `ctx.link` request.
    LinkReq { peer: WirePid, target: WirePid },
    /// Remote `ctx.unlink` request.
    UnlinkReq { peer: WirePid, target: WirePid },
    /// Linked actor termination notification delivered to peer node.
    ExitFrame {
        from: WirePid,
        target: WirePid,
        reason: WireStopReason,
    },
    /// Call cancellation + bounded watermark GC (`tombstones.retain(|id| id >= min_inflight_req_id)`).
    CancelFrame {
        canceled_req_id: u64,
        min_inflight_req_id: u64,
    },
}

impl ControlFrame {
    /// Validates all structural & semantic bounds of a decoded `ControlFrame`.
    ///
    /// # Errors
    ///
    /// Returns [`WireCodecError`] on any invalid field.
    pub fn validate(&self) -> Result<(), WireCodecError> {
        match self {
            Self::Hello {
                protocol_version,
                node_name,
                inbox_shards,
                ..
            } => {
                if *protocol_version != PROTOCOL_VERSION {
                    return Err(WireCodecError::UnsupportedProtocolVersion {
                        expected: PROTOCOL_VERSION,
                        got: *protocol_version,
                    });
                }
                let _ = NodeName::try_new(node_name)?;
                if *inbox_shards == 0 || *inbox_shards > MAX_INBOX_SHARDS {
                    return Err(WireCodecError::InvalidInboxShards(*inbox_shards));
                }
                Ok(())
            }
            Self::Heartbeat { .. } | Self::HeartbeatAck { .. } => Ok(()),
            Self::MonitorReq {
                watcher, target, ..
            }
            | Self::DemonitorReq {
                watcher, target, ..
            } => {
                let _ = Pid::try_from(watcher.clone())?;
                let _ = Pid::try_from(target.clone())?;
                Ok(())
            }
            Self::DownFrame {
                watcher,
                target,
                reason,
                ..
            } => {
                let _ = Pid::try_from(watcher.clone())?;
                let _ = Pid::try_from(target.clone())?;
                let _ = StopReason::try_from(reason.clone())?;
                Ok(())
            }
            Self::LinkReq { peer, target } | Self::UnlinkReq { peer, target } => {
                let _ = Pid::try_from(peer.clone())?;
                let _ = Pid::try_from(target.clone())?;
                Ok(())
            }
            Self::ExitFrame {
                from,
                target,
                reason,
            } => {
                let _ = Pid::try_from(from.clone())?;
                let _ = Pid::try_from(target.clone())?;
                let _ = StopReason::try_from(reason.clone())?;
                Ok(())
            }
            Self::CancelFrame {
                canceled_req_id, ..
            } => {
                if *canceled_req_id == 0 {
                    return Err(WireCodecError::InvalidReqId);
                }
                Ok(())
            }
        }
    }
}

/// Sharded Inbox stream frames (`Streams 1..=K`, tag `0x01`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum InboxFrame {
    /// One-way fire-and-forget send.
    Send {
        target: WireAddr,
        sender: Option<WireAddr>,
        wire_name: String,
        version: u16,
        payload: Vec<u8>,
    },
    /// Request-response call expecting a [`CallReplyFrame`] on the Reply stream.
    Call {
        req_id: u64,
        target: WireAddr,
        sender: Option<WireAddr>,
        wire_name: String,
        version: u16,
        /// Server-side timeout budget in milliseconds (`0` = no server-side timeout).
        timeout_ms: u64,
        payload: Vec<u8>,
    },
}

impl InboxFrame {
    /// Validates all structural & semantic bounds of a decoded `InboxFrame`.
    ///
    /// # Errors
    ///
    /// Returns [`WireCodecError`] if `target`, `sender`, `wire_name`, or `req_id` are malformed.
    pub fn validate(&self) -> Result<(), WireCodecError> {
        match self {
            Self::Send {
                target,
                sender,
                wire_name,
                ..
            } => {
                validate_wire_name(wire_name)?;
                let _ = Addr::try_from(target.clone())?;
                if let Some(s) = sender {
                    let _ = Addr::try_from(s.clone())?;
                }
                Ok(())
            }
            Self::Call {
                req_id,
                target,
                sender,
                wire_name,
                ..
            } => {
                if *req_id == 0 {
                    return Err(WireCodecError::InvalidReqId);
                }
                validate_wire_name(wire_name)?;
                let _ = Addr::try_from(target.clone())?;
                if let Some(s) = sender {
                    let _ = Addr::try_from(s.clone())?;
                }
                Ok(())
            }
        }
    }
}

/// Wire outcome of a remote `Call` returned over the independent Reply stream.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WireReplyOutcome {
    Ok(Vec<u8>),
    Rejected(Vec<u8>),
    Failed(WireCallFailure),
    MailboxFull,
    Closed,
    NotFound,
    SystemShutdown,
    UnknownMessage,
    DecodeError(String),
    Timeout,
}

/// Single remote call reply item.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CallReplyFrame {
    pub req_id: u64,
    pub outcome: WireReplyOutcome,
}

/// Batched replies sent over the unidirectional Reply stream (tag `0x02`).
///
/// Uses a bounded `serde::Deserialize` visitor capped at [`MAX_REPLY_BATCH_LEN`]
/// during deserialization (preventing memory amplification from malformed wire frames).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ReplyBatchFrame {
    pub replies: Vec<CallReplyFrame>,
}

impl<'de> Deserialize<'de> for ReplyBatchFrame {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct RepliesSeqVisitor;

        impl<'de> serde::de::Visitor<'de> for RepliesSeqVisitor {
            type Value = Vec<CallReplyFrame>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "a sequence of at most {MAX_REPLY_BATCH_LEN} CallReplyFrame items")
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::SeqAccess<'de>,
            {
                let hint = seq.size_hint().unwrap_or(0).min(MAX_REPLY_BATCH_LEN);
                let mut out = Vec::with_capacity(hint);
                while let Some(item) = seq.next_element::<CallReplyFrame>()? {
                    if out.len() >= MAX_REPLY_BATCH_LEN {
                        return Err(serde::de::Error::custom(format!(
                            "reply batch length exceeds MAX_REPLY_BATCH_LEN ({MAX_REPLY_BATCH_LEN})"
                        )));
                    }
                    out.push(item);
                }
                Ok(out)
            }
        }

        struct BatchWrapperVisitor;

        impl<'de> serde::de::Visitor<'de> for BatchWrapperVisitor {
            type Value = ReplyBatchFrame;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("struct ReplyBatchFrame")
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::SeqAccess<'de>,
            {
                let replies = seq
                    .next_element_seed(RepliesSeed)?
                    .ok_or_else(|| serde::de::Error::invalid_length(0, &self))?;
                Ok(ReplyBatchFrame { replies })
            }
        }

        struct RepliesSeed;

        impl<'de> serde::de::DeserializeSeed<'de> for RepliesSeed {
            type Value = Vec<CallReplyFrame>;

            fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                deserializer.deserialize_seq(RepliesSeqVisitor)
            }
        }

        deserializer.deserialize_struct("ReplyBatchFrame", &["replies"], BatchWrapperVisitor)
    }
}

impl ReplyBatchFrame {
    /// Validates all structural & semantic bounds of a decoded `ReplyBatchFrame`.
    ///
    /// # Errors
    ///
    /// Returns [`WireCodecError`] if batch count, `req_id`, or error strings are invalid.
    pub fn validate(&self) -> Result<(), WireCodecError> {
        if self.replies.len() > MAX_REPLY_BATCH_LEN {
            return Err(WireCodecError::FrameTooLarge {
                len: self.replies.len(),
                max: MAX_REPLY_BATCH_LEN,
            });
        }
        for item in &self.replies {
            if item.req_id == 0 {
                return Err(WireCodecError::InvalidReqId);
            }
            if let WireReplyOutcome::DecodeError(msg) = &item.outcome {
                validate_bounded_str("decode_error", msg, MAX_REASON_BYTES)?;
            }
        }
        Ok(())
    }
}

fn validate_wire_name(name: &str) -> Result<(), WireCodecError> {
    if name.is_empty() || name.len() > MAX_WIRE_NAME_BYTES {
        return Err(WireCodecError::StringTooLong {
            field: "wire_name",
            len: name.len(),
            max: MAX_WIRE_NAME_BYTES,
        });
    }
    Ok(())
}

fn validate_bounded_str(field: &'static str, s: &str, max: usize) -> Result<(), WireCodecError> {
    if s.len() > max {
        return Err(WireCodecError::StringTooLong {
            field,
            len: s.len(),
            max,
        });
    }
    Ok(())
}

fn truncate_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_owned()
}

/// Serializes `value` into a length-prefixed (`u32` BE) `postcard` v1 wire frame.
///
/// # Errors
///
/// Returns [`WireCodecError::FrameTooLarge`] if the serialized body exceeds `max_frame_bytes`.
pub fn encode_frame<T: Serialize>(
    value: &T,
    max_frame_bytes: usize,
) -> Result<Vec<u8>, WireCodecError> {
    let cap = max_frame_bytes.min(HARD_MAX_FRAME_BYTES);
    let body = postcard::to_allocvec(value)
        .map_err(|e| WireCodecError::Postcard(e.to_string()))?;
    if body.len() > cap {
        return Err(WireCodecError::FrameTooLarge {
            len: body.len(),
            max: cap,
        });
    }
    let len_u32 = u32::try_from(body.len()).map_err(|_| WireCodecError::FrameTooLarge {
        len: body.len(),
        max: cap,
    })?;
    let mut out = Vec::with_capacity(4 + body.len());
    out.extend_from_slice(&len_u32.to_be_bytes());
    out.extend_from_slice(&body);
    Ok(out)
}

/// Strictly decodes a `postcard` payload, rejecting any trailing garbage bytes.
///
/// # Errors
///
/// Returns [`WireCodecError::Postcard`] or [`WireCodecError::TrailingBytes`].
pub fn decode_postcard_exact<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, WireCodecError> {
    let (val, rest) = postcard::take_from_bytes::<T>(bytes)
        .map_err(|e| WireCodecError::Postcard(e.to_string()))?;
    if !rest.is_empty() {
        return Err(WireCodecError::TrailingBytes(rest.len()));
    }
    Ok(val)
}

/// Extracts the first length-prefixed frame body from `input` without allocating,
/// enforcing `max_frame_bytes` before slicing.
///
/// Returns `(body_slice, remaining_slice)`.
///
/// # Errors
///
/// Returns [`WireCodecError::UnexpectedEof`] or [`WireCodecError::FrameTooLarge`].
pub fn split_framed_slice(
    input: &[u8],
    max_frame_bytes: usize,
) -> Result<(&[u8], &[u8]), WireCodecError> {
    if input.len() < 4 {
        return Err(WireCodecError::UnexpectedEof);
    }
    let cap = max_frame_bytes.min(HARD_MAX_FRAME_BYTES);
    let len = u32::from_be_bytes([input[0], input[1], input[2], input[3]]) as usize;
    if len > cap {
        return Err(WireCodecError::FrameTooLarge { len, max: cap });
    }
    let total = 4usize
        .checked_add(len)
        .ok_or(WireCodecError::FrameTooLarge { len, max: cap })?;
    if input.len() < total {
        return Err(WireCodecError::UnexpectedEof);
    }
    Ok((&input[4..total], &input[total..]))
}

/// Fuzz-hardened decoder for a length-prefixed [`ControlFrame`] from raw bytes.
///
/// # Errors
///
/// Returns [`WireCodecError`] on framing, postcard, trailing-byte, or semantic failure.
pub fn decode_framed_control(
    input: &[u8],
    max_frame_bytes: usize,
) -> Result<(ControlFrame, &[u8]), WireCodecError> {
    let (body, rest) = split_framed_slice(input, max_frame_bytes)?;
    let frame: ControlFrame = decode_postcard_exact(body)?;
    frame.validate()?;
    Ok((frame, rest))
}

/// Fuzz-hardened decoder for a length-prefixed [`InboxFrame`] from raw bytes.
///
/// # Errors
///
/// Returns [`WireCodecError`] on framing, postcard, trailing-byte, or semantic failure.
pub fn decode_framed_inbox(
    input: &[u8],
    max_frame_bytes: usize,
) -> Result<(InboxFrame, &[u8]), WireCodecError> {
    let (body, rest) = split_framed_slice(input, max_frame_bytes)?;
    let frame: InboxFrame = decode_postcard_exact(body)?;
    frame.validate()?;
    Ok((frame, rest))
}

/// Fuzz-hardened decoder for a length-prefixed [`ReplyBatchFrame`] from raw bytes.
///
/// # Errors
///
/// Returns [`WireCodecError`] on framing, postcard, trailing-byte, or semantic failure.
pub fn decode_framed_reply_batch(
    input: &[u8],
    max_frame_bytes: usize,
) -> Result<(ReplyBatchFrame, &[u8]), WireCodecError> {
    let (body, rest) = split_framed_slice(input, max_frame_bytes)?;
    let frame: ReplyBatchFrame = decode_postcard_exact(body)?;
    frame.validate()?;
    Ok((frame, rest))
}

/// Writes a length-prefixed `postcard` frame onto a QUIC [`quinn::SendStream`].
///
/// # Errors
///
/// Returns [`WireCodecError`] on serialization overflow or stream write error.
pub async fn write_quic_frame<T: Serialize>(
    stream: &mut quinn::SendStream,
    value: &T,
    max_frame_bytes: usize,
) -> Result<(), WireCodecError> {
    let buf = encode_frame(value, max_frame_bytes)?;
    stream
        .write_all(&buf)
        .await
        .map_err(|e| WireCodecError::Io(e.to_string()))
}

/// Reads a bounded length-prefixed frame body from a QUIC [`quinn::RecvStream`].
///
/// Returns `Ok(None)` on clean EOF at a frame boundary; returns
/// `Err(WireCodecError::UnexpectedEof)` on truncated header/body, or
/// `Err(WireCodecError::FrameTooLarge)` BEFORE allocating if length exceeds `max_frame_bytes`.
///
/// # Errors
///
/// Returns [`WireCodecError`] on malformed length, unexpected EOF, or QUIC error.
pub async fn read_quic_frame_bytes(
    stream: &mut quinn::RecvStream,
    max_frame_bytes: usize,
) -> Result<Option<Vec<u8>>, WireCodecError> {
    let cap = max_frame_bytes.min(HARD_MAX_FRAME_BYTES);
    let mut len_buf = [0u8; 4];
    let mut read = 0usize;
    while read < 4 {
        match stream.read(&mut len_buf[read..]).await {
            Ok(Some(0)) => return Err(WireCodecError::UnexpectedEof),
            Ok(Some(n)) => read += n,
            Ok(None) if read == 0 => return Ok(None),
            Ok(None) => return Err(WireCodecError::UnexpectedEof),
            Err(e) => return Err(WireCodecError::Io(e.to_string())),
        }
    }

    let len = u32::from_be_bytes(len_buf) as usize;
    if len > cap {
        return Err(WireCodecError::FrameTooLarge { len, max: cap });
    }
    let mut body = vec![0u8; len];
    stream
        .read_exact(&mut body)
        .await
        .map_err(|e| match e {
            quinn::ReadExactError::FinishedEarly(_) => WireCodecError::UnexpectedEof,
            quinn::ReadExactError::ReadError(re) => WireCodecError::Io(re.to_string()),
        })?;
    Ok(Some(body))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_roundtrip_and_malformed_rejection() {
        let hello = ControlFrame::Hello {
            protocol_version: PROTOCOL_VERSION,
            node_name: String::from("node_a"),
            boot_id: [7u8; 16],
            inbox_shards: 8,
        };
        let encoded = encode_frame(&hello, DEFAULT_MAX_FRAME_BYTES).unwrap();
        let (decoded, rest) = decode_framed_control(&encoded, DEFAULT_MAX_FRAME_BYTES).unwrap();
        assert_eq!(decoded, hello);
        assert!(rest.is_empty());

        // Oversized length prefix MUST fail before allocating.
        let huge = [0xFFu8, 0xFF, 0xFF, 0xFF, 0, 1, 2];
        assert!(matches!(
            decode_framed_control(&huge, DEFAULT_MAX_FRAME_BYTES),
            Err(WireCodecError::FrameTooLarge { .. })
        ));

        // Trailing byte inside body MUST fail.
        let mut with_trailing = postcard::to_allocvec(&hello).unwrap();
        with_trailing.push(0xAB);
        let mut framed = (u32::try_from(with_trailing.len()).unwrap())
            .to_be_bytes()
            .to_vec();
        framed.extend_from_slice(&with_trailing);
        assert!(matches!(
            decode_framed_control(&framed, DEFAULT_MAX_FRAME_BYTES),
            Err(WireCodecError::TrailingBytes(1))
        ));

        // Invalid `Ref` path with `..` MUST be rejected by `parse_ref`.
        let bad_inbox = InboxFrame::Send {
            target: WireAddr::Ref(WireRef {
                node: None,
                path: String::from("engine/../secret"),
            }),
            sender: None,
            wire_name: String::from("m"),
            version: 1,
            payload: vec![],
        };
        let enc_bad = encode_frame(&bad_inbox, DEFAULT_MAX_FRAME_BYTES).unwrap();
        assert!(matches!(
            decode_framed_inbox(&enc_bad, DEFAULT_MAX_FRAME_BYTES),
            Err(WireCodecError::InvalidRef(_))
        ));

        // Zero `req_id` on Call MUST be rejected.
        let bad_call = InboxFrame::Call {
            req_id: 0,
            target: WireAddr::Ref(WireRef {
                node: None,
                path: String::from("svc"),
            }),
            sender: None,
            wire_name: String::from("m"),
            version: 1,
            timeout_ms: 0,
            payload: vec![],
        };
        let enc_call = encode_frame(&bad_call, DEFAULT_MAX_FRAME_BYTES).unwrap();
        assert_eq!(
            decode_framed_inbox(&enc_call, DEFAULT_MAX_FRAME_BYTES),
            Err(WireCodecError::InvalidReqId)
        );
    }

    #[test]
    fn inbox_sharding_prefers_pid_shard_and_is_deterministic() {
        let node = NodeName::try_new("node_b").unwrap();
        let pid_s3 = Addr::Pid(Pid::new(node.clone(), [1u8; 16], 99, Some(ShardId(3))));
        assert_eq!(inbox_shard_for_target(&pid_s3, 8), 3);
        assert_eq!(inbox_shard_for_target(&pid_s3, 2), 1);

        let r = Addr::Ref(Ref::remote(node, "engine/book_0").unwrap());
        let s1 = inbox_shard_for_target(&r, 8);
        let s2 = inbox_shard_for_target(&r, 8);
        assert_eq!(s1, s2);
        assert!(s1 < 8);
    }
}
