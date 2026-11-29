#![forbid(unsafe_code)]

//! Erlang/OTP Distribution Protocol v6 (`'N'`) handshake supporting:
//! - Plain TCP (`packet-2` during handshake -> `packet-4` post-handshake)
//! - `inet_tls` (`packet-4` throughout handshake and data phases)
//! - OTP 25/26/27/28 mandatory distribution capability flags (`dist.hrl`)
//! - MD5 cookie challenge-response authentication (`md5(cookie + decimal(challenge))`)
//! - Lexicographic simultaneous-dial tie-breaker (`ok` / `ok_simultaneous` / `nok` / `alive`)

use md5::{Digest, Md5};
use rand::RngExt;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::error::DistError;
use crate::term::validate_atom;

// ============================================================================
// OTP 27 `dist.hrl` Distribution Capability Flags
// ============================================================================

pub const DFLAG_PUBLISHED: u64 = 0x01;
pub const DFLAG_ATOM_CACHE: u64 = 0x02;
pub const DFLAG_EXTENDED_REFERENCES: u64 = 0x04;
pub const DFLAG_DIST_MONITOR: u64 = 0x08;
pub const DFLAG_FUN_TAGS: u64 = 0x10;
pub const DFLAG_DIST_MONITOR_NAME: u64 = 0x20;
pub const DFLAG_HIDDEN_ATOM_CACHE: u64 = 0x40;
pub const DFLAG_NEW_FUN_TAGS: u64 = 0x80;
pub const DFLAG_EXTENDED_PIDS_PORTS: u64 = 0x100;
pub const DFLAG_EXPORT_PTR_TAG: u64 = 0x200;
pub const DFLAG_BIT_BINARIES: u64 = 0x400;
pub const DFLAG_NEW_FLOATS: u64 = 0x800;
pub const DFLAG_UNICODE_IO: u64 = 0x1000;
pub const DFLAG_DIST_HDR_ATOM_CACHE: u64 = 0x2000;
pub const DFLAG_SMALL_ATOM_TAGS: u64 = 0x4000;
pub const DFLAG_UTF8_ATOMS: u64 = 0x10000;
pub const DFLAG_MAP_TAG: u64 = 0x20000;
pub const DFLAG_BIG_CREATION: u64 = 0x40000;
pub const DFLAG_SEND_SENDER: u64 = 0x80000;
pub const DFLAG_BIG_SEQTRACE_LABELS: u64 = 0x0010_0000;
pub const DFLAG_EXIT_PAYLOAD: u64 = 0x0040_0000;
pub const DFLAG_FRAGMENTS: u64 = 0x0080_0000;
pub const DFLAG_HANDSHAKE_23: u64 = 0x0100_0000;
pub const DFLAG_UNLINK_ID: u64 = 0x0200_0000;
pub const DFLAG_MANDATORY_25_DIGEST: u64 = 0x0400_0000;

pub const DFLAG_SPAWN: u64 = 0x01 << 32;
pub const DFLAG_NAME_ME: u64 = 0x02 << 32;
pub const DFLAG_V4_NC: u64 = 0x04 << 32;
pub const DFLAG_ALIAS: u64 = 0x08 << 32;

/// OTP 25 mandatory flag bundle.
pub const MANDATORY_DFLAGS_25: u64 = DFLAG_EXTENDED_REFERENCES
    | DFLAG_FUN_TAGS
    | DFLAG_EXTENDED_PIDS_PORTS
    | DFLAG_NEW_FUN_TAGS
    | DFLAG_EXPORT_PTR_TAG
    | DFLAG_BIT_BINARIES
    | DFLAG_NEW_FLOATS
    | DFLAG_UTF8_ATOMS
    | DFLAG_MAP_TAG
    | DFLAG_BIG_CREATION
    | DFLAG_HANDSHAKE_23;

/// OTP 26+ mandatory flag bundle.
pub const MANDATORY_DFLAGS_26: u64 = DFLAG_V4_NC | DFLAG_UNLINK_ID;

/// Default capability flags advertised by `erlang-dist` (compatible with OTP 25–29).
pub fn default_local_flags(hidden: bool) -> u64 {
    let mut flags = MANDATORY_DFLAGS_25
        | MANDATORY_DFLAGS_26
        | DFLAG_MANDATORY_25_DIGEST
        | DFLAG_ATOM_CACHE
        | DFLAG_DIST_HDR_ATOM_CACHE
        | DFLAG_DIST_MONITOR
        | DFLAG_DIST_MONITOR_NAME
        | DFLAG_SMALL_ATOM_TAGS
        | DFLAG_SEND_SENDER
        | DFLAG_BIG_SEQTRACE_LABELS
        | DFLAG_EXIT_PAYLOAD
        | DFLAG_FRAGMENTS
        | DFLAG_ALIAS;
    if !hidden {
        flags |= DFLAG_PUBLISHED;
    }
    flags
}

/// Wire framing mode during the Distribution v6 handshake.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HandshakeFrameMode {
    /// Plain TCP (`inet_tcp_dist`): 2-byte big-endian length prefix during handshake,
    /// switching to 4-byte length prefix immediately after handshake succeeds.
    Packet2,
    /// TLS (`inet_tls_dist`): 4-byte big-endian length prefix throughout handshake and data!
    Packet4,
}

/// Maximum size of any single handshake message (64 KiB cap prevents OOM before auth).
const MAX_HANDSHAKE_FRAME: usize = 64 * 1024;

/// Local node identity passed into the handshake state machine.
#[derive(Clone, Debug)]
pub struct LocalIdentity {
    pub node_name: String,
    pub cookie: String,
    pub creation: u32,
    pub flags: u64,
}

/// Authenticated remote peer metadata produced by a successful Distribution v6 handshake.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerHandshakeInfo {
    pub node_name: String,
    pub creation: u32,
    pub peer_flags: u64,
    pub negotiated_flags: u64,
    pub simultaneous: bool,
}

/// Decision returned by the server-side simultaneous-dial/existing-connection callback
/// when an inbound `'N'` handshake names `peer_node_name`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InboundAcceptDecision {
    /// No conflict; reply `"ok"`.
    Ok,
    /// Simultaneous dial where inbound wins (`local_name < peer_name`); reply `"ok_simultaneous"`.
    OkSimultaneous,
    /// Simultaneous dial where our outbound wins (`local_name > peer_name`); reply `"nok"`.
    Nok,
    /// An existing connection is already alive; send `"alive"` and let initiator confirm `"true"`/`"false"`.
    Alive,
    /// Peer is not allowed; reply `"not_allowed"`.
    NotAllowed,
}

/// Computes the standard Erlang Distribution MD5 cookie challenge digest:
/// `md5(format!("{cookie}{challenge}"))`.
pub fn compute_challenge_digest(cookie: &str, challenge: u32) -> [u8; 16] {
    let mut hasher = Md5::new();
    hasher.update(cookie.as_bytes());
    hasher.update(challenge.to_string().as_bytes());
    let result = hasher.finalize();
    let mut out = [0u8; 16];
    out.copy_from_slice(&result);
    out
}

/// Constant-time 16-byte digest equality check.
fn ct_eq_16(a: &[u8; 16], b: &[u8; 16]) -> bool {
    let mut diff = 0u8;
    for i in 0..16 {
        diff |= a[i] ^ b[i];
    }
    diff == 0
}

fn random_challenge() -> u32 {
    rand::rng().random()
}

async fn write_hs_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    mode: HandshakeFrameMode,
    payload: &[u8],
) -> Result<(), DistError> {
    match mode {
        HandshakeFrameMode::Packet2 => {
            let len = u16::try_from(payload.len())
                .map_err(|_| DistError::Handshake(String::from("handshake frame exceeds u16")))?;
            writer.write_all(&len.to_be_bytes()).await?;
        }
        HandshakeFrameMode::Packet4 => {
            let len = u32::try_from(payload.len())
                .map_err(|_| DistError::Handshake(String::from("handshake frame exceeds u32")))?;
            writer.write_all(&len.to_be_bytes()).await?;
        }
    }
    writer.write_all(payload).await?;
    writer.flush().await?;
    Ok(())
}

async fn read_hs_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    mode: HandshakeFrameMode,
) -> Result<Vec<u8>, DistError> {
    let len = match mode {
        HandshakeFrameMode::Packet2 => {
            let mut b = [0u8; 2];
            reader.read_exact(&mut b).await?;
            usize::from(u16::from_be_bytes(b))
        }
        HandshakeFrameMode::Packet4 => {
            let mut b = [0u8; 4];
            reader.read_exact(&mut b).await?;
            u32::from_be_bytes(b) as usize
        }
    };
    if len == 0 || len > MAX_HANDSHAKE_FRAME {
        return Err(DistError::FrameTooLarge {
            len,
            max: MAX_HANDSHAKE_FRAME,
        });
    }
    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf).await?;
    Ok(buf)
}

/// Performs the **initiator (outbound)** side of the Distribution v6 `'N'` handshake.
///
/// # Errors
///
/// Returns [`DistError`] on I/O failure, malformed frame, authentication failure, or tie-break loss.
pub async fn handshake_outbound<S>(
    stream: &mut S,
    local: &LocalIdentity,
    mode: HandshakeFrameMode,
    expected_peer: Option<&str>,
) -> Result<PeerHandshakeInfo, DistError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // 1. Send `'N'` send_name: ['N', flags:u64, creation:u32, nlen:u16, name]
    let name_bytes = local.node_name.as_bytes();
    let nlen = u16::try_from(name_bytes.len())
        .map_err(|_| DistError::InvalidNodeName(local.node_name.clone()))?;
    let mut send_name = Vec::with_capacity(15 + name_bytes.len());
    send_name.push(b'N');
    send_name.extend_from_slice(&local.flags.to_be_bytes());
    send_name.extend_from_slice(&local.creation.to_be_bytes());
    send_name.extend_from_slice(&nlen.to_be_bytes());
    send_name.extend_from_slice(name_bytes);
    write_hs_frame(stream, mode, &send_name).await?;

    // 2. Read status: ['s', status_str]
    let status_frame = read_hs_frame(stream, mode).await?;
    if status_frame.first() != Some(&b's') {
        return Err(DistError::Handshake(format!(
            "expected status frame 's', got {:?}",
            status_frame.first()
        )));
    }
    let status = std::str::from_utf8(&status_frame[1..])
        .map_err(|_| DistError::Handshake(String::from("non-UTF8 status string")))?;
    let simultaneous = match status {
        "ok" => false,
        "ok_simultaneous" => true,
        "nok" => return Err(DistError::TieBreakLost),
        "alive" => {
            // OTP `dist_util.erl`: reply `[$s | "true"]` (`b"strue"`) to replace stale connection.
            write_hs_frame(stream, mode, b"strue").await?;
            false
        }
        "not_allowed" => return Err(DistError::AuthFailed),
        other => {
            return Err(DistError::Handshake(format!(
                "peer rejected handshake with status `{other}`"
            )));
        }
    };

    // 3. Read `'N'` challenge: ['N', flags:u64, challenge:u32, creation:u32, nlen:u16, name]
    let chal_frame = read_hs_frame(stream, mode).await?;
    if chal_frame.len() < 19 || chal_frame[0] != b'N' {
        return Err(DistError::Handshake(format!(
            "invalid v6 challenge frame (len={}, tag={:?})",
            chal_frame.len(),
            chal_frame.first()
        )));
    }
    let peer_flags = u64::from_be_bytes(
        chal_frame[1..9]
            .try_into()
            .map_err(|_| DistError::Handshake(String::from("short flags")))?,
    );
    let peer_challenge = u32::from_be_bytes(
        chal_frame[9..13]
            .try_into()
            .map_err(|_| DistError::Handshake(String::from("short challenge")))?,
    );
    let peer_creation = u32::from_be_bytes(
        chal_frame[13..17]
            .try_into()
            .map_err(|_| DistError::Handshake(String::from("short creation")))?,
    );
    let peer_nlen = usize::from(u16::from_be_bytes([chal_frame[17], chal_frame[18]]));
    if chal_frame.len() != 19 + peer_nlen {
        return Err(DistError::Handshake(String::from(
            "challenge frame name length mismatch",
        )));
    }
    let peer_name = std::str::from_utf8(&chal_frame[19..])
        .map_err(|_| DistError::Handshake(String::from("non-UTF8 peer name")))?
        .to_owned();
    validate_atom(&peer_name)?;
    if let Some(exp) = expected_peer
        && peer_name != exp
    {
        return Err(DistError::Handshake(format!(
            "peer identified as `{peer_name}`, expected `{exp}`"
        )));
    }

    // 4. Send `'r'` challenge_reply: ['r', my_challenge:u32, md5(cookie + peer_challenge)]
    let my_challenge = random_challenge();
    let my_digest = compute_challenge_digest(&local.cookie, peer_challenge);
    let mut reply = Vec::with_capacity(21);
    reply.push(b'r');
    reply.extend_from_slice(&my_challenge.to_be_bytes());
    reply.extend_from_slice(&my_digest);
    write_hs_frame(stream, mode, &reply).await?;

    // 5. Read `'a'` challenge_ack: ['a', md5(cookie + my_challenge)]
    let ack = read_hs_frame(stream, mode).await?;
    if ack.len() != 17 || ack[0] != b'a' {
        return Err(DistError::AuthFailed);
    }
    let expected_ack = compute_challenge_digest(&local.cookie, my_challenge);
    let mut got_ack = [0u8; 16];
    got_ack.copy_from_slice(&ack[1..17]);
    if !ct_eq_16(&got_ack, &expected_ack) {
        return Err(DistError::AuthFailed);
    }

    Ok(PeerHandshakeInfo {
        node_name: peer_name,
        creation: peer_creation,
        peer_flags,
        negotiated_flags: local.flags & peer_flags,
        simultaneous,
    })
}

/// Performs the **responder (inbound)** side of the Distribution v6 `'N'` handshake.
///
/// Calls `decide_peer(&peer_node_name)` after reading the peer's `'N'` name frame so
/// the node can enforce lexicographic simultaneous-dial tie-breaking (`ok` /
/// `ok_simultaneous` / `nok` / `alive`) BEFORE sending the challenge.
///
/// # Errors
///
/// Returns [`DistError`] on I/O failure, malformed frame, rejected peer, or authentication failure.
pub async fn handshake_inbound<S, F>(
    stream: &mut S,
    local: &LocalIdentity,
    mode: HandshakeFrameMode,
    decide_peer: F,
) -> Result<PeerHandshakeInfo, DistError>
where
    S: AsyncRead + AsyncWrite + Unpin,
    F: FnOnce(&str) -> InboundAcceptDecision,
{
    // 1. Read `'N'` send_name: ['N', flags:u64, creation:u32, nlen:u16, name]
    let name_frame = read_hs_frame(stream, mode).await?;
    if name_frame.len() < 15 || name_frame[0] != b'N' {
        return Err(DistError::Handshake(format!(
            "expected v6 'N' name frame, got tag {:?} len {}",
            name_frame.first(),
            name_frame.len()
        )));
    }
    let peer_flags = u64::from_be_bytes(
        name_frame[1..9]
            .try_into()
            .map_err(|_| DistError::Handshake(String::from("short flags")))?,
    );
    let peer_creation = u32::from_be_bytes(
        name_frame[9..13]
            .try_into()
            .map_err(|_| DistError::Handshake(String::from("short creation")))?,
    );
    let peer_nlen = usize::from(u16::from_be_bytes([name_frame[13], name_frame[14]]));
    if name_frame.len() != 15 + peer_nlen {
        return Err(DistError::Handshake(String::from(
            "inbound name frame length mismatch",
        )));
    }
    let peer_name = std::str::from_utf8(&name_frame[15..])
        .map_err(|_| DistError::Handshake(String::from("non-UTF8 inbound peer name")))?
        .to_owned();
    validate_atom(&peer_name)?;

    // 2. Decide status (simultaneous tie-break / existing alive check) & send `'s'`.
    let decision = decide_peer(&peer_name);
    let simultaneous = match decision {
        InboundAcceptDecision::Ok => {
            write_hs_frame(stream, mode, b"sok").await?;
            false
        }
        InboundAcceptDecision::OkSimultaneous => {
            write_hs_frame(stream, mode, b"sok_simultaneous").await?;
            true
        }
        InboundAcceptDecision::Nok => {
            write_hs_frame(stream, mode, b"snok").await?;
            return Err(DistError::TieBreakLost);
        }
        InboundAcceptDecision::NotAllowed => {
            write_hs_frame(stream, mode, b"snot_allowed").await?;
            return Err(DistError::AuthFailed);
        }
        InboundAcceptDecision::Alive => {
            write_hs_frame(stream, mode, b"salive").await?;
            let confirm = read_hs_frame(stream, mode).await?;
            // OTP `dist_util.erl` sends `[$s | "true"]` (`b"strue"`) to confirm replacing existing link.
            if confirm != b"strue" {
                return Err(DistError::TieBreakLost);
            }
            false
        }
    };

    // 3. Send `'N'` challenge: ['N', flags:u64, my_challenge:u32, creation:u32, nlen:u16, local_name]
    let my_challenge = random_challenge();
    let local_bytes = local.node_name.as_bytes();
    let local_nlen = u16::try_from(local_bytes.len())
        .map_err(|_| DistError::InvalidNodeName(local.node_name.clone()))?;
    let mut chal = Vec::with_capacity(19 + local_bytes.len());
    chal.push(b'N');
    chal.extend_from_slice(&local.flags.to_be_bytes());
    chal.extend_from_slice(&my_challenge.to_be_bytes());
    chal.extend_from_slice(&local.creation.to_be_bytes());
    chal.extend_from_slice(&local_nlen.to_be_bytes());
    chal.extend_from_slice(local_bytes);
    write_hs_frame(stream, mode, &chal).await?;

    // 4. Read `'r'` challenge_reply: ['r', peer_challenge:u32, digest:16]
    let reply = read_hs_frame(stream, mode).await?;
    if reply.len() != 21 || reply[0] != b'r' {
        return Err(DistError::AuthFailed);
    }
    let peer_challenge = u32::from_be_bytes([reply[1], reply[2], reply[3], reply[4]]);
    let mut peer_digest = [0u8; 16];
    peer_digest.copy_from_slice(&reply[5..21]);
    let expected_digest = compute_challenge_digest(&local.cookie, my_challenge);
    if !ct_eq_16(&peer_digest, &expected_digest) {
        return Err(DistError::AuthFailed);
    }

    // 5. Send `'a'` challenge_ack: ['a', md5(cookie + peer_challenge)]
    let ack_digest = compute_challenge_digest(&local.cookie, peer_challenge);
    let mut ack = Vec::with_capacity(17);
    ack.push(b'a');
    ack.extend_from_slice(&ack_digest);
    write_hs_frame(stream, mode, &ack).await?;

    Ok(PeerHandshakeInfo {
        node_name: peer_name,
        creation: peer_creation,
        peer_flags,
        negotiated_flags: local.flags & peer_flags,
        simultaneous,
    })
}

/// Evaluates the standard OTP lexicographic tie-breaker when an inbound connection
/// from `peer_name` arrives while we already have an in-flight outbound dial to `peer_name`.
///
/// Matches OTP `dist_util.erl`:
/// - If `local_name > peer_name`: our outbound wins -> return [`InboundAcceptDecision::Nok`].
/// - If `local_name < peer_name`: peer's inbound wins -> return [`InboundAcceptDecision::OkSimultaneous`].
#[inline]
pub fn simultaneous_tie_break(local_name: &str, peer_name: &str) -> InboundAcceptDecision {
    if local_name > peer_name {
        InboundAcceptDecision::Nok
    } else {
        InboundAcceptDecision::OkSimultaneous
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn handshake_v6_packet2_and_packet4_success_and_bad_cookie_rejected() {
        for mode in [HandshakeFrameMode::Packet2, HandshakeFrameMode::Packet4] {
            let (mut a, mut b) = tokio::io::duplex(4096);
            let id_a = LocalIdentity {
                node_name: String::from("alpha@127.0.0.1"),
                cookie: String::from("secret_cookie_123"),
                creation: 11,
                flags: default_local_flags(false),
            };
            let id_b = LocalIdentity {
                node_name: String::from("beta@127.0.0.1"),
                cookie: String::from("secret_cookie_123"),
                creation: 22,
                flags: default_local_flags(false),
            };

            let (ra, rb) = tokio::join!(
                handshake_outbound(&mut a, &id_a, mode, Some("beta@127.0.0.1")),
                handshake_inbound(&mut b, &id_b, mode, |_| InboundAcceptDecision::Ok)
            );
            let info_a = ra.unwrap();
            let info_b = rb.unwrap();
            assert_eq!(info_a.node_name, "beta@127.0.0.1");
            assert_eq!(info_a.creation, 22);
            assert_eq!(info_b.node_name, "alpha@127.0.0.1");
            assert_eq!(info_b.creation, 11);
            assert_ne!(info_a.negotiated_flags & DFLAG_ALIAS, 0);
            assert_ne!(info_a.negotiated_flags & DFLAG_FRAGMENTS, 0);
        }

        // Wrong cookie MUST fail authentication!
        let (a, b) = tokio::io::duplex(4096);
        let id_a = LocalIdentity {
            node_name: String::from("alpha@127.0.0.1"),
            cookie: String::from("cookie_a"),
            creation: 1,
            flags: default_local_flags(false),
        };
        let id_b = LocalIdentity {
            node_name: String::from("beta@127.0.0.1"),
            cookie: String::from("cookie_b"),
            creation: 2,
            flags: default_local_flags(false),
        };
        let (ra, rb) = tokio::join!(
            async move {
                let mut a = a;
                handshake_outbound(&mut a, &id_a, HandshakeFrameMode::Packet2, None).await
            },
            async move {
                let mut b = b;
                handshake_inbound(&mut b, &id_b, HandshakeFrameMode::Packet2, |_| {
                    InboundAcceptDecision::Ok
                })
                .await
            }
        );
        assert!(ra.is_err());
        assert!(matches!(rb, Err(DistError::AuthFailed)));
    }
}
