#![forbid(unsafe_code)]

//! Error types for `erlang-dist` (ETF codec, `serde_etf`, EPMD, and Distribution v6).

use std::fmt;

/// Errors produced when encoding or decoding Erlang External Term Format (ETF)
/// or converting via [`serde_etf`](crate::serde_etf).
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum EtfError {
    /// Input ended unexpectedly while reading an ETF term or header.
    #[error("unexpected EOF while decoding ETF")]
    UnexpectedEof,
    /// Leading ETF version magic byte was not `131`.
    #[error("invalid ETF version byte {0} (expected 131)")]
    InvalidVersion(u8),
    /// Encountered an unrecognized or unsupported ETF type tag.
    #[error("unknown or unsupported ETF tag {0}")]
    UnknownTag(u8),
    /// Pre-decode memory budget was exceeded (protects against OOM bombs).
    #[error("ETF memory budget exceeded ({used} > {max} bytes)")]
    BudgetExceeded { used: usize, max: usize },
    /// Nesting depth exceeded the configured limit (protects against stack overflow).
    #[error("ETF nesting depth exceeded maximum {max}")]
    DepthExceeded { max: usize },
    /// Collection element count exceeded the configured limit.
    #[error("ETF collection length {len} exceeds maximum {max}")]
    CollectionTooLarge { len: usize, max: usize },
    /// Atom exceeded the Erlang/OTP 255-character limit.
    #[error("atom length {len} exceeds OTP limit {max}")]
    AtomTooLong { len: usize, max: usize },
    /// UTF-8 decoding failed for an atom or string.
    #[error("invalid UTF-8 in ETF atom or string")]
    InvalidUtf8,
    /// Map contained duplicate keys under exact Erlang `=:=` equality.
    #[error("ETF map contains duplicate key")]
    DuplicateMapKey,
    /// Invalid `BIT_BINARY_EXT` trailing bit count (must be `1..=8`, or `0` only if empty).
    #[error("invalid bit binary trailing bits {0}")]
    InvalidBitBinaryBits(u8),
    /// Invalid `SMALL_BIG_EXT` / `LARGE_BIG_EXT` sign byte (must be `0` or `1`).
    #[error("invalid bigint sign byte {0}")]
    InvalidBigIntSign(u8),
    /// Invalid `FLOAT_EXT` / `NEW_FLOAT_EXT` encoding (e.g. non-finite or malformed ASCII).
    #[error("invalid ETF float encoding: {0}")]
    InvalidFloat(String),
    /// Zlib decompression failed or exceeded `max_decompressed_bytes` (decompression bomb).
    #[error("ETF zlib decompression failed: {0}")]
    DecompressionFailed(String),
    /// Declared uncompressed size in tag `80` did not match actual decompressed length.
    #[error("ETF decompressed size mismatch: declared {expected}, actual {actual}")]
    DecompressedSizeMismatch { expected: usize, actual: usize },
    /// Atom cache index or local table reference was out of range or unpopulated.
    #[error("invalid or unresolved atom cache reference {0}")]
    AtomCache(String),
    /// Unexpected trailing bytes remained after decoding a complete ETF term.
    #[error("ETF payload had {0} trailing byte(s)")]
    TrailingBytes(usize),
    /// Term could not be encoded (e.g., length exceeds ETF field width).
    #[error("term cannot be encoded in ETF: {0}")]
    Encode(String),
    /// `serde_etf` serialization or deserialization error.
    #[error("serde_etf error: {0}")]
    Serde(String),
}

impl serde::ser::Error for EtfError {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        Self::Serde(msg.to_string())
    }
}

impl serde::de::Error for EtfError {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        Self::Serde(msg.to_string())
    }
}

/// Errors produced by EPMD registration/lookup and Distribution v6 transport.
#[derive(Debug, thiserror::Error)]
pub enum DistError {
    /// Underlying TCP/TLS I/O error.
    #[error("distribution I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// ETF encoding or decoding error.
    #[error(transparent)]
    Etf(#[from] EtfError),
    /// EPMD registration or node discovery error.
    #[error("EPMD error: {0}")]
    Epmd(String),
    /// Distribution v6 handshake protocol failure.
    #[error("distribution handshake error: {0}")]
    Handshake(String),
    /// Cookie challenge authentication failed.
    #[error("distribution cookie authentication failed")]
    AuthFailed,
    /// Simultaneous dial lost lexicographic tie-breaker (peer's connection wins).
    #[error("simultaneous dial yielded to peer connection")]
    TieBreakLost,
    /// Target Erlang node could not be found in EPMD or static directory.
    #[error("Erlang node `{0}` not found")]
    NodeNotFound(String),
    /// Peer connection closed or became unreachable.
    #[error("Erlang peer `{0}` disconnected")]
    PeerDisconnected(String),
    /// Distribution frame exceeded maximum configured size.
    #[error("distribution frame length {len} exceeds maximum {max}")]
    FrameTooLarge { len: usize, max: usize },
    /// Fragmented message (`DIST_FRAG_HEADER`/`DIST_FRAG_CONT`) reassembly failed.
    #[error("distribution fragment reassembly error: {0}")]
    FragmentReassembly(String),
    /// TLS configuration or handshake error (`inet_tls`).
    #[error("distribution TLS error: {0}")]
    Tls(String),
    /// Operation timed out.
    #[error("distribution operation timed out")]
    Timeout,
    /// Local node is shutting down or was forced offline (e.g. EPMD disconnected).
    #[error("Erlang distribution node is shutting down")]
    ShuttingDown,
    /// Invalid node name (must be `<name>@<host>` within OTP atom bounds).
    #[error("invalid Erlang node name `{0}`")]
    InvalidNodeName(String),
}
