#![forbid(unsafe_code)]

//! Standalone pure-Rust Erlang/OTP Distribution v6, bounded safe ETF, and
//! `serde_etf` protocol stack (`E1.1`).
//!
//! **Zero coupling to `taozi` core** — usable by any Rust project to connect
//! natively to Erlang/OTP 25–29, Elixir, Gleam, or Pi Lang BEAM clusters!
//!
//! # Example: Bounded ETF & Idiomatic `serde_etf` Round-Trip
//!
//! ```rust
//! use erlang_dist::{EtfLimits, Term, decode_etf, encode_etf, from_term, to_term};
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
//! enum Reply {
//!     Ok(u64),
//!     Error(String),
//! }
//!
//! let term = to_term(&Reply::Ok(42)).unwrap();
//! assert_eq!(term, Term::Tuple(vec![Term::atom("ok"), Term::FixInt(42)]));
//!
//! let wire = encode_etf(&term).unwrap();
//! let decoded_term = decode_etf(&wire, &EtfLimits::default()).unwrap();
//! let decoded: Reply = from_term(&decoded_term).unwrap();
//! assert_eq!(decoded, Reply::Ok(42));
//! ```

pub mod control;
pub mod epmd;
pub mod error;
pub mod etf;
pub mod handshake;
pub mod node;
pub mod serde_etf;
pub mod tls;
pub mod term;

pub use control::{DistMessage, ProcTarget};
pub use epmd::{
    DEFAULT_EPMD_PORT, EpmdNodeInfo, EpmdRegistration, NodeDirectory, epmd_list_names,
    epmd_lookup_node, epmd_lookup_node_host, epmd_register_alive2, split_node_name,
};
pub use error::{DistError, EtfError};
pub use etf::{
    ATOM_CACHE_SIZE, AtomCache, DistAtomTable, ETF_VERSION, EtfLimits, decode_dist_atom_table,
    decode_etf, decode_term_body, encode_dist_frame, encode_dist_frames_fragmented, encode_etf,
    encode_etf_compressed, encode_term_body,
};
pub use handshake::{
    DFLAG_ALIAS, DFLAG_ATOM_CACHE, DFLAG_DIST_HDR_ATOM_CACHE, DFLAG_EXIT_PAYLOAD, DFLAG_FRAGMENTS,
    DFLAG_MANDATORY_25_DIGEST, DFLAG_SEND_SENDER, DFLAG_UNLINK_ID, DFLAG_V4_NC, HandshakeFrameMode,
    PeerHandshakeInfo, default_local_flags,
};
pub use node::{
    ChannelDistHandler, DEFAULT_FRAGMENT_SIZE, DEFAULT_MAX_CONCURRENT_HANDSHAKES,
    DEFAULT_MAX_FRAME_BYTES, DEFAULT_MAX_OUTBOUND_QUEUE, DistConfig, DistEvent, DistHandler,
    ErlangNode, GenTarget,
};
pub use serde_etf::{from_term, from_tuple_args, to_snake_case, to_tagged_tuple, to_term};
pub use term::{BigInt, ErlFun, ErlPid, ErlPort, ErlRef, MAX_ATOM_CHARS, Term};
pub use tls::DistTlsConfig;
