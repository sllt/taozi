#![forbid(unsafe_code)]

//! Fundamental zero-dependency addressing types: [`ShardId`], [`NodeName`],
//! [`Pid`], [`Ref`] (with strict [`parse_ref`] validation), and [`Addr`].

use std::borrow::Borrow;
use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::ops::Deref;
use std::str::FromStr;
use std::sync::Arc;

use crate::error::{ParseNodeNameError, ParseRefError};

/// Maximum UTF-8 byte length stored inline inside [`NodeName`] without heap allocation.
pub const NODE_NAME_INLINE_CAP: usize = 23;

/// Identifier of a pinned core shard in Tier B (`Pinned`) execution.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct ShardId(pub u16);

impl ShardId {
    /// Returns the shard identifier as a `usize` array index.
    #[inline]
    pub const fn index(self) -> usize {
        self.0 as usize
    }
}

impl fmt::Display for ShardId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "shard-{}", self.0)
    }
}

/// Non-zero inline byte length (`1..=23`) providing 233 niche values so `rustc`
/// packs both `NodeNameRepr` and `Option<NodeName>` into 24 bytes in 100% safe Rust.
#[derive(Clone, Copy)]
#[repr(u8)]
enum InlineLen {
    L1 = 1,
    L2 = 2,
    L3 = 3,
    L4 = 4,
    L5 = 5,
    L6 = 6,
    L7 = 7,
    L8 = 8,
    L9 = 9,
    L10 = 10,
    L11 = 11,
    L12 = 12,
    L13 = 13,
    L14 = 14,
    L15 = 15,
    L16 = 16,
    L17 = 17,
    L18 = 18,
    L19 = 19,
    L20 = 20,
    L21 = 21,
    L22 = 22,
    L23 = 23,
}

impl InlineLen {
    #[inline]
    const fn from_usize(len: usize) -> Option<Self> {
        match len {
            1 => Some(Self::L1),
            2 => Some(Self::L2),
            3 => Some(Self::L3),
            4 => Some(Self::L4),
            5 => Some(Self::L5),
            6 => Some(Self::L6),
            7 => Some(Self::L7),
            8 => Some(Self::L8),
            9 => Some(Self::L9),
            10 => Some(Self::L10),
            11 => Some(Self::L11),
            12 => Some(Self::L12),
            13 => Some(Self::L13),
            14 => Some(Self::L14),
            15 => Some(Self::L15),
            16 => Some(Self::L16),
            17 => Some(Self::L17),
            18 => Some(Self::L18),
            19 => Some(Self::L19),
            20 => Some(Self::L20),
            21 => Some(Self::L21),
            22 => Some(Self::L22),
            23 => Some(Self::L23),
            _ => None,
        }
    }

    #[inline]
    const fn as_usize(self) -> usize {
        self as usize
    }
}

#[derive(Clone)]
enum NodeNameRepr {
    Inline {
        len: InlineLen,
        buf: [u8; NODE_NAME_INLINE_CAP],
    },
    Heap(Arc<str>),
}

/// Validated, `O(1)`-cloneable 24-byte node identifier.
///
/// Names up to [`NODE_NAME_INLINE_CAP`] (23) UTF-8 bytes are stored inline on
/// the stack with zero heap allocation; longer names are backed by `Arc<str>`.
#[derive(Clone)]
pub struct NodeName(NodeNameRepr);

#[cfg(target_pointer_width = "64")]
const _: () = {
    assert!(size_of::<NodeName>() == 24);
    assert!(size_of::<Option<NodeName>>() == 24);
};

impl NodeName {
    /// Validates and constructs a [`NodeName`].
    ///
    /// Rejects empty strings, `.` / `..`, whitespace, control characters, and
    /// `/`, `\`, `?`, `#`, `%` so node names can unambiguously appear in
    /// `node://<node>/<path>` references and `/nodes/<node>` cluster keys.
    ///
    /// # Errors
    ///
    /// Returns [`ParseNodeNameError`] if `name` fails validation.
    pub fn try_new(name: impl AsRef<str>) -> Result<Self, ParseNodeNameError> {
        let s = name.as_ref();
        validate_node_name(s)?;
        Ok(Self::from_validated(s))
    }

    /// Returns the node name as a string slice.
    #[inline]
    #[allow(clippy::missing_panics_doc)] // Invariant: inline bytes are validated UTF-8 on construction.
    pub fn as_str(&self) -> &str {
        match &self.0 {
            NodeNameRepr::Inline { len, buf } => {
                std::str::from_utf8(&buf[..len.as_usize()])
                    .expect("NodeName inline bytes are guaranteed valid UTF-8")
            }
            NodeNameRepr::Heap(arc) => arc,
        }
    }

    /// Returns `true` if the node name is stored inline on the stack.
    #[inline]
    pub const fn is_inline(&self) -> bool {
        matches!(self.0, NodeNameRepr::Inline { .. })
    }

    fn from_validated(s: &str) -> Self {
        let bytes = s.as_bytes();
        if let Some(len) = InlineLen::from_usize(bytes.len()) {
            let mut buf = [0u8; NODE_NAME_INLINE_CAP];
            buf[..bytes.len()].copy_from_slice(bytes);
            Self(NodeNameRepr::Inline { len, buf })
        } else {
            Self(NodeNameRepr::Heap(Arc::from(s)))
        }
    }
}

fn validate_node_name(s: &str) -> Result<(), ParseNodeNameError> {
    if s.is_empty() {
        return Err(ParseNodeNameError::Empty);
    }
    if s == "." || s == ".." {
        return Err(ParseNodeNameError::DotSegment);
    }
    for ch in s.chars() {
        if ch.is_whitespace()
            || ch.is_control()
            || matches!(ch, '/' | '\\' | '?' | '#' | '%')
        {
            return Err(ParseNodeNameError::InvalidChar(ch));
        }
    }
    Ok(())
}

impl Deref for NodeName {
    type Target = str;

    #[inline]
    fn deref(&self) -> &Self::Target {
        self.as_str()
    }
}

impl AsRef<str> for NodeName {
    #[inline]
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl Borrow<str> for NodeName {
    #[inline]
    fn borrow(&self) -> &str {
        self.as_str()
    }
}

impl PartialEq for NodeName {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

impl Eq for NodeName {}

impl PartialEq<str> for NodeName {
    #[inline]
    fn eq(&self, other: &str) -> bool {
        self.as_str() == other
    }
}

impl PartialEq<&str> for NodeName {
    #[inline]
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl PartialOrd for NodeName {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for NodeName {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_str().cmp(other.as_str())
    }
}

impl Hash for NodeName {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        // Must hash identically to `str` to uphold `Borrow<str>`.
        self.as_str().hash(state);
    }
}

impl fmt::Debug for NodeName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("NodeName").field(&self.as_str()).finish()
    }
}

impl fmt::Display for NodeName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for NodeName {
    type Err = ParseNodeNameError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::try_new(s)
    }
}

impl TryFrom<&str> for NodeName {
    type Error = ParseNodeNameError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl TryFrom<String> for NodeName {
    type Error = ParseNodeNameError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        validate_node_name(&value)?;
        if value.len() <= NODE_NAME_INLINE_CAP {
            Ok(Self::from_validated(&value))
        } else {
            Ok(Self(NodeNameRepr::Heap(Arc::from(value))))
        }
    }
}

impl TryFrom<Arc<str>> for NodeName {
    type Error = ParseNodeNameError;

    fn try_from(value: Arc<str>) -> Result<Self, Self::Error> {
        validate_node_name(&value)?;
        if value.len() <= NODE_NAME_INLINE_CAP {
            Ok(Self::from_validated(&value))
        } else {
            Ok(Self(NodeNameRepr::Heap(value)))
        }
    }
}

/// Physical incarnation identifier of an actor instance.
///
/// Bound to a single running incarnation; becomes permanently invalid once that
/// incarnation terminates or restarts.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Pid {
    /// Hosting node identifier.
    pub node: NodeName,
    /// Per-boot random identifier distinguishing restarts of the same node name.
    pub boot_id: [u8; 16],
    /// Monotonically increasing incarnation ID (`1..=u64::MAX`, never wraps).
    pub id: u64,
    /// `Some(shard)` if hosted on Tier B pinned shard `shard`, `None` for Tier A shared pool.
    pub shard: Option<ShardId>,
}

impl Pid {
    /// Constructs a new [`Pid`].
    #[inline]
    pub const fn new(
        node: NodeName,
        boot_id: [u8; 16],
        id: u64,
        shard: Option<ShardId>,
    ) -> Self {
        Self {
            node,
            boot_id,
            id,
            shard,
        }
    }
}

impl fmt::Display for Pid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.shard {
            Some(shard) => write!(f, "{}#{}@{}", self.node, self.id, shard),
            None => write!(f, "{}#{}", self.node, self.id),
        }
    }
}

/// Stable logical actor path that remains valid across supervised restarts and
/// cluster routing.
///
/// Always validated via [`parse_ref`], [`Ref::parse`], [`Ref::local`], or
/// [`Ref::remote`].
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Ref {
    node: Option<NodeName>,
    path: Arc<str>,
}

impl Ref {
    /// Parses a local path (`"engine/book_0"`) or node-qualified URI
    /// (`"node://node_b/engine/book_0"`).
    ///
    /// # Errors
    ///
    /// Returns [`ParseRefError`] if validation fails.
    pub fn parse(input: &str) -> Result<Self, ParseRefError> {
        parse_ref(input)
    }

    /// Constructs a local [`Ref`] (without a `node://` prefix).
    ///
    /// # Errors
    ///
    /// Returns [`ParseRefError`] if `path` is not a valid normalized relative path.
    pub fn local(path: &str) -> Result<Self, ParseRefError> {
        if path.contains("://") {
            return Err(ParseRefError::InvalidScheme);
        }
        validate_path(path)?;
        Ok(Self {
            node: None,
            path: Arc::from(path),
        })
    }

    /// Constructs a node-qualified [`Ref`] from an already validated [`NodeName`]
    /// and a relative path.
    ///
    /// # Errors
    ///
    /// Returns [`ParseRefError`] if `path` fails strict path validation.
    pub fn remote(node: NodeName, path: &str) -> Result<Self, ParseRefError> {
        if path.contains("://") {
            return Err(ParseRefError::InvalidScheme);
        }
        validate_path(path)?;
        Ok(Self {
            node: Some(node),
            path: Arc::from(path),
        })
    }

    /// Appends a single validated child segment (e.g. `"engine"` + `"book_0"` -> `"engine/book_0"`).
    ///
    /// # Errors
    ///
    /// Returns [`ParseRefError`] if `segment` is empty, contains `/`, is `.`/`..`,
    /// or contains forbidden characters.
    pub fn child(&self, segment: &str) -> Result<Self, ParseRefError> {
        if segment.contains('/') {
            return Err(ParseRefError::NestedSegment);
        }
        validate_segment(segment)?;
        let mut combined = String::with_capacity(self.path.len() + 1 + segment.len());
        combined.push_str(&self.path);
        combined.push('/');
        combined.push_str(segment);
        Ok(Self {
            node: self.node.clone(),
            path: Arc::from(combined),
        })
    }

    /// Returns the optional target node name.
    #[inline]
    pub const fn node(&self) -> Option<&NodeName> {
        self.node.as_ref()
    }

    /// Returns the validated logical path.
    #[inline]
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Returns a reference to the shared `Arc<str>` backing the path.
    #[inline]
    pub const fn path_arc(&self) -> &Arc<str> {
        &self.path
    }

    /// Decomposes this `Ref` into `(Option<NodeName>, Arc<str>)`.
    #[inline]
    pub fn into_parts(self) -> (Option<NodeName>, Arc<str>) {
        (self.node, self.path)
    }
}

impl fmt::Display for Ref {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.node {
            Some(node) => write!(f, "node://{node}/{}", self.path),
            None => f.write_str(&self.path),
        }
    }
}

impl FromStr for Ref {
    type Err = ParseRefError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        parse_ref(s)
    }
}

/// Strictly parses a logical actor reference string.
///
/// Accepts either:
/// - Local normalized path: `"engine"` or `"engine/book_0"`
/// - Node-qualified URI: `"node://<node>/<path>"` (e.g. `"node://node_b/engine/book_0"`)
///
/// Rejects empty paths, whitespace/control characters, query (`?`) or fragment (`#`),
/// URL percent escapes (`%`) or backslashes (`\`), empty segments (leading `/`,
/// trailing `/`, `//`), dot segments (`.` or `..`), and unknown URI schemes.
///
/// # Errors
///
/// Returns [`ParseRefError`] if any validation rule is violated.
pub fn parse_ref(input: &str) -> Result<Ref, ParseRefError> {
    if input.is_empty() {
        return Err(ParseRefError::Empty);
    }

    if let Some(rest) = input.strip_prefix("node://") {
        let Some((node_str, path_str)) = rest.split_once('/') else {
            return Err(ParseRefError::MissingPath);
        };
        let node = NodeName::try_new(node_str)?;
        if path_str.contains("://") {
            return Err(ParseRefError::InvalidScheme);
        }
        validate_path(path_str)?;
        return Ok(Ref {
            node: Some(node),
            path: Arc::from(path_str),
        });
    }

    if input.contains("://") {
        return Err(ParseRefError::InvalidScheme);
    }

    validate_path(input)?;
    Ok(Ref {
        node: None,
        path: Arc::from(input),
    })
}

fn validate_path(path: &str) -> Result<(), ParseRefError> {
    if path.is_empty() {
        return Err(ParseRefError::Empty);
    }
    for seg in path.split('/') {
        validate_segment(seg)?;
    }
    Ok(())
}

fn validate_segment(seg: &str) -> Result<(), ParseRefError> {
    if seg.is_empty() {
        return Err(ParseRefError::EmptySegment);
    }
    if seg == "." || seg == ".." {
        return Err(ParseRefError::DotSegment);
    }
    for ch in seg.chars() {
        if ch.is_whitespace() || ch.is_control() {
            return Err(ParseRefError::WhitespaceOrControl(ch));
        }
        if matches!(ch, '?' | '#') {
            return Err(ParseRefError::QueryOrFragment(ch));
        }
        if matches!(ch, '%' | '\\') {
            return Err(ParseRefError::ForbiddenEscape(ch));
        }
    }
    Ok(())
}

/// Unified untyped actor address, representing either a physical incarnation
/// ([`Pid`]) or a stable logical path ([`Ref`]).
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum Addr {
    /// Physical incarnation address.
    Pid(Pid),
    /// Stable logical path address.
    Ref(Ref),
}

impl Addr {
    /// Returns `true` if this address is a [`Pid`].
    #[inline]
    pub const fn is_pid(&self) -> bool {
        matches!(self, Self::Pid(_))
    }

    /// Returns `true` if this address is a [`Ref`].
    #[inline]
    pub const fn is_ref(&self) -> bool {
        matches!(self, Self::Ref(_))
    }

    /// Returns the underlying [`Pid`] if this address is `Addr::Pid`.
    #[inline]
    pub const fn as_pid(&self) -> Option<&Pid> {
        match self {
            Self::Pid(pid) => Some(pid),
            Self::Ref(_) => None,
        }
    }

    /// Returns the underlying [`Ref`] if this address is `Addr::Ref`.
    #[inline]
    pub const fn as_ref_addr(&self) -> Option<&Ref> {
        match self {
            Self::Pid(_) => None,
            Self::Ref(r) => Some(r),
        }
    }

    /// Returns the associated [`NodeName`], if present.
    #[inline]
    pub const fn node(&self) -> Option<&NodeName> {
        match self {
            Self::Pid(pid) => Some(&pid.node),
            Self::Ref(r) => r.node(),
        }
    }
}

impl From<Pid> for Addr {
    #[inline]
    fn from(pid: Pid) -> Self {
        Self::Pid(pid)
    }
}

impl From<Ref> for Addr {
    #[inline]
    fn from(r: Ref) -> Self {
        Self::Ref(r)
    }
}

impl fmt::Display for Addr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pid(pid) => fmt::Display::fmt(pid, f),
            Self::Ref(r) => fmt::Display::fmt(r, f),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};

    use super::*;

    #[test]
    fn node_name_inline_heap_and_conversions() {
        #[cfg(target_pointer_width = "64")]
        {
            assert_eq!(size_of::<NodeName>(), 24);
            assert_eq!(size_of::<Option<NodeName>>(), 24);
        }

        let exact_23 = "a".repeat(NODE_NAME_INLINE_CAP);
        let n23 = NodeName::try_new(&exact_23).expect("23B node name should be valid");
        assert!(n23.is_inline());
        assert_eq!(n23.as_str(), exact_23);
        assert_eq!(n23, exact_23.as_str());

        let exact_24 = "b".repeat(NODE_NAME_INLINE_CAP + 1);
        let n24 = NodeName::try_new(&exact_24).expect("24B node name should be valid");
        assert!(!n24.is_inline());
        assert_eq!(n24.as_str(), exact_24);

        // Multi-byte UTF-8 boundary check: 7 * 3 = 21B (inline), 8 * 3 = 24B (heap).
        let utf8_21 = "桃".repeat(7);
        let n_utf8_in = NodeName::try_new(&utf8_21).expect("21B UTF-8 should be valid");
        assert!(n_utf8_in.is_inline());
        assert_eq!(n_utf8_in.as_str(), utf8_21);

        let utf8_24 = "桃".repeat(8);
        let n_utf8_heap = NodeName::try_new(&utf8_24).expect("24B UTF-8 should be valid");
        assert!(!n_utf8_heap.is_inline());
        assert_eq!(n_utf8_heap.as_str(), utf8_24);

        // Erlang-style and IPv6 host:port node names work.
        let erl: NodeName = "rust@127.0.0.1".parse().unwrap();
        assert!(erl.is_inline());
        assert_eq!(erl.to_string(), "rust@127.0.0.1");

        let ipv6 = NodeName::try_from(String::from("[::1]:9000")).unwrap();
        assert!(ipv6.is_inline());
        assert_eq!(ipv6.as_str(), "[::1]:9000");

        let long_owned = NodeName::try_from("x".repeat(32)).unwrap();
        assert!(!long_owned.is_inline());
        assert_eq!(long_owned.len(), 32);

        let arc_short: Arc<str> = Arc::from("short");
        assert!(NodeName::try_from(arc_short).unwrap().is_inline());
        let arc_long: Arc<str> = Arc::from("this-long-node-name-uses-arc-storage");
        assert!(!NodeName::try_from(arc_long).unwrap().is_inline());
    }

    #[test]
    fn node_name_borrow_str_hash_and_ord_invariants() {
        let short = NodeName::try_new("alpha").unwrap();
        let long = NodeName::try_new("this-is-a-very-long-node-name-exceeding-23-bytes").unwrap();
        assert!(short.is_inline());
        assert!(!long.is_inline());

        let mut map: HashMap<NodeName, u32> = HashMap::new();
        map.insert(short.clone(), 1);
        map.insert(long.clone(), 2);

        // Lookup by `&str` requires Hash + Eq to match `str` identically.
        assert_eq!(map.get("alpha"), Some(&1));
        assert_eq!(
            map.get("this-is-a-very-long-node-name-exceeding-23-bytes"),
            Some(&2)
        );
        assert!(short < long);
    }

    #[test]
    fn node_name_validation_rejects_invalid_inputs() {
        assert_eq!(NodeName::try_new(""), Err(ParseNodeNameError::Empty));
        assert_eq!(NodeName::try_new("."), Err(ParseNodeNameError::DotSegment));
        assert_eq!(NodeName::try_new(".."), Err(ParseNodeNameError::DotSegment));
        for bad in [
            " node",
            "node ",
            "node a",
            "node\ta",
            "node\na",
            "node/a",
            "node\\a",
            "node?a",
            "node#a",
            "node%20a",
            "\0bad",
        ] {
            assert!(
                NodeName::try_new(bad).is_err(),
                "expected invalid node name for {bad:?}"
            );
        }
    }

    #[test]
    fn parse_ref_and_constructors_accept_valid_inputs() {
        let local = Ref::local("engine/book_0").unwrap();
        assert_eq!(local.node(), None);
        assert_eq!(local.path(), "engine/book_0");
        assert_eq!(local.path_arc().as_ref(), "engine/book_0");
        assert_eq!(local.to_string(), "engine/book_0");
        assert_eq!(parse_ref(&local.to_string()), Ok(local.clone()));

        let with_dot_in_name = parse_ref("v1.0/book.btc").unwrap();
        assert_eq!(with_dot_in_name.path(), "v1.0/book.btc");

        let remote = parse_ref("node://node_b/engine/book_0").unwrap();
        assert_eq!(remote.node().map(NodeName::as_str), Some("node_b"));
        assert_eq!(remote.path(), "engine/book_0");
        assert_eq!(remote.to_string(), "node://node_b/engine/book_0");
        assert_eq!(parse_ref(&remote.to_string()), Ok(remote.clone()));

        let remote_ctor =
            Ref::remote(NodeName::try_new("node_b").unwrap(), "engine/book_0").unwrap();
        assert_eq!(remote_ctor, remote);

        let ipv6_ref: Ref = "node://[::1]:9000/engine/a".parse().unwrap();
        assert_eq!(ipv6_ref.node().map(NodeName::as_str), Some("[::1]:9000"));
        assert_eq!(ipv6_ref.path(), "engine/a");
        assert_eq!(parse_ref(&ipv6_ref.to_string()), Ok(ipv6_ref));

        let child_local = local.child("matcher").unwrap();
        assert_eq!(child_local.node(), None);
        assert_eq!(child_local.path(), "engine/book_0/matcher");

        let child_remote = remote.child("matcher").unwrap();
        assert_eq!(child_remote.node().map(NodeName::as_str), Some("node_b"));
        assert_eq!(child_remote.path(), "engine/book_0/matcher");

        let (node_part, path_part) = child_remote.into_parts();
        assert_eq!(node_part.as_deref(), Some("node_b"));
        assert_eq!(path_part.as_ref(), "engine/book_0/matcher");

        for bad_seg in ["", ".", "..", "a/b", "a b", "a?b", "a#b", "a%20b", "a\\b"] {
            assert!(local.child(bad_seg).is_err(), "expected invalid child {bad_seg:?}");
        }
    }

    #[test]
    fn parse_ref_rejects_malformed_inputs() {
        assert_eq!(parse_ref(""), Err(ParseRefError::Empty));
        assert_eq!(parse_ref("/engine"), Err(ParseRefError::EmptySegment));
        assert_eq!(parse_ref("engine/"), Err(ParseRefError::EmptySegment));
        assert_eq!(parse_ref("engine//book"), Err(ParseRefError::EmptySegment));
        assert_eq!(parse_ref("."), Err(ParseRefError::DotSegment));
        assert_eq!(parse_ref(".."), Err(ParseRefError::DotSegment));
        assert_eq!(parse_ref("engine/./book"), Err(ParseRefError::DotSegment));
        assert_eq!(parse_ref("engine/../book"), Err(ParseRefError::DotSegment));
        assert_eq!(
            parse_ref(" engine"),
            Err(ParseRefError::WhitespaceOrControl(' '))
        );
        assert_eq!(
            parse_ref("engine "),
            Err(ParseRefError::WhitespaceOrControl(' '))
        );
        assert_eq!(
            parse_ref("engine/book 0"),
            Err(ParseRefError::WhitespaceOrControl(' '))
        );
        assert_eq!(
            parse_ref("engine/book\t0"),
            Err(ParseRefError::WhitespaceOrControl('\t'))
        );
        assert_eq!(
            parse_ref("engine/book\x00"),
            Err(ParseRefError::WhitespaceOrControl('\x00'))
        );
        assert_eq!(
            parse_ref("engine/book?foo=1"),
            Err(ParseRefError::QueryOrFragment('?'))
        );
        assert_eq!(
            parse_ref("engine/book#frag"),
            Err(ParseRefError::QueryOrFragment('#'))
        );
        assert_eq!(
            parse_ref("engine/book%2F0"),
            Err(ParseRefError::ForbiddenEscape('%'))
        );
        assert_eq!(
            parse_ref("engine\\book"),
            Err(ParseRefError::ForbiddenEscape('\\'))
        );
        assert_eq!(parse_ref("http://node_b/a"), Err(ParseRefError::InvalidScheme));
        assert_eq!(parse_ref("node://node_b"), Err(ParseRefError::MissingPath));
        assert_eq!(parse_ref("node://node_b/"), Err(ParseRefError::Empty));
        assert_eq!(
            parse_ref("node:///engine"),
            Err(ParseRefError::InvalidNode(ParseNodeNameError::Empty))
        );
        assert_eq!(
            parse_ref("node:///http://x"),
            Err(ParseRefError::InvalidNode(ParseNodeNameError::Empty))
        );
        assert_eq!(
            parse_ref("node://./engine"),
            Err(ParseRefError::InvalidNode(ParseNodeNameError::DotSegment))
        );
        assert_eq!(
            parse_ref("node://../engine"),
            Err(ParseRefError::InvalidNode(ParseNodeNameError::DotSegment))
        );
        assert_eq!(
            parse_ref("node://node_b/http://x"),
            Err(ParseRefError::InvalidScheme)
        );
        assert_eq!(
            Ref::local("node://node_b/a"),
            Err(ParseRefError::InvalidScheme)
        );
        assert_eq!(
            Ref::remote(NodeName::try_new("node_b").unwrap(), "http://x"),
            Err(ParseRefError::InvalidScheme)
        );
    }

    #[test]
    fn pid_and_addr_semantics() {
        let node = NodeName::try_new("node_a").unwrap();
        let pid_shared = Pid::new(node.clone(), [1; 16], 1, None);
        let pid_pinned = Pid::new(node.clone(), [1; 16], 2, Some(ShardId(3)));
        assert_eq!(pid_shared.to_string(), "node_a#1");
        assert_eq!(pid_pinned.to_string(), "node_a#2@shard-3");
        assert_eq!(ShardId(3).index(), 3);

        let r = parse_ref("node://node_a/engine/book_0").unwrap();
        let a1 = Addr::from(pid_shared.clone());
        let a2 = Addr::from(r.clone());
        assert!(a1.is_pid());
        assert!(!a1.is_ref());
        assert_eq!(a1.as_pid(), Some(&pid_shared));
        assert_eq!(a1.as_ref_addr(), None);
        assert_eq!(a1.node(), Some(&node));

        assert!(a2.is_ref());
        assert!(!a2.is_pid());
        assert_eq!(a2.as_ref_addr(), Some(&r));
        assert_eq!(a2.as_pid(), None);
        assert_eq!(a2.node(), Some(&node));

        let mut set = HashSet::new();
        set.insert(a1);
        set.insert(a2);
        assert_eq!(set.len(), 2);
    }
}
