#![forbid(unsafe_code)]

//! Complete Erlang Term AST with exact OTP `=:=` structural equality & hashing
//! for strict Map key deduplication, 5-word `NEWER_REFERENCE_EXT`, 64-bit `V4_PORT_EXT`,
//! arbitrary-precision `BigInt`, and structured `NEW_FUN_EXT` (for safe cross-connection
//! re-encoding without leaking source atom cache indices).

use std::fmt;
use std::hash::{Hash, Hasher};

/// Maximum number of Unicode scalar values permitted in an Erlang/OTP atom.
pub const MAX_ATOM_CHARS: usize = 255;

/// Validates an Erlang atom string (at most 255 Unicode characters per OTP spec).
///
/// # Errors
///
/// Returns [`EtfError::AtomTooLong`](crate::EtfError::AtomTooLong) if `s` exceeds 255 Unicode characters.
#[inline]
pub fn validate_atom(s: &str) -> Result<(), crate::EtfError> {
    let chars = s.chars().count();
    if chars > MAX_ATOM_CHARS {
        return Err(crate::EtfError::AtomTooLong {
            len: chars,
            max: MAX_ATOM_CHARS,
        });
    }
    Ok(())
}

/// Canonical arbitrary-precision signed integer matching ETF `SMALL_BIG_EXT` / `LARGE_BIG_EXT`.
///
/// Digits are stored in little-endian base-256 magnitude with no trailing zero bytes.
/// Zero is always represented as `negative = false, digits = []`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct BigInt {
    negative: bool,
    digits: Vec<u8>,
}

impl BigInt {
    /// Creates a canonical `BigInt` from sign and little-endian magnitude bytes.
    pub fn from_le_bytes(negative: bool, mut digits: Vec<u8>) -> Self {
        while digits.last() == Some(&0) {
            digits.pop();
        }
        let negative = if digits.is_empty() { false } else { negative };
        Self { negative, digits }
    }

    /// Creates a `BigInt` from an `i128`.
    pub fn from_i128(v: i128) -> Self {
        if v == 0 {
            return Self {
                negative: false,
                digits: Vec::new(),
            };
        }
        let negative = v < 0;
        let mag = v.unsigned_abs();
        Self::from_le_bytes(negative, mag.to_le_bytes().to_vec())
    }

    /// Creates a `BigInt` from a `u128`.
    pub fn from_u128(v: u128) -> Self {
        if v == 0 {
            return Self {
                negative: false,
                digits: Vec::new(),
            };
        }
        Self::from_le_bytes(false, v.to_le_bytes().to_vec())
    }

    /// Returns `true` if strictly negative.
    #[inline]
    pub const fn is_negative(&self) -> bool {
        self.negative
    }

    /// Little-endian base-256 magnitude bytes (stripped of trailing zeroes).
    #[inline]
    pub fn le_digits(&self) -> &[u8] {
        &self.digits
    }

    /// Attempts lossless conversion to `i64`.
    pub fn to_i64(&self) -> Option<i64> {
        let v = self.to_i128()?;
        i64::try_from(v).ok()
    }

    /// Attempts lossless conversion to `u64`.
    pub fn to_u64(&self) -> Option<u64> {
        if self.negative || self.digits.len() > 8 {
            return None;
        }
        let mut buf = [0u8; 8];
        buf[..self.digits.len()].copy_from_slice(&self.digits);
        Some(u64::from_le_bytes(buf))
    }

    /// Attempts lossless conversion to `u128`.
    pub fn to_u128(&self) -> Option<u128> {
        if self.negative || self.digits.len() > 16 {
            return None;
        }
        let mut buf = [0u8; 16];
        buf[..self.digits.len()].copy_from_slice(&self.digits);
        Some(u128::from_le_bytes(buf))
    }

    /// Attempts lossless conversion to `i128`.
    pub fn to_i128(&self) -> Option<i128> {
        if self.digits.len() > 16 {
            return None;
        }
        let mut buf = [0u8; 16];
        buf[..self.digits.len()].copy_from_slice(&self.digits);
        let mag = u128::from_le_bytes(buf);
        if self.negative {
            if mag == (1u128 << 127) {
                Some(i128::MIN)
            } else {
                i128::try_from(mag).ok().map(|x| -x)
            }
        } else {
            i128::try_from(mag).ok()
        }
    }
}

/// Erlang external process identifier (`NEW_PID_EXT` 88 / `PID_EXT` 103).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ErlPid {
    /// Node atom name (e.g. `"rust@127.0.0.1"`).
    pub node: String,
    /// Low 32-bit process number.
    pub id: u32,
    /// High 32-bit serial number.
    pub serial: u32,
    /// 32-bit node incarnation creation number.
    pub creation: u32,
}

impl ErlPid {
    /// Constructs a new Erlang PID.
    pub fn new(node: impl Into<String>, id: u32, serial: u32, creation: u32) -> Self {
        Self {
            node: node.into(),
            id,
            serial,
            creation,
        }
    }
}

/// Erlang external port identifier (`V4_PORT_EXT` 120 64-bit id / `NEW_PORT_EXT` 89).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ErlPort {
    /// Node atom name.
    pub node: String,
    /// 64-bit port identifier (OTP 26+ `V4_PORT_EXT`).
    pub id: u64,
    /// 32-bit node creation.
    pub creation: u32,
}

/// Erlang external reference (`NEWER_REFERENCE_EXT` 90 supporting up to 5 x 32-bit words).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ErlRef {
    /// Node atom name.
    pub node: String,
    /// 32-bit node creation.
    pub creation: u32,
    /// Reference identifier words (3 words classic, up to 5 words in OTP 24+ aliases/V4).
    pub ids: Vec<u32>,
}

impl ErlRef {
    /// Constructs a new Erlang reference.
    pub fn new(node: impl Into<String>, creation: u32, ids: Vec<u32>) -> Self {
        Self {
            node: node.into(),
            creation,
            ids,
        }
    }
}

/// Structured Erlang external closure (`NEW_FUN_EXT` 112).
///
/// Decoded completely into Rust `Term`s (never stored as opaque wire bytes) so
/// forwarding a fun across connections always re-encodes cleanly using the
/// destination connection's atom cache instead of leaking source cache indices.
#[derive(Clone, Debug)]
pub struct ErlFun {
    pub arity: u8,
    pub uniq: [u8; 16],
    pub index: u32,
    pub module: String,
    pub old_index: i64,
    pub old_uniq: i64,
    pub pid: ErlPid,
    pub free_vars: Vec<Term>,
}

/// Erlang external term value.
#[derive(Clone, Debug)]
pub enum Term {
    /// Erlang atom (validated `<= 255` Unicode chars).
    Atom(String),
    /// Fixed-width 64-bit signed integer (`SMALL_INTEGER_EXT`, `INTEGER_EXT`, or fitting `BIG_EXT`).
    FixInt(i64),
    /// Arbitrary-precision integer outside `i64` range.
    BigInt(BigInt),
    /// IEEE-754 double (`NEW_FLOAT_EXT` 70 / `FLOAT_EXT` 99).
    Float(f64),
    /// Process identifier (`NEW_PID_EXT` 88).
    Pid(ErlPid),
    /// Port identifier (`V4_PORT_EXT` 120 / `NEW_PORT_EXT` 89).
    Port(ErlPort),
    /// Reference (`NEWER_REFERENCE_EXT` 90, up to 5 words).
    Reference(ErlRef),
    /// Tuple (`SMALL_TUPLE_EXT` 104 / `LARGE_TUPLE_EXT` 105).
    Tuple(Vec<Term>),
    /// Map (`MAP_EXT` 116) with verified unique keys under exact Erlang `=:=`.
    Map(Vec<(Term, Term)>),
    /// Empty list `[]` (`NIL_EXT` 106).
    Nil,
    /// Proper list `[a, b, ...]` (`STRING_EXT` 107 / `LIST_EXT` 108 ending in `NIL_EXT`).
    List(Vec<Term>),
    /// Improper list `[a, b | tail]` (`LIST_EXT` 108 with non-`NIL` tail, e.g. `[alias | Ref]`).
    ImproperList {
        elements: Vec<Term>,
        tail: Box<Term>,
    },
    /// Byte-aligned binary (`BINARY_EXT` 109).
    Binary(Vec<u8>),
    /// Bitstring whose final byte uses `bits` (`1..=8`) most-significant bits (`BIT_BINARY_EXT` 77).
    BitBinary { data: Vec<u8>, bits: u8 },
    /// External function reference `fun M:F/A` (`EXPORT_EXT` 113).
    Export {
        module: String,
        function: String,
        arity: u8,
    },
    /// Structured closure (`NEW_FUN_EXT` 112).
    NewFun(Box<ErlFun>),
}

impl Term {
    /// Creates an `Atom` term.
    pub fn atom(name: impl Into<String>) -> Self {
        Self::Atom(name.into())
    }

    /// Creates a `Tuple` term.
    pub fn tuple(elems: Vec<Self>) -> Self {
        Self::Tuple(elems)
    }

    /// Creates a proper list (`Nil` if empty).
    pub fn list(elems: Vec<Self>) -> Self {
        if elems.is_empty() {
            Self::Nil
        } else {
            Self::List(elems)
        }
    }

    /// Creates a `Binary` term from UTF-8 text or raw bytes.
    pub fn binary(bytes: impl Into<Vec<u8>>) -> Self {
        Self::Binary(bytes.into())
    }

    /// Creates a canonical integer (`FixInt` when fitting in `i64`, otherwise `BigInt`).
    pub fn from_bigint(bi: BigInt) -> Self {
        if let Some(i) = bi.to_i64() {
            Self::FixInt(i)
        } else {
            Self::BigInt(bi)
        }
    }

    /// Creates a canonical integer from `u64`.
    pub fn from_u64(v: u64) -> Self {
        if let Ok(i) = i64::try_from(v) {
            Self::FixInt(i)
        } else {
            Self::BigInt(BigInt::from_u128(u128::from(v)))
        }
    }

    /// Returns the atom string slice if this term is `Term::Atom`.
    #[inline]
    pub fn as_atom(&self) -> Option<&str> {
        match self {
            Self::Atom(s) => Some(s.as_str()),
            _ => None,
        }
    }

    /// Returns the tuple elements slice if this term is `Term::Tuple`.
    #[inline]
    pub fn as_tuple(&self) -> Option<&[Self]> {
        match self {
            Self::Tuple(v) => Some(v.as_slice()),
            _ => None,
        }
    }

    /// Returns the PID if this term is `Term::Pid`.
    #[inline]
    pub fn as_pid(&self) -> Option<&ErlPid> {
        match self {
            Self::Pid(p) => Some(p),
            _ => None,
        }
    }

    /// Returns the reference if this term is `Term::Reference`.
    #[inline]
    pub fn as_ref(&self) -> Option<&ErlRef> {
        match self {
            Self::Reference(r) => Some(r),
            _ => None,
        }
    }

    /// Returns the integer as `i64` if it fits.
    #[inline]
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::FixInt(i) => Some(*i),
            Self::BigInt(bi) => bi.to_i64(),
            _ => None,
        }
    }

    /// Returns the integer as `u64` if non-negative and fitting.
    #[inline]
    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Self::FixInt(i) => u64::try_from(*i).ok(),
            Self::BigInt(bi) => bi.to_u64(),
            _ => None,
        }
    }

    /// Extracts an OTP 24+ reply alias reference from a `$gen_call` tag:
    /// - `[alias | AliasRef]` (standard `gen_server:call`)
    /// - `[[alias | AliasRef] | _]` (`gen_server:send_request`)
    pub fn extract_alias_ref(&self) -> Option<&ErlRef> {
        match self {
            Self::ImproperList { elements, tail } => {
                if elements.len() == 1 && elements[0].as_atom() == Some("alias") {
                    return Term::as_ref(tail);
                }
                if let Some(first) = elements.first() {
                    return first.extract_alias_ref();
                }
                None
            }
            Self::List(elements) => elements.first().and_then(Self::extract_alias_ref),
            _ => None,
        }
    }
}

/// Wrapper implementing exact Erlang `=:=` key equality and consistent `Hash`
/// for Map key deduplication during ETF decoding.
///
/// Erlang map key semantics:
/// - Integers compare numerically regardless of wire representation (`FixInt` vs `BigInt`).
/// - Integers and floats are NEVER equal (`1 =/= 1.0`).
/// - Floats compare by exact IEEE-754 bit pattern (in OTP 27+, `0.0 =:= -0.0` is false for map keys!).
/// - Empty `List([])` equals `Nil`.
/// - Maps compare equal regardless of key ordering.
#[derive(Debug)]
pub(crate) struct ExactTermKey<'a>(pub(crate) &'a Term);

impl PartialEq for ExactTermKey<'_> {
    fn eq(&self, other: &Self) -> bool {
        term_exact_eq(self.0, other.0)
    }
}

impl Eq for ExactTermKey<'_> {}

impl Hash for ExactTermKey<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        term_exact_hash(self.0, state);
    }
}

impl PartialEq for Term {
    fn eq(&self, other: &Self) -> bool {
        term_exact_eq(self, other)
    }
}

impl Eq for Term {}

impl PartialEq for ErlFun {
    fn eq(&self, other: &Self) -> bool {
        self.arity == other.arity
            && self.uniq == other.uniq
            && self.index == other.index
            && self.module == other.module
            && self.old_index == other.old_index
            && self.old_uniq == other.old_uniq
            && self.pid == other.pid
            && self.free_vars == other.free_vars
    }
}

impl Eq for ErlFun {}

/// Canonical exact Erlang `=:=` equality between two `Term` values.
pub fn term_exact_eq(a: &Term, b: &Term) -> bool {
    match (a, b) {
        (Term::Atom(x), Term::Atom(y)) => x == y,
        (Term::FixInt(x), Term::FixInt(y)) => x == y,
        (Term::FixInt(x), Term::BigInt(y)) | (Term::BigInt(y), Term::FixInt(x)) => {
            y.to_i64() == Some(*x)
        }
        (Term::BigInt(x), Term::BigInt(y)) => x == y,
        (Term::Float(x), Term::Float(y)) => x.to_bits() == y.to_bits(),
        (Term::Pid(x), Term::Pid(y)) => x == y,
        (Term::Port(x), Term::Port(y)) => x == y,
        (Term::Reference(x), Term::Reference(y)) => x == y,
        (Term::Tuple(x), Term::Tuple(y)) => {
            x.len() == y.len() && x.iter().zip(y.iter()).all(|(l, r)| term_exact_eq(l, r))
        }
        (Term::Nil, Term::Nil) => true,
        (Term::Nil, Term::List(v)) | (Term::List(v), Term::Nil) => v.is_empty(),
        (Term::List(x), Term::List(y)) => {
            x.len() == y.len() && x.iter().zip(y.iter()).all(|(l, r)| term_exact_eq(l, r))
        }
        (
            Term::ImproperList {
                elements: ex,
                tail: tx,
            },
            Term::ImproperList {
                elements: ey,
                tail: ty,
            },
        ) => {
            ex.len() == ey.len()
                && ex.iter().zip(ey.iter()).all(|(l, r)| term_exact_eq(l, r))
                && term_exact_eq(tx, ty)
        }
        (Term::Binary(x), Term::Binary(y)) => x == y,
        (
            Term::BitBinary { data: dx, bits: bx },
            Term::BitBinary { data: dy, bits: by },
        ) => {
            if bx != by || dx.len() != dy.len() {
                return false;
            }
            if dx.is_empty() {
                return true;
            }
            let last = dx.len() - 1;
            if dx[..last] != dy[..last] {
                return false;
            }
            let mask = if *bx >= 8 { 0xFF } else { 0xFFu8 << (8 - *bx) };
            (dx[last] & mask) == (dy[last] & mask)
        }
        (Term::Binary(b_bytes), Term::BitBinary { data, bits })
        | (Term::BitBinary { data, bits }, Term::Binary(b_bytes)) => {
            (*bits == 8 || (data.is_empty() && *bits == 0)) && b_bytes == data
        }
        (
            Term::Export {
                module: mx,
                function: fx,
                arity: ax,
            },
            Term::Export {
                module: my,
                function: fy,
                arity: ay,
            },
        ) => mx == my && fx == fy && ax == ay,
        (Term::NewFun(x), Term::NewFun(y)) => x == y,
        (Term::Map(x), Term::Map(y)) => maps_exact_eq(x, y),
        _ => false,
    }
}

fn maps_exact_eq(x: &[(Term, Term)], y: &[(Term, Term)]) -> bool {
    if x.len() != y.len() {
        return false;
    }
    if x.is_empty() {
        return true;
    }
    // O(N) symmetric exact comparison even under duplicate keys in manually constructed maps!
    if x.len() <= 8 {
        let mut used = [false; 8];
        for (kx, vx) in x {
            let mut matched = false;
            for (idx, (ky, vy)) in y.iter().enumerate() {
                if !used[idx] && term_exact_eq(kx, ky) && term_exact_eq(vx, vy) {
                    used[idx] = true;
                    matched = true;
                    break;
                }
            }
            if !matched {
                return false;
            }
        }
        return true;
    }
    let mut buckets: std::collections::HashMap<ExactTermKey<'_>, Vec<&Term>> =
        std::collections::HashMap::with_capacity(y.len());
    for (ky, vy) in y {
        buckets.entry(ExactTermKey(ky)).or_default().push(vy);
    }
    for (kx, vx) in x {
        let Some(vals) = buckets.get_mut(&ExactTermKey(kx)) else {
            return false;
        };
        let Some(pos) = vals.iter().position(|vy| term_exact_eq(vx, vy)) else {
            return false;
        };
        vals.swap_remove(pos);
    }
    true
}

fn hash_canonical_int<H: Hasher>(v: i64, state: &mut H) {
    1u8.hash(state);
    v.hash(state);
}

#[allow(clippy::too_many_lines)]
fn term_exact_hash<H: Hasher>(term: &Term, state: &mut H) {
    match term {
        Term::Atom(s) => {
            0u8.hash(state);
            s.hash(state);
        }
        Term::FixInt(v) => hash_canonical_int(*v, state),
        Term::BigInt(bi) => {
            if let Some(i) = bi.to_i64() {
                hash_canonical_int(i, state);
            } else {
                2u8.hash(state);
                bi.hash(state);
            }
        }
        Term::Float(f) => {
            3u8.hash(state);
            f.to_bits().hash(state);
        }
        Term::Pid(p) => {
            4u8.hash(state);
            p.hash(state);
        }
        Term::Port(p) => {
            5u8.hash(state);
            p.hash(state);
        }
        Term::Reference(r) => {
            6u8.hash(state);
            r.hash(state);
        }
        Term::Tuple(elems) => {
            7u8.hash(state);
            elems.len().hash(state);
            for e in elems {
                term_exact_hash(e, state);
            }
        }
        Term::Nil => {
            8u8.hash(state);
            0usize.hash(state);
        }
        Term::List(elems) => {
            8u8.hash(state);
            elems.len().hash(state);
            for e in elems {
                term_exact_hash(e, state);
            }
        }
        Term::ImproperList { elements, tail } => {
            9u8.hash(state);
            elements.len().hash(state);
            for e in elements {
                term_exact_hash(e, state);
            }
            term_exact_hash(tail, state);
        }
        Term::Binary(bytes) => {
            10u8.hash(state);
            bytes.hash(state);
            8u8.hash(state);
        }
        Term::BitBinary { data, bits } => {
            10u8.hash(state);
            if *bits == 8 || (data.is_empty() && *bits == 0) {
                data.hash(state);
                8u8.hash(state);
            } else if data.is_empty() || *bits == 0 || *bits > 8 {
                // Defensive guard against manually constructed malformed BitBinary values.
                data.hash(state);
                bits.hash(state);
            } else {
                let last = data.len() - 1;
                data[..last].hash(state);
                let mask = 0xFFu8 << (8 - *bits);
                (data[last] & mask).hash(state);
                bits.hash(state);
            }
        }
        Term::Export {
            module,
            function,
            arity,
        } => {
            11u8.hash(state);
            module.hash(state);
            function.hash(state);
            arity.hash(state);
        }
        Term::NewFun(f) => {
            12u8.hash(state);
            f.arity.hash(state);
            f.uniq.hash(state);
            f.index.hash(state);
            f.module.hash(state);
            f.old_index.hash(state);
            f.old_uniq.hash(state);
            f.pid.hash(state);
            f.free_vars.len().hash(state);
            for v in &f.free_vars {
                term_exact_hash(v, state);
            }
        }
        Term::Map(entries) => {
            // Order-independent commutative hash combining per-entry hashes.
            13u8.hash(state);
            entries.len().hash(state);
            let mut acc = 0u64;
            for (k, v) in entries {
                let mut h = std::collections::hash_map::DefaultHasher::new();
                term_exact_hash(k, &mut h);
                term_exact_hash(v, &mut h);
                acc = acc.wrapping_add(h.finish());
            }
            acc.hash(state);
        }
    }
}

impl fmt::Display for ErlPid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<{}.{}.{}>", self.node, self.id, self.serial)
    }
}
