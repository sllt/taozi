#![forbid(unsafe_code)]

//! Bounded safe Erlang External Term Format (ETF `131`) encoder/decoder,
//! zlib (`80`) decompression-bomb guard, 2048-slot bidirectional Atom Cache (`131, 68`),
//! and distribution fragment header/continuation codec (`131, 69/70`).

use std::collections::{HashMap, HashSet};
use std::io::{Read, Write};

use flate2::Compression;
use flate2::read::ZlibDecoder;
use flate2::write::ZlibEncoder;

use crate::error::EtfError;
use crate::term::{
    BigInt, ErlFun, ErlPid, ErlPort, ErlRef, ExactTermKey, MAX_ATOM_CHARS, Term, validate_atom,
};

/// ETF version magic byte (`131`).
pub const ETF_VERSION: u8 = 131;

/// Distribution header tags following `ETF_VERSION` (`131`).
pub const TAG_DIST_HEADER: u8 = 68;
pub const TAG_DIST_FRAG_HEADER: u8 = 69;
pub const TAG_DIST_FRAG_CONT: u8 = 70;

/// Pass-through distribution prefix (`'p'`) when Atom Cache header is not used.
pub const DIST_PASS_THROUGH: u8 = b'p';

/// ETF term tags.
pub const TAG_NEW_FLOAT_EXT: u8 = 70;
pub const TAG_BIT_BINARY_EXT: u8 = 77;
pub const TAG_COMPRESSED: u8 = 80;
pub const TAG_ATOM_CACHE_REF: u8 = 82;
pub const TAG_NEW_PID_EXT: u8 = 88;
pub const TAG_NEW_PORT_EXT: u8 = 89;
pub const TAG_NEWER_REFERENCE_EXT: u8 = 90;
pub const TAG_SMALL_INTEGER_EXT: u8 = 97;
pub const TAG_INTEGER_EXT: u8 = 98;
pub const TAG_FLOAT_EXT: u8 = 99;
pub const TAG_ATOM_EXT: u8 = 100;
pub const TAG_REFERENCE_EXT: u8 = 101;
pub const TAG_PORT_EXT: u8 = 102;
pub const TAG_PID_EXT: u8 = 103;
pub const TAG_SMALL_TUPLE_EXT: u8 = 104;
pub const TAG_LARGE_TUPLE_EXT: u8 = 105;
pub const TAG_NIL_EXT: u8 = 106;
pub const TAG_STRING_EXT: u8 = 107;
pub const TAG_LIST_EXT: u8 = 108;
pub const TAG_BINARY_EXT: u8 = 109;
pub const TAG_SMALL_BIG_EXT: u8 = 110;
pub const TAG_LARGE_BIG_EXT: u8 = 111;
pub const TAG_NEW_FUN_EXT: u8 = 112;
pub const TAG_EXPORT_EXT: u8 = 113;
pub const TAG_NEW_REFERENCE_EXT: u8 = 114;
pub const TAG_SMALL_ATOM_EXT: u8 = 115;
pub const TAG_MAP_EXT: u8 = 116;
pub const TAG_ATOM_UTF8_EXT: u8 = 118;
pub const TAG_SMALL_ATOM_UTF8_EXT: u8 = 119;
pub const TAG_V4_PORT_EXT: u8 = 120;

/// OTP standard distribution atom cache capacity (8 segments x 256 slots = 2048).
pub const ATOM_CACHE_SIZE: usize = 2048;

/// Maximum reference words permitted by OTP (`NEWER_REFERENCE_EXT` V4 supports up to 5 words).
pub const MAX_REF_WORDS: usize = 5;

/// Safety limits enforced during ETF decoding to prevent OOM, decompression bombs,
/// and stack overflow on adversarial input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EtfLimits {
    /// Maximum compressed or raw ETF input byte length.
    pub max_bytes: usize,
    /// Maximum decompressed byte length for tag `80` (`COMPRESSED`).
    pub max_decompressed_bytes: usize,
    /// Maximum term nesting depth.
    pub max_depth: usize,
    /// Maximum total estimated heap memory budget allocated during decode.
    pub max_memory_budget: usize,
    /// Maximum element count in a single Tuple, List, or Map.
    pub max_collection_len: usize,
}

impl Default for EtfLimits {
    fn default() -> Self {
        Self {
            max_bytes: 16 * 1024 * 1024,
            max_decompressed_bytes: 16 * 1024 * 1024,
            max_depth: 128,
            max_memory_budget: 32 * 1024 * 1024,
            max_collection_len: 1_000_000,
        }
    }
}

/// 2048-slot OTP Distribution Atom Cache (one inbound and one outbound per peer connection).
#[derive(Clone, Debug)]
pub struct AtomCache {
    slots: Vec<Option<String>>,
    reverse: HashMap<String, u16>,
}

impl Default for AtomCache {
    fn default() -> Self {
        Self::new()
    }
}

impl AtomCache {
    /// Creates an empty 2048-slot atom cache.
    pub fn new() -> Self {
        Self {
            slots: vec![None; ATOM_CACHE_SIZE],
            reverse: HashMap::new(),
        }
    }

    /// Reads an atom from slot `idx` (`0..2048`).
    pub fn get(&self, idx: u16) -> Option<&str> {
        self.slots
            .get(usize::from(idx))
            .and_then(Option::as_deref)
    }

    /// Inserts or replaces an atom at slot `idx` (`0..2048`) for an **outbound** cache
    /// (maintains 1:1 reverse lookup).
    ///
    /// # Errors
    ///
    /// Returns [`EtfError`] if `idx >= 2048` or `atom` exceeds 255 characters.
    pub fn insert(&mut self, idx: u16, atom: String) -> Result<(), EtfError> {
        let slot_idx = usize::from(idx);
        if slot_idx >= ATOM_CACHE_SIZE {
            return Err(EtfError::AtomCache(format!("slot {idx} >= {ATOM_CACHE_SIZE}")));
        }
        validate_atom(&atom)?;
        if let Some(old) = self.slots[slot_idx].take() {
            self.reverse.remove(&old);
        }
        if let Some(prev_idx) = self.reverse.insert(atom.clone(), idx)
            && prev_idx != idx
        {
            self.slots[usize::from(prev_idx)] = None;
        }
        self.slots[slot_idx] = Some(atom);
        Ok(())
    }

    /// Inserts or overwrites an **inbound** peer atom cache slot `idx` (`0..2048`).
    ///
    /// Per OTP Distribution specification, an inbound peer may lawfully store the
    /// same atom in multiple distinct slots; this MUST NOT wipe any other slot!
    ///
    /// # Errors
    ///
    /// Returns [`EtfError`] if `idx >= 2048` or `atom` exceeds 255 characters.
    pub fn insert_inbound(&mut self, idx: u16, atom: String) -> Result<(), EtfError> {
        let slot_idx = usize::from(idx);
        if slot_idx >= ATOM_CACHE_SIZE {
            return Err(EtfError::AtomCache(format!("slot {idx} >= {ATOM_CACHE_SIZE}")));
        }
        validate_atom(&atom)?;
        self.slots[slot_idx] = Some(atom);
        Ok(())
    }

    /// Looks up the slot for `atom` in the outbound cache, or assigns a deterministic
    /// slot `(hash % 2048)` and returns `(slot, is_new)`.
    #[allow(clippy::cast_possible_truncation)]
    fn lookup_or_assign_slot(atom: &str, existing: &HashMap<String, u16>, used_in_msg: &HashSet<u16>) -> (u16, bool) {
        if let Some(&slot) = existing.get(atom)
            && !used_in_msg.contains(&slot)
        {
            return (slot, false);
        }
        // FNV-1a 32-bit hash into 0..2048 with linear probing to avoid intra-message slot collisions.
        let mut h: u32 = 0x811c_9dc5;
        for b in atom.as_bytes() {
            h ^= u32::from(*b);
            h = h.wrapping_mul(0x0100_0193);
        }
        let base = (h as usize) % ATOM_CACHE_SIZE;
        for step in 0..ATOM_CACHE_SIZE {
            let cand = ((base + step) % ATOM_CACHE_SIZE) as u16;
            if !used_in_msg.contains(&cand) {
                return (cand, true);
            }
        }
        (base as u16, true)
    }

    /// Clears all cached atoms (used when resetting a session).
    pub fn clear(&mut self) {
        self.slots.fill(None);
        self.reverse.clear();
    }
}

/// Decoded distribution header metadata (preceding Control + optional Payload terms).
#[derive(Clone, Debug)]
pub struct DistAtomTable {
    atoms: Vec<String>,
}

impl DistAtomTable {
    /// Creates an empty local atom table.
    pub const fn empty() -> Self {
        Self { atoms: Vec::new() }
    }

    /// Resolves a local `ATOM_CACHE_REF` index (`0..atoms.len()`).
    pub fn get(&self, local_idx: u8) -> Option<&str> {
        self.atoms.get(usize::from(local_idx)).map(String::as_str)
    }
}

/// Decodes a complete ETF binary starting with magic byte `131` (including zlib `80`).
///
/// # Errors
///
/// Returns [`EtfError`] on invalid magic, unknown tag, budget/depth violation, duplicate map key, or decompression failure.
pub fn decode_etf(input: &[u8], limits: &EtfLimits) -> Result<Term, EtfError> {
    if input.len() > limits.max_bytes {
        return Err(EtfError::BudgetExceeded {
            used: input.len(),
            max: limits.max_bytes,
        });
    }
    let (&ver, rest) = input.split_first().ok_or(EtfError::UnexpectedEof)?;
    if ver != ETF_VERSION {
        return Err(EtfError::InvalidVersion(ver));
    }
    if let Some(&TAG_COMPRESSED) = rest.first() {
        let decompressed = decompress_zlib_term(&rest[1..], limits)?;
        let mut dec = Decoder::new(&decompressed, limits, None);
        let term = dec.decode_term(0)?;
        if !dec.is_empty() {
            return Err(EtfError::TrailingBytes(dec.remaining()));
        }
        return Ok(term);
    }
    let mut dec = Decoder::new(rest, limits, None);
    let term = dec.decode_term(0)?;
    if !dec.is_empty() {
        return Err(EtfError::TrailingBytes(dec.remaining()));
    }
    Ok(term)
}

/// Decodes a single raw ETF term WITHOUT leading `131` version byte, resolving
/// any `ATOM_CACHE_REF (82)` against `atom_table`. Returns `(term, bytes_consumed)`.
///
/// # Errors
///
/// Returns [`EtfError`] on malformed ETF, unresolved atom cache ref, or limit violation.
pub fn decode_term_body(
    input: &[u8],
    limits: &EtfLimits,
    atom_table: Option<&DistAtomTable>,
) -> Result<(Term, usize), EtfError> {
    let mut dec = Decoder::new(input, limits, atom_table);
    let term = dec.decode_term(0)?;
    let consumed = input.len() - dec.remaining();
    Ok((term, consumed))
}

/// Decodes the Atom Cache Reference section following `131, 68` (`DIST_HEADER`)
/// or `131, 69, seq_id, frag_id` (`DIST_FRAG_HEADER`), mutating `inbound_cache`
/// and returning `(local_table, bytes_consumed)`.
///
/// # Errors
///
/// Returns [`EtfError`] on truncated input, invalid UTF-8/atom length, unpopulated cache slot, or budget exhaustion.
pub fn decode_dist_atom_table(
    input: &[u8],
    inbound_cache: &mut AtomCache,
    limits: &EtfLimits,
) -> Result<(DistAtomTable, usize), EtfError> {
    let mut pos = 0usize;
    let num_refs = usize::from(*input.get(pos).ok_or(EtfError::UnexpectedEof)?);
    pos += 1;
    if num_refs == 0 {
        return Ok((DistAtomTable::empty(), pos));
    }
    // OTP spec: `(num_refs / 2) + 1` flag bytes contain `num_refs` 4-bit entry nibbles
    // followed by 1 nibble holding `long_atoms` in bit 0.
    let flags_len = (num_refs / 2) + 1;
    let flags = input
        .get(pos..pos + flags_len)
        .ok_or(EtfError::UnexpectedEof)?;
    pos += flags_len;

    let long_nibble = get_nibble(flags, num_refs);
    let long_atoms = (long_nibble & 0x01) != 0;

    let mut atoms = Vec::with_capacity(num_refs);
    let mut used_mem = num_refs.saturating_mul(std::mem::size_of::<String>());
    if used_mem > limits.max_memory_budget {
        return Err(EtfError::BudgetExceeded {
            used: used_mem,
            max: limits.max_memory_budget,
        });
    }

    for i in 0..num_refs {
        let nibble = get_nibble(flags, i);
        let segment = u16::from(nibble & 0x07);
        let is_new = (nibble & 0x08) != 0;
        let internal = *input.get(pos).ok_or(EtfError::UnexpectedEof)?;
        pos += 1;
        let cache_idx = (segment << 8) | u16::from(internal);

        if is_new {
            let atom_len = if long_atoms {
                let hi = *input.get(pos).ok_or(EtfError::UnexpectedEof)?;
                let lo = *input.get(pos + 1).ok_or(EtfError::UnexpectedEof)?;
                pos += 2;
                usize::from(u16::from_be_bytes([hi, lo]))
            } else {
                let len = *input.get(pos).ok_or(EtfError::UnexpectedEof)?;
                pos += 1;
                usize::from(len)
            };
            if atom_len > MAX_ATOM_CHARS * 4 {
                return Err(EtfError::AtomTooLong {
                    len: atom_len,
                    max: MAX_ATOM_CHARS * 4,
                });
            }
            let raw = input
                .get(pos..pos + atom_len)
                .ok_or(EtfError::UnexpectedEof)?;
            pos += atom_len;
            let text = std::str::from_utf8(raw).map_err(|_| EtfError::InvalidUtf8)?;
            validate_atom(text)?;
            used_mem = used_mem.saturating_add(atom_len);
            if used_mem > limits.max_memory_budget {
                return Err(EtfError::BudgetExceeded {
                    used: used_mem,
                    max: limits.max_memory_budget,
                });
            }
            let owned = text.to_owned();
            inbound_cache.insert_inbound(cache_idx, owned.clone())?;
            atoms.push(owned);
        } else {
            let cached = inbound_cache
                .get(cache_idx)
                .ok_or_else(|| {
                    EtfError::AtomCache(format!("unpopulated inbound cache slot {cache_idx}"))
                })?
                .to_owned();
            used_mem = used_mem.saturating_add(cached.len());
            if used_mem > limits.max_memory_budget {
                return Err(EtfError::BudgetExceeded {
                    used: used_mem,
                    max: limits.max_memory_budget,
                });
            }
            atoms.push(cached);
        }
    }

    Ok((DistAtomTable { atoms }, pos))
}

#[inline]
fn get_nibble(flags: &[u8], idx: usize) -> u8 {
    let b = flags[idx / 2];
    if idx.is_multiple_of(2) {
        b & 0x0F
    } else {
        (b >> 4) & 0x0F
    }
}

#[inline]
fn set_nibble(flags: &mut [u8], idx: usize, val: u8) {
    let v = val & 0x0F;
    if idx.is_multiple_of(2) {
        flags[idx / 2] = (flags[idx / 2] & 0xF0) | v;
    } else {
        flags[idx / 2] = (flags[idx / 2] & 0x0F) | (v << 4);
    }
}

/// Encodes a term into standard ETF (`131` + body).
///
/// # Errors
///
/// Returns [`EtfError`] if any atom, float, reference, or container violates ETF bounds.
pub fn encode_etf(term: &Term) -> Result<Vec<u8>, EtfError> {
    let mut out = Vec::with_capacity(64);
    out.push(ETF_VERSION);
    encode_term_body(term, &mut out, None)?;
    Ok(out)
}

/// Encodes a term into zlib-compressed ETF (`131, 80, u32_uncompressed_len, zlib_bytes`).
///
/// # Errors
///
/// Returns [`EtfError`] if term encoding or zlib compression fails.
pub fn encode_etf_compressed(term: &Term, level: u32) -> Result<Vec<u8>, EtfError> {
    let mut raw = Vec::with_capacity(128);
    encode_term_body(term, &mut raw, None)?;
    let raw_len = u32::try_from(raw.len())
        .map_err(|_| EtfError::Encode(String::from("term exceeds u32 length for zlib header")))?;
    let mut enc = ZlibEncoder::new(Vec::new(), Compression::new(level.min(9)));
    enc.write_all(&raw)
        .map_err(|e| EtfError::Encode(format!("zlib encode failed: {e}")))?;
    let compressed = enc
        .finish()
        .map_err(|e| EtfError::Encode(format!("zlib finish failed: {e}")))?;

    let mut out = Vec::with_capacity(6 + compressed.len());
    out.push(ETF_VERSION);
    out.push(TAG_COMPRESSED);
    out.extend_from_slice(&raw_len.to_be_bytes());
    out.extend_from_slice(&compressed);
    Ok(out)
}

/// Encodes a raw term body WITHOUT leading `131` version byte.
/// If `outbound_refs` is `Some`, atoms present in the map encode as compact 2-byte
/// `ATOM_CACHE_REF (82, local_idx)` references.
///
/// # Errors
///
/// Returns [`EtfError`] if any nested term violates ETF bounds.
#[allow(clippy::implicit_hasher)]
pub fn encode_term_body(
    term: &Term,
    out: &mut Vec<u8>,
    outbound_refs: Option<&HashMap<String, u8>>,
) -> Result<(), EtfError> {
    encode_term_inner(term, out, outbound_refs, 0)
}

/// Encodes a distribution frame body (`(control, optional payload)`) with the
/// 2048-slot outbound [`AtomCache`].
///
/// Returns `(atom_table_bytes, body_bytes)` so the caller can wrap them either
/// in a single `DIST_HEADER (131, 68)` frame OR split `body_bytes` across
/// `DIST_FRAG_HEADER (131, 69)` + `DIST_FRAG_CONT (131, 70)` fragments when
/// larger than the configured fragment threshold!
///
/// # Errors
///
/// Returns [`EtfError`] if term encoding or atom validation fails.
pub fn encode_dist_parts(
    control: &Term,
    payload: Option<&Term>,
    outbound_cache: &mut AtomCache,
) -> Result<(Vec<u8>, Vec<u8>), EtfError> {
    // 1. Collect up to 255 distinct atoms from control + payload (depth-bounded).
    let mut ordered_atoms: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    collect_atoms(control, &mut ordered_atoms, &mut seen, 0)?;
    if let Some(p) = payload {
        collect_atoms(p, &mut ordered_atoms, &mut seen, 0)?;
    }

    // 2. Plan cache entries (at most 255 entries because `num_atom_cache_refs` is `u8`).
    let mut local_refs: HashMap<String, u8> = HashMap::with_capacity(ordered_atoms.len());
    let mut used_slots: HashSet<u16> = HashSet::with_capacity(ordered_atoms.len());
    let mut entries: Vec<(u16, bool, String)> = Vec::with_capacity(ordered_atoms.len());
    let mut long_atoms = false;

    for atom in ordered_atoms {
        if entries.len() >= 255 {
            break;
        }
        validate_atom(&atom)?;
        let (slot, is_new) =
            AtomCache::lookup_or_assign_slot(&atom, &outbound_cache.reverse, &used_slots);
        used_slots.insert(slot);
        if is_new && atom.len() > 255 {
            long_atoms = true;
        }
        #[allow(clippy::cast_possible_truncation)]
        let local_idx = entries.len() as u8;
        local_refs.insert(atom.clone(), local_idx);
        entries.push((slot, is_new, atom));
    }

    // 3. Encode ControlTerm + optional PayloadTerm FIRST so a validation/encode error
    //    NEVER mutates `outbound_cache` and desynchronizes the peer!
    let mut body = Vec::with_capacity(64);
    let refs_opt = (!local_refs.is_empty()).then_some(&local_refs);
    encode_term_body(control, &mut body, refs_opt)?;
    if let Some(p) = payload {
        encode_term_body(p, &mut body, refs_opt)?;
    }

    // 4. Serialize the Atom Cache Reference section AND commit updates to `outbound_cache`
    //    only after body encoding succeeded cleanly.
    let mut atom_table = Vec::new();
    #[allow(clippy::cast_possible_truncation)]
    let num_refs = entries.len() as u8;
    atom_table.push(num_refs);

    if !entries.is_empty() {
        let flags_len = (entries.len() / 2) + 1;
        let mut flags = vec![0u8; flags_len];
        for (i, (slot, is_new, _)) in entries.iter().enumerate() {
            #[allow(clippy::cast_possible_truncation)]
            let seg = ((*slot >> 8) & 0x07) as u8;
            let nibble = seg | if *is_new { 0x08 } else { 0x00 };
            set_nibble(&mut flags, i, nibble);
        }
        set_nibble(&mut flags, entries.len(), u8::from(long_atoms));
        atom_table.extend_from_slice(&flags);

        for (slot, is_new, atom) in entries {
            #[allow(clippy::cast_possible_truncation)]
            let internal = (slot & 0xFF) as u8;
            atom_table.push(internal);
            if is_new {
                if long_atoms {
                    let len = u16::try_from(atom.len())
                        .map_err(|_| EtfError::AtomTooLong { len: atom.len(), max: 1020 })?;
                    atom_table.extend_from_slice(&len.to_be_bytes());
                } else {
                    #[allow(clippy::cast_possible_truncation)]
                    let len = atom.len() as u8;
                    atom_table.push(len);
                }
                atom_table.extend_from_slice(atom.as_bytes());
                outbound_cache.insert(slot, atom)?;
            }
        }
    }

    Ok((atom_table, body))
}

/// Encodes a single unfragmented `DIST_HEADER` (`131, 68`) distribution frame payload
/// (everything INSIDE the 4-byte length prefix).
///
/// # Errors
///
/// Returns [`EtfError`] if term encoding or atom validation fails.
pub fn encode_dist_frame(
    control: &Term,
    payload: Option<&Term>,
    outbound_cache: &mut AtomCache,
) -> Result<Vec<u8>, EtfError> {
    let (atom_table, body) = encode_dist_parts(control, payload, outbound_cache)?;
    let mut frame = Vec::with_capacity(2 + atom_table.len() + body.len());
    frame.push(ETF_VERSION);
    frame.push(TAG_DIST_HEADER);
    frame.extend_from_slice(&atom_table);
    frame.extend_from_slice(&body);
    Ok(frame)
}

/// Encodes a pass-through `'p'` (`112`) distribution frame (fallback when peer
/// does not advertise `DFLAG_DIST_HDR_ATOM_CACHE`).
///
/// # Errors
///
/// Returns [`EtfError`] if term encoding fails.
pub fn encode_pass_through_frame(
    control: &Term,
    payload: Option<&Term>,
) -> Result<Vec<u8>, EtfError> {
    let mut frame = Vec::with_capacity(64);
    frame.push(DIST_PASS_THROUGH);
    frame.push(ETF_VERSION);
    encode_term_body(control, &mut frame, None)?;
    if let Some(p) = payload {
        frame.push(ETF_VERSION);
        encode_term_body(p, &mut frame, None)?;
    }
    Ok(frame)
}

/// Encodes `(control, payload)` into one or more wire frames (splitting into
/// `DIST_FRAG_HEADER (131, 69)` + `DIST_FRAG_CONT (131, 70)` whenever `body`
/// exceeds `fragment_size` and fragmentation is enabled).
///
/// # Errors
///
/// Returns [`EtfError`] if term encoding fails.
pub fn encode_dist_frames_fragmented(
    control: &Term,
    payload: Option<&Term>,
    outbound_cache: &mut AtomCache,
    sequence_id: u64,
    fragment_size: usize,
) -> Result<Vec<Vec<u8>>, EtfError> {
    let (atom_table, body) = encode_dist_parts(control, payload, outbound_cache)?;
    let chunk_size = fragment_size.max(64);

    if body.len() <= chunk_size {
        let mut frame = Vec::with_capacity(2 + atom_table.len() + body.len());
        frame.push(ETF_VERSION);
        frame.push(TAG_DIST_HEADER);
        frame.extend_from_slice(&atom_table);
        frame.extend_from_slice(&body);
        return Ok(vec![frame]);
    }

    let chunks: Vec<&[u8]> = body.chunks(chunk_size).collect();
    let total = chunks.len() as u64;
    let mut frames = Vec::with_capacity(chunks.len());

    for (idx, chunk) in chunks.into_iter().enumerate() {
        // OTP ERTS spec: fragment_id counts DOWN from N to 1 (last fragment is ALWAYS 1).
        let frag_id = total - (idx as u64);
        if idx == 0 {
            let mut f = Vec::with_capacity(2 + 16 + atom_table.len() + chunk.len());
            f.push(ETF_VERSION);
            f.push(TAG_DIST_FRAG_HEADER);
            f.extend_from_slice(&sequence_id.to_be_bytes());
            f.extend_from_slice(&frag_id.to_be_bytes());
            f.extend_from_slice(&atom_table);
            f.extend_from_slice(chunk);
            frames.push(f);
        } else {
            let mut f = Vec::with_capacity(2 + 16 + chunk.len());
            f.push(ETF_VERSION);
            f.push(TAG_DIST_FRAG_CONT);
            f.extend_from_slice(&sequence_id.to_be_bytes());
            f.extend_from_slice(&frag_id.to_be_bytes());
            f.extend_from_slice(chunk);
            frames.push(f);
        }
    }

    Ok(frames)
}

fn collect_atoms(
    term: &Term,
    out: &mut Vec<String>,
    seen: &mut HashSet<String>,
    depth: usize,
) -> Result<(), EtfError> {
    if depth > 1024 {
        return Err(EtfError::DepthExceeded { max: 1024 });
    }
    if out.len() >= 255 {
        return Ok(());
    }
    let mut push = |s: &str| {
        if out.len() < 255 && seen.insert(s.to_owned()) {
            out.push(s.to_owned());
        }
    };
    match term {
        Term::Atom(s) => push(s),
        Term::Pid(p) => push(&p.node),
        Term::Port(p) => push(&p.node),
        Term::Reference(r) => push(&r.node),
        Term::Export {
            module, function, ..
        } => {
            push(module);
            push(function);
        }
        Term::NewFun(f) => {
            push(&f.module);
            push(&f.pid.node);
            for v in &f.free_vars {
                collect_atoms(v, out, seen, depth + 1)?;
            }
        }
        Term::Tuple(elems) | Term::List(elems) => {
            for e in elems {
                collect_atoms(e, out, seen, depth + 1)?;
            }
        }
        Term::ImproperList { elements, tail } => {
            for e in elements {
                collect_atoms(e, out, seen, depth + 1)?;
            }
            collect_atoms(tail, out, seen, depth + 1)?;
        }
        Term::Map(entries) => {
            for (k, v) in entries {
                collect_atoms(k, out, seen, depth + 1)?;
                collect_atoms(v, out, seen, depth + 1)?;
            }
        }
        Term::FixInt(_)
        | Term::BigInt(_)
        | Term::Float(_)
        | Term::Nil
        | Term::Binary(_)
        | Term::BitBinary { .. } => {}
    }
    Ok(())
}

fn decompress_zlib_term(input: &[u8], limits: &EtfLimits) -> Result<Vec<u8>, EtfError> {
    if input.len() < 4 {
        return Err(EtfError::UnexpectedEof);
    }
    let declared = u32::from_be_bytes([input[0], input[1], input[2], input[3]]) as usize;
    if declared > limits.max_decompressed_bytes {
        return Err(EtfError::DecompressionFailed(format!(
            "declared uncompressed size {declared} exceeds limit {}",
            limits.max_decompressed_bytes
        )));
    }
    // Strictly cap streaming decompression at `declared + 1` bytes so a lying
    // header or zip bomb stops immediately without allocating excess memory!
    let cap = (declared as u64).min(limits.max_decompressed_bytes as u64);
    let mut reader = ZlibDecoder::new(&input[4..]).take(cap.saturating_add(1));
    let mut out = Vec::with_capacity(declared.min(64 * 1024));
    reader
        .read_to_end(&mut out)
        .map_err(|e| EtfError::DecompressionFailed(e.to_string()))?;
    if out.len() != declared {
        return Err(EtfError::DecompressedSizeMismatch {
            expected: declared,
            actual: out.len(),
        });
    }
    Ok(out)
}

// ============================================================================
// Bounded Safe Decoder
// ============================================================================

struct Decoder<'a> {
    buf: &'a [u8],
    pos: usize,
    limits: &'a EtfLimits,
    atom_table: Option<&'a DistAtomTable>,
    used_memory: usize,
}

impl<'a> Decoder<'a> {
    fn new(buf: &'a [u8], limits: &'a EtfLimits, atom_table: Option<&'a DistAtomTable>) -> Self {
        Self {
            buf,
            pos: 0,
            limits,
            atom_table,
            used_memory: 0,
        }
    }

    #[inline]
    fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.pos >= self.buf.len()
    }

    #[inline]
    fn charge_mem(&mut self, bytes: usize) -> Result<(), EtfError> {
        self.used_memory = self.used_memory.saturating_add(bytes);
        if self.used_memory > self.limits.max_memory_budget {
            return Err(EtfError::BudgetExceeded {
                used: self.used_memory,
                max: self.limits.max_memory_budget,
            });
        }
        Ok(())
    }

    #[inline]
    fn read_u8(&mut self) -> Result<u8, EtfError> {
        let b = *self.buf.get(self.pos).ok_or(EtfError::UnexpectedEof)?;
        self.pos += 1;
        Ok(b)
    }

    #[inline]
    fn read_u16(&mut self) -> Result<u16, EtfError> {
        let s = self.read_bytes(2)?;
        Ok(u16::from_be_bytes([s[0], s[1]]))
    }

    #[inline]
    fn read_u32(&mut self) -> Result<u32, EtfError> {
        let s = self.read_bytes(4)?;
        Ok(u32::from_be_bytes([s[0], s[1], s[2], s[3]]))
    }

    #[inline]
    fn read_i32(&mut self) -> Result<i32, EtfError> {
        let s = self.read_bytes(4)?;
        Ok(i32::from_be_bytes([s[0], s[1], s[2], s[3]]))
    }

    #[inline]
    fn read_u64(&mut self) -> Result<u64, EtfError> {
        let s = self.read_bytes(8)?;
        Ok(u64::from_be_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }

    #[inline]
    fn read_bytes(&mut self, len: usize) -> Result<&'a [u8], EtfError> {
        let end = self.pos.checked_add(len).ok_or(EtfError::UnexpectedEof)?;
        let slice = self.buf.get(self.pos..end).ok_or(EtfError::UnexpectedEof)?;
        self.pos = end;
        Ok(slice)
    }

    fn decode_atom_value(&mut self, depth: usize) -> Result<String, EtfError> {
        match self.decode_term(depth)? {
            Term::Atom(s) => Ok(s),
            _ => Err(EtfError::AtomCache(String::from("expected atom term"))),
        }
    }

    fn decode_utf8_atom(&mut self, byte_len: usize) -> Result<String, EtfError> {
        if byte_len > MAX_ATOM_CHARS * 4 {
            return Err(EtfError::AtomTooLong {
                len: byte_len,
                max: MAX_ATOM_CHARS * 4,
            });
        }
        let raw = self.read_bytes(byte_len)?;
        let text = std::str::from_utf8(raw).map_err(|_| EtfError::InvalidUtf8)?;
        validate_atom(text)?;
        self.charge_mem(byte_len)?;
        Ok(text.to_owned())
    }

    fn decode_latin1_atom(&mut self, byte_len: usize) -> Result<String, EtfError> {
        if byte_len > MAX_ATOM_CHARS {
            return Err(EtfError::AtomTooLong {
                len: byte_len,
                max: MAX_ATOM_CHARS,
            });
        }
        let raw = self.read_bytes(byte_len)?;
        let owned: String = raw.iter().map(|&b| char::from(b)).collect();
        self.charge_mem(owned.len())?;
        Ok(owned)
    }

    #[allow(clippy::too_many_lines)]
    fn decode_term(&mut self, depth: usize) -> Result<Term, EtfError> {
        if depth > self.limits.max_depth {
            return Err(EtfError::DepthExceeded {
                max: self.limits.max_depth,
            });
        }
        if depth == 0 {
            self.charge_mem(std::mem::size_of::<Term>())?;
        }
        let tag = self.read_u8()?;

        match tag {
            TAG_SMALL_INTEGER_EXT => Ok(Term::FixInt(i64::from(self.read_u8()?))),
            TAG_INTEGER_EXT => Ok(Term::FixInt(i64::from(self.read_i32()?))),
            TAG_NEW_FLOAT_EXT => {
                let bits = self.read_u64()?;
                let f = f64::from_bits(bits);
                if !f.is_finite() {
                    return Err(EtfError::InvalidFloat(String::from(
                        "non-finite IEEE-754 float",
                    )));
                }
                Ok(Term::Float(f))
            }
            TAG_FLOAT_EXT => {
                let raw = self.read_bytes(31)?;
                let nul_end = raw.iter().position(|&b| b == 0).unwrap_or(raw.len());
                let s = std::str::from_utf8(&raw[..nul_end])
                    .map_err(|_| EtfError::InvalidFloat(String::from("non-UTF8 FLOAT_EXT")))?
                    .trim();
                let f: f64 = s
                    .parse()
                    .map_err(|e| EtfError::InvalidFloat(format!("FLOAT_EXT parse: {e}")))?;
                if !f.is_finite() {
                    return Err(EtfError::InvalidFloat(String::from("non-finite FLOAT_EXT")));
                }
                Ok(Term::Float(f))
            }
            TAG_ATOM_UTF8_EXT => {
                let len = usize::from(self.read_u16()?);
                Ok(Term::Atom(self.decode_utf8_atom(len)?))
            }
            TAG_SMALL_ATOM_UTF8_EXT => {
                let len = usize::from(self.read_u8()?);
                Ok(Term::Atom(self.decode_utf8_atom(len)?))
            }
            TAG_ATOM_EXT => {
                let len = usize::from(self.read_u16()?);
                Ok(Term::Atom(self.decode_latin1_atom(len)?))
            }
            TAG_SMALL_ATOM_EXT => {
                let len = usize::from(self.read_u8()?);
                Ok(Term::Atom(self.decode_latin1_atom(len)?))
            }
            TAG_ATOM_CACHE_REF => {
                let idx = self.read_u8()?;
                let table = self.atom_table.ok_or_else(|| {
                    EtfError::AtomCache(format!("ATOM_CACHE_REF({idx}) without DIST_HEADER"))
                })?;
                let atom = table.get(idx).ok_or_else(|| {
                    EtfError::AtomCache(format!("ATOM_CACHE_REF({idx}) out of bounds"))
                })?;
                self.charge_mem(atom.len())?;
                Ok(Term::Atom(atom.to_owned()))
            }
            TAG_NIL_EXT => Ok(Term::Nil),
            TAG_STRING_EXT => {
                let len = usize::from(self.read_u16()?);
                if len > self.limits.max_collection_len {
                    return Err(EtfError::CollectionTooLarge {
                        len,
                        max: self.limits.max_collection_len,
                    });
                }
                let raw = self.read_bytes(len)?;
                self.charge_mem(len.saturating_mul(std::mem::size_of::<Term>()))?;
                if raw.is_empty() {
                    Ok(Term::Nil)
                } else {
                    Ok(Term::List(raw.iter().map(|&b| Term::FixInt(i64::from(b))).collect()))
                }
            }
            TAG_BINARY_EXT => {
                let len = self.read_u32()? as usize;
                if len > self.remaining() {
                    return Err(EtfError::UnexpectedEof);
                }
                self.charge_mem(len)?;
                let raw = self.read_bytes(len)?;
                Ok(Term::Binary(raw.to_vec()))
            }
            TAG_BIT_BINARY_EXT => {
                let len = self.read_u32()? as usize;
                let bits = self.read_u8()?;
                if (len == 0 && bits != 0) || (len > 0 && !(1..=8).contains(&bits)) {
                    return Err(EtfError::InvalidBitBinaryBits(bits));
                }
                if len > self.remaining() {
                    return Err(EtfError::UnexpectedEof);
                }
                self.charge_mem(len)?;
                let raw = self.read_bytes(len)?;
                Ok(Term::BitBinary {
                    data: raw.to_vec(),
                    bits,
                })
            }
            TAG_SMALL_BIG_EXT => {
                let n = usize::from(self.read_u8()?);
                self.decode_bigint(n)
            }
            TAG_LARGE_BIG_EXT => {
                let n = self.read_u32()? as usize;
                self.decode_bigint(n)
            }
            TAG_SMALL_TUPLE_EXT => {
                let arity = usize::from(self.read_u8()?);
                self.decode_tuple(arity, depth)
            }
            TAG_LARGE_TUPLE_EXT => {
                let arity = self.read_u32()? as usize;
                self.decode_tuple(arity, depth)
            }
            TAG_LIST_EXT => {
                let len = self.read_u32()? as usize;
                if len > self.limits.max_collection_len {
                    return Err(EtfError::CollectionTooLarge {
                        len,
                        max: self.limits.max_collection_len,
                    });
                }
                // Every list element + tail requires at least 1 byte on the wire!
                if len.saturating_add(1) > self.remaining() {
                    return Err(EtfError::UnexpectedEof);
                }
                self.charge_mem(
                    len.saturating_add(1)
                        .saturating_mul(std::mem::size_of::<Term>()),
                )?;
                let mut elements = Vec::with_capacity(len);
                for _ in 0..len {
                    elements.push(self.decode_term(depth + 1)?);
                }
                let tail = self.decode_term(depth + 1)?;
                // Canonicalize per OTP ETF semantics:
                // - `LIST_EXT(0, tail)` decodes directly to `tail`
                // - `LIST_EXT(n, List(more))` / `ImproperList` flattens into one canonical list
                //   so `[1, 2]` and `[1 | [2]]` always satisfy `=:=` and Map key deduplication!
                if elements.is_empty() {
                    Ok(tail)
                } else {
                    match tail {
                        Term::Nil => Ok(Term::list(elements)),
                        Term::List(more) => {
                            let total = elements.len().saturating_add(more.len());
                            if total > self.limits.max_collection_len {
                                return Err(EtfError::CollectionTooLarge {
                                    len: total,
                                    max: self.limits.max_collection_len,
                                });
                            }
                            elements.extend(more);
                            Ok(Term::list(elements))
                        }
                        Term::ImproperList {
                            elements: more,
                            tail: deep_tail,
                        } => {
                            let total = elements.len().saturating_add(more.len());
                            if total > self.limits.max_collection_len {
                                return Err(EtfError::CollectionTooLarge {
                                    len: total,
                                    max: self.limits.max_collection_len,
                                });
                            }
                            elements.extend(more);
                            Ok(Term::ImproperList {
                                elements,
                                tail: deep_tail,
                            })
                        }
                        other => Ok(Term::ImproperList {
                            elements,
                            tail: Box::new(other),
                        }),
                    }
                }
            }
            TAG_MAP_EXT => {
                let arity = self.read_u32()? as usize;
                if arity > self.limits.max_collection_len {
                    return Err(EtfError::CollectionTooLarge {
                        len: arity,
                        max: self.limits.max_collection_len,
                    });
                }
                // Each map entry requires at least 2 bytes on the wire (key + value).
                if arity.saturating_mul(2) > self.remaining() {
                    return Err(EtfError::UnexpectedEof);
                }
                self.charge_mem(arity.saturating_mul(std::mem::size_of::<(Term, Term)>()))?;
                let mut entries = Vec::with_capacity(arity);
                for _ in 0..arity {
                    let k = self.decode_term(depth + 1)?;
                    let v = self.decode_term(depth + 1)?;
                    entries.push((k, v));
                }
                // Strictly reject duplicate Map keys under exact Erlang `=:=` semantics!
                if entries.len() > 1 {
                    let mut seen: HashSet<ExactTermKey<'_>> = HashSet::with_capacity(entries.len());
                    for (k, _) in &entries {
                        if !seen.insert(ExactTermKey(k)) {
                            return Err(EtfError::DuplicateMapKey);
                        }
                    }
                }
                Ok(Term::Map(entries))
            }
            TAG_NEW_PID_EXT => {
                let node = self.decode_atom_value(depth + 1)?;
                let id = self.read_u32()?;
                let serial = self.read_u32()?;
                let creation = self.read_u32()?;
                Ok(Term::Pid(ErlPid {
                    node,
                    id,
                    serial,
                    creation,
                }))
            }
            TAG_PID_EXT => {
                let node = self.decode_atom_value(depth + 1)?;
                let id = self.read_u32()?;
                let serial = self.read_u32()?;
                let creation = u32::from(self.read_u8()?);
                Ok(Term::Pid(ErlPid {
                    node,
                    id,
                    serial,
                    creation,
                }))
            }
            TAG_V4_PORT_EXT => {
                let node = self.decode_atom_value(depth + 1)?;
                let id = self.read_u64()?;
                let creation = self.read_u32()?;
                Ok(Term::Port(ErlPort { node, id, creation }))
            }
            TAG_NEW_PORT_EXT => {
                let node = self.decode_atom_value(depth + 1)?;
                let id = u64::from(self.read_u32()?);
                let creation = self.read_u32()?;
                Ok(Term::Port(ErlPort { node, id, creation }))
            }
            TAG_PORT_EXT => {
                let node = self.decode_atom_value(depth + 1)?;
                let id = u64::from(self.read_u32()?);
                let creation = u32::from(self.read_u8()?);
                Ok(Term::Port(ErlPort { node, id, creation }))
            }
            TAG_NEWER_REFERENCE_EXT => {
                let len = usize::from(self.read_u16()?);
                if len == 0 || len > MAX_REF_WORDS {
                    return Err(EtfError::CollectionTooLarge {
                        len,
                        max: MAX_REF_WORDS,
                    });
                }
                let node = self.decode_atom_value(depth + 1)?;
                let creation = self.read_u32()?;
                let mut ids = Vec::with_capacity(len);
                for _ in 0..len {
                    ids.push(self.read_u32()?);
                }
                Ok(Term::Reference(ErlRef {
                    node,
                    creation,
                    ids,
                }))
            }
            TAG_NEW_REFERENCE_EXT => {
                let len = usize::from(self.read_u16()?);
                if len == 0 || len > MAX_REF_WORDS {
                    return Err(EtfError::CollectionTooLarge {
                        len,
                        max: MAX_REF_WORDS,
                    });
                }
                let node = self.decode_atom_value(depth + 1)?;
                let creation = u32::from(self.read_u8()?);
                let mut ids = Vec::with_capacity(len);
                for _ in 0..len {
                    ids.push(self.read_u32()?);
                }
                Ok(Term::Reference(ErlRef {
                    node,
                    creation,
                    ids,
                }))
            }
            TAG_REFERENCE_EXT => {
                let node = self.decode_atom_value(depth + 1)?;
                let id = self.read_u32()?;
                let creation = u32::from(self.read_u8()?);
                Ok(Term::Reference(ErlRef {
                    node,
                    creation,
                    ids: vec![id],
                }))
            }
            TAG_EXPORT_EXT => {
                let module = self.decode_atom_value(depth + 1)?;
                let function = self.decode_atom_value(depth + 1)?;
                let arity_term = self.decode_term(depth + 1)?;
                let arity = arity_term
                    .as_u64()
                    .and_then(|v| u8::try_from(v).ok())
                    .ok_or_else(|| EtfError::Encode(String::from("invalid EXPORT_EXT arity")))?;
                Ok(Term::Export {
                    module,
                    function,
                    arity,
                })
            }
            TAG_NEW_FUN_EXT => self.decode_new_fun(depth),
            other => Err(EtfError::UnknownTag(other)),
        }
    }

    fn decode_bigint(&mut self, n: usize) -> Result<Term, EtfError> {
        let sign = self.read_u8()?;
        let negative = match sign {
            0 => false,
            1 => true,
            other => return Err(EtfError::InvalidBigIntSign(other)),
        };
        if n > self.remaining() {
            return Err(EtfError::UnexpectedEof);
        }
        self.charge_mem(n)?;
        let digits = self.read_bytes(n)?.to_vec();
        Ok(Term::from_bigint(BigInt::from_le_bytes(negative, digits)))
    }

    fn decode_tuple(&mut self, arity: usize, depth: usize) -> Result<Term, EtfError> {
        if arity > self.limits.max_collection_len {
            return Err(EtfError::CollectionTooLarge {
                len: arity,
                max: self.limits.max_collection_len,
            });
        }
        if arity > self.remaining() {
            return Err(EtfError::UnexpectedEof);
        }
        self.charge_mem(arity.saturating_mul(std::mem::size_of::<Term>()))?;
        let mut elems = Vec::with_capacity(arity);
        for _ in 0..arity {
            elems.push(self.decode_term(depth + 1)?);
        }
        Ok(Term::Tuple(elems))
    }

    fn decode_new_fun(&mut self, depth: usize) -> Result<Term, EtfError> {
        let total_size = self.read_u32()? as usize;
        if total_size < 4 {
            return Err(EtfError::UnexpectedEof);
        }
        let body_len = total_size - 4;
        let sub_slice = self.read_bytes(body_len)?;
        let mut sub = Decoder {
            buf: sub_slice,
            pos: 0,
            limits: self.limits,
            atom_table: self.atom_table,
            used_memory: self.used_memory,
        };
        let arity = sub.read_u8()?;
        let mut uniq = [0u8; 16];
        uniq.copy_from_slice(sub.read_bytes(16)?);
        let index = sub.read_u32()?;
        let num_free = sub.read_u32()? as usize;
        if num_free > self.limits.max_collection_len {
            return Err(EtfError::CollectionTooLarge {
                len: num_free,
                max: self.limits.max_collection_len,
            });
        }
        let module = sub.decode_atom_value(depth + 1)?;
        let old_index = sub
            .decode_term(depth + 1)?
            .as_i64()
            .ok_or_else(|| EtfError::Encode(String::from("NEW_FUN_EXT old_index not int")))?;
        let old_uniq = sub
            .decode_term(depth + 1)?
            .as_i64()
            .ok_or_else(|| EtfError::Encode(String::from("NEW_FUN_EXT old_uniq not int")))?;
        let Term::Pid(pid) = sub.decode_term(depth + 1)? else {
            return Err(EtfError::Encode(String::from("NEW_FUN_EXT pid not Pid")));
        };
        if num_free > sub.remaining() {
            return Err(EtfError::UnexpectedEof);
        }
        // Also charge memory for the boxed `ErlFun` + its fixed fields.
        sub.charge_mem(std::mem::size_of::<ErlFun>())?;
        sub.charge_mem(num_free.saturating_mul(std::mem::size_of::<Term>()))?;
        let mut free_vars = Vec::with_capacity(num_free);
        for _ in 0..num_free {
            free_vars.push(sub.decode_term(depth + 1)?);
        }
        if !sub.is_empty() {
            return Err(EtfError::TrailingBytes(sub.remaining()));
        }
        self.used_memory = sub.used_memory;
        Ok(Term::NewFun(Box::new(ErlFun {
            arity,
            uniq,
            index,
            module,
            old_index,
            old_uniq,
            pid,
            free_vars,
        })))
    }
}

// ============================================================================
// Encoder
// ============================================================================

fn encode_atom(
    s: &str,
    out: &mut Vec<u8>,
    outbound_refs: Option<&HashMap<String, u8>>,
) -> Result<(), EtfError> {
    validate_atom(s)?;
    if let Some(map) = outbound_refs
        && let Some(&local_idx) = map.get(s)
    {
        out.push(TAG_ATOM_CACHE_REF);
        out.push(local_idx);
        return Ok(());
    }
    let bytes = s.as_bytes();
    if let Ok(small_len) = u8::try_from(bytes.len()) {
        out.push(TAG_SMALL_ATOM_UTF8_EXT);
        out.push(small_len);
    } else {
        let big_len = u16::try_from(bytes.len()).map_err(|_| EtfError::AtomTooLong {
            len: bytes.len(),
            max: MAX_ATOM_CHARS * 4,
        })?;
        out.push(TAG_ATOM_UTF8_EXT);
        out.extend_from_slice(&big_len.to_be_bytes());
    }
    out.extend_from_slice(bytes);
    Ok(())
}

fn encode_bigint(bi: &BigInt, out: &mut Vec<u8>) -> Result<(), EtfError> {
    let digits = bi.le_digits();
    let sign = u8::from(bi.is_negative());
    if let Ok(small) = u8::try_from(digits.len()) {
        out.push(TAG_SMALL_BIG_EXT);
        out.push(small);
    } else {
        let large = u32::try_from(digits.len())
            .map_err(|_| EtfError::Encode(String::from("BigInt exceeds u32 byte length")))?;
        out.push(TAG_LARGE_BIG_EXT);
        out.extend_from_slice(&large.to_be_bytes());
    }
    out.push(sign);
    out.extend_from_slice(digits);
    Ok(())
}

#[allow(clippy::too_many_lines)]
fn encode_term_inner(
    term: &Term,
    out: &mut Vec<u8>,
    outbound_refs: Option<&HashMap<String, u8>>,
    depth: usize,
) -> Result<(), EtfError> {
    if depth > 1024 {
        return Err(EtfError::DepthExceeded { max: 1024 });
    }
    match term {
        Term::Atom(s) => encode_atom(s, out, outbound_refs),
        Term::FixInt(v) => {
            if let Ok(u) = u8::try_from(*v) {
                out.push(TAG_SMALL_INTEGER_EXT);
                out.push(u);
                Ok(())
            } else if let Ok(i) = i32::try_from(*v) {
                out.push(TAG_INTEGER_EXT);
                out.extend_from_slice(&i.to_be_bytes());
                Ok(())
            } else {
                encode_bigint(&BigInt::from_i128(i128::from(*v)), out)
            }
        }
        Term::BigInt(bi) => {
            if let Some(i) = bi.to_i64() {
                encode_term_inner(&Term::FixInt(i), out, outbound_refs, depth + 1)
            } else {
                encode_bigint(bi, out)
            }
        }
        Term::Float(f) => {
            if !f.is_finite() {
                return Err(EtfError::InvalidFloat(String::from(
                    "cannot encode non-finite float in ETF",
                )));
            }
            out.push(TAG_NEW_FLOAT_EXT);
            out.extend_from_slice(&f.to_bits().to_be_bytes());
            Ok(())
        }
        Term::Pid(p) => {
            out.push(TAG_NEW_PID_EXT);
            encode_atom(&p.node, out, outbound_refs)?;
            out.extend_from_slice(&p.id.to_be_bytes());
            out.extend_from_slice(&p.serial.to_be_bytes());
            out.extend_from_slice(&p.creation.to_be_bytes());
            Ok(())
        }
        Term::Port(p) => {
            out.push(TAG_V4_PORT_EXT);
            encode_atom(&p.node, out, outbound_refs)?;
            out.extend_from_slice(&p.id.to_be_bytes());
            out.extend_from_slice(&p.creation.to_be_bytes());
            Ok(())
        }
        Term::Reference(r) => {
            if r.ids.is_empty() || r.ids.len() > MAX_REF_WORDS {
                return Err(EtfError::Encode(format!(
                    "reference must have 1..={MAX_REF_WORDS} words, got {}",
                    r.ids.len()
                )));
            }
            #[allow(clippy::cast_possible_truncation)]
            let len = r.ids.len() as u16;
            out.push(TAG_NEWER_REFERENCE_EXT);
            out.extend_from_slice(&len.to_be_bytes());
            encode_atom(&r.node, out, outbound_refs)?;
            out.extend_from_slice(&r.creation.to_be_bytes());
            for id in &r.ids {
                out.extend_from_slice(&id.to_be_bytes());
            }
            Ok(())
        }
        Term::Tuple(elems) => {
            if let Ok(small) = u8::try_from(elems.len()) {
                out.push(TAG_SMALL_TUPLE_EXT);
                out.push(small);
            } else {
                let large = u32::try_from(elems.len())
                    .map_err(|_| EtfError::Encode(String::from("tuple exceeds u32 arity")))?;
                out.push(TAG_LARGE_TUPLE_EXT);
                out.extend_from_slice(&large.to_be_bytes());
            }
            for e in elems {
                encode_term_inner(e, out, outbound_refs, depth + 1)?;
            }
            Ok(())
        }
        Term::Map(entries) => {
            if entries.len() > 1 {
                let mut seen: HashSet<ExactTermKey<'_>> = HashSet::with_capacity(entries.len());
                for (k, _) in entries {
                    if !seen.insert(ExactTermKey(k)) {
                        return Err(EtfError::DuplicateMapKey);
                    }
                }
            }
            let arity = u32::try_from(entries.len())
                .map_err(|_| EtfError::Encode(String::from("map exceeds u32 arity")))?;
            out.push(TAG_MAP_EXT);
            out.extend_from_slice(&arity.to_be_bytes());
            for (k, v) in entries {
                encode_term_inner(k, out, outbound_refs, depth + 1)?;
                encode_term_inner(v, out, outbound_refs, depth + 1)?;
            }
            Ok(())
        }
        Term::Nil => {
            out.push(TAG_NIL_EXT);
            Ok(())
        }
        Term::List(elems) => {
            if elems.is_empty() {
                out.push(TAG_NIL_EXT);
                return Ok(());
            }
            let len = u32::try_from(elems.len())
                .map_err(|_| EtfError::Encode(String::from("list exceeds u32 length")))?;
            out.push(TAG_LIST_EXT);
            out.extend_from_slice(&len.to_be_bytes());
            for e in elems {
                encode_term_inner(e, out, outbound_refs, depth + 1)?;
            }
            out.push(TAG_NIL_EXT);
            Ok(())
        }
        Term::ImproperList { elements, tail } => {
            if elements.is_empty() {
                return encode_term_inner(tail, out, outbound_refs, depth + 1);
            }
            let len = u32::try_from(elements.len())
                .map_err(|_| EtfError::Encode(String::from("list exceeds u32 length")))?;
            out.push(TAG_LIST_EXT);
            out.extend_from_slice(&len.to_be_bytes());
            for e in elements {
                encode_term_inner(e, out, outbound_refs, depth + 1)?;
            }
            encode_term_inner(tail, out, outbound_refs, depth + 1)
        }
        Term::Binary(bytes) => {
            let len = u32::try_from(bytes.len())
                .map_err(|_| EtfError::Encode(String::from("binary exceeds u32 length")))?;
            out.push(TAG_BINARY_EXT);
            out.extend_from_slice(&len.to_be_bytes());
            out.extend_from_slice(bytes);
            Ok(())
        }
        Term::BitBinary { data, bits } => {
            if (data.is_empty() && *bits != 0) || (!data.is_empty() && !(1..=8).contains(bits)) {
                return Err(EtfError::InvalidBitBinaryBits(*bits));
            }
            let len = u32::try_from(data.len())
                .map_err(|_| EtfError::Encode(String::from("bit binary exceeds u32 length")))?;
            out.push(TAG_BIT_BINARY_EXT);
            out.extend_from_slice(&len.to_be_bytes());
            out.push(*bits);
            out.extend_from_slice(data);
            Ok(())
        }
        Term::Export {
            module,
            function,
            arity,
        } => {
            out.push(TAG_EXPORT_EXT);
            encode_atom(module, out, outbound_refs)?;
            encode_atom(function, out, outbound_refs)?;
            out.push(TAG_SMALL_INTEGER_EXT);
            out.push(*arity);
            Ok(())
        }
        Term::NewFun(f) => {
            // Re-encode completely from structured fields so cross-connection forwarding
            // NEVER leaks stale source-connection `ATOM_CACHE_REF` indices!
            let mut body = Vec::with_capacity(64);
            body.push(f.arity);
            body.extend_from_slice(&f.uniq);
            body.extend_from_slice(&f.index.to_be_bytes());
            let num_free = u32::try_from(f.free_vars.len())
                .map_err(|_| EtfError::Encode(String::from("NEW_FUN free_vars exceeds u32")))?;
            body.extend_from_slice(&num_free.to_be_bytes());
            encode_atom(&f.module, &mut body, outbound_refs)?;
            encode_term_inner(&Term::FixInt(f.old_index), &mut body, outbound_refs, depth + 1)?;
            encode_term_inner(&Term::FixInt(f.old_uniq), &mut body, outbound_refs, depth + 1)?;
            encode_term_inner(
                &Term::Pid(f.pid.clone()),
                &mut body,
                outbound_refs,
                depth + 1,
            )?;
            for v in &f.free_vars {
                encode_term_inner(v, &mut body, outbound_refs, depth + 1)?;
            }
            let total_size = u32::try_from(body.len() + 4)
                .map_err(|_| EtfError::Encode(String::from("NEW_FUN exceeds u32 size")))?;
            out.push(TAG_NEW_FUN_EXT);
            out.extend_from_slice(&total_size.to_be_bytes());
            out.extend_from_slice(&body);
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[allow(clippy::too_many_lines)]
    #[test]
    fn etf_roundtrip_all_types_zlib_duplicate_map_and_cross_conn_fun() {
        let fun_term = Term::NewFun(Box::new(ErlFun {
            arity: 2,
            uniq: [0xAB; 16],
            index: 7,
            module: String::from("order_book"),
            old_index: 3,
            old_uniq: 999_999,
            pid: ErlPid::new("node_a@127.0.0.1", 42, 1, 9),
            free_vars: vec![Term::atom("captured_atom"), Term::FixInt(12345)],
        }));

        let root = Term::Tuple(vec![
            Term::atom("place_bid"),
            Term::FixInt(0),
            Term::FixInt(-42),
            Term::FixInt(i64::MAX),
            Term::BigInt(BigInt::from_u128(u128::MAX)),
            Term::Float(3.5),
            Term::Pid(ErlPid::new("rust@127.0.0.1", 10, 2, 777)),
            Term::Port(ErlPort {
                node: String::from("rust@127.0.0.1"),
                id: u64::from(u32::MAX) + 99,
                creation: 777,
            }),
            Term::Reference(ErlRef::new("beam@127.0.0.1", 5, vec![1, 2, 3, 4, 5])),
            Term::ImproperList {
                elements: vec![Term::atom("alias")],
                tail: Box::new(Term::Reference(ErlRef::new(
                    "beam@127.0.0.1",
                    5,
                    vec![10, 20, 30, 40, 50],
                ))),
            },
            Term::Map(vec![
                (Term::FixInt(1), Term::atom("int_one")),
                (Term::Float(1.0), Term::atom("float_one")),
                (Term::atom("bin"), Term::Binary(vec![1, 2, 3])),
            ]),
            Term::BitBinary {
                data: vec![0xF0],
                bits: 4,
            },
            Term::Export {
                module: String::from("lists"),
                function: String::from("reverse"),
                arity: 1,
            },
            fun_term.clone(),
        ]);

        let limits = EtfLimits::default();
        let bytes = encode_etf(&root).unwrap();
        let decoded = decode_etf(&bytes, &limits).unwrap();
        assert_eq!(decoded, root);

        // Zlib compressed roundtrip (tag 80) + decompression bomb cap!
        let zbytes = encode_etf_compressed(&root, 6).unwrap();
        assert_eq!(zbytes[0], ETF_VERSION);
        assert_eq!(zbytes[1], TAG_COMPRESSED);
        let zdec = decode_etf(&zbytes, &limits).unwrap();
        assert_eq!(zdec, root);

        let tiny_limits = EtfLimits {
            max_decompressed_bytes: 16,
            ..EtfLimits::default()
        };
        assert!(matches!(
            decode_etf(&zbytes, &tiny_limits),
            Err(EtfError::DecompressionFailed(_))
        ));

        // Duplicate Map key rejection (even across SMALL_INTEGER_EXT vs INTEGER_EXT!).
        let dup_map = vec![
            ETF_VERSION,
            TAG_MAP_EXT,
            0,
            0,
            0,
            2,
            TAG_SMALL_INTEGER_EXT,
            5,
            TAG_NIL_EXT,
            TAG_INTEGER_EXT,
            0,
            0,
            0,
            5,
            TAG_NIL_EXT,
        ];
        assert!(matches!(
            decode_etf(&dup_map, &limits),
            Err(EtfError::DuplicateMapKey)
        ));

        // Cross-connection fun re-encoding with two completely independent AtomCaches!
        let mut out_cache_a = AtomCache::new();
        let mut in_cache_b = AtomCache::new();
        let mut out_cache_c = AtomCache::new();
        let mut in_cache_d = AtomCache::new();

        let frame_ab = encode_dist_frame(&Term::Tuple(vec![Term::FixInt(2)]), Some(&fun_term), &mut out_cache_a).unwrap();
        assert_eq!(frame_ab[0], ETF_VERSION);
        assert_eq!(frame_ab[1], TAG_DIST_HEADER);
        let (table_b, consumed) = decode_dist_atom_table(&frame_ab[2..], &mut in_cache_b, &limits).unwrap();
        let (_, ctrl_n) = decode_term_body(&frame_ab[2 + consumed..], &limits, Some(&table_b)).unwrap();
        let (decoded_fun_b, _) =
            decode_term_body(&frame_ab[2 + consumed + ctrl_n..], &limits, Some(&table_b)).unwrap();
        assert_eq!(decoded_fun_b, fun_term);

        // Re-encode decoded_fun_b onto a BRAND NEW connection C->D (fresh atom cache)!
        let frame_cd = encode_dist_frame(&Term::Tuple(vec![Term::FixInt(2)]), Some(&decoded_fun_b), &mut out_cache_c).unwrap();
        let (table_d, consumed_d) = decode_dist_atom_table(&frame_cd[2..], &mut in_cache_d, &limits).unwrap();
        let (_, ctrl_d_len) = decode_term_body(&frame_cd[2 + consumed_d..], &limits, Some(&table_d)).unwrap();
        let (decoded_fun_d, _) =
            decode_term_body(&frame_cd[2 + consumed_d + ctrl_d_len..], &limits, Some(&table_d)).unwrap();
        assert_eq!(decoded_fun_d, fun_term);
    }
}
