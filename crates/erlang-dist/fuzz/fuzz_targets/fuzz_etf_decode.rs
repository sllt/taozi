#![no_main]
#![forbid(unsafe_code)]

use erlang_dist::{
    AtomCache, ETF_VERSION, EtfLimits, decode_dist_atom_table, decode_etf, decode_term_body,
    encode_etf,
};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    // Tight limits to ensure adversarial zip bombs, huge claimed tuples/maps,
    // and deep nesting fail fast with bounded memory and zero panics!
    let limits = EtfLimits {
        max_bytes: 64 * 1024,
        max_decompressed_bytes: 64 * 1024,
        max_depth: 64,
        max_memory_budget: 256 * 1024,
        max_collection_len: 4096,
    };

    // 1. Raw input as full ETF (including tag 80 zlib decompression bombs!).
    if let Ok(term) = decode_etf(data, &limits) {
        // Any validly decoded term MUST cleanly re-encode and roundtrip!
        if let Ok(reencoded) = encode_etf(&term) {
            let decoded2 = decode_etf(&reencoded, &limits).expect("reencoded ETF must decode");
            assert_eq!(term, decoded2);
        }
    }

    // 2. Also prepend ETF version 131 to explore more term tags & zlib frames.
    if data.len() < 32 * 1024 {
        let mut with_ver = Vec::with_capacity(data.len() + 1);
        with_ver.push(ETF_VERSION);
        with_ver.extend_from_slice(data);
        let _ = decode_etf(&with_ver, &limits);
    }

    // 3. Exercise DIST_HEADER Atom Cache table + body decoding on raw bytes.
    let mut cache = AtomCache::new();
    if let Ok((table, consumed)) = decode_dist_atom_table(data, &mut cache, &limits) {
        let rest = &data[consumed..];
        if let Ok((_, n1)) = decode_term_body(rest, &limits, Some(&table)) {
            let tail = &rest[n1..];
            if !tail.is_empty() {
                let _ = decode_term_body(tail, &limits, Some(&table));
            }
        }
    }
});
