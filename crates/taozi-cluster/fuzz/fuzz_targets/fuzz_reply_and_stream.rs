#![no_main]
#![forbid(unsafe_code)]

use libfuzzer_sys::fuzz_target;
use taozi::{NodeName, parse_ref};
use taozi_cluster::{
    DEFAULT_MAX_FRAME_BYTES, ReplyBatchFrame, cert_der_authorizes_node, decode_framed_reply_batch,
    decode_postcard_exact, encode_frame, split_framed_slice,
};

fuzz_target!(|data: &[u8]| {
    // 1. ReplyBatchFrame framed & unframed decoding.
    if let Ok((batch, _rest)) = decode_framed_reply_batch(data, DEFAULT_MAX_FRAME_BYTES) {
        let reencoded = encode_frame(&batch, DEFAULT_MAX_FRAME_BYTES)
            .expect("valid ReplyBatchFrame must re-encode");
        let (roundtrip, tail) = decode_framed_reply_batch(&reencoded, DEFAULT_MAX_FRAME_BYTES)
            .expect("re-encoded ReplyBatchFrame must decode");
        assert!(tail.is_empty());
        assert_eq!(roundtrip, batch);
    }

    if let Ok(batch) = decode_postcard_exact::<ReplyBatchFrame>(data)
        && batch.validate().is_ok()
    {
        let reencoded = encode_frame(&batch, DEFAULT_MAX_FRAME_BYTES)
            .expect("validated ReplyBatchFrame must re-encode");
        let (roundtrip, tail) = decode_framed_reply_batch(&reencoded, DEFAULT_MAX_FRAME_BYTES)
            .expect("re-encoded ReplyBatchFrame must decode");
        assert!(tail.is_empty());
        assert_eq!(roundtrip, batch);
    }

    // 2. Multi-frame slicing loop (must terminate with zero infinite loops or panics).
    let mut cursor = data;
    let mut frames = 0usize;
    while let Ok((_body, rest)) = split_framed_slice(cursor, DEFAULT_MAX_FRAME_BYTES) {
        assert!(rest.len() < cursor.len());
        cursor = rest;
        frames += 1;
        if frames > 1024 {
            break;
        }
    }

    // 3. String validation fuzzing on Ref / NodeName boundaries.
    if let Ok(s) = std::str::from_utf8(data) {
        if let Ok(r) = parse_ref(s) {
            let s2 = r.to_string();
            let r2 = parse_ref(&s2).expect("Display of valid Ref must re-parse");
            assert_eq!(r, r2);
        }
        if let Ok(n) = NodeName::try_new(s) {
            assert_eq!(n.as_str(), s);
        }
    }
    // 4. ASN.1 DER X.509 peer certificate parser boundary (must never panic on arbitrary bytes).
    let _ = cert_der_authorizes_node(data, "node_a");
});
