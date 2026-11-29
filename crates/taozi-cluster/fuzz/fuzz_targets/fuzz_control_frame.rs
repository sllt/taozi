#![no_main]
#![forbid(unsafe_code)]

use libfuzzer_sys::fuzz_target;
use taozi_cluster::{
    ControlFrame, DEFAULT_MAX_FRAME_BYTES, decode_framed_control, decode_postcard_exact,
    encode_frame,
};

fuzz_target!(|data: &[u8]| {
    // 1. Framed stream decoding (4-byte length prefix + postcard + semantic validation).
    if let Ok((frame, _rest)) = decode_framed_control(data, DEFAULT_MAX_FRAME_BYTES) {
        let reencoded = encode_frame(&frame, DEFAULT_MAX_FRAME_BYTES)
            .expect("valid ControlFrame must re-encode within frame cap");
        let (roundtrip, tail) = decode_framed_control(&reencoded, DEFAULT_MAX_FRAME_BYTES)
            .expect("re-encoded ControlFrame must decode cleanly");
        assert!(tail.is_empty());
        assert_eq!(roundtrip, frame);
    }

    // 2. Direct unframed postcard decode + validation boundary.
    if let Ok(frame) = decode_postcard_exact::<ControlFrame>(data)
        && frame.validate().is_ok()
    {
        let reencoded = encode_frame(&frame, DEFAULT_MAX_FRAME_BYTES)
            .expect("validated ControlFrame must re-encode");
        let (roundtrip, tail) = decode_framed_control(&reencoded, DEFAULT_MAX_FRAME_BYTES)
            .expect("re-encoded ControlFrame must decode");
        assert!(tail.is_empty());
        assert_eq!(roundtrip, frame);
    }
});
