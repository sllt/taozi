#![no_main]
#![forbid(unsafe_code)]

use libfuzzer_sys::fuzz_target;
use taozi::Addr;
use taozi_cluster::{
    DEFAULT_MAX_FRAME_BYTES, InboxFrame, decode_framed_inbox, decode_postcard_exact, encode_frame,
    inbox_shard_for_target,
};

fuzz_target!(|data: &[u8]| {
    if let Ok((frame, _rest)) = decode_framed_inbox(data, DEFAULT_MAX_FRAME_BYTES) {
        let reencoded = encode_frame(&frame, DEFAULT_MAX_FRAME_BYTES)
            .expect("valid InboxFrame must re-encode");
        let (roundtrip, tail) = decode_framed_inbox(&reencoded, DEFAULT_MAX_FRAME_BYTES)
            .expect("re-encoded InboxFrame must decode");
        assert!(tail.is_empty());
        assert_eq!(roundtrip, frame);

        let wire_target = match &frame {
            InboxFrame::Send { target, .. } | InboxFrame::Call { target, .. } => target,
        };
        let addr = Addr::try_from(wire_target.clone()).expect("validated InboxFrame target");
        let k = data.first().copied().map_or(8, u16::from);
        let shard = inbox_shard_for_target(&addr, k);
        assert!(shard < k.clamp(1, taozi_cluster::MAX_INBOX_SHARDS));
    }

    if let Ok(frame) = decode_postcard_exact::<InboxFrame>(data)
        && frame.validate().is_ok()
    {
        let reencoded = encode_frame(&frame, DEFAULT_MAX_FRAME_BYTES)
            .expect("validated InboxFrame must re-encode");
        let (roundtrip, tail) = decode_framed_inbox(&reencoded, DEFAULT_MAX_FRAME_BYTES)
            .expect("re-encoded InboxFrame must decode");
        assert!(tail.is_empty());
        assert_eq!(roundtrip, frame);
    }
});
