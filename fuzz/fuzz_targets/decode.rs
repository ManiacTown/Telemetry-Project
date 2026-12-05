//! Any bytes into the wire decoder: it must never panic, and anything it
//! accepts must survive an encode/decode round trip unchanged.
//!
//!     cargo +nightly fuzz run decode

#![no_main]

use libfuzzer_sys::fuzz_target;
use proto::{decode, encode, MAX_PACKET_LEN};

fuzz_target!(|data: &[u8]| {
    if let Ok(packet) = decode(data) {
        let mut buf = [0u8; MAX_PACKET_LEN];
        let n = encode(&packet, &mut buf).expect("a decoded packet always re-encodes");
        assert_eq!(decode(&buf[..n]), Ok(packet));
    }
});
