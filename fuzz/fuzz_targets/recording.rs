//! Any bytes into the recording reader: it must never panic, only return
//! records or a typed error.
//!
//!     cargo +nightly fuzz run recording

#![no_main]

use ground::record::Reader;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Ok(mut reader) = Reader::new(data) else {
        return;
    };
    // Every record consumes at least 9 bytes, so this ends.
    while let Ok(Some(_)) = reader.next_record() {}
});
