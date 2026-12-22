#![no_main]

use elmdb::dump::fuzz_parse_dump_payload;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = fuzz_parse_dump_payload(data);
});
