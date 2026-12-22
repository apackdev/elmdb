#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = elmdb_wire::decode_batch(data);
    let _ = elmdb_wire::decode_value(data);
    let _ = elmdb_wire::decode_value_ref(data);
});
