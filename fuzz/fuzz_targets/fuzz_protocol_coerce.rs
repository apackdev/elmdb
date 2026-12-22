#![no_main]

use std::sync::OnceLock;

use elmdb::protocol::{fuzz_protocol_coerce_input, fuzz_representative_schema};
use elmdb_engine::CompiledSchema;
use libfuzzer_sys::fuzz_target;

static SCHEMA: OnceLock<CompiledSchema> = OnceLock::new();

fuzz_target!(|data: &[u8]| {
    let schema = SCHEMA.get_or_init(fuzz_representative_schema);
    let _ = fuzz_protocol_coerce_input(schema, data);
});
