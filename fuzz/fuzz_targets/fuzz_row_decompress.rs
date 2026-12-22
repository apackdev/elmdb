#![no_main]

use elmdb_engine::row::{
    PackedEdge, blob_field_ids_of, decode_row, decode_row_header, decode_row_projected, decode_single_field,
};
use elmdb_engine::{FieldId, RelKey};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if data.is_empty() {
        return;
    }
    // Split arbitrary input into row bytes + spilled blob payload bytes so zstd bounded
    // decompression (`window_log_max(22)`, `MAX_DECOMPRESSED_BYTES`) is fuzzed too.
    let split = (data[0] as usize).min(data.len().saturating_sub(1));
    let (row_bytes, blob_bytes) = data[1..].split_at(split);

    let _ = decode_row_header(row_bytes);
    let _ = blob_field_ids_of(row_bytes);
    let _ = decode_row(row_bytes, |_fid| Ok(Some(blob_bytes.to_vec())));
    let _ = decode_row_projected(row_bytes, |fid| fid.0 % 2 == 0, |_fid| Ok(Some(blob_bytes.to_vec())));
    let _ = decode_single_field(row_bytes, FieldId(1), |_fid| Ok(Some(blob_bytes.to_vec())));
    let _ = PackedEdge::decode(RelKey(1), row_bytes);
});
