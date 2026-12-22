#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::indexing_slicing))]

//! Single-pass canonical binary batch wire protocol, canonical typed values, unified numeric
//! index key encoding, and single authoritative `ErrorCode` taxonomy shared across
//! `elmdb-engine`, `elmdb-node`, and `@elmdb/ears`.

mod budget;
pub mod error;
pub mod value;
pub mod wire;

pub use budget::ScanBudget;
pub use error::{ElmdbError, ErrorCode, Result};
pub use value::{
    CanonicalValue, MAX_TIMESTAMP_MS, MAX_VALUE_DEPTH, MIN_TIMESTAMP_MS, NUMERIC_INDEX_KEY_LEN, ValueRef, ValueTag,
    compare_numeric, compare_values, compare_values_total, decode_numeric_index_key, decode_numeric_index_key_as_int,
    decode_value, decode_value_budgeted, decode_value_ref, encode_numeric_index_key, encode_numeric_index_key_total,
    encode_value, encode_value_if_at_most, encoded_value_len_capped, skip_value, type_rank,
};
pub use wire::{
    CommitReturnFlags, DecodedBatch, EntityTarget, MAX_WIRE_BATCH_BYTES, WireOp, decode_batch, encode_batch,
};
