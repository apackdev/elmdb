//! Single-partition total-ordered Value and Unique secondary index projection (1 sub-DB per index).
//!
//! Layout inside the index's named generation tree `idx/<id>/<tree_gen>` (format v9 — 1 `TAG_MAIN`
//! B-tree entry per live entity across all 10 `CanonicalValue` ranks `0x00..=0x09`):
//! - `0x01 || encoded_compound_fields... || EntityKey(8B BE)` ->
//!   - Inline-capped (`<= 900 B`) covering value (`[flags, ext_len, ext_id, field_count, fields...]`)
//!     when `!include.is_empty()` (`store_ext_id` is always `true`)
//!   - `ext_id` UTF-8 bytes when `include.is_empty() && store_ext_id == true`
//!   - `()` (empty) when `include.is_empty() && store_ext_id == false`
//!     (100% history-independent canonical representation: `derived == rebuild(primary)` byte-for-byte,
//!     enabling O(log N) `count_in`, `rank`/`select` offset jumps, and O(log N + page) keyset
//!     pagination for complete keys. A cold collision of G cut keys additionally needs G tuple
//!     reads and O(G log G) comparisons. The snapshot retains one sorted group up to 4 MiB
//!     for binary search on subsequent pages. Larger groups, tracked reads and write units
//!     repeat this work within the query budget.)
//! - `0x06 || sha256(canonical_tuple)(32B) || EntityKey(8B BE)` -> `()` (`UniqueHash`: written ONLY
//!   when `unique && !has_null && is_cut` for O(1) uniqueness enforcement on `> 240 B` cut tuples,
//!   backed by exact primary-row equality verification).

use std::ops::Bound;
use std::sync::Arc;

use elmdb_engine::{EntityKey, FieldId, PackedRow, SystemDbs, read_packed_row};
use elmdb_storage::{KvCursor, KvRead, SubDbHandle, next_prefix};
use elmdb_wire::{
    CanonicalValue, ElmdbError, ErrorCode, NUMERIC_INDEX_KEY_LEN, Result, compare_values_total,
    decode_numeric_index_key, decode_numeric_index_key_as_int, encode_numeric_index_key,
    encode_numeric_index_key_total, type_rank,
};
use sha2::{Digest, Sha256};

use crate::state::KvMut;

mod codec;
mod covering;
mod maintain;
mod query;

#[cfg(test)]
#[path = "tests.rs"]
mod phase2_unit_tests;

pub use self::codec::*;
pub use self::covering::*;
pub use self::maintain::*;
pub use self::query::*;

/// Maximum unescaped logical byte prefix encoded inline per variable-length `Value` index column
/// before terminating with the `cut`-sentinel `[0x00, 0x01]` (`<= 483 B` encoded per part).
pub const MAX_VALUE_PART_BYTES: usize = 240;

pub const TAG_MAIN: u8 = 0x01;
pub const TAG_UNIQUE_HASH: u8 = 0x06;

/// Single-sourced sub-DB half-open byte range covering all `TAG_MAIN` postings (`[0x01, 0x02)`).
pub const RANGE_MAIN: (&[u8], &[u8]) = (&[TAG_MAIN], &[TAG_MAIN + 1]);

// Self-delimiting, lexicographically total-ordered field-part type tags (`0x00..=0x09`),
// isomorphic to `elmdb_wire::type_rank` and `elmdb_wire::compare_values_total`.
pub const PART_NULL: u8 = 0x00; // 1 byte (`[0x00]`)
pub const PART_BOOL: u8 = 0x01; // 2 bytes (`[0x01, 0|1]`)
pub const PART_NUMERIC: u8 = 0x02; // 11 bytes (`[0x02, 10B unified Int/Float key]`)
pub const PART_TIMESTAMP: u8 = 0x03; // 13 bytes (`[0x03, ordered_ms(8B BE), ns(4B BE)]`)
pub const PART_ENTITY_REF: u8 = 0x04; // 9 bytes (`[0x04, EntityKey(8B BE)]`)
pub const PART_STRING: u8 = 0x05; // zero-escaped <=240B UTF-8 prefix + `[0x00, 0x00 | 0x01]`
pub const PART_DANGLING_REF: u8 = 0x06; // zero-escaped <=240B UTF-8 prefix + `[0x00, 0x00 | 0x01]`
pub const PART_BYTES: u8 = 0x07; // zero-escaped <=240B raw bytes + `[0x00, 0x00 | 0x01]`
pub const PART_ARRAY: u8 = 0x08; // zero-escaped <=240B inner element stream + `[0x00, 0x00 | 0x01]`
pub const PART_OBJECT: u8 = 0x09; // zero-escaped <=240B inner `(k, v)` stream + `[0x00, 0x00 | 0x01]`
