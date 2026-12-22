//! Owned Hardwood-backed HNSW vector engine (`#![forbid(unsafe_code)]`).
//!
//! Single sub-DB layout per vector index:
//! - `0x00` -> `HnswMeta`
//! - `0x01 || NodeId(4B BE)` -> `PackedHnswNode` (per-vector SQ8 default; Hardwood's 4 KiB leaf
//!   inline ceiling is `page / 4 = 1,024 B`, so `<= 768`-dim SQ8 nodes fit inline while larger
//!   nodes such as 1536-dim SQ8 `~1.7 KiB` spill cleanly to overflow pages)
//! - `0x02 || EntityKey(8B BE) || chunk(4B BE)` -> `PendingUpsert(vec_gen: u64)` (`PENDING_UPSERT || vec_gen`)
//! - `0x03 || EntityKey(8B BE) || chunk(4B BE)` -> `LiveMapping { node_id: Option<u32>, vec_gen: u64 }`
//!
//! Primary exact F32 vectors live in `dbs.embeddings`:
//! - `IndexId(4B BE) || EntityKey(8B BE) || chunk(4B BE)` -> `vec_gen(8B LE) || dims(4B LE) || f32_le * dims`

use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap};

use elmdb_engine::{
    CompiledSchema, EdgeDelta, Engine, EntityDelta, EntityKey, IndexDef, IndexId, IndexKind, MaintReceipt, SystemDbs,
    read_row_header,
};
use elmdb_projections::{BuildState, ExternalProjection, IndexMismatch};
use elmdb_storage::{Clock, DbFlags, KvBytes, KvCursor, KvMut, KvRead, KvStore, KvWrite, StorageError, SubDbHandle};
use elmdb_wire::{ElmdbError, ErrorCode, Result};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::quant::{
    PreparedQuery, QuantVec, QuantVecRef, Quantization, cosine_distance_owned_vs_ref,
    cosine_distance_prepared_vs_quant_ref, cosine_similarity_prepared_vs_f32_le,
};

mod codec;
mod maintain;
mod projection;
mod query;

#[cfg(test)]
#[path = "tests.rs"]
mod phase3_hnsw_unit_tests;

pub use self::codec::*;
pub use self::maintain::*;
pub use self::projection::*;
pub use self::query::*;

pub const TAG_META: u8 = 0x00;
pub const TAG_NODES: u8 = 0x01;
pub const TAG_PENDING: u8 = 0x02;
pub const TAG_LIVE_MAP: u8 = 0x03;

/// Single-sourced sub-DB half-open byte range covering all HNSW vector index entries (`TAG_META..=TAG_LIVE_MAP`).
pub const RANGE_ALL: (&[u8], &[u8]) = (&[TAG_META], &[TAG_LIVE_MAP + 1]);

const PENDING_UPSERT: u8 = 0x01;

/// HNSW graph structural constants.
pub const HNSW_M: usize = 16;
pub const HNSW_M0: usize = 32;
pub const HNSW_EF_CONSTRUCTION: usize = 64;
pub const HNSW_MAX_LEVEL: u8 = 16;

/// Bounded per-commit pending drain batch size (spec budget: 32–64 vectors/commit).
pub const DEFAULT_DRAIN_BATCH: usize = 48;
/// Pending-queue length above which callers receive adaptive backpressure signaling.
pub const PENDING_BACKPRESSURE_THRESHOLD: u64 = 1024;
/// Tight filter candidate cardinality threshold below which exact F32 scan beats HNSW.
pub const EXACT_SCAN_THRESHOLD: usize = 2048;
/// Lazy ping-pong compaction trigger: > 1,024 total nodes and >= 25% tombstones.
pub const COMPACT_MIN_NODES: u64 = 1024;

/// Returned by embedding writes so callers can apply adaptive backpressure when `pending_count > 1024`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackpressureHint {
    pub pending_count: u64,
    pub backpressure: bool,
}

impl BackpressureHint {
    #[inline]
    pub const fn from_pending(pending_count: u64) -> Self {
        Self { pending_count, backpressure: pending_count > PENDING_BACKPRESSURE_THRESHOLD }
    }
}

/// Scored vector search hit (`score` is exact F32 cosine similarity in `[-1.0, 1.0]`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct VectorHit {
    pub key: EntityKey,
    pub chunk: u32,
    pub score: f32,
}

/// Diagnostic stats for a vector index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VectorStats {
    pub dims: u32,
    pub quantization: Quantization,
    pub live_nodes: u64,
    pub dead_nodes: u64,
    pub pending_count: u64,
    pub needs_compaction: bool,
}
