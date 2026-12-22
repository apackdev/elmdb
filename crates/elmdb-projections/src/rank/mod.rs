//! Dynamic Zhang-Lofgren-Goel Push PageRank projection (1 sub-DB per rank index, 1-byte table tags).
//!
//! Maintains the exact linear residual invariant for every live entity `v` of `type_id`:
//!   `r(v) = (1 - α) + α * Σ_{u -> v, out_w(u) > 0} (w(u, v) / out_w(u)) * x(u) - x(v)`
//!
//! Online L1 error bound: `||x_exact - x||_1 <= (Σ_v |r(v)|) / (1 - α)`.
//!
//! Layout inside the rank index tree:
//! - `0x00` -> `RankMeta { damping: f64, epsilon: f64, node_count: u64 }` plus i128 L1 budget balance, layout byte (3, or 4 while no drain has settled the scores), a u64 changed-cell mask and one u64 LE live count per set bit in ascending bit order
//! - `0x01 || EntityKey(8B BE)` -> `RankNode { x: f64, r: f64, out_weight: f64 }` (24 B LE), plus original order score (8 B LE) only after an in-cell move or with `weight_error: f64` (8 B LE), which follows it only where `out_weight` is not exact
//! - `0x02 || inv_sortable_f64(indexed_x)(8B BE) || EntityKey(8B BE)` -> `()`
//! - `0x03 || inv_dirty_bucket(r)(2B BE) || EntityKey(8B BE)` -> `()` (queued when `|r(v)| > epsilon`)
//!
//! Writes adjust residuals, and drains turn them into scores. A write that adds or removes out edges of a node
//! may also move the score of that node by up to a sixteenth, so that its other edges need no update.
//!
//! Until the first drain has settled an index that holds nodes, its scores mean nothing, so reads fail with
//! `IndexNotReady`. After that the index stays readable, and its scores lag behind writes by at most the bound
//! above.
//!
//! Partial drains seed the largest residual buckets first, then use exact
//! magnitudes in the heap. An unversioned index (24-byte metadata, or 40
//! with the L1 balance) omits the bucket field and retains its key order
//! through reads, mutations and drains. Version 1 (41 bytes) has bucketed
//! dirty keys. These earlier formats always have `indexed_x == x`. Rebuilding upgrades the whole index.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use elmdb_engine::{
    EdgeDelta, Engine, EntityDelta, EntityKey, IndexId, IndexKind, MaintReceipt, RelKindId, SystemDbs, TypeId,
    scan_adj_in_raw, scan_adj_out_raw, scan_live_type_keys_in_range,
};
use elmdb_storage::{Clock, DbFlags, KvCursor, KvRead, KvStore, SubDbHandle};
use elmdb_wire::{ElmdbError, ErrorCode, Result};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::state::{IndexMismatch, KvMut};

mod cells;
mod codec;
mod maintain;
mod query;

#[cfg(test)]
#[path = "tests.rs"]
mod rebuild_tests;

pub use self::codec::*;
pub use self::maintain::*;
pub use self::query::*;

pub const TAG_META: u8 = 0x00;
pub const TAG_NODES: u8 = 0x01;
pub const TAG_ORDER: u8 = 0x02;
pub const TAG_DIRTY: u8 = 0x03;

/// Single-sourced sub-DB half-open byte range covering all Rank index entries (`TAG_META..=TAG_DIRTY`).
pub const RANGE_ALL: (&[u8], &[u8]) = (&[TAG_META], &[TAG_DIRTY + 1]);

pub const DEFAULT_DAMPING: f64 = 0.85;
/// Maximum L1 error of the normalized scores after a flush on a newly built index.
pub const DEFAULT_TOLERANCE: f64 = 1e-5;
/// Queued nodes must include every residual above tolerance * (1 - damping)² / (2 + tolerance).
/// Rounding that threshold down ensures a fully drained queue also satisfies the global bound.
pub const DEFAULT_EPSILON: f64 = 1e-7;
pub const DEFAULT_PUSH_BUDGET: usize = 512;
pub const FLUSH_PUSH_BUDGET: usize = 65_536;
