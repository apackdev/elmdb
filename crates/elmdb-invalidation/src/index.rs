//! Two-tier `InvalidationIndex` with flat segmented-arena Tier-2 range slab + `touched_bitset`
//! short-circuit, lock-free MVCC `CommitRing` catch-up (1,024-commit window with fail-safe overflow),
//! and selective cross-process journal catch-up (with fail-safe overflow).

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::sync::Arc;

use elmdb_engine::{
    CommitDeltaSummary, CompiledSchema, CrossProcCommitSummary, EdgeDelta, Engine, EntityDelta, EntityKey, FieldId,
    IndexId, IndexKind, PackedEdge, PackedRow, RelKindId, TypeId, TypeMask,
};
use elmdb_projections::value;
use elmdb_query::{EdgeDir, OrderDir, compare_values_total, hash_canonical_value, value_payload_bytes};
use elmdb_storage::{Clock, KvStore};
use elmdb_wire::{CanonicalValue, Result};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::read_set::{CoalescedRange, EdgeAdjWatch, PointWatch, ReadSet, TopKWatermark, WatchId, cmp_upper};

/// Capacity of the in-process `CommitRing` used to catch up lock-free MVCC readers after query completion.
pub const COMMIT_RING_CAP: usize = 1024;
/// Maximum total entity/edge/sub-DB deltas retained across all entries in `CommitRing`, so replay
/// for one late reader stays bounded. Overflow marks readers dirty instead of dropping a change.
pub const COMMIT_RING_MAX_DELTAS: usize = 4096;
/// Maximum estimated heap held by the deltas in `CommitRing` (4 MiB). A delta carries its whole row
/// before and after the commit, so counts alone would let one streamed text field pin hundreds of
/// megabytes. Readers older than the retained window are marked dirty.
pub const COMMIT_RING_MAX_BYTES: usize = 4 * 1024 * 1024;

// ---------------------------------------------------------------------------
// Dense Owner BitSet for O(1) `touched_bitset` short-circuiting in `stab()`
// ---------------------------------------------------------------------------

#[derive(Debug, Default)]
struct BitSet {
    words: Vec<u64>,
}

impl BitSet {
    fn reset(&mut self, num_bits: usize) {
        self.words.clear();
        self.words.resize(num_bits.div_ceil(64), 0);
    }

    #[inline]
    fn get(&self, idx: u32) -> bool {
        let w = (idx as usize) >> 6;
        let b = (idx as usize) & 63;
        self.words.get(w).is_some_and(|word| (*word & (1u64 << b)) != 0)
    }

    #[inline]
    fn set(&mut self, idx: u32) -> bool {
        let w = (idx as usize) >> 6;
        let b = (idx as usize) & 63;
        if w >= self.words.len() {
            self.words.resize(w + 1, 0);
        }
        let mask = 1u64 << b;
        let was = (self.words[w] & mask) != 0;
        self.words[w] |= mask;
        !was
    }
}

// ---------------------------------------------------------------------------
// Tier 2: Deduplicated Augmented Binary Interval Tree per pooled SubDbSlot
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct UniqueInterval {
    low: Vec<u8>,
    /// Exclusive upper bound; empty means unbounded (`+inf`).
    high: Vec<u8>,
    /// O(1) owner membership map (`WatchId -> dense owner_idx`).
    owners: FxHashMap<WatchId, u32>,
}

#[derive(Debug, Clone, Copy)]
struct IntervalTreeNode {
    unique_idx: usize,
    left: u32,
    right: u32,
    /// Index into `SlotRangeArena::unique` with the maximum exclusive upper bound in this subtree.
    max_high_idx: usize,
}

#[derive(Debug)]
struct SlotRangeArena {
    unique: Vec<UniqueInterval>,
    by_bounds: FxHashMap<(Vec<u8>, Vec<u8>), usize>,
    watch_intervals: FxHashMap<WatchId, Vec<usize>>,
    live_owners: usize,
    dead_unique: usize,
    slab_bytes: usize,
    tree_nodes: Vec<IntervalTreeNode>,
    tree_root: u32,
    tree_dirty: bool,
    #[cfg(test)]
    last_nodes_visited: usize,
}

impl Default for SlotRangeArena {
    fn default() -> Self {
        Self {
            unique: Vec::new(),
            by_bounds: FxHashMap::default(),
            watch_intervals: FxHashMap::default(),
            live_owners: 0,
            dead_unique: 0,
            slab_bytes: 0,
            tree_nodes: Vec::new(),
            tree_root: u32::MAX,
            tree_dirty: false,
            #[cfg(test)]
            last_nodes_visited: 0,
        }
    }
}

fn build_interval_tree(unique: &[UniqueInterval], sorted: &[usize], nodes: &mut Vec<IntervalTreeNode>) -> (u32, usize) {
    let mid = sorted.len() / 2;
    let unique_idx = sorted[mid];
    let my_idx = u32::try_from(nodes.len()).expect("interval tree exceeds u32::MAX unique intervals");
    nodes.push(IntervalTreeNode { unique_idx, left: u32::MAX, right: u32::MAX, max_high_idx: unique_idx });
    let mut max_high_idx = unique_idx;
    if mid > 0 {
        let (l, l_max) = build_interval_tree(unique, &sorted[..mid], nodes);
        nodes[my_idx as usize].left = l;
        if cmp_upper(&unique[l_max].high, &unique[max_high_idx].high) == Ordering::Greater {
            max_high_idx = l_max;
        }
    }
    if mid + 1 < sorted.len() {
        let (r, r_max) = build_interval_tree(unique, &sorted[mid + 1..], nodes);
        nodes[my_idx as usize].right = r;
        if cmp_upper(&unique[r_max].high, &unique[max_high_idx].high) == Ordering::Greater {
            max_high_idx = r_max;
        }
    }
    nodes[my_idx as usize].max_high_idx = max_high_idx;
    (my_idx, max_high_idx)
}

impl SlotRangeArena {
    fn insert(&mut self, owner_idx: u32, watch_id: WatchId, low: &[u8], high: &[u8]) {
        let key = (low.to_vec(), high.to_vec());
        let (unique_idx, inserted_owner) = if let Some(&idx) = self.by_bounds.get(&key) {
            let inserted = self.unique[idx].owners.insert(watch_id, owner_idx).is_none();
            (idx, inserted)
        } else {
            let idx = self.unique.len();
            self.slab_bytes = self.slab_bytes.saturating_add(low.len()).saturating_add(high.len());
            let mut owners = FxHashMap::default();
            owners.insert(watch_id, owner_idx);
            self.unique.push(UniqueInterval { low: key.0.clone(), high: key.1.clone(), owners });
            self.by_bounds.insert(key, idx);
            self.tree_dirty = true;
            (idx, true)
        };
        if inserted_owner {
            self.watch_intervals.entry(watch_id).or_default().push(unique_idx);
            self.live_owners += 1;
        }
    }

    fn remove_watch(&mut self, watch_id: WatchId) {
        let Some(indices) = self.watch_intervals.remove(&watch_id) else {
            return;
        };
        for idx in indices {
            if let Some(u) = self.unique.get_mut(idx)
                && u.owners.remove(&watch_id).is_some()
            {
                self.live_owners = self.live_owners.saturating_sub(1);
                if u.owners.is_empty() && self.by_bounds.remove(&(u.low.clone(), u.high.clone())).is_some() {
                    self.dead_unique += 1;
                    self.tree_dirty = true;
                }
            }
        }
        // Compact dead unique interval slots when >= 50% are dead and at least 64 slots exist.
        if self.dead_unique >= 32 && self.dead_unique * 2 >= self.unique.len() {
            self.compact();
        }
    }

    fn compact(&mut self) {
        let mut new_unique = Vec::with_capacity(self.unique.len().saturating_sub(self.dead_unique));
        let mut new_by_bounds = FxHashMap::default();
        let mut new_watch_intervals: FxHashMap<WatchId, Vec<usize>> = FxHashMap::default();
        let mut new_slab_bytes = 0usize;
        for u in self.unique.drain(..) {
            if u.owners.is_empty() {
                continue;
            }
            let new_idx = new_unique.len();
            new_slab_bytes = new_slab_bytes.saturating_add(u.low.len()).saturating_add(u.high.len());
            new_by_bounds.insert((u.low.clone(), u.high.clone()), new_idx);
            for &wid in u.owners.keys() {
                new_watch_intervals.entry(wid).or_default().push(new_idx);
            }
            new_unique.push(u);
        }
        self.unique = new_unique;
        self.by_bounds = new_by_bounds;
        self.watch_intervals = new_watch_intervals;
        self.slab_bytes = new_slab_bytes;
        self.dead_unique = 0;
        self.tree_dirty = true;
    }

    fn ensure_tree(&mut self) {
        if !self.tree_dirty {
            return;
        }
        self.tree_dirty = false;
        self.tree_nodes.clear();
        self.tree_root = u32::MAX;
        let mut active: Vec<usize> =
            self.unique.iter().enumerate().filter_map(|(i, u)| (!u.owners.is_empty()).then_some(i)).collect();
        if active.is_empty() {
            return;
        }
        active.sort_unstable_by(|&a, &b| {
            self.unique[a]
                .low
                .cmp(&self.unique[b].low)
                .then_with(|| cmp_upper(&self.unique[a].high, &self.unique[b].high))
        });
        self.tree_nodes.reserve(active.len());
        let (root, _) = build_interval_tree(&self.unique, &active, &mut self.tree_nodes);
        self.tree_root = root;
    }

    /// Exact point stab in `O(log U + k_matched_intervals + m_matched_owners)` time:
    /// marks every live owner whose `[low, high)` contains `key`.
    fn stab_key(&mut self, key: &[u8], touched: &mut BitSet, out: &mut Vec<WatchId>) {
        #[cfg(test)]
        {
            self.last_nodes_visited = 0;
        }
        self.ensure_tree();
        if self.tree_root == u32::MAX {
            return;
        }
        let mut stack = [0u32; 64];
        let mut sp = 1usize;
        stack[0] = self.tree_root;
        while sp > 0 {
            sp -= 1;
            #[cfg(test)]
            {
                self.last_nodes_visited += 1;
            }
            let node = self.tree_nodes[stack[sp] as usize];
            let max_high = self.unique[node.max_high_idx].high.as_slice();
            if !max_high.is_empty() && key >= max_high {
                continue;
            }
            let u = &self.unique[node.unique_idx];
            let key_ge_low = key >= u.low.as_slice();
            if key_ge_low && (u.high.is_empty() || key < u.high.as_slice()) {
                for (&watch_id, &owner_idx) in &u.owners {
                    if touched.set(owner_idx) {
                        out.push(watch_id);
                    }
                }
            }
            if node.right != u32::MAX && key_ge_low {
                let r_max = self.unique[self.tree_nodes[node.right as usize].max_high_idx].high.as_slice();
                if r_max.is_empty() || key < r_max {
                    stack[sp] = node.right;
                    sp += 1;
                }
            }
            if node.left != u32::MAX {
                let l_max = self.unique[self.tree_nodes[node.left as usize].max_high_idx].high.as_slice();
                if l_max.is_empty() || key < l_max {
                    stack[sp] = node.left;
                    sp += 1;
                }
            }
        }
    }

    /// Coarse tag-range stab in `O(log U + k_matched_intervals + m_matched_owners)` time:
    /// marks every live owner whose `[low, high)` overlaps `[[tag], [tag + 1])`.
    fn stab_tag(&mut self, tag: u8, touched: &mut BitSet, out: &mut Vec<WatchId>) {
        #[cfg(test)]
        {
            self.last_nodes_visited = 0;
        }
        self.ensure_tree();
        if self.tree_root == u32::MAX {
            return;
        }
        let tag_lo = [tag];
        let tag_hi = tag.checked_add(1).map(|b| [b]);
        let mut stack = [0u32; 64];
        let mut sp = 1usize;
        stack[0] = self.tree_root;
        while sp > 0 {
            sp -= 1;
            #[cfg(test)]
            {
                self.last_nodes_visited += 1;
            }
            let node = self.tree_nodes[stack[sp] as usize];
            let max_high = self.unique[node.max_high_idx].high.as_slice();
            if !max_high.is_empty() && max_high <= tag_lo.as_slice() {
                continue;
            }
            let u = &self.unique[node.unique_idx];
            let low_before_hi = tag_hi.is_none_or(|hi| u.low.as_slice() < hi.as_slice());
            if low_before_hi && (u.high.is_empty() || u.high.as_slice() > tag_lo.as_slice()) {
                for (&watch_id, &owner_idx) in &u.owners {
                    if touched.set(owner_idx) {
                        out.push(watch_id);
                    }
                }
            }
            if node.right != u32::MAX && low_before_hi {
                let r_max = self.unique[self.tree_nodes[node.right as usize].max_high_idx].high.as_slice();
                if r_max.is_empty() || r_max > tag_lo.as_slice() {
                    stack[sp] = node.right;
                    sp += 1;
                }
            }
            if node.left != u32::MAX {
                let l_max = self.unique[self.tree_nodes[node.left as usize].max_high_idx].high.as_slice();
                if l_max.is_empty() || l_max > tag_lo.as_slice() {
                    stack[sp] = node.left;
                    sp += 1;
                }
            }
        }
    }

    /// Marks ALL live owners watching any range in this sub-DB slot (used for cross-process & multi-tag projections).
    fn stab_all(&self, touched: &mut BitSet, out: &mut Vec<WatchId>) {
        for u in &self.unique {
            for (&watch_id, &owner_idx) in &u.owners {
                if touched.set(owner_idx) {
                    out.push(watch_id);
                }
            }
        }
    }

    fn is_empty(&self) -> bool {
        self.live_owners == 0
    }

    fn live_count(&self) -> usize {
        self.live_owners
    }

    fn dead_count(&self) -> usize {
        self.dead_unique
    }

    fn slab_bytes(&self) -> usize {
        self.slab_bytes
    }
}

// ---------------------------------------------------------------------------
// Tier 1b: Sorted Top-K Boundary Watermark Index per (TypeId, FieldId)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct TopKWatchSlot {
    watch_id: WatchId,
    owner_idx: u32,
    boundary_val: CanonicalValue,
    boundary_key: EntityKey,
}

#[derive(Debug, Default)]
struct TopKWatchIndex {
    /// O(1) owner-keyed storage per direction; `asc`/`desc` sorted arrays rebuilt lazily on stab.
    asc_entries: FxHashMap<WatchId, Vec<TopKWatchSlot>>,
    desc_entries: FxHashMap<WatchId, Vec<TopKWatchSlot>>,
    /// Asc watches sorted ascending by `(boundary_val, boundary_key)`.
    /// A candidate `(v, ek)` matches suffix `asc[idx..]` where `(boundary_val, boundary_key) >= (v, ek)`.
    asc: Vec<TopKWatchSlot>,
    /// Desc watches sorted ascending by `(boundary_val, boundary_key)`.
    /// A candidate `(v, ek)` matches prefix `desc[..idx]` where `(boundary_val, boundary_key) <= (v, ek)`.
    desc: Vec<TopKWatchSlot>,
    asc_dirty: bool,
    desc_dirty: bool,
}

impl TopKWatchIndex {
    fn insert(&mut self, dir: OrderDir, slot: TopKWatchSlot) {
        match dir {
            OrderDir::Asc => {
                self.asc_entries.entry(slot.watch_id).or_default().push(slot);
                self.asc_dirty = true;
            }
            OrderDir::Desc => {
                self.desc_entries.entry(slot.watch_id).or_default().push(slot);
                self.desc_dirty = true;
            }
        }
    }

    fn remove_watch(&mut self, watch_id: WatchId) {
        if self.asc_entries.remove(&watch_id).is_some() {
            self.asc_dirty = true;
        }
        if self.desc_entries.remove(&watch_id).is_some() {
            self.desc_dirty = true;
        }
    }

    fn is_empty(&self) -> bool {
        self.asc_entries.is_empty() && self.desc_entries.is_empty()
    }

    fn ensure_sorted(&mut self) {
        if self.asc_dirty {
            self.asc.clear();
            for list in self.asc_entries.values() {
                self.asc.extend(list.iter().cloned());
            }
            self.asc.sort_unstable_by(|a, b| {
                compare_values_total(&a.boundary_val, &b.boundary_val).then_with(|| a.boundary_key.cmp(&b.boundary_key))
            });
            self.asc_dirty = false;
        }
        if self.desc_dirty {
            self.desc.clear();
            for list in self.desc_entries.values() {
                self.desc.extend(list.iter().cloned());
            }
            self.desc.sort_unstable_by(|a, b| {
                compare_values_total(&a.boundary_val, &b.boundary_val).then_with(|| a.boundary_key.cmp(&b.boundary_key))
            });
            self.desc_dirty = false;
        }
    }

    /// Binary-searches `asc` and `desc` watermarks in `O(log W + k_matched)` time!
    fn stab_candidate(&mut self, val: &CanonicalValue, key: EntityKey, touched: &mut BitSet, out: &mut Vec<WatchId>) {
        self.ensure_sorted();
        if !self.asc.is_empty() {
            let idx = self.asc.partition_point(|w| {
                compare_values_total(&w.boundary_val, val).then_with(|| w.boundary_key.cmp(&key)) == Ordering::Less
            });
            for w in &self.asc[idx..] {
                if touched.set(w.owner_idx) {
                    out.push(w.watch_id);
                }
            }
        }
        if !self.desc.is_empty() {
            let idx = self.desc.partition_point(|w| {
                compare_values_total(&w.boundary_val, val).then_with(|| w.boundary_key.cmp(&key)) != Ordering::Greater
            });
            for w in &self.desc[..idx] {
                if touched.set(w.owner_idx) {
                    out.push(w.watch_id);
                }
            }
        }
    }

    fn stab_all(&self, touched: &mut BitSet, out: &mut Vec<WatchId>) {
        for list in self.asc_entries.values() {
            for w in list {
                if touched.set(w.owner_idx) {
                    out.push(w.watch_id);
                }
            }
        }
        for list in self.desc_entries.values() {
            for w in list {
                if touched.set(w.owner_idx) {
                    out.push(w.watch_id);
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Per-watch reverse cleanup record & CommitRing record
// ---------------------------------------------------------------------------

#[derive(Debug, Default)]
struct WatchEntry {
    owner_idx: u32,
    all_entities: bool,
    entity_created: bool,
    type_scans: Vec<TypeId>,
    point_entities: Vec<(EntityKey, PointWatch)>,
    indexed_eqs: Vec<(IndexId, u64)>,
    edge_adjs: Vec<EdgeAdjWatch>,
    topk_watermarks: Vec<TopKWatermark>,
    ranges: Vec<CoalescedRange>,
}

#[derive(Debug, Clone)]
enum CommitRingPayload {
    Local(CommitDeltaSummary),
    CrossProc(CrossProcCommitSummary),
    /// Direct index tree mutation outside `execute_batch` (e.g., `set_entity_embeddings` / background drain).
    SubDbWrite {
        index_id: IndexId,
        key: Vec<u8>,
    },
}

#[derive(Debug, Clone)]
struct CommitRingEntry {
    seq: u64,
    maint_seq: u64,
    delta_count: usize,
    bytes: usize,
    payload: CommitRingPayload,
}

/// Statistics for observability and DST assertions.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct InvalidationStats {
    pub active_watches: usize,
    pub tier2_live_ranges: usize,
    pub tier2_dead_ranges: usize,
    pub tier2_slab_bytes: usize,
    pub latest_seq: u64,
    pub latest_schema_epoch: u64,
    pub latest_maint_seq: u64,
    pub ring_len: usize,
    /// Estimated heap held by the retained commits, at most [`COMMIT_RING_MAX_BYTES`].
    pub ring_bytes: usize,
}

/// Two-tier live-query invalidation index with lock-free MVCC `CommitRing` catch-up
/// and cross-process journal-backed selective invalidation driven by three exact orthogonal
/// logical clocks: `(commit_seq, schema_epoch, maint_seq)`.
#[derive(Debug, Default)]
pub struct InvalidationIndex {
    // Dense owner allocation (`owner_idx` <-> `WatchId`) for fast bitset short-circuiting.
    watches: FxHashMap<WatchId, WatchEntry>,
    next_owner_idx: u32,
    free_owner_idxs: Vec<u32>,

    // Tier 1 structural inverted maps.
    all_entities_watchers: FxHashSet<WatchId>,
    /// Watches that resolved an ID to nothing.
    creation_watchers: FxHashSet<WatchId>,
    by_type: FxHashMap<TypeId, FxHashSet<WatchId>>,
    by_point: FxHashMap<EntityKey, FxHashMap<WatchId, (u32, PointWatch)>>,
    by_indexed_eq: FxHashMap<(IndexId, u64), FxHashSet<WatchId>>,
    by_index_id: FxHashMap<IndexId, FxHashSet<WatchId>>,
    by_edge_adj: FxHashMap<EntityKey, FxHashMap<WatchId, Vec<(u32, EdgeAdjWatch)>>>,
    by_rel_kind_adj: FxHashMap<RelKindId, FxHashSet<WatchId>>,
    wildcard_rel_adj: FxHashSet<WatchId>,

    // Tier 1b sorted Top-K boundary watermarks per `(TypeId, FieldId)` for O(log W + k_matched) fanout.
    by_topk: FxHashMap<TypeId, FxHashMap<FieldId, TopKWatchIndex>>,

    // Tier 2 deduplicated interval trees per `IndexId`.
    slot_arenas: FxHashMap<IndexId, SlotRangeArena>,

    // Lock-free MVCC CommitRing (last `COMMIT_RING_CAP` entries) over three orthogonal logical clocks.
    latest_seq: u64,
    latest_schema_epoch: u64,
    latest_maint_seq: u64,
    ring_dropped_seq_up_to: u64,
    ring_dropped_maint_up_to: u64,
    ring_deltas: usize,
    ring_bytes: usize,
    ring: VecDeque<CommitRingEntry>,

    // Reusable scratch bitset for zero-alloc `stab` deduplication.
    scratch_touched: BitSet,
}

impl InvalidationIndex {
    pub fn new(initial_seq: u64, initial_schema_epoch: u64) -> Self {
        Self::new_with_maint_seq(initial_seq, initial_schema_epoch, 0)
    }

    pub fn new_with_maint_seq(initial_seq: u64, initial_schema_epoch: u64, initial_maint_seq: u64) -> Self {
        Self {
            latest_seq: initial_seq,
            latest_schema_epoch: initial_schema_epoch,
            latest_maint_seq: initial_maint_seq,
            ring_dropped_seq_up_to: initial_seq,
            ring_dropped_maint_up_to: initial_maint_seq,
            ..Default::default()
        }
    }

    pub fn stats(&self) -> InvalidationStats {
        let tier2_live_ranges = self.slot_arenas.values().map(SlotRangeArena::live_count).sum();
        let tier2_dead_ranges = self.slot_arenas.values().map(SlotRangeArena::dead_count).sum();
        let tier2_slab_bytes = self.slot_arenas.values().map(SlotRangeArena::slab_bytes).sum();
        InvalidationStats {
            active_watches: self.watches.len(),
            tier2_live_ranges,
            tier2_dead_ranges,
            tier2_slab_bytes,
            latest_seq: self.latest_seq,
            latest_schema_epoch: self.latest_schema_epoch,
            latest_maint_seq: self.latest_maint_seq,
            ring_len: self.ring.len(),
            ring_bytes: self.ring_bytes,
        }
    }

    pub fn latest_seq(&self) -> u64 {
        self.latest_seq
    }

    /// The newest `(commit_seq, maint_seq, schema_epoch)` it has heard of.
    pub fn clocks(&self) -> (u64, u64, u64) {
        (self.latest_seq, self.latest_maint_seq, self.latest_schema_epoch)
    }

    pub fn latest_schema_epoch(&self) -> u64 {
        self.latest_schema_epoch
    }

    pub fn latest_maint_seq(&self) -> u64 {
        self.latest_maint_seq
    }

    /// Removes `watch_id` from all Tier 1 and Tier 2 tables and recycles its dense `owner_idx`.
    pub fn unregister_watch(&mut self, watch_id: WatchId) -> bool {
        let Some(entry) = self.watches.remove(&watch_id) else {
            return false;
        };
        self.remove_entry_from_tables(watch_id, &entry);
        self.free_owner_idxs.push(entry.owner_idx);
        true
    }

    fn remove_entry_from_tables(&mut self, watch_id: WatchId, entry: &WatchEntry) {
        if entry.all_entities {
            self.all_entities_watchers.remove(&watch_id);
        }
        if entry.entity_created {
            self.creation_watchers.remove(&watch_id);
        }
        for &tid in &entry.type_scans {
            if let Some(set) = self.by_type.get_mut(&tid) {
                set.remove(&watch_id);
                if set.is_empty() {
                    self.by_type.remove(&tid);
                }
            }
        }
        for (ek, _) in &entry.point_entities {
            if let Some(map) = self.by_point.get_mut(ek) {
                map.remove(&watch_id);
                if map.is_empty() {
                    self.by_point.remove(ek);
                }
            }
        }
        for &(idx_id, hash) in &entry.indexed_eqs {
            if let Some(set) = self.by_indexed_eq.get_mut(&(idx_id, hash)) {
                set.remove(&watch_id);
                if set.is_empty() {
                    self.by_indexed_eq.remove(&(idx_id, hash));
                }
            }
            if let Some(set) = self.by_index_id.get_mut(&idx_id) {
                set.remove(&watch_id);
                if set.is_empty() {
                    self.by_index_id.remove(&idx_id);
                }
            }
        }
        for ea in &entry.edge_adjs {
            if let Some(map) = self.by_edge_adj.get_mut(&ea.entity) {
                map.remove(&watch_id);
                if map.is_empty() {
                    self.by_edge_adj.remove(&ea.entity);
                }
            }
            if ea.rel_kinds.is_empty() {
                self.wildcard_rel_adj.remove(&watch_id);
            } else {
                for &rk in &ea.rel_kinds {
                    if let Some(set) = self.by_rel_kind_adj.get_mut(&rk) {
                        set.remove(&watch_id);
                        if set.is_empty() {
                            self.by_rel_kind_adj.remove(&rk);
                        }
                    }
                }
            }
        }
        for wm in &entry.topk_watermarks {
            if let Some(field_map) = self.by_topk.get_mut(&wm.type_id) {
                if let Some(tk) = field_map.get_mut(&wm.field_id) {
                    tk.remove_watch(watch_id);
                    if tk.is_empty() {
                        field_map.remove(&wm.field_id);
                    }
                }
                if field_map.is_empty() {
                    self.by_topk.remove(&wm.type_id);
                }
            }
        }
        let mut touched_slots = FxHashSet::default();
        for r in &entry.ranges {
            touched_slots.insert(r.index_id);
        }
        for slot in touched_slots {
            if let Some(arena) = self.slot_arenas.get_mut(&slot) {
                arena.remove_watch(watch_id);
                if arena.is_empty() {
                    self.slot_arenas.remove(&slot);
                }
            }
        }
    }

    /// Registers (or atomically replaces) `watch_id`'s `ReadSet` collected during an MVCC snapshot read
    /// at `(read_at_seq, read_schema_epoch)` and immediately checks `CommitRing(read_at_seq + 1 ..= latest_seq)`!
    ///
    /// Returns `(stale, other_dirty)`: `stale` is `true` if `watch_id` is already stale due to
    /// concurrent commits or `CommitRing` overflow; `other_dirty` lists sibling active watches that
    /// MUST be marked dirty when `current_schema.epoch` advanced past `self.latest_schema_epoch`.
    #[must_use]
    pub fn register_after_read(
        &mut self,
        watch_id: WatchId,
        read_at_seq: u64,
        read_schema_epoch: u64,
        read_set: &ReadSet,
        current_schema: &CompiledSchema,
    ) -> (bool, Vec<WatchId>) {
        self.register_after_read_with_maint(watch_id, read_at_seq, 0, read_schema_epoch, read_set, current_schema)
    }

    /// Registers (or atomically replaces) `watch_id`'s `ReadSet` collected during an MVCC snapshot read
    /// at `(read_at_seq, read_at_maint_seq, read_schema_epoch)` and returns `(stale, other_dirty)`.
    ///
    /// Comparing maintenance writes strictly against `read_at_maint_seq` (`rec.maint_seq > read_at_maint_seq`)
    /// prevents post-maintenance watch livelock while catching every concurrent maintenance write.
    /// If `current_schema.epoch` has advanced past `self.latest_schema_epoch` (e.g. due to a
    /// cross-process `set_schema`), advances `self.latest_schema_epoch` via a full-invalidation barrier
    /// and returns all *other* active watches in `other_dirty` so callers mark them dirty while
    /// `watch_id` itself settles cleanly when `read_schema_epoch == current_schema.epoch`.
    #[must_use]
    pub fn register_after_read_with_maint(
        &mut self,
        watch_id: WatchId,
        read_at_seq: u64,
        read_at_maint_seq: u64,
        read_schema_epoch: u64,
        read_set: &ReadSet,
        current_schema: &CompiledSchema,
    ) -> (bool, Vec<WatchId>) {
        // Reuse existing owner_idx on re-registration, or allocate a fresh one.
        let owner_idx = if let Some(prev) = self.watches.remove(&watch_id) {
            let oid = prev.owner_idx;
            self.remove_entry_from_tables(watch_id, &prev);
            oid
        } else if let Some(recycled) = self.free_owner_idxs.pop() {
            recycled
        } else {
            let oid = self.next_owner_idx;
            self.next_owner_idx = self.next_owner_idx.checked_add(1).expect("watch owner_idx overflow");
            oid
        };

        let type_scans: Vec<TypeId> = read_set.type_scans.iter().copied().collect();
        let point_entities: Vec<(EntityKey, PointWatch)> =
            read_set.point_entities.iter().map(|(&k, pw)| (k, pw.clone())).collect();
        let indexed_eqs: Vec<(IndexId, u64)> = read_set.indexed_eqs.iter().copied().collect();
        let edge_adjs = read_set.coalesce_edge_adjs();
        let topk_watermarks = read_set.topk_watermarks.clone();
        let ranges = read_set.coalesce_ranges();

        if read_set.all_entities {
            self.all_entities_watchers.insert(watch_id);
        }
        if read_set.entity_created {
            self.creation_watchers.insert(watch_id);
        }
        for &tid in &type_scans {
            self.by_type.entry(tid).or_default().insert(watch_id);
        }
        for (ek, pw) in &point_entities {
            self.by_point.entry(*ek).or_default().insert(watch_id, (owner_idx, pw.clone()));
        }
        for &(idx_id, h) in &indexed_eqs {
            self.by_indexed_eq.entry((idx_id, h)).or_default().insert(watch_id);
            self.by_index_id.entry(idx_id).or_default().insert(watch_id);
        }
        for ea in &edge_adjs {
            self.by_edge_adj.entry(ea.entity).or_default().entry(watch_id).or_default().push((owner_idx, ea.clone()));
            if ea.rel_kinds.is_empty() {
                self.wildcard_rel_adj.insert(watch_id);
            } else {
                for &rk in &ea.rel_kinds {
                    self.by_rel_kind_adj.entry(rk).or_default().insert(watch_id);
                }
            }
        }
        for wm in &topk_watermarks {
            self.by_topk.entry(wm.type_id).or_default().entry(wm.field_id).or_default().insert(
                wm.dir,
                TopKWatchSlot {
                    watch_id,
                    owner_idx,
                    boundary_val: wm.boundary_val.clone(),
                    boundary_key: wm.boundary_key,
                },
            );
        }
        for r in &ranges {
            self.slot_arenas.entry(r.index_id).or_default().insert(owner_idx, watch_id, &r.low, &r.high);
        }

        let entry = WatchEntry {
            owner_idx,
            all_entities: read_set.all_entities,
            entity_created: read_set.entity_created,
            type_scans,
            point_entities,
            indexed_eqs,
            edge_adjs,
            topk_watermarks,
            ranges,
        };

        // Self-advance on cross-process schema epoch bumps so watches settle cleanly instead of spinning
        // forever, while returning all other currently registered watches to be marked dirty.
        let mut other_dirty = Vec::new();
        if current_schema.epoch > self.latest_schema_epoch {
            other_dirty = self.all_watch_ids();
            self.record_full_invalidation(read_at_seq, read_at_maint_seq, current_schema.epoch);
        }

        // Check whether any commits or maintenance writes happened AFTER `(read_at_seq, read_at_maint_seq)`
        // (or schema epoch changed).
        let stale =
            self.check_ring_staleness(&entry, read_at_seq, read_at_maint_seq, read_schema_epoch, current_schema);
        self.watches.insert(watch_id, entry);
        (stale, other_dirty)
    }

    fn check_ring_staleness(
        &self,
        entry: &WatchEntry,
        read_at_seq: u64,
        read_at_maint_seq: u64,
        read_schema_epoch: u64,
        schema: &CompiledSchema,
    ) -> bool {
        if read_schema_epoch != self.latest_schema_epoch || read_schema_epoch != schema.epoch {
            return true;
        }
        if read_at_seq >= self.latest_seq && read_at_maint_seq >= self.latest_maint_seq {
            return false;
        }
        // Fail strictly safe if `CommitRing` evicted or barrier-cleared commits/maintenance overlapping the reader!
        if read_at_seq < self.ring_dropped_seq_up_to || read_at_maint_seq < self.ring_dropped_maint_up_to {
            return true;
        }
        // Invariant: every entry in `self.ring` belongs to `self.latest_schema_epoch` and contiguously covers
        // `(ring_dropped_seq_up_to + 1 ..= latest_seq)` and `(ring_dropped_maint_up_to + 1 ..= latest_maint_seq)`.
        for rec in &self.ring {
            match &rec.payload {
                CommitRingPayload::SubDbWrite { index_id, key } => {
                    if rec.maint_seq > read_at_maint_seq && entry_matches_subdb_key(entry, *index_id, key) {
                        return true;
                    }
                }
                CommitRingPayload::Local(summary) => {
                    if rec.seq > read_at_seq && entry_matches_local_commit(entry, schema, summary) {
                        return true;
                    }
                }
                CommitRingPayload::CrossProc(cp) => {
                    if rec.seq > read_at_seq && entry_matches_cross_proc(entry, schema, cp) {
                        return true;
                    }
                }
            }
        }
        false
    }

    /// Records a fail-safe full-invalidation barrier at `(seq, maint_seq, schema_epoch)` and clears the ring so
    /// `(ring_dropped_seq_up_to == latest_seq, ring_dropped_maint_up_to == latest_maint_seq)` holds exactly.
    fn record_full_invalidation(&mut self, seq: u64, maint_seq: u64, schema_epoch: u64) {
        self.latest_seq = self.latest_seq.max(seq);
        self.latest_maint_seq = self.latest_maint_seq.max(maint_seq);
        self.latest_schema_epoch = self.latest_schema_epoch.max(schema_epoch);
        self.ring_dropped_seq_up_to = self.latest_seq;
        self.ring_dropped_maint_up_to = self.latest_maint_seq;
        self.ring_deltas = 0;
        self.ring_bytes = 0;
        self.ring.clear();
    }

    fn evict_oldest_ring_entry(&mut self) {
        if let Some(evicted) = self.ring.pop_front() {
            self.ring_deltas = self.ring_deltas.saturating_sub(evicted.delta_count);
            self.ring_bytes = self.ring_bytes.saturating_sub(evicted.bytes);
            match evicted.payload {
                CommitRingPayload::SubDbWrite { .. } => {
                    self.ring_dropped_maint_up_to = self.ring_dropped_maint_up_to.max(evicted.maint_seq);
                }
                CommitRingPayload::Local(_) | CommitRingPayload::CrossProc(_) => {
                    self.ring_dropped_seq_up_to = self.ring_dropped_seq_up_to.max(evicted.seq);
                }
            }
        }
    }

    /// Retains one commit, evicting the oldest until it fits. A commit that exceeds a limit on its
    /// own becomes a barrier: `payload` is never built, and every older reader is marked dirty.
    fn push_ring(
        &mut self,
        seq: u64,
        maint_seq: u64,
        delta_count: usize,
        bytes: usize,
        payload: impl FnOnce() -> CommitRingPayload,
    ) {
        if delta_count > COMMIT_RING_MAX_DELTAS || bytes > COMMIT_RING_MAX_BYTES {
            self.record_full_invalidation(seq, maint_seq, self.latest_schema_epoch);
            return;
        }
        self.latest_seq = self.latest_seq.max(seq);
        self.latest_maint_seq = self.latest_maint_seq.max(maint_seq);
        while !self.ring.is_empty()
            && (self.ring.len() >= COMMIT_RING_CAP
                || self.ring_deltas.saturating_add(delta_count) > COMMIT_RING_MAX_DELTAS
                || self.ring_bytes.saturating_add(bytes) > COMMIT_RING_MAX_BYTES)
        {
            self.evict_oldest_ring_entry();
        }
        self.ring_deltas = self.ring_deltas.saturating_add(delta_count);
        self.ring_bytes = self.ring_bytes.saturating_add(bytes);
        self.ring.push_back(CommitRingEntry { seq, maint_seq, delta_count, bytes, payload: payload() });
    }

    /// Processes an in-process committed `CommitDeltaSummary`, appends it to `CommitRing`,
    /// and returns the deduplicated list of invalidated `WatchId`s!
    ///
    /// Fail-safe guarantee:
    /// - If `summary.maint_seq > prev_maint` (an unseen cross-process maintenance write occurred),
    ///   `summary.seq > prev_seq + 1` (a commit gap), or `schema_epoch` changed, invalidates ALL watches!
    /// - Standalone non-query writes (like `next_counter`/`set_counter`) bump neither `commit_seq` nor
    ///   `maint_seq`, so they never trigger spurious false-positive invalidations!
    pub fn notify_commit(&mut self, schema: &CompiledSchema, summary: &CommitDeltaSummary) -> Vec<WatchId> {
        let prev_seq = self.latest_seq;
        let prev_maint = self.latest_maint_seq;
        let prev_epoch = self.latest_schema_epoch;
        let maint_gap = summary.maint_seq > prev_maint;

        if maint_gap {
            self.record_full_invalidation(summary.seq, summary.maint_seq, summary.schema_epoch);
            return self.all_watch_ids();
        }
        if summary.seq <= prev_seq {
            return Vec::new();
        }

        let schema_changed = summary.schema_epoch != prev_epoch;
        if schema_changed {
            self.record_full_invalidation(summary.seq, summary.maint_seq, summary.schema_epoch);
            return self.all_watch_ids();
        }
        let seq_gap = summary.prev_seq != prev_seq;
        if seq_gap {
            let missing_up_to = summary.prev_seq;
            self.record_full_invalidation(missing_up_to, prev_maint, summary.schema_epoch);
        }
        let delta_count = summary.entity_deltas.len().saturating_add(summary.edge_deltas.len()).max(1);
        self.push_ring(summary.seq, summary.maint_seq, delta_count, commit_heap_bytes(summary), || {
            CommitRingPayload::Local(summary.clone())
        });

        if seq_gap {
            return self.all_watch_ids();
        }
        if self.watches.is_empty() {
            return Vec::new();
        }

        let mut out = Vec::new();
        let num_owners = self.next_owner_idx as usize;
        self.scratch_touched.reset(num_owners);

        // 1. Membership: `AllEntities`, `TypeScan(type_id)` and watches on an absent ID.
        let membership = MembershipChange::of(summary);
        let all_entities = (!membership.types.is_empty()).then_some(&self.all_entities_watchers);
        let created = membership.created.then_some(&self.creation_watchers);
        let scans = self.by_type.iter().filter(|(tid, _)| membership.types.contains(**tid)).map(|(_, set)| set);
        for &wid in all_entities.into_iter().chain(created).chain(scans).flatten() {
            if let Some(we) = self.watches.get(&wid)
                && self.scratch_touched.set(we.owner_idx)
            {
                out.push(wid);
            }
        }

        // 2. `PointEntity(ek, fields)` watchers — true field-level precision!
        for delta in &summary.entity_deltas {
            if let Some(map) = self.by_point.get(&delta.key) {
                for (&wid, (owner_idx, pw)) in map {
                    if !self.scratch_touched.get(*owner_idx)
                        && pw.matches_mutation(delta.liveness_changed, &delta.changed_fields)
                        && self.scratch_touched.set(*owner_idx)
                    {
                        out.push(wid);
                    }
                }
            }
        }

        // 3. `EdgeAdj(entity, rel_kinds, dir)` watchers.
        for ed in &summary.edge_deltas {
            let (src, dst) = edge_endpoints(ed);
            if let Some(src_ek) = src
                && let Some(map) = self.by_edge_adj.get(&src_ek)
            {
                for (&wid, list) in map {
                    for (owner_idx, ea) in list {
                        if !self.scratch_touched.get(*owner_idx)
                            && ea.matches_edge(ed.kind, EdgeDir::Out)
                            && self.scratch_touched.set(*owner_idx)
                        {
                            out.push(wid);
                        }
                    }
                }
            }
            if let Some(dst_ek) = dst
                && let Some(map) = self.by_edge_adj.get(&dst_ek)
            {
                for (&wid, list) in map {
                    for (owner_idx, ea) in list {
                        if !self.scratch_touched.get(*owner_idx)
                            && ea.matches_edge(ed.kind, EdgeDir::In)
                            && self.scratch_touched.set(*owner_idx)
                        {
                            out.push(wid);
                        }
                    }
                }
            }
        }

        // 4. `TopKWatermark(type_id, field_id, dir, boundary)` watchers — O(log W + k_matched)!
        if !self.by_topk.is_empty() {
            for delta in &summary.entity_deltas {
                let Some(field_map) = self.by_topk.get_mut(&delta.type_id) else {
                    continue;
                };
                for (&field_id, tk_idx) in field_map.iter_mut() {
                    if !delta.liveness_changed && !delta.changed_fields.contains(field_id) {
                        continue;
                    }
                    for row_opt in [live_row(delta.before.as_deref()), live_row(delta.after.as_deref())] {
                        let Some(row) = row_opt else { continue };
                        let v = row.fields.get(&field_id).unwrap_or(&CanonicalValue::Null);
                        tk_idx.stab_candidate(v, delta.key, &mut self.scratch_touched, &mut out);
                    }
                }
            }
        }

        // 5. `IndexedEq(index_id, hash)` + Tier 2 `SubDbRange(slot, [low, high))` per affected index!
        for def in &schema.indexes {
            match &def.kind {
                IndexKind::Value { fields, .. } => {
                    if !summary.touched_types.contains(def.type_id) {
                        continue;
                    }
                    let is_single = fields.len() == 1;
                    for delta in &summary.entity_deltas {
                        if delta.type_id != def.type_id {
                            continue;
                        }
                        if !delta.liveness_changed && !fields.iter().any(|f| delta.changed_fields.contains(*f)) {
                            continue;
                        }
                        for row_opt in [live_row(delta.before.as_deref()), live_row(delta.after.as_deref())] {
                            let Some(row) = row_opt else { continue };
                            if is_single {
                                let v = row.fields.get(&fields[0]).unwrap_or(&CanonicalValue::Null);
                                let h = hash_canonical_value(v);
                                if let Some(set) = self.by_indexed_eq.get(&(def.id, h)) {
                                    for &wid in set {
                                        if let Some(we) = self.watches.get(&wid)
                                            && self.scratch_touched.set(we.owner_idx)
                                        {
                                            out.push(wid);
                                        }
                                    }
                                }
                            }
                            if let Some(arena) = self.slot_arenas.get_mut(&def.id) {
                                let key_bytes = value_index_stab_key(row, fields, delta.key);
                                arena.stab_key(&key_bytes, &mut self.scratch_touched, &mut out);
                            }
                        }
                    }
                }
                IndexKind::Order { field, .. } => {
                    if !summary.touched_types.contains(def.type_id) {
                        continue;
                    }
                    let Some(arena) = self.slot_arenas.get_mut(&def.id) else { continue };
                    for delta in &summary.entity_deltas {
                        if delta.type_id != def.type_id {
                            continue;
                        }
                        if !delta.liveness_changed && !delta.changed_fields.contains(*field) {
                            continue;
                        }
                        for row_opt in [live_row(delta.before.as_deref()), live_row(delta.after.as_deref())] {
                            let Some(row) = row_opt else { continue };
                            let tag = if matches!(row.fields.get(field), Some(CanonicalValue::String(_))) {
                                elmdb_projections::order::TAG_ORDER
                            } else {
                                elmdb_projections::order::TAG_MISSING
                            };
                            arena.stab_tag(tag, &mut self.scratch_touched, &mut out);
                        }
                    }
                }
                IndexKind::Text { fields } => {
                    if !summary.touched_types.contains(def.type_id) {
                        continue;
                    }
                    let Some(arena) = self.slot_arenas.get(&def.id) else { continue };
                    let touched = summary.entity_deltas.iter().any(|d| {
                        d.type_id == def.type_id
                            && (d.liveness_changed || fields.iter().any(|(f, _)| d.changed_fields.contains(*f)))
                    });
                    if touched {
                        // Cover ALL internal Text sub-DB tags (`TAG_STATS..=TAG_LENGTHS`).
                        arena.stab_all(&mut self.scratch_touched, &mut out);
                    }
                }
                IndexKind::Trigram { fields } | IndexKind::Vector { fields, .. } => {
                    if !summary.touched_types.contains(def.type_id) {
                        continue;
                    }
                    let Some(arena) = self.slot_arenas.get(&def.id) else { continue };
                    let touched = summary.entity_deltas.iter().any(|d| {
                        d.type_id == def.type_id
                            && (d.liveness_changed || fields.iter().any(|f| d.changed_fields.contains(*f)))
                    });
                    if touched {
                        // Cover ALL internal Trigram (`0x01..=0x04`) and Vector (`0x00..=0x03`) tags!
                        arena.stab_all(&mut self.scratch_touched, &mut out);
                    }
                }
                IndexKind::Rank { relations, .. } => {
                    let Some(arena) = self.slot_arenas.get(&def.id) else { continue };
                    let entity_touched =
                        summary.entity_deltas.iter().any(|d| d.type_id == def.type_id && d.liveness_changed);
                    let edge_touched =
                        summary.edge_deltas.iter().any(|e| relations.is_empty() || relations.contains(&e.kind));
                    if entity_touched || edge_touched {
                        // Cover ALL internal Rank tags (`TAG_META`, `TAG_RANK`, `TAG_ORDER`, `TAG_DIRTY`)!
                        arena.stab_all(&mut self.scratch_touched, &mut out);
                    }
                }
            }
        }

        out
    }

    /// Notifies a direct index tree write outside `execute_batch` (e.g., `set_entity_embeddings` or background vector/rank drain).
    pub fn notify_subdb_write(&mut self, seq: u64, schema_epoch: u64, index_id: IndexId, key: &[u8]) -> Vec<WatchId> {
        let last = self.latest_maint_seq;
        self.notify_subdb_writes_at_maint(seq, schema_epoch, (last, last.saturating_add(1)), &[index_id], key)
    }

    pub fn notify_subdb_write_at_maint(
        &mut self,
        seq: u64,
        schema_epoch: u64,
        maint: (u64, u64),
        index_id: IndexId,
        key: &[u8],
    ) -> Vec<WatchId> {
        self.notify_subdb_writes_at_maint(seq, schema_epoch, maint, &[index_id], key)
    }

    /// Notifies one maintenance write that touched several indexes. They share one `maint_seq`, so
    /// separate notifications would drop every index after the first as already seen.
    ///
    /// `maint` is the maintenance sequence before and after the write. If the one before is not the last that was heard
    /// of, a write was missed.
    pub fn notify_subdb_writes_at_maint(
        &mut self,
        seq: u64,
        schema_epoch: u64,
        (last_maint, maint_seq): (u64, u64),
        index_ids: &[IndexId],
        key: &[u8],
    ) -> Vec<WatchId> {
        if index_ids.is_empty() {
            return Vec::new();
        }
        let prev_seq = self.latest_seq;
        let prev_maint = self.latest_maint_seq;
        let prev_epoch = self.latest_schema_epoch;

        // Ignore stale delayed receipts already superseded by a newer catch-up, schema change, or barrier.
        if maint_seq <= prev_maint && seq <= prev_seq && schema_epoch <= prev_epoch {
            return Vec::new();
        }

        let schema_changed = schema_epoch != prev_epoch;
        let seq_gap = seq > prev_seq;
        let maint_gap = last_maint != prev_maint;

        if seq_gap || maint_gap || schema_changed {
            self.record_full_invalidation(seq, maint_seq, schema_epoch);
            return self.all_watch_ids();
        }
        let mut out = Vec::new();
        self.scratch_touched.reset(self.next_owner_idx as usize);
        for &index_id in index_ids {
            self.push_ring(seq, maint_seq, 1, key.len(), || CommitRingPayload::SubDbWrite {
                index_id,
                key: key.to_vec(),
            });
            if let Some(arena) = self.slot_arenas.get_mut(&index_id) {
                arena.stab_key(key, &mut self.scratch_touched, &mut out);
            }
        }
        out
    }

    /// Notifies a schema change (`set_schema`), invalidating all active watches cleanly.
    pub fn notify_schema_change(&mut self, seq: u64, new_schema_epoch: u64) -> Vec<WatchId> {
        self.notify_schema_change_at_maint(seq, new_schema_epoch, self.latest_maint_seq)
    }

    pub fn notify_schema_change_at_maint(&mut self, seq: u64, new_schema_epoch: u64, maint_seq: u64) -> Vec<WatchId> {
        self.record_full_invalidation(seq, maint_seq, new_schema_epoch);
        self.all_watch_ids()
    }

    /// Resets hub clocks and drops the commit ring directly to `(new_seq, new_maint, new_epoch)`
    /// after whole-database replacement, `clear()`, `reset()`, or `adopt_replacement()`, or a
    /// recovery that lost commits.
    ///
    /// Unlike `record_full_invalidation`, this assigns directly (without `.max(...)`) so lowering
    /// clocks never strands pre-existing watches or drops subsequent commits, and never invents a
    /// synthetic `maint_seq + 1` above `meta["maint_seq"]`.
    pub fn reset_clocks_for_replacement(&mut self, new_seq: u64, new_maint: u64, new_epoch: u64) -> Vec<WatchId> {
        self.latest_seq = new_seq;
        self.latest_maint_seq = new_maint;
        self.latest_schema_epoch = new_epoch;
        self.ring_dropped_seq_up_to = new_seq;
        self.ring_dropped_maint_up_to = new_maint;
        self.ring_deltas = 0;
        self.ring_bytes = 0;
        self.ring.clear();
        self.all_watch_ids()
    }

    /// Notifies a full maintenance rebuild, recording a `maint_seq`-tagged barrier so concurrent
    /// readers older than `maint_seq` rerun once and settle cleanly.
    pub fn notify_full_rebuild(&mut self, seq: u64, schema_epoch: u64) -> Vec<WatchId> {
        self.notify_full_rebuild_at_maint(seq, schema_epoch, 0)
    }

    pub fn notify_full_rebuild_at_maint(&mut self, seq: u64, schema_epoch: u64, maint_seq: u64) -> Vec<WatchId> {
        if maint_seq > 0
            && maint_seq <= self.latest_maint_seq
            && seq <= self.latest_seq
            && schema_epoch <= self.latest_schema_epoch
        {
            return Vec::new();
        }
        let effective_maint = if maint_seq > 0 { maint_seq } else { self.latest_maint_seq.saturating_add(1) };
        self.record_full_invalidation(seq, effective_maint, schema_epoch);
        self.all_watch_ids()
    }

    /// Selective cross-process catch-up via storage change journals,
    /// executed atomically against a pinned MVCC snapshot (zero TOCTOU race!)
    /// using the exact orthogonal `(commit_seq, schema_epoch, maint_seq)` clocks.
    pub fn catch_up_cross_process<S: KvStore, C: Clock>(&mut self, engine: &Engine<S, C>) -> Result<Vec<WatchId>> {
        let from_seq = self.latest_seq;
        let (schema, tip_maint, tip_seq, summaries_opt) = engine.read_cross_proc_catchup_snapshot(from_seq)?;
        Ok(self.apply_cross_process_snapshot(&schema, tip_seq, tip_maint, summaries_opt))
    }

    /// Applies a cross-process catch-up snapshot that was captured *outside* the hub mutex,
    /// reconciling safely against any concurrent local commits or catch-ups that advanced
    /// `self.latest_seq` / `self.latest_maint_seq` / `self.latest_schema_epoch` in the meantime.
    pub fn apply_cross_process_snapshot(
        &mut self,
        schema: &CompiledSchema,
        tip_seq: u64,
        tip_maint: u64,
        summaries_opt: Option<Vec<CrossProcCommitSummary>>,
    ) -> Vec<WatchId> {
        let tip_epoch = schema.epoch;

        if tip_maint > self.latest_maint_seq {
            self.record_full_invalidation(
                tip_seq.max(self.latest_seq),
                tip_maint,
                tip_epoch.max(self.latest_schema_epoch),
            );
            return self.all_watch_ids();
        }

        if tip_seq <= self.latest_seq && tip_epoch <= self.latest_schema_epoch {
            return Vec::new();
        }

        if tip_epoch < self.latest_schema_epoch {
            // Snapshot predates a newer local schema change already applied under the lock.
            return Vec::new();
        }

        let Some(summaries) = summaries_opt else {
            // > 4,096 commits elapsed cross-process: fail strictly safe!
            self.record_full_invalidation(tip_seq.max(self.latest_seq), tip_maint, tip_epoch);
            return self.all_watch_ids();
        };

        let tail: Vec<CrossProcCommitSummary> = summaries.into_iter().filter(|cp| cp.seq > self.latest_seq).collect();

        if tail.is_empty() {
            // Either `tip_seq > self.latest_seq` (missing journal entries) or `tip_epoch > self.latest_schema_epoch`:
            // fail strictly safe with a full invalidation.
            return self.notify_schema_change_at_maint(tip_seq.max(self.latest_seq), tip_epoch, tip_maint);
        }

        let mut expected_prev = self.latest_seq;
        let contiguous = tail.last().map(|cp| cp.seq) == Some(tip_seq)
            && tail.iter().all(|cp| {
                let ok = cp.prev_seq == expected_prev && cp.seq > expected_prev;
                expected_prev = cp.seq;
                ok
            });
        if !contiguous {
            // P0-2: Non-contiguous cross-process summary predecessor chain -> fail strictly safe!
            self.record_full_invalidation(tip_seq.max(self.latest_seq), tip_maint, tip_epoch);
            return self.all_watch_ids();
        }

        let mut all_dirty: FxHashSet<WatchId> = FxHashSet::default();
        for cp in tail {
            let dirty = self.apply_cross_proc_summary_at_maint(schema, &cp, tip_maint);
            all_dirty.extend(dirty);
        }
        // If `tip_epoch` advanced (e.g. schema change didn't emit a data commit summary), fail safe!
        if tip_epoch > self.latest_schema_epoch {
            all_dirty.extend(self.notify_schema_change_at_maint(tip_seq.max(self.latest_seq), tip_epoch, tip_maint));
        }
        all_dirty.into_iter().collect()
    }

    /// Applies one `CrossProcCommitSummary` selectively (public for deterministic unit testing).
    pub fn apply_cross_proc_summary(&mut self, schema: &CompiledSchema, cp: &CrossProcCommitSummary) -> Vec<WatchId> {
        self.apply_cross_proc_summary_at_maint(schema, cp, self.latest_maint_seq)
    }

    fn apply_cross_proc_summary_at_maint(
        &mut self,
        schema: &CompiledSchema,
        cp: &CrossProcCommitSummary,
        maint_seq: u64,
    ) -> Vec<WatchId> {
        if cp.schema_epoch != self.latest_schema_epoch {
            self.record_full_invalidation(cp.seq, maint_seq, cp.schema_epoch);
            return self.all_watch_ids();
        }
        let delta_count = cp.touched_entities.as_ref().map_or(1, Vec::len).max(1);
        // Type, relation and entity IDs only: no row travels in a cross-process summary.
        let bytes = (cp.touched_types.len() + cp.touched_rel_kinds.len() + delta_count) * size_of::<EntityKey>();
        self.push_ring(cp.seq, maint_seq, delta_count, bytes, || CommitRingPayload::CrossProc(cp.clone()));
        if self.watches.is_empty() {
            return Vec::new();
        }

        let mut out = Vec::new();
        self.scratch_touched.reset(self.next_owner_idx as usize);

        // 1. AllEntities and absent-ID watchers. The journal does not say which entities were
        //    created or removed, so any write counts here, and any write to the type below.
        if !cp.touched_types.is_empty() || !cp.touched_rel_kinds.is_empty() {
            for &wid in self.all_entities_watchers.iter().chain(&self.creation_watchers) {
                if let Some(we) = self.watches.get(&wid)
                    && self.scratch_touched.set(we.owner_idx)
                {
                    out.push(wid);
                }
            }
        }

        // 2. Type-level invalidations: TypeScan, TopKWatermark, IndexedEq on type's indexes, and Tier 2 SubDbRange on type's indexes.
        for &tid in &cp.touched_types {
            if let Some(set) = self.by_type.get(&tid) {
                for &wid in set {
                    if let Some(we) = self.watches.get(&wid)
                        && self.scratch_touched.set(we.owner_idx)
                    {
                        out.push(wid);
                    }
                }
            }
            if let Some(field_map) = self.by_topk.get(&tid) {
                for tk in field_map.values() {
                    tk.stab_all(&mut self.scratch_touched, &mut out);
                }
            }
            for def in &schema.indexes {
                if def.type_id != tid {
                    continue;
                }
                if let Some(set) = self.by_index_id.get(&def.id) {
                    for &wid in set {
                        if let Some(we) = self.watches.get(&wid)
                            && self.scratch_touched.set(we.owner_idx)
                        {
                            out.push(wid);
                        }
                    }
                }
                if let Some(arena) = self.slot_arenas.get(&def.id) {
                    arena.stab_all(&mut self.scratch_touched, &mut out);
                }
            }
        }

        // 3. PointEntity invalidations: exact when `<= 64` entities touched, safe fallback when `None`!
        match &cp.touched_entities {
            Some(keys) => {
                for ek in keys {
                    if let Some(map) = self.by_point.get(ek) {
                        for (&wid, (owner_idx, _)) in map {
                            if self.scratch_touched.set(*owner_idx) {
                                out.push(wid);
                            }
                        }
                    }
                }
            }
            None => {
                // Overflowed 64-entity summary cap -> fail strictly safe for all PointEntity watches!
                for map in self.by_point.values() {
                    for (&wid, (owner_idx, _)) in map {
                        if self.scratch_touched.set(*owner_idx) {
                            out.push(wid);
                        }
                    }
                }
            }
        }

        // 4. Relation-kind invalidations: EdgeAdj watchers & Rank indexes!
        if !cp.touched_rel_kinds.is_empty() {
            for &wid in &self.wildcard_rel_adj {
                if let Some(we) = self.watches.get(&wid)
                    && self.scratch_touched.set(we.owner_idx)
                {
                    out.push(wid);
                }
            }
            for &rk in &cp.touched_rel_kinds {
                if let Some(set) = self.by_rel_kind_adj.get(&rk) {
                    for &wid in set {
                        if let Some(we) = self.watches.get(&wid)
                            && self.scratch_touched.set(we.owner_idx)
                        {
                            out.push(wid);
                        }
                    }
                }
            }
            for def in &schema.indexes {
                if let IndexKind::Rank { relations, .. } = &def.kind
                    && (relations.is_empty() || cp.touched_rel_kinds.iter().any(|rk| relations.contains(rk)))
                    && let Some(arena) = self.slot_arenas.get(&def.id)
                {
                    arena.stab_all(&mut self.scratch_touched, &mut out);
                }
            }
        }

        out
    }

    pub fn clear_all_watches(&mut self) {
        self.watches.clear();
        self.all_entities_watchers.clear();
        self.creation_watchers.clear();
        self.by_type.clear();
        self.by_point.clear();
        self.by_indexed_eq.clear();
        self.by_index_id.clear();
        self.by_edge_adj.clear();
        self.by_rel_kind_adj.clear();
        self.wildcard_rel_adj.clear();
        self.by_topk.clear();
        self.slot_arenas.clear();
        self.free_owner_idxs.clear();
        self.next_owner_idx = 0;
    }

    fn all_watch_ids(&self) -> Vec<WatchId> {
        self.watches.keys().copied().collect()
    }
}

// ---------------------------------------------------------------------------
// Helpers shared by live `notify_commit` and `CommitRing` catch-up replay
// ---------------------------------------------------------------------------

/// The part of a commit that a scan depends on: which entities exist and are live. Every field or
/// edge that a query reads during a scan has its own dependency on that entity.
struct MembershipChange {
    /// Types with an entity created, destroyed, trashed or restored.
    types: TypeMask,
    created: bool,
}

impl MembershipChange {
    fn of(summary: &CommitDeltaSummary) -> Self {
        // A summary that cannot name its types cannot rule out a creation either.
        if summary.touched_types.is_all() {
            return Self { types: summary.touched_types.clone(), created: true };
        }
        let mut change = Self { types: TypeMask::empty(), created: false };
        for delta in &summary.entity_deltas {
            let created = delta.before.is_none();
            if delta.liveness_changed || created || delta.after.is_none() {
                change.types.insert(delta.type_id);
                change.created |= created;
            }
        }
        change
    }
}

/// Estimates the heap a cloned summary owns. Map nodes are approximated by their entry size.
fn commit_heap_bytes(summary: &CommitDeltaSummary) -> usize {
    let row_bytes = |row: &Option<Arc<PackedRow>>| {
        row.as_ref().map_or(0, |r| {
            r.header.ext_id.len()
                + r.fields.values().map(|v| size_of::<CanonicalValue>() + value_payload_bytes(v)).sum::<usize>()
                + r.extra
                    .iter()
                    // mutant-skip: replace \+ with \* in commit_heap_bytes
                    // Only an estimate, to keep the memory of all commits within a budget.
                    .map(|(k, v)| size_of::<(String, CanonicalValue)>() + k.len() + value_payload_bytes(v))
                    .sum::<usize>()
        })
    };
    let edge_bytes =
        |edge: &Option<PackedEdge>| edge.as_ref().and_then(|e| e.info.as_ref()).map_or(0, value_payload_bytes);
    let entities: usize = summary
        .entity_deltas
        .iter()
        .map(|d| size_of::<EntityDelta>() + row_bytes(&d.before) + row_bytes(&d.after))
        .sum();
    let edges: usize =
        summary.edge_deltas.iter().map(|d| size_of::<EdgeDelta>() + edge_bytes(&d.before) + edge_bytes(&d.after)).sum();
    entities + edges
}

#[inline]
fn live_row(row: Option<&PackedRow>) -> Option<&PackedRow> {
    row.filter(|r| !r.header.is_trashed())
}

#[inline]
fn edge_endpoints(ed: &EdgeDelta) -> (Option<EntityKey>, Option<EntityKey>) {
    if let Some(ref e) = ed.after {
        (Some(e.src), Some(e.dst))
    } else if let Some(ref e) = ed.before {
        (Some(e.src), Some(e.dst))
    } else {
        (None, None)
    }
}

/// Computes the exact byte key written by `value::apply_delta` for `row` in a Value index sub-DB.
fn value_index_stab_key(row: &PackedRow, fields: &[elmdb_engine::FieldId], ek: EntityKey) -> Vec<u8> {
    let enc = value::encode_row_values(row, fields);
    value::main_entity_key(&enc.payload, ek)
}

fn range_contains_key(r: &CoalescedRange, key: &[u8]) -> bool {
    key >= r.low.as_slice() && (r.high.is_empty() || key < r.high.as_slice())
}

fn range_overlaps_tag(r: &CoalescedRange, tag: u8) -> bool {
    if let Some(hi_b) = tag.checked_add(1)
        && r.low.as_slice() >= [hi_b].as_slice()
    {
        return false;
    }
    if !r.high.is_empty() && r.high.as_slice() <= [tag].as_slice() {
        return false;
    }
    true
}

fn entry_matches_subdb_key(entry: &WatchEntry, index_id: IndexId, key: &[u8]) -> bool {
    entry.ranges.iter().any(|r| r.index_id == index_id && range_contains_key(r, key))
}

fn entry_matches_local_commit(entry: &WatchEntry, schema: &CompiledSchema, summary: &CommitDeltaSummary) -> bool {
    if entry.all_entities || entry.entity_created || !entry.type_scans.is_empty() {
        let membership = MembershipChange::of(summary);
        if (entry.all_entities && !membership.types.is_empty())
            || (entry.entity_created && membership.created)
            || entry.type_scans.iter().any(|tid| membership.types.contains(*tid))
        {
            return true;
        }
    }
    for delta in &summary.entity_deltas {
        if entry
            .point_entities
            .iter()
            .any(|(ek, pw)| *ek == delta.key && pw.matches_mutation(delta.liveness_changed, &delta.changed_fields))
        {
            return true;
        }
    }
    for ed in &summary.edge_deltas {
        let (src, dst) = edge_endpoints(ed);
        if entry.edge_adjs.iter().any(|ea| {
            (src == Some(ea.entity) && ea.matches_edge(ed.kind, EdgeDir::Out))
                || (dst == Some(ea.entity) && ea.matches_edge(ed.kind, EdgeDir::In))
        }) {
            return true;
        }
    }
    for wm in &entry.topk_watermarks {
        if !summary.touched_types.contains(wm.type_id) {
            continue;
        }
        for delta in &summary.entity_deltas {
            if delta.type_id != wm.type_id {
                continue;
            }
            if !delta.liveness_changed && !delta.changed_fields.contains(wm.field_id) {
                continue;
            }
            for row_opt in [live_row(delta.before.as_deref()), live_row(delta.after.as_deref())] {
                let Some(row) = row_opt else { continue };
                let v = row.fields.get(&wm.field_id).unwrap_or(&CanonicalValue::Null);
                if wm.matches_candidate(v, delta.key) {
                    return true;
                }
            }
        }
    }
    for def in &schema.indexes {
        match &def.kind {
            IndexKind::Value { fields, .. } => {
                if !summary.touched_types.contains(def.type_id) {
                    continue;
                }
                let is_single = fields.len() == 1;
                for delta in &summary.entity_deltas {
                    if delta.type_id != def.type_id {
                        continue;
                    }
                    if !delta.liveness_changed && !fields.iter().any(|f| delta.changed_fields.contains(*f)) {
                        continue;
                    }
                    for row_opt in [live_row(delta.before.as_deref()), live_row(delta.after.as_deref())] {
                        let Some(row) = row_opt else { continue };
                        if is_single {
                            let v = row.fields.get(&fields[0]).unwrap_or(&CanonicalValue::Null);
                            let h = hash_canonical_value(v);
                            if entry.indexed_eqs.contains(&(def.id, h)) {
                                return true;
                            }
                        }
                        let kb = value_index_stab_key(row, fields, delta.key);
                        if entry.ranges.iter().any(|r| r.index_id == def.id && range_contains_key(r, &kb)) {
                            return true;
                        }
                    }
                }
            }
            IndexKind::Order { field, .. } => {
                if !summary.touched_types.contains(def.type_id) {
                    continue;
                }
                for delta in &summary.entity_deltas {
                    if delta.type_id != def.type_id {
                        continue;
                    }
                    if !delta.liveness_changed && !delta.changed_fields.contains(*field) {
                        continue;
                    }
                    for row_opt in [live_row(delta.before.as_deref()), live_row(delta.after.as_deref())] {
                        let Some(row) = row_opt else { continue };
                        let tag =
                            if matches!(row.fields.get(field), Some(CanonicalValue::String(_))) { 0x01 } else { 0x02 };
                        if entry.ranges.iter().any(|r| r.index_id == def.id && range_overlaps_tag(r, tag)) {
                            return true;
                        }
                    }
                }
            }
            IndexKind::Text { fields } => {
                if summary.touched_types.contains(def.type_id)
                    && summary.entity_deltas.iter().any(|d| {
                        d.type_id == def.type_id
                            && (d.liveness_changed || fields.iter().any(|(f, _)| d.changed_fields.contains(*f)))
                    })
                    && entry.ranges.iter().any(|r| r.index_id == def.id)
                {
                    return true;
                }
            }
            IndexKind::Trigram { fields } | IndexKind::Vector { fields, .. } => {
                if summary.touched_types.contains(def.type_id)
                    && summary.entity_deltas.iter().any(|d| {
                        d.type_id == def.type_id
                            && (d.liveness_changed || fields.iter().any(|f| d.changed_fields.contains(*f)))
                    })
                    && entry.ranges.iter().any(|r| r.index_id == def.id)
                {
                    return true;
                }
            }
            IndexKind::Rank { relations, .. } => {
                let touched = summary.entity_deltas.iter().any(|d| d.type_id == def.type_id && d.liveness_changed)
                    || summary.edge_deltas.iter().any(|e| relations.is_empty() || relations.contains(&e.kind));
                if touched && entry.ranges.iter().any(|r| r.index_id == def.id) {
                    return true;
                }
            }
        }
    }
    false
}

fn entry_matches_cross_proc(entry: &WatchEntry, schema: &CompiledSchema, cp: &CrossProcCommitSummary) -> bool {
    if (entry.all_entities || entry.entity_created)
        && (!cp.touched_types.is_empty() || !cp.touched_rel_kinds.is_empty())
    {
        return true;
    }
    if entry.type_scans.iter().any(|tid| cp.touched_types.contains(tid)) {
        return true;
    }
    if entry.topk_watermarks.iter().any(|wm| cp.touched_types.contains(&wm.type_id)) {
        return true;
    }
    match &cp.touched_entities {
        Some(keys) => {
            if entry.point_entities.iter().any(|(ek, _)| keys.contains(ek)) {
                return true;
            }
        }
        None => {
            if !entry.point_entities.is_empty() {
                return true;
            }
        }
    }
    if !cp.touched_rel_kinds.is_empty()
        && entry
            .edge_adjs
            .iter()
            .any(|ea| ea.rel_kinds.is_empty() || cp.touched_rel_kinds.iter().any(|rk| ea.rel_kinds.contains(rk)))
    {
        return true;
    }
    for def in &schema.indexes {
        let type_hit = cp.touched_types.contains(&def.type_id);
        let rank_hit = matches!(&def.kind, IndexKind::Rank { relations, .. } if !cp.touched_rel_kinds.is_empty() && (relations.is_empty() || cp.touched_rel_kinds.iter().any(|rk| relations.contains(rk))));
        if type_hit || rank_hit {
            if entry.indexed_eqs.iter().any(|(id, _)| *id == def.id) {
                return true;
            }
            if entry.ranges.iter().any(|r| r.index_id == def.id) {
                return true;
            }
        }
    }
    false
}

#[cfg(test)]
mod ring_budget_tests {
    use elmdb_engine::{FieldMask, RawSchema, RelKey, RowHeader, TypeMask};
    use elmdb_query::QueryReadRecorder;

    use super::*;

    fn empty_schema() -> CompiledSchema {
        CompiledSchema::compile(&RawSchema::default(), None).unwrap().0
    }

    fn commit_with_deltas(seq: u64, schema_epoch: u64, entities: usize, edges: usize) -> CommitDeltaSummary {
        let entity_deltas = (0..entities)
            .map(|i| EntityDelta {
                key: EntityKey((seq << 16) + i as u64 + 1),
                type_id: TypeId(0),
                before: None,
                after: None,
                changed_fields: FieldMask::default(),
                liveness_changed: true,
            })
            .collect();
        let edge_deltas = (0..edges)
            .map(|i| EdgeDelta {
                key: RelKey((seq << 16) + i as u64 + 1),
                kind: RelKindId(0),
                before: None,
                after: Some(PackedEdge {
                    key: RelKey((seq << 16) + i as u64 + 1),
                    kind: RelKindId(0),
                    src: EntityKey((seq << 16) + i as u64 + 1),
                    dst: EntityKey((seq << 16) + i as u64 + 2),
                    weight: 1.0,
                    created_at_ms: 0,
                    info: None,
                }),
            })
            .collect();
        CommitDeltaSummary {
            seq,
            prev_seq: seq.saturating_sub(1),
            maint_seq: 0,
            schema_epoch,
            touched_types: TypeMask::default(),
            touched_rel_kinds: Vec::new(),
            entity_deltas,
            edge_deltas,
        }
    }

    #[test]
    fn commit_ring_evicts_oldest_entries_when_delta_budget_is_exceeded() {
        let schema = empty_schema();
        let epoch = schema.epoch;
        let mut idx = InvalidationIndex::new(0, epoch);

        // Two half-budget commits fill the exact COMMIT_RING_MAX_DELTAS budget without eviction.
        let half = COMMIT_RING_MAX_DELTAS / 2;
        idx.notify_commit(&schema, &commit_with_deltas(1, epoch, half - 28, 28));
        idx.notify_commit(&schema, &commit_with_deltas(2, epoch, half - 28, 28));
        assert_eq!(idx.stats().ring_len, 2);
        assert_eq!(idx.ring_deltas, COMMIT_RING_MAX_DELTAS);
        assert_eq!(idx.ring_dropped_seq_up_to, 0);

        // A third 10-delta commit must evict commit 1 so ring_deltas <= COMMIT_RING_MAX_DELTAS.
        idx.notify_commit(&schema, &commit_with_deltas(3, epoch, 10, 0));
        assert_eq!(idx.stats().ring_len, 2);
        assert_eq!(idx.ring_deltas, half + 10);
        assert_eq!(idx.ring_dropped_seq_up_to, 1);

        // A reader pinned at seq 0 (< ring_dropped_seq_up_to=1) must fail-safely catch up as dirty.
        let mut rs = ReadSet::default();
        rs.record_point_entity(EntityKey(9_999_999), &FieldMask::default());
        let (dirty_old, _) = idx.register_after_read(WatchId(1), 0, epoch, &rs, &schema);
        assert!(dirty_old, "reader older than evicted ring entry must fail-safely mark dirty");

        // A reader pinned at seq 2 (still covered by commit 3 in ring, which didn't touch key 9_999_999) stays clean.
        let (dirty_new, _) = idx.register_after_read(WatchId(2), 2, epoch, &rs, &schema);
        assert!(!dirty_new, "reader covered by remaining ring entries must stay clean");

        // Single commit at the exact COMMIT_RING_MAX_DELTAS boundary is retained (kills `>` -> `>=`).
        idx.notify_commit(&schema, &commit_with_deltas(4, epoch, COMMIT_RING_MAX_DELTAS, 0));
        assert_eq!(idx.stats().ring_len, 1);
        assert_eq!(idx.ring_deltas, COMMIT_RING_MAX_DELTAS);
        assert_eq!(idx.ring_dropped_seq_up_to, 3);
    }

    /// One patch of a row whose text field holds `len` bytes before and after the commit.
    fn patch_of_long_text(seq: u64, schema_epoch: u64, len: usize) -> CommitDeltaSummary {
        let row = || {
            Some(Arc::new(PackedRow {
                header: RowHeader::new(TypeId(0), 1, "m".into(), seq, 0, 0, 0),
                fields: [(FieldId(0), CanonicalValue::String("x".repeat(len)))].into(),
                extra: Default::default(),
            }))
        };
        let mut summary = commit_with_deltas(seq, schema_epoch, 1, 0);
        let delta = &mut summary.entity_deltas[0];
        (delta.before, delta.after, delta.liveness_changed) = (row(), row(), false);
        summary
    }

    #[test]
    fn commit_ring_bounds_retained_bytes_when_long_text_is_streamed() {
        let schema = empty_schema();
        let epoch = schema.epoch;
        let mut idx = InvalidationIndex::new(0, epoch);
        let len = 100_000;
        for seq in 1..=COMMIT_RING_CAP as u64 {
            idx.notify_commit(&schema, &patch_of_long_text(seq, epoch, len));
            let stats = idx.stats();
            assert!(stats.ring_bytes <= COMMIT_RING_MAX_BYTES, "commit {seq} retains {} bytes", stats.ring_bytes);
        }
        let stats = idx.stats();
        assert_eq!(stats.ring_len, COMMIT_RING_MAX_BYTES / (2 * len + 200), "the window should stay as long as it can");
        assert_eq!(idx.ring_dropped_seq_up_to, COMMIT_RING_CAP as u64 - stats.ring_len as u64);

        // Readers the window still covers are matched exactly, older ones are marked dirty.
        let mut rs = ReadSet::default();
        rs.record_point_entity(EntityKey(9_999_999), &FieldMask::default());
        let covered = idx.ring_dropped_seq_up_to;
        assert!(!idx.register_after_read(WatchId(1), covered, epoch, &rs, &schema).0);
        assert!(idx.register_after_read(WatchId(2), covered - 1, epoch, &rs, &schema).0);

        idx.reset_clocks_for_replacement(0, 0, epoch);
        assert_eq!((idx.stats().ring_len, idx.stats().ring_bytes), (0, 0));
    }

    #[test]
    fn commit_larger_than_the_ring_is_a_barrier_and_leaves_unrelated_watches_clean() {
        let schema = empty_schema();
        let epoch = schema.epoch;
        let mut idx = InvalidationIndex::new(0, epoch);
        let mut rs = ReadSet::default();
        rs.record_point_entity(EntityKey(42_000_000), &FieldMask::default());
        assert!(!idx.register_after_read(WatchId(1), 0, epoch, &rs, &schema).0);
        idx.notify_commit(&schema, &commit_with_deltas(1, epoch, 5, 0));

        let dirty = idx.notify_commit(&schema, &patch_of_long_text(2, epoch, COMMIT_RING_MAX_BYTES / 2));
        assert!(dirty.is_empty(), "a registered watch is matched against the commit itself");
        assert_eq!((idx.stats().ring_len, idx.stats().ring_bytes), (0, 0));
        assert!(idx.register_after_read(WatchId(2), 1, epoch, &rs, &schema).0, "a reader before it must rerun");
        assert!(!idx.register_after_read(WatchId(2), 2, epoch, &rs, &schema).0, "a reader after it is current");
    }

    #[test]
    fn commit_ring_enforces_entry_cap_and_subdb_eviction() {
        let schema = empty_schema();
        let epoch = schema.epoch;
        let mut idx = InvalidationIndex::new(0, epoch);

        // First entry is a SubDbWrite (maint_seq = 1), followed by COMMIT_RING_CAP - 1 single-delta commits.
        idx.notify_subdb_write_at_maint(0, epoch, (0, 1), IndexId(7), b"k1");
        for seq in 1..(COMMIT_RING_CAP as u64) {
            idx.notify_commit(&schema, &commit_with_deltas(seq, epoch, 1, 0));
        }
        assert_eq!(idx.stats().ring_len, COMMIT_RING_CAP);
        assert_eq!(idx.ring_dropped_maint_up_to, 0);
        assert_eq!(idx.ring_dropped_seq_up_to, 0);

        // One more commit hits COMMIT_RING_CAP and evicts the oldest entry (SubDbWrite at maint_seq=1).
        idx.notify_commit(&schema, &commit_with_deltas(COMMIT_RING_CAP as u64, epoch, 1, 0));
        assert_eq!(idx.stats().ring_len, COMMIT_RING_CAP);
        assert_eq!(idx.ring_dropped_maint_up_to, 1);
        assert_eq!(idx.ring_dropped_seq_up_to, 0);

        // Next commit evicts commit seq=1, advancing ring_dropped_seq_up_to to 1 without moving maint barrier.
        idx.notify_commit(&schema, &commit_with_deltas(COMMIT_RING_CAP as u64 + 1, epoch, 1, 0));
        assert_eq!(idx.stats().ring_len, COMMIT_RING_CAP);
        assert_eq!(idx.ring_dropped_maint_up_to, 1);
        assert_eq!(idx.ring_dropped_seq_up_to, 1);
    }

    #[test]
    fn oversized_commit_skips_ring_retention_and_advances_barrier_without_false_invalidation() {
        let schema = empty_schema();
        let epoch = schema.epoch;
        let mut idx = InvalidationIndex::new(0, epoch);

        // Register a point watch on an unrelated key before the oversized commit.
        let mut rs = ReadSet::default();
        rs.record_point_entity(EntityKey(42_000_000), &FieldMask::default());
        assert!(!idx.register_after_read(WatchId(1), 0, epoch, &rs, &schema).0);

        // Seed one small commit first so the ring is non-empty.
        idx.notify_commit(&schema, &commit_with_deltas(1, epoch, 5, 0));
        assert_eq!(idx.stats().ring_len, 1);

        // Oversized commit (> COMMIT_RING_MAX_DELTAS) must clear ring without false-invalidating WatchId(1).
        let invalidated = idx.notify_commit(&schema, &commit_with_deltas(2, epoch, COMMIT_RING_MAX_DELTAS + 1, 0));
        assert!(invalidated.is_empty(), "active unrelated watch must not be falsely invalidated");
        assert_eq!(idx.stats().ring_len, 0);
        assert_eq!(idx.ring_deltas, 0);
        assert_eq!(idx.ring_dropped_seq_up_to, 2);

        // An in-flight reader pinned at seq 1 (< 2) must fail-safely mark dirty.
        let (dirty, _) = idx.register_after_read(WatchId(2), 1, epoch, &rs, &schema);
        assert!(dirty, "in-flight reader before oversized commit must fail-safely mark dirty");
    }

    #[test]
    fn scans_and_absent_ids_depend_on_membership_in_live_and_replayed_commits() {
        let schema = empty_schema();
        let epoch = schema.epoch;
        let row = || patch_of_long_text(1, epoch, 1).entity_deltas.remove(0).after;
        let commit = |before, after, liveness_changed, ty| {
            let mut summary = commit_with_deltas(1, epoch, 1, 1);
            summary.touched_types.insert(TypeId(ty));
            let delta = &mut summary.entity_deltas[0];
            (delta.before, delta.after, delta.type_id) = (before, after, TypeId(ty));
            delta.liveness_changed = liveness_changed;
            delta.changed_fields.insert(FieldId(0));
            summary
        };
        let mut reads = [ReadSet::new(), ReadSet::new(), ReadSet::new()];
        reads[0].record_type_scan(TypeId(1));
        reads[1].record_all_entities();
        reads[2].record_absent_id();

        // Expected matches for a scan of type 1, a scan of all types and an absent ID.
        for (what, summary, expected) in [
            ("create", commit(None, row(), true, 1), [true, true, true]),
            ("create in another type", commit(None, row(), true, 2), [false, true, true]),
            ("trash or restore", commit(row(), row(), true, 1), [true, true, false]),
            ("destroy", commit(row(), None, true, 1), [true, true, false]),
            // The rows alone say as much.
            ("create, with liveness unmarked", commit(None, row(), false, 1), [true, true, true]),
            ("destroy, with liveness unmarked", commit(row(), None, false, 1), [true, true, false]),
            ("write a field and link", commit(row(), row(), false, 1), [false, false, false]),
        ] {
            for (read, expected) in reads.iter().zip(expected) {
                let mut live = InvalidationIndex::new(0, epoch);
                assert!(!live.register_after_read(WatchId(1), 0, epoch, read, &schema).0);
                assert_eq!(!live.notify_commit(&schema, &summary).is_empty(), expected, "live: {what}");

                let mut replay = InvalidationIndex::new(0, epoch);
                replay.notify_commit(&schema, &summary);
                assert_eq!(
                    replay.register_after_read(WatchId(1), 0, epoch, read, &schema).0,
                    expected,
                    "replay: {what}"
                );

                // The journal names types, not membership, so another process may only over-report.
                let cp = CrossProcCommitSummary {
                    seq: 1,
                    prev_seq: 0,
                    schema_epoch: epoch,
                    touched_types: summary.touched_types.specific_ids().unwrap(),
                    touched_rel_kinds: Vec::new(),
                    touched_entities: Some(vec![summary.entity_deltas[0].key]),
                };
                let mut other = InvalidationIndex::new(0, epoch);
                assert!(!other.register_after_read(WatchId(1), 0, epoch, read, &schema).0);
                let live = !other.apply_cross_proc_summary(&schema, &cp).is_empty();
                let replayed = other.register_after_read(WatchId(1), 0, epoch, read, &schema).0;
                assert!(live >= expected && replayed == live, "cross-process: {what}");
            }
        }

        // Unregistering leaves no entry behind.
        let mut idx = InvalidationIndex::new(0, epoch);
        assert!(!idx.register_after_read(WatchId(1), 0, epoch, &reads[2], &schema).0);
        assert!(idx.unregister_watch(WatchId(1)));
        assert!(idx.creation_watchers.is_empty());
    }

    #[test]
    fn a_commit_elsewhere_that_only_changed_links_wakes_watches_on_all_entities_and_missing_ids() {
        let schema = empty_schema();
        let epoch = schema.epoch;
        let summary = |touched_rel_kinds| CrossProcCommitSummary {
            seq: 1,
            prev_seq: 0,
            schema_epoch: epoch,
            touched_types: vec![],
            touched_rel_kinds,
            touched_entities: None,
        };
        let mut all = ReadSet::new();
        all.record_all_entities();
        let mut missing = ReadSet::new();
        missing.record_absent_id();
        let reads = [(WatchId(1), &all), (WatchId(2), &missing)];

        // The journal does not say what a commit created, so every one that wrote something counts.
        for (touched, stale) in [(vec![RelKindId(1)], true), (vec![], false)] {
            let mut live = InvalidationIndex::new(0, epoch);
            for (id, read) in reads {
                assert!(!live.register_after_read(id, 0, epoch, read, &schema).0);
            }
            let mut woken = live.apply_cross_proc_summary(&schema, &summary(touched.clone()));
            woken.sort_unstable();
            assert_eq!(woken, if stale { vec![WatchId(1), WatchId(2)] } else { vec![] });

            // The same for reads that started before the commit and are registered after it.
            let mut late = InvalidationIndex::new(0, epoch);
            assert!(late.apply_cross_proc_summary(&schema, &summary(touched)).is_empty());
            for (id, read) in reads {
                assert_eq!(late.register_after_read(id, 0, epoch, read, &schema).0, stale, "{id:?}");
            }
        }
    }

    #[test]
    fn cross_proc_summary_accounts_for_touched_entities_and_oversized_barrier() {
        let schema = empty_schema();
        let epoch = schema.epoch;
        let mut idx = InvalidationIndex::new(0, epoch);
        let cp = CrossProcCommitSummary {
            seq: 1,
            prev_seq: 0,
            schema_epoch: epoch,
            touched_types: vec![],
            touched_rel_kinds: vec![],
            touched_entities: Some(vec![EntityKey(1), EntityKey(2), EntityKey(3)]),
        };
        idx.apply_cross_proc_summary(&schema, &cp);
        assert_eq!(idx.ring_deltas, 3);
        assert_eq!(idx.stats().ring_len, 1);

        let cp_empty = CrossProcCommitSummary {
            seq: 2,
            prev_seq: 1,
            schema_epoch: epoch,
            touched_types: vec![],
            touched_rel_kinds: vec![],
            touched_entities: Some(vec![]),
        };
        idx.apply_cross_proc_summary(&schema, &cp_empty);
        assert_eq!(idx.ring_deltas, 4);

        let cp_none = CrossProcCommitSummary {
            seq: 3,
            prev_seq: 2,
            schema_epoch: epoch,
            touched_types: vec![],
            touched_rel_kinds: vec![],
            touched_entities: None,
        };
        idx.apply_cross_proc_summary(&schema, &cp_none);
        assert_eq!(idx.ring_deltas, 5);

        // Exact boundary cross-proc summary is retained (kills `>` -> `>=`).
        let cp_exact = CrossProcCommitSummary {
            seq: 4,
            prev_seq: 3,
            schema_epoch: epoch,
            touched_types: vec![],
            touched_rel_kinds: vec![],
            touched_entities: Some((0..COMMIT_RING_MAX_DELTAS as u64).map(EntityKey).collect()),
        };
        idx.apply_cross_proc_summary(&schema, &cp_exact);
        assert_eq!(idx.stats().ring_len, 1);
        assert_eq!(idx.ring_deltas, COMMIT_RING_MAX_DELTAS);
        assert_eq!(idx.ring_dropped_seq_up_to, 3);

        // Oversized cross-proc summary skips ring retention and advances fail-safe barrier.
        let cp_over = CrossProcCommitSummary {
            seq: 5,
            prev_seq: 4,
            schema_epoch: epoch,
            touched_types: vec![],
            touched_rel_kinds: vec![],
            touched_entities: Some((0..=(COMMIT_RING_MAX_DELTAS as u64)).map(EntityKey).collect()),
        };
        idx.apply_cross_proc_summary(&schema, &cp_over);
        assert_eq!(idx.stats().ring_len, 0);
        assert_eq!(idx.ring_deltas, 0);
        assert_eq!(idx.ring_dropped_seq_up_to, 5);
    }

    #[test]
    fn touched_owners_survive_growth_until_reset() {
        let mut touched = BitSet::default();
        assert!(touched.set(63));
        assert!(!touched.get(64));
        assert!(touched.set(64));
        assert!(touched.get(63));
        assert!(!touched.set(64));
        touched.reset(65);
        assert!(!touched.get(63));
        assert!(!touched.get(64));
    }

    #[test]
    fn interval_tree_dedup_stab_key_stab_tag_and_compaction_match_brute_force() {
        let mut arena = SlotRangeArena::default();
        // Insert 40 identical spillover intervals `[0x04, 0x05)` + 80 distinct bounded & unbounded intervals.
        for i in 0..40u32 {
            arena.insert(i, WatchId(i as u64 + 1), &[0x04], &[0x05]);
        }
        assert_eq!(arena.by_bounds.len(), 1, "identical intervals must deduplicate to 1 unique node");
        assert_eq!(arena.live_count(), 40);

        let mut expected_intervals: Vec<(u32, WatchId, Vec<u8>, Vec<u8>)> =
            (0..40u32).map(|i| (i, WatchId(i as u64 + 1), vec![0x04], vec![0x05])).collect();

        for i in 0..80u32 {
            let oid = 40 + i;
            let wid = WatchId(oid as u64 + 1);
            let low = vec![0x01, (i * 3) as u8];
            let high = if i % 11 == 0 { Vec::new() } else { vec![0x01, ((i * 3).saturating_add(7)).min(255) as u8] };
            arena.insert(oid, wid, &low, &high);
            expected_intervals.push((oid, wid, low, high));
        }

        // Remove 65 distinct watches to trigger compaction (>= 32 dead & >= 50%).
        for i in 0..65u32 {
            let wid = WatchId((40 + i) as u64 + 1);
            arena.remove_watch(wid);
            expected_intervals.retain(|(_, w, _, _)| *w != wid);
        }
        assert!(arena.dead_count() < 32, "compaction should have reclaimed dead unique interval slots");
        assert_eq!(arena.live_count(), expected_intervals.len());

        // Verify stab_key against brute force across every byte value & boundary!
        let mut touched = BitSet::default();
        for probe in [
            vec![0x00u8],
            vec![0x01, 0x00],
            vec![0x01, 195],
            vec![0x01, 200],
            vec![0x01, 230],
            vec![0x01, 255],
            vec![0x02],
            vec![0x04],
            vec![0x04, 0x99],
            vec![0x05],
            vec![0xFF],
        ] {
            touched.reset(200);
            let mut got = Vec::new();
            arena.stab_key(&probe, &mut touched, &mut got);
            got.sort_unstable();

            let mut want: Vec<WatchId> = expected_intervals
                .iter()
                .filter(|(_, _, lo, hi)| {
                    probe.as_slice() >= lo.as_slice() && (hi.is_empty() || probe.as_slice() < hi.as_slice())
                })
                .map(|(_, w, _, _)| *w)
                .collect();
            want.sort_unstable();
            want.dedup();
            assert_eq!(got, want, "stab_key mismatch for probe {probe:?}");
        }

        // Verify stab_tag across tags 0x00, 0x01, 0x02, 0x04, 0x05, 0xFF!
        for tag in [0x00u8, 0x01, 0x02, 0x04, 0x05, 0xFF] {
            touched.reset(200);
            let mut got = Vec::new();
            arena.stab_tag(tag, &mut touched, &mut got);
            got.sort_unstable();

            let mut want: Vec<WatchId> = expected_intervals
                .iter()
                .filter(|(_, _, lo, hi)| {
                    range_overlaps_tag(&CoalescedRange { index_id: IndexId(0), low: lo.clone(), high: hi.clone() }, tag)
                })
                .map(|(_, w, _, _)| *w)
                .collect();
            want.sort_unstable();
            want.dedup();
            assert_eq!(got, want, "stab_tag mismatch for tag 0x{tag:02x}");
        }
    }

    #[test]
    fn topk_watermark_binary_search_handles_asc_desc_ties_null_ring_and_cross_proc() {
        use std::collections::BTreeMap;

        use elmdb_engine::{RawField, RawFieldKind, RawType, RowHeader};

        let mut fields = BTreeMap::new();
        fields.insert("seq".into(), RawField { kind: RawFieldKind::Any, optional: true, nullable: true });
        fields.insert("note".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
        let mut types = BTreeMap::new();
        types.insert("Item".into(), RawType { fields, ..Default::default() });
        let raw = RawSchema { types, relations: BTreeMap::new() };
        let (schema, _) = CompiledSchema::compile(&raw, None).unwrap();
        let td = schema.type_by_name("Item").unwrap();
        let tid = td.id;
        let f_seq = td.field_by_name("seq").unwrap().id;
        let f_note = td.field_by_name("note").unwrap().id;

        let mut idx = InvalidationIndex::new(0, schema.epoch);

        // Register 3 Asc watermarks OUT OF ORDER (30, 10, 20) and 2 Desc watermarks OUT OF ORDER (80, 50)
        // so `TopKWatchIndex::ensure_sorted` is genuinely required for binary search!
        let register_wm = |idx: &mut InvalidationIndex, wid: u64, dir: OrderDir, val: CanonicalValue, key: u64| {
            let mut rs = ReadSet::new();
            rs.record_topk_watermark(tid, f_seq, dir, &val, EntityKey(key));
            // Also verify duplicate watermark merge keeps the wider boundary!
            let tighter = match dir {
                OrderDir::Asc => CanonicalValue::Int(0),
                OrderDir::Desc => CanonicalValue::Int(999),
            };
            rs.record_topk_watermark(tid, f_seq, dir, &tighter, EntityKey(1));
            assert!(!idx.register_after_read(WatchId(wid), 0, schema.epoch, &rs, &schema).0);
        };
        register_wm(&mut idx, 3, OrderDir::Asc, CanonicalValue::Int(30), 30);
        register_wm(&mut idx, 1, OrderDir::Asc, CanonicalValue::Int(10), 10);
        register_wm(&mut idx, 2, OrderDir::Asc, CanonicalValue::Int(20), 20);
        register_wm(&mut idx, 5, OrderDir::Desc, CanonicalValue::Int(80), 80);
        register_wm(&mut idx, 4, OrderDir::Desc, CanonicalValue::Int(50), 50);

        let make_row = |key: u64, seq_val: Option<CanonicalValue>| -> PackedRow {
            let mut fm = BTreeMap::new();
            if let Some(v) = seq_val {
                fm.insert(f_seq, v);
            }
            PackedRow {
                header: RowHeader::new(tid, fm.len() as u16, format!("e-{key}"), 0, 0, 0, 0),
                fields: fm,
                extra: BTreeMap::new(),
            }
        };

        let make_commit = |seq: u64,
                           key: u64,
                           before: Option<PackedRow>,
                           after: Option<PackedRow>,
                           changed: &FieldMask,
                           liveness: bool| {
            let mut touched_types = TypeMask::default();
            touched_types.insert(tid);
            CommitDeltaSummary {
                seq,
                prev_seq: seq.saturating_sub(1),
                maint_seq: 0,
                schema_epoch: schema.epoch,
                touched_types,
                touched_rel_kinds: Vec::new(),
                entity_deltas: vec![EntityDelta {
                    key: EntityKey(key),
                    type_id: tid,
                    before: before.map(Arc::new),
                    after: after.map(Arc::new),
                    changed_fields: changed.clone(),
                    liveness_changed: liveness,
                }],
                edge_deltas: Vec::new(),
            }
        };

        let mut seq_mask = FieldMask::empty();
        seq_mask.insert(f_seq);
        let mut note_mask = FieldMask::empty();
        note_mask.insert(f_note);

        // 1. Insert strictly between Asc(30) and Desc(50): value 40@ek99 -> ZERO watches dirtied!
        let c1 = make_commit(1, 99, None, Some(make_row(99, Some(CanonicalValue::Int(40)))), &seq_mask, true);
        assert!(idx.notify_commit(&schema, &c1).is_empty());

        // 2. Non-order-field edit (`note`) on value 5@ek5 (inside Asc top-K!) -> ZERO TopK watermarks dirtied!
        let c2 = make_commit(
            2,
            5,
            Some(make_row(5, Some(CanonicalValue::Int(5)))),
            Some(make_row(5, Some(CanonicalValue::Int(5)))),
            &note_mask,
            false,
        );
        assert!(idx.notify_commit(&schema, &c2).is_empty());

        // 3. Insert value 20.0 (Float tie with Int(20)) at ek=21 (> boundary_key=20):
        //    Asc(20@20) is strictly BETTER than (20.0, 21) -> NOT dirtied; Asc(30@30) IS dirtied!
        let c3 = make_commit(3, 21, None, Some(make_row(21, Some(CanonicalValue::Float(20.0)))), &seq_mask, true);
        let mut d3 = idx.notify_commit(&schema, &c3);
        d3.sort_unstable();
        assert_eq!(d3, vec![WatchId(3)]);

        // 4. Insert value 20.0 at ek=19 (< boundary_key=20): dirties Asc(20@20) AND Asc(30@30)!
        let c4 = make_commit(4, 19, None, Some(make_row(19, Some(CanonicalValue::Float(20.0)))), &seq_mask, true);
        let mut d4 = idx.notify_commit(&schema, &c4);
        d4.sort_unstable();
        assert_eq!(d4, vec![WatchId(2), WatchId(3)]);

        // 5. Insert Null (smallest in total order): dirties ALL Asc watches (1, 2, 3), ZERO Desc watches!
        let c5 = make_commit(5, 100, None, Some(make_row(100, None)), &seq_mask, true);
        let mut d5 = idx.notify_commit(&schema, &c5);
        d5.sort_unstable();
        assert_eq!(d5, vec![WatchId(1), WatchId(2), WatchId(3)]);

        // 6. Insert value 50@ek50 (exact Desc boundary tie): dirties Desc(50@50), NOT Desc(80@80)!
        let c6 = make_commit(6, 50, None, Some(make_row(50, Some(CanonicalValue::Int(50)))), &seq_mask, true);
        let mut d6 = idx.notify_commit(&schema, &c6);
        d6.sort_unstable();
        assert_eq!(d6, vec![WatchId(4)]);

        // 7. Insert value 50@ek49 (smaller key than Desc boundary 50@50 -> worse in Desc!): ZERO watches dirtied!
        let c7 = make_commit(7, 49, None, Some(make_row(49, Some(CanonicalValue::Int(50)))), &seq_mask, true);
        assert!(idx.notify_commit(&schema, &c7).is_empty());

        // 8. Delete an entity that WAS inside Desc(80@80) (`before = 90@ek90`, `after = None`): dirties BOTH Desc watches (4, 5)!
        let c8 = make_commit(8, 90, Some(make_row(90, Some(CanonicalValue::Int(90)))), None, &seq_mask, true);
        let mut d8 = idx.notify_commit(&schema, &c8);
        d8.sort_unstable();
        assert_eq!(d8, vec![WatchId(4), WatchId(5)]);

        // 9. CommitRing catch-up: a reader pinned at seq 5 registering Asc(15@15) stays CLEAN across commits 6..=8,
        //    while a reader pinned at seq 4 registering Asc(15@15) is STALE due to Null insert at seq 5!
        let mut rs_ring = ReadSet::new();
        rs_ring.record_topk_watermark(tid, f_seq, OrderDir::Asc, &CanonicalValue::Int(15), EntityKey(15));
        assert!(!idx.register_after_read(WatchId(10), 5, schema.epoch, &rs_ring, &schema).0);
        assert!(idx.register_after_read(WatchId(11), 4, schema.epoch, &rs_ring, &schema).0);

        // 10. Cross-process commit touching `tid` fail-safely dirties ALL TopK watches on `tid`!
        let cp = CrossProcCommitSummary {
            seq: 9,
            prev_seq: 8,
            schema_epoch: schema.epoch,
            touched_types: vec![tid],
            touched_rel_kinds: vec![],
            touched_entities: Some(vec![EntityKey(999)]),
        };
        let mut d_cp = idx.apply_cross_proc_summary(&schema, &cp);
        d_cp.sort_unstable();
        assert_eq!(d_cp, vec![WatchId(1), WatchId(2), WatchId(3), WatchId(4), WatchId(5), WatchId(10), WatchId(11)]);

        // Unregistering cleans up `by_topk` completely.
        for wid in [1, 2, 3, 4, 5, 10, 11] {
            assert!(idx.unregister_watch(WatchId(wid)));
        }
        assert!(idx.by_topk.is_empty());

        // Verify ReadSet::is_empty, wider duplicate watermark merge (value & boundary_key ties),
        // clear_all_watches clearing `by_topk`, and CommitRing non-order-field / wrong-type replay!
        let mut rs_only = ReadSet::new();
        assert!(rs_only.is_empty());
        rs_only.record_topk_watermark(tid, f_seq, OrderDir::Asc, &CanonicalValue::Int(10), EntityKey(10));
        assert!(!rs_only.is_empty(), "ReadSet with only a TopKWatermark must not be empty");
        // Wider by boundary_key tie (`10@20 > 10@10`) must replace boundary_key!
        rs_only.record_topk_watermark(tid, f_seq, OrderDir::Asc, &CanonicalValue::Int(10), EntityKey(20));
        assert_eq!(rs_only.topk_watermarks[0].boundary_key, EntityKey(20));
        // Wider by value (`30@5 > 10@20`) must replace both!
        rs_only.record_topk_watermark(tid, f_seq, OrderDir::Asc, &CanonicalValue::Int(30), EntityKey(5));
        assert_eq!(rs_only.topk_watermarks[0].boundary_val, CanonicalValue::Int(30));
        assert_eq!(rs_only.topk_watermarks[0].boundary_key, EntityKey(5));

        let mut rs_desc = ReadSet::new();
        rs_desc.record_topk_watermark(tid, f_seq, OrderDir::Desc, &CanonicalValue::Int(50), EntityKey(50));
        // Wider for Desc means SMALLER `(val, key)` (`50@40 < 50@50`)!
        rs_desc.record_topk_watermark(tid, f_seq, OrderDir::Desc, &CanonicalValue::Int(50), EntityKey(40));
        assert_eq!(rs_desc.topk_watermarks[0].boundary_key, EntityKey(40));
        rs_desc.record_topk_watermark(tid, f_seq, OrderDir::Desc, &CanonicalValue::Int(20), EntityKey(99));
        assert_eq!(rs_desc.topk_watermarks[0].boundary_val, CanonicalValue::Int(20));
        assert_eq!(rs_desc.topk_watermarks[0].boundary_key, EntityKey(99));

        // CommitRing replay with non-order-field edit (liveness_changed=false) and wrong type_id stays clean,
        // while an in-place order-field update (`liveness_changed=false`, `changed_fields` contains `f_seq`)
        // MUST mark both Asc and Desc watermarks stale!
        let c10 = make_commit(
            10,
            1,
            Some(make_row(1, Some(CanonicalValue::Int(1)))),
            Some(make_row(1, Some(CanonicalValue::Int(1)))),
            &note_mask,
            false,
        );
        idx.notify_commit(&schema, &c10);
        let mut wrong_type_touched = TypeMask::default();
        wrong_type_touched.insert(TypeId(tid.0 + 1));
        let c11 = CommitDeltaSummary {
            seq: 11,
            prev_seq: 10,
            maint_seq: 0,
            schema_epoch: schema.epoch,
            touched_types: wrong_type_touched,
            touched_rel_kinds: Vec::new(),
            entity_deltas: vec![EntityDelta {
                key: EntityKey(1),
                type_id: TypeId(tid.0 + 1),
                before: None,
                after: Some(Arc::new(make_row(1, Some(CanonicalValue::Int(1))))),
                changed_fields: seq_mask.clone(),
                liveness_changed: true,
            }],
            edge_deltas: Vec::new(),
        };
        idx.notify_commit(&schema, &c11);
        assert!(!idx.register_after_read(WatchId(20), 9, schema.epoch, &rs_only, &schema).0);

        // In-place update (`liveness_changed=false`) moving `seq` from 100 -> 200 matches Desc(20@99)
        // via CommitRing replay (kills `matches_candidate` Desc `!=` -> `==` AND `entry_matches_local_commit` `&&` -> `||`)!
        let c12 = make_commit(
            12,
            200,
            Some(make_row(200, Some(CanonicalValue::Int(100)))),
            Some(make_row(200, Some(CanonicalValue::Int(200)))),
            &seq_mask,
            false,
        );
        idx.notify_commit(&schema, &c12);
        assert!(
            idx.register_after_read(WatchId(21), 11, schema.epoch, &rs_desc, &schema).0,
            "Desc watermark must be stale on > boundary in-place order-field update"
        );
        assert!(
            !idx.register_after_read(WatchId(22), 11, schema.epoch, &rs_only, &schema).0,
            "Asc(30@5) must stay clean on 100->200 update"
        );

        // Verify `record_topk_watermark` does NOT collapse distinct `(field_id)` or `(dir)` entries on one ReadSet!
        let mut rs_multi = ReadSet::new();
        rs_multi.record_topk_watermark(tid, f_seq, OrderDir::Asc, &CanonicalValue::Int(10), EntityKey(1));
        rs_multi.record_topk_watermark(tid, f_seq, OrderDir::Desc, &CanonicalValue::Int(50), EntityKey(2));
        rs_multi.record_topk_watermark(tid, f_note, OrderDir::Asc, &CanonicalValue::String("m".into()), EntityKey(3));
        assert_eq!(rs_multi.topk_watermarks.len(), 3, "distinct (field_id, dir) watermarks must not merge");

        assert!(!idx.by_topk.is_empty());
        idx.clear_all_watches();
        assert!(idx.by_topk.is_empty(), "clear_all_watches must clear by_topk");
    }

    #[test]
    fn interval_tree_empty_default_pruning_cost_and_exact_compaction_threshold() {
        // P2-1: stabbing a fresh Default arena must never panic, and is_empty / slab_bytes match!
        let mut empty = SlotRangeArena::default();
        assert!(empty.is_empty());
        assert_eq!(empty.slab_bytes(), 0);
        let mut touched = BitSet::default();
        let mut out = Vec::new();
        empty.stab_key(b"\x01abc", &mut touched, &mut out);
        empty.stab_tag(0x01, &mut touched, &mut out);
        assert!(out.is_empty());

        // Shared interval owner removal (`remove_watch` arithmetic & `u.owners.is_empty() &&` check) + `slab_bytes`:
        let mut shared = SlotRangeArena::default();
        shared.insert(0, WatchId(1), &[0x04], &[0x05]);
        shared.insert(1, WatchId(2), &[0x04], &[0x05]);
        assert!(!shared.is_empty());
        assert_eq!(shared.slab_bytes(), 2);
        shared.remove_watch(WatchId(1));
        assert_eq!(shared.live_count(), 1, "removing 1 of 2 shared owners must leave live_count == 1");
        assert_eq!(shared.dead_count(), 0, "still-live shared interval must not be marked dead");
        assert!(!shared.is_empty());
        shared.insert(2, WatchId(3), &[0x04], &[0x05]);
        assert_eq!(shared.unique.len(), 1, "shared interval must remain in by_bounds for reuse");
        shared.remove_watch(WatchId(2));
        shared.remove_watch(WatchId(3));
        assert!(shared.is_empty());

        // Exact compaction threshold:
        // (a) 100 unique entries, removing 32 (`32 >= 32` but `32 * 2 = 64 < 100`) MUST NOT compact!
        let mut no_comp = SlotRangeArena::default();
        for i in 0..100u32 {
            no_comp.insert(i, WatchId(i as u64 + 1), &[0x01, i as u8], &[0x01, i as u8 + 1]);
        }
        for i in 0..32u32 {
            no_comp.remove_watch(WatchId(i as u64 + 1));
        }
        assert_eq!(no_comp.dead_count(), 32, "32/100 dead (< 50%) must not trigger compaction");

        // (b) 64 unique entries, removing 31 does NOT compact, removing 32nd DOES!
        let mut comp = SlotRangeArena::default();
        for i in 0..64u32 {
            comp.insert(i, WatchId(i as u64 + 1), &[0x01, i as u8], &[0x01, i as u8 + 1]);
        }
        for i in 0..31u32 {
            comp.remove_watch(WatchId(i as u64 + 1));
        }
        assert_eq!(comp.dead_count(), 31);
        comp.remove_watch(WatchId(32));
        assert_eq!(comp.dead_count(), 0, "exactly 32 dead out of 64 must trigger compaction");
        assert_eq!(comp.live_count(), 32);

        // Exact boundary checks on 3-node balanced tree: `[0x01, 0x02)`, `[0x03, 0x04)`, `[0x05, 0x06)`!
        // Root is `[0x03, 0x04)`, left is `[0x01, 0x02)`, right is `[0x05, 0x06)`.
        let mut tri = SlotRangeArena::default();
        tri.insert(0, WatchId(1), &[0x01], &[0x02]);
        tri.insert(1, WatchId(2), &[0x03], &[0x04]);
        tri.insert(2, WatchId(3), &[0x05], &[0x06]);
        tri.ensure_tree();
        assert_eq!(tri.tree_nodes.len(), 3, "balanced tree of 3 unique intervals must have exact 3 nodes");

        // Half-open upper boundary `key == high` must NOT match AND must prune left/right subtrees cleanly!
        for (probe, max_visits) in [(&[0x02u8][..], 1usize), (&[0x04][..], 2), (&[0x06][..], 1)] {
            touched.reset(10);
            out.clear();
            tri.stab_key(probe, &mut touched, &mut out);
            assert!(out.is_empty(), "half-open exclusive upper bound {probe:?} must not match");
            assert!(
                tri.last_nodes_visited <= max_visits,
                "probe {probe:?} visited {} nodes (expected <= {max_visits})",
                tri.last_nodes_visited
            );
        }

        // Exact `stab_tag` boundaries:
        // - `tag = 0x02` (`[0x02, 0x03)`) sits strictly between `[0x01, 0x02)` (high == tag_lo) and `[0x03, 0x04)` (low == tag_hi):
        //   MUST return empty and visit only root (1 node, pruning left because `l_max == [0x02] <= tag_lo` and pruning right because `root.low == [0x03] >= tag_hi`)!
        touched.reset(10);
        out.clear();
        tri.stab_tag(0x02, &mut touched, &mut out);
        assert!(out.is_empty());
        assert_eq!(tri.last_nodes_visited, 1, "tag 0x02 must prune both left (l_max==tag_lo) and right (low==tag_hi)");

        // - `tag = 0x04` (`[0x04, 0x05)`): root has `high == [0x04] == tag_lo` (must NOT match!), left pruned (`l_max < [0x04]`), right has `low == [0x05] == tag_hi` (must NOT match!):
        touched.reset(10);
        out.clear();
        tri.stab_tag(0x04, &mut touched, &mut out);
        assert!(out.is_empty());

        // - `tag = 0x03` (`[0x03, 0x04)`): matches ONLY WatchId(2), visits root + right? No, right has `low == [0x05] >= [0x04]` -> wait root.low == [0x03] < [0x04] so right is pushed ONLY if `r_max > [0x03]`.
        // Also test right child whose `r_max == tag_lo`: tree with `[0x01, 0x02)`, `[0x02, 0x05)`, `[0x03, 0x04)` probed at `tag = 0x04`!
        let mut tri_r = SlotRangeArena::default();
        tri_r.insert(0, WatchId(1), &[0x01], &[0x02]);
        tri_r.insert(1, WatchId(2), &[0x02], &[0x05]);
        tri_r.insert(2, WatchId(3), &[0x03], &[0x04]);
        touched.reset(10);
        out.clear();
        tri_r.stab_tag(0x04, &mut touched, &mut out);
        assert_eq!(out, vec![WatchId(2)]);
        assert_eq!(tri_r.last_nodes_visited, 1, "right child with r_max == tag_lo must be pruned at root");
        touched.reset(10);
        out.clear();
        tri_r.stab_key(&[0x04], &mut touched, &mut out);
        assert_eq!(out, vec![WatchId(2)]);
        assert_eq!(tri_r.last_nodes_visited, 1, "right child with r_max == key must be pruned at root");

        // O(log U) pruning verification across 128 disjoint intervals: stabbing far-left, middle, and far-right
        // must visit strictly fewer than 20 nodes (proving both left/right and max_high pruning are active!).
        let mut tree = SlotRangeArena::default();
        for i in 0..128u32 {
            let lo = [0x01, (i * 2) as u8];
            let hi = [0x01, (i * 2 + 1) as u8];
            tree.insert(i, WatchId(i as u64 + 1), &lo, &hi);
        }
        touched.reset(200);
        out.clear();
        tree.stab_key(&[0x00], &mut touched, &mut out);
        assert!(out.is_empty());
        assert!(tree.last_nodes_visited <= 10, "far-left stab visited {} nodes", tree.last_nodes_visited);

        touched.reset(200);
        out.clear();
        tree.stab_key(&[0x02], &mut touched, &mut out);
        assert!(out.is_empty());
        assert_eq!(tree.last_nodes_visited, 1, "far-right stab past root max_high must prune at root");

        touched.reset(200);
        out.clear();
        tree.stab_key(&[0x01, 100], &mut touched, &mut out);
        assert_eq!(out, vec![WatchId(51)]);
        assert!(tree.last_nodes_visited <= 12, "mid-point stab visited {} nodes", tree.last_nodes_visited);

        touched.reset(200);
        out.clear();
        tree.stab_tag(0x00, &mut touched, &mut out);
        assert!(out.is_empty());
        assert!(tree.last_nodes_visited <= 10, "tag 0x00 stab visited {} nodes", tree.last_nodes_visited);

        touched.reset(200);
        out.clear();
        tree.stab_tag(0x02, &mut touched, &mut out);
        assert!(out.is_empty());
        assert_eq!(tree.last_nodes_visited, 1, "tag 0x02 stab past root max_high must prune at root");
    }

    #[test]
    fn query_engine_emits_topk_watermark_on_both_eval_order_slice_and_covering_rows() {
        use std::collections::BTreeMap;

        use elmdb_engine::{RawField, RawFieldKind, RawIndex, RawIndexKind, RawType};
        use elmdb_projections::{BuildPolicy, ProjectionRegistry};
        use elmdb_query::{ExecBudgets, LogicalNode, LogicalPlan, OrderSpec, QueryEngine, SourceSpec, TerminalSpec};
        use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
        use elmdb_wire::WireOp;

        let mut fields = BTreeMap::new();
        fields.insert("seq".into(), RawField { kind: RawFieldKind::Int64, optional: false, nullable: false });
        let mut indexes = BTreeMap::new();
        indexes.insert(
            "by_seq".into(),
            RawIndex {
                kind: RawIndexKind::Value {
                    fields: vec!["seq".into()],
                    unique: false,
                    store_ext_id: true,
                    include: vec![],
                    preview_field: None,
                },
            },
        );
        let mut types = BTreeMap::new();
        types.insert("Row".into(), RawType { fields, indexes, ..Default::default() });
        let raw = RawSchema { types, relations: BTreeMap::new() };

        let store = SimKvStore::new(SimKvConfig::default());
        let clock = SimClock::default();
        let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
        let engine = Engine::open_with_options(store, clock, reg as _, false).unwrap();
        engine.set_schema(&raw).unwrap();

        let schema = engine.schema();
        let td = schema.type_by_name("Row").unwrap();
        let tid = td.id;
        let f_seq = td.field_by_name("seq").unwrap().id;
        let mut seq_mask = FieldMask::empty();
        seq_mask.insert(f_seq);

        let qe = QueryEngine::new(16);

        // 1. With only 2 rows (< limit=5), NEITHER `Ids` NOR covering `Rows` may emit a TopKWatermark
        //    (must fall back to Tier-2 `[0x01, 0x05)` range!).
        engine
            .execute_batch(&[
                WireOp::Create {
                    type_name: "Row".into(),
                    external_id: Some("r1".into()),
                    fields: vec![("seq".into(), CanonicalValue::Int(1))],
                },
                WireOp::Create {
                    type_name: "Row".into(),
                    external_id: Some("r2".into()),
                    fields: vec![("seq".into(), CanonicalValue::Int(2))],
                },
            ])
            .unwrap();

        let ids_plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                order: OrderSpec::Field { field: f_seq, dir: OrderDir::Asc, locale: None },
                after: None,
                limit: Some(5),
            }),
            terminal: TerminalSpec::Ids,
        });
        let cov_plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                order: OrderSpec::Field { field: f_seq, dir: OrderDir::Desc, locale: None },
                after: None,
                limit: Some(5),
            }),
            terminal: TerminalSpec::Rows { fields: Some(seq_mask.clone()), preview_fields: Default::default() },
        });

        let (_, _, _, _, rs_ids_partial) =
            crate::run_tracked_snapshot(&engine, &qe, &ids_plan, ExecBudgets::default()).unwrap();
        assert!(rs_ids_partial.topk_watermarks.is_empty(), "partial window must not emit TopKWatermark");
        assert!(!rs_ids_partial.coalesce_ranges().is_empty(), "partial window must record fallback subdb range");

        let (_, _, _, _, rs_cov_partial) =
            crate::run_tracked_snapshot(&engine, &qe, &cov_plan, ExecBudgets::default()).unwrap();
        assert!(rs_cov_partial.topk_watermarks.is_empty());
        assert!(!rs_cov_partial.coalesce_ranges().is_empty());

        // 2. Seed rows 3..=10 (full window >= 5): BOTH `eval_order_slice` (Ids) AND `try_covering_rows` (Rows)
        //    MUST emit an exact `TopKWatermark` with ZERO Tier-2 subdb ranges!
        let more: Vec<WireOp> = (3..=10i64)
            .map(|k| WireOp::Create {
                type_name: "Row".into(),
                external_id: Some(format!("r{k}")),
                fields: vec![("seq".into(), CanonicalValue::Int(k))],
            })
            .collect();
        engine.execute_batch(&more).unwrap();

        let (_, _, _, _, rs_ids_full) =
            crate::run_tracked_snapshot(&engine, &qe, &ids_plan, ExecBudgets::default()).unwrap();
        assert_eq!(rs_ids_full.topk_watermarks.len(), 1);
        assert_eq!(rs_ids_full.topk_watermarks[0].dir, OrderDir::Asc);
        assert_eq!(rs_ids_full.topk_watermarks[0].boundary_val, CanonicalValue::Int(5));
        assert!(rs_ids_full.coalesce_ranges().is_empty(), "full Top-K Ids watch must omit full-index subdb range");

        let (_, _, _, _, rs_cov_full) =
            crate::run_tracked_snapshot(&engine, &qe, &cov_plan, ExecBudgets::default()).unwrap();
        assert_eq!(rs_cov_full.topk_watermarks.len(), 1);
        assert_eq!(rs_cov_full.topk_watermarks[0].dir, OrderDir::Desc);
        assert_eq!(rs_cov_full.topk_watermarks[0].boundary_val, CanonicalValue::Int(6));
        assert!(rs_cov_full.coalesce_ranges().is_empty(), "full Top-K CoveringRows watch must omit subdb range");
    }

    #[test]
    fn stack4_apply_cross_process_snapshot_reconciles_stale_overlapping_and_epoch_advance() {
        use elmdb_engine::CrossProcCommitSummary;
        use std::collections::BTreeMap;

        let mut fields = BTreeMap::new();
        fields.insert(
            "t".into(),
            elmdb_engine::RawField { kind: elmdb_engine::RawFieldKind::String, optional: false, nullable: false },
        );
        let mut types = BTreeMap::new();
        types.insert("N".into(), elmdb_engine::RawType { fields, indexes: BTreeMap::new(), ..Default::default() });
        let (schema1, _) =
            elmdb_engine::CompiledSchema::compile(&elmdb_engine::RawSchema { types, relations: BTreeMap::new() }, None)
                .unwrap();
        let mut schema2 = schema1.clone();
        schema2.epoch = schema1.epoch + 1;
        let mut schema3 = schema1.clone();
        schema3.epoch = schema1.epoch + 2;
        let tid = schema1.type_by_name("N").unwrap().id;

        let mut idx = InvalidationIndex::new_with_maint_seq(10, schema2.epoch, 1);
        let mut rs = ReadSet::default();
        rs.type_scans.insert(tid);
        let _ = idx.register_after_read_with_maint(WatchId(1), 10, 1, schema2.epoch, &rs, &schema2);

        // 1. Snapshot behind `latest_seq` (`tip_seq < 10`) or equal (`tip_seq == 10` even with `summaries: None`
        //    ring-overflow) at same epoch -> no-op (kills `tip_seq > self.latest_seq -> >=` at line 1264!).
        assert!(idx.apply_cross_process_snapshot(&schema2, 9, 1, Some(vec![])).is_empty());
        assert!(idx.apply_cross_process_snapshot(&schema2, 10, 1, None).is_empty());

        // 2. Stale schema snapshot (`tip_epoch < latest_schema_epoch`) even with `tip_seq > latest_seq` -> no-op.
        assert!(idx.apply_cross_process_snapshot(&schema1, 15, 1, Some(vec![])).is_empty());

        // 3. Overlapping summaries (`seq 9, 10, 11, 12` when `latest_seq == 10`) filter out `<= 10` and apply `11..=12`.
        //    Crucially, `seq 9` and `10` touch `tid` while `11` and `12` do NOT: if `cp.seq > self.latest_seq` mutates
        //    to `>=`, `tail` includes `10` (breaking contiguity `11..=12` and forcing full invalidation of `WatchId(1)`).
        let mk_cp = |seq: u64, epoch: u64, touched: bool| CrossProcCommitSummary {
            seq,
            prev_seq: seq.saturating_sub(1),
            schema_epoch: epoch,
            touched_types: if touched { vec![tid] } else { vec![] },
            touched_rel_kinds: vec![],
            touched_entities: None,
        };
        let dirty = idx.apply_cross_process_snapshot(
            &schema2,
            12,
            1,
            Some(vec![
                mk_cp(9, schema2.epoch, true),
                mk_cp(10, schema2.epoch, true),
                mk_cp(11, schema2.epoch, false),
                mk_cp(12, schema2.epoch, false),
            ]),
        );
        assert!(dirty.is_empty(), "overlapping <= latest_seq summaries must be filtered without full invalidation");
        assert_eq!(idx.latest_seq(), 12);
        // Non-contiguous epoch jump linked by `prev_seq` stays selective (no false-positive invalidation!).
        let epoch2_seq = (1u64 << 32) | 5;
        let cp_epoch_jump = CrossProcCommitSummary {
            seq: epoch2_seq,
            prev_seq: 12,
            schema_epoch: schema2.epoch,
            touched_types: vec![],
            touched_rel_kinds: vec![],
            touched_entities: None,
        };
        assert!(
            idx.apply_cross_process_snapshot(&schema2, epoch2_seq, 1, Some(vec![cp_epoch_jump])).is_empty(),
            "epoch-jumped summary linked by prev_seq must stay selective"
        );
        assert_eq!(idx.latest_seq(), epoch2_seq);
        let dirty_hit = idx.apply_cross_process_snapshot(
            &schema2,
            epoch2_seq + 3,
            1,
            Some(vec![CrossProcCommitSummary {
                seq: epoch2_seq + 3,
                prev_seq: epoch2_seq,
                schema_epoch: schema2.epoch,
                touched_types: vec![tid],
                touched_rel_kinds: vec![],
                touched_entities: None,
            }]),
        );
        assert_eq!(dirty_hit, vec![WatchId(1)]);
        assert_eq!(idx.latest_seq(), epoch2_seq + 3);

        // 4. Advanced schema epoch (`schema3.epoch > schema2.epoch`) + trailing data summary
        //    at old epoch triggers schema-change invalidation!
        let dirty_ep = idx.apply_cross_process_snapshot(
            &schema3,
            epoch2_seq + 4,
            1,
            Some(vec![CrossProcCommitSummary {
                seq: epoch2_seq + 4,
                prev_seq: epoch2_seq + 3,
                schema_epoch: schema2.epoch,
                touched_types: vec![],
                touched_rel_kinds: vec![],
                touched_entities: None,
            }]),
        );
        assert_eq!(dirty_ep, vec![WatchId(1)]);
        assert_eq!(idx.latest_schema_epoch, schema3.epoch);

        // 5. Direct `InvalidationIndex::catch_up_cross_process` against a live `Engine` detects commits
        //    beyond `latest_seq` and returns dirtied watch IDs (kills `-> Ok(vec![])` at line 1220!).
        let eng = elmdb_engine::Engine::open(
            elmdb_sim::SimKvStore::new(elmdb_sim::SimKvConfig::default()),
            elmdb_sim::SimClock::new(1_700_000_000_000),
        )
        .unwrap();
        let mut e_fields = BTreeMap::new();
        e_fields.insert(
            "t".into(),
            elmdb_engine::RawField { kind: elmdb_engine::RawFieldKind::String, optional: false, nullable: false },
        );
        let mut e_types = BTreeMap::new();
        e_types.insert(
            "N".into(),
            elmdb_engine::RawType { fields: e_fields, indexes: BTreeMap::new(), ..Default::default() },
        );
        eng.set_schema(&elmdb_engine::RawSchema { types: e_types, relations: BTreeMap::new() }).unwrap();
        let sc = eng.schema();
        let e_tid = sc.type_by_name("N").unwrap().id;
        let mut idx2 = InvalidationIndex::new(0, sc.epoch);
        let mut rs2 = ReadSet::default();
        rs2.type_scans.insert(e_tid);
        let _ = idx2.register_after_read(WatchId(7), 0, sc.epoch, &rs2, &sc);
        eng.execute_batch(&[elmdb_wire::WireOp::Create {
            type_name: "N".into(),
            external_id: Some("n1".into()),
            fields: vec![("t".into(), elmdb_wire::CanonicalValue::String("hi".into()))],
        }])
        .unwrap();
        let caught = idx2.catch_up_cross_process(&eng).unwrap();
        assert_eq!(caught, vec![WatchId(7)]);

        // 6. Empty `tail` branches in `apply_cross_process_snapshot`:
        //    (a) `tip_seq > latest_seq` with empty summaries -> fail-safe full invalidation!
        //    (b) `tip_seq == latest_seq` with schema epoch bump -> schema invalidation without gap!
        //    (c) `tip_seq < latest_seq` with empty summaries -> no-op (does not regress latest_seq)!
        //    (d) Non-contiguous `tail` (prev_seq mismatch or tail.last().seq != tip_seq) -> full invalidation!
        let mut idx3 = InvalidationIndex::new(10, schema2.epoch);
        let mut rs3 = ReadSet::default();
        rs3.type_scans.insert(tid);
        let _ = idx3.register_after_read(WatchId(9), 10, schema2.epoch, &rs3, &schema2);

        // (c) tip_seq < latest_seq with same epoch and empty summaries -> empty dirty, seq unchanged.
        let dirty_stale = idx3.apply_cross_process_snapshot(&schema2, 5, 0, Some(vec![]));
        assert!(dirty_stale.is_empty());
        assert_eq!(idx3.latest_seq(), 10);

        // (a) tip_seq > latest_seq with empty summaries -> full invalidation and latest_seq advances!
        let dirty_gap = idx3.apply_cross_process_snapshot(&schema2, 15, 0, Some(vec![]));
        assert_eq!(dirty_gap, vec![WatchId(9)]);
        assert_eq!(idx3.latest_seq(), 15);

        // (b) tip_seq == latest_seq with bumped schema_epoch -> schema-change invalidation!
        let dirty_schema = idx3.apply_cross_process_snapshot(&schema3, 15, 0, Some(vec![]));
        assert_eq!(dirty_schema, vec![WatchId(9)]);
        assert_eq!(idx3.latest_schema_epoch, schema3.epoch);

        // (d) Non-contiguous `prev_seq` -> full invalidation!
        let bad_prev = CrossProcCommitSummary {
            seq: 17,
            prev_seq: 16, // expected 15!
            schema_epoch: schema3.epoch,
            touched_types: vec![],
            touched_rel_kinds: vec![],
            touched_entities: None,
        };
        let dirty_bad_prev = idx3.apply_cross_process_snapshot(&schema3, 17, 0, Some(vec![bad_prev]));
        assert_eq!(dirty_bad_prev, vec![WatchId(9)]);
        assert_eq!(idx3.latest_seq(), 17);

        // (e) `tail.last().seq != tip_seq` -> full invalidation!
        let short_tail = CrossProcCommitSummary {
            seq: 18,
            prev_seq: 17,
            schema_epoch: schema3.epoch,
            touched_types: vec![],
            touched_rel_kinds: vec![],
            touched_entities: None,
        };
        let dirty_short = idx3.apply_cross_process_snapshot(&schema3, 20, 0, Some(vec![short_tail]));
        assert_eq!(dirty_short, vec![WatchId(9)]);
        assert_eq!(idx3.latest_seq(), 20);

        // (f) Duplicate non-advancing `cp.seq == expected_prev` -> fails `cp.seq > expected_prev` -> full invalidation!
        let dup_seq_tail = vec![
            CrossProcCommitSummary {
                seq: 21,
                prev_seq: 20,
                schema_epoch: schema3.epoch,
                touched_types: vec![],
                touched_rel_kinds: vec![],
                touched_entities: None,
            },
            CrossProcCommitSummary {
                seq: 21,
                prev_seq: 21,
                schema_epoch: schema3.epoch,
                touched_types: vec![],
                touched_rel_kinds: vec![],
                touched_entities: None,
            },
        ];
        let dirty_dup = idx3.apply_cross_process_snapshot(&schema3, 21, 0, Some(dup_seq_tail));
        assert_eq!(dirty_dup, vec![WatchId(9)]);
    }

    #[test]
    fn stage1c_reset_clocks_for_replacement_lowers_clocks_clears_ring_and_accepts_lower_commits() {
        use std::collections::BTreeMap;

        use elmdb_engine::{EntityDelta, FieldMask, RawField, RawFieldKind, RawSchema, RawType, TypeMask};

        let mut fields = BTreeMap::new();
        fields.insert("title".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
        let mut types = BTreeMap::new();
        types.insert("Note".into(), RawType { fields, ..Default::default() });
        let raw = RawSchema { types, relations: BTreeMap::new() };
        let (mut schema, _) = CompiledSchema::compile(&raw, None).unwrap();
        schema.epoch = 5;
        let note_tid = schema.type_by_name("Note").unwrap().id;
        let mut touched_types = TypeMask::default();
        touched_types.insert(note_tid);

        let mut idx = InvalidationIndex::new_with_maint_seq(100, 5, 7);
        let mut rs = ReadSet::new();
        rs.record_type_scan(note_tid);
        assert!(!idx.register_after_read_with_maint(WatchId(1), 100, 7, 5, &rs, &schema).0);
        // Push one commit into the ring so `ring` and `ring_deltas` are non-empty before reset.
        let s101 = CommitDeltaSummary {
            seq: 101,
            prev_seq: 100,
            maint_seq: 7,
            schema_epoch: 5,
            touched_types: touched_types.clone(),
            touched_rel_kinds: Vec::new(),
            entity_deltas: vec![EntityDelta {
                key: EntityKey(1),
                type_id: note_tid,
                before: None,
                after: None,
                changed_fields: FieldMask::empty(),
                liveness_changed: true,
            }],
            edge_deltas: Vec::new(),
        };
        assert_eq!(idx.notify_commit(&schema, &s101), vec![WatchId(1)]);
        assert!(!idx.ring.is_empty());
        assert!(idx.ring_deltas > 0);

        // Reset clocks backward (as on `clear()` / `replace_with()`): seq 101->2, maint 7->1, epoch 5->2.
        let dirty = idx.reset_clocks_for_replacement(2, 1, 2);
        assert_eq!(dirty, vec![WatchId(1)]);
        assert_eq!(idx.latest_seq(), 2);
        assert_eq!(idx.latest_maint_seq(), 1);
        assert_eq!(idx.latest_schema_epoch, 2);
        assert_eq!(idx.ring_dropped_seq_up_to, 2);
        assert_eq!(idx.ring_dropped_maint_up_to, 1);
        assert_eq!(idx.ring_deltas, 0);
        assert!(idx.ring.is_empty());

        // Re-registering at the lowered replacement snapshot `(2, 1, 2)` must settle (`stale == false`),
        // whereas an even older snapshot `(1, 1, 2)` or `(2, 0, 2)` must report stale (`ring_dropped_*`).
        let mut schema_v2 = schema.clone();
        schema_v2.epoch = 2;
        assert!(
            !idx.register_after_read_with_maint(WatchId(1), 2, 1, 2, &rs, &schema_v2).0,
            "watch re-registered at lowered replacement clocks must settle without livelock"
        );
        assert!(
            idx.register_after_read_with_maint(WatchId(1), 1, 1, 2, &rs, &schema_v2).0,
            "reader strictly older than ring_dropped_seq_up_to must be stale"
        );
        assert!(
            idx.register_after_read_with_maint(WatchId(1), 2, 0, 2, &rs, &schema_v2).0,
            "reader strictly older than ring_dropped_maint_up_to must be stale"
        );

        // A subsequent commit at `seq = 3` (lower than pre-reset 101!) must NOT be dropped as stale.
        let s3 = CommitDeltaSummary {
            seq: 3,
            prev_seq: 2,
            maint_seq: 1,
            schema_epoch: 2,
            touched_types,
            touched_rel_kinds: Vec::new(),
            entity_deltas: vec![EntityDelta {
                key: EntityKey(2),
                type_id: note_tid,
                before: None,
                after: None,
                changed_fields: FieldMask::empty(),
                liveness_changed: true,
            }],
            edge_deltas: Vec::new(),
        };
        assert_eq!(idx.notify_commit(&schema_v2, &s3), vec![WatchId(1)]);
        assert_eq!(idx.latest_seq(), 3);

        // Stage 1C-2a (H9): `TypeMask::All` in `notify_commit` must invalidate registered `TypeScan` watches!
        let s4 = CommitDeltaSummary {
            seq: 4,
            prev_seq: 3,
            maint_seq: 1,
            schema_epoch: 2,
            touched_types: TypeMask::all(),
            touched_rel_kinds: Vec::new(),
            entity_deltas: Vec::new(),
            edge_deltas: Vec::new(),
        };
        assert_eq!(idx.notify_commit(&schema_v2, &s4), vec![WatchId(1)]);
    }

    #[test]
    fn stage2a_index_id_commit_ring_replay_and_cross_proc() {
        use std::collections::BTreeMap;

        use elmdb_engine::{
            PackedRow, RawEndpoint, RawField, RawFieldKind, RawIndex, RawIndexKind, RawRelation, RawSchema, RawType,
            RowHeader,
        };
        use elmdb_wire::CanonicalValue;

        let str_field = || RawField { kind: RawFieldKind::String, optional: false, nullable: false };
        let mut note_fields = BTreeMap::new();
        for name in ["status", "title", "body", "tag", "vec"] {
            note_fields.insert(name.into(), str_field());
        }
        let mut note_indexes = BTreeMap::new();
        note_indexes.insert(
            "val_status".into(),
            RawIndex {
                kind: RawIndexKind::Value {
                    fields: vec!["status".into()],
                    unique: false,
                    store_ext_id: true,
                    include: Vec::new(),
                    preview_field: None,
                },
            },
        );
        note_indexes.insert(
            "ord_title".into(),
            RawIndex { kind: RawIndexKind::Order { field: "title".into(), locale: "en".into(), store_ext_id: true } },
        );
        note_indexes
            .insert("txt_body".into(), RawIndex { kind: RawIndexKind::Text { fields: vec![("body".into(), 1)] } });
        note_indexes.insert("tri_tag".into(), RawIndex { kind: RawIndexKind::Trigram { fields: vec!["tag".into()] } });
        note_indexes.insert(
            "vec_idx".into(),
            RawIndex { kind: RawIndexKind::Vector { fields: vec!["vec".into()], dims: 2, quantization: "sq8".into() } },
        );
        note_indexes.insert(
            "rank_idx".into(),
            RawIndex { kind: RawIndexKind::Rank { relations: vec!["LINK".into()], weighted: false } },
        );

        let mut other_fields = BTreeMap::new();
        other_fields.insert("k".into(), str_field());
        let mut other_indexes = BTreeMap::new();
        other_indexes.insert(
            "other_val".into(),
            RawIndex {
                kind: RawIndexKind::Value {
                    fields: vec!["k".into()],
                    unique: false,
                    store_ext_id: true,
                    include: Vec::new(),
                    preview_field: None,
                },
            },
        );

        let mut types = BTreeMap::new();
        types.insert("Note".into(), RawType { fields: note_fields, indexes: note_indexes, ..Default::default() });
        types.insert("Other".into(), RawType { fields: other_fields, indexes: other_indexes, ..Default::default() });
        let mut relations = BTreeMap::new();
        relations.insert(
            "LINK".into(),
            RawRelation {
                endpoints: vec![RawEndpoint { source: "Note".into(), target: "Note".into() }],
                ..Default::default()
            },
        );
        let raw = RawSchema { types, relations };
        let (schema, _) = CompiledSchema::compile(&raw, None).unwrap();
        let note_tid = schema.type_by_name("Note").unwrap().id;
        let other_tid = schema.type_by_name("Other").unwrap().id;
        let note_tdef = schema.type_by_id(note_tid).unwrap();
        let f_status = note_tdef.field_by_name("status").unwrap().id;
        let f_title = note_tdef.field_by_name("title").unwrap().id;
        let f_body = note_tdef.field_by_name("body").unwrap().id;
        let f_tag = note_tdef.field_by_name("tag").unwrap().id;
        let f_vec = note_tdef.field_by_name("vec").unwrap().id;
        let link_rk = schema.relation_by_name("LINK").unwrap().id;

        let idx_by_name = |name: &str| schema.indexes.iter().find(|i| i.name == name).unwrap().id;
        let id_val = idx_by_name("val_status");
        let id_ord = idx_by_name("ord_title");
        let id_txt = idx_by_name("txt_body");
        let id_tri = idx_by_name("tri_tag");
        let id_vec = idx_by_name("vec_idx");
        let id_rank = idx_by_name("rank_idx");
        let id_other = idx_by_name("other_val");

        let mk_row = |fid, val: CanonicalValue| {
            let mut fields = std::collections::BTreeMap::new();
            fields.insert(fid, val);
            PackedRow {
                header: RowHeader::new(note_tid, 1, "n1".into(), 1, 0, 0, 0),
                fields,
                extra: std::collections::BTreeMap::new(),
            }
        };

        let mut note_mask = TypeMask::empty();
        note_mask.insert(note_tid);

        let range_rs = |index_id, lo: &[u8], hi: &[u8]| {
            let mut rs = ReadSet::new();
            rs.record_subdb_range(index_id, lo, hi);
            rs
        };

        // Helper: feed one commit at seq=2 into a fresh `InvalidationIndex`, then call `register_after_read`
        // at `read_seq=1` so the commit MUST be replayed via `entry_matches_commit` / `entry_matches_cross_proc`!
        let replay_matches = |commit: CommitDeltaSummary, rs: &crate::ReadSet| -> bool {
            let mut idx = InvalidationIndex::new(1, schema.epoch);
            let _ = idx.notify_commit(&schema, &commit);
            let (stale, _) = idx.register_after_read(WatchId(1), 1, schema.epoch, rs, &schema);
            stale
        };

        // 1. Order index: tag 0x01 matches [0x01, 0x02), mismatches [0x02, 0x03) and mismatches id_other!
        let mut fm_title = FieldMask::empty();
        fm_title.insert(f_title);
        let ord_commit = CommitDeltaSummary {
            seq: 2,
            prev_seq: 1,
            maint_seq: 0,
            schema_epoch: schema.epoch,
            touched_types: note_mask.clone(),
            touched_rel_kinds: Vec::new(),
            entity_deltas: vec![EntityDelta {
                key: EntityKey(1),
                type_id: note_tid,
                before: None,
                after: Some(Arc::new(mk_row(f_title, CanonicalValue::String("alpha".into())))),
                changed_fields: fm_title,
                liveness_changed: false,
            }],
            edge_deltas: Vec::new(),
        };
        assert!(replay_matches(ord_commit.clone(), &range_rs(id_ord, &[0x01], &[0x02])));
        assert!(!replay_matches(ord_commit.clone(), &range_rs(id_ord, &[0x02], &[0x03])));
        assert!(!replay_matches(ord_commit, &range_rs(id_other, &[0x01], &[0x02])));

        // 2. Text index: matches `id_txt`, does NOT match `id_other`!
        let mut fm_body = FieldMask::empty();
        fm_body.insert(f_body);
        let txt_commit = CommitDeltaSummary {
            seq: 2,
            prev_seq: 1,
            maint_seq: 0,
            schema_epoch: schema.epoch,
            touched_types: note_mask.clone(),
            touched_rel_kinds: Vec::new(),
            entity_deltas: vec![EntityDelta {
                key: EntityKey(1),
                type_id: note_tid,
                before: None,
                after: Some(Arc::new(mk_row(f_body, CanonicalValue::String("hello world".into())))),
                changed_fields: fm_body,
                liveness_changed: false,
            }],
            edge_deltas: Vec::new(),
        };
        assert!(replay_matches(txt_commit.clone(), &range_rs(id_txt, &[0x00], &[0xFF])));
        assert!(!replay_matches(txt_commit, &range_rs(id_other, &[0x00], &[0xFF])));

        // 3. Trigram & Vector indexes: match their own `IndexId`, NOT `id_other`!
        let mut fm_tag = FieldMask::empty();
        fm_tag.insert(f_tag);
        let tri_commit = CommitDeltaSummary {
            seq: 2,
            prev_seq: 1,
            maint_seq: 0,
            schema_epoch: schema.epoch,
            touched_types: note_mask.clone(),
            touched_rel_kinds: Vec::new(),
            entity_deltas: vec![EntityDelta {
                key: EntityKey(1),
                type_id: note_tid,
                before: None,
                after: Some(Arc::new(mk_row(f_tag, CanonicalValue::String("rust".into())))),
                changed_fields: fm_tag,
                liveness_changed: false,
            }],
            edge_deltas: Vec::new(),
        };
        assert!(replay_matches(tri_commit.clone(), &range_rs(id_tri, &[0x00], &[0xFF])));
        assert!(!replay_matches(tri_commit, &range_rs(id_other, &[0x00], &[0xFF])));

        let mut fm_vec = FieldMask::empty();
        fm_vec.insert(f_vec);
        let vec_commit = CommitDeltaSummary {
            seq: 2,
            prev_seq: 1,
            maint_seq: 0,
            schema_epoch: schema.epoch,
            touched_types: note_mask.clone(),
            touched_rel_kinds: Vec::new(),
            entity_deltas: vec![EntityDelta {
                key: EntityKey(1),
                type_id: note_tid,
                before: None,
                after: None,
                changed_fields: fm_vec,
                liveness_changed: false,
            }],
            edge_deltas: Vec::new(),
        };
        assert!(replay_matches(vec_commit.clone(), &range_rs(id_vec, &[0x00], &[0xFF])));
        assert!(!replay_matches(vec_commit, &range_rs(id_other, &[0x00], &[0xFF])));

        // 4. Rank index: edge delta on `LINK` matches `id_rank`, NOT `id_other`!
        let rank_commit = CommitDeltaSummary {
            seq: 2,
            prev_seq: 1,
            maint_seq: 0,
            schema_epoch: schema.epoch,
            touched_types: TypeMask::empty(),
            touched_rel_kinds: vec![link_rk],
            entity_deltas: Vec::new(),
            edge_deltas: vec![EdgeDelta {
                key: RelKey(1),
                kind: link_rk,
                before: None,
                after: Some(PackedEdge {
                    key: RelKey(1),
                    kind: link_rk,
                    src: EntityKey(1),
                    dst: EntityKey(2),
                    weight: 1.0,
                    created_at_ms: 0,
                    info: None,
                }),
            }],
        };
        let mut all = ReadSet::new();
        all.record_all_entities();
        let mut live = InvalidationIndex::new(1, schema.epoch);
        assert!(!live.register_after_read(WatchId(1), 1, schema.epoch, &all, &schema).0);
        // A scan reads which entities exist. An edge has its own dependency on both endpoints.
        assert!(live.notify_commit(&schema, &rank_commit).is_empty());
        assert!(!replay_matches(rank_commit.clone(), &all));
        for (entity, expected) in [(EntityKey(1), true), (EntityKey(2), false)] {
            let mut outgoing = ReadSet::new();
            // Repeating a read must not broaden its direction to include incoming edges.
            for _ in 0..2 {
                outgoing.record_edge_adj(entity, &[link_rk], EdgeDir::Out);
            }
            assert_eq!(replay_matches(rank_commit.clone(), &outgoing), expected);
        }
        assert!(replay_matches(rank_commit.clone(), &range_rs(id_rank, &[0x00], &[0xFF])));
        assert!(!replay_matches(rank_commit, &range_rs(id_other, &[0x00], &[0xFF])));

        // 5. Value index (direct + replay) & CrossProc summary replay: matches `id_val` range/eq, NOT `id_other`!
        let mut fm_status = FieldMask::empty();
        fm_status.insert(f_status);
        let val_commit = CommitDeltaSummary {
            seq: 2,
            prev_seq: 1,
            maint_seq: 0,
            schema_epoch: schema.epoch,
            touched_types: note_mask.clone(),
            touched_rel_kinds: Vec::new(),
            entity_deltas: vec![EntityDelta {
                key: EntityKey(1),
                type_id: note_tid,
                before: None,
                after: Some(Arc::new(mk_row(f_status, CanonicalValue::String("open".into())))),
                changed_fields: fm_status,
                liveness_changed: false,
            }],
            edge_deltas: Vec::new(),
        };
        // A new vertex changes rank even without an edge delta.
        let mut ranks = InvalidationIndex::new(1, schema.epoch);
        let rank_read = range_rs(id_rank, &[0x00], &[0xFF]);
        assert!(!ranks.register_after_read(WatchId(1), 1, schema.epoch, &rank_read, &schema).0);
        let mut created = val_commit.clone();
        created.entity_deltas[0].liveness_changed = true;
        assert_eq!(ranks.notify_commit(&schema, &created), [WatchId(1)]);

        let h_open = hash_canonical_value(&CanonicalValue::String("open".into()));
        let mut eq_rs = ReadSet::new();
        eq_rs.record_indexed_eq(id_val, h_open);
        assert!(replay_matches(val_commit.clone(), &eq_rs));
        assert!(replay_matches(val_commit.clone(), &range_rs(id_val, &[0x00], &[0xFF])));
        assert!(!replay_matches(val_commit, &range_rs(id_other, &[0x00], &[0xFF])));

        // CrossProc replay (`entry_matches_cross_proc`): Note touched -> matches `id_val` range, NOT `id_other`!
        let cp = elmdb_engine::CrossProcCommitSummary {
            seq: 2,
            prev_seq: 1,
            schema_epoch: schema.epoch,
            touched_types: vec![note_tid],
            touched_rel_kinds: Vec::new(),
            touched_entities: None,
        };
        let mut idx_cp = InvalidationIndex::new(1, schema.epoch);
        assert!(!idx_cp.register_after_read(WatchId(4), 1, schema.epoch, &all, &schema).0);
        assert_eq!(idx_cp.apply_cross_process_snapshot(&schema, 2, 0, Some(vec![cp])), [WatchId(4)]);
        assert!(
            idx_cp.register_after_read(WatchId(1), 1, schema.epoch, &range_rs(id_val, &[0x00], &[0xFF]), &schema).0
        );
        assert!(
            !idx_cp.register_after_read(WatchId(2), 1, schema.epoch, &range_rs(id_other, &[0x00], &[0xFF]), &schema).0,
            "CrossProc touching Note must NOT invalidate Other index range"
        );
        // CrossProc touching `other_tid` matches `id_other`!
        let cp_other = elmdb_engine::CrossProcCommitSummary {
            seq: 3,
            prev_seq: 2,
            schema_epoch: schema.epoch,
            touched_types: vec![other_tid],
            touched_rel_kinds: Vec::new(),
            touched_entities: None,
        };
        let _ = idx_cp.apply_cross_process_snapshot(&schema, 3, 0, Some(vec![cp_other]));
        assert!(
            idx_cp.register_after_read(WatchId(3), 2, schema.epoch, &range_rs(id_other, &[0x00], &[0xFF]), &schema).0
        );

        // 6. SubDbWrite CommitRing replay (`maint_seq > read_at_maint_seq` + `entry_matches_subdb_key`):
        //    kills all 8 mutants at `index.rs:839` and `index.rs:1546`!
        let mut idx_sub = InvalidationIndex::new_with_maint_seq(1, schema.epoch, 5);
        let _ = idx_sub.notify_subdb_write_at_maint(1, schema.epoch, (5, 6), id_vec, &[0x01, 0x05]);
        assert!(
            idx_sub
                .register_after_read_with_maint(
                    WatchId(10),
                    1,
                    5,
                    schema.epoch,
                    &range_rs(id_vec, &[0x01], &[0x02]),
                    &schema
                )
                .0,
            "maint=5 < 6 with matching id_vec & range must be stale"
        );
        assert!(
            !idx_sub
                .register_after_read_with_maint(
                    WatchId(11),
                    1,
                    6,
                    schema.epoch,
                    &range_rs(id_vec, &[0x01], &[0x02]),
                    &schema
                )
                .0,
            "maint=6 == 6 already saw SubDbWrite, must NOT be stale"
        );
        assert!(
            !idx_sub
                .register_after_read_with_maint(
                    WatchId(12),
                    1,
                    5,
                    schema.epoch,
                    &range_rs(id_vec, &[0x02], &[0x03]),
                    &schema
                )
                .0,
            "non-overlapping range on id_vec must NOT be stale"
        );
        assert!(
            !idx_sub
                .register_after_read_with_maint(
                    WatchId(13),
                    1,
                    5,
                    schema.epoch,
                    &range_rs(id_other, &[0x01], &[0x02]),
                    &schema
                )
                .0,
            "different index_id (id_other != id_vec) must NOT be stale"
        );
    }

    #[test]
    fn cross_proc_summary_invalidates_matching_rank_index_only() {
        use std::collections::BTreeMap;

        use elmdb_engine::{RawEndpoint, RawIndex, RawIndexKind, RawRelation, RawSchema, RawType};

        let mut note_indexes = BTreeMap::new();
        note_indexes.insert(
            "rank_link".into(),
            RawIndex { kind: RawIndexKind::Rank { relations: vec!["LINK".into()], weighted: false } },
        );
        note_indexes.insert(
            "rank_other".into(),
            RawIndex { kind: RawIndexKind::Rank { relations: vec!["OTHER".into()], weighted: false } },
        );
        let mut types = BTreeMap::new();
        types.insert("Note".into(), RawType { fields: BTreeMap::new(), indexes: note_indexes, ..Default::default() });
        let mut relations = BTreeMap::new();
        relations.insert(
            "LINK".into(),
            RawRelation {
                endpoints: vec![RawEndpoint { source: "Note".into(), target: "Note".into() }],
                ..Default::default()
            },
        );
        relations.insert(
            "OTHER".into(),
            RawRelation {
                endpoints: vec![RawEndpoint { source: "Note".into(), target: "Note".into() }],
                ..Default::default()
            },
        );
        let (schema, _) = CompiledSchema::compile(&RawSchema { types, relations }, None).unwrap();
        let link_rk = schema.relation_by_name("LINK").unwrap().id;
        let id_link = schema.indexes.iter().find(|i| i.name == "rank_link").unwrap().id;
        let id_other = schema.indexes.iter().find(|i| i.name == "rank_other").unwrap().id;

        let mut idx = InvalidationIndex::new(1, schema.epoch);
        for (wid, index_id) in [(WatchId(1), id_link), (WatchId(2), id_other)] {
            let mut rs = ReadSet::new();
            rs.record_subdb_range(index_id, &[0x00], &[0xFF]);
            let (stale, _) = idx.register_after_read(wid, 1, schema.epoch, &rs, &schema);
            assert!(!stale);
        }

        let cp = elmdb_engine::CrossProcCommitSummary {
            seq: 2,
            prev_seq: 1,
            schema_epoch: schema.epoch,
            touched_types: Vec::new(),
            touched_rel_kinds: vec![link_rk],
            touched_entities: None,
        };
        let invalidated = idx.apply_cross_process_snapshot(&schema, 2, 0, Some(vec![cp]));
        assert_eq!(
            invalidated,
            vec![WatchId(1)],
            "LINK-specific rank index must be invalidated when LINK changes, and OTHER must not"
        );
        let mut all = ReadSet::new();
        all.record_all_entities();
        assert!(idx.register_after_read(WatchId(3), 1, schema.epoch, &all, &schema).0);
        let mut unrelated = ReadSet::new();
        unrelated.record_edge_adj(EntityKey(1), &[schema.relation_by_name("OTHER").unwrap().id], EdgeDir::Out);
        assert!(!idx.register_after_read(WatchId(4), 1, schema.epoch, &unrelated, &schema).0);
    }
}

/// Every kind of read against every kind of commit, on both paths that decide whether a watch wakes: a commit that
/// arrives while the watch is registered, and one that is replayed because it landed while the watch was being read.
#[cfg(test)]
mod wake_tests {
    use std::collections::BTreeMap;

    use elmdb_engine::{
        FieldMask, RawEndpoint, RawField, RawFieldKind, RawIndex, RawIndexKind, RawRelation, RawSchema, RawType,
        RelKey, RowHeader,
    };
    use elmdb_projections::order::{TAG_MISSING, TAG_ORDER};
    use elmdb_query::QueryReadRecorder;

    use super::*;

    const A: EntityKey = EntityKey(1);
    const B: EntityKey = EntityKey(2);
    const X: EntityKey = EntityKey(3);

    fn text(s: &str) -> CanonicalValue {
        CanonicalValue::String(s.into())
    }

    /// Notes with an index of every kind and one field for each, a second type, and two relations between notes.
    struct Fixture {
        schema: CompiledSchema,
        reads: Vec<(&'static str, ReadSet)>,
    }

    impl Fixture {
        fn new() -> Self {
            let value = |field: &str| RawIndexKind::Value {
                fields: vec![field.into()],
                unique: false,
                store_ext_id: true,
                include: Vec::new(),
                preview_field: None,
            };
            let rank = |relations: &[&str]| RawIndexKind::Rank {
                relations: relations.iter().map(|r| (*r).into()).collect(),
                weighted: false,
            };
            let ty = |fields: &[&str], indexes: Vec<(&str, RawIndexKind)>| RawType {
                fields: fields
                    .iter()
                    .map(|f| ((*f).into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false }))
                    .collect(),
                indexes: indexes.into_iter().map(|(name, kind)| (name.into(), RawIndex { kind })).collect(),
                ..Default::default()
            };
            let notes = ty(
                &["status", "title", "body", "tag", "vec"],
                vec![
                    ("by_status", value("status")),
                    (
                        "by_title",
                        RawIndexKind::Order { field: "title".into(), locale: "en".into(), store_ext_id: true },
                    ),
                    ("by_body", RawIndexKind::Text { fields: vec![("body".into(), 1)] }),
                    ("by_tag", RawIndexKind::Trigram { fields: vec!["tag".into()] }),
                    (
                        "by_vec",
                        RawIndexKind::Vector { fields: vec!["vec".into()], dims: 2, quantization: "sq8".into() },
                    ),
                    ("by_links", rank(&["LINK"])),
                    ("by_links_and_cites", rank(&["LINK", "CITE"])),
                ],
            );
            let between_notes = || RawRelation {
                endpoints: vec![RawEndpoint { source: "Note".into(), target: "Note".into() }],
                ..Default::default()
            };
            let raw = RawSchema {
                types: [("Note".into(), notes), ("Other".into(), ty(&["k"], vec![("by_k", value("k"))]))].into(),
                relations: [("LINK".into(), between_notes()), ("CITE".into(), between_notes())].into(),
            };
            let schema = CompiledSchema::compile(&raw, None).unwrap().0;
            let mut fixture = Self { schema, reads: Vec::new() };
            fixture.add_reads();
            fixture
        }

        fn ty(&self, name: &str) -> TypeId {
            self.schema.type_by_name(name).unwrap().id
        }

        fn relation(&self, name: &str) -> RelKindId {
            self.schema.relation_by_name(name).unwrap().id
        }

        fn index(&self, name: &str) -> IndexId {
            self.schema.indexes.iter().find(|i| i.name == name).unwrap().id
        }

        fn add_reads(&mut self) {
            let (link, cite) = (self.relation("LINK"), self.relation("CITE"));
            for (name, entity, kinds, dir) in [
                ("links out of a", A, vec![link], EdgeDir::Out),
                ("links into a", A, vec![link], EdgeDir::In),
                ("links out of b", B, vec![link], EdgeDir::Out),
                ("links into b", B, vec![link], EdgeDir::In),
                ("cites out of a", A, vec![cite], EdgeDir::Out),
                ("anything out of b", B, vec![], EdgeDir::Out),
                ("anything around b", B, vec![], EdgeDir::Both),
            ] {
                self.add_read(name, |read| read.record_edge_adj(entity, &kinds, dir));
            }
            for (name, index, value) in [
                ("status is open", "by_status", "open"),
                ("status is done", "by_status", "done"),
                ("k is open", "by_k", "open"),
            ] {
                let index = self.index(index);
                self.add_read(name, |read| read.record_indexed_eq(index, hash_canonical_value(&text(value))));
            }
            for (name, index, low, high) in [
                ("statuses", "by_status", 0x00, 0xFF),
                ("titles", "by_title", TAG_ORDER, TAG_ORDER + 1),
                ("notes without a title", "by_title", TAG_MISSING, TAG_MISSING + 1),
                ("words of bodies", "by_body", 0x00, 0xFF),
                ("trigrams of tags", "by_tag", 0x00, 0xFF),
                ("vectors", "by_vec", 0x00, 0xFF),
                ("rank by links", "by_links", 0x00, 0xFF),
                ("rank by links and cites", "by_links_and_cites", 0x00, 0xFF),
                ("ks", "by_k", 0x00, 0xFF),
            ] {
                let index = self.index(index);
                self.add_read(name, |read| read.record_subdb_range(index, &[low], &[high]));
            }
            let note = self.ty("Note");
            self.add_read("which notes exist", |read| read.record_type_scan(note));
            self.add_read("what exists", |read| read.record_all_entities());
            let title = self.schema.type_by_name("Note").unwrap().field_by_name("title").unwrap().id;
            let mut only_title = FieldMask::empty();
            only_title.insert(title);
            self.add_read("the title of a", |read| read.record_point_entity(A, &only_title));
            self.add_read("all of a", |read| read.record_point_entity_all_fields(A));
            self.add_read("all of b", |read| read.record_point_entity_all_fields(B));
            self.add_read("titles up to m", |read| {
                read.record_topk_watermark(note, title, OrderDir::Asc, &text("m"), B);
            });
        }

        fn add_read(&mut self, name: &'static str, record: impl FnOnce(&mut ReadSet)) {
            let mut read = ReadSet::new();
            record(&mut read);
            self.reads.push((name, read));
        }

        fn register_all(&self, idx: &mut InvalidationIndex, seq: u64) {
            for (i, (name, read)) in self.reads.iter().enumerate() {
                let (stale, others) =
                    idx.register_after_read(WatchId(i as u64), seq, self.schema.epoch, read, &self.schema);
                assert!(!stale && others.is_empty(), "{name}");
            }
        }

        /// The reads that `woken` names, in the order they were declared. A watch must not be named twice.
        fn names(&self, mut woken: Vec<WatchId>) -> Vec<&'static str> {
            woken.sort_unstable();
            woken.into_iter().map(|id| self.reads[id.0 as usize].0).collect()
        }

        /// The reads that are stale if the one commit in `idx` landed after them.
        fn stale(&self, idx: &mut InvalidationIndex) -> Vec<&'static str> {
            let epoch = self.schema.epoch;
            self.reads
                .iter()
                .filter(|(_, read)| idx.register_after_read(WatchId(0), 0, epoch, read, &self.schema).0)
                .map(|(name, _)| *name)
                .collect()
        }

        /// A row with these fields. They all exist in the type, so an index must look at which ones changed.
        fn row(&self, ty: &str, fields: &[(&str, &str)]) -> PackedRow {
            let ty = self.schema.type_by_name(ty).unwrap();
            let fields: BTreeMap<_, _> =
                fields.iter().map(|(f, v)| (ty.field_by_name(f).unwrap().id, text(v))).collect();
            PackedRow {
                header: RowHeader::new(ty.id, fields.len() as u16, "e".into(), 1, 0, 0, 0),
                fields,
                extra: BTreeMap::new(),
            }
        }

        fn commit(&self, entity_deltas: Vec<EntityDelta>, edge_deltas: Vec<EdgeDelta>) -> CommitDeltaSummary {
            let mut touched_types = TypeMask::empty();
            for delta in &entity_deltas {
                touched_types.insert(delta.type_id);
            }
            CommitDeltaSummary {
                seq: 1,
                prev_seq: 0,
                maint_seq: 0,
                schema_epoch: self.schema.epoch,
                touched_types,
                touched_rel_kinds: edge_deltas.iter().map(|d| d.kind).collect(),
                entity_deltas,
                edge_deltas,
            }
        }

        /// Note `a` before and after one field took a new value.
        fn patch(&self, field: &str, before: Option<&str>, after: &str) -> EntityDelta {
            let full = [("status", "open"), ("title", "alpha"), ("body", "words"), ("tag", "rust"), ("vec", "v")];
            let row = |value: Option<&str>| {
                let fields: Vec<_> = full
                    .iter()
                    .filter_map(|&(f, v)| if f == field { value.map(|v| (f, v)) } else { Some((f, v)) })
                    .collect();
                self.row("Note", &fields)
            };
            let mut changed_fields = FieldMask::empty();
            changed_fields.insert(self.schema.type_by_name("Note").unwrap().field_by_name(field).unwrap().id);
            EntityDelta {
                key: A,
                type_id: self.ty("Note"),
                before: Some(Arc::new(row(before))),
                after: Some(Arc::new(row(Some(after)))),
                changed_fields,
                liveness_changed: false,
            }
        }

        /// An edge from `a` to `b` that is new, or gone.
        fn edge(&self, relation: &str, exists: bool) -> EdgeDelta {
            let kind = self.relation(relation);
            let edge = PackedEdge { key: RelKey(1), kind, src: A, dst: B, weight: 1.0, created_at_ms: 0, info: None };
            let (before, after) = if exists { (None, Some(edge)) } else { (Some(edge), None) };
            EdgeDelta { key: RelKey(1), kind, before, after }
        }
    }

    #[test]
    fn a_watch_wakes_for_the_commits_that_touch_what_it_read_and_no_others() {
        let f = Fixture::new();
        // Trashing changes no field, so what it touches follows from the row alone.
        let mut trash = f.patch("status", Some("open"), "open");
        trash.changed_fields = FieldMask::empty();
        trash.liveness_changed = true;
        Arc::make_mut(trash.after.as_mut().unwrap()).header.set_trashed(true);
        let new_other = || EntityDelta {
            key: X,
            type_id: f.ty("Other"),
            before: None,
            after: Some(Arc::new(f.row("Other", &[("k", "open")]))),
            changed_fields: FieldMask::empty(),
            liveness_changed: true,
        };
        let around_a_link: &[&str] =
            &["links out of a", "links into b", "anything around b", "rank by links", "rank by links and cites"];

        for (what, summary, expected) in [
            ("link a to b", f.commit(vec![], vec![f.edge("LINK", true)]), around_a_link),
            ("unlink a from b", f.commit(vec![], vec![f.edge("LINK", false)]), around_a_link),
            (
                "cite b in a",
                f.commit(vec![], vec![f.edge("CITE", true)]),
                &["cites out of a", "anything around b", "rank by links and cites"],
            ),
            (
                "finish a note",
                f.commit(vec![f.patch("status", Some("open"), "done")], vec![]),
                &["status is open", "status is done", "statuses", "all of a"],
            ),
            (
                "rename a note",
                f.commit(vec![f.patch("title", Some("alpha"), "beta")], vec![]),
                &["titles", "the title of a", "all of a", "titles up to m"],
            ),
            (
                "rename a note that comes later",
                f.commit(vec![f.patch("title", Some("nu"), "omega")], vec![]),
                &["titles", "the title of a", "all of a"],
            ),
            (
                "name a note that had no title",
                f.commit(vec![f.patch("title", None, "alpha")], vec![]),
                &["titles", "notes without a title", "the title of a", "all of a", "titles up to m"],
            ),
            (
                "write a body",
                f.commit(vec![f.patch("body", Some("words"), "more")], vec![]),
                &["words of bodies", "all of a"],
            ),
            (
                "tag a note",
                f.commit(vec![f.patch("tag", Some("rust"), "sql")], vec![]),
                &["trigrams of tags", "all of a"],
            ),
            ("embed a note", f.commit(vec![f.patch("vec", Some("v"), "w")], vec![]), &["vectors", "all of a"]),
            (
                "trash a note",
                f.commit(vec![trash], vec![]),
                &[
                    "status is open",
                    "statuses",
                    "titles",
                    "words of bodies",
                    "trigrams of tags",
                    "vectors",
                    "rank by links",
                    "rank by links and cites",
                    "which notes exist",
                    "what exists",
                    "the title of a",
                    "all of a",
                    "titles up to m",
                ],
            ),
            ("create another thing", f.commit(vec![new_other()], vec![]), &["k is open", "ks", "what exists"]),
            // Each half says something that is true of the other type only.
            (
                "finish a note and create another thing",
                f.commit(vec![f.patch("status", Some("open"), "done"), new_other()], vec![]),
                &["status is open", "status is done", "k is open", "statuses", "ks", "what exists", "all of a"],
            ),
        ] {
            let mut live = InvalidationIndex::new(0, f.schema.epoch);
            f.register_all(&mut live, 0);
            assert_eq!(f.names(live.notify_commit(&f.schema, &summary)), expected, "live: {what}");

            let mut late = InvalidationIndex::new(0, f.schema.epoch);
            assert!(late.notify_commit(&f.schema, &summary).is_empty());
            assert_eq!(f.stale(&mut late), expected, "replayed: {what}");
        }
    }

    #[test]
    fn a_commit_of_another_process_wakes_all_that_read_the_types_and_relations_it_names() {
        let f = Fixture::new();
        for (what, types, relations, expected) in [
            (
                "a note",
                vec![f.ty("Note")],
                vec![],
                &[
                    "status is open",
                    "status is done",
                    "statuses",
                    "titles",
                    "notes without a title",
                    "words of bodies",
                    "trigrams of tags",
                    "vectors",
                    "rank by links",
                    "rank by links and cites",
                    "which notes exist",
                    "what exists",
                    "titles up to m",
                ][..],
            ),
            ("another thing", vec![f.ty("Other")], vec![], &["k is open", "ks", "what exists"]),
            (
                "a cite",
                vec![],
                vec![f.relation("CITE")],
                &["cites out of a", "anything out of b", "anything around b", "rank by links and cites", "what exists"],
            ),
            ("nothing", vec![], vec![], &[]),
        ] {
            let summary = CrossProcCommitSummary {
                seq: 1,
                prev_seq: 0,
                schema_epoch: f.schema.epoch,
                touched_types: types,
                touched_rel_kinds: relations,
                touched_entities: Some(vec![]),
            };
            let mut live = InvalidationIndex::new(0, f.schema.epoch);
            f.register_all(&mut live, 0);
            assert_eq!(f.names(live.apply_cross_proc_summary(&f.schema, &summary)), expected, "live: {what}");

            let mut late = InvalidationIndex::new(0, f.schema.epoch);
            assert!(late.apply_cross_proc_summary(&f.schema, &summary).is_empty());
            assert_eq!(f.stale(&mut late), expected, "replayed: {what}");
        }
    }

    #[test]
    fn a_range_holds_its_low_key_and_not_its_high_one() {
        let schema = CompiledSchema::empty();
        let index = IndexId(1);
        let read = |low: &[u8], high: &[u8]| {
            let mut read = ReadSet::new();
            read.record_subdb_range(index, low, high);
            read
        };
        // The last range has no upper bound.
        let reads = [read(b"b", b"d"), read(b"b", b"b\0"), read(b"d", b"")];
        for (key, expected) in [
            (&b"a"[..], [false, false, false]),
            (b"b", [true, true, false]),
            (b"b\0", [true, false, false]),
            (b"c\xFF", [true, false, false]),
            (b"d", [false, false, true]),
            (b"\xFF\xFF", [false, false, true]),
        ] {
            for (read, expected) in reads.iter().zip(expected) {
                let mut live = InvalidationIndex::new(0, schema.epoch);
                assert!(!live.register_after_read(WatchId(1), 0, schema.epoch, read, &schema).0);
                assert_eq!(!live.notify_subdb_write(0, schema.epoch, index, key).is_empty(), expected, "{key:?}");

                let mut late = InvalidationIndex::new(0, schema.epoch);
                assert!(late.notify_subdb_write(0, schema.epoch, index, key).is_empty());
                assert_eq!(late.register_after_read(WatchId(1), 0, schema.epoch, read, &schema).0, expected, "{key:?}");
            }
        }
    }

    #[test]
    fn the_ring_counts_an_edge_and_what_is_written_on_it() {
        let f = Fixture::new();
        let mut idx = InvalidationIndex::new(0, f.schema.epoch);
        let mut edge = f.edge("LINK", true);
        idx.notify_commit(&f.schema, &f.commit(vec![], vec![edge.clone(), edge.clone()]));
        assert_eq!(idx.stats().ring_bytes, 2 * size_of::<EdgeDelta>());

        // An edge whose note grew from 10 to 100 bytes keeps both of them.
        edge.before = edge.after.clone();
        edge.before.as_mut().unwrap().info = Some(text(&"x".repeat(10)));
        edge.after.as_mut().unwrap().info = Some(text(&"x".repeat(100)));
        let summary = CommitDeltaSummary { seq: 2, prev_seq: 1, ..f.commit(vec![], vec![edge]) };
        idx.notify_commit(&f.schema, &summary);
        assert_eq!(idx.stats().ring_bytes, 3 * size_of::<EdgeDelta>() + 110);
    }
}
