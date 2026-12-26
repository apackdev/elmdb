//! Deterministic graph analytics suite (zero-alloc `EntityKey(u64)` CSR projections)
//! and Shewchuk's exact order-independent floating-point expansion `ExactSum`.
//!
//! Preserves all 7 v1 graph algorithms:
//! `Ppr`, `WeakComponents`, `Scc` (iterative Tarjan), `TopoSort` (Kahn over condensation),
//! `Leiden` (`leiden-rs 0.8.1`), `Jaccard`, and `AdamicAdar` (`libm::log`).

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrd};

use elmdb_engine::{
    EntityKey, RelKindId, SystemDbs, TypeId, row::decode_row_header_ref, visit_adj_in_with_cursor,
    visit_adj_out_with_cursor,
};
use elmdb_storage::{KvCursor, KvRead, LockScopeId, MetaLock};
use elmdb_wire::{ElmdbError, ErrorCode, Result};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::ir::EdgeDir;

#[inline]
fn check_cancel(cancel: Option<&AtomicBool>) -> Result<()> {
    let Some(flag) = cancel else { return Ok(()) };
    let cancelled = flag.load(AtomicOrd::Relaxed);
    #[cfg(test)]
    phase2_graph_tests::CANCEL_FLAG_READS.set(phase2_graph_tests::CANCEL_FLAG_READS.get() + 1);
    if cancelled {
        return Err(ElmdbError::new(ErrorCode::Cancelled, "query cancelled"));
    }
    Ok(())
}

/// Periodic cancellation check inside tight adjacency-cursor loops (checks every 64 edges).
#[inline]
fn poll_cancel_every_64(seen: &mut usize, cancel: Option<&AtomicBool>) -> Result<()> {
    *seen = seen.wrapping_add(1);
    if (*seen & 63) == 0 {
        check_cancel(cancel)?;
    }
    Ok(())
}

/// Single-receiver watch-dependency sink used by CSR builds and similarity algorithms so
/// callers (e.g. `ExecCtx::recorder`) stream reads directly with zero intermediate `Vec` buffers.
pub(crate) trait GraphReadSink {
    fn on_adj_read(&mut self, node: EntityKey, dir: EdgeDir);
    fn on_links_read(&mut self, _links: usize) {}
    fn on_entity_read(&mut self, entity: EntityKey);
}

struct ClosureReadSink<'a> {
    on_adj: &'a mut dyn FnMut(EntityKey, EdgeDir),
    on_entity: &'a mut dyn FnMut(EntityKey),
}

impl GraphReadSink for ClosureReadSink<'_> {
    #[inline]
    fn on_adj_read(&mut self, node: EntityKey, dir: EdgeDir) {
        (self.on_adj)(node, dir);
    }

    #[inline]
    fn on_entity_read(&mut self, entity: EntityKey) {
        (self.on_entity)(entity);
    }
}

// ---------------------------------------------------------------------------
// Shewchuk's Exact Floating-Point Expansion (`ExactSum`)
// ---------------------------------------------------------------------------

/// `2^-512` (biased exponent `1023 - 512 = 0x1ff`): exact power-of-two downscale for large values
/// (`|x| >= 2^512`), preventing intermediate `f64` overflow with zero rounding error.
const EXACT_SCALE_DOWN: f64 = f64::from_bits(0x1ff0_0000_0000_0000);
/// `2^+512` (biased exponent `1023 + 512 = 0x5ff`): exact inverse of `EXACT_SCALE_DOWN`.
const EXACT_SCALE_UP: f64 = f64::from_bits(0x5ff0_0000_0000_0000);
/// `2^-572` (biased exponent `1023 - 572 = 0x1c3`): `(p * EXACT_LOW_GUARD).is_normal()` iff
/// `|p| >= 2^-450`, guaranteeing `|p * 2^-512| >= 2^-962` (all 53 mantissa bits `>= 2^-1014`,
/// strictly `256x` larger than `f64::MIN_POSITIVE = 2^-1022`).
const EXACT_LOW_GUARD: f64 = f64::from_bits(0x1c30_0000_0000_0000);

#[derive(Debug, Clone)]
enum ShewchukParts {
    Inline { buf: [f64; 2], len: u8 },
    Heap(Vec<f64>),
}

impl Default for ShewchukParts {
    fn default() -> Self {
        Self::Inline { buf: [0.0; 2], len: 0 }
    }
}

#[derive(Debug, Default, Clone)]
struct ShewchukBand {
    parts: ShewchukParts,
}

impl ShewchukBand {
    #[inline]
    fn as_slice(&self) -> &[f64] {
        match &self.parts {
            ShewchukParts::Inline { buf, len } => &buf[..usize::from(*len)],
            ShewchukParts::Heap(v) => v.as_slice(),
        }
    }

    fn add(&mut self, mut x: f64) {
        if x == 0.0 {
            return;
        }
        match &mut self.parts {
            ShewchukParts::Inline { buf, len } => {
                let n = usize::from(*len);
                let mut write = 0usize;
                for read in 0..n {
                    let mut y = buf[read];
                    // When `|x| == |y|`, IEEE-754 `x + y` is exact (`lost == 0.0`) regardless of swap order.
                    // mutant-skip: replace < with <= in ShewchukBand::add
                    if x.abs() < y.abs() {
                        std::mem::swap(&mut x, &mut y);
                    }
                    let sum = x + y;
                    let lost = y - (sum - x);
                    if lost != 0.0 {
                        buf[write] = lost;
                        write += 1;
                    }
                    x = sum;
                }
                if x != 0.0 {
                    if write < 2 {
                        buf[write] = x;
                        *len = (write + 1) as u8;
                    } else {
                        let mut v = Vec::with_capacity(4);
                        v.extend_from_slice(&buf[..2]);
                        v.push(x);
                        self.parts = ShewchukParts::Heap(v);
                    }
                } else {
                    *len = write as u8;
                }
            }
            ShewchukParts::Heap(v) => {
                let mut write = 0usize;
                for read in 0..v.len() {
                    let mut y = v[read];
                    // When `|x| == |y|`, IEEE-754 `x + y` is exact (`lost == 0.0`) regardless of swap order.
                    // mutant-skip: replace < with <= in ShewchukBand::add
                    if x.abs() < y.abs() {
                        std::mem::swap(&mut x, &mut y);
                    }
                    let sum = x + y;
                    let lost = y - (sum - x);
                    if lost != 0.0 {
                        v[write] = lost;
                        write += 1;
                    }
                    x = sum;
                }
                v.truncate(write);
                if x != 0.0 {
                    v.push(x);
                }
            }
        }
    }

    fn total(&self) -> f64 {
        let mut parts = self.as_slice().iter().rev();
        let mut total = parts.next().copied().unwrap_or(0.0);
        let mut lost = 0.0;
        for &part in parts.by_ref() {
            let larger = total;
            total = larger + part;
            lost = part - (total - larger);
            if lost != 0.0 {
                break;
            }
        }
        // No part is 0, and there is one left only after a loss, so both have a sign.
        if let Some(&below) = parts.next()
            && lost.is_sign_negative() == below.is_sign_negative()
        {
            let twice = lost * 2.0;
            let other = total + twice;
            if twice == other - total {
                total = other;
            }
        }
        total + 0.0
    }
}

/// Order-independent exact floating-point accumulator (two-band scaled Shewchuk expansion),
/// immune to intermediate `f64` overflow and rounding once to nearest-even.
#[derive(Debug, Default, Clone)]
pub struct ExactSum {
    low: ShewchukBand,
    high: ShewchukBand,
}

impl ExactSum {
    /// Adds `x` to the expansion. Returns `false` (leaving the accumulator unchanged) only if `x` is
    /// non-finite; finite inputs never fail from intermediate overflow.
    pub fn add(&mut self, x: f64) -> bool {
        if !x.is_finite() {
            return false;
        }
        if x == 0.0 {
            return true;
        }
        if (x * EXACT_SCALE_UP).is_infinite() {
            self.high.add(x * EXACT_SCALE_DOWN);
        } else {
            self.low.add(x);
        }
        true
    }

    /// Adds `count` exact copies of `x` in `O(log count)` time (at most 64 exact power-of-two
    /// doublings), routing large values through `self.high` (`2^-512`-scaled) so `count * x`
    /// overflowing `f64::MAX` while the overall sum cancels to finite remains bit-identical to
    /// calling `add(x)` `count` times!
    pub fn add_repeated(&mut self, x: f64, count: u64) -> bool {
        if !x.is_finite() {
            return false;
        }
        if count == 0 {
            return true;
        }
        let mut rem = count;
        if (x * EXACT_SCALE_UP).is_infinite() {
            // `|x| >= 2^512`: `x * 2^-512` has exponent <= 511, so doubling up to 64 times
            // stays < 2^576 << f64::MAX with zero rounding error.
            let mut scaled = x * EXACT_SCALE_DOWN;
            while rem > 0 {
                if (rem & 1) == 1 {
                    self.high.add(scaled);
                }
                rem >>= 1;
                scaled *= 2.0;
            }
        } else {
            // `|x| < 2^512`: doubling up to 64 times stays < 2^576 << f64::MAX with zero
            // rounding error; `self.add(cur)` routes bits that cross `2^512` into `self.high`.
            let mut cur = x;
            while rem > 0 {
                if (rem & 1) == 1 {
                    let _ = self.add(cur);
                }
                rem >>= 1;
                cur *= 2.0;
            }
        }
        true
    }

    fn try_total_raw(&self) -> f64 {
        if self.high.as_slice().is_empty() {
            return self.low.total();
        }
        let mut combined = self.high.clone();
        let mut tiny = ShewchukBand::default();
        for &p in self.low.as_slice() {
            if (p * EXACT_LOW_GUARD).is_normal() {
                combined.add(p * EXACT_SCALE_DOWN);
            } else {
                tiny.add(p);
            }
        }
        let mid = combined.total();
        if mid == 0.0 {
            return tiny.total();
        }
        if combined.as_slice().iter().all(|&p| (p * EXACT_SCALE_UP).is_finite()) {
            for &p in combined.as_slice() {
                tiny.add(p * EXACT_SCALE_UP);
            }
            return tiny.total();
        }
        let tiny_total = tiny.total();
        if tiny_total != 0.0 {
            // `f64::MIN_POSITIVE` (`2^-1022`) is strictly smaller than the lowest mantissa bit
            // (`2^-1014`) of any term in `combined`, so it breaks exact half-ULP ties without
            // ever canceling or flipping any non-zero residual in `combined`.
            combined.add(tiny_total.signum() * f64::MIN_POSITIVE);
        }
        combined.total() * EXACT_SCALE_UP
    }

    /// Returns the exact nearest-even finite `f64` sum, or `None` if the true mathematical sum
    /// overflows finite `f64` (order-independent across all permutations).
    pub fn try_total(&self) -> Option<f64> {
        let v = self.try_total_raw();
        v.is_finite().then_some(v)
    }

    pub fn total(&self) -> f64 {
        self.try_total_raw()
    }
}

// ---------------------------------------------------------------------------
// Zero-Alloc `EntityKey(u64)` CSR Graph Projection
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct CsrGraph {
    /// Sorted ascending `EntityKey`s (use [`Self::idx_of`] for O(log V) lookup with zero map heap overhead).
    pub keys: Vec<EntityKey>,
    pub offsets: Vec<u32>,
    pub targets: Vec<u32>,
    pub weights: Option<Vec<f64>>,
}

/// Budgets and read-tracking callbacks for CSR builds and neighborhood similarity queries.
pub struct GraphBuildOpts<'a> {
    pub max_heap_bytes: usize,
    pub cancel: Option<&'a AtomicBool>,
    pub include_trashed: bool,
}

impl Default for GraphBuildOpts<'_> {
    fn default() -> Self {
        Self { max_heap_bytes: crate::exec::DEFAULT_MAX_HEAP_BYTES, cancel: None, include_trashed: false }
    }
}

impl CsrGraph {
    /// Approximate heap footprint of this CSR graph in bytes (for `ExecBudgets::max_heap_bytes`).
    pub fn heap_bytes(&self) -> usize {
        let keys_b = self.keys.len().saturating_mul(8);
        let off_b = self.offsets.len().saturating_mul(4);
        let tgt_b = self.targets.len().saturating_mul(4);
        let wt_b = self.weights.as_ref().map_or(0, |w| w.len().saturating_mul(8));
        keys_b.saturating_add(off_b).saturating_add(tgt_b).saturating_add(wt_b)
    }

    /// O(log V) index lookup on sorted `keys` with zero hash-table heap overhead.
    #[inline]
    pub fn idx_of(&self, k: EntityKey) -> Option<usize> {
        self.keys.binary_search(&k).ok()
    }

    /// Builds a deterministic CSR subgraph induced by `nodes` (sorted ascending by `EntityKey`)
    /// directly from `adj_out` with zero string allocations, respecting `max_heap_bytes` and `cancel`.
    pub fn build<R: KvRead>(
        txn: &R,
        dbs: &SystemDbs,
        nodes: Vec<EntityKey>,
        rel_kinds: &[RelKindId],
        weighted: bool,
        max_heap_bytes: usize,
    ) -> Result<Self> {
        Self::build_tracked(
            txn,
            dbs,
            nodes,
            rel_kinds,
            weighted,
            &GraphBuildOpts { max_heap_bytes, cancel: None, include_trashed: true },
            &mut |_| {},
            &mut |_| {},
        )
    }

    /// Tracked CSR subgraph builder invoking `on_adj_read(u)` for every node whose adjacency list is scanned
    /// and `on_entity_read(u)` when checking live/trashed visibility (`!opts.include_trashed`).
    #[allow(clippy::too_many_arguments)]
    pub fn build_tracked<R: KvRead>(
        txn: &R,
        dbs: &SystemDbs,
        nodes: Vec<EntityKey>,
        rel_kinds: &[RelKindId],
        weighted: bool,
        opts: &GraphBuildOpts<'_>,
        on_adj_read: &mut dyn FnMut(EntityKey),
        on_entity_read: &mut dyn FnMut(EntityKey),
    ) -> Result<Self> {
        let mut on_adj = |u, _| on_adj_read(u);
        let mut sink = ClosureReadSink { on_adj: &mut on_adj, on_entity: on_entity_read };
        Self::build_tracked_with_sink(txn, dbs, nodes, rel_kinds, weighted, opts, &mut sink)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn build_tracked_with_sink<R: KvRead, S: GraphReadSink>(
        txn: &R,
        dbs: &SystemDbs,
        mut nodes: Vec<EntityKey>,
        rel_kinds: &[RelKindId],
        weighted: bool,
        opts: &GraphBuildOpts<'_>,
        sink: &mut S,
    ) -> Result<Self> {
        check_cancel(opts.cancel)?;
        nodes.sort_unstable();
        nodes.dedup();
        if !opts.include_trashed {
            let mut write = 0usize;
            for read in 0..nodes.len() {
                check_cancel(opts.cancel)?;
                let k = nodes[read];
                if is_entity_live(txn, dbs, k, false, sink)? {
                    nodes[write] = k;
                    write += 1;
                }
            }
            nodes.truncate(write);
            nodes.shrink_to_fit();
        }
        let n = nodes.len();
        let mut approx_bytes = n.saturating_mul(12);
        if approx_bytes > opts.max_heap_bytes {
            return Err(ElmdbError::new(ErrorCode::ResourceLimit, "graph projection exceeds memory budget"));
        }

        let mut offsets = Vec::with_capacity(n + 1);
        offsets.push(0u32);
        let mut targets = Vec::new();
        let mut weights = weighted.then(Vec::new);

        let mut adj_cur = txn.cursor(dbs.adj)?;
        // For small induced subsets, a handful of point probes can rule out
        // every internal edge without walking (and paging in) large fanouts.
        let mut may_have_edges = n > 8;
        if !may_have_edges {
            for &node in &nodes {
                sink.on_adj_read(node, EdgeDir::In);
                if elmdb_engine::has_incoming_edges(&mut adj_cur, node)? {
                    may_have_edges = true;
                    break;
                }
            }
        }
        for (step_idx, &u_key) in nodes.iter().enumerate() {
            if step_idx & 63 == 0 {
                check_cancel(opts.cancel)?;
            }
            sink.on_adj_read(u_key, EdgeDir::Out);
            if !may_have_edges {
                offsets.push(0);
                continue;
            }
            // Keep only induced edges. A vertex may have millions of neighbors
            // outside this projection. Poll even when every edge is rejected.
            let begin = targets.len();
            let mut edges = Vec::new();
            let mut examined = 0usize;
            visit_adj_out_with_cursor(&mut adj_cur, u_key, rel_kinds, |dst, w, _| {
                examined += 1;
                if examined & 255 == 0 {
                    check_cancel(opts.cancel)?;
                }
                let Ok(v_idx) = nodes.binary_search(&dst) else {
                    return Ok(());
                };
                if weighted && (!w.is_finite() || w <= 0.0) {
                    return Ok(());
                }
                approx_bytes = approx_bytes.saturating_add(if weighted { 12 } else { 4 });
                let scratch =
                    if weighted { (edges.len() + 1).saturating_mul(std::mem::size_of::<(u32, f64)>()) } else { 0 };
                if approx_bytes.saturating_add(scratch) > opts.max_heap_bytes {
                    return Err(ElmdbError::new(
                        ErrorCode::ResourceLimit,
                        "graph projection edges exceed memory budget",
                    ));
                }
                if weighted {
                    edges.push((v_idx as u32, w));
                } else {
                    targets.push(v_idx as u32);
                }
                Ok(())
            })?;
            sink.on_links_read(examined);
            if let Some(ref mut ws) = weights {
                edges.sort_by_key(|&(v, _)| v);
                for (idx, weight) in edges {
                    targets.push(idx);
                    ws.push(weight);
                }
            } else {
                targets[begin..].sort_unstable();
            }
            offsets.push(
                u32::try_from(targets.len())
                    .map_err(|_| ElmdbError::new(ErrorCode::ResourceLimit, "graph edge count exceeds u32"))?,
            );
        }

        targets.shrink_to_fit();
        if let Some(ref mut ws) = weights {
            ws.shrink_to_fit();
        }
        Ok(Self { keys: nodes, offsets, targets, weights })
    }

    pub fn node_count(&self) -> usize {
        self.keys.len()
    }

    pub fn out(&self, v: usize) -> &[u32] {
        &self.targets[self.offsets[v] as usize..self.offsets[v + 1] as usize]
    }

    pub fn out_weights(&self, v: usize) -> Option<&[f64]> {
        self.weights.as_ref().map(|ws| &ws[self.offsets[v] as usize..self.offsets[v + 1] as usize])
    }
}

/// Identifies the node set for an epoch-cached immutable [`CsrGraph`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CsrSourceKey {
    Type { type_id: TypeId, include_trashed: bool },
    Nodes { include_trashed: bool, nodes: Vec<EntityKey> },
}

/// Full structural + snapshot key for [`CsrCache`] (exact equality, isolated by [`LockScopeId`]).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CsrCacheKey {
    pub scope: LockScopeId,
    pub schema_epoch: u64,
    pub commit_seq: u64,
    pub txnid: u64,
    pub source: CsrSourceKey,
    pub rel_kinds: Vec<RelKindId>,
    pub weighted: bool,
}

const DEFAULT_CSR_CACHE_MAX_ENTRIES: usize = 8;
const DEFAULT_CSR_CACHE_MAX_BYTES: usize = 64 * 1024 * 1024;

struct CsrCacheInner {
    max_entries: usize,
    max_bytes: usize,
    scope_versions: FxHashMap<LockScopeId, (u64, u64, u64)>,
    total_bytes: usize,
    /// LRU-ordered entries (back = most recently used); avoids storing `CsrCacheKey` twice.
    entries: Vec<(CsrCacheKey, Arc<CsrGraph>, usize)>,
}

/// Thread-safe, memory-bounded immutable `Arc<CsrGraph>` cache keyed by committed MVCC snapshot
/// `(scope, schema_epoch, commit_seq, txnid)`. Automatically evicts stale snapshots per scope.
pub struct CsrCache {
    inner: MetaLock<CsrCacheInner>,
}

impl Default for CsrCache {
    fn default() -> Self {
        Self::new(DEFAULT_CSR_CACHE_MAX_ENTRIES, DEFAULT_CSR_CACHE_MAX_BYTES)
    }
}

impl CsrCache {
    pub fn new(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            inner: MetaLock::new_in_scope(
                LockScopeId::fresh(),
                CsrCacheInner {
                    max_entries: max_entries.max(1),
                    max_bytes,
                    scope_versions: FxHashMap::default(),
                    total_bytes: 0,
                    entries: Vec::new(),
                },
            ),
        }
    }

    fn evict_stale_for_scope(guard: &mut CsrCacheInner, scope: LockScopeId) {
        let mut evicted_bytes = 0usize;
        guard.entries.retain(|(k, _, b)| {
            if k.scope == scope {
                evicted_bytes = evicted_bytes.saturating_add(*b);
                false
            } else {
                true
            }
        });
        guard.total_bytes = guard.total_bytes.saturating_sub(evicted_bytes);
    }

    fn get_matching(
        &self,
        scope: LockScopeId,
        ver: (u64, u64, u64),
        matches_key: impl Fn(&CsrCacheKey) -> bool,
    ) -> Option<Arc<CsrGraph>> {
        let mut guard = self.inner.lock();
        let current = guard.scope_versions.get(&scope).copied().unwrap_or((0, 0, 0));
        if ver > current {
            Self::evict_stale_for_scope(&mut guard, scope);
            guard.scope_versions.insert(scope, ver);
            return None;
        }
        if ver != current {
            return None;
        }
        if let Some(pos) = guard.entries.iter().position(|(k, _, _)| k.scope == scope && matches_key(k)) {
            let entry = guard.entries.remove(pos);
            let arc = Arc::clone(&entry.1);
            guard.entries.push(entry);
            return Some(arc);
        }
        None
    }

    pub fn get(&self, key: &CsrCacheKey) -> Option<Arc<CsrGraph>> {
        self.get_matching(key.scope, (key.schema_epoch, key.commit_seq, key.txnid), |k| k == key)
    }

    /// Borrowed-slice lookup for `CsrSourceKey::Nodes` so cache hits allocate zero `Vec`s.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn get_by_nodes(
        &self,
        scope: LockScopeId,
        schema_epoch: u64,
        commit_seq: u64,
        txnid: u64,
        include_trashed: bool,
        nodes: &[EntityKey],
        rel_kinds: &[RelKindId],
        weighted: bool,
    ) -> Option<Arc<CsrGraph>> {
        self.get_matching(scope, (schema_epoch, commit_seq, txnid), |k| {
            k.weighted == weighted
                && k.rel_kinds.as_slice() == rel_kinds
                && matches!(
                    &k.source,
                    CsrSourceKey::Nodes { include_trashed: inc, nodes: cached }
                        if *inc == include_trashed && cached.as_slice() == nodes
                )
        })
    }

    pub fn put(&self, key: CsrCacheKey, graph: Arc<CsrGraph>) {
        let bytes = graph.heap_bytes();
        let mut guard = self.inner.lock();
        if bytes > guard.max_bytes {
            return;
        }
        let ver = (key.schema_epoch, key.commit_seq, key.txnid);
        let current = guard.scope_versions.get(&key.scope).copied().unwrap_or((0, 0, 0));
        if ver < current {
            return;
        }
        if ver > current {
            Self::evict_stale_for_scope(&mut guard, key.scope);
            guard.scope_versions.insert(key.scope, ver);
        }
        if let Some(pos) = guard.entries.iter().position(|(k, _, _)| k == &key) {
            let (_, _, old_bytes) = guard.entries.remove(pos);
            guard.total_bytes = guard.total_bytes.saturating_sub(old_bytes);
        }
        while guard.entries.len() >= guard.max_entries || guard.total_bytes.saturating_add(bytes) > guard.max_bytes {
            if guard.entries.is_empty() {
                break;
            }
            let (_, _, ev_bytes) = guard.entries.remove(0);
            guard.total_bytes = guard.total_bytes.saturating_sub(ev_bytes);
        }
        guard.total_bytes = guard.total_bytes.saturating_add(bytes);
        guard.entries.push((key, graph, bytes));
    }

    pub fn clear(&self) {
        let mut guard = self.inner.lock();
        guard.entries.clear();
        guard.scope_versions.clear();
        guard.total_bytes = 0;
    }
}

/// Deterministic canonical community / component grouping:
/// groups ordered largest first, ties by lowest `EntityKey`; members sorted ascending.
pub fn canonical_groups(keys: &[EntityKey], labels: &[u32]) -> Vec<Vec<EntityKey>> {
    let mut by_label: FxHashMap<u32, Vec<EntityKey>> = FxHashMap::default();
    for (&k, &lbl) in keys.iter().zip(labels.iter()) {
        by_label.entry(lbl).or_default().push(k);
    }
    let mut groups: Vec<Vec<EntityKey>> = by_label
        .into_values()
        .map(|mut members| {
            members.sort_unstable();
            members
        })
        .collect();
    groups.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a[0].cmp(&b[0])));
    groups
}

/// #1 Weakly Connected Components (undirected BFS over CSR).
pub fn weak_components(graph: &CsrGraph) -> Vec<Vec<EntityKey>> {
    weak_components_cancellable(graph, None).expect("uncancellable weak_components cannot fail")
}

/// Cancellable Weakly Connected Components (disjoint-set union with path halving over CSR —
/// zero per-node adjacency `Vec` allocations).
pub fn weak_components_cancellable(graph: &CsrGraph, cancel: Option<&AtomicBool>) -> Result<Vec<Vec<EntityKey>>> {
    check_cancel(cancel)?;
    let n = graph.node_count();
    if n == 0 {
        return Ok(Vec::new());
    }
    let mut parent: Vec<u32> = (0..n as u32).collect();
    let mut rank: Vec<u8> = vec![0u8; n];

    #[inline]
    fn find(parent: &mut [u32], mut x: u32) -> u32 {
        while parent[x as usize] != x {
            let p = parent[x as usize];
            parent[x as usize] = parent[p as usize];
            x = parent[x as usize];
        }
        x
    }

    for u in 0..n {
        if u & 0x3FF == 0 {
            check_cancel(cancel)?;
        }
        let ru_base = find(&mut parent, u as u32);
        let mut ru = ru_base;
        for &v in graph.out(u) {
            let rv = find(&mut parent, v);
            if ru != rv {
                match rank[ru as usize].cmp(&rank[rv as usize]) {
                    std::cmp::Ordering::Less => {
                        parent[ru as usize] = rv;
                        ru = rv;
                    }
                    std::cmp::Ordering::Greater => {
                        parent[rv as usize] = ru;
                    }
                    std::cmp::Ordering::Equal => {
                        parent[rv as usize] = ru;
                        rank[ru as usize] = rank[ru as usize].saturating_add(1);
                    }
                }
            }
        }
    }

    let mut labels = vec![0u32; n];
    for (i, slot) in labels.iter_mut().enumerate() {
        if i & 0x3FF == 0 {
            check_cancel(cancel)?;
        }
        *slot = find(&mut parent, i as u32);
    }
    Ok(canonical_groups(&graph.keys, &labels))
}

/// #2 Strongly Connected Components (iterative Tarjan — zero recursion stack overflow!).
pub fn scc(graph: &CsrGraph) -> Vec<Vec<EntityKey>> {
    scc_cancellable(graph, None).expect("uncancellable scc cannot fail")
}

/// Cancellable Strongly Connected Components (iterative Tarjan).
pub fn scc_cancellable(graph: &CsrGraph, cancel: Option<&AtomicBool>) -> Result<Vec<Vec<EntityKey>>> {
    check_cancel(cancel)?;
    let n = graph.node_count();
    if n == 0 {
        return Ok(Vec::new());
    }
    let mut index = vec![u32::MAX; n];
    let mut lowlink = vec![0u32; n];
    let mut on_stack = vec![false; n];
    let mut tarjan_stack: Vec<u32> = Vec::new();
    let mut call_stack: Vec<(u32, usize)> = Vec::new();
    let mut labels = vec![0u32; n];
    let mut cur_index = 0u32;
    let mut cur_comp = 0u32;
    let mut steps = 0usize;

    for start in 0..n {
        if index[start] != u32::MAX {
            continue;
        }
        index[start] = cur_index;
        lowlink[start] = cur_index;
        cur_index += 1;
        tarjan_stack.push(start as u32);
        on_stack[start] = true;
        call_stack.push((start as u32, 0));

        while let Some((v, next_i)) = call_stack.pop() {
            steps += 1;
            if steps & 0x3FF == 0 {
                check_cancel(cancel)?;
            }
            let neighs = graph.out(v as usize);
            if next_i < neighs.len() {
                call_stack.push((v, next_i + 1));
                let w = neighs[next_i];
                if index[w as usize] == u32::MAX {
                    index[w as usize] = cur_index;
                    lowlink[w as usize] = cur_index;
                    cur_index += 1;
                    tarjan_stack.push(w);
                    on_stack[w as usize] = true;
                    call_stack.push((w, 0));
                } else if on_stack[w as usize] {
                    lowlink[v as usize] = lowlink[v as usize].min(index[w as usize]);
                }
            } else {
                if let Some(&(parent, _)) = call_stack.last() {
                    lowlink[parent as usize] = lowlink[parent as usize].min(lowlink[v as usize]);
                }
                if lowlink[v as usize] == index[v as usize] {
                    while let Some(w) = tarjan_stack.pop() {
                        on_stack[w as usize] = false;
                        labels[w as usize] = cur_comp;
                        if w == v {
                            break;
                        }
                    }
                    cur_comp += 1;
                }
            }
        }
    }
    Ok(canonical_groups(&graph.keys, &labels))
}

/// #3 Topological sort over SCC condensation (Kahn's algorithm with deterministic tie-breaking + cycle count).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopoResult {
    pub order: Vec<EntityKey>,
    pub cycles: u32,
}

pub fn topo_sort(graph: &CsrGraph) -> TopoResult {
    topo_sort_cancellable(graph, None).expect("uncancellable topo_sort cannot fail")
}

/// Cancellable topological sort over SCC condensation.
pub fn topo_sort_cancellable(graph: &CsrGraph, cancel: Option<&AtomicBool>) -> Result<TopoResult> {
    check_cancel(cancel)?;
    let n = graph.node_count();
    if n == 0 {
        return Ok(TopoResult { order: Vec::new(), cycles: 0 });
    }
    let comps = scc_cancellable(graph, cancel)?;
    let mut comp_of = vec![0u32; n];
    for (ci, members) in comps.iter().enumerate() {
        for &k in members {
            let idx = graph.idx_of(k).expect("member key exists in graph");
            comp_of[idx] = ci as u32;
        }
    }
    let mut indeg = vec![0u32; comps.len()];
    let mut comp_edges: Vec<Vec<u32>> = vec![Vec::new(); comps.len()];
    let mut cycles = 0u32;

    for (ci, members) in comps.iter().enumerate() {
        if ci & 0x3FF == 0 {
            check_cancel(cancel)?;
        }
        let mut has_cycle = members.len() > 1;
        for &k in members {
            let u = graph.idx_of(k).expect("member key exists in graph");
            for &v in graph.out(u) {
                let to = comp_of[v as usize];
                if to as usize == ci {
                    has_cycle = true;
                } else {
                    comp_edges[ci].push(to);
                    indeg[to as usize] += 1;
                }
            }
        }
        cycles += u32::from(has_cycle);
    }

    let mut ready: BinaryHeap<Reverse<(EntityKey, u32)>> = BinaryHeap::new();
    for (ci, &deg) in indeg.iter().enumerate() {
        if deg == 0 {
            ready.push(Reverse((comps[ci][0], ci as u32)));
        }
    }
    let mut order = Vec::with_capacity(n);
    let mut steps = 0usize;
    while let Some(Reverse((_, ci))) = ready.pop() {
        steps += 1;
        if steps & 0x3FF == 0 {
            check_cancel(cancel)?;
        }
        order.extend_from_slice(&comps[ci as usize]);
        for &to in &comp_edges[ci as usize] {
            indeg[to as usize] -= 1;
            if indeg[to as usize] == 0 {
                ready.push(Reverse((comps[to as usize][0], to)));
            }
        }
    }
    Ok(TopoResult { order, cycles })
}

/// Upper bound on iterative graph analytics rounds (`Ppr`, `Leiden`) to prevent runaway queries.
pub const MAX_GRAPH_ITERATIONS: u32 = 10_000;

/// #4 Personalized PageRank by deterministic power iteration (scores sum to 1.0).
#[derive(Debug, Clone, PartialEq)]
pub struct PprResult {
    pub scores: Vec<(EntityKey, f64)>,
    pub converged: bool,
    pub iterations: u32,
}

pub fn ppr(
    graph: &CsrGraph,
    seeds: &[(EntityKey, f64)],
    damping: f64,
    iterations: u32,
    tolerance: f64,
) -> Result<PprResult> {
    ppr_cancellable(graph, seeds, damping, iterations, tolerance, None)
}

pub fn ppr_cancellable(
    graph: &CsrGraph,
    seeds: &[(EntityKey, f64)],
    damping: f64,
    iterations: u32,
    tolerance: f64,
    cancel: Option<&AtomicBool>,
) -> Result<PprResult> {
    if !damping.is_finite() || !(0.0..1.0).contains(&damping) {
        return Err(ElmdbError::new(ErrorCode::InvalidArgument, "PPR damping must be in [0, 1)"));
    }
    if iterations > MAX_GRAPH_ITERATIONS {
        return Err(ElmdbError::new(
            ErrorCode::InvalidArgument,
            format!("PPR iterations {iterations} exceeds maximum {MAX_GRAPH_ITERATIONS}"),
        ));
    }
    if !tolerance.is_finite() || tolerance < 0.0 {
        return Err(ElmdbError::new(ErrorCode::InvalidArgument, "PPR tolerance must be finite and >= 0"));
    }
    for &(_, w) in seeds {
        if !w.is_finite() || w < 0.0 {
            return Err(ElmdbError::new(ErrorCode::InvalidArgument, "PPR seed weight must be finite and >= 0"));
        }
    }
    let n = graph.node_count();
    if n == 0 {
        return Ok(PprResult { scores: Vec::new(), converged: true, iterations: 0 });
    }
    let uniform = 1.0 / (n as f64);
    let teleport: Option<Vec<f64>> = if seeds.is_empty() {
        None
    } else {
        // Max-weight normalization prevents `seed_sum` overflow (e.g. `[1e308, 1e308]`)!
        let mut max_seed_w = 0.0f64;
        for &(sk, w) in seeds {
            // 0.0 is the identity for max_seed_w.max(w), so w >= 0.0 leaves max_seed_w unchanged.
            // mutant-skip: replace > with >= in ppr_cancellable
            if w > 0.0 && graph.idx_of(sk).is_some() {
                max_seed_w = max_seed_w.max(w);
            }
        }
        if max_seed_w <= 0.0 {
            return Ok(PprResult { scores: Vec::new(), converged: true, iterations: 0 });
        }
        let mut tele = vec![0.0f64; n];
        let mut seed_sum = 0.0f64;
        for &(sk, w) in seeds {
            // nw = 0.0 / max_seed_w adds 0.0 to tele[idx] and seed_sum, leaving normalized teleport unchanged.
            // mutant-skip: replace > with >= in ppr_cancellable
            if w > 0.0
                && let Some(idx) = graph.idx_of(sk)
            {
                let nw = w / max_seed_w;
                tele[idx] += nw;
                seed_sum += nw;
            }
        }
        if seed_sum <= 0.0 {
            return Ok(PprResult { scores: Vec::new(), converged: true, iterations: 0 });
        }
        for t in &mut tele {
            *t /= seed_sum;
        }
        Some(tele)
    };

    // Precompute max-weight normalized out-weights ONLY for weighted graphs (saves 16 B/node unweighted!).
    let norm_out: Option<Vec<(f64, f64)>> = graph.weights.as_ref().map(|_| {
        (0..n)
            .map(|u| {
                let ws = graph.out_weights(u).expect("weighted");
                let max_w = ws.iter().copied().fold(0.0f64, f64::max);
                if max_w <= 0.0 {
                    (0.0, 0.0)
                } else {
                    let s: f64 = ws.iter().map(|&w| w / max_w).sum();
                    (max_w, s)
                }
            })
            .collect()
    });

    let mut scores = match &teleport {
        Some(tele) => tele.clone(),
        None => vec![uniform; n],
    };
    let mut next = vec![0.0f64; n];
    let mut converged = false;
    let mut ran = 0u32;

    for round in 1..=iterations.max(1) {
        check_cancel(cancel)?;
        ran = round;
        next.fill(0.0);
        let mut dangling = 0.0f64;
        for (u, &sc) in scores.iter().enumerate() {
            let out = graph.out(u);
            if let Some(ref no) = norm_out {
                let (max_w, sum_w) = no[u];
                if out.is_empty() || sum_w <= 0.0 {
                    dangling += sc;
                } else {
                    let ws = graph.out_weights(u).expect("weighted");
                    for (&v, &w) in out.iter().zip(ws.iter()) {
                        next[v as usize] += sc * ((w / max_w) / sum_w);
                    }
                }
            } else if out.is_empty() {
                dangling += sc;
            } else {
                let share = sc / (out.len() as f64);
                for &v in out {
                    next[v as usize] += share;
                }
            }
        }
        let tele_weight = (1.0 - damping) + damping * dangling;
        let mut l1 = 0.0f64;
        if let Some(ref tele) = teleport {
            for i in 0..n {
                let val = damping * next[i] + tele_weight * tele[i];
                l1 += (val - scores[i]).abs();
                scores[i] = val;
            }
        } else {
            let base = tele_weight * uniform;
            for i in 0..n {
                let val = damping * next[i] + base;
                l1 += (val - scores[i]).abs();
                scores[i] = val;
            }
        }
        if l1 <= tolerance {
            converged = true;
            break;
        }
    }

    drop(next);
    drop(norm_out);
    drop(teleport);
    let mut out: Vec<(EntityKey, f64)> = graph.keys.iter().copied().zip(scores).collect();
    out.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    Ok(PprResult { scores: out, converged, iterations: ran })
}

/// #5 Leiden community detection (`leiden-rs 0.8.1`, deterministic single-threaded by `seed`,
/// with per-iteration cancellation checks and bounded iteration count).
pub fn leiden_communities(
    graph: &CsrGraph,
    resolution: f64,
    seed: u64,
    iterations: u32,
    cancel: Option<&AtomicBool>,
) -> Result<Vec<Vec<EntityKey>>> {
    if !resolution.is_finite() || resolution <= 0.0 {
        return Err(ElmdbError::new(ErrorCode::InvalidArgument, "Leiden resolution must be > 0"));
    }
    if iterations > MAX_GRAPH_ITERATIONS {
        return Err(ElmdbError::new(
            ErrorCode::InvalidArgument,
            format!("Leiden iterations {iterations} exceeds maximum {MAX_GRAPH_ITERATIONS}"),
        ));
    }
    check_cancel(cancel)?;
    let n = graph.node_count();
    if n == 0 {
        return Ok(Vec::new());
    }
    let max_w = (0..n)
        .filter_map(|u| graph.out_weights(u))
        .flat_map(|ws| ws.iter().copied())
        .filter(|w| w.is_finite())
        .fold(0.0f64, f64::max);
    let scale = if max_w > 0.0 { max_w } else { 1.0 };
    let mut builder = leiden_rs::GraphDataBuilder::new(n);
    for u in 0..n {
        check_cancel(cancel)?;
        let ws = graph.out_weights(u);
        for (idx, &v) in graph.out(u).iter().enumerate() {
            let w = ws.map_or(1.0, |weights| weights[idx]) / scale;
            if w > 0.0 && w.is_finite() {
                // Canonicalize `(a <= b)` so mutual directed edges `u->v` & `v->u` merge cleanly in undirected CSR.
                let v = v as usize;
                builder
                    .add_edge(u.min(v), u.max(v), w)
                    .map_err(|e| ElmdbError::new(ErrorCode::Internal, format!("leiden graph error: {e}")))?;
            }
        }
    }
    let data = builder.build().map_err(|e| ElmdbError::new(ErrorCode::Internal, format!("leiden build error: {e}")))?;
    let max_iters = iterations.max(1) as usize;
    let mut partition = leiden_rs::Partition::new(n);
    for step in 0..max_iters {
        check_cancel(cancel)?;
        let config = leiden_step_config(resolution, seed, step);
        let found = leiden_rs::Leiden::new(config)
            .run_with_initial_partition(&data, partition)
            .map_err(|e| ElmdbError::new(ErrorCode::Internal, format!("leiden run error: {e}")))?;
        partition = found.partition;
    }
    let labels: Vec<u32> = (0..n).map(|v| partition.community_of(v) as u32).collect();
    Ok(canonical_groups(&graph.keys, &labels))
}

fn leiden_step_config(resolution: f64, seed: u64, step: usize) -> leiden_rs::LeidenConfig {
    leiden_rs::LeidenConfig {
        max_iterations: 1,
        resolution,
        seed: Some(seed.wrapping_add(step as u64)),
        ..leiden_rs::LeidenConfig::default()
    }
}

/// Candidate set filter for similarity analytics (`Jaccard` / `AdamicAdar`).
#[derive(Debug, Clone, Copy)]
pub enum SimilarityCandidates<'a> {
    /// All entities in the store (respecting `GraphBuildOpts::include_trashed`).
    Any,
    /// All entities of a single `TypeId` (respecting `GraphBuildOpts::include_trashed`).
    Type(TypeId),
    /// An explicit pre-filtered set of candidate `EntityKey`s.
    Set(&'a FxHashSet<EntityKey>),
}

/// Shared monotonic heap budget enforced by [`BudgetedSet`], [`BudgetedMap`], and [`BudgetedVec`].
///
/// Every allocation or high-water-mark growth charges `budget` *before* mutating the backing
/// container, making unbudgeted working-set growth structurally impossible.
#[derive(Debug, Clone)]
pub(crate) struct HeapBudget {
    used: usize,
    limit: usize,
}

impl HeapBudget {
    pub(crate) fn new(limit: usize) -> Self {
        Self { used: 0, limit }
    }

    pub(crate) fn charge(&mut self, bytes: usize, err_msg: &'static str) -> Result<()> {
        let next = self.used.saturating_add(bytes);
        if next > self.limit {
            return Err(ElmdbError::new(ErrorCode::ResourceLimit, err_msg));
        }
        self.used = next;
        Ok(())
    }

    pub(crate) fn refund(&mut self, bytes: usize) {
        self.used = self.used.saturating_sub(bytes);
    }

    #[cfg(test)]
    pub(crate) fn used(&self) -> usize {
        self.used
    }
}

/// High-water-mark budgeted hash set: backed by `FxHashMap<K, ()>` so insertion performs a single
/// hash lookup via `Entry`, clearing reuses already-charged bucket capacity without double-charging,
/// and growing past `peak_len` charges `ENTRY_BYTES` before inserting.
#[derive(Debug)]
pub(crate) struct BudgetedSet<K, const ENTRY_BYTES: usize> {
    inner: FxHashMap<K, ()>,
    peak_len: usize,
}

impl<K, const ENTRY_BYTES: usize> Default for BudgetedSet<K, ENTRY_BYTES> {
    fn default() -> Self {
        Self { inner: FxHashMap::default(), peak_len: 0 }
    }
}

impl<K: Eq + std::hash::Hash, const ENTRY_BYTES: usize> BudgetedSet<K, ENTRY_BYTES> {
    pub(crate) fn clear(&mut self) {
        self.inner.clear();
    }

    pub(crate) fn len(&self) -> usize {
        self.inner.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    pub(crate) fn iter(&self) -> std::collections::hash_map::Keys<'_, K, ()> {
        self.inner.keys()
    }

    pub(crate) fn insert(&mut self, budget: &mut HeapBudget, key: K, err_msg: &'static str) -> Result<bool> {
        let cur_len = self.inner.len();
        match self.inner.entry(key) {
            Entry::Occupied(_) => Ok(false),
            Entry::Vacant(slot) => {
                if cur_len == self.peak_len {
                    budget.charge(ENTRY_BYTES, err_msg)?;
                    self.peak_len = cur_len + 1;
                }
                slot.insert(());
                Ok(true)
            }
        }
    }
}

/// Budgeted hash map that charges `ENTRY_BYTES` before inserting any new key (single hash via
/// `Entry`, refunding on fallible `build()` error so failed reads never leak budget).
#[derive(Debug)]
pub(crate) struct BudgetedMap<K, V, const ENTRY_BYTES: usize> {
    inner: FxHashMap<K, V>,
}

impl<K, V, const ENTRY_BYTES: usize> Default for BudgetedMap<K, V, ENTRY_BYTES> {
    fn default() -> Self {
        Self { inner: FxHashMap::default() }
    }
}

impl<K: Eq + std::hash::Hash, V, const ENTRY_BYTES: usize> BudgetedMap<K, V, ENTRY_BYTES> {
    pub(crate) fn len(&self) -> usize {
        self.inner.len()
    }

    pub(crate) fn get_or_try_insert_with(
        &mut self,
        budget: &mut HeapBudget,
        key: K,
        err_msg: &'static str,
        build: impl FnOnce() -> Result<V>,
    ) -> Result<&V> {
        match self.inner.entry(key) {
            Entry::Occupied(entry) => Ok(entry.into_mut()),
            Entry::Vacant(slot) => {
                budget.charge(ENTRY_BYTES, err_msg)?;
                match build() {
                    Ok(val) => Ok(slot.insert(val)),
                    Err(err) => {
                        budget.refund(ENTRY_BYTES);
                        Err(err)
                    }
                }
            }
        }
    }

    pub(crate) fn update_or_insert_with(
        &mut self,
        budget: &mut HeapBudget,
        key: K,
        default: impl FnOnce() -> V,
        update: impl FnOnce(&mut V),
        err_msg: &'static str,
    ) -> Result<()> {
        match self.inner.entry(key) {
            Entry::Occupied(mut entry) => {
                update(entry.get_mut());
                Ok(())
            }
            Entry::Vacant(slot) => {
                budget.charge(ENTRY_BYTES, err_msg)?;
                let mut val = default();
                update(&mut val);
                slot.insert(val);
                Ok(())
            }
        }
    }

    pub(crate) fn into_iter(self) -> std::collections::hash_map::IntoIter<K, V> {
        self.inner.into_iter()
    }
}

/// Budgeted `Vec<T>` that charges `len * size_of::<T>()` before materializing elements.
#[derive(Debug)]
pub(crate) struct BudgetedVec<T> {
    inner: Vec<T>,
}

impl<T> BudgetedVec<T> {
    pub(crate) fn from_iter_exact(
        budget: &mut HeapBudget,
        iter: impl ExactSizeIterator<Item = T>,
        err_msg: &'static str,
    ) -> Result<Self> {
        budget.charge(iter.len().saturating_mul(std::mem::size_of::<T>()), err_msg)?;
        Ok(Self { inner: iter.collect() })
    }

    pub(crate) fn into_vec(self) -> Vec<T> {
        self.inner
    }
}

/// Conservative per-entry heap accounting constants for similarity working-set containers.
const META_CACHE_ENTRY_BYTES: usize = 32;
const NEIGHBOR_SET_ENTRY_BYTES: usize = 16;
const JACCARD_COUNT_ENTRY_BYTES: usize = 32;
// Flat per-slot estimate covering the 72 B `(EntityKey, ExactSum)` inline slot + hashbrown load
// factor (`ShewchukParts::Inline` stores up to 2 non-overlapping parts before spilling to `Heap`).
const ADAMIC_ADAR_SCORE_ENTRY_BYTES: usize = 80;

/// Schema-derived structural hint for single-relation, single-direction Jaccard similarity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JaccardCardinalityHint {
    /// General graph (`ManyToMany`, `EdgeDir::Both`, or multi-relation): Phase 2 uses exact
    /// upper-bound pruning (`shared / a`) into a bounded `top_k` heap.
    General,
    /// `rev_dir` degree is structurally `<= 1` (`OneToOne(Out|In)`, `OneToMany(Out)`, `ManyToOne(In)`):
    /// no distinct candidate can share a neighbor with `seed`, so the result is mathematically empty in O(1).
    AlwaysEmpty,
    /// `dir` degree is structurally `<= 1` (`ManyToOne(Out)`, `OneToMany(In)`): `seed` has at most 1
    /// live neighbor `mid` and every live candidate on `adj(mid, rev_dir)` has `a == b == shared == 1`
    /// (`score == 1.0`), streamed directly into an O(top_k) smallest-`EntityKey` heap with zero hash
    /// tables and zero Phase-2 seeks.
    SinglePeerUnique,
}

#[derive(Debug, Clone, Copy)]
struct TopKSimEntry {
    key: EntityKey,
    score: f64,
}

impl PartialEq for TopKSimEntry {
    fn eq(&self, other: &Self) -> bool {
        self.score.to_bits() == other.score.to_bits() && self.key == other.key
    }
}

impl Eq for TopKSimEntry {}

impl PartialOrd for TopKSimEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TopKSimEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Worse element compares Greater so max-heap `peek()` holds the eviction boundary
        // and `into_sorted_vec()` produces final `(score desc, key asc)` order directly.
        other.score.total_cmp(&self.score).then_with(|| self.key.cmp(&other.key))
    }
}

#[inline]
fn push_top_k(heap: &mut BinaryHeap<TopKSimEntry>, top_k: usize, entry: TopKSimEntry) {
    if heap.len() < top_k {
        heap.push(entry);
    } else if let Some(mut worst) = heap.peek_mut()
        // Replacing `*worst` with an equal `Copy` `TopKSimEntry` is a semantic no-op.
        // mutant-skip: replace < with <= in push_top_k
        && entry < *worst
    {
        *worst = entry;
    }
}

fn read_entity_meta_direct<R: KvRead, S: GraphReadSink>(
    txn: &R,
    dbs: &SystemDbs,
    key: EntityKey,
    sink: &mut S,
) -> Result<Option<(bool, TypeId)>> {
    sink.on_entity_read(key);
    match txn.get(dbs.entities, &key.to_ne_bytes())? {
        None => Ok(None),
        Some(raw) => {
            let (hdr, _) = decode_row_header_ref(&raw)?;
            Ok(Some((!hdr.is_trashed(), hdr.type_id)))
        }
    }
}

fn entity_meta_cached<R: KvRead, S: GraphReadSink>(
    txn: &R,
    dbs: &SystemDbs,
    key: EntityKey,
    meta_cache: &mut BudgetedMap<EntityKey, Option<(bool, TypeId)>, META_CACHE_ENTRY_BYTES>,
    budget: &mut HeapBudget,
    sink: &mut S,
) -> Result<Option<(bool, TypeId)>> {
    meta_cache
        .get_or_try_insert_with(budget, key, "similarity entity cache exceeds memory budget", || {
            read_entity_meta_direct(txn, dbs, key, sink)
        })
        .copied()
}

fn is_entity_live<R: KvRead, S: GraphReadSink>(
    txn: &R,
    dbs: &SystemDbs,
    key: EntityKey,
    include_trashed: bool,
    sink: &mut S,
) -> Result<bool> {
    if include_trashed {
        return Ok(true);
    }
    sink.on_entity_read(key);
    let Some(raw) = txn.get(dbs.entities, &key.to_ne_bytes())? else {
        return Ok(false);
    };
    let (hdr, _) = decode_row_header_ref(&raw)?;
    Ok(!hdr.is_trashed())
}

#[allow(clippy::too_many_arguments)]
fn is_entity_live_cached<R: KvRead, S: GraphReadSink>(
    txn: &R,
    dbs: &SystemDbs,
    key: EntityKey,
    include_trashed: bool,
    meta_cache: &mut BudgetedMap<EntityKey, Option<(bool, TypeId)>, META_CACHE_ENTRY_BYTES>,
    budget: &mut HeapBudget,
    sink: &mut S,
) -> Result<bool> {
    if include_trashed {
        return Ok(true);
    }
    Ok(entity_meta_cached(txn, dbs, key, meta_cache, budget, sink)?.is_some_and(|(live, _)| live))
}

#[allow(clippy::too_many_arguments)]
fn candidate_matches<R: KvRead, S: GraphReadSink>(
    txn: &R,
    dbs: &SystemDbs,
    key: EntityKey,
    candidates: SimilarityCandidates<'_>,
    include_trashed: bool,
    meta_cache: &mut BudgetedMap<EntityKey, Option<(bool, TypeId)>, META_CACHE_ENTRY_BYTES>,
    budget: &mut HeapBudget,
    sink: &mut S,
) -> Result<bool> {
    match candidates {
        SimilarityCandidates::Any => {
            if !include_trashed {
                Ok(true)
            } else {
                Ok(entity_meta_cached(txn, dbs, key, meta_cache, budget, sink)?.is_some())
            }
        }
        SimilarityCandidates::Type(tid) => Ok(entity_meta_cached(txn, dbs, key, meta_cache, budget, sink)?
            .is_some_and(|(live, t)| t == tid && (include_trashed || live))),
        SimilarityCandidates::Set(set) => Ok(set.contains(&key)),
    }
}

#[allow(clippy::too_many_arguments)]
fn fill_neighbors_set_tracked<'a, R: KvRead, C: KvCursor<'a>, S: GraphReadSink>(
    txn: &R,
    dbs: &SystemDbs,
    adj_cur: &mut C,
    node: EntityKey,
    rel_kinds: &[RelKindId],
    dir: EdgeDir,
    opts: &GraphBuildOpts<'_>,
    meta_cache: &mut BudgetedMap<EntityKey, Option<(bool, TypeId)>, META_CACHE_ENTRY_BYTES>,
    budget: &mut HeapBudget,
    sink: &mut S,
    out: &mut BudgetedSet<EntityKey, NEIGHBOR_SET_ENTRY_BYTES>,
) -> Result<()> {
    check_cancel(opts.cancel)?;
    sink.on_adj_read(node, dir);
    out.clear();
    let mut seen = 0usize;
    if matches!(dir, EdgeDir::Out | EdgeDir::Both) {
        visit_adj_out_with_cursor(adj_cur, node, rel_kinds, |dst, _, _| {
            poll_cancel_every_64(&mut seen, opts.cancel)?;
            if is_entity_live_cached(txn, dbs, dst, opts.include_trashed, meta_cache, budget, sink)? {
                out.insert(budget, dst, "similarity neighborhood exceeds memory budget")?;
            }
            Ok(())
        })?;
    }
    if matches!(dir, EdgeDir::In | EdgeDir::Both) {
        visit_adj_in_with_cursor(adj_cur, node, rel_kinds, |src, _, _| {
            poll_cancel_every_64(&mut seen, opts.cancel)?;
            if is_entity_live_cached(txn, dbs, src, opts.include_trashed, meta_cache, budget, sink)? {
                out.insert(budget, src, "similarity neighborhood exceeds memory budget")?;
            }
            Ok(())
        })?;
    }
    sink.on_links_read(seen);
    Ok(())
}

/// #6 Jaccard similarity of `seed`'s neighborhood against every candidate entity sharing >= 1 neighbor.
pub fn jaccard_similar<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    candidates: Option<&FxHashSet<EntityKey>>,
    rel_kinds: &[RelKindId],
    dir: EdgeDir,
    seed: EntityKey,
    top_k: usize,
) -> Result<Vec<(EntityKey, f64)>> {
    let filter = match candidates {
        Some(set) => SimilarityCandidates::Set(set),
        None => SimilarityCandidates::Any,
    };
    jaccard_similar_tracked(
        txn,
        dbs,
        filter,
        rel_kinds,
        dir,
        seed,
        top_k,
        &GraphBuildOpts::default(),
        &mut |_, _| {},
        &mut |_| {},
    )
}

#[allow(clippy::too_many_arguments)]
pub fn jaccard_similar_tracked<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    candidates: SimilarityCandidates<'_>,
    rel_kinds: &[RelKindId],
    dir: EdgeDir,
    seed: EntityKey,
    top_k: usize,
    opts: &GraphBuildOpts<'_>,
    on_adj_read: &mut dyn FnMut(EntityKey, EdgeDir),
    on_entity_read: &mut dyn FnMut(EntityKey),
) -> Result<Vec<(EntityKey, f64)>> {
    let mut sink = ClosureReadSink { on_adj: on_adj_read, on_entity: on_entity_read };
    jaccard_similar_with_sink(
        txn,
        dbs,
        candidates,
        rel_kinds,
        dir,
        seed,
        top_k,
        JaccardCardinalityHint::General,
        opts,
        &mut sink,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn jaccard_similar_with_sink<R: KvRead, S: GraphReadSink>(
    txn: &R,
    dbs: &SystemDbs,
    candidates: SimilarityCandidates<'_>,
    rel_kinds: &[RelKindId],
    dir: EdgeDir,
    seed: EntityKey,
    top_k: usize,
    hint: JaccardCardinalityHint,
    opts: &GraphBuildOpts<'_>,
    sink: &mut S,
) -> Result<Vec<(EntityKey, f64)>> {
    if top_k == 0 {
        return Ok(Vec::new());
    }
    check_cancel(opts.cancel)?;
    let single_rel_dir = rel_kinds.len() == 1 && dir != EdgeDir::Both;
    if single_rel_dir && hint == JaccardCardinalityHint::AlwaysEmpty {
        return Ok(Vec::new());
    }
    let mut budget = HeapBudget::new(opts.max_heap_bytes);
    let rev_dir = match dir {
        EdgeDir::Out => EdgeDir::In,
        EdgeDir::In => EdgeDir::Out,
        EdgeDir::Both => EdgeDir::Both,
    };

    if single_rel_dir && hint == JaccardCardinalityHint::SinglePeerUnique {
        // `ManyToOne(Out)` or `OneToMany(In)`: `seed` has at most 1 live neighbor `mid`, and every
        // distinct live candidate `other` on `adj(mid, rev_dir)` has `a == b == shared == 1`
        // (`score == 1.0`). Inspect headers directly on the stack (zero `meta_cache` / zero hash
        // tables) and stream matches into a bounded O(top_k) max-heap of smallest keys.
        if !opts.include_trashed && !read_entity_meta_direct(txn, dbs, seed, sink)?.is_some_and(|(live, _)| live) {
            return Ok(Vec::new());
        }
        let mut adj_cur = txn.cursor(dbs.adj)?;
        sink.on_adj_read(seed, dir);
        let mut unique_mid: Option<EntityKey> = None;
        let mut seen = 0usize;
        let mut find_mid = |peer: EntityKey| -> Result<()> {
            poll_cancel_every_64(&mut seen, opts.cancel)?;
            sink.on_links_read(1);
            if opts.include_trashed || read_entity_meta_direct(txn, dbs, peer, sink)?.is_some_and(|(live, _)| live) {
                unique_mid = Some(peer);
            }
            Ok(())
        };
        match dir {
            EdgeDir::Out => visit_adj_out_with_cursor(&mut adj_cur, seed, rel_kinds, |dst, _, _| find_mid(dst))?,
            EdgeDir::In => visit_adj_in_with_cursor(&mut adj_cur, seed, rel_kinds, |src, _, _| find_mid(src))?,
            EdgeDir::Both => unreachable!("guarded by single_rel_dir"),
        }
        let Some(mid) = unique_mid else {
            return Ok(Vec::new());
        };
        sink.on_adj_read(mid, rev_dir);
        let mut best: BinaryHeap<EntityKey> = BinaryHeap::new();
        let mut visit_other = |other: EntityKey| -> Result<()> {
            poll_cancel_every_64(&mut seen, opts.cancel)?;
            sink.on_links_read(1);
            if other == seed {
                return Ok(());
            }
            let eligible = match candidates {
                SimilarityCandidates::Set(set) => {
                    set.contains(&other)
                        && (opts.include_trashed
                            || read_entity_meta_direct(txn, dbs, other, sink)?.is_some_and(|(live, _)| live))
                }
                SimilarityCandidates::Type(tid) => read_entity_meta_direct(txn, dbs, other, sink)?
                    .is_some_and(|(live, t)| t == tid && (opts.include_trashed || live)),
                SimilarityCandidates::Any => read_entity_meta_direct(txn, dbs, other, sink)?
                    .is_some_and(|(live, _)| opts.include_trashed || live),
            };
            if !eligible {
                return Ok(());
            }
            if best.len() < top_k {
                budget.charge(std::mem::size_of::<EntityKey>(), "jaccard results exceed memory budget")?;
                best.push(other);
            } else if let Some(mut worst) = best.peek_mut()
                // Replacing `*worst` with an equal `Copy` `EntityKey` is a semantic no-op.
                // mutant-skip: replace < with <= in jaccard_similar_with_sink
                && other < *worst
            {
                *worst = other;
            }
            Ok(())
        };
        match rev_dir {
            EdgeDir::Out => visit_adj_out_with_cursor(&mut adj_cur, mid, rel_kinds, |dst, _, _| visit_other(dst))?,
            EdgeDir::In => visit_adj_in_with_cursor(&mut adj_cur, mid, rel_kinds, |src, _, _| visit_other(src))?,
            EdgeDir::Both => unreachable!("guarded by single_rel_dir"),
        }
        return Ok(best.into_sorted_vec().into_iter().map(|k| (k, 1.0)).collect());
    }

    let mut meta_cache: BudgetedMap<EntityKey, Option<(bool, TypeId)>, META_CACHE_ENTRY_BYTES> = BudgetedMap::default();
    if !is_entity_live_cached(txn, dbs, seed, opts.include_trashed, &mut meta_cache, &mut budget, sink)? {
        return Ok(Vec::new());
    }
    let mut adj_cur = txn.cursor(dbs.adj)?;

    let mut seed_nbrs: BudgetedSet<EntityKey, NEIGHBOR_SET_ENTRY_BYTES> = BudgetedSet::default();
    fill_neighbors_set_tracked(
        txn,
        dbs,
        &mut adj_cur,
        seed,
        rel_kinds,
        dir,
        opts,
        &mut meta_cache,
        &mut budget,
        sink,
        &mut seed_nbrs,
    )?;
    if seed_nbrs.is_empty() {
        return Ok(Vec::new());
    }
    let mut shared_counts: BudgetedMap<EntityKey, usize, JACCARD_COUNT_ENTRY_BYTES> = BudgetedMap::default();
    let mut scratch_nbrs: BudgetedSet<EntityKey, NEIGHBOR_SET_ENTRY_BYTES> = BudgetedSet::default();
    for &mid in seed_nbrs.iter() {
        fill_neighbors_set_tracked(
            txn,
            dbs,
            &mut adj_cur,
            mid,
            rel_kinds,
            rev_dir,
            opts,
            &mut meta_cache,
            &mut budget,
            sink,
            &mut scratch_nbrs,
        )?;
        for &other in scratch_nbrs.iter() {
            if other == seed {
                continue;
            }
            if !candidate_matches(
                txn,
                dbs,
                other,
                candidates,
                opts.include_trashed,
                &mut meta_cache,
                &mut budget,
                sink,
            )? {
                continue;
            }
            shared_counts.update_or_insert_with(
                &mut budget,
                other,
                || 0,
                |cnt| *cnt += 1,
                "jaccard candidates exceed memory budget",
            )?;
        }
    }
    // Consume `shared_counts` (`32 B/entry` already charged) into `cands` (`16 B/entry`) + bounded
    // `top_k` heap (`16 B/entry`, total `<= 32 * n`) sorted by `(Reverse(shared), other)` so Phase 2
    // can prune every candidate whose exact supremum `shared / a` cannot beat the `top_k` floor.
    let mut cands: Vec<(EntityKey, usize)> = shared_counts.into_iter().collect();
    cands.sort_unstable_by(|x, y| y.1.cmp(&x.1).then_with(|| x.0.cmp(&y.0)));
    let a = seed_nbrs.len();
    let mut heap: BinaryHeap<TopKSimEntry> = BinaryHeap::with_capacity(top_k.min(cands.len()));
    for (other, shared) in cands {
        if heap.len() == top_k
            && let Some(worst) = heap.peek()
        {
            let ub = TopKSimEntry { key: other, score: (shared as f64) / (a as f64) };
            if ub >= *worst {
                break;
            }
        }
        fill_neighbors_set_tracked(
            txn,
            dbs,
            &mut adj_cur,
            other,
            rel_kinds,
            dir,
            opts,
            &mut meta_cache,
            &mut budget,
            sink,
            &mut scratch_nbrs,
        )?;
        let b = scratch_nbrs.len();
        let union = a.saturating_add(b).saturating_sub(shared).max(a);
        push_top_k(&mut heap, top_k, TopKSimEntry { key: other, score: (shared as f64) / (union as f64) });
    }
    Ok(heap.into_sorted_vec().into_iter().map(|e| (e.key, e.score)).collect())
}

/// #7 Adamic-Adar similarity using cross-platform deterministic `libm::log(degree)` and `ExactSum`.
pub fn adamic_adar_similar<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    candidates: Option<&FxHashSet<EntityKey>>,
    rel_kinds: &[RelKindId],
    dir: EdgeDir,
    seed: EntityKey,
    top_k: usize,
) -> Result<Vec<(EntityKey, f64)>> {
    let filter = match candidates {
        Some(set) => SimilarityCandidates::Set(set),
        None => SimilarityCandidates::Any,
    };
    adamic_adar_similar_tracked(
        txn,
        dbs,
        filter,
        rel_kinds,
        dir,
        seed,
        top_k,
        &GraphBuildOpts::default(),
        &mut |_, _| {},
        &mut |_| {},
    )
}

#[allow(clippy::too_many_arguments)]
pub fn adamic_adar_similar_tracked<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    candidates: SimilarityCandidates<'_>,
    rel_kinds: &[RelKindId],
    dir: EdgeDir,
    seed: EntityKey,
    top_k: usize,
    opts: &GraphBuildOpts<'_>,
    on_adj_read: &mut dyn FnMut(EntityKey, EdgeDir),
    on_entity_read: &mut dyn FnMut(EntityKey),
) -> Result<Vec<(EntityKey, f64)>> {
    let mut sink = ClosureReadSink { on_adj: on_adj_read, on_entity: on_entity_read };
    adamic_adar_similar_with_sink(txn, dbs, candidates, rel_kinds, dir, seed, top_k, opts, &mut sink)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn adamic_adar_similar_with_sink<R: KvRead, S: GraphReadSink>(
    txn: &R,
    dbs: &SystemDbs,
    candidates: SimilarityCandidates<'_>,
    rel_kinds: &[RelKindId],
    dir: EdgeDir,
    seed: EntityKey,
    top_k: usize,
    opts: &GraphBuildOpts<'_>,
    sink: &mut S,
) -> Result<Vec<(EntityKey, f64)>> {
    if top_k == 0 {
        return Ok(Vec::new());
    }
    check_cancel(opts.cancel)?;
    let mut budget = HeapBudget::new(opts.max_heap_bytes);
    let mut meta_cache: BudgetedMap<EntityKey, Option<(bool, TypeId)>, META_CACHE_ENTRY_BYTES> = BudgetedMap::default();
    if !is_entity_live_cached(txn, dbs, seed, opts.include_trashed, &mut meta_cache, &mut budget, sink)? {
        return Ok(Vec::new());
    }
    let mut adj_cur = txn.cursor(dbs.adj)?;
    let mut scratch_nbrs: BudgetedSet<EntityKey, NEIGHBOR_SET_ENTRY_BYTES> = BudgetedSet::default();
    fill_neighbors_set_tracked(
        txn,
        dbs,
        &mut adj_cur,
        seed,
        rel_kinds,
        dir,
        opts,
        &mut meta_cache,
        &mut budget,
        sink,
        &mut scratch_nbrs,
    )?;
    if scratch_nbrs.is_empty() {
        return Ok(Vec::new());
    }
    // Sort `seed_nbrs` ascending by EntityKey so floating-point accumulation order is 100% deterministic!
    let mut sorted_mids = BudgetedVec::from_iter_exact(
        &mut budget,
        scratch_nbrs.iter().copied(),
        "adamic-adar neighborhood exceeds memory budget",
    )?
    .into_vec();
    sorted_mids.sort_unstable();
    let rev_dir = match dir {
        EdgeDir::Out => EdgeDir::In,
        EdgeDir::In => EdgeDir::Out,
        EdgeDir::Both => EdgeDir::Both,
    };
    let mut scores: BudgetedMap<EntityKey, ExactSum, ADAMIC_ADAR_SCORE_ENTRY_BYTES> = BudgetedMap::default();
    for mid in sorted_mids {
        fill_neighbors_set_tracked(
            txn,
            dbs,
            &mut adj_cur,
            mid,
            rel_kinds,
            rev_dir,
            opts,
            &mut meta_cache,
            &mut budget,
            sink,
            &mut scratch_nbrs,
        )?;
        let deg = scratch_nbrs.len();
        if deg < 2 {
            continue;
        }
        let contrib = 1.0 / libm::log(deg as f64);
        for &other in scratch_nbrs.iter() {
            if other == seed {
                continue;
            }
            if !candidate_matches(
                txn,
                dbs,
                other,
                candidates,
                opts.include_trashed,
                &mut meta_cache,
                &mut budget,
                sink,
            )? {
                continue;
            }
            scores.update_or_insert_with(
                &mut budget,
                other,
                ExactSum::default,
                |sum| {
                    sum.add(contrib);
                },
                "adamic-adar candidates exceed memory budget",
            )?;
        }
    }
    let mut heap: BinaryHeap<TopKSimEntry> = BinaryHeap::with_capacity(top_k.min(scores.len()));
    for (key, sum) in scores.into_iter() {
        push_top_k(&mut heap, top_k, TopKSimEntry { key, score: sum.total() });
    }
    Ok(heap.into_sorted_vec().into_iter().map(|e| (e.key, e.score)).collect())
}

#[cfg(test)]
mod phase2_graph_tests {
    use super::*;

    std::thread_local! {
        pub(super) static CANCEL_FLAG_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    #[test]
    fn weak_components_polls_for_cancellation_in_both_passes() {
        let cancel = AtomicBool::new(false);
        for (nodes, expected) in [(1024, 3), (1025, 5)] {
            // One check on entry plus one per block of 1024 nodes in each pass.
            let graph = tiny_graph(nodes);
            CANCEL_FLAG_READS.set(0);
            weak_components_cancellable(&graph, Some(&cancel)).unwrap();
            assert_eq!(CANCEL_FLAG_READS.get(), expected);

            CANCEL_FLAG_READS.set(0);
            weak_components_cancellable(&graph, None).unwrap();
            assert_eq!(CANCEL_FLAG_READS.get(), 0);
        }
    }

    fn tiny_graph(n: usize) -> Arc<CsrGraph> {
        let keys: Vec<EntityKey> = (1..=n as u64).map(EntityKey).collect();
        let offsets: Vec<u32> = (0..=n as u32).collect();
        let targets: Vec<u32> = (0..n as u32).map(|i| (i + 1) % (n.max(1) as u32)).collect();
        Arc::new(CsrGraph { keys, offsets, targets, weights: None })
    }

    fn cache_key(ver: (u64, u64, u64), tid: u16) -> CsrCacheKey {
        CsrCacheKey {
            scope: LockScopeId::DEFAULT,
            schema_epoch: ver.0,
            commit_seq: ver.1,
            txnid: ver.2,
            source: CsrSourceKey::Type { type_id: TypeId(tid), include_trashed: false },
            rel_kinds: vec![RelKindId(1)],
            weighted: false,
        }
    }

    #[test]
    fn csr_graph_idx_of_and_weak_components_cancellable() {
        let g = tiny_graph(4);
        assert_eq!(g.idx_of(EntityKey(1)), Some(0));
        assert_eq!(g.idx_of(EntityKey(4)), Some(3));
        assert_eq!(g.idx_of(EntityKey(99)), None);
        assert!(g.heap_bytes() > 0);

        let comps = weak_components_cancellable(&g, None).unwrap();
        assert_eq!(comps, vec![vec![EntityKey(1), EntityKey(2), EntityKey(3), EntityKey(4)]]);

        let cancel = AtomicBool::new(true);
        assert_eq!(weak_components_cancellable(&g, Some(&cancel)).unwrap_err().code, ErrorCode::Cancelled);
    }

    #[test]
    fn scc_separates_a_cycle_from_its_one_way_predecessor() {
        // 1 → 2 ⇄ 3
        let graph = CsrGraph {
            keys: vec![EntityKey(1), EntityKey(2), EntityKey(3)],
            offsets: vec![0, 1, 2, 3],
            targets: vec![1, 2, 1],
            weights: None,
        };
        assert_eq!(scc(&graph), vec![vec![EntityKey(2), EntityKey(3)], vec![EntityKey(1)]]);
    }

    #[test]
    fn csr_cache_versioning_lru_eviction_byte_cap_and_clear() {
        assert_eq!(DEFAULT_CSR_CACHE_MAX_BYTES, 67_108_864);
        let g1 = tiny_graph(4);
        let entry_bytes = g1.heap_bytes();
        // Allow up to 2 entries and exact 2 * entry_bytes.
        let cache = CsrCache::new(2, entry_bytes * 2);

        let k1 = cache_key((1, 1, 1), 1);
        let k2 = cache_key((1, 1, 1), 2);
        let k3 = cache_key((1, 1, 1), 3);

        // Oversized graph is ignored cleanly.
        let huge = tiny_graph(100);
        assert!(huge.heap_bytes() > entry_bytes * 2);
        cache.put(k1.clone(), huge);
        assert!(cache.get(&k1).is_none());

        // Insert k1, k2; touch k1 so k2 is LRU, then insert k3 -> k2 evicted, k1 & k3 remain.
        cache.put(k1.clone(), Arc::clone(&g1));
        cache.put(k2.clone(), Arc::clone(&g1));
        assert!(cache.get(&k1).is_some());
        cache.put(k3.clone(), Arc::clone(&g1));
        assert!(cache.get(&k1).is_some());
        assert!(cache.get(&k2).is_none());
        assert!(cache.get(&k3).is_some());

        // Updating existing key k1 does not double-count total_bytes or evict k3.
        cache.put(k1.clone(), Arc::clone(&g1));
        assert!(cache.get(&k1).is_some());
        assert!(cache.get(&k3).is_some());

        // Stale version get/put are rejected without clearing current entries.
        let stale = cache_key((1, 0, 1), 1);
        assert!(cache.get(&stale).is_none());
        cache.put(stale.clone(), Arc::clone(&g1));
        assert!(cache.get(&stale).is_none());
        assert!(cache.get(&k1).is_some());

        // Newer version put clears older snapshot entries.
        let newer = cache_key((1, 2, 2), 1);
        cache.put(newer.clone(), Arc::clone(&g1));
        assert!(cache.get(&k1).is_none());
        assert!(cache.get(&newer).is_some());

        // Newer version get advances version and clears prior snapshot entries.
        let newest = cache_key((2, 0, 3), 1);
        assert!(cache.get(&newest).is_none());
        assert!(cache.get(&newer).is_none());

        // Clear empties cache.
        cache.put(newest.clone(), Arc::clone(&g1));
        assert!(cache.get(&newest).is_some());
        cache.clear();
        assert!(cache.get(&newest).is_none());

        // Exact byte-limit fit (`bytes == max_bytes`) MUST be cached (kills `>` -> `>=` at line 410),
        // and inserting a 2nd entry with `max_entries = 10, max_bytes = entry_bytes` MUST evict the 1st
        // by byte budget alone (kills `||` -> `&&` and `>` -> `<` at line 426)!
        let tight = CsrCache::new(10, entry_bytes);
        tight.put(k1.clone(), Arc::clone(&g1));
        assert!(tight.get(&k1).is_some(), "exact max_bytes fit must be cached");
        tight.put(k2.clone(), Arc::clone(&g1));
        assert!(tight.get(&k1).is_none(), "byte-budget eviction must evict oldest entry");
        assert!(tight.get(&k2).is_some());
    }

    #[test]
    fn ppr_weighted_unweighted_dangling_and_zero_weight_seeds() {
        let keys = vec![EntityKey(1), EntityKey(2), EntityKey(3), EntityKey(4)];
        // 1 -> 2 (w=1.0), 1 -> 3 (w=3.0); 2 -> 1 (w=2.0); 3 has zero-weight edge 3 -> 4 (w=0.0); 4 is a sink!
        let g_weighted = CsrGraph {
            keys: keys.clone(),
            offsets: vec![0, 2, 3, 4, 4],
            targets: vec![1, 2, 0, 3],
            weights: Some(vec![1.0, 3.0, 2.0, 0.0]),
        };
        // Seed includes valid positive weight (EntityKey(1), 2.0), zero weight (EntityKey(2), 0.0),
        // and unknown node (EntityKey(99), 10.0) so `w > 0.0 && graph.idx_of(sk).is_some()` is tested!
        let w_res =
            ppr(&g_weighted, &[(EntityKey(1), 2.0), (EntityKey(2), 0.0), (EntityKey(99), 10.0)], 0.85, 200, 1e-10)
                .unwrap();
        assert!(w_res.converged);
        let w_map: std::collections::HashMap<EntityKey, f64> = w_res.scores.iter().copied().collect();
        let w_sum: f64 = w_map.values().sum();
        assert!((w_sum - 1.0).abs() < 1e-6, "weighted PPR scores must sum to 1.0, got {w_sum}");
        // Node 3 gets 3x more transition mass from node 1 than node 2, and node 3's 0-weight edge makes it dangling!
        assert!(w_map[&EntityKey(3)] > w_map[&EntityKey(2)] * 1.5);
        assert!(w_map[&EntityKey(4)].abs() < 1e-9, "unreachable sink gets 0 mass under seeded teleport");
        assert!(w_map[&EntityKey(1)] > 0.3);

        // Unweighted PPR (`seeds = &[]`) with dangling sink node 4!
        let g_unweighted = CsrGraph { keys, offsets: vec![0, 1, 2, 3, 3], targets: vec![1, 2, 3], weights: None };
        let u_res = ppr(&g_unweighted, &[], 0.85, 200, 1e-10).unwrap();
        assert!(u_res.converged);
        let u_map: std::collections::HashMap<EntityKey, f64> = u_res.scores.iter().copied().collect();
        let u_sum: f64 = u_map.values().sum();
        assert!((u_sum - 1.0).abs() < 1e-6, "unweighted PPR scores must sum to 1.0, got {u_sum}");
        // In a directed chain 1 -> 2 -> 3 -> 4, steady-state PageRank strictly increases along the chain!
        assert!(u_map[&EntityKey(1)] < u_map[&EntityKey(2)]);
        assert!(u_map[&EntityKey(2)] < u_map[&EntityKey(3)]);
        assert!(u_map[&EntityKey(3)] < u_map[&EntityKey(4)]);
    }

    #[test]
    fn stack3_leiden_resolution_validation_and_step_config() {
        // 1. Validate both sides of `!resolution.is_finite() || resolution <= 0.0` (kills `|| -> &&`).
        let tiny = CsrGraph {
            keys: vec![EntityKey(1), EntityKey(2)],
            offsets: vec![0, 1, 2],
            targets: vec![1, 0],
            weights: None,
        };
        assert_eq!(leiden_communities(&tiny, f64::INFINITY, 1, 1, None).unwrap_err().code, ErrorCode::InvalidArgument);
        assert_eq!(leiden_communities(&tiny, 0.0, 1, 1, None).unwrap_err().code, ErrorCode::InvalidArgument);

        // 2. Verify `leiden_step_config` explicitly binds `max_iterations = 1` and `resolution`.
        let cfg = leiden_step_config(2.5, 42, 3);
        assert_eq!(cfg.max_iterations, 1);
        assert_eq!(cfg.resolution, 2.5);
        assert_eq!(cfg.seed, Some(45));

        // 3. End-to-end barbell graph: low resolution yields fewer communities than high resolution (`resolution = 10.0`).
        let keys: Vec<EntityKey> = (1..=8).map(EntityKey).collect();
        let mut adj: Vec<Vec<u32>> = vec![Vec::new(); 8];
        for clique in [0..4usize, 4..8usize] {
            for u in clique.clone() {
                for v in clique.clone() {
                    if u != v {
                        adj[u].push(v as u32);
                    }
                }
            }
        }
        adj[3].push(4);
        adj[4].push(3);
        let mut offsets = vec![0u32];
        let mut targets = Vec::new();
        for nbs in adj {
            targets.extend(nbs);
            offsets.push(targets.len() as u32);
        }
        let barbell = CsrGraph { keys, offsets, targets, weights: None };
        let low_res = leiden_communities(&barbell, 0.001, 7, 10, None).unwrap();
        let high_res = leiden_communities(&barbell, 10.0, 7, 10, None).unwrap();
        assert!(
            low_res.len() < high_res.len(),
            "higher resolution must produce finer communities (low={:?}, high={:?})",
            low_res,
            high_res
        );
    }

    #[test]
    fn shewchuk_band_in_place_add_is_exact_and_reuses_capacity() {
        // Inline fast path stays stack-allocated for 1-2 non-overlapping parts (and cancels cleanly).
        let tiny = 0.5_f64.powi(60);
        let mut small = ShewchukBand::default();
        small.add(1.0);
        small.add(tiny);
        assert!(matches!(small.parts, ShewchukParts::Inline { len: 2, .. }));
        small.add(-1.0);
        assert_eq!(small.total(), tiny);
        assert!(matches!(small.parts, ShewchukParts::Inline { len: 1, .. }));
        small.add(-tiny);
        assert_eq!(small.total(), 0.0);
        assert!(matches!(small.parts, ShewchukParts::Inline { len: 0, .. }));

        // Spill to heap on 3rd non-overlapping scale and exact multi-scale cancellation:
        // 1e16 + 1.0 + 1e-16 + 2.5e-16 - 1e16 - 1.0 + 1e-16 == 4.5e-16 exactly!
        let mut band = ShewchukBand::default();
        let terms = [1e16, 1.0, 1e-16, 2.5e-16, -1e16, -1.0, 0.0, 1e-16];
        for &t in &terms {
            band.add(t);
        }
        assert!(matches!(band.parts, ShewchukParts::Heap(_)));
        assert_eq!(band.total(), 4.5e-16);

        // Order independence across 64 real Adamic-Adar terms (stays inline with zero heap allocs
        // for the first pass, and once spilled to Heap reuses its buffer without reallocating).
        let mut a = ExactSum::default();
        let mut b = ExactSum::default();
        let seq: Vec<f64> = (1..=64).map(|i| 1.0 / libm::log((i + 1) as f64)).collect();
        for &v in &seq {
            assert!(a.add(v));
        }
        assert!(matches!(a.low.parts, ShewchukParts::Inline { .. }));
        for &v in &seq {
            assert!(a.add(v));
        }
        for &v in seq.iter().rev().chain(seq.iter().rev()) {
            assert!(b.add(v));
        }
        assert_eq!(a.try_total().map(f64::to_bits), b.try_total().map(f64::to_bits));

        let ptr_before = match &band.parts {
            ShewchukParts::Heap(v) => v.as_ptr(),
            ShewchukParts::Inline { .. } => panic!("expected heap band"),
        };
        band.add(1.0);
        band.add(-1.0);
        let ptr_after = match &band.parts {
            ShewchukParts::Heap(v) => v.as_ptr(),
            ShewchukParts::Inline { .. } => panic!("expected heap band"),
        };
        assert_eq!(ptr_before, ptr_after, "heap ShewchukBand must update in-place without reallocating");
    }

    #[test]
    fn exact_sum_preserves_the_overflow_sign_and_recovers_after_cancellation() {
        for edge in [f64::MAX, -f64::MAX] {
            let mut sum = ExactSum::default();
            assert!(sum.add_repeated(edge, 2));
            assert!(sum.add(f64::MIN_POSITIVE));
            assert_eq!(sum.try_total(), None);
            assert_eq!(sum.total(), f64::INFINITY.copysign(edge));

            assert!(sum.add_repeated(-edge, 2));
            assert_eq!(sum.try_total(), Some(f64::MIN_POSITIVE));
        }
    }

    /// A sum of terms `m * 2^e` that fits an `i128` is also the nearest double to the exact one.
    #[test]
    fn an_exact_sum_is_rounded_once_at_the_end() {
        fn check(terms: &[i128]) {
            // `as f64` rounds to the nearest double, and to the even one of two that are as near.
            let expected = terms.iter().sum::<i128>() as f64;
            let mut sum = ExactSum::default();
            assert!(terms.iter().all(|&term| term as f64 as i128 == term && sum.add(term as f64)));
            assert_eq!(sum.try_total().map(f64::to_bits), Some(expected.to_bits()), "{terms:?}");
        }
        // The first two terms are halfway between two doubles, so the third decides.
        let odd = (1 << 53) - 1;
        for sign in [1, -1] {
            for terms in [
                [1 << 54, 2, 0],
                [1 << 54, 6, 0],
                [1 << 54, 2, 1],
                [1 << 54, 2, -1],
                [1 << 54, -2, 1],
                [1 << 54, 6, -1],
                [1 << 100, 1 << 47, 1],
                [1 << 100, 1 << 47, -1],
                [1 << 100, 3 << 47, 1],
                [1 << 100, 3 << 47, -1],
                [odd << 1, 1, 0],
                [odd << 2, 2, 1],
                [odd << 2, 2, -1],
            ] {
                check(&terms.map(|term| sign * term));
            }
        }
        // This is held as 2^54, -8 and 2, which add up without a loss.
        check(&[36028797018963968, -6, 27021597764222976, 27021597764222976, -72057594037927936]);
        // This is held as -9 * 2^52, 4 and 1, where 4 is halfway between two doubles.
        check(&[13510798882111488, 1, 4, -54043195528445952]);

        let mut rng = elmdb_sim::SimRng::seeded(1);
        for _ in 0..20_000 {
            let len = 1 + rng.gen_range(5);
            let term = |_| {
                let digits = match rng.gen_range(3) {
                    0 => 1 + rng.gen_range(7),
                    1 => (1 << 52) + rng.gen_range(1 << 52),
                    _ => 1 << rng.gen_range(53),
                };
                let shift = [0, 1, 2, 30, 52, 53, 54, 55, 60][rng.gen_range(9)];
                let sign = [1, -1][rng.gen_range(2)];
                sign * ((digits as i128) << shift)
            };
            check(&(0..len).map(term).collect::<Vec<_>>());
        }
    }

    #[test]
    fn leiden_ignores_links_without_weight() {
        let graph = |offsets: [u32; 5], targets: &[u32], weights: &[f64]| CsrGraph {
            keys: (1..=4).map(EntityKey).collect(),
            offsets: offsets.into(),
            targets: targets.into(),
            weights: Some(weights.into()),
        };
        // The second links to itself and to the last, which links to the third. Its link to the first has no weight.
        let without = graph([0, 0, 2, 2, 3], &[1, 3, 2], &[2.0, 2.0, 1.0]);
        let with = graph([0, 0, 3, 3, 4], &[0, 1, 3, 2], &[0.0, 2.0, 2.0, 1.0]);
        for seed in 0..20 {
            let groups = leiden_communities(&with, 1.0, seed, 3, None).unwrap();
            assert!(groups.contains(&vec![EntityKey(1)]), "seed {seed}: {groups:?}");
            assert_eq!(groups, leiden_communities(&without, 1.0, seed, 3, None).unwrap(), "seed {seed}");
        }
    }

    #[test]
    fn similarity_any_include_trashed_skips_missing_entity_and_enforces_meta_cache_budget() {
        use elmdb_engine::{PackedRow, RelKey, RowHeader};
        use elmdb_sim::{SimKvConfig, SimKvStore};
        use elmdb_storage::{KvMut, KvStore, KvWrite};
        use std::collections::BTreeMap;

        let store = SimKvStore::new(SimKvConfig::default());
        let mut txn = store.begin_write().unwrap();
        let dbs = SystemDbs::open_or_create(&mut txn).unwrap();

        fn put_entity(txn: &mut <SimKvStore as KvStore>::RwTxn, dbs: &SystemDbs, ek: u64) {
            let row = PackedRow {
                header: RowHeader::new(TypeId(1), 0, format!("e{ek}"), 1, 1, 1, 0),
                fields: BTreeMap::new(),
                extra: BTreeMap::new(),
            };
            let raw = elmdb_engine::row::encode_row(&row).unwrap().row_bytes;
            txn.put(dbs.entities, &EntityKey(ek).to_ne_bytes(), &raw).unwrap();
        }
        fn put_adj(txn: &mut <SimKvStore as KvStore>::RwTxn, dbs: &SystemDbs, tag: u8, owner: u64, peer: u64, rk: u64) {
            let mut k = [0u8; 19];
            k[0] = tag;
            k[1..9].copy_from_slice(&EntityKey(owner).to_be_bytes());
            k[9..11].copy_from_slice(&RelKindId(1).0.to_be_bytes());
            k[11..19].copy_from_slice(&RelKey(rk).to_be_bytes());
            let mut v = [0u8; 16];
            v[0..8].copy_from_slice(&EntityKey(peer).to_be_bytes());
            v[8..16].copy_from_slice(&1.0f64.to_bits().to_le_bytes());
            txn.put(dbs.adj, &k, &v).unwrap();
        }

        // Live entities 1 (seed), 2 (mid), 3 (valid candidate), 4 (3-hop neighbor of 3).
        for ek in [1, 2, 3, 4] {
            put_entity(&mut txn, &dbs, ek);
        }
        // Edges: 1 -> 2, 3 -> 2, 3 -> 4, plus dangling 99 -> 2 where 99 is absent from `dbs.entities`.
        const TAG_ADJ_OUT: u8 = 0x01;
        const TAG_ADJ_IN: u8 = 0x02;
        put_adj(&mut txn, &dbs, TAG_ADJ_OUT, 1, 2, 1);
        put_adj(&mut txn, &dbs, TAG_ADJ_IN, 2, 1, 1);
        put_adj(&mut txn, &dbs, TAG_ADJ_OUT, 3, 2, 2);
        put_adj(&mut txn, &dbs, TAG_ADJ_IN, 2, 3, 2);
        put_adj(&mut txn, &dbs, TAG_ADJ_OUT, 3, 4, 3);
        put_adj(&mut txn, &dbs, TAG_ADJ_IN, 4, 3, 3);
        put_adj(&mut txn, &dbs, TAG_ADJ_OUT, 99, 2, 4);
        put_adj(&mut txn, &dbs, TAG_ADJ_IN, 2, 99, 4);
        txn.commit().unwrap();

        let ro = store.begin_read().unwrap();
        // With `SimilarityCandidates::Any` + `include_trashed: true`, dangling entity 99 must be excluded.
        let opts_inc = GraphBuildOpts { include_trashed: true, ..GraphBuildOpts::default() };
        let mut entities_read = Vec::new();
        let j = jaccard_similar_tracked(
            &ro,
            &dbs,
            SimilarityCandidates::Any,
            &[],
            EdgeDir::Out,
            EntityKey(1),
            10,
            &opts_inc,
            &mut |_, _| {},
            &mut |key| entities_read.push(key),
        )
        .unwrap();
        assert_eq!(j.iter().map(|&(k, _)| k).collect::<Vec<_>>(), vec![EntityKey(3)]);
        // 99 is reported too, since the answer changes once it exists.
        entities_read.sort_unstable();
        assert_eq!(std::mem::take(&mut entities_read), [EntityKey(3), EntityKey(99)]);
        let aa = adamic_adar_similar_tracked(
            &ro,
            &dbs,
            SimilarityCandidates::Any,
            &[],
            EdgeDir::Out,
            EntityKey(1),
            10,
            &opts_inc,
            &mut |_, _| {},
            &mut |key| entities_read.push(key),
        )
        .unwrap();
        assert_eq!(aa.iter().map(|&(k, _)| k).collect::<Vec<_>>(), vec![EntityKey(3)]);
        entities_read.sort_unstable();
        assert_eq!(entities_read, [EntityKey(3), EntityKey(99)]);

        // Exact boundary checks for `entity_meta_cached` (32 B), neighborhood (16 B), and candidate maps (32/48 B):
        // Isolated seed 4 (0 outgoing edges) inserts exactly 1 meta_cache entry = 32 B.
        let exact_meta = GraphBuildOpts { max_heap_bytes: 32, ..GraphBuildOpts::default() };
        assert!(
            jaccard_similar_tracked(
                &ro,
                &dbs,
                SimilarityCandidates::Any,
                &[],
                EdgeDir::Out,
                EntityKey(4),
                10,
                &exact_meta,
                &mut |_, _| {},
                &mut |_| {},
            )
            .unwrap()
            .is_empty()
        );
        let under_meta = GraphBuildOpts { max_heap_bytes: 31, ..GraphBuildOpts::default() };
        assert_eq!(
            jaccard_similar_tracked(
                &ro,
                &dbs,
                SimilarityCandidates::Any,
                &[],
                EdgeDir::Out,
                EntityKey(4),
                10,
                &under_meta,
                &mut |_, _| {},
                &mut |_| {},
            )
            .unwrap_err()
            .code,
            ErrorCode::ResourceLimit
        );

        // Tight heap budget on multi-hop seed 1: 48 B allows 1 meta_cache entry (32 B) but fails on the 2nd (64 B).
        let tight = GraphBuildOpts { max_heap_bytes: 48, ..GraphBuildOpts::default() };
        assert_eq!(
            jaccard_similar_tracked(
                &ro,
                &dbs,
                SimilarityCandidates::Any,
                &[],
                EdgeDir::Out,
                EntityKey(1),
                10,
                &tight,
                &mut |_, _| {},
                &mut |_| {},
            )
            .unwrap_err()
            .code,
            ErrorCode::ResourceLimit
        );
        assert_eq!(
            adamic_adar_similar_tracked(
                &ro,
                &dbs,
                SimilarityCandidates::Any,
                &[],
                EdgeDir::Out,
                EntityKey(1),
                10,
                &tight,
                &mut |_, _| {},
                &mut |_| {},
            )
            .unwrap_err()
            .code,
            ErrorCode::ResourceLimit
        );

        // Exact neighborhood + scratch_nbrs peak + candidate map boundaries
        // with `include_trashed: true` + `SimilarityCandidates::Set` (0 meta_cache entries):
        // - Jaccard (`empty_set`): `seed_nbrs`(1*16=16) + `scratch_nbrs`(3*16=48) = 64 B
        // - Adamic-Adar (`empty_set`): `scratch_nbrs` peak(3*16=48) + `sorted_mids`(1*8=8) = 56 B
        // - Jaccard (`cand_set`): 64 + `shared_counts`(32) = 96 B
        // - Adamic-Adar (`cand_set`): 56 + `scores`(80) = 136 B
        let empty_set: FxHashSet<EntityKey> = FxHashSet::default();
        let cand_set: FxHashSet<EntityKey> = FxHashSet::from_iter([EntityKey(3)]);
        let j_nb_ok = GraphBuildOpts { include_trashed: true, max_heap_bytes: 64, ..GraphBuildOpts::default() };
        let j_nb_err = GraphBuildOpts { include_trashed: true, max_heap_bytes: 63, ..GraphBuildOpts::default() };
        let aa_nb_ok = GraphBuildOpts { include_trashed: true, max_heap_bytes: 56, ..GraphBuildOpts::default() };
        let aa_nb_err = GraphBuildOpts { include_trashed: true, max_heap_bytes: 55, ..GraphBuildOpts::default() };
        assert!(
            jaccard_similar_tracked(
                &ro,
                &dbs,
                SimilarityCandidates::Set(&empty_set),
                &[],
                EdgeDir::Out,
                EntityKey(1),
                10,
                &j_nb_ok,
                &mut |_, _| {},
                &mut |_| {},
            )
            .unwrap()
            .is_empty()
        );
        assert_eq!(
            jaccard_similar_tracked(
                &ro,
                &dbs,
                SimilarityCandidates::Set(&empty_set),
                &[],
                EdgeDir::Out,
                EntityKey(1),
                10,
                &j_nb_err,
                &mut |_, _| {},
                &mut |_| {},
            )
            .unwrap_err()
            .code,
            ErrorCode::ResourceLimit
        );
        assert!(
            adamic_adar_similar_tracked(
                &ro,
                &dbs,
                SimilarityCandidates::Set(&empty_set),
                &[],
                EdgeDir::Out,
                EntityKey(1),
                10,
                &aa_nb_ok,
                &mut |_, _| {},
                &mut |_| {},
            )
            .unwrap()
            .is_empty()
        );
        assert_eq!(
            adamic_adar_similar_tracked(
                &ro,
                &dbs,
                SimilarityCandidates::Set(&empty_set),
                &[],
                EdgeDir::Out,
                EntityKey(1),
                10,
                &aa_nb_err,
                &mut |_, _| {},
                &mut |_| {},
            )
            .unwrap_err()
            .code,
            ErrorCode::ResourceLimit
        );

        let j_ok = GraphBuildOpts { include_trashed: true, max_heap_bytes: 96, ..GraphBuildOpts::default() };
        let j_err = GraphBuildOpts { include_trashed: true, max_heap_bytes: 95, ..GraphBuildOpts::default() };
        assert_eq!(
            jaccard_similar_tracked(
                &ro,
                &dbs,
                SimilarityCandidates::Set(&cand_set),
                &[],
                EdgeDir::Out,
                EntityKey(1),
                10,
                &j_ok,
                &mut |_, _| {},
                &mut |_| {},
            )
            .unwrap()
            .len(),
            1
        );
        assert_eq!(
            jaccard_similar_tracked(
                &ro,
                &dbs,
                SimilarityCandidates::Set(&cand_set),
                &[],
                EdgeDir::Out,
                EntityKey(1),
                10,
                &j_err,
                &mut |_, _| {},
                &mut |_| {},
            )
            .unwrap_err()
            .code,
            ErrorCode::ResourceLimit
        );

        let aa_ok = GraphBuildOpts { include_trashed: true, max_heap_bytes: 136, ..GraphBuildOpts::default() };
        let aa_err = GraphBuildOpts { include_trashed: true, max_heap_bytes: 135, ..GraphBuildOpts::default() };
        assert_eq!(
            adamic_adar_similar_tracked(
                &ro,
                &dbs,
                SimilarityCandidates::Set(&cand_set),
                &[],
                EdgeDir::Out,
                EntityKey(1),
                10,
                &aa_ok,
                &mut |_, _| {},
                &mut |_| {},
            )
            .unwrap()
            .len(),
            1
        );
        assert_eq!(
            adamic_adar_similar_tracked(
                &ro,
                &dbs,
                SimilarityCandidates::Set(&cand_set),
                &[],
                EdgeDir::Out,
                EntityKey(1),
                10,
                &aa_err,
                &mut |_, _| {},
                &mut |_| {},
            )
            .unwrap_err()
            .code,
            ErrorCode::ResourceLimit
        );

        // Exercise convenience wrappers `jaccard_similar` and `adamic_adar_similar` (`None` & `Some`).
        let j_none = jaccard_similar(&ro, &dbs, None, &[], EdgeDir::Out, EntityKey(1), 10).unwrap();
        let j_some = jaccard_similar(&ro, &dbs, Some(&cand_set), &[], EdgeDir::Out, EntityKey(1), 10).unwrap();
        assert_eq!(j_none.iter().map(|&(k, _)| k).collect::<Vec<_>>(), vec![EntityKey(3)]);
        assert_eq!(j_some, j_none);

        let aa_none = adamic_adar_similar(&ro, &dbs, None, &[], EdgeDir::Out, EntityKey(1), 10).unwrap();
        let aa_some = adamic_adar_similar(&ro, &dbs, Some(&cand_set), &[], EdgeDir::Out, EntityKey(1), 10).unwrap();
        assert_eq!(aa_none.iter().map(|&(k, _)| k).collect::<Vec<_>>(), vec![EntityKey(3)]);
        assert_eq!(aa_some, aa_none);
    }

    #[test]
    fn adamic_adar_sorted_mids_and_scores_slot_budget_boundaries() {
        use elmdb_engine::RelKey;
        use elmdb_sim::{SimKvConfig, SimKvStore};
        use elmdb_storage::{KvMut, KvStore, KvWrite};

        let store = SimKvStore::new(SimKvConfig::default());
        let mut txn = store.begin_write().unwrap();
        let dbs = SystemDbs::open_or_create(&mut txn).unwrap();
        fn put_adj(txn: &mut <SimKvStore as KvStore>::RwTxn, dbs: &SystemDbs, tag: u8, owner: u64, peer: u64, rk: u64) {
            let mut k = [0u8; 19];
            k[0] = tag;
            k[1..9].copy_from_slice(&EntityKey(owner).to_be_bytes());
            k[9..11].copy_from_slice(&RelKindId(1).0.to_be_bytes());
            k[11..19].copy_from_slice(&RelKey(rk).to_be_bytes());
            let mut v = [0u8; 16];
            v[0..8].copy_from_slice(&EntityKey(peer).to_be_bytes());
            v[8..16].copy_from_slice(&1.0f64.to_bits().to_le_bytes());
            txn.put(dbs.adj, &k, &v).unwrap();
        }
        const TAG_ADJ_OUT: u8 = 0x01;
        const TAG_ADJ_IN: u8 = 0x02;
        let mut next_rk = 1u64;
        let mut link = |txn: &mut <SimKvStore as KvStore>::RwTxn, src: u64, dst: u64| {
            let rk = next_rk;
            next_rk += 1;
            put_adj(txn, &dbs, TAG_ADJ_OUT, src, dst, rk);
            put_adj(txn, &dbs, TAG_ADJ_IN, dst, src, rk);
        };

        // Case A: seed 10 -> {11, 12}, each with in-degree 1.
        // With include_trashed=true: scratch_nbrs=2*16=32 B, sorted_mids=2*8=16 B -> exact 48 B at sorted_mids check!
        link(&mut txn, 10, 11);
        link(&mut txn, 10, 12);

        // Case B: seed 100 and candidate 101 share 2 mid-nodes (200, 201), so `scores.entry(101)` is
        // inserted once (+80 B) and updated on the second mid (+0 B), killing `scores.len() > prev_len` -> `>=`.
        link(&mut txn, 100, 200);
        link(&mut txn, 101, 200);
        link(&mut txn, 100, 201);
        link(&mut txn, 101, 201);
        txn.commit().unwrap();

        let ro = store.begin_read().unwrap();
        let empty = FxHashSet::default();
        // Verify exact sorted_mids boundary (48 ok, 47 ResourceLimit) kills `>` -> `>=` and `>` -> `==`.
        let sm_ok = GraphBuildOpts { include_trashed: true, max_heap_bytes: 48, ..GraphBuildOpts::default() };
        let sm_err = GraphBuildOpts { include_trashed: true, max_heap_bytes: 47, ..GraphBuildOpts::default() };
        assert!(
            adamic_adar_similar_tracked(
                &ro,
                &dbs,
                SimilarityCandidates::Set(&empty),
                &[],
                EdgeDir::Out,
                EntityKey(10),
                10,
                &sm_ok,
                &mut |_, _| {},
                &mut |_| {},
            )
            .unwrap()
            .is_empty()
        );
        assert_eq!(
            adamic_adar_similar_tracked(
                &ro,
                &dbs,
                SimilarityCandidates::Set(&empty),
                &[],
                EdgeDir::Out,
                EntityKey(10),
                10,
                &sm_err,
                &mut |_, _| {},
                &mut |_| {},
            )
            .unwrap_err()
            .code,
            ErrorCode::ResourceLimit
        );

        // scratch_nbrs peak = 2 (32 B); sorted_mids = 2 * 8 = 16 B; scores(1) = 80 B -> exact 128 B.
        let cand_101 = FxHashSet::from_iter([EntityKey(101)]);
        let exact_ok = GraphBuildOpts { include_trashed: true, max_heap_bytes: 128, ..GraphBuildOpts::default() };
        let exact_err = GraphBuildOpts { include_trashed: true, max_heap_bytes: 127, ..GraphBuildOpts::default() };
        let res = adamic_adar_similar_tracked(
            &ro,
            &dbs,
            SimilarityCandidates::Set(&cand_101),
            &[],
            EdgeDir::Out,
            EntityKey(100),
            10,
            &exact_ok,
            &mut |_, _| {},
            &mut |_| {},
        )
        .unwrap();
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].0, EntityKey(101));
        assert_eq!(
            adamic_adar_similar_tracked(
                &ro,
                &dbs,
                SimilarityCandidates::Set(&cand_101),
                &[],
                EdgeDir::Out,
                EntityKey(100),
                10,
                &exact_err,
                &mut |_, _| {},
                &mut |_| {},
            )
            .unwrap_err()
            .code,
            ErrorCode::ResourceLimit
        );
    }

    #[test]
    fn budgeted_containers_enforce_exact_high_water_and_pre_charge() {
        // BudgetedSet high-water mark & pre-charge before insert.
        let mut budget = HeapBudget::new(32);
        let mut set: BudgetedSet<EntityKey, 16> = BudgetedSet::default();
        assert!(set.is_empty());
        assert!(set.insert(&mut budget, EntityKey(1), "set full").unwrap());
        assert!(!set.insert(&mut budget, EntityKey(1), "set full").unwrap()); // duplicate = 0 charge
        assert_eq!(budget.used(), 16);
        assert!(set.insert(&mut budget, EntityKey(2), "set full").unwrap());
        assert_eq!(budget.used(), 32);
        assert_eq!(set.len(), 2);
        // Clearing reuses already-charged capacity (peak_len == 2).
        set.clear();
        assert!(set.is_empty());
        assert!(set.insert(&mut budget, EntityKey(3), "set full").unwrap());
        assert!(set.insert(&mut budget, EntityKey(4), "set full").unwrap());
        assert_eq!(budget.used(), 32);
        // 3rd distinct element exceeds peak_len and fails BEFORE inserting.
        assert_eq!(set.insert(&mut budget, EntityKey(5), "set full").unwrap_err().code, ErrorCode::ResourceLimit);
        assert_eq!(set.len(), 2);

        // BudgetedMap pre-charges before invoking `build` / `default`, and updates existing keys at 0 cost.
        let mut mb = HeapBudget::new(32);
        let mut map: BudgetedMap<EntityKey, usize, 32> = BudgetedMap::default();
        assert_eq!(map.len(), 0);
        let mut build_calls = 0usize;
        let v1 = *map
            .get_or_try_insert_with(&mut mb, EntityKey(1), "map full", || {
                build_calls += 1;
                Ok(42)
            })
            .unwrap();
        assert_eq!((v1, build_calls, mb.used()), (42, 1, 32));
        // Cache hit: zero charge, `build` not invoked.
        let v1_again = *map
            .get_or_try_insert_with(&mut mb, EntityKey(1), "map full", || {
                build_calls += 1;
                Ok(99)
            })
            .unwrap();
        assert_eq!((v1_again, build_calls, mb.used()), (42, 1, 32));
        // Second key exceeds budget BEFORE calling `build`.
        let err = map
            .get_or_try_insert_with(&mut mb, EntityKey(2), "map full", || {
                build_calls += 1;
                Ok(7)
            })
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::ResourceLimit);
        assert_eq!(build_calls, 1);

        // `get_or_try_insert_with`: fallible `build()` error MUST refund pre-charged bytes!
        let mut rb = HeapBudget::new(32);
        let mut rmap: BudgetedMap<EntityKey, usize, 32> = BudgetedMap::default();
        assert_eq!(
            rmap.get_or_try_insert_with(&mut rb, EntityKey(9), "map full", || {
                Err(ElmdbError::new(ErrorCode::Corrupted, "boom"))
            })
            .unwrap_err()
            .code,
            ErrorCode::Corrupted
        );
        assert_eq!(rb.used(), 0, "failed build() must refund pre-charged budget");
        assert_eq!(rmap.len(), 0);
        // Subsequent insert succeeds within the same 32 B limit because budget was refunded.
        assert_eq!(*rmap.get_or_try_insert_with(&mut rb, EntityKey(9), "map full", || Ok(11)).unwrap(), 11);
        assert_eq!(rb.used(), 32);

        // `poll_cancel_every_64`: calls 1..63 succeed even when cancelled; call 64 returns Cancelled.
        let cancel = AtomicBool::new(true);
        let mut seen = 0usize;
        for _ in 1..64 {
            assert!(poll_cancel_every_64(&mut seen, Some(&cancel)).is_ok());
        }
        assert_eq!(poll_cancel_every_64(&mut seen, Some(&cancel)).unwrap_err().code, ErrorCode::Cancelled);

        // `update_or_insert_with`: existing key updates at 0 cost; new key fails before insertion.
        map.update_or_insert_with(&mut mb, EntityKey(1), || 0, |v| *v += 8, "map full").unwrap();
        assert_eq!(map.len(), 1);
        assert_eq!(
            map.update_or_insert_with(&mut mb, EntityKey(2), || 0, |v| *v += 1, "map full").unwrap_err().code,
            ErrorCode::ResourceLimit
        );
        assert_eq!(map.len(), 1);
        let entries: Vec<_> = map.into_iter().collect();
        assert_eq!(entries, vec![(EntityKey(1), 50)]);

        // BudgetedVec exact boundary: 3 * 8 = 24 B succeeds, 23 B fails.
        let mut vb_ok = HeapBudget::new(24);
        let bv =
            BudgetedVec::from_iter_exact(&mut vb_ok, [EntityKey(1), EntityKey(2), EntityKey(3)].into_iter(), "vec")
                .unwrap();
        assert_eq!(vb_ok.used(), 24);
        assert_eq!(bv.into_vec().len(), 3);
        let mut vb_err = HeapBudget::new(23);
        assert_eq!(
            BudgetedVec::from_iter_exact(&mut vb_err, [EntityKey(1), EntityKey(2), EntityKey(3)].into_iter(), "vec")
                .unwrap_err()
                .code,
            ErrorCode::ResourceLimit
        );
    }

    #[test]
    fn jaccard_cardinality_fast_paths_upper_bound_pruning_and_parallel_edge_dedup() {
        use elmdb_engine::RelKey;
        use elmdb_sim::{SimKvConfig, SimKvStore};
        use elmdb_storage::{KvMut, KvStore, KvWrite};

        let store = SimKvStore::new(SimKvConfig::default());
        let mut txn = store.begin_write().unwrap();
        let dbs = SystemDbs::open_or_create(&mut txn).unwrap();
        let put_entity = |txn: &mut <SimKvStore as KvStore>::RwTxn, ek: u64, trashed: bool| {
            let mut header =
                elmdb_engine::RowHeader::new(TypeId(1), 0, format!("e{ek}"), 1, 1, 1, if trashed { 2 } else { 0 });
            header.set_trashed(trashed);
            let row = elmdb_engine::PackedRow { header, fields: Default::default(), extra: Default::default() };
            let enc = elmdb_engine::row::encode_row(&row).unwrap();
            txn.put(dbs.entities, &EntityKey(ek).to_ne_bytes(), &enc.row_bytes).unwrap();
        };
        const TAG_ADJ_OUT: u8 = 0x01;
        const TAG_ADJ_IN: u8 = 0x02;
        let mut next_rel = 1u64;
        let mut add_edge = |txn: &mut <SimKvStore as KvStore>::RwTxn, kind: u16, src: u64, dst: u64| {
            let rk = RelKey(next_rel);
            next_rel += 1;
            for (tag, owner, peer) in [(TAG_ADJ_OUT, src, dst), (TAG_ADJ_IN, dst, src)] {
                let mut k = [0u8; 19];
                k[0] = tag;
                k[1..9].copy_from_slice(&owner.to_be_bytes());
                k[9..11].copy_from_slice(&kind.to_be_bytes());
                k[11..19].copy_from_slice(&rk.0.to_be_bytes());
                let mut v = [0u8; 16];
                v[0..8].copy_from_slice(&peer.to_be_bytes());
                v[8..16].copy_from_slice(&1.0f64.to_bits().to_le_bytes());
                txn.put(dbs.adj, &k, &v).unwrap();
            }
        };

        // Graph 1 (kind = 1, ManyToOne Out): seed=1 -> mid=2; peers 5, 3, 4 (live), 6 (trashed), 7 (live) all -> mid=2.
        for ek in [1, 2, 3, 4, 5, 7, 8] {
            put_entity(&mut txn, ek, false);
        }
        put_entity(&mut txn, 6, true);
        for src in [1, 5, 3, 4, 6, 7] {
            add_edge(&mut txn, 1, src, 2);
        }
        // Graph 2 (kind = 2, OneToMany In): mid=102 -> seed=101, 105, 103, 104 (live), 106 (trashed).
        for ek in [101, 102, 103, 104, 105] {
            put_entity(&mut txn, ek, false);
        }
        put_entity(&mut txn, 106, true);
        for dst in [101, 105, 103, 104, 106] {
            add_edge(&mut txn, 2, 102, dst);
        }
        // Graph 3 (kind = 3, ManyToMany with NON-ADJACENT parallel edges): 201->202, 203->202, 203->204, 203->202.
        for ek in [201, 202, 203, 204] {
            put_entity(&mut txn, ek, false);
        }
        add_edge(&mut txn, 3, 201, 202);
        add_edge(&mut txn, 3, 203, 202);
        add_edge(&mut txn, 3, 203, 204);
        add_edge(&mut txn, 3, 203, 202);

        // Graph 4 (kind = 4, General Phase-2 upper-bound pruning):
        // seed=300 -> mids {310, 311, 312} (a = 3).
        // - cand 301: shares all 3 mids, b = 3 -> score = 3/3 = 1.0 (winner).
        // - cand 302: shares all 3 mids + extra 320, b = 4 -> score = 3/4 = 0.75 (2nd).
        // - cand 303: shares 3 mids, b = 3 -> score = 1.0, key 303 > 301 (pruned at top_k=1 by tie-break `ub >= *worst`!).
        // - cand 304: shares only 1 mid (310) -> ub = 1/3 < 1.0 (pruned at top_k=1 AND top_k=2 without reading adj(304)!).
        // - cand 305: shares 2 mids (310, 311) -> ub = 2/3 < 0.75 (pruned at top_k=2 without reading adj(305)!).
        for ek in [300, 301, 302, 303, 304, 305, 310, 311, 312, 320] {
            put_entity(&mut txn, ek, false);
        }
        for mid in [310, 311, 312] {
            add_edge(&mut txn, 4, 300, mid);
            add_edge(&mut txn, 4, 301, mid);
            add_edge(&mut txn, 4, 302, mid);
            add_edge(&mut txn, 4, 303, mid);
        }
        add_edge(&mut txn, 4, 302, 320);
        add_edge(&mut txn, 4, 304, 310);
        add_edge(&mut txn, 4, 305, 310);
        add_edge(&mut txn, 4, 305, 311);
        txn.commit().unwrap();

        let ro = store.begin_read().unwrap();
        let live_opts = GraphBuildOpts::default();

        // 1. `AlwaysEmpty`: returns empty in O(1) with ZERO adj or entity reads (and honors cancel).
        let mut empty_adj = 0usize;
        let mut empty_ent = 0usize;
        let mut empty_sink = ClosureReadSink { on_adj: &mut |_, _| empty_adj += 1, on_entity: &mut |_| empty_ent += 1 };
        let res_empty = jaccard_similar_with_sink(
            &ro,
            &dbs,
            SimilarityCandidates::Any,
            &[RelKindId(1)],
            EdgeDir::Out,
            EntityKey(1),
            10,
            JaccardCardinalityHint::AlwaysEmpty,
            &live_opts,
            &mut empty_sink,
        )
        .unwrap();
        assert!(res_empty.is_empty());
        assert_eq!((empty_adj, empty_ent), (0, 0), "AlwaysEmpty must perform 0 reads");

        // 2. `SinglePeerUnique` (Out & In): streams `adj(mid, rev_dir)` into bounded O(top_k) heap with
        //    ZERO Phase-2 `on_adj_read` calls, skipping trashed/non-matching peers and enforcing heap budget.
        let mut adj_spu_out = Vec::new();
        let mut sink_spu_out = ClosureReadSink { on_adj: &mut |u, d| adj_spu_out.push((u, d)), on_entity: &mut |_| {} };
        let res_spu_out = jaccard_similar_with_sink(
            &ro,
            &dbs,
            SimilarityCandidates::Any,
            &[RelKindId(1)],
            EdgeDir::Out,
            EntityKey(1),
            2,
            JaccardCardinalityHint::SinglePeerUnique,
            &live_opts,
            &mut sink_spu_out,
        )
        .unwrap();
        assert_eq!(res_spu_out, vec![(EntityKey(3), 1.0), (EntityKey(4), 1.0)]);
        assert_eq!(
            adj_spu_out,
            vec![(EntityKey(1), EdgeDir::Out), (EntityKey(2), EdgeDir::In)],
            "SinglePeerUnique must perform 0 Phase-2 adj reads"
        );
        // Isolated seed 8 on SinglePeerUnique -> empty cleanly.
        let mut noop_sink = ClosureReadSink { on_adj: &mut |_, _| {}, on_entity: &mut |_| {} };
        assert!(
            jaccard_similar_with_sink(
                &ro,
                &dbs,
                SimilarityCandidates::Any,
                &[RelKindId(1)],
                EdgeDir::Out,
                EntityKey(8),
                2,
                JaccardCardinalityHint::SinglePeerUnique,
                &live_opts,
                &mut noop_sink,
            )
            .unwrap()
            .is_empty()
        );
        // SinglePeerUnique heap budget enforcement: `include_trashed: true` + `Set` uses 0 meta_cache,
        // so `top_k = 2` needs exactly `2 * 8 = 16 B` (16 ok, 15 ResourceLimit).
        let spu_cands: FxHashSet<EntityKey> = FxHashSet::from_iter([EntityKey(3), EntityKey(4), EntityKey(5)]);
        let spu_16 = GraphBuildOpts { include_trashed: true, max_heap_bytes: 16, ..GraphBuildOpts::default() };
        let spu_15 = GraphBuildOpts { include_trashed: true, max_heap_bytes: 15, ..GraphBuildOpts::default() };
        assert_eq!(
            jaccard_similar_with_sink(
                &ro,
                &dbs,
                SimilarityCandidates::Set(&spu_cands),
                &[RelKindId(1)],
                EdgeDir::Out,
                EntityKey(1),
                2,
                JaccardCardinalityHint::SinglePeerUnique,
                &spu_16,
                &mut noop_sink,
            )
            .unwrap(),
            vec![(EntityKey(3), 1.0), (EntityKey(4), 1.0)]
        );
        assert_eq!(
            jaccard_similar_with_sink(
                &ro,
                &dbs,
                SimilarityCandidates::Set(&spu_cands),
                &[RelKindId(1)],
                EdgeDir::Out,
                EntityKey(1),
                2,
                JaccardCardinalityHint::SinglePeerUnique,
                &spu_15,
                &mut noop_sink,
            )
            .unwrap_err()
            .code,
            ErrorCode::ResourceLimit
        );

        // SinglePeerUnique (In): seed=101 <- mid=102 -> {103, 104, 105, 106(trashed)}.
        let mut adj_spu_in = Vec::new();
        let mut sink_spu_in = ClosureReadSink { on_adj: &mut |u, d| adj_spu_in.push((u, d)), on_entity: &mut |_| {} };
        let res_spu_in = jaccard_similar_with_sink(
            &ro,
            &dbs,
            SimilarityCandidates::Any,
            &[RelKindId(2)],
            EdgeDir::In,
            EntityKey(101),
            2,
            JaccardCardinalityHint::SinglePeerUnique,
            &live_opts,
            &mut sink_spu_in,
        )
        .unwrap();
        assert_eq!(res_spu_in, vec![(EntityKey(103), 1.0), (EntityKey(104), 1.0)]);
        assert_eq!(adj_spu_in, vec![(EntityKey(101), EdgeDir::In), (EntityKey(102), EdgeDir::Out)]);

        // Defensive guard: `EdgeDir::Both` or multi-`rel_kinds` ignores non-General hints safely.
        let res_both = jaccard_similar_with_sink(
            &ro,
            &dbs,
            SimilarityCandidates::Any,
            &[RelKindId(1)],
            EdgeDir::Both,
            EntityKey(1),
            2,
            JaccardCardinalityHint::AlwaysEmpty,
            &live_opts,
            &mut noop_sink,
        )
        .unwrap();
        assert_eq!(res_both, vec![(EntityKey(3), 1.0), (EntityKey(4), 1.0)]);

        // 3. General Phase-2 exact upper-bound pruning:
        //    - At `top_k = 1`, after inspecting 301 (score 1.0), 302 (0.75) is inspected only because
        //      its `ub = 3/3 = 1.0`? No: `ub(302) = (302, 1.0) >= worst(301, 1.0)` because `302 > 301`!
        //      So 302, 303, 304, 305 are ALL pruned in 0 Phase-2 reads!
        let mut adj_k1 = Vec::new();
        let mut sink_k1 = ClosureReadSink { on_adj: &mut |u, d| adj_k1.push((u, d)), on_entity: &mut |_| {} };
        let res_k1 = jaccard_similar_with_sink(
            &ro,
            &dbs,
            SimilarityCandidates::Any,
            &[RelKindId(4)],
            EdgeDir::Out,
            EntityKey(300),
            1,
            JaccardCardinalityHint::General,
            &live_opts,
            &mut sink_k1,
        )
        .unwrap();
        assert_eq!(res_k1, vec![(EntityKey(301), 1.0)]);
        assert!(adj_k1.contains(&(EntityKey(301), EdgeDir::Out)));
        for pruned in [302, 303, 304, 305] {
            assert!(
                !adj_k1.contains(&(EntityKey(pruned), EdgeDir::Out)),
                "candidate {pruned} must be pruned by upper bound at top_k=1"
            );
        }

        //    - At `top_k = 2`, 301 (1.0), 302 (0.75), 303 (1.0) are inspected (`heap` holds 301=1.0, 303=1.0),
        //      then 305 (`ub = 2/3 < 1.0`) and 304 (`ub = 1/3 < 1.0`) are pruned!
        let mut adj_k2 = Vec::new();
        let mut sink_k2 = ClosureReadSink { on_adj: &mut |u, d| adj_k2.push((u, d)), on_entity: &mut |_| {} };
        let res_k2 = jaccard_similar_with_sink(
            &ro,
            &dbs,
            SimilarityCandidates::Any,
            &[RelKindId(4)],
            EdgeDir::Out,
            EntityKey(300),
            2,
            JaccardCardinalityHint::General,
            &live_opts,
            &mut sink_k2,
        )
        .unwrap();
        assert_eq!(res_k2, vec![(EntityKey(301), 1.0), (EntityKey(303), 1.0)]);
        assert!(!adj_k2.contains(&(EntityKey(305), EdgeDir::Out)), "305 (ub=2/3) must be pruned");
        assert!(!adj_k2.contains(&(EntityKey(304), EdgeDir::Out)), "304 (ub=1/3) must be pruned");

        //    - Full `top_k = 10` returns exact unpruned ranking matching all 5 candidates.
        let res_all = jaccard_similar_tracked(
            &ro,
            &dbs,
            SimilarityCandidates::Any,
            &[RelKindId(4)],
            EdgeDir::Out,
            EntityKey(300),
            10,
            &live_opts,
            &mut |_, _| {},
            &mut |_| {},
        )
        .unwrap();
        assert_eq!(res_all.len(), 5);
        assert_eq!(res_all[0], (EntityKey(301), 1.0));
        assert_eq!(res_all[1], (EntityKey(303), 1.0));
        assert_eq!(res_all[2], (EntityKey(302), 0.75));
        assert_eq!(res_all[3].0, EntityKey(305));
        assert_eq!(res_all[4].0, EntityKey(304));

        // 4. Non-adjacent parallel edges `[202, 204, 202]` under `ManyToMany`:
        //    must deduplicate to `b = 2` (`score = 1/2 = 0.5`, NOT `1/3`!).
        let res_parallel = jaccard_similar_tracked(
            &ro,
            &dbs,
            SimilarityCandidates::Any,
            &[RelKindId(3)],
            EdgeDir::Out,
            EntityKey(201),
            10,
            &live_opts,
            &mut |_, _| {},
            &mut |_| {},
        )
        .unwrap();
        assert_eq!(res_parallel.len(), 1);
        assert_eq!(res_parallel[0].0, EntityKey(203));
        assert!((res_parallel[0].1 - 0.5).abs() < 1e-12);

        // 5. Adamic-Adar bounded `top_k` heap ordering + tie-break (`top_k = 2` vs `top_k = 10`).
        let aa_all = adamic_adar_similar_tracked(
            &ro,
            &dbs,
            SimilarityCandidates::Any,
            &[RelKindId(4)],
            EdgeDir::Out,
            EntityKey(300),
            10,
            &live_opts,
            &mut |_, _| {},
            &mut |_| {},
        )
        .unwrap();
        let aa_top2 = adamic_adar_similar_tracked(
            &ro,
            &dbs,
            SimilarityCandidates::Any,
            &[RelKindId(4)],
            EdgeDir::Out,
            EntityKey(300),
            2,
            &live_opts,
            &mut |_, _| {},
            &mut |_| {},
        )
        .unwrap();
        assert_eq!(aa_top2, aa_all[..2].to_vec());
        assert_eq!(aa_top2[0].0, EntityKey(301));
        assert_eq!(aa_top2[1].0, EntityKey(302));

        // 6. `TopKSimEntry` PartialEq check (same score + different key vs identical).
        assert_eq!(TopKSimEntry { key: EntityKey(1), score: 0.5 }, TopKSimEntry { key: EntityKey(1), score: 0.5 });
        assert_ne!(TopKSimEntry { key: EntityKey(1), score: 0.5 }, TopKSimEntry { key: EntityKey(2), score: 0.5 });
        assert_ne!(TopKSimEntry { key: EntityKey(1), score: 0.5 }, TopKSimEntry { key: EntityKey(1), score: 0.75 });

        // 7. `SinglePeerUnique` uses ZERO `meta_cache` (true O(top_k) = 16 B even with `include_trashed: false`
        //    across `Any`, `Type`, and `Set` candidates — and `Set` skips reads for non-member peers!).
        let spu_live_16 = GraphBuildOpts { include_trashed: false, max_heap_bytes: 16, ..GraphBuildOpts::default() };
        assert_eq!(
            jaccard_similar_with_sink(
                &ro,
                &dbs,
                SimilarityCandidates::Any,
                &[RelKindId(1)],
                EdgeDir::Out,
                EntityKey(1),
                2,
                JaccardCardinalityHint::SinglePeerUnique,
                &spu_live_16,
                &mut noop_sink,
            )
            .unwrap(),
            vec![(EntityKey(3), 1.0), (EntityKey(4), 1.0)]
        );
        // `Type(TypeId(1))` matches, `Type(TypeId(2))` filters out all peers in O(top_k) memory.
        assert_eq!(
            jaccard_similar_with_sink(
                &ro,
                &dbs,
                SimilarityCandidates::Type(TypeId(1)),
                &[RelKindId(1)],
                EdgeDir::Out,
                EntityKey(1),
                2,
                JaccardCardinalityHint::SinglePeerUnique,
                &spu_live_16,
                &mut noop_sink,
            )
            .unwrap(),
            vec![(EntityKey(3), 1.0), (EntityKey(4), 1.0)]
        );
        assert!(
            jaccard_similar_with_sink(
                &ro,
                &dbs,
                SimilarityCandidates::Type(TypeId(2)),
                &[RelKindId(1)],
                EdgeDir::Out,
                EntityKey(1),
                2,
                JaccardCardinalityHint::SinglePeerUnique,
                &spu_live_16,
                &mut noop_sink,
            )
            .unwrap()
            .is_empty()
        );
        // `Set([3, 6(trashed)])` with `include_trashed: false` reads ONLY `seed(1)`, `mid(2)`, `3`, and `6`
        // (skipping non-member peers 4, 5, 7!) and rejects trashed peer 6.
        let small_set = FxHashSet::from_iter([EntityKey(3), EntityKey(6)]);
        let mut set_ent_reads = Vec::new();
        let mut set_sink = ClosureReadSink { on_adj: &mut |_, _| {}, on_entity: &mut |e| set_ent_reads.push(e) };
        let res_set_live = jaccard_similar_with_sink(
            &ro,
            &dbs,
            SimilarityCandidates::Set(&small_set),
            &[RelKindId(1)],
            EdgeDir::Out,
            EntityKey(1),
            2,
            JaccardCardinalityHint::SinglePeerUnique,
            &spu_live_16,
            &mut set_sink,
        )
        .unwrap();
        assert_eq!(res_set_live, vec![(EntityKey(3), 1.0)]);
        assert!(!set_ent_reads.contains(&EntityKey(4)), "Set filter must skip the read for non-member peer 4");
        assert!(!set_ent_reads.contains(&EntityKey(5)), "Set filter must skip the read for non-member peer 5");
        // Trashed seed (6) on `SinglePeerUnique` with `!include_trashed` returns empty cleanly.
        assert!(
            jaccard_similar_with_sink(
                &ro,
                &dbs,
                SimilarityCandidates::Any,
                &[RelKindId(1)],
                EdgeDir::Out,
                EntityKey(6),
                2,
                JaccardCardinalityHint::SinglePeerUnique,
                &spu_live_16,
                &mut noop_sink,
            )
            .unwrap()
            .is_empty()
        );

        // 8. `adamic_adar_similar_with_sink` honors entry `check_cancel` even on missing/trashed seed.
        let cancelled = AtomicBool::new(true);
        let cancel_opts = GraphBuildOpts { cancel: Some(&cancelled), ..GraphBuildOpts::default() };
        let fuse_err = adamic_adar_similar_tracked(
            &ro,
            &dbs,
            SimilarityCandidates::Any,
            &[RelKindId(1)],
            EdgeDir::Out,
            EntityKey(9999),
            2,
            &cancel_opts,
            &mut |_, _| {},
            &mut |_| {},
        )
        .unwrap_err()
        .code;
        assert_eq!(fuse_err, ErrorCode::Cancelled);
    }

    #[test]
    fn stage1c_csr_cache_isolates_scopes_evicts_per_scope_and_resets_versions_on_clear() {
        let cache = CsrCache::new(16, 1024 * 1024);
        let scope_a = LockScopeId::fresh();
        let scope_b = LockScopeId::fresh();
        let g_a = Arc::new(CsrGraph { keys: vec![EntityKey(1)], offsets: vec![0, 0], targets: vec![], weights: None });
        let g_b = Arc::new(CsrGraph {
            keys: vec![EntityKey(2), EntityKey(3)],
            offsets: vec![0, 0, 0],
            targets: vec![],
            weights: None,
        });
        let bytes_a = g_a.heap_bytes();
        let bytes_b = g_b.heap_bytes();
        let ka_v2 = CsrCacheKey {
            scope: scope_a,
            schema_epoch: 1,
            commit_seq: 2,
            txnid: 2,
            source: CsrSourceKey::Nodes { include_trashed: false, nodes: vec![EntityKey(1)] },
            rel_kinds: vec![RelKindId(1)],
            weighted: false,
        };
        let kb_v1 = CsrCacheKey {
            scope: scope_b,
            schema_epoch: 1,
            commit_seq: 1,
            txnid: 1,
            source: CsrSourceKey::Nodes { include_trashed: false, nodes: vec![EntityKey(1)] },
            rel_kinds: vec![RelKindId(1)],
            weighted: false,
        };
        cache.put(ka_v2.clone(), Arc::clone(&g_a));
        cache.put(kb_v1.clone(), Arc::clone(&g_b));
        // Lookup by scope A vs scope B returns the exact graph for that scope (never cross-DB!).
        assert_eq!(cache.get(&ka_v2).unwrap().keys, vec![EntityKey(1)]);
        assert_eq!(cache.get(&kb_v1).unwrap().keys, vec![EntityKey(2), EntityKey(3)]);
        assert_eq!(
            cache.get_by_nodes(scope_a, 1, 2, 2, false, &[EntityKey(1)], &[RelKindId(1)], false).unwrap().keys,
            vec![EntityKey(1)]
        );
        assert_eq!(
            cache.get_by_nodes(scope_b, 1, 1, 1, false, &[EntityKey(1)], &[RelKindId(1)], false).unwrap().keys,
            vec![EntityKey(2), EntityKey(3)]
        );
        // Same `(epoch, seq, txnid)` on scope A must NOT match scope B's entry.
        let ka_v1 = CsrCacheKey { commit_seq: 1, txnid: 1, ..ka_v2.clone() };
        assert!(cache.get(&ka_v1).is_none());
        // Same-version cross-scope `get_by_nodes` (both at `(1, 1, 1)`) must return each scope's own graph!
        let same_ver_cache = CsrCache::new(16, 1024 * 1024);
        same_ver_cache.put(ka_v1.clone(), Arc::clone(&g_a));
        same_ver_cache.put(kb_v1.clone(), Arc::clone(&g_b));
        assert_eq!(
            same_ver_cache.get_by_nodes(scope_a, 1, 1, 1, false, &[EntityKey(1)], &[RelKindId(1)], false).unwrap().keys,
            vec![EntityKey(1)]
        );
        assert_eq!(
            same_ver_cache.get_by_nodes(scope_b, 1, 1, 1, false, &[EntityKey(1)], &[RelKindId(1)], false).unwrap().keys,
            vec![EntityKey(2), EntityKey(3)]
        );

        // Advancing scope A evicts ONLY scope A's bytes/entries while keeping scope B's entry intact.
        let ka_v3 = CsrCacheKey { commit_seq: 3, txnid: 3, ..ka_v2.clone() };
        assert!(cache.get(&ka_v3).is_none());
        assert_eq!(cache.inner.lock().total_bytes, bytes_b);
        assert_eq!(cache.get(&kb_v1).unwrap().keys, vec![EntityKey(2), EntityKey(3)]);

        // Stale `put` on scope A is ignored; newer `put` on scope A evicts older scope A only.
        cache.put(ka_v2.clone(), Arc::clone(&g_a));
        assert!(cache.get(&ka_v2).is_none());
        cache.put(ka_v3.clone(), Arc::clone(&g_a));
        let ka_v4 = CsrCacheKey { commit_seq: 4, txnid: 4, ..ka_v2.clone() };
        cache.put(ka_v4.clone(), Arc::clone(&g_a));
        assert_eq!(cache.inner.lock().total_bytes, bytes_a + bytes_b);
        assert_eq!(cache.get(&kb_v1).unwrap().keys, vec![EntityKey(2), EntityKey(3)]);

        // `clear()` clears `scope_versions`, allowing a lowered version after replacement.
        cache.clear();
        assert_eq!(cache.inner.lock().total_bytes, 0);
        cache.put(ka_v1.clone(), Arc::clone(&g_a));
        assert_eq!(cache.get(&ka_v1).unwrap().keys, vec![EntityKey(1)]);
    }
}
