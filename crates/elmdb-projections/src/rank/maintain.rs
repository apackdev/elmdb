use super::*;

/// Borrowed specification for a Push PageRank index.
#[derive(Debug, Clone, Copy)]
pub struct RankSpec<'a> {
    pub type_id: TypeId,
    pub relations: &'a [RelKindId],
    pub weighted: bool,
}

/// How far a commit may leave a score from what the links to its node imply, relative to the score.
const MAX_RESCALE: f64 = 1.0 / 16.0;

/// How far an out weight that is kept by adding and subtracting may be off, relative to it. `check_rank` allows ten
/// times as much.
pub(super) const MAX_WEIGHT_ERROR: f64 = 1e-10;

/// A node whose live out edges change by `changes`, in weights that are negative for removed edges.
///
/// Its other out edges need no attention. They each carry `damping * x * w / out_weight`, which stays the same
/// when `x` changes by the same factor as `out_weight`. The node's own residual takes up the difference in `x`.
pub(super) struct Rescale {
    pub(super) changes: Vec<(EntityKey, f64)>,
    pub(super) x: f64,
    pub(super) out_weight: f64,
    pub(super) weight_error: f64,
}

impl Rescale {
    /// `None` if the score or the out weight could end up too far off. All out edges must be read then. As that
    /// brings both in line, it takes a change of a good part of them, or a great many changes, to happen again.
    pub(super) fn new(node: RankNode, mut changes: Vec<(EntityKey, f64)>) -> Option<Self> {
        changes.retain(|&(_, w)| w != 0.0);
        let mut sum = WeightSum::after(&node);
        changes.iter().for_each(|&(_, w)| sum.add(w));
        let (out_weight, weight_error) = sum.total();
        // Subtracting leaves the error of a sum that was once large. Of a negative one nothing is right.
        if !changes.is_empty() && weight_error > out_weight * MAX_WEIGHT_ERROR {
            return None;
        }
        let mut new = Self { changes, x: node.x, out_weight, weight_error };
        if new.changes.is_empty() || node.x == 0.0 {
            return Some(new);
        }
        new.x *= out_weight / node.out_weight;
        let close = (node.r + node.x - new.x).abs() <= new.x * MAX_RESCALE;
        (new.x.is_finite() && close).then_some(new)
    }
}

/// Applies coalesced entity & edge deltas to a Push PageRank index while preserving the exact ZLG invariant.
/// Scores change in drains, so a new node scores zero until the next one. Only the score of a node whose out
/// edges change may move here too (see `Rescale`). This makes the cost of a changed edge independent of how
/// many others its source has, on average over many changes.
pub fn apply_deltas<W: KvMut>(
    txn: &mut W,
    dbs: &SystemDbs,
    db: SubDbHandle,
    spec: RankSpec<'_>,
    entity_deltas: &[EntityDelta],
    edge_deltas: &[EdgeDelta],
) -> Result<()> {
    let type_id = spec.type_id;
    let relations = spec.relations;
    let weighted = spec.weighted;
    let (mut meta, mut budget) = load_rank_state(txn, db)?;
    let alpha = meta.damping;
    let teleport = 1.0 - alpha;
    let rel_set: FxHashSet<RelKindId> = relations.iter().copied().collect();

    // Track entity liveness transitions affecting `type_id`.
    let mut newly_live: Vec<EntityKey> = Vec::new();
    let mut newly_dead: Vec<EntityKey> = Vec::new();
    for d in entity_deltas {
        if d.type_id != type_id || !d.liveness_changed {
            continue;
        }
        let was_live = d.before.as_ref().is_some_and(|r| !r.header.is_trashed());
        let is_live = d.after.as_ref().is_some_and(|r| !r.header.is_trashed());
        if !was_live && is_live {
            newly_live.push(d.key);
        } else if was_live && !is_live {
            newly_dead.push(d.key);
        }
    }

    // Group edge deltas affecting tracked relation kinds by source vertex so multi-edge mutations on the
    // same vertex adjust residuals in one exact O(deg(u)) step!
    let mut edges_by_src: BTreeMap<EntityKey, Vec<&EdgeDelta>> = BTreeMap::new();
    let mut touched_sources: BTreeSet<EntityKey> = BTreeSet::new();
    for ed in edge_deltas {
        if !rel_set.is_empty() && !rel_set.contains(&ed.kind) {
            continue;
        }
        let before_src = ed.before.as_ref().map(|b| b.src);
        if let Some(src) = before_src {
            edges_by_src.entry(src).or_default().push(ed);
            touched_sources.insert(src);
        }
        if let Some(ref a) = ed.after
            && before_src != Some(a.src)
        {
            edges_by_src.entry(a.src).or_default().push(ed);
            touched_sources.insert(a.src);
        }
    }

    // Any live vertex with an edge pointing to a newly-dead or newly-live entity also changes its active out_weight!
    let mut switched_edges: FxHashMap<EntityKey, Vec<(EntityKey, f64)>> = FxHashMap::default();
    for (keys, sign) in [(&newly_dead, -1.0), (&newly_live, 1.0)] {
        for &k in keys {
            let switches = txn.get(db, &node_key(k))?.is_some() == (sign < 0.0);
            for (src, w, _) in scan_adj_in_raw(txn, dbs, k, relations)? {
                touched_sources.insert(src);
                if switches {
                    switched_edges.entry(src).or_default().push((k, sign * effective_weight(w, weighted)));
                }
            }
            touched_sources.insert(k);
        }
    }

    if newly_live.is_empty() && newly_dead.is_empty() && touched_sources.is_empty() {
        return Ok(());
    }

    // Snapshot pre-delta live node membership and outgoing transitions for every touched source BEFORE mutating `TAG_NODES`.
    let mut old_state: FxHashMap<EntityKey, (RankNode, Vec<(EntityKey, f64)>)> = FxHashMap::default();
    let dead_set: FxHashSet<EntityKey> = newly_dead.iter().copied().collect();
    let live_set: FxHashSet<EntityKey> = newly_live.iter().copied().collect();
    let mut rescales: FxHashMap<EntityKey, Rescale> = FxHashMap::default();

    for &src in &touched_sources {
        let Some(node) = load_node(txn, db, src)? else {
            continue;
        };
        if !dead_set.contains(&src) && !live_set.contains(&src) {
            // `switched_edges` holds the edges after the commit whose target enters or leaves the index. Given
            // those, an edge that the commit added or removed counts if its target was in the index before.
            let mut changes = switched_edges.remove(&src).unwrap_or_default();
            for ed in edges_by_src.get(&src).into_iter().flatten() {
                for (edge, sign) in [(&ed.before, -1.0), (&ed.after, 1.0)] {
                    if let Some(edge) = edge.as_ref().filter(|edge| edge.src == src)
                        && txn.get(db, &node_key(edge.dst))?.is_some()
                    {
                        changes.push((edge.dst, sign * effective_weight(edge.weight, weighted)));
                    }
                }
            }
            if let Some(rescale) = Rescale::new(node.node, changes) {
                rescales.insert(src, rescale);
                continue;
            }
        }
        // Reconstruct `old_edges` from current `adj_out` minus `after` deltas plus `before` deltas,
        // filtering targets by pre-delta live membership (nodes currently in `TAG_NODES`, which has not yet
        // removed `newly_dead` or added `newly_live`!).
        let cur_raw = scan_adj_out_raw(txn, dbs, src, relations)?;
        let mut counts: BTreeMap<(EntityKey, u64), i64> = BTreeMap::new();
        for (dst, w, _) in cur_raw {
            let ew = effective_weight(w, weighted);
            if ew > 0.0 {
                *counts.entry((dst, ew.to_bits())).or_insert(0) += 1;
            }
        }
        if let Some(eds) = edges_by_src.get(&src) {
            for ed in eds {
                if let Some(ref a) = ed.after
                    && a.src == src
                {
                    let ew = effective_weight(a.weight, weighted);
                    if ew > 0.0 {
                        *counts.entry((a.dst, ew.to_bits())).or_insert(0) -= 1;
                    }
                }
                if let Some(ref b) = ed.before
                    && b.src == src
                {
                    let ew = effective_weight(b.weight, weighted);
                    if ew > 0.0 {
                        *counts.entry((b.dst, ew.to_bits())).or_insert(0) += 1;
                    }
                }
            }
        }
        let mut old_edges = Vec::new();
        for ((dst, w_bits), cnt) in counts {
            if cnt > 0 && txn.get(db, &node_key(dst))?.is_some() {
                let w = f64::from_bits(w_bits);
                for _ in 0..cnt {
                    old_edges.push((dst, w));
                }
            }
        }
        old_state.insert(src, (node.node, old_edges));
    }

    // Step 1: Add newly-live nodes (initially x = 0, r = teleport) and remove newly-dead nodes.
    for &k in &newly_live {
        if load_node(txn, db, k)?.is_none() {
            let n = RankNode { x: 0.0, r: teleport, out_weight: 0.0, weight_error: 0.0 };
            budget.replace(0.0, 0.0, n.x, n.r)?;
            save_node(txn, db, k, None, n, meta.epsilon, &mut budget)?;
            meta.node_count = meta.node_count.saturating_add(1);
        }
    }
    for &k in &newly_dead {
        if let Some(old_node) = load_node(txn, db, k)? {
            // Subtract outgoing mass `k` was contributing to surviving neighbors!
            if old_node.x != 0.0
                && let Some((_, old_edges)) = old_state.get(&k)
            {
                let old_probs = normalized_transitions(old_edges);
                let mass = alpha * old_node.x;
                for (dst, prob) in old_probs {
                    if dst == k || dead_set.contains(&dst) {
                        continue;
                    }
                    if let Some(old) = load_node(txn, db, dst)? {
                        let mut dn = old.node;
                        budget.add_residual(&mut dn, -mass * prob)?;
                        save_node(txn, db, dst, Some(old), dn, meta.epsilon, &mut budget)?;
                    }
                }
            }
            budget.replace(old_node.x, old_node.r, 0.0, 0.0)?;
            txn.remove(db, &node_key(k))?;
            txn.remove(db, &order_key(old_node.indexed_x, k))?;
            if old_node.indexed_x != old_node.x {
                cells::track(&mut budget, old_node.indexed_x, false)?;
            }
            let old = DirtyKey::queued(budget.layout, k, old_node.r, meta.epsilon);
            update_dirty(txn, db, old, None, false)?;
            meta.node_count = meta.node_count.saturating_sub(1);
        }
    }

    // Step 2: Reconcile outgoing transition deltas for every surviving touched source!
    let mut residual_adjust: BTreeMap<EntityKey, f64> = BTreeMap::new();
    for &src in &touched_sources {
        if dead_set.contains(&src) {
            continue;
        }
        let Some(node) = load_node(txn, db, src)? else {
            continue;
        };
        if let Some(Rescale { changes, x, out_weight, weight_error }) = rescales.remove(&src) {
            if changes.is_empty() {
                continue;
            }
            if node.x != 0.0 {
                for (dst, w) in changes {
                    *residual_adjust.entry(dst).or_insert(0.0) += alpha * node.x * (w / node.out_weight);
                }
            }
            let new = RankNode { x, r: node.r + (node.x - x), out_weight, weight_error };
            budget.replace(node.x, node.r, new.x, new.r)?;
            save_node(txn, db, src, Some(node), new, meta.epsilon, &mut budget)?;
            continue;
        }
        let new_edges = live_out_edges(txn, dbs, db, src, relations, weighted)?;
        let new_probs = normalized_transitions(&new_edges);
        let (out_weight, weight_error) = WeightSum::of(new_edges.iter().map(|&(_, w)| w));

        let mut new = RankNode { out_weight, weight_error, ..node.node };
        // Only nodes that existed pre-delta with non-zero x could have pushed mass along old/new edges!
        if !live_set.contains(&src)
            && node.x != 0.0
            && let Some((_, old_edges)) = old_state.get(&src)
        {
            // Every target is updated anyway, so the score takes up the residual, as in a drain.
            new.x += node.r;
            new.r = 0.0;
            budget.replace(node.x, node.r, new.x, new.r)?;
            let old_probs = normalized_transitions(old_edges);
            for (dst, prob) in old_probs {
                if !dead_set.contains(&dst) {
                    *residual_adjust.entry(dst).or_insert(0.0) -= alpha * node.x * prob;
                }
            }
            for (dst, prob) in &new_probs {
                *residual_adjust.entry(*dst).or_insert(0.0) += alpha * new.x * prob;
            }
        }

        save_node(txn, db, src, Some(node), new, meta.epsilon, &mut budget)?;
    }

    for (dst, delta_r) in residual_adjust {
        if delta_r == 0.0 {
            continue;
        }
        if let Some(old) = load_node(txn, db, dst)? {
            let mut dn = old.node;
            budget.add_residual(&mut dn, delta_r)?;
            save_node(txn, db, dst, Some(old), dn, meta.epsilon, &mut budget)?;
        }
    }

    budget.save(txn, db, meta)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct NodeIdx(pub(super) u32);

impl NodeIdx {
    #[inline]
    pub(super) fn as_usize(self) -> usize {
        self.0 as usize
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct HeapSlot(pub(super) u32);

impl HeapSlot {
    const ABSENT: Self = Self(u32::MAX);

    #[inline]
    pub(super) fn is_present(self) -> bool {
        self.0 != u32::MAX
    }

    #[inline]
    pub(super) fn as_usize(self) -> usize {
        self.0 as usize
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct DirtyQueueItem {
    pub(super) priority: f64,
    pub(super) key: EntityKey,
    pub(super) idx: NodeIdx,
}

impl DirtyQueueItem {
    #[inline]
    pub(super) fn higher_than(self, other: Self) -> bool {
        self.priority.total_cmp(&other.priority).then_with(|| other.key.cmp(&self.key)) == Ordering::Greater
    }
}

/// Place of a node in a cyclic sweep, whose passes are numbered 0, -1, -2 and so on. A node without out edges
/// passes nothing on, so it can wait until all others are done and then needs only one push. Such nodes come
/// last, largest residual first.
fn sweep_priority(pass: f64, node: &RankNode) -> f64 {
    if node.out_weight == 0.0 { -1e200 / node.r.abs() } else { pass }
}

/// 4-ary indexed max-heap over dense `NodeIdx` handles (`0..nodes.len()`).
///
/// Guarantees:
/// - Each node index appears in `entries` at most once (`entries.len() <= pos.len()`), so
///   peak heap memory is strictly `<= |V|` with zero stale entries and zero compaction stalls.
/// - `pos` stores 4-byte `HeapSlot` values (`HeapSlot::ABSENT` sentinel, 16 entries per cache line).
/// - 4-ary branching (`parent = (i - 1) >> 2`, `children = (i << 2) + 1..=4`) halves tree height
///   for Push PageRank's `deg:1` `upsert:pop` asymmetry, using hole-sifting for half the writes.
/// - Equal priorities break ties by smallest `EntityKey`, including during a cyclic sweep.
#[derive(Debug, Default)]
pub(super) struct IndexedMaxHeap {
    pub(super) entries: Vec<DirtyQueueItem>,
    pub(super) pos: Vec<HeapSlot>,
}

impl IndexedMaxHeap {
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }

    #[inline]
    pub(super) fn register_node(&mut self) {
        self.pos.push(HeapSlot::ABSENT);
    }

    /// Hole-sifts `item` upward from `hole` in the 4-ary heap, writing `item` once at its final slot.
    pub(super) fn sift_up(&mut self, mut hole: usize, item: DirtyQueueItem) {
        while hole > 0 {
            let parent = (hole - 1) >> 2;
            let parent_item = self.entries[parent];
            if item.higher_than(parent_item) {
                self.entries[hole] = parent_item;
                self.pos[parent_item.idx.as_usize()] = HeapSlot(hole as u32);
                hole = parent;
            } else {
                break;
            }
        }
        self.entries[hole] = item;
        self.pos[item.idx.as_usize()] = HeapSlot(hole as u32);
    }

    /// Hole-sifts `item` downward from `hole` in the 4-ary heap, writing `item` once at its final slot.
    pub(super) fn sift_down(&mut self, mut hole: usize, item: DirtyQueueItem) {
        let len = self.entries.len();
        loop {
            let first_child = (hole << 2) + 1;
            if first_child >= len {
                break;
            }
            let end_child = (first_child + 4).min(len);
            let mut best = first_child;
            let mut best_item = self.entries[best];
            for (offset, &candidate) in self.entries[first_child..end_child].iter().enumerate().skip(1) {
                if candidate.higher_than(best_item) {
                    best = first_child + offset;
                    best_item = candidate;
                }
            }
            if best_item.higher_than(item) {
                self.entries[hole] = best_item;
                self.pos[best_item.idx.as_usize()] = HeapSlot(hole as u32);
                hole = best;
            } else {
                break;
            }
        }
        self.entries[hole] = item;
        self.pos[item.idx.as_usize()] = HeapSlot(hole as u32);
    }

    /// Appends `item` into an unheapified batch (follow with `finish_heapify()`).
    pub(super) fn push_unheapified(&mut self, item: DirtyQueueItem) {
        let slot = self.entries.len();
        self.entries.push(item);
        self.pos[item.idx.as_usize()] = HeapSlot(slot as u32);
    }

    /// Restores the 4-ary max-heap invariant in `O(k)` via bottom-up Floyd heapify.
    pub(super) fn finish_heapify(&mut self) {
        if self.entries.is_empty() {
            return;
        }
        for i in (0..=(self.entries.len() / 4)).rev() {
            let item = self.entries[i];
            self.sift_down(i, item);
        }
    }

    /// Inserts or updates `idx`'s priority in `O(log_4 |V|)`.
    pub(super) fn upsert(&mut self, idx: NodeIdx, key: EntityKey, priority: f64) {
        let item = DirtyQueueItem { priority, key, idx };
        let slot = self.pos[idx.as_usize()];
        if slot.is_present() {
            let s = slot.as_usize();
            let prev = self.entries[s];
            if item.higher_than(prev) {
                self.sift_up(s, item);
            } else {
                self.sift_down(s, item);
            }
        } else {
            let s = self.entries.len();
            self.entries.push(item);
            self.sift_up(s, item);
        }
    }

    /// Removes `idx` from the heap in `O(log_4 |V|)` if currently present.
    pub(super) fn remove(&mut self, idx: NodeIdx) {
        let slot = self.pos[idx.as_usize()];
        if !slot.is_present() {
            return;
        }
        let s = slot.as_usize();
        self.pos[idx.as_usize()] = HeapSlot::ABSENT;
        let last = self.entries.pop().expect("non-empty heap when slot is present");
        if s < self.entries.len() {
            if s > 0 && last.higher_than(self.entries[(s - 1) >> 2]) {
                self.sift_up(s, last);
            } else {
                self.sift_down(s, last);
            }
        }
    }

    /// Pops the maximum `(abs_r, key, idx)` entry in `O(log_4 |V|)`.
    pub(super) fn pop(&mut self) -> Option<DirtyQueueItem> {
        let top = *self.entries.first()?;
        self.remove(top.idx);
        Some(top)
    }
}

pub(super) struct WorkingNode {
    pub(super) key: EntityKey,
    pub(super) orig_x: f64,
    indexed_x: f64,
    pub(super) orig_r: f64,
    pub(super) node: RankNode,
    repair_dirty: bool,
}

/// Encapsulated Push PageRank working set enforcing 1-to-1 invariants across `nodes`, `key_to_idx`,
/// `adj_cache`, and `heap`: every residual mutation automatically syncs the 4-ary `IndexedMaxHeap`,
/// and every live neighbor is read from KV storage at most once and cached by dense `NodeIdx`.
pub(super) struct RankWorkingSet<'a> {
    pub(super) eps: f64,
    pub(super) budget: RankBudget,
    sweep: Option<f64>,
    pub(super) relations: &'a [RelKindId],
    pub(super) weighted: bool,
    pub(super) nodes: Vec<WorkingNode>,
    pub(super) key_to_idx: FxHashMap<EntityKey, NodeIdx>,
    pub(super) heap: IndexedMaxHeap,
    pub(super) adj_cache: Vec<Option<Vec<(NodeIdx, f64)>>>,
}

impl<'a> RankWorkingSet<'a> {
    pub(super) fn new(eps: f64, budget: RankBudget, relations: &'a [RelKindId], weighted: bool) -> Self {
        Self {
            eps,
            budget,
            sweep: None,
            relations,
            weighted,
            nodes: Vec::new(),
            key_to_idx: FxHashMap::default(),
            heap: IndexedMaxHeap::default(),
            adj_cache: Vec::new(),
        }
    }

    #[inline]
    pub(super) fn push_node(&mut self, key: EntityKey, node: StoredNode) -> NodeIdx {
        debug_assert!(self.nodes.len() < u32::MAX as usize);
        let idx = NodeIdx(self.nodes.len() as u32);
        self.nodes.push(WorkingNode {
            key,
            orig_x: node.x,
            orig_r: node.r,
            node: node.node,
            indexed_x: node.indexed_x,
            repair_dirty: false,
        });
        self.key_to_idx.insert(key, idx);
        self.adj_cache.push(None);
        self.heap.register_node();
        idx
    }

    /// Bound node loads and stale repairs by `limit`, resuming at the first unseeded key.
    /// Keeping that exact key handles both layouts, including u64::MAX at a
    /// bucket boundary. At EOF even an exact fill is a complete frontier.
    pub(super) fn seed_from_dirty<'txn, R: KvRead>(
        &mut self,
        txn: &'txn R,
        db: SubDbHandle,
        start: &[u8],
        limit: usize,
        stale_dirty: &mut Vec<Vec<u8>>,
    ) -> Result<(usize, Option<elmdb_storage::KvBytes<'txn>>)> {
        debug_assert!(self.heap.entries.is_empty());
        let mut seeded_count = 0usize;
        let mut next_dirty = None;
        let mut cur = txn.cursor(db)?;
        let mut step = cur.seek_ge(start)?;
        while let Some((k, _)) = step {
            if k.first() != Some(&TAG_DIRTY) {
                break;
            }
            if seeded_count == limit {
                next_dirty = Some(k);
                break;
            }
            let ek = DirtyKey::parse(self.budget.layout, &k)?;
            let cached = self.key_to_idx.get(&ek).copied();
            let idx = if let Some(idx) = cached {
                idx
            } else if let Some(node) = load_node(txn, db, ek)? {
                let idx = self.push_node(ek, node);
                let ar = node.r.abs();
                if ar > self.eps {
                    self.heap.push_unheapified(DirtyQueueItem { priority: ar, key: ek, idx });
                }
                idx
            } else {
                seeded_count += 1;
                stale_dirty.push(k.into_owned());
                step = cur.next()?;
                continue;
            };
            let wn = &mut self.nodes[idx.as_usize()];
            // Compare with the on-disk residual, even if a previous push
            // canceled it. The same node can become dirty again before writeback.
            let original = DirtyKey::queued(self.budget.layout, ek, wn.orig_r, self.eps);
            let stale = original.as_ref().map(DirtyKey::bytes) != Some(k.as_ref());
            if stale {
                stale_dirty.push(k.into_owned());
                wn.repair_dirty = true;
            }
            // The heap already tracks cached nodes. Skip canceled neighbors
            // in this cursor pass while still charging every stale repair.
            if cached.is_none() || stale {
                seeded_count += 1;
            }
            step = cur.next()?;
        }
        // Rewiring can seed both signs. A key-ordered cyclic sweep coalesces
        // opposing waves before pushing, instead of chasing the largest
        // residual back and forth. Sinks cannot propagate any mass, so
        // a sink-only frontier should always absorb the largest change first.
        // Priorities are the negated sweep number, then ascending entity key. See `sweep_priority` for sinks.
        self.sweep = None;
        if next_dirty.is_none()
            && let Some(first) = self.heap.entries.first()
        {
            let sign = self.nodes[first.idx.as_usize()].node.r.is_sign_positive();
            let mut frontier = self.heap.entries.iter().map(|v| &self.nodes[v.idx.as_usize()].node);
            if frontier.clone().any(|node| node.r.is_sign_positive() != sign)
                && frontier.any(|node| node.out_weight != 0.0)
            {
                self.sweep = Some(0.0);
                for entry in &mut self.heap.entries {
                    entry.priority = sweep_priority(0.0, &self.nodes[entry.idx.as_usize()].node);
                }
            }
        }
        self.heap.finish_heapify();
        Ok((seeded_count, next_dirty))
    }

    /// Pops the next vertex, absorbs its residual into `x`, zeros `r`, and returns
    /// `(u_idx, delta, out_weight)`.
    pub(super) fn pop_max(&mut self) -> Result<Option<(NodeIdx, f64, f64)>> {
        let Some(item) = self.heap.pop() else { return Ok(None) };
        let wn = &mut self.nodes[item.idx.as_usize()];
        debug_assert!(wn.node.r.abs() > self.eps);
        if self.sweep.is_some() {
            self.sweep = Some(item.priority);
        } else {
            debug_assert_eq!(wn.node.r.abs().to_bits(), item.priority.to_bits());
        }
        let delta = wn.node.r;
        let out_weight = wn.node.out_weight;
        self.budget.replace(wn.node.x, delta, wn.node.x + delta, 0.0)?;
        wn.node.x += delta;
        wn.node.r = 0.0;
        Ok(Some((item.idx, delta, out_weight)))
    }

    /// Distributes `mass` across `u_idx`'s normalized out-neighbors, resolving each newly discovered
    /// neighbor via a single KV lookup on first expansion and indexing `adj_cache` directly by
    /// `NodeIdx` (zero hashing in the hot loop on subsequent pushes).
    pub(super) fn push_to_neighbors<R: KvRead>(
        &mut self,
        txn: &R,
        dbs: &SystemDbs,
        db: SubDbHandle,
        u_idx: NodeIdx,
        mass: f64,
    ) -> Result<()> {
        if self.adj_cache[u_idx.as_usize()].is_none() {
            let src = self.nodes[u_idx.as_usize()].key;
            let raw = scan_adj_out_raw(txn, dbs, src, self.relations)?;
            let mut edges: Vec<(NodeIdx, f64)> = Vec::with_capacity(raw.len());
            for (dst, w, _) in raw {
                let ew = effective_weight(w, self.weighted);
                if ew > 0.0 {
                    let dst_idx = match self.key_to_idx.get(&dst).copied() {
                        Some(idx) => Some(idx),
                        None => load_node(txn, db, dst)?.map(|node| self.push_node(dst, node)),
                    };
                    if let Some(idx) = dst_idx {
                        edges.push((idx, ew));
                    }
                }
            }
            let probs = normalized_transitions(&edges);
            self.adj_cache[u_idx.as_usize()] = Some(probs);
        }
        let probs = self.adj_cache[u_idx.as_usize()].as_deref().expect("populated adj_cache entry");
        let src = self.nodes[u_idx.as_usize()].key;
        for &(v_idx, prob) in probs {
            let wn = &mut self.nodes[v_idx.as_usize()];
            self.budget.add_residual(&mut wn.node, mass * prob)?;
            let ar = wn.node.r.abs();
            if ar > self.eps {
                let priority = self
                    .sweep
                    .map_or(ar, |pass| sweep_priority(if wn.key > src { pass } else { pass - 1.0 }, &wn.node));
                self.heap.upsert(v_idx, wn.key, priority);
            } else {
                self.heap.remove(v_idx);
            }
        }
        Ok(())
    }

    pub(super) fn into_nodes(self) -> Vec<WorkingNode> {
        self.nodes
    }
}

#[cfg(test)]
std::thread_local! {
    pub(super) static LAST_DRAIN_PEAK_HEAP: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(super) static LAST_DRAIN_REFILLS: std::cell::RefCell<Vec<(usize, usize)>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Runs up to `max_pushes` Zhang-Lofgren-Goel residual pushes on dirty nodes inside the given write txn.
/// Returns the number of pushes executed, bounded by the caller and the global error budget.
pub fn drain_pushes_in_txn<W: KvMut>(
    txn: &mut W,
    dbs: &SystemDbs,
    db: SubDbHandle,
    relations: &[RelKindId],
    weighted: bool,
    max_pushes: usize,
) -> Result<usize> {
    #[cfg(test)]
    {
        LAST_DRAIN_PEAK_HEAP.with(|c| c.set(0));
        LAST_DRAIN_REFILLS.with(|v| v.borrow_mut().clear());
    }
    if max_pushes == 0 {
        return Ok(0);
    }
    let (meta, budget) = load_rank_state(txn, db)?;
    let alpha = meta.damping;
    let eps = meta.epsilon;
    // Read-through / write-back working set with a 4-ary indexed Gauss-Southwell heap seeded lazily
    // from `TAG_DIRTY` with at most the remaining push count in new loads per refill.
    let mut ws = RankWorkingSet::new(eps, budget, relations, weighted);
    let mut next_dirty = Some(std::borrow::Cow::Borrowed(&[TAG_DIRTY][..]));
    let mut stale_dirty = Vec::new();
    let mut pushes = 0usize;

    while pushes < max_pushes && !ws.budget.settled() {
        let (u_idx, delta, out_weight) = match ws.pop_max()? {
            Some(entry) => entry,
            None => {
                let Some(start) = next_dirty else {
                    break;
                };
                let (seeded_count, resume) =
                    ws.seed_from_dirty(txn, db, &start, max_pushes - pushes, &mut stale_dirty)?;
                // Resume at the first unseeded physical key. This also
                // crosses a bucket ending in EntityKey(u64::MAX).
                debug_assert!(resume.as_ref().is_none_or(|next| next > &start));
                next_dirty = resume;
                #[cfg(test)]
                if seeded_count > 0 {
                    LAST_DRAIN_REFILLS.with(|v| v.borrow_mut().push((pushes, seeded_count)));
                    LAST_DRAIN_PEAK_HEAP.with(|c| c.set(c.get().max(ws.heap.len())));
                }
                if seeded_count == 0 {
                    break;
                }
                continue;
            }
        };
        pushes += 1;

        // mutant-skip: replace > with >= in drain_pushes_in_txn
        // When `out_weight == 0.0`, `scan_adj_out_raw` has no live positive-weight edges so entering the branch is an equivalent no-op optimization.
        if out_weight > 0.0 {
            ws.push_to_neighbors(txn, dbs, db, u_idx, alpha * delta)?;
            #[cfg(test)]
            LAST_DRAIN_PEAK_HEAP.with(|c| c.set(c.get().max(ws.heap.len())));
        }
    }

    for key in stale_dirty {
        txn.remove(db, &key)?;
    }
    let mut updated = ws.budget;
    // The loop ends before the push limit only when it has nothing left to do.
    updated.scored |= meta.node_count > 0 && (pushes < max_pushes || updated.settled());
    let mut nodes = ws.into_nodes();
    nodes.sort_unstable_by_key(|wn| wn.key);
    for wn in nodes {
        let ek = wn.key;
        let node = wn.node;
        let x_changed = wn.orig_x.to_bits() != node.x.to_bits();
        let r_changed = wn.orig_r.to_bits() != node.r.to_bits();
        if x_changed || r_changed {
            if !node.x.is_finite() || !node.r.is_finite() {
                return Err(ElmdbError::new(ErrorCode::Internal, "non-finite Push PageRank node state"));
            }
            cells::write(txn, db, &mut updated, ek, Some((wn.indexed_x, wn.orig_x)), node)?;
        }
        let before = DirtyKey::queued(budget.layout, ek, wn.orig_r, eps);
        let after = DirtyKey::queued(budget.layout, ek, node.r, eps);
        update_dirty(txn, db, before, after, wn.repair_dirty)?;
    }
    if budget != updated {
        updated.save(txn, db, meta)?;
    }

    Ok(pushes)
}

/// Drives bounded push PageRank drain commits on `engine` for `index_id` until `max_pushes` or convergence.
pub fn drain_rank_chunk<S: KvStore, C: Clock>(
    engine: &Engine<S, C>,
    index_id: IndexId,
    max_pushes: usize,
) -> Result<usize> {
    Ok(drain_rank_chunk_with_receipt(engine, index_id, max_pushes)?.0)
}

/// Use the same decision on the read fast path and under the writer lock.
fn needs_drain<R: KvRead>(txn: &R, db: SubDbHandle) -> Result<bool> {
    if load_rank_state(txn, db)?.1.settled() {
        return Ok(false);
    }
    let mut cur = txn.cursor(db)?;
    Ok(cur.seek_ge(&[TAG_DIRTY])?.is_some_and(|(k, _)| k.first() == Some(&TAG_DIRTY)))
}

/// Like `drain_rank_chunk`, also returning `Some(maint_receipt)` whenever a
/// maintenance write actually committed (returning `None` without bumping `maint_seq` on 0-work races!).
pub fn drain_rank_chunk_with_receipt<S: KvStore, C: Clock>(
    engine: &Engine<S, C>,
    index_id: IndexId,
    max_pushes: usize,
) -> Result<(usize, Option<MaintReceipt>)> {
    // Fast RO pre-check so converged rank indexes never take the write lock!
    {
        let (ro, schema) = engine.begin_read_pinned()?;
        let def = schema
            .index_by_id(index_id)
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index id {}", index_id.0)))?;
        if !matches!(def.kind, IndexKind::Rank { .. }) {
            return Err(ElmdbError::new(ErrorCode::InvalidArgument, "index is not a Rank index"));
        }
        if max_pushes == 0 {
            return Ok((0, None));
        }
        if let Some(db) = ro.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT)? {
            if !needs_drain(&ro, db)? {
                return Ok((0, None));
            }
        } else {
            return Ok((0, None));
        }
    }

    let committed = engine.run_maintenance_write_opt(|txn, schema, dbs| {
        let def = schema
            .index_by_id(index_id)
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index id {}", index_id.0)))?;
        let IndexKind::Rank { relations, weighted } = &def.kind else {
            return Err(ElmdbError::new(ErrorCode::InvalidArgument, "index is not a Rank index"));
        };
        let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
        if !needs_drain(txn, db)? {
            // A concurrent drainer may have reached the global bound or exhausted the queue.
            return Ok(None);
        }
        let pushes = drain_pushes_in_txn(txn, dbs, db, relations, *weighted, max_pushes)?;
        Ok(Some(pushes))
    })?;
    match committed {
        Some((pushes, mr)) => Ok((pushes, Some(mr))),
        None => Ok((0, None)),
    }
}

/// Drains to the global L1 budget, or to the per-node epsilon for legacy indexes.
pub fn flush_rank<S: KvStore, C: Clock>(engine: &Engine<S, C>, index_id: IndexId) -> Result<usize> {
    let mut total = 0usize;
    loop {
        let n = drain_rank_chunk(engine, index_id, FLUSH_PUSH_BUDGET)?;
        total += n;
        if n == 0 {
            break;
        }
    }
    Ok(total)
}

pub(super) const EAGER_PUSH_CAP: usize = 1_000_000;

/// Runs bounded FIFO pushes over a fresh CSR graph, preserving the exact
/// linear residual invariant `r(v) = (1 - α) + α * Σ (w/out_w) * x(u) - x(v)`.
pub(super) fn converge_in_memory(
    offsets: &[usize],
    targets: &[usize],
    probs: &[f64],
    alpha: f64,
    eps: f64,
    max_pushes: usize,
) -> Result<(Vec<f64>, Vec<f64>, usize)> {
    let n = offsets.len().saturating_sub(1);
    let teleport = 1.0 - alpha;
    // Fresh residuals are nonnegative. Absorbing d adds d to the estimates
    // and removes d from the residuals at a sink, or (1 - alpha) * d elsewhere.
    // This O(1) hint avoids fixed-point arithmetic on every edge. Only a
    // verified balance can terminate the build before the work cap.
    let rate = RankBudget::rate(alpha);
    let mut balance = teleport * n as f64;
    let mut x = vec![0.0f64; n];
    let mut r = vec![teleport; n];
    let mut queue: VecDeque<usize> = (0..n).collect();
    let mut in_queue = vec![true; n];
    let mut pushes = 0usize;
    while let Some(u) = queue.pop_front() {
        in_queue[u] = false;
        let delta = r[u];
        if delta.abs() <= eps {
            continue;
        }
        if pushes >= max_pushes {
            break;
        }
        // A unit-probability self-loop has no external effects. Sum its
        // geometric series in one push, including any later arrivals.
        let edges = offsets[u]..offsets[u + 1];
        let self_loop = targets[edges.clone()] == [u];
        let absorbed = if self_loop { delta / teleport } else { delta };
        x[u] += absorbed;
        r[u] = 0.0;
        pushes += 1;
        balance -= absorbed * (rate + if edges.is_empty() { 1.0 } else { teleport });
        if !self_loop {
            let mass = alpha * delta;
            for e in edges {
                let v = targets[e];
                r[v] += mass * probs[e];
                if r[v].abs() > eps && !in_queue[v] {
                    debug_assert!(!in_queue[v], "node enqueued twice in ZLG work queue");
                    debug_assert!(r[v].abs() > eps, "sub-epsilon node enqueued in ZLG work queue");
                    in_queue[v] = true;
                    queue.push_back(v);
                    debug_assert!(queue.len() <= n, "ZLG work queue exceeded vertex count");
                }
            }
        }
        if balance.is_sign_negative() {
            let mut budget = RankBudget::new(RankMeta { damping: alpha, epsilon: eps, node_count: n as u64 });
            for (&estimate, &residual) in x.iter().zip(&r) {
                budget.replace(0.0, 0.0, estimate, residual)?;
            }
            if budget.settled() {
                break;
            }
            // Rounding gave a premature signal. Fall back to the queue or
            // push cap, keeping verification to one linear scan per rebuild.
            balance = f64::INFINITY;
        }
    }
    Ok((x, r, pushes))
}

/// Initializes a Push PageRank index from primary entities and adjacency.
/// An eager build can be queried at once. If its synchronous push cap runs out
/// before convergence, or without `converge_now`, queries fail with
/// `IndexNotReady` until background maintenance or a flush finishes the work.
pub fn rebuild_in_txn<W: KvMut>(
    txn: &mut W,
    dbs: &SystemDbs,
    db: SubDbHandle,
    type_id: TypeId,
    relations: &[RelKindId],
    weighted: bool,
    converge_now: bool,
) -> Result<()> {
    txn.truncate(db)?;
    let mut meta = RankMeta::default();
    let teleport = 1.0 - meta.damping;

    let live_keys = scan_live_type_keys_in_range(txn, dbs, type_id, None, None, usize::MAX)?;

    let mut key_to_idx: FxHashMap<EntityKey, usize> =
        FxHashMap::with_capacity_and_hasher(live_keys.len(), Default::default());
    for (idx, &ek) in live_keys.iter().enumerate() {
        key_to_idx.insert(ek, idx);
    }

    let n = live_keys.len();
    let mut offsets: Vec<usize> = Vec::new();
    let mut targets: Vec<usize> = Vec::new();
    let mut probs: Vec<f64> = Vec::new();
    let mut out_weights = vec![(0.0, 0.0); n];
    if converge_now {
        offsets.push(0);
    }

    for (u, &ek) in live_keys.iter().enumerate() {
        let raw = scan_adj_out_raw(txn, dbs, ek, relations)?;
        let mut filtered: Vec<(usize, f64)> = Vec::with_capacity(raw.len());
        for (dst, w, _) in raw {
            let ew = effective_weight(w, weighted);
            if ew > 0.0
                && let Some(&v) = key_to_idx.get(&dst)
            {
                filtered.push((v, ew));
            }
        }
        if !filtered.is_empty() {
            let max_w = filtered.iter().map(|(_, w)| *w).fold(0.0f64, f64::max);
            let mut norm_sum = 0.0f64;
            for &(_, w) in &filtered {
                norm_sum += w / max_w;
            }
            out_weights[u] = WeightSum::of(filtered.iter().map(|&(_, w)| w));
            if converge_now {
                for (v, w) in filtered {
                    targets.push(v);
                    probs.push((w / max_w) / norm_sum);
                }
            }
        }
        if converge_now {
            offsets.push(targets.len());
        }
    }

    let (x, r) = if converge_now {
        let max_total = n.saturating_mul(500).min(EAGER_PUSH_CAP);
        let (x, r, _) = converge_in_memory(&offsets, &targets, &probs, meta.damping, meta.epsilon, max_total)?;
        (x, r)
    } else {
        (vec![0.0f64; n], vec![teleport; n])
    };

    meta.node_count = n as u64;
    let mut budget = RankBudget::new(meta);
    for (u, &ek) in live_keys.iter().enumerate() {
        let (out_weight, weight_error) = out_weights[u];
        let node = RankNode { x: x[u], r: r[u], out_weight, weight_error };
        budget.replace(0.0, 0.0, node.x, node.r)?;
        save_node(txn, db, ek, None, node, meta.epsilon, &mut budget)?;
    }
    budget.scored = n > 0 && budget.settled();
    budget.save(txn, db, meta)
}
