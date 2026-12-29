use super::*;
use elmdb_wire::ScanBudget;

// ---------------------------------------------------------------------------
// HNSW Insertion & Search Algorithms
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
pub(super) struct DistNode {
    pub(super) dist: f32,
    pub(super) id: u32,
}

impl PartialEq for DistNode {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id && self.dist.to_bits() == other.dist.to_bits()
    }
}
impl Eq for DistNode {}

/// Max-heap ordering (largest distance at top, used for bounded `ef` result set).
impl PartialOrd for DistNode {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for DistNode {
    fn cmp(&self, other: &Self) -> Ordering {
        self.dist.total_cmp(&other.dist).then_with(|| self.id.cmp(&other.id))
    }
}

/// Min-heap ordering (smallest distance at top, used for candidate exploration queue).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct MinDistNode(pub(super) DistNode);

impl PartialOrd for MinDistNode {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for MinDistNode {
    fn cmp(&self, other: &Self) -> Ordering {
        other.0.dist.total_cmp(&self.0.dist).then_with(|| other.0.id.cmp(&self.0.id))
    }
}

/// A live vector found by the beam search. Max-heap ordering puts the worst one on top: the farthest, then
/// the largest entity and chunk, so ties resolve the way `finalize_hits` orders equal scores.
#[derive(Debug, Clone, Copy)]
pub(super) struct BeamHit {
    pub(super) dist: f32,
    pub(super) entity: EntityKey,
    pub(super) chunk: u32,
    /// How far off `dist` may be, the vector being quantized.
    pub(super) error: f32,
}

impl BeamHit {
    /// Whether this vector may be as near as `other`, for all that quantized vectors tell.
    fn may_match(&self, other: &Self) -> bool {
        self.dist - self.error <= other.dist + other.error
    }
}

impl PartialEq for BeamHit {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for BeamHit {}

impl PartialOrd for BeamHit {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for BeamHit {
    fn cmp(&self, other: &Self) -> Ordering {
        self.dist
            .total_cmp(&other.dist)
            .then_with(|| self.entity.cmp(&other.entity))
            .then_with(|| self.chunk.cmp(&other.chunk))
    }
}

/// The best `ef` live vectors seen so far, or the best vector of each of the best `ef` entities.
pub(super) struct BeamHits {
    ef: usize,
    best_chunk_per_entity: bool,
    heap: BinaryHeap<BeamHit>,
    /// The current hit of each entity when `best_chunk_per_entity`. Heap entries that differ are stale.
    best: FxHashMap<EntityKey, BeamHit>,
    /// Chunks that lost to another one of their entity by less than quantization can tell.
    close: Vec<BeamHit>,
}

/// At most this many chunks of one entity are compared exactly besides its hit.
pub(super) const MAX_CLOSE_CHUNKS: usize = 32;

impl BeamHits {
    pub(super) fn new(ef: usize, best_chunk_per_entity: bool) -> Self {
        Self { ef, best_chunk_per_entity, heap: BinaryHeap::new(), best: FxHashMap::default(), close: Vec::new() }
    }

    fn len(&self) -> usize {
        if self.best_chunk_per_entity { self.best.len() } else { self.heap.len() }
    }

    fn drop_stale_top(&mut self) {
        while let Some(top) = self.heap.peek()
            && self.best_chunk_per_entity
            && self.best.get(&top.entity) != Some(top)
        {
            self.heap.pop();
        }
    }

    /// Distance of the worst current hit.
    fn worst(&mut self) -> f32 {
        self.drop_stale_top();
        self.heap.peek().map_or(f32::INFINITY, |hit| hit.dist)
    }

    pub(super) fn admit(&mut self, hit: BeamHit, budget: &mut ScanBudget<'_>) -> Result<()> {
        if self.best_chunk_per_entity {
            if let Some(&current) = self.best.get(&hit.entity) {
                let (nearer, farther) = if current <= hit { (current, hit) } else { (hit, current) };
                if farther.may_match(&nearer) {
                    budget.charge(2 * size_of::<BeamHit>())?;
                    self.close.push(farther);
                }
                if current <= hit {
                    return Ok(());
                }
            }
            self.best.insert(hit.entity, hit);
        }
        self.heap.push(hit);
        if self.len() > self.ef {
            self.drop_stale_top();
            if let Some(evicted) = self.heap.pop() {
                self.best.remove(&evicted.entity);
            }
        }
        Ok(())
    }

    /// The chunks to compare exactly besides the hits: those that may be as near as the hit of their entity.
    pub(super) fn close_chunks(&mut self) -> Vec<(EntityKey, u32, f32)> {
        let mut close = std::mem::take(&mut self.close);
        close.retain(|chunk| self.best.get(&chunk.entity).is_some_and(|hit| chunk.may_match(hit)));
        close.sort_unstable_by(|a, b| a.entity.cmp(&b.entity).then_with(|| a.cmp(b)));
        let mut of_entity = (EntityKey(0), 0);
        close.retain(|chunk| {
            of_entity = if of_entity.0 == chunk.entity { (chunk.entity, of_entity.1 + 1) } else { (chunk.entity, 1) };
            of_entity.1 <= MAX_CLOSE_CHUNKS
        });
        close.into_iter().map(|hit| (hit.entity, hit.chunk, hit.dist)).collect()
    }

    pub(super) fn into_sorted(self) -> Vec<(EntityKey, u32, f32)> {
        let mut hits: Vec<BeamHit> =
            if self.best_chunk_per_entity { self.best.into_values().collect() } else { self.heap.into_vec() };
        hits.sort_unstable();
        hits.into_iter().map(|hit| (hit.entity, hit.chunk, hit.dist)).collect()
    }
}

/// Lists up to `limit` live vectors of a shared node in `(entity, chunk)` order, keeping only `allowed`
/// entities. Quantized, all of them are equally far from any query, so the first ones are as good as any.
///
/// When `best_chunk_per_entity`, up to `limit` entities, each with up to [`MAX_CLOSE_CHUNKS`] chunks besides its first.
/// Only an exact comparison tells which chunk of an entity is the nearest.
pub(super) fn list_members<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    node: u32,
    limit: usize,
    allowed: Option<&FxHashSet<EntityKey>>,
    best_chunk_per_entity: bool,
    budget: &mut ScanBudget<'_>,
) -> Result<Vec<(EntityKey, u32)>> {
    use std::ops::{Bound, ControlFlow};
    let mut out: Vec<(EntityKey, u32)> = Vec::new();
    let (mut listed, mut more_of_entity) = (0, 0);
    let (start, end) = (member_count_key(node), member_count_key(node + 1));
    txn.scan_with(db, Bound::Excluded(&start), Bound::Excluded(&end), false, |k, _| -> Result<ControlFlow<()>> {
        budget.check_cancel()?;
        let (_, entity, chunk) = decode_member_key(k)?;
        if allowed.is_some_and(|set| !set.contains(&entity)) {
            return Ok(ControlFlow::Continue(()));
        }
        if best_chunk_per_entity && out.last().is_some_and(|&(last, _)| last == entity) {
            if more_of_entity == MAX_CLOSE_CHUNKS {
                return Ok(ControlFlow::Continue(()));
            }
            more_of_entity += 1;
        } else {
            if listed == limit {
                return Ok(ControlFlow::Break(()));
            }
            (listed, more_of_entity) = (listed + 1, 0);
        }
        budget.charge(size_of::<(EntityKey, u32)>())?;
        out.push((entity, chunk));
        Ok(ControlFlow::Continue(()))
    })?;
    Ok(out)
}

pub(super) fn load_node<R: KvRead>(txn: &R, db: SubDbHandle, id: u32, dims: usize) -> Result<PackedHnswNode> {
    txn.get_with(db, &node_key(id), |raw| PackedHnswNode::decode(raw, dims))?
        .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, format!("missing hnsw node {id}")))
}

#[inline]
pub(super) fn load_node_raw<'a, R: KvRead>(txn: &'a R, db: SubDbHandle, id: u32) -> Result<KvBytes<'a>> {
    txn.get(db, &node_key(id))?.ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, format!("missing hnsw node {id}")))
}

#[inline]
fn with_borrowed_node<R: KvRead, T>(
    txn: &R,
    db: SubDbHandle,
    id: u32,
    dims: usize,
    f: impl FnOnce(BorrowedHnswNode<'_>) -> Result<T>,
) -> Result<T> {
    txn.get_with(db, &node_key(id), |raw| f(BorrowedHnswNode::decode(raw, dims)?))?
        .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, format!("missing hnsw node {id}")))
}

pub(super) fn greedy_search_layer<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    q: &PreparedQuery,
    mut curr_id: u32,
    mut curr_dist: f32,
    layer: usize,
) -> Result<(u32, f32)> {
    let dims = q.dims();
    let mut nids: Vec<u32> = Vec::with_capacity(HNSW_M0);
    let mut nkeys: Vec<[u8; 5]> = Vec::with_capacity(HNSW_M0);
    loop {
        nids.clear();
        with_borrowed_node(txn, db, curr_id, dims, |node| {
            nids.extend(node.layer_neighbors(layer));
            Ok(())
        })?;
        if nids.is_empty() {
            return Ok((curr_id, curr_dist));
        }
        nids.sort_unstable();
        nids.dedup();
        nkeys.clear();
        for &nid in &nids {
            nkeys.push(node_key(nid));
        }
        let mut improved = false;
        txn.get_many_with(db, &nkeys, |idx, opt_raw| -> Result<()> {
            let nid = nids[idx];
            let raw =
                opt_raw.ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, format!("missing hnsw node {nid}")))?;
            let n = BorrowedHnswNode::decode(raw, dims)?;
            let d = cosine_distance_prepared_vs_quant_ref(q, n.vec);
            if d < curr_dist {
                curr_dist = d;
                curr_id = nid;
                improved = true;
            }
            Ok(())
        })?;
        if !improved {
            return Ok((curr_id, curr_dist));
        }
    }
}

pub(super) fn search_layer_beam<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    q: &PreparedQuery,
    entry_id: u32,
    ef: usize,
    layer: usize,
    budget: &mut ScanBudget<'_>,
) -> Result<Vec<DistNode>> {
    // The visited set and the two heaps.
    const VISIT_BYTES: usize = 48;
    let dims = q.dims();
    let ef = ef.max(1);
    let ep_dist = with_borrowed_node(txn, db, entry_id, dims, |ep_node| {
        Ok(cosine_distance_prepared_vs_quant_ref(q, ep_node.vec))
    })?;

    let mut visited: FxHashSet<u32> = FxHashSet::default();
    visited.insert(entry_id);

    let mut candidates: BinaryHeap<MinDistNode> = BinaryHeap::new();
    let mut results: BinaryHeap<DistNode> = BinaryHeap::new();
    let ep = DistNode { dist: ep_dist, id: entry_id };
    candidates.push(MinDistNode(ep));
    results.push(ep);

    let mut nids: Vec<u32> = Vec::with_capacity(HNSW_M0);
    let mut nkeys: Vec<[u8; 5]> = Vec::with_capacity(HNSW_M0);
    while let Some(MinDistNode(curr)) = candidates.pop() {
        budget.check_cancel()?;
        let worst = results.peek().map_or(f32::INFINITY, |r| r.dist);
        if curr.dist > worst && results.len() >= ef {
            break;
        }
        nids.clear();
        with_borrowed_node(txn, db, curr.id, dims, |node| {
            for nid in node.layer_neighbors(layer) {
                if visited.insert(nid) {
                    nids.push(nid);
                }
            }
            Ok(())
        })?;
        if nids.is_empty() {
            continue;
        }
        budget.charge(nids.len() * VISIT_BYTES)?;
        nids.sort_unstable();
        nkeys.clear();
        for &nid in &nids {
            nkeys.push(node_key(nid));
        }
        txn.get_many_with(db, &nkeys, |idx, opt_raw| -> Result<()> {
            let nid = nids[idx];
            let raw =
                opt_raw.ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, format!("missing hnsw node {nid}")))?;
            let n = BorrowedHnswNode::decode(raw, dims)?;
            let d = cosine_distance_prepared_vs_quant_ref(q, n.vec);
            let worst_now = results.peek().map_or(f32::INFINITY, |r| r.dist);
            if d < worst_now || results.len() < ef {
                let dn = DistNode { dist: d, id: nid };
                candidates.push(MinDistNode(dn));
                results.push(dn);
                if results.len() > ef {
                    results.pop();
                }
            }
            Ok(())
        })?;
    }

    let mut out = results.into_vec();
    out.sort_by(|a, b| a.dist.total_cmp(&b.dist).then_with(|| a.id.cmp(&b.id)));
    Ok(out)
}

/// How many nodes a search follows on each layer above the lowest. Few links lead from one tight topic to another, so
/// a search that follows only the nearest node stays in the topic that it enters first.
const DESCENT_WIDTH: usize = 8;

/// Where the search of the lowest layer starts: the nearest node that the layers above it lead to.
pub(super) fn descend<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    q: &PreparedQuery,
    entry_point: u32,
    max_level: usize,
    budget: &mut ScanBudget<'_>,
) -> Result<u32> {
    let mut nearest = entry_point;
    for layer in (1..=max_level).rev() {
        if let Some(found) = search_layer_beam(txn, db, q, nearest, DESCENT_WIDTH, layer, budget)?.first() {
            nearest = found.id;
        }
    }
    Ok(nearest)
}

/// Layer-0 HNSW beam search with **ACORN-style predicate-aware 2-hop expansion**, selectivity-adaptive
/// beam sizing, and inline tombstone & entity-dedup filtering:
/// - Traverses tombstoned and predicate-unmatched nodes transparently as graph bridges (bounded by
///   `max_visits`) AND performs bounded 2-hop Layer-0 expansion through unmatched/tombstoned nodes,
///   pre-filtering 2-hop neighbors by their 8-byte `EntityKey` header before touching vector bytes!
/// - Counts ONLY live, candidate-matching nodes (and, when `best_chunk_per_entity` is true, distinct
///   `EntityKey`s!) toward `ef` and `worst` termination so a single multi-chunk document can never
///   monopolize the HNSW beam!
#[inline]
pub(super) fn acorn_two_hop_caps(ef: usize, max_visits: usize) -> (usize, usize, usize) {
    let max_visits = max_visits.max(ef.saturating_mul(32)).max(4096);
    let max_two_hop = max_visits / 2;
    let max_two_hop_probes = max_visits.saturating_mul(2);
    (max_visits, max_two_hop, max_two_hop_probes)
}

/// What a visited node takes of the heap: the two heaps, visited set and the per-entity map (including hash table slack).
const VISIT_BYTES: usize = 192;

/// What a node takes that was looked at two hops away.
const PROBE_BYTES: usize = 16;

/// What a beam found.
#[derive(Debug)]
pub(super) struct Beam {
    /// `(entity, chunk, distance)`, nearest first.
    pub(super) hits: Vec<(EntityKey, u32, f32)>,
    /// With one hit per entity: its other chunks that may be as near as its hit, for all that quantized vectors tell.
    pub(super) close_chunks: Vec<(EntityKey, u32, f32)>,
    /// It left a node out at its limit of visited nodes. The nodes around the query were dead, filtered out or chunks
    /// of a few entities, and any number of nearer vectors may be missing.
    pub(super) gave_up: bool,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn search_layer_beam_filtered<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    q: &PreparedQuery,
    entry_id: u32,
    ef: usize,
    max_visits: usize,
    allowed: Option<&FxHashSet<EntityKey>>,
    best_chunk_per_entity: bool,
    enable_two_hop: bool,
    budget: &mut ScanBudget<'_>,
) -> Result<Beam> {
    let ef = ef.max(1);
    let (max_visits, max_two_hop, max_two_hop_probes) = acorn_two_hop_caps(ef, max_visits);
    search_layer_beam_filtered_with_caps(
        txn,
        db,
        q,
        entry_id,
        ef,
        max_visits,
        max_two_hop,
        max_two_hop_probes,
        allowed,
        best_chunk_per_entity,
        enable_two_hop,
        budget,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn search_layer_beam_filtered_with_caps<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    q: &PreparedQuery,
    entry_id: u32,
    ef: usize,
    max_visits: usize,
    max_two_hop: usize,
    max_two_hop_probes: usize,
    allowed: Option<&FxHashSet<EntityKey>>,
    best_chunk_per_entity: bool,
    enable_two_hop: bool,
    budget: &mut ScanBudget<'_>,
) -> Result<Beam> {
    let dims = q.dims();
    let ef = ef.max(1);

    let (ep_shared, ep_entity, ep_chunk, ep_vec_gen, ep_dist, ep_error) =
        with_borrowed_node(txn, db, entry_id, dims, |n| {
            Ok((
                n.shared,
                n.entity,
                n.chunk,
                n.vec_gen,
                cosine_distance_prepared_vs_quant_ref(q, n.vec),
                n.vec.rounding(),
            ))
        })?;

    // Also reserve one layer-zero expansion with its live checks and neighbor lists.
    budget.charge(HNSW_M0 * (384 + HNSW_M0 * size_of::<u32>()) + VISIT_BYTES)?;
    let mut visited: FxHashSet<u32> = FxHashSet::default();
    visited.insert(entry_id);
    // Deduplicates rejected/unmatched 2-hop hub candidates across bridges without poisoning `visited`
    // (so 1-hop traversal can still cross those nodes as graph bridges if reached directly).
    let mut two_hop_seen: FxHashSet<u32> = FxHashSet::default();

    let mut candidates: BinaryHeap<MinDistNode> = BinaryHeap::new();
    let mut hits = BeamHits::new(ef, best_chunk_per_entity);

    let ep = DistNode { dist: ep_dist, id: entry_id };
    candidates.push(MinDistNode(ep));
    let ep_vectors = if ep_shared {
        list_members(txn, db, entry_id, ef, allowed, best_chunk_per_entity, budget)?
    } else if allowed.is_none_or(|set| set.contains(&ep_entity))
        && txn
            .get_with(db, &live_map_key(ep_entity, ep_chunk), LiveMapping::decode)?
            .is_some_and(|lm| lm.vec_gen == ep_vec_gen)
    {
        vec![(ep_entity, ep_chunk)]
    } else {
        Vec::new()
    };
    for (entity, chunk) in ep_vectors {
        hits.admit(BeamHit { dist: ep_dist, entity, chunk, error: ep_error }, budget)?;
    }

    let mut two_hop_expansions = 0usize;
    let mut two_hop_probes = 0usize;
    let mut evaluated_1hop = 0usize;
    let mut live_matched_1hop = 0usize;
    let mut effective_max_visits = max_visits;
    let mut effective_max_two_hop = max_two_hop;
    let mut effective_max_two_hop_probes = max_two_hop_probes;

    struct Hop1Entry {
        nid: u32,
        shared: bool,
        entity: EntityKey,
        chunk: u32,
        vec_gen: u64,
        dist: f32,
        error: f32,
        /// Its live vectors that pass the filter.
        vectors: Vec<(EntityKey, u32)>,
        nbrs2: Vec<u32>,
    }

    let mut raw_nbrs: Vec<u32> = Vec::with_capacity(HNSW_M0);
    let mut gave_up = false;
    while !gave_up && let Some(MinDistNode(curr)) = candidates.pop() {
        budget.check_cancel()?;
        if hits.len() >= ef && curr.dist > hits.worst() {
            break;
        }
        raw_nbrs.clear();
        with_borrowed_node(txn, db, curr.id, dims, |node| {
            raw_nbrs.extend(node.layer0_neighbors());
            Ok(())
        })?;

        // Admit up to `effective_max_visits - visited.len()` unvisited 1-hop neighbors in original
        // adjacency order, then batch-fetch their `TAG_NODES` records in sorted `NodeId` order via `get_many_with`!
        let mut hop1_order: Vec<u32> = Vec::with_capacity(raw_nbrs.len());
        for &nid in &raw_nbrs {
            if visited.contains(&nid) {
                continue;
            }
            if visited.len() >= effective_max_visits {
                // Nearer vectors may be behind this node. Even a full list is then only what the search met first.
                gave_up = true;
                break;
            }
            budget.charge(VISIT_BYTES)?;
            visited.insert(nid);
            hop1_order.push(nid);
        }
        if hop1_order.is_empty() {
            continue;
        }

        let mut sorted_hop1: Vec<(u32, usize)> =
            hop1_order.iter().enumerate().map(|(orig_idx, &nid)| (nid, orig_idx)).collect();
        sorted_hop1.sort_unstable_by_key(|&(nid, _)| nid);
        let hop1_keys: Vec<[u8; 5]> = sorted_hop1.iter().map(|&(nid, _)| node_key(nid)).collect();

        let mut hop1_entries: Vec<Option<Hop1Entry>> = (0..hop1_order.len()).map(|_| None).collect();
        txn.get_many_with(db, &hop1_keys, |idx, opt_raw| -> Result<()> {
            let (nid, orig_idx) = sorted_hop1[idx];
            let raw =
                opt_raw.ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, format!("missing hnsw node {nid}")))?;
            let n = BorrowedHnswNode::decode(raw, dims)?;
            hop1_entries[orig_idx] = Some(Hop1Entry {
                nid,
                shared: n.shared,
                entity: n.entity,
                chunk: n.chunk,
                vec_gen: n.vec_gen,
                dist: cosine_distance_prepared_vs_quant_ref(q, n.vec),
                error: n.vec.rounding(),
                vectors: Vec::new(),
                nbrs2: n.layer0_neighbors().collect(),
            });
            Ok(())
        })?;

        // Batch-verify `TAG_LIVE_MAP` for the matching single-vector 1-hop neighbors in sorted `(entity, chunk)`
        // order. Shared nodes list their live vectors instead.
        let mut live_checks: Vec<([u8; 13], usize)> = Vec::new();
        for (i, entry) in hop1_entries.iter_mut().enumerate() {
            let e = entry.as_mut().expect("populated");
            if e.shared {
                e.vectors = list_members(txn, db, e.nid, ef, allowed, best_chunk_per_entity, budget)?;
            } else if allowed.is_none_or(|set| set.contains(&e.entity)) {
                live_checks.push((live_map_key(e.entity, e.chunk), i));
            }
        }
        if !live_checks.is_empty() {
            live_checks.sort_unstable_by_key(|a| a.0);
            let lm_keys: Vec<[u8; 13]> = live_checks.iter().map(|&(k, _)| k).collect();
            txn.get_many_with(db, &lm_keys, |idx, opt_raw| -> Result<()> {
                if let Some(lm_raw) = opt_raw {
                    let entry = hop1_entries[live_checks[idx].1].as_mut().expect("populated");
                    if LiveMapping::decode(lm_raw)?.vec_gen == entry.vec_gen {
                        entry.vectors.push((entry.entity, entry.chunk));
                    }
                }
                Ok(())
            })?;
        }

        for opt_entry in hop1_entries {
            let entry = opt_entry.expect("populated");
            let live_match = !entry.vectors.is_empty();
            evaluated_1hop += 1;
            if live_match {
                live_matched_1hop += 1;
            }
            // mutant-skip: replace < with <= in search_layer_beam_filtered_with_caps
            // Beam tie-breaking on exact boundary `len == ef` or `dist == worst`; `BeamHits::admit` enforces `<= ef` and exact tie-breaking.
            let in_beam = hits.len() < ef || entry.dist < hits.worst();

            if in_beam {
                candidates.push(MinDistNode(DistNode { dist: entry.dist, id: entry.nid }));
                for &(entity, chunk) in &entry.vectors {
                    hits.admit(BeamHit { dist: entry.dist, entity, chunk, error: entry.error }, budget)?;
                }
            }

            // ACORN-style bounded 2-hop Layer-0 expansion: activates either from static selectivity
            // (`enable_two_hop`) OR dynamically when local 1-hop acceptance drops below 35% after
            // >= 16 evaluated 1-hop neighbors (`M8` negatively-correlated local neighborhoods!).
            let dynamic_two_hop = enable_two_hop
                || (evaluated_1hop >= 16 && live_matched_1hop.saturating_mul(100) < evaluated_1hop.saturating_mul(35));
            if !enable_two_hop && dynamic_two_hop && max_visits >= 4096 {
                let local_ratio = (live_matched_1hop.max(1) as f64) / (evaluated_1hop as f64);
                let scaled = (((ef as f64) / local_ratio.max(1e-4)).ceil() as usize).min(32_768);
                effective_max_visits = effective_max_visits.max(scaled);
                effective_max_two_hop = effective_max_two_hop.max(effective_max_visits / 2);
                effective_max_two_hop_probes = effective_max_two_hop_probes.max(effective_max_visits.saturating_mul(2));
            }
            if dynamic_two_hop
                && !live_match
                && two_hop_expansions < effective_max_two_hop
                && visited.len() < effective_max_visits
            {
                two_hop_expansions += 1;
                let mut hop2_order: Vec<u32> = Vec::new();
                for &nid2 in &entry.nbrs2 {
                    if two_hop_probes + hop2_order.len() == effective_max_two_hop_probes {
                        break;
                    }
                    if visited.contains(&nid2) || two_hop_seen.contains(&nid2) || hop2_order.contains(&nid2) {
                        continue;
                    }
                    hop2_order.push(nid2);
                }
                if !hop2_order.is_empty() {
                    let mut sorted_hop2: Vec<(u32, usize)> =
                        hop2_order.iter().enumerate().map(|(orig_idx, &nid2)| (nid2, orig_idx)).collect();
                    sorted_hop2.sort_unstable_by_key(|&(nid2, _)| nid2);
                    let hop2_keys: Vec<[u8; 5]> = sorted_hop2.iter().map(|&(nid2, _)| node_key(nid2)).collect();
                    struct Hop2Hit {
                        nid2: u32,
                        shared: bool,
                        entity: EntityKey,
                        chunk: u32,
                        vec_gen: u64,
                        dist: f32,
                        error: f32,
                        vectors: Vec<(EntityKey, u32)>,
                    }
                    let mut hop2_hits: Vec<Option<Hop2Hit>> = (0..hop2_order.len()).map(|_| None).collect();
                    txn.get_many_with(db, &hop2_keys, |idx, opt_raw| -> Result<()> {
                        let (nid2, orig_idx) = sorted_hop2[idx];
                        let raw2 = opt_raw.ok_or_else(|| {
                            ElmdbError::new(ErrorCode::Corrupted, format!("missing hnsw node {nid2}"))
                        })?;
                        let only = peek_node_entity(raw2)?;
                        if allowed.is_some_and(|set| only.is_some_and(|ek2| !set.contains(&ek2))) {
                            return Ok(());
                        }
                        let n2 = BorrowedHnswNode::decode(raw2, dims)?;
                        hop2_hits[orig_idx] = Some(Hop2Hit {
                            nid2,
                            shared: n2.shared,
                            entity: n2.entity,
                            chunk: n2.chunk,
                            vec_gen: n2.vec_gen,
                            dist: cosine_distance_prepared_vs_quant_ref(q, n2.vec),
                            error: n2.vec.rounding(),
                            vectors: Vec::new(),
                        });
                        Ok(())
                    })?;

                    let mut live2_checks: Vec<([u8; 13], usize)> = Vec::new();
                    for (i, slot) in hop2_hits.iter_mut().enumerate() {
                        let Some(h) = slot else { continue };
                        if h.shared {
                            h.vectors = list_members(txn, db, h.nid2, ef, allowed, best_chunk_per_entity, budget)?;
                        } else {
                            live2_checks.push((live_map_key(h.entity, h.chunk), i));
                        }
                    }
                    if !live2_checks.is_empty() {
                        live2_checks.sort_unstable_by_key(|a| a.0);
                        let lm2_keys: Vec<[u8; 13]> = live2_checks.iter().map(|&(k, _)| k).collect();
                        txn.get_many_with(db, &lm2_keys, |idx, opt_raw| -> Result<()> {
                            if let Some(lm_raw) = opt_raw
                                && let Some(slot) = hop2_hits[live2_checks[idx].1].as_mut()
                                && LiveMapping::decode(lm_raw)?.vec_gen == slot.vec_gen
                            {
                                slot.vectors.push((slot.entity, slot.chunk));
                            }
                            Ok(())
                        })?;
                    }

                    for (cand_nid2, opt_hit) in hop2_order.into_iter().zip(hop2_hits) {
                        if visited.len() == effective_max_visits {
                            break;
                        }
                        budget.charge(PROBE_BYTES)?; // Including rejected probes.
                        two_hop_seen.insert(cand_nid2);
                        two_hop_probes += 1;
                        let Some(Hop2Hit { nid2, dist: d2, error, vectors, .. }) = opt_hit else {
                            continue;
                        };
                        if vectors.is_empty() {
                            continue;
                        }
                        budget.charge(VISIT_BYTES)?;
                        visited.insert(nid2);
                        // mutant-skip: replace < with <= in search_layer_beam_filtered_with_caps
                        // Beam tie-breaking on exact boundary `len == ef` or `d2 == worst`; `BeamHits::admit` enforces `<= ef` and exact tie-breaking.
                        if hits.len() < ef || d2 < hits.worst() {
                            candidates.push(MinDistNode(DistNode { dist: d2, id: nid2 }));
                            for (entity, chunk) in vectors {
                                hits.admit(BeamHit { dist: d2, entity, chunk, error }, budget)?;
                            }
                        }
                    }
                }
            }
        }
    }
    let close_chunks = hits.close_chunks();
    Ok(Beam { hits: hits.into_sorted(), close_chunks, gave_up })
}

// ---------------------------------------------------------------------------
// Generation-Safe Hybrid Vector Query (`search_near` + `search_like`)
// ---------------------------------------------------------------------------

/// Options controlling `search_near`.
#[derive(Debug, Clone, Copy)]
pub struct SearchNearOpts<'a> {
    /// Hits wanted. Above 128, or 64 with SQ4, the search compares the query with every vector of the index.
    pub top_k: usize,
    pub candidates: Option<&'a FxHashSet<EntityKey>>,
    pub best_chunk_per_entity: bool,
}

impl<'a> SearchNearOpts<'a> {
    pub fn new(top_k: usize) -> Self {
        Self { top_k, candidates: None, best_chunk_per_entity: true }
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct WorstFirstHit(pub(super) VectorHit);

impl PartialEq for WorstFirstHit {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for WorstFirstHit {}

impl PartialOrd for WorstFirstHit {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Places the WORST hit (lowest `score`, then largest `key`, then largest `chunk`) at the top of
/// `BinaryHeap` so `O(log top_k)` eviction matches `finalize_hits` ordering identically.
impl Ord for WorstFirstHit {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .0
            .score
            .total_cmp(&self.0.score)
            .then_with(|| self.0.key.cmp(&other.0.key))
            .then_with(|| self.0.chunk.cmp(&other.0.chunk))
    }
}

impl WorstFirstHit {
    /// Only a strict improvement should trigger reheapification. Equal hits
    /// have the same score, entity and chunk.
    pub(super) fn outranks(self, other: Self) -> bool {
        self < other
    }
}

const MAX_ANN_BEAM: usize = 512;
const CHUNK_BATCH: usize = 256;
type Chunk = (EntityKey, u32, u64);

/// Exact scans yield contiguous chunks of each entity, even across batch
/// boundaries. Finish an entity before admitting it to the heap so improving
/// chunks never leave stale entries behind.
pub(super) struct BoundedHitCollector {
    top_k: usize,
    best_chunk_per_entity: bool,
    heap: BinaryHeap<WorstFirstHit>,
    current: Option<WorstFirstHit>,
}

impl BoundedHitCollector {
    pub(super) fn new(top_k: usize, best_chunk_per_entity: bool) -> Self {
        Self { top_k, best_chunk_per_entity, heap: BinaryHeap::new(), current: None }
    }

    fn admit(&mut self, hit: WorstFirstHit, budget: &mut ScanBudget<'_>) -> Result<()> {
        if self.heap.len() < self.top_k {
            if self.heap.len() == self.heap.capacity() {
                // Grow with actual hits. A very large requested K on a small
                // index must never force a reservation proportional to K.
                let len = self.heap.len();
                let extra = len.max(1).min(self.top_k - len);
                budget.charge(extra.saturating_mul(size_of::<WorstFirstHit>()))?;
                self.heap.reserve_exact(extra);
            }
            self.heap.push(hit);
        } else if let Some(mut worst) = self.heap.peek_mut()
            && hit.outranks(*worst)
        {
            *worst = hit;
        }
        Ok(())
    }

    pub(super) fn push(&mut self, hit: VectorHit, budget: &mut ScanBudget<'_>) -> Result<()> {
        let next = WorstFirstHit(hit);
        if !self.best_chunk_per_entity {
            return self.admit(next, budget);
        }
        if let Some(current) = self.current {
            if current.0.key == hit.key {
                self.current = Some(current.min(next));
                return Ok(());
            }
            self.admit(current, budget)?;
        }
        self.current = Some(next);
        Ok(())
    }

    pub(super) fn into_vec(mut self, budget: &mut ScanBudget<'_>) -> Result<Vec<VectorHit>> {
        if let Some(last) = self.current.take() {
            self.admit(last, budget)?;
        }
        budget.charge(self.heap.len().saturating_mul(size_of::<VectorHit>()))?;
        let mut hits = Vec::with_capacity(self.heap.len());
        hits.extend(self.heap.into_sorted_vec().iter().map(|hit| hit.0));
        Ok(hits)
    }
}

#[derive(Clone, Copy)]
enum ExactScan {
    Pending,
    Live,
    Allowed,
}

/// Read the live generation and primary embedding in key order. Every range,
/// including a single entity, is resumable after CHUNK_BATCH matching chunks.
#[allow(clippy::too_many_arguments)]
fn scan_exact<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    db: SubDbHandle,
    index_id: IndexId,
    q: &PreparedQuery,
    opts: SearchNearOpts<'_>,
    source: ExactScan,
    budget: &mut ScanBudget<'_>,
    mut on_hit: impl FnMut(EntityKey, u32),
) -> Result<Vec<VectorHit>> {
    use std::ops::{Bound, ControlFlow};

    let pending = matches!(source, ExactScan::Pending);
    let tag = if pending { TAG_PENDING } else { TAG_LIVE_MAP };
    let mut collector = BoundedHitCollector::new(opts.top_k, opts.best_chunk_per_entity);
    let mut sorted = Vec::new();
    if matches!(source, ExactScan::Allowed) {
        let allowed = opts.candidates.expect("tight filter");
        if allowed.is_empty() {
            return Ok(Vec::new());
        }
        budget.charge(allowed.len().saturating_mul(size_of::<EntityKey>()))?;
        sorted.reserve_exact(allowed.len());
        sorted.extend(allowed.iter().copied());
        sorted.sort_unstable();
    }

    let key_bytes = if pending { size_of::<[u8; 13]>() } else { 0 };
    let scratch = CHUNK_BATCH * (size_of::<Chunk>() + key_bytes + size_of::<[u8; 16]>());
    budget.with_scratch(scratch, |budget| {
        let mut batch: Vec<Chunk> = Vec::with_capacity(CHUNK_BATCH);
        let mut live_keys = Vec::with_capacity(if pending { CHUNK_BATCH } else { 0 });
        let mut emb_keys = Vec::with_capacity(CHUNK_BATCH);

        let mut flush_batch = |batch: &mut Vec<Chunk>, budget: &mut ScanBudget<'_>| -> Result<()> {
            budget.check_cancel()?;
            if pending {
                live_keys.clear();
                live_keys.extend(batch.iter().map(|&(ek, chunk, _)| live_map_key(ek, chunk)));
                let mut live_count = 0;
                // get_many_with invokes callbacks in order, so compacting in
                // place preserves both the key order and all unread entries.
                txn.get_many_with(db, &live_keys, |idx, raw| -> Result<()> {
                    if let Some(raw) = raw
                        && LiveMapping::decode(raw)?.vec_gen == batch[idx].2
                    {
                        batch[live_count] = batch[idx];
                        live_count += 1;
                    }
                    Ok(())
                })?;
                batch.truncate(live_count);
            }
            if batch.is_empty() {
                return Ok(());
            }
            emb_keys.clear();
            emb_keys.extend(batch.iter().map(|&(ek, chunk, _)| primary_emb_key(index_id, ek, chunk)));
            txn.get_many_with(dbs.embeddings, &emb_keys, |idx, raw| -> Result<()> {
                budget.check_cancel()?;
                if let Some(raw) = raw {
                    let (ek, chunk, generation) = batch[idx];
                    let (emb_gen, body) = decode_primary_emb_ref(raw, q.dims())?;
                    if emb_gen == generation {
                        let score = cosine_similarity_prepared_vs_f32_le(q, body);
                        collector.push(VectorHit { key: ek, chunk, score }, budget)?;
                        on_hit(ek, chunk);
                    }
                }
                Ok(())
            })?;
            batch.clear();
            Ok(())
        };

        let mut scan_range = |lo: &[u8], hi: Bound<&[u8]>| -> Result<()> {
            let mut resume: Option<[u8; 13]> = None;
            loop {
                budget.check_cancel()?;
                let start = resume.as_ref().map_or(Bound::Included(lo), |key| Bound::Excluded(key.as_slice()));
                let next = txn.scan_with(db, start, hi, false, |key, value| -> Result<ControlFlow<[u8; 13]>> {
                    budget.check_cancel()?;
                    let key: &[u8; 13] = key
                        .try_into()
                        .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid vector chunk key"))?;
                    let ek = EntityKey::from_be_bytes(key[1..9].try_into().expect("8"));
                    if !matches!(source, ExactScan::Allowed) && opts.candidates.is_some_and(|set| !set.contains(&ek)) {
                        return Ok(ControlFlow::Continue(()));
                    }
                    let chunk = u32::from_be_bytes(key[9..].try_into().expect("4"));
                    let generation =
                        if pending { PendingUpsert::decode(value)?.0 } else { LiveMapping::decode(value)?.vec_gen };
                    batch.push((ek, chunk, generation));
                    Ok(if batch.len() == CHUNK_BATCH { ControlFlow::Break(*key) } else { ControlFlow::Continue(()) })
                })?;
                let Some(key) = next else { return Ok(()) };
                flush_batch(&mut batch, budget)?;
                resume = Some(key);
            }
        };
        if matches!(source, ExactScan::Allowed) {
            for ek in sorted {
                scan_range(&live_map_key(ek, 0), Bound::Included(&live_map_key(ek, u32::MAX)))?;
            }
        } else {
            scan_range(&[tag], Bound::Excluded(&[tag + 1]))?;
        }
        if !batch.is_empty() {
            flush_batch(&mut batch, budget)?;
        }
        Ok(())
    })?;
    collector.into_vec(budget)
}

/// Executes top-`k` cosine similarity search over a vector index with:
/// 1. Exact F32 fallback for tight filters or reranking windows larger than
///    512 (K > 64 for SQ4 or K > 128 for SQ8/F16/F32).
/// 2. Selectivity-adaptive ACORN-style HNSW beam search (with bounded 2-hop Layer-0 expansion through
///    predicate-unmatched / tombstoned nodes) + pre-rerank generation & tombstone filter via `TAG_LIVE_MAP`
/// 3. Exact zero-copy F32 scan over `TAG_PENDING` for 100% read-your-writes freshness before drain
/// 4. Exact zero-copy F32 cosine rerank of top candidates directly from `dbs.embeddings`
/// 5. Exact F32 scan when the beam gives up at its visit limit
pub fn search_near<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    def: &IndexDef,
    db: SubDbHandle,
    query: &[f32],
    opts: SearchNearOpts<'_>,
) -> Result<Vec<VectorHit>> {
    search_near_budgeted(txn, dbs, def, db, query, opts, &mut ScanBudget::unbounded())
}

/// Like [`search_near`], charging temporary search state and retaining only
/// the returned hit allocation on the caller's budget.
pub fn search_near_budgeted<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    def: &IndexDef,
    db: SubDbHandle,
    query: &[f32],
    opts: SearchNearOpts<'_>,
    budget: &mut ScanBudget<'_>,
) -> Result<Vec<VectorHit>> {
    let initial = budget.used();
    let result = search_near_inner(txn, dbs, def, db, query, opts, budget);
    budget.release(budget.used() - initial);
    let hits = result?;
    budget.charge(hits.capacity().saturating_mul(size_of::<VectorHit>()))?;
    Ok(hits)
}

/// About how many live vectors the entities of a filter have, judged by some of them. Many may have none.
pub(super) fn vectors_of<R: KvRead>(txn: &R, db: SubDbHandle, allowed: &FxHashSet<EntityKey>) -> Result<usize> {
    use std::ops::{Bound, ControlFlow};

    const MOST: usize = 1024;
    let (mut entities, mut vectors) = (0usize, 0usize);
    for &ek in allowed.iter().take(MOST) {
        if vectors == MOST || (entities >= 32 && vectors >= 64) {
            break;
        }
        entities += 1;
        let (first, last) = (live_map_key(ek, 0), live_map_key(ek, u32::MAX));
        txn.scan_with(db, Bound::Included(&first[..]), Bound::Included(&last[..]), false, |_, _| -> Result<_> {
            vectors += 1;
            Ok(if vectors == MOST { ControlFlow::Break(()) } else { ControlFlow::Continue(()) })
        })?;
    }
    Ok((allowed.len() as f64 * vectors as f64 / entities.max(1) as f64).ceil() as usize)
}

/// About how many nodes hold `vectors` of the graph's vectors. The beam walks nodes, and equal vectors share one.
pub(super) fn nodes_holding(vectors: usize, graph: &Graph) -> usize {
    let vectors_per_node = graph.live_vectors.max(1) as f64 / graph.live_nodes.max(1) as f64;
    (vectors as f64 / vectors_per_node).ceil() as usize
}

fn search_near_inner<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    def: &IndexDef,
    db: SubDbHandle,
    query: &[f32],
    opts: SearchNearOpts<'_>,
    budget: &mut ScanBudget<'_>,
) -> Result<Vec<VectorHit>> {
    let top_k = opts.top_k;
    let candidates = opts.candidates;
    let best_chunk_per_entity = opts.best_chunk_per_entity;
    if top_k == 0 {
        return Ok(Vec::new());
    }
    budget.check_cancel()?;
    let meta = load_meta_or_init(txn, db, def)?;
    validate_vector(query, meta.dims)?;
    let dims = meta.dims as usize;
    budget.charge(size_of_val(query))?;
    let q = budget.with_scratch(dims.saturating_mul(size_of::<f64>()), |_| Ok(PreparedQuery::new(query)))?;
    if !q.valid {
        return Ok(Vec::new());
    }

    // Fast path: tight predicate filter (`|allowed| <= 2048`) OR ultra-low selectivity against
    // `live_vectors + pending_count` (or empty HNSW graph where probing `allowed` beats scanning all `TAG_PENDING`)!
    let total_live_vectors = meta.graph.live_vectors.saturating_add(meta.pending_count);
    if let Some(allowed) = candidates
        && (should_exact_scan(allowed.len(), total_live_vectors)
            || (meta.graph.entry_point.is_none() && (allowed.len() as u64) < meta.pending_count))
    {
        return scan_exact(txn, dbs, db, def.id, &q, opts, ExactScan::Allowed, budget, |_, _| {});
    }

    let rerank_k = match meta.quantization {
        Quantization::Sq4 => (top_k.saturating_mul(8)).max(96),
        Quantization::Sq8 | Quantization::F16 | Quantization::F32 => (top_k.saturating_mul(4)).max(64),
    };
    // The live map includes both drained and pending chunks. Preserve K
    // by scanning it exactly once when the requested window exceeds the beam.
    if rerank_k > MAX_ANN_BEAM {
        return scan_exact(txn, dbs, db, def.id, &q, opts, ExactScan::Live, budget, |_, _| {});
    }
    // What a comparison of every vector that may be returned has to read: those of each allowed entity, or all of the
    // index if it has fewer than there are entities.
    let all = total_live_vectors as usize;
    let (source, entities) = match candidates {
        // mutant-skip: replace < with <= in search_near_inner
        // With as many of one as of the other, both read the same.
        Some(allowed) if allowed.len() < all => (ExactScan::Allowed, allowed.len()),
        _ => (ExactScan::Live, all),
    };
    let vectors = candidates.map_or(Ok(all), |allowed| vectors_of(txn, db, allowed))?.min(all);
    let to_read = vectors.max(entities);
    let matching_nodes = candidates.map(|_| nodes_holding(vectors, &meta.graph));
    let (ef_eff, needed_visits, enable_two_hop) =
        compute_filtered_ann_params(meta.graph.live_nodes, meta.graph.dead_nodes, matching_nodes, rerank_k);
    // Comparing so few vectors takes less time than looking for the nearest of them among the others.
    // mutant-skip: replace < with <= in search_near_inner
    // Where both take as long, either will do.
    if candidates.is_some() && to_read < needed_visits {
        return scan_exact(txn, dbs, db, def.id, &q, opts, source, budget, |_, _| {});
    }
    let mut pool: FxHashMap<(EntityKey, u32), f32> = FxHashMap::default();

    // 1. HNSW search with zero-copy borrowed nodes + ACORN 2-hop predicate/tombstone bridging!
    if let Some(ep_id) = meta.graph.entry_point {
        let before_beam = budget.used();
        budget.charge(HNSW_M0 * (size_of::<u32>() + size_of::<[u8; 5]>()))?;
        let curr_id = descend(txn, db, &q, ep_id, meta.graph.max_level as usize, budget)?;
        let beam = search_layer_beam_filtered(
            txn,
            db,
            &q,
            curr_id,
            ef_eff,
            visit_limit(needed_visits, to_read, budget.left()),
            candidates,
            best_chunk_per_entity,
            enable_two_hop,
            budget,
        )?;
        budget.release(budget.used() - before_beam);
        if beam.gave_up {
            return scan_exact(txn, dbs, db, def.id, &q, opts, source, budget, |_, _| {});
        }
        // Account for the beam, its deduplication table and reranking keys.
        budget.charge(beam.hits.capacity().saturating_add(beam.close_chunks.capacity()).saturating_mul(128))?;
        for (entity, chunk, dist) in beam.hits.into_iter().chain(beam.close_chunks) {
            pool.entry((entity, chunk)).and_modify(|d| *d = d.min(dist)).or_insert(dist);
        }
    }

    let pending_exact = scan_exact(txn, dbs, db, def.id, &q, opts, ExactScan::Pending, budget, |key, chunk| {
        pool.remove(&(key, chunk));
    })?;
    if pool.is_empty() {
        return Ok(pending_exact);
    }

    // The beam picked one chunk per entity when requested, and those that may be as near. They count as one.
    let mut hnsw_cands: Vec<_> = pool.into_iter().collect();
    hnsw_cands.sort_unstable_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    let rerank = rerank_k.max(ef_eff.min(128));
    if best_chunk_per_entity {
        let mut entities: FxHashSet<EntityKey> = FxHashSet::default();
        hnsw_cands.retain(|&((ek, _), _)| entities.contains(&ek) || (entities.len() < rerank && entities.insert(ek)));
    } else {
        hnsw_cands.truncate(rerank);
    }
    // Sort by `(EntityKey, chunk)` ascending (`== primary_emb_key` ascending byte order) for `get_many_with`.
    hnsw_cands.sort_unstable_by_key(|a| a.0);

    let capacity = hnsw_cands.len() + pending_exact.len();
    budget.charge(capacity.saturating_mul(size_of::<VectorHit>()))?;
    let mut reranked: Vec<VectorHit> = Vec::with_capacity(capacity);
    if !hnsw_cands.is_empty() {
        let emb_keys: Vec<[u8; 16]> =
            hnsw_cands.iter().map(|&((ek, chunk), _)| primary_emb_key(def.id, ek, chunk)).collect();
        txn.get_many_with(dbs.embeddings, &emb_keys, |idx, opt_raw| -> Result<()> {
            budget.check_cancel()?;
            if let Some(emb_raw) = opt_raw {
                let (ek, chunk) = hnsw_cands[idx].0;
                let (_, body) = decode_primary_emb_ref(emb_raw, dims)?;
                let sim = cosine_similarity_prepared_vs_f32_le(&q, body);
                reranked.push(VectorHit { key: ek, chunk, score: sim });
            }
            Ok(())
        })?;
    }
    reranked.extend(pending_exact);

    finalize_hits(reranked, top_k, best_chunk_per_entity)
}

/// Finds entities most similar to an existing entity's primary embedding (chunk 0, excluding self).
pub fn search_like<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    def: &IndexDef,
    db: SubDbHandle,
    seed_entity: EntityKey,
    top_k: usize,
    candidates: Option<&FxHashSet<EntityKey>>,
) -> Result<Vec<VectorHit>> {
    search_like_budgeted(txn, dbs, def, db, seed_entity, top_k, candidates, &mut ScanBudget::unbounded())
}

/// Like [`search_like`], with a shared budget for the seed and search.
#[allow(clippy::too_many_arguments)]
pub fn search_like_budgeted<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    def: &IndexDef,
    db: SubDbHandle,
    seed_entity: EntityKey,
    top_k: usize,
    candidates: Option<&FxHashSet<EntityKey>>,
    budget: &mut ScanBudget<'_>,
) -> Result<Vec<VectorHit>> {
    if top_k == 0 {
        return Ok(Vec::new());
    }
    budget.check_cancel()?;
    let meta = load_meta_or_init(txn, db, def)?;
    let Some(lm) = txn.get_with(db, &live_map_key(seed_entity, 0), LiveMapping::decode)? else {
        return Ok(Vec::new());
    };
    budget.with_scratch((meta.dims as usize).saturating_mul(size_of::<f32>()), |budget| {
        let Some((emb_gen, seed_vec)) =
            txn.get_with(dbs.embeddings, &primary_emb_key(def.id, seed_entity, 0), |raw| {
                decode_primary_emb(raw, meta.dims as usize)
            })?
        else {
            return Ok(Vec::new());
        };
        if emb_gen != lm.vec_gen {
            return Ok(Vec::new());
        }
        let mut hits = search_near_budgeted(
            txn,
            dbs,
            def,
            db,
            &seed_vec,
            SearchNearOpts { top_k: top_k.saturating_add(1), candidates, best_chunk_per_entity: true },
            budget,
        )?;
        hits.retain(|h| h.key != seed_entity);
        hits.truncate(top_k);
        Ok(hits)
    })
}

pub(super) fn finalize_hits(
    mut hits: Vec<VectorHit>,
    top_k: usize,
    best_chunk_per_entity: bool,
) -> Result<Vec<VectorHit>> {
    if best_chunk_per_entity {
        hits.sort_unstable_by(|a, b| a.key.cmp(&b.key).then_with(|| WorstFirstHit(*a).cmp(&WorstFirstHit(*b))));
        hits.dedup_by_key(|h| h.key);
    }
    hits.sort_unstable_by_key(|h| WorstFirstHit(*h));
    hits.truncate(top_k);
    Ok(hits)
}

#[inline]
pub(super) fn should_exact_scan(allowed_len: usize, live_nodes: u64) -> bool {
    let total_live = live_nodes.max(1) as f64;
    let selectivity = (allowed_len as f64) / total_live;
    allowed_len <= EXACT_SCAN_THRESHOLD || (allowed_len <= 4096 && selectivity < 0.05)
}

/// The beam width, how many nodes a search of evenly spread vectors visits at most before it ends by itself, and whether
/// it looks two hops far from the start. That passes over the nodes that can't be returned, and visits several times as
/// many others, so it is worth it only if most can't be.
#[inline]
pub(super) fn compute_filtered_ann_params(
    live_nodes: u64,
    dead_nodes: u64,
    matching_nodes: Option<usize>,
    rerank_k: usize,
) -> (usize, usize, bool) {
    let total_nodes = live_nodes.saturating_add(dead_nodes).max(1) as f64;
    let live_ratio = ((live_nodes.max(1) as f64) / total_nodes).clamp(0.01, 1.0);
    // The share of the nodes that can be returned
    let share = match matching_nodes {
        Some(matching) => ((matching as f64) / (live_nodes.max(1) as f64)).clamp(0.001, 1.0) * live_ratio,
        None => live_ratio,
    }
    .max(0.001);
    let ef = (((rerank_k as f64) / share.sqrt().max(0.25)).ceil() as usize).min(MAX_ANN_BEAM);
    // About `ef / share` nodes are expanded until `ef` are found, and each brings up to `HNSW_M0` new ones.
    let visits = (((ef * HNSW_M0) as f64) / share).ceil() as usize;
    (ef, visits, share < 0.35)
}

/// How many nodes a search visits before it compares every vector that it could return instead, and reads `vectors`.
///
/// Vectors in a crowd that can't be returned may take it any number of visits. It goes on for as long as they cost less
/// than the comparison would, if `heap` has room, so that both together take at most about twice as long as that alone.
pub(super) fn visit_limit(needed: usize, vectors: usize, heap: usize) -> usize {
    /// A visit takes about as long as the comparison of this many vectors.
    const VECTORS_PER_VISIT: usize = 4;
    // Up to two nodes are looked at two hops away for each visited one. The rest of the heap is for the results.
    let room = heap / 2 / (VISIT_BYTES + 2 * PROBE_BYTES);
    needed.max(vectors / VECTORS_PER_VISIT).min(room.max(32_768))
}
