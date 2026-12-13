use super::*;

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
) -> Result<Vec<DistNode>> {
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
) -> Result<Vec<(EntityKey, u32, f32)>> {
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
) -> Result<Vec<(EntityKey, u32, f32)>> {
    let dims = q.dims();
    let ef = ef.max(1);

    let (ep_entity, ep_chunk, ep_vec_gen, ep_dist) = with_borrowed_node(txn, db, entry_id, dims, |ep_node| {
        Ok((ep_node.entity, ep_node.chunk, ep_node.vec_gen, cosine_distance_prepared_vs_quant_ref(q, ep_node.vec)))
    })?;

    let mut visited: FxHashSet<u32> = FxHashSet::default();
    visited.insert(entry_id);
    // Deduplicates rejected/unmatched 2-hop hub candidates across bridges without poisoning `visited`
    // (so 1-hop traversal can still cross those nodes as graph bridges if reached directly).
    let mut two_hop_seen: FxHashSet<u32> = FxHashSet::default();

    let mut candidates: BinaryHeap<MinDistNode> = BinaryHeap::new();
    let mut results: BinaryHeap<DistNode> = BinaryHeap::new();
    let mut accepted: FxHashMap<u32, (EntityKey, u32, f32)> = FxHashMap::default();
    // When `best_chunk_per_entity` is true, tracks `(node_id, chunk_id, best_dist)` per distinct live EntityKey.
    let mut best_by_entity: FxHashMap<EntityKey, (u32, u32, f32)> = FxHashMap::default();

    let prune_stale_top = |results: &mut BinaryHeap<DistNode>,
                           accepted: &FxHashMap<u32, (EntityKey, u32, f32)>,
                           best_by_entity: &FxHashMap<EntityKey, (u32, u32, f32)>| {
        if !best_chunk_per_entity {
            return;
        }
        while let Some(top) = results.peek() {
            let is_current = accepted
                .get(&top.id)
                .and_then(|&(ek, _, _)| best_by_entity.get(&ek))
                .is_some_and(|&(best_id, _, _)| best_id == top.id);
            if is_current {
                break;
            }
            results.pop();
        }
    };

    let is_live_single = |entity: EntityKey, chunk: u32, vec_gen: u64| -> Result<bool> {
        Ok(txn.get_with(db, &live_map_key(entity, chunk), LiveMapping::decode)?.is_some_and(|lm| lm.vec_gen == vec_gen))
    };

    let admit_live_match = |nid: u32,
                            entity: EntityKey,
                            chunk: u32,
                            d: f32,
                            results: &mut BinaryHeap<DistNode>,
                            accepted: &mut FxHashMap<u32, (EntityKey, u32, f32)>,
                            best_by_entity: &mut FxHashMap<EntityKey, (u32, u32, f32)>| {
        let dn = DistNode { dist: d, id: nid };
        if best_chunk_per_entity {
            if let Some(&(prev_nid, prev_chunk, prev_dist)) = best_by_entity.get(&entity) {
                let better_tie = d.to_bits() == prev_dist.to_bits()
                    // At most one live node per `(entity, chunk)` exists in `TAG_LIVE_MAP`, so `chunk == prev_chunk` is unreachable.
                    // mutant-skip: replace < with <= in search_layer_beam_filtered_with_caps
                    && chunk < prev_chunk;
                if d < prev_dist || better_tie {
                    accepted.remove(&prev_nid);
                    accepted.insert(nid, (entity, chunk, d));
                    best_by_entity.insert(entity, (nid, chunk, d));
                    results.push(dn);
                }
            } else {
                accepted.insert(nid, (entity, chunk, d));
                best_by_entity.insert(entity, (nid, chunk, d));
                results.push(dn);
                if best_by_entity.len() > ef {
                    prune_stale_top(results, accepted, best_by_entity);
                    if let Some(evicted) = results.pop()
                        && let Some((ev_ek, _, _)) = accepted.remove(&evicted.id)
                    {
                        best_by_entity.remove(&ev_ek);
                    }
                }
            }
        } else {
            results.push(dn);
            accepted.insert(nid, (entity, chunk, d));
            if results.len() > ef
                && let Some(evicted) = results.pop()
            {
                accepted.remove(&evicted.id);
            }
        }
    };

    let ep = DistNode { dist: ep_dist, id: entry_id };
    candidates.push(MinDistNode(ep));
    if allowed.is_none_or(|set| set.contains(&ep_entity)) && is_live_single(ep_entity, ep_chunk, ep_vec_gen)? {
        admit_live_match(entry_id, ep_entity, ep_chunk, ep_dist, &mut results, &mut accepted, &mut best_by_entity);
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
        entity: EntityKey,
        chunk: u32,
        vec_gen: u64,
        dist: f32,
        pred_match: bool,
        live_match: bool,
        nbrs2: Vec<u32>,
    }

    let mut raw_nbrs: Vec<u32> = Vec::with_capacity(HNSW_M0);
    while let Some(MinDistNode(curr)) = candidates.pop() {
        prune_stale_top(&mut results, &accepted, &best_by_entity);
        let result_count = if best_chunk_per_entity { best_by_entity.len() } else { results.len() };
        let worst = results.peek().map_or(f32::INFINITY, |r| r.dist);
        if result_count >= ef && curr.dist > worst {
            break;
        }
        if visited.len() >= effective_max_visits {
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
            if visited.len() == effective_max_visits {
                break;
            }
            if visited.insert(nid) {
                hop1_order.push(nid);
            }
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
            let dist = cosine_distance_prepared_vs_quant_ref(q, n.vec);
            let pred_match = allowed.is_none_or(|set| set.contains(&n.entity));
            let nbrs2: Vec<u32> = n.layer0_neighbors().collect();
            hop1_entries[orig_idx] = Some(Hop1Entry {
                nid,
                entity: n.entity,
                chunk: n.chunk,
                vec_gen: n.vec_gen,
                dist,
                pred_match,
                live_match: false,
                nbrs2,
            });
            Ok(())
        })?;

        // Batch-verify `TAG_LIVE_MAP` for all `pred_match` 1-hop neighbors in sorted `(entity, chunk)` order.
        let mut live_checks: Vec<([u8; 13], usize)> = hop1_entries
            .iter()
            .enumerate()
            .filter_map(|(i, opt)| {
                let e = opt.as_ref().expect("populated");
                e.pred_match.then(|| (live_map_key(e.entity, e.chunk), i))
            })
            .collect();
        if !live_checks.is_empty() {
            live_checks.sort_unstable_by_key(|a| a.0);
            let lm_keys: Vec<[u8; 13]> = live_checks.iter().map(|&(k, _)| k).collect();
            txn.get_many_with(db, &lm_keys, |idx, opt_raw| -> Result<()> {
                let orig_i = live_checks[idx].1;
                if let Some(lm_raw) = opt_raw {
                    let lm = LiveMapping::decode(lm_raw)?;
                    let entry = hop1_entries[orig_i].as_mut().expect("populated");
                    entry.live_match = lm.vec_gen == entry.vec_gen;
                }
                Ok(())
            })?;
        }

        for opt_entry in hop1_entries {
            let entry = opt_entry.expect("populated");
            evaluated_1hop += 1;
            if entry.live_match {
                live_matched_1hop += 1;
            }
            prune_stale_top(&mut results, &accepted, &best_by_entity);
            let cur_count = if best_chunk_per_entity { best_by_entity.len() } else { results.len() };
            let worst_now = results.peek().map_or(f32::INFINITY, |r| r.dist);
            // mutant-skip: replace < with <= in search_layer_beam_filtered_with_caps
            // Beam tie-breaking on exact boundary `cur_count == ef` or `d == worst_now`; `admit_live_match` enforces `<= ef` and exact tie-breaking.
            let in_beam = cur_count < ef || entry.dist < worst_now;

            if in_beam {
                candidates.push(MinDistNode(DistNode { dist: entry.dist, id: entry.nid }));
                if entry.live_match {
                    admit_live_match(
                        entry.nid,
                        entry.entity,
                        entry.chunk,
                        entry.dist,
                        &mut results,
                        &mut accepted,
                        &mut best_by_entity,
                    );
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
                && !entry.live_match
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
                    #[derive(Clone, Copy)]
                    struct Hop2Hit {
                        nid2: u32,
                        entity: EntityKey,
                        chunk: u32,
                        vec_gen: u64,
                        dist: f32,
                        is_live: bool,
                    }
                    let mut hop2_hits: Vec<Option<Hop2Hit>> = vec![None; hop2_order.len()];
                    txn.get_many_with(db, &hop2_keys, |idx, opt_raw| -> Result<()> {
                        let (nid2, orig_idx) = sorted_hop2[idx];
                        let raw2 = opt_raw.ok_or_else(|| {
                            ElmdbError::new(ErrorCode::Corrupted, format!("missing hnsw node {nid2}"))
                        })?;
                        let ek2 = peek_node_entity(raw2)?;
                        if allowed.is_some_and(|set| !set.contains(&ek2)) {
                            return Ok(());
                        }
                        let n2 = BorrowedHnswNode::decode(raw2, dims)?;
                        let d2 = cosine_distance_prepared_vs_quant_ref(q, n2.vec);
                        hop2_hits[orig_idx] = Some(Hop2Hit {
                            nid2,
                            entity: n2.entity,
                            chunk: n2.chunk,
                            vec_gen: n2.vec_gen,
                            dist: d2,
                            is_live: false,
                        });
                        Ok(())
                    })?;

                    let mut live2_checks: Vec<([u8; 13], usize)> = hop2_hits
                        .iter()
                        .enumerate()
                        .filter_map(|(i, opt)| opt.map(|h| (live_map_key(h.entity, h.chunk), i)))
                        .collect();
                    if !live2_checks.is_empty() {
                        live2_checks.sort_unstable_by_key(|a| a.0);
                        let lm2_keys: Vec<[u8; 13]> = live2_checks.iter().map(|&(k, _)| k).collect();
                        txn.get_many_with(db, &lm2_keys, |idx, opt_raw| -> Result<()> {
                            let orig_i = live2_checks[idx].1;
                            if let Some(lm_raw) = opt_raw {
                                let lm = LiveMapping::decode(lm_raw)?;
                                if let Some(slot) = hop2_hits[orig_i].as_mut() {
                                    slot.is_live = lm.vec_gen == slot.vec_gen;
                                }
                            }
                            Ok(())
                        })?;
                    }

                    for (cand_nid2, opt_hit) in hop2_order.into_iter().zip(hop2_hits) {
                        if visited.len() == effective_max_visits {
                            break;
                        }
                        two_hop_seen.insert(cand_nid2);
                        two_hop_probes += 1;
                        let Some(Hop2Hit { nid2, entity: ek2, chunk: chunk2, dist: d2, is_live: live2, .. }) = opt_hit
                        else {
                            continue;
                        };
                        if !live2 {
                            continue;
                        }
                        visited.insert(nid2);
                        prune_stale_top(&mut results, &accepted, &best_by_entity);
                        let c2 = if best_chunk_per_entity { best_by_entity.len() } else { results.len() };
                        let w2 = results.peek().map_or(f32::INFINITY, |r| r.dist);
                        // mutant-skip: replace < with <= in search_layer_beam_filtered_with_caps
                        // Beam tie-breaking on exact boundary `c2 == ef` or `d2 == w2`; `admit_live_match` enforces `<= ef` and exact tie-breaking.
                        if c2 < ef || d2 < w2 {
                            candidates.push(MinDistNode(DistNode { dist: d2, id: nid2 }));
                            admit_live_match(nid2, ek2, chunk2, d2, &mut results, &mut accepted, &mut best_by_entity);
                        }
                    }
                }
            }
        }
    }

    let mut out: Vec<(EntityKey, u32, f32)> = if best_chunk_per_entity {
        best_by_entity.into_iter().map(|(ek, (_, chunk, dist))| (ek, chunk, dist)).collect()
    } else {
        results.into_vec().into_iter().filter_map(|dn| accepted.get(&dn.id).copied()).collect()
    };
    out.sort_by(|a, b| a.2.total_cmp(&b.2).then_with(|| a.0.cmp(&b.0)).then_with(|| a.1.cmp(&b.1)));
    Ok(out)
}

// ---------------------------------------------------------------------------
// Generation-Safe Hybrid Vector Query (`search_near` + `search_like`)
// ---------------------------------------------------------------------------

/// Options controlling `search_near`.
#[derive(Debug, Clone, Copy)]
pub struct SearchNearOpts<'a> {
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

/// Strictly `O(top_k)` collector for exact F32 scans (`TAG_PENDING` and `exact_scan_allowed`).
pub(super) struct BoundedHitCollector {
    top_k: usize,
    best_chunk_per_entity: bool,
    heap: BinaryHeap<WorstFirstHit>,
    by_entity: FxHashMap<EntityKey, (u32, f32)>,
}

impl BoundedHitCollector {
    pub(super) fn new(top_k: usize, best_chunk_per_entity: bool) -> Self {
        let cap = top_k.min(4096);
        Self { top_k, best_chunk_per_entity, heap: BinaryHeap::with_capacity(cap), by_entity: FxHashMap::default() }
    }

    fn prune_stale_top(&mut self) {
        while let Some(WorstFirstHit(top)) = self.heap.peek() {
            let is_current = self
                .by_entity
                .get(&top.key)
                .is_some_and(|&(bc, bs)| bc == top.chunk && bs.to_bits() == top.score.to_bits());
            if is_current {
                break;
            }
            self.heap.pop();
        }
    }

    pub(super) fn push(&mut self, hit: VectorHit) {
        let wrapped = WorstFirstHit(hit);
        if self.best_chunk_per_entity {
            if let Some(&(prev_chunk, prev_score)) = self.by_entity.get(&hit.key) {
                let better = hit.score.total_cmp(&prev_score).then_with(|| prev_chunk.cmp(&hit.chunk)).is_gt();
                if better {
                    self.by_entity.insert(hit.key, (hit.chunk, hit.score));
                    self.heap.push(wrapped);
                }
            } else if self.by_entity.len() < self.top_k {
                self.by_entity.insert(hit.key, (hit.chunk, hit.score));
                self.heap.push(wrapped);
            } else {
                self.prune_stale_top();
                if let Some(worst) = self.heap.peek()
                    && wrapped.cmp(worst).is_lt()
                {
                    let WorstFirstHit(ev) = self.heap.pop().expect("non-empty");
                    self.by_entity.remove(&ev.key);
                    self.by_entity.insert(hit.key, (hit.chunk, hit.score));
                    self.heap.push(wrapped);
                }
            }
        } else if self.heap.len() < self.top_k {
            self.heap.push(wrapped);
        } else if let Some(worst) = self.heap.peek()
            && wrapped.cmp(worst).is_lt()
        {
            self.heap.pop();
            self.heap.push(wrapped);
        }
    }

    pub(super) fn into_vec(self) -> Vec<VectorHit> {
        if self.best_chunk_per_entity {
            self.by_entity.into_iter().map(|(key, (chunk, score))| VectorHit { key, chunk, score }).collect()
        } else {
            self.heap.into_iter().map(|w| w.0).collect()
        }
    }
}

/// Executes top-`k` cosine similarity search over a vector index with:
/// 1. Exact zero-copy F32 scan fallback when `candidates` has `<= 2048` entities or low-selectivity crossover
/// 2. Selectivity-adaptive ACORN-style HNSW beam search (with bounded 2-hop Layer-0 expansion through
///    predicate-unmatched / tombstoned nodes) + pre-rerank generation & tombstone filter via `TAG_LIVE_MAP`
/// 3. Exact zero-copy F32 scan over `TAG_PENDING` for 100% read-your-writes freshness before drain
/// 4. Exact zero-copy F32 cosine rerank of top candidates directly from `dbs.embeddings`
pub fn search_near<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    def: &IndexDef,
    db: SubDbHandle,
    query: &[f32],
    opts: SearchNearOpts<'_>,
) -> Result<Vec<VectorHit>> {
    let top_k = opts.top_k;
    let candidates = opts.candidates;
    let best_chunk_per_entity = opts.best_chunk_per_entity;
    if top_k == 0 {
        return Ok(Vec::new());
    }
    let meta = load_meta_or_init(txn, db, def)?;
    validate_vector(query, meta.dims)?;
    let dims = meta.dims as usize;
    let q = PreparedQuery::new(query);
    if !q.valid {
        return Ok(Vec::new());
    }

    // Fast path: tight predicate filter (`|allowed| <= 2048`) OR ultra-low selectivity against
    // `live_nodes + pending_count` (or empty HNSW graph where probing `allowed` beats scanning all `TAG_PENDING`)!
    let total_live_vectors = meta.live_nodes.saturating_add(meta.pending_count);
    if let Some(allowed) = candidates
        && (should_exact_scan(allowed.len(), total_live_vectors)
            || (meta.entry_point.is_none() && (allowed.len() as u64) < meta.pending_count))
    {
        return exact_scan_allowed(txn, dbs, db, def.id, &q, allowed, opts);
    }

    let rerank_k = match meta.quantization {
        Quantization::Sq4 => (top_k.saturating_mul(8)).max(96),
        Quantization::Sq8 | Quantization::F16 | Quantization::F32 => (top_k.saturating_mul(4)).max(64),
    };
    let (ef_eff, max_visits, enable_two_hop) =
        compute_filtered_ann_params(meta.live_nodes, meta.dead_nodes, candidates.map(FxHashSet::len), rerank_k);
    let mut pool: FxHashMap<(EntityKey, u32), f32> = FxHashMap::default();

    // 1. HNSW search with zero-copy borrowed nodes + ACORN 2-hop predicate/tombstone bridging!
    if let Some(ep_id) = meta.entry_point {
        let mut curr_id = ep_id;
        let mut curr_dist = with_borrowed_node(txn, db, ep_id, dims, |ep_node| {
            Ok(cosine_distance_prepared_vs_quant_ref(&q, ep_node.vec))
        })?;
        for l in (1..=meta.max_level as usize).rev() {
            let (nid, nd) = greedy_search_layer(txn, db, &q, curr_id, curr_dist, l)?;
            curr_id = nid;
            curr_dist = nd;
        }
        let beam = search_layer_beam_filtered(
            txn,
            db,
            &q,
            curr_id,
            ef_eff,
            max_visits,
            candidates,
            best_chunk_per_entity,
            enable_two_hop,
        )?;
        for (entity, chunk, dist) in beam {
            pool.entry((entity, chunk)).and_modify(|d| *d = d.min(dist)).or_insert(dist);
        }
    }

    // 2. Bounded `O(top_k)` zero-copy F32 scan of `TAG_PENDING` upserts in 256-entry sorted batches.
    let mut pending_top = BoundedHitCollector::new(top_k, best_chunk_per_entity);
    let mut resume_pending: Option<[u8; 13]> = None;
    let mut pending_batch: Vec<(EntityKey, u32, u64)> = Vec::with_capacity(256);
    loop {
        pending_batch.clear();
        let start_b = match &resume_pending {
            Some(rk) => std::ops::Bound::Excluded(rk.as_slice()),
            None => std::ops::Bound::Included(&[TAG_PENDING][..]),
        };
        let mut last_pk = [0u8; 13];
        let broke = txn.scan_with(
            db,
            start_b,
            std::ops::Bound::Excluded(&[TAG_PENDING + 1][..]),
            false,
            |k, v| -> Result<std::ops::ControlFlow<()>> {
                if k.len() != 13 {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt pending key"));
                }
                let PendingUpsert(gen_id) = PendingUpsert::decode(v)?;
                let ek = EntityKey::from_be_bytes(k[1..9].try_into().expect("8"));
                let chunk = u32::from_be_bytes(k[9..13].try_into().expect("4"));
                last_pk.copy_from_slice(k);
                if candidates.is_none_or(|set| set.contains(&ek)) {
                    pending_batch.push((ek, chunk, gen_id));
                    if pending_batch.len() == 256 {
                        return Ok(std::ops::ControlFlow::Break(()));
                    }
                }
                Ok(std::ops::ControlFlow::Continue(()))
            },
        )?;

        if !pending_batch.is_empty() {
            // `pending_batch` comes from `TAG_PENDING` in ascending `(ek, chunk)` order!
            let lm_keys: Vec<[u8; 13]> = pending_batch.iter().map(|&(ek, c, _)| live_map_key(ek, c)).collect();
            let mut live_pending: Vec<(EntityKey, u32, u64)> = Vec::with_capacity(pending_batch.len());
            txn.get_many_with(db, &lm_keys, |idx, opt_raw| -> Result<()> {
                if let Some(lm_raw) = opt_raw {
                    let lm = LiveMapping::decode(lm_raw)?;
                    let (ek, chunk, gen_id) = pending_batch[idx];
                    if lm.vec_gen == gen_id {
                        live_pending.push((ek, chunk, gen_id));
                    }
                }
                Ok(())
            })?;

            if !live_pending.is_empty() {
                let emb_keys: Vec<[u8; 16]> =
                    live_pending.iter().map(|&(ek, c, _)| primary_emb_key(def.id, ek, c)).collect();
                txn.get_many_with(dbs.embeddings, &emb_keys, |idx, opt_raw| -> Result<()> {
                    if let Some(emb_raw) = opt_raw {
                        let (ek, chunk, gen_id) = live_pending[idx];
                        let (emb_gen, body) = decode_primary_emb_ref(emb_raw, dims)?;
                        if emb_gen == gen_id {
                            let sim = cosine_similarity_prepared_vs_f32_le(&q, body);
                            pending_top.push(VectorHit { key: ek, chunk, score: sim });
                            pool.remove(&(ek, chunk));
                        }
                    }
                    Ok(())
                })?;
            }
        }

        if broke.is_none() {
            break;
        }
        resume_pending = Some(last_pk);
    }
    let pending_exact = pending_top.into_vec();

    // 3. Exact zero-copy F32 rerank of top `rerank_k` HNSW candidates via ONE sorted `get_many_with`!
    // When `best_chunk_per_entity == true`, collapse to best chunk per entity BEFORE truncating to `rerank_k`
    // so a single multi-chunk document can never monopolize the rerank budget!
    let mut hnsw_cands: Vec<((EntityKey, u32), f32)> = if best_chunk_per_entity {
        let mut by_entity: FxHashMap<EntityKey, (u32, f32)> = FxHashMap::default();
        for ((ek, chunk), dist) in pool {
            by_entity
                .entry(ek)
                .and_modify(|(bc, bd)| {
                    if dist.total_cmp(bd).then_with(|| chunk.cmp(bc)).is_lt() {
                        *bc = chunk;
                        *bd = dist;
                    }
                })
                .or_insert((chunk, dist));
        }
        by_entity.into_iter().map(|(ek, (chunk, dist))| ((ek, chunk), dist)).collect()
    } else {
        pool.into_iter().collect()
    };
    hnsw_cands.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    hnsw_cands.truncate(rerank_k.max(ef_eff.min(128)));
    // Sort by `(EntityKey, chunk)` ascending (`== primary_emb_key` ascending byte order) for `get_many_with`.
    hnsw_cands.sort_unstable_by_key(|a| a.0);

    let mut reranked: Vec<VectorHit> = Vec::with_capacity(hnsw_cands.len() + pending_exact.len());
    if !hnsw_cands.is_empty() {
        let emb_keys: Vec<[u8; 16]> =
            hnsw_cands.iter().map(|&((ek, chunk), _)| primary_emb_key(def.id, ek, chunk)).collect();
        txn.get_many_with(dbs.embeddings, &emb_keys, |idx, opt_raw| -> Result<()> {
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
    if top_k == 0 {
        return Ok(Vec::new());
    }
    let meta = load_meta_or_init(txn, db, def)?;
    let Some(lm) = txn.get_with(db, &live_map_key(seed_entity, 0), LiveMapping::decode)? else {
        return Ok(Vec::new());
    };
    let Some((emb_gen, seed_vec)) = txn.get_with(dbs.embeddings, &primary_emb_key(def.id, seed_entity, 0), |raw| {
        decode_primary_emb(raw, meta.dims as usize)
    })?
    else {
        return Ok(Vec::new());
    };
    if emb_gen != lm.vec_gen {
        return Ok(Vec::new());
    }
    let mut hits = search_near(
        txn,
        dbs,
        def,
        db,
        &seed_vec,
        SearchNearOpts { top_k: top_k.saturating_add(1), candidates, best_chunk_per_entity: true },
    )?;
    hits.retain(|h| h.key != seed_entity);
    hits.truncate(top_k);
    Ok(hits)
}

pub(super) fn exact_scan_allowed<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    db: SubDbHandle,
    index_id: IndexId,
    q: &PreparedQuery,
    allowed: &FxHashSet<EntityKey>,
    opts: SearchNearOpts<'_>,
) -> Result<Vec<VectorHit>> {
    if allowed.is_empty() {
        return Ok(Vec::new());
    }
    let dims = q.dims();
    let mut sorted_eks: Vec<EntityKey> = allowed.iter().copied().collect();
    sorted_eks.sort_unstable();

    let mut collector = BoundedHitCollector::new(opts.top_k, opts.best_chunk_per_entity);
    let mut live_chunks: Vec<(EntityKey, u32, u64)> = Vec::with_capacity(256);
    for ek_batch in sorted_eks.chunks(256) {
        live_chunks.clear();
        for &ek in ek_batch {
            let mut lo = [0u8; 13];
            lo[0] = TAG_LIVE_MAP;
            lo[1..9].copy_from_slice(&ek.to_be_bytes());
            let mut hi = lo;
            hi[9..13].copy_from_slice(&u32::MAX.to_be_bytes());
            txn.scan_with(
                db,
                std::ops::Bound::Included(lo.as_slice()),
                std::ops::Bound::Included(hi.as_slice()),
                false,
                |k, v| -> Result<std::ops::ControlFlow<()>> {
                    if k.len() != 13 {
                        return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt live_map key"));
                    }
                    let chunk = u32::from_be_bytes(k[9..13].try_into().expect("4"));
                    let lm = LiveMapping::decode(v)?;
                    live_chunks.push((ek, chunk, lm.vec_gen));
                    Ok(std::ops::ControlFlow::Continue(()))
                },
            )?;
        }
        if !live_chunks.is_empty() {
            let emb_keys: Vec<[u8; 16]> =
                live_chunks.iter().map(|&(ek, chunk, _)| primary_emb_key(index_id, ek, chunk)).collect();
            txn.get_many_with(dbs.embeddings, &emb_keys, |idx, opt_raw| -> Result<()> {
                if let Some(emb_raw) = opt_raw {
                    let (ek, chunk, vec_gen) = live_chunks[idx];
                    let (emb_gen, body) = decode_primary_emb_ref(emb_raw, dims)?;
                    if emb_gen == vec_gen {
                        let sim = cosine_similarity_prepared_vs_f32_le(q, body);
                        collector.push(VectorHit { key: ek, chunk, score: sim });
                    }
                }
                Ok(())
            })?;
        }
    }
    finalize_hits(collector.into_vec(), opts.top_k, opts.best_chunk_per_entity)
}

pub(super) fn finalize_hits(
    mut hits: Vec<VectorHit>,
    top_k: usize,
    best_chunk_per_entity: bool,
) -> Result<Vec<VectorHit>> {
    hits.sort_by(|a, b| {
        b.score.total_cmp(&a.score).then_with(|| a.key.cmp(&b.key)).then_with(|| a.chunk.cmp(&b.chunk))
    });
    if best_chunk_per_entity {
        let mut seen: FxHashSet<EntityKey> = FxHashSet::default();
        hits.retain(|h| seen.insert(h.key));
    }
    hits.truncate(top_k);
    Ok(hits)
}

#[inline]
pub(super) fn should_exact_scan(allowed_len: usize, live_nodes: u64) -> bool {
    let total_live = live_nodes.max(1) as f64;
    let selectivity = (allowed_len as f64) / total_live;
    allowed_len <= EXACT_SCAN_THRESHOLD || (allowed_len <= 4096 && selectivity < 0.05)
}

#[inline]
pub(super) fn compute_filtered_ann_params(
    live_nodes: u64,
    dead_nodes: u64,
    cand_len: Option<usize>,
    rerank_k: usize,
) -> (usize, usize, bool) {
    let total_nodes = live_nodes.saturating_add(dead_nodes).max(1) as f64;
    let live_ratio = ((live_nodes.max(1) as f64) / total_nodes).clamp(0.01, 1.0);
    match cand_len {
        Some(allowed_len) => {
            let pred_s = ((allowed_len as f64) / (live_nodes.max(1) as f64)).clamp(0.001, 1.0);
            let s = (pred_s * live_ratio).clamp(0.001, 1.0);
            let ef_scaled = ((rerank_k as f64) / s.sqrt().max(0.25)).ceil() as usize;
            let ef_clamped = ef_scaled.clamp(rerank_k, 512);
            let visits_scaled = ((ef_clamped as f64) / s.max(0.02)).ceil() as usize;
            let visits_clamped = visits_scaled.clamp(ef_clamped.saturating_mul(32).max(4096), 32_768);
            (ef_clamped, visits_clamped, s < 0.35)
        }
        None => {
            let ef_scaled = ((rerank_k as f64) / live_ratio.sqrt().max(0.25)).ceil() as usize;
            let ef_clamped = ef_scaled.clamp(rerank_k, 512);
            let visits_scaled = ((ef_clamped as f64) / live_ratio.max(0.02)).ceil() as usize;
            let visits_clamped = visits_scaled.clamp(ef_clamped.saturating_mul(32).max(4096), 32_768);
            (ef_clamped, visits_clamped, live_ratio < 0.85)
        }
    }
}
