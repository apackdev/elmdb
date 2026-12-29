use super::*;

/// Health telemetry snapshot for a Push PageRank index (O(1) when converged; O(`|TAG_DIRTY|`) during churn).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RankHealth {
    pub node_count: u64,
    pub dirty_count: u64,
    pub residual_l1: f64,
}

/// Reads Push PageRank health telemetry inside an existing read transaction.
/// Reports outstanding work. Queued residuals already within the global
/// tolerance need no pushes. Use `l1_error_bound` for the exact error bound.
pub fn rank_health_in_txn<R: KvRead>(txn: &R, db: SubDbHandle) -> Result<RankHealth> {
    let (meta, budget) = load_rank_state(txn, db)?;
    if budget.settled() {
        return Ok(RankHealth { node_count: meta.node_count, dirty_count: 0, residual_l1: 0.0 });
    }
    let mut dirty_count = 0u64;
    let mut residual_l1 = 0.0f64;
    let mut cur = txn.cursor(db)?;
    let mut step = cur.seek_ge(&[TAG_DIRTY])?;
    while let Some((k, _)) = step {
        if k.first() != Some(&TAG_DIRTY) {
            break;
        }
        let ek = parse_dirty_key(&k)?;
        if let Some(node) = load_node(txn, db, ek)?
            && let Some(expected) = queued_key(node.r, ek, meta.epsilon)
        {
            if expected == k.as_ref() {
                dirty_count += 1;
                residual_l1 += node.r.abs();
            } else if txn.get(db, &expected)?.is_none() {
                // A stale duplicate is harmless here. A lone misplaced
                // entry would hide pending work from health reports.
                return Err(ElmdbError::new(ErrorCode::Corrupted, format!("wrong TAG_DIRTY bucket for {ek:?}")));
            }
        }
        step = cur.next()?;
    }
    Ok(RankHealth { node_count: meta.node_count, dirty_count, residual_l1 })
}

/// Computes the exact online L1 error bound: `(Σ_v |r(v)|) / (1 - α)`.
pub fn l1_error_bound<R: KvRead>(txn: &R, db: SubDbHandle) -> Result<f64> {
    let meta = load_meta(txn, db)?;
    let mut sum_abs_r = 0.0f64;
    let mut cur = txn.cursor(db)?;
    let mut step = cur.seek_ge(&[TAG_NODES])?;
    while let Some((k, v)) = step {
        if k.first() != Some(&TAG_NODES) {
            break;
        }
        let node = StoredNode::decode(&v)?;
        sum_abs_r += node.r.abs();
        step = cur.next()?;
    }
    Ok(sum_abs_r / (1.0 - meta.damping))
}

/// The changed cells of an index whose scores can be read. Until they have been computed once they are zeros, or
/// halfway to their values, and reading them fails.
fn changed_cells<R: KvRead>(txn: &R, db: SubDbHandle) -> Result<u64> {
    let Some((meta, budget)) = txn.get_with(db, &[TAG_META], RankMeta::decode)? else {
        return Ok(0);
    };
    if budget.unscored(meta) {
        return Err(ElmdbError::new(
            ErrorCode::IndexNotReady,
            "rank scores have not been computed yet, a flush or background maintenance computes them",
        ));
    }
    Ok(budget.changed)
}

/// Returns the exact top `k`, highest PageRank first unless reversed.
/// Read through the boundary cell and retain at most `k` rows.
pub fn scan_ranked<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    reverse: bool,
    limit: Option<usize>,
) -> Result<Vec<(EntityKey, f64)>> {
    scan_ranked_budgeted(txn, db, reverse, limit, &mut crate::ScanBudget::unbounded())
}

/// Streams top-`k` entities from `TAG_ORDER` under an explicit [`crate::ScanBudget`].
pub fn scan_ranked_budgeted<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    reverse: bool,
    limit: Option<usize>,
    budget: &mut crate::ScanBudget<'_>,
) -> Result<Vec<(EntityKey, f64)>> {
    let cap = limit.unwrap_or(usize::MAX);
    if cap == 0 {
        return Ok(Vec::new());
    }
    budget.check_cancel()?;
    let changed = changed_cells(txn, db)?;
    if changed != 0 {
        return cells::ranked(txn, db, changed, reverse, cap, budget);
    }
    let mut out = Vec::new();
    txn.scan_bounded_with(
        db,
        std::ops::Bound::Included(&[TAG_ORDER][..]),
        std::ops::Bound::Excluded(&[TAG_ORDER + 1][..]),
        reverse,
        cap,
        |k, _| -> Result<std::ops::ControlFlow<()>> {
            let (ek, x) = cells::parse(k)?;
            budget.charge(16)?;
            out.push((ek, x));
            Ok(std::ops::ControlFlow::Continue(()))
        },
    )?;
    Ok(out)
}

/// Fails with `IndexNotReady` until the scores have been computed once. Call this once before a series of [`rank_of`].
pub fn require_scores<R: KvRead>(txn: &R, db: SubDbHandle) -> Result<()> {
    changed_cells(txn, db).map(drop)
}

/// Returns a single entity's current PageRank score `x` (or `None` if not in the rank index).
///
/// The score is zero for a node that is waiting for its first one, and for every node of an index without scores, which
/// [`require_scores`] tells apart.
pub fn rank_of<R: KvRead>(txn: &R, db: SubDbHandle, key: EntityKey) -> Result<Option<f64>> {
    Ok(load_node(txn, db, key)?.map(|n| n.x))
}

/// Returns a single entity's exact 0-based ordinal position in `TAG_ORDER` (`(PageRank DESC, EntityKey ASC)`)
/// via an O(log N) prefix count and an exact pass over the target score cell.
/// - `Ok(None)` if `key` is not present in `TAG_NODES`,
/// - `Ok(Some(Some(rank_0)))` when the underlying store supports `count_in`,
/// - `Ok(Some(None))` when `count_in` is unsupported (`UncountedRead`).
pub fn ordinal_rank_of<R: KvRead>(txn: &R, db: SubDbHandle, key: EntityKey) -> Result<Option<Option<u64>>> {
    let mut result = Some(None);
    ordinal_ranks_budgeted(txn, db, &[key], &crate::ScanBudget::unbounded(), |_, rank| result = rank.map(Some))?;
    Ok(result)
}

/// Number of point ranks that can share a single pass over a score cell.
pub const ORDINAL_BATCH: usize = 64;

/// Visit exact zero-based ranks in unspecified order, including `None` for missing nodes.
/// On stores without prefix counts the visit stops at the first unsupported count.
/// Unvisited keys remain unresolved so a caller can widen its sorted window.
pub fn ordinal_ranks_budgeted<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    keys: &[EntityKey],
    budget: &crate::ScanBudget<'_>,
    mut visit: impl FnMut(EntityKey, Option<u64>),
) -> Result<()> {
    use std::ops::Bound;
    budget.check_cancel()?;
    let changed = changed_cells(txn, db)?;
    for batch in keys.chunks(ORDINAL_BATCH) {
        let mut marked = [(EntityKey(0), 0.0); ORDINAL_BATCH];
        let mut len = 0;
        for &key in batch {
            budget.check_cancel()?;
            let Some(node) = load_node(txn, db, key)? else {
                visit(key, None);
                continue;
            };
            if cells::marked(changed, node.x) {
                marked[len] = (key, node.x);
                len += 1;
            } else {
                let end = order_key(node.x, key);
                let Some(rank) = txn.count_in(db, Bound::Included(&[TAG_ORDER]), Bound::Excluded(&end))? else {
                    return Ok(());
                };
                visit(key, Some(rank));
            }
        }
        if !cells::ordinals(txn, db, &mut marked[..len], budget, &mut visit)? {
            break;
        }
    }
    budget.check_cancel()
}

/// Verifies every invariant of a Push PageRank index:
/// 1. Live node set in `TAG_NODES` == live entities of `type_id`
/// 2. `TAG_ORDER` matches `TAG_NODES` 1-to-1
/// 3. Exact ZLG linear residual invariant holds to `< 1e-8` for every node!
pub fn check_rank<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    db: Option<SubDbHandle>,
    index_id: IndexId,
    index_name: &str,
    spec: RankSpec<'_>,
) -> Result<Vec<IndexMismatch>> {
    let type_id = spec.type_id;
    let relations = spec.relations;
    let weighted = spec.weighted;
    let mut mismatches = Vec::new();
    let Some(db) = db else {
        if !scan_live_type_keys_in_range(txn, dbs, type_id, None, None, 1)?.is_empty() {
            mismatches.push(IndexMismatch {
                index_id,
                index_name: index_name.to_owned(),
                detail: "rank sub-DB missing".into(),
            });
        }
        return Ok(mismatches);
    };

    let (meta, budget, meta_entries) = match txn.get(db, &[TAG_META])? {
        Some(raw) => match RankMeta::decode(&raw) {
            Ok((m, budget)) => (m, budget, 1u64),
            Err(e) => {
                mismatches.push(IndexMismatch {
                    index_id,
                    index_name: index_name.to_owned(),
                    detail: format!("corrupt rank meta: {}", e.message),
                });
                return Ok(mismatches);
            }
        },
        None => (RankMeta::default(), RankBudget::new(RankMeta::default()), 0u64),
    };
    // No option changes these, and each check below reads them from here.
    if (meta.damping, meta.epsilon) != (DEFAULT_DAMPING, DEFAULT_EPSILON) {
        mismatches.push(IndexMismatch {
            index_id,
            index_name: index_name.to_owned(),
            detail: format!("rank meta has damping {} and epsilon {}", meta.damping, meta.epsilon),
        });
        return Ok(mismatches);
    }
    let alpha = meta.damping;
    let teleport = 1.0 - alpha;

    // 1. Collect actual nodes from TAG_NODES and compare with primary live entities.
    let mut actual = RankBudget::new(meta);
    let mut nodes: BTreeMap<EntityKey, StoredNode> = BTreeMap::new();
    {
        let mut cur = txn.cursor(db)?;
        let mut step = cur.seek_ge(&[TAG_NODES])?;
        while let Some((k, v)) = step {
            if k.first() != Some(&TAG_NODES) {
                break;
            }
            if k.len() != 9 {
                mismatches.push(IndexMismatch {
                    index_id,
                    index_name: index_name.to_owned(),
                    detail: "corrupt rank node key".into(),
                });
                return Ok(mismatches);
            }
            let ek = EntityKey::from_be_bytes(k[1..9].try_into().expect("8"));
            let node = match StoredNode::decode(&v) {
                Ok(n) => n,
                Err(e) => {
                    mismatches.push(IndexMismatch {
                        index_id,
                        index_name: index_name.to_owned(),
                        detail: format!("corrupt rank node value for {ek:?}: {}", e.message),
                    });
                    return Ok(mismatches);
                }
            };
            actual.replace(0.0, 0.0, node.x, node.r)?;
            if node.x != node.indexed_x {
                cells::track(&mut actual, node.indexed_x, true)?;
            }
            nodes.insert(ek, node);
            step = cur.next()?;
        }
    }

    let primary_live: BTreeSet<EntityKey> =
        scan_live_type_keys_in_range(txn, dbs, type_id, None, None, usize::MAX)?.into_iter().collect();
    if nodes.len() != primary_live.len() || nodes.keys().any(|k| !primary_live.contains(k)) {
        mismatches.push(IndexMismatch {
            index_id,
            index_name: index_name.to_owned(),
            detail: format!("rank node set mismatch: {} stored vs {} primary live", nodes.len(), primary_live.len()),
        });
        return Ok(mismatches);
    }

    let push_mismatch = |mismatches: &mut Vec<IndexMismatch>, detail: String| {
        if mismatches.len() < 16 {
            mismatches.push(IndexMismatch { index_id, index_name: index_name.to_owned(), detail });
        }
    };

    if budget.counts != actual.counts {
        push_mismatch(&mut mismatches, "rank cell counts disagree with stored nodes".into());
    }
    if !budget.matches(actual) {
        push_mismatch(&mut mismatches, "rank L1 budget disagrees with stored nodes".into());
    }

    // 2. Verify TAG_ORDER matches TAG_NODES 1-to-1.
    let mut order_count = 0usize;
    {
        let mut cur = txn.cursor(db)?;
        let mut step = cur.seek_ge(&[TAG_ORDER])?;
        while let Some((k, v)) = step {
            if k.first() != Some(&TAG_ORDER) {
                break;
            }
            order_count += 1;
            if k.len() != 17 {
                push_mismatch(&mut mismatches, "corrupt rank order key".into());
                step = cur.next()?;
                continue;
            }
            if !v.is_empty() {
                push_mismatch(&mut mismatches, format!("non-empty rank order value ({}B)", v.len()));
            }
            let ek = EntityKey::from_be_bytes(k[9..17].try_into().expect("8"));
            let Some(n) = nodes.get(&ek) else {
                push_mismatch(&mut mismatches, format!("stale rank order entry for {ek:?}"));
                step = cur.next()?;
                continue;
            };
            if k[1..9] != inv_sortable_f64(n.indexed_x) || (n.x != n.indexed_x && !cells::marked(budget.changed, n.x)) {
                push_mismatch(&mut mismatches, format!("rank order score key mismatch for {ek:?}"));
            }
            step = cur.next()?;
        }
    }
    if order_count != nodes.len() {
        push_mismatch(&mut mismatches, format!("rank order count {} != node count {}", order_count, nodes.len()));
    }

    if meta.node_count != nodes.len() as u64 {
        push_mismatch(
            &mut mismatches,
            format!("rank meta.node_count {} != actual nodes {}", meta.node_count, nodes.len()),
        );
    }

    // 2b. Verify `TAG_DIRTY` has no corrupt, dangling, or spurious clean entries (both directions).
    let mut dirty_keys: rustc_hash::FxHashSet<EntityKey> = rustc_hash::FxHashSet::default();
    let mut dirty_entry_count = 0u64;
    {
        let mut cur = txn.cursor(db)?;
        let mut step = cur.seek_ge(&[TAG_DIRTY])?;
        while let Some((k, v)) = step {
            if k.first() != Some(&TAG_DIRTY) {
                break;
            }
            dirty_entry_count += 1;
            let Ok(ek) = parse_dirty_key(&k) else {
                push_mismatch(&mut mismatches, "corrupt dirty rank key".into());
                step = cur.next()?;
                continue;
            };
            if !v.is_empty() {
                push_mismatch(&mut mismatches, format!("non-empty dirty rank value ({}B)", v.len()));
            }
            match nodes.get(&ek) {
                None => {
                    push_mismatch(&mut mismatches, format!("dangling dirty rank entry for {ek:?}"));
                }
                Some(n) if n.r.abs() <= meta.epsilon => {
                    push_mismatch(
                        &mut mismatches,
                        format!("spurious clean node {ek:?} (|r|={}) in TAG_DIRTY", n.r.abs()),
                    );
                }
                Some(n) if dirty_key(n.r, ek) != k.as_ref() => {
                    push_mismatch(&mut mismatches, format!("wrong TAG_DIRTY bucket for {ek:?}"));
                }
                Some(_) => {
                    dirty_keys.insert(ek);
                }
            }
            step = cur.next()?;
        }
    }

    // 2c. Verify total sub-DB entry count matches `meta + nodes + order + dirty` (catches stray keys / unknown tags).
    let expected_entries = meta_entries + nodes.len() as u64 + order_count as u64 + dirty_entry_count;
    let actual_entries = txn.entries(db)?;
    if actual_entries != expected_entries {
        push_mismatch(
            &mut mismatches,
            format!("rank sub-DB entry count {actual_entries} != expected {expected_entries} (stray keys)"),
        );
    }

    // 3. Recompute exact `out_weight`, `TAG_DIRTY` coverage, and exact ZLG residual!
    let mut incoming_mass: FxHashMap<EntityKey, f64> = FxHashMap::default();
    for (&u, unode) in &nodes {
        let edges = live_out_edges(txn, dbs, db, u, relations, weighted)?;
        let probs = normalized_transitions(&edges);
        let (ow, _) = WeightSum::of(edges.iter().map(|&(_, w)| w));
        if (ow - unode.out_weight).abs() > 1e-9 * ow {
            mismatches.push(IndexMismatch {
                index_id,
                index_name: index_name.to_owned(),
                detail: format!("out_weight mismatch on {u:?}: stored={} expected={ow}", unode.out_weight),
            });
            if mismatches.len() >= 16 {
                return Ok(mismatches);
            }
        }
        if unode.r.abs() > meta.epsilon && !dirty_keys.contains(&u) {
            mismatches.push(IndexMismatch {
                index_id,
                index_name: index_name.to_owned(),
                detail: format!("dirty node {u:?} (|r|={}) missing from TAG_DIRTY", unode.r.abs()),
            });
            if mismatches.len() >= 16 {
                return Ok(mismatches);
            }
        }
        if ow > 0.0 && unode.x != 0.0 {
            let mass = alpha * unode.x;
            for (v, prob) in probs {
                *incoming_mass.entry(v).or_insert(0.0) += mass * prob;
            }
        }
    }

    for (&v, vnode) in &nodes {
        let expected_r = teleport + incoming_mass.get(&v).copied().unwrap_or(0.0) - vnode.x;
        let tol = 1e-8 * vnode.x.abs().max(1.0);
        if (vnode.r - expected_r).abs() > tol {
            mismatches.push(IndexMismatch {
                index_id,
                index_name: index_name.to_owned(),
                detail: format!("ZLG residual invariant violated on {v:?}: stored={} expected={expected_r}", vnode.r),
            });
            if mismatches.len() >= 16 {
                return Ok(mismatches);
            }
        }
    }
    Ok(mismatches)
}
