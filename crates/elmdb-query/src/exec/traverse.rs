use super::*;

fn collect_unique_neighbors_budgeted<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    u: EntityKey,
    rel_kinds: &[RelKindId],
    dir: EdgeDir,
) -> Result<(Vec<EntityKey>, usize)> {
    let mut nexts = Vec::new();
    let mut charged = 0usize;
    {
        let mut cur = ctx.txn.cursor(ctx.dbs.adj)?;
        if matches!(dir, EdgeDir::Out | EdgeDir::Both) {
            visit_adj_out_with_cursor(&mut cur, u, rel_kinds, |dst, _, _| {
                ctx.check_cancel()?;
                ctx.charge_heap(8)?;
                charged = charged.saturating_add(8);
                nexts.push(dst);
                Ok(())
            })?;
        }
        if matches!(dir, EdgeDir::In | EdgeDir::Both) {
            visit_adj_in_with_cursor(&mut cur, u, rel_kinds, |src, _, _| {
                ctx.check_cancel()?;
                ctx.charge_heap(8)?;
                charged = charged.saturating_add(8);
                nexts.push(src);
                Ok(())
            })?;
        }
    }
    nexts.sort_unstable();
    nexts.dedup();
    Ok((nexts, charged))
}

pub(super) fn eval_traverse<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    input: &LogicalNode,
    spec: &TraverseSpec,
) -> Result<StreamOp> {
    let include_trashed = source_includes_trashed(input);
    let stream = eval_stream(ctx, input, None)?;
    let seeds: Vec<EntityKey> =
        collect_all_pairs(ctx, stream, BATCH_SIZE as u16)?.into_iter().map(|(k, _)| k).collect();

    match spec {
        TraverseSpec::Hops { rel_kinds, dir, min_hops, max_hops } => {
            let mut visited: FxHashMap<EntityKey, u32> = FxHashMap::default();
            let mut hidden: FxHashSet<EntityKey> = FxHashSet::default();
            let mut queue: VecDeque<(EntityKey, u32)> = VecDeque::new();
            let mut results = Vec::new();
            for s in seeds {
                ctx.check_cancel()?;
                if visited.contains_key(&s) || hidden.contains(&s) {
                    continue;
                }
                if !is_entity_visible(ctx, s, include_trashed)? {
                    if visited.len().saturating_add(hidden.len()) >= ctx.budgets.max_traversal_visited {
                        return Err(ElmdbError::new(
                            ErrorCode::ResourceLimit,
                            "traversal exceeded max_traversal_visited budget",
                        ));
                    }
                    ctx.charge_heap(16)?;
                    hidden.insert(s);
                    continue;
                }
                if visited.len().saturating_add(hidden.len()) >= ctx.budgets.max_traversal_visited {
                    return Err(ElmdbError::new(
                        ErrorCode::ResourceLimit,
                        "traversal exceeded max_traversal_visited budget",
                    ));
                }
                visited.insert(s, 0);
                ctx.charge_heap(32)?;
                queue.push_back((s, 0));
                if *min_hops == 0 {
                    results.push((s, 0.0));
                }
            }
            while let Some((u, depth)) = queue.pop_front() {
                ctx.check_cancel()?;
                if depth >= *max_hops {
                    continue;
                }
                ctx.recorder.record_edge_adj(u, rel_kinds, *dir);
                let (nexts, nexts_charged) = collect_unique_neighbors_budgeted(ctx, u, rel_kinds, *dir)?;
                ctx.heap_used = ctx.heap_used.saturating_sub(nexts_charged);
                for v in nexts {
                    if visited.contains_key(&v) || hidden.contains(&v) {
                        continue;
                    }
                    if visited.len().saturating_add(hidden.len()) >= ctx.budgets.max_traversal_visited {
                        return Err(ElmdbError::new(
                            ErrorCode::ResourceLimit,
                            "traversal exceeded max_traversal_visited budget",
                        ));
                    }
                    if !is_entity_visible(ctx, v, include_trashed)? {
                        ctx.charge_heap(16)?;
                        hidden.insert(v);
                        continue;
                    }
                    let nd = depth + 1;
                    visited.insert(v, nd);
                    ctx.charge_heap(32)?;
                    if nd >= *min_hops {
                        results.push((v, nd as f64));
                    }
                    if nd < *max_hops {
                        queue.push_back((v, nd));
                    }
                }
            }
            Ok(StreamOp::from_vec(results))
        }
        TraverseSpec::ShortestPath { rel_kinds, dir, target, max_hops } => {
            if !is_entity_visible(ctx, *target, include_trashed)? {
                return Ok(StreamOp::empty());
            }

            // Bidirectional BFS when `!ctx.force_unoptimized` and `max_hops >= 2`: expands the
            // smaller frontier one full level at a time, preserving exact shortest-path length
            // and deterministic lexicographically smallest path tie-breaking!
            if !ctx.force_unoptimized && *max_hops >= 2 {
                return eval_shortest_path_bidir(ctx, seeds, rel_kinds, *dir, *target, *max_hops, include_trashed);
            }

            let mut parent: FxHashMap<EntityKey, Option<EntityKey>> = FxHashMap::default();
            let mut hidden: FxHashSet<EntityKey> = FxHashSet::default();
            let mut queue: VecDeque<(EntityKey, u32)> = VecDeque::new();
            for s in seeds {
                ctx.check_cancel()?;
                if parent.contains_key(&s) || hidden.contains(&s) {
                    continue;
                }
                if !is_entity_visible(ctx, s, include_trashed)? {
                    if parent.len().saturating_add(hidden.len()) >= ctx.budgets.max_traversal_visited {
                        return Err(ElmdbError::new(
                            ErrorCode::ResourceLimit,
                            "shortest-path exceeded max_traversal_visited budget",
                        ));
                    }
                    ctx.charge_heap(16)?;
                    hidden.insert(s);
                    continue;
                }
                if s == *target {
                    return Ok(StreamOp::from_vec(vec![(s, 0.0)]));
                }
                if parent.len().saturating_add(hidden.len()) >= ctx.budgets.max_traversal_visited {
                    return Err(ElmdbError::new(
                        ErrorCode::ResourceLimit,
                        "shortest-path exceeded max_traversal_visited budget",
                    ));
                }
                parent.insert(s, None);
                ctx.charge_heap(32)?;
                queue.push_back((s, 0));
            }
            let mut found = false;
            while let Some((u, depth)) = queue.pop_front() {
                ctx.check_cancel()?;
                if depth >= *max_hops {
                    continue;
                }
                ctx.recorder.record_edge_adj(u, rel_kinds, *dir);
                let (nexts, nexts_charged) = collect_unique_neighbors_budgeted(ctx, u, rel_kinds, *dir)?;
                ctx.heap_used = ctx.heap_used.saturating_sub(nexts_charged);
                for v in nexts {
                    if parent.contains_key(&v) || hidden.contains(&v) {
                        continue;
                    }
                    if parent.len().saturating_add(hidden.len()) >= ctx.budgets.max_traversal_visited {
                        return Err(ElmdbError::new(
                            ErrorCode::ResourceLimit,
                            "shortest-path exceeded max_traversal_visited budget",
                        ));
                    }
                    if !is_entity_visible(ctx, v, include_trashed)? {
                        ctx.charge_heap(16)?;
                        hidden.insert(v);
                        continue;
                    }
                    parent.insert(v, Some(u));
                    ctx.charge_heap(32)?;
                    if v == *target {
                        found = true;
                        break;
                    }
                    queue.push_back((v, depth + 1));
                }
                if found {
                    break;
                }
            }
            if !found {
                return Ok(StreamOp::empty());
            }
            let mut path = Vec::new();
            let mut cur = Some(*target);
            while let Some(k) = cur {
                path.push(k);
                cur = parent.get(&k).copied().flatten();
            }
            path.reverse();
            let out: Vec<(EntityKey, f64)> = path.into_iter().enumerate().map(|(i, k)| (k, i as f64)).collect();
            Ok(StreamOp::from_vec(out))
        }
    }
}

pub(super) fn eval_shortest_path_bidir<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    seeds: Vec<EntityKey>,
    rel_kinds: &[RelKindId],
    dir: EdgeDir,
    target: EntityKey,
    max_hops: u32,
    include_trashed: bool,
) -> Result<StreamOp> {
    ctx.explain.pushed_filters.push("BidirShortestPath".to_string());
    let rev_dir = match dir {
        EdgeDir::Out => EdgeDir::In,
        EdgeDir::In => EdgeDir::Out,
        EdgeDir::Both => EdgeDir::Both,
    };

    let mut hidden: FxHashSet<EntityKey> = FxHashSet::default();
    let mut fwd_dist: FxHashMap<EntityKey, u32> = FxHashMap::default();
    // FIFO discovery from ordered seeds and sorted neighbors ranks each
    // level by its lexicographically least prefix. One parent per vertex suffices.
    let mut fwd_parent = FxHashMap::default();
    let mut rank = FxHashMap::default();
    let mut fwd_frontier: Vec<EntityKey> = Vec::new();
    for s in seeds {
        ctx.check_cancel()?;
        if fwd_dist.contains_key(&s) || hidden.contains(&s) {
            continue;
        }
        if !is_entity_visible(ctx, s, include_trashed)? {
            if fwd_dist.len().saturating_add(hidden.len()) >= ctx.budgets.max_traversal_visited {
                return Err(ElmdbError::new(
                    ErrorCode::ResourceLimit,
                    "shortest-path exceeded max_traversal_visited budget",
                ));
            }
            ctx.charge_heap(16)?;
            hidden.insert(s);
            continue;
        }
        if s == target {
            return Ok(StreamOp::from_vec(vec![(s, 0.0)]));
        }
        if fwd_dist.len().saturating_add(hidden.len()) >= ctx.budgets.max_traversal_visited {
            return Err(ElmdbError::new(
                ErrorCode::ResourceLimit,
                "shortest-path exceeded max_traversal_visited budget",
            ));
        }
        fwd_dist.insert(s, 0);
        ctx.charge_heap(32)?;
        rank.insert(s, fwd_frontier.len());
        fwd_frontier.push(s);
    }
    if fwd_frontier.is_empty() {
        return Ok(StreamOp::empty());
    }

    let mut bwd_dist: FxHashMap<EntityKey, u32> = FxHashMap::default();
    let mut bwd_succ: FxHashMap<EntityKey, EntityKey> = FxHashMap::default();
    bwd_dist.insert(target, 0);
    ctx.charge_heap(32)?;
    let mut bwd_frontier: Vec<EntityKey> = vec![target];

    let mut d_fwd = 0u32;
    let mut d_bwd = 0u32;

    while !fwd_frontier.is_empty() && !bwd_frontier.is_empty() && d_fwd.saturating_add(d_bwd) < max_hops {
        // mutant-skip: replace <= with > in eval_shortest_path_bidir
        // Frontier-size balancing heuristic; expanding either frontier one full level at a time returns the identical shortest path.
        let expand_fwd = fwd_frontier.len() <= bwd_frontier.len();
        let mut next_frontier = Vec::new();
        // Equal-length paths compare first by prefix rank, then by
        // the first vertex of their suffix. Its remaining suffix is unique.
        let mut meeting = None;

        if expand_fwd {
            let next_d = d_fwd + 1;
            for u in std::mem::take(&mut fwd_frontier) {
                ctx.check_cancel()?;
                ctx.recorder.record_edge_adj(u, rel_kinds, dir);
                let (nexts, nexts_charged) = collect_unique_neighbors_budgeted(ctx, u, rel_kinds, dir)?;
                ctx.heap_used = ctx.heap_used.saturating_sub(nexts_charged);
                for v in nexts {
                    if bwd_dist.get(&v) == Some(&d_bwd) {
                        let candidate = (rank[&u], v, u);
                        if meeting.is_none_or(|best| candidate < best) {
                            meeting = Some(candidate);
                        }
                        continue;
                    }
                    if fwd_dist.contains_key(&v) || hidden.contains(&v) {
                        continue;
                    }
                    let total_vis = fwd_dist.len().saturating_add(bwd_dist.len()).saturating_add(hidden.len());
                    if total_vis >= ctx.budgets.max_traversal_visited {
                        return Err(ElmdbError::new(
                            ErrorCode::ResourceLimit,
                            "shortest-path exceeded max_traversal_visited budget",
                        ));
                    }
                    if !is_entity_visible(ctx, v, include_trashed)? {
                        ctx.charge_heap(16)?;
                        hidden.insert(v);
                        continue;
                    }
                    fwd_dist.insert(v, next_d);
                    fwd_parent.insert(v, u);
                    rank.insert(v, next_frontier.len());
                    ctx.charge_heap(64)?;
                    next_frontier.push(v);
                }
            }
            d_fwd = next_d;
            fwd_frontier = next_frontier;
        } else {
            let next_d = d_bwd + 1;
            for u in std::mem::take(&mut bwd_frontier) {
                ctx.check_cancel()?;
                ctx.recorder.record_edge_adj(u, rel_kinds, rev_dir);
                let (nexts, nexts_charged) = collect_unique_neighbors_budgeted(ctx, u, rel_kinds, rev_dir)?;
                ctx.heap_used = ctx.heap_used.saturating_sub(nexts_charged);
                for v in nexts {
                    if fwd_dist.get(&v) == Some(&d_fwd) {
                        // In forward graph direction, edge is `v -> u`.
                        let candidate = (rank[&v], u, v);
                        if meeting.is_none_or(|best| candidate < best) {
                            meeting = Some(candidate);
                        }
                        continue;
                    }
                    if bwd_dist.get(&v) == Some(&next_d) {
                        // Reverse discovery order need not sort the forward suffix.
                        bwd_succ.entry(v).and_modify(|next| *next = (*next).min(u));
                        continue;
                    }
                    if bwd_dist.contains_key(&v) || hidden.contains(&v) {
                        continue;
                    }
                    let total_vis = fwd_dist.len().saturating_add(bwd_dist.len()).saturating_add(hidden.len());
                    if total_vis >= ctx.budgets.max_traversal_visited {
                        return Err(ElmdbError::new(
                            ErrorCode::ResourceLimit,
                            "shortest-path exceeded max_traversal_visited budget",
                        ));
                    }
                    if !is_entity_visible(ctx, v, include_trashed)? {
                        ctx.charge_heap(16)?;
                        hidden.insert(v);
                        continue;
                    }
                    bwd_dist.insert(v, next_d);
                    bwd_succ.insert(v, u);
                    ctx.charge_heap(40)?;
                    next_frontier.push(v);
                }
            }
            d_bwd = next_d;
            bwd_frontier = next_frontier;
        }

        if let Some((_, mut right, mut left)) = meeting {
            let mut path = vec![left];
            while let Some(&p) = fwd_parent.get(&left) {
                ctx.check_cancel()?;
                path.push(p);
                left = p;
            }
            path.reverse();
            path.push(right);
            while let Some(&next) = bwd_succ.get(&right) {
                ctx.check_cancel()?;
                path.push(next);
                right = next;
            }
            let out: Vec<(EntityKey, f64)> = path.into_iter().enumerate().map(|(i, k)| (k, i as f64)).collect();
            return Ok(StreamOp::from_vec(out));
        }
    }
    Ok(StreamOp::empty())
}
