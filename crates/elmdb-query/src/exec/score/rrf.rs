//! Progressive reciprocal rank fusion with a fixed heap budget.

use super::*;

// Each active RRF leg owns its current window and the small set of point
// lookups made outside that window. Both are sorted by key for a linear
// merge with the candidate set. A missing rank contributes zero.
struct RrfLeg<'a> {
    spec: &'a ScoreSpec,
    weight: f64,
    hits: Vec<(EntityKey, f64)>,
    points: Vec<(EntityKey, f64)>,
    exhausted: bool,
}

impl RrfLeg<'_> {
    fn widen<R: KvRead>(
        &mut self,
        ctx: &mut ExecCtx<'_, R>,
        input: &LogicalNode,
        candidates: Option<&FxHashSet<EntityKey>>,
        window: usize,
        k: f64,
    ) -> Result<()> {
        if self.exhausted {
            return Ok(());
        }
        let hint = score_leg_uses_limit_hint(self.spec, candidates.is_some()).then_some(window as u64);
        ctx.heap_used -= self.hits.capacity() * size_of::<(EntityKey, f64)>();
        self.hits = Vec::new();
        let before = ctx.heap_used.saturating_sub(ctx_retained_cache_bytes(ctx));
        let mut hits = eval_score_signal(ctx, input, self.spec, candidates, hint)?;
        // Transfer the leg's transient charges to its actual retained
        // allocation, leaving newly cached row and ID payloads charged.
        let after = ctx.heap_used.saturating_sub(ctx_retained_cache_bytes(ctx));
        ctx.heap_used -= after.saturating_sub(before);
        ctx.charge_heap(hits.capacity().saturating_mul(size_of::<(EntityKey, f64)>()))?;
        self.exhausted = hint.is_none() || hits.len() < window;
        hits.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        for (rank, (_, score)) in hits.iter_mut().enumerate() {
            if rank.is_multiple_of(BATCH_SIZE) {
                ctx.check_cancel()?;
            }
            *score = self.weight / (k + rank as f64 + 1.0);
        }
        hits.sort_unstable_by_key(|&(key, _)| key);
        self.hits = hits;
        Ok(())
    }

    /// Resolve all outstanding contenders in one batch or widen the window.
    fn resolve<R: KvRead>(
        &mut self,
        ctx: &mut ExecCtx<'_, R>,
        candidates: &[RrfCandidate],
        floor: f64,
        k: f64,
    ) -> Result<bool> {
        let ScoreSpec::RankIndex { index_id } = self.spec else { return Ok(false) };
        if self.exhausted {
            return Ok(false);
        }
        let mut keys = [EntityKey(0); rank::ORDINAL_BATCH];
        let mut len = 0;
        for (i, candidate) in candidates.iter().enumerate() {
            if i.is_multiple_of(BATCH_SIZE) {
                ctx.check_cancel()?;
            }
            if candidate.upper < floor
                || self.hits.binary_search_by_key(&candidate.key, |p| p.0).is_ok()
                || self.points.binary_search_by_key(&candidate.key, |p| p.0).is_ok()
            {
                continue;
            }
            let Some(slot) = keys.get_mut(len) else { return Ok(false) };
            *slot = candidate.key;
            len += 1;
        }
        if len == 0 {
            return Ok(false);
        }
        let Some(db) = ctx.open_index_ro(*index_id)? else { return Ok(false) };
        let mut found = [(EntityKey(0), 0.0); rank::ORDINAL_BATCH];
        let mut count = 0;
        let budget = ScanBudget::new(&mut ctx.heap_used, ctx.budgets.max_heap_bytes, ctx.budgets.cancel);
        rank::ordinal_ranks_budgeted(ctx.txn, db, &keys[..len], &budget, |key, rank| {
            found[count] = (key, rank.map_or(0.0, |r| self.weight / (k + r as f64 + 1.0)));
            count += 1;
        })?;
        if count == 0 {
            return Ok(false);
        }
        ctx.charge_heap(count * size_of::<(EntityKey, f64)>())?;
        self.points.reserve_exact(count);
        self.points.extend_from_slice(&found[..count]);
        self.points.sort_unstable_by_key(|p| p.0);
        Ok(true)
    }
}

struct RrfCandidate {
    key: EntityKey,
    known: f64,
    upper: f64,
}

impl RrfCandidate {
    fn best_first(a: &Self, b: &Self) -> Ordering {
        b.known.total_cmp(&a.known).then_with(|| a.key.cmp(&b.key))
    }
}

// Add both bounds in input order. Summing unknown contributions separately
// can round the upper bound below the exhaustive score and prune a winner.
fn bounds<R: KvRead>(
    ctx: &ExecCtx<'_, R>,
    legs: &[RrfLeg<'_>],
    candidates: &mut [RrfCandidate],
    k: f64,
    window: usize,
) -> Result<f64> {
    for candidate in candidates.iter_mut() {
        candidate.known = 0.0;
        candidate.upper = 0.0;
    }
    let mut unseen = 0.0;
    for leg in legs {
        let upper = if leg.exhausted { 0.0 } else { leg.weight / (k + window as f64 + 1.0) };
        unseen += upper;
        let mut hits = leg.hits.iter().copied().peekable();
        let mut points = leg.points.iter().copied().peekable();
        for (i, candidate) in candidates.iter_mut().enumerate() {
            if i.is_multiple_of(BATCH_SIZE) {
                ctx.check_cancel()?;
            }
            // Wider windows can cover an earlier point lookup. Always
            // advance both streams when their keys coincide.
            while points.next_if(|p| p.0 < candidate.key).is_some() {}
            let point = points.next_if(|p| p.0 == candidate.key);
            let hit = hits.next_if(|p| p.0 == candidate.key);
            if let Some((_, score)) = hit.or(point) {
                candidate.known += score;
                candidate.upper += score;
            } else {
                candidate.upper += upper;
            }
        }
    }
    Ok(unseen)
}

// With every leg exhausted, merge the sorted streams by key, then
// by leg number for exact summation order. Retain at most K winners.
fn exhausted<R: KvRead>(ctx: &mut ExecCtx<'_, R>, legs: &[RrfLeg<'_>], cap: usize) -> Result<Vec<(EntityKey, f64)>> {
    use std::cmp::Reverse;
    let frontier_bytes = legs.len().saturating_mul(size_of::<(EntityKey, usize, usize)>());
    let winner_bytes = cap.saturating_mul(size_of::<WorstFirstPair>());
    ctx.charge_heap(frontier_bytes)?;
    ctx.charge_heap(winner_bytes)?;
    let mut frontier = BinaryHeap::with_capacity(legs.len());
    for (i, leg) in legs.iter().enumerate() {
        if let Some(&(key, _)) = leg.hits.first() {
            frontier.push(Reverse((key, i, 0usize)));
        }
    }
    let mut winners = BinaryHeap::with_capacity(cap);
    while let Some(&Reverse((key, _, _))) = frontier.peek() {
        ctx.check_cancel()?;
        let mut score = 0.0;
        while let Some(&Reverse((next, i, pos))) = frontier.peek()
            && next == key
        {
            frontier.pop();
            score += legs[i].hits[pos].1;
            if let Some(&(key, _)) = legs[i].hits.get(pos + 1) {
                frontier.push(Reverse((key, i, pos + 1)));
            }
        }
        let item = WorstFirstPair(key, score);
        if winners.len() < cap {
            winners.push(item);
        } else if let Some(mut worst) = winners.peek_mut()
            && item < *worst
        {
            *worst = item;
        }
    }
    drop(frontier);
    ctx.heap_used -= frontier_bytes;
    ctx.charge_heap(winners.len().saturating_mul(size_of::<(EntityKey, f64)>()))?;
    let mut page = Vec::with_capacity(winners.len());
    page.extend(winners.into_sorted_vec().into_iter().map(|WorstFirstPair(key, score)| (key, score)));
    ctx.heap_used -= winner_bytes;
    checked_fusion(page)
}

/// Progressively widen index windows until the last exact winner strictly
/// dominates every unresolved candidate and every entirely unseen key.
pub(super) fn bounded<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    input: &LogicalNode,
    inputs: &[(ScoreSpec, f64)],
    allowed: Option<&FxHashSet<EntityKey>>,
    k: f64,
    limit: usize,
) -> Result<Vec<(EntityKey, f64)>> {
    let active = inputs.iter().filter(|(_, weight)| *weight > 0.0);
    if limit == 0 {
        for (spec, _) in active {
            eval_score_signal(ctx, input, spec, allowed, Some(0))?;
        }
        return Ok(Vec::new());
    }

    let count = active.clone().count();
    if count == 0 {
        return Ok(Vec::new());
    }
    let leg_bytes = count.saturating_mul(size_of::<RrfLeg<'_>>());
    ctx.charge_heap(leg_bytes)?;
    let mut legs = Vec::with_capacity(count);
    for (spec, weight) in active {
        legs.push(RrfLeg { spec, weight: *weight, hits: Vec::new(), points: Vec::new(), exhausted: false });
    }

    let mut window = if count == 1 { limit } else { limit.saturating_mul(16).max(BATCH_SIZE) };
    let page = loop {
        ctx.check_cancel()?;
        for leg in &mut legs {
            leg.widen(ctx, input, allowed, window, k)?;
        }
        let total: usize = legs.iter().map(|leg| leg.hits.len()).sum();
        if legs.iter().all(|leg| leg.exhausted) {
            break exhausted(ctx, &legs, limit.min(total))?;
        }
        let scratch = total.saturating_mul(size_of::<RrfCandidate>());
        ctx.charge_heap(scratch)?;
        let mut candidates = Vec::with_capacity(total);
        for leg in &legs {
            candidates.extend(leg.hits.iter().map(|&(key, _)| RrfCandidate { key, known: 0.0, upper: 0.0 }));
        }
        candidates.sort_unstable_by_key(|c| c.key);
        candidates.dedup_by_key(|c| c.key);

        let unseen = bounds(ctx, &legs, &mut candidates, k, window)?;
        // At least one leg filled a window of >= limit distinct hits.
        candidates.select_nth_unstable_by(limit - 1, RrfCandidate::best_first);
        let floor = candidates[limit - 1].known;
        if floor > unseen {
            let mut updated = false;
            for leg in &mut legs {
                updated |= leg.resolve(ctx, &candidates, floor, k)?;
            }
            if updated {
                candidates.sort_unstable_by_key(|c| c.key);
                bounds(ctx, &legs, &mut candidates, k, window)?;
                candidates.select_nth_unstable_by(limit - 1, RrfCandidate::best_first);
            }
            let kth = candidates[limit - 1].known;
            // Nonnegative additions are monotone. Equal endpoints prove the
            // exact rounded result, even when an unseen term rounds away.
            if candidates[..limit].iter().all(|c| c.known == c.upper)
                && candidates[limit..].iter().all(|c| kth > c.upper)
            {
                // Allocate just the page. Moving the entire candidate vector
                // into collect() can retain its large allocation.
                ctx.charge_heap(limit.saturating_mul(size_of::<(EntityKey, f64)>()))?;
                candidates[..limit].sort_unstable_by(RrfCandidate::best_first);
                let mut page = Vec::with_capacity(limit);
                page.extend(candidates[..limit].iter().map(|c| (c.key, c.known)));
                ctx.heap_used -= scratch;
                break checked_fusion(page)?;
            }
        }
        ctx.heap_used -= scratch;
        window = window.saturating_mul(2);
    };
    for leg in legs {
        ctx.heap_used -= (leg.hits.capacity() + leg.points.len()) * size_of::<(EntityKey, f64)>();
    }
    ctx.heap_used -= leg_bytes;
    Ok(page)
}
