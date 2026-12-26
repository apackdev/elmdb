use super::*;

/// Pull-based batched physical stream operator (L1-resident 256-key batches with `demand` clamping).
pub(super) struct TypeMergeLeg {
    pub(super) type_id: TypeId,
    pub(super) boundary: Option<EntityKey>,
    pub(super) pending: Vec<EntityKey>,
    pub(super) pending_pos: usize,
    pub(super) done: bool,
}

/// Direction and starting point of a stream that yields rows in entity-key order. The default is
/// every row, ascending.
#[derive(Clone, Copy, Default)]
pub(super) struct KeyOrder {
    pub(super) reverse: bool,
    pub(super) after: Option<EntityKey>,
}

pub(super) enum StreamOp {
    Vec(VecStreamOp),
    TypeScan {
        type_id: TypeId,
        include_trashed: bool,
        reverse: bool,
        boundary: Option<EntityKey>,
        pending: Vec<EntityKey>,
        pending_pos: usize,
        done: bool,
    },
    TypesMerge {
        legs: Vec<TypeMergeLeg>,
        include_trashed: bool,
        reverse: bool,
        last_emitted: Option<EntityKey>,
    },
    ExternalId(ExternalIdScan),
    OrderIndex {
        cursor: Box<order::OrderIndexChunkCursor>,
        tmp: Vec<(EntityKey, Option<String>)>,
    },
    AllEntities {
        include_trashed: bool,
        after_key: Option<EntityKey>,
        done: bool,
    },
    LiteralKeys {
        keys: Vec<EntityKey>,
        pos: usize,
    },
    ValueIndex {
        db: SubDbHandle,
        cursor: Box<ValueIndexChunkCursor>,
        tmp: Vec<(EntityKey, Option<String>)>,
        /// True when the backing `Value` index stores covering `INCLUDE` payloads (`!include.is_empty()`).
        is_covering: bool,
        /// Optional `(field_id, column_index, decode_hint)` for the order field when this stream
        /// directly drives an `OrderSlice`, so `compute_next_cursor` decodes the boundary value
        /// from the index key with zero primary-row reads without risking cross-field mismatch.
        order_col: Option<(FieldId, usize, Option<ValueDecodeHint>)>,
    },
    Filter {
        input: Box<StreamOp>,
        filter: RowFilter,
        include_trashed: bool,
        in_batch: Box<KeyBatch>,
        in_pos: usize,
    },
    Distinct {
        input: Box<StreamOp>,
        seen: FxHashSet<EntityKey>,
        in_batch: Box<KeyBatch>,
        in_pos: usize,
    },
    Limit {
        input: Box<StreamOp>,
        remaining: u64,
    },
}

pub(super) struct ExternalIdScan {
    pub(super) types: elmdb_engine::TypeMask,
    pub(super) include_trashed: bool,
    pub(super) reverse: bool,
    pub(super) boundary: Bound<String>,
    pub(super) skip: u64,
    pub(super) remaining: u64,
}

/// Slots and unconsumed IDs remain live until the batch iterator drops,
/// including a short final page. An ID leaves this reservation before it
/// becomes owned by the result map.
struct IdWindow<'a, 'ctx, R: KvRead> {
    ctx: &'a mut ExecCtx<'ctx, R>,
    reserved: usize,
}

impl<R: KvRead> IdWindow<'_, '_, R> {
    fn consume(&mut self, key: EntityKey, id: String, emit: bool) -> Result<()> {
        self.reserved -= id.len();
        self.ctx.heap_used -= id.len();
        if emit {
            self.ctx.record_resolved_ext_id(key, Some(id))?;
        }
        Ok(())
    }
}

impl<R: KvRead> Drop for IdWindow<'_, '_, R> {
    fn drop(&mut self) {
        self.ctx.heap_used -= self.reserved;
    }
}

impl ExternalIdScan {
    fn pull<R: KvRead>(&mut self, ctx: &mut ExecCtx<'_, R>, cap: usize, out: &mut KeyBatch) -> Result<bool> {
        // This map is global. Check type and visibility in a second, sorted
        // pass over each window. A storage scan cannot re-enter its snapshot.
        let cap = self.remaining.min(cap as u64) as usize;
        let mut want = cap.saturating_add(self.skip.min(BATCH_SIZE as u64) as usize).min(BATCH_SIZE);
        while (out.len as usize) < cap {
            ctx.check_cancel()?;
            let bound = self.boundary.as_ref().map(String::as_bytes);
            let (start, end) = if self.reverse { (Bound::Unbounded, bound) } else { (bound, Bound::Unbounded) };
            type Candidate = (EntityKey, String, bool);
            let mut candidates = Vec::<Candidate>::new();
            let before = ctx.heap_used;
            let mut budget = ScanBudget::new(&mut ctx.heap_used, ctx.budgets.max_heap_bytes, ctx.budgets.cancel);
            let stop = ctx.txn.scan_bounded_with(
                ctx.dbs.ext_id,
                start,
                end,
                self.reverse,
                want,
                |id, value| -> Result<_> {
                    let key = EntityKey(u64::from_le_bytes(
                        value
                            .try_into()
                            .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid ext_id posting"))?,
                    ));
                    let id = std::str::from_utf8(id)
                        .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid external ID"))?;
                    if candidates.is_empty() {
                        budget.charge(want * size_of::<Candidate>())?;
                        candidates.reserve_exact(want);
                    }
                    budget.charge(id.len())?;
                    candidates.push((key, id.to_owned(), true));
                    Ok(std::ops::ControlFlow::<()>::Continue(()))
                },
            )?;
            let mut exhausted = matches!(stop, elmdb_storage::BoundedScanStop::Exhausted(_));
            ctx.explain.rows_scanned += candidates.len() as u64;

            let reserved = budget.used() - before;
            if let Bound::Included(previous) | Bound::Excluded(previous) =
                std::mem::replace(&mut self.boundary, Bound::Unbounded)
            {
                budget.release(previous.len());
            }
            let check_header = !self.types.is_all() || !self.include_trashed;
            if check_header && !candidates.is_empty() {
                let sort_bytes = candidates.len() * (size_of::<usize>() + size_of::<[u8; 8]>());
                budget.with_scratch(sort_bytes, |_| {
                    let mut order: Vec<_> = (0..candidates.len()).collect();
                    order.sort_unstable_by_key(|&i| candidates[i].0);
                    let keys: Vec<_> = order.iter().map(|&i| candidates[i].0.to_ne_bytes()).collect();
                    ctx.txn.get_many_with(ctx.dbs.entities, &keys, |idx, raw| -> Result<()> {
                        let raw = raw.ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "missing ext_id entity"))?;
                        let (header, _) = decode_row_header_ref(raw)?;
                        candidates[order[idx]].2 =
                            self.types.contains(header.type_id) && (self.include_trashed || !header.is_trashed());
                        Ok(())
                    })
                })?;
            }
            let mut window = IdWindow { ctx, reserved };
            let count = candidates.len();
            for (i, (key, id, visible)) in candidates.into_iter().enumerate() {
                let emit = visible && self.skip == 0;
                if emit {
                    self.remaining -= 1;
                }
                let fills_batch = emit && out.len as usize + 1 == cap;
                if fills_batch || i + 1 == count {
                    // A refill can reach the physical end beyond our last
                    // emitted key. Resume there only if another pull is due.
                    exhausted &= i + 1 == count;
                    if !exhausted && self.remaining > 0 {
                        window.ctx.charge_heap(id.len())?;
                        self.boundary = Bound::Excluded(id.clone());
                    }
                }
                window.consume(key, id, emit)?;
                if emit {
                    out.push(key, 0.0);
                    if fills_batch {
                        break;
                    }
                } else if visible {
                    self.skip -= 1;
                }
            }
            if exhausted {
                self.remaining = 0;
                break;
            }
            // Sparse types should not devolve into one seek per rejected key.
            want = (want * 2).min(BATCH_SIZE);
        }
        if out.is_empty() {
            return Ok(false);
        }
        ctx.explain.batches_pulled += 1;
        Ok(true)
    }
}

impl StreamOp {
    pub(super) fn from_vec(items: Vec<(EntityKey, f64)>) -> Self {
        Self::Vec(VecStreamOp::new(items))
    }

    pub(super) fn empty() -> Self {
        Self::from_vec(Vec::new())
    }

    pub(super) fn filter(self, expr: FilterExpr, include_trashed: bool) -> Self {
        Self::Filter {
            input: Box::new(self),
            filter: RowFilter::new(expr),
            include_trashed,
            in_batch: Box::default(),
            in_pos: 0,
        }
    }

    pub(super) fn with_limit(self, limit: Option<u64>) -> Self {
        match limit {
            Some(remaining) => Self::Limit { input: Box::new(self), remaining },
            None => self,
        }
    }

    /// Drop the first `skip` rows, one batch at a time.
    pub(super) fn skip<R: KvRead>(mut self, ctx: &mut ExecCtx<'_, R>, mut skip: u64) -> Result<Self> {
        let mut batch = KeyBatch::default();
        while skip != 0 {
            if !self.next_batch(ctx, skip.min(BATCH_SIZE as u64) as u16, &mut batch)? {
                return Ok(Self::empty());
            }
            skip -= u64::from(batch.len);
        }
        Ok(self)
    }

    /// Replaces `out` with the next rows, `demand` of them at most, and returns whether there are any.
    pub(super) fn next_batch<R: KvRead>(
        &mut self,
        ctx: &mut ExecCtx<'_, R>,
        demand: u16,
        out: &mut KeyBatch,
    ) -> Result<bool> {
        ctx.check_cancel()?;
        out.clear();
        let cap = (demand as usize).clamp(1, BATCH_SIZE);
        match self {
            Self::Vec(v) => v.next_batch(ctx, demand, out),
            Self::TypeScan { type_id, include_trashed, reverse, boundary, pending, pending_pos, done } => {
                while (out.len as usize) < cap {
                    if *pending_pos < pending.len() {
                        let ek = pending[*pending_pos];
                        *pending_pos += 1;
                        ctx.check_cancel()?;
                        if ctx.force_unoptimized && !*include_trashed {
                            let Some((_, is_trashed)) = ctx.read_header_meta(ek)? else {
                                continue;
                            };
                            if is_trashed {
                                continue;
                            }
                        }
                        out.push(ek, 0.0);
                        continue;
                    }
                    if *done {
                        break;
                    }
                    ctx.check_cancel()?;
                    let keys = if *include_trashed || ctx.force_unoptimized {
                        scan_all_type_keys_directed(ctx.txn, &ctx.dbs, *type_id, *boundary, *reverse, cap)?
                    } else {
                        scan_live_type_keys_directed(ctx.txn, &ctx.dbs, *type_id, *boundary, *reverse, cap)?
                    };
                    if keys.is_empty() {
                        *done = true;
                        break;
                    }
                    // mutant-skip: replace < with > in StreamOp::next_batch
                    // Short-circuit optimization: without it, the next call sees an empty scan and sets `*done = true` identically.
                    if keys.len() < cap {
                        *done = true;
                    }
                    *boundary = keys.last().copied();
                    *pending = keys;
                    *pending_pos = 0;
                }
                if out.is_empty() {
                    Ok(false)
                } else {
                    ctx.explain.batches_pulled += 1;
                    Ok(true)
                }
            }
            Self::TypesMerge { legs, include_trashed, reverse, last_emitted } => {
                while (out.len as usize) < cap {
                    let mut best: Option<(usize, EntityKey)> = None;
                    for (idx, leg) in legs.iter_mut().enumerate() {
                        loop {
                            while leg.pending_pos < leg.pending.len() {
                                let ek = leg.pending[leg.pending_pos];
                                if ctx.force_unoptimized && !*include_trashed {
                                    ctx.check_cancel()?;
                                    if !matches!(ctx.read_header_meta(ek)?, Some((_, false))) {
                                        leg.pending_pos += 1;
                                        continue;
                                    }
                                }
                                break;
                            }
                            if leg.pending_pos < leg.pending.len() || leg.done {
                                break;
                            }
                            ctx.check_cancel()?;
                            let keys = if *include_trashed || ctx.force_unoptimized {
                                scan_all_type_keys_directed(
                                    ctx.txn,
                                    &ctx.dbs,
                                    leg.type_id,
                                    leg.boundary,
                                    *reverse,
                                    cap,
                                )?
                            } else {
                                scan_live_type_keys_directed(
                                    ctx.txn,
                                    &ctx.dbs,
                                    leg.type_id,
                                    leg.boundary,
                                    *reverse,
                                    cap,
                                )?
                            };
                            if keys.is_empty() {
                                leg.done = true;
                                break;
                            }
                            // mutant-skip: replace < with > in StreamOp::next_batch
                            // Short-circuit optimization: without it, the next call sees an empty scan and sets `leg.done = true` identically.
                            if keys.len() < cap {
                                leg.done = true;
                            }
                            leg.boundary = keys.last().copied();
                            leg.pending = keys;
                            leg.pending_pos = 0;
                        }
                        if leg.pending_pos < leg.pending.len() {
                            let ek = leg.pending[leg.pending_pos];
                            let target = if *reverse { std::cmp::Ordering::Greater } else { std::cmp::Ordering::Less };
                            let better = best.is_none_or(|(_, b)| ek.cmp(&b) == target);
                            if better {
                                best = Some((idx, ek));
                            }
                        }
                    }
                    let Some((best_idx, ek)) = best else {
                        break;
                    };
                    legs[best_idx].pending_pos += 1;
                    if *last_emitted != Some(ek) {
                        *last_emitted = Some(ek);
                        out.push(ek, 0.0);
                    }
                }
                if out.is_empty() {
                    Ok(false)
                } else {
                    ctx.explain.batches_pulled += 1;
                    Ok(true)
                }
            }
            Self::ExternalId(scan) => scan.pull(ctx, cap, out),
            Self::OrderIndex { cursor, tmp } => {
                tmp.clear();
                let n = cursor.next_chunk(ctx.txn, &ctx.dbs, cap, tmp)?;
                if n == 0 {
                    return Ok(false);
                }
                for (ek, ext_id) in tmp.drain(..) {
                    ctx.record_resolved_ext_id(ek, ext_id)?;
                    out.push(ek, 0.0);
                }
                ctx.explain.batches_pulled += 1;
                Ok(true)
            }
            Self::LiteralKeys { keys, pos } => {
                let empty_mask = FieldMask::empty();
                loop {
                    let rem = cap - (out.len as usize);
                    let tail = &keys[*pos..];
                    let win_len = rem.min(tail.len()).min(BATCH_SIZE);
                    if win_len == 0 {
                        break;
                    }
                    ctx.check_cancel()?;
                    let window = &tail[..win_len];

                    let mut fetch_eks: Vec<EntityKey> =
                        window.iter().copied().filter(|ek| !ctx.raw_row_cache.contains_key(ek)).collect();
                    fetch_eks.sort_unstable();
                    fetch_eks.dedup();

                    let mut present_in_window: FxHashSet<EntityKey> = FxHashSet::default();
                    let ne_keys: Vec<[u8; 8]> = fetch_eks.iter().map(|ek| ek.to_ne_bytes()).collect();
                    ctx.txn.get_many_with(ctx.dbs.entities, &ne_keys, |idx, opt_raw| -> Result<()> {
                        if let Some(raw) = opt_raw {
                            let ek = fetch_eks[idx];
                            present_in_window.insert(ek);
                            ctx.cache_raw_row(ek, std::borrow::Cow::Borrowed(raw));
                        }
                        Ok(())
                    })?;

                    if !ctx.cache_raw_rows {
                        // Rows kept for a later step count when it uses them.
                        ctx.explain.rows_scanned += present_in_window.len() as u64;
                    }
                    for &ek in window {
                        *pos += 1;
                        // Record existence dependency even when absent so creating/destroying `ek` invalidates watches!
                        ctx.recorder.record_point_entity(ek, &empty_mask);
                        let exists = present_in_window.contains(&ek) || ctx.raw_row_cache.contains_key(&ek);
                        if exists {
                            ctx.charge_heap(size_of::<f64>())?;
                            out.push(ek, 0.0);
                        }
                    }
                }
                if out.is_empty() {
                    Ok(false)
                } else {
                    ctx.explain.batches_pulled += 1;
                    Ok(true)
                }
            }
            Self::AllEntities { include_trashed, after_key, done } => {
                if *done {
                    return Ok(false);
                }
                let mut cur = ctx.txn.cursor(ctx.dbs.entities)?;
                let mut step = match after_key {
                    None => cur.first()?,
                    Some(prev) => {
                        let start = prev.0.checked_add(1);
                        match start {
                            Some(next_id) => cur.seek_ge(&EntityKey(next_id).to_ne_bytes())?,
                            None => None,
                        }
                    }
                };
                while let Some((k, v)) = step {
                    ctx.check_cancel()?;
                    if k.len() == 8 {
                        let ek = EntityKey::from_ne_bytes(k.as_ref().try_into().expect("8"));
                        *after_key = Some(ek);
                        let visible = if *include_trashed {
                            true
                        } else {
                            ctx.explain.rows_scanned += 1;
                            let (hdr, _) = decode_row_header_ref(&v)?;
                            !hdr.is_trashed()
                        };
                        if visible {
                            out.push(ek, 0.0);
                            if (out.len as usize) >= cap {
                                ctx.explain.batches_pulled += 1;
                                return Ok(true);
                            }
                        }
                    }
                    step = cur.next()?;
                }
                *done = true;
                if out.is_empty() {
                    Ok(false)
                } else {
                    ctx.explain.batches_pulled += 1;
                    Ok(true)
                }
            }
            Self::ValueIndex { db, cursor, tmp, is_covering, order_col } => {
                tmp.clear();
                let n = cursor.visit_budgeted(
                    ctx.txn,
                    *db,
                    cap,
                    ctx.budgets.cut_scan(&mut ctx.heap_used, ctx.meta_cache),
                    |ek, _, raw, _| {
                        if ctx.ext_ids.is_left() {
                            tmp.push((ek, value::decode_ext_id_from_main_value(raw, *is_covering)?));
                        } else {
                            out.push(ek, 0.0);
                        }
                        Ok(())
                    },
                )?;
                if n == 0 {
                    return Ok(false);
                }
                for (ek, ext_id) in tmp.drain(..) {
                    ctx.record_resolved_ext_id(ek, ext_id)?;
                    out.push(ek, 0.0);
                }
                if let Some((field_id, col_idx, hint)) = *order_col
                    && let Some((last_ek, payload)) = cursor.last_entry()
                    && let Some(val) = value::decode_compound_column_for_cursor(payload, col_idx, hint)?
                {
                    ctx.retain_boundary(last_ek, field_id, std::borrow::Cow::Owned(val))?;
                }
                ctx.explain.batches_pulled += 1;
                Ok(true)
            }
            Self::Filter { input, filter, include_trashed, in_batch, in_pos } => {
                // Scale initial upstream pull to downstream demand (`cap`) and double up to
                // `BATCH_SIZE` only when refills are needed — avoids pulling 256 index keys to
                // answer `LIMIT 10` when the filter passes most rows.
                let mut pull = cap.clamp(16, BATCH_SIZE) as u16;
                while (out.len as usize) < cap {
                    if *in_pos >= in_batch.len as usize {
                        if !input.next_batch(ctx, pull, in_batch)? {
                            break;
                        }
                        *in_pos = 0;
                        pull = pull.saturating_mul(2).min(BATCH_SIZE as u16);
                    }
                    let ek = in_batch.keys[*in_pos];
                    let sc = in_batch.scores[*in_pos];
                    *in_pos += 1;
                    ctx.check_cancel()?;
                    if eval_predicate(ctx, ek, filter, *include_trashed)? {
                        out.push(ek, sc);
                    }
                }
                if out.is_empty() {
                    Ok(false)
                } else {
                    ctx.explain.batches_pulled += 1;
                    Ok(true)
                }
            }
            Self::Distinct { input, seen, in_batch, in_pos } => {
                while (out.len as usize) < cap {
                    if *in_pos >= in_batch.len as usize {
                        if !input.next_batch(ctx, BATCH_SIZE as u16, in_batch)? {
                            break;
                        }
                        *in_pos = 0;
                    }
                    let ek = in_batch.keys[*in_pos];
                    let sc = in_batch.scores[*in_pos];
                    *in_pos += 1;
                    if seen.insert(ek) {
                        ctx.charge_heap(24)?;
                        out.push(ek, sc);
                    }
                }
                if out.is_empty() {
                    Ok(false)
                } else {
                    ctx.explain.batches_pulled += 1;
                    Ok(true)
                }
            }
            Self::Limit { input, remaining } => {
                if *remaining == 0 {
                    return Ok(false);
                }
                let eff_demand = (cap as u64).min(*remaining) as u16;
                if !input.next_batch(ctx, eff_demand, out)? {
                    return Ok(false);
                }
                *remaining = remaining.saturating_sub(out.len as u64);
                Ok(true)
            }
        }
    }
}

pub(super) struct VecStreamOp {
    items: Vec<(EntityKey, f64)>,
    pos: usize,
}

impl VecStreamOp {
    pub(super) fn new(items: Vec<(EntityKey, f64)>) -> Self {
        Self { items, pos: 0 }
    }

    pub(super) fn next_batch<R: KvRead>(
        &mut self,
        ctx: &mut ExecCtx<'_, R>,
        demand: u16,
        out: &mut KeyBatch,
    ) -> Result<bool> {
        ctx.check_cancel()?;
        out.clear();
        let cap = (demand as usize).clamp(1, BATCH_SIZE);
        while self.pos < self.items.len() && (out.len as usize) < cap {
            let (k, s) = self.items[self.pos];
            self.pos += 1;
            out.push(k, s);
        }
        if out.is_empty() {
            Ok(false)
        } else {
            ctx.explain.batches_pulled += 1;
            Ok(true)
        }
    }
}

/// Returns whether the upstream query source explicitly opted into soft-trashed entities.
/// `LiteralKeys` (`query.ids([...])`) defaults to `false` for graph/link/traversal visibility so
/// `hops`, `shortestPath`, `hasLink`, `degrees`, `jaccard`, and `adamicAdar` never leak or
/// traverse through soft-trashed entities unless the caller opted in via `include_trashed: true`.
pub(super) fn source_includes_trashed(node: &LogicalNode) -> bool {
    match node {
        LogicalNode::Source(SourceSpec::Type { include_trashed, .. })
        | LogicalNode::Source(SourceSpec::Types { include_trashed, .. })
        | LogicalNode::Source(SourceSpec::AllEntities { include_trashed }) => *include_trashed,
        LogicalNode::Source(SourceSpec::LiteralKeys(_)) => false,
        LogicalNode::Filter { input, .. }
        | LogicalNode::Score { input, .. }
        | LogicalNode::Traverse { input, .. }
        | LogicalNode::GraphAnalyze { input, .. }
        | LogicalNode::Distinct { input }
        | LogicalNode::OrderSlice { input, .. }
        | LogicalNode::Terminal { input, .. } => source_includes_trashed(input),
    }
}

pub(super) fn collect_all_keys<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    mut stream: StreamOp,
    demand: u16,
) -> Result<Vec<EntityKey>> {
    let mut out = Vec::new();
    let mut batch = Box::<KeyBatch>::default();
    while stream.next_batch(ctx, demand, &mut batch)? {
        ctx.charge_heap((batch.len as usize).saturating_mul(8))?;
        out.extend_from_slice(&batch.keys[..batch.len as usize]);
    }
    Ok(out)
}

pub(super) fn collect_all_pairs<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    mut stream: StreamOp,
    demand: u16,
) -> Result<Vec<(EntityKey, f64)>> {
    let mut batch = KeyBatch::default();
    let mut out = Vec::new();
    while stream.next_batch(ctx, demand, &mut batch)? {
        ctx.charge_heap((batch.len as usize) * 16)?;
        for i in 0..batch.len as usize {
            out.push((batch.keys[i], batch.scores[i]));
        }
    }
    Ok(out)
}

/// Evaluates any stream-producing `LogicalNode` into a pull-based `StreamOp` with optional
/// `limit_hint` enabling Top-K, BMW, HNSW, reverse index order, and `demand=1` early stop pushdowns!
pub(super) fn eval_stream<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    node: &LogicalNode,
    limit_hint: Option<u64>,
) -> Result<StreamOp> {
    ctx.check_cancel()?;
    match node {
        LogicalNode::Source(src) => eval_source(ctx, src, KeyOrder::default(), limit_hint),
        LogicalNode::Filter { input, expr } => eval_filter(ctx, input, expr, None, limit_hint),
        LogicalNode::Score { input, spec } => eval_score(ctx, input, spec, limit_hint),
        LogicalNode::Traverse { input, spec } => eval_traverse(ctx, input, spec),
        LogicalNode::Distinct { input } => {
            let stream = eval_stream(ctx, input, None)?;
            let op = StreamOp::Distinct {
                input: Box::new(stream),
                seen: FxHashSet::default(),
                in_batch: Box::default(),
                in_pos: 0,
            };
            Ok(op.with_limit(limit_hint))
        }
        LogicalNode::OrderSlice { input, order, after, limit } => {
            // Exists needs only the first match even if an ordered page is larger.
            let take = limit.map(|k| k.min(limit_hint.unwrap_or(k)));
            eval_order_slice(ctx, input, order, after.as_ref(), take)
        }
        LogicalNode::GraphAnalyze { .. } | LogicalNode::Terminal { .. } => {
            Err(ElmdbError::new(ErrorCode::InvalidArgument, "unexpected terminal/graph node inside stream"))
        }
    }
}

pub(super) fn eval_source<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    src: &SourceSpec,
    order: KeyOrder,
    limit_hint: Option<u64>,
) -> Result<StreamOp> {
    if limit_hint == Some(0) {
        return Ok(StreamOp::empty());
    }
    ctx.starts_at(if matches!(src, SourceSpec::LiteralKeys(_)) { "Ids" } else { "PrimaryScan" });
    match src {
        SourceSpec::Type { type_id, include_trashed } => {
            ctx.recorder.record_type_scan(*type_id);
            let op = StreamOp::TypeScan {
                type_id: *type_id,
                include_trashed: *include_trashed,
                reverse: order.reverse,
                boundary: order.after,
                pending: Vec::new(),
                pending_pos: 0,
                done: false,
            };
            Ok(op.with_limit(limit_hint))
        }
        SourceSpec::Types { type_ids, include_trashed } => {
            let mut uniq_types: Vec<TypeId> = type_ids.clone();
            uniq_types.sort_unstable();
            uniq_types.dedup();
            let mut legs = Vec::with_capacity(uniq_types.len());
            for tid in uniq_types {
                ctx.recorder.record_type_scan(tid);
                legs.push(TypeMergeLeg {
                    type_id: tid,
                    boundary: order.after,
                    pending: Vec::new(),
                    pending_pos: 0,
                    done: false,
                });
            }
            let op = StreamOp::TypesMerge {
                legs,
                include_trashed: *include_trashed,
                reverse: order.reverse,
                last_emitted: None,
            };
            Ok(op.with_limit(limit_hint))
        }
        SourceSpec::AllEntities { include_trashed } => {
            ctx.recorder.record_all_entities();
            debug_assert!(!order.reverse, "the entity table is only read in ascending order");
            let op = StreamOp::AllEntities { include_trashed: *include_trashed, after_key: order.after, done: false };
            Ok(op.with_limit(limit_hint))
        }
        SourceSpec::LiteralKeys(keys) => {
            // Reserve all keys before cloning, including those a limit may never pull.
            ctx.charge_heap(keys.len().saturating_mul(size_of::<EntityKey>()))?;
            let op = StreamOp::LiteralKeys { keys: keys.clone(), pos: 0 };
            Ok(op.with_limit(limit_hint))
        }
    }
}
