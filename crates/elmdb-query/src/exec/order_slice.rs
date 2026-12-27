use super::*;

#[cfg(test)]
mod tests;

pub(super) fn validate_cursor_matches_order(order: &OrderSpec, after: Option<&Cursor>) -> Result<()> {
    let Some(cursor) = after else {
        return Ok(());
    };
    let ok = matches!(
        (order, cursor),
        (_, Cursor::Offset(_))
            | (OrderSpec::EntityKey(_), Cursor::EntityKey(_))
            | (OrderSpec::Score(_), Cursor::Score { .. })
            | (OrderSpec::Field { .. }, Cursor::Field { .. })
            | (OrderSpec::ExternalId(_), Cursor::Field { value: CanonicalValue::String(_), .. })
    );
    if !ok {
        return Err(ElmdbError::new(ErrorCode::InvalidArgument, "pagination cursor variant does not match OrderSpec"));
    }
    Ok(())
}

/// Bounded Top-K max-heap entry ordered in desired output order (`best < worst`) so `BinaryHeap::peek()`
/// always holds the worst retained candidate and `into_sorted_vec()` returns best-first!
pub(super) struct TopKKeyEntry {
    pub(super) key: EntityKey,
    pub(super) score: f64,
    pub(super) desc: bool,
}

impl PartialEq for TopKKeyEntry {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}
impl Eq for TopKKeyEntry {}
impl PartialOrd for TopKKeyEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for TopKKeyEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        if self.desc { other.key.cmp(&self.key) } else { self.key.cmp(&other.key) }
    }
}

pub(super) struct TopKScoreEntry {
    pub(super) key: EntityKey,
    pub(super) score: f64,
    pub(super) desc: bool,
}

impl PartialEq for TopKScoreEntry {
    fn eq(&self, other: &Self) -> bool {
        self.score.total_cmp(&other.score) == Ordering::Equal && self.key == other.key
    }
}
impl Eq for TopKScoreEntry {}
impl PartialOrd for TopKScoreEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for TopKScoreEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        if self.desc {
            other.score.total_cmp(&self.score).then_with(|| self.key.cmp(&other.key))
        } else {
            self.score.total_cmp(&other.score).then_with(|| self.key.cmp(&other.key))
        }
    }
}

pub(super) struct TopKFieldEntry {
    pub(super) key: EntityKey,
    pub(super) score: f64,
    pub(super) val: CanonicalValue,
    pub(super) desc: bool,
    pub(super) coll: Option<Arc<elmdb_projections::CachedCollator>>,
}

impl PartialEq for TopKFieldEntry {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for TopKFieldEntry {}
impl PartialOrd for TopKFieldEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
// Keyset seeks, heap selection and full sorts all order (value, physical
// key) lexicographically and reverse both components together.
fn ordered_pair(values: Ordering, a: EntityKey, b: EntityKey, desc: bool) -> Ordering {
    let pair = values.then_with(|| a.cmp(&b));
    if desc { pair.reverse() } else { pair }
}

fn field_order(
    a: (&CanonicalValue, EntityKey),
    b: (&CanonicalValue, EntityKey),
    collator: Option<&elmdb_projections::CachedCollator>,
    desc: bool,
) -> Ordering {
    ordered_pair(compare_with_collator(a.0, b.0, collator), a.1, b.1, desc)
}

/// Rows that a sort goes through before it looks whether the query is cancelled.
const SORT_RUN: usize = 256;

/// The positions `0..len` in the order of `compare`, equal ones ascending. A locale takes long enough to compare two texts
/// for a sort of many to keep a cancelled query going for seconds, so `check` can end it on the way.
fn sorted_positions(
    len: usize,
    compare: impl Fn(usize, usize) -> Ordering,
    check: impl Fn() -> Result<()>,
) -> Result<Vec<usize>> {
    let mut sorted: Vec<usize> = (0..len).collect();
    for run in sorted.chunks_mut(SORT_RUN) {
        check()?;
        run.sort_by(|&a, &b| compare(a, b));
    }
    let mut merged = Vec::with_capacity(len);
    let mut width = SORT_RUN;
    while width < len {
        merged.clear();
        for pair in sorted.chunks(2 * width) {
            check()?;
            let (mut left, mut right) = pair.split_at(width.min(pair.len()));
            // Rows that are in order already are not compared one by one.
            if let (Some(&last), Some(&first)) = (left.last(), right.first())
                && compare(last, first).is_gt()
            {
                while let (&[a, ref after_a @ ..], &[b, ref after_b @ ..]) = (left, right) {
                    if merged.len() % SORT_RUN == 0 {
                        check()?;
                    }
                    if compare(a, b).is_gt() {
                        merged.push(b);
                        right = after_b;
                    } else {
                        merged.push(a);
                        left = after_a;
                    }
                }
            }
            merged.extend_from_slice(left);
            merged.extend_from_slice(right);
        }
        std::mem::swap(&mut sorted, &mut merged);
        width *= 2;
    }
    Ok(sorted)
}

impl Ord for TopKFieldEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        field_order((&self.val, self.key), (&other.val, other.key), self.coll.as_deref(), self.desc)
    }
}

/// Every posting in this range satisfies the complete filter. A downstream
/// heap can consume it in index order, including for ranges and prefixes.
pub(super) struct FilterRange<'a> {
    idx: &'a IndexDef,
    db: SubDbHandle,
    start: Vec<u8>,
    end: Vec<u8>,
}

/// Runtime-bound ordering plan produced by [`bind_order_plan`]: resolves index handles,
/// encodes keyset cursor bytes once, verifies ICU collator stamps and aux-partition spillover,
/// and drives both physical execution and `explain.order_pushdown` from one single source of truth.
pub(super) enum BoundOrderPlan<'a> {
    Input {
        skip: u64,
    },
    ExternalIdOrder(ExternalIdScan),
    TypeKeyOrder {
        type_id: TypeId,
        include_trashed: bool,
        after_key: Option<EntityKey>,
        reverse: bool,
        offset: u64,
    },
    OrderIndex {
        idx: &'a IndexDef,
        db: SubDbHandle,
        collator: Arc<order::CachedCollator>,
        field: FieldId,
        reverse: bool,
        offset: u64,
        keyset_after: Option<order::OrderKeyset>,
    },
    ValueIndex {
        idx: &'a IndexDef,
        db: SubDbHandle,
        type_id: TypeId,
        field: FieldId,
        dir: OrderDir,
        offset: u64,
        keyset_after: Option<(CanonicalValue, EntityKey)>,
    },
    CompoundValueOrder {
        matched: CompoundIndexMatch,
        db: SubDbHandle,
        type_id: TypeId,
        field: FieldId,
        conjuncts: Vec<FilterExpr>,
        reverse: bool,
        offset: u64,
        keyset_after: Option<(CanonicalValue, EntityKey)>,
    },
    /// Try the order index first, with a bounded fallback to the filter index under skew.
    FilteredValueOrder {
        idx: &'a IndexDef,
        db: SubDbHandle,
        filter: FilterRange<'a>,
        expr: FilterExpr,
        reverse: bool,
        first_pull: usize,
        probe_limit: u64,
        bounds: Option<(Vec<u8>, Vec<u8>)>,
    },
    ScoreLimit {
        top_k_heap: bool,
    },
    TypesKeyOrder {
        type_ids: Vec<TypeId>,
        include_trashed: bool,
        after_key: Option<EntityKey>,
        reverse: bool,
    },
    FilteredKeyOrder {
        order: KeyOrder,
        skip: u64,
    },
    TopKHeap,
    FullSort,
}

impl BoundOrderPlan<'_> {
    pub(super) fn order_pushdown_name(&self) -> Option<String> {
        match self {
            Self::OrderIndex { idx, .. } | Self::ValueIndex { idx, .. } | Self::FilteredValueOrder { idx, .. } => {
                Some(idx.name.clone())
            }
            Self::CompoundValueOrder { matched, .. } => Some(matched.index_name.clone()),
            Self::ExternalIdOrder(_) => Some("ext_id".into()),
            Self::Input { .. }
            | Self::TypeKeyOrder { .. }
            | Self::TypesKeyOrder { .. }
            | Self::FilteredKeyOrder { .. }
            | Self::ScoreLimit { .. }
            | Self::TopKHeap
            | Self::FullSort => None,
        }
    }
}

/// Return the visibility mask for a global ID scan, or None for a local type scan and sort.
/// Bind against the current snapshot because a cached plan can outlive the type distribution.
fn external_id_scan_types<R: KvRead>(
    ctx: &ExecCtx<'_, R>,
    source: &SourceSpec,
    window: u64,
) -> Result<Option<(elmdb_engine::TypeMask, bool)>> {
    use elmdb_engine::TypeMask;
    let (ids, include_trashed) = match source {
        SourceSpec::Type { type_id, include_trashed } => (std::slice::from_ref(type_id), *include_trashed),
        SourceSpec::Types { type_ids, include_trashed } => (type_ids.as_slice(), *include_trashed),
        SourceSpec::AllEntities { include_trashed } => return Ok(Some((TypeMask::all(), *include_trashed))),
        SourceSpec::LiteralKeys(_) => return Ok(None),
    };

    // Cardinalities are estimates only. Reading them on a tracked watch or
    // lazy write unit would turn unrelated inserts into invalidations/conflicts.
    let mut matching = ctx.may_estimate().then_some(0u64);
    let mut types = TypeMask::empty();
    let mut legs = 0u128;
    for &id in ids {
        ctx.check_cancel()?;
        if types.contains(id) {
            continue;
        }
        types.insert(id);
        legs += 1;
        if let Some(n) = matching {
            matching = count_type_keys(ctx.txn, &ctx.dbs, id, include_trashed)?.map(|m| n.saturating_add(m));
        }
    }
    if let Some(n) = matching {
        if n == 0 {
            return Ok(None);
        }
        // A global scan expects total / n candidates per visible row. A local
        // scan compares the merge legs per row, then sorts the retained window.
        let total = ctx.txn.entries(ctx.dbs.ext_id)?;
        let wanted = window.min(n);
        let local = u128::from(n) * (legs + u128::from(wanted.max(1).ilog2()));
        if u128::from(total) * u128::from(wanted) > local.saturating_mul(u128::from(n)) {
            return Ok(None);
        }
    }
    Ok(Some((types, include_trashed)))
}

pub(super) fn bind_order_plan<'a, R: KvRead>(
    ctx: &mut ExecCtx<'a, R>,
    input: &LogicalNode,
    order: &OrderSpec,
    after: Option<&Cursor>,
    limit: Option<u64>,
    cap: usize,
) -> Result<BoundOrderPlan<'a>> {
    if ctx.force_unoptimized {
        return Ok(BoundOrderPlan::FullSort);
    }
    let offset = match after {
        Some(Cursor::Offset(o)) => *o,
        _ => 0,
    };
    let is_none_or_offset = after.is_none() || matches!(after, Some(Cursor::Offset(_)));
    let supports_field_after = is_none_or_offset || matches!(after, Some(Cursor::Field { .. }));
    let field_keyset = || match after {
        Some(Cursor::Field { value, key }) => Some((value.clone(), *key)),
        _ => None,
    };
    let fallback =
        if offset == 0 && cap <= TOP_K_HEAP_THRESHOLD { BoundOrderPlan::TopKHeap } else { BoundOrderPlan::FullSort };

    let chosen = if !ctx.order_plan_consumed
        && let Some(cached) = ctx.cached_strategy.and_then(|s| s.order_plan)
    {
        ctx.order_plan_consumed = true;
        cached
    } else {
        plan_order_slice(ctx.txn, &ctx.dbs, ctx.meta_cache, ctx.schema, ctx.collators, input, order, after, limit)?.0
    };

    match chosen {
        OrderPlan::Input => Ok(BoundOrderPlan::Input { skip: offset }),
        OrderPlan::ExternalIdOrder => {
            let (LogicalNode::Source(source), OrderSpec::ExternalId(dir)) = (input, order) else {
                return Ok(fallback);
            };
            let Some((types, include_trashed)) =
                external_id_scan_types(ctx, source, offset.saturating_add(cap as u64))?
            else {
                return Ok(fallback);
            };
            let reverse = *dir == OrderDir::Desc;
            let boundary = match after {
                Some(Cursor::Field { value: CanonicalValue::String(id), key }) => {
                    // The token orders by (ID, entity key). A destroyed and
                    // recreated ID can now sort on the far side of that pair.
                    ctx.charge_heap(id.len())?;
                    let current = elmdb_engine::lookup_ext_id_in_txn(ctx.txn, &ctx.dbs, id)?;
                    if current.is_some_and(|k| ordered_pair(Ordering::Equal, k, *key, reverse).is_gt()) {
                        Bound::Included(id.clone())
                    } else {
                        Bound::Excluded(id.clone())
                    }
                }
                None | Some(Cursor::Offset(_)) => Bound::Unbounded,
                _ => return Ok(fallback),
            };
            Ok(BoundOrderPlan::ExternalIdOrder(ExternalIdScan {
                types,
                include_trashed,
                boundary,
                reverse,
                skip: offset,
                remaining: limit.unwrap_or(u64::MAX),
            }))
        }
        OrderPlan::TypeKeyOrder => {
            if let LogicalNode::Source(SourceSpec::Type { type_id, include_trashed }) = input
                && let OrderSpec::EntityKey(dir) = order
                && (is_none_or_offset || matches!(after, Some(Cursor::EntityKey(_))))
                && !(*include_trashed && offset > 0)
            {
                let after_key = match after {
                    Some(Cursor::EntityKey(ck)) => Some(*ck),
                    _ => None,
                };
                return Ok(BoundOrderPlan::TypeKeyOrder {
                    type_id: *type_id,
                    include_trashed: *include_trashed,
                    after_key,
                    reverse: *dir == OrderDir::Desc,
                    offset,
                });
            }
            if let LogicalNode::Source(SourceSpec::Types { type_ids, include_trashed }) = input
                && let OrderSpec::EntityKey(dir) = order
                && (after.is_none() || matches!(after, Some(Cursor::EntityKey(_))))
            {
                let after_key = match after {
                    Some(Cursor::EntityKey(ck)) => Some(*ck),
                    _ => None,
                };
                return Ok(BoundOrderPlan::TypesKeyOrder {
                    type_ids: type_ids.clone(),
                    include_trashed: *include_trashed,
                    after_key,
                    reverse: *dir == OrderDir::Desc,
                });
            }
            Ok(fallback)
        }
        OrderPlan::FilteredKeyOrder => {
            if let LogicalNode::Filter { input, .. } = input
                && let LogicalNode::Source(source) = input.as_ref()
                && let OrderSpec::EntityKey(dir) = order
                && crate::optimizer::source_has_key_order(source, *dir)
            {
                let after = match after {
                    Some(Cursor::EntityKey(key)) => Some(*key),
                    _ => None,
                };
                let order = KeyOrder { reverse: *dir == OrderDir::Desc, after };
                return Ok(BoundOrderPlan::FilteredKeyOrder { order, skip: offset });
            }
            Ok(fallback)
        }
        OrderPlan::OrderIndex(idx_id) => {
            if supports_field_after
                && let LogicalNode::Source(SourceSpec::Type { type_id, include_trashed: false }) = input
                && let OrderSpec::Field { field, dir, locale: Some(loc) } = order
                && let Some(idx) = ctx.schema.index_by_id(idx_id)
                && idx.type_id == *type_id
                && matches!(&idx.kind, IndexKind::Order { field: f, locale: l, .. } if *f == *field && l == loc)
                && let Some(db) = ctx.open_index_ro(idx_id)?
            {
                let collator = ctx.collators.get_or_build(loc)?;
                if order::stamp_matches(ctx.txn, db, &collator)? {
                    let reverse = *dir == OrderDir::Desc;
                    let can_offset = if offset == 0 {
                        true
                    } else if !reverse {
                        order::count_missing_keys(ctx.txn, db)?.is_some()
                    } else {
                        order::count_order_keys(ctx.txn, db)?.is_some()
                    };
                    if can_offset {
                        let keyset_after =
                            field_keyset().map(|(value, after_key)| order::OrderKeyset { value, after_key });
                        return Ok(BoundOrderPlan::OrderIndex {
                            idx,
                            db,
                            collator,
                            field: *field,
                            reverse,
                            offset,
                            keyset_after,
                        });
                    }
                }
            }
            Ok(fallback)
        }
        OrderPlan::ValueIndex(idx_id) => {
            if supports_field_after
                && let LogicalNode::Source(SourceSpec::Type { type_id, include_trashed: false }) = input
                && let OrderSpec::Field { field, dir, locale: None } = order
                && let Some(idx) = ctx.schema.index_by_id(idx_id)
                && idx.type_id == *type_id
                && matches!(&idx.kind, IndexKind::Value { fields, .. } if fields.as_slice() == [*field])
                && let Some(db) = ctx.open_index_ro(idx_id)?
            {
                ctx.check_cancel()?;
                return Ok(BoundOrderPlan::ValueIndex {
                    idx,
                    db,
                    type_id: *type_id,
                    field: *field,
                    dir: *dir,
                    offset,
                    keyset_after: field_keyset(),
                });
            }
            Ok(fallback)
        }
        OrderPlan::CompoundValueOrder(idx_id) => {
            if supports_field_after
                && let LogicalNode::Filter { input: src, expr } = input
                && let LogicalNode::Source(SourceSpec::Type { type_id, include_trashed: false }) = src.as_ref()
                && let OrderSpec::Field { field, dir, locale: None } = order
                && let Some(def) = ctx.schema.index_by_id(idx_id)
                && def.type_id == *type_id
            {
                let mut conjuncts = Vec::new();
                flatten_and(expr, &mut conjuncts);
                if let Some((_, m)) = match_compound_value_index_def(def, &conjuncts, Some(*field))
                    && m.order_aligned
                    && (offset == 0 || m.covers_all_conjuncts_exact(conjuncts.len()))
                    && let Some(db) = ctx.open_index_ro(m.index_id)?
                {
                    return Ok(BoundOrderPlan::CompoundValueOrder {
                        matched: m,
                        db,
                        type_id: *type_id,
                        field: *field,
                        conjuncts,
                        reverse: *dir == OrderDir::Desc,
                        offset,
                        keyset_after: field_keyset(),
                    });
                }
            }
            Ok(fallback)
        }
        OrderPlan::ScoreLimit { top_k_heap } => {
            if is_no_after(after)
                && matches!(order, OrderSpec::Score(OrderDir::Desc))
                && matches!(input, LogicalNode::Score { .. })
            {
                Ok(BoundOrderPlan::ScoreLimit { top_k_heap: top_k_heap && cap <= TOP_K_HEAP_THRESHOLD })
            } else {
                Ok(fallback)
            }
        }
        OrderPlan::TopKHeap => {
            if let Some(plan) = try_bind_filtered_value_order(ctx, input, order, after, limit)? {
                return Ok(plan);
            }
            Ok(fallback)
        }
        OrderPlan::FullSort => Ok(BoundOrderPlan::FullSort),
    }
}

/// Uses backend-provided O(log N) range counts (`KvRead::count_in`, supported by Hardwood's
/// counted B-tree) to choose between scanning the filter index + Top-K heap versus scanning a
/// single-field `Value` index on the order field and filtering until `limit` rows match.
pub(super) fn try_bind_filtered_value_order<'a, R: KvRead>(
    ctx: &mut ExecCtx<'a, R>,
    input: &LogicalNode,
    order: &OrderSpec,
    after: Option<&Cursor>,
    limit: Option<u64>,
) -> Result<Option<BoundOrderPlan<'a>>> {
    if !ctx.may_estimate() || !(is_no_after(after) || matches!(after, Some(Cursor::Field { .. }))) {
        return Ok(None);
    }
    let Some(lim) = limit else {
        return Ok(None);
    };
    let LogicalNode::Filter { input: src, expr } = input else {
        return Ok(None);
    };
    let LogicalNode::Source(SourceSpec::Type { type_id, include_trashed: false }) = src.as_ref() else {
        return Ok(None);
    };
    let OrderSpec::Field { field, dir, locale: None } = order else {
        return Ok(None);
    };
    let reverse = *dir == OrderDir::Desc;

    let Some(order_idx) = ctx.find_ready_value_index(*type_id, *field)? else {
        return Ok(None);
    };
    // An index with additional columns orders ties by those columns before the entity key.
    if !matches!(&order_idx.kind, IndexKind::Value { fields, .. } if fields.len() == 1) {
        return Ok(None);
    }
    let Some(order_db) = ctx.open_index_ro(order_idx.id)? else {
        return Ok(None);
    };

    let Some(type_count) = count_type_keys(ctx.txn, &ctx.dbs, *type_id, false)? else {
        return Ok(None);
    };
    if type_count == 0 {
        return Ok(None);
    }

    ctx.check_cancel()?;
    let mut conjuncts = Vec::new();
    flatten_and(expr, &mut conjuncts);
    let Some(m) = ctx.find_best_compound_value_index(*type_id, &conjuncts, None)? else {
        return Ok(None);
    };
    if !m.covers_all_conjuncts_exact(conjuncts.len()) {
        return Ok(None);
    }
    let Some((f_start, f_end)) = m.byte_range else {
        return Ok(None);
    };
    let Some(filter_idx) = ctx.schema.index_by_id(m.index_id) else {
        return Ok(None);
    };
    let Some(filter_db) = ctx.open_index_ro(m.index_id)? else {
        return Ok(None);
    };

    let Some(filter_count) =
        ctx.txn.count_in(filter_db, Bound::Included(f_start.as_slice()), Bound::Excluded(f_end.as_slice()))?
    else {
        return Ok(None);
    };

    // For F matches among N rows, expect K*N/F probes. Only speculate when
    // this beats reading F by a factor of two. Counts never establish a hit.
    let matches = filter_count.min(type_count);
    let probe_limit = matches / 2;
    let work = u128::from(lim) * u128::from(type_count);
    if work.saturating_mul(2) >= u128::from(matches).pow(2) {
        return Ok(None);
    }
    let first_pull = work.div_ceil(u128::from(matches)).min(BATCH_SIZE as u128) as usize;
    let bounds = if let Some(Cursor::Field { value: cv, key: ck }) = after {
        match value::tighten_value_keyset_bounds(value::RANGE_MAIN.0, value::RANGE_MAIN.1, &[], None, cv, *ck, reverse)
        {
            value::ValueKeysetBounds::Range { start_inc, end_exc, .. } => Some((start_inc, end_exc)),
            value::ValueKeysetBounds::Empty => None,
        }
    } else {
        Some((value::RANGE_MAIN.0.to_vec(), value::RANGE_MAIN.1.to_vec()))
    };
    Ok(Some(BoundOrderPlan::FilteredValueOrder {
        idx: order_idx,
        db: order_db,
        filter: FilterRange { idx: filter_idx, db: filter_db, start: f_start, end: f_end },
        expr: expr.clone(),
        reverse,
        first_pull,
        probe_limit,
        bounds,
    }))
}

/// Probe physical keys only. A truncated prefix can hide an arbitrarily
/// large tie or the cursor boundary, so only the ordinary rows before it
/// have known order. If they do not fill the page, restart from the exact
/// filter range and let the bounded heap compare full values.
fn probe_filtered_order<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    db: SubDbHandle,
    mut cursor: ValueIndexChunkCursor,
    filter: &RowFilter,
    cap: usize,
    mut pull: usize,
    mut remaining: u64,
) -> Result<Option<StreamOp>> {
    let mut winners = Vec::new();
    let mut batch = KeyBatch::default();
    while remaining > 0 {
        ctx.check_cancel()?;
        batch.clear();
        let demand = remaining.min(pull as u64) as usize;
        let mut hit_cut = false;
        let n = cursor.visit_budgeted(
            ctx.txn,
            db,
            demand,
            ctx.budgets.cut_scan(&mut ctx.heap_used, ctx.meta_cache),
            |key, payload, _, _| {
                hit_cut = hit_cut || value::payload_is_cut(payload, 1)?;
                if !hit_cut {
                    batch.push(key, 0.0);
                }
                Ok(())
            },
        )?;
        if n > 0 {
            ctx.explain.batches_pulled += 1;
        }
        for &key in &batch.keys[..batch.len as usize] {
            ctx.check_cancel()?;
            let mut row = LazyPackedRow::Unloaded;
            if !eval_predicate_with_row(ctx, key, filter, false, &mut row)? {
                continue;
            }
            // Reuse the predicate read. Rejected rows never retain an ID or a cache entry.
            ctx.charge_heap(size_of::<(EntityKey, f64)>())?;
            if let LazyPackedRow::Loaded { raw, layout } = row {
                if ctx.ext_ids.is_left() {
                    ctx.record_resolved_ext_id(key, Some(layout.bind(&raw)?.header().ext_id))?;
                }
                ctx.cache_raw_row(key, raw);
            }
            winners.push((key, 0.0));
            if winners.len() == cap {
                return Ok(Some(StreamOp::from_vec(winners)));
            }
        }
        if hit_cut {
            break;
        }
        if n < demand {
            return Ok(Some(StreamOp::from_vec(winners)));
        }
        remaining -= n as u64;
        pull = (pull * 2).min(BATCH_SIZE);
    }
    ctx.heap_used -= size_of_val(winners.as_slice());
    Ok(None)
}

pub(super) fn literal_input(mut input: &LogicalNode) -> Option<&[EntityKey]> {
    while let LogicalNode::Filter { input: inner, .. }
    | LogicalNode::Score { input: inner, .. }
    | LogicalNode::OrderSlice { input: inner, .. } = input
    {
        input = inner;
    }
    match input {
        LogicalNode::Source(SourceSpec::LiteralKeys(keys)) => Some(keys),
        _ => None,
    }
}

/// Shared key extraction for the heap and full-sort paths. An external ID
/// is immutable header data, so it has no declared-field dependency.
struct ValueOrder {
    field: Option<FieldId>,
    mask: FieldMask,
    collator: Option<Arc<order::CachedCollator>>,
}

impl ValueOrder {
    fn new(order: &OrderSpec, collators: &CollatorCache) -> Result<Self> {
        let mut mask = FieldMask::empty();
        let (field, collator) = match order {
            OrderSpec::Field { field, locale, .. } => {
                mask.insert(*field);
                (Some(*field), locale.as_deref().map(|loc| collators.get_or_build(loc)).transpose()?)
            }
            OrderSpec::ExternalId(_) => (None, None),
            _ => unreachable!("expected a value order"),
        };
        Ok(Self { field, mask, collator })
    }

    fn read<R: KvRead>(&self, ctx: &mut ExecCtx<'_, R>, key: EntityKey) -> Result<CanonicalValue> {
        ctx.recorder.record_point_entity(key, &self.mask);
        match self.field {
            Some(field) => Ok(ctx.read_field(key, field)?.flatten().unwrap_or(CanonicalValue::Null)),
            None => Ok(CanonicalValue::String(ctx.read_external_id(key)?)),
        }
    }
}

#[derive(Default)]
struct BoundaryTies {
    key: Option<EntityKey>,
    remaining: u64,
    skipped: u64,
}

impl BoundaryTies {
    // Ordinary keysets exclude the entire boundary. A multiset cursor skips
    // exactly its ordinal at equality, retaining any further identical keys.
    fn include_equal(&mut self) -> bool {
        if self.key.is_none() {
            return false;
        }
        if self.remaining == 0 {
            return true;
        }
        self.remaining -= 1;
        self.skipped += 1;
        false
    }

    /// Whether the page after the cursor holds an item that `order` puts before, at or after it.
    fn admits(&mut self, order: Ordering) -> bool {
        match order {
            Ordering::Less => false,
            Ordering::Equal => self.include_equal(),
            Ordering::Greater => true,
        }
    }

    fn ordinal(&self, page: &[(EntityKey, f64)]) -> u64 {
        let Some(&(last, _)) = page.last() else { return 0 };
        let prior = if self.key == Some(last) { self.skipped } else { 0 };
        prior + page.iter().rev().take_while(|(key, _)| *key == last).count() as u64
    }
}

/// IDs that a page collects from the rows it looks at, before it is known which of them it returns. A page of many rows
/// may collect eight for each.
const PAGE_EXT_IDS: usize = 4096;

pub(super) fn eval_order_slice<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    input: &LogicalNode,
    order: &OrderSpec,
    after: Option<&Cursor>,
    limit: Option<u64>,
) -> Result<StreamOp> {
    let Some(rows) = limit else {
        return eval_slice(ctx, input, order, after, limit);
    };
    // Millions of rows may match for a page of ten. Their IDs would take the memory that sorting them needs.
    let given = ctx.ext_ids;
    let page = ExtIdRoom {
        ids: given.ids.min(usize::try_from(rows).unwrap_or(usize::MAX).saturating_mul(8).max(PAGE_EXT_IDS)),
        bytes: given.bytes.min(ctx.remaining_heap() / 2),
    };
    ctx.ext_ids = page;
    let stream = eval_slice(ctx, input, order, after, limit);
    let left = ctx.ext_ids;
    ctx.ext_ids = ExtIdRoom { ids: given.ids - (page.ids - left.ids), bytes: given.bytes - (page.bytes - left.bytes) };
    stream
}

fn eval_slice<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    input: &LogicalNode,
    order: &OrderSpec,
    after: Option<&Cursor>,
    limit: Option<u64>,
) -> Result<StreamOp> {
    let mut ties = BoundaryTies::default();
    let after = if let Some(Cursor::Occurrence { boundary, ordinal }) = after {
        let key = match boundary.as_ref() {
            Cursor::EntityKey(k) | Cursor::Score { key: k, .. } | Cursor::Field { key: k, .. } => *k,
            _ => return Err(ElmdbError::new(ErrorCode::InvalidArgument, "expected keyset boundary")),
        };
        if *ordinal == 0 || literal_input(input).is_none() {
            return Err(ElmdbError::new(ErrorCode::InvalidArgument, "expected literal IDs and a positive ordinal"));
        }
        ties = BoundaryTies { key: Some(key), remaining: *ordinal, skipped: 0 };
        Some(boundary.as_ref())
    } else {
        after
    };
    validate_cursor_matches_order(order, after)?;
    let cap = limit.unwrap_or(u64::MAX).min(usize::MAX as u64) as usize;
    if cap == 0 {
        return Ok(StreamOp::empty());
    }

    let bound = bind_order_plan(ctx, input, order, after, limit, cap)?;
    if let Some(name) = bound.order_pushdown_name() {
        ctx.explain.order_pushdown = Some(name);
    }

    let mut deferred_ids = ExtIdRoom::default();
    let (mut stream, use_top_k_heap) = match bound {
        BoundOrderPlan::Input { skip } => {
            // An ordered input has no sort key. Consume the prefix one batch
            // at a time, without materializing or reordering the suffix.
            let stream = eval_stream(ctx, input, None)?;
            return Ok(stream.skip(ctx, skip)?.with_limit(limit));
        }
        BoundOrderPlan::FilteredKeyOrder { order, skip } => {
            let LogicalNode::Filter { input, expr } = input else {
                unreachable!("only a filter binds this plan");
            };
            // The limit counts matching rows, so it goes around the filter
            // and never into the scan below it.
            let stream = eval_filter(ctx, input, expr, Some(order), None)?;
            return Ok(stream.skip(ctx, skip)?.with_limit(limit));
        }
        BoundOrderPlan::ExternalIdOrder(scan) => {
            ctx.starts_at("ExternalIds");
            if let Some(ids) = scan.types.specific_ids() {
                if ids.is_empty() {
                    return Ok(StreamOp::empty());
                }
                for tid in ids {
                    ctx.recorder.record_type_scan(tid);
                }
            } else {
                ctx.recorder.record_all_entities();
            }
            return Ok(StreamOp::ExternalId(scan));
        }
        BoundOrderPlan::TypeKeyOrder { type_id, include_trashed, after_key, reverse, offset } => {
            ctx.starts_at("PrimaryScan");
            if offset > 0 {
                ctx.check_cancel()?;
                if let Some(total) = count_type_keys(ctx.txn, &ctx.dbs, type_id, false)? {
                    let expected = total.saturating_sub(offset).min(cap as u64);
                    let charge = usize::try_from(expected).unwrap_or(usize::MAX).saturating_mul(16);
                    ctx.charge_heap(charge)?;
                    if expected == 0 {
                        ctx.recorder.record_type_scan(type_id);
                        ctx.explain.pushed_filters.push("TypeKeyOrder".to_string());
                        return Ok(StreamOp::empty());
                    }
                    if let Some(keys) = scan_live_type_keys_by_offset(ctx.txn, &ctx.dbs, type_id, reverse, offset, cap)?
                    {
                        ctx.recorder.record_type_scan(type_id);
                        ctx.explain.pushed_filters.push("TypeKeyOrder".to_string());
                        return Ok(StreamOp::from_vec(keys.into_iter().map(|k| (k, 0.0)).collect()));
                    }
                }
                (eval_stream(ctx, input, None)?, false)
            } else {
                ctx.recorder.record_type_scan(type_id);
                ctx.explain.pushed_filters.push("TypeKeyOrder".to_string());
                let stream = StreamOp::TypeScan {
                    type_id,
                    include_trashed,
                    reverse,
                    boundary: after_key,
                    pending: Vec::new(),
                    pending_pos: 0,
                    done: false,
                };
                return Ok(stream.with_limit(limit));
            }
        }
        BoundOrderPlan::TypesKeyOrder { mut type_ids, include_trashed, after_key, reverse } => {
            ctx.starts_at("PrimaryScan");
            type_ids.sort_unstable();
            type_ids.dedup();
            let mut legs = Vec::with_capacity(type_ids.len());
            for tid in type_ids {
                ctx.recorder.record_type_scan(tid);
                legs.push(TypeMergeLeg {
                    type_id: tid,
                    boundary: after_key,
                    pending: Vec::new(),
                    pending_pos: 0,
                    done: false,
                });
            }
            ctx.explain.pushed_filters.push("TypesKeyOrder".to_string());
            let stream = StreamOp::TypesMerge { legs, include_trashed, reverse, last_emitted: None };
            return Ok(stream.with_limit(limit));
        }
        BoundOrderPlan::OrderIndex { idx, db, collator, field, reverse, offset, keyset_after } => {
            ctx.reads_index(idx);
            ctx.check_cancel()?;
            ctx.recorder.record_subdb_range(idx.id, order::RANGE_DATA.0, order::RANGE_DATA.1);
            let cursor = order::OrderIndexChunkCursor::new_with_after(
                ctx.txn,
                db,
                collator,
                field,
                reverse,
                offset,
                keyset_after,
                ctx.ext_ids.is_left(),
            )?;
            let stream = StreamOp::OrderIndex { cursor: Box::new(cursor), tmp: Vec::with_capacity(BATCH_SIZE) };
            return Ok(stream.with_limit(limit));
        }
        BoundOrderPlan::ValueIndex { idx, db, type_id, field, dir, offset, keyset_after } => {
            ctx.reads_index(idx);
            let reverse = dir == OrderDir::Desc;
            let is_covering = index_is_covering(idx);
            let hint = ctx
                .schema
                .type_by_id(type_id)
                .and_then(|td| td.field_by_id(field))
                .and_then(|fd| field_decode_hint(&fd.kind));
            let order_col = Some((field, 0usize, hint));

            if let Some((cv, ck)) = keyset_after {
                ctx.explain.pushed_filters.push(format!("ValueKeysetOrder({})", idx.name));
                match value::tighten_value_keyset_bounds(
                    value::RANGE_MAIN.0,
                    value::RANGE_MAIN.1,
                    &[],
                    None,
                    &cv,
                    ck,
                    reverse,
                ) {
                    value::ValueKeysetBounds::Empty => {
                        ctx.recorder.record_subdb_range(idx.id, value::RANGE_MAIN.0, value::RANGE_MAIN.1);
                        return Ok(StreamOp::empty());
                    }
                    value::ValueKeysetBounds::Range { start_inc, end_exc, cut_filter } => {
                        ctx.recorder.record_subdb_range(idx.id, &start_inc, &end_exc);
                        let cur = ValueIndexChunkCursor::with_order(
                            start_inc,
                            end_exc,
                            reverse,
                            ctx.dbs,
                            vec![field],
                            cut_filter,
                        );
                        let stream = StreamOp::ValueIndex {
                            db,
                            cursor: Box::new(cur),
                            tmp: Vec::with_capacity(BATCH_SIZE),
                            is_covering,
                            order_col,
                        };
                        return Ok(stream.with_limit(limit));
                    }
                }
            }

            if offset == 0 && !ctx.recorder.is_noop() && cap <= TOP_K_HEAP_THRESHOLD {
                let mut cur = ValueIndexChunkCursor::with_order(
                    value::RANGE_MAIN.0.to_vec(),
                    value::RANGE_MAIN.1.to_vec(),
                    reverse,
                    ctx.dbs,
                    vec![field],
                    None,
                );
                let mut keys = Vec::with_capacity(cap.min(BATCH_SIZE));
                let mut chunk = Vec::with_capacity(BATCH_SIZE);
                // mutant-skip: replace < with <= in eval_slice
                // When `keys.len() == cap`, `want == 0` so `next_keys_with_ext_ids(..., 0)` immediately returns `0` and breaks.
                while keys.len() < cap {
                    ctx.check_cancel()?;
                    chunk.clear();
                    let want = (cap - keys.len()).min(BATCH_SIZE);
                    let n = cur.visit_budgeted(
                        ctx.txn,
                        db,
                        want,
                        ctx.budgets.cut_scan(&mut ctx.heap_used, ctx.meta_cache),
                        |ek, _, raw, _| {
                            chunk.push((ek, value::decode_ext_id_from_main_value(raw, is_covering)?));
                            Ok(())
                        },
                    )?;
                    if n == 0 {
                        break;
                    }
                    ctx.explain.batches_pulled += 1;
                    for (ek, ext_id) in chunk.drain(..) {
                        ctx.record_resolved_ext_id(ek, ext_id)?;
                        keys.push(ek);
                    }
                }
                // Not every value is held in full by the index, or can be told from its key.
                let mut last_value = None;
                if let Some((last_ek, payload)) = cur.last_entry() {
                    last_value = value::decode_compound_column_for_cursor(payload, 0, hint)?;
                    if let Some(val) = &last_value {
                        ctx.retain_boundary(last_ek, field, std::borrow::Cow::Borrowed(val))?;
                    }
                }
                ctx.charge_heap(keys.len().saturating_mul(16))?;
                if keys.len() == cap
                    && let Some(&boundary_key) = keys.last()
                {
                    let boundary_val = match last_value {
                        Some(value) => value,
                        None => ctx.read_field(boundary_key, field)?.flatten().unwrap_or(CanonicalValue::Null),
                    };
                    ctx.recorder.record_topk_watermark(type_id, field, dir, &boundary_val, boundary_key);
                } else {
                    ctx.recorder.record_subdb_range(idx.id, value::RANGE_MAIN.0, value::RANGE_MAIN.1);
                }
                return Ok(StreamOp::from_vec(keys.into_iter().map(|k| (k, 0.0)).collect()));
            }

            ctx.recorder.record_subdb_range(idx.id, value::RANGE_MAIN.0, value::RANGE_MAIN.1);
            let mut cur = ValueIndexChunkCursor::with_order(
                value::RANGE_MAIN.0.to_vec(),
                value::RANGE_MAIN.1.to_vec(),
                reverse,
                ctx.dbs,
                vec![field],
                None,
            );
            cur.skip_offset(ctx.txn, db, offset)?;
            let stream = StreamOp::ValueIndex {
                db,
                cursor: Box::new(cur),
                tmp: Vec::with_capacity(BATCH_SIZE),
                is_covering,
                order_col,
            };
            return Ok(stream.with_limit(limit));
        }
        BoundOrderPlan::CompoundValueOrder {
            matched: m,
            db,
            type_id,
            field,
            conjuncts,
            reverse,
            offset,
            keyset_after,
        } => {
            ctx.reads_index_id(m.index_id);
            let Some((base_start, base_end)) = m.byte_range.clone() else {
                ctx.recorder.record_subdb_range(m.index_id, value::RANGE_MAIN.0, value::RANGE_MAIN.1);
                ctx.explain.pushed_filters.push(format!("CompoundOrderEmpty({})", m.index_name));
                return Ok(StreamOp::empty());
            };
            let (start_inc, end_exc, cut_filter) = if let Some((cv, ck)) = keyset_after {
                let eq_vals = extract_bound_eq_vals(&conjuncts, &m.eq_conjuncts);
                let const_order_val = if m.eq_conjuncts.len() == m.index_fields.len() {
                    m.index_fields.iter().position(|&f| f == field).and_then(|pos| eq_vals.get(pos).copied())
                } else {
                    None
                };
                match value::tighten_value_keyset_bounds(
                    &base_start,
                    &base_end,
                    &eq_vals,
                    const_order_val,
                    &cv,
                    ck,
                    reverse,
                ) {
                    value::ValueKeysetBounds::Range { start_inc, end_exc, cut_filter } => {
                        (start_inc, end_exc, cut_filter)
                    }
                    value::ValueKeysetBounds::Empty => {
                        ctx.recorder.record_subdb_range(m.index_id, &base_start, &base_end);
                        ctx.explain.pushed_filters.push(format!("CompoundOrder({})", m.index_name));
                        return Ok(StreamOp::empty());
                    }
                }
            } else {
                (base_start, base_end, None)
            };
            ctx.recorder.record_subdb_range(m.index_id, &start_inc, &end_exc);
            ctx.explain.pushed_filters.push(format!("CompoundOrder({})", m.index_name));
            let is_covering = ctx.schema.index_by_id(m.index_id).is_some_and(index_is_covering);
            let mut residual = Vec::new();
            for (ci, c) in conjuncts.into_iter().enumerate() {
                let bound_by_index = m.eq_conjuncts.contains(&ci) || m.trailing_conjunct == Some(ci);
                if !bound_by_index || m.has_cut_bound {
                    residual.push(c);
                }
            }
            let order_col = if residual.is_empty() {
                m.index_fields.iter().position(|&f| f == field).map(|col_idx| {
                    let hint = ctx
                        .schema
                        .type_by_id(type_id)
                        .and_then(|td| td.field_by_id(field))
                        .and_then(|fd| field_decode_hint(&fd.kind));
                    (field, col_idx, hint)
                })
            } else {
                None
            };
            let mut cur =
                ValueIndexChunkCursor::with_order(start_inc, end_exc, reverse, ctx.dbs, m.index_fields, cut_filter);
            cur.skip_offset(ctx.txn, db, offset)?;
            let mut stream = StreamOp::ValueIndex {
                db,
                cursor: Box::new(cur),
                tmp: Vec::with_capacity(BATCH_SIZE),
                is_covering,
                order_col,
            };
            if !residual.is_empty() {
                ctx.explain.residual_filters += residual.len();
                let res_expr = if residual.len() == 1 { residual.pop().unwrap() } else { FilterExpr::And(residual) };
                stream = stream.filter(res_expr, false);
            }
            return Ok(stream.with_limit(limit));
        }
        BoundOrderPlan::FilteredValueOrder { idx, db, filter, expr, reverse, first_pull, probe_limit, bounds } => {
            ctx.reads_index(idx);
            let Some((start_inc, end_exc)) = bounds else {
                ctx.recorder.record_subdb_range(idx.id, value::RANGE_MAIN.0, value::RANGE_MAIN.1);
                ctx.explain.pushed_filters.push(format!("FilteredValueOrder({})", idx.name));
                return Ok(StreamOp::empty());
            };
            ctx.recorder.record_subdb_range(idx.id, &start_inc, &end_exc);
            ctx.explain.pushed_filters.push(format!("FilteredValueOrder({})", idx.name));
            ctx.explain.residual_filters += 1;
            let cursor = ValueIndexChunkCursor::new(start_inc, end_exc, reverse);
            let rows = RowFilter::new(expr);
            if let Some(stream) = probe_filtered_order(ctx, db, cursor, &rows, cap, first_pull, probe_limit)? {
                return Ok(stream);
            }
            ctx.explain.order_pushdown = None;
            ctx.explain.access_path.clear();
            ctx.reads_index(filter.idx);
            // The fallback may now touch a very broad filter. Keep IDs for
            // the K winners only, including any already found in the prefix.
            deferred_ids = std::mem::take(&mut ctx.ext_ids);
            ctx.recorder.record_subdb_range(filter.idx.id, &filter.start, &filter.end);
            ctx.explain.pushed_filters.push(format!("ValueStream({})", filter.idx.name));
            let postings = StreamOp::ValueIndex {
                db: filter.db,
                cursor: Box::new(ValueIndexChunkCursor::new(filter.start, filter.end, false)),
                tmp: Vec::new(),
                is_covering: index_is_covering(filter.idx),
                order_col: None,
            };
            (postings, true)
        }
        // Fast path #2: Push `limit` directly into `Score` when ordering by `Score(Desc)` with no cursor.
        BoundOrderPlan::ScoreLimit { top_k_heap } => (eval_stream(ctx, input, limit)?, top_k_heap),
        BoundOrderPlan::TopKHeap => (eval_stream(ctx, input, None)?, true),
        BoundOrderPlan::FullSort => (eval_stream(ctx, input, None)?, false),
    };

    // Fast path #3: Bounded Top-K BinaryHeap pushdown (`O(N log K)` time, `O(K)` memory!).
    if use_top_k_heap {
        ctx.explain.pushed_filters.push("TopKHeap".to_string());
        let mut batch = KeyBatch::default();
        match order {
            OrderSpec::Input => unreachable!("input order never uses a heap"),
            OrderSpec::EntityKey(dir) => {
                let desc = *dir == OrderDir::Desc;
                let mut heap: BinaryHeap<TopKKeyEntry> = BinaryHeap::with_capacity(cap.min(256) + 1);
                while stream.next_batch(ctx, BATCH_SIZE as u16, &mut batch)? {
                    for i in 0..batch.len as usize {
                        let k = batch.keys[i];
                        let entry = TopKKeyEntry { key: k, score: batch.scores[i], desc };
                        if let Some(&Cursor::EntityKey(key)) = after
                            && !ties.admits(entry.cmp(&TopKKeyEntry { key, score: 0.0, desc }))
                        {
                            continue;
                        }
                        if heap.len() < cap {
                            ctx.charge_heap(24)?;
                            heap.push(entry);
                        } else if let Some(worst) = heap.peek()
                            // mutant-skip: replace < with <= in eval_slice
                            // Replacing `worst` with an equal-key entry leaves the Top-K heap contents identical.
                            && entry < *worst
                        {
                            heap.pop();
                            heap.push(entry);
                        }
                    }
                }
                let out: Vec<(EntityKey, f64)> = heap.into_sorted_vec().into_iter().map(|e| (e.key, e.score)).collect();
                ctx.last_page_ordinal = ties.ordinal(&out);
                return Ok(StreamOp::from_vec(out));
            }
            OrderSpec::Score(dir) => {
                let desc = *dir == OrderDir::Desc;
                let mut heap: BinaryHeap<TopKScoreEntry> = BinaryHeap::with_capacity(cap.min(256) + 1);
                while stream.next_batch(ctx, BATCH_SIZE as u16, &mut batch)? {
                    for i in 0..batch.len as usize {
                        let k = batch.keys[i];
                        let s = batch.scores[i];
                        let entry = TopKScoreEntry { key: k, score: s, desc };
                        if let Some(&Cursor::Score { score, key }) = after
                            && !ties.admits(entry.cmp(&TopKScoreEntry { key, score, desc }))
                        {
                            continue;
                        }
                        if heap.len() < cap {
                            ctx.charge_heap(24)?;
                            heap.push(entry);
                        } else if let Some(worst) = heap.peek()
                            // mutant-skip: replace < with <= in eval_slice
                            // Replacing `worst` with an equal `(score, key)` entry leaves the Top-K heap contents identical.
                            && entry < *worst
                        {
                            heap.pop();
                            heap.push(entry);
                        }
                    }
                }
                let out: Vec<(EntityKey, f64)> = heap.into_sorted_vec().into_iter().map(|e| (e.key, e.score)).collect();
                ctx.last_page_ordinal = ties.ordinal(&out);
                return Ok(StreamOp::from_vec(out));
            }
            OrderSpec::Field { dir, .. } | OrderSpec::ExternalId(dir) => {
                let desc = *dir == OrderDir::Desc;
                let source = ValueOrder::new(order, ctx.collators)?;
                let coll = &source.collator;
                let mut heap: BinaryHeap<TopKFieldEntry> = BinaryHeap::with_capacity(cap.min(256) + 1);
                while stream.next_batch(ctx, BATCH_SIZE as u16, &mut batch)? {
                    for i in 0..batch.len as usize {
                        ctx.check_cancel()?;
                        let ek = batch.keys[i];
                        let sc = batch.scores[i];
                        let val = source.read(ctx, ek)?;
                        if let Some(Cursor::Field { value: cv, key: ck }) = after
                            && !ties.admits(field_order((&val, ek), (cv, *ck), coll.as_deref(), desc))
                        {
                            continue;
                        }
                        if heap.len() < cap {
                            let val_bytes = estimate_value_bytes(&val);
                            ctx.charge_heap(32 + val_bytes)?;
                            heap.push(TopKFieldEntry { key: ek, score: sc, val, desc, coll: coll.clone() });
                        } else if let Some(mut worst) = heap.peek_mut() {
                            let ord = field_order((&val, ek), (&worst.val, worst.key), coll.as_deref(), desc);
                            if ord == Ordering::Less {
                                let old_bytes = estimate_value_bytes(&worst.val);
                                let new_bytes = estimate_value_bytes(&val);
                                match new_bytes.cmp(&old_bytes) {
                                    Ordering::Greater => ctx.charge_heap(new_bytes - old_bytes)?,
                                    Ordering::Less => {
                                        ctx.heap_used = ctx.heap_used.saturating_sub(old_bytes - new_bytes);
                                    }
                                    Ordering::Equal => {}
                                }
                                *worst = TopKFieldEntry { key: ek, score: sc, val, desc, coll: coll.clone() };
                            }
                        }
                    }
                }
                let mut sorted = heap.into_sorted_vec();
                if let (Some(field), Some(last)) = (source.field, sorted.last_mut()) {
                    // The heap already paid for this payload. Move it to the
                    // continuation so a page never fetches its boundary twice.
                    let value = std::mem::replace(&mut last.val, CanonicalValue::Null);
                    ctx.heap_used -= value_payload_bytes(&value);
                    ctx.retain_boundary(last.key, field, std::borrow::Cow::Owned(value))?;
                }
                let out: Vec<_> = sorted.into_iter().map(|e| (e.key, e.score)).collect();
                if deferred_ids.is_left() {
                    ctx.ext_ids = deferred_ids;
                    for &(key, _) in &out {
                        if !ctx.resolved_ext_ids.contains_key(&key) {
                            let id = ctx.read_external_id(key)?;
                            ctx.record_resolved_ext_id(key, Some(id))?;
                        }
                    }
                }
                ctx.last_page_ordinal = ties.ordinal(&out);
                return Ok(StreamOp::from_vec(out));
            }
        }
    }

    let mut pairs = collect_all_pairs(ctx, stream, BATCH_SIZE as u16)?;

    match order {
        OrderSpec::Input => {} // Reference execution truncates the materialized input below.
        OrderSpec::EntityKey(dir) => {
            // Tests compare the heap with this path, so it doesn't borrow the order of the heap's entries.
            let compare = |a: &(EntityKey, f64), b: &(EntityKey, f64)| match dir {
                OrderDir::Asc => a.0.cmp(&b.0),
                OrderDir::Desc => b.0.cmp(&a.0),
            };
            pairs.sort_by(compare);
            if let Some(&Cursor::EntityKey(key)) = after {
                pairs.retain(|pair| ties.admits(compare(pair, &(key, 0.0))));
            }
        }
        OrderSpec::Score(dir) => {
            // As above, this is not the order of the heap's entries.
            let compare = |a: &(EntityKey, f64), b: &(EntityKey, f64)| match dir {
                OrderDir::Desc => b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)),
                OrderDir::Asc => a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)),
            };
            pairs.sort_by(compare);
            if let Some(&Cursor::Score { score, key }) = after {
                pairs.retain(|pair| ties.admits(compare(pair, &(key, score))));
            }
        }
        OrderSpec::Field { dir, .. } | OrderSpec::ExternalId(dir) => {
            let source = ValueOrder::new(order, ctx.collators)?;
            let coll = &source.collator;
            let mut keyed: Vec<(EntityKey, f64, CanonicalValue)> = Vec::with_capacity(pairs.len());
            for (ek, sc) in pairs {
                ctx.check_cancel()?;
                let val = source.read(ctx, ek)?;
                ctx.charge_heap(24 + 2 * size_of::<usize>() + estimate_value_bytes(&val))?;
                keyed.push((ek, sc, val));
            }
            let desc = *dir == OrderDir::Desc;
            let compare = |a: usize, b: usize| {
                let ((a_key, _, a), (b_key, _, b)) = (&keyed[a], &keyed[b]);
                field_order((a, *a_key), (b, *b_key), coll.as_deref(), desc)
            };
            let sorted = sorted_positions(keyed.len(), compare, || ctx.check_cancel())?;
            pairs = Vec::with_capacity(keyed.len());
            for (key, score, value) in sorted.into_iter().map(|at| &keyed[at]) {
                if let Some(Cursor::Field { value: cv, key: ck }) = after
                    && !ties.admits(field_order((value, *key), (cv, *ck), coll.as_deref(), desc))
                {
                    continue;
                }
                pairs.push((*key, *score));
            }
        }
    }

    let skip = match after {
        Some(Cursor::Offset(off)) => (*off).min(pairs.len() as u64) as usize,
        _ => 0,
    };
    pairs.truncate(skip.saturating_add(cap));
    // Include occurrences skipped by a manual offset in the boundary run.
    ctx.last_page_ordinal = ties.ordinal(&pairs);
    pairs.drain(..skip);
    Ok(StreamOp::from_vec(pairs))
}
