use super::*;

/// A conjunct estimated above this many rows is checked row by row once another conjunct has left
/// at most 64 candidates.
const RESIDUAL_COST: u64 = 512;

/// The index entries of every row that has a value in the first field of a `Value` index.
const PRESENT_RANGE: (&[u8], &[u8]) = (&[value::TAG_MAIN, value::PART_NULL + 1], &[value::TAG_MAIN + 1]);

/// Read the entity keys in one byte range of a `Value` index, in index order, and record the range.
/// Leaves 8 bytes charged for each key.
fn read_index_range<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    index_id: IndexId,
    db: SubDbHandle,
    start: Vec<u8>,
    end: Vec<u8>,
    is_covering: bool,
) -> Result<Vec<EntityKey>> {
    ctx.recorder.record_subdb_range(index_id, &start, &end);
    let mut cur = ValueIndexChunkCursor::new(start, end, false);
    let mut out = Vec::new();
    let mut chunk = Vec::with_capacity(BATCH_SIZE);
    loop {
        ctx.check_cancel()?;
        chunk.clear();
        let n = if ctx.ext_ids.is_left() {
            cur.next_keys_with_ext_ids(ctx.txn, db, BATCH_SIZE, is_covering, &mut chunk)?
        } else {
            let mut ks = Vec::with_capacity(BATCH_SIZE);
            let n = cur.next_keys(ctx.txn, db, BATCH_SIZE, &mut ks)?;
            chunk.extend(ks.into_iter().map(|key| (key, None)));
            n
        };
        if n == 0 {
            return Ok(out);
        }
        ctx.charge_heap(n * size_of::<EntityKey>())?;
        for (key, ext_id) in chunk.drain(..) {
            ctx.record_resolved_ext_id(key, ext_id)?;
            out.push(key);
        }
    }
}

/// Estimates selectivity/cardinality for a single pushdown conjunct in O(log N) / O(1) using
/// `count_eq` and `probe_range_cardinality`, enabling rarest-first `AND` execution.
pub(super) fn estimate_conjunct_cost<R: KvRead>(
    ctx: &ExecCtx<'_, R>,
    type_id: TypeId,
    expr: &FilterExpr,
) -> Result<u64> {
    match expr {
        FilterExpr::IsNull(field) => {
            if let Some(idx) = ctx.find_ready_value_index(type_id, *field)?
                && let Some(db) = ctx.open_index_ro(idx.id)?
            {
                return value::count_eq(ctx.txn, db, &[&CanonicalValue::Null]);
            }
            Ok(u64::MAX / 2)
        }
        FilterExpr::Eq(field, val) => {
            if let Some(idx) = ctx.find_ready_value_index(type_id, *field)?
                && let Some(db) = ctx.open_index_ro(idx.id)?
            {
                return value::count_eq(ctx.txn, db, &[val]);
            }
            Ok(u64::MAX / 4)
        }
        FilterExpr::In(field, vals) => {
            if vals.is_empty() {
                return Ok(0);
            }
            if let Some(idx) = ctx.find_ready_value_index(type_id, *field)?
                && let Some(db) = ctx.open_index_ro(idx.id)?
            {
                let mut raw_iv = Vec::with_capacity(vals.len());
                for v in vals {
                    if !super::terminal::value_has_only_finite_floats(v) {
                        continue;
                    }
                    let enc = value::encode_compound_values(&[v]);
                    let lo = value::main_key_prefix(&enc.payload);
                    let hi = value::next_main_prefix(&lo);
                    raw_iv.push((lo, hi));
                }
                let merged = super::terminal::merge_disjoint_intervals(raw_iv);
                let mut sum = 0u64;
                for (lo, hi) in &merged {
                    sum = sum.saturating_add(value::count_range_headers(ctx.txn, db, lo, hi)?);
                }
                return Ok(sum);
            }
            Ok(u64::MAX / 4)
        }
        FilterExpr::Range { field, low, high } if low.is_some() || high.is_some() => {
            if low.as_ref().is_some_and(|(v, _)| !crate::optimizer::bounds_comparable(v, v))
                || high.as_ref().is_some_and(|(v, _)| !crate::optimizer::bounds_comparable(v, v))
                || matches!((low, high), (Some((lv, _)), Some((hv, _))) if !crate::optimizer::bounds_comparable(lv, hv))
            {
                return Ok(0);
            }
            if let Some(idx) = ctx.find_ready_value_index(type_id, *field)?
                && let Some(db) = ctx.open_index_ro(idx.id)?
            {
                return match value::compute_compound_bounds(
                    &[],
                    value::TrailingBound::Range {
                        low: low.as_ref().map(|(v, i)| (v, *i)),
                        high: high.as_ref().map(|(v, i)| (v, *i)),
                    },
                ) {
                    value::CompoundBounds::Range { start_inc, end_exc, .. } => {
                        if let Some(cnt) =
                            ctx.txn.count_in(db, Bound::Included(&start_inc), Bound::Excluded(&end_exc))?
                        {
                            Ok(cnt)
                        } else {
                            let (seen, exact) = value::probe_range_cardinality(ctx.txn, db, &start_inc, &end_exc, 16)?;
                            Ok(if exact { seen } else { seen.saturating_mul(8).max(256) })
                        }
                    }
                    value::CompoundBounds::Empty => Ok(0),
                };
            }
            Ok(u64::MAX / 3)
        }
        FilterExpr::StartsWith(field, prefix) => {
            if let Some(idx) = ctx.find_ready_value_index(type_id, *field)?
                && let Some(db) = ctx.open_index_ro(idx.id)?
            {
                return match value::compute_compound_bounds(&[], value::TrailingBound::StartsWith(prefix.as_str())) {
                    value::CompoundBounds::Range { start_inc, end_exc, .. } => {
                        if let Some(cnt) =
                            ctx.txn.count_in(db, Bound::Included(&start_inc), Bound::Excluded(&end_exc))?
                        {
                            Ok(cnt)
                        } else {
                            let (seen, exact) = value::probe_range_cardinality(ctx.txn, db, &start_inc, &end_exc, 16)?;
                            Ok(if exact { seen } else { seen.saturating_mul(8).max(256) })
                        }
                    }
                    value::CompoundBounds::Empty => Ok(0),
                };
            }
            Ok(u64::MAX / 3)
        }
        FilterExpr::IsPresent(field) => {
            if let Some(idx) = ctx.find_ready_value_index(type_id, *field)?
                && let Some(db) = ctx.open_index_ro(idx.id)?
            {
                let (lo, hi) = PRESENT_RANGE;
                if let Some(cnt) = ctx.txn.count_in(db, Bound::Included(lo), Bound::Excluded(hi))? {
                    return Ok(cnt);
                }
            }
            Ok(u64::MAX / 2)
        }
        FilterExpr::Ne(field, val) => {
            if super::terminal::value_has_only_finite_floats(val)
                && let Some(idx) = ctx.find_ready_value_index(type_id, *field)?
                && let Some(db) = ctx.open_index_ro(idx.id)?
            {
                let enc = value::encode_compound_values(&[val]);
                if !enc.is_cut {
                    let lo_v = value::main_key_prefix(&enc.payload);
                    let hi_v = value::next_main_prefix(&lo_v);
                    if let (Some(c1), Some(c2)) = (
                        ctx.txn.count_in(db, Bound::Included(value::RANGE_MAIN.0), Bound::Excluded(lo_v.as_slice()))?,
                        ctx.txn.count_in(db, Bound::Included(hi_v.as_slice()), Bound::Excluded(value::RANGE_MAIN.1))?,
                    ) {
                        return Ok(c1.saturating_add(c2));
                    }
                }
            }
            Ok(u64::MAX / 2)
        }
        FilterExpr::HasLink { rel_kinds, dir, target: Some(target) } => {
            // Count the links that driving from the target would visit, up to
            // the point where a small candidate list no longer wants them.
            let mut seen = 0;
            let mut cur = ctx.txn.cursor(ctx.dbs.adj)?;
            let mut enough = |_, _, _| {
                seen += 1;
                Ok(seen > RESIDUAL_COST)
            };
            let exact = !(matches!(dir, EdgeDir::Out | EdgeDir::Both)
                && any_adj_in_with_cursor(&mut cur, *target, rel_kinds, &mut enough)?
                || matches!(dir, EdgeDir::In | EdgeDir::Both)
                    && any_adj_out_with_cursor(&mut cur, *target, rel_kinds, &mut enough)?);
            Ok(if exact { seen } else { seen * 8 })
        }
        FilterExpr::Contains(_, _) | FilterExpr::Regex(_, _) => Ok(RESIDUAL_COST),
        FilterExpr::Range { .. }
        | FilterExpr::OfTypes(..)
        | FilterExpr::SameIds { .. }
        | FilterExpr::HasLink { target: None, .. }
        | FilterExpr::And(..)
        | FilterExpr::Or(..)
        | FilterExpr::Not(..) => Ok(u64::MAX / 2),
    }
}

/// Whether at most one row in 16 of its type matches, as far as an ordinary snapshot can tell.
fn matches_few_rows<R: KvRead>(ctx: &ExecCtx<'_, R>, type_id: TypeId, expr: &FilterExpr) -> Result<bool> {
    if !ctx.may_estimate() {
        return Ok(false);
    }
    let Some(rows) = count_type_keys(ctx.txn, &ctx.dbs, type_id, false)? else {
        return Ok(false);
    };
    Ok(estimate_conjunct_cost(ctx, type_id, expr)? <= rows / 16)
}

/// Narrow the entries of one encoded value to those on the far side of a page boundary. Their keys
/// are `start` followed by the entity key, so within the range they are in entity-key order.
fn tighten_to_key_order(start: Vec<u8>, end: Vec<u8>, order: KeyOrder) -> Option<(Vec<u8>, Vec<u8>)> {
    let Some(after) = order.after else { return Some((start, end)) };
    let entry = |key: EntityKey| [start.as_slice(), &key.to_be_bytes()].concat();
    if order.reverse {
        Some((start.clone(), entry(after)))
    } else {
        Some((entry(EntityKey(after.0.checked_add(1)?)), end))
    }
}

/// With `keys`, the stream is in that entity-key order and starts after its boundary. The input
/// must then be a source for which [`crate::optimizer::source_has_key_order`] holds, and the caller
/// applies its limit to the result, so `limit_hint` is `None`.
pub(super) fn eval_filter<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    input: &LogicalNode,
    expr: &FilterExpr,
    keys: Option<KeyOrder>,
    limit_hint: Option<u64>,
) -> Result<StreamOp> {
    debug_assert!(keys.is_none() || limit_hint.is_none());
    if !ctx.force_unoptimized
        && let LogicalNode::Source(SourceSpec::Type { type_id, include_trashed: false }) = input
    {
        let mut conjuncts = Vec::new();
        flatten_and(expr, &mut conjuncts);

        // Fast path A: Compound (or single-column) `Value` index match covering a full equality
        // prefix (exact ascending `EntityKey` order!) or driving `limit_hint == Some(1)` (`Exists`).
        if let Some(m) = ctx.find_best_compound_value_index(*type_id, &conjuncts, None)?
            && let Some(db) = ctx.open_index_ro(m.index_id)?
        {
            let is_exact_key_order =
                m.eq_conjuncts.len() == m.index_fields.len() || (m.has_cut_bound && m.trailing_conjunct.is_none());
            let all_consumed_exact = m.covers_all_conjuncts_exact(conjuncts.len());

            if (is_exact_key_order || limit_hint == Some(1))
                && (m.covers_all_conjuncts(conjuncts.len()) || m.bound_cols() >= 2)
            {
                ctx.reads_index_id(m.index_id);
                let Some((start_inc, end_exc)) = m.byte_range.clone() else {
                    ctx.recorder.record_subdb_range(m.index_id, value::RANGE_MAIN.0, value::RANGE_MAIN.1);
                    ctx.explain.pushed_filters.push(format!("CompoundEmpty({})", m.index_name));
                    return Ok(StreamOp::empty());
                };
                if m.index_fields.len() == 1
                    && m.eq_conjuncts.len() == 1
                    && m.trailing_conjunct.is_none()
                    && !m.has_cut_bound
                {
                    let val = match &conjuncts[m.eq_conjuncts[0]] {
                        FilterExpr::Eq(_, v) => v,
                        FilterExpr::IsNull(_) => &CanonicalValue::Null,
                        _ => unreachable!("eq_conjuncts only binds Eq or IsNull"),
                    };
                    ctx.recorder.record_indexed_eq(m.index_id, hash_canonical_value(val));
                } else {
                    ctx.recorder.record_subdb_range(m.index_id, &start_inc, &end_exc);
                }
                ctx.explain.pushed_filters.push(format!("ValueStream({})", m.index_name));
                let is_covering = ctx.schema.index_by_id(m.index_id).is_some_and(index_is_covering);
                let order = keys.unwrap_or_default();
                let Some((start, end)) = tighten_to_key_order(start_inc, end_exc, order) else {
                    return Ok(StreamOp::empty());
                };
                let mut stream = StreamOp::ValueIndex {
                    db,
                    cursor: Box::new(ValueIndexChunkCursor::new(start, end, order.reverse)),
                    tmp: Vec::with_capacity(BATCH_SIZE),
                    is_covering,
                    order_col: None,
                };
                if !all_consumed_exact {
                    let mut residual = Vec::new();
                    for (ci, c) in conjuncts.into_iter().enumerate() {
                        let bound_by_index = m.eq_conjuncts.contains(&ci) || m.trailing_conjunct == Some(ci);
                        if !bound_by_index || m.has_cut_bound {
                            residual.push(c);
                        }
                    }
                    ctx.explain.residual_filters += residual.len();
                    let res_expr =
                        if residual.len() == 1 { residual.pop().unwrap() } else { FilterExpr::And(residual) };
                    stream = stream.filter(res_expr, false);
                }
                return Ok(stream.with_limit(limit_hint));
            }
        }

        // General path B: Compound index + cardinality-ordered multi-index Leapfrog intersection!
        let mut consumed = vec![false; conjuncts.len()];
        let mut index_lists: Vec<Vec<EntityKey>> = Vec::new();
        let mut residual: Vec<FilterExpr> = Vec::new();

        if let Some(m) = ctx.find_best_compound_value_index(*type_id, &conjuncts, None)?
            && m.bound_cols() >= 2
            && let Some(db) = ctx.open_index_ro(m.index_id)?
        {
            ctx.reads_index_id(m.index_id);
            let keys = match m.byte_range.clone() {
                None => {
                    ctx.recorder.record_subdb_range(m.index_id, value::RANGE_MAIN.0, value::RANGE_MAIN.1);
                    Vec::new()
                }
                Some((start_inc, end_exc)) => {
                    let is_covering = ctx.schema.index_by_id(m.index_id).is_some_and(index_is_covering);
                    read_index_range(ctx, m.index_id, db, start_inc, end_exc, is_covering)?
                }
            };
            ctx.explain.pushed_filters.push(format!("CompoundValue({})", m.index_name));
            for &ci in &m.eq_conjuncts {
                consumed[ci] = true;
                if m.has_cut_bound {
                    residual.push(conjuncts[ci].clone());
                }
            }
            if let Some(ti) = m.trailing_conjunct {
                consumed[ti] = true;
                if m.has_cut_bound {
                    residual.push(conjuncts[ti].clone());
                }
            }
            if keys.is_empty() {
                return Ok(StreamOp::empty());
            }
            index_lists.push(keys);
        }

        // Cost probes in a tracked read become dependencies themselves.
        // Use schema-only hints there, with a stable field tie-break so that
        // permuting AND terms does not silently widen the read set.
        // A lone conjunct has nothing to be ordered against.
        let estimate = conjuncts.len() > 1 && ctx.may_estimate();
        let mut remaining_indices = Vec::new();
        for (ci, c) in conjuncts.iter().enumerate() {
            if !consumed[ci] {
                let est = if estimate { estimate_conjunct_cost(ctx, *type_id, c)? } else { u64::MAX };
                remaining_indices.push((est, ci));
            }
        }
        if estimate {
            remaining_indices.sort_unstable();
        } else {
            remaining_indices.sort_by_cached_key(|&(_, ci)| {
                use FilterExpr::*;
                match &conjuncts[ci] {
                    Eq(field, _) => {
                        let unique = ctx.schema.indexes_for_type(*type_id).any(|idx| {
                            matches!(&idx.kind, IndexKind::Value { fields, unique: true, .. } if fields.as_slice() == [*field])
                        });
                        (if unique { 0 } else { 1 }, *field)
                    }
                    IsNull(field) | In(field, _) => (2, *field),
                    Range { field, .. } | StartsWith(field, _) => (3, *field),
                    Ne(field, _) | IsPresent(field) => (4, *field),
                    Contains(field, _) | Regex(field, _) => (5, *field),
                    SameIds { .. } | OfTypes(_) | HasLink { .. } | And(_) | Or(_) | Not(_) => (6, FieldId(0)),
                }
            });
        }

        for (est, ci) in remaining_indices {
            ctx.check_cancel()?;
            let c = &conjuncts[ci];
            // If we already have a small candidate list (<= 64 keys) and the next conjunct's
            // estimated posting size is much larger, skip the secondary index scan and
            // evaluate it as a fast residual predicate on the tiny candidate set!
            if let Some(min_existing) = index_lists.iter().map(Vec::len).min()
                && min_existing <= 64
                // mutant-skip: replace > with >= in eval_filter
                // Heuristic threshold (`512` vs `513`) choosing residual evaluation over secondary index scan; output is identical.
                && est > RESIDUAL_COST
            {
                residual.push(c.clone());
                continue;
            }
            // Most rows have most fields. Their index is worth reading in full
            // only as the first list, and a page that stops early on a plain
            // scan does better unless few rows have the field.
            let stops_early = keys.is_some() || limit_hint.is_some();
            if matches!(c, FilterExpr::IsPresent(_))
                && (!index_lists.is_empty() || stops_early && !matches_few_rows(ctx, *type_id, c)?)
            {
                residual.push(c.clone());
                continue;
            }
            if let Some((keys, needs_residual, label)) = try_pushdown_conjunct(ctx, *type_id, c)? {
                ctx.explain.pushed_filters.push(label);
                if keys.is_empty() {
                    return Ok(StreamOp::empty());
                }
                ctx.charge_heap(keys.len().saturating_mul(8))?;
                index_lists.push(keys);
                if needs_residual {
                    residual.push(c.clone());
                }
            } else {
                residual.push(c.clone());
            }
        }

        if !index_lists.is_empty() {
            ctx.check_cancel()?;
            let mut candidates = leapfrog_intersect(index_lists);
            if let Some(order) = keys {
                if let Some(after) = order.after {
                    candidates.retain(|&key| if order.reverse { key < after } else { key > after });
                }
                if order.reverse {
                    candidates.reverse();
                }
            }
            ctx.explain.residual_filters += residual.len();
            if candidates.is_empty() {
                return Ok(StreamOp::empty());
            }
            let pairs: Vec<(EntityKey, f64)> = candidates.into_iter().map(|k| (k, 0.0)).collect();
            let base = StreamOp::from_vec(pairs);
            if residual.is_empty() {
                return Ok(base.with_limit(limit_hint));
            }
            let res_expr = if residual.len() == 1 { residual.pop().unwrap() } else { FilterExpr::And(residual) };
            return Ok(base.filter(res_expr, false).with_limit(limit_hint));
        }
    }

    // Pipelined fallback: pull lazily from input stream and apply predicate per batch!
    let include_trashed = source_includes_trashed(input);
    let input_stream = match (keys, input) {
        (Some(order), LogicalNode::Source(source)) => {
            let label = if matches!(source, SourceSpec::Types { .. }) { "TypesKeyOrder" } else { "TypeKeyOrder" };
            ctx.explain.pushed_filters.push(label.to_string());
            eval_source(ctx, source, order, None)?
        }
        _ => eval_stream(ctx, input, None)?,
    };
    ctx.explain.residual_filters += 1;
    Ok(input_stream.filter(expr.clone(), include_trashed).with_limit(limit_hint))
}

fn try_pushdown_eq_value<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    type_id: TypeId,
    field: FieldId,
    val: &CanonicalValue,
    is_null_label: bool,
) -> Result<Option<(Vec<EntityKey>, bool, String)>> {
    let Some(idx) = ctx.find_ready_value_index_cached(type_id, field)? else {
        return Ok(None);
    };
    let Some(db) = ctx.open_index_ro(idx.id)? else {
        return Ok(None);
    };
    ctx.reads_index(idx);
    let is_single = matches!(&idx.kind, IndexKind::Value { fields, .. } if fields.len() == 1);
    let is_covering = index_is_covering(idx);
    let enc = value::encode_compound_values(&[val]);
    let keys = if is_single && !enc.is_cut {
        ctx.recorder.record_indexed_eq(idx.id, hash_canonical_value(val));
        if ctx.ext_ids.is_left() {
            let mut pairs_charge = 0usize;
            let pairs = {
                let room = ctx.ext_ids;
                let mut budget = ScanBudget::new(&mut pairs_charge, ctx.remaining_heap(), ctx.budgets.cancel);
                value::lookup_eq_with_ext_ids_budgeted(ctx.txn, db, &[val], is_covering, room, &mut budget)?
            };
            let mut out = Vec::with_capacity(pairs.len());
            for (ek, ext_id) in pairs {
                ctx.record_resolved_ext_id(ek, ext_id)?;
                out.push(ek);
            }
            out
        } else {
            let mut scan_charge = 0usize;
            let mut budget = ScanBudget::new(&mut scan_charge, ctx.remaining_heap(), ctx.budgets.cancel);
            value::lookup_eq_budgeted(ctx.txn, db, &[val], &mut budget)?
        }
    } else {
        match value::compute_compound_bounds(&[val], value::TrailingBound::None) {
            value::CompoundBounds::Range { start_inc, end_exc, .. } => {
                ctx.recorder.record_subdb_range(idx.id, &start_inc, &end_exc);
            }
            value::CompoundBounds::Empty => {
                ctx.recorder.record_subdb_range(idx.id, value::RANGE_MAIN.0, value::RANGE_MAIN.1);
            }
        }
        if ctx.ext_ids.is_left() {
            let mut pairs_charge = 0usize;
            let pairs = {
                let room = ctx.ext_ids;
                let mut budget = ScanBudget::new(&mut pairs_charge, ctx.remaining_heap(), ctx.budgets.cancel);
                value::scan_range_with_ext_ids_budgeted(
                    ctx.txn,
                    db,
                    Some((&[val], true)),
                    Some((&[val], true)),
                    false,
                    None,
                    is_covering,
                    room,
                    &mut budget,
                )?
            };
            let mut out = Vec::with_capacity(pairs.len());
            for (ek, ext_id) in pairs {
                ctx.record_resolved_ext_id(ek, ext_id)?;
                out.push(ek);
            }
            out
        } else {
            let mut scan_charge = 0usize;
            let mut budget = ScanBudget::new(&mut scan_charge, ctx.remaining_heap(), ctx.budgets.cancel);
            value::scan_range_budgeted(
                ctx.txn,
                db,
                Some((&[val], true)),
                Some((&[val], true)),
                false,
                None,
                &mut budget,
            )?
        }
    };
    let label = if is_null_label {
        format!("ValueIsNull({})", idx.name)
    } else if enc.is_cut {
        format!("ValueCutEq({})", idx.name)
    } else {
        format!("ValueEq({})", idx.name)
    };
    Ok(Some((keys, enc.is_cut, label)))
}

/// Attempts to push one `And` conjunct into a Ready Value index, Trigram index, or smaller-side `HasLink` adjacency!
/// Returns `Some((candidate_keys, needs_residual_verification, explain_label))`.
pub(super) fn try_pushdown_conjunct<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    type_id: TypeId,
    conjunct: &FilterExpr,
) -> Result<Option<(Vec<EntityKey>, bool, String)>> {
    match conjunct {
        FilterExpr::IsNull(field) => try_pushdown_eq_value(ctx, type_id, *field, &CanonicalValue::Null, true),
        FilterExpr::Eq(field, val) => {
            try_pushdown_eq_value(ctx, type_id, *field, val, matches!(val, CanonicalValue::Null))
        }
        FilterExpr::In(field, vals) => {
            if vals.is_empty() {
                return Ok(Some((Vec::new(), false, "EmptyIn".into())));
            }
            let Some(idx) = ctx.find_ready_value_index_cached(type_id, *field)? else {
                return Ok(None);
            };
            let Some(db) = ctx.open_index_ro(idx.id)? else {
                return Ok(None);
            };
            ctx.reads_index(idx);
            let is_single = matches!(&idx.kind, IndexKind::Value { fields, .. } if fields.len() == 1);
            let is_covering = index_is_covering(idx);
            let mut keys = Vec::new();
            let mut needs_residual = false;
            for v in vals {
                let enc = value::encode_compound_values(&[v]);
                needs_residual |= enc.is_cut;
                if is_single && !enc.is_cut {
                    ctx.recorder.record_indexed_eq(idx.id, hash_canonical_value(v));
                    if ctx.ext_ids.is_left() {
                        let mut tmp_charge = keys.len().saturating_mul(8);
                        let pairs = {
                            let room = ctx.ext_ids;
                            let mut budget = ScanBudget::new(&mut tmp_charge, ctx.remaining_heap(), ctx.budgets.cancel);
                            value::lookup_eq_with_ext_ids_budgeted(ctx.txn, db, &[v], is_covering, room, &mut budget)?
                        };
                        for (ek, ext_id) in pairs {
                            ctx.record_resolved_ext_id(ek, ext_id)?;
                            keys.push(ek);
                        }
                    } else {
                        let mut tmp_charge = keys.len().saturating_mul(8);
                        let mut budget = ScanBudget::new(&mut tmp_charge, ctx.remaining_heap(), ctx.budgets.cancel);
                        keys.extend(value::lookup_eq_budgeted(ctx.txn, db, &[v], &mut budget)?);
                    }
                } else {
                    match value::compute_compound_bounds(&[v], value::TrailingBound::None) {
                        value::CompoundBounds::Range { start_inc, end_exc, .. } => {
                            ctx.recorder.record_subdb_range(idx.id, &start_inc, &end_exc);
                        }
                        value::CompoundBounds::Empty => {
                            ctx.recorder.record_subdb_range(idx.id, value::RANGE_MAIN.0, value::RANGE_MAIN.1);
                        }
                    }
                    if ctx.ext_ids.is_left() {
                        let mut tmp_charge = keys.len().saturating_mul(8);
                        let pairs = {
                            let room = ctx.ext_ids;
                            let mut budget = ScanBudget::new(&mut tmp_charge, ctx.remaining_heap(), ctx.budgets.cancel);
                            value::scan_range_with_ext_ids_budgeted(
                                ctx.txn,
                                db,
                                Some((&[v], true)),
                                Some((&[v], true)),
                                false,
                                None,
                                is_covering,
                                room,
                                &mut budget,
                            )?
                        };
                        for (ek, ext_id) in pairs {
                            ctx.record_resolved_ext_id(ek, ext_id)?;
                            keys.push(ek);
                        }
                    } else {
                        let mut tmp_charge = keys.len().saturating_mul(8);
                        let mut budget = ScanBudget::new(&mut tmp_charge, ctx.remaining_heap(), ctx.budgets.cancel);
                        keys.extend(value::scan_range_budgeted(
                            ctx.txn,
                            db,
                            Some((&[v], true)),
                            Some((&[v], true)),
                            false,
                            None,
                            &mut budget,
                        )?);
                    }
                }
            }
            Ok(Some((keys, needs_residual, format!("ValueIn({})", idx.name))))
        }
        FilterExpr::Range { field, low, high } => {
            if low.is_none() && high.is_none() {
                return Ok(None);
            }
            if low.as_ref().is_some_and(|(v, _)| !crate::optimizer::bounds_comparable(v, v))
                || high.as_ref().is_some_and(|(v, _)| !crate::optimizer::bounds_comparable(v, v))
                || matches!((low, high), (Some((lv, _)), Some((hv, _))) if !crate::optimizer::bounds_comparable(lv, hv))
            {
                return Ok(Some((Vec::new(), false, "EmptyRange".into())));
            }
            let Some(idx) = ctx.find_ready_value_index_cached(type_id, *field)? else {
                return Ok(None);
            };
            let Some(db) = ctx.open_index_ro(idx.id)? else {
                return Ok(None);
            };
            ctx.reads_index(idx);
            let l_arr;
            let h_arr;
            let lo = match low {
                Some((v, inc)) => {
                    l_arr = [v];
                    Some((l_arr.as_slice(), *inc))
                }
                None => None,
            };
            let hi = match high {
                Some((v, inc)) => {
                    h_arr = [v];
                    Some((h_arr.as_slice(), *inc))
                }
                None => None,
            };
            let bounds = value::compute_compound_bounds(
                &[],
                value::TrailingBound::Range {
                    low: low.as_ref().map(|(v, inc)| (v, *inc)),
                    high: high.as_ref().map(|(v, inc)| (v, *inc)),
                },
            );
            let is_covering = index_is_covering(idx);
            let (keys, needs_residual) = match bounds {
                value::CompoundBounds::Range { start_inc, end_exc, has_cut_bound } => {
                    ctx.recorder.record_subdb_range(idx.id, &start_inc, &end_exc);
                    let ks = if ctx.ext_ids.is_left() {
                        let mut tmp_charge = 0usize;
                        let pairs = {
                            let room = ctx.ext_ids;
                            let mut budget = ScanBudget::new(&mut tmp_charge, ctx.remaining_heap(), ctx.budgets.cancel);
                            value::scan_range_with_ext_ids_budgeted(
                                ctx.txn,
                                db,
                                lo,
                                hi,
                                false,
                                None,
                                is_covering,
                                room,
                                &mut budget,
                            )?
                        };
                        let mut out = Vec::with_capacity(pairs.len());
                        for (ek, ext_id) in pairs {
                            ctx.record_resolved_ext_id(ek, ext_id)?;
                            out.push(ek);
                        }
                        out
                    } else {
                        let mut tmp_charge = 0usize;
                        let mut budget = ScanBudget::new(&mut tmp_charge, ctx.remaining_heap(), ctx.budgets.cancel);
                        value::scan_range_budgeted(ctx.txn, db, lo, hi, false, None, &mut budget)?
                    };
                    (ks, has_cut_bound)
                }
                value::CompoundBounds::Empty => (Vec::new(), false),
            };
            Ok(Some((keys, needs_residual, format!("ValueRange({})", idx.name))))
        }
        FilterExpr::StartsWith(field, prefix) => {
            let Some(idx) = ctx.find_ready_value_index_cached(type_id, *field)? else {
                return Ok(None);
            };
            let Some(db) = ctx.open_index_ro(idx.id)? else {
                return Ok(None);
            };
            ctx.reads_index(idx);
            let is_covering = index_is_covering(idx);
            let (keys, needs_residual) =
                match value::compute_compound_bounds(&[], value::TrailingBound::StartsWith(prefix)) {
                    value::CompoundBounds::Range { start_inc, end_exc, has_cut_bound } => {
                        ctx.recorder.record_subdb_range(idx.id, &start_inc, &end_exc);
                        let ks = if ctx.ext_ids.is_left() {
                            let mut tmp_charge = 0usize;
                            let pairs = {
                                let room = ctx.ext_ids;
                                let mut budget =
                                    ScanBudget::new(&mut tmp_charge, ctx.remaining_heap(), ctx.budgets.cancel);
                                value::scan_prefix_string_with_ext_ids_budgeted(
                                    ctx.txn,
                                    db,
                                    prefix,
                                    None,
                                    is_covering,
                                    room,
                                    &mut budget,
                                )?
                            };
                            let mut out = Vec::with_capacity(pairs.len());
                            for (ek, ext_id) in pairs {
                                ctx.record_resolved_ext_id(ek, ext_id)?;
                                out.push(ek);
                            }
                            out
                        } else {
                            let mut tmp_charge = 0usize;
                            let mut budget = ScanBudget::new(&mut tmp_charge, ctx.remaining_heap(), ctx.budgets.cancel);
                            value::scan_prefix_string_budgeted(ctx.txn, db, prefix, None, &mut budget)?
                        };
                        (ks, has_cut_bound)
                    }
                    value::CompoundBounds::Empty => (Vec::new(), false),
                };
            Ok(Some((keys, needs_residual, format!("ValuePrefix({})", idx.name))))
        }
        FilterExpr::Contains(field, needle) => {
            let trigs = trigram::extract_trigrams(needle);
            if trigs.is_empty() {
                return Ok(None);
            }
            let Some(idx) = ctx.find_ready_trigram_index_cached(type_id, *field)? else {
                return Ok(None);
            };
            let Some(db) = ctx.open_index_ro(idx.id)? else {
                return Ok(None);
            };
            ctx.reads_index(idx);
            ctx.recorder.record_subdb_range(idx.id, trigram::RANGE_ALL.0, trigram::RANGE_ALL.1);
            let mut tmp_charge = 0usize;
            let keys = {
                let mut budget = ScanBudget::new(&mut tmp_charge, ctx.remaining_heap(), ctx.budgets.cancel);
                trigram::intersect_trigrams_budgeted(ctx.txn, db, &trigs, &mut budget)?
            };
            Ok(Some((keys, true, format!("TrigramContains({})", idx.name))))
        }
        FilterExpr::Regex(field, pattern) => {
            let alternatives = extract_regex_trigrams(pattern);
            if alternatives.is_empty() {
                return Ok(None);
            }
            let Some(idx) = ctx.find_ready_trigram_index_cached(type_id, *field)? else {
                return Ok(None);
            };
            let Some(db) = ctx.open_index_ro(idx.id)? else {
                return Ok(None);
            };
            ctx.reads_index(idx);
            ctx.recorder.record_subdb_range(idx.id, trigram::RANGE_ALL.0, trigram::RANGE_ALL.1);
            let mut tmp_charge = 0usize;
            let keys = {
                let mut budget = ScanBudget::new(&mut tmp_charge, ctx.remaining_heap(), ctx.budgets.cancel);
                let mut keys = Vec::new();
                for trigrams in &alternatives {
                    keys.extend(trigram::intersect_trigrams_budgeted(ctx.txn, db, trigrams, &mut budget)?);
                }
                keys.sort_unstable();
                keys.dedup();
                keys
            };
            Ok(Some((keys, true, format!("TrigramRegex({})", idx.name))))
        }
        FilterExpr::HasLink { rel_kinds, dir, target: Some(target_key) } => {
            ctx.starts_at("Links");
            // Drive-from-smaller-side for `HasLink { target: X }`: verify target is live & record dependency!
            if !is_entity_visible(ctx, *target_key, false)? {
                return Ok(Some((Vec::new(), false, "HasLinkDriveFromTarget".into())));
            }
            let rev_dir = match dir {
                EdgeDir::Out => EdgeDir::In,
                EdgeDir::In => EdgeDir::Out,
                EdgeDir::Both => EdgeDir::Both,
            };
            ctx.recorder.record_edge_adj(*target_key, rel_kinds, rev_dir);
            let empty_mask = FieldMask::empty();
            let mut peers: Vec<EntityKey> = Vec::new();
            let mut peers_charged = 0usize;
            {
                let mut cur = ctx.txn.cursor(ctx.dbs.adj)?;
                if matches!(rev_dir, EdgeDir::In | EdgeDir::Both) {
                    visit_adj_in_with_cursor(&mut cur, *target_key, rel_kinds, |src, _, _| {
                        ctx.check_cancel()?;
                        ctx.charge_heap(8)?;
                        peers_charged = peers_charged.saturating_add(8);
                        peers.push(src);
                        Ok(())
                    })?;
                }
                if matches!(rev_dir, EdgeDir::Out | EdgeDir::Both) {
                    visit_adj_out_with_cursor(&mut cur, *target_key, rel_kinds, |dst, _, _| {
                        ctx.check_cancel()?;
                        ctx.charge_heap(8)?;
                        peers_charged = peers_charged.saturating_add(8);
                        peers.push(dst);
                        Ok(())
                    })?;
                }
            }
            ctx.explain.links_scanned += peers.len() as u64;
            let mut linked = Vec::new();
            for peer in peers {
                ctx.check_cancel()?;
                // Record liveness/trash dependency for EVERY adjacent neighbor inspected!
                ctx.recorder.record_point_entity(peer, &empty_mask);
                if let Some((tid, trashed)) = ctx.read_header_meta(peer)?
                    && tid == type_id
                    && !trashed
                {
                    linked.push(peer);
                }
            }
            ctx.heap_used = ctx.heap_used.saturating_sub(peers_charged);
            Ok(Some((linked, false, "HasLinkDriveFromTarget".into())))
        }
        FilterExpr::IsPresent(field) => {
            let Some(idx) = ctx.find_ready_value_index_cached(type_id, *field)? else {
                return Ok(None);
            };
            let Some(db) = ctx.open_index_ro(idx.id)? else {
                return Ok(None);
            };
            ctx.reads_index(idx);
            let (lo, hi) = PRESENT_RANGE;
            let keys = read_index_range(ctx, idx.id, db, lo.to_vec(), hi.to_vec(), index_is_covering(idx))?;
            // The caller charges for the list that it keeps.
            ctx.heap_used -= keys.len() * size_of::<EntityKey>();
            Ok(Some((keys, false, format!("ValueIsPresent({})", idx.name))))
        }
        FilterExpr::Ne(..)
        | FilterExpr::SameIds { .. }
        | FilterExpr::OfTypes(..)
        | FilterExpr::HasLink { target: None, .. }
        | FilterExpr::And(..)
        | FilterExpr::Or(..)
        | FilterExpr::Not(..) => Ok(None),
    }
}

/// Shared subject/neighbor visibility check used uniformly across edge and graph operators.
pub(super) fn is_entity_visible<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    key: EntityKey,
    include_trashed: bool,
) -> Result<bool> {
    ctx.recorder.record_point_entity(key, &FieldMask::empty());
    let cached = if let Some(&entry) = ctx.visibility_cache.get(&key) {
        entry
    } else {
        let state = ctx.read_header_meta(key)?.map(|(_, trashed)| trashed);
        // mutant-skip: replace < with (==|>|<=) in is_entity_visible
        // Performance cache cap: bounded memoization over immutable snapshot visibility has no semantic effect.
        if ctx.visibility_cache.len() < 8_192 {
            ctx.visibility_cache.insert(key, state);
        }
        state
    };
    let Some(trashed) = cached else {
        return Ok(false);
    };
    Ok(include_trashed || !trashed)
}

pub(super) enum LazyPackedRow<'a> {
    Unloaded,
    Missing,
    CachedHit(PackedRowLayout),
    Loaded { raw: KvBytes<'a>, layout: PackedRowLayout },
}

impl<'a> LazyPackedRow<'a> {
    fn load<'b, R: KvRead>(
        &'b mut self,
        txn: &'a R,
        entities_db: SubDbHandle,
        rows_scanned: &mut u64,
        key: EntityKey,
    ) -> Result<Option<PackedRowRef<'b>>> {
        match self {
            LazyPackedRow::Missing => Ok(None),
            LazyPackedRow::CachedHit(_) => unreachable!("CachedHit handled via raw_row_cache"),
            LazyPackedRow::Loaded { raw, layout } => Ok(Some(layout.bind(raw)?)),
            LazyPackedRow::Unloaded => match txn.get(entities_db, &key.to_ne_bytes())? {
                None => {
                    *self = LazyPackedRow::Missing;
                    Ok(None)
                }
                Some(raw) => {
                    // Validate and extract offsets ONCE; subsequent conjuncts re-bind in O(1).
                    let layout = PackedRowLayout::parse(&raw)?;
                    *rows_scanned += 1;
                    *self = LazyPackedRow::Loaded { raw, layout };
                    match self {
                        LazyPackedRow::Loaded { raw, layout } => Ok(Some(layout.bind(raw)?)),
                        _ => unreachable!(),
                    }
                }
            },
        }
    }
}

pub(super) fn eval_predicate_field<'a, R: KvRead, T>(
    ctx: &mut ExecCtx<'a, R>,
    key: EntityKey,
    field: FieldId,
    lazy_row: &mut LazyPackedRow<'a>,
    eval: impl FnOnce(Option<ValueView<'_>>, &FxHashMap<String, Regex>) -> Result<T>,
) -> Result<Option<T>> {
    let Some(field) = ctx.resolve_slot(key, field)? else {
        return Ok(Some(eval(None, &ctx.regex_cache)?));
    };
    let mut mask = FieldMask::empty();
    mask.insert(field);
    ctx.recorder.record_point_entity(key, &mask);
    let row = if let Some(raw) = ctx.raw_row_cache.get(&key) {
        if !matches!(lazy_row, LazyPackedRow::CachedHit(_)) {
            *lazy_row = LazyPackedRow::CachedHit(PackedRowLayout::parse(raw)?);
            ctx.explain.rows_scanned += 1;
        }
        let LazyPackedRow::CachedHit(layout) = lazy_row else { unreachable!() };
        layout.bind(raw)?
    } else if let Some(row) = lazy_row.load(ctx.txn, ctx.dbs.entities, &mut ctx.explain.rows_scanned, key)? {
        row
    } else {
        return Ok(None);
    };
    let mut used = 0;
    let mut budget = ScanBudget::new(&mut used, ctx.remaining_heap(), ctx.budgets.cancel);
    let decoded = match row.probe_field_dir(field)? {
        None => None,
        Some(FieldDirProbe::Inline { fflags, val_off }) => {
            Some(row.decode_inline_dir_hit_budgeted(fflags, val_off, &mut budget)?)
        }
        Some(FieldDirProbe::SpilledBlob { expected_len }) => {
            let value = ctx
                .txn
                .get_with(ctx.dbs.blobs, &blob_key(key, field), |raw| {
                    elmdb_engine::row::decode_spilled_blob_budgeted(expected_len, raw, None, &mut budget)
                })?
                .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, format!("missing blob for {field:?}")))?;
            Some(DecodedFieldRef::Owned(value))
        }
    };
    let view = decoded.as_ref().map(|d| match d {
        DecodedFieldRef::Borrowed(vr) => ValueView::Ref(*vr),
        DecodedFieldRef::Owned(cv) => ValueView::Canon(cv),
    });
    Ok(Some(eval(view, &ctx.regex_cache)?))
}

/// A filter prepared for checking many rows: each `In` list is sorted and has no duplicates, and
/// each `Contains` needle has its case folded.
pub(super) struct RowFilter(pub(super) FilterExpr);

impl RowFilter {
    pub(super) fn new(mut expr: FilterExpr) -> Self {
        fn prepare(expr: &mut FilterExpr) {
            match expr {
                FilterExpr::In(_, values) => {
                    values.sort_by(compare_values_total);
                    values.dedup_by(|a, b| compare_values_total(a, b).is_eq());
                }
                FilterExpr::Contains(_, needle) => *needle = trigram::fold_case(needle),
                FilterExpr::And(parts) | FilterExpr::Or(parts) => parts.iter_mut().for_each(prepare),
                FilterExpr::Not(inner) => prepare(inner),
                FilterExpr::Eq(..)
                | FilterExpr::Ne(..)
                | FilterExpr::SameIds { .. }
                | FilterExpr::Range { .. }
                | FilterExpr::IsPresent(..)
                | FilterExpr::IsNull(..)
                | FilterExpr::StartsWith(..)
                | FilterExpr::Regex(..)
                | FilterExpr::OfTypes(..)
                | FilterExpr::HasLink { .. } => {}
            }
        }
        prepare(&mut expr);
        Self(expr)
    }
}

pub(super) fn eval_predicate<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    key: EntityKey,
    filter: &RowFilter,
    include_trashed: bool,
) -> Result<bool> {
    let mut lazy_row = LazyPackedRow::Unloaded;
    let passed = eval_predicate_with_row(ctx, key, filter, include_trashed, &mut lazy_row)?;
    if passed && let LazyPackedRow::Loaded { raw, .. } = lazy_row {
        ctx.cache_raw_row(key, raw);
    }
    Ok(passed)
}

pub(super) fn eval_predicate_with_row<'a, R: KvRead>(
    ctx: &mut ExecCtx<'a, R>,
    key: EntityKey,
    filter: &RowFilter,
    include_trashed: bool,
    lazy_row: &mut LazyPackedRow<'a>,
) -> Result<bool> {
    eval_prepared(ctx, key, &filter.0, include_trashed, lazy_row)
}

fn eval_prepared<'a, R: KvRead>(
    ctx: &mut ExecCtx<'a, R>,
    key: EntityKey,
    expr: &FilterExpr,
    include_trashed: bool,
    lazy_row: &mut LazyPackedRow<'a>,
) -> Result<bool> {
    match expr {
        FilterExpr::Eq(field, target) => {
            Ok(eval_predicate_field(ctx, key, *field, lazy_row, |val_opt, _| match val_opt {
                Some(v) => Ok(value_view_equal(v, target)),
                None => Ok(matches!(target, CanonicalValue::Null)),
            })?
            .unwrap_or(false))
        }
        FilterExpr::Ne(field, target) => {
            let eq = eval_predicate_field(ctx, key, *field, lazy_row, |val_opt, _| match val_opt {
                Some(v) => Ok(value_view_equal(v, target)),
                None => Ok(matches!(target, CanonicalValue::Null)),
            })?
            .unwrap_or(false);
            Ok(!eq)
        }
        FilterExpr::In(field, targets) => Ok(eval_predicate_field(ctx, key, *field, lazy_row, |val_opt, _| {
            let val = val_opt.unwrap_or(ValueView::Ref(ScalarRef::Null));
            Ok(sorted_values_contain(targets, val))
        })?
        .unwrap_or(false)),
        FilterExpr::SameIds { field, live, bare } => {
            Ok(eval_predicate_field(ctx, key, *field, lazy_row, |val_opt, _| {
                Ok(matches!(val_opt, Some(ValueView::Canon(stored)) if shows_same_ids(stored, live, bare)))
            })?
            .unwrap_or(false))
        }
        FilterExpr::Range { field, low, high } => {
            Ok(eval_predicate_field(ctx, key, *field, lazy_row, |val_opt, _| {
                let Some(val) = val_opt else { return Ok(false) };
                if val.is_null() {
                    return Ok(false);
                }
                if let Some((lb, inc)) = low {
                    match compare_value_view(val, lb) {
                        Some(Ordering::Less) => return Ok(false),
                        Some(Ordering::Equal) if !inc => return Ok(false),
                        None => return Ok(false),
                        _ => {}
                    }
                }
                if let Some((hb, inc)) = high {
                    match compare_value_view(val, hb) {
                        Some(Ordering::Greater) => return Ok(false),
                        Some(Ordering::Equal) if !inc => return Ok(false),
                        None => return Ok(false),
                        _ => {}
                    }
                }
                Ok(true)
            })?
            .unwrap_or(false))
        }
        FilterExpr::StartsWith(field, prefix) => Ok(eval_predicate_field(ctx, key, *field, lazy_row, |val_opt, _| {
            Ok(val_opt.and_then(ValueView::as_str).is_some_and(|s| s.starts_with(prefix.as_str())))
        })?
        .unwrap_or(false)),
        FilterExpr::Contains(field, low_needle) => {
            Ok(eval_predicate_field(ctx, key, *field, lazy_row, |val_opt, _| match val_opt {
                Some(ValueView::Ref(ScalarRef::String(s))) => Ok(trigram::fold_case(s).contains(low_needle.as_str())),
                Some(ValueView::Canon(CanonicalValue::String(s))) => {
                    Ok(trigram::fold_case(s).contains(low_needle.as_str()))
                }
                Some(ValueView::Canon(CanonicalValue::Array(items))) => Ok(items.iter().any(
                    |it| matches!(it, CanonicalValue::String(s) if trigram::fold_case(s).contains(low_needle.as_str())),
                )),
                _ => Ok(false),
            })?
            .unwrap_or(false))
        }
        FilterExpr::Regex(field, pattern) => Ok(eval_predicate_field(ctx, key, *field, lazy_row, |value, regexes| {
            let re = regexes.get(pattern).ok_or_else(|| {
                ElmdbError::new(ErrorCode::Internal, format!("missing precompiled regex '{pattern}'"))
            })?;
            Ok(match value {
                Some(ValueView::Canon(CanonicalValue::Array(items))) => {
                    items.iter().any(|it| matches!(it, CanonicalValue::String(s) if re.is_match(s)))
                }
                Some(v) => v.as_str().is_some_and(|s| re.is_match(s)),
                None => false,
            })
        })?
        .unwrap_or(false)),
        FilterExpr::IsNull(field) => Ok(eval_predicate_field(ctx, key, *field, lazy_row, |val_opt, _| {
            Ok(val_opt.is_none_or(ValueView::is_null))
        })?
        .unwrap_or(false)),
        FilterExpr::IsPresent(field) => {
            let is_null = eval_predicate_field(ctx, key, *field, lazy_row, |val_opt, _| {
                Ok(val_opt.is_none_or(ValueView::is_null))
            })?
            .unwrap_or(false);
            Ok(!is_null)
        }
        // Nothing to follow: an entity keeps its type, and where it came from follows that it is there.
        FilterExpr::OfTypes(types) => {
            Ok(ctx.read_header_meta(key)?.is_some_and(|(type_id, _)| types.contains(&type_id)))
        }
        FilterExpr::HasLink { rel_kinds, dir, target } => {
            if !is_entity_visible(ctx, key, include_trashed)? {
                return Ok(false);
            }
            if let Some(t) = target
                && !is_entity_visible(ctx, *t, include_trashed)?
            {
                return Ok(false);
            }
            ctx.recorder.record_edge_adj(key, rel_kinds, *dir);
            let mut cur = ctx.txn.cursor(ctx.dbs.adj)?;
            let mut matches_peer = |peer, _, _| {
                ctx.check_cancel()?;
                ctx.explain.links_scanned += 1;
                if let Some(target) = target {
                    // Visibility and the point dependency were established above.
                    return Ok(*target == peer);
                }
                is_entity_visible(ctx, peer, include_trashed)
            };
            if matches!(dir, EdgeDir::Out | EdgeDir::Both)
                && any_adj_out_with_cursor(&mut cur, key, rel_kinds, &mut matches_peer)?
            {
                return Ok(true);
            }
            if matches!(dir, EdgeDir::In | EdgeDir::Both) {
                return any_adj_in_with_cursor(&mut cur, key, rel_kinds, matches_peer);
            }
            Ok(false)
        }
        FilterExpr::And(parts) => {
            for p in parts {
                if !eval_prepared(ctx, key, p, include_trashed, lazy_row)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        FilterExpr::Or(parts) => {
            for p in parts {
                if eval_prepared(ctx, key, p, include_trashed, lazy_row)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        FilterExpr::Not(inner) => Ok(!eval_prepared(ctx, key, inner, include_trashed, lazy_row)?),
    }
}
