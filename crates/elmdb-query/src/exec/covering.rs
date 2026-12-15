use super::*;

pub(super) fn field_decode_hint(kind: &FieldKind) -> Option<ValueDecodeHint> {
    match kind {
        FieldKind::Boolean => Some(ValueDecodeHint::Bool),
        FieldKind::Integer | FieldKind::Int64 => Some(ValueDecodeHint::Int),
        FieldKind::Timestamp => Some(ValueDecodeHint::Timestamp),
        FieldKind::Ref { .. } => Some(ValueDecodeHint::Ref),
        FieldKind::String | FieldKind::Enum(_) => Some(ValueDecodeHint::String),
        FieldKind::Bytes => Some(ValueDecodeHint::Bytes),
        FieldKind::Number | FieldKind::List(_) | FieldKind::Object | FieldKind::Any => None,
    }
}

#[inline]
pub(super) fn index_is_covering(def: &IndexDef) -> bool {
    matches!(&def.kind, IndexKind::Value { include, .. } if !include.is_empty())
}

pub(super) fn apply_preview_truncation(
    val: &mut CanonicalValue,
    fid: FieldId,
    preview_fields: &BTreeMap<FieldId, u16>,
) {
    if let Some(&max_bytes) = preview_fields.get(&fid)
        && let CanonicalValue::String(s) = val
    {
        let prefix_len = elmdb_projections::truncate_utf8_prefix(s, max_bytes as usize).len();
        s.truncate(prefix_len);
    }
}

pub(super) fn extract_bound_eq_vals<'a>(
    conjuncts: &'a [FilterExpr],
    eq_conjuncts: &[usize],
) -> Vec<&'a CanonicalValue> {
    let mut vals = Vec::with_capacity(eq_conjuncts.len());
    for &ci in eq_conjuncts {
        match &conjuncts[ci] {
            FilterExpr::Eq(_, v) => vals.push(v),
            FilterExpr::IsNull(_) => vals.push(&CanonicalValue::Null),
            _ => {}
        }
    }
    vals
}

/// Attempts to serve `TerminalSpec::Rows { fields, preview_fields }` via a single-partition covering
/// `Value` index scan (`0` aux spillover probes!), decoding requested key fields from `TAG_MAIN`
/// keys and non-key `INCLUDE` fields from inline-capped (`<= 900 B`) `TAG_MAIN` covering values,
/// fetching from primary `dbs.entities` ONLY for individual rows whose requested field was `cut`
/// (`> 240 B`), ambiguous `(optional && nullable)` `Null`, or marked `Deferred` (`ReadFromPrimary`).
pub(super) fn try_covering_rows<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    input: &LogicalNode,
    fields: Option<&FieldMask>,
    preview_fields: &BTreeMap<FieldId, u16>,
) -> Result<Option<Vec<ProjectedRow>>> {
    if ctx.force_unoptimized {
        return Ok(None);
    }

    // Match:
    // - `Filter(Source(Type))`
    // - `OrderSlice(Filter(Source(Type)), Field { locale: None }, None | Offset | Field, limit)`
    // - `OrderSlice(Source(Type), Field { locale: None }, None | Offset | Field, limit)`
    let (type_id, conjuncts, order_field, order_dir, offset, keyset_after, limit) = match input {
        LogicalNode::Filter { input: src, expr } => {
            let LogicalNode::Source(SourceSpec::Type { type_id, include_trashed: false }) = src.as_ref() else {
                return Ok(None);
            };
            let mut cs = Vec::new();
            flatten_and(expr, &mut cs);
            (*type_id, cs, None, None, 0u64, None, None)
        }
        LogicalNode::OrderSlice {
            input: inner,
            order: OrderSpec::Field { field, dir, locale: None },
            after,
            limit,
        } => {
            let (off, ks) = match after {
                None => (0u64, None),
                Some(Cursor::Offset(o)) => (*o, None),
                Some(Cursor::Field { value, key }) => (0u64, Some((value, *key))),
                Some(Cursor::EntityKey(_) | Cursor::Score { .. } | Cursor::Occurrence { .. }) => return Ok(None),
            };
            match inner.as_ref() {
                LogicalNode::Filter { input: src, expr } => {
                    let LogicalNode::Source(SourceSpec::Type { type_id, include_trashed: false }) = src.as_ref() else {
                        return Ok(None);
                    };
                    let mut cs = Vec::new();
                    flatten_and(expr, &mut cs);
                    (*type_id, cs, Some(*field), Some(*dir), off, ks, *limit)
                }
                LogicalNode::Source(SourceSpec::Type { type_id, include_trashed: false }) => {
                    (*type_id, Vec::new(), Some(*field), Some(*dir), off, ks, *limit)
                }
                _ => return Ok(None),
            }
        }
        _ => return Ok(None),
    };
    let cap = limit.unwrap_or(u64::MAX).min(usize::MAX as u64) as usize;
    let reverse = order_dir == Some(OrderDir::Desc);

    let Some(tdef) = ctx.schema.type_by_id(type_id) else {
        return Ok(None);
    };

    let (requested_fields, record_all_fields): (Vec<FieldId>, bool) = match fields {
        Some(fm) => (fm.iter(), false),
        None => {
            if tdef.fields().iter().any(|fd| fd.archived) {
                return Ok(None);
            }
            (tdef.fields().iter().map(|fd| fd.id).collect(), true)
        }
    };

    #[derive(Clone, Copy)]
    enum KeyNullMode {
        Impossible,
        AlwaysAbsent,
        AlwaysNull,
        DeferToPrimary,
    }

    #[derive(Clone, Copy)]
    enum CoveringColSource {
        Key { col_idx: usize, hint: ValueDecodeHint, null_mode: KeyNullMode },
        Include { inc_idx: usize },
    }
    type CoveringColPlan = Vec<(FieldId, CoveringColSource)>;

    let build_col_plan = |index_fields: &[FieldId], include: &[FieldId]| -> Option<CoveringColPlan> {
        if record_all_fields && include.is_empty() {
            return None;
        }
        let mut specs = Vec::with_capacity(requested_fields.len());
        for &fid in &requested_fields {
            if let Some(col_idx) = index_fields.iter().position(|&f| f == fid) {
                let fdef = tdef.field_by_id(fid)?;
                let hint = field_decode_hint(&fdef.kind)?;
                let null_mode = match (fdef.optional, fdef.nullable) {
                    (false, false) => KeyNullMode::Impossible,
                    (true, false) => KeyNullMode::AlwaysAbsent,
                    (false, true) => KeyNullMode::AlwaysNull,
                    (true, true) => KeyNullMode::DeferToPrimary,
                };
                specs.push((fid, CoveringColSource::Key { col_idx, hint, null_mode }));
            } else {
                let inc_idx = include.iter().position(|&f| f == fid)?;
                specs.push((fid, CoveringColSource::Include { inc_idx }));
            }
        }
        Some(specs)
    };

    let mut defer_topk_record = false;
    let (
        index_id,
        db,
        index_name,
        idx_fields,
        eq_conjuncts,
        col_plan,
        include_len,
        idx_preview,
        order_col_spec,
        byte_range,
    ) = if !conjuncts.is_empty() {
        struct BestCompoundCovering {
            score: crate::optimizer::CompoundMatchScore,
            store_ext_id: bool,
            include_len: usize,
            preview_field: Option<(FieldId, u16)>,
            matched: CompoundIndexMatch,
            plan: CoveringColPlan,
        }
        let cached_cov = ctx.cached_strategy.and_then(|s| match &s.order_plan {
            Some(OrderPlan::CompoundValueOrder(index_id)) => {
                let def = ctx.schema.index_by_id(*index_id)?;
                if def.type_id != type_id {
                    return None;
                }
                let IndexKind::Value { fields: idx_fields, store_ext_id, include, preview_field, .. } = &def.kind
                else {
                    return None;
                };
                let plan = build_col_plan(idx_fields, include)?;
                let (score, m) = match_compound_value_index_def(def, &conjuncts, order_field)?;
                if !m.covers_all_conjuncts_exact(conjuncts.len()) || (order_field.is_some() && !m.order_aligned) {
                    return None;
                }
                Some(BestCompoundCovering {
                    score,
                    store_ext_id: *store_ext_id,
                    include_len: include.len(),
                    preview_field: *preview_field,
                    matched: m,
                    plan,
                })
            }
            _ => None,
        });
        let chosen = if let Some(c) = cached_cov
            && ctx.is_index_ready(c.matched.index_id)?
        {
            Some(c)
        } else {
            let mut best: Option<BestCompoundCovering> = None;
            for def in &ctx.schema.indexes {
                if def.type_id != type_id {
                    continue;
                }
                let IndexKind::Value { fields: idx_fields, store_ext_id, include, preview_field, .. } = &def.kind
                else {
                    continue;
                };
                let Some(plan) = build_col_plan(idx_fields, include) else {
                    continue;
                };
                let Some((score, m)) = match_compound_value_index_def(def, &conjuncts, order_field) else {
                    continue;
                };
                if !m.covers_all_conjuncts_exact(conjuncts.len()) || (order_field.is_some() && !m.order_aligned) {
                    continue;
                }
                if !ctx.is_index_ready(def.id)? {
                    continue;
                }
                let inc_len = include.len();
                if best.as_ref().is_none_or(|b| {
                    (score, *store_ext_id, std::cmp::Reverse(inc_len))
                        > (b.score, b.store_ext_id, std::cmp::Reverse(b.include_len))
                }) {
                    best = Some(BestCompoundCovering {
                        score,
                        store_ext_id: *store_ext_id,
                        include_len: inc_len,
                        preview_field: *preview_field,
                        matched: m,
                        plan,
                    });
                }
            }
            best
        };
        let Some(BestCompoundCovering { matched: m, plan: col_plan, include_len, preview_field, .. }) = chosen else {
            return Ok(None);
        };
        let Some(db) = ctx.open_index_ro(m.index_id)? else {
            return Ok(None);
        };
        let order_col_spec = order_field.and_then(|of| {
            let col_idx = m.index_fields.iter().position(|&f| f == of)?;
            let hint = field_decode_hint(&tdef.field_by_id(of)?.kind);
            Some((col_idx, hint))
        });
        (
            m.index_id,
            db,
            m.index_name,
            m.index_fields,
            m.eq_conjuncts,
            col_plan,
            include_len,
            preview_field,
            order_col_spec,
            m.byte_range,
        )
    } else if let Some(of) = order_field {
        struct BestSingleCovering<'a> {
            idx: &'a IndexDef,
            plan: CoveringColPlan,
            store_ext_id: bool,
            include_len: usize,
            preview_field: Option<(FieldId, u16)>,
        }
        let cached_idx = ctx.cached_strategy.and_then(|s| match &s.order_plan {
            Some(OrderPlan::ValueIndex(index_id)) => {
                let idx = ctx.schema.index_by_id(*index_id)?;
                if idx.type_id != type_id {
                    return None;
                }
                let IndexKind::Value { fields: idx_fields, store_ext_id, include, preview_field, .. } = &idx.kind
                else {
                    return None;
                };
                if idx_fields.as_slice() != [of] {
                    return None;
                }
                let plan = build_col_plan(idx_fields, include)?;
                Some(BestSingleCovering {
                    idx,
                    plan,
                    store_ext_id: *store_ext_id,
                    include_len: include.len(),
                    preview_field: *preview_field,
                })
            }
            _ => None,
        });
        let chosen: Option<BestSingleCovering<'_>> = if let Some(c) = cached_idx
            && ctx.is_index_ready(c.idx.id)?
        {
            Some(c)
        } else {
            let mut best: Option<BestSingleCovering<'_>> = None;
            for idx in &ctx.schema.indexes {
                if idx.type_id != type_id {
                    continue;
                }
                let IndexKind::Value { fields: idx_fields, store_ext_id, include, preview_field, .. } = &idx.kind
                else {
                    continue;
                };
                if idx_fields.as_slice() != [of] {
                    continue;
                }
                let Some(plan) = build_col_plan(idx_fields, include) else {
                    continue;
                };
                if !ctx.is_index_ready(idx.id)? {
                    continue;
                }
                let inc_len = include.len();
                if best.as_ref().is_none_or(|b| {
                    (*store_ext_id, std::cmp::Reverse(inc_len)) > (b.store_ext_id, std::cmp::Reverse(b.include_len))
                }) {
                    best = Some(BestSingleCovering {
                        idx,
                        plan,
                        store_ext_id: *store_ext_id,
                        include_len: inc_len,
                        preview_field: *preview_field,
                    });
                }
            }
            best
        };
        let Some(BestSingleCovering { idx, plan: col_plan, include_len, preview_field, .. }) = chosen else {
            return Ok(None);
        };
        let Some(db) = ctx.open_index_ro(idx.id)? else {
            return Ok(None);
        };
        if offset == 0
            && keyset_after.is_none()
            && !ctx.recorder.is_noop()
            && limit.is_some()
            && cap > 0
            && cap <= TOP_K_HEAP_THRESHOLD
        {
            defer_topk_record = true;
        }
        let order_col_spec = Some((0usize, tdef.field_by_id(of).and_then(|fd| field_decode_hint(&fd.kind))));
        (
            idx.id,
            db,
            idx.name.clone(),
            vec![of],
            Vec::new(),
            col_plan,
            include_len,
            preview_field,
            order_col_spec,
            Some((value::RANGE_MAIN.0.to_vec(), value::RANGE_MAIN.1.to_vec())),
        )
    } else {
        return Ok(None);
    };

    let Some((base_start_inc, base_end_exc)) = byte_range else {
        ctx.recorder.record_subdb_range(index_id, value::RANGE_MAIN.0, value::RANGE_MAIN.1);
        if order_field.is_some() {
            ctx.explain.order_pushdown = Some(index_name);
        }
        ctx.explain.pushed_filters.push("CoveringRows".to_string());
        return Ok(Some(Vec::new()));
    };

    let (start_inc, end_exc, cut_filter) = if let Some((cursor_val, after_key)) = keyset_after {
        let eq_vals = extract_bound_eq_vals(&conjuncts, &eq_conjuncts);
        let const_order_val = if eq_conjuncts.len() == idx_fields.len()
            && let Some(of) = order_field
        {
            idx_fields.iter().position(|&f| f == of).and_then(|pos| eq_vals.get(pos).copied())
        } else {
            None
        };
        match value::tighten_value_keyset_bounds(
            &base_start_inc,
            &base_end_exc,
            &eq_vals,
            const_order_val,
            cursor_val,
            after_key,
            reverse,
        ) {
            value::ValueKeysetBounds::Range { start_inc, end_exc, cut_filter } => (start_inc, end_exc, cut_filter),
            value::ValueKeysetBounds::Empty => {
                ctx.recorder.record_subdb_range(index_id, &base_start_inc, &base_end_exc);
                if order_field.is_some() {
                    ctx.explain.order_pushdown = Some(index_name);
                }
                ctx.explain.pushed_filters.push("CoveringRows".to_string());
                return Ok(Some(Vec::new()));
            }
        }
    } else {
        (base_start_inc, base_end_exc, None)
    };

    if !defer_topk_record {
        ctx.recorder.record_subdb_range(index_id, &start_inc, &end_exc);
    }
    if cap == 0 {
        if order_field.is_some() {
            ctx.explain.order_pushdown = Some(index_name);
        }
        ctx.explain.pushed_filters.push("CoveringRows".to_string());
        return Ok(Some(Vec::new()));
    }

    let mut cur = if order_field.is_some() {
        ValueIndexChunkCursor::with_order(start_inc, end_exc, reverse, ctx.dbs, idx_fields, cut_filter)
    } else {
        ValueIndexChunkCursor::new(start_inc, end_exc, reverse)
    };
    if offset > 0 {
        cur.skip_offset(ctx.txn, db, offset)?;
    }
    let mut wanted_slots = vec![false; include_len];
    for &(_, src) in &col_plan {
        if let CoveringColSource::Include { inc_idx } = src {
            wanted_slots[inc_idx] = true;
        }
    }
    struct StagedCoverRow {
        ek: EntityKey,
        hdr: Option<(String, TypeId, bool)>,
        proj_fields: BTreeMap<FieldId, CanonicalValue>,
        deferred_mask: FieldMask,
        need_extra: bool,
    }

    let mut rows = Vec::new();
    let mut staged: Vec<StagedCoverRow> = Vec::with_capacity(BATCH_SIZE);
    let mut missing_headers: Vec<(EntityKey, usize)> = Vec::new();
    let mut deferred_fetches: Vec<(EntityKey, usize, FieldMask, bool)> = Vec::new();
    // mutant-skip: replace < with <= in try_covering_rows
    // When `rows.len() == cap`, `want == 0` so `visit_entries(..., 0, ...)` immediately returns `0` and breaks.
    while rows.len() < cap {
        ctx.check_cancel()?;
        staged.clear();
        missing_headers.clear();
        deferred_fetches.clear();
        let want = (cap - rows.len()).min(BATCH_SIZE);
        let n = cur.visit_budgeted(ctx.txn, db, want, ctx.cut_scan(), |ek, payload, raw_val| -> Result<()> {
            if record_all_fields {
                ctx.recorder.record_point_entity_all_fields(ek);
            } else if let Some(fm) = fields {
                ctx.recorder.record_point_entity(ek, fm);
            }
            let (hdr, has_extra, preview_trimmed, mut decoded_inc) = if include_len > 0 {
                let dec = value::decode_covering_value_projected(raw_val, include_len, &wanted_slots)?;
                (Some((dec.ext_id, type_id, false)), dec.has_extra, dec.preview_trimmed, Some(dec.fields))
            } else if !raw_val.is_empty() {
                let ext = std::str::from_utf8(raw_val)
                    .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid utf8 in value index ext_id"))?
                    .to_owned();
                (Some((ext, type_id, false)), false, false, None)
            } else if let Some(cached) = ctx.row_cache.get(&ek) {
                (
                    Some((cached.header.ext_id.clone(), cached.header.type_id, cached.header.is_trashed())),
                    false,
                    false,
                    None,
                )
            } else if let Some(raw_cached) = ctx.raw_row_cache.get(&ek) {
                let (h, _) = decode_row_header_ref(raw_cached)?;
                (Some((h.ext_id.to_owned(), h.type_id, h.is_trashed())), false, false, None)
            } else {
                (None, false, false, None)
            };

            let mut proj_fields = BTreeMap::new();
            let mut deferred_mask = FieldMask::empty();
            for &(fid, src) in &col_plan {
                match src {
                    CoveringColSource::Key { col_idx, hint, null_mode } => {
                        match value::decode_compound_column_state(payload, col_idx, hint)? {
                            value::DecodedKeyColumn::Value(mut val) => {
                                apply_preview_truncation(&mut val, fid, preview_fields);
                                proj_fields.insert(fid, val);
                            }
                            value::DecodedKeyColumn::Null => match null_mode {
                                KeyNullMode::AlwaysAbsent | KeyNullMode::Impossible => {}
                                KeyNullMode::AlwaysNull => {
                                    proj_fields.insert(fid, CanonicalValue::Null);
                                }
                                KeyNullMode::DeferToPrimary => {
                                    deferred_mask.insert(fid);
                                }
                            },
                            value::DecodedKeyColumn::Cut | value::DecodedKeyColumn::Mismatch => {
                                deferred_mask.insert(fid);
                            }
                        }
                    }
                    CoveringColSource::Include { inc_idx } => {
                        if let Some(ref mut inc_vals) = decoded_inc {
                            match std::mem::replace(
                                &mut inc_vals[inc_idx],
                                elmdb_projections::CoveringFieldValue::Absent,
                            ) {
                                elmdb_projections::CoveringFieldValue::Absent => {}
                                elmdb_projections::CoveringFieldValue::Inline(mut v) => {
                                    apply_preview_truncation(&mut v, fid, preview_fields);
                                    proj_fields.insert(fid, v);
                                }
                                elmdb_projections::CoveringFieldValue::DeferredWithPreview(mut p) => {
                                    if let Some(&req_max_b) = preview_fields.get(&fid) {
                                        let can_serve_preview = p.len() >= req_max_b as usize
                                            || (!preview_trimmed
                                                && idx_preview
                                                    .is_some_and(|(pf, idx_max)| pf == fid && idx_max >= req_max_b));
                                        if can_serve_preview {
                                            let prefix_len =
                                                elmdb_projections::truncate_utf8_prefix(&p, req_max_b as usize).len();
                                            p.truncate(prefix_len);
                                            proj_fields.insert(fid, CanonicalValue::String(p));
                                        } else {
                                            deferred_mask.insert(fid);
                                        }
                                    } else {
                                        deferred_mask.insert(fid);
                                    }
                                }
                                elmdb_projections::CoveringFieldValue::Deferred => {
                                    deferred_mask.insert(fid);
                                }
                            }
                        }
                    }
                }
            }
            let staged_idx = staged.len();
            if hdr.is_none() {
                missing_headers.push((ek, staged_idx));
            }
            let need_extra = record_all_fields && has_extra;
            staged.push(StagedCoverRow { ek, hdr, proj_fields, deferred_mask, need_extra });
            Ok(())
        })?;
        if n == 0 {
            break;
        }
        ctx.explain.batches_pulled += 1;

        // Non-reentrant sorted batch fetch of any primary headers when `store_ext_id == false && include_len == 0`.
        if !missing_headers.is_empty() {
            missing_headers.sort_unstable_by_key(|&(ek, _)| ek);
            let hdr_ne_keys: Vec<[u8; 8]> = missing_headers.iter().map(|&(ek, _)| ek.to_ne_bytes()).collect();
            ctx.txn.get_many_with(ctx.dbs.entities, &hdr_ne_keys, |idx, opt_raw| -> Result<()> {
                if let Some(raw) = opt_raw {
                    let (h, _) = decode_row_header_ref(raw)?;
                    let staged_idx = missing_headers[idx].1;
                    staged[staged_idx].hdr = Some((h.ext_id.to_owned(), h.type_id, h.is_trashed()));
                }
                Ok(())
            })?;
        }

        for item in staged.drain(..) {
            let Some((ext_id, row_type_id, trashed)) = item.hdr else {
                continue;
            };
            ctx.explain.rows_scanned += 1;
            let row_bytes =
                64 + ext_id.len() + item.proj_fields.values().map(|v| 16 + estimate_value_bytes(v)).sum::<usize>();
            ctx.charge_heap(row_bytes)?;
            let row_idx = rows.len();
            rows.push(ProjectedRow {
                key: item.ek,
                id: ext_id,
                type_id: row_type_id,
                trashed,
                fields: item.proj_fields,
                extra: BTreeMap::new(),
            });
            if !item.deferred_mask.is_empty() || item.need_extra {
                deferred_fetches.push((item.ek, row_idx, item.deferred_mask, item.need_extra));
            }
        }

        if !deferred_fetches.is_empty() {
            ctx.check_cancel()?;
            deferred_fetches.sort_unstable_by_key(|&(ek, _, _, _)| ek);
            let def_ne_keys: Vec<[u8; 8]> = deferred_fetches.iter().map(|&(ek, _, _, _)| ek.to_ne_bytes()).collect();
            let mut partial_rows: Vec<Option<PackedRow>> = (0..deferred_fetches.len()).map(|_| None).collect();
            let mut blob_reqs: Vec<([u8; 10], usize, FieldId, usize)> = Vec::new();

            ctx.txn.get_many_with(ctx.dbs.entities, &def_ne_keys, |idx, opt_raw| -> Result<()> {
                let (ek, _, ref dmask, need_extra) = deferred_fetches[idx];
                let raw = opt_raw.ok_or_else(|| {
                    ElmdbError::new(
                        ErrorCode::Corrupted,
                        format!("covering index references missing primary entity {}", ek.0),
                    )
                })?;
                let row_ref = PackedRowRef::parse(raw)?;
                let (prow, need_spilled_extra, spilled_fields) =
                    row_ref.decode_inline_and_plan_blobs(need_extra, false, |fid| dmask.contains(fid))?;
                if need_spilled_extra {
                    blob_reqs.push((blob_key(ek, EXTRA_BLOB_FIELD_ID), idx, EXTRA_BLOB_FIELD_ID, 0));
                }
                for (fid, exp_len) in spilled_fields {
                    blob_reqs.push((blob_key(ek, fid), idx, fid, exp_len));
                }
                partial_rows[idx] = Some(prow);
                Ok(())
            })?;

            if !blob_reqs.is_empty() {
                blob_reqs.sort_unstable_by_key(|a| a.0);
                let bkeys: Vec<[u8; 10]> = blob_reqs.iter().map(|&(bk, _, _, _)| bk).collect();
                ctx.txn.get_many_with(ctx.dbs.blobs, &bkeys, |bidx, opt_braw| -> Result<()> {
                    let (_, def_idx, fid, exp_len) = blob_reqs[bidx];
                    let braw = opt_braw.ok_or_else(|| {
                        ElmdbError::new(ErrorCode::Corrupted, format!("missing spilled blob for field {fid:?}"))
                    })?;
                    let prow = partial_rows[def_idx].as_mut().expect("decoded");
                    if fid == EXTRA_BLOB_FIELD_ID {
                        decode_spilled_extra_blob_into(braw, &mut prow.extra)?;
                    } else {
                        let cv = decode_spilled_blob_value(exp_len, braw)?;
                        prow.fields.insert(fid, cv);
                    }
                    Ok(())
                })?;
            }

            for (idx, (_, row_idx, dmask, need_extra)) in deferred_fetches.drain(..).enumerate() {
                let prow = partial_rows[idx].take().expect("decoded");
                let mut extra_bytes = 0usize;
                for (fid, mut val) in prow.fields {
                    if dmask.contains(fid) {
                        apply_preview_truncation(&mut val, fid, preview_fields);
                        extra_bytes = extra_bytes.saturating_add(16 + estimate_value_bytes(&val));
                        rows[row_idx].fields.insert(fid, val);
                    }
                }
                if need_extra {
                    for (k, v) in &prow.extra {
                        extra_bytes = extra_bytes.saturating_add(24 + k.len() + estimate_value_bytes(v));
                    }
                    rows[row_idx].extra = prow.extra;
                }
                if extra_bytes > 0 {
                    ctx.charge_heap(extra_bytes)?;
                }
            }
        }
    }
    if let (Some(of), Some(last)) = (order_field, rows.last()) {
        if let Some((col_idx, hint)) = order_col_spec
            && let Some((_, payload)) = cur.last_entry()
            && let Some(val) = value::decode_compound_column_for_cursor(payload, col_idx, hint)?
        {
            ctx.last_cursor_field_value = Some((last.key, of, val));
        } else if !preview_fields.contains_key(&of)
            && let Some(val) = last.fields.get(&of)
        {
            ctx.last_cursor_field_value = Some((last.key, of, val.clone()));
        }
    }
    if defer_topk_record {
        if rows.len() == cap
            && let (Some(of), Some(dir), Some(last)) = (order_field, order_dir, rows.last())
        {
            let boundary_val = match &ctx.last_cursor_field_value {
                Some((k, f, v)) if *k == last.key && *f == of => v.clone(),
                _ => ctx.read_field(last.key, of)?.flatten().unwrap_or(CanonicalValue::Null),
            };
            ctx.recorder.record_topk_watermark(type_id, of, dir, &boundary_val, last.key);
        } else {
            ctx.recorder.record_subdb_range(index_id, value::RANGE_MAIN.0, value::RANGE_MAIN.1);
        }
    }
    if order_field.is_some() {
        ctx.explain.order_pushdown = Some(index_name);
    } else {
        rows.sort_by_key(|r| r.key);
    }
    ctx.explain.pushed_filters.push("CoveringRows".to_string());
    Ok(Some(rows))
}
