use super::*;

pub(super) fn project_graph_terminal<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    gres: QueryResult,
    terminal: &TerminalSpec,
) -> Result<QueryResult> {
    match (gres, terminal) {
        (QueryResult::GraphPpr(ppr), TerminalSpec::Hits { fields, highlights }) => {
            Ok(QueryResult::Hits(materialize_hits(ctx, ppr.scores, fields.as_ref(), *highlights, &[])?))
        }
        (QueryResult::GraphPpr(ppr), TerminalSpec::Ids) => {
            Ok(QueryResult::Ids(ppr.scores.into_iter().map(|(k, _)| k).collect()))
        }
        (QueryResult::GraphPpr(ppr), TerminalSpec::Count) => Ok(QueryResult::Count(ppr.scores.len() as u64)),
        (QueryResult::GraphPpr(ppr), TerminalSpec::Exists) => Ok(QueryResult::Exists(!ppr.scores.is_empty())),
        (QueryResult::GraphTopo(topo), TerminalSpec::Ids) => Ok(QueryResult::Ids(topo.order)),
        (QueryResult::GraphTopo(topo), TerminalSpec::Count) => Ok(QueryResult::Count(topo.order.len() as u64)),
        (QueryResult::GraphTopo(topo), TerminalSpec::Exists) => Ok(QueryResult::Exists(!topo.order.is_empty())),
        (QueryResult::GraphGroups(groups), TerminalSpec::Count) => Ok(QueryResult::Count(groups.len() as u64)),
        (QueryResult::GraphGroups(groups), TerminalSpec::Exists) => Ok(QueryResult::Exists(!groups.is_empty())),
        (QueryResult::Hits(h), TerminalSpec::Hits { fields, highlights }) => {
            if fields.is_none() && !highlights {
                Ok(QueryResult::Hits(h))
            } else {
                let pairs: Vec<(EntityKey, f64)> = h.into_iter().map(|x| (x.key, x.score)).collect();
                Ok(QueryResult::Hits(materialize_hits(ctx, pairs, fields.as_ref(), *highlights, &[])?))
            }
        }
        (QueryResult::Hits(h), TerminalSpec::Ids) => Ok(QueryResult::Ids(h.into_iter().map(|x| x.key).collect())),
        (QueryResult::Hits(h), TerminalSpec::Count) => Ok(QueryResult::Count(h.len() as u64)),
        (QueryResult::Hits(h), TerminalSpec::Exists) => Ok(QueryResult::Exists(!h.is_empty())),
        (_, term) => Err(ElmdbError::new(
            ErrorCode::InvalidArgument,
            format!("terminal {term:?} is not supported directly over GraphAnalyze"),
        )),
    }
}

type Bm25fHighlightSpec<'a> = (IndexId, &'a str, Option<&'a [String]>, bool);

pub(super) fn collect_bm25f_from_score<'a>(spec: &'a ScoreSpec, out: &mut Vec<Bm25fHighlightSpec<'a>>) {
    match spec {
        ScoreSpec::Bm25f { index_id, query, prefix, phrase, .. } => {
            out.push((*index_id, query.as_str(), phrase.as_deref(), *prefix));
        }
        ScoreSpec::Fuse { inputs, .. } => {
            for (sub, _) in inputs {
                collect_bm25f_from_score(sub, out);
            }
        }
        ScoreSpec::VectorNear { .. }
        | ScoreSpec::VectorLike { .. }
        | ScoreSpec::RankIndex { .. }
        | ScoreSpec::RecencyDecay { .. }
        | ScoreSpec::FuzzyLabel { .. } => {}
    }
}

pub(super) fn collect_bm25f_specs<'a>(node: &'a LogicalNode, out: &mut Vec<Bm25fHighlightSpec<'a>>) {
    match node {
        LogicalNode::Score { input, spec } => {
            collect_bm25f_from_score(spec, out);
            collect_bm25f_specs(input, out);
        }
        LogicalNode::Filter { input, .. }
        | LogicalNode::Traverse { input, .. }
        | LogicalNode::GraphAnalyze { input, .. }
        | LogicalNode::Distinct { input }
        | LogicalNode::OrderSlice { input, .. }
        | LogicalNode::Terminal { input, .. } => collect_bm25f_specs(input, out),
        LogicalNode::Source(_) => {}
    }
}

pub(super) fn materialize_hits<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    pairs: Vec<(EntityKey, f64)>,
    fields: Option<&FieldMask>,
    highlights: bool,
    bm25_specs: &[Bm25fHighlightSpec<'_>],
) -> Result<Vec<HitOutput>> {
    ctx.last_emitted_pair = pairs.last().copied();
    if fields.is_none() && !highlights {
        return Ok(pairs
            .into_iter()
            .map(|(key, score)| HitOutput { key, score, row: None, highlights: None })
            .collect());
    }

    // Precompute exact top-64 expanded prefix term sets once per prefix BM25F spec so highlights
    // ONLY highlight terms actually matched by `PrefixGroupCursor`!
    let mut expanded_prefix_sets: Vec<Option<FxHashSet<String>>> = Vec::with_capacity(bm25_specs.len());
    if highlights {
        for &(index_id, query, _, prefix) in bm25_specs {
            if prefix && let Some(db) = ctx.open_index_ro(index_id)? {
                let mut set = FxHashSet::default();
                for tok in text::analyze_text(query) {
                    for (term, _) in text::expanded_prefix_terms(ctx.txn, db, &tok.term)? {
                        set.insert(term);
                    }
                }
                expanded_prefix_sets.push(Some(set));
            } else {
                expanded_prefix_sets.push(None);
            }
        }
    }

    // Build minimal projected FieldMask (requested row fields U highlight text fields) and fetch
    // unique primary rows in ascending `EntityKey` order for B-tree locality & zero unused blob reads!
    let mut needed_mask = fields.cloned().unwrap_or_else(FieldMask::empty);
    if highlights {
        for &(index_id, _, _, _) in bm25_specs {
            if let Some(def) = ctx.schema.index_by_id(index_id)
                && let IndexKind::Text { fields: idx_fields } = &def.kind
            {
                for &(fid, _) in idx_fields {
                    needed_mask.insert(fid);
                }
            }
        }
    }
    let mut out = Vec::with_capacity(pairs.len());
    for chunk in pairs.chunks(BATCH_SIZE) {
        let mut sorted_keys: Vec<EntityKey> = chunk.iter().map(|(ek, _)| *ek).collect();
        sorted_keys.sort_unstable();
        sorted_keys.dedup();

        let mut loaded_rows: FxHashMap<EntityKey, PackedRow> = FxHashMap::default();
        loaded_rows.reserve(sorted_keys.len());
        let mut chunk_temp_bytes: usize = 0;
        for ek in sorted_keys {
            ctx.check_cancel()?;
            let row_opt = if let Some(raw) = ctx.raw_row_cache.get(&ek) {
                Some(decode_row_projected(
                    raw,
                    |fid| needed_mask.contains(fid),
                    |fid| Ok(ctx.txn.get(ctx.dbs.blobs, &blob_key(ek, fid))?.map(std::borrow::Cow::into_owned)),
                )?)
            } else if let Some(raw) = ctx.txn.get(ctx.dbs.entities, &ek.to_ne_bytes())? {
                ctx.explain.rows_scanned += 1;
                Some(decode_row_projected(
                    &raw,
                    |fid| needed_mask.contains(fid),
                    |fid| Ok(ctx.txn.get(ctx.dbs.blobs, &blob_key(ek, fid))?.map(std::borrow::Cow::into_owned)),
                )?)
            } else {
                None
            };
            if let Some(row) = row_opt {
                let decoded_bytes = 64
                    + row.header.ext_id.len()
                    + row.fields.values().map(|v| 16 + estimate_value_bytes(v)).sum::<usize>();
                ctx.charge_heap(decoded_bytes)?;
                chunk_temp_bytes = chunk_temp_bytes.saturating_add(decoded_bytes);
                loaded_rows.insert(ek, row);
            }
        }

        for &(ek, score) in chunk {
            ctx.check_cancel()?;
            let row_opt = loaded_rows.get(&ek);

            let proj_row = match fields {
                Some(fm) => {
                    ctx.recorder.record_point_entity(ek, fm);
                    if let Some(row) = row_opt {
                        let mut proj_fields = BTreeMap::new();
                        for (&fid, val) in &row.fields {
                            if fm.contains(fid) {
                                proj_fields.insert(fid, val.clone());
                            }
                        }
                        let row_bytes = 64
                            + row.header.ext_id.len()
                            + proj_fields.values().map(|v| 16 + estimate_value_bytes(v)).sum::<usize>();
                        ctx.charge_heap(row_bytes)?;
                        Some(ProjectedRow {
                            key: ek,
                            id: row.header.ext_id.clone(),
                            type_id: row.header.type_id,
                            trashed: row.header.is_trashed(),
                            fields: proj_fields,
                            extra: BTreeMap::new(),
                        })
                    } else {
                        None
                    }
                }
                None => None,
            };

            let hit_highlights = if highlights {
                let mut hl_map: BTreeMap<String, Vec<(u32, usize, usize)>> = BTreeMap::new();
                for (spec_idx, &(index_id, query, phrase, prefix)) in bm25_specs.iter().enumerate() {
                    let Some(def) = ctx.schema.index_by_id(index_id) else { continue };
                    let IndexKind::Text { fields: idx_fields } = &def.kind else { continue };
                    let Some(tdef) = ctx.schema.type_by_id(def.type_id) else { continue };

                    // Record read dependency on every indexed text field so live `watchHits({ highlights: true })` stays sound!
                    let mut text_mask = FieldMask::empty();
                    for &(fid, _) in idx_fields {
                        text_mask.insert(fid);
                    }
                    ctx.recorder.record_point_entity(ek, &text_mask);

                    if let Some(row) = row_opt
                        && row.header.type_id == def.type_id
                    {
                        let field_defs: Vec<(FieldId, &str)> = idx_fields
                            .iter()
                            .filter_map(|&(fid, _)| tdef.field_by_id(fid).map(|f| (fid, f.name.as_str())))
                            .collect();
                        let expanded = expanded_prefix_sets.get(spec_idx).and_then(Option::as_ref);
                        let computed = text::compute_highlights(row, &field_defs, query, phrase, prefix, expanded);
                        for (fname, spans) in computed {
                            let entry = hl_map.entry(fname).or_default();
                            if entry.is_empty() {
                                *entry = spans;
                            } else {
                                entry.extend(spans);
                                entry.sort_unstable();
                                let mut merged: Vec<(u32, usize, usize)> = Vec::with_capacity(entry.len());
                                for (el, s, e) in entry.drain(..) {
                                    if let Some(last) = merged.last_mut()
                                        && last.0 == el
                                        && s <= last.2
                                    {
                                        last.2 = last.2.max(e);
                                    } else {
                                        merged.push((el, s, e));
                                    }
                                }
                                *entry = merged;
                            }
                        }
                    }
                }
                let hl_bytes: usize = hl_map.iter().map(|(k, v)| 32 + k.len() + v.len() * 24).sum();
                ctx.charge_heap(hl_bytes)?;
                Some(hl_map)
            } else {
                None
            };

            out.push(HitOutput { key: ek, score, row: proj_row, highlights: hit_highlights });
        }
        drop(loaded_rows);
        ctx.heap_used = ctx.heap_used.saturating_sub(chunk_temp_bytes);
    }
    Ok(out)
}

pub(super) fn eval_terminal<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    input: &LogicalNode,
    terminal: &TerminalSpec,
) -> Result<QueryResult> {
    match terminal {
        TerminalSpec::Exists => {
            // Demand clamping: pull at most 1 key and stop immediately!
            let mut stream = eval_stream(ctx, input, Some(1))?;
            let mut batch = KeyBatch::default();
            let found = stream.next_batch(ctx, 1, &mut batch)? && !batch.is_empty();
            ctx.explain.rows_returned = u64::from(found);
            Ok(QueryResult::Exists(found))
        }
        TerminalSpec::Count => {
            // Covering compound `Value` index count pushdown (zero bucket or row reads!).
            if !ctx.force_unoptimized
                && let LogicalNode::Filter { input: src, expr } = input
                && let LogicalNode::Source(SourceSpec::Type { type_id, include_trashed: false }) = src.as_ref()
            {
                let mut conjuncts = Vec::new();
                flatten_and(expr, &mut conjuncts);
                if let Some(m) = ctx.find_best_compound_value_index(*type_id, &conjuncts, None)?
                    && m.covers_all_conjuncts_exact(conjuncts.len())
                    && let Some(db) = ctx.open_index_ro(m.index_id)?
                {
                    let count = match m.byte_range {
                        None => {
                            ctx.recorder.record_subdb_range(m.index_id, value::RANGE_MAIN.0, value::RANGE_MAIN.1);
                            0
                        }
                        Some((ref start_inc, ref end_exc)) => {
                            if m.index_fields.len() == 1 && m.eq_conjuncts.len() == 1 && m.trailing_conjunct.is_none() {
                                let val = match &conjuncts[m.eq_conjuncts[0]] {
                                    FilterExpr::Eq(_, v) => v,
                                    FilterExpr::IsNull(_) => &CanonicalValue::Null,
                                    _ => unreachable!("eq_conjuncts only binds Eq or IsNull"),
                                };
                                ctx.recorder.record_indexed_eq(m.index_id, hash_canonical_value(val));
                            } else {
                                ctx.recorder.record_subdb_range(m.index_id, start_inc, end_exc);
                            }
                            value::count_range_headers(ctx.txn, db, start_inc, end_exc)?
                        }
                    };
                    ctx.explain.count_pushdown = true;
                    ctx.explain.rows_returned = 1;
                    return Ok(QueryResult::Count(count));
                }
            }
            let mut stream = eval_stream(ctx, input, None)?;
            let mut batch = KeyBatch::default();
            let mut count = 0u64;
            while stream.next_batch(ctx, BATCH_SIZE as u16, &mut batch)? {
                count = count.saturating_add(batch.len as u64);
            }
            ctx.explain.rows_returned = 1;
            Ok(QueryResult::Count(count))
        }
        TerminalSpec::Ids => {
            let stream = eval_stream(ctx, input, None)?;
            let pairs = collect_all_pairs(ctx, stream, BATCH_SIZE as u16)?;
            ctx.last_emitted_pair = pairs.last().copied();
            let ids: Vec<EntityKey> = pairs.into_iter().map(|(k, _)| k).collect();
            ctx.explain.rows_returned = ids.len() as u64;
            Ok(QueryResult::Ids(ids))
        }
        TerminalSpec::Hits { fields, highlights } => {
            let stream = eval_stream(ctx, input, None)?;
            let pairs = collect_all_pairs(ctx, stream, BATCH_SIZE as u16)?;
            let mut bm25_specs = Vec::new();
            if *highlights {
                collect_bm25f_specs(input, &mut bm25_specs);
            }
            let hits = materialize_hits(ctx, pairs, fields.as_ref(), *highlights, &bm25_specs)?;
            ctx.explain.rows_returned = hits.len() as u64;
            Ok(QueryResult::Hits(hits))
        }
        TerminalSpec::Rows { fields, preview_fields } => {
            if let Some(rows) = try_covering_rows(ctx, input, fields.as_ref(), preview_fields)? {
                ctx.last_emitted_pair = rows.last().map(|r| (r.key, 0.0));
                ctx.explain.rows_returned = rows.len() as u64;
                return Ok(QueryResult::Rows(rows));
            }
            let cursor_order_field = match input {
                LogicalNode::OrderSlice { order: OrderSpec::Field { field, .. }, limit: Some(l), .. } if *l > 0 => {
                    Some(*field)
                }
                LogicalNode::Source(_)
                | LogicalNode::Filter { .. }
                | LogicalNode::Score { .. }
                | LogicalNode::Traverse { .. }
                | LogicalNode::Distinct { .. }
                | LogicalNode::OrderSlice { .. }
                | LogicalNode::GraphAnalyze { .. }
                | LogicalNode::Terminal { .. } => None,
            };
            let mut stream = eval_stream(ctx, input, None)?;
            let mut batch = KeyBatch::default();
            let mut rows = Vec::new();
            let mut sorted_fetch: Vec<EntityKey> = Vec::with_capacity(BATCH_SIZE);
            while stream.next_batch(ctx, BATCH_SIZE as u16, &mut batch)? {
                let n = batch.len as usize;
                // Sorted, deduplicated primary-row fetch per batch (in ascending EntityKey order,
                // eliminating redundant fetches and ready for hardwood batched sorted descent).
                sorted_fetch.clear();
                for i in 0..n {
                    let ek = batch.keys[i];
                    if !ctx.row_cache.contains_key(&ek) && !ctx.raw_row_cache.contains_key(&ek) {
                        sorted_fetch.push(ek);
                    }
                }
                sorted_fetch.sort_unstable();
                sorted_fetch.dedup();
                let mut batch_raw: FxHashMap<EntityKey, KvBytes<'_>> =
                    FxHashMap::with_capacity_and_hasher(sorted_fetch.len(), Default::default());
                let mut batch_raw_bytes: usize = 0;
                for &ek in &sorted_fetch {
                    ctx.check_cancel()?;
                    if ctx.heap_used.saturating_add(batch_raw_bytes) >= ctx.budgets.max_heap_bytes {
                        break;
                    }
                    if let Some(raw) = ctx.txn.get(ctx.dbs.entities, &ek.to_ne_bytes())? {
                        batch_raw_bytes = batch_raw_bytes.saturating_add(raw.len().saturating_add(48));
                        batch_raw.insert(ek, raw);
                    }
                }

                for i in 0..n {
                    let ek = batch.keys[i];
                    let need_unprojected_cursor_field = cursor_order_field
                        .filter(|of| fields.as_ref().is_some_and(|fm| !fm.contains(*of)))
                        .filter(|_| i + 1 == n);
                    let mut unprojected_cursor_val: Option<CanonicalValue> = None;
                    let row_opt = if let Some(cached) = ctx.row_cache.get(&ek) {
                        if let Some(of) = need_unprojected_cursor_field {
                            unprojected_cursor_val =
                                Some(cached.fields.get(&of).cloned().unwrap_or(CanonicalValue::Null));
                        }
                        let mut cloned = cached.clone();
                        if let Some(fm) = fields {
                            cloned.fields.retain(|&fid, _| fm.contains(fid));
                        }
                        Some(cloned)
                    } else if let Some(raw) = ctx.take_raw_row(ek) {
                        let decoded = ctx.decode_row_from_raw(ek, &raw, fields.as_ref())?;
                        if let Some(of) = need_unprojected_cursor_field {
                            let val = decode_single_field(&raw, of, |fid| {
                                Ok(ctx.txn.get(ctx.dbs.blobs, &blob_key(ek, fid))?.map(std::borrow::Cow::into_owned))
                            })?;
                            unprojected_cursor_val = Some(val.unwrap_or(CanonicalValue::Null));
                        }
                        ctx.explain.rows_scanned += 1;
                        Some(decoded)
                    } else if let Some(raw) = batch_raw.get(&ek) {
                        let decoded = ctx.decode_row_from_raw(ek, raw, fields.as_ref())?;
                        if let Some(of) = need_unprojected_cursor_field {
                            let val = decode_single_field(raw, of, |fid| {
                                Ok(ctx.txn.get(ctx.dbs.blobs, &blob_key(ek, fid))?.map(std::borrow::Cow::into_owned))
                            })?;
                            unprojected_cursor_val = Some(val.unwrap_or(CanonicalValue::Null));
                        }
                        ctx.explain.rows_scanned += 1;
                        Some(decoded)
                    } else if let Some(raw) = ctx.txn.get(ctx.dbs.entities, &ek.to_ne_bytes())? {
                        let decoded = ctx.decode_row_from_raw(ek, &raw, fields.as_ref())?;
                        if let Some(of) = need_unprojected_cursor_field {
                            let val = decode_single_field(&raw, of, |fid| {
                                Ok(ctx.txn.get(ctx.dbs.blobs, &blob_key(ek, fid))?.map(std::borrow::Cow::into_owned))
                            })?;
                            unprojected_cursor_val = Some(val.unwrap_or(CanonicalValue::Null));
                        }
                        ctx.explain.rows_scanned += 1;
                        Some(decoded)
                    } else {
                        None
                    };
                    match fields {
                        Some(fm) => ctx.recorder.record_point_entity(ek, fm),
                        None => ctx.recorder.record_point_entity_all_fields(ek),
                    }
                    if let Some(row) = row_opt {
                        let mut proj_fields = row.fields;
                        let proj_extra = if fields.is_none() { row.extra } else { BTreeMap::new() };
                        let trashed = row.header.is_trashed();
                        ctx.last_emitted_pair = Some((ek, batch.scores[i]));
                        if let Some(of) = cursor_order_field {
                            if fields.as_ref().is_none_or(|fm| fm.contains(of)) {
                                ctx.last_cursor_field_value =
                                    Some((ek, of, proj_fields.get(&of).cloned().unwrap_or(CanonicalValue::Null)));
                            } else {
                                ctx.last_cursor_field_value = unprojected_cursor_val.map(|v| (ek, of, v));
                            }
                        }
                        if !preview_fields.is_empty() {
                            for (&fid, val) in &mut proj_fields {
                                apply_preview_truncation(val, fid, preview_fields);
                            }
                        }
                        let row_bytes = estimate_projected_row_bytes(&row.header.ext_id, &proj_fields, &proj_extra);
                        ctx.charge_heap(row_bytes)?;
                        rows.push(ProjectedRow {
                            key: ek,
                            id: row.header.ext_id,
                            type_id: row.header.type_id,
                            trashed,
                            fields: proj_fields,
                            extra: proj_extra,
                        });
                    }
                }
            }
            ctx.explain.rows_returned = rows.len() as u64;
            Ok(QueryResult::Rows(rows))
        }
        TerminalSpec::Sum(field) => {
            // Covering single-field `Value` index Sum pushdown over `PART_NUMERIC` (zero entity reads!).
            if !ctx.force_unoptimized
                && let LogicalNode::Source(SourceSpec::Type { type_id, include_trashed: false }) = input
                && let Some(idx) = ctx.find_ready_value_index(*type_id, *field)?
                && matches!(&idx.kind, IndexKind::Value { fields, .. } if fields.len() == 1)
                && let Some(db) = ctx.open_index_ro(idx.id)?
            {
                let num_start = [value::TAG_MAIN, value::PART_NUMERIC];
                let num_end = [value::TAG_MAIN, value::PART_NUMERIC + 1];
                ctx.recorder.record_subdb_range(idx.id, &num_start, &num_end);
                let mut acc = ExactSum::default();
                let cancel = ctx.budgets.cancel;
                value::for_each_range_header(ctx.txn, db, &num_start, &num_end, |payload, count| {
                    if let Some(flag) = cancel
                        && flag.load(AtomicOrd::Relaxed)
                    {
                        return Err(ElmdbError::new(ErrorCode::Cancelled, "query cancelled"));
                    }
                    if let Some((hi, delta)) = value::decode_compound_numeric_pair(payload, 0)? {
                        let lo = delta as f64;
                        if !acc.add_repeated(hi, count) || (lo != 0.0 && !acc.add_repeated(lo, count)) {
                            return Err(ElmdbError::new(ErrorCode::ResourceLimit, "sum overflowed finite f64"));
                        }
                    }
                    Ok(())
                })?;
                let total = acc
                    .try_total()
                    .ok_or_else(|| ElmdbError::new(ErrorCode::ResourceLimit, "sum overflowed finite f64"))?;
                ctx.explain.pushed_filters.push("CoveringSum".to_string());
                ctx.explain.rows_returned = 1;
                return Ok(QueryResult::Sum(total));
            }

            let mut stream = eval_stream(ctx, input, None)?;
            let mut batch = KeyBatch::default();
            let mut acc = ExactSum::default();
            let mut fmask = FieldMask::empty();
            fmask.insert(*field);
            while stream.next_batch(ctx, BATCH_SIZE as u16, &mut batch)? {
                for i in 0..batch.len as usize {
                    let ek = batch.keys[i];
                    ctx.recorder.record_point_entity(ek, &fmask);
                    if let Some(overflowed) = ctx.with_field_view(ek, *field, |val_opt| {
                        let Some(val) = val_opt else { return Ok(false) };
                        let overflowed = match val {
                            ValueView::Ref(ScalarRef::Int(i)) | ValueView::Canon(&CanonicalValue::Int(i)) => {
                                // Split `i64` losslessly into two exact `f64` terms (`|i - hi| <= 512`)
                                // so `|i| > 2^53` never rounds before ExactSum accumulation.
                                let hi = i as f64;
                                let lo = (i128::from(i) - (hi as i128)) as f64;
                                !acc.add(hi) || (lo != 0.0 && !acc.add(lo))
                            }
                            ValueView::Ref(ScalarRef::Float(f)) | ValueView::Canon(&CanonicalValue::Float(f)) => {
                                !acc.add(f)
                            }
                            _ => false,
                        };
                        Ok(overflowed)
                    })? && overflowed
                    {
                        return Err(ElmdbError::new(ErrorCode::ResourceLimit, "sum overflowed finite f64"));
                    }
                }
            }
            let total = acc
                .try_total()
                .ok_or_else(|| ElmdbError::new(ErrorCode::ResourceLimit, "sum overflowed finite f64"))?;
            ctx.explain.rows_returned = 1;
            Ok(QueryResult::Sum(total))
        }
        TerminalSpec::MinMax(field) => {
            // 2-seek O(log N) covering single-field `Value` index MinMax pushdown (skipping `PART_NULL`
            // via 1-row bounded boundary scans and resolving `> 240 B` `cut` tie groups on demand).
            if !ctx.force_unoptimized
                && let LogicalNode::Source(SourceSpec::Type { type_id, include_trashed: false }) = input
                && let Some(tdef) = ctx.schema.type_by_id(*type_id)
                && let Some(fdef) = tdef.field_by_id(*field)
                && let Some(hint) = field_decode_hint(&fdef.kind)
                && let Some(idx) = ctx.find_ready_value_index(*type_id, *field)?
                && matches!(&idx.kind, IndexKind::Value { fields, .. } if fields.len() == 1)
                && let Some(db) = ctx.open_index_ro(idx.id)?
            {
                fn first_boundary_key<R: KvRead>(
                    txn: &R,
                    db: SubDbHandle,
                    start_inc: &[u8],
                    end_exc: &[u8],
                    reverse: bool,
                ) -> Result<Option<Vec<u8>>> {
                    if let Some(mut rows) = txn.scan_range_bounded(
                        db,
                        std::ops::Bound::Included(start_inc),
                        std::ops::Bound::Excluded(end_exc),
                        reverse,
                        1,
                    )? {
                        return Ok(rows.pop().map(|(k, _)| k));
                    }
                    txn.scan_with(
                        db,
                        std::ops::Bound::Included(start_inc),
                        std::ops::Bound::Excluded(end_exc),
                        reverse,
                        |k, _| Ok::<_, ElmdbError>(std::ops::ControlFlow::Break(k.to_vec())),
                    )
                }

                fn resolve_boundary_val<R: KvRead>(
                    ctx: &mut ExecCtx<'_, R>,
                    db: SubDbHandle,
                    field: FieldId,
                    hint: value::ValueDecodeHint,
                    k: &[u8],
                    want_max: bool,
                ) -> Result<Option<CanonicalValue>> {
                    let (payload, _) = value::decode_main_entry_key(k)?;
                    if !value::payload_is_cut(payload, 1)? {
                        return value::decode_compound_column(payload, 0, hint);
                    }
                    let cut_start = value::main_key_prefix(payload);
                    let cut_end = value::next_main_prefix(&cut_start);
                    let mut cut_eks = Vec::new();
                    value::for_each_range_posting(ctx.txn, db, &cut_start, &cut_end, |_p, ek| {
                        cut_eks.push(ek);
                        Ok(())
                    })?;
                    let target_ord = if want_max { Ordering::Greater } else { Ordering::Less };
                    let mut best: Option<CanonicalValue> = None;
                    for ek in cut_eks {
                        ctx.check_cancel()?;
                        if let Some(Some(v)) = ctx.read_field(ek, field)?
                            && !matches!(v, CanonicalValue::Null)
                            && best.as_ref().is_none_or(|b| compare_values_total(&v, b) == target_ord)
                        {
                            best = Some(v);
                        }
                    }
                    Ok(best)
                }

                ctx.recorder.record_subdb_range(idx.id, value::RANGE_MAIN.0, value::RANGE_MAIN.1);
                let non_null_start = [value::TAG_MAIN, value::PART_BOOL];
                let min_v = match first_boundary_key(ctx.txn, db, &non_null_start, value::RANGE_MAIN.1, false)? {
                    Some(k) => resolve_boundary_val(ctx, db, *field, hint, &k, false)?,
                    None => None,
                };
                let max_v = if min_v.is_some() {
                    match first_boundary_key(ctx.txn, db, &non_null_start, value::RANGE_MAIN.1, true)? {
                        Some(k) => resolve_boundary_val(ctx, db, *field, hint, &k, true)?,
                        None => None,
                    }
                } else {
                    None
                };
                ctx.explain.pushed_filters.push("CoveringMinMax".to_string());
                ctx.explain.rows_returned = 1;
                return Ok(QueryResult::MinMax { min: min_v, max: max_v });
            }

            let mut stream = eval_stream(ctx, input, None)?;
            let mut batch = KeyBatch::default();
            let mut min_v: Option<CanonicalValue> = None;
            let mut max_v: Option<CanonicalValue> = None;
            let mut fmask = FieldMask::empty();
            fmask.insert(*field);
            while stream.next_batch(ctx, BATCH_SIZE as u16, &mut batch)? {
                for i in 0..batch.len as usize {
                    let ek = batch.keys[i];
                    ctx.recorder.record_point_entity(ek, &fmask);
                    if let Some(Some(val)) = ctx.read_field(ek, *field)?
                        && !matches!(val, CanonicalValue::Null)
                    {
                        if min_v.as_ref().is_none_or(|cur| compare_values_total(&val, cur) == Ordering::Less) {
                            min_v = Some(val.clone());
                        }
                        if max_v.as_ref().is_none_or(|cur| compare_values_total(&val, cur) == Ordering::Greater) {
                            max_v = Some(val);
                        }
                    }
                }
            }
            ctx.explain.rows_returned = 1;
            Ok(QueryResult::MinMax { min: min_v, max: max_v })
        }
        TerminalSpec::GroupBy { field, counts_only } => {
            // Covering single-field `Value` index GroupBy(counts_only) pushdown (O(log N) Null count,
            // 0 entity reads on non-cut values, primary-field tie split ONLY on >240 B cut groups!).
            if *counts_only
                && !ctx.force_unoptimized
                && let LogicalNode::Source(SourceSpec::Type { type_id, include_trashed: false }) = input
                && let Some(tdef) = ctx.schema.type_by_id(*type_id)
                && let Some(fdef) = tdef.field_by_id(*field)
                && let Some(hint) = field_decode_hint(&fdef.kind)
                && let Some(idx) = ctx.find_ready_value_index(*type_id, *field)?
                && matches!(&idx.kind, IndexKind::Value { fields, .. } if fields.len() == 1)
                && let Some(db) = ctx.open_index_ro(idx.id)?
            {
                ctx.recorder.record_subdb_range(idx.id, value::RANGE_MAIN.0, value::RANGE_MAIN.1);
                ctx.check_cancel()?;
                let mut counts: Vec<(CanonicalValue, u64)> = Vec::new();
                let null_start = [value::TAG_MAIN, value::PART_NULL];
                let non_null_start = [value::TAG_MAIN, value::PART_BOOL];
                let null_n = value::count_range_headers(ctx.txn, db, &null_start, &non_null_start)?;
                if null_n > 0 {
                    ctx.charge_heap(64)?;
                    counts.push((CanonicalValue::Null, null_n));
                }
                let cancel = ctx.budgets.cancel;
                let mut heap_used = ctx.heap_used;
                let max_heap = ctx.budgets.max_heap_bytes;
                let mut cut_prefixes: Vec<Vec<u8>> = Vec::new();
                value::for_each_range_header(ctx.txn, db, &non_null_start, value::RANGE_MAIN.1, |payload, n| {
                    if let Some(flag) = cancel
                        && flag.load(AtomicOrd::Relaxed)
                    {
                        return Err(ElmdbError::new(ErrorCode::Cancelled, "query cancelled"));
                    }
                    if value::payload_is_cut(payload, 1)? {
                        cut_prefixes.push(payload.to_vec());
                        return Ok(());
                    }
                    if let Some(val) = value::decode_compound_column(payload, 0, hint)? {
                        heap_used = heap_used.saturating_add(48 + estimate_value_bytes(&val));
                        if heap_used > max_heap {
                            return Err(ElmdbError::new(
                                ErrorCode::ResourceLimit,
                                format!("query exceeded heap budget ({max_heap} B)"),
                            ));
                        }
                        counts.push((val, n));
                    }
                    Ok(())
                })?;
                ctx.heap_used = heap_used;
                if !cut_prefixes.is_empty() {
                    let mut cut_map: FxHashMap<Vec<u8>, (CanonicalValue, u64)> = FxHashMap::default();
                    let mut cut_eks: Vec<EntityKey> = Vec::new();
                    for cp in cut_prefixes {
                        let start_k = value::main_key_prefix(&cp);
                        let end_k = value::next_main_prefix(&start_k);
                        cut_eks.clear();
                        value::for_each_range_posting(ctx.txn, db, &start_k, &end_k, |_p, ek| {
                            cut_eks.push(ek);
                            Ok(())
                        })?;
                        for &ek in &cut_eks {
                            ctx.check_cancel()?;
                            let key_val = ctx.read_field(ek, *field)?.flatten().unwrap_or(CanonicalValue::Null);
                            let gkey = canonical_group_key(&key_val);
                            if let Some((_, c)) = cut_map.get_mut(&gkey) {
                                *c += 1;
                            } else {
                                ctx.charge_heap(48 + gkey.len() + estimate_value_bytes(&key_val))?;
                                cut_map.insert(gkey, (key_val, 1));
                            }
                        }
                    }
                    counts.extend(cut_map.into_values());
                }
                counts.sort_by(|a, b| compare_values_total(&a.0, &b.0));
                ctx.explain.pushed_filters.push("CoveringGroupBy".to_string());
                ctx.explain.rows_returned = counts.len() as u64;
                return Ok(QueryResult::GroupCounts(counts));
            }

            let mut stream = eval_stream(ctx, input, None)?;
            let mut batch = KeyBatch::default();
            let mut fmask = FieldMask::empty();
            fmask.insert(*field);
            if *counts_only {
                let mut counts_map: FxHashMap<Vec<u8>, (CanonicalValue, u64)> = FxHashMap::default();
                while stream.next_batch(ctx, BATCH_SIZE as u16, &mut batch)? {
                    for i in 0..batch.len as usize {
                        let ek = batch.keys[i];
                        ctx.recorder.record_point_entity(ek, &fmask);
                        let key_val = ctx.read_field(ek, *field)?.flatten().unwrap_or(CanonicalValue::Null);
                        let gkey = canonical_group_key(&key_val);
                        if let Some((_, c)) = counts_map.get_mut(&gkey) {
                            *c += 1;
                        } else {
                            ctx.charge_heap(48 + gkey.len() + estimate_value_bytes(&key_val))?;
                            counts_map.insert(gkey, (key_val, 1));
                        }
                    }
                }
                let mut counts: Vec<(CanonicalValue, u64)> = counts_map.into_values().collect();
                counts.sort_by(|a, b| compare_values_total(&a.0, &b.0));
                ctx.explain.rows_returned = counts.len() as u64;
                Ok(QueryResult::GroupCounts(counts))
            } else {
                let mut groups_map: FxHashMap<Vec<u8>, (CanonicalValue, Vec<EntityKey>)> = FxHashMap::default();
                while stream.next_batch(ctx, BATCH_SIZE as u16, &mut batch)? {
                    for i in 0..batch.len as usize {
                        let ek = batch.keys[i];
                        ctx.recorder.record_point_entity(ek, &fmask);
                        let key_val = ctx.read_field(ek, *field)?.flatten().unwrap_or(CanonicalValue::Null);
                        let gkey = canonical_group_key(&key_val);
                        if let Some((_, members)) = groups_map.get_mut(&gkey) {
                            ctx.charge_heap(8)?;
                            members.push(ek);
                        } else {
                            ctx.charge_heap(64 + gkey.len() + estimate_value_bytes(&key_val))?;
                            groups_map.insert(gkey, (key_val, vec![ek]));
                        }
                    }
                }
                let mut groups: Vec<(CanonicalValue, Vec<EntityKey>)> = groups_map.into_values().collect();
                groups.sort_by(|a, b| compare_values_total(&a.0, &b.0));
                ctx.explain.rows_returned = groups.len() as u64;
                Ok(QueryResult::Groups(groups))
            }
        }
        TerminalSpec::Degrees { rel_kinds, dir } => {
            let include_trashed = source_includes_trashed(input);
            let mut stream = eval_stream(ctx, input, None)?;
            let mut batch = KeyBatch::default();
            let mut out = Vec::new();
            let txn = ctx.txn;
            let dbs = ctx.dbs;
            let mut adj_cur = txn.cursor(dbs.adj)?;
            while stream.next_batch(ctx, BATCH_SIZE as u16, &mut batch)? {
                for i in 0..batch.len as usize {
                    let ek = batch.keys[i];
                    if !is_entity_visible(ctx, ek, include_trashed)? {
                        continue;
                    }
                    ctx.recorder.record_edge_adj(ek, rel_kinds, *dir);
                    let mut deg = 0u64;
                    if matches!(dir, EdgeDir::Out | EdgeDir::Both) {
                        elmdb_engine::visit_adj_out_with_cursor(&mut adj_cur, ek, rel_kinds, |dst, _, _| {
                            if is_entity_visible(ctx, dst, include_trashed)? {
                                deg += 1;
                            }
                            Ok(())
                        })?;
                    }
                    if matches!(dir, EdgeDir::In | EdgeDir::Both) {
                        elmdb_engine::visit_adj_in_with_cursor(&mut adj_cur, ek, rel_kinds, |src, _, _| {
                            if is_entity_visible(ctx, src, include_trashed)? {
                                deg += 1;
                            }
                            Ok(())
                        })?;
                    }
                    ctx.charge_heap(16)?;
                    out.push((ek, deg));
                }
            }
            ctx.explain.rows_returned = out.len() as u64;
            Ok(QueryResult::Degrees(out))
        }
    }
}
