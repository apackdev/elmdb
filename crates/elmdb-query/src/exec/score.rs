use super::*;

pub(super) fn score_index_id(spec: &ScoreSpec) -> Option<IndexId> {
    match spec {
        ScoreSpec::Bm25f { index_id, .. }
        | ScoreSpec::VectorNear { index_id, .. }
        | ScoreSpec::VectorLike { index_id, .. }
        | ScoreSpec::RankIndex { index_id } => Some(*index_id),
        ScoreSpec::FuzzyLabel { .. } | ScoreSpec::RecencyDecay { .. } | ScoreSpec::Fuse { .. } => None,
    }
}

pub(super) fn eval_score<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    input: &LogicalNode,
    spec: &ScoreSpec,
    limit_hint: Option<u64>,
) -> Result<StreamOp> {
    // Allow direct index-driven BMW/HNSW/Rank/FuzzyLabel ONLY when `input` is an unfiltered live
    // single-type Source AND the target index belongs to that exact `type_id` (preventing cross-type leaks!).
    let cand_set: Option<FxHashSet<EntityKey>> = match input {
        LogicalNode::Source(SourceSpec::Type { type_id, include_trashed: false }) if score_index_id(spec).is_some() => {
            let idx_id = score_index_id(spec).expect("checked");
            let def = ctx
                .schema
                .index_by_id(idx_id)
                .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index {}", idx_id.0)))?;
            if def.type_id != *type_id {
                return Ok(StreamOp::empty());
            }
            None
        }
        LogicalNode::Source(SourceSpec::Type { type_id, include_trashed: false })
            if !ctx.force_unoptimized
                && let ScoreSpec::FuzzyLabel { field, .. } = spec
                && ctx
                    .find_ready_value_index(*type_id, *field)?
                    .is_some_and(|idx| matches!(&idx.kind, IndexKind::Value { fields, .. } if fields.len() == 1)) =>
        {
            None
        }
        LogicalNode::Source(
            SourceSpec::Type { .. }
            | SourceSpec::Types { .. }
            | SourceSpec::AllEntities { .. }
            | SourceSpec::LiteralKeys(_),
        )
        | LogicalNode::Filter { .. }
        | LogicalNode::Score { .. }
        | LogicalNode::Traverse { .. }
        | LogicalNode::Distinct { .. }
        | LogicalNode::OrderSlice { .. }
        | LogicalNode::GraphAnalyze { .. }
        | LogicalNode::Terminal { .. } => {
            let stream = eval_stream(ctx, input, None)?;
            let pairs = collect_all_pairs(ctx, stream, BATCH_SIZE as u16)?;
            ctx.charge_heap(pairs.len().saturating_mul(16))?;
            Some(pairs.into_iter().map(|(k, _)| k).collect())
        }
    };

    let scored = eval_score_signal(ctx, input, spec, cand_set.as_ref(), limit_hint)?;
    Ok(StreamOp::from_vec(scored))
}

/// Computes the case-aware DFA guidance decision for `cur` (a UTF-8 key from a sorted `Value`
/// index) against a Levenshtein `dfa` built on `query.to_lowercase()`.
///
/// Sound for ALL Unicode strings (including mixed ASCII case and non-ASCII characters whose
/// `.to_lowercase()` changes byte length or maps to ASCII like `U+212A`): never skips any string
/// `s > cur` where `dfa.eval(&s.to_lowercase())` is `Distance::Exact(_)`.
pub(super) fn guide_fuzzy_dfa_key(dfa: &DFA, max_ext_len: usize, cur: &str) -> GuidedAction {
    let cur_low = elmdb_projections::trigram::fold_case(cur);
    if let Distance::Exact(d) = dfa.eval(&cur_low) {
        return GuidedAction::Accept(1.0 / (1.0 + (d as f64)));
    }

    // Walk `cur` character-by-character recording `(byte_offset, dfa_state_before_char)`.
    let bytes = cur.as_bytes();
    let mut trace: Vec<(usize, u32)> = Vec::with_capacity(cur.len().min(64) + 1);
    let mut st = dfa.initial_state();
    let mut dead_step: Option<usize> = None;

    for (byte_idx, ch) in cur.char_indices() {
        trace.push((byte_idx, st));
        if ch.is_ascii() {
            let lb = (ch as u8).to_ascii_lowercase();
            st = dfa.transition(st, lb);
        } else {
            for lc in ch.to_lowercase() {
                let folded = if lc == 'ς' { 'σ' } else { lc };
                let mut utf8 = [0u8; 4];
                for &b in folded.encode_utf8(&mut utf8).as_bytes() {
                    st = dfa.transition(st, b);
                }
            }
        }
        if st == SINK_STATE {
            dead_step = Some(trace.len() - 1);
            break;
        }
    }

    // Helper: append minimal lexicographical viable suffix bytes from non-sink state `ns`.
    let extend_min_viable = |target: &mut Vec<u8>, mut ns: u32| {
        let mut steps = 0usize;
        while !matches!(dfa.distance(ns), Distance::Exact(_)) && steps < max_ext_len {
            let mut found = None;
            for b in 0x00u8..=0x7F {
                let next = dfa.transition(ns, b.to_ascii_lowercase());
                if next != SINK_STATE {
                    found = Some((b, next));
                    break;
                }
            }
            if let Some((b, next)) = found {
                target.push(b);
                ns = next;
                steps += 1;
            } else {
                // Only non-ASCII bytes (>= 0xC2) can advance from `ns`.
                target.push(0xC2);
                break;
            }
        }
    };

    // If `cur` itself did not reach `SINK_STATE`, some extension of `cur` could still match:
    // jump to the smallest viable extension of `cur` (which is strictly > `cur`).
    if dead_step.is_none() {
        let mut target = bytes.to_vec();
        extend_min_viable(&mut target, st);
        if target.len() > bytes.len() {
            return GuidedAction::SeekTo(target);
        }
        // `st` has no viable outgoing bytes -> backtrack from the last character of `cur`.
    }

    let start_backtrack = dead_step.unwrap_or_else(|| trace.len().saturating_sub(1));
    for step_idx in (0..=start_backtrack).rev() {
        if step_idx >= trace.len() {
            continue;
        }
        let (byte_idx, st_before) = trace[step_idx];
        let cur_b = bytes[byte_idx];
        // mutant-skip: replace < with <= in guide_fuzzy_dfa_key
        // `byte_idx` is always a UTF-8 char boundary, so `cur_b` is never `0x80` (a continuation byte).
        if cur_b < 0x80 {
            // Try strictly larger ASCII bytes first (`0x00..=0x7F < 0xC2`, so never skips non-ASCII).
            for b in cur_b.saturating_add(1)..=0x7F {
                let ns = dfa.transition(st_before, b.to_ascii_lowercase());
                if ns != SINK_STATE {
                    let mut target = bytes[..byte_idx].to_vec();
                    target.push(b);
                    extend_min_viable(&mut target, ns);
                    return GuidedAction::SeekTo(target);
                }
            }
            // No larger ASCII byte is viable from `st_before`; jump to `0xC2` (start of valid
            // non-ASCII UTF-8) so we skip the entire dead ASCII range while visiting any Unicode
            // keys sharing `bytes[..byte_idx]`.
            let mut target = bytes[..byte_idx].to_vec();
            target.push(0xC2);
            return GuidedAction::SeekTo(target);
        } else {
            // Already at a non-ASCII lead byte at `byte_idx`: if this char itself drove us to sink,
            // skip past all strings sharing `cur[..char_end]` by incrementing the last byte of this char!
            if dead_step == Some(step_idx) {
                let ch = cur[byte_idx..].chars().next().expect("valid char boundary");
                let char_end = byte_idx + ch.len_utf8();
                let mut target = bytes[..char_end].to_vec();
                while let Some(last) = target.pop() {
                    // mutant-skip: replace < with <= in guide_fuzzy_dfa_key
                    // Valid UTF-8 bytes are always <= 0xF4 < u8::MAX; guard prevents u8 overflow on arbitrary byte slices.
                    if last < u8::MAX {
                        target.push(last + 1);
                        return GuidedAction::SeekTo(target);
                    }
                }
                return GuidedAction::Stop;
            }
            return GuidedAction::Skip;
        }
    }

    GuidedAction::Stop
}

pub(super) fn eval_score_signal<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    input: &LogicalNode,
    spec: &ScoreSpec,
    candidates: Option<&FxHashSet<EntityKey>>,
    limit_hint: Option<u64>,
) -> Result<Vec<(EntityKey, f64)>> {
    ctx.check_cancel()?;
    match spec {
        ScoreSpec::Bm25f { index_id, query, require_all, prefix, phrase, top_k } => {
            let def = ctx
                .schema
                .index_by_id(*index_id)
                .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index {}", index_id.0)))?;
            if !matches!(&def.kind, IndexKind::Text { .. }) {
                return Err(ElmdbError::new(
                    ErrorCode::InvalidArgument,
                    format!("index '{}' is not a Text index", def.name),
                ));
            }
            // Record dependency BEFORE checking empty/uninitialized sub-DB so watches fire when first docs arrive!
            ctx.recorder.record_subdb_range(def.id, text::RANGE_ALL.0, text::RANGE_ALL.1);
            if !ctx.is_index_ready(*index_id)? {
                return Err(ElmdbError::new(ErrorCode::IndexNotReady, "text index is not ready"));
            }
            let Some(db) = ctx.open_index_ro(*index_id)? else {
                return Ok(Vec::new());
            };
            let k = top_k.or_else(|| limit_hint.map(|l| l.min(usize::MAX as u64) as usize)).unwrap_or(usize::MAX);
            if k == 0 {
                return Ok(Vec::new());
            }
            let normalized_phrase: Option<Vec<(String, u32)>> =
                phrase.as_ref().map(|terms| text::analyze_phrase(terms));

            if let Some(phrase_terms) = normalized_phrase {
                if phrase_terms.iter().any(|(t, _)| t.len() > text::MAX_TERM_BYTES) {
                    // An oversized (>128 B) phrase token cannot exist in the inverted index;
                    // short-circuit before running any widening BM25F scan.
                    return Ok(Vec::new());
                }
                let (q_terms, q_had_oversized) = text::analyze_query_terms(query);
                if q_terms.is_empty() && q_had_oversized {
                    // Query contained only >128 B word(s) that cannot exist in the index;
                    // do not silently fall back to phrase-only search.
                    return Ok(Vec::new());
                }
                let query_is_empty = q_terms.is_empty();
                if query_is_empty && phrase_terms.is_empty() {
                    return Ok(Vec::new());
                }
                let phrase_query_owned: Option<String> = if query_is_empty {
                    Some(phrase_terms.iter().map(|(t, _)| t.as_str()).collect::<Vec<_>>().join(" "))
                } else {
                    None
                };
                let effective_query = phrase_query_owned.as_deref().unwrap_or(query);
                let effective_require_all = if query_is_empty { true } else { *require_all };
                let effective_prefix = if query_is_empty { false } else { *prefix };

                // Single-pass BMW with inline zero-zstd `TAG_POS` phrase verification (zero widening retries!).
                ctx.check_cancel()?;
                let (hits, _) = text::search_bmw_full(
                    ctx.txn,
                    db,
                    effective_query,
                    k,
                    effective_require_all,
                    effective_prefix,
                    Some(&phrase_terms),
                    candidates,
                )?;
                ctx.charge_heap(hits.len().saturating_mul(16))?;
                Ok(hits.into_iter().map(|h| (h.key, h.score)).collect())
            } else {
                let (hits, _) = text::search_bmw_with_prefix(ctx.txn, db, query, k, *require_all, *prefix, candidates)?;
                ctx.charge_heap(hits.len().saturating_mul(16))?;
                Ok(hits.into_iter().map(|h| (h.key, h.score)).collect())
            }
        }
        ScoreSpec::VectorNear { index_id, vector, top_k } => {
            let def = ctx
                .schema
                .index_by_id(*index_id)
                .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index {}", index_id.0)))?;
            if !matches!(&def.kind, IndexKind::Vector { .. }) {
                return Err(ElmdbError::new(
                    ErrorCode::InvalidArgument,
                    format!("index '{}' is not a Vector index", def.name),
                ));
            }
            ctx.recorder.record_subdb_range(def.id, elmdb_vec::hnsw::RANGE_ALL.0, elmdb_vec::hnsw::RANGE_ALL.1);
            if !ctx.is_index_ready(*index_id)? {
                return Err(ElmdbError::new(ErrorCode::IndexNotReady, "vector index is not ready"));
            }
            let Some(db) = ctx.open_index_ro(*index_id)? else {
                return Ok(Vec::new());
            };
            // Do NOT clamp `top_k` by `limit_hint`: `search_near`'s HNSW beam width (`ef_eff` / `rerank_k`)
            // scales with `top_k`, so clamping Page 1 (`limit_hint = Some(L)`) while Page 2 has `limit_hint = None`
            // would widen the approximate search on Page 2 and silently drop higher-scoring hits across pages.
            let hits = search_near(
                ctx.txn,
                &ctx.dbs,
                def,
                db,
                vector,
                SearchNearOpts { top_k: *top_k, candidates, best_chunk_per_entity: true },
            )?;
            ctx.charge_heap(hits.len().saturating_mul(16))?;
            Ok(hits.into_iter().map(|h| (h.key, h.score as f64)).collect())
        }
        ScoreSpec::VectorLike { index_id, seed, top_k } => {
            let def = ctx
                .schema
                .index_by_id(*index_id)
                .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index {}", index_id.0)))?;
            if !matches!(&def.kind, IndexKind::Vector { .. }) {
                return Err(ElmdbError::new(
                    ErrorCode::InvalidArgument,
                    format!("index '{}' is not a Vector index", def.name),
                ));
            }
            ctx.recorder.record_subdb_range(def.id, elmdb_vec::hnsw::RANGE_ALL.0, elmdb_vec::hnsw::RANGE_ALL.1);
            if !ctx.is_index_ready(*index_id)? {
                return Err(ElmdbError::new(ErrorCode::IndexNotReady, "vector index is not ready"));
            }
            let Some(db) = ctx.open_index_ro(*index_id)? else {
                return Ok(Vec::new());
            };
            let hits = search_like(ctx.txn, &ctx.dbs, def, db, *seed, *top_k, candidates)?;
            ctx.charge_heap(hits.len().saturating_mul(16))?;
            Ok(hits.into_iter().map(|h| (h.key, h.score as f64)).collect())
        }
        ScoreSpec::RankIndex { index_id } => {
            let def = ctx
                .schema
                .index_by_id(*index_id)
                .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index {}", index_id.0)))?;
            if !matches!(&def.kind, IndexKind::Rank { .. }) {
                return Err(ElmdbError::new(
                    ErrorCode::InvalidArgument,
                    format!("index '{}' is not a Rank index", def.name),
                ));
            }
            ctx.recorder.record_subdb_range(def.id, rank::RANGE_ALL.0, rank::RANGE_ALL.1);
            if !ctx.is_index_ready(*index_id)? {
                return Err(ElmdbError::new(ErrorCode::IndexNotReady, "rank index is not ready"));
            }
            let Some(db) = ctx.open_index_ro(*index_id)? else {
                return Ok(Vec::new());
            };
            match candidates {
                None => {
                    let lim = limit_hint.map(|l| l.min(usize::MAX as u64) as usize);
                    let out = rank::scan_ranked(ctx.txn, db, false, lim)?;
                    ctx.charge_heap(out.len().saturating_mul(16))?;
                    Ok(out)
                }
                Some(allowed) => {
                    let mut out = Vec::with_capacity(allowed.len());
                    for &ek in allowed {
                        ctx.check_cancel()?;
                        if let Some(score) = rank::rank_of(ctx.txn, db, ek)? {
                            ctx.charge_heap(16)?;
                            out.push((ek, score));
                        }
                    }
                    out.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                    if let Some(l) = limit_hint {
                        out.truncate(l.min(usize::MAX as u64) as usize);
                    }
                    Ok(out)
                }
            }
        }
        ScoreSpec::FuzzyLabel { field, query, max_distance } => {
            if *max_distance > 2 {
                return Err(ElmdbError::new(
                    ErrorCode::InvalidArgument,
                    format!("fuzzyLabel maxDistance must be 0, 1, or 2 (got {max_distance})"),
                ));
            }
            let dist_cap = *max_distance;
            let q_low = elmdb_projections::trigram::fold_case(query);
            // Bound DFA heap footprint against `ExecBudgets::max_heap_bytes` (each state is 1 KiB,
            // with worst-case state multipliers of ~2 / ~12 / ~68 per UTF-8 byte for d = 0 / 1 / 2;
            // multi-byte UTF-8 sequences fan out intermediate states by distinct leading bytes).
            let states_per_byte: usize = match dist_cap {
                0 => 2,
                1 => 12,
                _ => 68,
            };
            let mut mb_prefixes = [false; 64];
            for &b in q_low.as_bytes() {
                if b >= 0xC0 {
                    mb_prefixes[(b - 0xC0) as usize] = true;
                }
            }
            let distinct_mb = mb_prefixes.iter().filter(|&&seen| seen).count();
            let mb_factor = if distinct_mb == 0 { 1 } else { 2usize.saturating_add(distinct_mb) };
            let est_dfa_bytes = q_low
                .len()
                .saturating_add(1)
                .saturating_mul(states_per_byte)
                .saturating_mul(mb_factor)
                .saturating_mul(1024);
            ctx.charge_heap(est_dfa_bytes)?;
            let builder = cached_levenshtein_builder(dist_cap);
            let dfa = builder.build_dfa(&q_low);
            let actual_dfa_bytes = dfa.num_states().saturating_mul(1024);
            if actual_dfa_bytes > est_dfa_bytes {
                ctx.charge_heap(actual_dfa_bytes - est_dfa_bytes)?;
            }

            // Fast path: DFA-guided B+Tree seek over a Ready single-field `Value` index!
            // Skips entire dead subtrees in O(seeks) without touching primary entity rows, collecting
            // any `> 240 B` `cut` string candidates in the same pass with zero extra seeks.
            if !ctx.force_unoptimized
                && candidates.is_none_or(|c| c.len() > 256)
                && let LogicalNode::Source(SourceSpec::Type { type_id, include_trashed: false }) = input
                && let Some(idx) = ctx.find_ready_value_index(*type_id, *field)?
                && matches!(&idx.kind, IndexKind::Value { fields, .. } if fields.len() == 1)
                && let Some(db) = ctx.open_index_ro(idx.id)?
            {
                ctx.recorder.record_subdb_range(idx.id, value::RANGE_MAIN.0, value::RANGE_MAIN.1);
                let max_ext_len = q_low.len().saturating_add(3);
                let cancel = ctx.budgets.cancel;
                let (mut hits, cut_candidates) =
                    value::scan_string_keys_guided_with_cut_candidates(ctx.txn, db, |s| {
                        if let Some(flag) = cancel
                            && flag.load(AtomicOrd::Relaxed)
                        {
                            return Err(ElmdbError::new(ErrorCode::Cancelled, "query cancelled"));
                        }
                        Ok(guide_fuzzy_dfa_key(&dfa, max_ext_len, s))
                    })?;
                ctx.charge_heap(hits.len().saturating_mul(16))?;
                if let Some(allowed) = candidates {
                    hits.retain(|(ek, _)| allowed.contains(ek));
                }

                if !cut_candidates.is_empty() {
                    let mut fmask = FieldMask::empty();
                    fmask.insert(*field);
                    for ek in cut_candidates {
                        ctx.check_cancel()?;
                        if let Some(allowed) = candidates
                            && !allowed.contains(&ek)
                        {
                            continue;
                        }
                        ctx.recorder.record_point_entity(ek, &fmask);
                        if let Some(Some(CanonicalValue::String(s))) = ctx.read_field(ek, *field)? {
                            let cand_low = elmdb_projections::trigram::fold_case(&s);
                            if let Distance::Exact(d) = dfa.eval(&cand_low) {
                                ctx.charge_heap(16)?;
                                hits.push((ek, 1.0 / (1.0 + (d as f64))));
                            }
                        }
                    }
                }
                hits.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                ctx.explain.pushed_filters.push("GuidedFuzzyDfa".to_string());
                return Ok(hits);
            }

            let keys: Vec<EntityKey> = match candidates {
                Some(set) => set.iter().copied().collect(),
                None => {
                    let s = eval_stream(ctx, input, None)?;
                    collect_all_pairs(ctx, s, BATCH_SIZE as u16)?.into_iter().map(|(k, _)| k).collect()
                }
            };
            let mut fmask = FieldMask::empty();
            fmask.insert(*field);
            let mut out = Vec::new();
            for ek in keys {
                ctx.check_cancel()?;
                ctx.recorder.record_point_entity(ek, &fmask);
                if let Some(Some(CanonicalValue::String(s))) = ctx.read_field(ek, *field)? {
                    let cand_low = elmdb_projections::trigram::fold_case(&s);
                    match dfa.eval(&cand_low) {
                        Distance::Exact(d) => {
                            ctx.charge_heap(16)?;
                            let score = 1.0 / (1.0 + (d as f64));
                            out.push((ek, score));
                        }
                        Distance::AtLeast(_) => {}
                    }
                }
            }
            out.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            Ok(out)
        }
        ScoreSpec::RecencyDecay { field, now_ms, half_life_ms } => {
            if !half_life_ms.is_finite() || *half_life_ms <= 0.0 {
                return Err(ElmdbError::new(ErrorCode::InvalidArgument, "half_life_ms must be > 0"));
            }
            let keys: Vec<EntityKey> = match candidates {
                Some(set) => set.iter().copied().collect(),
                None => {
                    let s = eval_stream(ctx, input, None)?;
                    collect_all_pairs(ctx, s, BATCH_SIZE as u16)?.into_iter().map(|(k, _)| k).collect()
                }
            };
            let mut fmask = FieldMask::empty();
            fmask.insert(*field);
            let mut out = Vec::with_capacity(keys.len());
            for ek in keys {
                ctx.check_cancel()?;
                ctx.recorder.record_point_entity(ek, &fmask);
                if let Some(Some(ms)) = ctx.with_field_view(ek, *field, |val_opt| {
                    Ok(match val_opt {
                        Some(
                            ValueView::Ref(ScalarRef::Timestamp { ms, .. })
                            | ValueView::Canon(&CanonicalValue::Timestamp { ms, .. })
                            | ValueView::Ref(ScalarRef::Int(ms))
                            | ValueView::Canon(&CanonicalValue::Int(ms)),
                        ) => Some(ms),
                        _ => None,
                    })
                })? {
                    ctx.charge_heap(16)?;
                    let age = now_ms.saturating_sub(ms).max(0) as f64;
                    let score = libm::pow(0.5, age / *half_life_ms);
                    out.push((ek, score));
                }
            }
            out.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            Ok(out)
        }
        ScoreSpec::Fuse { inputs, method } => {
            if inputs.is_empty() {
                return Ok(Vec::new());
            }
            for (_, weight) in inputs {
                if !weight.is_finite() || *weight < 0.0 {
                    return Err(ElmdbError::new(ErrorCode::InvalidArgument, "Fuse weight must be finite and >= 0"));
                }
            }
            let mut fused: FxHashMap<EntityKey, f64> = FxHashMap::default();
            match *method {
                FuseMethod::Rrf { k } => {
                    if !k.is_finite() || k <= 0.0 {
                        return Err(ElmdbError::new(ErrorCode::InvalidArgument, "RRF k must be > 0"));
                    }
                    for (sub_spec, weight) in inputs {
                        ctx.check_cancel()?;
                        if *weight == 0.0 {
                            continue;
                        }
                        let mut sub_hits = eval_score_signal(ctx, input, sub_spec, candidates, None)?;
                        sub_hits.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                        for (rank_0, (ek, _)) in sub_hits.into_iter().enumerate() {
                            if rank_0 & 255 == 0 {
                                ctx.check_cancel()?;
                            }
                            let contrib = *weight / (k + (rank_0 as f64) + 1.0);
                            let prev_len = fused.len();
                            *fused.entry(ek).or_insert(0.0) += contrib;
                            if fused.len() > prev_len {
                                ctx.charge_heap(24)?;
                            }
                        }
                    }
                }
                FuseMethod::LinearNormalized => {
                    for (sub_spec, weight) in inputs {
                        ctx.check_cancel()?;
                        if *weight == 0.0 {
                            continue;
                        }
                        let sub_hits = eval_score_signal(ctx, input, sub_spec, candidates, None)?;
                        if sub_hits.is_empty() {
                            continue;
                        }
                        let mut min_s = f64::INFINITY;
                        let mut max_s = f64::NEG_INFINITY;
                        for &(_, s) in &sub_hits {
                            if s.is_finite() {
                                min_s = min_s.min(s);
                                max_s = max_s.max(s);
                            }
                        }
                        if !min_s.is_finite() || !max_s.is_finite() {
                            continue;
                        }
                        let span = max_s - min_s;
                        let overflow_span = !span.is_finite();
                        let half_min = min_s * 0.5;
                        let half_span = (max_s * 0.5) - half_min;
                        for (idx, (ek, s)) in sub_hits.into_iter().enumerate() {
                            if idx & 255 == 0 {
                                ctx.check_cancel()?;
                            }
                            if !s.is_finite() {
                                continue;
                            }
                            // Guard `max == min` (never divides by zero!) AND `max - min == Inf` overflow!
                            let norm = if min_s == max_s {
                                if s > 0.0 { 1.0 } else { 0.0 }
                            } else if overflow_span {
                                (((s * 0.5) - half_min) / half_span).clamp(0.0, 1.0)
                            } else {
                                ((s - min_s) / span).clamp(0.0, 1.0)
                            };
                            let prev_len = fused.len();
                            *fused.entry(ek).or_insert(0.0) += *weight * norm;
                            if fused.len() > prev_len {
                                ctx.charge_heap(24)?;
                            }
                        }
                    }
                }
            }
            let mut out: Vec<(EntityKey, f64)> = fused.into_iter().collect();
            out.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            if let Some(lim) = limit_hint {
                out.truncate(lim.min(usize::MAX as u64) as usize);
            }
            Ok(out)
        }
    }
}
