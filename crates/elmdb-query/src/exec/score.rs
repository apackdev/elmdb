use super::*;
use std::collections::hash_map::Entry;

pub(super) fn score_index_id(spec: &ScoreSpec) -> Option<IndexId> {
    match spec {
        ScoreSpec::Bm25f { index_id, .. }
        | ScoreSpec::VectorNear { index_id, .. }
        | ScoreSpec::VectorLike { index_id, .. }
        | ScoreSpec::RankIndex { index_id } => Some(*index_id),
        ScoreSpec::FuzzyLabel { .. } | ScoreSpec::RecencyDecay { .. } | ScoreSpec::Fuse { .. } => None,
    }
}

/// Returns `Ok(true)` iff `spec` is a `ScoreSpec::Fuse` whose active (`weight > 0.0`) legs are ALL
/// index-ID-backed (`Bm25f`, `VectorNear`, `VectorLike`, `RankIndex`, or nested `Fuse` thereof —
/// never `FuzzyLabel` or `RecencyDecay`) and belong exclusively to `type_id`.
/// Returns `Err(UnknownIndex)` if any referenced `IndexId` does not exist in `schema`.
pub(super) fn fuse_all_index_id_for_type(schema: &CompiledSchema, type_id: TypeId, spec: &ScoreSpec) -> Result<bool> {
    let ScoreSpec::Fuse { inputs, .. } = spec else {
        return Ok(false);
    };
    let mut saw_active = false;
    for (sub, _) in inputs.iter().filter(|(_, w)| *w > 0.0) {
        saw_active = true;
        if let Some(idx_id) = score_index_id(sub) {
            let def = schema
                .index_by_id(idx_id)
                .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index {}", idx_id.0)))?;
            if def.type_id != type_id {
                return Ok(false);
            }
        } else if !fuse_all_index_id_for_type(schema, type_id, sub)? {
            return Ok(false);
        }
    }
    Ok(saw_active)
}

pub(super) fn score_leg_uses_limit_hint(spec: &ScoreSpec, has_candidates: bool) -> bool {
    match spec {
        ScoreSpec::Bm25f { top_k: None, .. } => true,
        ScoreSpec::RankIndex { .. } => !has_candidates,
        ScoreSpec::Fuse { inputs, method: FuseMethod::Rrf { .. } } => {
            inputs.iter().any(|(s, w)| *w > 0.0 && score_leg_uses_limit_hint(s, has_candidates))
        }
        ScoreSpec::Bm25f { top_k: Some(_), .. }
        | ScoreSpec::VectorNear { .. }
        | ScoreSpec::VectorLike { .. }
        | ScoreSpec::FuzzyLabel { .. }
        | ScoreSpec::RecencyDecay { .. }
        | ScoreSpec::Fuse { method: FuseMethod::LinearNormalized, .. } => false,
    }
}

/// Resolve point ranks only when all outstanding contenders fit one batch.
/// For larger sets RRF widens its sorted window instead.
fn resolve_rank_contenders<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    index_id: IndexId,
    contenders: impl Iterator<Item = EntityKey>,
    cache: &mut FxHashMap<EntityKey, Option<u64>>,
) -> Result<()> {
    let mut keys = [EntityKey(0); rank::ORDINAL_BATCH];
    let mut len = 0;
    for key in contenders.filter(|key| !cache.contains_key(key)) {
        let Some(slot) = keys.get_mut(len) else {
            return Ok(());
        };
        *slot = key;
        len += 1;
    }
    if len == 0 {
        return Ok(());
    }
    let Some(db) = ctx.open_index_ro(index_id)? else {
        return Ok(());
    };
    let budget = ScanBudget::new(&mut ctx.heap_used, ctx.budgets.max_heap_bytes, ctx.budgets.cancel);
    rank::ordinal_ranks_budgeted(ctx.txn, db, &keys[..len], &budget, |key, rank| {
        cache.insert(key, rank);
    })
}

pub(super) fn ctx_retained_cache_bytes<R: KvRead>(ctx: &ExecCtx<'_, R>) -> usize {
    let raw_bytes: usize = ctx.raw_row_cache.values().map(|b| b.len().saturating_add(48)).sum();
    let ext_bytes: usize = ctx.resolved_ext_ids.values().map(|s| s.len().saturating_add(48)).sum();
    raw_bytes.saturating_add(ext_bytes)
}

#[derive(Debug, Clone, Copy)]
pub(super) struct WorstFirstPair(pub(super) EntityKey, pub(super) f64);

impl PartialEq for WorstFirstPair {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for WorstFirstPair {}

impl PartialOrd for WorstFirstPair {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for WorstFirstPair {
    fn cmp(&self, other: &Self) -> Ordering {
        other.1.total_cmp(&self.1).then_with(|| self.0.cmp(&other.0))
    }
}

pub(super) fn eval_score<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    input: &LogicalNode,
    spec: &ScoreSpec,
    limit_hint: Option<u64>,
) -> Result<StreamOp> {
    // Score each distinct entity once and track only its extra occurrences.
    let mut repeats = FxHashMap::<EntityKey, usize>::default();
    // Skip candidate filtering only when the live source and every
    // participating index refer to exactly the same type.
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
            if !ctx.force_unoptimized && fuse_all_index_id_for_type(ctx.schema, *type_id, spec)? =>
        {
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
            | SourceSpec::LiteralKeys(_)
            | SourceSpec::ResolvedIds { .. },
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
            if literal_input(input).is_none() {
                Some(pairs.into_iter().map(|(key, _)| key).collect())
            } else {
                let mut candidates = FxHashSet::default();
                for (key, _) in pairs {
                    ctx.check_cancel()?;
                    if candidates.insert(key) {
                        continue;
                    }
                    match repeats.entry(key) {
                        Entry::Vacant(slot) => {
                            ctx.charge_heap(32)?;
                            slot.insert(1);
                        }
                        Entry::Occupied(mut slot) => *slot.get_mut() += 1,
                    }
                }
                Some(candidates)
            }
        }
    };

    let mut scored = eval_score_signal(ctx, input, spec, cand_set.as_ref(), limit_hint)?;
    if !repeats.is_empty() {
        // Restore only the occurrences surviving the score. Expand backwards
        // in place so an outer slice sees the correct order and multiplicity.
        let extra: usize = scored.iter().filter_map(|(key, _)| repeats.get(key)).sum();
        ctx.charge_heap(extra.saturating_mul(size_of::<(EntityKey, f64)>()))?;
        let original = scored.len();
        let mut end = original + extra;
        scored.resize(end, (EntityKey(0), 0.0));
        for i in (0..original).rev() {
            ctx.check_cancel()?;
            let pair = scored[i];
            let start = end - 1 - repeats.get(&pair.0).copied().unwrap_or_default();
            scored[start..end].fill(pair);
            end = start;
        }
    }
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
                let mut bmw_charge = 0usize;
                let (hits, _) = {
                    let mut budget = ScanBudget::new(&mut bmw_charge, ctx.remaining_heap(), ctx.budgets.cancel);
                    text::search_bmw_full_budgeted(
                        ctx.txn,
                        db,
                        effective_query,
                        k,
                        effective_require_all,
                        effective_prefix,
                        Some(&phrase_terms),
                        candidates,
                        &mut budget,
                    )?
                };
                ctx.charge_heap(hits.len().saturating_mul(16))?;
                Ok(hits.into_iter().map(|h| (h.key, h.score)).collect())
            } else {
                let mut bmw_charge = 0usize;
                let (hits, _) = {
                    let mut budget = ScanBudget::new(&mut bmw_charge, ctx.remaining_heap(), ctx.budgets.cancel);
                    text::search_bmw_full_budgeted(
                        ctx.txn,
                        db,
                        query,
                        k,
                        *require_all,
                        *prefix,
                        None,
                        candidates,
                        &mut budget,
                    )?
                };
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
                    let mut rank_charge = 0usize;
                    let out = {
                        let mut budget = ScanBudget::new(&mut rank_charge, ctx.remaining_heap(), ctx.budgets.cancel);
                        rank::scan_ranked_budgeted(ctx.txn, db, false, lim, &mut budget)?
                    };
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
                        let cap = l.min(usize::MAX as u64) as usize;
                        if out.len() > cap {
                            ctx.heap_used = ctx.heap_used.saturating_sub((out.len() - cap).saturating_mul(16));
                            out.truncate(cap);
                        }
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
                let is_covering = index_is_covering(idx);
                let mut scan_charge = 0usize;
                let (raw_hits, cut_candidates) = {
                    let mut budget = ScanBudget::new(&mut scan_charge, ctx.remaining_heap(), ctx.budgets.cancel);
                    value::scan_string_keys_guided_with_ext_ids(
                        ctx.txn,
                        db,
                        is_covering,
                        ctx.collect_ext_ids,
                        &mut budget,
                        |s, is_cut| {
                            if is_cut {
                                let folded = elmdb_projections::trigram::fold_case(s);
                                let mut st = dfa.initial_state();
                                for &b in folded.as_bytes() {
                                    st = dfa.transition(st, b);
                                    if st == SINK_STATE {
                                        break;
                                    }
                                }
                                if st != SINK_STATE {
                                    return Ok(GuidedAction::CheckPrimary);
                                }
                            }
                            Ok(guide_fuzzy_dfa_key(&dfa, max_ext_len, s))
                        },
                    )?
                };
                let mut hits: Vec<(EntityKey, f64)> = Vec::with_capacity(raw_hits.len());
                for (ek, score, ext_id) in raw_hits {
                    if let Some(allowed) = candidates
                        && !allowed.contains(&ek)
                    {
                        continue;
                    }
                    ctx.charge_heap(16)?;
                    ctx.record_resolved_ext_id(ek, ext_id)?;
                    hits.push((ek, score));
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
                    // Progressive Fagin Threshold-Algorithm (TA) windowing when bounded by `limit_hint`:
                    // pulls small sorted windows (`max(16 * lim, 256)`) from index legs, resolves any
                    // `RankIndex` point ranks for Top-`lim` contenders sharing one scan per marked cell,
                    // and stops as soon as the `lim`-th exact score strictly dominates all outside upper bounds!
                    if !ctx.force_unoptimized
                        && let Some(lim_u64) = limit_hint
                    {
                        let lim = lim_u64.min(usize::MAX as u64) as usize;
                        let active: Vec<(&ScoreSpec, f64)> =
                            inputs.iter().filter(|(_, w)| *w > 0.0).map(|(s, w)| (s, *w)).collect();
                        if active.is_empty() {
                            return Ok(Vec::new());
                        }
                        if lim == 0 {
                            for &(sub_spec, _) in &active {
                                let _ = eval_score_signal(ctx, input, sub_spec, candidates, Some(0))?;
                            }
                            return Ok(Vec::new());
                        }
                        let has_candidates = candidates.is_some();
                        if active.iter().any(|(s, _)| score_leg_uses_limit_hint(s, has_candidates)) {
                            let mut window: usize =
                                if active.len() == 1 { lim } else { lim.saturating_mul(16).max(256) };
                            let mut leg_hits: Vec<Vec<(EntityKey, f64)>> = vec![Vec::new(); active.len()];
                            let mut leg_charged: Vec<usize> = vec![0; active.len()];
                            let mut leg_exhausted: Vec<bool> = vec![false; active.len()];
                            let mut rank_point_cache: Vec<FxHashMap<EntityKey, Option<u64>>> =
                                vec![FxHashMap::default(); active.len()];

                            loop {
                                ctx.check_cancel()?;
                                for (i, &(sub_spec, _)) in active.iter().enumerate() {
                                    if leg_exhausted[i] {
                                        continue;
                                    }
                                    let uses_hint = score_leg_uses_limit_hint(sub_spec, has_candidates);
                                    let hint = if uses_hint { Some(window as u64) } else { None };
                                    leg_hits[i] = Vec::new();
                                    ctx.heap_used = ctx.heap_used.saturating_sub(leg_charged[i]);
                                    leg_charged[i] = 0;
                                    let transient_before = ctx.heap_used.saturating_sub(ctx_retained_cache_bytes(ctx));
                                    let mut sub = eval_score_signal(ctx, input, sub_spec, candidates, hint)?;
                                    let transient_after = ctx.heap_used.saturating_sub(ctx_retained_cache_bytes(ctx));
                                    leg_charged[i] = transient_after.saturating_sub(transient_before);
                                    sub.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                                    if !uses_hint || sub.len() < window {
                                        leg_exhausted[i] = true;
                                    }
                                    leg_hits[i] = sub;
                                }

                                let mut rank_maps: Vec<FxHashMap<EntityKey, usize>> = Vec::with_capacity(active.len());
                                let mut seen_keys: Vec<EntityKey> = Vec::new();
                                for sub in &leg_hits {
                                    let mut rmap: FxHashMap<EntityKey, usize> =
                                        FxHashMap::with_capacity_and_hasher(sub.len(), Default::default());
                                    for (r0, &(ek, _)) in sub.iter().enumerate() {
                                        rmap.insert(ek, r0);
                                        seen_keys.push(ek);
                                    }
                                    rank_maps.push(rmap);
                                }
                                seen_keys.sort_unstable();
                                seen_keys.dedup();

                                if leg_exhausted.iter().all(|&e| e) {
                                    let out_len = seen_keys.len().min(lim);
                                    ctx.charge_heap(out_len.saturating_mul(16))?;
                                    let mut out: Vec<(EntityKey, f64)> = Vec::with_capacity(seen_keys.len());
                                    for ek in seen_keys {
                                        let mut s = 0.0;
                                        for (i, &(_, w)) in active.iter().enumerate() {
                                            if let Some(&r0) = rank_maps[i].get(&ek) {
                                                s += w / (k + (r0 as f64) + 1.0);
                                            }
                                        }
                                        out.push((ek, s));
                                    }
                                    out.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                                    out.truncate(lim);
                                    for &c in &leg_charged {
                                        ctx.heap_used = ctx.heap_used.saturating_sub(c);
                                    }
                                    return checked_fusion(out);
                                }

                                let ub_leg: Vec<f64> = active
                                    .iter()
                                    .enumerate()
                                    .map(
                                        |(i, &(_, w))| {
                                            if leg_exhausted[i] { 0.0 } else { w / (k + (window as f64) + 1.0) }
                                        },
                                    )
                                    .collect();
                                let threshold_unseen: f64 = ub_leg.iter().sum();

                                let compute_bounds = |ek: EntityKey,
                                                      rank_maps: &[FxHashMap<EntityKey, usize>],
                                                      point_cache: &[FxHashMap<EntityKey, Option<u64>>]|
                                 -> (f64, f64) {
                                    let mut known = 0.0;
                                    let mut miss = 0.0;
                                    for (i, &(_, w)) in active.iter().enumerate() {
                                        if let Some(&r0) = rank_maps[i].get(&ek) {
                                            known += w / (k + (r0 as f64) + 1.0);
                                        } else if let Some(&opt_r0) = point_cache[i].get(&ek) {
                                            if let Some(r0) = opt_r0 {
                                                known += w / (k + (r0 as f64) + 1.0);
                                            }
                                        } else {
                                            miss += ub_leg[i];
                                        }
                                    }
                                    (known, miss)
                                };

                                // Exact `RankIndex` ordinal rank resolution for Top-`lim` contenders.
                                let mut prelim: Vec<(EntityKey, f64, f64)> = seen_keys
                                    .iter()
                                    .map(|&ek| {
                                        let (kn, ms) = compute_bounds(ek, &rank_maps, &rank_point_cache);
                                        (ek, kn, ms)
                                    })
                                    .collect();
                                prelim.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                                let floor_known = prelim[lim - 1].1;
                                // mutant-skip: replace > with >= in eval_score_signal
                                // Heuristic gate for point rank resolution, strict final domination check below holds exactness either way.
                                if floor_known > threshold_unseen {
                                    for (i, &(sub_spec, _)) in active.iter().enumerate() {
                                        // mutant-skip: delete ! in eval_score_signal
                                        // Optimization skip: an exhausted RankIndex leg already has all ranked keys in `rank_maps[i]`.
                                        if !leg_exhausted[i]
                                            && let ScoreSpec::RankIndex { index_id } = sub_spec
                                        {
                                            let contenders = prelim
                                                .iter()
                                                .filter(|&&(_, kn, ms)| kn + ms >= floor_known)
                                                .map(|&(ek, _, _)| ek)
                                                .filter(|ek| !rank_maps[i].contains_key(ek));
                                            resolve_rank_contenders(
                                                ctx,
                                                *index_id,
                                                contenders,
                                                &mut rank_point_cache[i],
                                            )?;
                                        }
                                    }
                                }

                                let mut cands: Vec<(EntityKey, f64, f64)> = seen_keys
                                    .iter()
                                    .map(|&ek| {
                                        let (kn, ms) = compute_bounds(ek, &rank_maps, &rank_point_cache);
                                        (ek, kn, ms)
                                    })
                                    .collect();
                                cands.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

                                if cands.len() >= lim {
                                    let top_exact = cands[..lim].iter().all(|&(_, _, ms)| ms == 0.0);
                                    let kth_score = cands[lim - 1].1;
                                    if top_exact
                                        && kth_score > threshold_unseen
                                        && cands[lim..].iter().all(|&(_, kn, ms)| kth_score > kn + ms)
                                    {
                                        ctx.charge_heap(lim.saturating_mul(16))?;
                                        let out = cands.into_iter().take(lim).map(|(ek, kn, _)| (ek, kn)).collect();
                                        for &c in &leg_charged {
                                            ctx.heap_used = ctx.heap_used.saturating_sub(c);
                                        }
                                        return checked_fusion(out);
                                    }
                                }

                                window = window.saturating_mul(2);
                            }
                        }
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
            if let Some(lim) = limit_hint {
                let cap = lim.min(usize::MAX as u64) as usize;
                if cap == 0 {
                    return Ok(Vec::new());
                }
                let mut heap: BinaryHeap<WorstFirstPair> = BinaryHeap::with_capacity(cap.min(1024));
                for (ek, score) in fused {
                    let item = WorstFirstPair(ek, score);
                    if heap.len() < cap {
                        heap.push(item);
                    } else if let Some(worst) = heap.peek()
                        && item.cmp(worst).is_lt()
                    {
                        heap.pop();
                        heap.push(item);
                    }
                }
                let mut out: Vec<(EntityKey, f64)> = heap.into_iter().map(|WorstFirstPair(k, s)| (k, s)).collect();
                out.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                checked_fusion(out)
            } else {
                let mut out: Vec<(EntityKey, f64)> = fused.into_iter().collect();
                out.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                checked_fusion(out)
            }
        }
    }
}

// Fusion inputs are finite and nonnegative after normalization. All paths
// return best-first, so any sum that overflowed must lead the page. Check
// before a parent fusion consumes these scores or a cursor is constructed.
fn checked_fusion(hits: Vec<(EntityKey, f64)>) -> Result<Vec<(EntityKey, f64)>> {
    if hits.first().is_some_and(|(_, score)| !score.is_finite()) {
        return Err(ElmdbError::new(ErrorCode::ResourceLimit, "fused score exceeds the finite range"));
    }
    Ok(hits)
}
