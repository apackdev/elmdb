use super::*;

/// Execution context carrying MVCC RO or active RW snapshot, pinned schema, budgets, read recorder, and `EXPLAIN`.
pub(super) struct ExecCtx<'a, R: KvRead> {
    pub(super) scope: Option<LockScopeId>,
    pub(super) txn: &'a R,
    pub(super) schema: &'a CompiledSchema,
    pub(super) dbs: SystemDbs,
    pub(super) collators: &'a CollatorCache,
    pub(super) csr_cache: Option<&'a CsrCache>,
    pub(super) meta_cache: Option<&'a SnapshotMetaCache>,
    pub(super) cached_strategy: Option<&'a crate::cache::CachedStrategy>,
    pub(super) order_plan_consumed: bool,
    pub(super) budgets: ExecBudgets<'a>,
    pub(super) recorder: &'a mut dyn QueryReadRecorder,
    pub(super) explain: ExplainPlan,
    pub(super) heap_used: usize,
    pub(super) row_cache: FxHashMap<EntityKey, PackedRow>,
    pub(super) raw_row_cache: FxHashMap<EntityKey, Vec<u8>>,
    pub(super) visibility_cache: FxHashMap<EntityKey, Option<bool>>,
    pub(super) resolved_ext_ids: FxHashMap<EntityKey, String>,
    pub(super) collect_ext_ids: bool,
    pub(super) cache_raw_rows: bool,
    pub(super) regex_cache: FxHashMap<String, Regex>,
    pub(super) force_unoptimized: bool,
    pub(super) last_page_ordinal: u64,
    pub(super) last_emitted_pair: Option<(EntityKey, f64)>,
    pub(super) last_cursor_field_value: Option<(EntityKey, FieldId, CanonicalValue)>,
}

impl<'a, R: KvRead> ExecCtx<'a, R> {
    #[inline]
    pub(super) fn check_cancel(&self) -> Result<()> {
        if let Some(flag) = self.budgets.cancel
            && flag.load(AtomicOrd::Relaxed)
        {
            return Err(ElmdbError::new(ErrorCode::Cancelled, "query cancelled"));
        }
        Ok(())
    }

    #[inline]
    pub(super) fn charge_heap(&mut self, bytes: usize) -> Result<()> {
        self.heap_used = self.heap_used.saturating_add(bytes);
        if self.heap_used > self.budgets.max_heap_bytes {
            return Err(ElmdbError::new(
                ErrorCode::ResourceLimit,
                format!("query exceeded heap budget ({} B)", self.budgets.max_heap_bytes),
            ));
        }
        Ok(())
    }

    #[inline]
    pub(super) fn cut_scan(&self) -> elmdb_projections::CutScan<'a> {
        elmdb_projections::CutScan {
            cache: self.meta_cache.map(|m| &m.cut_cache),
            max_heap_bytes: self.remaining_heap(),
            cancel: self.budgets.cancel,
        }
    }

    pub(super) fn remaining_heap(&self) -> usize {
        self.budgets.max_heap_bytes.saturating_sub(self.heap_used)
    }

    #[inline]
    pub(super) fn is_index_ready(&self, index_id: IndexId) -> Result<bool> {
        is_index_ready_cached(self.txn, &self.dbs, self.meta_cache, index_id)
    }

    pub(super) fn open_index_ro(&self, index_id: IndexId) -> Result<Option<SubDbHandle>> {
        if let Some(meta) = self.meta_cache {
            return meta.open_index_ro(self.txn, self.schema, index_id);
        }
        let def = self
            .schema
            .index_by_id(index_id)
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index id {}", index_id.0)))?;
        let handle = self.txn.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT)?;
        Ok(handle)
    }

    #[inline]
    pub(super) fn find_ready_value_index(&self, type_id: TypeId, field: FieldId) -> Result<Option<&'a IndexDef>> {
        find_ready_value_index_with_meta(self.txn, &self.dbs, self.meta_cache, self.schema, type_id, field)
    }

    #[inline]
    pub(super) fn find_best_compound_value_index(
        &self,
        type_id: TypeId,
        conjuncts: &[FilterExpr],
        order_field: Option<FieldId>,
    ) -> Result<Option<CompoundIndexMatch>> {
        find_best_compound_value_index_with_meta(
            self.txn,
            &self.dbs,
            self.meta_cache,
            self.schema,
            type_id,
            conjuncts,
            order_field,
        )
    }

    /// Resolves a ready `Value` index on `(type_id, field)`, consulting the snapshot-validated
    /// `cached_strategy` first.
    pub(super) fn find_ready_value_index_cached(
        &self,
        type_id: TypeId,
        field: FieldId,
    ) -> Result<Option<&'a IndexDef>> {
        if let Some(strat) = self.cached_strategy {
            for idx_id in [strat.chosen_index, strat.order_index_id()].into_iter().flatten() {
                if let Some(def) = self.schema.index_by_id(idx_id)
                    && def.type_id == type_id
                    && matches!(&def.kind, IndexKind::Value { fields, .. } if fields.first() == Some(&field))
                {
                    return Ok(Some(def));
                }
            }
        }
        self.find_ready_value_index(type_id, field)
    }

    /// Resolves a ready `Trigram` index on `(type_id, field)`, consulting `cached_strategy` first.
    pub(super) fn find_ready_trigram_index_cached(
        &self,
        type_id: TypeId,
        field: FieldId,
    ) -> Result<Option<&'a IndexDef>> {
        if let Some(idx_id) = self.cached_strategy.and_then(|s| s.use_trigram_index)
            && let Some(def) = self.schema.index_by_id(idx_id)
            && def.type_id == type_id
            && matches!(&def.kind, IndexKind::Trigram { fields } if fields.contains(&field))
        {
            return Ok(Some(def));
        }
        find_ready_trigram_index_with_meta(self.txn, &self.dbs, self.meta_cache, self.schema, type_id, field)
    }

    /// Records an `ext_id` read directly from an index posting (`store_ext_id: true`), charging
    /// its memory footprint against the query's `ExecBudgets::max_heap_bytes` (`64 MiB` default).
    pub(super) fn record_resolved_ext_id(&mut self, key: EntityKey, ext_id: Option<String>) -> Result<()> {
        if !self.collect_ext_ids {
            return Ok(());
        }
        let Some(s) = ext_id else {
            return Ok(());
        };
        if self.resolved_ext_ids.contains_key(&key) {
            return Ok(());
        }
        self.charge_heap(s.len().saturating_add(48))?;
        self.resolved_ext_ids.insert(key, s);
        Ok(())
    }

    /// Stores raw entity row bytes in the bounded per-query `raw_row_cache` so downstream
    /// operators (`Filter`, `OrderSlice`, `Rows`, `compute_next_cursor`) never fetch the same
    /// `EntityKey` from storage twice. Moves `Cow::Owned` buffers with zero extra copies.
    pub(super) fn cache_raw_row(&mut self, key: EntityKey, raw: KvBytes<'_>) {
        if !self.cache_raw_rows || self.raw_row_cache.contains_key(&key) {
            return;
        }
        let approx = raw.len().saturating_add(48);
        if self.raw_row_cache.len() < 4096
            && raw.len() <= 16_384
            && self.heap_used.saturating_add(approx) <= self.budgets.max_heap_bytes / 2
        {
            self.heap_used = self.heap_used.saturating_add(approx);
            self.raw_row_cache.insert(key, raw.into_owned());
        }
    }

    /// Pops raw entity bytes from `raw_row_cache`, releasing its accounted `heap_used`.
    pub(super) fn take_raw_row(&mut self, key: EntityKey) -> Option<Vec<u8>> {
        let raw = self.raw_row_cache.remove(&key)?;
        let approx = raw.len().saturating_add(48);
        self.heap_used = self.heap_used.saturating_sub(approx);
        Some(raw)
    }

    /// Reads ONLY `(type_id, is_trashed)` from `row_cache`, `raw_row_cache`, or primary storage
    /// without allocating `ext_id: String` or decompressing fields.
    pub(super) fn read_header_meta(&mut self, key: EntityKey) -> Result<Option<(TypeId, bool)>> {
        if let Some(cached) = self.row_cache.get(&key) {
            return Ok(Some((cached.header.type_id, cached.header.is_trashed())));
        }
        if let Some(raw) = self.raw_row_cache.get(&key) {
            let (hdr, _) = decode_row_header_ref(raw)?;
            return Ok(Some((hdr.type_id, hdr.is_trashed())));
        }
        if !self.cache_raw_rows {
            return self.txn.get_with(self.dbs.entities, &key.to_ne_bytes(), |raw| {
                let (hdr, _) = decode_row_header_ref(raw)?;
                Ok((hdr.type_id, hdr.is_trashed()))
            });
        }
        let Some(raw) = self.txn.get(self.dbs.entities, &key.to_ne_bytes())? else {
            return Ok(None);
        };
        let (type_id, trashed) = {
            let (hdr, _) = decode_row_header_ref(&raw)?;
            (hdr.type_id, hdr.is_trashed())
        };
        if !trashed {
            self.cache_raw_row(key, raw);
        }
        Ok(Some((type_id, trashed)))
    }

    pub(super) fn resolve_slot(&mut self, key: EntityKey, binding: FieldId) -> Result<Option<FieldId>> {
        if !self.schema.is_query_binding(binding) {
            return Ok(Some(binding));
        }
        self.recorder.record_point_entity_all_fields(key);
        let Some((ty, _)) = self.read_header_meta(key)? else {
            return Ok(None);
        };
        Ok(self.schema.physical_field(ty, binding))
    }

    /// Reads a single declared `FieldId` zero-copy from `row_cache`, `raw_row_cache`, or `PackedRowRef`,
    /// invoking `eval` with a borrowed `ValueView` (zero heap allocation for uncompressed inline scalars).
    pub(super) fn with_field_view<T>(
        &mut self,
        key: EntityKey,
        field: FieldId,
        eval: impl FnOnce(Option<ValueView<'_>>) -> Result<T>,
    ) -> Result<Option<T>> {
        let Some(field) = self.resolve_slot(key, field)? else {
            return Ok(Some(eval(None)?));
        };
        if let Some(cached) = self.row_cache.get(&key) {
            return Ok(Some(eval(cached.fields.get(&field).map(ValueView::Canon))?));
        }
        if let Some(raw) = self.raw_row_cache.get(&key) {
            let row_ref = PackedRowRef::parse(raw)?;
            self.explain.rows_scanned += 1;
            return match row_ref.probe_field_dir(field)? {
                None => Ok(Some(eval(None)?)),
                Some(FieldDirProbe::Inline { fflags, val_off }) => {
                    let dec = row_ref.decode_inline_dir_hit(fflags, val_off)?;
                    let view = match &dec {
                        DecodedFieldRef::Borrowed(vr) => ValueView::Ref(*vr),
                        DecodedFieldRef::Owned(cv) => ValueView::Canon(cv),
                    };
                    Ok(Some(eval(Some(view))?))
                }
                Some(FieldDirProbe::SpilledBlob { expected_len }) => {
                    let v = self
                        .txn
                        .get_with(self.dbs.blobs, &blob_key(key, field), |b| {
                            decode_spilled_blob_value(expected_len, b)
                        })?
                        .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, format!("missing blob for {field:?}")))?;
                    Ok(Some(eval(Some(ValueView::Canon(&v)))?))
                }
            };
        }
        if !self.cache_raw_rows {
            enum ProbeOut<U> {
                Done(U),
                Spilled(usize),
            }
            let mut eval_opt = Some(eval);
            let Some(probe) =
                self.txn.get_with(self.dbs.entities, &key.to_ne_bytes(), |raw| -> Result<ProbeOut<T>> {
                    let row_ref = PackedRowRef::parse(raw)?;
                    match row_ref.probe_field_dir(field)? {
                        None => Ok(ProbeOut::Done((eval_opt.take().expect("once"))(None)?)),
                        Some(FieldDirProbe::Inline { fflags, val_off }) => {
                            let dec = row_ref.decode_inline_dir_hit(fflags, val_off)?;
                            let view = match &dec {
                                DecodedFieldRef::Borrowed(vr) => ValueView::Ref(*vr),
                                DecodedFieldRef::Owned(cv) => ValueView::Canon(cv),
                            };
                            Ok(ProbeOut::Done((eval_opt.take().expect("once"))(Some(view))?))
                        }
                        Some(FieldDirProbe::SpilledBlob { expected_len }) => Ok(ProbeOut::Spilled(expected_len)),
                    }
                })?
            else {
                return Ok(None);
            };
            self.explain.rows_scanned += 1;
            return match probe {
                ProbeOut::Done(v) => Ok(Some(v)),
                ProbeOut::Spilled(expected_len) => {
                    let cv = self
                        .txn
                        .get_with(self.dbs.blobs, &blob_key(key, field), |b| {
                            decode_spilled_blob_value(expected_len, b)
                        })?
                        .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, format!("missing blob for {field:?}")))?;
                    Ok(Some((eval_opt.take().expect("once"))(Some(ValueView::Canon(&cv)))?))
                }
            };
        }
        let Some(raw) = self.txn.get(self.dbs.entities, &key.to_ne_bytes())? else {
            return Ok(None);
        };
        let out = {
            let row_ref = PackedRowRef::parse(&raw)?;
            self.explain.rows_scanned += 1;
            match row_ref.probe_field_dir(field)? {
                None => eval(None)?,
                Some(FieldDirProbe::Inline { fflags, val_off }) => {
                    let dec = row_ref.decode_inline_dir_hit(fflags, val_off)?;
                    let view = match &dec {
                        DecodedFieldRef::Borrowed(vr) => ValueView::Ref(*vr),
                        DecodedFieldRef::Owned(cv) => ValueView::Canon(cv),
                    };
                    eval(Some(view))?
                }
                Some(FieldDirProbe::SpilledBlob { expected_len }) => {
                    let cv = self
                        .txn
                        .get_with(self.dbs.blobs, &blob_key(key, field), |b| {
                            decode_spilled_blob_value(expected_len, b)
                        })?
                        .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, format!("missing blob for {field:?}")))?;
                    eval(Some(ValueView::Canon(&cv)))?
                }
            }
        };
        self.cache_raw_row(key, raw);
        Ok(Some(out))
    }

    /// Reads ONLY a single declared `FieldId` via O(log F) `FieldDir` binary search without
    /// decoding sibling fields, `ExtraFields`, or unrelated blobs!
    pub(super) fn read_field(&mut self, key: EntityKey, field: FieldId) -> Result<Option<Option<CanonicalValue>>> {
        if field == FieldId::EXTERNAL_ID {
            let id = if let Some(row) = self.row_cache.get(&key) {
                Some(row.header.ext_id.clone())
            } else if let Some(raw) = self.raw_row_cache.get(&key) {
                Some(decode_row_header_ref(raw)?.0.ext_id.to_owned())
            } else {
                self.txn.get_with(self.dbs.entities, &key.to_ne_bytes(), |raw| -> Result<String> {
                    Ok(decode_row_header_ref(raw)?.0.ext_id.to_owned())
                })?
            };
            return Ok(id.map(|s| Some(CanonicalValue::String(s))));
        }
        let Some(field) = self.resolve_slot(key, field)? else {
            return Ok(Some(None));
        };
        if let Some(cached) = self.row_cache.get(&key) {
            return Ok(Some(cached.fields.get(&field).cloned()));
        }
        if let Some(raw) = self.raw_row_cache.get(&key) {
            let row_ref = PackedRowRef::parse(raw)?;
            self.explain.rows_scanned += 1;
            return match row_ref.probe_field_dir(field)? {
                None => Ok(Some(None)),
                Some(FieldDirProbe::Inline { fflags, val_off }) => {
                    Ok(Some(Some(row_ref.decode_inline_dir_hit(fflags, val_off)?.into_owned())))
                }
                Some(FieldDirProbe::SpilledBlob { expected_len }) => {
                    let cv = self
                        .txn
                        .get_with(self.dbs.blobs, &blob_key(key, field), |b| {
                            decode_spilled_blob_value(expected_len, b)
                        })?
                        .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, format!("missing blob for {field:?}")))?;
                    Ok(Some(Some(cv)))
                }
            };
        }
        if self.cache_raw_rows {
            let Some(raw) = self.txn.get(self.dbs.entities, &key.to_ne_bytes())? else {
                return Ok(None);
            };
            let val = {
                let row_ref = PackedRowRef::parse(&raw)?;
                match row_ref.probe_field_dir(field)? {
                    None => None,
                    Some(FieldDirProbe::Inline { fflags, val_off }) => {
                        Some(row_ref.decode_inline_dir_hit(fflags, val_off)?.into_owned())
                    }
                    Some(FieldDirProbe::SpilledBlob { expected_len }) => {
                        let cv = self
                            .txn
                            .get_with(self.dbs.blobs, &blob_key(key, field), |b| {
                                decode_spilled_blob_value(expected_len, b)
                            })?
                            .ok_or_else(|| {
                                ElmdbError::new(ErrorCode::Corrupted, format!("missing blob for {field:?}"))
                            })?;
                        Some(cv)
                    }
                }
            };
            self.explain.rows_scanned += 1;
            self.cache_raw_row(key, raw);
            return Ok(Some(val));
        }
        let val = read_packed_field(self.txn, &self.dbs, key, field)?;
        if val.is_some() {
            self.explain.rows_scanned += 1;
        }
        Ok(val)
    }
}

pub(super) fn plan_benefits_from_raw_cache(root: &LogicalNode) -> bool {
    matches!(
        root,
        LogicalNode::Terminal {
            terminal: TerminalSpec::Rows { .. }
                | TerminalSpec::Hits { fields: Some(_), .. }
                | TerminalSpec::Hits { highlights: true, .. },
            ..
        }
    )
}

pub(super) fn plan_benefits_from_ext_ids(root: &LogicalNode) -> bool {
    match root {
        LogicalNode::Terminal { terminal, .. } => matches!(
            terminal,
            TerminalSpec::Ids
                | TerminalSpec::Hits { .. }
                | TerminalSpec::GroupBy { counts_only: false, .. }
                | TerminalSpec::Degrees { .. }
        ),
        LogicalNode::Source(_)
        | LogicalNode::Filter { .. }
        | LogicalNode::Score { .. }
        | LogicalNode::Traverse { .. }
        | LogicalNode::GraphAnalyze { .. }
        | LogicalNode::Distinct { .. }
        | LogicalNode::OrderSlice { .. } => true,
    }
}

pub(super) fn estimate_value_bytes(v: &CanonicalValue) -> usize {
    match v {
        CanonicalValue::Null | CanonicalValue::Bool(_) | CanonicalValue::Int(_) | CanonicalValue::Float(_) => 16,
        CanonicalValue::Timestamp { .. } | CanonicalValue::EntityRef(_) => 24,
        CanonicalValue::String(s) | CanonicalValue::DanglingRef(s) => 24 + s.len(),
        CanonicalValue::Bytes(b) => 24 + b.len(),
        CanonicalValue::Array(xs) => 24 + xs.iter().map(estimate_value_bytes).sum::<usize>(),
        CanonicalValue::Object(map) => {
            24 + map.iter().map(|(k, val)| 24 + k.len() + estimate_value_bytes(val)).sum::<usize>()
        }
    }
}

pub(super) fn estimate_projected_row_bytes(
    ext_id: &str,
    fields: &BTreeMap<FieldId, CanonicalValue>,
    extra: &BTreeMap<String, CanonicalValue>,
) -> usize {
    64 + ext_id.len()
        + fields.values().map(|v| 16 + estimate_value_bytes(v)).sum::<usize>()
        + extra.iter().map(|(k, v)| 24 + k.len() + estimate_value_bytes(v)).sum::<usize>()
}

pub(super) fn precompile_plan_regexes(node: &LogicalNode, cache: &mut FxHashMap<String, Regex>) -> Result<()> {
    match node {
        LogicalNode::Filter { input, expr } => {
            precompile_filter_regexes(expr, cache)?;
            precompile_plan_regexes(input, cache)
        }
        LogicalNode::Score { input, .. }
        | LogicalNode::Traverse { input, .. }
        | LogicalNode::GraphAnalyze { input, .. }
        | LogicalNode::Distinct { input }
        | LogicalNode::OrderSlice { input, .. }
        | LogicalNode::Terminal { input, .. } => precompile_plan_regexes(input, cache),
        LogicalNode::Source(_) => Ok(()),
    }
}

pub(super) fn precompile_filter_regexes(expr: &FilterExpr, cache: &mut FxHashMap<String, Regex>) -> Result<()> {
    match expr {
        FilterExpr::Regex(_, pattern) => {
            if !cache.contains_key(pattern) {
                let re = Regex::new(pattern).map_err(|e| {
                    ElmdbError::new(ErrorCode::InvalidArgument, format!("invalid regex '{pattern}': {e}"))
                })?;
                cache.insert(pattern.clone(), re);
            }
            Ok(())
        }
        FilterExpr::And(parts) | FilterExpr::Or(parts) => {
            for p in parts {
                precompile_filter_regexes(p, cache)?;
            }
            Ok(())
        }
        FilterExpr::Not(inner) => precompile_filter_regexes(inner, cache),
        FilterExpr::Eq(..)
        | FilterExpr::Ne(..)
        | FilterExpr::In(..)
        | FilterExpr::Range { .. }
        | FilterExpr::IsPresent(..)
        | FilterExpr::IsNull(..)
        | FilterExpr::StartsWith(..)
        | FilterExpr::Contains(..)
        | FilterExpr::HasLink { .. } => Ok(()),
    }
}
