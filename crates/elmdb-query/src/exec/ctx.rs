use super::*;

impl ExecBudgets<'_> {
    pub(super) fn cut_scan<'a>(
        &'a self,
        used: &'a mut usize,
        meta: Option<&'a SnapshotMetaCache>,
    ) -> elmdb_projections::CutScan<'a> {
        elmdb_projections::CutScan {
            cache: meta.map(|m| &m.cut_cache),
            budget: ScanBudget::new(used, self.max_heap_bytes, self.cancel),
        }
    }
}

pub(super) fn open_index_ro<R: KvRead>(
    txn: &R,
    meta: Option<&SnapshotMetaCache>,
    schema: &CompiledSchema,
    index_id: IndexId,
) -> Result<Option<SubDbHandle>> {
    if let Some(meta) = meta {
        return meta.open_index_ro(txn, schema, index_id);
    }
    let def = schema
        .index_by_id(index_id)
        .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index id {}", index_id.0)))?;
    Ok(txn.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT)?)
}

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
    pub(super) raw_row_cache: FxHashMap<EntityKey, Vec<u8>>,
    pub(super) visibility_cache: FxHashMap<EntityKey, Option<bool>>,
    pub(super) resolved_ext_ids: FxHashMap<EntityKey, String>,
    /// The IDs that the plan may still collect on its way to the rows of the answer.
    pub(super) ext_ids: ExtIdRoom,
    pub(super) cache_raw_rows: bool,
    pub(super) regex_cache: FxHashMap<String, Regex>,
    pub(super) force_unoptimized: bool,
    pub(super) last_page_ordinal: u64,
    pub(super) last_emitted_pair: Option<(EntityKey, f64)>,
    pub(super) last_cursor_field_value: Option<(EntityKey, FieldId, CanonicalValue)>,
}

impl<'a, R: KvRead> ExecCtx<'a, R> {
    /// A cost probe is itself a read. Only ordinary snapshots can afford
    /// to acquire dependencies on indexes the planner might discard.
    pub(super) fn may_estimate(&self) -> bool {
        self.txn.is_read_only() && !self.txn.tracks_reads()
    }

    /// Names the step that finds the first rows. Steps run from the source outwards, so the first
    /// one to say so is the start of the query.
    pub(super) fn starts_at(&mut self, path: &str) {
        if self.explain.access_path.is_empty() {
            self.explain.access_path = path.to_owned();
        }
    }

    pub(super) fn reads_index_id(&mut self, id: IndexId) {
        if let Some(def) = self.schema.index_by_id(id) {
            self.reads_index(def);
        }
    }

    pub(super) fn reads_index(&mut self, def: &IndexDef) {
        let kind = match &def.kind {
            IndexKind::Value { .. } => "ValueIndex",
            IndexKind::Order { .. } => "OrderIndex",
            IndexKind::Text { .. } => "TextIndex",
            IndexKind::Trigram { .. } => "TrigramIndex",
            IndexKind::Vector { .. } => "VectorIndex",
            IndexKind::Rank { .. } => "RankIndex",
        };
        self.starts_at(&format!("{kind}({})", def.name));
        if !self.explain.chosen_indexes.contains(&def.name) {
            self.explain.chosen_indexes.push(def.name.clone());
        }
    }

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
        ScanBudget::new(&mut self.heap_used, self.budgets.max_heap_bytes, self.budgets.cancel).charge(bytes)
    }

    /// Retain only the current boundary. Charge a projected value before
    /// copying it, or move a value out of a sort heap with its existing charge.
    pub(super) fn retain_boundary(
        &mut self,
        key: EntityKey,
        field: FieldId,
        value: std::borrow::Cow<'_, CanonicalValue>,
    ) -> Result<()> {
        if let Some((_, _, old)) = self.last_cursor_field_value.take() {
            self.heap_used = self.heap_used.saturating_sub(value_payload_bytes(&old));
        }
        self.charge_heap(value_payload_bytes(&value))?;
        self.last_cursor_field_value = Some((key, field, value.into_owned()));
        Ok(())
    }

    pub(super) fn remaining_heap(&self) -> usize {
        self.budgets.max_heap_bytes.saturating_sub(self.heap_used)
    }

    #[inline]
    pub(super) fn is_index_ready(&self, index_id: IndexId) -> Result<bool> {
        is_index_ready_cached(self.txn, &self.dbs, self.meta_cache, index_id)
    }

    pub(super) fn open_index_ro(&self, index_id: IndexId) -> Result<Option<SubDbHandle>> {
        open_index_ro(self.txn, self.meta_cache, self.schema, index_id)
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

    /// Records an `ext_id` from an index posting or an already loaded row, charging
    /// its memory footprint against the query's `ExecBudgets::max_heap_bytes` (`64 MiB` default).
    /// An ID that has no room in `ext_ids` is left out, for the answer to read.
    pub(super) fn record_resolved_ext_id(
        &mut self,
        key: EntityKey,
        ext_id: Option<impl AsRef<str> + Into<String>>,
    ) -> Result<()> {
        let Some(s) = ext_id else {
            return Ok(());
        };
        if self.resolved_ext_ids.contains_key(&key) {
            return Ok(());
        }
        if !self.ext_ids.take(s.as_ref().len()) {
            return Ok(());
        }
        self.charge_heap(s.as_ref().len().saturating_add(ExtIdRoom::OVERHEAD))?;
        self.resolved_ext_ids.insert(key, s.into());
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

    /// Reads ONLY `(type_id, is_trashed)` from `raw_row_cache` or primary storage
    /// without allocating `ext_id: String` or decompressing fields.
    pub(super) fn read_header_meta(&mut self, key: EntityKey) -> Result<Option<(TypeId, bool)>> {
        if let Some(raw) = self.raw_row_cache.get(&key) {
            let (hdr, _) = decode_row_header_ref(raw)?;
            return Ok(Some((hdr.type_id, hdr.is_trashed())));
        }
        self.explain.rows_scanned += 1;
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

    /// Finds the slot of a shared field on this entity, and records the dependency on that slot.
    /// An entity never changes type, so its other fields cannot affect the outcome.
    pub(super) fn resolve_slot(&mut self, key: EntityKey, binding: FieldId) -> Result<Option<FieldId>> {
        if !self.schema.is_query_binding(binding) {
            return Ok(Some(binding));
        }
        let slot = self.read_header_meta(key)?.and_then(|(ty, _)| self.schema.physical_field(ty, binding));
        let mut mask = FieldMask::empty();
        if let Some(slot) = slot {
            mask.insert(slot);
        }
        self.recorder.record_point_entity(key, &mask);
        Ok(slot)
    }

    /// Reads a single declared `FieldId` zero-copy from `raw_row_cache` or `PackedRowRef`,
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
        self.with_decoded_field(key, field, |value| match value {
            Some(DecodedFieldRef::Borrowed(v)) => eval(Some(ValueView::Ref(v))),
            Some(DecodedFieldRef::Owned(ref v)) => eval(Some(ValueView::Canon(v))),
            None => eval(None),
        })
    }

    /// Finish the primary read before entering the blob tree. The callback
    /// can borrow an inline scalar or take an owned value without cloning it.
    fn with_decoded_field<T, F>(&mut self, key: EntityKey, field: FieldId, eval: F) -> Result<Option<T>>
    where
        F: FnOnce(Option<DecodedFieldRef<'_>>) -> Result<T>,
    {
        enum Probe<T, F> {
            Ready(T),
            Spilled(usize, F),
        }
        let mut used = 0;
        let mut budget = ScanBudget::new(&mut used, self.remaining_heap(), self.budgets.cancel);
        let probe = |raw: &[u8]| -> Result<Probe<T, F>> {
            let view = PackedRowRef::parse(raw)?;
            match view.probe_field_dir(field)? {
                None => Ok(Probe::Ready(eval(None)?)),
                Some(FieldDirProbe::Inline { fflags, val_off }) => {
                    let field = view.decode_inline_dir_hit_budgeted(fflags, val_off, &mut budget)?;
                    Ok(Probe::Ready(eval(Some(field))?))
                }
                Some(FieldDirProbe::SpilledBlob { expected_len }) => Ok(Probe::Spilled(expected_len, eval)),
            }
        };
        let result = if let Some(raw) = self.raw_row_cache.get(&key) {
            probe(raw)?
        } else if self.cache_raw_rows {
            let Some(raw) = self.txn.get(self.dbs.entities, &key.to_ne_bytes())? else {
                return Ok(None);
            };
            let outcome = probe(&raw)?;
            self.cache_raw_row(key, raw);
            outcome
        } else if let Some(outcome) = self.txn.get_with(self.dbs.entities, &key.to_ne_bytes(), probe)? {
            outcome
        } else {
            return Ok(None);
        };
        self.explain.rows_scanned += 1;
        match result {
            Probe::Ready(value) => Ok(Some(value)),
            Probe::Spilled(len, eval) => {
                let mut used = 0;
                let mut budget = ScanBudget::new(&mut used, self.remaining_heap(), self.budgets.cancel);
                let value = self
                    .txn
                    .get_with(self.dbs.blobs, &blob_key(key, field), |raw| {
                        elmdb_engine::row::decode_spilled_blob_budgeted(len, raw, None, &mut budget)
                    })?
                    .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, format!("missing blob for {field:?}")))?;
                Ok(Some(eval(Some(DecodedFieldRef::Owned(value)))?))
            }
        }
    }

    /// Reads an immutable header ID, reusing a posting or a buffered row whenever available.
    pub(super) fn read_external_id(&mut self, key: EntityKey) -> Result<String> {
        // The caller retains and charges selected IDs. Check even short-lived
        // candidates before copying, including ones rejected by top-k.
        let mut scratch = 0;
        let mut budget = ScanBudget::new(&mut scratch, self.remaining_heap(), self.budgets.cancel);
        let mut copy = |id: &str| -> Result<String> {
            budget.charge(id.len())?;
            Ok(id.to_owned())
        };
        if let Some(id) = self.resolved_ext_ids.get(&key) {
            return copy(id);
        }
        self.explain.rows_scanned += 1;
        let mut from_row = |raw: &[u8]| copy(decode_row_header_ref(raw)?.0.ext_id);
        if let Some(raw) = self.raw_row_cache.get(&key) {
            return from_row(raw);
        }
        self.txn
            .get_with(self.dbs.entities, &key.to_ne_bytes(), from_row)?
            .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "missing entity in external ID order"))
    }

    /// Reads ONLY a single declared `FieldId` via O(log F) `FieldDir` binary search without
    /// decoding sibling fields, `ExtraFields`, or unrelated blobs!
    pub(super) fn read_field(&mut self, key: EntityKey, field: FieldId) -> Result<Option<Option<CanonicalValue>>> {
        let Some(field) = self.resolve_slot(key, field)? else {
            return Ok(Some(None));
        };
        self.with_decoded_field(key, field, |value| Ok(value.map(DecodedFieldRef::into_owned)))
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

/// Plans can be compiled separately, registered as watches or executed
/// immediately. Charge the retained boundaries at this common entry point.
pub(super) fn charge_plan_cursors(mut node: &LogicalNode, budget: &mut ScanBudget<'_>) -> Result<()> {
    loop {
        node = match node {
            LogicalNode::Source(_) => return Ok(()),
            LogicalNode::OrderSlice { input, after: Some(cursor), .. } => {
                let mut boundary = cursor;
                while let Cursor::Occurrence { boundary: inner, .. } = boundary {
                    budget.charge(size_of::<Cursor>())?;
                    boundary = inner;
                }
                if let Cursor::Field { value, .. } = boundary {
                    budget.charge(value_payload_bytes(value))?;
                }
                input
            }
            LogicalNode::OrderSlice { input, .. }
            | LogicalNode::Terminal { input, .. }
            | LogicalNode::Filter { input, .. }
            | LogicalNode::Score { input, .. }
            | LogicalNode::Traverse { input, .. }
            | LogicalNode::GraphAnalyze { input, .. }
            | LogicalNode::Distinct { input } => input,
        }
    }
}

/// Heap owned by a value beyond its slot. Nested vectors own full
/// CanonicalValue slots even when the wire payload is a single boolean.
pub fn value_payload_bytes(v: &CanonicalValue) -> usize {
    match v {
        CanonicalValue::String(s) | CanonicalValue::DanglingRef(s) => s.len(),
        CanonicalValue::Bytes(b) => b.len(),
        CanonicalValue::Array(xs) => {
            xs.capacity() * size_of::<CanonicalValue>() + xs.iter().map(value_payload_bytes).sum::<usize>()
        }
        CanonicalValue::Object(entries) => {
            entries.capacity() * size_of::<(String, CanonicalValue)>()
                + entries.iter().map(|(k, val)| k.capacity() + value_payload_bytes(val)).sum::<usize>()
        }
        _ => 0,
    }
}

pub(super) fn estimate_value_bytes(v: &CanonicalValue) -> usize {
    match v {
        CanonicalValue::Null | CanonicalValue::Bool(_) | CanonicalValue::Int(_) | CanonicalValue::Float(_) => 16,
        _ => 24 + value_payload_bytes(v),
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
        | FilterExpr::SameIds { .. }
        | FilterExpr::Range { .. }
        | FilterExpr::IsPresent(..)
        | FilterExpr::IsNull(..)
        | FilterExpr::StartsWith(..)
        | FilterExpr::Contains(..)
        | FilterExpr::OfTypes(..)
        | FilterExpr::HasLink { .. } => Ok(()),
    }
}
