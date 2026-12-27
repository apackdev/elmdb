use super::*;

/// Parses a string-named `QuerySpec` into a typed integer-ID `LogicalPlan` once at the boundary!
pub fn compile_query_spec<F>(schema: &CompiledSchema, spec: &QuerySpec, resolve_ext_id: F) -> Result<LogicalPlan>
where
    F: FnMut(&str) -> Result<Option<EntityKey>>,
{
    compile_budgeted(schema, spec, &[], resolve_ext_id, Default::default())
}

/// Parses a `CanonicalQuerySpec` (preserving native `Date`/`Uint8Array`/`BigInt` literals)
/// into a typed integer-ID `LogicalPlan`.
pub fn compile_query_spec_canonical<F>(
    schema: &CompiledSchema,
    spec: &CanonicalQuerySpec,
    resolve_ext_id: F,
) -> Result<LogicalPlan>
where
    F: FnMut(&str) -> Result<Option<EntityKey>>,
{
    compile_budgeted(schema, &spec.spec, &spec.literals, resolve_ext_id, Default::default())
}

pub(crate) fn compile_budgeted<F>(
    schema: &CompiledSchema,
    spec: &QuerySpec,
    literals: &[CanonicalValue],
    mut resolve_ext_id: F,
    budgets: elmdb_query::ExecBudgets<'_>,
) -> Result<LogicalPlan>
where
    F: FnMut(&str) -> Result<Option<EntityKey>>,
{
    // The binary cursor is scratch. Its decoded value remains in the plan
    // through execution, including when the query contains multiple slices.
    let mut retained = 0;
    let mut budget = elmdb_wire::ScanBudget::new(&mut retained, budgets.max_heap_bytes, budgets.cancel);
    compile_plan(schema, spec, literals, &mut resolve_ext_id, &mut budget, None)
}

// A legacy replay stops at the requested order, before decoding its cursor.
// It can only supply an ec1 fingerprint. Execution always uses the scoped plan.
fn compile_plan<F>(
    schema: &CompiledSchema,
    spec: &QuerySpec,
    literals: &[CanonicalValue],
    resolve_ext_id: &mut F,
    budget: &mut elmdb_wire::ScanBudget<'_>,
    legacy_order: Option<usize>,
) -> Result<LogicalPlan>
where
    F: FnMut(&str) -> Result<Option<EntityKey>>,
{
    let mut lit = LiteralCursor::new(literals);
    let mut selected = elmdb_engine::TypeMask::empty();
    let mut id_source = None;
    let (mut scope, mut node) = match &spec.source {
        QuerySource::Type { type_name, include_trashed } => {
            let type_id = resolve_type_id(schema, type_name)?;
            (
                TypeScope::One(type_id),
                LogicalNode::Source(SourceSpec::Type { type_id, include_trashed: *include_trashed }),
            )
        }
        QuerySource::Types { type_names, include_trashed } => {
            let mut tids = Vec::with_capacity(type_names.len());
            for tn in type_names {
                let type_id = resolve_type_id(schema, tn)?;
                selected.insert(type_id);
                tids.push(type_id);
            }
            // A set defines field resolution. The original source list
            // determines the existing ec1 cursor fingerprint.
            (
                if legacy_order.is_some() { TypeScope::All } else { TypeScope::Selected(&selected) },
                LogicalNode::Source(SourceSpec::Types { type_ids: tids, include_trashed: *include_trashed }),
            )
        }
        QuerySource::AllEntities { include_trashed } => {
            (TypeScope::All, LogicalNode::Source(SourceSpec::AllEntities { include_trashed: *include_trashed }))
        }
        QuerySource::Ids { ids } => {
            use sha2::{Digest, Sha256};
            // Length-prefix every occurrence, including absent IDs. The
            // physical key list may change between pages of the same query.
            let mut digest =
                spec.steps.iter().any(|step| matches!(step, QueryStep::OrderSlice { .. })).then(Sha256::new);
            budget.charge(ids.len().saturating_mul(size_of::<EntityKey>()))?;
            let mut keys = Vec::with_capacity(ids.len());
            for id in ids {
                budget.check_cancel()?;
                if let Some(digest) = &mut digest {
                    digest.update((id.len() as u64).to_le_bytes());
                    digest.update(id.as_bytes());
                }
                if let Some(k) = resolve_ext_id(id)? {
                    keys.push(k);
                }
            }
            id_source = digest.map(|hasher| hasher.finalize().into());
            (TypeScope::All, LogicalNode::Source(SourceSpec::LiteralKeys(keys)))
        }
    };

    // Outlives the loop, since the scope of the later steps refers to it.
    let narrowed: Vec<std::cell::OnceCell<elmdb_engine::TypeMask>> = vec![Default::default(); spec.steps.len()];
    let mut cursor_identity = None;
    let mut resolved_name = false;
    for (position, step) in spec.steps.iter().enumerate() {
        // Only prior steps contribute to a slice. Its own afterId or
        // afterValue may introduce a lookup for the *next* slice.
        let needs_identity = id_source.is_some() || resolved_name;
        let mut resolve = |id: &str| {
            resolved_name = true;
            resolve_ext_id(id)
        };
        match step {
            QueryStep::Filter { expr } => {
                let compiled = compile_filter(schema, scope, expr, &mut lit, &mut resolve)?;
                node = LogicalNode::Filter { input: Box::new(node), expr: compiled };
            }
            QueryStep::OfTypes { type_names } => {
                let mut named = Vec::with_capacity(type_names.len());
                for name in type_names {
                    named.push(resolve_type_id(schema, name)?);
                }
                if !scope.is_within(&named) {
                    let types = scope.narrowed_to(&named);
                    let mut mask = elmdb_engine::TypeMask::empty();
                    types.iter().for_each(|&id| mask.insert(id));
                    scope = match types.as_slice() {
                        [only] => TypeScope::One(*only),
                        _ => TypeScope::Selected(narrowed[position].get_or_init(|| mask)),
                    };
                    node = LogicalNode::Filter { input: Box::new(node), expr: FilterExpr::OfTypes(types) };
                }
            }
            QueryStep::Score { spec: score_spec } => {
                let compiled = compile_score(schema, scope, score_spec, &mut resolve)?;
                node = LogicalNode::Score { input: Box::new(node), spec: compiled };
            }
            QueryStep::Hops { rel_kinds, dir, min_hops, max_hops } => {
                let rks = resolve_rel_kinds(schema, rel_kinds)?;
                let d = parse_edge_dir(dir)?;
                scope = TypeScope::All;
                node = LogicalNode::Traverse {
                    input: Box::new(node),
                    spec: TraverseSpec::Hops { rel_kinds: rks, dir: d, min_hops: *min_hops, max_hops: *max_hops },
                };
            }
            QueryStep::ShortestPath { rel_kinds, dir, target_id, max_hops } => {
                let rks = resolve_rel_kinds(schema, rel_kinds)?;
                let d = parse_edge_dir(dir)?;
                let target = resolve(target_id)?.unwrap_or(EntityKey(0));
                scope = TypeScope::All;
                node = LogicalNode::Traverse {
                    input: Box::new(node),
                    spec: TraverseSpec::ShortestPath { rel_kinds: rks, dir: d, target, max_hops: *max_hops },
                };
            }
            QueryStep::Distinct => {
                node = LogicalNode::Distinct { input: Box::new(node) };
            }
            QueryStep::OrderSlice {
                by,
                field,
                dir,
                locale,
                after_cursor,
                after_id,
                after_score,
                after_value,
                offset,
                limit,
            } => {
                let identity = (needs_identity && (after_cursor.is_some() || position + 1 == spec.steps.len()))
                    .then(|| logical_identity(&spec.source, id_source, &spec.steps[..position], lit.consumed()));
                if position + 1 == spec.steps.len() {
                    cursor_identity = identity;
                }
                let odir = parse_order_dir(dir)?;
                let mut order_field_kind: Option<&FieldKind> = None;
                let order = match by.as_str() {
                    "input" if odir == OrderDir::Asc => OrderSpec::Input,
                    "id" | "entityKey" => OrderSpec::EntityKey(odir),
                    "externalId" => OrderSpec::ExternalId(odir),
                    "score" => OrderSpec::Score(odir),
                    "field" => {
                        let fname = field.as_deref().ok_or_else(|| {
                            ElmdbError::new(ErrorCode::InvalidArgument, "OrderSlice by='field' requires field")
                        })?;
                        let (fid, fkind) = resolve_field_def(schema, scope, fname)?;
                        order_field_kind = Some(fkind);
                        OrderSpec::Field { field: fid, dir: odir, locale: locale.clone() }
                    }
                    other => {
                        return Err(ElmdbError::new(ErrorCode::InvalidArgument, format!("invalid order by '{other}'")));
                    }
                };
                if order_field_kind.is_none() && (field.is_some() || locale.is_some()) {
                    return Err(ElmdbError::new(
                        ErrorCode::InvalidArgument,
                        format!("OrderSlice by='{by}' takes no field or locale; use by='field'"),
                    ));
                }
                // A null is the value that the last row has. Without `afterId` it says no more than an absent key.
                let starts_after_value = after_value.as_ref().is_some_and(|value| !value.is_null());
                if after_cursor.is_some() && (after_id.is_some() || after_score.is_some() || starts_after_value) {
                    return Err(ElmdbError::new(
                        ErrorCode::InvalidArgument,
                        "OrderSlice cannot combine afterCursor with afterId, afterScore, or afterValue",
                    ));
                }
                if offset.is_some()
                    && (after_cursor.is_some() || after_id.is_some() || after_score.is_some() || starts_after_value)
                {
                    return Err(ElmdbError::new(
                        ErrorCode::InvalidArgument,
                        "OrderSlice cannot combine offset with afterCursor, afterId, afterScore, or afterValue",
                    ));
                }
                if after_id.is_none() && (after_score.is_some() || starts_after_value) {
                    return Err(ElmdbError::new(
                        ErrorCode::InvalidArgument,
                        "OrderSlice afterScore and afterValue need the afterId of the same row",
                    ));
                }
                let mut consumed_after_value = false;
                let after = if let Some(off) = *offset {
                    if off > 0 { Some(Cursor::Offset(off)) } else { None }
                } else if let Some(token) = after_cursor {
                    if legacy_order == Some(position) {
                        return Ok(LogicalPlan::new(LogicalNode::OrderSlice {
                            input: Box::new(node),
                            order,
                            after: None,
                            limit: *limit,
                        }));
                    }
                    Some(decode_plan_cursor(schema, &node, &order, token, identity.as_ref(), budget, |budget| {
                        let (None, QuerySource::Types { type_names, .. }) = (legacy_order, &spec.source) else {
                            return Ok(None);
                        };
                        if type_names.len() < 2 || !token.starts_with(OPAQUE_CURSOR_PREFIX) {
                            return Ok(None);
                        }
                        // Formerly valid multi-type queries could bind a local slot
                        // through a global alias. Replay only on an ec1 mismatch.
                        let retained = budget.used();
                        let old = compile_plan(schema, spec, literals, resolve_ext_id, budget, Some(position));
                        let hash = match old {
                            Ok(LogicalPlan { root: LogicalNode::OrderSlice { input, order, .. }, .. }) => {
                                Some(plan_cursor_fingerprint(schema, &input, &order))
                            }
                            Err(e) if matches!(e.code, ErrorCode::Cancelled | ErrorCode::ResourceLimit) => {
                                return Err(e);
                            }
                            _ => None,
                        };
                        budget.release(budget.used() - retained);
                        Ok(hash)
                    })?)
                } else if let Some(aid) = after_id {
                    let key = resolve(aid)?.ok_or_else(|| {
                        ElmdbError::new(ErrorCode::EntityNotFound, format!("cursor entity '{aid}' not found"))
                    })?;
                    match &order {
                        OrderSpec::Input => {
                            return Err(ElmdbError::new(
                                ErrorCode::InvalidArgument,
                                "input order requires an opaque continuation or an explicit sort before afterId",
                            ));
                        }
                        OrderSpec::EntityKey(_) => Some(Cursor::EntityKey(key)),
                        OrderSpec::Score(_) => {
                            let score = after_score.ok_or_else(|| {
                                ElmdbError::new(ErrorCode::InvalidArgument, "score cursor requires afterScore")
                            })?;
                            if !score.is_finite() {
                                return Err(ElmdbError::new(
                                    ErrorCode::InvalidArgument,
                                    "score cursor afterScore must be finite",
                                ));
                            }
                            Some(Cursor::Score { score, key })
                        }
                        OrderSpec::ExternalId(_) => {
                            Some(Cursor::Field { value: CanonicalValue::String(aid.clone()), key })
                        }
                        OrderSpec::Field { .. } => {
                            let last = after_value.as_ref().ok_or_else(|| {
                                ElmdbError::new(
                                    ErrorCode::InvalidArgument,
                                    "field cursor requires afterValue, which is null if the last row has no value",
                                )
                            })?;
                            consumed_after_value = true;
                            Some(Cursor::Field { value: lit.coerce(last, order_field_kind, &mut resolve)?, key })
                        }
                    }
                } else {
                    None
                };
                if after_value.is_some() && !consumed_after_value {
                    lit.skip_one()?;
                }
                node = LogicalNode::OrderSlice { input: Box::new(node), order, after, limit: *limit };
            }
            QueryStep::GraphPpr { rel_kinds, weighted, seeds, damping, iterations, tolerance } => {
                if *iterations > elmdb_query::graph::MAX_GRAPH_ITERATIONS {
                    return Err(ElmdbError::new(
                        ErrorCode::InvalidArgument,
                        format!(
                            "PPR iterations {iterations} exceeds maximum {}",
                            elmdb_query::graph::MAX_GRAPH_ITERATIONS
                        ),
                    ));
                }
                let rks = resolve_rel_kinds(schema, rel_kinds)?;
                let mut resolved_seeds = Vec::with_capacity(seeds.len());
                for (id, w) in seeds {
                    if !w.is_finite() || *w < 0.0 {
                        return Err(ElmdbError::new(
                            ErrorCode::InvalidArgument,
                            "PPR weights must be finite and nonnegative",
                        ));
                    }
                    // Zero is never allocated. Preserve the distinction between a global
                    // walk and a personalized walk with no support inside this graph.
                    resolved_seeds.push((resolve(id)?.unwrap_or(EntityKey(0)), *w));
                }
                node = LogicalNode::GraphAnalyze {
                    input: Box::new(node),
                    spec: GraphAnalyzeSpec::Ppr {
                        rel_kinds: rks,
                        weighted: *weighted,
                        seeds: resolved_seeds,
                        damping: *damping,
                        iterations: *iterations,
                        tolerance: *tolerance,
                    },
                };
            }
            QueryStep::GraphWeakComponents { rel_kinds } => {
                let rks = resolve_rel_kinds(schema, rel_kinds)?;
                node = LogicalNode::GraphAnalyze {
                    input: Box::new(node),
                    spec: GraphAnalyzeSpec::WeakComponents { rel_kinds: rks },
                };
            }
            QueryStep::GraphScc { rel_kinds } => {
                let rks = resolve_rel_kinds(schema, rel_kinds)?;
                node =
                    LogicalNode::GraphAnalyze { input: Box::new(node), spec: GraphAnalyzeSpec::Scc { rel_kinds: rks } };
            }
            QueryStep::GraphTopoSort { rel_kinds } => {
                let rks = resolve_rel_kinds(schema, rel_kinds)?;
                node = LogicalNode::GraphAnalyze {
                    input: Box::new(node),
                    spec: GraphAnalyzeSpec::TopoSort { rel_kinds: rks },
                };
            }
            QueryStep::GraphLeiden { rel_kinds, weighted, resolution, seed, iterations } => {
                if *iterations > elmdb_query::graph::MAX_GRAPH_ITERATIONS {
                    return Err(ElmdbError::new(
                        ErrorCode::InvalidArgument,
                        format!(
                            "Leiden iterations {iterations} exceeds maximum {}",
                            elmdb_query::graph::MAX_GRAPH_ITERATIONS
                        ),
                    ));
                }
                let rks = resolve_rel_kinds(schema, rel_kinds)?;
                node = LogicalNode::GraphAnalyze {
                    input: Box::new(node),
                    spec: GraphAnalyzeSpec::Leiden {
                        rel_kinds: rks,
                        weighted: *weighted,
                        resolution: *resolution,
                        seed: *seed,
                        iterations: *iterations,
                    },
                };
            }
            QueryStep::GraphJaccard { rel_kinds, dir, seed_id, top_k } => {
                let rks = resolve_rel_kinds(schema, rel_kinds)?;
                let d = parse_edge_dir(dir)?;
                let seed = resolve(seed_id)?.unwrap_or(EntityKey(0));
                node = LogicalNode::GraphAnalyze {
                    input: Box::new(node),
                    spec: GraphAnalyzeSpec::Jaccard { rel_kinds: rks, dir: d, seed, top_k: *top_k },
                };
            }
            QueryStep::GraphAdamicAdar { rel_kinds, dir, seed_id, top_k } => {
                let rks = resolve_rel_kinds(schema, rel_kinds)?;
                let d = parse_edge_dir(dir)?;
                let seed = resolve(seed_id)?.unwrap_or(EntityKey(0));
                node = LogicalNode::GraphAnalyze {
                    input: Box::new(node),
                    spec: GraphAnalyzeSpec::AdamicAdar { rel_kinds: rks, dir: d, seed, top_k: *top_k },
                };
            }
        }
    }

    if let Some(term) = &spec.terminal {
        let terminal = match term {
            QueryTerminal::Ids => TerminalSpec::Ids,
            QueryTerminal::Rows { fields, preview_fields }
            | QueryTerminal::RowsForLocalFilter { fields, preview_fields } => {
                let mut compiled_previews = BTreeMap::new();
                for (name, &max_bytes) in preview_fields {
                    if max_bytes == 0 {
                        return Err(ElmdbError::new(
                            ErrorCode::InvalidArgument,
                            format!("previewFields entry '{name}' maxBytes must be > 0"),
                        ));
                    }
                    let (fid, fkind) = resolve_field_def(schema, scope, name)?;
                    if !matches!(fkind, FieldKind::String) {
                        return Err(ElmdbError::new(
                            ErrorCode::InvalidArgument,
                            format!("previewFields entry '{name}' must reference a String field"),
                        ));
                    }
                    // Local predicates need the entire value. Validate on the
                    // pinned schema but leave truncation to the final projection.
                    if matches!(term, QueryTerminal::Rows { .. }) {
                        compiled_previews.insert(fid, max_bytes);
                    }
                }
                let mask = match fields {
                    Some(names) => {
                        let mut fm = FieldMask::empty();
                        for n in names {
                            fm.insert(resolve_field_id(schema, scope, n)?);
                        }
                        for &fid in compiled_previews.keys() {
                            fm.insert(fid);
                        }
                        matches!(term, QueryTerminal::Rows { .. }).then_some(fm)
                    }
                    None => None,
                };
                TerminalSpec::Rows { fields: mask, preview_fields: compiled_previews }
            }
            QueryTerminal::Hits { fields, highlights } => {
                let mask = match fields {
                    Some(names) => {
                        let mut fm = FieldMask::empty();
                        for n in names {
                            fm.insert(resolve_field_id(schema, scope, n)?);
                        }
                        Some(fm)
                    }
                    None => None,
                };
                TerminalSpec::Hits { fields: mask, highlights: *highlights }
            }
            QueryTerminal::Count => TerminalSpec::Count,
            QueryTerminal::Exists => TerminalSpec::Exists,
            QueryTerminal::Sum { field } => TerminalSpec::Sum(resolve_field_id(schema, scope, field)?),
            QueryTerminal::MinMax { field } => TerminalSpec::MinMax(resolve_field_id(schema, scope, field)?),
            QueryTerminal::GroupBy { field, counts_only } => {
                TerminalSpec::GroupBy { field: resolve_field_id(schema, scope, field)?, counts_only: *counts_only }
            }
            QueryTerminal::Degrees { rel_kinds, dir } => {
                TerminalSpec::Degrees { rel_kinds: resolve_rel_kinds(schema, rel_kinds)?, dir: parse_edge_dir(dir)? }
            }
        };
        node = LogicalNode::Terminal { input: Box::new(node), terminal };
    } else if !matches!(node, LogicalNode::GraphAnalyze { .. }) {
        // Normalize omitted terminal (`terminal: None`) onto `TerminalSpec::Ids` (except bare
        // `GraphAnalyze`, whose structured `GraphPpr`/`GraphGroups`/`GraphTopo` body differs from
        // `project_graph_terminal(..., TerminalSpec::Ids)`), sharing the exact `PlanCache` entry!
        node = LogicalNode::Terminal { input: Box::new(node), terminal: TerminalSpec::Ids };
    }

    lit.finish()?;
    Ok(LogicalPlan { root: node, cursor_identity })
}

fn resolve_type_id(schema: &CompiledSchema, name: &str) -> Result<elmdb_engine::TypeId> {
    let found = schema.type_by_name_any(name);
    Ok(found.ok_or_else(|| ElmdbError::new(ErrorCode::UnknownType, format!("unknown type '{name}'")))?.id)
}

/// Alternatives for the value of one field are a list of values, which an index can answer.
fn any_of(alternatives: Vec<FilterExpr>) -> FilterExpr {
    let field_of = |part: &FilterExpr| match part {
        FilterExpr::Eq(field, _) | FilterExpr::In(field, _) | FilterExpr::IsNull(field) => Some(*field),
        _ => None,
    };
    let Some(field) = alternatives.first().and_then(field_of) else { return FilterExpr::Or(alternatives) };
    if alternatives.iter().any(|part| field_of(part) != Some(field)) {
        return FilterExpr::Or(alternatives);
    }
    let mut values = Vec::with_capacity(alternatives.len());
    for part in alternatives {
        match part {
            FilterExpr::Eq(_, value) => values.push(value),
            FilterExpr::In(_, more) => values.extend(more),
            _ => values.push(CanonicalValue::Null),
        }
    }
    FilterExpr::In(field, values)
}

pub(super) fn compile_filter<F>(
    schema: &CompiledSchema,
    scope: TypeScope<'_>,
    expr: &QueryFilter,
    lit: &mut LiteralCursor<'_>,
    resolve_ext_id: &mut F,
) -> Result<FilterExpr>
where
    F: FnMut(&str) -> Result<Option<EntityKey>>,
{
    Ok(match expr {
        QueryFilter::Eq { field, value } => {
            let field = resolve_filter_field(schema, scope, field)?;
            field.equal_to(value, lit, resolve_ext_id)?.into_filter(field.id)
        }
        QueryFilter::Ne { field, value } => {
            let field = resolve_filter_field(schema, scope, field)?;
            match field.equal_to(value, lit, resolve_ext_id)?.into_filter(field.id) {
                FilterExpr::Eq(field, value) => FilterExpr::Ne(field, value),
                equal => FilterExpr::Not(Box::new(equal)),
            }
        }
        QueryFilter::In { field, values } => {
            let field = resolve_filter_field(schema, scope, field)?;
            let mut listed = Vec::with_capacity(values.len());
            let mut others = Vec::new();
            for v in values {
                match field.equal_to(v, lit, resolve_ext_id)? {
                    StoredForms::Listed(forms) => listed.extend(forms),
                    same_ids => others.push(same_ids.into_filter(field.id)),
                }
            }
            let listed = FilterExpr::In(field.id, listed);
            if others.is_empty() {
                listed
            } else {
                others.push(listed);
                FilterExpr::Or(others)
            }
        }
        QueryFilter::Range { field, low, high } => {
            let field = resolve_filter_field(schema, scope, field)?;
            let mut bound = |end: &Option<(serde_json::Value, bool)>| -> Result<Option<(CanonicalValue, bool)>> {
                let Some((value, inclusive)) = end else { return Ok(None) };
                Ok(Some((field.bound(value, lit, resolve_ext_id)?, *inclusive)))
            };
            FilterExpr::Range { field: field.id, low: bound(low)?, high: bound(high)? }
        }
        QueryFilter::StartsWith { field, prefix } => {
            FilterExpr::StartsWith(resolve_filter_field(schema, scope, field)?.has_text("startsWith")?, prefix.clone())
        }
        QueryFilter::Contains { field, needle } => {
            FilterExpr::Contains(resolve_filter_field(schema, scope, field)?.has_text("contains")?, needle.clone())
        }
        QueryFilter::Regex { field, pattern } => {
            FilterExpr::Regex(resolve_filter_field(schema, scope, field)?.has_text("regex")?, pattern.clone())
        }
        QueryFilter::IsNull { field } => FilterExpr::IsNull(resolve_field_id(schema, scope, field)?),
        QueryFilter::IsPresent { field } => FilterExpr::IsPresent(resolve_field_id(schema, scope, field)?),
        QueryFilter::HasLink { rel_kinds, dir, target_id } => {
            let target = match target_id {
                Some(id) => Some(resolve_ext_id(id)?.unwrap_or(EntityKey(0))),
                None => None,
            };
            FilterExpr::HasLink { rel_kinds: resolve_rel_kinds(schema, rel_kinds)?, dir: parse_edge_dir(dir)?, target }
        }
        QueryFilter::And { filters } => {
            let mut out = Vec::with_capacity(filters.len());
            for f in filters {
                out.push(compile_filter(schema, scope, f, lit, resolve_ext_id)?);
            }
            FilterExpr::And(out)
        }
        QueryFilter::Or { filters } => {
            let mut out = Vec::with_capacity(filters.len());
            for f in filters {
                out.push(compile_filter(schema, scope, f, lit, resolve_ext_id)?);
            }
            any_of(out)
        }
        QueryFilter::Not { filter } => {
            FilterExpr::Not(Box::new(compile_filter(schema, scope, filter, lit, resolve_ext_id)?))
        }
    })
}

/// The field that a score reads. A field that never holds what the score needs would leave every row without one.
fn resolve_scored_field(
    schema: &CompiledSchema,
    scope: TypeScope<'_>,
    field: &str,
    score: &str,
    needs: &str,
    holds: impl Fn(&FieldKind) -> bool,
) -> Result<FieldId> {
    let (id, kind) = resolve_field_def(schema, scope, field)?;
    if holds(kind) || matches!(kind, FieldKind::Any) {
        return Ok(id);
    }
    let kind = kind_name(kind);
    let message = format!("{score} needs a field that holds {needs}, but '{field}' is {kind}");
    Err(ElmdbError::new(ErrorCode::InvalidArgument, message))
}

pub(super) fn compile_score<F>(
    schema: &CompiledSchema,
    scope: TypeScope<'_>,
    spec: &QueryScore,
    resolve_ext_id: &mut F,
) -> Result<ScoreSpec>
where
    F: FnMut(&str) -> Result<Option<EntityKey>>,
{
    Ok(match spec {
        QueryScore::Bm25f { index, query, require_all, prefix, phrase, top_k } => ScoreSpec::Bm25f {
            index_id: resolve_index_id(schema, scope, index)?,
            query: query.clone(),
            require_all: *require_all,
            prefix: *prefix,
            phrase: phrase.clone(),
            top_k: *top_k,
        },
        QueryScore::VectorNear { index, vector, top_k } => ScoreSpec::VectorNear {
            index_id: resolve_index_id(schema, scope, index)?,
            vector: vector.clone(),
            top_k: *top_k,
        },
        QueryScore::VectorLike { index, seed_id, top_k } => ScoreSpec::VectorLike {
            index_id: resolve_index_id(schema, scope, index)?,
            seed: resolve_ext_id(seed_id)?.unwrap_or(EntityKey(0)),
            top_k: *top_k,
        },
        QueryScore::RankIndex { index } => ScoreSpec::RankIndex { index_id: resolve_index_id(schema, scope, index)? },
        QueryScore::FuzzyLabel { field, query, max_distance } => {
            if *max_distance > 2 {
                return Err(ElmdbError::new(
                    ErrorCode::InvalidArgument,
                    format!("fuzzyLabel maxDistance must be 0, 1, or 2 (got {max_distance})"),
                ));
            }
            ScoreSpec::FuzzyLabel {
                field: resolve_scored_field(schema, scope, field, "fuzzyLabel", "text", |kind| {
                    matches!(kind, FieldKind::String | FieldKind::Enum(_))
                })?,
                query: query.clone(),
                max_distance: *max_distance,
            }
        }
        QueryScore::RecencyDecay { field, now_ms, half_life_ms } => ScoreSpec::RecencyDecay {
            field: resolve_scored_field(schema, scope, field, "recencyDecay", "a timestamp or a number", |kind| {
                matches!(kind, FieldKind::Timestamp | FieldKind::Number | FieldKind::Integer | FieldKind::Int64)
            })?,
            now_ms: *now_ms,
            half_life_ms: *half_life_ms,
        },
        QueryScore::Fuse { inputs, method, rrf_k } => {
            let mut compiled = Vec::with_capacity(inputs.len());
            for (sub, w) in inputs {
                compiled.push((compile_score(schema, scope, sub, resolve_ext_id)?, *w));
            }
            let fuse_method = match method.as_str() {
                "" | "rrf" | "Rrf" => FuseMethod::Rrf { k: rrf_k.unwrap_or(60.0) },
                "linear" | "linearNormalized" | "LinearNormalized" => FuseMethod::LinearNormalized,
                other => {
                    return Err(ElmdbError::new(ErrorCode::InvalidArgument, format!("invalid fuse method '{other}'")));
                }
            };
            ScoreSpec::Fuse { inputs: compiled, method: fuse_method }
        }
    })
}
