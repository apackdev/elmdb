//! One external ID can be stored in two forms. A reference holds its target's key. When the target
//! of an `allowDangling` field is destroyed, its referrers keep the bare ID instead, and they keep it
//! even if a new entity takes the same ID. Both forms read as the same ID, so a filter asks for both
//! (the compiler writes `In [EntityRef, DanglingRef]`) and a group holds both.

use super::*;

/// The `In` that the compiler writes for a filter on one existing ID.
fn both_forms(expr: &FilterExpr) -> Option<(FieldId, &CanonicalValue, &CanonicalValue)> {
    match expr {
        FilterExpr::In(field, values) => match values.as_slice() {
            [live @ CanonicalValue::EntityRef(_), bare @ CanonicalValue::DanglingRef(_)] => Some((*field, live, bare)),
            _ => None,
        },
        _ => None,
    }
}

/// Replaces a filter for both forms with an equality when an index proves that no candidate row has
/// the bare form. This is the usual case, and only an equality can bind a column of a compound index
/// or be counted without reading postings. The proof becomes a read dependency.
pub(super) fn bind_single_ref_form<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    meta: Option<&SnapshotMetaCache>,
    schema: &CompiledSchema,
    plan: &LogicalPlan,
    recorder: &mut dyn QueryReadRecorder,
) -> Result<Option<LogicalPlan>> {
    let Some((expr, type_id)) = source_filter(&plan.root) else { return Ok(None) };
    let mut conjuncts = Vec::new();
    match expr {
        FilterExpr::And(_) => flatten_and(expr, &mut conjuncts),
        _ if both_forms(expr).is_some() => conjuncts.push(expr.clone()),
        _ => return Ok(None),
    }
    let mut changed = false;
    for i in 0..conjuncts.len() {
        let Some((field, live, bare)) = both_forms(&conjuncts[i]) else { continue };
        for def in schema.indexes.iter().filter(|def| def.type_id == type_id) {
            let IndexKind::Value { fields, .. } = &def.kind else { continue };
            let Some(column) = fields.iter().position(|&f| f == field) else { continue };
            // The columns before this one must be fixed by other parts of the filter.
            let prefix: Option<Vec<&CanonicalValue>> = fields[..column]
                .iter()
                .map(|column| {
                    conjuncts.iter().find_map(|c| match c {
                        FilterExpr::Eq(f, v) if f == column => Some(v),
                        FilterExpr::IsNull(f) if f == column => Some(&CanonicalValue::Null),
                        _ => None,
                    })
                })
                .collect();
            let Some(mut prefix) = prefix else { continue };
            prefix.push(bare);
            let value::CompoundBounds::Range { start_inc, end_exc, .. } =
                value::compute_compound_bounds(&prefix, value::TrailingBound::None)
            else {
                continue;
            };
            if !is_index_ready_cached(txn, dbs, meta, def.id)? {
                continue;
            }
            let Some(db) = open_index_ro(txn, meta, schema, def.id)? else { continue };
            if value::probe_range_cardinality(txn, db, &start_inc, &end_exc, 1)?.0 == 0 {
                recorder.record_subdb_range(def.id, &start_inc, &end_exc);
                conjuncts[i] = FilterExpr::Eq(field, live.clone());
                changed = true;
                break;
            }
        }
    }
    if !changed {
        return Ok(None);
    }
    let expr = if conjuncts.len() == 1 { conjuncts.swap_remove(0) } else { FilterExpr::And(conjuncts) };
    let mut plan = plan.clone();
    replace_source_filter(&mut plan.root, expr);
    Ok(Some(plan))
}

/// The filter directly over a scan of one live type, which is the only one that indexes serve.
fn source_filter(root: &LogicalNode) -> Option<(&FilterExpr, TypeId)> {
    use LogicalNode::*;
    match root {
        Filter { input, expr } => match input.as_ref() {
            Source(SourceSpec::Type { type_id, include_trashed: false }) => Some((expr, *type_id)),
            input => source_filter(input),
        },
        Source(_) => None,
        Score { input, .. }
        | Traverse { input, .. }
        | GraphAnalyze { input, .. }
        | Distinct { input }
        | OrderSlice { input, .. }
        | Terminal { input, .. } => source_filter(input),
    }
}

fn replace_source_filter(root: &mut LogicalNode, new: FilterExpr) {
    use LogicalNode::*;
    match root {
        Filter { input, expr } if matches!(input.as_ref(), Source(_)) => *expr = new,
        Source(_) => {}
        Filter { input, .. }
        | Score { input, .. }
        | Traverse { input, .. }
        | GraphAnalyze { input, .. }
        | Distinct { input }
        | OrderSlice { input, .. }
        | Terminal { input, .. } => replace_source_filter(input, new),
    }
}

/// Puts both forms of an ID in one group.
#[derive(Default)]
pub(super) struct RefGroups {
    /// The entity that now has the ID of a bare reference.
    current: FxHashMap<String, Option<EntityKey>>,
}

impl RefGroups {
    pub(super) fn key<R: KvRead>(&mut self, ctx: &mut ExecCtx<'_, R>, value: &CanonicalValue) -> Result<Vec<u8>> {
        if !has_bare_form(value) {
            return Ok(canonical_group_key(value));
        }
        let mut value = value.clone();
        self.bind(ctx, &mut value)?;
        Ok(canonical_group_key(&value))
    }

    fn bind<R: KvRead>(&mut self, ctx: &mut ExecCtx<'_, R>, value: &mut CanonicalValue) -> Result<()> {
        match value {
            CanonicalValue::DanglingRef(id) => {
                let key = match self.current.get(id) {
                    Some(key) => *key,
                    None => {
                        ctx.charge_heap(48 + id.len())?;
                        let key = lookup_ext_id_in_txn(ctx.txn, &ctx.dbs, id)?;
                        self.current.insert(id.clone(), key);
                        key
                    }
                };
                if let Some(key) = key {
                    *value = CanonicalValue::EntityRef(key.0);
                }
            }
            CanonicalValue::Array(items) => {
                for item in items {
                    self.bind(ctx, item)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Merges the groups of an index scan, which reads each form from its own postings.
    pub(super) fn merge_counts<R: KvRead>(
        mut self,
        ctx: &mut ExecCtx<'_, R>,
        counts: Vec<(CanonicalValue, u64)>,
    ) -> Result<Vec<(CanonicalValue, u64)>> {
        if !counts.iter().any(|(value, _)| has_bare_form(value)) {
            return Ok(counts);
        }
        // The caller has charged the counts. Everything else here is scratch.
        let charged = ctx.heap_used;
        let mut merged: FxHashMap<Vec<u8>, (CanonicalValue, u64)> = FxHashMap::default();
        for (value, n) in counts {
            let key = self.key(ctx, &value)?;
            ctx.charge_heap(48 + key.len())?;
            match merged.entry(key) {
                std::collections::hash_map::Entry::Occupied(mut group) => {
                    let (shown, total) = group.get_mut();
                    *total += n;
                    keep_first_form(shown, value);
                }
                std::collections::hash_map::Entry::Vacant(slot) => {
                    slot.insert((value, n));
                }
            }
        }
        ctx.heap_used = charged;
        Ok(merged.into_values().collect())
    }
}

/// The group is listed under the form that sorts first. The choice depends only on the rows, so a
/// new entity that takes over an unused ID changes no answer.
pub(super) fn keep_first_form(shown: &mut CanonicalValue, other: CanonicalValue) {
    if other.contains_internal_ref() && compare_values_total(&other, shown) == Ordering::Less {
        *shown = other;
    }
}

fn has_bare_form(value: &CanonicalValue) -> bool {
    match value {
        CanonicalValue::DanglingRef(_) => true,
        CanonicalValue::Array(items) => items.iter().any(has_bare_form),
        _ => false,
    }
}
