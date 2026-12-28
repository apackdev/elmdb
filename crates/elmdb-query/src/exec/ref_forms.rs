//! One external ID can be stored in two forms. A reference holds its target's key. When the target
//! of an `allowDangling` field or of an archived one is destroyed, its referrers keep the bare ID
//! instead, and they keep it even if a new entity takes the same ID or the archived field returns.
//! Both forms read as the same ID, so a filter asks for both (the compiler writes
//! `In [EntityRef, DanglingRef]`) and a group holds both.

use super::*;

/// A filter that the compiler writes for one existing ID.
struct BothForms<'a> {
    field: FieldId,
    live: &'a CanonicalValue,
    bare: &'a CanonicalValue,
    /// Whether it asks for every other ID.
    negated: bool,
}

fn both_forms(expr: &FilterExpr) -> Option<BothForms<'_>> {
    let (expr, negated) = match expr {
        FilterExpr::Not(inner) => (inner.as_ref(), true),
        expr => (expr, false),
    };
    let FilterExpr::In(field, values) = expr else { return None };
    match values.as_slice() {
        [live @ CanonicalValue::EntityRef(_), bare @ CanonicalValue::DanglingRef(_)] => {
            Some(BothForms { field: *field, live, bare, negated })
        }
        _ => None,
    }
}

/// Whether a stored value shows the same IDs as `live`, which has a reference for each existing ID, and `bare`,
/// which has the IDs themselves.
pub fn shows_same_ids(stored: &CanonicalValue, live: &CanonicalValue, bare: &CanonicalValue) -> bool {
    match (stored, live, bare) {
        (CanonicalValue::Array(stored), CanonicalValue::Array(live), CanonicalValue::Array(bare)) => {
            stored.len() == live.len()
                && stored
                    .iter()
                    .zip(live.iter().zip(bare))
                    .all(|(stored, (live, bare))| shows_same_ids(stored, live, bare))
        }
        _ => stored == live || stored == bare,
    }
}

/// Replaces a filter for both forms with one for the reference when an index proves that no candidate
/// row has the bare form. This is the usual case, and only an equality can bind a column of a compound
/// index, and it or its opposite be counted without reading postings. The proof becomes a read dependency.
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
        let Some(BothForms { field, live, bare, negated }) = both_forms(&conjuncts[i]) else { continue };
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
                let live = live.clone();
                conjuncts[i] = if negated { FilterExpr::Ne(field, live) } else { FilterExpr::Eq(field, live) };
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

#[cfg(test)]
mod tests {
    use super::*;
    use elmdb_engine::{OnDeletePolicy, RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_wire::{EntityTarget, WireOp};
    use std::collections::BTreeMap;

    fn live(key: EntityKey) -> CanonicalValue {
        CanonicalValue::EntityRef(key.0)
    }

    fn bare(id: &str) -> CanonicalValue {
        CanonicalValue::DanglingRef(id.into())
    }

    #[test]
    fn a_list_shows_the_same_ids_in_every_mix_of_the_two_forms() {
        let list = |items: &[CanonicalValue]| CanonicalValue::Array(items.to_vec());
        let refs = [live(EntityKey(1)), live(EntityKey(2))];
        let ids = [bare("a"), bare("b")];
        let same = |stored: &[CanonicalValue]| shows_same_ids(&list(stored), &list(&refs), &list(&ids));
        for first in [&refs[0], &ids[0]] {
            for second in [&refs[1], &ids[1]] {
                assert!(same(&[first.clone(), second.clone()]));
                assert!(!same(&[second.clone(), first.clone()]), "the order counts");
            }
            assert!(!same(std::slice::from_ref(first)), "a part is another list");
            assert!(!same(&[first.clone(), live(EntityKey(3))]));
            assert!(!same(&[first.clone(), bare("c")]));
        }
        assert!(!same(&[refs[0].clone(), refs[1].clone(), refs[1].clone()]));
        assert!(!shows_same_ids(&CanonicalValue::Null, &list(&refs), &list(&ids)));

        let nested = |inner: &[CanonicalValue]| list(&[list(inner)]);
        assert!(shows_same_ids(&nested(&[refs[0].clone(), ids[1].clone()]), &nested(&refs), &nested(&ids)));
        assert!(!shows_same_ids(&nested(&[ids[1].clone(), refs[0].clone()]), &nested(&refs), &nested(&ids)));
    }

    #[derive(Default)]
    struct Ranges(Vec<IndexId>);

    impl QueryReadRecorder for Ranges {
        fn record_subdb_range(&mut self, index_id: IndexId, _low: &[u8], _high: &[u8]) {
            self.0.push(index_id);
        }
    }

    #[test]
    fn a_filter_for_both_forms_asks_for_the_reference_while_the_index_has_no_bare_id() {
        let optional = |kind| RawField { kind, optional: true, nullable: false };
        let chat = RawFieldKind::Ref { to: vec!["Chat".into()], on_delete: OnDeletePolicy::AllowDangling };
        let kind = RawIndexKind::Value {
            fields: vec!["role".into(), "chat".into()],
            unique: false,
            store_ext_id: false,
            include: vec![],
            preview_field: None,
        };
        let note = RawType {
            fields: BTreeMap::from([
                ("chat".into(), optional(chat.clone())),
                ("chats".into(), optional(RawFieldKind::List { of: Box::new(chat) })),
                ("role".into(), optional(RawFieldKind::String)),
            ]),
            indexes: BTreeMap::from([("byRole".into(), RawIndex { kind })]),
            ..Default::default()
        };
        let projections =
            elmdb_projections::ProjectionRegistry::new(elmdb_projections::BuildPolicy::EagerInSchemaChange);
        let store = SimKvStore::new(SimKvConfig::default());
        let engine = Engine::open_with_projections(store, SimClock::new(1), Arc::new(projections) as _).unwrap();
        let types = BTreeMap::from([("Chat".into(), RawType::default()), ("Note".into(), note)]);
        engine.set_schema(&RawSchema { types, relations: BTreeMap::new() }).unwrap();
        let text = |value: &str| CanonicalValue::String(value.into());
        let create = |type_name: &str, id: &str, fields| {
            let op = WireOp::Create { type_name: type_name.into(), external_id: Some(id.into()), fields };
            engine.execute_batch(&[op]).unwrap();
            engine.get_row(id).unwrap().unwrap().key
        };
        let note = |id: &str, role: &str| {
            let chats = CanonicalValue::Array(vec![text("c"), text("other")]);
            create("Note", id, vec![("chat".into(), text("c")), ("chats".into(), chats), ("role".into(), text(role))])
        };
        create("Chat", "other", vec![]);
        create("Chat", "c", vec![]);
        let old = note("old", "user");
        engine.execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId("c".into()) }]).unwrap();
        let current = create("Chat", "c", vec![]);
        let new = note("new", "user");
        let bot = note("bot", "bot");

        let schema = engine.schema();
        let def = schema.type_by_name("Note").unwrap();
        let field = |name: &str| def.field_by_name(name).unwrap().id;
        let (chat, chats, role) = (field("chat"), field("chats"), field("role"));
        let keys = |filter: FilterExpr| {
            LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::Filter {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: def.id, include_trashed: false })),
                    expr: filter,
                }),
                terminal: TerminalSpec::Ids,
            })
        };
        let bind = |filter: FilterExpr| {
            let mut read = Ranges::default();
            let (txn, schema) = engine.begin_read_pinned().unwrap();
            let bound = bind_single_ref_form(&txn, &engine.dbs(), None, &schema, &keys(filter), &mut read).unwrap();
            // Whatever the answer depends on must be recorded, and nothing else.
            assert_eq!(read.0, vec![schema.indexes[0].id; usize::from(bound.is_some())]);
            bound
        };
        let both = || FilterExpr::In(chat, vec![live(current), bare("c")]);
        let not_both = || FilterExpr::Not(Box::new(both()));
        let with_role = |value: &str, filter| FilterExpr::And(vec![FilterExpr::Eq(role, text(value)), filter]);

        // No note of the role "bot" ever lost its chat.
        let (equal, other) = (FilterExpr::Eq(chat, live(current)), FilterExpr::Ne(chat, live(current)));
        assert_eq!(bind(with_role("bot", both())), Some(keys(with_role("bot", equal))));
        assert_eq!(bind(with_role("bot", not_both())), Some(keys(with_role("bot", other))));
        // The oldest one of the role "user" did.
        assert_eq!(bind(with_role("user", both())), None);
        assert_eq!(bind(with_role("user", not_both())), None);
        // Without the role, the index cannot tell.
        assert_eq!(bind(both()), None);
        assert_eq!(bind(not_both()), None);
        // Notes without a role are together in the index too, but those of another role are not.
        let without_role = |filter| FilterExpr::And(vec![FilterExpr::IsNull(role), filter]);
        assert_eq!(bind(without_role(both())), Some(keys(without_role(FilterExpr::Eq(chat, live(current))))));
        assert_eq!(bind(FilterExpr::And(vec![FilterExpr::IsNull(chats), both()])), None);
        // Other lists are not two forms of one ID.
        for values in [vec![live(current)], vec![bare("c"), live(current)], vec![live(current), bare("c"), bare("d")]] {
            assert_eq!(bind(with_role("bot", FilterExpr::In(chat, values))), None);
        }

        let queries = QueryEngine::new(8);
        let found = |filter: FilterExpr| {
            let modes = [ExecMode::Optimized, ExecMode::ForceUnoptimizedScan];
            let [fast, plain] = modes.map(|mode| {
                queries.execute_with_mode(&engine, &keys(filter.clone()), ExecBudgets::default(), mode).unwrap().result
            });
            assert_eq!(fast, plain);
            fast
        };
        assert_eq!(found(both()), QueryResult::Ids(vec![old, new, bot]));
        assert_eq!(found(not_both()), QueryResult::Ids(vec![]));
        let other = engine.get_row("other").unwrap().unwrap().key;
        let array = |items: [CanonicalValue; 2]| CanonicalValue::Array(items.to_vec());
        let same_ids = |field, live, bare| FilterExpr::SameIds { field, live: array(live), bare: array(bare) };
        let shown = || same_ids(chats, [live(current), live(other)], [bare("c"), bare("other")]);
        assert_eq!(found(shown()), QueryResult::Ids(vec![old, new, bot]));
        assert_eq!(found(with_role("bot", shown())), QueryResult::Ids(vec![bot]));
        assert_eq!(found(FilterExpr::Not(Box::new(shown()))), QueryResult::Ids(vec![]));
        let swapped = same_ids(chats, [live(other), live(current)], [bare("other"), bare("c")]);
        assert_eq!(found(swapped), QueryResult::Ids(vec![]));
        // A row without the list shows no IDs.
        create("Note", "empty", vec![]);
        assert_eq!(found(shown()), QueryResult::Ids(vec![old, new, bot]));
    }
}
