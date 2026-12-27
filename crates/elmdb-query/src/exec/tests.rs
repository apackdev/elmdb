use super::*;
use elmdb_storage::KvMut;

/// A prepared list finds what a walk through the original list finds, for every pair of types.
#[test]
fn a_prepared_list_holds_the_same_values() {
    use CanonicalValue as V;
    fn scalar(value: &V) -> Option<ScalarRef<'_>> {
        Some(match value {
            V::Null => ScalarRef::Null,
            V::Bool(v) => ScalarRef::Bool(*v),
            V::Int(v) => ScalarRef::Int(*v),
            V::Float(v) => ScalarRef::Float(*v),
            V::Timestamp { ms, ns } => ScalarRef::Timestamp { ms: *ms, ns: *ns },
            V::EntityRef(v) => ScalarRef::EntityRef(*v),
            V::DanglingRef(v) => ScalarRef::DanglingRef(v),
            V::String(v) => ScalarRef::String(v),
            V::Bytes(v) => ScalarRef::Bytes(v),
            V::Array(_) | V::Object(_) => return None,
        })
    }
    let big = 1i64 << 53;
    let mut all = vec![V::Null, V::Bool(false), V::Bool(true)];
    all.extend([i64::MIN, -1, 0, 1, big, big + 1, i64::MAX].map(V::Int));
    all.extend([f64::NEG_INFINITY, -0.0, 0.5, 1.0, big as f64, 1e300, f64::INFINITY].map(V::Float));
    all.extend([(0, 0), (0, 1), (1, 0)].map(|(ms, ns)| V::Timestamp { ms, ns }));
    all.extend([0, 1, u64::MAX].map(V::EntityRef));
    for text in ["", "1", "a", "ab", "é"] {
        all.extend([V::String(text.into()), V::DanglingRef(text.into()), V::Bytes(text.into())]);
    }
    all.extend([V::Array(vec![V::Int(1)]), V::Array(vec![V::Float(1.0)]), V::Array(vec![]), V::Object(vec![])]);
    let mut rng = elmdb_sim::SimRng::seeded(7);
    for _ in 0..200 {
        let list: Vec<V> = (0..rng.gen_range(12)).map(|_| all[rng.gen_range(all.len())].clone()).collect();
        let RowFilter(FilterExpr::In(_, sorted)) = RowFilter::new(FilterExpr::In(FieldId(1), list.clone())) else {
            panic!("a list stays a list")
        };
        for value in &all {
            for view in [Some(ValueView::Canon(value)), scalar(value).map(ValueView::Ref)].into_iter().flatten() {
                let expected = list.iter().any(|item| value_view_equal(view, item));
                assert_eq!(sorted_values_contain(&sorted, view), expected, "{value:?} in {list:?}");
            }
        }
    }
}

/// Folding a needle once, before the first row, changes no match.
#[test]
fn folding_case_twice_is_folding_it_once() {
    for c in ('\0'..=char::MAX).map(String::from) {
        let once = trigram::fold_case(&c);
        assert_eq!(trigram::fold_case(&once), once, "{c:?}");
    }
}

#[test]
fn default_heap_budget_is_64_mib() {
    assert_eq!(DEFAULT_MAX_HEAP_BYTES, 64 * 1024 * 1024);
    assert_eq!(ExecBudgets::default().max_heap_bytes, 64 * 1024 * 1024);
    assert_eq!(GraphBuildOpts::default().max_heap_bytes, 64 * 1024 * 1024);
}

#[test]
fn plain_hit_budget_grows_only_when_the_next_batch_exceeds_capacity() {
    use elmdb_engine::{RawSchema, RawType};
    use elmdb_sim::{SimClock, SimKvStore};
    use elmdb_wire::WireOp;

    let engine = Engine::open(SimKvStore::default(), SimClock::new(1)).unwrap();
    let types = [("Doc".into(), RawType::default())].into();
    engine.set_schema(&RawSchema { types, relations: BTreeMap::new() }).unwrap();
    engine
        .execute_batch(&[WireOp::Create { type_name: "Doc".into(), external_id: Some("doc".into()), fields: vec![] }])
        .unwrap();
    let key = engine.get_row("doc").unwrap().unwrap().key;
    let qe = QueryEngine::default();
    // The third batch doubles the pair buffer to four batches. The fourth
    // fills it exactly, and the first extra hit requires another doubling.
    let full = 4 * BATCH_SIZE;
    for (count, pair_slots) in [(full - 1, full), (full, full), (full + 1, 2 * full)] {
        let plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![key; count]))),
            terminal: TerminalSpec::Hits { fields: None, highlights: false },
        });
        let run = |max_heap_bytes| qe.execute(&engine, &plan, ExecBudgets { max_heap_bytes, ..Default::default() });
        let source = count * (size_of::<EntityKey>() + size_of::<f64>());
        let peak = source + pair_slots * size_of::<(EntityKey, f64)>() + count * size_of::<HitOutput>();
        assert_eq!(run(peak - 1).unwrap_err().code, ErrorCode::ResourceLimit);
        let output = run(peak).unwrap();
        assert_eq!(output.remaining_heap_bytes, 0);
        let QueryResult::Hits(hits) = output.result else { panic!("expected hits") };
        assert_eq!(hits.len(), count);
        assert!(hits.iter().all(|hit| hit.key == key && hit.row.is_none() && hit.highlights.is_none()));
    }
}

#[test]
fn external_id_scan_pages_visible_rows_and_transfers_heap_charges() {
    use elmdb_engine::{RawSchema, RawType};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_wire::{EntityTarget, WireOp};

    let eng = Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::new(1_000)).unwrap();
    let types = ["Doc", "Other"].map(|name| (name.into(), RawType::default())).into();
    eng.set_schema(&RawSchema { types, relations: BTreeMap::new() }).unwrap();
    let n = BATCH_SIZE + 5;
    let id = |i: usize| format!("{i:04}");
    let mut ops: Vec<_> = (0..n)
        .rev()
        .map(|i| WireOp::Create {
            type_name: if i == 0 { "Other" } else { "Doc" }.into(),
            external_id: Some(id(i)),
            fields: vec![],
        })
        .collect();
    ops.extend([1, n - 2].map(|i| WireOp::Trash { target: EntityTarget::ExternalId(id(i)) }));
    eng.execute_batch(&ops).unwrap();

    let qe = QueryEngine::new(8);
    let run = |source, dir, after, limit, terminal, max_heap_bytes| {
        let order = LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(source)),
            order: OrderSpec::ExternalId(dir),
            after,
            limit,
        };
        let plan = LogicalPlan::new(LogicalNode::Terminal { input: Box::new(order), terminal });
        qe.execute(&eng, &plan, ExecBudgets { max_heap_bytes, ..Default::default() })
    };
    let ids = |out: &QueryOutput| {
        let QueryResult::Ids(keys) = &out.result else { panic!("expected IDs") };
        keys.iter().map(|k| out.resolved_ext_ids[k].clone()).collect::<Vec<_>>()
    };
    let doc = eng.schema().type_by_name("Doc").unwrap().id;
    let source = |include_trashed| SourceSpec::Type { type_id: doc, include_trashed };
    let budget = DEFAULT_MAX_HEAP_BYTES;

    // A single pull must find the first visible row even if the first candidates are hidden.
    let exists = run(source(false), OrderDir::Asc, None, Some(1), TerminalSpec::Exists, budget).unwrap();
    assert_eq!(exists.result, QueryResult::Exists(true));
    assert_eq!(exists.explain.order_pushdown.as_deref(), Some("ext_id"));

    // The first window loses two candidates. The refill reaches the end of the
    // tree but fills the batch before consuming the last three candidates.
    let full = run(source(false), OrderDir::Asc, None, None, TerminalSpec::Ids, budget).unwrap();
    let expected: Vec<_> = (2..n).filter(|&i| i != n - 2).map(id).collect();
    assert_eq!(ids(&full), expected);
    assert_eq!(full.explain.order_pushdown.as_deref(), Some("ext_id"));
    assert_eq!(full.explain.rows_scanned, (n + 3) as u64);
    assert_eq!(full.explain.batches_pulled, 2);
    assert_eq!(full.explain.rows_returned, expected.len() as u64);
    // Only the returned pairs and their ID map survive the exhausted scan.
    assert_eq!(budget - full.remaining_heap_bytes, expected.len() * (16 + 48 + id(0).len()));

    // Neither the other type nor the trashed row can consume the offset.
    let live = run(source(false), OrderDir::Asc, Some(Cursor::Offset(1)), Some(1), TerminalSpec::Ids, budget).unwrap();
    assert_eq!(ids(&live), [id(3)]);
    assert_eq!(live.explain.rows_scanned, 2 + 4);

    let page = run(source(true), OrderDir::Desc, Some(Cursor::Offset(1)), Some(2), TerminalSpec::Ids, budget).unwrap();
    assert_eq!(ids(&page), [id(n - 2), id(n - 3)]);
    assert_eq!(page.explain.rows_scanned, 3);
    let next = run(source(true), OrderDir::Desc, page.next_cursor, Some(2), TerminalSpec::Ids, budget).unwrap();
    assert_eq!(ids(&next), [id(n - 4), id(n - 5)]);
    assert_eq!(next.explain.rows_scanned, 2);

    // Equal lexical IDs still compare their physical key in either direction.
    let key = eng.get_row(&id(8)).unwrap().unwrap().key.0;
    for (dir, token_key, expected) in [
        (OrderDir::Asc, key - 1, 8),
        (OrderDir::Asc, key, 9),
        (OrderDir::Asc, key + 1, 9),
        (OrderDir::Desc, key - 1, 7),
        (OrderDir::Desc, key, 7),
        (OrderDir::Desc, key + 1, 8),
    ] {
        let after = Cursor::Field { value: CanonicalValue::String(id(8)), key: EntityKey(token_key) };
        let next = run(source(false), dir, Some(after), Some(1), TerminalSpec::Ids, budget).unwrap();
        assert_eq!(ids(&next), [id(expected)]);
        assert_eq!(next.explain.rows_scanned, 1);
    }

    let other = eng.schema().type_by_name("Other").unwrap().id;
    for sparse in [
        SourceSpec::Type { type_id: other, include_trashed: false },
        SourceSpec::Types { type_ids: vec![other, other], include_trashed: false },
    ] {
        let rare = run(sparse, OrderDir::Desc, None, Some(1), TerminalSpec::Ids, budget).unwrap();
        assert_eq!(rare.result, QueryResult::Ids(vec![eng.get_row(&id(0)).unwrap().unwrap().key]));
        assert_eq!(rare.explain.order_pushdown, None);
    }

    // Four candidates overlap either the final growing ID map or the sorted
    // header lookup. A count without visibility checks needs neither.
    let after = Cursor::Field { value: CanonicalValue::String(id(1)), key: eng.get_row(&id(1)).unwrap().unwrap().key };
    let bytes = id(0).len();
    let window = 4 * (size_of::<(EntityKey, String, bool)>() + bytes);
    let sort = 4 * (size_of::<usize>() + size_of::<[u8; 8]>());
    for (include_trashed, terminal, peak) in [
        (true, TerminalSpec::Ids, window + 4 * 48),
        (true, TerminalSpec::Count, window + bytes),
        (false, TerminalSpec::Count, window + sort),
    ] {
        let check = |max| {
            run(
                SourceSpec::AllEntities { include_trashed },
                OrderDir::Asc,
                Some(after.clone()),
                Some(4),
                terminal.clone(),
                max,
            )
        };
        // The input plan owns its boundary throughout execution. The
        // physical scan releases its independent copy at the end of the page.
        let out = check(peak + bytes).unwrap();
        assert_eq!(out.explain.rows_scanned, 4);
        if matches!(terminal, TerminalSpec::Count) {
            assert_eq!(out.remaining_heap_bytes, peak, "a completed page retains no scan boundary");
        }
        assert_eq!(check(peak + bytes - 1).unwrap_err().code, ErrorCode::ResourceLimit);
    }

    // The two multisets have the same size and the same first row. Only
    // the one that splits a run of duplicates needs a boxed boundary.
    let a = eng.get_row(&id(2)).unwrap().unwrap().key;
    let b = eng.get_row(&id(3)).unwrap().unwrap().key;
    let literals = |last, after, limit, max| {
        run(SourceSpec::LiteralKeys(vec![b, a, last]), OrderDir::Asc, after, Some(limit), TerminalSpec::Ids, max)
    };
    let single = literals(b, None, 1, budget).unwrap();
    let peak = budget - single.remaining_heap_bytes + size_of::<Cursor>();
    assert_eq!(literals(a, None, 1, peak - 1).unwrap_err().code, ErrorCode::ResourceLimit);
    let split = literals(a, None, 1, peak).unwrap();
    assert_eq!(split.remaining_heap_bytes, 0);
    assert_eq!(
        split.next_cursor,
        Some(Cursor::Occurrence { boundary: Box::new(single.next_cursor.unwrap()), ordinal: 1 })
    );
    for limit in [2, TOP_K_HEAP_THRESHOLD as u64 + 1] {
        let tail = literals(a, split.next_cursor.clone(), limit, budget).unwrap();
        assert_eq!(tail.result, QueryResult::Ids(vec![a, b]));
    }
}

#[test]
fn external_id_union_reprices_a_tied_seek_after_an_unrelated_insert() {
    use elmdb_engine::{RawSchema, RawType};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_wire::WireOp;

    let eng = Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::default()).unwrap();
    let types = ["A", "B", "Other"].map(|name| (name.into(), RawType::default())).into();
    eng.set_schema(&RawSchema { types, relations: BTreeMap::new() }).unwrap();
    let create =
        |ty: &str, id: &str| WireOp::Create { type_name: ty.into(), external_id: Some(id.into()), fields: vec![] };
    let mut ops = vec![create("A", "d"), create("B", "b"), create("A", "a"), create("B", "c")];
    ops.extend((0..20).map(|i| create("Other", &format!("x{i}"))));
    eng.execute_batch(&ops).unwrap();

    let type_ids = ["A", "B", "A"].map(|name| eng.schema().type_by_name(name).unwrap().id).to_vec();
    let plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Types { type_ids, include_trashed: false })),
            order: OrderSpec::ExternalId(OrderDir::Asc),
            after: None,
            limit: Some(2),
        }),
        terminal: TerminalSpec::Ids,
    });
    let qe = QueryEngine::new(8);
    // The global seek and two-leg merge each cost 12 visits at 4 matches
    // among 24 rows. One extra unrelated ID breaks the tie in favor of the merge.
    let seek = qe.execute(&eng, &plan, ExecBudgets::default()).unwrap();
    assert_eq!(seek.explain.order_pushdown.as_deref(), Some("ext_id"));
    assert_eq!(seek.explain.rows_scanned, 2);
    eng.execute_batch(&[create("Other", "z")]).unwrap();
    let local = qe.execute(&eng, &plan, ExecBudgets::default()).unwrap();
    assert_eq!(local.explain.order_pushdown, None);
    assert_eq!(local.result, seek.result);
    assert_eq!(local.next_cursor, seek.next_cursor);

    // A writing transaction must avoid the estimating reads even after the
    // distribution changes. The same page and continuation still apply.
    let writer = eng.store().begin_write().unwrap();
    let in_tx =
        qe.execute_in_txn(&eng, &writer, &eng.schema(), &plan, ExecBudgets::default(), &mut NoopReadRecorder).unwrap();
    assert_eq!(in_tx.explain.order_pushdown.as_deref(), Some("ext_id"));
    assert_eq!(in_tx.result, local.result);
    assert_eq!(in_tx.next_cursor, local.next_cursor);
}

#[test]
fn canonical_group_key_and_hash_unify_nested_numeric_variants() {
    let arr_int = CanonicalValue::Array(vec![CanonicalValue::Int(5), CanonicalValue::Int(0)]);
    let arr_flt = CanonicalValue::Array(vec![CanonicalValue::Float(5.0), CanonicalValue::Float(-0.0)]);
    assert_eq!(canonical_group_key(&arr_int), canonical_group_key(&arr_flt));
    let reversed = CanonicalValue::Array(vec![CanonicalValue::Int(0), CanonicalValue::Int(5)]);
    assert_ne!(canonical_group_key(&arr_int), canonical_group_key(&reversed));
    assert_eq!(hash_canonical_value(&arr_int), hash_canonical_value(&arr_flt));

    let obj_int = CanonicalValue::object(vec![("n".into(), CanonicalValue::Int(42))]).unwrap();
    let obj_flt = CanonicalValue::object(vec![("n".into(), CanonicalValue::Float(42.0))]).unwrap();
    assert_eq!(canonical_group_key(&obj_int), canonical_group_key(&obj_flt));
    assert_eq!(hash_canonical_value(&obj_int), hash_canonical_value(&obj_flt));

    let nan1 = CanonicalValue::Float(f64::from_bits(0x7ff8_0000_0000_0001));
    let nan2 = CanonicalValue::Float(f64::from_bits(0xfff8_0000_0000_0002));
    assert_eq!(canonical_group_key(&nan1), canonical_group_key(&nan2));
    assert_eq!(hash_canonical_value(&nan1), hash_canonical_value(&nan2));
}

#[test]
fn noop_recorder_and_topk_entry_eq_and_field_decode_hints() {
    assert!(NoopReadRecorder.is_noop());

    let k1 = TopKKeyEntry { key: EntityKey(1), score: 0.0, desc: false };
    let k2 = TopKKeyEntry { key: EntityKey(1), score: 1.0, desc: true };
    let k3 = TopKKeyEntry { key: EntityKey(2), score: 0.0, desc: false };
    assert!(k1 == k2);
    assert!(k1 != k3);

    let s1 = TopKScoreEntry { key: EntityKey(1), score: 1.5, desc: false };
    let s2 = TopKScoreEntry { key: EntityKey(1), score: 1.5, desc: true };
    let s3 = TopKScoreEntry { key: EntityKey(2), score: 1.5, desc: false };
    let s4 = TopKScoreEntry { key: EntityKey(1), score: 2.5, desc: false };
    assert!(s1 == s2);
    assert!(s1 != s3);
    assert!(s1 != s4);

    let f1 = TopKFieldEntry { key: EntityKey(1), score: 0.0, val: CanonicalValue::Int(5), desc: false, coll: None };
    let f2 = TopKFieldEntry { key: EntityKey(1), score: 1.0, val: CanonicalValue::Int(5), desc: false, coll: None };
    let f3 = TopKFieldEntry { key: EntityKey(2), score: 0.0, val: CanonicalValue::Int(5), desc: false, coll: None };
    assert!(f1 == f2);
    assert!(f1 != f3);

    assert_eq!(field_decode_hint(&FieldKind::Boolean), Some(ValueDecodeHint::Bool));
    assert_eq!(field_decode_hint(&FieldKind::Integer), Some(ValueDecodeHint::Int));
    assert_eq!(field_decode_hint(&FieldKind::Int64), Some(ValueDecodeHint::Int));
    assert_eq!(field_decode_hint(&FieldKind::Timestamp), Some(ValueDecodeHint::Timestamp));
    assert_eq!(
        field_decode_hint(&FieldKind::Ref {
            to: vec![TypeId(1)],
            on_delete: elmdb_engine::OnDeletePolicy::AllowDangling
        }),
        Some(ValueDecodeHint::Ref)
    );
    assert_eq!(field_decode_hint(&FieldKind::String), Some(ValueDecodeHint::String));
    assert_eq!(field_decode_hint(&FieldKind::Enum(vec!["a".into()])), Some(ValueDecodeHint::String));
    assert_eq!(field_decode_hint(&FieldKind::Number), None);
}

#[test]
fn guide_fuzzy_dfa_key_covers_ascii_non_ascii_and_extension_bounds() {
    let builder = cached_levenshtein_builder(1);
    let dfa = builder.build_dfa("abcdef");

    // `extend_min_viable` respects exact `max_ext_len` boundary (`steps < max_ext_len`, `steps += 1`).
    let GuidedAction::SeekTo(ext2) = guide_fuzzy_dfa_key(&dfa, 2, "") else {
        panic!("expected SeekTo extension");
    };
    assert_eq!(ext2.len(), 2);

    // When `max_ext_len == 0` and `cur` is non-sink (`dead_step == None`), `target.len() == bytes.len()`
    // must NOT return `SeekTo(cur)` — it must backtrack to a strictly larger key.
    let dfa_abc = builder.build_dfa("abc");
    let GuidedAction::SeekTo(bt) = guide_fuzzy_dfa_key(&dfa_abc, 0, "a") else {
        panic!("expected SeekTo backtrack");
    };
    assert!(bt.as_slice() > b"a");

    // Dead ASCII key at index 2 (`"az"` is viable via `"azc"`, `"azz"` hits sink; `trace.len() == 3`, `3 - 1 == 2`).
    let GuidedAction::SeekTo(dead_ascii) = guide_fuzzy_dfa_key(&dfa_abc, 6, "azzz") else {
        panic!("expected SeekTo");
    };
    assert_eq!(dead_ascii, vec![b'a', b'z', 0xC2]);

    // Dead non-ASCII char increments last UTF-8 byte (`0xA9 + 1 == 0xAA`).
    let GuidedAction::SeekTo(dead_utf8) = guide_fuzzy_dfa_key(&dfa_abc, 6, "éé") else {
        panic!("expected SeekTo for dead non-ASCII");
    };
    assert_eq!(dead_utf8, vec![0xC3, 0xA9, 0xC3, 0xAA]);

    // Non-sink non-ASCII char with `max_ext_len == 0` (`dead_step == None != Some(step_idx)`) returns Skip.
    assert_eq!(guide_fuzzy_dfa_key(&dfa_abc, 0, "é"), GuidedAction::Skip);

    // Greek capital/final sigma fold uniformly to 'σ' via `trigram::fold_case` (no Skip fallback needed).
    let dfa_sigma = LevenshteinAutomatonBuilder::new(1, true).build_dfa("οδυσσευσ");
    assert_eq!(guide_fuzzy_dfa_key(&dfa_sigma, 32, "ΟΔΥΣΣΕΥΣ"), GuidedAction::Accept(1.0));
    assert_eq!(guide_fuzzy_dfa_key(&dfa_sigma, 32, "οδυσσευς"), GuidedAction::Accept(1.0));
    assert_eq!(guide_fuzzy_dfa_key(&dfa_sigma, 32, "οδυσσευσ"), GuidedAction::Accept(1.0));
    // Non-accepting Greek string with final sigma 'ς' exercises the `char_indices()` fold branch (kills `== -> !=`).
    let GuidedAction::SeekTo(greek_seek) = guide_fuzzy_dfa_key(&dfa_sigma, 32, "οδυσσευςzzzz") else {
        panic!("expected SeekTo for non-matching Greek suffix");
    };
    assert!(
        greek_seek.starts_with("οδυσσευς".as_bytes()),
        "final sigma must stay viable through prefix before 'zzzz', got {greek_seek:?}"
    );
}

#[test]
fn estimate_conjunct_cost_covers_all_filter_variants() {
    use elmdb_engine::{Engine, RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_projections::{BuildPolicy, ProjectionRegistry};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_wire::{EntityTarget, WireOp};

    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::new(1_000);
    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let eng = Engine::open_with_projections(store, clock, Arc::clone(&reg) as _).unwrap();
    let mut fields = BTreeMap::new();
    fields.insert("k".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    fields.insert("u".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    let mut indexes = BTreeMap::new();
    indexes.insert(
        "item_k".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["k".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    let mut types = BTreeMap::new();
    types.insert("Item".into(), RawType { fields, indexes, ..Default::default() });
    eng.set_schema(&RawSchema { types, relations: [("LINK".into(), Default::default())].into() }).unwrap();

    let schema = eng.schema();
    let tid = schema.type_by_name("Item").unwrap().id;
    let fk = schema.type_by_id(tid).unwrap().field_by_name("k").unwrap().id;
    let fu = schema.type_by_id(tid).unwrap().field_by_name("u").unwrap().id;

    let mut ops: Vec<WireOp> = (0..5)
        .map(|i| WireOp::Create {
            type_name: "Item".into(),
            external_id: Some(format!("i{i}")),
            fields: vec![("k".into(), CanonicalValue::String("hit".into()))],
        })
        .collect();
    let id = |i: usize| EntityTarget::ExternalId(format!("i{i}"));
    ops.extend([(1, 0), (2, 0), (0, 3)].map(|(from, to)| WireOp::Link {
        source: id(from),
        target: id(to),
        rel_kind: "LINK".into(),
        weight: None,
        info: None,
    }));
    eng.execute_batch(&ops).unwrap();
    let hub = eng.get_row("i0").unwrap().unwrap().key;

    let (txn, snap_schema) = eng.begin_read_pinned().unwrap();
    let mut noop = NoopReadRecorder;
    let collators = CollatorCache::default();
    let ctx = ExecCtx {
        txn: &txn,
        dbs: eng.dbs(),
        schema: &snap_schema,
        scope: None,
        recorder: &mut noop,
        budgets: ExecBudgets::default(),
        collators: &collators,
        csr_cache: None,
        meta_cache: None,
        force_unoptimized: false,
        heap_used: 0,
        raw_row_cache: FxHashMap::default(),
        visibility_cache: FxHashMap::default(),
        resolved_ext_ids: FxHashMap::default(),
        ext_ids: Default::default(),
        cache_raw_rows: false,
        regex_cache: FxHashMap::default(),
        cached_strategy: None,
        order_plan_consumed: false,
        last_page_ordinal: 0,
        last_emitted_pair: None,
        last_cursor_field_value: None,
        explain: ExplainPlan::default(),
    };

    // Indexed Eq returns exact cardinality (5), indexed Null/IsNull returns exact TAG_WITHOUT count (0), unindexed Eq returns `u64::MAX / 4`.
    assert_eq!(
        estimate_conjunct_cost(&ctx, tid, &FilterExpr::Eq(fk, CanonicalValue::String("hit".into()))).unwrap(),
        5
    );
    assert_eq!(estimate_conjunct_cost(&ctx, tid, &FilterExpr::Eq(fk, CanonicalValue::Null)).unwrap(), 0);
    assert_eq!(estimate_conjunct_cost(&ctx, tid, &FilterExpr::IsNull(fk)).unwrap(), 0);
    assert_eq!(estimate_conjunct_cost(&ctx, tid, &FilterExpr::IsNull(fu)).unwrap(), u64::MAX / 2);
    assert_eq!(
        estimate_conjunct_cost(&ctx, tid, &FilterExpr::Eq(fu, CanonicalValue::String("x".into()))).unwrap(),
        u64::MAX / 4
    );

    // In: empty -> 0, indexed -> sum (5), indexed Null element -> exact TAG_MAIN PART_NULL count (0), unindexed -> u64::MAX / 4.
    assert_eq!(estimate_conjunct_cost(&ctx, tid, &FilterExpr::In(fk, vec![])).unwrap(), 0);
    assert_eq!(
        estimate_conjunct_cost(&ctx, tid, &FilterExpr::In(fk, vec![CanonicalValue::String("hit".into())])).unwrap(),
        5
    );
    assert_eq!(estimate_conjunct_cost(&ctx, tid, &FilterExpr::In(fk, vec![CanonicalValue::Null])).unwrap(), 0);
    assert_eq!(
        estimate_conjunct_cost(&ctx, tid, &FilterExpr::In(fu, vec![CanonicalValue::String("hit".into())])).unwrap(),
        u64::MAX / 4
    );

    // Range: low-only, high-only, unindexed, unbounded (falls to `_`).
    assert_eq!(
        estimate_conjunct_cost(
            &ctx,
            tid,
            &FilterExpr::Range { field: fk, low: Some((CanonicalValue::String("a".into()), true)), high: None },
        )
        .unwrap(),
        5
    );
    assert_eq!(
        estimate_conjunct_cost(
            &ctx,
            tid,
            &FilterExpr::Range { field: fk, low: None, high: Some((CanonicalValue::String("z".into()), true)) },
        )
        .unwrap(),
        5
    );
    assert_eq!(
        estimate_conjunct_cost(
            &ctx,
            tid,
            &FilterExpr::Range { field: fu, low: Some((CanonicalValue::String("a".into()), true)), high: None },
        )
        .unwrap(),
        u64::MAX / 3
    );
    assert_eq!(
        estimate_conjunct_cost(&ctx, tid, &FilterExpr::Range { field: fk, low: None, high: None }).unwrap(),
        u64::MAX / 2
    );
    // One-hot uncomparable `Null` and cross-type `Range` bounds fold to cost `0` (kills `!lo_comp || !hi_comp || pair_comp`):
    for expr in [
        FilterExpr::Range { field: fu, low: Some((CanonicalValue::Null, true)), high: None },
        FilterExpr::Range { field: fu, low: None, high: Some((CanonicalValue::Null, true)) },
        FilterExpr::Range {
            field: fu,
            low: Some((CanonicalValue::Int(1), true)),
            high: Some((CanonicalValue::String("z".into()), true)),
        },
    ] {
        assert_eq!(estimate_conjunct_cost(&ctx, tid, &expr).unwrap(), 0);
    }

    // StartsWith indexed vs unindexed.
    assert_eq!(estimate_conjunct_cost(&ctx, tid, &FilterExpr::StartsWith(fk, "hi".into())).unwrap(), 5);
    assert_eq!(estimate_conjunct_cost(&ctx, tid, &FilterExpr::StartsWith(fu, "hi".into())).unwrap(), u64::MAX / 3);

    // HasLink(Some), Contains, Regex, and wildcard.
    for (dir, links) in [(EdgeDir::Out, 2), (EdgeDir::In, 1), (EdgeDir::Both, 3)] {
        let linked = FilterExpr::HasLink { rel_kinds: vec![], dir, target: Some(hub) };
        assert_eq!(estimate_conjunct_cost(&ctx, tid, &linked).unwrap(), links, "{dir:?}");
    }
    assert_eq!(estimate_conjunct_cost(&ctx, tid, &FilterExpr::Contains(fk, "hi".into())).unwrap(), 512);
    assert_eq!(estimate_conjunct_cost(&ctx, tid, &FilterExpr::Regex(fk, "hi".into())).unwrap(), 512);
    assert_eq!(estimate_conjunct_cost(&ctx, tid, &FilterExpr::IsPresent(fk)).unwrap(), 5);
    assert_eq!(estimate_conjunct_cost(&ctx, tid, &FilterExpr::IsPresent(fu)).unwrap(), u64::MAX / 2);
    assert_eq!(
        estimate_conjunct_cost(&ctx, tid, &FilterExpr::Ne(fk, CanonicalValue::String("missing".into()))).unwrap(),
        5
    );
    assert_eq!(
        estimate_conjunct_cost(&ctx, tid, &FilterExpr::Ne(fu, CanonicalValue::String("missing".into()))).unwrap(),
        u64::MAX / 2
    );

    // Exact row-bytes estimator test (covering ext_id, declared fields, and extra fields).
    let mut f = BTreeMap::new();
    f.insert(FieldId(1), CanonicalValue::String("abcd".into())); // 16 + (24 + 4) = 44
    f.insert(FieldId(2), CanonicalValue::Int(7)); // 16 + 16 = 32
    let mut ex = BTreeMap::new();
    ex.insert("ex".into(), CanonicalValue::String("123".into())); // 24 + 2 + (24 + 3) = 53
    let sample_row =
        PackedRow { header: elmdb_engine::RowHeader::new(tid, 2, "id123".into(), 1, 1, 1, 0), fields: f, extra: ex };
    assert_eq!(
        estimate_projected_row_bytes(&sample_row.header.ext_id, &sample_row.fields, &sample_row.extra),
        64 + 5 + 44 + 32 + 53
    );
}

#[test]
fn stack3_cached_strategy_cursor_prefix_hits_and_bounds() {
    use crate::cache::CachedStrategy;
    use crate::graph::{CsrGraph, ExactSum, MAX_GRAPH_ITERATIONS, leiden_communities, ppr_cancellable};
    use elmdb_engine::{Engine, RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_projections::{BuildPolicy, ProjectionRegistry};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_storage::{DbFlags, KvMut, KvWrite};
    use elmdb_wire::WireOp;

    // 1. Two ready indexes of EACH kind on the same field prove `find_ready_{value,trigram,order}_index_cached`
    //    actually selects the `cached_strategy`'s second index rather than falling through to the first!
    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let eng = Engine::open_with_projections(
        SimKvStore::new(SimKvConfig::default()),
        SimClock::new(1_000),
        Arc::clone(&reg) as _,
    )
    .unwrap();
    let mut fields = BTreeMap::new();
    fields.insert("k".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    fields.insert("other".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    let mut indexes = BTreeMap::new();
    indexes.insert(
        "val_a".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["k".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "val_b".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["k".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert("tri_a".into(), RawIndex { kind: RawIndexKind::Trigram { fields: vec!["k".into()] } });
    indexes.insert("tri_b".into(), RawIndex { kind: RawIndexKind::Trigram { fields: vec!["k".into()] } });
    indexes.insert(
        "ord_a".into(),
        RawIndex { kind: RawIndexKind::Order { field: "k".into(), locale: "en".into(), store_ext_id: true } },
    );
    indexes.insert(
        "ord_b".into(),
        RawIndex { kind: RawIndexKind::Order { field: "k".into(), locale: "en".into(), store_ext_id: true } },
    );
    indexes.insert("fts".into(), RawIndex { kind: RawIndexKind::Text { fields: vec![("k".into(), 1)] } });
    let mut types = BTreeMap::new();
    types.insert("T".into(), RawType { fields, indexes, ..Default::default() });
    eng.set_schema(&RawSchema { types, relations: BTreeMap::new() }).unwrap();

    let mut bulk = Vec::new();
    for i in 0..70usize {
        bulk.push(WireOp::Create {
            type_name: "T".into(),
            external_id: Some(format!("e{i}")),
            fields: vec![("k".into(), CanonicalValue::String(format!("pre{i:02} hello")))],
        });
    }
    eng.execute_batch(&bulk).unwrap();

    let (ro, sc) = eng.begin_read_pinned().unwrap();
    let td = sc.type_by_name("T").unwrap();
    let tid = td.id;
    let fk = td.field_by_name("k").unwrap().id;
    let f_other = td.field_by_name("other").unwrap().id;
    let id_of = |name: &str| sc.indexes.iter().find(|i| i.name == name).unwrap().id;
    let strat = CachedStrategy {
        access_label: "test".into(),
        chosen_index: Some(id_of("val_b")),
        use_count_pushdown: false,
        order_plan: Some(OrderPlan::OrderIndex(id_of("ord_b"))),
        use_trigram_index: Some(id_of("tri_b")),
    };
    let mut noop = NoopReadRecorder;
    let collators = CollatorCache::default();
    let mut ctx = ExecCtx {
        txn: &ro,
        dbs: eng.dbs(),
        schema: &sc,
        scope: None,
        recorder: &mut noop,
        budgets: ExecBudgets::default(),
        collators: &collators,
        csr_cache: None,
        meta_cache: None,
        force_unoptimized: false,
        heap_used: 0,
        raw_row_cache: FxHashMap::default(),
        visibility_cache: FxHashMap::default(),
        resolved_ext_ids: FxHashMap::default(),
        ext_ids: Default::default(),
        cache_raw_rows: false,
        regex_cache: FxHashMap::default(),
        cached_strategy: Some(&strat),
        order_plan_consumed: false,
        last_page_ordinal: 0,
        last_emitted_pair: None,
        last_cursor_field_value: None,
        explain: ExplainPlan::default(),
    };
    assert_eq!(ctx.find_ready_value_index_cached(tid, fk).unwrap().unwrap().id, id_of("val_b"));
    assert_eq!(ctx.find_ready_trigram_index_cached(tid, fk).unwrap().unwrap().id, id_of("tri_b"));
    // Also exercise the public uncached optimizer entry points directly.
    assert_eq!(
        crate::optimizer::find_ready_value_index(&ro, &eng.dbs(), &sc, tid, fk).unwrap().unwrap().id,
        id_of("val_a")
    );
    assert!(crate::optimizer::find_ready_value_index(&ro, &eng.dbs(), &sc, TypeId(99), fk).unwrap().is_none());
    assert_eq!(
        crate::optimizer::find_ready_trigram_index(&ro, &eng.dbs(), &sc, tid, fk).unwrap().unwrap().id,
        id_of("tri_a")
    );
    assert!(crate::optimizer::find_ready_trigram_index(&ro, &eng.dbs(), &sc, TypeId(99), fk).unwrap().is_none());
    // Verify `bind_order_plan` consumes `cached_strategy.order_plan` (`ord_b`) on first call and falls back
    // to fresh `plan_order_slice` (`ord_a`) on a second/nested call (`order_plan_consumed == true`)!
    let ord_src = LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false });
    let ord_spec = OrderSpec::Field { field: fk, dir: OrderDir::Asc, locale: Some("en".into()) };
    let b1 = bind_order_plan(&mut ctx, &ord_src, &ord_spec, None, Some(3), 3).unwrap();
    assert_eq!(b1.order_pushdown_name().as_deref(), Some("ord_b"));
    let b2 = bind_order_plan(&mut ctx, &ord_src, &ord_spec, None, Some(3), 3).unwrap();
    assert_eq!(b2.order_pushdown_name().as_deref(), Some("ord_a"));
    // Defense-in-depth: mismatched `type_id`, `field`, `locale`, `ScoreLimit`, and `TopKHeap`
    // cached plans fall back cleanly instead of binding the wrong index or plan!
    assert!(ctx.find_ready_value_index_cached(TypeId(99), fk).unwrap().is_none());
    assert!(ctx.find_ready_value_index_cached(tid, f_other).unwrap().is_none());
    assert!(ctx.find_ready_trigram_index_cached(TypeId(99), fk).unwrap().is_none());
    assert!(ctx.find_ready_trigram_index_cached(tid, f_other).unwrap().is_none());
    let bad_type_src = LogicalNode::Source(SourceSpec::Type { type_id: TypeId(99), include_trashed: false });
    let bad_field_ord = OrderSpec::Field { field: f_other, dir: OrderDir::Asc, locale: Some("en".into()) };
    let bad_loc_ord = OrderSpec::Field { field: fk, dir: OrderDir::Asc, locale: Some("sv".into()) };
    for (src_n, ord_s) in [(&bad_type_src, &ord_spec), (&ord_src, &bad_field_ord), (&ord_src, &bad_loc_ord)] {
        ctx.order_plan_consumed = false;
        assert!(matches!(bind_order_plan(&mut ctx, src_n, ord_s, None, Some(3), 3).unwrap(), BoundOrderPlan::TopKHeap));
    }
    // Mismatched ValueIndex / CompoundValueOrder / ScoreLimit / TopKHeap defense-in-depth:
    let strat_val =
        crate::cache::CachedStrategy { order_plan: Some(OrderPlan::ValueIndex(id_of("val_b"))), ..strat.clone() };
    ctx.cached_strategy = Some(&strat_val);
    let val_ord_ok = OrderSpec::Field { field: fk, dir: OrderDir::Asc, locale: None };
    let val_ord_bad = OrderSpec::Field { field: f_other, dir: OrderDir::Asc, locale: None };
    for (src_n, ord_s) in [(&bad_type_src, &val_ord_ok), (&ord_src, &val_ord_bad)] {
        ctx.order_plan_consumed = false;
        assert!(matches!(bind_order_plan(&mut ctx, src_n, ord_s, None, Some(3), 3).unwrap(), BoundOrderPlan::TopKHeap));
    }
    let cur = Cursor::Field { value: CanonicalValue::String("a".into()), key: EntityKey(1) };
    for (src_n, ord_s) in [(&bad_type_src, &val_ord_ok), (&ord_src, &val_ord_bad)] {
        ctx.order_plan_consumed = false;
        assert!(matches!(
            bind_order_plan(&mut ctx, src_n, ord_s, Some(&cur), Some(3), 3).unwrap(),
            BoundOrderPlan::TopKHeap
        ));
    }
    let strat_comp = crate::cache::CachedStrategy {
        order_plan: Some(OrderPlan::CompoundValueOrder(id_of("val_b"))),
        ..strat.clone()
    };
    ctx.cached_strategy = Some(&strat_comp);
    let bad_filt = LogicalNode::Filter {
        input: Box::new(bad_type_src.clone()),
        expr: FilterExpr::Eq(fk, CanonicalValue::String("a".into())),
    };
    ctx.order_plan_consumed = false;
    assert!(matches!(
        bind_order_plan(&mut ctx, &bad_filt, &val_ord_ok, None, Some(3), 3).unwrap(),
        BoundOrderPlan::TopKHeap
    ));
    let strat_sl =
        crate::cache::CachedStrategy { order_plan: Some(OrderPlan::ScoreLimit { top_k_heap: true }), ..strat.clone() };
    ctx.cached_strategy = Some(&strat_sl);
    let score_node = LogicalNode::Score {
        input: Box::new(ord_src.clone()),
        spec: ScoreSpec::RecencyDecay { field: fk, half_life_ms: 1_000.0, now_ms: 100 },
    };
    let score_cur = Cursor::Score { score: 0.0, key: EntityKey(1) };
    // Mismatched input (not Score), mismatched dir (Asc), or after.is_some() -> fallback!
    ctx.order_plan_consumed = false;
    assert!(matches!(
        bind_order_plan(&mut ctx, &ord_src, &OrderSpec::Score(OrderDir::Desc), None, Some(3), 3).unwrap(),
        BoundOrderPlan::TopKHeap
    ));
    ctx.order_plan_consumed = false;
    assert!(matches!(
        bind_order_plan(&mut ctx, &score_node, &OrderSpec::Score(OrderDir::Asc), None, Some(3), 3).unwrap(),
        BoundOrderPlan::TopKHeap
    ));
    ctx.order_plan_consumed = false;
    assert!(matches!(
        bind_order_plan(&mut ctx, &score_node, &OrderSpec::Score(OrderDir::Desc), Some(&score_cur), Some(3), 3)
            .unwrap(),
        BoundOrderPlan::TopKHeap
    ));
    // Valid ScoreLimit with cap > TOP_K_HEAP_THRESHOLD clamps `top_k_heap` to false!
    ctx.order_plan_consumed = false;
    assert!(matches!(
        bind_order_plan(&mut ctx, &score_node, &OrderSpec::Score(OrderDir::Desc), None, None, TOP_K_HEAP_THRESHOLD + 1)
            .unwrap(),
        BoundOrderPlan::ScoreLimit { top_k_heap: false }
    ));
    // Cached `TopKHeap` with cap > TOP_K_HEAP_THRESHOLD falls back to `FullSort`!
    let strat_tk = crate::cache::CachedStrategy { order_plan: Some(OrderPlan::TopKHeap), ..strat.clone() };
    ctx.cached_strategy = Some(&strat_tk);
    ctx.order_plan_consumed = false;
    assert!(matches!(
        bind_order_plan(&mut ctx, &ord_src, &val_ord_ok, None, None, TOP_K_HEAP_THRESHOLD + 1).unwrap(),
        BoundOrderPlan::FullSort
    ));
    // `try_covering_rows` reuses `cached_strategy.order_plan` (`val_b` vs `val_a`) and guards
    // `type_id` / `fields` on both `ValueIndexScan` and `CompoundValueOrder`!
    let mut cov_k_fm = FieldMask::empty();
    cov_k_fm.insert(fk);
    let cov_unfilt_node = LogicalNode::OrderSlice {
        input: Box::new(ord_src.clone()),
        order: val_ord_ok.clone(),
        after: None,
        limit: Some(2),
    };
    let no_previews = BTreeMap::new();
    ctx.cached_strategy = Some(&strat_val);
    ctx.explain = ExplainPlan::default();
    assert!(try_covering_rows(&mut ctx, &cov_unfilt_node, Some(&cov_k_fm), &no_previews).unwrap().is_some());
    assert_eq!(ctx.explain.order_pushdown.as_deref(), Some("val_b"));
    // Mismatched `field` (`f_other`) on cached `ValueIndexScan(val_b)` with `cov_k_fm` (which `val_b`
    // covers!) must still reject `val_b` because `fields != [f_other]` (kills `&& -> ||` on line 1507)!
    let cov_other_node = LogicalNode::OrderSlice {
        input: Box::new(ord_src.clone()),
        order: val_ord_bad.clone(),
        after: None,
        limit: Some(2),
    };
    ctx.explain = ExplainPlan::default();
    assert!(try_covering_rows(&mut ctx, &cov_other_node, Some(&cov_k_fm), &no_previews).unwrap().is_none());
    // Cached `CompoundValueOrder(val_b)` picks `val_b` instead of `val_a`!
    let cov_comp_node = LogicalNode::OrderSlice {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(ord_src.clone()),
            expr: FilterExpr::Eq(fk, CanonicalValue::String("pre00".into())),
        }),
        order: val_ord_ok.clone(),
        after: None,
        limit: Some(2),
    };
    ctx.cached_strategy = Some(&strat_comp);
    ctx.explain = ExplainPlan::default();
    assert!(try_covering_rows(&mut ctx, &cov_comp_node, Some(&cov_k_fm), &no_previews).unwrap().is_some());
    assert_eq!(ctx.explain.order_pushdown.as_deref(), Some("val_b"));
    drop(ro);

    // 2. A prefix finds and highlights every word that starts with it, however many there are.
    let qe = QueryEngine::default();
    let fts_id = id_of("fts");
    let hits_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Score {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                spec: ScoreSpec::Bm25f {
                    index_id: fts_id,
                    query: "pre".into(),
                    require_all: false,
                    prefix: true,
                    phrase: None,
                    top_k: Some(100),
                },
            }),
            order: OrderSpec::Score(OrderDir::Desc),
            after: None,
            limit: Some(100),
        }),
        terminal: TerminalSpec::Hits { fields: None, highlights: true },
    });
    let opt_hits = qe.execute(&eng, &hits_plan, ExecBudgets::default()).unwrap();
    let QueryResult::Hits(ref opt_list) = opt_hits.result else { panic!("expected Hits") };
    assert_eq!(opt_list.len(), 70);
    assert!(opt_list.iter().all(|h| h.highlights.as_ref().is_some_and(|m| !m.is_empty())));
    assert!(opt_hits.next_cursor.is_some());

    // 3. `compute_next_cursor`: limit=Some(0), EntityKey order, CoveringRows, non-covering Rows, bare OrderSlice!
    let zero_lim = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            order: OrderSpec::EntityKey(OrderDir::Asc),
            after: None,
            limit: Some(0),
        }),
        terminal: TerminalSpec::Ids,
    });
    assert!(qe.execute(&eng, &zero_lim, ExecBudgets::default()).unwrap().next_cursor.is_none());

    let ek_lim = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            order: OrderSpec::EntityKey(OrderDir::Asc),
            after: None,
            limit: Some(2),
        }),
        terminal: TerminalSpec::Ids,
    });
    assert!(matches!(
        qe.execute(&eng, &ek_lim, ExecBudgets::default()).unwrap().next_cursor,
        Some(Cursor::EntityKey(_))
    ));

    let mut k_mask = FieldMask::empty();
    k_mask.insert(fk);
    let cov_rows = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            order: OrderSpec::Field { field: fk, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(2),
        }),
        terminal: TerminalSpec::Rows { fields: Some(k_mask), preview_fields: Default::default() },
    });
    assert!(matches!(
        qe.execute(&eng, &cov_rows, ExecBudgets::default()).unwrap().next_cursor,
        Some(Cursor::Field { .. })
    ));

    let full_rows = |limit| {
        LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                order: OrderSpec::Field { field: fk, dir: OrderDir::Asc, locale: None },
                after: None,
                limit: Some(limit),
            }),
            terminal: TerminalSpec::Rows { fields: None, preview_fields: Default::default() },
        })
    };
    let empty = qe.execute(&eng, &full_rows(0), ExecBudgets::default()).unwrap();
    assert_eq!(empty.result, QueryResult::Rows(Vec::new()));
    assert!(empty.next_cursor.is_none());
    assert!(matches!(
        qe.execute(&eng, &full_rows(2), ExecBudgets::default()).unwrap().next_cursor,
        Some(Cursor::Field { .. })
    ));

    // 4. `FuzzyLabel` exact `max_distance == 2` succeeds!
    let fz2 = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            spec: ScoreSpec::FuzzyLabel { field: fk, query: "pre00 hell".into(), max_distance: 2 },
        }),
        terminal: TerminalSpec::Ids,
    });
    assert!(qe.execute(&eng, &fz2, ExecBudgets::default()).is_ok());

    // 5. `ExactSum::add_repeated` rejects non-finite inputs + `ppr`/`leiden` accept exact `MAX_GRAPH_ITERATIONS`!
    let mut s = ExactSum::default();
    assert!(!s.add_repeated(f64::NAN, 1));
    assert!(!s.add_repeated(f64::INFINITY, 1));
    let g =
        CsrGraph { keys: vec![EntityKey(1), EntityKey(2)], offsets: vec![0, 1, 2], targets: vec![1, 0], weights: None };
    assert!(ppr_cancellable(&g, &[(EntityKey(1), 1.0)], 0.85, MAX_GRAPH_ITERATIONS, 1e-6, None).is_ok());
    assert!(leiden_communities(&g, 1.0, 1, MAX_GRAPH_ITERATIONS, None).is_ok());

    // 6. PlanCache hit invalidates when an Order index stamp is corrupted WITHOUT bumping `maint_seq`!
    let ord_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            order: OrderSpec::Field { field: fk, dir: OrderDir::Asc, locale: Some("en".into()) },
            after: None,
            limit: Some(3),
        }),
        terminal: TerminalSpec::Ids,
    });
    let o1 = qe.execute(&eng, &ord_plan, ExecBudgets::default()).unwrap();
    let o2 = qe.execute(&eng, &ord_plan, ExecBudgets::default()).unwrap();
    assert!(o2.explain.plan_cache_hit);
    assert!(o2.explain.order_pushdown.is_some());
    // Corrupt BOTH `ord_a` and `ord_b` stamps via raw write (no `maint_seq` bump!)
    {
        let mut w = eng.store().begin_write().unwrap();
        for name in ["ord_a", "ord_b"] {
            let def = sc.indexes.iter().find(|i| i.name == name).unwrap();
            let db = w.open_subdb(&def.tree_name(), DbFlags::DEFAULT).unwrap();
            w.put(db, &[0x00], &[0xEE; 32]).unwrap();
        }
        w.commit().unwrap();
    }
    let o3 = qe.execute(&eng, &ord_plan, ExecBudgets::default()).unwrap();
    assert!(!o3.explain.plan_cache_hit, "corrupted Order stamp must invalidate cached Order strategy");
    assert_eq!(o3.explain.order_pushdown, None);
    assert_eq!(o3.result, o1.result);

    // 7. Verify `try_pushdown_conjunct` actually pushes down In, Range, StartsWith, Contains, and Regex!
    for (filter, expected_tag) in [
        (FilterExpr::In(fk, vec![CanonicalValue::String("pre00 hello".into())]), "ValueIn("),
        (
            FilterExpr::Range {
                field: fk,
                low: Some((CanonicalValue::String("pre00".into()), true)),
                high: Some((CanonicalValue::String("pre02".into()), true)),
            },
            "ValueRange(",
        ),
        (FilterExpr::StartsWith(fk, "pre00".into()), "ValuePrefix("),
        (FilterExpr::Contains(fk, "hello".into()), "TrigramContains("),
        (FilterExpr::Regex(fk, "hello".into()), "TrigramRegex("),
        (FilterExpr::Regex(fk, "(?i)HELLO|goodbye".into()), "TrigramRegex("),
    ] {
        let p = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                expr: filter,
            }),
            terminal: TerminalSpec::Ids,
        });
        let ans = qe.execute(&eng, &p, ExecBudgets::default()).unwrap();
        assert!(
            ans.explain.pushed_filters.iter().any(|s| s.contains(expected_tag)),
            "expected pushed filter tag {expected_tag} in {:?}",
            ans.explain.pushed_filters
        );
        if expected_tag.starts_with("Trigram") {
            assert!(
                ans.explain.access_path.starts_with("TrigramIndex("),
                "expected TrigramIndex access_path, got {}",
                ans.explain.access_path
            );
            assert!(ans.explain.chosen_indexes.iter().any(|n| n.starts_with("tri_")));
        }
    }

    // 8. Stack 5: Top-K watermark recording on BOTH `try_covering_rows` and `eval_order_slice`,
    //    plus unbounded watched-scan streaming heap-budget check (kills non-equivalent skips at 1472 & 3970)!
    #[derive(Default)]
    struct CaptureRecorder {
        watermarks: usize,
        subdb_ranges: usize,
    }
    impl QueryReadRecorder for CaptureRecorder {
        fn record_subdb_range(&mut self, _index_id: IndexId, _low: &[u8], _high: &[u8]) {
            self.subdb_ranges += 1;
        }
        fn record_topk_watermark(
            &mut self,
            _type_id: TypeId,
            _field_id: FieldId,
            _dir: OrderDir,
            _boundary_val: &CanonicalValue,
            _boundary_key: EntityKey,
        ) {
            self.watermarks += 1;
        }
    }

    let mut cov_fm = FieldMask::empty();
    cov_fm.insert(fk);
    let cov_topk = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            order: OrderSpec::Field { field: fk, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(2),
        }),
        terminal: TerminalSpec::Rows { fields: Some(cov_fm.clone()), preview_fields: Default::default() },
    });
    let (ro, snap_sc) = eng.begin_read_pinned().unwrap();
    let mut rec_cov = CaptureRecorder::default();
    let cov_ans = qe.execute_in_txn(&eng, &ro, &snap_sc, &cov_topk, ExecBudgets::default(), &mut rec_cov).unwrap();
    assert!(cov_ans.explain.pushed_filters.iter().any(|s| s == "CoveringRows"));
    assert_eq!(rec_cov.watermarks, 1, "watched covering Top-K must record watermark (kills try_covering_rows !)");
    assert_eq!(rec_cov.subdb_ranges, 0, "watched covering Top-K must defer full subdb range");

    let ids_topk = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            order: OrderSpec::Field { field: fk, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(2),
        }),
        terminal: TerminalSpec::Ids,
    });
    let mut rec_ids = CaptureRecorder::default();
    let _ = qe.execute_in_txn(&eng, &ro, &snap_sc, &ids_topk, ExecBudgets::default(), &mut rec_ids).unwrap();
    assert_eq!(rec_ids.watermarks, 1, "watched non-covering Top-K must record watermark (kills eval_order_slice !)");
    assert_eq!(rec_ids.subdb_ranges, 0);

    // Unbounded (`limit: None`) watched OrderSlice with tiny heap budget (`max_heap_bytes = 64`):
    // must stream without charging eager Vec (`10 * 16 = 160 > 64`) -> kills `&& -> ||` in eval_order_slice!
    let unbounded_ord = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            order: OrderSpec::Field { field: fk, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: None,
        }),
        terminal: TerminalSpec::Count,
    });
    let mut rec_unb = CaptureRecorder::default();
    let tiny_budget = ExecBudgets { max_heap_bytes: 64, ..ExecBudgets::default() };
    let cnt_ans = qe.execute_in_txn(&eng, &ro, &snap_sc, &unbounded_ord, tiny_budget, &mut rec_unb).unwrap();
    assert_eq!(cnt_ans.result, QueryResult::Count(70));
    assert_eq!(rec_unb.watermarks, 0);
    assert!(rec_unb.subdb_ranges >= 1);
}

#[test]
fn order_plan_aux_spillover_fallback_topk_cache_split_and_nested_order() {
    use elmdb_engine::{RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_projections::{BuildPolicy, ProjectionRegistry};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_wire::WireOp;

    // Verify `OrderPlan::order_index_id()` across all variants.
    let sample_id = IndexId(7);
    assert_eq!(OrderPlan::Input.order_index_id(), None);
    assert_eq!(OrderPlan::TypeKeyOrder.order_index_id(), None);
    assert_eq!(OrderPlan::OrderIndex(sample_id).order_index_id(), Some(sample_id));
    assert_eq!(OrderPlan::ValueIndex(sample_id).order_index_id(), Some(sample_id));
    assert_eq!(OrderPlan::CompoundValueOrder(sample_id).order_index_id(), Some(sample_id));
    assert_eq!(OrderPlan::ScoreLimit { top_k_heap: true }.order_index_id(), None);
    assert_eq!(OrderPlan::ScoreLimit { top_k_heap: false }.order_index_id(), None);
    assert_eq!(OrderPlan::TopKHeap.order_index_id(), None);
    assert_eq!(OrderPlan::FullSort.order_index_id(), None);

    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let eng = Engine::open_with_projections(
        SimKvStore::new(SimKvConfig::default()),
        SimClock::new(1_000),
        Arc::clone(&reg) as _,
    )
    .unwrap();

    let mut fields = BTreeMap::new();
    fields.insert("a".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    fields.insert("b".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    fields.insert("unindexed".into(), RawField { kind: RawFieldKind::Int64, optional: true, nullable: true });
    let mut indexes = BTreeMap::new();
    indexes.insert(
        "idx_b".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["b".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "idx_ab".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["a".into(), "b".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    let mut types = BTreeMap::new();
    types.insert("Item".into(), RawType { fields, indexes, ..Default::default() });
    eng.set_schema(&RawSchema { types, relations: BTreeMap::new() }).unwrap();

    // Insert normal rows plus ONE row with a > 448 B `b` string so `idx_b` and `idx_ab` have `TAG_LONG` spillover!
    let long_b = "z".repeat(500);
    let ops = vec![
        WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("i1".into()),
            fields: vec![
                ("a".into(), CanonicalValue::String("g".into())),
                ("b".into(), CanonicalValue::String("b1".into())),
                ("unindexed".into(), CanonicalValue::Int(30)),
            ],
        },
        WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("i2".into()),
            fields: vec![
                ("a".into(), CanonicalValue::String("g".into())),
                ("b".into(), CanonicalValue::String("b2".into())),
                ("unindexed".into(), CanonicalValue::Int(10)),
            ],
        },
        WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("i3".into()),
            fields: vec![
                ("a".into(), CanonicalValue::String("g".into())),
                ("b".into(), CanonicalValue::String(long_b)),
                ("unindexed".into(), CanonicalValue::Int(20)),
            ],
        },
    ];
    eng.execute_batch(&ops).unwrap();

    let (ro, sc) = eng.begin_read_pinned().unwrap();
    let td = sc.type_by_name("Item").unwrap();
    let tid = td.id;
    let fa = td.field_by_name("a").unwrap().id;
    let fb = td.field_by_name("b").unwrap().id;
    let fu = td.field_by_name("unindexed").unwrap().id;
    let [k1, k2, k3] =
        ["i1", "i2", "i3"].map(|id| elmdb_engine::lookup_ext_id_in_txn(&ro, &eng.dbs(), id).unwrap().unwrap());
    drop(ro);

    let qe = QueryEngine::default();
    let src = || LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false });

    // 1. Single-field `ValueIndex` (with & without `after`) and `CompoundValueOrder` all remain
    //    pushed down in the presence of > 240 B `cut` strings and match `ForceUnoptimizedScan`!
    let scan_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(src()),
            order: OrderSpec::Field { field: fb, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(2),
        }),
        terminal: TerminalSpec::Ids,
    });
    let scan_opt = qe.execute(&eng, &scan_plan, ExecBudgets::default()).unwrap();
    let scan_raw =
        qe.execute_with_mode(&eng, &scan_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert_eq!(scan_opt.result, scan_raw.result);
    assert_eq!(scan_opt.explain.order_pushdown.as_deref(), Some("idx_b"));

    let keyset_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(src()),
            order: OrderSpec::Field { field: fb, dir: OrderDir::Asc, locale: None },
            after: Some(Cursor::Field { value: CanonicalValue::String("b1".into()), key: k1 }),
            limit: Some(2),
        }),
        terminal: TerminalSpec::Ids,
    });
    let ks_opt = qe.execute(&eng, &keyset_plan, ExecBudgets::default()).unwrap();
    let ks_raw =
        qe.execute_with_mode(&eng, &keyset_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert_eq!(ks_opt.result, ks_raw.result);
    assert_eq!(ks_opt.explain.order_pushdown.as_deref(), Some("idx_b"));

    let comp_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(src()),
                expr: FilterExpr::Eq(fa, CanonicalValue::String("g".into())),
            }),
            order: OrderSpec::Field { field: fb, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(2),
        }),
        terminal: TerminalSpec::Ids,
    });
    let comp_opt = qe.execute(&eng, &comp_plan, ExecBudgets::default()).unwrap();
    let comp_raw =
        qe.execute_with_mode(&eng, &comp_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert_eq!(comp_opt.result, comp_raw.result);
    assert_eq!(comp_opt.explain.order_pushdown.as_deref(), Some("idx_ab"));

    // 2. PlanCache distinguishes `limit <= TOP_K_HEAP_THRESHOLD` (`TopKHeap`) vs `limit > TOP_K_HEAP_THRESHOLD` (`FullSort`)!
    let mk_unindexed = |lim: Option<u64>| {
        LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(src()),
                order: OrderSpec::Field { field: fu, dir: OrderDir::Asc, locale: None },
                after: None,
                limit: lim,
            }),
            terminal: TerminalSpec::Ids,
        })
    };
    let topk_at_cap =
        qe.execute(&eng, &mk_unindexed(Some(TOP_K_HEAP_THRESHOLD as u64)), ExecBudgets::default()).unwrap();
    assert!(topk_at_cap.explain.pushed_filters.iter().any(|s| s == "TopKHeap"));
    let full_above_cap =
        qe.execute(&eng, &mk_unindexed(Some(TOP_K_HEAP_THRESHOLD as u64 + 1)), ExecBudgets::default()).unwrap();
    assert!(
        !full_above_cap.explain.plan_cache_hit,
        "limit above TOP_K_HEAP_THRESHOLD must not reuse TopKHeap cache entry"
    );
    assert!(!full_above_cap.explain.pushed_filters.iter().any(|s| s == "TopKHeap"));
    assert_eq!(topk_at_cap.result, full_above_cap.result);
    // Re-running `<= TOP_K_HEAP_THRESHOLD` hits the cached `TopKHeap` entry and returns exact sorted top-2 (`i2`, `i3`)!
    let topk_hit = qe.execute(&eng, &mk_unindexed(Some(2)), ExecBudgets::default()).unwrap();
    let topk_raw = qe
        .execute_with_mode(&eng, &mk_unindexed(Some(2)), ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
        .unwrap();
    assert!(topk_hit.explain.plan_cache_hit);
    assert!(topk_hit.explain.pushed_filters.iter().any(|s| s == "TopKHeap"));
    assert_eq!(topk_hit.result, topk_raw.result);

    // Verify exact `LimitShape` classification in `PlanShapeKey` (`None` vs `BoundedTopK` vs `Large`).
    let k_none = crate::cache::PlanShapeKey::from_plan(LockScopeId::DEFAULT, 1, 0, &mk_unindexed(None));
    let k_edge = crate::cache::PlanShapeKey::from_plan(
        LockScopeId::DEFAULT,
        1,
        0,
        &mk_unindexed(Some(TOP_K_HEAP_THRESHOLD as u64)),
    );
    let k_large = crate::cache::PlanShapeKey::from_plan(
        LockScopeId::DEFAULT,
        1,
        0,
        &mk_unindexed(Some(TOP_K_HEAP_THRESHOLD as u64 + 1)),
    );
    assert!(matches!(
        k_none.root,
        crate::cache::NodeShape::Terminal { input, .. }
            if matches!(*input, crate::cache::NodeShape::OrderSlice { limit: crate::cache::LimitShape::None, .. })
    ));
    assert!(matches!(
        k_edge.root,
        crate::cache::NodeShape::Terminal { input, .. }
            if matches!(*input, crate::cache::NodeShape::OrderSlice { limit: crate::cache::LimitShape::BoundedTopK, .. })
    ));
    assert!(matches!(
        k_large.root,
        crate::cache::NodeShape::Terminal { input, .. }
            if matches!(*input, crate::cache::NodeShape::OrderSlice { limit: crate::cache::LimitShape::Large, .. })
    ));

    // 3. `TypeKeyOrder` with `include_trashed: true` (non-live base_type!) is planned and cached cleanly!
    let tk_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: true })),
            order: OrderSpec::EntityKey(OrderDir::Asc),
            after: Some(Cursor::EntityKey(k1)),
            limit: Some(5),
        }),
        terminal: TerminalSpec::Ids,
    });
    let tk1 = qe.execute(&eng, &tk_plan, ExecBudgets::default()).unwrap();
    let tk2 = qe.execute(&eng, &tk_plan, ExecBudgets::default()).unwrap();
    let tk_raw = qe.execute_with_mode(&eng, &tk_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert_eq!(tk1.result, tk_raw.result);
    assert!(tk2.explain.plan_cache_hit);
    assert!(tk2.explain.pushed_filters.iter().any(|s| s == "TypeKeyOrder"));

    // 4. Nested `OrderSlice`: outer consumes cached `order_plan`, inner plans independently (`order_plan_consumed == true`)!
    let nested_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(src()),
                order: OrderSpec::EntityKey(OrderDir::Asc),
                after: None,
                limit: Some(2),
            }),
            order: OrderSpec::Field { field: fu, dir: OrderDir::Desc, locale: None },
            after: None,
            limit: Some(2),
        }),
        terminal: TerminalSpec::Ids,
    });
    let nested_opt = qe.execute(&eng, &nested_plan, ExecBudgets::default()).unwrap();
    let nested_raw =
        qe.execute_with_mode(&eng, &nested_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert_eq!(nested_opt.result, nested_raw.result);
    assert!(nested_opt.explain.pushed_filters.iter().any(|s| s == "TypeKeyOrder"));
    assert!(nested_opt.explain.pushed_filters.iter().any(|s| s == "TopKHeap"));

    // 5. `OrderSpec::Score(Asc)` over `LogicalNode::Score` must NOT select `OrderPlan::ScoreLimit`!
    let (ro2, sc2) = eng.begin_read_pinned().unwrap();
    let score_page = |after, limit| {
        LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(LogicalNode::Score {
                    input: Box::new(src()),
                    spec: ScoreSpec::RecencyDecay { field: fu, half_life_ms: 1_000.0, now_ms: 100 },
                }),
                order: OrderSpec::Score(OrderDir::Asc),
                after,
                limit,
            }),
            terminal: TerminalSpec::Ids,
        })
    };
    let score_asc_plan = score_page(None, Some(2));
    let (strat_asc, _) =
        optimize_plan(&ro2, &eng.dbs(), &sc2, &CollatorCache::default(), &score_asc_plan, None).unwrap();
    assert_eq!(strat_asc.order_plan, Some(OrderPlan::TopKHeap));

    // Continue from a bounded heap page with an unbounded sort. The newest item scores highest.
    let page = qe.execute(&eng, &score_asc_plan, ExecBudgets::default()).unwrap();
    assert_eq!(page.result, QueryResult::Ids(vec![k2, k3]));
    assert!(matches!(page.next_cursor, Some(Cursor::Score { key, .. }) if key == k3));
    let tail = qe.execute(&eng, &score_page(page.next_cursor, None), ExecBudgets::default()).unwrap();
    assert_eq!(tail.result, QueryResult::Ids(vec![k1]));
    assert!(tail.next_cursor.is_none());
}

#[test]
fn plan_cache_range_and_compound_overflow_cursor_chosen_index_and_covering_reuse() {
    use elmdb_engine::{RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_projections::{BuildPolicy, ProjectionRegistry};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_wire::WireOp;

    let mut fields = BTreeMap::new();
    for fname in ["a", "b", "c", "extra"] {
        fields.insert(fname.into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    }
    let mut indexes = BTreeMap::new();
    indexes.insert(
        "idx_ab".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["a".into(), "b".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "idx_ac".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["a".into(), "c".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "idx_b".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["b".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    let mut types = BTreeMap::new();
    types.insert("Doc".into(), RawType { fields, indexes, ..Default::default() });
    let raw_schema = RawSchema { types, relations: BTreeMap::new() };

    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let eng = Engine::open_with_projections(
        SimKvStore::new(SimKvConfig::default()),
        SimClock::new(1_000),
        Arc::clone(&reg) as _,
    )
    .unwrap();
    eng.set_schema(&raw_schema).unwrap();
    eng.execute_batch(&[
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d1".into()),
            fields: vec![
                ("a".into(), CanonicalValue::String("x".into())),
                ("b".into(), CanonicalValue::String("b1".into())),
                ("c".into(), CanonicalValue::String("y".into())),
                ("extra".into(), CanonicalValue::String("e1".into())),
            ],
        },
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d2".into()),
            fields: vec![
                ("a".into(), CanonicalValue::String("x".into())),
                ("b".into(), CanonicalValue::String("b2".into())),
                ("c".into(), CanonicalValue::String("y".into())),
                ("extra".into(), CanonicalValue::String("e2".into())),
            ],
        },
    ])
    .unwrap();

    let sc = eng.schema();
    let td = sc.type_by_name("Doc").unwrap();
    let tid = td.id;
    let fa = td.field_by_name("a").unwrap().id;
    let fb = td.field_by_name("b").unwrap().id;
    let fc = td.field_by_name("c").unwrap().id;
    let f_extra = td.field_by_name("extra").unwrap().id;
    let idx_ab_id = sc.indexes.iter().find(|i| i.name == "idx_ab").unwrap().id;
    let src = || LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false });

    let (ro, _) = eng.begin_read_pinned().unwrap();
    let collators = CollatorCache::default();
    let cache = PlanCache::new(64);

    // 1. Long `Range` bound (> 240 B) IS now indexable (sharing PlanShapeKey with short String Range),
    //    whereas uncomparable `Null` Range bound and cross-type `Range` produce distinct PlanShapeKeys!
    let long_str = "z".repeat(460);
    let range_long_lo = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::Range {
                field: fb,
                low: Some((CanonicalValue::String(long_str.clone()), true)),
                high: None,
            },
        }),
        terminal: TerminalSpec::Ids,
    });
    let range_short_lo = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::Range { field: fb, low: Some((CanonicalValue::String("a".into()), true)), high: None },
        }),
        terminal: TerminalSpec::Ids,
    });
    let range_null_lo = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::Range { field: fb, low: Some((CanonicalValue::Null, true)), high: None },
        }),
        terminal: TerminalSpec::Ids,
    });
    let range_short_hi = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::Range { field: fb, low: None, high: Some((CanonicalValue::String("z".into()), true)) },
        }),
        terminal: TerminalSpec::Ids,
    });
    let range_long_hi = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::Range { field: fb, low: None, high: Some((CanonicalValue::String(long_str), true)) },
        }),
        terminal: TerminalSpec::Ids,
    });
    let range_null_hi = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::Range { field: fb, low: None, high: Some((CanonicalValue::Null, true)) },
        }),
        terminal: TerminalSpec::Ids,
    });
    let range_cross = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::Range {
                field: fb,
                low: Some((CanonicalValue::Int(1), true)),
                high: Some((CanonicalValue::String("z".into()), true)),
            },
        }),
        terminal: TerminalSpec::Ids,
    });
    let range_same = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::Range {
                field: fb,
                low: Some((CanonicalValue::String("a".into()), true)),
                high: Some((CanonicalValue::String("z".into()), true)),
            },
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_ne!(
        PlanShapeKey::from_plan(LockScopeId::DEFAULT, 1, 0, &range_long_lo),
        PlanShapeKey::from_plan(LockScopeId::DEFAULT, 1, 0, &range_short_lo),
        "cut Range bound must keep distinct PlanShapeKey so O1CountPushdown is never mixed"
    );
    assert_ne!(
        PlanShapeKey::from_plan(LockScopeId::DEFAULT, 1, 0, &range_null_lo),
        PlanShapeKey::from_plan(LockScopeId::DEFAULT, 1, 0, &range_short_lo)
    );
    assert_ne!(
        PlanShapeKey::from_plan(LockScopeId::DEFAULT, 1, 0, &range_long_hi),
        PlanShapeKey::from_plan(LockScopeId::DEFAULT, 1, 0, &range_short_hi)
    );
    assert_ne!(
        PlanShapeKey::from_plan(LockScopeId::DEFAULT, 1, 0, &range_null_hi),
        PlanShapeKey::from_plan(LockScopeId::DEFAULT, 1, 0, &range_short_hi)
    );
    assert_ne!(
        PlanShapeKey::from_plan(LockScopeId::DEFAULT, 1, 0, &range_cross),
        PlanShapeKey::from_plan(LockScopeId::DEFAULT, 1, 0, &range_same)
    );

    let (_, hit1) = optimize_plan(&ro, &eng.dbs(), &sc, &collators, &range_null_lo, Some(&cache)).unwrap();
    assert!(!hit1);
    let (strat_short, hit2) = optimize_plan(&ro, &eng.dbs(), &sc, &collators, &range_short_lo, Some(&cache)).unwrap();
    assert!(!hit2, "uncomparable Null Range must not poison normal Range shape");
    assert!(strat_short.chosen_index.is_some());
    let (strat_long, hit3) = optimize_plan(&ro, &eng.dbs(), &sc, &collators, &range_long_lo, Some(&cache)).unwrap();
    assert!(!hit3, "cut String Range has distinct PlanShapeKey and still pushes down to chosen_index");
    assert_eq!(strat_long.chosen_index, strat_short.chosen_index);

    // 2. Compound `> 240 B` `cut` columns (`Eq(a, 300B) AND Eq(b, 300B)`) no longer overflow:
    //    both `ov_plan` and `ok_plan` bind `CompoundValueOrder(idx_ab)` and share warm `PlanCache`!
    let ov_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(src()),
                expr: FilterExpr::And(vec![
                    FilterExpr::Eq(fa, CanonicalValue::String("a".repeat(300))),
                    FilterExpr::Eq(fb, CanonicalValue::String("b".repeat(300))),
                ]),
            }),
            order: OrderSpec::Field { field: fb, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(5),
        }),
        terminal: TerminalSpec::Ids,
    });
    let ok_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(src()),
                expr: FilterExpr::And(vec![
                    FilterExpr::Eq(fa, CanonicalValue::String("x".into())),
                    FilterExpr::Eq(fb, CanonicalValue::String("b1".into())),
                ]),
            }),
            order: OrderSpec::Field { field: fb, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(5),
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_ne!(
        PlanShapeKey::from_plan(LockScopeId::DEFAULT, 1, 0, &ov_plan),
        PlanShapeKey::from_plan(LockScopeId::DEFAULT, 1, 0, &ok_plan),
        "cut Eq keeps distinct PlanShapeKey so O1CountPushdown is never mixed"
    );
    let (ov_strat, ov_hit) = optimize_plan(&ro, &eng.dbs(), &sc, &collators, &ov_plan, Some(&cache)).unwrap();
    assert!(!ov_hit);
    assert_eq!(ov_strat.order_plan, Some(OrderPlan::CompoundValueOrder(idx_ab_id)));
    let (_, ov_hit2) = optimize_plan(&ro, &eng.dbs(), &sc, &collators, &ov_plan, Some(&cache)).unwrap();
    assert!(ov_hit2);
    let (ok_strat, ok_hit) = optimize_plan(&ro, &eng.dbs(), &sc, &collators, &ok_plan, Some(&cache)).unwrap();
    assert!(!ok_hit);
    assert_eq!(ok_strat.order_plan, Some(OrderPlan::CompoundValueOrder(idx_ab_id)));

    // 3. Both `after: None` AND `after: Some(...)` on `OrderSlice(Filter(Eq(a) AND Eq(c)), Field(b))`
    //    bind `CompoundValueOrder(idx_ab)` (keyset tightening now works natively on `CompoundValueOrder`!).
    let filter_ac = || LogicalNode::Filter {
        input: Box::new(src()),
        expr: FilterExpr::And(vec![
            FilterExpr::Eq(fa, CanonicalValue::String("x".into())),
            FilterExpr::Eq(fc, CanonicalValue::String("y".into())),
        ]),
    };
    let no_after_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(filter_ac()),
            order: OrderSpec::Field { field: fb, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(5),
        }),
        terminal: TerminalSpec::Ids,
    });
    let with_after_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(filter_ac()),
            order: OrderSpec::Field { field: fb, dir: OrderDir::Asc, locale: None },
            after: Some(Cursor::Field { value: CanonicalValue::String("b1".into()), key: EntityKey(1) }),
            limit: Some(5),
        }),
        terminal: TerminalSpec::Ids,
    });
    let (s_no_after, _) = optimize_plan(&ro, &eng.dbs(), &sc, &collators, &no_after_plan, None).unwrap();
    assert_eq!(s_no_after.order_plan, Some(OrderPlan::CompoundValueOrder(idx_ab_id)));
    assert_eq!(s_no_after.chosen_index, Some(idx_ab_id));
    let (s_with_after, _) = optimize_plan(&ro, &eng.dbs(), &sc, &collators, &with_after_plan, None).unwrap();
    assert_eq!(s_with_after.order_plan, Some(OrderPlan::CompoundValueOrder(idx_ab_id)));
    assert_eq!(s_with_after.chosen_index, Some(idx_ab_id));
    drop(ro);

    let qe_warm = QueryEngine::default();
    let warm_ok = qe_warm.execute(&eng, &ok_plan, ExecBudgets::default()).unwrap();
    assert_eq!(warm_ok.explain.order_pushdown.as_deref(), Some("idx_ab"));
    let warm_ov = qe_warm.execute(&eng, &ov_plan, ExecBudgets::default()).unwrap();
    assert!(!warm_ov.explain.plan_cache_hit);
    assert_eq!(warm_ov.explain.order_pushdown.as_deref(), Some("idx_ab"));
    let warm_ov2 = qe_warm.execute(&eng, &ov_plan, ExecBudgets::default()).unwrap();
    assert!(warm_ov2.explain.plan_cache_hit, "second cut-Eq execution must hit warm cache");

    // HIGH-1 regression: `FilterShape::StartsWith` must include `is_cut` (> 240 B) so a cut
    // `StartsWith` + `Cursor::Offset(1)` (`OrderPlan::FullSort`) never poisons a <= 240 B
    // `StartsWith` + `Cursor::Offset(1)` (`OrderPlan::CompoundValueOrder`), and vice versa!
    let mk_sw_offset = |prefix: String| {
        LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(LogicalNode::Filter {
                    input: Box::new(src()),
                    expr: FilterExpr::StartsWith(fb, prefix),
                }),
                order: OrderSpec::Field { field: fb, dir: OrderDir::Asc, locale: None },
                after: Some(Cursor::Offset(1)),
                limit: Some(2),
            }),
            terminal: TerminalSpec::Ids,
        })
    };
    let sw_241 = mk_sw_offset("b".repeat(241));
    let sw_240 = mk_sw_offset("b".repeat(240));
    assert_ne!(
        PlanShapeKey::from_plan(LockScopeId::DEFAULT, 1, 0, &sw_241),
        PlanShapeKey::from_plan(LockScopeId::DEFAULT, 1, 0, &sw_240),
        "StartsWith 240 B vs 241 B must produce distinct PlanShapeKeys"
    );
    let qe_sw1 = QueryEngine::default();
    let out_sw_cut = qe_sw1.execute(&eng, &sw_241, ExecBudgets::default()).unwrap();
    assert_eq!(out_sw_cut.explain.order_pushdown, None);
    let out_sw_short = qe_sw1.execute(&eng, &sw_240, ExecBudgets::default()).unwrap();
    assert!(!out_sw_short.explain.plan_cache_hit);
    assert_eq!(out_sw_short.explain.order_pushdown.as_deref(), Some("idx_b"));

    let qe_sw2 = QueryEngine::default();
    let out_sw_short_first = qe_sw2.execute(&eng, &sw_240, ExecBudgets::default()).unwrap();
    assert_eq!(out_sw_short_first.explain.order_pushdown.as_deref(), Some("idx_b"));
    let out_sw_cut_second = qe_sw2.execute(&eng, &sw_241, ExecBudgets::default()).unwrap();
    assert!(!out_sw_cut_second.explain.plan_cache_hit);
    assert_eq!(out_sw_cut_second.explain.order_pushdown, None);

    // Multi-conjunct Path B (`try_pushdown_conjunct`) one-hot `Null` and cross-type `Range` bounds on `fb`
    // (combined with `Eq(fc, "y")` when a `b = Null, c = "y"` row exists) must fold to empty `Ids`:
    eng.execute_batch(&[WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some("doc-null-b".into()),
        fields: vec![
            ("a".into(), CanonicalValue::String("x".into())),
            ("b".into(), CanonicalValue::Null),
            ("c".into(), CanonicalValue::String("y".into())),
        ],
    }])
    .unwrap();
    let qe_mc = QueryEngine::default();
    for bad_range in [
        FilterExpr::Range { field: fb, low: Some((CanonicalValue::Null, true)), high: None },
        FilterExpr::Range { field: fb, low: None, high: Some((CanonicalValue::Null, true)) },
        FilterExpr::Range {
            field: fb,
            low: Some((CanonicalValue::Int(1), true)),
            high: Some((CanonicalValue::String("z".into()), true)),
        },
    ] {
        let p_mc = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(src()),
                expr: FilterExpr::And(vec![FilterExpr::Eq(fc, CanonicalValue::String("y".into())), bad_range]),
            }),
            terminal: TerminalSpec::Ids,
        });
        assert_eq!(qe_mc.execute(&eng, &p_mc, ExecBudgets::default()).unwrap().result, QueryResult::Ids(vec![]));
    }

    // HIGH-2 coverage:
    // (a) Full-arity `const_order_val` keyset pagination (`Eq(a) AND Eq(b)` + `OrderSlice(b)` + `afterCursor`)
    //     across non-cut and `cut` (> 240 B) values on both `Ids` (`CompoundValueOrder`) and `CoveringRows`,
    //     matching `ForceUnoptimizedScan` across `<`, `==`, `>`, `EntityKey(0)`, and `EntityKey(u64::MAX)`!
    // (b) Compound `(a, b)` where `a` is `> 240 B` `cut` (`Eq(a, long_a1) AND Range(b > "b0")`, plus
    //     `Eq(a, long_a1) ORDER BY b` paginated with `afterCursor`) when sibling `long_a2` shares the 240 B prefix!
    let long_a1 = format!("{}1", "A".repeat(250));
    let long_a2 = format!("{}2", "A".repeat(250));
    let long_b1 = format!("{}1", "B".repeat(250));
    eng.execute_batch(&[
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("ca-1".into()),
            fields: vec![
                ("a".into(), CanonicalValue::String(long_a1.clone())),
                ("b".into(), CanonicalValue::String("m1".into())),
            ],
        },
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("ca-2".into()),
            fields: vec![
                ("a".into(), CanonicalValue::String(long_a2)),
                ("b".into(), CanonicalValue::String("m0".into())),
            ],
        },
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("ca-3".into()),
            fields: vec![
                ("a".into(), CanonicalValue::String(long_a1.clone())),
                ("b".into(), CanonicalValue::String(long_b1.clone())),
            ],
        },
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("ca-4".into()),
            fields: vec![
                ("a".into(), CanonicalValue::String(long_a1.clone())),
                ("b".into(), CanonicalValue::String(long_b1.clone())),
            ],
        },
    ])
    .unwrap();
    let k_ca1 = eng.get_row("ca-1").unwrap().unwrap().key;
    let k_ca3 = eng.get_row("ca-3").unwrap().unwrap().key;
    let mut cov_ab_fm = FieldMask::empty();
    cov_ab_fm.insert(fa);
    cov_ab_fm.insert(fb);
    let qe = QueryEngine::default();

    // Compound `(long_a1, b)` range filter + ordered keyset pagination (Ids & CoveringRows):
    let comp_cut_range = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::And(vec![
                FilterExpr::Eq(fa, CanonicalValue::String(long_a1.clone())),
                FilterExpr::Range { field: fb, low: Some((CanonicalValue::String("m0".into()), false)), high: None },
            ]),
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(
        qe.execute(&eng, &comp_cut_range, ExecBudgets::default()).unwrap().result,
        qe.execute_with_mode(&eng, &comp_cut_range, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
            .unwrap()
            .result
    );

    for dir in [OrderDir::Asc, OrderDir::Desc] {
        for after_cur in [
            None,
            Some(Cursor::Field { value: CanonicalValue::String("m1".into()), key: k_ca1 }),
            Some(Cursor::Field { value: CanonicalValue::String(long_b1.clone()), key: k_ca3 }),
        ] {
            let p_ord = LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::OrderSlice {
                    input: Box::new(LogicalNode::Filter {
                        input: Box::new(src()),
                        expr: FilterExpr::Eq(fa, CanonicalValue::String(long_a1.clone())),
                    }),
                    order: OrderSpec::Field { field: fb, dir, locale: None },
                    after: after_cur,
                    limit: Some(2),
                }),
                terminal: TerminalSpec::Ids,
            });
            assert_eq!(
                qe.execute(&eng, &p_ord, ExecBudgets::default()).unwrap().result,
                qe.execute_with_mode(&eng, &p_ord, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
                    .unwrap()
                    .result
            );
        }

        // Full-arity `const_order_val` keyset probes across non-cut (`("x", "b1")`) and cut (`(long_a1, long_b1)`):
        for (eq_a, eq_b) in [("x", "b1"), (long_a1.as_str(), long_b1.as_str())] {
            for cur in [
                Cursor::Field { value: CanonicalValue::String("a".into()), key: k_ca1 },
                Cursor::Field { value: CanonicalValue::String(eq_b.into()), key: EntityKey(0) },
                Cursor::Field { value: CanonicalValue::String(eq_b.into()), key: k_ca3 },
                Cursor::Field { value: CanonicalValue::String(eq_b.into()), key: EntityKey(u64::MAX) },
                Cursor::Field { value: CanonicalValue::String("zzz".into()), key: k_ca1 },
            ] {
                for term in [
                    TerminalSpec::Ids,
                    TerminalSpec::Rows { fields: Some(cov_ab_fm.clone()), preview_fields: Default::default() },
                ] {
                    let p_const = LogicalPlan::new(LogicalNode::Terminal {
                        input: Box::new(LogicalNode::OrderSlice {
                            input: Box::new(LogicalNode::Filter {
                                input: Box::new(src()),
                                expr: FilterExpr::And(vec![
                                    FilterExpr::Eq(fa, CanonicalValue::String(eq_a.into())),
                                    FilterExpr::Eq(fb, CanonicalValue::String(eq_b.into())),
                                ]),
                            }),
                            order: OrderSpec::Field { field: fb, dir, locale: None },
                            after: Some(cur.clone()),
                            limit: Some(2),
                        }),
                        terminal: term,
                    });
                    assert_eq!(
                        qe.execute(&eng, &p_const, ExecBudgets::default()).unwrap().result,
                        qe.execute_with_mode(&eng, &p_const, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
                            .unwrap()
                            .result,
                        "const_order_val mismatch for dir={dir:?} eq=({eq_a}, {eq_b}) cur={cur:?}"
                    );
                }
            }
        }
    }

    // 4. Covering rows with `cached_strategy.order_plan` (`ValueIndexScan` and `CompoundValueOrder`)
    //    hit CoveringRows, while non-covered `f_extra` falls back cleanly before opening the sub-DB.
    let qe = QueryEngine::default();
    let mut cov_fm = FieldMask::empty();
    cov_fm.insert(fb);
    let cov_val_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(src()),
            order: OrderSpec::Field { field: fb, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(2),
        }),
        terminal: TerminalSpec::Rows { fields: Some(cov_fm), preview_fields: Default::default() },
    });
    let cov_val_ans = qe.execute(&eng, &cov_val_plan, ExecBudgets::default()).unwrap();
    assert!(cov_val_ans.explain.pushed_filters.iter().any(|s| s == "CoveringRows"));

    let mut ab_fm = FieldMask::empty();
    ab_fm.insert(fa);
    ab_fm.insert(fb);
    let cov_comp_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(src()),
                expr: FilterExpr::Eq(fa, CanonicalValue::String("x".into())),
            }),
            order: OrderSpec::Field { field: fb, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(2),
        }),
        terminal: TerminalSpec::Rows { fields: Some(ab_fm), preview_fields: Default::default() },
    });
    let cov_comp_ans = qe.execute(&eng, &cov_comp_plan, ExecBudgets::default()).unwrap();
    assert!(cov_comp_ans.explain.pushed_filters.iter().any(|s| s == "CoveringRows"));

    let mut noncov_fm = FieldMask::empty();
    noncov_fm.insert(f_extra);
    let noncov_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(src()),
            order: OrderSpec::Field { field: fb, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(2),
        }),
        terminal: TerminalSpec::Rows { fields: Some(noncov_fm), preview_fields: Default::default() },
    });
    let noncov_ans = qe.execute(&eng, &noncov_plan, ExecBudgets::default()).unwrap();
    assert!(!noncov_ans.explain.pushed_filters.iter().any(|s| s == "CoveringRows"));
}

#[test]
fn link_pushdown_filters_trashed_peers_before_checking_range_bounds() {
    use elmdb_engine::{RawField, RawFieldKind, RawRelation, RawSchema};
    use elmdb_sim::{SimClock, SimKvStore};
    use elmdb_wire::{EntityTarget, WireOp};

    let eng = Engine::open(SimKvStore::default(), SimClock::new(1)).unwrap();
    let mut raw = RawSchema::default();
    raw.types
        .entry("Node".into())
        .or_default()
        .fields
        .insert("n".into(), RawField { kind: RawFieldKind::Integer, optional: false, nullable: false });
    raw.relations.insert("LINK".into(), RawRelation::default());
    let (schema, _) = eng.set_schema(&raw).unwrap();
    let node = |id: &str| WireOp::Create {
        type_name: "Node".into(),
        external_id: Some(id.into()),
        fields: vec![("n".into(), CanonicalValue::Int(7))],
    };
    let link = |id: &str| WireOp::Link {
        source: EntityTarget::ExternalId(id.into()),
        target: EntityTarget::ExternalId("target".into()),
        rel_kind: "LINK".into(),
        weight: None,
        info: None,
    };
    eng.execute_batch(&[
        node("target"),
        node("live"),
        node("trashed"),
        link("live"),
        link("trashed"),
        WireOp::Trash { target: EntityTarget::ExternalId("trashed".into()) },
    ])
    .unwrap();

    let ty = schema.type_by_name("Node").unwrap();
    let field = ty.field_by_name("n").unwrap().id;
    let target = eng.get_row("target").unwrap().unwrap().key;
    let live = eng.get_row("live").unwrap().unwrap().key;
    let qe = QueryEngine::default();
    for (inclusive, expected) in [(true, vec![live]), (false, vec![])] {
        let plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ty.id, include_trashed: false })),
                expr: FilterExpr::And(vec![
                    FilterExpr::HasLink { rel_kinds: vec![], dir: EdgeDir::Out, target: Some(target) },
                    FilterExpr::Range { field, low: Some((CanonicalValue::Int(7), inclusive)), high: None },
                ]),
            }),
            terminal: TerminalSpec::Ids,
        });
        let output = qe.execute(&eng, &plan, ExecBudgets::default()).unwrap();
        assert!(output.explain.pushed_filters.iter().any(|name| name == "HasLinkDriveFromTarget"));
        assert_eq!(output.result, QueryResult::Ids(expected));
    }

    // Once both incoming peers are hidden, cancel from the first point read.
    // The next adjacency entry must poll before reading the second peer.
    eng.execute_batch(&[WireOp::Trash { target: EntityTarget::ExternalId("live".into()) }]).unwrap();
    struct CancelOnPeer<'a> {
        root: EntityKey,
        cancel: &'a AtomicBool,
        peer_reads: usize,
        adjacency_reads: usize,
    }
    impl QueryReadRecorder for CancelOnPeer<'_> {
        fn record_edge_adj(&mut self, key: EntityKey, _: &[RelKindId], dir: EdgeDir) {
            assert_eq!((key, dir), (self.root, EdgeDir::In));
            self.adjacency_reads += 1;
        }
        fn record_point_entity(&mut self, key: EntityKey, _: &FieldMask) {
            if key != self.root {
                self.peer_reads += 1;
                self.cancel.store(true, AtomicOrd::Relaxed);
            }
        }
    }
    let plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![target]))),
            expr: FilterExpr::HasLink { rel_kinds: vec![], dir: EdgeDir::In, target: None },
        }),
        terminal: TerminalSpec::Exists,
    });
    assert_eq!(qe.execute(&eng, &plan, ExecBudgets::default()).unwrap().result, QueryResult::Exists(false));
    let cancel = AtomicBool::new(false);
    let mut rec = CancelOnPeer { root: target, cancel: &cancel, peer_reads: 0, adjacency_reads: 0 };
    let budgets = ExecBudgets { cancel: Some(&cancel), ..Default::default() };
    assert_eq!(qe.execute_tracked(&eng, &plan, budgets, &mut rec).unwrap_err().code, ErrorCode::Cancelled);
    assert_eq!((rec.adjacency_reads, rec.peer_reads), (1, 1));
}

#[test]
fn jaccard_cardinality_hint_and_exec_jaccard_and_csr_post_collect_budget() {
    use elmdb_engine::{RawEndpoint, RawField, RawFieldKind, RawRelation, RawSchema, RawType};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_storage::{KvMut, KvWrite};
    use elmdb_wire::{EntityTarget, WireOp};

    let mut fields = BTreeMap::new();
    fields.insert("grp".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    let mut types = BTreeMap::new();
    types.insert("N".into(), RawType { fields, ..Default::default() });
    let ep = vec![RawEndpoint { source: "N".into(), target: "N".into() }];
    let mut relations = BTreeMap::new();
    relations.insert(
        "r11".into(),
        RawRelation { endpoints: ep.clone(), cardinality: Cardinality::OneToOne, ..Default::default() },
    );
    relations.insert(
        "r1m".into(),
        RawRelation { endpoints: ep.clone(), cardinality: Cardinality::OneToMany, ..Default::default() },
    );
    relations.insert(
        "rm1".into(),
        RawRelation { endpoints: ep.clone(), cardinality: Cardinality::ManyToOne, ..Default::default() },
    );
    relations.insert(
        "rmm".into(),
        RawRelation { endpoints: ep, cardinality: Cardinality::ManyToMany, ..Default::default() },
    );

    let eng = Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::new(1_000)).unwrap();
    eng.set_schema(&RawSchema { types, relations }).unwrap();
    let sc = eng.schema();
    let r11 = sc.relation_by_name("r11").unwrap().id;
    let r1m = sc.relation_by_name("r1m").unwrap().id;
    let rm1 = sc.relation_by_name("rm1").unwrap().id;
    let rmm = sc.relation_by_name("rmm").unwrap().id;

    // Exhaustive check of `jaccard_cardinality_hint` across all cardinalities, directions, and arities.
    assert_eq!(jaccard_cardinality_hint(&sc, &[r11], EdgeDir::Out), JaccardCardinalityHint::AlwaysEmpty);
    assert_eq!(jaccard_cardinality_hint(&sc, &[r11], EdgeDir::In), JaccardCardinalityHint::AlwaysEmpty);
    assert_eq!(jaccard_cardinality_hint(&sc, &[r11], EdgeDir::Both), JaccardCardinalityHint::General);
    assert_eq!(jaccard_cardinality_hint(&sc, &[r1m], EdgeDir::Out), JaccardCardinalityHint::AlwaysEmpty);
    assert_eq!(jaccard_cardinality_hint(&sc, &[r1m], EdgeDir::In), JaccardCardinalityHint::SinglePeerUnique);
    assert_eq!(jaccard_cardinality_hint(&sc, &[r1m], EdgeDir::Both), JaccardCardinalityHint::General);
    assert_eq!(jaccard_cardinality_hint(&sc, &[rm1], EdgeDir::Out), JaccardCardinalityHint::SinglePeerUnique);
    assert_eq!(jaccard_cardinality_hint(&sc, &[rm1], EdgeDir::In), JaccardCardinalityHint::AlwaysEmpty);
    assert_eq!(jaccard_cardinality_hint(&sc, &[rm1], EdgeDir::Both), JaccardCardinalityHint::General);
    assert_eq!(jaccard_cardinality_hint(&sc, &[rmm], EdgeDir::Out), JaccardCardinalityHint::General);
    assert_eq!(jaccard_cardinality_hint(&sc, &[rmm], EdgeDir::In), JaccardCardinalityHint::General);
    assert_eq!(jaccard_cardinality_hint(&sc, &[], EdgeDir::Out), JaccardCardinalityHint::General);
    assert_eq!(jaccard_cardinality_hint(&sc, &[r11, rm1], EdgeDir::Out), JaccardCardinalityHint::General);
    assert_eq!(jaccard_cardinality_hint(&sc, &[RelKindId(999)], EdgeDir::Out), JaccardCardinalityHint::General);

    // End-to-end Jaccard on AlwaysEmpty, SinglePeerUnique (Out/In), and ManyToMany with parallel edges!
    let mut ops = Vec::new();
    for name in ["a", "b", "c", "d"] {
        ops.push(WireOp::Create {
            type_name: "N".into(),
            external_id: Some(name.into()),
            fields: vec![("grp".into(), CanonicalValue::String("g".into()))],
        });
    }
    let mk_link = |kind: &str, s: &str, d: &str| WireOp::Link {
        rel_kind: kind.into(),
        source: EntityTarget::ExternalId(s.into()),
        target: EntityTarget::ExternalId(d.into()),
        weight: None,
        info: None,
    };
    ops.push(mk_link("r11", "a", "c"));
    ops.push(mk_link("rm1", "a", "c"));
    ops.push(mk_link("rm1", "b", "c"));
    ops.push(mk_link("r1m", "c", "a"));
    ops.push(mk_link("r1m", "c", "b"));
    ops.push(mk_link("rmm", "a", "c"));
    ops.push(mk_link("rmm", "b", "c"));
    ops.push(mk_link("rmm", "b", "d"));
    ops.push(mk_link("rmm", "b", "c"));
    eng.execute_batch(&ops).unwrap();

    let (ro, _) = eng.begin_read_pinned().unwrap();
    let dbs = eng.dbs();
    let ka = elmdb_engine::lookup_ext_id_in_txn(&ro, &dbs, "a").unwrap().unwrap();
    let kb = elmdb_engine::lookup_ext_id_in_txn(&ro, &dbs, "b").unwrap().unwrap();
    let kc = elmdb_engine::lookup_ext_id_in_txn(&ro, &dbs, "c").unwrap().unwrap();
    drop(ro);

    let tid = sc.type_by_name("N").unwrap().id;
    let f_grp = sc.type_by_name("N").unwrap().field_by_name("grp").unwrap().id;
    let qe = QueryEngine::default();
    let src = || LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false });

    // AlwaysEmpty cases match ForceUnoptimizedScan and return empty; verify Optimized performs
    // 0 adj reads while ForceUnoptimizedScan genuinely runs the General path (`> 0` adj reads)!
    struct AdjCountRecorder(usize);
    impl QueryReadRecorder for AdjCountRecorder {
        fn record_edge_adj(&mut self, _: EntityKey, _: &[RelKindId], _: EdgeDir) {
            self.0 += 1;
        }
    }
    let (ro_chk, sc_chk) = eng.begin_read_pinned().unwrap();
    for (rk, dir, seed) in [(r11, EdgeDir::Out, ka), (r1m, EdgeDir::Out, kc), (rm1, EdgeDir::In, kc)] {
        let plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
            input: Box::new(src()),
            spec: GraphAnalyzeSpec::Jaccard { rel_kinds: vec![rk], dir, seed, top_k: 5 },
        });
        let mut rec_opt = AdjCountRecorder(0);
        let opt = qe.execute_in_txn(&eng, &ro_chk, &sc_chk, &plan, ExecBudgets::default(), &mut rec_opt).unwrap();
        let mut rec_raw = AdjCountRecorder(0);
        let raw = qe
            .execute_in_txn_with_mode(
                &eng,
                &ro_chk,
                &sc_chk,
                &plan,
                ExecBudgets::default(),
                &mut rec_raw,
                ExecMode::ForceUnoptimizedScan,
            )
            .unwrap();
        assert_eq!(opt.result, raw.result);
        assert_eq!(opt.result, QueryResult::Hits(vec![]));
        assert_eq!(rec_opt.0, 0, "Optimized AlwaysEmpty must record 0 adj reads");
        assert!(rec_raw.0 > 0, "ForceUnoptimizedScan must bypass AlwaysEmpty and scan adj");
    }
    drop(ro_chk);

    for (rk, dir, expected_score) in [(rm1, EdgeDir::Out, 1.0), (r1m, EdgeDir::In, 1.0), (rmm, EdgeDir::Out, 0.5)] {
        let plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
            input: Box::new(src()),
            spec: GraphAnalyzeSpec::Jaccard { rel_kinds: vec![rk], dir, seed: ka, top_k: 5 },
        });
        let opt = qe.execute(&eng, &plan, ExecBudgets::default()).unwrap();
        let raw = qe.execute_with_mode(&eng, &plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
        assert_eq!(opt.result, raw.result);
        let QueryResult::Hits(hits) = opt.result else { panic!("expected Hits") };
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].key, kb);
        assert!((hits[0].score - expected_score).abs() < 1e-12);
    }

    // `get_or_build_csr` general input path (`Filter(Source(Type))` -> WeakComponents):
    // 1. First run caches under `CsrSourceKey::Nodes`; second run hits `CsrCache::get_by_nodes` with zero clone.
    let filtered_csr_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::Eq(f_grp, CanonicalValue::String("g".into())),
        }),
        spec: GraphAnalyzeSpec::WeakComponents { rel_kinds: vec![rm1] },
    });
    let full_res = qe.execute(&eng, &filtered_csr_plan, ExecBudgets::default()).unwrap();
    assert!(matches!(full_res.result, QueryResult::GraphGroups(_)));
    let hit_res = qe.execute(&eng, &filtered_csr_plan, ExecBudgets::default()).unwrap();
    assert!(hit_res.explain.pushed_filters.iter().any(|s| s == "CsrCacheHit"));

    // 2. Exact budget (`32 collect + 60 CSR + 48 work = 140 B`) succeeds (`139 B` fails),
    //    while `max_heap_bytes = 80` (`remaining = 48 < 56`) fails inside `CsrGraph::build_tracked` on both paths.
    qe.clear_cache();
    let tight_ok = ExecBudgets { max_heap_bytes: 140, ..ExecBudgets::default() };
    assert!(qe.execute(&eng, &filtered_csr_plan, tight_ok).is_ok());
    qe.clear_cache();
    let tight_under = ExecBudgets { max_heap_bytes: 139, ..ExecBudgets::default() };
    assert_eq!(qe.execute(&eng, &filtered_csr_plan, tight_under).unwrap_err().code, ErrorCode::ResourceLimit);

    qe.clear_cache();
    let tight = ExecBudgets { max_heap_bytes: 80, ..ExecBudgets::default() };
    let cached_err = qe.execute(&eng, &filtered_csr_plan, tight).unwrap_err();
    assert_eq!(cached_err.code, ErrorCode::ResourceLimit);
    assert!(
        cached_err.message.contains("graph projection"),
        "general CSR cached path must fail inside CsrGraph::build_tracked before allocating full CSR, got: {}",
        cached_err.message
    );
    let uncached_err =
        qe.execute_with_mode(&eng, &filtered_csr_plan, tight, ExecMode::ForceUnoptimizedScan).unwrap_err();
    assert_eq!(uncached_err.code, ErrorCode::ResourceLimit);
    assert!(
        uncached_err.message.contains("graph projection"),
        "general CSR uncached path must fail inside CsrGraph::build_tracked before allocating full CSR, got: {}",
        uncached_err.message
    );

    // 3. Monotonic retry-uncached when `!include_trashed` filters out trashed keys:
    //    Create 9 trashed entities (`t0..t8`) plus 3 live (`a, b, c`) = 12 existing keys in `LiteralKeys`,
    //    and 55 extra `rmm` edges `a -> b` (58 live edges total: `approx_bytes = 3*12 + 58*4 = 268 B`,
    //    `heap_bytes = 3*8 + 4*4 + 58*4 = 272 B`, `work = 3*12 = 36 B`).
    //    `LiteralKeys` charges `12*16 = 192 B` + `collect_all_keys` `12*8 = 96 B` = `288 B`;
    //    `key_bytes = 12*8 + 1*2 = 98 B`, `12*12 = 144 B` -> cache-key threshold `remaining >= 242 B`.
    let mut trash_ops = Vec::new();
    for i in 0..9 {
        trash_ops.push(WireOp::Create { type_name: "N".into(), external_id: Some(format!("t{i}")), fields: vec![] });
        trash_ops.push(WireOp::Trash { target: EntityTarget::ExternalId(format!("t{i}")) });
    }
    for _ in 0..55 {
        trash_ops.push(mk_link("rmm", "a", "b"));
    }
    eng.execute_batch(&trash_ops).unwrap();
    let (ro_lit, _) = eng.begin_read_pinned().unwrap();
    let mut lit_keys = vec![ka, kb, kc];
    for i in 0..9 {
        lit_keys.push(elmdb_engine::lookup_ext_id_in_txn(&ro_lit, &eng.dbs(), &format!("t{i}")).unwrap().unwrap());
    }
    drop(ro_lit);
    let cliff_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(lit_keys.clone()))),
        spec: GraphAnalyzeSpec::WeakComponents { rel_kinds: vec![rmm] },
    });
    // At `max_heap_bytes = 600` (`remaining = 312 >= 242`): `cache_key = Some(...)` -> `build_max_heap = 214 < 268`
    // fails, then uncached retry with `retry_opts.max_heap_bytes = 312 >= 268` SUCCEEDS (`288 + 272 + 36 = 596 <= 600`)!
    qe.clear_cache();
    assert!(qe.execute(&eng, &cliff_plan, ExecBudgets { max_heap_bytes: 600, ..ExecBudgets::default() }).is_ok());
    // At `max_heap_bytes = 530` (`remaining = 242 >= 242`, initial `opts.max_heap_bytes = 530 >= 268`):
    // `cache_key = Some(...)` -> first build fails (`144 < 268`), retry MUST use `remaining = 242 < 268` and fail
    // INSIDE `CsrGraph::build_tracked` ("graph projection") before allocating full CSR (kills deleting `max_heap_bytes`)!
    qe.clear_cache();
    let retry_err =
        qe.execute(&eng, &cliff_plan, ExecBudgets { max_heap_bytes: 530, ..ExecBudgets::default() }).unwrap_err();
    assert_eq!(retry_err.code, ErrorCode::ResourceLimit);
    assert!(
        retry_err.message.contains("graph projection"),
        "retry must fail inside CsrGraph::build_tracked, got: {}",
        retry_err.message
    );

    // Non-ResourceLimit error inside `build_tracked_csr` must NOT retry (kills `e.code == ResourceLimit -> true`).
    let store_corrupt = SimKvStore::new(SimKvConfig::default());
    let eng_c = Engine::open(store_corrupt.clone(), SimClock::new(1_000)).unwrap();
    let mut s_c = RawSchema::default();
    s_c.types.insert("N".into(), RawType::default());
    eng_c.set_schema(&s_c).unwrap();
    eng_c
        .execute_batch(&[WireOp::Create { type_name: "N".into(), external_id: Some("bad".into()), fields: vec![] }])
        .unwrap();
    let k_bad = eng_c.get_row("bad").unwrap().unwrap().key;
    {
        let mut w = eng_c.store().begin_write().unwrap();
        w.put(eng_c.dbs().entities, &k_bad.to_ne_bytes(), &[0xFF]).unwrap();
        w.commit().unwrap();
    }
    struct EntCountRec(usize);
    impl QueryReadRecorder for EntCountRec {
        fn record_point_entity(&mut self, _: EntityKey, _: &FieldMask) {
            self.0 += 1;
        }
    }
    let corrupt_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![k_bad]))),
        spec: GraphAnalyzeSpec::WeakComponents { rel_kinds: vec![] },
    });
    let (ro_c, sc_c) = eng_c.begin_read_pinned().unwrap();
    let mut rec_c = EntCountRec(0);
    let qe_c = QueryEngine::default();
    assert_eq!(
        qe_c.execute_in_txn(&eng_c, &ro_c, &sc_c, &corrupt_plan, ExecBudgets::default(), &mut rec_c).unwrap_err().code,
        ErrorCode::Corrupted
    );
    // 1 call in `eval_source(LiteralKeys)` + 1 call in `build_tracked_csr` == 2 (would be 3 if retried!).
    assert_eq!(rec_c.0, 2, "non-ResourceLimit error in build_tracked_csr must not retry");
}

#[test]
fn zero_copy_predicate_single_scan_and_all_value_variants() {
    use elmdb_engine::{RawField, RawFieldKind, RawSchema, RawType};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_wire::WireOp;

    let mut fields = BTreeMap::new();
    fields.insert("s".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    fields.insert("n".into(), RawField { kind: RawFieldKind::Number, optional: true, nullable: true });
    fields.insert("i".into(), RawField { kind: RawFieldKind::Int64, optional: true, nullable: true });
    fields.insert("b".into(), RawField { kind: RawFieldKind::Boolean, optional: true, nullable: true });
    fields.insert("ts".into(), RawField { kind: RawFieldKind::Timestamp, optional: true, nullable: true });
    fields.insert("raw".into(), RawField { kind: RawFieldKind::Bytes, optional: true, nullable: true });
    fields.insert(
        "tags".into(),
        RawField { kind: RawFieldKind::List { of: Box::new(RawFieldKind::String) }, optional: true, nullable: true },
    );
    fields.insert("zstd_s".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    fields.insert("blob_s".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });

    let mut types = BTreeMap::new();
    types.insert("Item".into(), RawType { fields, ..Default::default() });
    let raw = RawSchema { types, relations: BTreeMap::new() };

    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::new(10_000);
    let eng = Engine::open(store, clock).unwrap();
    eng.set_schema(&raw).unwrap();
    let sc = eng.schema();
    let td = sc.type_by_name("Item").unwrap();
    let tid = td.id;
    let f_s = td.field_by_name("s").unwrap().id;
    let f_n = td.field_by_name("n").unwrap().id;
    let f_i = td.field_by_name("i").unwrap().id;
    let f_b = td.field_by_name("b").unwrap().id;
    let f_ts = td.field_by_name("ts").unwrap().id;
    let f_raw = td.field_by_name("raw").unwrap().id;
    let f_tags = td.field_by_name("tags").unwrap().id;
    let f_zstd = td.field_by_name("zstd_s").unwrap().id;
    let f_blob = td.field_by_name("blob_s").unwrap().id;

    let zstd_payload = "needle-zstd-".repeat(40);
    let blob_payload = "needle-blob-".repeat(450);
    let ops = vec![
        WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("e1".into()),
            fields: vec![
                ("s".into(), CanonicalValue::String("alpha-one".into())),
                ("n".into(), CanonicalValue::float(0.0).unwrap()),
                ("i".into(), CanonicalValue::Int(10)),
                ("b".into(), CanonicalValue::Bool(true)),
                ("ts".into(), CanonicalValue::Timestamp { ms: 5_000, ns: 100 }),
                ("raw".into(), CanonicalValue::Bytes(vec![1, 2, 3])),
                ("tags".into(), CanonicalValue::Array(vec![CanonicalValue::String("RustLang".into())])),
                ("zstd_s".into(), CanonicalValue::String(zstd_payload.clone())),
                ("blob_s".into(), CanonicalValue::String(blob_payload.clone())),
            ],
        },
        WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("e2".into()),
            fields: vec![
                ("s".into(), CanonicalValue::String("beta-two".into())),
                ("n".into(), CanonicalValue::float(25.5).unwrap()),
                ("i".into(), CanonicalValue::Int((1i64 << 53) + 1)),
                ("b".into(), CanonicalValue::Bool(false)),
                ("ts".into(), CanonicalValue::Timestamp { ms: 9_000, ns: 0 }),
                ("raw".into(), CanonicalValue::Bytes(vec![9, 8])),
                ("tags".into(), CanonicalValue::Array(vec![CanonicalValue::String("Other".into())])),
            ],
        },
        WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("e3".into()),
            fields: vec![("s".into(), CanonicalValue::Null), ("i".into(), CanonicalValue::Int(-(1i64 << 53)))],
        },
    ];
    eng.execute_batch(&ops).unwrap();
    let (ro, _) = eng.begin_read_pinned().unwrap();
    let dbs = eng.dbs();
    let k1 = elmdb_engine::lookup_ext_id_in_txn(&ro, &dbs, "e1").unwrap().unwrap();
    let k2 = elmdb_engine::lookup_ext_id_in_txn(&ro, &dbs, "e2").unwrap().unwrap();
    let k3 = elmdb_engine::lookup_ext_id_in_txn(&ro, &dbs, "e3").unwrap().unwrap();
    drop(ro);

    let qe = QueryEngine::default();
    let src = || LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false });

    // Multi-conjunct AND across 10 predicates must parse `PackedRowRef` ONCE per row (`rows_scanned == 3`)!
    let multi_and = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::And(vec![
                FilterExpr::StartsWith(f_s, "alpha".into()),
                FilterExpr::Eq(f_n, CanonicalValue::Int(0)),
                FilterExpr::Range {
                    field: f_i,
                    low: Some((CanonicalValue::float(9.5).unwrap(), true)),
                    high: Some((CanonicalValue::float(10.5).unwrap(), false)),
                },
                FilterExpr::Eq(f_b, CanonicalValue::Bool(true)),
                FilterExpr::Range {
                    field: f_ts,
                    low: Some((CanonicalValue::Timestamp { ms: 5_000, ns: 50 }, true)),
                    high: Some((CanonicalValue::Timestamp { ms: 5_000, ns: 200 }, true)),
                },
                FilterExpr::Eq(f_raw, CanonicalValue::Bytes(vec![1, 2, 3])),
                FilterExpr::Contains(f_tags, "rust".into()),
                FilterExpr::Regex(f_zstd, "needle-zstd".into()),
                FilterExpr::Contains(f_blob, "needle-blob".into()),
                FilterExpr::IsPresent(f_s),
            ]),
        }),
        terminal: TerminalSpec::Ids,
    });
    let out = qe.execute(&eng, &multi_and, ExecBudgets::default()).unwrap();
    assert_eq!(out.result, QueryResult::Ids(vec![k1]));
    assert_eq!(out.explain.rows_scanned, 3, "multi-conjunct And must scan each candidate row once");

    // Exact > 2^53 Int vs Float comparison via zero-copy ValueRef: `(1 << 53) + 1 > (1 << 53) as f64`.
    let p53_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::Range {
                field: f_i,
                low: Some((CanonicalValue::float((1i64 << 53) as f64).unwrap(), false)),
                high: None,
            },
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(qe.execute(&eng, &p53_plan, ExecBudgets::default()).unwrap().result, QueryResult::Ids(vec![k2]));

    // IsNull matches explicit Null (e3) and absent fields; Ne matches non-equal rows.
    let null_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter { input: Box::new(src()), expr: FilterExpr::IsNull(f_s) }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(qe.execute(&eng, &null_plan, ExecBudgets::default()).unwrap().result, QueryResult::Ids(vec![k3]));

    // Sum & RecencyDecay zero-copy paths.
    let sum_plan = LogicalPlan::new(LogicalNode::Terminal { input: Box::new(src()), terminal: TerminalSpec::Sum(f_n) });
    assert_eq!(qe.execute(&eng, &sum_plan, ExecBudgets::default()).unwrap().result, QueryResult::Sum(25.5));

    let decay_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(src()),
            spec: ScoreSpec::RecencyDecay { field: f_ts, half_life_ms: 4_000.0, now_ms: 10_000 },
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(qe.execute(&eng, &decay_plan, ExecBudgets::default()).unwrap().result, QueryResult::Ids(vec![k2, k1]));

    // Sum on Int64 (exact cancellation of `2^53 + 1` and `-2^53` plus `10` == `11.0`) & `rows_scanned`.
    let sum_i_plan =
        LogicalPlan::new(LogicalNode::Terminal { input: Box::new(src()), terminal: TerminalSpec::Sum(f_i) });
    let sum_i_out = qe.execute(&eng, &sum_i_plan, ExecBudgets::default()).unwrap();
    assert_eq!(sum_i_out.result, QueryResult::Sum(11.0));
    assert_eq!(sum_i_out.explain.rows_scanned, 3);

    // Ne, Not, and Regex over Array.
    let ne_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::And(vec![
                FilterExpr::Ne(f_s, CanonicalValue::String("alpha-one".into())),
                FilterExpr::Not(Box::new(FilterExpr::IsNull(f_s))),
                FilterExpr::Regex(f_tags, "^Oth".into()),
            ]),
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(qe.execute(&eng, &ne_plan, ExecBudgets::default()).unwrap().result, QueryResult::Ids(vec![k2]));

    // Standalone Regex filter must load via LazyPackedRow::Unloaded and increment rows_scanned for every row.
    let solo_re_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::Regex(f_zstd, "needle-zstd".into()),
        }),
        terminal: TerminalSpec::Ids,
    });
    let solo_re_out = qe.execute(&eng, &solo_re_plan, ExecBudgets::default()).unwrap();
    assert_eq!(solo_re_out.result, QueryResult::Ids(vec![k1]));
    assert_eq!(solo_re_out.explain.rows_scanned, 3);

    // Exhaustive unit checks for `value_view_equal` and `compare_value_view` across all `ScalarRef` variants.
    assert!(value_view_equal(ValueView::Ref(ScalarRef::Null), &CanonicalValue::Null));
    assert!(!value_view_equal(ValueView::Ref(ScalarRef::Null), &CanonicalValue::Bool(false)));
    assert!(value_view_equal(ValueView::Ref(ScalarRef::Int(7)), &CanonicalValue::Int(7)));
    assert!(!value_view_equal(ValueView::Ref(ScalarRef::Int(7)), &CanonicalValue::Int(8)));
    assert!(value_view_equal(ValueView::Ref(ScalarRef::Float(0.0)), &CanonicalValue::Float(-0.0)));
    assert!(!value_view_equal(ValueView::Ref(ScalarRef::Float(1.0)), &CanonicalValue::Float(2.0)));
    assert!(!value_view_equal(ValueView::Ref(ScalarRef::Float(1.0)), &CanonicalValue::Float(f64::NAN)));
    assert!(!value_view_equal(ValueView::Ref(ScalarRef::Int(1)), &CanonicalValue::Float(f64::INFINITY)));
    assert!(value_view_equal(ValueView::Ref(ScalarRef::Float(5.0)), &CanonicalValue::Int(5)));
    assert!(!value_view_equal(ValueView::Ref(ScalarRef::Float(5.5)), &CanonicalValue::Int(5)));
    assert!(value_view_equal(
        ValueView::Ref(ScalarRef::Timestamp { ms: 10, ns: 20 }),
        &CanonicalValue::Timestamp { ms: 10, ns: 20 }
    ));
    assert!(!value_view_equal(
        ValueView::Ref(ScalarRef::Timestamp { ms: 10, ns: 20 }),
        &CanonicalValue::Timestamp { ms: 10, ns: 21 }
    ));
    assert!(!value_view_equal(
        ValueView::Ref(ScalarRef::Timestamp { ms: 10, ns: 20 }),
        &CanonicalValue::Timestamp { ms: 11, ns: 20 }
    ));
    assert!(value_view_equal(ValueView::Ref(ScalarRef::EntityRef(42)), &CanonicalValue::EntityRef(42)));
    assert!(!value_view_equal(ValueView::Ref(ScalarRef::EntityRef(42)), &CanonicalValue::EntityRef(43)));
    assert!(value_view_equal(ValueView::Ref(ScalarRef::DanglingRef("a")), &CanonicalValue::DanglingRef("a".into())));
    assert!(!value_view_equal(ValueView::Ref(ScalarRef::DanglingRef("a")), &CanonicalValue::DanglingRef("b".into())));
    assert!(value_view_equal(ValueView::Ref(ScalarRef::String("hi")), &CanonicalValue::String("hi".into())));
    assert!(!value_view_equal(ValueView::Ref(ScalarRef::String("hi")), &CanonicalValue::String("lo".into())));

    assert_eq!(
        compare_value_view(ValueView::Ref(ScalarRef::Bool(false)), &CanonicalValue::Bool(true)),
        Some(Ordering::Less)
    );
    assert_eq!(
        compare_value_view(ValueView::Ref(ScalarRef::EntityRef(1)), &CanonicalValue::EntityRef(2)),
        Some(Ordering::Less)
    );
    assert_eq!(
        compare_value_view(ValueView::Ref(ScalarRef::String("a")), &CanonicalValue::String("b".into())),
        Some(Ordering::Less)
    );
    assert_eq!(
        compare_value_view(ValueView::Ref(ScalarRef::DanglingRef("a")), &CanonicalValue::DanglingRef("b".into())),
        Some(Ordering::Less)
    );
    assert_eq!(
        compare_value_view(ValueView::Ref(ScalarRef::Float(0.0)), &CanonicalValue::Float(-0.0)),
        Some(Ordering::Equal)
    );
    assert_eq!(compare_value_view(ValueView::Ref(ScalarRef::Float(1.0)), &CanonicalValue::Float(f64::INFINITY)), None);
    assert_eq!(compare_value_view(ValueView::Ref(ScalarRef::Float(f64::INFINITY)), &CanonicalValue::Float(1.0)), None);
    assert_eq!(compare_value_view(ValueView::Ref(ScalarRef::Float(f64::INFINITY)), &CanonicalValue::Int(1)), None);
    assert_eq!(compare_value_view(ValueView::Ref(ScalarRef::Int(1)), &CanonicalValue::Float(f64::NAN)), None);
}

#[test]
fn try_bind_filtered_value_order_selects_matching_single_field_index() {
    use elmdb_engine::catalog::{RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_engine::commit::Engine;
    use elmdb_projections::registry::{BuildPolicy, ProjectionRegistry};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_storage::{DbFlags, KvBytes, KvRead, StorageError, SubDbHandle};
    use elmdb_wire::WireOp;
    use std::cell::Cell;
    use std::ops::Bound;

    #[derive(Clone, Copy)]
    enum Mode {
        Snapshot,
        Tracked,
        Write,
        NoFilterCount,
    }

    struct CountedRead<'a, R: KvRead> {
        inner: &'a R,
        mode: Cell<Mode>,
        counts: Cell<usize>,
        type_db: SubDbHandle,
    }

    impl<'a, R: KvRead> KvRead for CountedRead<'a, R> {
        type Cursor<'c>
            = R::Cursor<'c>
        where
            Self: 'c;

        fn get(&self, db: SubDbHandle, key: &[u8]) -> std::result::Result<Option<KvBytes<'_>>, StorageError> {
            self.inner.get(db, key)
        }

        fn cursor(&self, db: SubDbHandle) -> std::result::Result<Self::Cursor<'_>, StorageError> {
            self.inner.cursor(db)
        }

        fn entries(&self, db: SubDbHandle) -> std::result::Result<u64, StorageError> {
            self.inner.entries(db)
        }

        fn count_in(
            &self,
            db: SubDbHandle,
            start: Bound<&[u8]>,
            end: Bound<&[u8]>,
        ) -> std::result::Result<Option<u64>, StorageError> {
            self.counts.set(self.counts.get() + 1);
            if matches!(self.mode.get(), Mode::NoFilterCount) && db != self.type_db {
                return Ok(None);
            }
            self.inner.count_in(db, start, end)
        }

        fn txnid(&self) -> u64 {
            self.inner.txnid()
        }

        fn is_read_only(&self) -> bool {
            !matches!(self.mode.get(), Mode::Write)
        }

        fn tracks_reads(&self) -> bool {
            matches!(self.mode.get(), Mode::Tracked)
        }

        fn open_subdb_existing(
            &self,
            name: &str,
            flags: DbFlags,
        ) -> std::result::Result<Option<SubDbHandle>, StorageError> {
            self.inner.open_subdb_existing(name, flags)
        }

        fn is_integer_key(&self, db: SubDbHandle) -> std::result::Result<bool, StorageError> {
            self.inner.is_integer_key(db)
        }
    }

    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let eng = Engine::open_with_projections(
        SimKvStore::new(SimKvConfig::default()),
        SimClock::new(1_000),
        Arc::clone(&reg) as _,
    )
    .unwrap();

    let mut fields = BTreeMap::new();
    fields.insert("status".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    fields.insert("priority".into(), RawField { kind: RawFieldKind::Integer, optional: false, nullable: false });
    let mut indexes = BTreeMap::new();
    indexes.insert(
        "a_idx_status".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["status".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "b_idx_compound".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["priority".into(), "status".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "z_idx_priority".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["priority".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    let mut types = BTreeMap::new();
    types.insert("Task".into(), RawType { fields, indexes, ..Default::default() });
    eng.set_schema(&RawSchema { types, relations: BTreeMap::new() }).unwrap();

    let ops: Vec<WireOp> = (0..40i64)
        .map(|i| WireOp::Create {
            type_name: "Task".into(),
            external_id: Some(format!("t-{i:02}")),
            fields: vec![
                ("status".into(), CanonicalValue::String(if i < 36 { "open" } else { "urgent" }.into())),
                ("priority".into(), CanonicalValue::Int(i)),
            ],
        })
        .collect();
    eng.execute_batch(&ops).unwrap();

    let (ro, sc) = eng.begin_read_pinned().unwrap();
    let task_t = sc.type_by_name("Task").unwrap();
    let f_status = task_t.field_by_name("status").unwrap().id;
    let f_priority = task_t.field_by_name("priority").unwrap().id;

    let counted_ro =
        CountedRead { inner: &ro, mode: Cell::new(Mode::Snapshot), counts: Cell::new(0), type_db: eng.dbs().adj };
    let mut noop = NoopReadRecorder;
    let collators = CollatorCache::default();
    let mut ctx = ExecCtx {
        txn: &counted_ro,
        dbs: eng.dbs(),
        schema: &sc,
        scope: None,
        recorder: &mut noop,
        budgets: ExecBudgets::default(),
        collators: &collators,
        csr_cache: None,
        meta_cache: None,
        force_unoptimized: false,
        heap_used: 0,
        raw_row_cache: FxHashMap::default(),
        visibility_cache: FxHashMap::default(),
        resolved_ext_ids: FxHashMap::default(),
        ext_ids: Default::default(),
        cache_raw_rows: false,
        regex_cache: FxHashMap::default(),
        cached_strategy: None,
        order_plan_consumed: false,
        last_page_ordinal: 0,
        last_emitted_pair: None,
        last_cursor_field_value: None,
        explain: ExplainPlan::default(),
    };

    let open_filter = LogicalNode::Filter {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: task_t.id, include_trashed: false })),
        expr: FilterExpr::Eq(f_status, CanonicalValue::String("open".into())),
    };
    let order = OrderSpec::Field { field: f_priority, dir: OrderDir::Asc, locale: None };
    let bound = try_bind_filtered_value_order(&mut ctx, &open_filter, &order, None, Some(5)).unwrap();
    match bound {
        Some(BoundOrderPlan::FilteredValueOrder { idx, .. }) => {
            assert_eq!(idx.name, "z_idx_priority");
            assert_eq!(idx.type_id, task_t.id);
        }
        _ => panic!("expected FilteredValueOrder(z_idx_priority)"),
    }

    assert_eq!(counted_ro.counts.get(), 2);

    // Low-selectivity filter ("urgent": 4 of 40 rows -> 2*5*40=400 >= 4*4=16) must decline.
    let urgent_filter = LogicalNode::Filter {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: task_t.id, include_trashed: false })),
        expr: FilterExpr::Eq(f_status, CanonicalValue::String("urgent".into())),
    };
    assert!(try_bind_filtered_value_order(&mut ctx, &urgent_filter, &order, None, Some(5)).unwrap().is_none());

    // Cardinality estimates must never add a tracked or write dependency.
    // If only the type supports counting, don't enumerate filter postings.
    for (mode, expected_counts) in [(Mode::Tracked, 0), (Mode::Write, 0), (Mode::NoFilterCount, 2)] {
        counted_ro.mode.set(mode);
        counted_ro.counts.set(0);
        assert!(try_bind_filtered_value_order(&mut ctx, &open_filter, &order, None, Some(5)).unwrap().is_none());
        assert_eq!(counted_ro.counts.get(), expected_counts);
    }
}

#[test]
fn count_type_keys_fast_path_respects_force_unoptimized_records_once_and_sets_explain() {
    use elmdb_engine::catalog::{RawField, RawFieldKind, RawSchema, RawType};
    use elmdb_engine::commit::Engine;
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_storage::{DbFlags, KvBytes, KvCursor, KvRead, StorageError, SubDbHandle};
    use elmdb_wire::{EntityTarget, WireOp};
    use std::cell::Cell;
    use std::ops::Bound;

    struct SpyCountedRead<'a, R: KvRead> {
        inner: &'a R,
        count_in_calls: Cell<usize>,
        entity_db: SubDbHandle,
        entity_get_calls: Cell<usize>,
    }

    impl<'a, R: KvRead> KvRead for SpyCountedRead<'a, R> {
        type Cursor<'c>
            = R::Cursor<'c>
        where
            Self: 'c;

        fn get(&self, db: SubDbHandle, key: &[u8]) -> std::result::Result<Option<KvBytes<'_>>, StorageError> {
            if db == self.entity_db {
                self.entity_get_calls.set(self.entity_get_calls.get() + 1);
            }
            self.inner.get(db, key)
        }

        fn cursor(&self, db: SubDbHandle) -> std::result::Result<Self::Cursor<'_>, StorageError> {
            self.inner.cursor(db)
        }

        fn entries(&self, db: SubDbHandle) -> std::result::Result<u64, StorageError> {
            self.inner.entries(db)
        }

        fn count_in(
            &self,
            db: SubDbHandle,
            start: Bound<&[u8]>,
            end: Bound<&[u8]>,
        ) -> std::result::Result<Option<u64>, StorageError> {
            self.count_in_calls.set(self.count_in_calls.get() + 1);
            let mut cur = self.inner.cursor(db)?;
            let mut entry = match start {
                Bound::Unbounded => cur.first()?,
                Bound::Included(k) => cur.seek_ge(k)?,
                Bound::Excluded(k) => match cur.seek_ge(k)? {
                    Some((found, _)) if found.as_ref() == k => cur.next()?,
                    other => other,
                },
            };
            let mut count = 0u64;
            while let Some((k, _)) = entry {
                let in_end = match end {
                    Bound::Unbounded => true,
                    Bound::Included(hi) => k.as_ref() <= hi,
                    Bound::Excluded(hi) => k.as_ref() < hi,
                };
                if !in_end {
                    break;
                }
                count += 1;
                entry = cur.next()?;
            }
            Ok(Some(count))
        }

        fn txnid(&self) -> u64 {
            self.inner.txnid()
        }

        fn is_read_only(&self) -> bool {
            self.inner.is_read_only()
        }

        fn open_subdb_existing(
            &self,
            name: &str,
            flags: DbFlags,
        ) -> std::result::Result<Option<SubDbHandle>, StorageError> {
            self.inner.open_subdb_existing(name, flags)
        }

        fn is_integer_key(&self, db: SubDbHandle) -> std::result::Result<bool, StorageError> {
            self.inner.is_integer_key(db)
        }
    }

    #[derive(Default)]
    struct SpyRecorder {
        type_scans: Vec<TypeId>,
    }

    impl QueryReadRecorder for SpyRecorder {
        fn record_type_scan(&mut self, type_id: TypeId) {
            self.type_scans.push(type_id);
        }
    }

    let eng = Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::new(1_000)).unwrap();

    let mut fields = BTreeMap::new();
    fields.insert("n".into(), RawField { kind: RawFieldKind::Integer, optional: false, nullable: false });
    let mut types = BTreeMap::new();
    types.insert("A".into(), RawType { fields: fields.clone(), indexes: BTreeMap::new(), ..Default::default() });
    types.insert("B".into(), RawType { fields, indexes: BTreeMap::new(), ..Default::default() });
    eng.set_schema(&RawSchema { types, relations: BTreeMap::new() }).unwrap();

    eng.execute_batch(&[
        WireOp::Create {
            type_name: "A".into(),
            external_id: Some("a1".into()),
            fields: vec![("n".into(), CanonicalValue::Int(1))],
        },
        WireOp::Create {
            type_name: "A".into(),
            external_id: Some("a2".into()),
            fields: vec![("n".into(), CanonicalValue::Int(2))],
        },
        WireOp::Create {
            type_name: "B".into(),
            external_id: Some("b1".into()),
            fields: vec![("n".into(), CanonicalValue::Int(3))],
        },
        WireOp::Trash { target: EntityTarget::ExternalId("a2".into()) },
    ])
    .unwrap();

    let (ro, sc) = eng.begin_read_pinned().unwrap();
    let tid_a = sc.type_by_name("A").unwrap().id;
    let tid_b = sc.type_by_name("B").unwrap().id;
    let qe = QueryEngine::new(16);

    let single_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid_a, include_trashed: false })),
        terminal: TerminalSpec::Count,
    });
    let multi_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::Types {
            type_ids: vec![tid_a, tid_b, tid_a],
            include_trashed: true,
        })),
        terminal: TerminalSpec::Count,
    });

    // 1. Optimized mode with counted backend: uses `count_in`, sets `count_pushdown = true`, records once per type.
    let spy_ro = SpyCountedRead {
        inner: &ro,
        count_in_calls: Cell::new(0),
        entity_db: eng.dbs().entities,
        entity_get_calls: Cell::new(0),
    };
    let mut rec = SpyRecorder::default();
    let out_opt = qe
        .execute_with_dbs(&spy_ro, eng.dbs(), &sc, &single_plan, ExecBudgets::default(), &mut rec, ExecMode::Optimized)
        .unwrap();
    assert_eq!(out_opt.result, QueryResult::Count(1));
    assert!(out_opt.explain.count_pushdown, "count fast path must report explain.count_pushdown == true");
    assert_eq!(spy_ro.count_in_calls.get(), 1);
    assert_eq!(rec.type_scans, vec![tid_a]);

    let spy_ro_multi = SpyCountedRead {
        inner: &ro,
        count_in_calls: Cell::new(0),
        entity_db: eng.dbs().entities,
        entity_get_calls: Cell::new(0),
    };
    let mut rec_multi = SpyRecorder::default();
    let out_multi = qe
        .execute_with_dbs(
            &spy_ro_multi,
            eng.dbs(),
            &sc,
            &multi_plan,
            ExecBudgets::default(),
            &mut rec_multi,
            ExecMode::Optimized,
        )
        .unwrap();
    assert_eq!(out_multi.result, QueryResult::Count(3));
    assert!(out_multi.explain.count_pushdown, "Types count fast path must report explain.count_pushdown == true");
    assert_eq!(spy_ro_multi.count_in_calls.get(), 4);
    assert_eq!(rec_multi.type_scans, vec![tid_a, tid_b]);

    // 2. ForceUnoptimizedScan must NEVER take the `count_type_keys` fast path (differential oracle independence).
    let spy_ro_unopt = SpyCountedRead {
        inner: &ro,
        count_in_calls: Cell::new(0),
        entity_db: eng.dbs().entities,
        entity_get_calls: Cell::new(0),
    };
    let mut rec_unopt = SpyRecorder::default();
    let out_unopt = qe
        .execute_with_dbs(
            &spy_ro_unopt,
            eng.dbs(),
            &sc,
            &single_plan,
            ExecBudgets::default(),
            &mut rec_unopt,
            ExecMode::ForceUnoptimizedScan,
        )
        .unwrap();
    assert_eq!(out_unopt.result, QueryResult::Count(1));
    assert_eq!(spy_ro_unopt.count_in_calls.get(), 0, "ForceUnoptimizedScan must bypass count_type_keys fast path");
    assert!(!out_unopt.explain.count_pushdown);

    // 3. Non-counted backend (UncountedRead returning None): must NOT double-record `record_type_scan`.
    struct UncountedRead<'a, R: KvRead>(&'a R);
    impl<R: KvRead> KvRead for UncountedRead<'_, R> {
        type Cursor<'c>
            = R::Cursor<'c>
        where
            Self: 'c;
        fn get(&self, db: SubDbHandle, key: &[u8]) -> std::result::Result<Option<KvBytes<'_>>, StorageError> {
            self.0.get(db, key)
        }
        fn cursor(&self, db: SubDbHandle) -> std::result::Result<Self::Cursor<'_>, StorageError> {
            self.0.cursor(db)
        }
        fn entries(&self, db: SubDbHandle) -> std::result::Result<u64, StorageError> {
            self.0.entries(db)
        }
        fn txnid(&self) -> u64 {
            self.0.txnid()
        }
        fn is_read_only(&self) -> bool {
            self.0.is_read_only()
        }
        fn open_subdb_existing(
            &self,
            name: &str,
            flags: DbFlags,
        ) -> std::result::Result<Option<SubDbHandle>, StorageError> {
            self.0.open_subdb_existing(name, flags)
        }
        fn is_integer_key(&self, db: SubDbHandle) -> std::result::Result<bool, StorageError> {
            self.0.is_integer_key(db)
        }
    }
    let uncounted_ro = UncountedRead(&ro);
    let mut rec_sim_single = SpyRecorder::default();
    let out_sim_single = qe
        .execute_with_dbs(
            &uncounted_ro,
            eng.dbs(),
            &sc,
            &single_plan,
            ExecBudgets::default(),
            &mut rec_sim_single,
            ExecMode::Optimized,
        )
        .unwrap();
    assert_eq!(out_sim_single.result, QueryResult::Count(1));
    assert!(!out_sim_single.explain.count_pushdown);
    assert_eq!(rec_sim_single.type_scans, vec![tid_a], "non-counted fallback must record type scan once, not twice");

    let mut rec_sim_multi = SpyRecorder::default();
    let out_sim_multi = qe
        .execute_with_dbs(
            &uncounted_ro,
            eng.dbs(),
            &sc,
            &multi_plan,
            ExecBudgets::default(),
            &mut rec_sim_multi,
            ExecMode::Optimized,
        )
        .unwrap();
    assert_eq!(out_sim_multi.result, QueryResult::Count(3));
    assert_eq!(
        rec_sim_multi.type_scans,
        vec![tid_a, tid_b],
        "non-counted Types fallback must record each type scan once, not twice"
    );

    // 4. Kill mutants on `StreamOp::next_batch` (`*include_trashed || ctx.force_unoptimized`) and
    //    `eval_source(Types)` (`ctx.force_unoptimized && !*include_trashed`):
    //    4a. Single-type `include_trashed: true` in Optimized mode must return BOTH live + trashed.
    let single_trashed_ids = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid_a, include_trashed: true })),
        terminal: TerminalSpec::Ids,
    });
    let out_st = qe
        .execute_with_dbs(
            &ro,
            eng.dbs(),
            &sc,
            &single_trashed_ids,
            ExecBudgets::default(),
            &mut NoopReadRecorder,
            ExecMode::Optimized,
        )
        .unwrap();
    assert!(matches!(out_st.result, QueryResult::Ids(ref v) if v.len() == 2));

    //    4b. Multi-type `include_trashed: true` in ForceUnoptimizedScan must return all 3 entities (incl. trashed).
    let multi_trashed_ids = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::Types { type_ids: vec![tid_a, tid_b], include_trashed: true })),
        terminal: TerminalSpec::Ids,
    });
    let out_mt_unopt = qe
        .execute_with_dbs(
            &ro,
            eng.dbs(),
            &sc,
            &multi_trashed_ids,
            ExecBudgets::default(),
            &mut NoopReadRecorder,
            ExecMode::ForceUnoptimizedScan,
        )
        .unwrap();
    assert!(matches!(out_mt_unopt.result, QueryResult::Ids(ref v) if v.len() == 3));

    //    4c. Multi-type `include_trashed: false` in Optimized mode must do 0 `dbs.entities` reads!
    let multi_live_ids = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::Types {
            type_ids: vec![tid_a, tid_b],
            include_trashed: false,
        })),
        terminal: TerminalSpec::Ids,
    });
    let spy_live = SpyCountedRead {
        inner: &ro,
        count_in_calls: Cell::new(0),
        entity_db: eng.dbs().entities,
        entity_get_calls: Cell::new(0),
    };
    let out_ml_opt = qe
        .execute_with_dbs(
            &spy_live,
            eng.dbs(),
            &sc,
            &multi_live_ids,
            ExecBudgets::default(),
            &mut NoopReadRecorder,
            ExecMode::Optimized,
        )
        .unwrap();
    assert!(matches!(out_ml_opt.result, QueryResult::Ids(ref v) if v.len() == 2));
    assert_eq!(spy_live.entity_get_calls.get(), 0, "Optimized Types(include_trashed=false) must read 0 entity headers");
}

/// M5: `try_covering_rows` over rows with large unprojected fields must NOT populate
/// `raw_row_cache` with dead unprojected row bytes and starve `max_heap_bytes`.
#[test]
fn m5_covering_rows_must_not_starve_heap_budget_with_unprojected_raw_row_cache() {
    use elmdb_engine::catalog::{RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_engine::commit::Engine;
    use elmdb_projections::registry::{BuildPolicy, ProjectionRegistry};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_wire::WireOp;

    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let eng = Engine::open_with_projections(
        SimKvStore::new(SimKvConfig::default()),
        SimClock::new(1_000),
        Arc::clone(&reg) as _,
    )
    .unwrap();

    let mut fields = BTreeMap::new();
    fields.insert("score".into(), RawField { kind: RawFieldKind::Integer, optional: false, nullable: false });
    fields.insert("body".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    let mut indexes = BTreeMap::new();
    indexes.insert(
        "by_score".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["score".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    let mut types = BTreeMap::new();
    types.insert("Doc".into(), RawType { fields, indexes, ..Default::default() });
    eng.set_schema(&RawSchema { types, relations: BTreeMap::new() }).unwrap();

    // 120 docs each with a 3,000-byte unprojected inline `body` and an 8-byte indexed `score`.
    // Projected output `{ score }` for 120 rows needs ~17 KiB (fits easily in 28 KiB),
    // but if `try_covering_rows` caches unprojected `body` rows up to `max_heap_bytes / 2` (14 KiB),
    // only 14 KiB remain for the output -> `BudgetExceeded`!
    let ops: Vec<WireOp> = (0..120i64)
        .map(|i| {
            // Pseudo-random xorshift64 printable ASCII (~3,500 B, below 4 KiB blob spill
            // threshold) so per-field zstd cannot compress it away.
            let mut x = (i as u64).wrapping_add(1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let body: String = (0..3500usize)
                .map(|_| {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    (b'!' + (x % 90) as u8) as char
                })
                .collect();
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some(format!("doc-{i:04}")),
                fields: vec![("score".into(), CanonicalValue::Int(i)), ("body".into(), CanonicalValue::String(body))],
            }
        })
        .collect();
    eng.execute_batch(&ops).unwrap();

    let (ro, sc) = eng.begin_read_pinned().unwrap();
    let td = sc.type_by_name("Doc").unwrap();
    let f_score = td.field_by_name("score").unwrap().id;
    let mut mask = FieldMask::empty();
    mask.insert(f_score);

    let plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: false })),
            order: OrderSpec::Field { field: f_score, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(120),
        }),
        terminal: TerminalSpec::Rows { fields: Some(mask), preview_fields: Default::default() },
    });

    let qe = QueryEngine::new(16);
    let mut noop = NoopReadRecorder;
    // Tight heap budget (20 KiB): fits 120 projected `{ score }` rows (~15 KiB),
    // but fails with `BudgetExceeded` if `try_covering_rows` burns 10 KiB on dead `raw_row_cache`!
    let tight = ExecBudgets { max_heap_bytes: 20 * 1024, ..ExecBudgets::default() };
    let out = qe
        .execute_with_dbs(&ro, eng.dbs(), &sc, &plan, tight, &mut noop, ExecMode::Optimized)
        .expect("covering projection of 120 int fields must fit in 20 KiB without caching unprojected body bytes");
    match out.result {
        QueryResult::Rows(rows) => assert_eq!(rows.len(), 120),
        other => panic!("expected Rows(120), got {other:?}"),
    }
}

#[test]
fn read_header_meta_caches_live_rows_and_skips_caching_trashed_rows() {
    use elmdb_engine::catalog::{RawField, RawFieldKind, RawSchema, RawType};
    use elmdb_engine::commit::Engine;
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_wire::{EntityTarget, WireOp};
    use std::collections::BTreeMap;

    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::new(1_000);
    let eng = Engine::open(store, clock).unwrap();
    let mut fields = BTreeMap::new();
    fields.insert("title".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    let mut types = BTreeMap::new();
    types.insert("Doc".into(), RawType { fields, ..Default::default() });
    eng.set_schema(&RawSchema { types, relations: BTreeMap::new() }).unwrap();

    eng.execute_batch(&[
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("live-1".into()),
            fields: vec![("title".into(), CanonicalValue::String("alive".into()))],
        },
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("trashed-1".into()),
            fields: vec![("title".into(), CanonicalValue::String("binned".into()))],
        },
        WireOp::Trash { target: EntityTarget::ExternalId("trashed-1".into()) },
    ])
    .unwrap();
    let live_key = eng.get_row("live-1").unwrap().expect("live row").key;
    let trashed_key = eng.get_row("trashed-1").unwrap().expect("trashed row").key;

    let (ro, sc) = eng.begin_read_pinned().unwrap();
    let collators = CollatorCache::default();
    let mut noop = NoopReadRecorder;
    let mut ctx = ExecCtx {
        txn: &ro,
        schema: &sc,
        dbs: eng.dbs(),
        scope: None,
        collators: &collators,
        csr_cache: None,
        meta_cache: None,
        cached_strategy: None,
        order_plan_consumed: false,
        budgets: ExecBudgets::default(),
        recorder: &mut noop,
        explain: ExplainPlan::default(),
        heap_used: 0,
        raw_row_cache: FxHashMap::default(),
        visibility_cache: FxHashMap::default(),
        resolved_ext_ids: FxHashMap::default(),
        ext_ids: Default::default(),
        cache_raw_rows: true,
        regex_cache: FxHashMap::default(),
        force_unoptimized: false,
        last_page_ordinal: 0,
        last_emitted_pair: None,
        last_cursor_field_value: None,
    };

    // Live row: `read_header_meta` must cache raw bytes so subsequent reads avoid a second get.
    let (_, is_trashed_live) = ctx.read_header_meta(live_key).unwrap().expect("live row exists");
    assert!(!is_trashed_live);
    assert!(ctx.raw_row_cache.contains_key(&live_key), "live row must be cached in raw_row_cache");

    // Trashed row: `read_header_meta` must NOT pollute `raw_row_cache`.
    let (_, is_trashed_binned) = ctx.read_header_meta(trashed_key).unwrap().expect("trashed row exists");
    assert!(is_trashed_binned);
    assert!(!ctx.raw_row_cache.contains_key(&trashed_key), "trashed row must not be cached in raw_row_cache");

    // Both header reads count.
    assert_eq!(ctx.explain.rows_scanned, 2);

    // `with_field_view` hitting `raw_row_cache` must increment `explain.rows_scanned += 1`
    // (kills `+= -> -=` and `+= -> *=` at `with_field_view`).
    let title_fid = sc.type_by_name("Doc").unwrap().field_by_name("title").unwrap().id;
    for expected_scans in 3..=4u64 {
        let seen = ctx
            .with_field_view(live_key, title_fid, |v| Ok(matches!(v, Some(ValueView::Ref(ScalarRef::String("alive"))))))
            .unwrap();
        assert_eq!(seen, Some(true));
        assert_eq!(ctx.explain.rows_scanned, expected_scans);
    }

    // `read_field` returns decoded `CanonicalValue` from `raw_row_cache`.
    assert_eq!(ctx.read_field(live_key, title_fid).unwrap(), Some(Some(CanonicalValue::String("alive".into()))));

    // `take_raw_row` must return the cached bytes and release `heap_used`.
    assert!(ctx.heap_used > 0);
    let raw = ctx.take_raw_row(live_key).expect("live row must be present in raw_row_cache");
    assert!(!raw.is_empty());
    assert_eq!(ctx.heap_used, 0);
    assert!(ctx.take_raw_row(live_key).is_none());
}

#[test]
fn eval_terminal_batch_fetch_cursor_field_fuzzy_dfa_and_rank_not_ready() {
    use elmdb_engine::catalog::{
        RawEndpoint, RawField, RawFieldKind, RawIndex, RawIndexKind, RawRelation, RawSchema, RawType,
    };
    use elmdb_projections::state::{BuildState, write_build_state};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_storage::{KvBytes, KvRead, StorageError, SubDbHandle};
    use elmdb_wire::{EntityTarget, WireOp};
    use std::sync::Mutex;

    let store = SimKvStore::new(SimKvConfig::default());
    let eng = Engine::open(store, SimClock::new(1_000)).unwrap();

    let mut raw = RawSchema::default();
    let mut fields = BTreeMap::new();
    fields.insert("title".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false });
    fields.insert("priority".into(), RawField { kind: RawFieldKind::Integer, optional: true, nullable: false });
    fields.insert("pad".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false });
    let mut note_indexes = BTreeMap::new();
    note_indexes.insert(
        "idx_note_title".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["title".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    raw.types.insert("Note".into(), RawType { fields, indexes: note_indexes, ..Default::default() });
    let mut other_indexes = BTreeMap::new();
    other_indexes.insert(
        "idx_other_rank".into(),
        RawIndex { kind: RawIndexKind::Rank { relations: vec!["REL".into()], weighted: false } },
    );
    raw.types.insert("Other".into(), RawType { indexes: other_indexes, ..Default::default() });
    raw.relations.insert(
        "REL".into(),
        RawRelation {
            endpoints: vec![RawEndpoint { source: "Other".into(), target: "Other".into() }],
            ..Default::default()
        },
    );
    eng.set_schema(&raw).unwrap();

    let pad = "x".repeat(400);
    eng.execute_batch(&[
        WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("n1".into()),
            fields: vec![
                ("title".into(), CanonicalValue::String("alpha".into())),
                ("priority".into(), CanonicalValue::Int(10)),
                ("pad".into(), CanonicalValue::String(pad.clone())),
            ],
        },
        WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("n2".into()),
            fields: vec![
                ("title".into(), CanonicalValue::String("beta".into())),
                ("priority".into(), CanonicalValue::Int(20)),
                ("pad".into(), CanonicalValue::String(pad.clone())),
            ],
        },
        WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("n3".into()),
            fields: vec![
                ("title".into(), CanonicalValue::String("gamma".into())),
                ("priority".into(), CanonicalValue::Int(30)),
                ("pad".into(), CanonicalValue::String(pad)),
            ],
        },
        WireOp::Create { type_name: "Other".into(), external_id: Some("o1".into()), fields: vec![] },
        WireOp::Create { type_name: "Other".into(), external_id: Some("o2".into()), fields: vec![] },
        WireOp::Link {
            rel_kind: "REL".into(),
            source: EntityTarget::ExternalId("o1".into()),
            target: EntityTarget::ExternalId("o2".into()),
            weight: None,
            info: None,
        },
    ])
    .unwrap();

    let sc_init = eng.schema();
    let note_tid = sc_init.type_by_name("Note").unwrap().id;
    let other_tid = sc_init.type_by_name("Other").unwrap().id;
    let rel_id = sc_init.relation_by_name("REL").unwrap().id;
    let title_fid = sc_init.type_by_name("Note").unwrap().field_by_name("title").unwrap().id;
    let prio_fid = sc_init.type_by_name("Note").unwrap().field_by_name("priority").unwrap().id;
    let title_idx_def = sc_init.indexes.iter().find(|i| i.name == "idx_note_title").unwrap().clone();
    let other_rank_def = sc_init.indexes.iter().find(|i| i.name == "idx_other_rank").unwrap().clone();
    let other_rank_id = other_rank_def.id;
    let n1_key = eng.get_row("n1").unwrap().unwrap().key;

    // Populate `idx_note_title` Ready and `idx_other_rank` (then mark rank Building to test `IndexNotReady`).
    eng.run_maintenance_write(|txn, _schema, dbs| {
        let vdb = txn.open_subdb(&title_idx_def.tree_name(), DbFlags::DEFAULT)?;
        let n1_row = elmdb_engine::read_packed_row(txn, dbs, n1_key)?.unwrap();
        elmdb_projections::value::apply_delta(
            txn,
            dbs,
            elmdb_projections::value::ValueIndexSpec {
                db: vdb,
                index_name: "idx_note_title",
                fields: &[title_fid],
                unique: false,
                store_ext_id: true,
                include: &[],
                preview_field: None,
            },
            n1_key,
            None,
            Some(&n1_row),
        )?;
        write_build_state(txn, dbs, title_idx_def.id, &BuildState::Ready)?;
        let db = txn.open_subdb(&other_rank_def.tree_name(), DbFlags::DEFAULT)?;
        elmdb_projections::rank::rebuild_in_txn(txn, dbs, db, other_tid, &[rel_id], false, true)?;
        write_build_state(
            txn,
            dbs,
            other_rank_id,
            &BuildState::Building { built_up_to: EntityKey(0), high_water: EntityKey(10) },
        )?;
        Ok(())
    })
    .unwrap();

    let (ro, sc) = eng.begin_read_pinned().unwrap();
    let collators = CollatorCache::default();
    let mut title_only = FieldMask::empty();
    title_only.insert(title_fid);
    let note_src = LogicalNode::Source(SourceSpec::Type { type_id: note_tid, include_trashed: false });

    // 1. `eval_terminal` cursor_order_field with unprojected order field `priority`.
    let order_node = LogicalNode::OrderSlice {
        input: Box::new(note_src.clone()),
        order: OrderSpec::Field { field: prio_fid, dir: OrderDir::Asc, locale: None },
        after: None,
        limit: Some(1),
    };
    let mut noop = NoopReadRecorder;
    // The heap retains its own boundary. Full sort relies on row materialization to do so.
    for force_unoptimized in [false, true] {
        let mut ctx_cur = ExecCtx {
            txn: &ro,
            schema: &sc,
            dbs: eng.dbs(),
            scope: None,
            collators: &collators,
            csr_cache: None,
            meta_cache: None,
            cached_strategy: None,
            order_plan_consumed: false,
            budgets: ExecBudgets::default(),
            recorder: &mut noop,
            explain: ExplainPlan::default(),
            heap_used: 0,
            raw_row_cache: FxHashMap::default(),
            visibility_cache: FxHashMap::default(),
            cache_raw_rows: true,
            regex_cache: FxHashMap::default(),
            force_unoptimized,
            last_page_ordinal: 0,
            last_emitted_pair: None,
            last_cursor_field_value: None,
            ext_ids: Default::default(),
            resolved_ext_ids: FxHashMap::default(),
        };
        let _ = eval_terminal(
            &mut ctx_cur,
            &order_node,
            &TerminalSpec::Rows { fields: Some(title_only.clone()), preview_fields: Default::default() },
        )
        .unwrap();
        assert_eq!(
            ctx_cur.last_cursor_field_value,
            Some((n1_key, prio_fid, CanonicalValue::Int(10))),
            "missing boundary for an unprojected order field, force_unoptimized={force_unoptimized}"
        );
    }

    // 2. `eval_terminal` `batch_raw` sorted prefetch (`>= -> <`) and fallback `rows_scanned += 1` (`+= -> *=`).
    struct EntityGetSpy<'a, R: KvRead> {
        inner: &'a R,
        entities_db: SubDbHandle,
        keys_seen: Mutex<Vec<u64>>,
    }
    impl<'a, R: KvRead> KvRead for EntityGetSpy<'a, R> {
        type Cursor<'c>
            = R::Cursor<'c>
        where
            Self: 'c;
        fn get(&self, db: SubDbHandle, key: &[u8]) -> std::result::Result<Option<KvBytes<'_>>, StorageError> {
            if db == self.entities_db && key.len() == 8 {
                let ek = u64::from_ne_bytes(key.try_into().unwrap());
                self.keys_seen.lock().unwrap().push(ek);
            }
            self.inner.get(db, key)
        }
        fn cursor(&self, db: SubDbHandle) -> std::result::Result<Self::Cursor<'_>, StorageError> {
            self.inner.cursor(db)
        }
        fn entries(&self, db: SubDbHandle) -> std::result::Result<u64, StorageError> {
            self.inner.entries(db)
        }
        fn txnid(&self) -> u64 {
            self.inner.txnid()
        }
        fn open_subdb_existing(
            &self,
            name: &str,
            flags: DbFlags,
        ) -> std::result::Result<Option<SubDbHandle>, StorageError> {
            self.inner.open_subdb_existing(name, flags)
        }
        fn is_integer_key(&self, db: SubDbHandle) -> std::result::Result<bool, StorageError> {
            self.inner.is_integer_key(db)
        }
    }

    let desc_node = LogicalNode::OrderSlice {
        input: Box::new(note_src.clone()),
        order: OrderSpec::EntityKey(OrderDir::Desc),
        after: None,
        limit: Some(3),
    };
    let spy = EntityGetSpy { inner: &ro, entities_db: eng.dbs().entities, keys_seen: Mutex::new(Vec::new()) };
    let mut noop_spy = NoopReadRecorder;
    let mut ctx_spy = ExecCtx {
        txn: &spy,
        schema: &sc,
        dbs: eng.dbs(),
        scope: None,
        collators: &collators,
        csr_cache: None,
        meta_cache: None,
        cached_strategy: None,
        order_plan_consumed: false,
        budgets: ExecBudgets::default(),
        recorder: &mut noop_spy,
        explain: ExplainPlan::default(),
        heap_used: 0,
        raw_row_cache: FxHashMap::default(),
        visibility_cache: FxHashMap::default(),
        cache_raw_rows: true,
        regex_cache: FxHashMap::default(),
        force_unoptimized: false,
        last_page_ordinal: 0,
        last_emitted_pair: None,
        last_cursor_field_value: None,
        ext_ids: Default::default(),
        resolved_ext_ids: FxHashMap::default(),
    };
    let _ = eval_terminal(
        &mut ctx_spy,
        &desc_node,
        &TerminalSpec::Rows { fields: Some(title_only.clone()), preview_fields: Default::default() },
    )
    .unwrap();
    assert_eq!(ctx_spy.explain.rows_scanned, 3);
    let seen = spy.keys_seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 3);
    assert!(
        seen.windows(2).all(|w| w[0] < w[1]),
        "batch_raw sorted prefetch must read entities in ascending EntityKey order, got {seen:?}"
    );

    // Tight max_heap_bytes so batch_raw prefetches 1-2 rows and breaks, forcing the fallback
    // `ctx.txn.get` path to execute `ctx.explain.rows_scanned += 1` on the remaining row.
    let mut noop_tight = NoopReadRecorder;
    let mut ctx_tight = ExecCtx {
        txn: &ro,
        schema: &sc,
        dbs: eng.dbs(),
        scope: None,
        collators: &collators,
        csr_cache: None,
        meta_cache: None,
        cached_strategy: None,
        order_plan_consumed: false,
        budgets: ExecBudgets { max_heap_bytes: 500, ..ExecBudgets::default() },
        recorder: &mut noop_tight,
        explain: ExplainPlan::default(),
        heap_used: 0,
        raw_row_cache: FxHashMap::default(),
        visibility_cache: FxHashMap::default(),
        cache_raw_rows: true,
        regex_cache: FxHashMap::default(),
        force_unoptimized: false,
        last_page_ordinal: 0,
        last_emitted_pair: None,
        last_cursor_field_value: None,
        ext_ids: Default::default(),
        resolved_ext_ids: FxHashMap::default(),
    };
    let _ = eval_terminal(
        &mut ctx_tight,
        &desc_node,
        &TerminalSpec::Rows { fields: Some(title_only), preview_fields: Default::default() },
    )
    .unwrap();
    assert_eq!(ctx_tight.explain.rows_scanned, 3);

    // 3. `eval_score` `FuzzyLabel` fast path (uses GuidedFuzzyDfa on ready single-field Value index)
    // AND `eval_score_signal` `RankIndex` not-ready check (`!ctx.is_index_ready`).
    let mut noop_score = NoopReadRecorder;
    let mut ctx = ExecCtx {
        txn: &ro,
        schema: &sc,
        dbs: eng.dbs(),
        scope: None,
        collators: &collators,
        csr_cache: None,
        meta_cache: None,
        cached_strategy: None,
        order_plan_consumed: false,
        budgets: ExecBudgets::default(),
        recorder: &mut noop_score,
        explain: ExplainPlan::default(),
        heap_used: 0,
        raw_row_cache: FxHashMap::default(),
        visibility_cache: FxHashMap::default(),
        cache_raw_rows: true,
        regex_cache: FxHashMap::default(),
        force_unoptimized: false,
        last_page_ordinal: 0,
        last_emitted_pair: None,
        last_cursor_field_value: None,
        ext_ids: Default::default(),
        resolved_ext_ids: FxHashMap::default(),
    };
    let fuzzy = ScoreSpec::FuzzyLabel { field: title_fid, query: "alpha".into(), max_distance: 1 };
    let stream = eval_score(&mut ctx, &note_src, &fuzzy, None).unwrap();
    let hits = collect_all_pairs(&mut ctx, stream, 16).unwrap();
    assert_eq!(hits.len(), 1);
    assert!(
        ctx.explain.pushed_filters.iter().any(|s| s == "GuidedFuzzyDfa"),
        "ready single-field Value index must take GuidedFuzzyDfa fast path"
    );

    // Not-ready Rank index must return `ErrorCode::IndexNotReady`.
    let rank_err =
        eval_score_signal(&mut ctx, &note_src, &ScoreSpec::RankIndex { index_id: other_rank_id }, None, None)
            .unwrap_err();
    assert_eq!(rank_err.code, ErrorCode::IndexNotReady);

    // Mark `idx_other_rank` Ready, then verify:
    // (a) `RankIndex` succeeds when Ready (kills `delete !` on `!ctx.is_index_ready`), and
    // (b) `Fuse` over `Source(Type(Note))` with `RankIndex(Other)` returns empty (kills match-guard `-> true`).
    drop(ro);
    eng.run_maintenance_write(|txn, _schema, dbs| {
        write_build_state(txn, dbs, other_rank_id, &BuildState::Ready)?;
        Ok(())
    })
    .unwrap();
    let (ro2, sc2) = eng.begin_read_pinned().unwrap();
    let mut noop2 = NoopReadRecorder;
    let mut ctx2 = ExecCtx {
        txn: &ro2,
        schema: &sc2,
        dbs: eng.dbs(),
        scope: None,
        collators: &collators,
        csr_cache: None,
        meta_cache: None,
        cached_strategy: None,
        order_plan_consumed: false,
        budgets: ExecBudgets::default(),
        recorder: &mut noop2,
        explain: ExplainPlan::default(),
        heap_used: 0,
        raw_row_cache: FxHashMap::default(),
        visibility_cache: FxHashMap::default(),
        cache_raw_rows: true,
        regex_cache: FxHashMap::default(),
        force_unoptimized: false,
        last_page_ordinal: 0,
        last_emitted_pair: None,
        last_cursor_field_value: None,
        ext_ids: Default::default(),
        resolved_ext_ids: FxHashMap::default(),
    };
    let ready_hits =
        eval_score_signal(&mut ctx2, &note_src, &ScoreSpec::RankIndex { index_id: other_rank_id }, None, None).unwrap();
    assert!(!ready_hits.is_empty(), "ready rank index on Other should have entries");

    let fuse_spec = ScoreSpec::Fuse {
        inputs: vec![(ScoreSpec::RankIndex { index_id: other_rank_id }, 1.0)],
        method: FuseMethod::Rrf { k: 60.0 },
    };
    let fuse_stream = eval_score(&mut ctx2, &note_src, &fuse_spec, None).unwrap();
    let fuse_hits = collect_all_pairs(&mut ctx2, fuse_stream, 16).unwrap();
    assert!(fuse_hits.is_empty(), "Fuse on Note source must filter out Other rank hits");
}

#[test]
fn stage1c_shared_query_engine_isolates_caches_across_dbs_and_unscoped_bypass_and_count_guard() {
    use std::collections::BTreeMap;

    use elmdb_engine::{Engine, RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_projections::state::{BuildState, write_build_state};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_storage::DbFlags;
    use elmdb_wire::WireOp;

    let make_eng = |_path: &str, idx_field: &str, rows: &[(&str, &str, &str)]| {
        let store = SimKvStore::new(SimKvConfig::default());
        let eng = Engine::open(store, SimClock::new(1_000)).unwrap();
        let mut raw = RawSchema::default();
        let mut fields = BTreeMap::new();
        fields.insert("a".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
        fields.insert("b".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
        let mut indexes = BTreeMap::new();
        indexes.insert(
            "idx_primary".into(),
            RawIndex {
                kind: RawIndexKind::Value {
                    fields: vec![idx_field.into()],
                    unique: false,
                    store_ext_id: true,
                    include: vec![],
                    preview_field: None,
                },
            },
        );
        raw.types.insert("Item".into(), RawType { fields, indexes, ..Default::default() });
        let mut other_fields = BTreeMap::new();
        other_fields.insert("a".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
        raw.types.insert("Other".into(), RawType { fields: other_fields, ..Default::default() });
        eng.set_schema(&raw).unwrap();

        let ops: Vec<WireOp> = rows
            .iter()
            .map(|(id, a, b)| WireOp::Create {
                type_name: "Item".into(),
                external_id: Some((*id).into()),
                fields: vec![
                    ("a".into(), CanonicalValue::String((*a).into())),
                    ("b".into(), CanonicalValue::String((*b).into())),
                ],
            })
            .collect();
        eng.execute_batch(&ops).unwrap();

        let sc = eng.schema();
        let idx_def = sc.indexes.iter().find(|d| d.name == "idx_primary").unwrap().clone();
        let fid = sc.type_by_name("Item").unwrap().field_by_name(idx_field).unwrap().id;
        let keys: Vec<EntityKey> = rows.iter().map(|(id, _, _)| eng.get_row(id).unwrap().unwrap().key).collect();
        eng.run_maintenance_write(|txn, _schema, dbs| {
            let vdb = txn.open_subdb(&idx_def.tree_name(), DbFlags::DEFAULT)?;
            for k in &keys {
                let row = elmdb_engine::read_packed_row(txn, dbs, *k)?.unwrap();
                elmdb_projections::value::apply_delta(
                    txn,
                    dbs,
                    elmdb_projections::value::ValueIndexSpec {
                        db: vdb,
                        index_name: "idx_primary",
                        fields: &[fid],
                        unique: false,
                        store_ext_id: true,
                        include: &[],
                        preview_field: None,
                    },
                    *k,
                    None,
                    Some(&row),
                )?;
            }
            write_build_state(txn, dbs, idx_def.id, &BuildState::Ready)?;
            Ok(())
        })
        .unwrap();
        eng
    };

    // Two distinct engines with IDENTICAL (schema_epoch=1, maint_seq=1) and index id 1 on DIFFERENT fields (`a` vs `b`)!
    let eng_a = make_eng("/sim-a", "a", &[("a1", "hit", "miss"), ("a2", "hit", "miss")]);
    let eng_b = make_eng("/sim-b", "b", &[("b1", "hit", "miss"), ("b2", "other", "hit"), ("b3", "other", "hit")]);

    let qe = QueryEngine::new(64);
    let item_tid = eng_a.schema().type_by_name("Item").unwrap().id;
    let f_a = eng_a.schema().type_by_name("Item").unwrap().field_by_name("a").unwrap().id;
    let f_b = eng_b.schema().type_by_name("Item").unwrap().field_by_name("b").unwrap().id;
    let other_tid = eng_a.schema().type_by_name("Other").unwrap().id;

    let count_a_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: item_tid, include_trashed: false })),
            expr: FilterExpr::Eq(f_a, CanonicalValue::String("hit".into())),
        }),
        terminal: TerminalSpec::Count,
    });

    // Execute on Engine A (populates PlanCache with `chosen_index = Some(idx_primary)` + `use_count_pushdown = true`),
    // then execute IDENTICAL plan on Engine B (where `idx_primary` indexes `b`, NOT `a`!).
    let out_a = qe.execute(&eng_a, &count_a_plan, ExecBudgets::default()).unwrap();
    assert!(matches!(out_a.result, QueryResult::Count(2)));
    assert!(out_a.explain.access_path.starts_with("O1CountPushdown"));
    assert_eq!(out_a.explain.rows_scanned, 0);

    let out_b = qe.execute(&eng_b, &count_a_plan, ExecBudgets::default()).unwrap();
    assert!(
        matches!(out_b.result, QueryResult::Count(1)),
        "shared QueryEngine must not reuse Engine A's PlanCache entry on Engine B; got {:?}",
        out_b.result
    );
    assert!(
        !out_b.explain.access_path.starts_with("O1CountPushdown"),
        "Engine B has no index on field `a` and must not take O1CountPushdown"
    );

    // Unscoped `execute_with_dbs` must bypass PlanCache completely (`scope: None`).
    qe.clear_cache();
    let (ro_a, sc_a) = eng_a.begin_read_pinned().unwrap();
    let maint_a = elmdb_engine::read_maint_seq(&ro_a, &eng_a.dbs()).unwrap();
    let mut noop = NoopReadRecorder;
    let out_unscoped = qe
        .execute_with_dbs(
            &ro_a,
            eng_a.dbs(),
            &sc_a,
            &count_a_plan,
            ExecBudgets::default(),
            &mut noop,
            ExecMode::Optimized,
        )
        .unwrap();
    assert!(matches!(out_unscoped.result, QueryResult::Count(2)));
    assert_eq!(qe.cache_stats().entries, 0, "unscoped execute_with_dbs must not insert into PlanCache");

    // Directly verify the `Count` fast-path defense-in-depth guard at lines 1126-1131 rejects a poisoned
    // `PlanCache` entry whose `chosen_index` belongs to a different field (`f_b`), different type (`Other`),
    // or `include_trashed: true`.
    let idx_a_id = sc_a.indexes.iter().find(|d| d.name == "idx_primary").unwrap().id;
    let poisoned_strat = crate::CachedStrategy {
        access_label: "O1CountPushdown(poisoned)".into(),
        chosen_index: Some(idx_a_id),
        use_count_pushdown: true,
        order_plan: None,
        use_trigram_index: None,
    };
    let scope_a = eng_a.store_lock_scope_id();
    drop(ro_a);

    // 1. Mismatched field (`f_b` vs index on `f_a`): must NOT return 2 from index on `f_a`, must fall back and return 0!
    let wrong_field_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: item_tid, include_trashed: false })),
            expr: FilterExpr::Eq(f_b, CanonicalValue::String("hit".into())),
        }),
        terminal: TerminalSpec::Count,
    });
    qe.plan_cache
        .put(crate::PlanShapeKey::from_plan(scope_a, sc_a.epoch, maint_a, &wrong_field_plan), poisoned_strat.clone());
    let wrong_field_out = qe.execute(&eng_a, &wrong_field_plan, ExecBudgets::default()).unwrap();
    assert!(matches!(wrong_field_out.result, QueryResult::Count(0)));
    assert!(wrong_field_out.explain.rows_scanned > 0);

    // 2. Mismatched type (`Other` vs index on `Item`): must fall back and return 0!
    let wrong_type_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: other_tid, include_trashed: false })),
            expr: FilterExpr::Eq(f_a, CanonicalValue::String("hit".into())),
        }),
        terminal: TerminalSpec::Count,
    });
    qe.plan_cache
        .put(crate::PlanShapeKey::from_plan(scope_a, sc_a.epoch, maint_a, &wrong_type_plan), poisoned_strat.clone());
    let wrong_type_out = qe.execute(&eng_a, &wrong_type_plan, ExecBudgets::default()).unwrap();
    assert!(matches!(wrong_type_out.result, QueryResult::Count(0)));

    // 3. `include_trashed: true` must bypass O1CountPushdown even when `chosen_index` matches `(type_id, [field])`!
    let trashed_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: item_tid, include_trashed: true })),
            expr: FilterExpr::Eq(f_a, CanonicalValue::String("hit".into())),
        }),
        terminal: TerminalSpec::Count,
    });
    qe.plan_cache.put(crate::PlanShapeKey::from_plan(scope_a, sc_a.epoch, maint_a, &trashed_plan), poisoned_strat);
    let trashed_out = qe.execute(&eng_a, &trashed_plan, ExecBudgets::default()).unwrap();
    assert!(matches!(trashed_out.result, QueryResult::Count(2)));
    assert!(trashed_out.explain.rows_scanned > 0, "include_trashed: true must bypass O1CountPushdown");
}

#[test]
fn stage3a_covering_preview_zero_primary_gets_and_untruncated_order_cursor() {
    use elmdb_engine::{RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_projections::{BuildPolicy, ProjectionRegistry};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_storage::{KvBytes, KvRead, SubDbHandle};
    use elmdb_wire::WireOp;
    use std::cell::Cell;
    use std::sync::Arc;

    struct CountingReadTxn<'a, R: KvRead> {
        inner: &'a R,
        entities_db: SubDbHandle,
        entity_gets: Cell<usize>,
    }
    impl<R: KvRead> KvRead for CountingReadTxn<'_, R> {
        type Cursor<'b>
            = R::Cursor<'b>
        where
            Self: 'b;
        fn get(
            &self,
            db: SubDbHandle,
            key: &[u8],
        ) -> std::result::Result<Option<KvBytes<'_>>, elmdb_storage::StorageError> {
            if db == self.entities_db {
                self.entity_gets.set(self.entity_gets.get() + 1);
            }
            self.inner.get(db, key)
        }
        fn cursor(&self, db: SubDbHandle) -> std::result::Result<Self::Cursor<'_>, elmdb_storage::StorageError> {
            self.inner.cursor(db)
        }
        fn entries(&self, db: SubDbHandle) -> std::result::Result<u64, elmdb_storage::StorageError> {
            self.inner.entries(db)
        }
        fn open_subdb_existing(
            &self,
            name: &str,
            flags: elmdb_storage::DbFlags,
        ) -> std::result::Result<Option<SubDbHandle>, elmdb_storage::StorageError> {
            self.inner.open_subdb_existing(name, flags)
        }
        fn txnid(&self) -> u64 {
            self.inner.txnid()
        }
        fn is_integer_key(&self, db: SubDbHandle) -> std::result::Result<bool, elmdb_storage::StorageError> {
            self.inner.is_integer_key(db)
        }
    }

    let mut fields = BTreeMap::new();
    fields.insert("k".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    fields.insert("meta".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false });
    fields.insert("text".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false });

    let mut indexes = BTreeMap::new();
    // Two tied single-field covering indexes on `k` (kills `BestSingleCovering` `> -> >=` tie-break!).
    indexes.insert(
        "idx_a".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["k".into()],
                unique: false,
                store_ext_id: true,
                include: vec!["meta".into(), "text".into()],
                preview_field: Some(("text".into(), 100)),
            },
        },
    );
    indexes.insert(
        "idx_b".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["k".into()],
                unique: false,
                store_ext_id: true,
                include: vec!["meta".into(), "text".into()],
                preview_field: Some(("text".into(), 100)),
            },
        },
    );
    let schema = RawSchema {
        types: BTreeMap::from([(
            "Doc".into(),
            RawType { fields, indexes, additional_fields: false, ..Default::default() },
        )]),
        relations: BTreeMap::new(),
    };
    let store = SimKvStore::new(SimKvConfig::default());
    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let eng = Engine::open_with_options(store, SimClock::default(), reg as _, false).unwrap();
    eng.set_schema(&schema).unwrap();

    // Row 1: emoji right at byte 98 so `DeferredWithPreview` has len=98 (< idx_max=100, `preview_trimmed == false`).
    // Row 2: metadata-heavy so `preview_trimmed == true` (trimmed preview < 100 B).
    let emoji_text = format!("{}🦀{}", "x".repeat(98), "y".repeat(2000));
    eng.execute_batch(&[
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d1".into()),
            fields: vec![
                ("k".into(), CanonicalValue::String("alpha-001".into())),
                ("meta".into(), CanonicalValue::String("ok".into())),
                ("text".into(), CanonicalValue::String(emoji_text)),
            ],
        },
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d2".into()),
            fields: vec![
                ("k".into(), CanonicalValue::String("alpha-002".into())),
                ("meta".into(), CanonicalValue::String("m".repeat(800))),
                ("text".into(), CanonicalValue::String("z".repeat(2000))),
            ],
        },
    ])
    .unwrap();

    let td = eng.schema().type_by_name("Doc").unwrap().clone();
    let f_k = td.field_by_name("k").unwrap().id;
    let f_text = td.field_by_name("text").unwrap().id;
    let qe = QueryEngine::default();
    let (ro, sc) = eng.begin_read_pinned().unwrap();

    // 1. Covering preview on `d1` (emoji boundary, `preview_trimmed == false`) must do 0 primary entity gets
    //    for `cap = 0`, `cap = 50`, `cap = 98` (exact p.len()), `cap = 99` (< idx_max), and `cap = 100` (== idx_max),
    //    and MUST fetch primary (1 entity get) for `cap = 101` (> idx_max)!
    let mut fm = FieldMask::empty();
    fm.insert(f_k);
    fm.insert(f_text);
    for (cap, expect_gets) in [(0u16, 0usize), (50, 0), (98, 0), (99, 0), (100, 0), (101, 1)] {
        let mut previews = BTreeMap::new();
        previews.insert(f_text, cap);
        let plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(LogicalNode::Filter {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: false })),
                    expr: FilterExpr::Eq(f_k, CanonicalValue::String("alpha-001".into())),
                }),
                order: OrderSpec::Field { field: f_k, dir: OrderDir::Asc, locale: None },
                after: None,
                limit: Some(1),
            }),
            terminal: TerminalSpec::Rows { fields: Some(fm.clone()), preview_fields: previews },
        });
        let c_ro = CountingReadTxn { inner: &ro, entities_db: eng.dbs().entities, entity_gets: Cell::new(0) };
        let out = qe.execute_in_txn(&eng, &c_ro, &sc, &plan, ExecBudgets::default(), &mut NoopReadRecorder).unwrap();
        assert_eq!(c_ro.entity_gets.get(), expect_gets, "entity_gets mismatch for cap={cap}");
        let QueryResult::Rows(rows) = out.result else { panic!("expected Rows") };
        assert_eq!(rows.len(), 1);
        let expected_len = match cap {
            0 => 0,
            50 => 50,
            98..=100 => 98, // 4-byte emoji at byte 98..102 not split!
            101 => 98,      // emoji at 98..102 still does not fit in 101 B!
            _ => unreachable!(),
        };
        let CanonicalValue::String(s) = &rows[0].fields[&f_text] else { panic!("expected String") };
        assert_eq!(s.len(), expected_len, "preview len mismatch at cap={cap}");
    }

    // 1b. Covering preview on `d2` (`preview_trimmed == true`, trimmed len L = 84 < idx_max = 100):
    //     cap = 83 (0 gets, kills `>= -> ==`), cap = 84 (0 gets, kills `>= -> >`), cap = 85 (1 get)!
    for (cap, expect_gets) in [(83u16, 0usize), (84, 0), (85, 1)] {
        let mut previews = BTreeMap::new();
        previews.insert(f_text, cap);
        let plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(LogicalNode::Filter {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: false })),
                    expr: FilterExpr::Eq(f_k, CanonicalValue::String("alpha-002".into())),
                }),
                order: OrderSpec::Field { field: f_k, dir: OrderDir::Asc, locale: None },
                after: None,
                limit: Some(1),
            }),
            terminal: TerminalSpec::Rows { fields: Some(fm.clone()), preview_fields: previews },
        });
        let c_ro = CountingReadTxn { inner: &ro, entities_db: eng.dbs().entities, entity_gets: Cell::new(0) };
        let out = qe.execute_in_txn(&eng, &c_ro, &sc, &plan, ExecBudgets::default(), &mut NoopReadRecorder).unwrap();
        assert_eq!(c_ro.entity_gets.get(), expect_gets, "d2 trimmed preview entity_gets mismatch for cap={cap}");
        let QueryResult::Rows(rows) = out.result else { panic!("expected Rows") };
        assert_eq!(rows.len(), 1);
        let CanonicalValue::String(s) = &rows[0].fields[&f_text] else { panic!("expected String") };
        assert_eq!(s.len(), cap as usize, "d2 trimmed preview len mismatch at cap={cap}");
    }

    // 2. Tied single-field covering indexes deterministically pick `idx_a` first (`>` not `>=`),
    //    AND ordering by a field ALSO present in `preview_fields` keeps `next_cursor` UNTRUNCATED!
    let mut key_previews = BTreeMap::new();
    key_previews.insert(f_k, 5);
    let page1_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: false })),
            order: OrderSpec::Field { field: f_k, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(1),
        }),
        terminal: TerminalSpec::Rows { fields: Some(fm.clone()), preview_fields: key_previews.clone() },
    });
    let p1 = qe.execute_in_txn(&eng, &ro, &sc, &page1_plan, ExecBudgets::default(), &mut NoopReadRecorder).unwrap();
    assert_eq!(p1.explain.order_pushdown.as_deref(), Some("idx_a"));
    // In a full sort the hydration pass itself must preserve the full
    // boundary before projecting the shortened row.
    let scan = qe
        .execute_in_txn_with_mode(
            &eng,
            &ro,
            &sc,
            &page1_plan,
            ExecBudgets::default(),
            &mut NoopReadRecorder,
            ExecMode::ForceUnoptimizedScan,
        )
        .unwrap();
    assert_eq!(scan.result, p1.result);
    assert_eq!(scan.next_cursor, p1.next_cursor);
    let QueryResult::Rows(r1) = &p1.result else { panic!("expected Rows") };
    assert_eq!(r1[0].fields.get(&f_k), Some(&CanonicalValue::String("alpha".into())));
    let next_cur = p1.next_cursor.expect("expected next_cursor");
    assert_eq!(
        next_cur,
        Cursor::Field { value: CanonicalValue::String("alpha-001".into()), key: r1[0].key },
        "next_cursor must hold untruncated order field value even when order field is in preview_fields"
    );
    // Page 2 resumes cleanly from the untruncated cursor and returns `d2`!
    let page2_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: false })),
            order: OrderSpec::Field { field: f_k, dir: OrderDir::Asc, locale: None },
            after: Some(next_cur),
            limit: Some(1),
        }),
        terminal: TerminalSpec::Rows { fields: Some(fm), preview_fields: key_previews },
    });
    let p2 = qe.execute_in_txn(&eng, &ro, &sc, &page2_plan, ExecBudgets::default(), &mut NoopReadRecorder).unwrap();
    let QueryResult::Rows(r2) = p2.result else { panic!("expected Rows") };
    assert_eq!(r2.len(), 1);
    assert_eq!(r2[0].id, "d2");
    drop(ro);

    // `> 240 B` `cut` order field ALSO in `preview_fields` (`decode_compound_column_for_cursor` returns `None`,
    // exercising `else if !preview_fields.contains_key(&of)` in `CoveringRows`) MUST keep `next_cursor` untruncated!
    let cut_k = "z".repeat(260);
    eng.execute_batch(&[WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some("d-cut-k".into()),
        fields: vec![
            ("k".into(), CanonicalValue::String(cut_k.clone())),
            ("text".into(), CanonicalValue::String("body".into())),
        ],
    }])
    .unwrap();
    let (ro_ck, sc_ck) = eng.begin_read_pinned().unwrap();
    let mut fm_ck = FieldMask::empty();
    fm_ck.insert(f_k);
    let mut prev_ck = BTreeMap::new();
    prev_ck.insert(f_k, 5);
    let cut_prev_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: false })),
            order: OrderSpec::Field { field: f_k, dir: OrderDir::Desc, locale: None },
            after: None,
            limit: Some(1),
        }),
        terminal: TerminalSpec::Rows { fields: Some(fm_ck), preview_fields: prev_ck },
    });
    let out_ck =
        qe.execute_in_txn(&eng, &ro_ck, &sc_ck, &cut_prev_plan, ExecBudgets::default(), &mut NoopReadRecorder).unwrap();
    let QueryResult::Rows(r_ck) = &out_ck.result else { panic!("expected Rows") };
    assert_eq!(r_ck[0].fields.get(&f_k), Some(&CanonicalValue::String("zzzzz".into())));
    assert_eq!(
        out_ck.next_cursor,
        Some(Cursor::Field { value: CanonicalValue::String(cut_k), key: r_ck[0].key }),
        "cut order field with preview_fields must keep full 260 B string in next_cursor"
    );
}

#[test]
fn stage3b_covering_minmax_types_merge_isnull_and_topk_refund() {
    use elmdb_engine::{RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_projections::{BuildPolicy, ProjectionRegistry};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_wire::WireOp;

    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::new(1_000);
    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let eng = Engine::open_with_options(store, clock, reg, false).unwrap();

    let raw = RawSchema {
        types: BTreeMap::from([
            (
                "M".into(),
                RawType {
                    fields: BTreeMap::from([
                        ("n".into(), RawField { kind: RawFieldKind::Integer, optional: true, nullable: true }),
                        ("s".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true }),
                        ("a".into(), RawField { kind: RawFieldKind::Any, optional: true, nullable: true }),
                    ]),
                    indexes: BTreeMap::from([
                        (
                            "by_n".into(),
                            RawIndex {
                                kind: RawIndexKind::Value {
                                    fields: vec!["n".into()],
                                    unique: false,
                                    store_ext_id: true,
                                    include: vec![],
                                    preview_field: None,
                                },
                            },
                        ),
                        (
                            "by_s".into(),
                            RawIndex {
                                kind: RawIndexKind::Value {
                                    fields: vec!["s".into()],
                                    unique: false,
                                    store_ext_id: true,
                                    include: vec![],
                                    preview_field: None,
                                },
                            },
                        ),
                        (
                            "by_a".into(),
                            RawIndex {
                                kind: RawIndexKind::Value {
                                    fields: vec!["a".into()],
                                    unique: false,
                                    store_ext_id: true,
                                    include: vec![],
                                    preview_field: None,
                                },
                            },
                        ),
                    ]),
                    ..Default::default()
                },
            ),
            (
                "A".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "label".into(),
                        RawField { kind: RawFieldKind::String, optional: false, nullable: false },
                    )]),
                    indexes: BTreeMap::from([(
                        "ord_label".into(),
                        RawIndex {
                            kind: RawIndexKind::Order {
                                field: "label".into(),
                                locale: "en".into(),
                                store_ext_id: true,
                            },
                        },
                    )]),
                    ..Default::default()
                },
            ),
            (
                "B".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "label".into(),
                        RawField { kind: RawFieldKind::String, optional: false, nullable: false },
                    )]),
                    ..Default::default()
                },
            ),
            (
                "C".into(),
                RawType {
                    fields: BTreeMap::from([
                        ("k".into(), RawField { kind: RawFieldKind::Integer, optional: false, nullable: false }),
                        ("v".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false }),
                    ]),
                    indexes: BTreeMap::from([(
                        "by_kv".into(),
                        RawIndex {
                            kind: RawIndexKind::Value {
                                fields: vec!["k".into(), "v".into()],
                                unique: false,
                                store_ext_id: true,
                                include: vec![],
                                preview_field: None,
                            },
                        },
                    )]),
                    ..Default::default()
                },
            ),
            (
                "H".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "lines".into(),
                        RawField {
                            kind: RawFieldKind::List { of: Box::new(RawFieldKind::String) },
                            optional: false,
                            nullable: false,
                        },
                    )]),
                    indexes: BTreeMap::from([(
                        "txt_lines".into(),
                        RawIndex { kind: RawIndexKind::Text { fields: vec![("lines".into(), 1)] } },
                    )]),
                    ..Default::default()
                },
            ),
        ]),
        relations: BTreeMap::new(),
    };
    eng.set_schema(&raw).unwrap();

    let qe = QueryEngine::new(64);
    let sc = eng.schema();
    let td_m = sc.type_by_name("M").unwrap();
    let td_a = sc.type_by_name("A").unwrap();
    let td_b = sc.type_by_name("B").unwrap();
    let f_n = td_m.field_by_name("n").unwrap().id;
    let f_s = td_m.field_by_name("s").unwrap().id;
    let f_a = td_m.field_by_name("a").unwrap().id;

    // 1. Empty table CoveringMinMax returns (None, None) with 0 entity_gets.
    {
        let (ro, sc) = eng.begin_read_pinned().unwrap();
        let plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td_m.id, include_trashed: false })),
            terminal: TerminalSpec::MinMax(f_n),
        });
        let out = qe.execute_in_txn(&eng, &ro, &sc, &plan, ExecBudgets::default(), &mut NoopReadRecorder).unwrap();
        assert!(out.explain.pushed_filters.iter().any(|s| s == "CoveringMinMax"));
        assert_eq!(out.result, QueryResult::MinMax { min: None, max: None });
    }

    // Seed mixed values: nulls, ints, >448 B long strings (forcing TAG_LONG fallback on `s`), and mixed `Any` types.
    let long_s = format!("zzz-{}", "x".repeat(460));
    eng.execute_batch(&[
        WireOp::Create {
            type_name: "M".into(),
            external_id: Some("m-null".into()),
            fields: vec![("n".into(), CanonicalValue::Null), ("s".into(), CanonicalValue::Null)],
        },
        WireOp::Create {
            type_name: "M".into(),
            external_id: Some("m-1".into()),
            fields: vec![
                ("n".into(), CanonicalValue::Int(-10)),
                ("s".into(), CanonicalValue::String("beta".into())),
                ("a".into(), CanonicalValue::Int(100)),
            ],
        },
        WireOp::Create {
            type_name: "M".into(),
            external_id: Some("m-2".into()),
            fields: vec![
                ("n".into(), CanonicalValue::Int(42)),
                ("s".into(), CanonicalValue::String(long_s.clone())),
                ("a".into(), CanonicalValue::String("str-after-int".into())),
            ],
        },
        WireOp::Create {
            type_name: "M".into(),
            external_id: Some("m-3".into()),
            fields: vec![
                ("n".into(), CanonicalValue::Int(7)),
                ("s".into(), CanonicalValue::String("alpha".into())),
                ("a".into(), CanonicalValue::Bool(true)),
            ],
        },
        WireOp::Create {
            type_name: "A".into(),
            external_id: Some("a1".into()),
            fields: vec![("label".into(), CanonicalValue::String("a-one".into()))],
        },
        WireOp::Create {
            type_name: "B".into(),
            external_id: Some("b1".into()),
            fields: vec![("label".into(), CanonicalValue::String("b-one".into()))],
        },
        WireOp::Create {
            type_name: "A".into(),
            external_id: Some("a2".into()),
            fields: vec![("label".into(), CanonicalValue::String("a-two".into()))],
        },
    ])
    .unwrap();

    let (ro, sc) = eng.begin_read_pinned().unwrap();

    // 2. Homogeneous integer MinMax uses CoveringMinMax (min=-10, max=42).
    let plan_n = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td_m.id, include_trashed: false })),
        terminal: TerminalSpec::MinMax(f_n),
    });
    let out_n = qe.execute_in_txn(&eng, &ro, &sc, &plan_n, ExecBudgets::default(), &mut NoopReadRecorder).unwrap();
    assert!(out_n.explain.pushed_filters.iter().any(|s| s == "CoveringMinMax"));
    assert_eq!(
        out_n.result,
        QueryResult::MinMax { min: Some(CanonicalValue::Int(-10)), max: Some(CanonicalValue::Int(42)) }
    );

    // 3. String index with a >240 B `cut` entry STAYS on `CoveringMinMax` and resolves exact long max!
    let plan_s = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td_m.id, include_trashed: false })),
        terminal: TerminalSpec::MinMax(f_s),
    });
    let out_s = qe.execute_in_txn(&eng, &ro, &sc, &plan_s, ExecBudgets::default(), &mut NoopReadRecorder).unwrap();
    assert!(
        out_s.explain.pushed_filters.iter().any(|s| s == "CoveringMinMax"),
        "CoveringMinMax must stay active even when >240 B cut strings exist: {:?}",
        out_s.explain
    );
    assert_eq!(
        out_s.result,
        QueryResult::MinMax {
            min: Some(CanonicalValue::String("alpha".into())),
            max: Some(CanonicalValue::String(long_s.clone())),
        }
    );

    // Multi-row `> 240 B` `cut` tie groups at BOTH `min` and `max` boundaries in `CoveringMinMax`
    // (kills `== -> !=` on `compare_values_total(&v, b) == target_ord`!):
    drop(ro);
    let min_cut_hi = format!("\0{}-2", "A".repeat(250));
    let min_cut_lo = format!("\0{}-1", "A".repeat(250));
    let max_cut_hi = format!("{}-z", long_s);
    eng.execute_batch(&[
        WireOp::Create {
            type_name: "M".into(),
            external_id: Some("m-min-cut-2".into()),
            fields: vec![("s".into(), CanonicalValue::String(min_cut_hi))],
        },
        WireOp::Create {
            type_name: "M".into(),
            external_id: Some("m-min-cut-1".into()),
            fields: vec![("s".into(), CanonicalValue::String(min_cut_lo.clone()))],
        },
        WireOp::Create {
            type_name: "M".into(),
            external_id: Some("m-max-cut-2".into()),
            fields: vec![("s".into(), CanonicalValue::String(max_cut_hi.clone()))],
        },
    ])
    .unwrap();
    let (ro_mm, sc_mm) = eng.begin_read_pinned().unwrap();
    let out_s2 =
        qe.execute_in_txn(&eng, &ro_mm, &sc_mm, &plan_s, ExecBudgets::default(), &mut NoopReadRecorder).unwrap();
    assert!(out_s2.explain.pushed_filters.iter().any(|s| s == "CoveringMinMax"));
    assert_eq!(
        out_s2.result,
        QueryResult::MinMax {
            min: Some(CanonicalValue::String(min_cut_lo)),
            max: Some(CanonicalValue::String(max_cut_hi)),
        }
    );
    drop(ro_mm);
    // Clean up the 3 extra `M` rows so downstream assertions on `M` see the original 4 rows:
    eng.execute_batch(&[
        WireOp::Destroy { target: elmdb_wire::EntityTarget::ExternalId("m-min-cut-2".into()) },
        WireOp::Destroy { target: elmdb_wire::EntityTarget::ExternalId("m-min-cut-1".into()) },
        WireOp::Destroy { target: elmdb_wire::EntityTarget::ExternalId("m-max-cut-2".into()) },
    ])
    .unwrap();
    let (ro, sc) = eng.begin_read_pinned().unwrap();

    // 4. Heterogeneous `Any` field does NOT use CoveringMinMax (falls back to scan cleanly).
    let plan_a = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td_m.id, include_trashed: false })),
        terminal: TerminalSpec::MinMax(f_a),
    });
    let out_a = qe.execute_in_txn(&eng, &ro, &sc, &plan_a, ExecBudgets::default(), &mut NoopReadRecorder).unwrap();
    assert!(!out_a.explain.pushed_filters.iter().any(|s| s == "CoveringMinMax"));

    // 5. `IsNull` and `Eq(Null)` both push down directly to `by_n` (`TAG_MAIN` `PART_NULL`) and return `m-null`.
    let m_null_key = eng.get_row("m-null").unwrap().unwrap().key;
    for expr in [FilterExpr::IsNull(f_n), FilterExpr::Eq(f_n, CanonicalValue::Null)] {
        let plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td_m.id, include_trashed: false })),
                expr,
            }),
            terminal: TerminalSpec::Ids,
        });
        let out = qe.execute_in_txn(&eng, &ro, &sc, &plan, ExecBudgets::default(), &mut NoopReadRecorder).unwrap();
        assert!(
            out.explain
                .pushed_filters
                .iter()
                .any(|s| s == "ValueStream(by_n)" || s == "ValueIsNull(by_n)" || s == "CompoundValue(by_n)"),
            "expected TAG_MAIN PART_NULL pushdown on by_n, got {:?}",
            out.explain.pushed_filters
        );
        let QueryResult::Ids(ids) = out.result else { panic!("expected Ids") };
        assert_eq!(ids, vec![m_null_key]);
    }

    // 6. Streaming `TypesMerge` + `TypesKeyOrder` yields sorted entity keys across A and B,
    //    and keyset `after: Cursor::EntityKey(...)` resumes cleanly.
    let plan_tm = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Types {
                type_ids: vec![td_a.id, td_b.id],
                include_trashed: false,
            })),
            order: OrderSpec::EntityKey(OrderDir::Asc),
            after: None,
            limit: Some(2),
        }),
        terminal: TerminalSpec::Ids,
    });
    let out_tm = qe.execute_in_txn(&eng, &ro, &sc, &plan_tm, ExecBudgets::default(), &mut NoopReadRecorder).unwrap();
    assert!(
        out_tm.explain.pushed_filters.iter().any(|s| s == "TypesKeyOrder"),
        "expected TypesKeyOrder pushdown, got {:?}",
        out_tm.explain.pushed_filters
    );
    assert!(out_tm.explain.batches_pulled >= 1, "TypesMerge must increment batches_pulled");
    let k_a1 = eng.get_row("a1").unwrap().unwrap().key;
    let k_b1 = eng.get_row("b1").unwrap().unwrap().key;
    let k_a2 = eng.get_row("a2").unwrap().unwrap().key;
    assert!(k_a1 < k_b1 && k_b1 < k_a2);
    let QueryResult::Ids(tm_ids) = out_tm.result else { panic!("expected Ids") };
    assert_eq!(tm_ids, vec![k_a1, k_b1]);
    let plan_tm_p2 = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Types {
                type_ids: vec![td_a.id, td_b.id],
                include_trashed: false,
            })),
            order: OrderSpec::EntityKey(OrderDir::Asc),
            after: Some(Cursor::EntityKey(tm_ids[0])),
            limit: Some(2),
        }),
        terminal: TerminalSpec::Ids,
    });
    let out_tm_p2 =
        qe.execute_in_txn(&eng, &ro, &sc, &plan_tm_p2, ExecBudgets::default(), &mut NoopReadRecorder).unwrap();
    assert!(out_tm_p2.explain.pushed_filters.iter().any(|s| s == "TypesKeyOrder"));
    let QueryResult::Ids(tm_ids_p2) = out_tm_p2.result else { panic!("expected Ids") };
    assert_eq!(tm_ids_p2, vec![k_b1, k_a2]);

    // 6b. Streaming `OrderIndex` increments `batches_pulled` (`+= -> *=` mutant guard).
    let f_a_label = td_a.field_by_name("label").unwrap().id;
    let plan_ord = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td_a.id, include_trashed: false })),
            order: OrderSpec::Field { field: f_a_label, dir: OrderDir::Asc, locale: Some("en".into()) },
            after: None,
            limit: Some(2),
        }),
        terminal: TerminalSpec::Ids,
    });
    let out_ord = qe.execute_in_txn(&eng, &ro, &sc, &plan_ord, ExecBudgets::default(), &mut NoopReadRecorder).unwrap();
    assert_eq!(out_ord.explain.order_pushdown.as_deref(), Some("ord_label"));
    assert!(out_ord.explain.batches_pulled >= 1, "OrderIndex stream must increment batches_pulled");

    // Keep these values below FIELD_ZSTD_THRESHOLD to isolate the TopK
    // replacement arithmetic from the separate decompression scratch limit.
    // One slot grows to 256 B, shrinks to 57 B and grows to 276 B.
    // Collecting the last pair costs 16 B and reuses the retained boundary.
    drop(ro);
    eng.execute_batch(&[
        WireOp::Destroy { target: elmdb_wire::EntityTarget::ExternalId("b1".into()) },
        WireOp::Create {
            type_name: "B".into(),
            external_id: Some("b-big".into()),
            fields: vec![("label".into(), CanonicalValue::String("z".repeat(200)))],
        },
        WireOp::Create {
            type_name: "B".into(),
            external_id: Some("b-tiny".into()),
            fields: vec![("label".into(), CanonicalValue::String("m".into()))],
        },
        WireOp::Create {
            type_name: "B".into(),
            external_id: Some("b-grow".into()),
            fields: vec![("label".into(), CanonicalValue::String("a".repeat(220)))],
        },
    ])
    .unwrap();
    let (ro, sc) = eng.begin_read_pinned().unwrap();
    let f_b_label = sc.type_by_name("B").unwrap().field_by_name("label").unwrap().id;
    let plan_topk_exact = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td_b.id, include_trashed: false })),
            order: OrderSpec::Field { field: f_b_label, dir: OrderDir::Asc, locale: Some("en".into()) },
            after: None,
            limit: Some(1),
        }),
        terminal: TerminalSpec::Ids,
    });
    let out_tk_ok = qe
        .execute_in_txn(
            &eng,
            &ro,
            &sc,
            &plan_topk_exact,
            ExecBudgets { max_heap_bytes: 292, ..ExecBudgets::default() },
            &mut NoopReadRecorder,
        )
        .unwrap();
    let QueryResult::Ids(tk_ids) = out_tk_ok.result else { panic!("expected Ids") };
    assert_eq!(tk_ids.len(), 1);
    let err_tk_mid = qe
        .execute_in_txn(
            &eng,
            &ro,
            &sc,
            &plan_topk_exact,
            ExecBudgets { max_heap_bytes: 291, ..ExecBudgets::default() },
            &mut NoopReadRecorder,
        )
        .unwrap_err();
    assert_eq!(err_tk_mid.code, ErrorCode::ResourceLimit);

    // 8. `materialize_hits` enforces exact `max_heap_bytes` (kills `+ -> -` on `ext_id.len()` at
    //    both loaded_rows and proj_row charges, plus `+= -> *=` on `rows_scanned`).
    //    64 for pairs + 896 for each of loaded and projected rows + four output slots.
    let slots = 4 * size_of::<HitOutput>();
    let plain_hits = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td_m.id, include_trashed: false })),
        terminal: TerminalSpec::Hits { fields: None, highlights: false },
    });
    let run_plain = |max_heap_bytes| {
        qe.execute_in_txn(
            &eng,
            &ro,
            &sc,
            &plain_hits,
            ExecBudgets { max_heap_bytes, ..ExecBudgets::default() },
            &mut NoopReadRecorder,
        )
    };
    assert_eq!(run_plain(64 + slots - 1).unwrap_err().code, ErrorCode::ResourceLimit);
    assert!(matches!(run_plain(64 + slots).unwrap().result, QueryResult::Hits(hits) if hits.len() == 4));
    let mut fm_s = FieldMask::empty();
    fm_s.insert(f_s);
    let plan_hits = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td_m.id, include_trashed: false })),
        terminal: TerminalSpec::Hits { fields: Some(fm_s), highlights: false },
    });
    let ok_hits = qe
        .execute_in_txn(
            &eng,
            &ro,
            &sc,
            &plan_hits,
            ExecBudgets { max_heap_bytes: 1_856 + slots, ..ExecBudgets::default() },
            &mut NoopReadRecorder,
        )
        .unwrap();
    assert_eq!(ok_hits.explain.rows_scanned, 4);
    let QueryResult::Hits(hits) = ok_hits.result else { panic!("expected Hits") };
    assert_eq!(hits.len(), 4);
    let too_tight = ExecBudgets { max_heap_bytes: 1_852 + slots, ..ExecBudgets::default() };
    let err_hits = qe.execute_in_txn(&eng, &ro, &sc, &plan_hits, too_tight, &mut NoopReadRecorder).unwrap_err();
    assert_eq!(err_hits.code, ErrorCode::ResourceLimit);

    // 9. `Range` `need_long` predicate (`!is_single || low_is_str || high_is_str`) with >448 B `TAG_LONG` rows:
    //    (a) single-field `M.by_s` one-sided `low=Some("y"), high=None` -> includes `m-2` (`long_s`)
    //    (b) single-field `M.by_s` one-sided `low=None, high=Some("zzzz")` -> includes `m-2` (`long_s`)
    //    (c) compound `(k: Int, v: String)` `C.by_kv` `Int` range while `v` is >448 B -> includes `c1`
    drop(ro);
    eng.execute_batch(&[
        WireOp::Create {
            type_name: "A".into(),
            external_id: Some("a-trash".into()),
            fields: vec![("label".into(), CanonicalValue::String("a-trashed".into()))],
        },
        WireOp::Trash { target: elmdb_wire::EntityTarget::ExternalId("a-trash".into()) },
        WireOp::Create {
            type_name: "C".into(),
            external_id: Some("c1".into()),
            fields: vec![("k".into(), CanonicalValue::Int(5)), ("v".into(), CanonicalValue::String("p".repeat(460)))],
        },
        WireOp::Create {
            type_name: "C".into(),
            external_id: Some("c2".into()),
            fields: vec![("k".into(), CanonicalValue::Int(99)), ("v".into(), CanonicalValue::String("q".repeat(460)))],
        },
        WireOp::Create {
            type_name: "H".into(),
            external_id: Some("h1".into()),
            fields: vec![(
                "lines".into(),
                CanonicalValue::Array(vec![
                    CanonicalValue::String("alpha beta gamma ab你好".into()),
                    CanonicalValue::String("beta gamma".into()),
                ]),
            )],
        },
    ])
    .unwrap();
    let (ro, sc) = eng.begin_read_pinned().unwrap();
    let td_c = sc.type_by_name("C").unwrap();
    let f_ck = td_c.field_by_name("k").unwrap().id;
    let td_h = sc.type_by_name("H").unwrap();
    let txt_h_id = sc.indexes.iter().find(|i| i.type_id == td_h.id && i.name == "txt_lines").unwrap().id;

    // 9a. ForceUnoptimizedScan `TypesMerge` skips trashed `a-trash` cleanly (kills `+=` mutant on `pending_pos`).
    let plan_types_unopt = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::Types {
            type_ids: vec![td_a.id, td_b.id],
            include_trashed: false,
        })),
        terminal: TerminalSpec::Ids,
    });
    let out_tu = qe
        .execute_in_txn_with_mode(
            &eng,
            &ro,
            &sc,
            &plan_types_unopt,
            ExecBudgets::default(),
            &mut NoopReadRecorder,
            ExecMode::ForceUnoptimizedScan,
        )
        .unwrap();
    let QueryResult::Ids(tu_ids) = out_tu.result else { panic!("expected Ids") };
    assert_eq!(tu_ids.len(), 5, "2 live A + 3 live B, excluding trashed a-trash");

    // 9b. Short exact `Eq` skips `TAG_LONG` (keeping `count_pushdown == true` even with `long_s` in `TAG_LONG`),
    //     while one-sided low/high String ranges on single-col `by_s` and Int range on compound `by_kv` scan `TAG_LONG`.
    let plan_short_eq_cnt = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td_m.id, include_trashed: false })),
            expr: FilterExpr::Eq(f_s, CanonicalValue::String("beta".into())),
        }),
        terminal: TerminalSpec::Count,
    });
    let out_short_eq_cnt =
        qe.execute_in_txn(&eng, &ro, &sc, &plan_short_eq_cnt, ExecBudgets::default(), &mut NoopReadRecorder).unwrap();
    assert_eq!(out_short_eq_cnt.result, QueryResult::Count(1));
    assert!(
        out_short_eq_cnt.explain.count_pushdown,
        "short exact Eq count must stay on covering count pushdown even when TAG_LONG is populated"
    );

    let plan_r_lo = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td_m.id, include_trashed: false })),
            expr: FilterExpr::Range { field: f_s, low: Some((CanonicalValue::String("y".into()), true)), high: None },
        }),
        terminal: TerminalSpec::Ids,
    });
    let QueryResult::Ids(r_lo_ids) =
        qe.execute_in_txn(&eng, &ro, &sc, &plan_r_lo, ExecBudgets::default(), &mut NoopReadRecorder).unwrap().result
    else {
        panic!("expected Ids")
    };
    assert_eq!(r_lo_ids.len(), 1, "one-sided low String range must include TAG_LONG m-2");

    let plan_r_hi = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td_m.id, include_trashed: false })),
            expr: FilterExpr::Range {
                field: f_s,
                low: None,
                high: Some((CanonicalValue::String("zzzz".into()), true)),
            },
        }),
        terminal: TerminalSpec::Ids,
    });
    let QueryResult::Ids(r_hi_ids) =
        qe.execute_in_txn(&eng, &ro, &sc, &plan_r_hi, ExecBudgets::default(), &mut NoopReadRecorder).unwrap().result
    else {
        panic!("expected Ids")
    };
    assert_eq!(r_hi_ids.len(), 3, "one-sided high String range must include TAG_LONG m-2 plus alpha & beta");

    let plan_r_cmp = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td_c.id, include_trashed: false })),
            expr: FilterExpr::Range {
                field: f_ck,
                low: Some((CanonicalValue::Int(1), true)),
                high: Some((CanonicalValue::Int(10), true)),
            },
        }),
        terminal: TerminalSpec::Ids,
    });
    let QueryResult::Ids(r_cmp_ids) =
        qe.execute_in_txn(&eng, &ro, &sc, &plan_r_cmp, ExecBudgets::default(), &mut NoopReadRecorder).unwrap().result
    else {
        panic!("expected Ids")
    };
    assert_eq!(r_cmp_ids.len(), 1, "compound (Int, String) range must scan TAG_LONG and filter out c2");

    // 9c. Compound-index leading-col `Eq` & `In` with non-matching `TAG_LONG` row `c2` (kills `!is_single`
    //     and `keys.len() != before` mutants), plus single-col `In` containing a >448 B `long_s` (kills `has_long`).
    let plan_eq_cmp = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td_c.id, include_trashed: false })),
            expr: FilterExpr::Eq(f_ck, CanonicalValue::Int(5)),
        }),
        terminal: TerminalSpec::Ids,
    });
    let QueryResult::Ids(eq_cmp_ids) =
        qe.execute_in_txn(&eng, &ro, &sc, &plan_eq_cmp, ExecBudgets::default(), &mut NoopReadRecorder).unwrap().result
    else {
        panic!("expected Ids")
    };
    assert_eq!(eq_cmp_ids.len(), 1, "compound Eq must include TAG_LONG c1 and filter out c2");

    let plan_in_cmp = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td_c.id, include_trashed: false })),
            expr: FilterExpr::In(f_ck, vec![CanonicalValue::Int(5)]),
        }),
        terminal: TerminalSpec::Ids,
    });
    let QueryResult::Ids(in_cmp_ids) =
        qe.execute_in_txn(&eng, &ro, &sc, &plan_in_cmp, ExecBudgets::default(), &mut NoopReadRecorder).unwrap().result
    else {
        panic!("expected Ids")
    };
    assert_eq!(in_cmp_ids.len(), 1, "compound In must include TAG_LONG c1 and filter out c2");

    let plan_in_long = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td_m.id, include_trashed: false })),
            expr: FilterExpr::In(f_s, vec![CanonicalValue::String("alpha".into()), CanonicalValue::String(long_s)]),
        }),
        terminal: TerminalSpec::Ids,
    });
    let QueryResult::Ids(in_long_ids) =
        qe.execute_in_txn(&eng, &ro, &sc, &plan_in_long, ExecBudgets::default(), &mut NoopReadRecorder).unwrap().result
    else {
        panic!("expected Ids")
    };
    assert_eq!(in_long_ids.len(), 2, "single-col In with >448 B string must scan TAG_LONG for m-2 plus m-3");

    // 10. `materialize_hits` highlight merging across 2 BM25F specs:
    //     - overlapping spans `(0, 0, 10)` + `(0, 6, 16)` -> `(0, 0, 16)` (kills `<= -> ==`, `<= -> >`, `== -> !=`)
    //     - adjacent spans `(0, 17, 19)` + `(0, 19, 21)` (UTF-16) -> `(0, 17, 21)` (kills `<= -> <`)
    //     - distinct element span `(1, 0, 10)` stays separate (kills `&& -> ||`)
    //     - exact `hl_bytes = 32 + 5 + 3*24 = 109 B` heap budget kills `+ -> -/*` and `* -> +//`.
    let plan_hl = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td_h.id, include_trashed: false })),
            spec: ScoreSpec::Fuse {
                inputs: vec![
                    (
                        ScoreSpec::Bm25f {
                            index_id: txt_h_id,
                            query: "ab".into(),
                            require_all: false,
                            prefix: false,
                            phrase: Some(vec!["alpha".into(), "beta".into()]),
                            top_k: None,
                        },
                        1.0,
                    ),
                    (
                        ScoreSpec::Bm25f {
                            index_id: txt_h_id,
                            query: "你好".into(),
                            require_all: false,
                            prefix: false,
                            phrase: Some(vec!["beta".into(), "gamma".into()]),
                            top_k: None,
                        },
                        1.0,
                    ),
                ],
                method: FuseMethod::Rrf { k: 60.0 },
            },
        }),
        terminal: TerminalSpec::Hits { fields: None, highlights: true },
    });
    let out_hl = qe.execute_in_txn(&eng, &ro, &sc, &plan_hl, ExecBudgets::default(), &mut NoopReadRecorder).unwrap();
    let QueryResult::Hits(hl_hits) = out_hl.result else { panic!("expected Hits") };
    assert_eq!(hl_hits.len(), 1);
    let spans = hl_hits[0].highlights.as_ref().unwrap().get("lines").unwrap();
    assert_eq!(spans, &vec![(0, 0, 16), (0, 17, 21), (1, 0, 10)]);
    // Find exact heap peak by verifying tight pass/fail bounds around `hl_bytes = 109 B`
    // The two strings in the list each occupy a full CanonicalValue slot,
    // alongside the fused output pair and 322 bytes for the remaining payloads, row, scores and highlights.
    let mut peak = 300usize;
    while qe
        .execute_in_txn(
            &eng,
            &ro,
            &sc,
            &plan_hl,
            ExecBudgets { max_heap_bytes: peak, ..ExecBudgets::default() },
            &mut NoopReadRecorder,
        )
        .is_err()
    {
        peak += 1;
        assert!(peak < 600 + size_of::<HitOutput>(), "unexpectedly high highlight heap peak");
    }
    assert_eq!(
        peak,
        322 + 2 * size_of::<CanonicalValue>() + size_of::<(EntityKey, f64)>() + size_of::<HitOutput>(),
        "exact highlight peak"
    );
    assert!(
        qe.execute_in_txn(
            &eng,
            &ro,
            &sc,
            &plan_hl,
            ExecBudgets { max_heap_bytes: peak - 1, ..ExecBudgets::default() },
            &mut NoopReadRecorder,
        )
        .is_err()
    );
}

#[test]
fn stage_d2_scan_budgets_count_pushdown_and_rrf_ta_exactness() {
    use elmdb_engine::catalog::{
        Cardinality, RawEndpoint, RawField, RawFieldKind, RawIndex, RawIndexKind, RawRelation, RawSchema, RawType,
    };
    use elmdb_engine::commit::Engine;
    use elmdb_projections::registry::{BuildPolicy, ProjectionRegistry};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_wire::WireOp;

    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let eng = Engine::open_with_projections(
        SimKvStore::new(SimKvConfig::default()),
        SimClock::new(1_000),
        Arc::clone(&reg) as _,
    )
    .unwrap();

    let mut fields = BTreeMap::new();
    fields.insert("tag".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    fields.insert("num".into(), RawField { kind: RawFieldKind::Any, optional: true, nullable: true });
    fields.insert("body".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });

    let mut indexes = BTreeMap::new();
    indexes.insert(
        "aa_tag_num".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["tag".into(), "num".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "by_tag".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["tag".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "zz_tag_num".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["tag".into(), "num".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert("tri_body".into(), RawIndex { kind: RawIndexKind::Trigram { fields: vec!["body".into()] } });
    indexes.insert("txt_body".into(), RawIndex { kind: RawIndexKind::Text { fields: vec![("body".into(), 1)] } });
    indexes.insert(
        "rk".into(),
        RawIndex { kind: RawIndexKind::Rank { relations: vec!["CITES".into()], weighted: false } },
    );

    let mut relations = BTreeMap::new();
    relations.insert(
        "CITES".into(),
        RawRelation {
            cardinality: Cardinality::ManyToMany,
            endpoints: vec![RawEndpoint { source: "Node".into(), target: "Node".into() }],
            ..Default::default()
        },
    );

    let mut types = BTreeMap::new();
    types.insert("Node".into(), RawType { fields, indexes, ..Default::default() });
    eng.set_schema(&RawSchema { types, relations }).unwrap();

    let mut ops = Vec::new();
    for i in 0..80u32 {
        let tag_val = match i % 4 {
            0 => CanonicalValue::Null,
            1 => CanonicalValue::String("alpha".into()),
            2 => CanonicalValue::String("beta".into()),
            _ => CanonicalValue::String("gamma".into()),
        };
        let num_val = if i % 2 == 0 {
            CanonicalValue::Int((i % 10) as i64)
        } else {
            CanonicalValue::float((i % 10) as f64).unwrap()
        };
        let body =
            if i < 6 { format!("rareneedle commonword item-{i:03}") } else { format!("commonword filler-{i:03}") };
        ops.push(WireOp::Create {
            type_name: "Node".into(),
            external_id: Some(format!("n-{i:03}")),
            fields: vec![
                ("tag".into(), tag_val),
                ("num".into(), num_val),
                ("body".into(), CanonicalValue::String(body)),
            ],
        });
    }
    // Fan-out + diamond graph for `eval_shortest_path_bidir` budget test.
    for i in 1..40u32 {
        ops.push(WireOp::Link {
            rel_kind: "CITES".into(),
            source: elmdb_wire::EntityTarget::ExternalId("n-000".into()),
            target: elmdb_wire::EntityTarget::ExternalId(format!("n-{i:03}")),
            weight: None,
            info: None,
        });
        ops.push(WireOp::Link {
            rel_kind: "CITES".into(),
            source: elmdb_wire::EntityTarget::ExternalId(format!("n-{i:03}")),
            target: elmdb_wire::EntityTarget::ExternalId("n-079".into()),
            weight: None,
            info: None,
        });
    }
    eng.execute_batch(&ops).unwrap();

    let sc = eng.schema();
    let tdef = sc.type_by_name("Node").unwrap();
    let tid = tdef.id;
    let f_tag = tdef.field_by_name("tag").unwrap().id;
    let f_num = tdef.field_by_name("num").unwrap().id;
    let f_body = tdef.field_by_name("body").unwrap().id;
    let rel_cites = sc.relation_by_name("CITES").unwrap().id;
    let idx_txt = sc.indexes.iter().find(|d| d.name == "txt_body").unwrap().id;
    let idx_rk = sc.indexes.iter().find(|d| d.name == "rk").unwrap().id;
    let k0 = eng.get_row("n-000").unwrap().unwrap().key;
    let k79 = eng.get_row("n-079").unwrap().unwrap().key;

    let qe = QueryEngine::default();
    let src = || LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false });

    // 1. Exact O(log N) single-index Count pushdown equivalence with ForceUnoptimizedScan across
    //    `IsPresent`, `Ne`, `In` (including duplicate Int(4) == Float(4.0)), and compound `Eq + Ne` / `Eq + In`!
    let count_exprs = vec![
        FilterExpr::IsPresent(f_tag),
        FilterExpr::Ne(f_tag, CanonicalValue::String("alpha".into())),
        FilterExpr::Ne(f_tag, CanonicalValue::Null),
        FilterExpr::In(
            f_tag,
            vec![
                CanonicalValue::String("alpha".into()),
                CanonicalValue::String("gamma".into()),
                CanonicalValue::String("alpha".into()),
            ],
        ),
        FilterExpr::And(vec![
            FilterExpr::Eq(f_tag, CanonicalValue::String("alpha".into())),
            FilterExpr::In(
                f_num,
                vec![CanonicalValue::Int(1), CanonicalValue::float(1.0).unwrap(), CanonicalValue::Int(5)],
            ),
        ]),
        FilterExpr::And(vec![
            FilterExpr::Eq(f_tag, CanonicalValue::String("beta".into())),
            FilterExpr::Ne(f_num, CanonicalValue::Int(2)),
        ]),
        FilterExpr::And(vec![FilterExpr::IsNull(f_tag), FilterExpr::IsPresent(f_num)]),
    ];
    for expr in count_exprs {
        let plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Filter { input: Box::new(src()), expr: expr.clone() }),
            terminal: TerminalSpec::Count,
        });
        let opt = qe.execute_with_mode(&eng, &plan, ExecBudgets::default(), ExecMode::Optimized).unwrap();
        let unopt = qe.execute_with_mode(&eng, &plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
        assert_eq!(opt.result, unopt.result, "Count pushdown mismatch on {expr:?}");
        assert!(opt.explain.count_pushdown, "expected count_pushdown=true on {expr:?}");
        assert_eq!(opt.explain.rows_scanned, 0, "expected 0 rows_scanned on {expr:?}");
    }

    // Verify narrower `by_tag` (`arity = 1`) wins over both preceding `aa_tag_num` (`arity = 2`) and
    // trailing `zz_tag_num` (`arity = 2`) in `try_eval_indexed_count`, and verify non-pushable / `> 240 B`
    // cut predicates fall back cleanly (`count_pushdown == false`) while matching `ForceUnoptimizedScan`.
    let idx_by_tag = sc.indexes.iter().find(|d| d.name == "by_tag").unwrap().id;
    {
        struct SubDbRecorder(Vec<IndexId>);
        impl QueryReadRecorder for SubDbRecorder {
            fn record_indexed_eq(&mut self, id: IndexId, _: u64) {
                self.0.push(id);
            }
            fn record_subdb_range(&mut self, id: IndexId, _: &[u8], _: &[u8]) {
                self.0.push(id);
            }
        }
        let is_pres_plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Filter { input: Box::new(src()), expr: FilterExpr::IsPresent(f_tag) }),
            terminal: TerminalSpec::Count,
        });
        let mut rec = SubDbRecorder(Vec::new());
        eng.with_read_pinned(|ro, sc_ro| {
            let out = qe.execute_in_txn(&eng, ro, sc_ro, &is_pres_plan, ExecBudgets::default(), &mut rec)?;
            assert!(out.explain.count_pushdown);
            Ok(())
        })
        .unwrap();
        assert_eq!(rec.0, vec![idx_by_tag], "narrower arity=1 by_tag must win over arity=2 aa_tag_num and zz_tag_num");
    }
    let long_s = CanonicalValue::String("L".repeat(300));
    for non_push in [
        FilterExpr::And(vec![
            FilterExpr::Ne(f_tag, CanonicalValue::String("alpha".into())),
            FilterExpr::Ne(f_num, CanonicalValue::Int(2)),
        ]),
        FilterExpr::Eq(f_tag, long_s.clone()),
        FilterExpr::Ne(f_tag, long_s.clone()),
        FilterExpr::In(f_tag, vec![CanonicalValue::String("alpha".into()), long_s.clone()]),
        FilterExpr::And(vec![FilterExpr::Eq(f_tag, long_s), FilterExpr::In(f_num, vec![CanonicalValue::Int(1)])]),
    ] {
        let np_plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Filter { input: Box::new(src()), expr: non_push.clone() }),
            terminal: TerminalSpec::Count,
        });
        let opt = qe.execute_with_mode(&eng, &np_plan, ExecBudgets::default(), ExecMode::Optimized).unwrap();
        let unopt =
            qe.execute_with_mode(&eng, &np_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
        assert!(!opt.explain.count_pushdown, "cut / multi-Ne filter must not push down: {non_push:?}");
        assert_eq!(opt.result, unopt.result);
    }

    // 2. Tight `max_heap_bytes` `ResourceLimit` enforcement on `trigram`, `rank`, `value`, and `eval_shortest_path_bidir`.
    let tiny = ExecBudgets { max_heap_bytes: 32, ..ExecBudgets::default() };

    let tri_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::Contains(f_body, "commonword".into()),
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(qe.execute(&eng, &tri_plan, tiny).unwrap_err().code, ErrorCode::ResourceLimit);

    let val_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::And(vec![
                FilterExpr::Eq(f_tag, CanonicalValue::String("alpha".into())),
                FilterExpr::Range { field: f_num, low: Some((CanonicalValue::Int(0), true)), high: None },
            ]),
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(qe.execute(&eng, &val_plan, tiny).unwrap_err().code, ErrorCode::ResourceLimit);

    let rank_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score { input: Box::new(src()), spec: ScoreSpec::RankIndex { index_id: idx_rk } }),
        terminal: TerminalSpec::Ids,
    });
    reg.rebuild(&eng, Some(idx_rk)).unwrap();
    assert_eq!(qe.execute(&eng, &rank_plan, tiny).unwrap_err().code, ErrorCode::ResourceLimit);

    let sp_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Traverse {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![k0]))),
            spec: TraverseSpec::ShortestPath {
                rel_kinds: vec![rel_cites],
                dir: EdgeDir::Out,
                target: k79,
                max_hops: 4,
            },
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(
        qe.execute(&eng, &sp_plan, ExecBudgets { max_heap_bytes: 256, ..ExecBudgets::default() }).unwrap_err().code,
        ErrorCode::ResourceLimit
    );

    // 3. Fagin TA RRF Fuse([Bm25f, RankIndex]) with `limit: 5` produces bit-identical `Hits` (scores & keys) to `ForceUnoptimizedScan`!
    let fuse_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Score {
                input: Box::new(src()),
                spec: ScoreSpec::Fuse {
                    inputs: vec![
                        (
                            ScoreSpec::Bm25f {
                                index_id: idx_txt,
                                query: "rareneedle".into(),
                                require_all: true,
                                prefix: false,
                                phrase: None,
                                top_k: None,
                            },
                            1.0,
                        ),
                        (ScoreSpec::RankIndex { index_id: idx_rk }, 0.5),
                    ],
                    method: FuseMethod::Rrf { k: 60.0 },
                },
            }),
            order: OrderSpec::Score(OrderDir::Desc),
            after: None,
            limit: Some(5),
        }),
        terminal: TerminalSpec::Hits { fields: None, highlights: false },
    });
    let fuse_opt = qe.execute_with_mode(&eng, &fuse_plan, ExecBudgets::default(), ExecMode::Optimized).unwrap();
    let fuse_unopt =
        qe.execute_with_mode(&eng, &fuse_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert_eq!(fuse_opt.result, fuse_unopt.result, "Fagin TA RRF must match exhaustive RRF to the exact bit");

    // 4. H2 regression: nested `Fuse` Fagin TA RRF + `Rows` terminal must refund intermediate `leg_hits`
    //    rather than leaking phantom heap charges across outer `Fuse` and `Rows` materialization.
    let nested_fuse_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Score {
                input: Box::new(src()),
                spec: ScoreSpec::Fuse {
                    inputs: vec![
                        (
                            ScoreSpec::Fuse {
                                inputs: vec![
                                    (
                                        ScoreSpec::Bm25f {
                                            index_id: idx_txt,
                                            query: "commonword".into(),
                                            require_all: true,
                                            prefix: false,
                                            phrase: None,
                                            top_k: None,
                                        },
                                        1.0,
                                    ),
                                    (ScoreSpec::RankIndex { index_id: idx_rk }, 0.5),
                                ],
                                method: FuseMethod::Rrf { k: 60.0 },
                            },
                            1.0,
                        ),
                        (
                            ScoreSpec::Bm25f {
                                index_id: idx_txt,
                                query: "rareneedle".into(),
                                require_all: true,
                                prefix: false,
                                phrase: None,
                                top_k: None,
                            },
                            0.5,
                        ),
                    ],
                    method: FuseMethod::Rrf { k: 60.0 },
                },
            }),
            order: OrderSpec::Score(OrderDir::Desc),
            after: None,
            limit: Some(5),
        }),
        terminal: TerminalSpec::Rows { fields: None, preview_fields: std::collections::BTreeMap::new() },
    });
    let nested_budget = ExecBudgets { max_heap_bytes: 12 * 1024, ..ExecBudgets::default() };
    let nested_opt = qe
        .execute_with_mode(&eng, &nested_fuse_plan, nested_budget, ExecMode::Optimized)
        .expect("exhausted legs must merge directly into a bounded result heap");
    assert!(nested_budget.max_heap_bytes - nested_opt.remaining_heap_bytes <= 5_500);
    let nested_unopt =
        qe.execute_with_mode(&eng, &nested_fuse_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert_eq!(nested_opt.result, nested_unopt.result);

    // 5. H1 regression: filtered `Fuse([RankIndex, Bm25f])` with `|allowed| > 256` must NOT treat
    //    `RankIndex(Some(allowed))` as progressive or leak `(allowed.len() - window) * 16` per TA round.
    let mut more_ops = Vec::with_capacity(520 * 2);
    for i in 80..600usize {
        let body = if i >= 598 { format!("latehit commonword filler {i}") } else { format!("commonword filler {i}") };
        more_ops.push(WireOp::Create {
            type_name: "Node".into(),
            external_id: Some(format!("n-{i:04}")),
            fields: vec![
                ("tag".into(), CanonicalValue::String("delta".into())),
                ("num".into(), CanonicalValue::Int(i as i64)),
                ("body".into(), CanonicalValue::String(body)),
            ],
        });
        more_ops.push(WireOp::Link {
            rel_kind: "CITES".into(),
            source: elmdb_wire::EntityTarget::ExternalId(format!("n-{i:04}")),
            target: elmdb_wire::EntityTarget::ExternalId("n-000".into()),
            weight: None,
            info: None,
        });
    }
    eng.execute_batch(&more_ops).unwrap();

    let filtered_fuse_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Score {
                input: Box::new(LogicalNode::Filter {
                    input: Box::new(src()),
                    expr: FilterExpr::Eq(f_tag, CanonicalValue::String("delta".into())),
                }),
                spec: ScoreSpec::Fuse {
                    inputs: vec![
                        (ScoreSpec::RankIndex { index_id: idx_rk }, 1.0),
                        (
                            ScoreSpec::Bm25f {
                                index_id: idx_txt,
                                query: "commonword".into(),
                                require_all: true,
                                prefix: false,
                                phrase: None,
                                top_k: None,
                            },
                            0.5,
                        ),
                    ],
                    method: FuseMethod::Rrf { k: 60.0 },
                },
            }),
            order: OrderSpec::Score(OrderDir::Desc),
            after: None,
            limit: Some(5),
        }),
        terminal: TerminalSpec::Rows { fields: None, preview_fields: std::collections::BTreeMap::new() },
    });
    let h1_budget = ExecBudgets { max_heap_bytes: 72 * 1024, ..ExecBudgets::default() };
    let h1_unopt = qe
        .execute_with_mode(&eng, &filtered_fuse_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
        .unwrap();
    let h1_opt = qe
        .execute_with_mode(&eng, &filtered_fuse_plan, h1_budget, ExecMode::Optimized)
        .expect("Optimized TA RRF with filtered RankIndex must not leak truncated charges across rounds");
    assert_eq!(h1_opt.result, h1_unopt.result);
    assert!(h1_budget.max_heap_bytes - h1_opt.remaining_heap_bytes <= 44_000);

    // Direct filtered `RankIndex` with `limit: 15` also refunds truncated `(allowed.len() - 15) * 16` charges!
    let filtered_rank_rows = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Score {
                input: Box::new(LogicalNode::Filter {
                    input: Box::new(src()),
                    expr: FilterExpr::Eq(f_tag, CanonicalValue::String("delta".into())),
                }),
                spec: ScoreSpec::RankIndex { index_id: idx_rk },
            }),
            order: OrderSpec::Score(OrderDir::Desc),
            after: None,
            limit: Some(15),
        }),
        terminal: TerminalSpec::Rows { fields: None, preview_fields: std::collections::BTreeMap::new() },
    });
    let fr_opt = qe
        .execute_with_mode(
            &eng,
            &filtered_rank_rows,
            ExecBudgets { max_heap_bytes: 34_500, ..ExecBudgets::default() },
            ExecMode::Optimized,
        )
        .expect("filtered RankIndex truncation must refund unreturned entries before Rows materialization");
    let fr_unopt = qe
        .execute_with_mode(&eng, &filtered_rank_rows, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
        .unwrap();
    assert_eq!(fr_opt.result, fr_unopt.result);

    // 6. `B7` unit coverage: `WorstFirstPair::eq`, `merge_disjoint_intervals`, `NaN` count-pushdown guards,
    //    and `estimate_conjunct_cost` across `In`, `Ne` (including `> 240 B` cut), and `UncountedRead`.
    assert_eq!(score::WorstFirstPair(EntityKey(1), 0.5), score::WorstFirstPair(EntityKey(1), 0.5));
    assert_ne!(score::WorstFirstPair(EntityKey(1), 0.5), score::WorstFirstPair(EntityKey(2), 0.5));

    let merged = terminal::merge_disjoint_intervals(vec![
        (b"b".to_vec(), b"b".to_vec()),
        (b"a".to_vec(), b"b".to_vec()),
        (b"b".to_vec(), b"d".to_vec()),
        (b"b".to_vec(), b"c".to_vec()),
        (b"e".to_vec(), b"f".to_vec()),
    ]);
    assert_eq!(merged, vec![(b"a".to_vec(), b"d".to_vec()), (b"e".to_vec(), b"f".to_vec())]);

    let nan_val = CanonicalValue::Float(f64::NAN);
    let nan_exprs = [
        FilterExpr::Eq(f_tag, nan_val.clone()),
        FilterExpr::Ne(f_tag, nan_val.clone()),
        FilterExpr::In(f_tag, vec![CanonicalValue::String("alpha".into()), nan_val.clone()]),
        FilterExpr::Range { field: f_tag, low: Some((nan_val.clone(), true)), high: None },
        FilterExpr::Range {
            field: f_tag,
            low: Some((CanonicalValue::String("a".into()), true)),
            high: Some((nan_val.clone(), true)),
        },
        FilterExpr::Eq(f_tag, CanonicalValue::Array(vec![nan_val.clone()])),
        FilterExpr::Eq(f_tag, CanonicalValue::Object(vec![("k".into(), nan_val.clone())])),
    ];
    for nexpr in nan_exprs {
        let nplan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Filter { input: Box::new(src()), expr: nexpr.clone() }),
            terminal: TerminalSpec::Count,
        });
        let nout = qe.execute_with_mode(&eng, &nplan, ExecBudgets::default(), ExecMode::Optimized).unwrap();
        assert!(!nout.explain.count_pushdown, "NaN filter must never push down to index count: {nexpr:?}");
    }

    use elmdb_storage::{DbFlags, KvBytes, StorageError, SubDbHandle};
    struct UncountedWrap<'a, R: KvRead>(&'a R);
    impl<R: KvRead> KvRead for UncountedWrap<'_, R> {
        type Cursor<'c>
            = R::Cursor<'c>
        where
            Self: 'c;
        fn get(&self, db: SubDbHandle, key: &[u8]) -> std::result::Result<Option<KvBytes<'_>>, StorageError> {
            self.0.get(db, key)
        }
        fn cursor(&self, db: SubDbHandle) -> std::result::Result<Self::Cursor<'_>, StorageError> {
            self.0.cursor(db)
        }
        fn entries(&self, db: SubDbHandle) -> std::result::Result<u64, StorageError> {
            self.0.entries(db)
        }
        fn txnid(&self) -> u64 {
            self.0.txnid()
        }
        fn open_subdb_existing(
            &self,
            name: &str,
            flags: DbFlags,
        ) -> std::result::Result<Option<SubDbHandle>, StorageError> {
            self.0.open_subdb_existing(name, flags)
        }
        fn is_integer_key(&self, db: SubDbHandle) -> std::result::Result<bool, StorageError> {
            self.0.is_integer_key(db)
        }
        fn count_in(
            &self,
            _db: SubDbHandle,
            _start: Bound<&[u8]>,
            _end: Bound<&[u8]>,
        ) -> std::result::Result<Option<u64>, StorageError> {
            Ok(None)
        }
    }

    let k598 = eng.get_row("n-0598").unwrap().unwrap().key;
    let text_leg = |term: &str, top_k| ScoreSpec::Bm25f {
        index_id: idx_txt,
        query: term.into(),
        require_all: true,
        prefix: false,
        phrase: None,
        top_k,
    };
    let dbs = eng.dbs();
    let collators = CollatorCache::default();
    eng.with_read_pinned(|ro, sc_ro| {
        let mut noop = NoopReadRecorder;
        let ctx_c = ExecCtx {
            scope: None,
            txn: ro,
            schema: sc_ro,
            dbs,
            collators: &collators,
            csr_cache: None,
            meta_cache: None,
            cached_strategy: None,
            order_plan_consumed: false,
            budgets: ExecBudgets::default(),
            recorder: &mut noop,
            explain: ExplainPlan::default(),
            heap_used: 0,
            raw_row_cache: FxHashMap::default(),
            visibility_cache: FxHashMap::default(),
            resolved_ext_ids: FxHashMap::default(),
            ext_ids: Default::default(),
            cache_raw_rows: false,
            regex_cache: FxHashMap::default(),
            force_unoptimized: false,
            last_page_ordinal: 0,
            last_emitted_pair: None,
            last_cursor_field_value: None,
        };
        assert_eq!(
            filter::estimate_conjunct_cost(
                &ctx_c,
                tid,
                &FilterExpr::In(
                    f_tag,
                    vec![CanonicalValue::String("alpha".into()), CanonicalValue::String("alpha".into())],
                ),
            )
            .unwrap(),
            20
        );
        assert_eq!(
            filter::estimate_conjunct_cost(&ctx_c, tid, &FilterExpr::Ne(f_tag, CanonicalValue::String("alpha".into())))
                .unwrap(),
            580
        );
        assert_eq!(
            filter::estimate_conjunct_cost(
                &ctx_c,
                tid,
                &FilterExpr::Ne(f_tag, CanonicalValue::String("x".repeat(300))),
            )
            .unwrap(),
            u64::MAX / 2
        );

        assert_eq!(filter::estimate_conjunct_cost(&ctx_c, tid, &FilterExpr::IsPresent(f_tag)).unwrap(), 580);
        assert_eq!(
            filter::estimate_conjunct_cost(&ctx_c, tid, &FilterExpr::Ne(f_tag, nan_val.clone())).unwrap(),
            u64::MAX / 2
        );

        let mut ctx_ret = ctx_c;
        // A filtered leg reserves space before it can discover that none
        // of its candidates score. Returning an empty leg frees that space.
        let absent: FxHashSet<_> = (1_000..1_004).map(EntityKey).collect();
        let reserved = absent.len() * size_of::<(EntityKey, f64)>();
        for spec in [
            ScoreSpec::RankIndex { index_id: idx_rk },
            ScoreSpec::RecencyDecay { field: f_num, half_life_ms: 1.0, now_ms: 100 },
        ] {
            ctx_ret.budgets.max_heap_bytes = reserved - 1;
            let err = eval_score_signal(&mut ctx_ret, &src(), &spec, Some(&absent), None).unwrap_err();
            assert_eq!(err.code, ErrorCode::ResourceLimit);
            ctx_ret.heap_used = 0;
            ctx_ret.budgets.max_heap_bytes = reserved;
            let hits = eval_score_signal(&mut ctx_ret, &src(), &spec, Some(&absent), None)?;
            assert_eq!(hits.capacity(), 0);
            assert_eq!(ctx_ret.heap_used, 0);
        }
        ctx_ret.budgets = ExecBudgets::default();
        // Both legs exhaust with one distinct key. The earlier key wins a
        // tie, but a stronger later key must replace it in the winner heap.
        // With caching off only the page survives each merge.
        let allowed: FxHashSet<_> = [k0, k598].into_iter().collect();
        for (weight, winner) in [(1.0, k0), (2.0, k598)] {
            let fused = ScoreSpec::Fuse {
                inputs: vec![(text_leg("rareneedle", None), 1.0), (text_leg("latehit", None), weight)],
                method: FuseMethod::Rrf { k: 60.0 },
            };
            let before = ctx_ret.heap_used;
            let page = eval_score_signal(&mut ctx_ret, &src(), &fused, Some(&allowed), Some(1))?;
            assert_eq!(page, [(winner, weight / 61.0)]);
            assert_eq!(ctx_ret.heap_used - before, size_of::<(EntityKey, f64)>());
        }
        score::assert_rank_windows(&mut ctx_ret, &src(), idx_rk, k598)?;
        let pair = size_of::<(EntityKey, f64)>();
        let literal = LogicalNode::Source(SourceSpec::LiteralKeys(vec![k0]));
        let recency = ScoreSpec::RecencyDecay { field: f_num, half_life_ms: 1.0, now_ms: 0 };
        let before = ctx_ret.heap_used;
        let hits = eval_score_signal(&mut ctx_ret, &literal, &recency, None, None)?;
        assert_eq!(hits, [(k0, 1.0)]);
        // LiteralKeys charges 16 bytes per visible input independently
        // of the retained result allocation (stream.rs).
        assert_eq!(ctx_ret.heap_used - before, 16 + hits.capacity() * pair);

        // An exact-size limit must not try to partition past the end.
        let rank = ScoreSpec::RankIndex { index_id: idx_rk };
        let both = eval_score_signal(&mut ctx_ret, &src(), &rank, Some(&allowed), Some(2))?;
        assert_eq!(both.len(), 2);
        let one = eval_score_signal(&mut ctx_ret, &src(), &rank, Some(&allowed), Some(1))?;
        assert_eq!(one, both[..1]);
        let linear = ScoreSpec::Fuse { inputs: vec![(rank, 1.0)], method: FuseMethod::LinearNormalized };
        let before = ctx_ret.heap_used;
        let page = eval_score_signal(&mut ctx_ret, &src(), &linear, Some(&allowed), Some(1))?;
        assert_eq!(page.len(), 1);
        // The rank pairs and fusion entries remain charged. Only the
        // returned page survives selection, with no extra top-K heap.
        assert_eq!(ctx_ret.heap_used - before, 2 * (pair + 24) + pair);
        ctx_ret.raw_row_cache.insert(EntityKey(1), vec![0u8; 10]);
        ctx_ret.resolved_ext_ids.insert(EntityKey(2), "abc".into());
        assert_eq!(score::ctx_retained_cache_bytes(&ctx_ret), (10 + 48) + (3 + 48));

        let unc = UncountedWrap(ro);
        let mut noop2 = NoopReadRecorder;
        let ctx_u = ExecCtx {
            scope: None,
            txn: &unc,
            schema: sc_ro,
            dbs,
            collators: &collators,
            csr_cache: None,
            meta_cache: None,
            cached_strategy: None,
            order_plan_consumed: false,
            budgets: ExecBudgets::default(),
            recorder: &mut noop2,
            explain: ExplainPlan::default(),
            heap_used: 0,
            raw_row_cache: FxHashMap::default(),
            visibility_cache: FxHashMap::default(),
            resolved_ext_ids: FxHashMap::default(),
            ext_ids: Default::default(),
            cache_raw_rows: false,
            regex_cache: FxHashMap::default(),
            force_unoptimized: false,
            last_page_ordinal: 0,
            last_emitted_pair: None,
            last_cursor_field_value: None,
        };
        assert_eq!(filter::estimate_conjunct_cost(&ctx_u, tid, &FilterExpr::IsPresent(f_tag)).unwrap(), u64::MAX / 2);
        assert_eq!(
            filter::estimate_conjunct_cost(&ctx_u, tid, &FilterExpr::Ne(f_tag, CanonicalValue::String("alpha".into())))
                .unwrap(),
            u64::MAX / 2
        );
        assert_eq!(
            filter::estimate_conjunct_cost(&ctx_u, tid, &FilterExpr::StartsWith(f_tag, "zzz_none".into())).unwrap(),
            0
        );
        assert_eq!(
            filter::estimate_conjunct_cost(&ctx_u, tid, &FilterExpr::StartsWith(f_tag, "del".into())).unwrap(),
            256
        );
        assert_eq!(
            filter::estimate_conjunct_cost(
                &ctx_u,
                tid,
                &FilterExpr::Range {
                    field: f_tag,
                    low: Some((CanonicalValue::String("alpha".into()), true)),
                    high: Some((CanonicalValue::String("alphb".into()), false)),
                },
            )
            .unwrap(),
            256
        );
        assert_eq!(
            filter::estimate_conjunct_cost(
                &ctx_u,
                tid,
                &FilterExpr::Range {
                    field: f_tag,
                    low: Some((CanonicalValue::String("zzz".into()), true)),
                    high: None,
                },
            )
            .unwrap(),
            0
        );
        Ok(())
    })
    .unwrap();

    // 7. `E5` + `U3`: direct `fuse_all_index_id_for_type` / `score_leg_uses_limit_hint` checks AND
    //    600-row (> 256) Fagin TA RRF threshold stop (`ordinal_rank_of`), 1-leg windowing, `0.0` weight skip,
    //    and `!uses_hint` single-pass filtered `RankIndex` exhaustion!
    let sc_now = eng.schema();
    let bm25_spec = text_leg("latehit", None);
    let bm25_topk_spec = text_leg("latehit", Some(10));
    let rk_spec = ScoreSpec::RankIndex { index_id: idx_rk };
    let fuzzy_spec = ScoreSpec::FuzzyLabel { field: f_tag, query: "alpha".into(), max_distance: 1 };
    assert!(!score::fuse_all_index_id_for_type(&sc_now, tid, &rk_spec).unwrap());
    assert!(
        !score::fuse_all_index_id_for_type(
            &sc_now,
            tid,
            &ScoreSpec::Fuse { inputs: vec![(rk_spec.clone(), 0.0)], method: FuseMethod::Rrf { k: 60.0 } }
        )
        .unwrap()
    );
    assert!(
        score::fuse_all_index_id_for_type(
            &sc_now,
            tid,
            &ScoreSpec::Fuse {
                inputs: vec![
                    (
                        ScoreSpec::Fuse { inputs: vec![(bm25_spec.clone(), 1.0)], method: FuseMethod::Rrf { k: 60.0 } },
                        1.0,
                    ),
                    (rk_spec.clone(), 0.5),
                    (fuzzy_spec.clone(), 0.0),
                ],
                method: FuseMethod::Rrf { k: 60.0 },
            }
        )
        .unwrap()
    );
    assert!(
        !score::fuse_all_index_id_for_type(
            &sc_now,
            tid,
            &ScoreSpec::Fuse { inputs: vec![(fuzzy_spec.clone(), 1.0)], method: FuseMethod::Rrf { k: 60.0 } }
        )
        .unwrap()
    );
    assert!(
        !score::fuse_all_index_id_for_type(
            &sc_now,
            TypeId(999),
            &ScoreSpec::Fuse { inputs: vec![(rk_spec.clone(), 1.0)], method: FuseMethod::Rrf { k: 60.0 } }
        )
        .unwrap()
    );
    assert_eq!(
        score::fuse_all_index_id_for_type(
            &sc_now,
            tid,
            &ScoreSpec::Fuse {
                inputs: vec![(ScoreSpec::RankIndex { index_id: IndexId(9999) }, 1.0)],
                method: FuseMethod::Rrf { k: 60.0 },
            }
        )
        .unwrap_err()
        .code,
        ErrorCode::UnknownIndex
    );

    assert!(score::score_leg_uses_limit_hint(&bm25_spec, false));
    assert!(score::score_leg_uses_limit_hint(&bm25_spec, true));
    assert!(!score::score_leg_uses_limit_hint(&bm25_topk_spec, false));
    assert!(score::score_leg_uses_limit_hint(&rk_spec, false));
    assert!(!score::score_leg_uses_limit_hint(&rk_spec, true));
    assert!(!score::score_leg_uses_limit_hint(&fuzzy_spec, false));
    assert!(score::score_leg_uses_limit_hint(
        &ScoreSpec::Fuse {
            inputs: vec![(rk_spec.clone(), 0.0), (bm25_spec.clone(), 1.0)],
            method: FuseMethod::Rrf { k: 60.0 },
        },
        true,
    ));
    assert!(!score::score_leg_uses_limit_hint(
        &ScoreSpec::Fuse { inputs: vec![(bm25_spec.clone(), 0.0)], method: FuseMethod::Rrf { k: 60.0 } },
        false,
    ));

    // (a) 1-leg `Fuse` with `limit: 2` on 600 rows uses `window = lim = 2` (`active.len() == 1`),
    //     succeeding within `max_heap_bytes: 256` (whereas `window = 256` would need `> 4 KiB`!).
    let one_leg_fuse = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Score {
                input: Box::new(src()),
                spec: ScoreSpec::Fuse {
                    inputs: vec![
                        (
                            ScoreSpec::Bm25f {
                                index_id: idx_txt,
                                query: "commonword".into(),
                                require_all: true,
                                prefix: false,
                                phrase: None,
                                top_k: None,
                            },
                            1.0,
                        ),
                        (ScoreSpec::RankIndex { index_id: idx_rk }, 0.0),
                    ],
                    method: FuseMethod::Rrf { k: 60.0 },
                },
            }),
            order: OrderSpec::Score(OrderDir::Desc),
            after: None,
            limit: Some(2),
        }),
        terminal: TerminalSpec::Count,
    });
    let one_leg_out = qe
        .execute_with_mode(
            &eng,
            &one_leg_fuse,
            ExecBudgets { max_heap_bytes: 256, ..ExecBudgets::default() },
            ExecMode::Optimized,
        )
        .expect("1-leg Fuse TA must set window=lim=2 and ignore 0.0-weight legs");
    assert_eq!(one_leg_out.result, QueryResult::Count(2));

    // (b) 2-leg unfiltered `Fuse([Bm25f("latehit"), RankIndex])` with `limit: 2` on 600 rows:
    //     `"latehit"` matches only `n-0598` and `n-0599` (outside `RankIndex`'s first 256 entries),
    //     so the first window needs 258 candidate triples (6,192 bytes)
    //     plus its windows, point lookups and the selected page. A second
    //     window would need at least (512 + 2) * (16 + 24) bytes.
    let threshold_plan = |inputs| {
        LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(LogicalNode::Score {
                    input: Box::new(src()),
                    spec: ScoreSpec::Fuse { inputs, method: FuseMethod::Rrf { k: 60.0 } },
                }),
                order: OrderSpec::Score(OrderDir::Desc),
                after: None,
                limit: Some(2),
            }),
            terminal: TerminalSpec::Hits { fields: None, highlights: false },
        })
    };
    let ta_thresh_plan = threshold_plan(vec![(bm25_spec.clone(), 10.0), (rk_spec.clone(), 0.01)]);
    let first_window = ExecBudgets { max_heap_bytes: 16 * 1024, ..ExecBudgets::default() };
    let short = ExecBudgets { max_heap_bytes: 6_000, ..ExecBudgets::default() };
    assert_eq!(
        qe.execute_with_mode(&eng, &ta_thresh_plan, short, ExecMode::Optimized).unwrap_err().code,
        ErrorCode::ResourceLimit
    );
    let ta_opt = qe
        .execute_with_mode(&eng, &ta_thresh_plan, first_window, ExecMode::Optimized)
        .expect("exact point ranks must stop the search in the first window");
    assert!(first_window.max_heap_bytes - ta_opt.remaining_heap_bytes < 4_096);
    let ta_unopt =
        qe.execute_with_mode(&eng, &ta_thresh_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert_eq!(ta_opt.result, ta_unopt.result);

    // The one text hit starts below rank #2 (0.95/61 < 1/62). Even
    // rank #600 contributes enough to move it past #1 after the lookup.
    // Reselect both winners without opening a second window.
    let promoted = threshold_plan(vec![(text_leg("latehit", Some(1)), 0.95), (rk_spec.clone(), 1.0)]);
    let exact = qe.execute_with_mode(&eng, &promoted, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    let bounded = qe.execute_with_mode(&eng, &promoted, first_window, ExecMode::Optimized).unwrap();
    assert_eq!(bounded.result, exact.result);
    let QueryResult::Hits(hits) = bounded.result else { panic!("expected hits") };
    assert_eq!(hits.len(), 2);
    assert_eq!(hits[0].key, k598);
    assert_eq!(hits[1].score, 1.0 / 61.0);

    // Also exercise `ordinal_rank_of -> Some(None)` inside TA (`UncountedWrap` falls back to Round 2 -> Round 3 cleanly)
    // and `ordinal_rank_of -> None` (missing `RankNode` on `n-0599`) + filtered `!uses_hint` single-pass check!
    eng.with_read_pinned(|ro, sc_ro| {
        let unc = UncountedWrap(ro);
        let mut noop = NoopReadRecorder;
        assert_eq!(
            qe.execute_in_txn(&eng, &unc, sc_ro, &ta_thresh_plan, first_window, &mut noop).unwrap_err().code,
            ErrorCode::ResourceLimit
        );
        let unc_out = qe.execute_in_txn(&eng, &unc, sc_ro, &ta_thresh_plan, ExecBudgets::default(), &mut noop)?;
        assert_eq!(unc_out.result, ta_unopt.result);
        Ok(())
    })
    .unwrap();

    let k599 = eng.get_row("n-0599").unwrap().unwrap().key;
    let rk_tree = sc_now.index_by_id(idx_rk).unwrap().tree_name();
    eng.run_maintenance_write(|txn, _, _| {
        let rdb = txn.open_subdb(&rk_tree, DbFlags::DEFAULT)?;
        let mut nk = [0u8; 9];
        nk[0] = 0x01; // rank::TAG_NODES
        nk[1..9].copy_from_slice(&k599.to_be_bytes());
        txn.del(rdb, &nk)?;
        Ok(())
    })
    .unwrap();
    let ta_missing_opt = qe.execute_with_mode(&eng, &ta_thresh_plan, first_window, ExecMode::Optimized).unwrap();
    let ta_missing_unopt =
        qe.execute_with_mode(&eng, &ta_thresh_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert_eq!(ta_missing_opt.result, ta_missing_unopt.result);

    // Filtered `Fuse([(RankIndex, 0.01), (Bm25f("latehit"), 10.0)])` where `n-0599` is absent from `RankIndex`
    // and `|allowed| = 520 > 256`: `!uses_hint` marks `RankIndex` exhausted in 1 pass (`520` `get_with` calls, NOT `1,040`)!
    struct RankGetSpy<'a, R: KvRead> {
        inner: &'a R,
        gets: std::cell::Cell<usize>,
    }
    impl<R: KvRead> KvRead for RankGetSpy<'_, R> {
        type Cursor<'c>
            = R::Cursor<'c>
        where
            Self: 'c;
        fn get(&self, db: SubDbHandle, key: &[u8]) -> std::result::Result<Option<KvBytes<'_>>, StorageError> {
            self.gets.set(self.gets.get() + 1);
            self.inner.get(db, key)
        }
        fn cursor(&self, db: SubDbHandle) -> std::result::Result<Self::Cursor<'_>, StorageError> {
            self.inner.cursor(db)
        }
        fn entries(&self, db: SubDbHandle) -> std::result::Result<u64, StorageError> {
            self.inner.entries(db)
        }
        fn txnid(&self) -> u64 {
            self.inner.txnid()
        }
        fn open_subdb_existing(
            &self,
            name: &str,
            flags: DbFlags,
        ) -> std::result::Result<Option<SubDbHandle>, StorageError> {
            self.inner.open_subdb_existing(name, flags)
        }
        fn is_integer_key(&self, db: SubDbHandle) -> std::result::Result<bool, StorageError> {
            self.inner.is_integer_key(db)
        }
        fn count_in(
            &self,
            db: SubDbHandle,
            start: Bound<&[u8]>,
            end: Bound<&[u8]>,
        ) -> std::result::Result<Option<u64>, StorageError> {
            self.inner.count_in(db, start, end)
        }
    }
    let filt_late_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Score {
                input: Box::new(LogicalNode::Filter {
                    input: Box::new(src()),
                    expr: FilterExpr::Eq(f_tag, CanonicalValue::String("delta".into())),
                }),
                spec: ScoreSpec::Fuse {
                    inputs: vec![(rk_spec, 0.01), (bm25_spec, 10.0)],
                    method: FuseMethod::Rrf { k: 60.0 },
                },
            }),
            order: OrderSpec::Score(OrderDir::Desc),
            after: None,
            limit: Some(2),
        }),
        terminal: TerminalSpec::Count,
    });
    eng.with_read_pinned(|ro, sc_ro| {
        let spy = RankGetSpy { inner: ro, gets: std::cell::Cell::new(0) };
        let mut noop = NoopReadRecorder;
        let out = qe.execute_in_txn(&eng, &spy, sc_ro, &filt_late_plan, ExecBudgets::default(), &mut noop)?;
        assert_eq!(out.result, QueryResult::Count(2));
        assert!(spy.gets.get() < 600, "filtered RankIndex must run in 1 pass (< 600 gets), got {}", spy.gets.get());
        Ok(())
    })
    .unwrap();
}

#[test]
fn stage_d2_spilled_blobs_covering_no_ext_id_dup_rows_and_ext_id_budgets() {
    use elmdb_engine::catalog::{RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_engine::commit::Engine;
    use elmdb_projections::registry::{BuildPolicy, ProjectionRegistry};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_wire::WireOp;

    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let eng = Engine::open_with_projections(
        SimKvStore::new(SimKvConfig::default()),
        SimClock::new(1_000),
        Arc::clone(&reg) as _,
    )
    .unwrap();

    let mut fields = BTreeMap::new();
    fields.insert("k".into(), RawField { kind: RawFieldKind::Number, optional: false, nullable: false });
    fields.insert("big".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    fields.insert("lbl".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    let mut indexes = BTreeMap::new();
    indexes.insert(
        "by_k_no_ext".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["k".into()],
                unique: false,
                store_ext_id: false,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "by_lbl_ext".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["lbl".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert("txt_lbl".into(), RawIndex { kind: RawIndexKind::Text { fields: vec![("lbl".into(), 1)] } });
    let mut types = BTreeMap::new();
    types.insert("BlobDoc".into(), RawType { fields, indexes, additional_fields: true, ..Default::default() });
    eng.set_schema(&RawSchema { types, relations: BTreeMap::new() }).unwrap();

    let big_decl = "D".repeat(5_200);
    let big_extra = "E".repeat(5_200);
    eng.execute_batch(&[
        WireOp::Create {
            type_name: "BlobDoc".into(),
            external_id: Some("bd-1".into()),
            fields: vec![
                ("k".into(), CanonicalValue::Int(10)),
                ("big".into(), CanonicalValue::String(big_decl.clone())),
                ("lbl".into(), CanonicalValue::String("alphaword".into())),
                ("extraBig".into(), CanonicalValue::String(big_extra.clone())),
            ],
        },
        WireOp::Create {
            type_name: "BlobDoc".into(),
            external_id: Some("bd-2".into()),
            fields: vec![
                ("k".into(), CanonicalValue::Int(20)),
                ("big".into(), CanonicalValue::String("S".repeat(5_100))),
                ("lbl".into(), CanonicalValue::String("betaword".into())),
                ("extraBig".into(), CanonicalValue::String("F".repeat(5_100))),
            ],
        },
    ])
    .unwrap();

    let sc = eng.schema();
    let tdef = sc.type_by_name("BlobDoc").unwrap();
    let tid = tdef.id;
    let f_k = tdef.field_by_name("k").unwrap().id;
    let f_big = tdef.field_by_name("big").unwrap().id;
    let f_lbl = tdef.field_by_name("lbl").unwrap().id;
    let idx_txt = sc.indexes.iter().find(|d| d.name == "txt_lbl").unwrap().id;
    let k1 = eng.get_row("bd-1").unwrap().unwrap().key;
    let qe = QueryEngine::default();
    let src = || LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false });

    // 1. Covering `OrderSlice` over `by_k_no_ext` (`store_ext_id: false`): batch-fetches `missing_headers`
    //    AND `deferred_fetches` (hydrating BOTH spilled declared `big` AND spilled `EXTRA_BLOB_FIELD_ID` `extraBig`)!
    let mut only_k = FieldMask::empty();
    only_k.insert(f_k);
    let cov_no_ext_proj = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(src()),
            order: OrderSpec::Field { field: f_k, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(2),
        }),
        terminal: TerminalSpec::Rows { fields: Some(only_k), preview_fields: BTreeMap::new() },
    });
    let cov_proj_opt =
        qe.execute_with_mode(&eng, &cov_no_ext_proj, ExecBudgets::default(), ExecMode::Optimized).unwrap();
    let cov_proj_unopt =
        qe.execute_with_mode(&eng, &cov_no_ext_proj, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert_eq!(cov_proj_opt.result, cov_proj_unopt.result);

    let cov_all_blobs = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(src()),
            order: OrderSpec::Field { field: f_k, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(2),
        }),
        terminal: TerminalSpec::Rows { fields: None, preview_fields: BTreeMap::new() },
    });
    let cov_blobs_opt =
        qe.execute_with_mode(&eng, &cov_all_blobs, ExecBudgets::default(), ExecMode::Optimized).unwrap();
    let cov_blobs_unopt =
        qe.execute_with_mode(&eng, &cov_all_blobs, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert_eq!(cov_blobs_opt.result, cov_blobs_unopt.result);
    let QueryResult::Rows(ref r_blobs) = cov_blobs_opt.result else { panic!("expected Rows") };
    assert_eq!(r_blobs[0].fields.get(&f_big), Some(&CanonicalValue::String(big_decl.clone())));
    assert_eq!(r_blobs[0].extra.get("extraBig"), Some(&CanonicalValue::String(big_extra.clone())));

    // 2. Non-covering `Rows` (`LiteralKeys` populates `raw_row_cache`, plus uncached `ForceUnoptimizedScan`)
    //    AND duplicate keys `[k1, k1, k1]` (`*uses -= 1` across `uses == 3 -> 2 -> 1`)!
    let dup_rows_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![k1, k1, k1]))),
        terminal: TerminalSpec::Rows { fields: None, preview_fields: BTreeMap::new() },
    });
    let dup_opt = qe
        .execute_with_mode(
            &eng,
            &dup_rows_plan,
            ExecBudgets { max_heap_bytes: 40_000, ..ExecBudgets::default() },
            ExecMode::Optimized,
        )
        .unwrap();
    let QueryResult::Rows(ref dup_rows) = dup_opt.result else { panic!("expected Rows") };
    assert_eq!(dup_rows.len(), 3);
    assert_eq!(dup_rows[2].extra.get("extraBig"), Some(&CanonicalValue::String(big_extra.clone())));

    // 3. `TerminalSpec::Hits { fields: Some(mask_big) }` hydrating spilled blobs (`materialize_hits`)
    //    across both uncached (`SourceSpec::Type`) and `raw_row_cache`-cached (`SourceSpec::LiteralKeys`) paths!
    let mut mask_big = FieldMask::empty();
    mask_big.insert(f_big);
    let hits_blobs_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(src()),
            spec: ScoreSpec::Bm25f {
                index_id: idx_txt,
                query: "alphaword".into(),
                require_all: true,
                prefix: false,
                phrase: None,
                top_k: None,
            },
        }),
        terminal: TerminalSpec::Hits { fields: Some(mask_big.clone()), highlights: false },
    });
    let hb_out = qe.execute(&eng, &hits_blobs_plan, ExecBudgets::default()).unwrap();
    let QueryResult::Hits(ref hbs) = hb_out.result else { panic!("expected Hits") };
    assert_eq!(hbs[0].row.as_ref().unwrap().fields.get(&f_big), Some(&CanonicalValue::String(big_decl.clone())));

    let hits_blobs_cached_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![k1]))),
            spec: ScoreSpec::Bm25f {
                index_id: idx_txt,
                query: "alphaword".into(),
                require_all: true,
                prefix: false,
                phrase: None,
                top_k: None,
            },
        }),
        terminal: TerminalSpec::Hits { fields: Some(mask_big), highlights: false },
    });
    let hbc_out = qe.execute(&eng, &hits_blobs_cached_plan, ExecBudgets::default()).unwrap();
    let QueryResult::Hits(ref hbcs) = hbc_out.result else { panic!("expected Hits") };
    assert_eq!(hbcs[0].row.as_ref().unwrap().fields.get(&f_big), Some(&CanonicalValue::String(big_decl.clone())));

    // 4. `ExecCtx::{with_field_view, read_field}` across spilled blob fields in all 3 `raw_row_cache` states!
    let dbs = eng.dbs();
    let collators = CollatorCache::default();
    eng.with_read_pinned(|ro, sc_ro| {
        let mut noop = NoopReadRecorder;
        // (a) `cache_raw_rows = false`
        let mut ctx_nc = ExecCtx {
            scope: None,
            txn: ro,
            schema: sc_ro,
            dbs,
            collators: &collators,
            csr_cache: None,
            meta_cache: None,
            cached_strategy: None,
            order_plan_consumed: false,
            budgets: ExecBudgets::default(),
            recorder: &mut noop,
            explain: ExplainPlan::default(),
            heap_used: 0,
            raw_row_cache: FxHashMap::default(),
            visibility_cache: FxHashMap::default(),
            resolved_ext_ids: FxHashMap::default(),
            ext_ids: Default::default(),
            cache_raw_rows: false,
            regex_cache: FxHashMap::default(),
            force_unoptimized: false,
            last_page_ordinal: 0,
            last_emitted_pair: None,
            last_cursor_field_value: None,
        };
        let len_nc = ctx_nc
            .with_field_view(k1, f_big, |vv| match vv {
                Some(values::ValueView::Canon(CanonicalValue::String(s))) => Ok(s.len()),
                _ => Ok(0),
            })?
            .unwrap();
        assert_eq!(len_nc, 5_200);
        assert_eq!(ctx_nc.read_field(k1, f_big)?, Some(Some(CanonicalValue::String(big_decl.clone()))));

        // (b) `cache_raw_rows = true`: cold miss caches raw row, warm hit serves from `raw_row_cache`!
        ctx_nc.cache_raw_rows = true;
        let len_cold = ctx_nc
            .with_field_view(k1, f_big, |vv| match vv {
                Some(values::ValueView::Canon(CanonicalValue::String(s))) => Ok(s.len()),
                _ => Ok(0),
            })?
            .unwrap();
        assert_eq!(len_cold, 5_200);
        assert!(ctx_nc.raw_row_cache.contains_key(&k1));
        let len_warm = ctx_nc
            .with_field_view(k1, f_big, |vv| match vv {
                Some(values::ValueView::Canon(CanonicalValue::String(s))) => Ok(s.len()),
                _ => Ok(0),
            })?
            .unwrap();
        assert_eq!(len_warm, 5_200);
        assert_eq!(ctx_nc.read_field(k1, f_big)?, Some(Some(CanonicalValue::String(big_decl.clone()))));
        ctx_nc.raw_row_cache.clear();
        assert_eq!(ctx_nc.read_field(k1, f_big)?, Some(Some(CanonicalValue::String(big_decl))));

        // (c) `StreamOp::LiteralKeys` multi-batch `cap = 1` across cold fetch -> warm `raw_row_cache` hit -> absent key!
        ctx_nc.raw_row_cache.clear();
        ctx_nc.cache_raw_rows = true;
        let mut lit_op = stream::StreamOp::LiteralKeys { keys: vec![k1, k1, EntityKey(999_999)], pos: 0 };
        let mut kb = KeyBatch::default();
        assert!(lit_op.next_batch(&mut ctx_nc, 1, &mut kb)?);
        assert_eq!(kb.len, 1);
        assert_eq!(kb.keys[0], k1);
        assert!(ctx_nc.raw_row_cache.contains_key(&k1));
        kb.clear();
        assert!(lit_op.next_batch(&mut ctx_nc, 1, &mut kb)?);
        assert_eq!(kb.len, 1);
        assert_eq!(kb.keys[0], k1);
        kb.clear();
        assert!(!lit_op.next_batch(&mut ctx_nc, 1, &mut kb)?);
        assert_eq!(kb.len, 0);
        Ok(())
    })
    .unwrap();

    // 5. `ctx::plan_benefits_from_ext_ids` + `resolved_ext_ids` population & `max_heap_bytes` budget check!
    assert!(ctx::plan_benefits_from_ext_ids(&LogicalNode::Terminal {
        input: Box::new(src()),
        terminal: TerminalSpec::Ids,
    }));
    assert!(ctx::plan_benefits_from_ext_ids(&LogicalNode::Terminal {
        input: Box::new(src()),
        terminal: TerminalSpec::GroupBy { field: f_lbl, counts_only: false },
    }));
    assert!(!ctx::plan_benefits_from_ext_ids(&LogicalNode::Terminal {
        input: Box::new(src()),
        terminal: TerminalSpec::GroupBy { field: f_lbl, counts_only: true },
    }));
    assert!(!ctx::plan_benefits_from_ext_ids(&LogicalNode::Terminal {
        input: Box::new(src()),
        terminal: TerminalSpec::Rows { fields: None, preview_fields: BTreeMap::new() },
    }));
    assert!(ctx::plan_benefits_from_ext_ids(&src()));

    let ids_ext_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::Eq(f_lbl, CanonicalValue::String("alphaword".into())),
        }),
        terminal: TerminalSpec::Ids,
    });
    let ids_out = qe.execute(&eng, &ids_ext_plan, ExecBudgets::default()).unwrap();
    assert_eq!(ids_out.resolved_ext_ids.get(&k1).map(String::as_str), Some("bd-1"));
    assert_eq!(
        qe.execute(&eng, &ids_ext_plan, ExecBudgets { max_heap_bytes: 40, ..ExecBudgets::default() }).unwrap_err().code,
        ErrorCode::ResourceLimit,
        "record_resolved_ext_id must enforce max_heap_bytes"
    );
}

#[test]
fn stage_d2_rrf_ta_multi_round_promotion_and_exact_tie_boundaries() {
    use elmdb_engine::catalog::{RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_engine::commit::Engine;
    use elmdb_projections::registry::{BuildPolicy, ProjectionRegistry};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_wire::WireOp;

    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let eng = Engine::open_with_projections(
        SimKvStore::new(SimKvConfig::default()),
        SimClock::new(1_000),
        Arc::clone(&reg) as _,
    )
    .unwrap();

    let mut fields = BTreeMap::new();
    fields.insert("body".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    let mut indexes = BTreeMap::new();
    indexes.insert("doc_txt".into(), RawIndex { kind: RawIndexKind::Text { fields: vec![("body".into(), 1)] } });
    let mut types = BTreeMap::new();
    types.insert("Doc".into(), RawType { fields, indexes, ..Default::default() });
    eng.set_schema(&RawSchema { types, relations: BTreeMap::new() }).unwrap();

    // Insert 257 docs in strict order so `EntityKey(d-000) < EntityKey(d-001) < ... < EntityKey(d-256)`:
    // - `X` (`d-000`): `"onlyxy onlyxy onlyxy onlyxy many"` -> rank `r0 = 0` in `"onlyxy"`, rank `r0 = 256` in `"many"` (outside Round-1 top-256!)
    // - `Y` (`d-001`): `"onlyxy many many many"` -> rank `r0 = 1` in `"onlyxy"`, rank `r0 = 0` in `"many"` (inside Round-1 top-256 of BOTH legs -> `ms_Y = 0.0`, `top_exact = true`!)
    // - `d-002..d-256` (`255` docs): `"many many"` -> ranks `r0 = 1..255` in `"many"`, absent from `"onlyxy"`!
    let mut ops = Vec::with_capacity(257);
    ops.push(WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some("d-000".into()),
        fields: vec![("body".into(), CanonicalValue::String("onlyxy onlyxy onlyxy onlyxy many".into()))],
    });
    ops.push(WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some("d-001".into()),
        fields: vec![("body".into(), CanonicalValue::String("onlyxy many many many".into()))],
    });
    for i in 2..=256 {
        ops.push(WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some(format!("d-{i:03}")),
            fields: vec![("body".into(), CanonicalValue::String("many many".into()))],
        });
    }
    eng.execute_batch(&ops).unwrap();

    let sc = eng.schema();
    let tid = sc.type_by_name("Doc").unwrap().id;
    let idx_txt = sc.indexes.iter().find(|d| d.name == "doc_txt").unwrap().id;
    let k_x = eng.get_row("d-000").unwrap().unwrap().key;
    let k_y = eng.get_row("d-001").unwrap().unwrap().key;
    assert!(k_x < k_y);

    let leg_onlyxy = ScoreSpec::Bm25f {
        index_id: idx_txt,
        query: "onlyxy".into(),
        require_all: true,
        prefix: false,
        phrase: None,
        top_k: None,
    };
    let leg_many = ScoreSpec::Bm25f {
        index_id: idx_txt,
        query: "many".into(),
        require_all: true,
        prefix: false,
        phrase: None,
        top_k: None,
    };
    let qe = QueryEngine::default();
    let make_plan = |inputs: Vec<(ScoreSpec, f64)>| {
        LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(LogicalNode::Score {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                    spec: ScoreSpec::Fuse { inputs, method: FuseMethod::Rrf { k: 60.0 } },
                }),
                order: OrderSpec::Score(OrderDir::Desc),
                after: None,
                limit: Some(1),
            }),
            terminal: TerminalSpec::Ids,
        })
    };

    // 1. Multi-round TA promotion (`A = 300, B = 1`):
    //    Round 1 (`window = 256`): `kn_Y = 18_617 / 65_536 > kn_X = 18_600 / 65_536` (`ms_Y = 0`),
    //    yet `kn_X + ms_X = 18_661 / 65_536 > kn_Y`, so TA MUST widen to Round 2 (`window = 512`) and promote `X`!
    let w0_promo = (300.0 * 61.0 * 62.0) / 65_536.0;
    let w1_promo = (1.0 * 61.0 * 317.0) / 65_536.0;
    let promo_plan = make_plan(vec![(leg_onlyxy.clone(), w0_promo), (leg_many.clone(), w1_promo)]);
    let promo_opt = qe.execute_with_mode(&eng, &promo_plan, ExecBudgets::default(), ExecMode::Optimized).unwrap();
    let promo_unopt =
        qe.execute_with_mode(&eng, &promo_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert_eq!(promo_opt.result, QueryResult::Ids(vec![k_x]));
    assert_eq!(promo_opt.result, promo_unopt.result);

    // 2. Exact IEEE-754 tie `kth_score == kn_X + ms_X` (`A = 256, B = 1`):
    //    Round 1: `kn_Y = 15_933 / 65_536` (`ms_Y = 0`), `kn_X = 15_872 / 65_536`, `ms_X = 61 / 65_536`,
    //    so `kn_X + ms_X == 15_933 / 65_536 == kn_Y`, and because `k_x < k_y`, Round 2 tie-breaks `X` ahead of `Y`!
    let w0_tie = (256.0 * 61.0 * 62.0) / 65_536.0;
    let w1_tie = (1.0 * 61.0 * 317.0) / 65_536.0;
    let tie_plan = make_plan(vec![(leg_onlyxy, w0_tie), (leg_many.clone(), w1_tie)]);
    let tie_opt = qe.execute_with_mode(&eng, &tie_plan, ExecBudgets::default(), ExecMode::Optimized).unwrap();
    let tie_unopt =
        qe.execute_with_mode(&eng, &tie_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert_eq!(tie_opt.result, QueryResult::Ids(vec![k_x]));
    assert_eq!(tie_opt.result, tie_unopt.result);

    // 3. Exact subnormal unseen tie `kth_score == threshold_unseen == 0.0` (`1-leg`, `window = lim = 1`, `cands[1..]` empty):
    //    Round 1 sees only `[Y]` (`kn_Y = 0.0, ms_Y = 0.0`), while unseen `X` (`k_x < k_y`) also scores `0.0`!
    let subnormal_plan = make_plan(vec![(leg_many, f64::from_bits(1))]);
    let sub_opt = qe.execute_with_mode(&eng, &subnormal_plan, ExecBudgets::default(), ExecMode::Optimized).unwrap();
    let sub_unopt =
        qe.execute_with_mode(&eng, &subnormal_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert_eq!(sub_opt.result, QueryResult::Ids(vec![k_x]));
    assert_eq!(sub_opt.result, sub_unopt.result);
}

#[test]
fn covering_aggregates_release_duplicate_postings_and_charge_both_extrema() {
    use elmdb_engine::{OnDeletePolicy, RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_projections::{BuildPolicy, ProjectionRegistry};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_wire::WireOp;
    let eng = Engine::open_with_options(
        SimKvStore::new(SimKvConfig::default()),
        SimClock::new(1_000),
        Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange)),
        false,
    )
    .unwrap();
    let mut doc = RawType::default();
    for (name, kind) in [
        ("text", RawFieldKind::String),
        ("short", RawFieldKind::String),
        ("bytes", RawFieldKind::Bytes),
        ("reference", RawFieldKind::Ref { to: vec!["Target".into()], on_delete: OnDeletePolicy::AllowDangling }),
    ] {
        doc.fields.insert(name.into(), RawField { kind, optional: false, nullable: false });
        doc.indexes.insert(
            name.into(),
            RawIndex {
                kind: RawIndexKind::Value {
                    fields: vec![name.into()],
                    unique: false,
                    store_ext_id: true,
                    include: vec![],
                    preview_field: None,
                },
            },
        );
    }
    eng.set_schema(&RawSchema {
        types: [("Doc".into(), doc), ("Target".into(), RawType::default())].into(),
        relations: BTreeMap::new(),
    })
    .unwrap();
    // Interleave both ends of one truncated prefix. The short strings
    // exercise run-length counting independently of primary lookups.
    let fields = |suffix: &str| {
        let long = format!("{}{suffix}", "x".repeat(255));
        [
            ("text", CanonicalValue::String(long.clone())),
            ("short", CanonicalValue::String(suffix.into())),
            ("bytes", CanonicalValue::Bytes(long.as_bytes().to_vec())),
            ("reference", CanonicalValue::DanglingRef(long)),
        ]
    };
    let targets = ["a", "z"].map(|s| format!("{}{s}", "x".repeat(255)));
    eng.execute_batch(&targets.each_ref().map(|id| WireOp::Create {
        type_name: "Target".into(),
        external_id: Some(id.clone()),
        fields: vec![],
    }))
    .unwrap();
    let ops: Vec<_> = ["z", "a", "z", "a", "z"]
        .iter()
        .enumerate()
        .map(|(i, s)| WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some(format!("id{i}")),
            fields: fields(s)
                .into_iter()
                .map(|(name, v)| {
                    let input = match v {
                        CanonicalValue::DanglingRef(id) => CanonicalValue::String(id),
                        other => other,
                    };
                    (name.into(), input)
                })
                .collect(),
        })
        .collect();
    eng.execute_batch(&ops).unwrap();
    eng.execute_batch(&targets.map(|id| WireOp::Destroy { target: elmdb_wire::EntityTarget::ExternalId(id) })).unwrap();
    let schema = eng.schema();
    let ty = schema.type_by_name("Doc").unwrap();
    let qe = QueryEngine::new(8);
    let run = |terminal, max_heap_bytes| {
        let plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ty.id, include_trashed: false })),
            terminal,
        });
        qe.execute(&eng, &plan, ExecBudgets { max_heap_bytes, ..Default::default() })
    };
    let budget = 4096;
    for ((name, lo), (_, hi)) in fields("a").into_iter().zip(fields("z")) {
        let field = ty.field_by_name(name).unwrap().id;
        let scan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ty.id, include_trashed: false })),
            terminal: TerminalSpec::MinMax(field),
        });
        let result = qe
            .execute_with_mode(
                &eng,
                &scan,
                ExecBudgets { max_heap_bytes: budget, ..Default::default() },
                ExecMode::ForceUnoptimizedScan,
            )
            .unwrap();
        assert_eq!(result.result, QueryResult::MinMax { min: Some(lo.clone()), max: Some(hi.clone()) });
        assert_eq!(budget - result.remaining_heap_bytes, value_payload_bytes(&lo) + value_payload_bytes(&hi));
        let result = run(TerminalSpec::GroupBy { field, counts_only: true }, budget).unwrap();
        assert_eq!(result.explain.pushed_filters, ["CoveringGroupBy"]);
        assert_eq!(result.result, QueryResult::GroupCounts(vec![(lo.clone(), 2), (hi.clone(), 3)]));
        if name == "short" {
            assert_eq!(budget - result.remaining_heap_bytes, 2 * (48 + estimate_value_bytes(&lo)));
            let result = run(TerminalSpec::MinMax(field), 2).unwrap();
            assert_eq!(result.result, QueryResult::MinMax { min: Some(lo), max: Some(hi) });
            assert_eq!(result.remaining_heap_bytes, 0);
            assert_eq!(run(TerminalSpec::MinMax(field), 1).unwrap_err().code, ErrorCode::ResourceLimit);
            continue;
        }
        assert_eq!(budget - result.remaining_heap_bytes, 2 * (256 + size_of::<(CanonicalValue, u64)>()));
        // During the final pass, both retained extrema and one challenger
        // coexist. A duplicate must release its temporary charge immediately.
        let result = run(TerminalSpec::MinMax(field), budget).unwrap();
        assert_eq!(result.result, QueryResult::MinMax { min: Some(lo), max: Some(hi) });
        assert_eq!(budget - result.remaining_heap_bytes, 2 * 256);
        assert_eq!(run(TerminalSpec::MinMax(field), 3 * 256 - 1).unwrap_err().code, ErrorCode::ResourceLimit);
    }
}

#[test]
fn rrf_rounds_unresolved_contributions_in_leg_order_before_pruning_ties() {
    use elmdb_engine::{RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_projections::{BuildPolicy, ProjectionRegistry};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_wire::WireOp;

    let fields = [("body".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false })].into();
    let indexes = [("fts".into(), RawIndex { kind: RawIndexKind::Text { fields: vec![("body".into(), 1)] } })].into();
    let types = [("Doc".into(), RawType { fields, indexes, ..Default::default() })].into();
    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let engine =
        Engine::open_with_options(SimKvStore::new(SimKvConfig::default()), SimClock::default(), reg, false).unwrap();
    engine.set_schema(&RawSchema { types, relations: BTreeMap::new() }).unwrap();
    // Equal lengths put the first key at rank 257 for "common", just
    // outside the initial window, and the second key at rank 1.
    let docs: Vec<_> = (0..257)
        .map(|i| {
            let body = match i {
                0 => "alpha common filler filler",
                1 => "bravo common common common",
                _ => "filler filler common common",
            };
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some(format!("doc-{i}")),
                fields: vec![("body".into(), CanonicalValue::String(body.into()))],
            }
        })
        .collect();
    engine.execute_batch(&docs).unwrap();
    let schema = engine.schema();
    let type_id = schema.type_by_name("Doc").unwrap().id;
    let leg = |term: &str| ScoreSpec::Bm25f {
        index_id: schema.indexes[0].id,
        query: term.into(),
        require_all: false,
        prefix: false,
        phrase: None,
        top_k: None,
    };
    // Alpha scores (1 + 192ε/258) + ε/2 = 1 + 2ε, tying Bravo.
    // Reordering to (1 + ε/2) + 192ε/258 rounds down to 1 + ε.
    let eps = f64::EPSILON;
    let inputs =
        vec![(leg("alpha"), 2.0), (leg("common"), 192.0 * eps), (leg("alpha"), eps), (leg("bravo"), 2.0 - 188.0 * eps)];
    let plan = |limit| {
        LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(LogicalNode::Score {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id, include_trashed: false })),
                    spec: ScoreSpec::Fuse { inputs: inputs.clone(), method: FuseMethod::Rrf { k: 1.0 } },
                }),
                order: OrderSpec::Score(OrderDir::Desc),
                after: None,
                limit: Some(limit),
            }),
            terminal: TerminalSpec::Hits { fields: None, highlights: false },
        })
    };
    let qe = QueryEngine::default();
    // A request larger than the union must return the short page even
    // though every leg supports a limit hint.
    let full = qe.execute_with_mode(&engine, &plan(258), ExecBudgets::default(), ExecMode::Optimized).unwrap();
    let QueryResult::Hits(all) = full.result else { panic!("expected hits") };
    assert_eq!(all.len(), 257);
    let winner = engine.get_row("doc-0").unwrap().unwrap().key;
    for mode in [ExecMode::ForceUnoptimizedScan, ExecMode::Optimized] {
        let out = qe.execute_with_mode(&engine, &plan(1), ExecBudgets::default(), mode).unwrap();
        let QueryResult::Hits(hits) = out.result else { panic!("expected hits") };
        assert_eq!(hits.len(), 1);
        assert_eq!((hits[0].key, hits[0].score), (winner, 1.0 + 2.0 * eps));
    }
}

#[test]
fn fusion_ignores_disabled_highlights_and_rejects_overflow_before_pagination() {
    use elmdb_engine::{RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_projections::{BuildPolicy, ProjectionRegistry};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_wire::WireOp;

    let fields = [("body".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false })].into();
    let indexes = [("fts".into(), RawIndex { kind: RawIndexKind::Text { fields: vec![("body".into(), 1)] } })].into();
    let types = [("Doc".into(), RawType { fields, indexes, ..Default::default() })].into();
    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let engine =
        Engine::open_with_options(SimKvStore::new(SimKvConfig::default()), SimClock::default(), reg, false).unwrap();
    engine.set_schema(&RawSchema { types, relations: BTreeMap::new() }).unwrap();
    engine
        .execute_batch(&["a", "b"].map(|id| WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some(id.into()),
            fields: vec![("body".into(), CanonicalValue::String("red blue".into()))],
        }))
        .unwrap();
    let schema = engine.schema();
    let type_id = schema.type_by_name("Doc").unwrap().id;
    let index_id = schema.indexes[0].id;
    let leg = |term: &str| ScoreSpec::Bm25f {
        index_id,
        query: term.into(),
        require_all: false,
        prefix: false,
        phrase: None,
        top_k: None,
    };
    let qe = QueryEngine::default();
    for method in [FuseMethod::Rrf { k: 0.5 }, FuseMethod::LinearNormalized] {
        let run = |inputs, mode| {
            let src = LogicalNode::Source(SourceSpec::Type { type_id, include_trashed: false });
            let scored = LogicalNode::Score { input: Box::new(src), spec: ScoreSpec::Fuse { method, inputs } };
            let input = LogicalNode::OrderSlice {
                input: Box::new(scored),
                order: OrderSpec::Score(OrderDir::Desc),
                after: None,
                limit: Some(1),
            };
            let plan = LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(input),
                terminal: TerminalSpec::Hits { fields: None, highlights: true },
            });
            qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), mode)
        };
        for mode in [ExecMode::Optimized, ExecMode::ForceUnoptimizedScan] {
            let single = run(vec![(leg("red"), 1.0)], mode).unwrap();
            let pair = run(vec![(leg("red"), 1.0), (leg("blue"), 0.0)], mode).unwrap();
            assert_eq!(single.result, pair.result);
            assert!(pair.next_cursor.is_some());
            let active = run(vec![(leg("red"), 1.0), (leg("blue"), 1.0)], mode).unwrap();
            let QueryResult::Hits(hits) = &pair.result else { panic!("expected hits") };
            assert_eq!(hits[0].highlights.as_ref().unwrap()["body"], [(0, 0, 3)]);
            let QueryResult::Hits(hits) = &active.result else { panic!("expected hits") };
            assert_eq!(hits[0].highlights.as_ref().unwrap()["body"], [(0, 0, 3), (0, 4, 8)]);
            let err = run(vec![(leg("red"), f64::MAX), (leg("blue"), f64::MAX)], mode).unwrap_err();
            assert_eq!(err.code, ErrorCode::ResourceLimit);
        }
    }
}

#[test]
fn input_order_skips_batches_and_pages_without_sorting() {
    use elmdb_engine::{RawSchema, RawType};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_wire::WireOp;

    let eng = Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::new(1_000)).unwrap();
    let types = [("Doc".into(), RawType::default())].into();
    eng.set_schema(&RawSchema { types, relations: BTreeMap::new() }).unwrap();
    eng.execute_batch(&["a", "b", "c"].map(|id| WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some(id.into()),
        fields: vec![],
    }))
    .unwrap();
    let qe = QueryEngine::new(8);
    let keys: Vec<_> = [EntityKey(3), EntityKey(2), EntityKey(1)].into_iter().cycle().take(BATCH_SIZE + 7).collect();
    for mode in [ExecMode::Optimized, ExecMode::ForceUnoptimizedScan] {
        for skip in [0, BATCH_SIZE + 1, keys.len(), keys.len() + 1] {
            let source = LogicalNode::Source(SourceSpec::LiteralKeys(keys.clone()));
            let slice = LogicalNode::OrderSlice {
                input: Box::new(source),
                order: OrderSpec::Input,
                after: (skip != 0).then_some(Cursor::Offset(skip as u64)),
                limit: Some(3),
            };
            let plan = LogicalPlan::new(LogicalNode::Terminal { input: Box::new(slice), terminal: TerminalSpec::Ids });
            let output = qe.execute_with_mode(&eng, &plan, ExecBudgets::default(), mode).unwrap();
            let expected: Vec<_> = keys.iter().skip(skip).take(3).copied().collect();
            let cursor = (!expected.is_empty()).then_some(Cursor::Offset((skip + expected.len()) as u64));
            assert_eq!(output.result, QueryResult::Ids(expected));
            assert_eq!(output.next_cursor, cursor);
        }
    }
}

#[test]
fn an_answer_tells_which_indexes_it_used_and_what_it_read() {
    use elmdb_engine::{RawField, RawFieldKind, RawIndex, RawIndexKind, RawRelation, RawSchema, RawType};
    use elmdb_sim::{SimClock, SimKvStore};
    use elmdb_wire::{EntityTarget, WireOp};

    let projections = elmdb_projections::ProjectionRegistry::new(elmdb_projections::BuildPolicy::EagerInSchemaChange);
    let engine =
        Engine::open_with_projections(SimKvStore::default(), SimClock::new(1), Arc::new(projections) as _).unwrap();
    let index = |field: &str| RawIndex {
        kind: RawIndexKind::Value {
            fields: vec![field.into()],
            unique: false,
            store_ext_id: false,
            include: vec![],
            preview_field: None,
        },
    };
    let field = |kind| RawField { kind, optional: true, nullable: false };
    let node = RawType {
        fields: BTreeMap::from([
            ("n".into(), field(RawFieldKind::Integer)),
            ("tag".into(), field(RawFieldKind::String)),
        ]),
        indexes: BTreeMap::from([("byN".into(), index("n")), ("byTag".into(), index("tag"))]),
        ..Default::default()
    };
    let (schema, _) = engine
        .set_schema(&RawSchema {
            types: BTreeMap::from([("Node".into(), node)]),
            relations: BTreeMap::from([("LINK".into(), RawRelation::default())]),
        })
        .unwrap();
    // Every node has a number, and one in 16 of the 64 that stay has a tag. The first links to the next three.
    let id = |n: i64| EntityTarget::ExternalId(format!("node{n}"));
    let nodes = (0..65).map(|n| {
        let mut fields = vec![("n".into(), CanonicalValue::Int(n))];
        if n % 16 == 1 {
            fields.push(("tag".into(), CanonicalValue::String("rare".into())));
        }
        WireOp::Create { type_name: "Node".into(), external_id: Some(format!("node{n}")), fields }
    });
    let links = (1..=3).map(|n| WireOp::Link {
        source: id(0),
        target: id(n),
        rel_kind: "LINK".into(),
        weight: None,
        info: None,
    });
    engine.execute_batch(&nodes.chain(links).collect::<Vec<_>>()).unwrap();
    engine.execute_batch(&[WireOp::Trash { target: id(64) }]).unwrap();

    let ty = schema.type_by_name("Node").unwrap();
    let (number, tag) = (ty.field_by_name("n").unwrap().id, ty.field_by_name("tag").unwrap().id);
    let key = |n: i64| engine.get_row(&format!("node{n}")).unwrap().unwrap().key;
    let queries = QueryEngine::default();
    let run = |input: LogicalNode, terminal: TerminalSpec| {
        let plan = LogicalPlan::new(LogicalNode::Terminal { input: Box::new(input), terminal });
        queries.execute(&engine, &plan, ExecBudgets::default()).unwrap()
    };
    let all_nodes = || LogicalNode::Source(SourceSpec::Type { type_id: ty.id, include_trashed: false });
    let filtered = |input: LogicalNode, expr: FilterExpr| LogicalNode::Filter { input: Box::new(input), expr };
    let rare = || FilterExpr::Eq(tag, CanonicalValue::String("rare".into()));

    // Two small lists are intersected, and no row is read.
    let high = || FilterExpr::Range { field: number, low: Some((CanonicalValue::Int(20), true)), high: None };
    let both = run(filtered(all_nodes(), FilterExpr::And(vec![high(), rare()])), TerminalSpec::Ids);
    assert_eq!(both.result, QueryResult::Ids(vec![key(33), key(49)]));
    assert_eq!(both.explain.pushed_filters.len(), 2, "{:?}", both.explain);
    assert_eq!((both.explain.residual_filters, both.explain.rows_scanned), (0, 0));

    // An index of every node with a number is read to list them all. To find the first, a plain scan does.
    let has = |field| filtered(all_nodes(), FilterExpr::IsPresent(field));
    let listed = run(has(number), TerminalSpec::Ids);
    assert_eq!(listed.explain.chosen_indexes, ["byN"]);
    let first = run(has(number), TerminalSpec::Exists);
    assert_eq!((first.result, first.explain.chosen_indexes), (QueryResult::Exists(true), vec![]));
    // Few nodes have a tag, so that index finds the first one sooner.
    let first = run(has(tag), TerminalSpec::Exists);
    assert_eq!((first.result, first.explain.chosen_indexes), (QueryResult::Exists(true), vec!["byTag".to_owned()]));

    let counted = run(filtered(all_nodes(), rare()), TerminalSpec::Count);
    assert_eq!((counted.result, counted.explain.chosen_indexes), (QueryResult::Count(4), vec!["byTag".to_owned()]));
    let counted = run(filtered(all_nodes(), high()), TerminalSpec::Count);
    assert_eq!((counted.result, counted.explain.chosen_indexes), (QueryResult::Count(44), vec!["byN".to_owned()]));

    let everything = run(LogicalNode::Source(SourceSpec::AllEntities { include_trashed: false }), TerminalSpec::Ids);
    let QueryResult::Ids(ids) = everything.result else { panic!("a list of keys") };
    assert_eq!((ids.len(), everything.explain.rows_scanned), (64, 65));

    let source = || LogicalNode::Source(SourceSpec::LiteralKeys(vec![key(0)]));
    let to_last = FilterExpr::HasLink { rel_kinds: vec![], dir: EdgeDir::Out, target: Some(key(3)) };
    let linked = run(filtered(source(), to_last), TerminalSpec::Ids);
    assert_eq!((linked.result, linked.explain.links_scanned), (QueryResult::Ids(vec![key(0)]), 3));
    let one_hop = TraverseSpec::Hops { rel_kinds: vec![], dir: EdgeDir::Out, min_hops: 1, max_hops: 1 };
    let reached = run(LogicalNode::Traverse { input: Box::new(source()), spec: one_hop }, TerminalSpec::Ids);
    assert_eq!((reached.result, reached.explain.links_scanned), (QueryResult::Ids([1, 2, 3].map(key).to_vec()), 3));
}
