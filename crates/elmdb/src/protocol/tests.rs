use super::*;
use elmdb_engine::{FieldId, IndexId, TypeId};
use elmdb_projections::{BuildState, IndexStatus as ProjIndexStatus};
use elmdb_query::{LogicalNode, OrderDir, OrderSpec, SourceSpec, TerminalSpec};

#[test]
fn stack3_protocol_cursor_codec_index_status_and_bounds() {
    // 1. `IndexStatus::from_proj` covers all 5 `BuildState` variants!
    let mut fields = BTreeMap::new();
    fields.insert(
        "t".into(),
        elmdb_engine::RawField { kind: elmdb_engine::RawFieldKind::String, optional: false, nullable: false },
    );
    let mut indexes = BTreeMap::new();
    indexes.insert(
        "i".into(),
        elmdb_engine::RawIndex {
            kind: elmdb_engine::RawIndexKind::Value {
                fields: vec!["t".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    let mut types = BTreeMap::new();
    types.insert("D".into(), elmdb_engine::RawType { fields, indexes, ..Default::default() });
    let mut relations = BTreeMap::new();
    relations.insert(
        "r".into(),
        elmdb_engine::RawRelation {
            cardinality: elmdb_engine::Cardinality::ManyToMany,
            acyclic: false,
            weighted: false,
            endpoints: vec![elmdb_engine::RawEndpoint { source: "D".into(), target: "D".into() }],
            declared_by: None,
        },
    );
    let (schema, _) =
        elmdb_engine::CompiledSchema::compile(&elmdb_engine::RawSchema { types, relations }, None).unwrap();
    let idx_id = schema.indexes[0].id;
    let mk = |state: BuildState| {
        IndexStatus::from_proj(&schema, &ProjIndexStatus { index_id: idx_id, name: "i".into(), state })
    };
    assert_eq!(mk(BuildState::Ready).state, "ready");
    assert_eq!(mk(BuildState::Building { built_up_to: EntityKey(1), high_water: EntityKey(9) }).state, "building");
    let reb = mk(BuildState::Rebuilding { built_up_to: EntityKey(2), high_water: EntityKey(10) });
    assert_eq!(reb.state, "rebuilding");
    assert_eq!(reb.built_up_to, Some(2));
    assert_eq!(reb.high_water, Some(10));
    let deg = mk(BuildState::Degraded { code: ErrorCode::Io, message: "disk".into() });
    assert_eq!(deg.state, "degraded");
    assert_eq!(deg.error.as_deref(), Some("disk"));
    assert_eq!(mk(BuildState::Failed { code: ErrorCode::UniqueViolation, message: "dup".into() }).state, "failed");

    // 2. Opaque cursor encode/decode/verify across EntityKey, Score, Field + all malformed cases!
    let src = LogicalNode::Source(SourceSpec::Type { type_id: TypeId(1), include_trashed: false });
    let ord_ek = OrderSpec::EntityKey(OrderDir::Asc);
    let ord_sc = OrderSpec::Score(OrderDir::Desc);
    let ord_f = OrderSpec::Field { field: FieldId(1), dir: OrderDir::Asc, locale: None };

    for dir in [OrderDir::Asc, OrderDir::Desc] {
        let legacy = OrderSpec::Field { field: FieldId(u16::MAX), dir, locale: None };
        let nested = |order| LogicalNode::Distinct {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(src.clone()),
                order,
                after: None,
                limit: Some(7),
            }),
        };
        // Same outer order, different inputs. A token from a nested
        // order must never resume the unfiltered source or the reverse order.
        let nested_hash = |dir| plan_cursor_fingerprint(&schema, &nested(OrderSpec::ExternalId(dir)), &ord_sc);
        let hash = nested_hash(dir);
        // Freeze the ec1 bytes in both directions and both positions.
        let (nested_token, direct_token) = match dir {
            OrderDir::Asc => (
                "ec1:b21588d6535444658f67db6fd99113a2020700000000000000000000000000f03f",
                "ec1:a65b622d8084ca70c752b6e13db0e9f80307000000000000000802000000c3a9",
            ),
            OrderDir::Desc => (
                "ec1:ea3e376c298b43b59d9f2680c39f3242020700000000000000000000000000f03f",
                "ec1:3045a1259da01801d8c9435b15a7d0830307000000000000000802000000c3a9",
            ),
        };
        let direct = OrderSpec::ExternalId(dir);
        let fingerprint = plan_cursor_fingerprint(&schema, &src, &direct);
        let boundary = Cursor::Field { value: CanonicalValue::String("é".into()), key: EntityKey(7) };
        assert_eq!(decode_opaque_cursor(direct_token, &fingerprint, &direct).unwrap(), boundary);
        assert_eq!(encode_opaque_cursor(&fingerprint, &boundary), direct_token);
        assert_eq!(hash, plan_cursor_fingerprint(&schema, &nested(legacy.clone()), &ord_sc));
        let token = encode_opaque_cursor(&hash, &Cursor::Score { score: 1.0, key: EntityKey(7) });
        assert_eq!(token, nested_token);
        assert!(decode_opaque_cursor(&token, &plan_cursor_fingerprint(&schema, &src, &ord_sc), &ord_sc).is_err());
        if dir == OrderDir::Asc {
            assert!(decode_opaque_cursor(&token, &nested_hash(OrderDir::Desc), &ord_sc).is_err());
        }
        assert_eq!(
            plan_cursor_fingerprint(&schema, &src, &legacy),
            plan_cursor_fingerprint(&schema, &src, &OrderSpec::ExternalId(dir))
        );
    }
    // Every page of every ordered query builds a token, so the definitions are hashed only once.
    schema.logical_digest(|_| panic!("the first token must cache the digest"));
    let h_ek = plan_cursor_fingerprint(&schema, &src, &ord_ek);
    let h_sc = plan_cursor_fingerprint(&schema, &src, &ord_sc);
    let h_f = plan_cursor_fingerprint(&schema, &src, &ord_f);
    assert_ne!(h_ek, h_sc);
    // Physical `tree_gen` / `epoch` ping-pong maintenance bump preserves the cursor fingerprint,
    // whereas any logical schema mutation changes it!
    let mut maint_schema = schema.clone();
    maint_schema.epoch += 1;
    if let Some(idx0) = maint_schema.indexes.first_mut() {
        idx0.tree_gen += 1;
    }
    assert_eq!(h_ek, plan_cursor_fingerprint(&maint_schema, &src, &ord_ek));
    let mut mutated_schema = schema.clone();
    mutated_schema.types[0].additional_fields = !mutated_schema.types[0].additional_fields;
    assert_ne!(h_ek, plan_cursor_fingerprint(&mutated_schema, &src, &ord_ek));

    // The value, temporary bytes and hex string have different lifetimes.
    // Prove the exact wire charge independently of the execution plan.
    for cursor in [
        Cursor::EntityKey(EntityKey(42)),
        Cursor::Offset(123),
        Cursor::Score { score: 1.25, key: EntityKey(7) },
        Cursor::Occurrence {
            boundary: Box::new(Cursor::Field { value: CanonicalValue::String("λ".into()), key: EntityKey(42) }),
            ordinal: 1,
        },
    ] {
        let token = encode_opaque_cursor(&h_ek, &cursor);
        let bytes = token.len() + (token.len() - OPAQUE_CURSOR_PREFIX.len()) / 2;
        assert_eq!(budgeted_cursor(Some(&cursor), bytes).unwrap(), Some(&cursor));
        assert_eq!(budgeted_cursor(Some(&cursor), bytes - 1).unwrap_err().code, ErrorCode::ResourceLimit);
    }
    let t_ek = encode_opaque_cursor(&h_ek, &Cursor::EntityKey(EntityKey(42)));
    assert_eq!(decode_opaque_cursor(&t_ek, &h_ek, &ord_ek).unwrap(), Cursor::EntityKey(EntityKey(42)));
    let t_sc = encode_opaque_cursor(&h_sc, &Cursor::Score { score: 1.25, key: EntityKey(7) });
    assert_eq!(decode_opaque_cursor(&t_sc, &h_sc, &ord_sc).unwrap(), Cursor::Score { score: 1.25, key: EntityKey(7) });
    let t_f =
        encode_opaque_cursor(&h_f, &Cursor::Field { value: CanonicalValue::String("hi".into()), key: EntityKey(3) });
    assert_eq!(
        decode_opaque_cursor(&t_f, &h_f, &ord_f).unwrap(),
        Cursor::Field { value: CanonicalValue::String("hi".into()), key: EntityKey(3) }
    );
    let t_off = encode_opaque_cursor(&h_f, &Cursor::Offset(123));
    assert_eq!(decode_opaque_cursor(&t_off, &h_f, &ord_f).unwrap(), Cursor::Offset(123));

    // Malformed prefix, odd hex, bad hi/lo hex, truncated (<25B), wrong plan hash, wrong len, NaN score, corrupt field, trailing bytes, kind mismatch!
    assert!(decode_opaque_cursor("bad:00", &h_ek, &ord_ek).is_err());
    assert!(decode_hex_cursor("abc").is_err());
    assert!(decode_hex_cursor("g0").is_err());
    assert!(decode_hex_cursor("0g").is_err());
    assert!(decode_opaque_cursor("ec1:001122", &h_ek, &ord_ek).is_err());
    assert!(decode_opaque_cursor(&t_ek, &h_sc, &ord_ek).is_err());
    assert!(decode_opaque_cursor(&format!("{t_ek}00"), &h_ek, &ord_ek).is_err());
    assert!(decode_opaque_cursor(&format!("{t_sc}00"), &h_sc, &ord_sc).is_err());
    let t_nan = encode_opaque_cursor(&h_sc, &Cursor::Score { score: f64::NAN, key: EntityKey(1) });
    assert!(decode_opaque_cursor(&t_nan, &h_sc, &ord_sc).is_err());
    assert!(decode_opaque_cursor(&format!("{t_f}ff"), &h_f, &ord_f).is_err());
    // Corrupt field value tag (0xFE)
    let mut bad_field_hex = t_f[..OPAQUE_CURSOR_PREFIX.len() + 25 * 2].to_string();
    bad_field_hex.push_str("fe");
    assert!(decode_opaque_cursor(&bad_field_hex, &h_f, &ord_f).is_err());
    // Kind mismatch (entityKey token decoded with Score order, matching hash)
    assert!(decode_opaque_cursor(&t_ek, &h_ek, &ord_sc).is_err());

    // `encode_plan_next_cursor`: Terminal(OrderSlice), bare OrderSlice, non-OrderSlice, None!
    let bare_os =
        LogicalNode::OrderSlice { input: Box::new(src.clone()), order: ord_ek.clone(), after: None, limit: Some(5) };
    let term_os = LogicalNode::Terminal { input: Box::new(bare_os.clone()), terminal: TerminalSpec::Ids };
    let c = Cursor::EntityKey(EntityKey(5));
    assert!(encode_plan_next_cursor(&schema, &LogicalPlan::new(term_os.clone()), Some(&c)).is_some());
    assert!(encode_plan_next_cursor(&schema, &LogicalPlan::new(bare_os), Some(&c)).is_some());
    assert!(encode_plan_next_cursor(&schema, &LogicalPlan::new(src), Some(&c)).is_none());
    assert!(encode_plan_next_cursor(&schema, &LogicalPlan::new(term_os), None).is_none());

    // 3. `compile_query_spec`: afterCursor combined with afterId / afterScore / afterValue rejected,
    //    and exact boundary `iterations == 10_000` accepted!
    let noop_res = |_: &str| Ok(Some(EntityKey(1)));
    for (aid, asc, aval) in
        [(Some("x".into()), None, None), (None, Some(1.0), None), (None, None, Some(serde_json::json!("v")))]
    {
        let err = compile_query_spec(
            &schema,
            &QuerySpec {
                source: QuerySource::Type { type_name: "D".into(), include_trashed: false },
                steps: vec![QueryStep::OrderSlice {
                    by: "id".into(),
                    field: None,
                    dir: "asc".into(),
                    locale: None,
                    after_id: aid,
                    after_score: asc,
                    after_value: aval,
                    after_cursor: Some(t_ek.clone()),
                    offset: None,
                    limit: Some(5),
                }],
                terminal: Some(QueryTerminal::Ids),
                explain: false,
            },
            noop_res,
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidArgument);
    }
    assert!(
        compile_query_spec(
            &schema,
            &QuerySpec {
                source: QuerySource::Type { type_name: "D".into(), include_trashed: false },
                steps: vec![QueryStep::GraphPpr {
                    rel_kinds: vec!["r".into()],
                    weighted: false,
                    seeds: vec![("x".into(), 1.0)],
                    damping: 0.85,
                    iterations: 10_000,
                    tolerance: 1e-6,
                }],
                terminal: Some(QueryTerminal::Ids),
                explain: false,
            },
            noop_res,
        )
        .is_ok()
    );
    assert!(
        compile_query_spec(
            &schema,
            &QuerySpec {
                source: QuerySource::Type { type_name: "D".into(), include_trashed: false },
                steps: vec![QueryStep::GraphLeiden {
                    rel_kinds: vec!["r".into()],
                    weighted: false,
                    resolution: 1.0,
                    seed: 1,
                    iterations: 10_000,
                }],
                terminal: Some(QueryTerminal::Ids),
                explain: false,
            },
            noop_res,
        )
        .is_ok()
    );
    // FuzzyLabel `max_distance` boundary: 0, 1, 2 accepted; 3 rejected (kills `> 2` mutants at compile_score).
    for (dist, expect_ok) in [(0u8, true), (1, true), (2, true), (3, false)] {
        let res = compile_query_spec(
            &schema,
            &QuerySpec {
                source: QuerySource::Type { type_name: "D".into(), include_trashed: false },
                steps: vec![QueryStep::Score {
                    spec: QueryScore::FuzzyLabel { field: "t".into(), query: "abc".into(), max_distance: dist },
                }],
                terminal: Some(QueryTerminal::Ids),
                explain: false,
            },
            noop_res,
        );
        assert_eq!(res.is_ok(), expect_ok, "fuzzy max_distance={dist} expect_ok={expect_ok}");
    }
    let _ = IndexId(0);
}

#[test]
fn stack4_canonical_coercion_literal_cursor_and_watch_hash_all_variants() {
    use elmdb_engine::FieldKind;
    // Keep compile test free of SubDbPool.

    // 1. `coerce_canonical_for_field_depth` covers every FieldKind, bounds, depth limit, and ref lookup:
    let mut res_id =
        |ext: &str| -> Result<Option<EntityKey>> { Ok(if ext == "known" { Some(EntityKey(77)) } else { None }) };
    assert_eq!(
        coerce_canonical_for_field(&CanonicalValue::Null, &FieldKind::Integer, &mut res_id).unwrap(),
        CanonicalValue::Null
    );
    assert_eq!(
        coerce_canonical_for_field(&CanonicalValue::Float(42.0), &FieldKind::Integer, &mut res_id).unwrap(),
        CanonicalValue::Int(42)
    );
    assert_eq!(
        coerce_canonical_for_field(&CanonicalValue::Float(42.5), &FieldKind::Int64, &mut res_id).unwrap(),
        CanonicalValue::Float(42.5)
    );
    assert_eq!(
        coerce_canonical_for_field(&CanonicalValue::Int(1234), &FieldKind::Timestamp, &mut res_id).unwrap(),
        CanonicalValue::Timestamp { ms: 1234, ns: 0 }
    );
    assert_eq!(
        coerce_canonical_for_field(&CanonicalValue::Float(1234.0), &FieldKind::Timestamp, &mut res_id).unwrap(),
        CanonicalValue::Timestamp { ms: 1234, ns: 0 }
    );
    assert_eq!(
        coerce_canonical_for_field(&CanonicalValue::Timestamp { ms: 50, ns: 9 }, &FieldKind::Timestamp, &mut res_id)
            .unwrap(),
        CanonicalValue::Timestamp { ms: 50, ns: 9 }
    );
    let ts_obj =
        CanonicalValue::object(vec![("ms".into(), CanonicalValue::Int(99)), ("ns".into(), CanonicalValue::Int(5))])
            .unwrap();
    assert_eq!(
        coerce_canonical_for_field(&ts_obj, &FieldKind::Timestamp, &mut res_id).unwrap(),
        CanonicalValue::Timestamp { ms: 99, ns: 5 }
    );
    let ts_bad_ns = CanonicalValue::object(vec![
        ("ms".into(), CanonicalValue::Int(99)),
        ("ns".into(), CanonicalValue::Int(1_000_000_000)),
    ])
    .unwrap();
    assert_eq!(
        coerce_canonical_for_field(&ts_bad_ns, &FieldKind::Timestamp, &mut res_id).unwrap_err().code,
        ErrorCode::ValidationFailed
    );
    let ts_str_ns = CanonicalValue::object(vec![
        ("ms".into(), CanonicalValue::Int(99)),
        ("ns".into(), CanonicalValue::String("x".into())),
    ])
    .unwrap();
    assert_eq!(
        coerce_canonical_for_field(&ts_str_ns, &FieldKind::Timestamp, &mut res_id).unwrap_err().code,
        ErrorCode::ValidationFailed
    );
    let ref_kind = FieldKind::Ref { to: vec![TypeId(1)], on_delete: elmdb_engine::OnDeletePolicy::Restrict };
    assert_eq!(
        coerce_canonical_for_field(&CanonicalValue::String("known".into()), &ref_kind, &mut res_id).unwrap(),
        CanonicalValue::EntityRef(77)
    );
    assert_eq!(
        coerce_canonical_for_field(&CanonicalValue::String("missing".into()), &ref_kind, &mut res_id).unwrap(),
        CanonicalValue::DanglingRef("missing".into())
    );
    assert_eq!(
        coerce_canonical_for_field(&CanonicalValue::Bytes(vec![1, 2]), &FieldKind::Bytes, &mut res_id).unwrap(),
        CanonicalValue::Bytes(vec![1, 2])
    );
    assert_eq!(
        coerce_canonical_for_field(
            &CanonicalValue::Array(vec![CanonicalValue::Int(1), CanonicalValue::Int(255)]),
            &FieldKind::Bytes,
            &mut res_id
        )
        .unwrap(),
        CanonicalValue::Bytes(vec![1, 255])
    );
    assert_eq!(
        coerce_canonical_for_field(
            &CanonicalValue::Array(vec![CanonicalValue::Int(256)]),
            &FieldKind::Bytes,
            &mut res_id
        )
        .unwrap_err()
        .code,
        ErrorCode::ValidationFailed
    );
    assert_eq!(
        coerce_canonical_for_field(
            &CanonicalValue::Array(vec![CanonicalValue::Int(10)]),
            &FieldKind::List(Box::new(FieldKind::Timestamp)),
            &mut res_id
        )
        .unwrap(),
        CanonicalValue::Array(vec![CanonicalValue::Timestamp { ms: 10, ns: 0 }])
    );
    // Depth > MAX_VALUE_DEPTH rejected:
    assert_eq!(
        coerce_canonical_for_field_depth(
            &CanonicalValue::Int(1),
            &FieldKind::Integer,
            &mut res_id,
            elmdb_wire::MAX_VALUE_DEPTH + 1
        )
        .unwrap_err()
        .code,
        ErrorCode::ValidationFailed
    );

    // 2. `LiteralCursor` + `OrderSlice` consumed, skipped, and mismatch error cases:
    let mut fields = BTreeMap::new();
    fields.insert(
        "ts".into(),
        elmdb_engine::RawField { kind: elmdb_engine::RawFieldKind::Timestamp, optional: false, nullable: false },
    );
    let mut types = BTreeMap::new();
    types.insert("D".into(), elmdb_engine::RawType { fields, indexes: BTreeMap::new(), ..Default::default() });
    let (schema, _) =
        elmdb_engine::CompiledSchema::compile(&elmdb_engine::RawSchema { types, relations: BTreeMap::new() }, None)
            .unwrap();
    let order_consumed = CanonicalQuerySpec {
        spec: QuerySpec {
            source: QuerySource::Type { type_name: "D".into(), include_trashed: false },
            steps: vec![QueryStep::OrderSlice {
                by: "field".into(),
                field: Some("ts".into()),
                dir: "asc".into(),
                locale: None,
                after_cursor: None,
                after_id: Some("known".into()),
                after_score: None,
                after_value: Some(serde_json::Value::Bool(true)),
                offset: None,
                limit: Some(5),
            }],
            terminal: Some(QueryTerminal::Ids),
            explain: false,
        },
        literals: vec![CanonicalValue::Timestamp { ms: 500, ns: 0 }],
    };
    assert!(compile_query_spec_canonical(&schema, &order_consumed, &mut res_id).is_ok());

    // A null `after_value` without an `after_id` starts at the first row and still consumes its literal.
    let mut order_skipped = order_consumed.clone();
    if let QueryStep::OrderSlice { ref mut after_id, ref mut after_value, .. } = order_skipped.spec.steps[0] {
        *after_id = None;
        *after_value = Some(serde_json::Value::Null);
    }
    order_skipped.literals = vec![CanonicalValue::Null];
    assert!(compile_query_spec_canonical(&schema, &order_skipped, &mut res_id).is_ok());

    // Extra unconsumed literal fails `LiteralCursor::finish` cleanly!
    let mut extra_lit = order_consumed.clone();
    extra_lit.literals.push(CanonicalValue::Int(1));
    assert_eq!(compile_query_spec_canonical(&schema, &extra_lit, &mut res_id).unwrap_err().code, ErrorCode::Internal);

    // Missing literal in `skip_one` fails cleanly!
    let mut bad_skip = order_skipped;
    bad_skip.literals = vec![CanonicalValue::Int(1)];
    bad_skip.spec.steps.push(bad_skip.spec.steps[0].clone());
    assert_eq!(compile_query_spec_canonical(&schema, &bad_skip, &mut res_id).unwrap_err().code, ErrorCode::Internal);

    // 3. `watch_hash_128` covers EVERY `CanonicalQueryAnswerBody` variant + `-0.0`/`+0.0` +
    //    `Timestamp` vs `Int` + `Bytes` vs `Array` + `highlights` + `next_cursor`!
    let mk_ans = |body: CanonicalQueryAnswerBody, cur: Option<&str>| CanonicalQueryAnswer {
        body,
        explain: None,
        next_cursor: cur.map(str::to_owned),
    };
    let row_ts = CanonicalRow {
        id: "r1".into(),
        type_name: "D".into(),
        trashed: false,
        fields: BTreeMap::from([("v".into(), CanonicalValue::Timestamp { ms: 1000, ns: 0 })]),
    };
    let row_int = CanonicalRow {
        id: "r1".into(),
        type_name: "D".into(),
        trashed: false,
        fields: BTreeMap::from([("v".into(), CanonicalValue::Int(1000))]),
    };
    let row_bytes = CanonicalRow {
        id: "r1".into(),
        type_name: "D".into(),
        trashed: false,
        fields: BTreeMap::from([("v".into(), CanonicalValue::Bytes(vec![1, 2]))]),
    };
    let row_arr = CanonicalRow {
        id: "r1".into(),
        type_name: "D".into(),
        trashed: false,
        fields: BTreeMap::from([(
            "v".into(),
            CanonicalValue::Array(vec![CanonicalValue::Int(1), CanonicalValue::Int(2)]),
        )]),
    };
    assert_ne!(
        mk_ans(CanonicalQueryAnswerBody::Rows { rows: vec![row_ts.clone()] }, None).watch_hash_128(),
        mk_ans(CanonicalQueryAnswerBody::Rows { rows: vec![row_int] }, None).watch_hash_128(),
    );
    assert_ne!(
        mk_ans(CanonicalQueryAnswerBody::Rows { rows: vec![row_bytes] }, None).watch_hash_128(),
        mk_ans(CanonicalQueryAnswerBody::Rows { rows: vec![row_arr] }, None).watch_hash_128(),
    );
    // `-0.0` and `+0.0` normalize identically in `Sum` and `Hit.score`, while `1.0` differs!
    assert_eq!(
        mk_ans(CanonicalQueryAnswerBody::Sum { sum: -0.0 }, None).watch_hash_128(),
        mk_ans(CanonicalQueryAnswerBody::Sum { sum: 0.0 }, None).watch_hash_128(),
    );
    assert_ne!(
        mk_ans(CanonicalQueryAnswerBody::Sum { sum: 0.0 }, None).watch_hash_128(),
        mk_ans(CanonicalQueryAnswerBody::Sum { sum: 1.0 }, None).watch_hash_128(),
    );
    let hit_pos0 = CanonicalHit { id: "a".into(), score: 0.0, row: None, highlights: None };
    let hit_neg0 = CanonicalHit { id: "a".into(), score: -0.0, row: None, highlights: None };
    let hit_hl = CanonicalHit {
        id: "a".into(),
        score: 1.5,
        row: Some(Box::new(row_ts)),
        highlights: Some(Box::new(BTreeMap::from([("f".into(), vec![(0, 1, 3)])]))),
    };
    assert_eq!(
        mk_ans(CanonicalQueryAnswerBody::Hits { hits: vec![hit_pos0.clone()] }, None).watch_hash_128(),
        mk_ans(CanonicalQueryAnswerBody::Hits { hits: vec![hit_neg0] }, None).watch_hash_128(),
    );
    assert_ne!(
        mk_ans(CanonicalQueryAnswerBody::Hits { hits: vec![hit_pos0] }, None).watch_hash_128(),
        mk_ans(CanonicalQueryAnswerBody::Hits { hits: vec![hit_hl.clone()] }, None).watch_hash_128(),
    );
    // Distinct hashes across every remaining `CanonicalQueryAnswerBody` variant + `next_cursor`:
    let variants = vec![
        mk_ans(CanonicalQueryAnswerBody::Ids { ids: vec!["a".into()] }, None).watch_hash_128(),
        mk_ans(CanonicalQueryAnswerBody::Ids { ids: vec!["a".into()] }, Some("ec1:aa")).watch_hash_128(),
        mk_ans(CanonicalQueryAnswerBody::Count { count: 1 }, None).watch_hash_128(),
        mk_ans(CanonicalQueryAnswerBody::Exists { exists: true }, None).watch_hash_128(),
        mk_ans(
            CanonicalQueryAnswerBody::MinMax { min: Some(CanonicalValue::Int(1)), max: Some(CanonicalValue::Int(2)) },
            None,
        )
        .watch_hash_128(),
        mk_ans(CanonicalQueryAnswerBody::MinMax { min: None, max: None }, None).watch_hash_128(),
        mk_ans(CanonicalQueryAnswerBody::GroupCounts { groups: vec![(CanonicalValue::Int(1), 2)] }, None)
            .watch_hash_128(),
        mk_ans(CanonicalQueryAnswerBody::Groups { groups: vec![(CanonicalValue::Int(1), vec!["a".into()])] }, None)
            .watch_hash_128(),
        mk_ans(CanonicalQueryAnswerBody::Degrees { degrees: vec![("a".into(), 3)] }, None).watch_hash_128(),
        mk_ans(CanonicalQueryAnswerBody::GraphGroups { groups: vec![vec!["a".into()]] }, None).watch_hash_128(),
        mk_ans(CanonicalQueryAnswerBody::GraphTopo { order: vec!["a".into()], cycles: 1 }, None).watch_hash_128(),
        mk_ans(CanonicalQueryAnswerBody::GraphPpr { scores: vec![hit_hl], converged: true, iterations: 4 }, None)
            .watch_hash_128(),
    ];
    let unique_hashes: std::collections::HashSet<[u8; 16]> = variants.iter().copied().collect();
    assert_eq!(unique_hashes.len(), variants.len(), "every answer variant + cursor must produce a distinct hash");

    // 4. `hash_str` sensitivity (kills `hash_str -> ()`), `exact_f64_to_i64` bounds on both Integer & Timestamp,
    //    and exact `MAX_VALUE_DEPTH` nesting boundary (kills `depth > 64 -> >=` and `depth + 1 -> *`)!
    let row_id_a = CanonicalRow {
        id: "a".into(),
        type_name: "T".into(),
        trashed: false,
        fields: BTreeMap::from([("k".into(), CanonicalValue::Int(1))]),
    };
    let row_id_b = CanonicalRow { id: "b".into(), ..row_id_a.clone() };
    let row_type_b = CanonicalRow { type_name: "U".into(), ..row_id_a.clone() };
    let row_field_b =
        CanonicalRow { fields: BTreeMap::from([("k2".into(), CanonicalValue::Int(1))]), ..row_id_a.clone() };
    let h_a = mk_ans(CanonicalQueryAnswerBody::Rows { rows: vec![row_id_a] }, None).watch_hash_128();
    assert_ne!(h_a, mk_ans(CanonicalQueryAnswerBody::Rows { rows: vec![row_id_b] }, None).watch_hash_128());
    assert_ne!(h_a, mk_ans(CanonicalQueryAnswerBody::Rows { rows: vec![row_type_b] }, None).watch_hash_128());
    assert_ne!(h_a, mk_ans(CanonicalQueryAnswerBody::Rows { rows: vec![row_field_b] }, None).watch_hash_128());

    // `exact_f64_to_i64` boundary tests for BOTH Integer and Timestamp:
    // Use `matches!` (not `assert_eq!`) because `CanonicalValue::PartialEq` equates `Float(7.0) == Int(7)`.
    assert!(matches!(
        coerce_canonical_for_field(&CanonicalValue::Float(7.0), &FieldKind::Integer, &mut res_id).unwrap(),
        CanonicalValue::Int(7)
    ));
    assert!(matches!(
        coerce_canonical_for_field(&CanonicalValue::Float(i64::MIN as f64), &FieldKind::Integer, &mut res_id)
            .unwrap(),
        CanonicalValue::Int(v) if v == i64::MIN
    ));
    for bad in [7.5, f64::INFINITY, f64::NEG_INFINITY, f64::NAN, -1e20, i64::MAX as f64, 1e20] {
        let v = CanonicalValue::Float(bad);
        assert!(matches!(
            coerce_canonical_for_field(&v, &FieldKind::Integer, &mut res_id).unwrap(),
            CanonicalValue::Float(_)
        ));
        assert!(matches!(
            coerce_canonical_for_field(&v, &FieldKind::Timestamp, &mut res_id).unwrap(),
            CanonicalValue::Float(_)
        ));
    }
    assert_eq!(
        coerce_canonical_for_field(&CanonicalValue::Float(42.0), &FieldKind::Timestamp, &mut res_id).unwrap(),
        CanonicalValue::Timestamp { ms: 42, ns: 0 }
    );

    // Exact nesting depth boundary: depth == MAX_VALUE_DEPTH (64) succeeds, depth == 65 fails!
    let mut kind_ok = FieldKind::Integer;
    let mut val_ok = CanonicalValue::Int(1);
    for _ in 0..elmdb_wire::MAX_VALUE_DEPTH {
        kind_ok = FieldKind::List(Box::new(kind_ok));
        val_ok = CanonicalValue::Array(vec![val_ok]);
    }
    assert!(coerce_canonical_for_field(&val_ok, &kind_ok, &mut res_id).is_ok());
    let kind_too_deep = FieldKind::List(Box::new(kind_ok));
    let val_too_deep = CanonicalValue::Array(vec![val_ok]);
    assert_eq!(
        coerce_canonical_for_field(&val_too_deep, &kind_too_deep, &mut res_id).unwrap_err().code,
        ErrorCode::ValidationFailed
    );
}

#[test]
fn stack5_fuzz_protocol_coerce_reaches_all_field_kinds_and_query_compile() {
    let schema = fuzz_representative_schema();
    let item = schema.type_by_name("Item").expect("Item type present");
    assert_eq!(item.fields().len(), 12, "representative schema must cover all 12 FieldKinds");
    assert_eq!(schema.indexes.len(), 6, "representative schema must cover all 6 IndexKinds");
    assert_eq!(schema.relations.len(), 1, "representative schema must include relation");

    // Arbitrary JSON input exercises direct `coerce_json_for_field` across every field of every type.
    let (coercions, q_ok_val) = fuzz_protocol_coerce_input(&schema, br#"42"#);
    assert_eq!(coercions, 13, "1 Target field + 12 Item fields must be coerced");
    assert!(!q_ok_val);

    // Valid `QuerySpec` targeting `"Item"` compiles through `compile_query_spec` -> `coerce_json_for_field`.
    let spec_json = serde_json::to_vec(&QuerySpec {
        source: QuerySource::Type { type_name: "Item".into(), include_trashed: false },
        steps: vec![QueryStep::Filter {
            expr: QueryFilter::And {
                filters: vec![
                    QueryFilter::Eq { field: "i".into(), value: serde_json::json!(7) },
                    QueryFilter::Eq { field: "en".into(), value: serde_json::json!("a") },
                    QueryFilter::Eq { field: "rf".into(), value: serde_json::json!("target-1") },
                ],
            },
        }],
        terminal: Some(QueryTerminal::Ids),
        explain: false,
    })
    .unwrap();
    let (spec_coercions, q_ok) = fuzz_protocol_coerce_input(&schema, &spec_json);
    assert_eq!(spec_coercions, 13);
    assert!(q_ok, "QuerySpec against representative schema must compile and reach coerce_json_for_field");

    // Invalid UTF-8 / non-JSON bytes do not panic and report 0 coercions.
    assert_eq!(fuzz_protocol_coerce_input(&schema, b"\xff\xfe"), (0, false));
}

#[test]
fn single_pass_materialize_query_answer_matches_canonical_into_json_across_all_variants() {
    let mut schema = fuzz_representative_schema();
    let item_tid = schema.type_by_name("Item").unwrap().id;
    // Exercise full 3-tier resolution (Active > Extra > Archived(highest FieldId)), including:
    // - an unset active field (`unset_active`) with shadowed archived & extra values,
    // - an active field (`s`) shadowing both extra & archived entries of the same name,
    // - an extra field (`extra_wins`) shadowing an archived field,
    // - two archived fields with the same name (`dup_archived`), where higher FieldId wins,
    // - an unshadowed archived field (`old_field`).
    let archived_old_fid = FieldId(95);
    let archived_dup_low_fid = FieldId(96);
    let archived_dup_high_fid = FieldId(97);
    let archived_extra_wins_fid = FieldId(98);
    let archived_unset_active_fid = FieldId(99);
    let archived_s_fid = FieldId(100);
    let unset_active_fid = FieldId(101);
    let active_s_fid = schema.type_by_name("Item").unwrap().field_by_name("s").unwrap().id;
    if let Some(td) = schema.types.iter_mut().find(|t| t.id == item_tid) {
        for (id, name, archived) in [
            (archived_old_fid, "old_field", true),
            (archived_dup_low_fid, "dup_archived", true),
            (archived_dup_high_fid, "dup_archived", true),
            (archived_extra_wins_fid, "extra_wins", true),
            (archived_unset_active_fid, "unset_active", true),
            (archived_s_fid, "s", true),
            (unset_active_fid, "unset_active", false),
        ] {
            td.fields_mut().push(elmdb_engine::FieldDef {
                id,
                name: name.into(),
                kind: FieldKind::String,
                optional: true,
                nullable: true,
                archived,
            });
        }
    }

    let plan = compile_query_spec(
        &schema,
        &QuerySpec {
            source: QuerySource::Type { type_name: "Item".into(), include_trashed: false },
            steps: vec![],
            terminal: Some(QueryTerminal::Ids),
            explain: false,
        },
        |_| Ok(None),
    )
    .unwrap();

    let make_row = |tid: TypeId| {
        let mut fields = BTreeMap::new();
        fields.insert(active_s_fid, CanonicalValue::String("active-val".into()));
        fields.insert(archived_old_fid, CanonicalValue::String("archived-val".into()));
        // Poison refs (777..=781) on every shadowed tier: lookup errors if any loser is ever resolved!
        fields.insert(archived_dup_low_fid, CanonicalValue::EntityRef(777));
        fields.insert(archived_dup_high_fid, CanonicalValue::String("higher-archived".into()));
        fields.insert(archived_extra_wins_fid, CanonicalValue::EntityRef(778));
        fields.insert(archived_unset_active_fid, CanonicalValue::EntityRef(779));
        fields.insert(archived_s_fid, CanonicalValue::EntityRef(780));
        let mut extra = BTreeMap::new();
        extra.insert("s".into(), CanonicalValue::EntityRef(781));
        extra.insert("unset_active".into(), CanonicalValue::EntityRef(782));
        extra.insert("extra_wins".into(), CanonicalValue::String("from-extra".into()));
        extra.insert(
            "dyn_obj".into(),
            CanonicalValue::Object(vec![
                ("n".into(), CanonicalValue::Null),
                ("b".into(), CanonicalValue::Bool(true)),
                ("i".into(), CanonicalValue::Int(-7)),
                ("f".into(), CanonicalValue::float(2.5).unwrap()),
                ("ts".into(), CanonicalValue::Timestamp { ms: 1_700_000_000_000, ns: 0 }),
                ("bytes".into(), CanonicalValue::Bytes(vec![1, 2, 3])),
                ("dangling".into(), CanonicalValue::DanglingRef("gone-1".into())),
                ("ref_a".into(), CanonicalValue::EntityRef(10)),
                ("ref_b".into(), CanonicalValue::EntityRef(10)),
                ("arr".into(), CanonicalValue::Array(vec![CanonicalValue::EntityRef(20), CanonicalValue::Int(9)])),
            ]),
        );
        elmdb_query::ProjectedRow {
            key: EntityKey(1),
            id: "Item-1".into(),
            type_id: tid,
            trashed: false,
            fields,
            extra,
        }
    };

    // Unknown-type fallback row without poison refs (unknown types have no schema shadowing).
    let make_unknown_type_row = || {
        let mut fields = BTreeMap::new();
        fields.insert(active_s_fid, CanonicalValue::EntityRef(10));
        let mut extra = BTreeMap::new();
        extra.insert("k".into(), CanonicalValue::DanglingRef("d-unk".into()));
        elmdb_query::ProjectedRow {
            key: EntityKey(2),
            id: "Unknown-2".into(),
            type_id: TypeId(999),
            trashed: false,
            fields,
            extra,
        }
    };

    let make_variants = || -> Vec<QueryResult> {
        vec![
            QueryResult::Ids(vec![EntityKey(10), EntityKey(10), EntityKey(999)]),
            QueryResult::Rows(vec![make_row(item_tid), make_unknown_type_row()]),
            QueryResult::Hits(vec![elmdb_query::HitOutput {
                key: EntityKey(10),
                score: 1.25,
                row: Some(make_row(item_tid)),
                highlights: None,
            }]),
            QueryResult::Count(42),
            QueryResult::Exists(true),
            QueryResult::Sum(12.5),
            QueryResult::MinMax {
                min: Some(CanonicalValue::EntityRef(10)),
                max: Some(CanonicalValue::DanglingRef("d".into())),
            },
            QueryResult::GroupCounts(vec![(CanonicalValue::EntityRef(10), 3)]),
            QueryResult::Groups(vec![(CanonicalValue::String("g".into()), vec![EntityKey(10), EntityKey(20)])]),
            QueryResult::Degrees(vec![(EntityKey(10), 4)]),
            QueryResult::GraphGroups(vec![vec![EntityKey(10), EntityKey(20)]]),
            QueryResult::GraphTopo(elmdb_query::TopoResult { order: vec![EntityKey(10)], cycles: 0 }),
            QueryResult::GraphPpr(elmdb_query::PprResult {
                scores: vec![(EntityKey(10), 0.75)],
                converged: true,
                iterations: 5,
            }),
        ]
    };

    let explain = elmdb_query::ExplainPlan::default();
    let resolve = |ek: EntityKey| -> Result<Option<String>> {
        match ek.0 {
            10 => Ok(Some("Target-10".into())),
            20 => Ok(Some("Target-20".into())),
            777..=782 => {
                Err(ElmdbError::new(ErrorCode::Internal, format!("shadowed field ref {} must never be resolved", ek.0)))
            }
            _ => Ok(None),
        }
    };

    // Direct parity check against `elmdb_engine::resolve_row_fields_parts`.
    let sample = make_row(item_tid);
    let item_td = schema.type_by_id(item_tid).unwrap();
    let expected_canonical_fields = elmdb_engine::resolve_row_fields_parts(item_td, &sample.fields, &sample.extra);
    assert_eq!(expected_canonical_fields.get("s"), Some(&CanonicalValue::String("active-val".into())));
    assert_eq!(expected_canonical_fields.get("old_field"), Some(&CanonicalValue::String("archived-val".into())));
    assert_eq!(expected_canonical_fields.get("extra_wins"), Some(&CanonicalValue::String("from-extra".into())));
    assert_eq!(expected_canonical_fields.get("dup_archived"), Some(&CanonicalValue::String("higher-archived".into())));
    assert!(
        !expected_canonical_fields.contains_key("unset_active"),
        "unset active field must not be resurrected from archived or extra"
    );

    let direct_inputs = make_variants();
    let canonical_inputs = make_variants();
    for (r1, r2) in direct_inputs.into_iter().zip(canonical_inputs) {
        let direct = materialize_query_answer(&schema, &plan, r1, Some(&explain), None, resolve).unwrap();
        let canon = materialize_query_answer_canonical(&schema, &plan, r2, Some(&explain), None, resolve).unwrap();
        if let CanonicalQueryAnswerBody::Rows { ref rows } = canon.body {
            assert_eq!(rows[0].fields.get("s"), Some(&CanonicalValue::String("active-val".into())));
            assert_eq!(rows[0].fields.get("old_field"), Some(&CanonicalValue::String("archived-val".into())));
            assert_eq!(rows[0].fields.get("extra_wins"), Some(&CanonicalValue::String("from-extra".into())));
            assert_eq!(rows[0].fields.get("dup_archived"), Some(&CanonicalValue::String("higher-archived".into())));
            assert!(!rows[0].fields.contains_key("unset_active"));
            assert_eq!(rows[0].fields.len(), expected_canonical_fields.len());
            if let Some(CanonicalValue::Object(entries)) = rows[0].fields.get("dyn_obj") {
                assert!(entries.contains(&("dangling".into(), CanonicalValue::String("gone-1".into()))));
                assert!(entries.contains(&("ref_a".into(), CanonicalValue::String("Target-10".into()))));
            }
        }
        let via_canon = canon.into_json();
        assert_eq!(serde_json::to_value(&direct).unwrap(), serde_json::to_value(&via_canon).unwrap());
    }
}

#[test]
fn order_slice_offset_validation_and_zero_offset() {
    let schema: Schema = serde_json::from_value(serde_json::json!({
        "types": { "Item": { "fields": { "n": { "type": "integer" } } } }
    }))
    .unwrap();
    let raw: elmdb_engine::RawSchema = (&schema).into();
    let compiled = elmdb_engine::CompiledSchema::compile(&raw, None).unwrap().0;

    let mk_spec = |after_cursor: Option<String>,
                   after_id: Option<String>,
                   after_score: Option<f64>,
                   after_value: Option<serde_json::Value>,
                   offset: Option<u64>| QuerySpec {
        source: QuerySource::Type { type_name: "Item".into(), include_trashed: false },
        steps: vec![QueryStep::OrderSlice {
            by: "id".into(),
            field: None,
            dir: "asc".into(),
            locale: None,
            after_id,
            after_score,
            after_value,
            after_cursor,
            offset,
            limit: Some(10),
        }],
        terminal: Some(QueryTerminal::Ids),
        explain: false,
    };

    // `offset` cannot combine with any cursor field (`afterCursor`, `afterId`, `afterScore`, `afterValue`).
    for (ac, ai, asc, av) in [
        (Some("tok".into()), None, None, None),
        (None, Some("id1".into()), None, None),
        (None, None, Some(1.0), None),
        (None, None, None, Some(serde_json::json!(1))),
    ] {
        let err = compile_query_spec(&compiled, &mk_spec(ac, ai, asc, av, Some(2)), &mut |_: &str| Ok(None))
            .expect_err("combining offset with cursor field must fail");
        assert_eq!(err.code, ErrorCode::InvalidArgument);
    }

    // `offset: Some(0)` compiles to `after: None` (kills `off > 0` -> `off >= 0`).
    let plan0 =
        compile_query_spec(&compiled, &mk_spec(None, None, None, None, Some(0)), &mut |_: &str| Ok(None)).unwrap();
    let elmdb_query::LogicalNode::Terminal { input, .. } = &plan0.root else { panic!("expected terminal") };
    let elmdb_query::LogicalNode::OrderSlice { after, .. } = input.as_ref() else { panic!("expected OrderSlice") };
    assert!(after.is_none(), "offset 0 must compile to after: None");

    // `offset: Some(1)` compiles to `after: Some(Cursor::Offset(1))` (kills `off > 0` -> `off > 1`).
    let plan1 =
        compile_query_spec(&compiled, &mk_spec(None, None, None, None, Some(1)), &mut |_: &str| Ok(None)).unwrap();
    let elmdb_query::LogicalNode::Terminal { input, .. } = &plan1.root else { panic!("expected terminal") };
    let elmdb_query::LogicalNode::OrderSlice { after, .. } = input.as_ref() else { panic!("expected OrderSlice") };
    assert_eq!(*after, Some(elmdb_query::Cursor::Offset(1)));

    // `offset: Some(5)` compiles to `after: Some(Cursor::Offset(5))`.
    let plan5 =
        compile_query_spec(&compiled, &mk_spec(None, None, None, None, Some(5)), &mut |_: &str| Ok(None)).unwrap();
    let elmdb_query::LogicalNode::Terminal { input, .. } = &plan5.root else { panic!("expected terminal") };
    let elmdb_query::LogicalNode::OrderSlice { after, .. } = input.as_ref() else { panic!("expected OrderSlice") };
    assert_eq!(*after, Some(elmdb_query::Cursor::Offset(5)));
}

#[test]
fn stage3a_protocol_preview_fields_validates_string_and_auto_includes_mask() {
    let schema: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Item": {
                "fields": {
                    "title": { "type": "string" },
                    "seq": { "type": "integer" }
                }
            }
        }
    }))
    .unwrap();
    let raw: elmdb_engine::RawSchema = (&schema).into();
    let compiled = elmdb_engine::CompiledSchema::compile(&raw, None).unwrap().0;
    let td = compiled.type_by_name("Item").unwrap();
    let f_title = td.field_by_name("title").unwrap().id;
    let f_seq = td.field_by_name("seq").unwrap().id;

    // 1. Valid String previewField auto-includes `title` into explicit `fields: ["seq"]` FieldMask.
    let ok_spec = QuerySpec {
        source: QuerySource::Type { type_name: "Item".into(), include_trashed: false },
        steps: vec![],
        terminal: Some(QueryTerminal::Rows {
            fields: Some(vec!["seq".into()]),
            preview_fields: BTreeMap::from([("title".into(), 128)]),
        }),
        explain: false,
    };
    let plan = compile_query_spec(&compiled, &ok_spec, &mut |_: &str| Ok(None)).unwrap();
    let elmdb_query::LogicalNode::Terminal {
        terminal: elmdb_query::TerminalSpec::Rows { fields: Some(fm), preview_fields },
        ..
    } = &plan.root
    else {
        panic!("expected Rows terminal with FieldMask");
    };
    assert!(fm.contains(f_seq));
    assert!(fm.contains(f_title), "previewFields key must be auto-included in FieldMask");
    assert_eq!(preview_fields.get(&f_title), Some(&128));

    // A local predicate sees the full value before EARS applies the projection.
    let local = QuerySpec {
        terminal: Some(QueryTerminal::RowsForLocalFilter {
            fields: Some(vec!["seq".into()]),
            preview_fields: BTreeMap::from([("title".into(), 128)]),
        }),
        ..ok_spec.clone()
    };
    let plan = compile_query_spec(&compiled, &local, &mut |_: &str| Ok(None)).unwrap();
    assert!(matches!(
        plan.root,
        elmdb_query::LogicalNode::Terminal {
            terminal: elmdb_query::TerminalSpec::Rows { fields: None, preview_fields }, ..
        } if preview_fields.is_empty()
    ));

    // 2. Non-String previewField rejected on BOTH typed (`QuerySource::Type`) and untyped (`QuerySource::Ids`)!
    let bad_typed = QuerySpec {
        source: QuerySource::Type { type_name: "Item".into(), include_trashed: false },
        steps: vec![],
        terminal: Some(QueryTerminal::Rows { fields: None, preview_fields: BTreeMap::from([("seq".into(), 64)]) }),
        explain: false,
    };
    assert_eq!(
        compile_query_spec(&compiled, &bad_typed, &mut |_: &str| Ok(None)).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    let bad_untyped = QuerySpec {
        source: QuerySource::Ids { ids: vec!["i1".into()] },
        steps: vec![],
        terminal: Some(QueryTerminal::Rows { fields: None, preview_fields: BTreeMap::from([("seq".into(), 64)]) }),
        explain: false,
    };
    assert_eq!(
        compile_query_spec(&compiled, &bad_untyped, &mut |_: &str| Ok(Some(EntityKey(1)))).unwrap_err().code,
        ErrorCode::InvalidArgument
    );

    // 3. `maxBytes == 0` rejected as InvalidArgument.
    let bad_zero = QuerySpec {
        source: QuerySource::Type { type_name: "Item".into(), include_trashed: false },
        steps: vec![],
        terminal: Some(QueryTerminal::Rows { fields: None, preview_fields: BTreeMap::from([("title".into(), 0)]) }),
        explain: false,
    };
    assert_eq!(
        compile_query_spec(&compiled, &bad_zero, &mut |_: &str| Ok(None)).unwrap_err().code,
        ErrorCode::InvalidArgument
    );

    // 4. `fuzz_decode_opaque_cursor` accepts valid encoded cursors and rejects invalid UTF-8 / garbage.
    let valid_tok = encode_opaque_cursor(&[0xA5u8; 16], &Cursor::EntityKey(EntityKey(42)));
    assert!(fuzz_decode_opaque_cursor(valid_tok.as_bytes()));
    assert!(!fuzz_decode_opaque_cursor(&[0xFF, 0xFE]));
    assert!(!fuzz_decode_opaque_cursor(b"ec1:notvalidhex"));
}

#[test]
fn protocol_coerce_comprehensive_boundaries() {
    // 1. `json_to_canonical_depth`: exact MAX_VALUE_DEPTH succeeds, MAX_VALUE_DEPTH + 1 fails (Array & Object).
    let nest_array = |levels: usize| {
        let mut v = serde_json::json!(1);
        for _ in 0..levels {
            v = serde_json::Value::Array(vec![v]);
        }
        v
    };
    let nest_object = |levels: usize| {
        let mut v = serde_json::json!(1);
        for _ in 0..levels {
            let mut m = serde_json::Map::new();
            m.insert("k".into(), v);
            v = serde_json::Value::Object(m);
        }
        v
    };
    assert!(json_to_canonical(&nest_array(elmdb_wire::MAX_VALUE_DEPTH)).is_ok());
    assert_eq!(
        json_to_canonical(&nest_array(elmdb_wire::MAX_VALUE_DEPTH + 1)).unwrap_err().code,
        ErrorCode::ValidationFailed
    );
    assert!(json_to_canonical(&nest_object(elmdb_wire::MAX_VALUE_DEPTH)).is_ok());
    assert_eq!(
        json_to_canonical(&nest_object(elmdb_wire::MAX_VALUE_DEPTH + 1)).unwrap_err().code,
        ErrorCode::ValidationFailed
    );
    // Reserved `__proto__`, `u64 > i64::MAX`, and `-0.0` normalization.
    assert_eq!(
        json_to_canonical(&serde_json::json!({ "__proto__": 1 })).unwrap_err().code,
        ErrorCode::ValidationFailed
    );
    assert_eq!(json_to_canonical(&serde_json::json!(u64::MAX)).unwrap(), CanonicalValue::Float(u64::MAX as f64));
    let neg_zero = json_to_canonical(&serde_json::json!(-0.0)).unwrap();
    match neg_zero {
        CanonicalValue::Float(f) => assert_eq!(f.to_bits(), 0.0f64.to_bits()),
        other => panic!("expected Float(0.0), got {other:?}"),
    }

    // 2. `canonical_to_json` all variants + `parse_edge_dir` / `parse_order_dir`.
    assert_eq!(canonical_to_json(&CanonicalValue::Null), serde_json::Value::Null);
    assert_eq!(canonical_to_json(&CanonicalValue::Bool(true)), serde_json::json!(true));
    assert_eq!(canonical_to_json(&CanonicalValue::Int(-7)), serde_json::json!(-7));
    assert_eq!(canonical_to_json(&CanonicalValue::Float(1.5)), serde_json::json!(1.5));
    assert_eq!(canonical_to_json(&CanonicalValue::Float(f64::NAN)), serde_json::Value::Null);
    assert_eq!(canonical_to_json(&CanonicalValue::Timestamp { ms: 42, ns: 9 }), serde_json::json!(42));
    assert_eq!(canonical_to_json(&CanonicalValue::String("hi".into())), serde_json::json!("hi"));
    assert_eq!(canonical_to_json(&CanonicalValue::DanglingRef("d1".into())), serde_json::json!("d1"));
    assert_eq!(canonical_to_json(&CanonicalValue::EntityRef(7)), serde_json::json!("__entity_key:7"));
    assert_eq!(canonical_to_json(&CanonicalValue::Bytes(vec![1, 255])), serde_json::json!([1, 255]));
    assert_eq!(canonical_to_json(&CanonicalValue::Array(vec![CanonicalValue::Int(3)])), serde_json::json!([3]));
    assert_eq!(
        canonical_to_json(&CanonicalValue::object(vec![("a".into(), CanonicalValue::Int(1))]).unwrap()),
        serde_json::json!({ "a": 1 })
    );
    for (s, exp) in [
        ("out", EdgeDir::Out),
        ("Out", EdgeDir::Out),
        ("in", EdgeDir::In),
        ("In", EdgeDir::In),
        ("both", EdgeDir::Both),
        ("Both", EdgeDir::Both),
    ] {
        assert_eq!(parse_edge_dir(s).unwrap(), exp);
    }
    assert_eq!(parse_edge_dir("sideways").unwrap_err().code, ErrorCode::InvalidArgument);
    for (s, exp) in [("asc", OrderDir::Asc), ("Asc", OrderDir::Asc), ("desc", OrderDir::Desc), ("Desc", OrderDir::Desc)]
    {
        assert_eq!(parse_order_dir(s).unwrap(), exp);
    }
    assert_eq!(parse_order_dir("sideways").unwrap_err().code, ErrorCode::InvalidArgument);

    // 3. `resolve_rel_kinds`, `resolve_field_def` / `resolve_field_id`, and `resolve_index_id`.
    let raw_v1: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "A": {
                "fields": {
                    "a_same": { "type": "string" },
                    "b_diff_kind": { "type": "string" },
                    "z_diff_id": { "type": "string" }
                },
                "indexes": {
                    "uniq_idx": { "kind": "value", "fields": ["a_same"] },
                    "ambig_idx": { "kind": "value", "fields": ["z_diff_id"] }
                }
            },
            "B": {
                "fields": {
                    "a_same": { "type": "string" },
                    "b_diff_kind": { "type": "integer" },
                    "c_pad": { "type": "boolean" },
                    "z_diff_id": { "type": "string" }
                },
                "indexes": {
                    "ambig_idx": { "kind": "value", "fields": ["z_diff_id"] }
                }
            },
            "Old": {
                "fields": {
                    "only_archived": { "type": "integer" },
                    "a_same": { "type": "integer" }
                }
            }
        },
        "relations": {
            "R1": { "endpoints": [{ "source": "A", "target": "B" }] },
            "R2": { "endpoints": [{ "source": "B", "target": "A" }] }
        }
    }))
    .unwrap();
    let (schema_v1, _) = CompiledSchema::compile(&RawSchema::from(&raw_v1), None).unwrap();
    let mut raw_v2 = raw_v1.clone();
    raw_v2.types.remove("Old");
    let (schema, _) = CompiledSchema::compile(&RawSchema::from(&raw_v2), Some(&schema_v1)).unwrap();

    // `resolve_rel_kinds`
    let rks = resolve_rel_kinds(&schema, &["R1".into(), "R2".into()]).unwrap();
    assert_eq!(rks.len(), 2);
    assert_ne!(rks[0], rks[1]);
    assert_eq!(resolve_rel_kinds(&schema, &["NOPE".into()]).unwrap_err().code, ErrorCode::UnknownRelation);

    // `resolve_field_def` (scoped + unscoped + archived fallback + ambiguity)
    let tid_a = schema.type_by_name("A").unwrap().id;
    let (fid_same_a, kind_same_a) = resolve_field_def(&schema, TypeScope::One(tid_a), "a_same").unwrap();
    assert_eq!(kind_same_a, &FieldKind::String);
    assert_eq!(resolve_field_id(&schema, TypeScope::One(tid_a), "a_same").unwrap(), fid_same_a);
    assert_eq!(resolve_field_def(&schema, TypeScope::One(tid_a), "missing").unwrap_err().code, ErrorCode::UnknownField);
    assert_eq!(
        resolve_field_def(&schema, TypeScope::One(elmdb_engine::TypeId(9999)), "a_same").unwrap_err().code,
        ErrorCode::UnknownType
    );
    // Unscoped: `a_same` agrees in both FieldId and FieldKind across live A & B (ignores archived `Old`!).
    let (fid_unscoped, kind_unscoped) = resolve_field_def(&schema, TypeScope::All, "a_same").unwrap();
    assert_eq!((fid_unscoped, kind_unscoped), (fid_same_a, &FieldKind::String));
    // Unscoped: `b_diff_kind` has same FieldId across A & B but different FieldKind -> InvalidArgument.
    assert_eq!(resolve_field_def(&schema, TypeScope::All, "b_diff_kind").unwrap_err().code, ErrorCode::InvalidArgument);
    // Unscoped: `z_diff_id` has a different FieldId on A and B but one kind -> a binding resolved per row.
    let (shared, kind) = resolve_field_def(&schema, TypeScope::All, "z_diff_id").unwrap();
    assert_eq!((Some(shared), kind), (schema.query_field("z_diff_id"), &FieldKind::String));
    // Unscoped: field only on archived type `Old` still resolves via second pass (`include_archived == true`).
    assert_eq!(resolve_field_def(&schema, TypeScope::All, "only_archived").unwrap().1, &FieldKind::Integer);
    assert_eq!(resolve_field_def(&schema, TypeScope::All, "no_such_field").unwrap_err().code, ErrorCode::UnknownField);

    // `resolve_index_id` (scoped + unscoped unique/ambiguous/unknown)
    let uniq_id = schema.indexes.iter().find(|i| i.name == "uniq_idx").unwrap().id;
    let ambig_a = schema.indexes.iter().find(|i| i.type_id == tid_a && i.name == "ambig_idx").unwrap().id;
    assert_eq!(resolve_index_id(&schema, TypeScope::One(tid_a), "ambig_idx").unwrap(), ambig_a);
    assert_eq!(resolve_index_id(&schema, TypeScope::One(tid_a), "nope").unwrap_err().code, ErrorCode::UnknownIndex);
    assert_eq!(resolve_index_id(&schema, TypeScope::All, "uniq_idx").unwrap(), uniq_id);
    assert_eq!(resolve_index_id(&schema, TypeScope::All, "ambig_idx").unwrap_err().code, ErrorCode::InvalidArgument);
    assert_eq!(resolve_index_id(&schema, TypeScope::All, "nope").unwrap_err().code, ErrorCode::UnknownIndex);

    let mut selected = elmdb_engine::TypeMask::empty();
    selected.insert(tid_a);
    selected.insert(schema.type_by_name_any("Old").unwrap().id);
    let explicit = TypeScope::Selected(&selected);
    assert_eq!(resolve_index_id(&schema, explicit, "ambig_idx").unwrap(), ambig_a);
    // Explicitly selecting an archived type includes its declarations.
    assert_eq!(resolve_field_def(&schema, explicit, "a_same").unwrap_err().code, ErrorCode::InvalidArgument);

    // 4. `json_as_whole_i64` & `exact_f64_to_i64` exact boundary tests (kills >= vs >, < vs <=, fract, finite).
    assert_eq!(json_as_whole_i64(&serde_json::json!(i64::MIN as f64)), Some(i64::MIN));
    assert_eq!(json_as_whole_i64(&serde_json::json!(i64::MAX as f64)), None);
    assert_eq!(json_as_whole_i64(&serde_json::json!(42.0)), Some(42));
    assert_eq!(json_as_whole_i64(&serde_json::json!(42.5)), None);
    assert_eq!(json_as_whole_i64(&serde_json::json!(-1e20)), None);
    assert_eq!(json_as_whole_i64(&serde_json::json!(1e20)), None);
    assert_eq!(exact_f64_to_i64(i64::MIN as f64), Some(i64::MIN));
    assert_eq!(exact_f64_to_i64(i64::MAX as f64), None);
    assert_eq!(exact_f64_to_i64(42.0), Some(42));
    assert_eq!(exact_f64_to_i64(42.5), None);
    assert_eq!(exact_f64_to_i64(f64::NAN), None);
    assert_eq!(exact_f64_to_i64(f64::INFINITY), None);

    // 5. `coerce_json_for_field_depth` & `coerce_canonical_for_field_depth` depth, Timestamp, Bytes, Ref.
    let mut resolver = |s: &str| Ok((s == "live").then_some(EntityKey(9)));
    let make_nested_list_kind = |levels: usize| {
        let mut k = FieldKind::Integer;
        for _ in 0..levels {
            k = FieldKind::List(Box::new(k));
        }
        k
    };
    let make_nested_cv = |levels: usize| {
        let mut v = CanonicalValue::Int(1);
        for _ in 0..levels {
            v = CanonicalValue::Array(vec![v]);
        }
        v
    };
    let kind_ok = make_nested_list_kind(elmdb_wire::MAX_VALUE_DEPTH);
    let kind_over = make_nested_list_kind(elmdb_wire::MAX_VALUE_DEPTH + 1);
    assert!(coerce_json_for_field(&nest_array(elmdb_wire::MAX_VALUE_DEPTH), &kind_ok, &mut resolver).is_ok());
    assert_eq!(
        coerce_json_for_field(&nest_array(elmdb_wire::MAX_VALUE_DEPTH + 1), &kind_over, &mut resolver)
            .unwrap_err()
            .code,
        ErrorCode::ValidationFailed
    );
    assert!(coerce_canonical_for_field(&make_nested_cv(elmdb_wire::MAX_VALUE_DEPTH), &kind_ok, &mut resolver).is_ok());
    assert_eq!(
        coerce_canonical_for_field(&make_nested_cv(elmdb_wire::MAX_VALUE_DEPTH + 1), &kind_over, &mut resolver)
            .unwrap_err()
            .code,
        ErrorCode::ValidationFailed
    );

    // Integer / Int64: whole float `42.0` coerces specifically to `CanonicalValue::Int(42)`
    // (use `matches!` because `CanonicalValue::PartialEq` equates `Float(42.0) == Int(42)`!).
    assert!(matches!(
        coerce_json_for_field(&serde_json::json!(42.0), &FieldKind::Integer, &mut resolver).unwrap(),
        CanonicalValue::Int(42)
    ));
    assert!(matches!(
        coerce_json_for_field(&serde_json::json!(42.0), &FieldKind::Int64, &mut resolver).unwrap(),
        CanonicalValue::Int(42)
    ));
    assert!(matches!(
        coerce_canonical_for_field(&CanonicalValue::Float(42.0), &FieldKind::Integer, &mut resolver).unwrap(),
        CanonicalValue::Int(42)
    ));
    assert!(matches!(
        coerce_canonical_for_field(&CanonicalValue::Float(42.0), &FieldKind::Int64, &mut resolver).unwrap(),
        CanonicalValue::Int(42)
    ));

    // Timestamp ns boundaries (0, 999_999_999 ok; -1, 1_000_000_000, non-int err) for JSON & Canonical.
    assert_eq!(
        coerce_json_for_field(&serde_json::json!({ "ms": 1, "ns": 0 }), &FieldKind::Timestamp, &mut resolver).unwrap(),
        CanonicalValue::Timestamp { ms: 1, ns: 0 }
    );
    assert_eq!(
        coerce_json_for_field(&serde_json::json!({ "ms": 1, "ns": 999_999_999 }), &FieldKind::Timestamp, &mut resolver)
            .unwrap(),
        CanonicalValue::Timestamp { ms: 1, ns: 999_999_999 }
    );
    assert_eq!(
        coerce_json_for_field(&serde_json::json!({ "ms": 1, "ns": -1 }), &FieldKind::Timestamp, &mut resolver)
            .unwrap_err()
            .code,
        ErrorCode::ValidationFailed
    );
    assert_eq!(
        coerce_json_for_field(
            &serde_json::json!({ "ms": 1, "ns": 1_000_000_000 }),
            &FieldKind::Timestamp,
            &mut resolver
        )
        .unwrap_err()
        .code,
        ErrorCode::ValidationFailed
    );
    assert_eq!(
        coerce_json_for_field(&serde_json::json!({ "ms": 1, "ns": "bad" }), &FieldKind::Timestamp, &mut resolver)
            .unwrap_err()
            .code,
        ErrorCode::ValidationFailed
    );

    let cv_ts_ok = CanonicalValue::object(vec![
        ("ms".into(), CanonicalValue::Int(5)),
        ("ns".into(), CanonicalValue::Int(999_999_999)),
    ])
    .unwrap();
    assert_eq!(
        coerce_canonical_for_field(&cv_ts_ok, &FieldKind::Timestamp, &mut resolver).unwrap(),
        CanonicalValue::Timestamp { ms: 5, ns: 999_999_999 }
    );
    for bad_ns in [-1i64, 1_000_000_000] {
        let cv_bad = CanonicalValue::object(vec![
            ("ms".into(), CanonicalValue::Int(5)),
            ("ns".into(), CanonicalValue::Int(bad_ns)),
        ])
        .unwrap();
        assert_eq!(
            coerce_canonical_for_field(&cv_bad, &FieldKind::Timestamp, &mut resolver).unwrap_err().code,
            ErrorCode::ValidationFailed
        );
    }
    // ECMA Date ms boundaries (±8_640_000_000_000_000 ok; ±8_640_000_000_000_001 & ns >= 1e9 err) across JSON & Canonical!
    for ok_ms in [elmdb_wire::MIN_TIMESTAMP_MS, elmdb_wire::MAX_TIMESTAMP_MS] {
        assert_eq!(
            coerce_json_for_field(&serde_json::json!(ok_ms), &FieldKind::Timestamp, &mut resolver).unwrap(),
            CanonicalValue::Timestamp { ms: ok_ms, ns: 0 }
        );
        assert_eq!(
            coerce_json_for_field(&serde_json::json!({ "ms": ok_ms, "ns": 0 }), &FieldKind::Timestamp, &mut resolver)
                .unwrap(),
            CanonicalValue::Timestamp { ms: ok_ms, ns: 0 }
        );
        assert_eq!(
            coerce_canonical_for_field(
                &CanonicalValue::Timestamp { ms: ok_ms, ns: 999_999_999 },
                &FieldKind::Timestamp,
                &mut resolver,
            )
            .unwrap(),
            CanonicalValue::Timestamp { ms: ok_ms, ns: 999_999_999 }
        );
        assert_eq!(
            coerce_canonical_for_field(&CanonicalValue::Int(ok_ms), &FieldKind::Timestamp, &mut resolver).unwrap(),
            CanonicalValue::Timestamp { ms: ok_ms, ns: 0 }
        );
        assert_eq!(
            coerce_canonical_for_field(&CanonicalValue::Float(ok_ms as f64), &FieldKind::Timestamp, &mut resolver)
                .unwrap(),
            CanonicalValue::Timestamp { ms: ok_ms, ns: 0 }
        );
        let obj_ok = CanonicalValue::object(vec![("ms".into(), CanonicalValue::Int(ok_ms))]).unwrap();
        assert_eq!(
            coerce_canonical_for_field(&obj_ok, &FieldKind::Timestamp, &mut resolver).unwrap(),
            CanonicalValue::Timestamp { ms: ok_ms, ns: 0 }
        );
    }
    for bad_ms in [elmdb_wire::MIN_TIMESTAMP_MS - 1, elmdb_wire::MAX_TIMESTAMP_MS + 1] {
        assert_eq!(
            coerce_json_for_field(&serde_json::json!(bad_ms), &FieldKind::Timestamp, &mut resolver).unwrap_err().code,
            ErrorCode::ValidationFailed
        );
        assert_eq!(
            coerce_json_for_field(&serde_json::json!({ "ms": bad_ms }), &FieldKind::Timestamp, &mut resolver)
                .unwrap_err()
                .code,
            ErrorCode::ValidationFailed
        );
        assert_eq!(
            coerce_canonical_for_field(
                &CanonicalValue::Timestamp { ms: bad_ms, ns: 0 },
                &FieldKind::Timestamp,
                &mut resolver,
            )
            .unwrap_err()
            .code,
            ErrorCode::ValidationFailed
        );
        assert_eq!(
            coerce_canonical_for_field(&CanonicalValue::Int(bad_ms), &FieldKind::Timestamp, &mut resolver)
                .unwrap_err()
                .code,
            ErrorCode::ValidationFailed
        );
        let obj_bad = CanonicalValue::object(vec![("ms".into(), CanonicalValue::Int(bad_ms))]).unwrap();
        assert_eq!(
            coerce_canonical_for_field(&obj_bad, &FieldKind::Timestamp, &mut resolver).unwrap_err().code,
            ErrorCode::ValidationFailed
        );
    }
    assert_eq!(
        coerce_canonical_for_field(
            &CanonicalValue::Float(8_640_000_000_000_002.0),
            &FieldKind::Timestamp,
            &mut resolver,
        )
        .unwrap_err()
        .code,
        ErrorCode::ValidationFailed
    );
    assert_eq!(
        coerce_canonical_for_field(
            &CanonicalValue::Timestamp { ms: 0, ns: 1_000_000_000 },
            &FieldKind::Timestamp,
            &mut resolver,
        )
        .unwrap_err()
        .code,
        ErrorCode::ValidationFailed
    );

    // Bytes [0, 255] ok; [256] and [-1] err for JSON & Canonical.
    assert_eq!(
        coerce_json_for_field(&serde_json::json!([0, 255]), &FieldKind::Bytes, &mut resolver).unwrap(),
        CanonicalValue::Bytes(vec![0, 255])
    );
    assert_eq!(
        coerce_json_for_field(&serde_json::json!([256]), &FieldKind::Bytes, &mut resolver).unwrap_err().code,
        ErrorCode::ValidationFailed
    );
    assert_eq!(
        coerce_canonical_for_field(
            &CanonicalValue::Array(vec![CanonicalValue::Int(1), CanonicalValue::Int(255)]),
            &FieldKind::Bytes,
            &mut resolver
        )
        .unwrap(),
        CanonicalValue::Bytes(vec![1, 255])
    );
    assert_eq!(
        coerce_canonical_for_field(
            &CanonicalValue::Array(vec![CanonicalValue::Int(256)]),
            &FieldKind::Bytes,
            &mut resolver
        )
        .unwrap_err()
        .code,
        ErrorCode::ValidationFailed
    );

    // 6. `LiteralCursor`: coerce, skip_one overflow, finish unconsumed.
    let lits = vec![CanonicalValue::Int(10), CanonicalValue::Int(20)];
    let mut lc = LiteralCursor::new(&lits);
    assert_eq!(
        lc.coerce(&serde_json::Value::Null, Some(&FieldKind::Integer), &mut resolver).unwrap(),
        CanonicalValue::Int(10)
    );
    lc.skip_one().unwrap();
    assert_eq!(lc.skip_one().unwrap_err().code, ErrorCode::Internal);
    lc.finish().unwrap();

    let mut lc2 = LiteralCursor::new(&lits);
    lc2.skip_one().unwrap();
    assert_eq!(lc2.finish().unwrap_err().code, ErrorCode::Internal);

    // 7. Timestamp Object filter coercion with Float `ms` / `ns` (> MAX_SAFE_INTEGER from JS N-API codec).
    assert_eq!(
        coerce_canonical_for_field(
            &CanonicalValue::Object(vec![("ms".into(), CanonicalValue::Float(1_700_000_000_000.0))]),
            &FieldKind::Timestamp,
            &mut resolver,
        )
        .unwrap(),
        CanonicalValue::Timestamp { ms: 1_700_000_000_000, ns: 0 }
    );
    assert_eq!(
        coerce_canonical_for_field(
            &CanonicalValue::Object(vec![("ms".into(), CanonicalValue::Float(9_007_199_254_740_992.0))]),
            &FieldKind::Timestamp,
            &mut resolver,
        )
        .unwrap_err()
        .code,
        ErrorCode::ValidationFailed
    );
    assert_eq!(
        coerce_canonical_for_field(
            &CanonicalValue::Object(vec![
                ("ms".into(), CanonicalValue::Int(100)),
                ("ns".into(), CanonicalValue::Float(1.5)),
            ]),
            &FieldKind::Timestamp,
            &mut resolver,
        )
        .unwrap_err()
        .code,
        ErrorCode::ValidationFailed
    );
    assert_eq!(
        coerce_canonical_for_field(
            &CanonicalValue::Object(vec![
                ("ms".into(), CanonicalValue::Int(100)),
                ("ns".into(), CanonicalValue::Float(9_007_199_254_740_992.0)),
            ]),
            &FieldKind::Timestamp,
            &mut resolver,
        )
        .unwrap_err()
        .code,
        ErrorCode::ValidationFailed
    );
}

#[test]
fn occurrence_cursor_requires_a_complete_positive_ordinal_on_a_keyset() {
    let hash = [7; 16];
    let order = OrderSpec::EntityKey(OrderDir::Asc);
    let encode =
        |boundary, ordinal| encode_opaque_cursor(&hash, &Cursor::Occurrence { boundary: Box::new(boundary), ordinal });
    let decode = |token: &str| decode_opaque_cursor(token, &hash, &order);
    let key = Cursor::EntityKey(EntityKey(11));
    let valid = encode(key.clone(), 3);
    assert_eq!(decode(&valid).unwrap(), Cursor::Occurrence { boundary: Box::new(key.clone()), ordinal: 3 });
    assert_eq!(decode(&encode(key, 0)).unwrap_err().code, ErrorCode::InvalidArgument);
    // Reject each partial suffix without borrowing bytes from the key.
    for missing in 1..=8 {
        let truncated = &valid[..valid.len() - 2 * missing];
        assert_eq!(decode(truncated).unwrap_err().code, ErrorCode::InvalidArgument);
    }
    assert_eq!(decode(&encode(Cursor::Offset(11), 3)).unwrap_err().code, ErrorCode::InvalidArgument);
}

#[test]
fn resume_reserves_scratch_and_retains_only_the_decoded_key() {
    let hash = [3; 16];
    let order = OrderSpec::ExternalId(OrderDir::Asc);
    let field = Cursor::Field { key: EntityKey(17), value: CanonicalValue::String("é界".into()) };
    let payload = "é界".len();
    let occurrence = Cursor::Occurrence { boundary: Box::new(field.clone()), ordinal: 2 };
    for (expected, retained) in [(field, payload), (occurrence, payload + size_of::<Cursor>())] {
        let token = encode_opaque_cursor(&hash, &expected);
        let scratch = (token.len() - OPAQUE_CURSOR_PREFIX.len()) / 2;
        let run = |max| {
            let mut used = 0;
            let mut budget = elmdb_wire::ScanBudget::new(&mut used, max, None);
            let value = decode_cursor_budgeted(&token, OPAQUE_CURSOR_PREFIX, &hash, &order, &mut budget, |_| Ok(None))?;
            Ok::<_, ElmdbError>((value, used))
        };
        assert_eq!(run(scratch + retained - 1).unwrap_err().code, ErrorCode::ResourceLimit);
        assert_eq!(run(scratch + retained).unwrap(), (expected, retained));
    }
}

#[test]
fn an_equality_on_references_asks_for_each_stored_form_of_the_ids() {
    let list = |of: serde_json::Value| serde_json::json!({ "type": "list", "of": of });
    let owner = serde_json::json!({ "type": "ref", "to": ["User"], "onDelete": "restrict" });
    let raw = serde_json::from_value(serde_json::json!({
        "types": {
            "User": {},
            "Doc": { "fields": {
                "name": { "type": "string", "optional": true },
                "owner": owner,
                "owners": list(owner.clone()),
                "teams": list(list(owner.clone())),
            } },
        },
        "relations": {},
    }))
    .unwrap();
    let (schema, _) = elmdb_engine::CompiledSchema::compile(&raw, None).unwrap();
    let scope = schema.type_by_name("Doc").unwrap();
    let id_of = |name: &str| scope.field_by_name(name).unwrap().id;
    let (name, owner, owners, teams) = (id_of("name"), id_of("owner"), id_of("owners"), id_of("teams"));
    // The IDs a to e exist, with the keys 1 to 5.
    let compile = |filter: serde_json::Value, literals: &[CanonicalValue]| {
        let filter: QueryFilter = serde_json::from_value(filter).unwrap();
        let mut find = |id: &str| Ok("abcde".find(id).map(|at| EntityKey(at as u64 + 1)));
        compile::compile_filter(
            &schema,
            TypeScope::One(scope.id),
            &filter,
            &mut LiteralCursor::new(literals),
            &mut find,
        )
    };
    let equal = |field: &str, value: serde_json::Value| {
        let filter = |op: &str| serde_json::json!({ "op": op, "field": field, "value": value });
        // The opposite must exclude exactly what the equality matches.
        let (equal, not_equal) = (compile(filter("eq"), &[]).unwrap(), compile(filter("ne"), &[]).unwrap());
        let opposite = match equal.clone() {
            FilterExpr::Eq(field, value) => FilterExpr::Ne(field, value),
            equal => FilterExpr::Not(Box::new(equal)),
        };
        assert_eq!(not_equal, opposite);
        // A caller of the binary protocol sends the same value outside the JSON.
        assert_eq!(compile(filter("eq"), &[json_to_canonical(&value).unwrap()]).unwrap(), equal);
        equal
    };
    let live = |key| CanonicalValue::EntityRef(key);
    let bare = |id: &str| CanonicalValue::DanglingRef(id.into());
    let array = |items: &[CanonicalValue]| CanonicalValue::Array(items.to_vec());

    assert_eq!(equal("name", serde_json::json!("a")), FilterExpr::Eq(name, CanonicalValue::String("a".into())));
    assert_eq!(equal("owner", serde_json::Value::Null), FilterExpr::Eq(owner, CanonicalValue::Null));
    assert_eq!(equal("owner", serde_json::json!("gone")), FilterExpr::Eq(owner, bare("gone")));
    assert_eq!(equal("owner", serde_json::json!("b")), FilterExpr::In(owner, vec![live(2), bare("b")]));
    assert_eq!(equal("owners", serde_json::json!([])), FilterExpr::Eq(owners, array(&[])));
    assert_eq!(equal("owners", serde_json::json!(["gone"])), FilterExpr::Eq(owners, array(&[bare("gone")])));
    assert_eq!(
        equal("owners", serde_json::json!(["a", "gone", "b"])),
        FilterExpr::In(
            owners,
            vec![
                array(&[live(1), bare("gone"), live(2)]),
                array(&[bare("a"), bare("gone"), live(2)]),
                array(&[live(1), bare("gone"), bare("b")]),
                array(&[bare("a"), bare("gone"), bare("b")]),
            ]
        )
    );
    assert_eq!(
        equal("teams", serde_json::json!([["a"], [], ["b"]])),
        FilterExpr::In(
            teams,
            vec![
                array(&[array(&[live(1)]), array(&[]), array(&[live(2)])]),
                array(&[array(&[bare("a")]), array(&[]), array(&[live(2)])]),
                array(&[array(&[live(1)]), array(&[]), array(&[bare("b")])]),
                array(&[array(&[bare("a")]), array(&[]), array(&[bare("b")])]),
            ]
        )
    );

    // Four references make 16 lists. A fifth would double them, and so does the same one twice.
    let four = serde_json::json!(["a", "b", "gone", "c", "a"]);
    let FilterExpr::In(_, forms) = equal("owners", four.clone()) else { panic!("four references are listed") };
    assert_eq!(forms.iter().map(|form| format!("{form:?}")).collect::<std::collections::BTreeSet<_>>().len(), 16);
    let five = [live(1), live(2), live(3), live(4), live(5)];
    let same_ids = |field, live, bare| FilterExpr::SameIds { field, live, bare };
    let five_owners = same_ids(owners, array(&five), array(&["a", "b", "c", "d", "e"].map(bare)));
    assert_eq!(equal("owners", serde_json::json!(["a", "b", "c", "d", "e"])), five_owners);
    assert_eq!(
        equal("teams", serde_json::json!([["a", "b", "c"], ["d", "e"]])),
        same_ids(
            teams,
            array(&[array(&five[..3]), array(&five[3..])]),
            array(&[array(&["a", "b", "c"].map(bare)), array(&["d", "e"].map(bare))]),
        )
    );

    let any_of = |field: &str, values: serde_json::Value| {
        compile(serde_json::json!({ "op": "in", "field": field, "values": values }), &[]).unwrap()
    };
    assert_eq!(
        any_of("owner", serde_json::json!(["a", "gone", "b"])),
        FilterExpr::In(owner, vec![live(1), bare("a"), bare("gone"), live(2), bare("b")])
    );
    assert_eq!(
        any_of("owners", serde_json::json!([["a"], ["a", "b", "c", "d", "e"], ["gone"]])),
        FilterExpr::Or(vec![
            five_owners,
            FilterExpr::In(owners, vec![array(&[live(1)]), array(&[bare("a")]), array(&[bare("gone")])]),
        ])
    );
}

#[test]
fn a_filter_that_no_stored_value_could_match_says_what_the_field_holds() {
    let raw = serde_json::from_value(serde_json::json!({
        "types": { "Doc": { "fields": {
            "name": { "type": "string" },
            "size": { "type": "integer" },
            "state": { "type": "enum", "values": ["open", "closed"] },
            "tags": { "type": "list", "of": { "type": "string" } },
        } } },
        "relations": {},
    }))
    .unwrap();
    let (schema, _) = elmdb_engine::CompiledSchema::compile(&raw, None).unwrap();
    let scope = schema.type_by_name("Doc").unwrap();
    let id_of = |name: &str| scope.field_by_name(name).unwrap().id;
    let (name, size, state, tags) = (id_of("name"), id_of("size"), id_of("state"), id_of("tags"));
    let text = |value: &str| CanonicalValue::String(value.into());
    let compile = |filter: serde_json::Value| {
        let filter: QueryFilter = serde_json::from_value(filter).unwrap();
        let literals = &mut LiteralCursor::new(&[]);
        compile::compile_filter(&schema, TypeScope::One(scope.id), &filter, literals, &mut |_| Ok(None))
    };
    let refusal = |filter: serde_json::Value| {
        let error = compile(filter).unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArgument, "{error}");
        error.message
    };

    // A part of a text is looked for in the items of a list, but a prefix is not.
    let contains = serde_json::json!({ "op": "contains", "field": "tags", "needle": "x" });
    assert_eq!(compile(contains).unwrap(), FilterExpr::Contains(tags, "x".into()));
    let regex = serde_json::json!({ "op": "regex", "field": "tags", "pattern": "x" });
    assert_eq!(compile(regex).unwrap(), FilterExpr::Regex(tags, "x".into()));
    let starts = |field: &str| serde_json::json!({ "op": "startsWith", "field": field, "prefix": "x" });
    assert_eq!(compile(starts("name")).unwrap(), FilterExpr::StartsWith(name, "x".into()));
    assert!(refusal(starts("tags")).starts_with("filter 'startsWith' on field 'tags' needs text, and the field is "));

    let equal =
        |field: &str, value: serde_json::Value| serde_json::json!({ "op": "eq", "field": field, "value": value });
    assert_eq!(compile(equal("state", "open".into())).unwrap(), FilterExpr::Eq(state, text("open")));
    let unknown_member = refusal(equal("state", "opened".into()));
    assert!(unknown_member.starts_with("filter on field 'state' expects "), "{unknown_member}");
    assert!(unknown_member.ends_with(", got \"opened\""), "{unknown_member}");

    // A list equals a list of what it may hold.
    let list = |item: serde_json::Value| equal("tags", vec![item].into());
    assert_eq!(compile(list("x".into())).unwrap(), FilterExpr::Eq(tags, CanonicalValue::Array(vec![text("x")])));
    assert!(refusal(list(3.into())).starts_with("filter on field 'tags' expects "));

    // The value is shown in quotes, whole up to 80 bytes and never cut inside a character.
    let shown = |value: String| {
        let message = refusal(equal("state", value.into()));
        message.split_once(", got ").unwrap().1.to_owned()
    };
    let quoted = |len: usize| "x".repeat(len - 2);
    assert_eq!(shown(quoted(80)), format!("\"{}\"", quoted(80)));
    assert_eq!(shown(quoted(81)), format!("\"{}…", "x".repeat(79)));
    assert_eq!(shown(quoted(200)), format!("\"{}…", "x".repeat(79)));
    assert_eq!(shown(format!("{}é{}", "x".repeat(78), "x".repeat(9))), format!("\"{}…", "x".repeat(78)));

    // Alternatives for one field become a list of values. Those for several fields stay apart.
    let any_of =
        |filters: &[serde_json::Value]| compile(serde_json::json!({ "op": "or", "filters": filters })).unwrap();
    let (named, sized) = (equal("name", "a".into()), equal("size", 3.into()));
    let no_name = serde_json::json!({ "op": "isNull", "field": "name" });
    let two_names = serde_json::json!({ "op": "in", "field": "name", "values": ["b", "c"] });
    assert_eq!(
        any_of(&[named.clone(), two_names, no_name]),
        FilterExpr::In(name, vec![text("a"), text("b"), text("c"), CanonicalValue::Null])
    );
    assert_eq!(
        any_of(&[named.clone(), sized]),
        FilterExpr::Or(vec![FilterExpr::Eq(name, text("a")), FilterExpr::Eq(size, CanonicalValue::Int(3))])
    );
    assert_eq!(
        any_of(&[named, starts("name")]),
        FilterExpr::Or(vec![FilterExpr::Eq(name, text("a")), FilterExpr::StartsWith(name, "x".into())])
    );
}

#[test]
fn a_filter_on_a_field_that_types_declare_apart_names_each_kind_once() {
    let members = |members: &[&str]| serde_json::json!({ "type": "enum", "values": members });
    let list = |of: serde_json::Value| serde_json::json!({ "type": "list", "of": of });
    let numbered = |count: usize| (1..=count).map(|n| format!("m{n}")).collect::<Vec<_>>();
    let many = |count: usize| serde_json::json!({ "type": "enum", "values": numbered(count) });
    let fields = |state: serde_json::Value, tags: serde_json::Value, size: serde_json::Value| serde_json::json!({ "fields": { "state": state, "tags": tags, "size": size } });
    let raw = serde_json::from_value(serde_json::json!({
        "types": {
            "A": fields(members(&["open"]), list(members(&["x"])), many(11)),
            "B": fields(members(&["done"]), list(members(&["y"])), many(12)),
            "C": fields(members(&["done"]), list(members(&["x"])), many(13)),
            "D": fields(members(&["open"]), list(members(&["y"])), many(14)),
            "Other": { "fields": { "state": { "type": "string" }, "tags": list(serde_json::json!({ "type": "number" })) } },
        },
        "relations": {},
    }))
    .unwrap();
    let (schema, _) = elmdb_engine::CompiledSchema::compile(&raw, None).unwrap();
    let mask = |names: &[&str]| {
        let mut mask = elmdb_engine::TypeMask::empty();
        names.iter().for_each(|name| mask.insert(schema.type_by_name(name).unwrap().id));
        mask
    };
    let refusal = |types: &[&str], field: &str, value: serde_json::Value| {
        let filter = serde_json::json!({ "op": "eq", "field": field, "value": value });
        let filter: QueryFilter = serde_json::from_value(filter).unwrap();
        let literals = &mut LiteralCursor::new(&[]);
        let scope = &mask(types);
        let error = compile::compile_filter(&schema, TypeScope::Selected(scope), &filter, literals, &mut |_| Ok(None))
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArgument, "{error}");
        error.message
    };
    let alike = ["A", "B", "C", "D"];
    let state = refusal(&alike, "state", "lost".into());
    assert_eq!(state, "filter on field 'state' expects enum (open) or enum (done), got \"lost\"");
    // Lists agree if what they hold does.
    let tags = refusal(&alike, "tags", vec!["z"].into());
    assert_eq!(tags, "filter on field 'tags' expects list of enum (x) or list of enum (y), got [\"z\"]");
    for field in ["state", "tags"] {
        let apart = refusal(&["A", "Other"], field, "x".into());
        assert!(apart.ends_with("scope the query to types that agree"), "{apart}");
    }

    // Up to twelve members are all named. Of more, how many there are besides those.
    let first = |count: usize| numbered(count).join(", ");
    for (name, expected) in [
        ("A", format!("enum ({})", first(11))),
        ("B", format!("enum ({})", first(12))),
        ("C", format!("enum ({} and 1 more)", first(12))),
        ("D", format!("enum ({} and 2 more)", first(12))),
    ] {
        let size = refusal(&[name], "size", "none".into());
        assert_eq!(size, format!("filter on field 'size' expects {expected}, got \"none\""));
    }
}

#[test]
fn a_refused_range_says_what_has_an_order_only_if_the_field_has_none() {
    let raw = serde_json::from_value(serde_json::json!({
        "types": { "Doc": { "fields": {
            "size": { "type": "number" }, "extra": { "type": "any" }, "raw": { "type": "bytes" },
        } } },
        "relations": {},
    }))
    .unwrap();
    let (schema, _) = elmdb_engine::CompiledSchema::compile(&raw, None).unwrap();
    let scope = TypeScope::One(schema.type_by_name("Doc").unwrap().id);
    let refusal = |field: &str, low: CanonicalValue| {
        // As the binding sends it: the value itself, beside a filter that only holds its place.
        let filter = serde_json::json!({ "op": "range", "field": field, "low": [null, true] });
        let filter: QueryFilter = serde_json::from_value(filter).unwrap();
        let literals = [low];
        let literals = &mut LiteralCursor::new(&literals);
        compile::compile_filter(&schema, scope, &filter, literals, &mut |_| Ok(None)).unwrap_err().message
    };
    let note = "; a range compares only strings, numbers, booleans, timestamps and refs";
    let time = refusal("size", CanonicalValue::Timestamp { ms: 5, ns: 0 });
    assert_eq!(time, "filter on field 'size' expects number, got 5");
    let list = refusal("extra", CanonicalValue::Array(vec![CanonicalValue::Int(1)]));
    assert_eq!(list, format!("filter on field 'extra' expects any, got [1]{note}"));
    let bytes = refusal("raw", CanonicalValue::Bytes(vec![1]));
    assert_eq!(bytes, format!("filter on field 'raw' expects bytes, got [1]{note}"));
}
