//! Check the public wire path through compilation, execution and opaque cursor decoding.
use crate::{
    CanonicalValue, Database, ErrorCode, ExecBudgets, OpenOptions, QueryAnswerBody, QuerySpec, Schema, WireOp,
};
use serde_json::{Value, json};

fn with_db(test: impl FnOnce(&Database)) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let schema: Schema = serde_json::from_value(json!({"types":{
        "Doc":{"fields":{"title":{"type":"string"}}},
        "Other":{"fields":{"body":{"type":"string"}}}
    },"relations":{}}))
    .unwrap();
    db.set_schema(&schema).unwrap();
    for (ty, id, name, value) in [
        ("Doc", "c", "title", "Z"),
        ("Doc", "a", "title", "A"),
        ("Doc", "b", "title", "A"),
        ("Other", "d", "body", "A"),
    ] {
        db.execute_batch(&[WireOp::Create {
            type_name: ty.into(),
            external_id: Some(id.into()),
            fields: vec![(name.into(), CanonicalValue::String(value.into()))],
        }])
        .unwrap();
    }
    test(&db);
}

fn page(db: &Database, step: &Value) -> (Vec<String>, Option<String>) {
    let spec: QuerySpec = serde_json::from_value(json!({
        "source":{"kind":"ids","ids":["c","a","b","a","a","d","b"]},
        "steps":[step], "terminal":{"kind":"ids"}
    }))
    .unwrap();
    let ans = db.execute_query_spec(&spec, ExecBudgets::default()).unwrap();
    let QueryAnswerBody::Ids { ids } = ans.body else { panic!() };
    (ids, ans.next_cursor)
}

#[test]
fn keyset_pages_preserve_the_exact_multiset_for_every_order() {
    with_db(|db| {
        for by in ["entityKey", "externalId", "field", "score"] {
            for dir in ["asc", "desc"] {
                let mut order = json!({"kind":"orderSlice","by":by,"dir":dir});
                if by == "field" {
                    order["field"] = json!("title");
                }
                let (expected, _) = page(db, &order);
                assert_eq!(expected.len(), 7);
                if dir == "asc" {
                    match by {
                        "externalId" => assert_eq!(expected, ["a", "a", "a", "b", "b", "c", "d"]),
                        "field" => assert_eq!(expected, ["d", "a", "a", "a", "b", "b", "c"]),
                        _ => assert_eq!(expected, ["c", "a", "a", "a", "b", "b", "d"]),
                    }
                }
                for offset in 0..expected.len() {
                    let mut step = order.clone();
                    step["offset"] = json!(offset);
                    step["limit"] = json!(1);
                    let mut seen = Vec::new();
                    // Force both top-k and full sorting on continuation.
                    for limit in [1, 2, 1000000, 1] {
                        let (rows, token) = page(db, &step);
                        if rows.is_empty() {
                            break;
                        }
                        seen.extend(rows);
                        let Some(token) = token else { break };
                        step = order.clone();
                        step["afterCursor"] = json!(token);
                        step["limit"] = json!(limit);
                    }
                    assert_eq!(seen, expected[offset..], "{by} {dir} offset {offset}");
                }
            }
        }
    });
}

#[test]
fn external_id_pages_apply_visibility_before_offset_and_limit() {
    with_db(|db| {
        db.execute_batch(&[WireOp::Trash { target: crate::EntityTarget::ExternalId("b".into()) }]).unwrap();
        for (source, expected) in [
            (json!({"kind":"type","typeName":"Doc"}), vec!["a", "c"]),
            (json!({"kind":"types","typeNames":["Doc","Doc","Other"]}), vec!["a", "c", "d"]),
            (json!({"kind":"types","typeNames":[]}), vec![]),
            (json!({"kind":"allEntities"}), vec!["a", "c", "d"]),
            (json!({"kind":"allEntities","includeTrashed":true}), vec!["a", "b", "c", "d"]),
        ] {
            for dir in ["asc", "desc"] {
                let mut ordered = expected.clone();
                if dir == "desc" {
                    ordered.reverse();
                }
                for offset in 0..=ordered.len() {
                    let step = json!({"kind":"orderSlice","by":"externalId","dir":dir,"offset":offset,"limit":1});
                    let spec: QuerySpec = serde_json::from_value(json!({
                        "source":source, "steps":[step], "terminal":{"kind":"ids"}
                    }))
                    .unwrap();
                    let ans = db.execute_query_spec(&spec, ExecBudgets::default()).unwrap();
                    let QueryAnswerBody::Ids { ids } = ans.body else { panic!() };
                    assert_eq!(ids, &ordered[offset..(offset + 1).min(ordered.len())], "{source} {dir} {offset}");
                }
            }
        }
    });
}

#[test]
fn missing_seeds_neither_bypass_weight_checks_nor_trigger_global_rank() {
    with_db(|db| {
        for weight in [1.0, 0.0, -1.0, f64::INFINITY, f64::NAN] {
            let invalid = !weight.is_finite() || weight < 0.0;
            let mut spec: QuerySpec = serde_json::from_value(json!({
                "source":{"kind":"type","typeName":"Doc"},
                "steps":[{"kind":"graphPpr","seeds":[["missing",1.0]],"damping":0.85,"iterations":10,"tolerance":0.001}],
                "terminal":{"kind":"ids"}
            })).unwrap();
            let super::QueryStep::GraphPpr { seeds, .. } = &mut spec.steps[0] else { unreachable!() };
            seeds[0].1 = weight;
            // Execution validates weight again. Check the compiler separately so a
            // failed or expensive ID lookup cannot mask an invalid argument.
            let mut lookups = 0;
            let plan = super::compile_query_spec(&db.schema().unwrap(), &spec, |_| {
                lookups += 1;
                Ok(None)
            });
            assert_eq!(lookups, usize::from(!invalid));
            assert_eq!(plan.is_err(), invalid);
            let result = db.execute_query_spec(&spec, ExecBudgets::default());
            if invalid {
                assert_eq!(result.unwrap_err().code, ErrorCode::InvalidArgument);
            } else {
                assert!(matches!(result.unwrap().body, QueryAnswerBody::Ids { ids } if ids.is_empty()));
            }
        }
    });
}

fn run_ids(db: &Database, source: Value, steps: Value) -> super::Result<(Vec<String>, Option<String>)> {
    let spec: QuerySpec = serde_json::from_value(json!({
        "source":source, "steps":steps, "terminal":{"kind":"ids"}
    }))
    .unwrap();
    let ans = db.execute_query_spec(&spec, ExecBudgets::default())?;
    let QueryAnswerBody::Ids { ids } = ans.body else { panic!() };
    Ok((ids, ans.next_cursor))
}

#[test]
fn ordered_literal_tokens_bind_original_names_not_snapshot_membership() {
    with_db(|db| {
        let source = json!({"kind":"ids","ids":["a","b","c","e"]});
        let mut step = json!({"kind":"orderSlice","by":"externalId","dir":"asc","limit":2});
        let typed = json!({"kind":"type","typeName":"Doc"});
        let (_, legacy_token) = run_ids(db, typed, json!([step])).unwrap();
        assert!(legacy_token.unwrap().starts_with("ec1:"));
        // Two absent names with the same concatenation must stay distinct.
        let split = |x, y| json!({"kind":"ids","ids":["a","b","c",x,y]});
        let (_, left) = run_ids(db, split("xy", "z"), json!([step])).unwrap();
        let (_, right) = run_ids(db, split("x", "yz"), json!([step])).unwrap();
        assert_ne!(left.unwrap(), right.unwrap());
        let (first, next) = run_ids(db, source.clone(), json!([step])).unwrap();
        assert_eq!(first, ["a", "b"]);
        let token = next.unwrap();
        assert!(token.starts_with("ec2:"));
        // The old ec1 identity only covered resolved physical keys.
        let keys = ["a", "b", "c"].map(|id| db.get_row(id).unwrap().unwrap().key);
        let legacy = super::LogicalNode::Source(super::SourceSpec::LiteralKeys(keys.to_vec()));
        let order = super::OrderSpec::ExternalId(super::OrderDir::Asc);
        let hash = super::plan_cursor_fingerprint(&db.schema().unwrap(), &legacy, &order);
        let boundary = super::Cursor::Field { key: keys[1], value: CanonicalValue::String("b".into()) };
        let physical_token = super::encode_opaque_cursor(&hash, &boundary);
        step["afterCursor"] = json!(physical_token);
        assert_eq!(run_ids(db, source.clone(), json!([step])).unwrap().0, ["c"]);
        step["afterCursor"] = json!(token);
        for ids in [json!(["a", "b", "c", "f"]), json!(["a", "b", "c", "e", "e"]), json!(["a", "b", "e", "c"])] {
            let other = json!({"kind":"ids","ids":ids});
            assert_eq!(run_ids(db, other, json!([step])).unwrap_err().code, ErrorCode::InvalidArgument);
        }
        db.execute_batch(&[WireOp::Destroy { target: crate::EntityTarget::ExternalId("a".into()) }]).unwrap();
        step["afterCursor"] = json!(physical_token);
        assert_eq!(run_ids(db, source.clone(), json!([step])).unwrap_err().code, ErrorCode::InvalidArgument);
        step["afterCursor"] = json!(token);
        assert_eq!(run_ids(db, source.clone(), json!([step])).unwrap().0, ["c"]);
        for id in ["e", "a"] {
            db.execute_batch(&[WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some(id.into()),
                fields: vec![("title".into(), CanonicalValue::String(id.into()))],
            }])
            .unwrap();
            assert_eq!(run_ids(db, source.clone(), json!([step])).unwrap().0, ["c", "e"]);
        }
        // Changing only the prefix cannot turn a logical token into a legacy one.
        step["afterCursor"] = json!(token.replacen("ec2:", "ec1:", 1));
        assert_eq!(run_ids(db, source, json!([step])).unwrap_err().code, ErrorCode::InvalidArgument);
    });
}

#[test]
fn scoped_queries_resume_pre_upgrade_ec1_without_widening_field_reads() {
    // The token of the pre-scope resolver's plan, with dataset ID zero and boundary
    // (external ID A, key 1). C.other shared slot 1, so title used alias 65534.
    let token = "ec1:00329f3fd347ae3e39d2519bec6e043e030100000000000000080100000041";
    let raw: Schema = serde_json::from_value(json!({"types":{
        "A":{"fields":{"title":{"type":"string"}}},
        "B":{"fields":{"title":{"type":"string"}}},
        "C":{"fields":{"other":{"type":"string"}}}
    },"relations":{}}))
    .unwrap();
    let (schema, _) = super::CompiledSchema::compile(&super::RawSchema::from(&raw), None).unwrap();
    let compile = |value: &str, direction: &str| {
        let spec: QuerySpec = serde_json::from_value(json!({
            "source":{"kind":"types","typeNames":["A","B"]},
            "steps":[{"kind":"filter","expr":{"op":"eq","field":"title","value":value}},
                     {"kind":"orderSlice","by":"externalId","dir":direction,"afterCursor":token,"limit":1}]
        }))
        .unwrap();
        super::compile_query_spec(&schema, &spec, |_| Ok(None))
    };
    let plan = compile("x", "asc").unwrap();
    use super::LogicalNode::*;
    let Terminal { input, .. } = plan.root else { panic!() };
    let OrderSlice { input, after, .. } = *input else { panic!() };
    assert_eq!(
        after,
        Some(super::Cursor::Field { key: super::EntityKey(1), value: CanonicalValue::String("A".into()) })
    );
    let Filter { expr: super::FilterExpr::Eq(slot, _), .. } = *input else { panic!() };
    assert_eq!(slot, super::FieldId(1));
    assert_eq!(compile("changed", "asc").unwrap_err().code, ErrorCode::InvalidArgument);
    assert_eq!(compile("x", "desc").unwrap_err().code, ErrorCode::InvalidArgument);
}

#[test]
fn legacy_alias_replay_charges_nested_cursors_and_excludes_singletons() {
    use super::{Cursor, EntityKey, FilterExpr, LogicalNode, OrderDir, OrderSpec, SourceSpec};
    with_db(|db| {
        let schema = db.schema().unwrap();
        let doc = schema.type_by_name("Doc").unwrap().id;
        let alias = schema.query_field("title").unwrap();
        let order = OrderSpec::Field { field: alias, dir: OrderDir::Asc, locale: None };
        let cursor = Cursor::Field { key: EntityKey(2), value: CanonicalValue::String("A".into()) };
        let encode = |input: &LogicalNode| {
            let hash = super::plan_cursor_fingerprint(&schema, input, &order);
            super::encode_opaque_cursor(&hash, &cursor)
        };
        let compile = |types: &[&str], max_heap_bytes| {
            let source = SourceSpec::Types { type_ids: vec![doc; types.len()], include_trashed: false };
            let input = LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(source)),
                expr: FilterExpr::IsPresent(alias),
            };
            let first = encode(&input);
            let next = encode(&LogicalNode::OrderSlice {
                input: Box::new(input),
                order: order.clone(),
                after: Some(cursor.clone()),
                limit: None,
            });
            let spec = serde_json::from_value(json!({
                "source":{"kind":"types","typeNames":types},
                "steps":[{"kind":"filter","expr":{"op":"isPresent","field":"title"}},
                         {"kind":"orderSlice","by":"field","field":"title","dir":"asc","afterCursor":first},
                         {"kind":"orderSlice","by":"field","field":"title","dir":"asc","afterCursor":next}]
            }))
            .unwrap();
            let budget = ExecBudgets { max_heap_bytes, ..Default::default() };
            super::compile_budgeted(&schema, &spec, &[], |_| Ok(None), budget)
        };
        // The outer binary cursor and replayed inner cursor each need 31 scratch bytes
        // plus the one-byte field retained from the first slice and its replay.
        compile(&["Doc", "Doc"], 64).unwrap();
        assert_eq!(compile(&["Doc", "Doc"], 63).unwrap_err().code, ErrorCode::ResourceLimit);
        assert_eq!(compile(&["Doc"], 64).unwrap_err().code, ErrorCode::InvalidArgument);
    });
}

#[test]
fn ordered_literal_tokens_bind_missing_link_targets_across_snapshots() {
    with_db(|db| {
        let source = json!({"kind":"ids","ids":["a","b","c","future"]});
        let filter = |target: &str| {
            json!({"kind":"filter","expr":{
                "op":"not","filter":{"op":"hasLink","dir":"out","targetId":target}
            }})
        };
        let mut order = json!({"kind":"orderSlice","by":"externalId","dir":"asc","limit":2});
        let (ids, token) = run_ids(db, source.clone(), json!([filter("future"), order])).unwrap();
        assert_eq!(ids, ["a", "b"]);
        order["afterCursor"] = json!(token.unwrap());
        assert_eq!(
            run_ids(db, source.clone(), json!([filter("other"), order])).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(run_ids(db, source.clone(), json!([filter("future"), order])).unwrap().0, ["c"]);
        db.execute_batch(&[WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("future".into()),
            fields: vec![("title".into(), CanonicalValue::String("later".into()))],
        }])
        .unwrap();
        assert_eq!(run_ids(db, source, json!([filter("future"), order])).unwrap().0, ["c", "future"]);
    });
}

#[test]
fn ordered_nonliteral_sources_bind_filter_names_across_snapshots() {
    for source in [
        json!({"kind":"type","typeName":"Doc"}),
        json!({"kind":"types","typeNames":["Doc","Other"]}),
        json!({"kind":"allEntities"}),
    ] {
        with_db(|db| {
            let filter = |target: &str| {
                json!({"kind":"filter","expr":{
                    "op":"not","filter":{"op":"hasLink","dir":"out","targetId":target}
                }})
            };
            let mut order = json!({"kind":"orderSlice","by":"externalId","dir":"asc","limit":1});
            let (ids, token) = run_ids(db, source.clone(), json!([filter("future"), order])).unwrap();
            assert_eq!(ids, ["a"]);
            let token = token.unwrap();
            assert!(token.starts_with("ec2:"));
            order["afterCursor"] = json!(token);
            assert_eq!(
                run_ids(db, source.clone(), json!([filter("different"), order])).unwrap_err().code,
                ErrorCode::InvalidArgument
            );
            let other_source = json!({"kind":"type","typeName":"Other"});
            assert_eq!(
                run_ids(db, other_source, json!([filter("future"), order])).unwrap_err().code,
                ErrorCode::InvalidArgument
            );

            // Old typed cursors still resume against an unchanged physical input.
            let schema = db.schema().unwrap();
            let spec = serde_json::from_value(json!({"source":source, "steps":[filter("future")]})).unwrap();
            let plan = super::compile_query_spec(&schema, &spec, |_| Ok(None)).unwrap();
            let super::LogicalNode::Terminal { input, .. } = plan.root else { panic!() };
            let hash =
                super::plan_cursor_fingerprint(&schema, &input, &super::OrderSpec::ExternalId(super::OrderDir::Asc));
            let boundary = super::Cursor::Field {
                key: db.get_row("a").unwrap().unwrap().key,
                value: CanonicalValue::String("a".into()),
            };
            order["afterCursor"] = json!(super::encode_opaque_cursor(&hash, &boundary));
            assert_eq!(run_ids(db, source.clone(), json!([filter("future"), order])).unwrap().0, ["b"]);

            db.execute_batch(&[WireOp::Create {
                type_name: "Other".into(),
                external_id: Some("future".into()),
                fields: vec![("body".into(), CanonicalValue::String("later".into()))],
            }])
            .unwrap();
            order["afterCursor"] = json!(token);
            order["limit"] = json!(2);
            assert_eq!(run_ids(db, source, json!([filter("future"), order])).unwrap().0, ["b", "c"]);
        });
    }
}

#[test]
fn ordered_tokens_bind_native_references_and_each_slice_prefix() {
    let raw: Schema = serde_json::from_value(json!({"types":{
        "Doc":{"fields":{"link":{"type":"ref","to":["Doc"]}}}
    },"relations":{}}))
    .unwrap();
    let (schema, _) = super::CompiledSchema::compile(&super::RawSchema::from(&raw), None).unwrap();
    let compile = |source: &Value, name: &str, key, inner_limit, after: Option<&str>| {
        let spec = serde_json::from_value(json!({
            "source":source,
            "steps":[{"kind":"filter","expr":{"op":"ne","field":"link","value":null}},
                     {"kind":"orderSlice","by":"entityKey","dir":"asc","limit":inner_limit},
                     {"kind":"orderSlice","by":"entityKey","dir":"desc","afterCursor":after}]
        }))
        .unwrap();
        let native = super::CanonicalQuerySpec { spec, literals: vec![CanonicalValue::String(name.into())] };
        super::compile_query_spec_canonical(&schema, &native, |id| {
            Ok(match id {
                "a" => Some(super::EntityKey(1)),
                "b" => Some(super::EntityKey(2)),
                _ => key,
            })
        })
    };
    for source in [json!({"kind":"ids","ids":["a","b"]}), json!({"kind":"type","typeName":"Doc"})] {
        let first = compile(&source, "future", None, 2, None).unwrap();
        let boundary = super::Cursor::EntityKey(super::EntityKey(2));
        let token = super::encode_plan_next_cursor(&schema, &first, Some(&boundary)).unwrap();
        compile(&source, "future", Some(super::EntityKey(3)), 2, Some(&token)).unwrap();
        for (name, limit) in [("different", 2), ("future", 1)] {
            assert_eq!(compile(&source, name, None, limit, Some(&token)).unwrap_err().code, ErrorCode::InvalidArgument);
        }
    }
}

#[test]
fn scoring_preserves_occurrences_after_filter_and_before_slicing() {
    with_db(|db| {
        let source = json!({"kind":"ids","ids":["b","c","a","a","a","b"]});
        let filter = json!({"kind":"filter","expr":{"op":"eq","field":"title","value":"A"}});
        let score = json!({"kind":"score","spec":{"kind":"fuzzyLabel","field":"title","query":"A","maxDistance":0}});
        for by in ["score", "externalId"] {
            let mut step = json!({"kind":"orderSlice","by":by,"dir":"asc","limit":2});
            let mut all = Vec::new();
            for _ in 0..3 {
                let (ids, next) = run_ids(db, source.clone(), json!([filter, score, step])).unwrap();
                all.extend(ids);
                let Some(token) = next else { break };
                step["afterCursor"] = json!(token);
            }
            assert_eq!(all, ["a", "a", "a", "b", "b"]);
        }
        let distinct = json!({"kind":"distinct"});
        let order = json!({"kind":"orderSlice","by":"externalId","dir":"asc"});
        for steps in [json!([distinct, score, order]), json!([score, distinct, order])] {
            assert_eq!(run_ids(db, source.clone(), steps).unwrap().0, ["a", "b"]);
        }
    });
}

#[test]
fn mixed_scope_ignores_unrelated_fields_until_traversal() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    db.set_schema(
        &serde_json::from_value(json!({"types":{
        "A":{"fields":{"title":{"type":"string"}}},
        "B":{"fields":{"title":{"type":"string"}}},
        "C":{"fields":{"title":{"type":"integer"}}},
        "D":{"fields":{"unrelated":{"type":"string"}}}
    },"relations":{}}))
        .unwrap(),
    )
    .unwrap();
    for ty in ["A", "B", "D"] {
        let name = if ty == "D" { "unrelated" } else { "title" };
        db.execute_batch(&[WireOp::Create {
            type_name: ty.into(),
            external_id: Some(ty.into()),
            fields: vec![(name.into(), CanonicalValue::String("yes".into()))],
        }])
        .unwrap();
    }
    let filter = json!({"kind":"filter","expr":{"op":"eq","field":"title","value":"yes"}});
    let scope = |names: &[&str]| json!({"kind":"types","typeNames":names});
    assert_eq!(run_ids(&db, scope(&["A", "A"]), json!([filter])).unwrap().0, ["A"]);
    assert_eq!(run_ids(&db, scope(&["A", "B", "D"]), json!([filter])).unwrap().0, ["A", "B"]);
    assert_eq!(run_ids(&db, scope(&["A", "C"]), json!([filter])).unwrap_err().code, ErrorCode::InvalidArgument);
    assert_eq!(run_ids(&db, scope(&["D", "D"]), json!([filter])).unwrap_err().code, ErrorCode::UnknownField);
    // C.title makes the legacy global lookup ambiguous. That must neither
    // prevent scoped pagination nor turn a changed filter into a schema error.
    let source = scope(&["A", "B"]);
    let mut order = json!({"kind":"orderSlice","by":"externalId","dir":"asc","limit":1});
    let (_, token) = run_ids(&db, source.clone(), json!([filter, order])).unwrap();
    order["afterCursor"] = json!(token.unwrap());
    assert_eq!(run_ids(&db, source.clone(), json!([filter, order])).unwrap().0, ["B"]);
    let changed = json!({"kind":"filter","expr":{"op":"eq","field":"title","value":"no"}});
    let error = run_ids(&db, source, json!([changed, order])).unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidArgument);
    assert!(error.message.contains("opaque cursor"));
    let hops = json!({"kind":"hops","dir":"out","minHops":1,"maxHops":1});
    assert_eq!(run_ids(&db, scope(&["A", "B"]), json!([hops, filter])).unwrap_err().code, ErrorCode::InvalidArgument);
}

#[test]
fn unused_order_index_cannot_expand_tracked_or_upgradable_reads() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(
        dir.path(),
        OpenOptions { build_policy: crate::BuildPolicy::EagerInSchemaChange, ..Default::default() },
    )
    .unwrap();
    db.set_schema(
        &serde_json::from_value(json!({"types":{"Doc":{
        "fields":{"n":{"type":"integer"},"status":{"type":"string"}},
        "indexes":{"n":{"kind":"value","fields":["n"]},"status":{"kind":"value","fields":["status"]}}
    }},"relations":{}}))
        .unwrap(),
    )
    .unwrap();
    let row = |n: i64, status: &str| WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some(format!("d{n}")),
        fields: vec![("n".into(), CanonicalValue::Int(n)), ("status".into(), CanonicalValue::String(status.into()))],
    };
    db.execute_batch(&(0..64).map(|n| row(n, if n == 0 { "open" } else { "closed" })).collect::<Vec<_>>()).unwrap();
    let other = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let spec: QuerySpec = serde_json::from_value(json!({
        "source":{"kind":"type","typeName":"Doc"},
        "steps":[{"kind":"filter","expr":{"op":"eq","field":"status","value":"open"}},
                 {"kind":"orderSlice","by":"field","field":"n","dir":"asc","limit":1}],
        "terminal":{"kind":"ids"}
    }))
    .unwrap();
    db.read_tracked_watch(1, |view| view.execute_query_spec(&spec, ExecBudgets::default())).unwrap();
    let concurrent = |op| {
        db.transact_scoped(Default::default(), || {
            let result = db.execute_query_spec(&spec, ExecBudgets::default())?;
            assert!(matches!(result.body,QueryAnswerBody::Ids{ids} if ids==["d0"]));
            std::thread::scope(|scope| scope.spawn(|| other.execute_batch(&[op])).join().unwrap())?;
            db.next_counter("upgrade")
        })
    };
    assert_eq!(concurrent(row(99, "closed")).unwrap(), 1);
    assert!(!db.tracked_watch_changed(1).unwrap());
    assert_eq!(concurrent(row(-1, "open")).unwrap_err().code, ErrorCode::WriteConflict);
    assert!(db.tracked_watch_changed(1).unwrap());
}

/// Two types declare `done` in different slots. `A` then drops it, but its rows go on showing the value.
#[test]
fn a_mixed_query_sees_the_value_that_a_row_shows_for_a_dropped_field() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let optional = |kind: &str| json!({"type":kind,"optional":true});
    // `name` moves B's `done` to a slot that A doesn't have.
    for name in [json!({}), json!({"name": optional("string")})] {
        let mut fields = name.as_object().unwrap().clone();
        fields.insert("done".into(), optional("boolean"));
        let schema = |a: serde_json::Value| -> Schema {
            serde_json::from_value(json!({"types":{"A":{"fields":a},"B":{"fields":fields}}})).unwrap()
        };
        db.clear().unwrap();
        db.set_schema(&schema(json!({"done": optional("boolean"), "n": optional("integer")}))).unwrap();
        let create = |ty: &str, id: &str, done: Option<bool>| WireOp::Create {
            type_name: ty.into(),
            external_id: Some(id.into()),
            fields: done.map(|done| ("done".into(), CanonicalValue::Bool(done))).into_iter().collect(),
        };
        let rows =
            [("A", "a-yes", Some(true)), ("A", "a-none", None), ("B", "b-no", Some(false)), ("B", "b-none", None)];
        db.execute_batch(&rows.map(|(ty, id, done)| create(ty, id, done))).unwrap();
        db.set_schema(&schema(json!({"n": optional("integer")}))).unwrap();

        for source in [json!({"kind":"allEntities"}), json!({"kind":"types","typeNames":["A","B"]})] {
            let ids = |expr| run_ids(&db, source.clone(), json!([{"kind":"filter","expr":expr}])).unwrap().0;
            assert_eq!(ids(json!({"op":"eq","field":"done","value":true})), ["a-yes"]);
            assert_eq!(ids(json!({"op":"isPresent","field":"done"})), ["a-yes", "b-no"]);
            assert_eq!(ids(json!({"op":"isNull","field":"done"})), ["a-none", "b-none"]);
            let sorted = json!([{"kind":"orderSlice","by":"field","field":"done","dir":"desc","limit":1}]);
            assert_eq!(run_ids(&db, source.clone(), sorted).unwrap().0, ["a-yes"]);
            for terminal in [json!({"kind":"rows"}), json!({"kind":"rows","fields":["done"]})] {
                let spec = json!({"source":source,"steps":[],"terminal":terminal});
                let spec = serde_json::from_value(spec).unwrap();
                let answer = db.execute_query_spec(&spec, ExecBudgets::default()).unwrap();
                let rows = serde_json::to_value(answer.body).unwrap();
                assert_eq!(rows["rows"][0]["fields"], json!({"done": true}), "{rows}");
            }
        }
    }
}

#[test]
fn mixed_filters_find_archived_fields_even_when_the_live_slot_is_absent() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let mut schema: Schema = serde_json::from_value(json!({"types":{
        "Doc":{"fields":{"author":{"type":"string"},"title":{"type":"string"}}},
        "Old":{"fields":{"title":{"type":"string"}}}
    },"relations":{}}))
    .unwrap();
    db.set_schema(&schema).unwrap();
    db.execute_batch(&[WireOp::Create {
        type_name: "Old".into(),
        external_id: Some("old".into()),
        fields: vec![("title".into(), CanonicalValue::String("blue".into()))],
    }])
    .unwrap();
    let old = schema.types.remove("Old").unwrap();
    let filter = json!({"kind":"filter","expr":{"op":"eq","field":"title","value":"blue"}});
    let scoped = json!({"kind":"type","typeName":"Old"});
    let ids = json!({"kind":"ids","ids":["old"]});
    for unrelated in [false, true] {
        if unrelated {
            schema.types.insert(
                "Other".into(),
                serde_json::from_value(json!({"fields":{"a":{"type":"string"},"b":{"type":"string"}}})).unwrap(),
            );
        }
        db.set_schema(&schema).unwrap();
        for source in [scoped.clone(), ids.clone(), json!({"kind":"allEntities"})] {
            assert_eq!(run_ids(&db, source, json!([filter])).unwrap().0, ["old"]);
        }
        let hops = json!({"kind":"hops","dir":"out","minHops":0,"maxHops":1});
        assert_eq!(run_ids(&db, scoped.clone(), json!([hops, filter])).unwrap().0, ["old"]);
    }
    // After revival the name is live in two slots, and both sources still find it.
    schema.types.insert("Old".into(), old);
    db.set_schema(&schema).unwrap();
    assert_eq!(run_ids(&db, ids, json!([filter])).unwrap().0, ["old"]);
    assert_eq!(run_ids(&db, scoped, json!([filter])).unwrap().0, ["old"]);
}

#[test]
fn input_order_uses_positions_for_interleaved_literal_duplicates() {
    with_db(|db| {
        let source = json!({"kind":"ids","ids":["c","a","c","b","a"]});
        let run = |order| run_ids(db, source.clone(), json!([order]));
        let mut order = json!({"kind":"orderSlice","by":"input","dir":"asc","limit":2});
        let (first, token) = run(order.clone()).unwrap();
        assert_eq!(first, ["c", "a"]);
        order["afterCursor"] = json!(token.unwrap());
        let (next, token) = run(order.clone()).unwrap();
        assert_eq!(next, ["c", "b"]);
        order["afterCursor"] = json!(token.unwrap());
        let (last, token) = run(order.clone()).unwrap();
        assert_eq!(last, ["a"]);
        order["afterCursor"] = json!(token.unwrap());
        assert_eq!(run(order.clone()).unwrap(), (Vec::new(), None));

        order["by"] = json!("id");
        assert_eq!(run(order).unwrap_err().code, ErrorCode::InvalidArgument);
        for params in [json!({"dir":"desc"}), json!({"dir":"asc","afterId":"c"})] {
            let mut step = params;
            step["kind"] = json!("orderSlice");
            step["by"] = json!("input");
            assert_eq!(run(step).unwrap_err().code, ErrorCode::InvalidArgument);
        }
    });
}

/// Every row is read once from its last one, whether or not that row has a value.
#[test]
fn a_page_continues_after_a_row_only_with_the_value_of_that_row() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let schema: Schema = serde_json::from_value(json!({"types":{"Doc":{"fields":{
        "n":{"type":"integer","optional":true},
        "at":{"type":"timestamp","optional":true},
        "title":{"type":"string","optional":true}
    }}},"relations":{}}))
    .unwrap();
    db.set_schema(&schema).unwrap();
    let values = [("a", json!(null)), ("b", json!(2)), ("c", json!(null)), ("d", json!(1))];
    for (id, n) in &values {
        let fields = n.as_i64().map(|n| ("n".to_owned(), CanonicalValue::Int(n))).into_iter().collect();
        db.execute_batch(&[WireOp::Create { type_name: "Doc".into(), external_id: Some((*id).into()), fields }])
            .unwrap();
    }
    let source = json!({"kind":"type","typeName":"Doc"});
    let run = |step: Value| run_ids(&db, source.clone(), json!([step]));
    let refused = |step: Value| {
        let error = run(step).unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArgument);
        error.message
    };
    for dir in ["asc", "desc"] {
        let order = json!({"kind":"orderSlice","by":"field","field":"n","dir":dir});
        let (all, _) = run(order.clone()).unwrap();
        let mut step = order.clone();
        step["limit"] = json!(1);
        let mut read = Vec::new();
        while let Some(id) = run(step.clone()).unwrap().0.pop() {
            assert!(read.len() < all.len(), "{dir}: {read:?} and then {id}");
            step["afterId"] = json!(id);
            step["afterValue"] = values.iter().find(|(known, _)| *known == id).unwrap().1.clone();
            read.push(id);
        }
        assert_eq!(read, all, "{dir}");

        let mut without_value = order.clone();
        without_value["afterId"] = json!("b");
        assert!(refused(without_value).contains("requires afterValue"));
        let mut without_id = order.clone();
        without_id["afterValue"] = json!(2);
        assert!(refused(without_id).contains("need the afterId"));
        // Code that copies an empty start sends nulls. They start at the first row.
        let mut empty = order;
        empty["afterId"] = json!(null);
        empty["afterValue"] = json!(null);
        assert_eq!(run(empty).unwrap().0, all);
    }
    assert!(refused(json!({"kind":"orderSlice","by":"score","dir":"desc","afterScore":1.0})).contains("afterId"));
    // Each part of a position beside another way to give one, which the message names
    for part in [json!({"afterId":"b"}), json!({"afterScore":1.0}), json!({"afterValue":2})] {
        for (other, message) in [
            (json!({"afterCursor":"ec2:token"}), "cannot combine afterCursor with"),
            (json!({"offset":1}), "cannot combine offset with"),
        ] {
            let mut step = json!({"kind":"orderSlice","by":"score","dir":"desc"});
            for more in [&part, &other] {
                step.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
            }
            let refusal = refused(step);
            assert!(refusal.contains(message), "{part} {other}: {refusal}");
        }
    }
    for option in [json!({"locale":"en"}), json!({"field":"title"})] {
        for by in ["externalId", "id", "score", "input"] {
            let mut step = json!({"kind":"orderSlice","by":by,"dir":"asc"});
            step.as_object_mut().unwrap().extend(option.as_object().unwrap().clone());
            assert!(refused(step).contains("takes no field or locale"));
        }
    }
}

#[test]
fn a_score_needs_a_field_that_can_hold_what_it_reads() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let kinds = [
        ("number", json!({"type":"number"}), "recencyDecay"),
        ("integer", json!({"type":"integer"}), "recencyDecay"),
        ("int64", json!({"type":"int64"}), "recencyDecay"),
        ("time", json!({"type":"timestamp"}), "recencyDecay"),
        ("string", json!({"type":"string"}), "fuzzyLabel"),
        ("state", json!({"type":"enum","values":["on","off"]}), "fuzzyLabel"),
        ("any", json!({"type":"any"}), ""),
        ("flag", json!({"type":"boolean"}), "none"),
        ("data", json!({"type":"bytes"}), "none"),
        ("tags", json!({"type":"list","of":{"type":"string"}}), "none"),
        ("object", json!({"type":"object"}), "none"),
        ("owner", json!({"type":"ref","to":["Doc"]}), "none"),
    ];
    let fields: serde_json::Map<_, _> =
        kinds.iter().map(|(name, kind, _)| ((*name).to_owned(), kind.clone())).collect();
    db.set_schema(&serde_json::from_value(json!({"types":{"Doc":{"fields":fields}},"relations":{}})).unwrap()).unwrap();
    for (field, _, takes) in kinds {
        for (score, spec) in [
            ("recencyDecay", json!({"kind":"recencyDecay","field":field,"nowMs":1,"halfLifeMs":1.0})),
            ("fuzzyLabel", json!({"kind":"fuzzyLabel","field":field,"query":"on","maxDistance":1})),
        ] {
            let ran = run_ids(&db, json!({"kind":"type","typeName":"Doc"}), json!([{"kind":"score","spec":spec}]));
            match ran {
                Ok(_) => assert!(takes.is_empty() || takes == score, "{score} takes {field}"),
                Err(e) => {
                    assert_eq!(e.code, ErrorCode::InvalidArgument);
                    assert!(e.message.starts_with(score) && e.message.contains(field), "{}", e.message);
                    assert!(!takes.is_empty() && takes != score, "{score} refuses {field}");
                }
            }
        }
    }
}

/// `Task` and `Page` hold `state` as different kinds, and each has an index named `words`.
fn with_disagreeing_types(test: impl FnOnce(&Database)) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let words = json!({"kind":"text","fields":[["title",1]]});
    let schema: Schema = serde_json::from_value(json!({"types":{
        "Task":{"fields":{"title":{"type":"string"},"state":{"type":"enum","values":["open","done"]}},
                "indexes":{"words":words}},
        "Page":{"fields":{"state":{"type":"number"},"title":{"type":"string"}},"indexes":{"words":words}},
        "Tag":{"fields":{"state":{"type":"boolean"}}}
    },"relations":{"has":{}}}))
    .unwrap();
    db.set_schema(&schema).unwrap();
    let text = |value: &str| CanonicalValue::String(value.into());
    let create = |ty: &str, id: &str, fields: Vec<(&str, CanonicalValue)>| WireOp::Create {
        type_name: ty.into(),
        external_id: Some(id.into()),
        fields: fields.into_iter().map(|(name, value)| (name.into(), value)).collect(),
    };
    db.execute_batch(&[
        create("Task", "t1", vec![("title", text("red fish")), ("state", text("open"))]),
        create("Task", "t2", vec![("title", text("blue fish")), ("state", text("done"))]),
        create("Page", "p1", vec![("title", text("red fish")), ("state", CanonicalValue::Int(2))]),
        create("Page", "p2", vec![("title", text("blue bird")), ("state", CanonicalValue::Int(1))]),
        create("Tag", "g1", vec![("state", CanonicalValue::Bool(true))]),
    ])
    .unwrap();
    for (source, target) in [("t1", "p1"), ("t1", "t2"), ("t2", "p2")] {
        db.execute_batch(&[WireOp::Link {
            source: crate::EntityTarget::ExternalId(source.into()),
            rel_kind: "has".into(),
            target: crate::EntityTarget::ExternalId(target.into()),
            weight: None,
            info: None,
        }])
        .unwrap();
    }
    test(&db);
}

fn of_types(names: &[&str]) -> Value {
    json!({"kind":"ofTypes","typeNames":names})
}

#[test]
fn names_after_of_types_are_those_of_its_types() {
    with_disagreeing_types(|db| {
        let source = json!({"kind":"ids","ids":["t2","p1","gone","t1","p2","t2","g1"]});
        let run = |steps: Value| run_ids(db, source.clone(), steps).map(|(ids, _)| ids);
        let is = |value: Value| json!({"kind":"filter","expr":{"op":"eq","field":"state","value":value}});
        let by_state = json!({"kind":"orderSlice","by":"field","field":"state","dir":"asc"});
        let score = json!({"kind":"score","spec":{"kind":"bm25f","index":"words","query":"fish"}});

        // Each entity stays where it was, as often as it was there
        assert_eq!(run(json!([of_types(&["Task"])])).unwrap(), ["t2", "t1", "t2"]);
        assert_eq!(run(json!([of_types(&["Page", "Task", "Page"])])).unwrap(), ["t2", "p1", "t1", "p2", "t2"]);
        assert_eq!(run(json!([of_types(&[])])).unwrap(), Vec::<String>::new());

        for step in [is(json!("done")), by_state.clone(), score.clone()] {
            assert_eq!(run(json!([step])).unwrap_err().code, ErrorCode::InvalidArgument);
            assert_eq!(run(json!([of_types(&["Task", "Page"]), step])).unwrap_err().code, ErrorCode::InvalidArgument);
        }
        assert_eq!(run(json!([of_types(&["Task"]), is(json!("done"))])).unwrap(), ["t2", "t2"]);
        assert_eq!(run(json!([of_types(&["Page"]), is(json!(2))])).unwrap(), ["p1"]);
        assert_eq!(run(json!([of_types(&["Page"]), by_state])).unwrap(), ["p2", "p1"]);
        let mut found = run(json!([of_types(&["Task"]), score])).unwrap();
        found.sort();
        assert_eq!(found, ["t1", "t2", "t2"]);
        assert_eq!(run(json!([of_types(&["Nothing"])])).unwrap_err().code, ErrorCode::UnknownType);
        let unknown = json!({"kind":"filter","expr":{"op":"eq","field":"status","value":"done"}});
        let error = run(json!([of_types(&["Task"]), unknown])).unwrap_err();
        assert_eq!(
            (error.code, &error.message[..]),
            (ErrorCode::UnknownField, "unknown field 'status' on type 'Task'")
        );

        let rows = |steps: Value| {
            let spec: QuerySpec = serde_json::from_value(json!({
                "source":source, "steps":steps, "terminal":{"kind":"rows","fields":["state"]}
            }))
            .unwrap();
            db.execute_query_spec(&spec, ExecBudgets::default())
        };
        assert_eq!(rows(json!([])).unwrap_err().code, ErrorCode::InvalidArgument);
        let QueryAnswerBody::Rows { rows } = rows(json!([of_types(&["Page"])])).unwrap().body else { panic!() };
        assert_eq!(rows.iter().map(|row| row.fields["state"].clone()).collect::<Vec<_>>(), [json!(2), json!(1)]);
    });
}

#[test]
fn of_types_narrows_what_was_there_until_a_traversal() {
    with_disagreeing_types(|db| {
        let hops = json!({"kind":"hops","dir":"out","minHops":1,"maxHops":1});
        let done = json!({"kind":"filter","expr":{"op":"eq","field":"state","value":"done"}});
        let ids = |source: Value, steps: Value| run_ids(db, source, steps).map(|(ids, _)| ids);

        let first = json!({"kind":"ids","ids":["t1"]});
        let of_task = of_types(&["Task"]);
        assert_eq!(ids(first.clone(), json!([of_task, hops, done])).unwrap_err().code, ErrorCode::InvalidArgument);
        assert_eq!(ids(first, json!([of_task, hops, of_task, done])).unwrap(), ["t2"]);

        // The second step names a type that the first has not, whose field disagrees
        let some = json!({"kind":"types","typeNames":["Task","Page"]});
        assert_eq!(ids(some.clone(), json!([of_types(&["Task", "Tag"]), done])).unwrap(), ["t2"]);
        assert_eq!(ids(some.clone(), json!([of_types(&["Tag"]), done])).unwrap_err().code, ErrorCode::InvalidArgument);
        assert_eq!(ids(some, json!([of_types(&["Tag"])])).unwrap(), Vec::<String>::new());
        assert_eq!(ids(json!({"kind":"allEntities"}), json!([of_types(&["Task"]), done])).unwrap(), ["t2"]);
    });
}

#[test]
fn of_types_leaves_a_plan_as_it_is_where_it_takes_nothing_away() {
    with_disagreeing_types(|db| {
        let schema = db.schema().unwrap();
        let plan = |source: &Value, steps: Value| {
            let spec: QuerySpec = serde_json::from_value(json!({"source":source, "steps":steps})).unwrap();
            super::compile_query_spec(&schema, &spec, |_| Ok(None)).unwrap()
        };
        let step = json!({"kind":"filter","expr":{"op":"eq","field":"title","value":"red fish"}});
        for source in [json!({"kind":"type","typeName":"Task"}), json!({"kind":"types","typeNames":["Task","Page"]})] {
            let kept = of_types(&["Tag", "Page", "Task"]);
            assert_eq!(plan(&source, json!([kept, step])), plan(&source, json!([step])));
        }
        let all = json!({"kind":"allEntities"});
        assert_ne!(plan(&all, json!([of_types(&["Task"]), step])), plan(&all, json!([step])));
    });
}
