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
                let order = json!({"kind":"orderSlice","by":by,"field":"title","dir":dir});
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
