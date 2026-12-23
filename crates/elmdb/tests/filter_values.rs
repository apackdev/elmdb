//! A filter value that the field can never hold is a mistake in the query. It fails with the field,
//! the expected type and the value, instead of an empty answer that looks like missing data.

use elmdb::protocol::{CanonicalQueryAnswerBody, CanonicalQuerySpec};
use elmdb::{CanonicalValue, Database, ErrorCode, ExecBudgets, OpenOptions, QuerySpec, Schema, WireOp};
use serde_json::{Value, json};

fn open(dir: &std::path::Path) -> Database {
    let db = Database::open(dir, OpenOptions::default()).unwrap();
    let schema: Schema = serde_json::from_value(json!({
        "types": {
            "Task": {"fields": {
                "status": {"type":"enum","values":["open","done"]},
                "title": {"type":"string","optional":true},
                "score": {"type":"number","optional":true},
                "count": {"type":"integer","optional":true},
                "big": {"type":"int64","optional":true},
                "done": {"type":"boolean","optional":true},
                "due": {"type":"timestamp","optional":true},
                "raw": {"type":"bytes","optional":true},
                "tags": {"type":"list","of":{"type":"string"},"optional":true},
                "meta": {"type":"object","optional":true},
                "extra": {"type":"any","optional":true},
                "owner": {"type":"ref","to":["Task"],"onDelete":"setNull","optional":true,"nullable":true}
            }},
            "Note": {"fields": {"status": {"type":"enum","values":["open","archived"]}}}
        },
        "relations": {}
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();
    let text = |s: &str| CanonicalValue::String(s.into());
    db.execute_batch(&[
        WireOp::Create {
            type_name: "Task".into(),
            external_id: Some("full".into()),
            fields: vec![
                ("status".into(), text("open")),
                ("title".into(), text("t")),
                ("score".into(), CanonicalValue::Float(1.5)),
                ("count".into(), CanonicalValue::Int(3)),
                ("big".into(), CanonicalValue::Int(i64::MAX)),
                ("done".into(), CanonicalValue::Bool(true)),
                ("due".into(), CanonicalValue::Timestamp { ms: 1_000, ns: 0 }),
                ("raw".into(), CanonicalValue::Bytes(vec![1, 2])),
                ("tags".into(), CanonicalValue::Array(vec![text("a")])),
                ("meta".into(), CanonicalValue::Object(vec![("k".into(), CanonicalValue::Int(1))])),
                ("extra".into(), CanonicalValue::Int(7)),
            ],
        },
        WireOp::Create {
            type_name: "Task".into(),
            external_id: Some("bare".into()),
            fields: vec![("status".into(), text("done")), ("owner".into(), CanonicalValue::Null)],
        },
        WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("note".into()),
            fields: vec![("status".into(), text("archived"))],
        },
    ])
    .unwrap();
    db
}

fn ids(db: &Database, source: Value, filter: Value, literals: Vec<CanonicalValue>) -> elmdb::Result<Vec<String>> {
    let spec: QuerySpec = serde_json::from_value(json!({
        "source": source,
        "steps": [{"kind":"filter","expr":filter}, {"kind":"orderSlice","by":"externalId","dir":"asc"}],
        "terminal": {"kind":"ids"}
    }))
    .unwrap();
    let answer = db.execute_query_spec_canonical(&CanonicalQuerySpec { spec, literals }, ExecBudgets::default())?;
    let CanonicalQueryAnswerBody::Ids { ids } = answer.body else { panic!("ids") };
    Ok(ids)
}

fn tasks(db: &Database, filter: Value) -> elmdb::Result<Vec<String>> {
    ids(db, json!({"kind":"type","typeName":"Task"}), filter, vec![])
}

fn assert_rejected(result: elmdb::Result<Vec<String>>, parts: &[&str]) {
    assert_rejected_as(ErrorCode::InvalidArgument, result, parts);
}

fn assert_rejected_as(code: ErrorCode, result: elmdb::Result<Vec<String>>, parts: &[&str]) {
    let error = result.expect_err(&format!("must be rejected: {parts:?}"));
    assert_eq!(error.code, code, "{error:?}");
    for part in parts {
        assert!(error.message.contains(part), "'{part}' is missing in: {}", error.message);
    }
}

#[test]
fn a_value_that_the_field_cannot_hold_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    for (field, value, expected) in [
        ("status", json!("opne"), "enum (open, done)"),
        ("status", json!(1), "enum (open, done)"),
        ("title", json!(5), "string"),
        ("score", json!("1.5"), "number"),
        ("count", json!("3"), "integer"),
        ("count", json!(2.5), "integer"),
        ("big", json!("9"), "int64"),
        ("done", json!(1), "boolean"),
        ("done", json!("true"), "boolean"),
        ("due", json!("2026-01-01"), "timestamp"),
        ("raw", json!("AQI="), "bytes"),
        ("tags", json!("a"), "list of string"),
        ("tags", json!(["a", 1]), "list of string"),
        ("meta", json!("k"), "object"),
        ("owner", json!(5), "ref"),
    ] {
        let parts = [&format!("'{field}'"), expected, &value.to_string()].map(|s: &str| s.to_owned());
        let parts: Vec<&str> = parts.iter().map(String::as_str).collect();
        for filter in [
            json!({"op":"eq","field":field,"value":value}),
            json!({"op":"ne","field":field,"value":value}),
            json!({"op":"in","field":field,"values":[null, value]}),
            json!({"op":"not","filter":{"op":"or","filters":[{"op":"eq","field":field,"value":value}]}}),
        ] {
            assert_rejected(tasks(&db, filter), &parts);
        }
    }
    // A value of the right kind that breaks the kind's limits was already rejected, but without a name.
    for (field, value) in [("due", json!(9_000_000_000_000_000i64)), ("raw", json!([1, 256]))] {
        assert_rejected_as(
            ErrorCode::ValidationFailed,
            tasks(&db, json!({"op":"eq","field":field,"value":value})),
            &[&format!("'{field}'"), &value.to_string()],
        );
    }
    // The same rule covers the native values that the JavaScript binding sends.
    let native = |value: CanonicalValue| {
        ids(&db, json!({"kind":"type","typeName":"Task"}), json!({"op":"eq","field":"score","value":null}), vec![value])
    };
    assert_rejected(native(CanonicalValue::Timestamp { ms: 5, ns: 0 }), &["'score'", "number", "5"]);
    assert_eq!(native(CanonicalValue::Float(1.5)).unwrap(), ["full"]);
    // A long value is cut in the message.
    let long = "é".repeat(5_000);
    let error = tasks(&db, json!({"op":"eq","field":"score","value":long})).unwrap_err();
    assert!(error.message.len() < 200, "{}", error.message.len());
}

#[test]
fn a_range_end_that_never_compares_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    for (field, value, expected) in [
        ("status", json!(1), "enum (open, done)"),
        ("score", json!("1"), "number"),
        ("due", json!("2026-01-01"), "timestamp"),
        ("done", json!(1), "boolean"),
        ("raw", json!([1]), "bytes"),
        ("tags", json!(["a"]), "list of string"),
        ("meta", json!({"k": 1}), "object"),
        ("extra", json!([1]), "any"),
    ] {
        for filter in [
            json!({"op":"range","field":field,"low":[value, true]}),
            json!({"op":"range","field":field,"high":[value, false]}),
        ] {
            assert_rejected(tasks(&db, filter), &[&format!("'{field}'"), expected, &value.to_string()]);
        }
    }
    let message = tasks(&db, json!({"op":"range","field":"raw","low":[[1], true]})).unwrap_err().message;
    assert!(message.contains("a range compares only"), "{message}");
}

#[test]
fn a_filter_by_part_of_a_text_needs_a_field_that_can_hold_text() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let filters = |field: &str| {
        [
            json!({"op":"startsWith","field":field,"prefix":"op"}),
            json!({"op":"contains","field":field,"needle":"op"}),
            json!({"op":"regex","field":field,"pattern":"^op"}),
        ]
    };
    for filter in filters("status") {
        assert_eq!(tasks(&db, filter.clone()).unwrap(), ["full"], "{filter}");
    }
    for filter in ["title", "extra"].iter().flat_map(|field| filters(field)) {
        assert_eq!(tasks(&db, filter.clone()).unwrap(), Vec::<String>::new(), "{filter}");
    }
    for (field, kind) in [
        ("score", "number"),
        ("count", "integer"),
        ("big", "int64"),
        ("done", "boolean"),
        ("due", "timestamp"),
        ("raw", "bytes"),
        ("meta", "object"),
        ("owner", "ref"),
    ] {
        for filter in filters(field) {
            assert_rejected(tasks(&db, filter), &[&format!("'{field}' needs text"), kind]);
        }
    }
    // The items of a list are searched for a part, but not for a prefix.
    let [prefix, part, pattern] = [
        json!({"op":"startsWith","field":"tags","prefix":"a"}),
        json!({"op":"contains","field":"tags","needle":"a"}),
        json!({"op":"regex","field":"tags","pattern":"^a$"}),
    ];
    assert_rejected(tasks(&db, prefix), &["'startsWith' on field 'tags' needs text", "list of string"]);
    assert_eq!(tasks(&db, part).unwrap(), ["full"]);
    assert_eq!(tasks(&db, pattern).unwrap(), ["full"]);
}

#[test]
fn null_and_every_value_of_the_right_kind_keep_their_meaning() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    for (filter, expected) in [
        (json!({"op":"eq","field":"score","value":null}), vec!["bare"]),
        (json!({"op":"ne","field":"score","value":null}), vec!["full"]),
        (json!({"op":"in","field":"score","values":[null, 1.5]}), vec!["bare", "full"]),
        (json!({"op":"range","field":"score","low":[null, true]}), vec![]),
        (json!({"op":"range","field":"raw","low":[null, true]}), vec![]),
        (json!({"op":"eq","field":"count","value":3.0}), vec!["full"]),
        (json!({"op":"range","field":"count","low":[2.5, false]}), vec!["full"]),
        (json!({"op":"range","field":"count","high":[1e300, false]}), vec!["full"]),
        (json!({"op":"range","field":"status","low":["n", true]}), vec!["full"]),
        (json!({"op":"eq","field":"due","value":1000}), vec!["full"]),
        (json!({"op":"eq","field":"due","value":{"ms":1000,"ns":0}}), vec!["full"]),
        (json!({"op":"eq","field":"raw","value":[1, 2]}), vec!["full"]),
        (json!({"op":"eq","field":"tags","value":["a"]}), vec!["full"]),
        (json!({"op":"eq","field":"meta","value":{"k":1}}), vec!["full"]),
        (json!({"op":"eq","field":"extra","value":"seven"}), vec![]),
        (json!({"op":"eq","field":"extra","value":[1]}), vec![]),
        (json!({"op":"eq","field":"title","value":"unseen"}), vec![]),
        // An unknown ID is not a wrong value: the target may be created later.
        (json!({"op":"eq","field":"owner","value":"unseen"}), vec![]),
    ] {
        assert_eq!(tasks(&db, filter.clone()).unwrap(), expected, "{filter}");
    }
}

#[test]
fn a_value_is_accepted_when_one_type_in_scope_can_hold_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let both = json!({"kind":"types","typeNames":["Task","Note"]});
    let status = |value: &str| json!({"op":"eq","field":"status","value":value});
    for source in [both, json!({"kind":"allEntities"}), json!({"kind":"ids","ids":["full","bare","note"]})] {
        assert_eq!(ids(&db, source.clone(), status("done"), vec![]).unwrap(), ["bare"]);
        assert_eq!(ids(&db, source.clone(), status("archived"), vec![]).unwrap(), ["note"]);
        assert_rejected(
            ids(&db, source, status("closed"), vec![]),
            &["'status'", "enum (open, done)", "enum (open, archived)", "\"closed\""],
        );
    }
    assert_rejected(tasks(&db, status("archived")), &["enum (open, done), got \"archived\""]);
    let note = json!({"kind":"type","typeName":"Note"});
    assert_eq!(ids(&db, note, status("archived"), vec![]).unwrap(), ["note"]);
}
