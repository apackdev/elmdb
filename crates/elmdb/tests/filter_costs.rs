//! What a filter reads follows from how many rows its conditions match, not from how they are written.

use elmdb::{
    BuildPolicy, CanonicalValue, Database, EntityTarget, ErrorCode, ExecBudgets, OpenOptions, QueryAnswerBody,
    QuerySpec, WireOp,
};
use serde_json::{Value, json};

const TASKS: usize = 2_000;

fn open(dir: &std::path::Path) -> Database {
    let options =
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, unsafe_test_no_sync: true, ..Default::default() };
    let db = Database::open(dir, options).unwrap();
    let schema = json!({
        "types": {
            "Task": {
                "fields": {
                    "slug": {"type":"string"}, "status": {"type":"string"}, "owner": {"type":"string","optional":true}
                },
                "indexes": {
                    "by_slug": {"kind":"value","fields":["slug"]},
                    "by_status": {"kind":"value","fields":["status"]},
                    "by_owner": {"kind":"value","fields":["owner"]}
                }
            },
            "Project": {"fields": {}}
        },
        "relations": {"in": {"endpoints": [{"source":"Task","target":"Project"}]}}
    });
    db.set_schema(&serde_json::from_value(schema).unwrap()).unwrap();
    let text = |v: String| CanonicalValue::String(v);
    let mut ops: Vec<WireOp> = ["hub", "small"]
        .map(|id| WireOp::Create { type_name: "Project".into(), external_id: Some(id.into()), fields: vec![] })
        .into();
    for i in 0..TASKS {
        let mut fields = vec![("slug".into(), text(format!("s{i}"))), ("status".into(), text(format!("st{}", i % 2)))];
        if i % 100 == 0 {
            fields.push(("owner".into(), text(format!("o{}", i % 3))));
        }
        ops.push(WireOp::Create { type_name: "Task".into(), external_id: Some(format!("t{i:05}")), fields });
        for project in ["hub", "small"] {
            if project == "hub" || i % 700 == 0 {
                ops.push(WireOp::Link {
                    rel_kind: "in".into(),
                    source: EntityTarget::ExternalId(format!("t{i:05}")),
                    target: EntityTarget::ExternalId(project.into()),
                    weight: None,
                    info: None,
                });
            }
        }
    }
    db.execute_batch(&ops).unwrap();
    db
}

fn find(db: &Database, filter: &Value, max_heap_bytes: usize) -> Result<(Vec<String>, Value), ErrorCode> {
    let spec: QuerySpec = serde_json::from_value(json!({
        "source": {"kind":"type","typeName":"Task"},
        "steps": [{"kind":"filter","expr":filter}],
        "terminal": {"kind":"ids"},
        "explain": true
    }))
    .unwrap();
    let budgets = ExecBudgets { max_heap_bytes, ..Default::default() };
    let answer = db.execute_query_spec(&spec, budgets).map_err(|e| e.code)?;
    let QueryAnswerBody::Ids { mut ids } = answer.body else { panic!("ids") };
    ids.sort();
    Ok((ids, answer.explain.unwrap()))
}

fn eq(field: &str, value: &str) -> Value {
    json!({"op":"eq","field":field,"value":value})
}

fn and(filters: &[Value]) -> Value {
    json!({"op":"and","filters":filters})
}

fn linked(target: &str) -> Value {
    json!({"op":"hasLink","relKinds":["in"],"dir":"out","targetId":target})
}

/// A row that another condition finds is checked by its own links, however many its target has.
#[test]
fn a_single_match_does_not_read_every_link_of_a_hub() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    for filters in [[eq("slug", "s7"), linked("hub")], [linked("hub"), eq("slug", "s7")]] {
        let (ids, _) = find(&db, &and(&filters), 1_024).expect("one row and one link fit in 1 KiB");
        assert_eq!(ids, ["t00007"]);
    }
    assert!(find(&db, &and(&[eq("slug", "s7"), linked("small")]), 1_024).unwrap().0.is_empty());
}

/// A target with few links is still the best place to start when the other condition is broad.
#[test]
fn a_target_with_few_links_drives_the_filter() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let (ids, explain) = find(&db, &and(&[eq("status", "st0"), linked("small")]), 1 << 20).unwrap();
    assert_eq!(ids, ["t00000", "t00700", "t01400"]);
    assert_eq!(explain["pushed_filters"], json!(["HasLinkDriveFromTarget"]));
    assert_eq!(find(&db, &linked("hub"), 1 << 20).unwrap().0.len(), TASKS);
}

fn rows_read(explain: &Value) -> u64 {
    explain["rows_scanned"].as_u64().unwrap()
}

/// `or` over one field reads the same index entries as `in`.
#[test]
fn alternatives_for_one_field_use_its_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let or = |filters: &[Value]| json!({"op":"or","filters":filters});
    let null = json!({"op":"isNull","field":"owner"});
    let (ids, explain) = find(&db, &or(&[eq("slug", "s7"), eq("slug", "s1900"), eq("slug", "s7")]), 1 << 20).unwrap();
    assert_eq!(ids, ["t00007", "t01900"]);
    assert_eq!((rows_read(&explain), &explain["pushed_filters"]), (0, &json!(["ValueIn(by_slug)"])));

    // Lists, null and nested alternatives join in. Null still means "has no value".
    let few = json!({"op":"in","field":"owner","values":["o0","o1"]});
    let (some, explain) = find(&db, &or(&[few.clone(), or(&[eq("owner", "o2")])]), 1 << 20).unwrap();
    assert_eq!((some.len(), rows_read(&explain)), (TASKS / 100, 0));
    let (all, explain) = find(&db, &or(&[few, null.clone(), eq("owner", "o2")]), 1 << 20).unwrap();
    assert_eq!((all.len(), rows_read(&explain)), (TASKS, 0));

    // Two fields are still two questions.
    let (ids, explain) = find(&db, &or(&[eq("slug", "s7"), eq("owner", "o0")]), 1 << 20).unwrap();
    assert_eq!((ids.len(), explain["pushed_filters"].as_array().unwrap().len()), (8, 0));
}

/// An index knows which rows have a value, so asking for them reads no row.
#[test]
fn presence_is_answered_by_the_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let present = |field: &str| json!({"op":"isPresent","field":field});
    let expected: Vec<String> = (0..TASKS).step_by(100).map(|i| format!("t{i:05}")).collect();
    let (ids, explain) = find(&db, &present("owner"), 1 << 20).unwrap();
    assert_eq!((&ids, rows_read(&explain)), (&expected, 0));
    assert_eq!(explain["pushed_filters"], json!(["ValueIsPresent(by_owner)"]));
    assert_eq!(find(&db, &present("slug"), 1 << 20).unwrap().0.len(), TASKS);

    // Next to a condition that finds less, it only checks the rows found.
    let (ids, explain) = find(&db, &and(&[present("status"), eq("slug", "s7")]), 1_024).unwrap();
    assert_eq!((ids, rows_read(&explain)), (vec!["t00007".into()], 1));
    assert_eq!(explain["pushed_filters"], json!(["ValueEq(by_slug)"]));

    // A page over a field that every row has stops early. Over a rare one it starts from the index.
    for (field, tag, most) in [("status", "TypeKeyOrder", 20), ("owner", "ValueIsPresent(by_owner)", 0)] {
        let spec: QuerySpec = serde_json::from_value(json!({
            "source": {"kind":"type","typeName":"Task"},
            "steps": [{"kind":"filter","expr":present(field)}, {"kind":"orderSlice","by":"id","dir":"desc","limit":5}],
            "terminal": {"kind":"ids"}, "explain": true
        }))
        .unwrap();
        let explain = db.execute_query_spec(&spec, ExecBudgets::default()).unwrap().explain.unwrap();
        assert_eq!(explain["pushed_filters"], json!([tag]));
        assert!(rows_read(&explain) <= most, "{explain}");
    }
}
