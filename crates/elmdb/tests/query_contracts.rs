//! Run the same query through ordinary, tracked and upgradable snapshots.

use elmdb::{
    BuildPolicy, CanonicalValue, Database, ErrorCode, ExecBudgets, OpenOptions, QueryAnswerBody, QuerySpec, WireOp,
};
use serde_json::json;

fn indexed(path: &std::path::Path) -> Database {
    let db = Database::open(path, OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() })
        .unwrap();
    db.set_schema(
        &serde_json::from_value(json!({"types":{"Doc":{
        "fields":{"status":{"type":"string"},"tag":{"type":"string"},"uid":{"type":"string"}},
        "indexes":{"status":{"kind":"value","fields":["status"]},"tag":{"kind":"value","fields":["tag"]},
                   "uid":{"kind":"value","fields":["uid"],"unique":true}}
    }},"relations":{}}))
        .unwrap(),
    )
    .unwrap();
    db
}

fn row(i: usize, status: &str) -> WireOp {
    WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some(format!("d{i}")),
        fields: vec![
            ("status".into(), CanonicalValue::String(status.into())),
            ("tag".into(), CanonicalValue::String("common".into())),
            ("uid".into(), CanonicalValue::String(format!("u{i}"))),
        ],
    }
}

#[test]
fn min_max_charges_both_results_and_releases_temporary_values() {
    let dir = tempfile::tempdir().unwrap();
    let db = indexed(dir.path());
    let text = |suffix| format!("{}{suffix}", "x".repeat(119));
    let suffixes = ['b', 'a', 'd', 'a', 'c', 'z', '0'];
    for (i, suffix) in suffixes.into_iter().enumerate() {
        db.execute_batch(&[row(i, &text(suffix))]).unwrap();
        for source in [
            json!({"kind":"type","typeName":"Doc"}),
            json!({"kind":"types","typeNames":["Doc"]}),
            json!({"kind":"allEntities"}),
        ] {
            let spec: QuerySpec = serde_json::from_value(
                json!({"source":source,"steps":[],"terminal":{"kind":"minMax","field":"status"}}),
            )
            .unwrap();
            let run =
                |max_heap_bytes| db.execute_query_spec(&spec, ExecBudgets { max_heap_bytes, ..Default::default() });
            let peak = if i < 2 || source["kind"] == "type" { 240 } else { 360 };
            assert_eq!(run(peak - 1).unwrap_err().code, ErrorCode::ResourceLimit);
            let result = run(peak).unwrap().body;
            let expected = QueryAnswerBody::MinMax {
                min: Some(json!(text(*suffixes[..=i].iter().min().unwrap()))),
                max: Some(json!(text(*suffixes[..=i].iter().max().unwrap()))),
            };
            assert_eq!(result, expected);
        }
    }
}

#[test]
fn tracked_and_lazy_equality_reads_are_stable_under_permutation() {
    let dir = tempfile::tempdir().unwrap();
    let db = indexed(dir.path());
    db.execute_batch(&(0..128).map(|n| row(n, if n == 0 { "open" } else { "closed" })).collect::<Vec<_>>()).unwrap();
    let peer = Database::open_existing(dir.path(), OpenOptions::default()).unwrap();
    let mut id = 200;
    for (name, value) in [("status", "open"), ("uid", "u0")] {
        let mut terms =
            [json!({"op":"eq","field":"tag","value":"common"}), json!({"op":"eq","field":name,"value":value})];
        for _ in 0..2 {
            let spec: QuerySpec = serde_json::from_value(json!({"source":{"kind":"type","typeName":"Doc"},
                "steps":[{"kind":"filter","expr":{"op":"and","filters":terms}}],"terminal":{"kind":"ids"}}))
            .unwrap();
            db.read_tracked_watch(1, |v| v.execute_query_spec(&spec, ExecBudgets::default())).unwrap();
            db.transact_scoped(Default::default(), || {
                let ans = db.execute_query_spec(&spec, ExecBudgets::default())?;
                assert!(matches!(ans.body,QueryAnswerBody::Ids{ids} if ids==["d0"]));
                let op = row(id, "closed");
                std::thread::scope(|s| s.spawn(|| peer.execute_batch(&[op])).join().unwrap())?;
                db.next_counter("stable")
            })
            .unwrap();
            assert!(!db.tracked_watch_changed(1).unwrap());
            id += 1;
            terms.reverse();
        }
    }
}

#[test]
fn a_prefix_of_many_words_finds_them_all_in_every_kind_of_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let options = OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() };
    let db = Database::open(dir.path(), options).unwrap();
    let schema = json!({"types":{"Doc":{
        "fields":{"body":{"type":"string"}}, "indexes":{"text":{"kind":"text","fields":[["body",1]]}}
    }},"relations":{}});
    db.set_schema(&serde_json::from_value(schema).unwrap()).unwrap();
    let note = |i: usize| WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some(format!("d{i}")),
        fields: vec![("body".into(), CanonicalValue::String(format!("con{i:03} other{i}")))],
    };
    db.execute_batch(&(0..300).map(note).collect::<Vec<_>>()).unwrap();
    let count = |prefix: &str| -> QuerySpec {
        serde_json::from_value(json!({
            "source": {"kind":"type","typeName":"Doc"},
            "steps": [{"kind":"score","spec":{"kind":"bm25f","index":"text","query":prefix,"prefix":true}}],
            "terminal": {"kind":"count"}
        }))
        .unwrap()
    };
    let counted = |answer: elmdb::QueryAnswer| match answer.body {
        QueryAnswerBody::Count { count } => count,
        other => panic!("{other:?}"),
    };
    for (prefix, expected) in [("con", 300), ("con1", 100), ("con29", 10), ("cons", 0)] {
        let spec = count(prefix);
        let budgets = ExecBudgets::default;
        assert_eq!(counted(db.execute_query_spec(&spec, budgets()).unwrap()), expected, "ordinary read of {prefix}");
        let tracked = db.read_tracked_watch(1, |view| view.execute_query_spec(&spec, budgets())).unwrap();
        assert_eq!(counted(tracked.0), expected, "tracked read of {prefix}");
        db.transact_scoped(Default::default(), || {
            assert_eq!(counted(db.execute_query_spec(&spec, budgets())?), expected, "{prefix} before the unit writes");
            db.execute_batch(&[note(1_000)])?;
            let added = u64::from("con1000".starts_with(prefix));
            assert_eq!(counted(db.execute_query_spec(&spec, budgets())?), expected + added, "{prefix} after it wrote");
            db.execute_batch(&[WireOp::Destroy { target: elmdb::EntityTarget::ExternalId("d1000".into()) }])
        })
        .unwrap();
    }
}

/// The least heap that a page needs, in steps of 1 KiB.
fn least_heap(db: &Database, order: serde_json::Value) -> usize {
    let spec: QuerySpec = serde_json::from_value(
        json!({"source":{"kind":"type","typeName":"Doc"},"steps":[order],"terminal":{"kind":"ids"}}),
    )
    .unwrap();
    let fits =
        |max_heap_bytes| match db.execute_query_spec(&spec, ExecBudgets { max_heap_bytes, ..ExecBudgets::default() }) {
            Ok(_) => true,
            Err(error) => {
                assert_eq!(error.code, ErrorCode::ResourceLimit);
                false
            }
        };
    let (mut low, mut high) = (0, 64 << 20);
    assert!(fits(high));
    while high - low > 1024 {
        let mid = usize::midpoint(low, high);
        if fits(mid) { high = mid } else { low = mid }
    }
    high
}

#[test]
fn a_page_after_an_offset_holds_the_rows_up_to_its_end_and_no_more() {
    const ROWS: usize = 2_000;
    let dir = tempfile::tempdir().unwrap();
    let db = indexed(dir.path());
    let body = |i: usize| format!("{:05}{}", i * 7919 % ROWS, "t".repeat(1_000));
    let rows: Vec<WireOp> = (0..ROWS).map(|i| row(i, &body(i))).collect();
    db.execute_batch(&rows).unwrap();
    // No index has either order, so the query sorts.
    for (by, field, locale) in [("field", json!("status"), json!("de")), ("score", json!(null), json!(null))] {
        let order = |extra: serde_json::Value| {
            let mut order = json!({"kind":"orderSlice","by":by,"field":field,"locale":locale,"dir":"asc"});
            order.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
            order
        };
        let long = least_heap(&db, order(json!({"limit":20})));
        let later = least_heap(&db, order(json!({"offset":10,"limit":10})));
        assert!(later <= long + 1024, "{by}: {later} B after an offset, {long} B for the same rows without");
        let ids = |extra| {
            let spec =
                json!({"source":{"kind":"type","typeName":"Doc"},"steps":[order(extra)],"terminal":{"kind":"ids"}});
            let answer = db.execute_query_spec(&serde_json::from_value(spec).unwrap(), ExecBudgets::default());
            let QueryAnswerBody::Ids { ids } = answer.unwrap().body else { panic!("ids") };
            ids
        };
        let all = ids(json!({}));
        assert_eq!(all.len(), ROWS);
        for (offset, limit) in [(0, 20), (10, 10), (990, 10), (1_995, 10), (2_000, 5)] {
            let end = ROWS.min(offset + limit);
            assert_eq!(ids(json!({"offset":offset,"limit":limit})), all[offset.min(end)..end], "{by} {offset} {limit}");
        }
    }
}
