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
