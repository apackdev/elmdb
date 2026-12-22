#![cfg(feature = "op-counts")]
use elmdb::{
    BuildPolicy, CanonicalValue, Database, EntityTarget, ErrorCode, ExecBudgets, OpenOptions, QuerySpec, Schema, WireOp,
};
use elmdb_hardwood::op_counts::measure;
use serde_json::json;

#[global_allocator]
static ALLOCATOR: dhat::Alloc = dhat::Alloc;

#[test]
fn page_size_one_with_shared_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(
        dir.path(),
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
    )
    .unwrap();
    let schema: Schema = serde_json::from_value(json!({"types":{"Doc":{
        "fields":{"a":{"type":"string"},"b":{"type":"string"}},
        "indexes":{"a":{"kind":"value","fields":["a"]},"b":{"kind":"value","fields":["b"]}}
    },"Sparse":{"fields":{}},"Extra":{"fields":{}}},"relations":{}}))
    .unwrap();
    db.set_schema(&schema).unwrap();
    let budget = 128 * 1024;
    let mut bad = false;
    for (start, end) in [(0, 32), (32, 256)] {
        let ops: Vec<_> = (start..end)
            .map(|n| WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some(format!("d{n}")),
                fields: vec![
                    ("a".into(), CanonicalValue::String(format!("{n:04}{}", "x".repeat(1024)))),
                    ("b".into(), CanonicalValue::String(format!("{}{n:04}", "x".repeat(1024)))),
                ],
            })
            .collect();
        db.execute_batch(&ops).unwrap();
        for (field, dir) in [("a", "asc"), ("b", "asc"), ("b", "desc")] {
            let mut wire = json!({
                "source":{"kind":"type","typeName":"Doc"},
                "steps":[{"kind":"orderSlice","by":"field","field":field,"dir":dir,"limit":1}],"terminal":{"kind":"ids"}
            });
            let spec: QuerySpec = serde_json::from_value(wire.clone()).unwrap();
            // Start cold to ensure the cache cannot hide over-budget collection.
            let _profiler = dhat::Profiler::builder().testing().trim_backtraces(Some(4)).build();
            let (res, counts) =
                measure(|| db.execute_query_spec(&spec, ExecBudgets { max_heap_bytes: budget, ..Default::default() }));
            let peak = dhat::HeapStats::get().max_bytes;
            eprintln!(
                "n={end} field={field} peak={peak} budget={budget} entity_gets={} scan_rows={} success={}",
                counts.entity_gets,
                counts.hw_scan_rows,
                res.is_ok()
            );
            drop(_profiler);
            let (_, all) = measure(|| {
                for i in 0..end {
                    let i = if dir == "asc" { i } else { end - i - 1 };
                    let step: QuerySpec = serde_json::from_value(wire.clone()).unwrap();
                    let ans = db.execute_query_spec(&step, ExecBudgets::default()).unwrap();
                    match ans.body {
                        elmdb::QueryAnswerBody::Ids { ids } => assert_eq!(ids, [format!("d{i}")]),
                        _ => unreachable!(),
                    }
                    if (dir == "asc" && i + 1 < end) || (dir == "desc" && i > 0) {
                        wire["steps"][0]["afterCursor"] = json!(ans.next_cursor.unwrap());
                    }
                }
            });
            eprintln!(
                "n={end} field={field} full traversal: entity_gets={} scan_rows={}",
                all.entity_gets, all.hw_scan_rows
            );
            assert!(
                all.entity_gets <= 4 * end as u64 && all.hw_scan_rows <= 6 * end as u64,
                "{field} {dir} rescanned collision group"
            );
            match res {
                Ok(_) => bad |= peak > budget,
                Err(e) => assert_eq!(e.code, ErrorCode::ResourceLimit),
            }
            if field == "b" {
                // The selected entry is near the far edge of a warm collision
                // group. The distance must not determine how many rows we read.
                let offset = end - 2;
                let spec: QuerySpec = serde_json::from_value(json!({
                    "source":{"kind":"type","typeName":"Doc"},
                    "steps":[{"kind":"orderSlice","by":"field","field":field,"dir":dir,"offset":offset,"limit":1}],
                    "terminal":{"kind":"ids"}
                }))
                .unwrap();
                let (ans, counts) = measure(|| db.execute_query_spec(&spec, ExecBudgets::default()).unwrap());
                let expected = if dir == "asc" { offset } else { 1 };
                assert!(matches!(ans.body, elmdb::QueryAnswerBody::Ids { ids } if ids == [format!("d{expected}")]));
                assert!(counts.hw_scan_rows <= 3, "offset walked a warm group: {counts:?}");
            }
        }
    }
    assert!(!bad, "a limit-one query exceeded its heap budget without reporting ResourceLimit");
    ordered_external_ids(&db);
    retained_group_and_output_share_one_budget(&db);
    covering_aggregates_stream_truncated_postings(&db);
}

// Keep the operation counters and DHAT profiler isolated in this executable.
fn ordered_external_ids(db: &Database) {
    let mut expected: Vec<_> = (0..256).map(|i| format!("d{i}")).collect();
    expected.sort_unstable();
    // The sorted scan window and the retained ID map fit independently
    // in 20 KiB, but both are live while the window drains.
    let full: QuerySpec = serde_json::from_value(json!({
        "source":{"kind":"type","typeName":"Doc"},
        "steps":[{"kind":"orderSlice","by":"externalId","dir":"asc","limit":256}],
        "terminal":{"kind":"ids"}
    }))
    .unwrap();
    let page =
        |kb: usize| db.execute_query_spec(&full, ExecBudgets { max_heap_bytes: kb * 1024, ..Default::default() });
    assert!(matches!(page(24).unwrap().body, elmdb::QueryAnswerBody::Ids { ids } if ids == expected));
    assert_eq!(page(20).err().map(|e| e.code), Some(ErrorCode::ResourceLimit));
    for dir in ["asc", "desc"] {
        let mut wire = json!({
            "source":{"kind":"type","typeName":"Doc"},
            "steps":[{"kind":"orderSlice","by":"externalId","dir":dir,"limit":1}],
            "terminal":{"kind":"ids"}, "explain":true
        });
        if dir == "desc" {
            expected.reverse();
        }
        let (_, counts) = measure(|| {
            for id in &expected {
                let spec: QuerySpec = serde_json::from_value(wire.clone()).unwrap();
                let ans = db.execute_query_spec(&spec, ExecBudgets::default()).unwrap();
                let explain = ans.explain.unwrap();
                assert_eq!(explain["order_pushdown"], "ext_id");
                assert_eq!(explain["rows_scanned"], 1);
                assert!(matches!(ans.body, elmdb::QueryAnswerBody::Ids { ids } if ids == [id.as_str()]));
                wire["steps"][0]["afterCursor"] = json!(ans.next_cursor.unwrap());
            }
        });
        assert!(counts.hw_scan_rows <= 256 && counts.entity_gets <= 256, "{dir}: {counts:?}");
        assert!(counts.ext_id_gets <= 255, "at most one boundary probe per continuation: {counts:?}");
    }
    // A single ID sorting after hundreds of unrelated entries should use
    // its type scan. This also checks accurate fallback scan accounting.
    db.execute_batch(&[WireOp::Create {
        type_name: "Sparse".into(),
        external_id: Some("zzzz".into()),
        fields: vec![],
    }])
    .unwrap();
    let check = |source, dir: &str, offset: usize, expected: &[&str], rows: u64| {
        let spec: QuerySpec = serde_json::from_value(json!({
            "source":source,
            "steps":[{"kind":"orderSlice","by":"externalId","dir":dir,"offset":offset,"limit":1}],
            "terminal":{"kind":"ids"},"explain":true
        }))
        .unwrap();
        let (ans, counts) = measure(|| db.execute_query_spec(&spec, ExecBudgets::default()).unwrap());
        assert!(matches!(ans.body, elmdb::QueryAnswerBody::Ids { ids } if ids == expected));
        let scanned = ans.explain.unwrap()["rows_scanned"].as_u64().unwrap();
        assert!((rows..=rows + 1).contains(&scanned), "{dir} {source}: {scanned} rows including cursor");
        assert!(counts.hw_scan_rows <= rows && counts.entity_gets <= 3 * rows, "{dir} {source}: {counts:?}");
        assert!(counts.hw_counts <= 3, "count each distinct type only once: {counts:?}");
    };
    let types = |names: &[&str]| json!({"kind":"types","typeNames":names});
    check(types(&["Doc", "Doc", "Extra"]), "asc", 0, &["d0"], 1);
    check(json!({"kind":"type","typeName":"Sparse"}), "asc", 0, &["zzzz"], 1);
    check(types(&["Sparse"]), "asc", 0, &["zzzz"], 1);
    check(types(&["Sparse", "Extra", "Sparse"]), "asc", 0, &["zzzz"], 1);
    check(types(&["Extra"]), "desc", 0, &[], 0);
    check(types(&[]), "asc", 0, &[], 0);

    // The additional live row is interleaved with Docs. Cost the union
    // using visible rows even when almost the entire second type is trashed.
    let create = |id: String| WireOp::Create { type_name: "Extra".into(), external_id: Some(id), fields: vec![] };
    let mut ops = vec![create("d150a".into())];
    for i in 0..64 {
        let id = format!("x{i}");
        ops.push(create(id.clone()));
        ops.push(WireOp::Trash { target: EntityTarget::ExternalId(id) });
    }
    db.execute_batch(&ops).unwrap();
    let union = types(&["Sparse", "Extra"]);
    check(union.clone(), "desc", 1, &["d150a"], 2);
    check(union, "asc", 0, &["d150a"], 2);

    db.execute_batch(&[WireOp::Trash { target: EntityTarget::ExternalId("d0".into()) }]).unwrap();
    let spec: QuerySpec = serde_json::from_value(json!({
        "source":{"kind":"type","typeName":"Doc"},
        "steps":[{"kind":"orderSlice","by":"externalId","dir":"asc","offset":1,"limit":1}],
        "terminal":{"kind":"ids"}
    }))
    .unwrap();
    let ans = db.execute_query_spec(&spec, ExecBudgets::default()).unwrap();
    assert!(matches!(ans.body, elmdb::QueryAnswerBody::Ids { ids } if ids == ["d10"]));
}

fn retained_group_and_output_share_one_budget(db: &Database) {
    let ops: Vec<_> = (0..8)
        .map(|n| WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some(format!("z{n}")),
            fields: vec![
                ("a".into(), CanonicalValue::String("z".repeat(16 * 1024))),
                ("b".into(), CanonicalValue::String("v".repeat(16 * 1024))),
            ],
        })
        .collect();
    db.execute_batch(&ops).unwrap();
    let spec: QuerySpec = serde_json::from_value(json!({
        "source":{"kind":"type","typeName":"Doc"},
        "steps":[{"kind":"orderSlice","by":"field","field":"a","dir":"desc","limit":8}],
        "terminal":{"kind":"rows","fields":["b"]}
    }))
    .unwrap();
    for _ in 0..2 {
        let error =
            db.execute_query_spec(&spec, ExecBudgets { max_heap_bytes: 205 * 1024, ..Default::default() }).unwrap_err();
        assert_eq!(error.code, ErrorCode::ResourceLimit);
    }
    db.execute_query_spec(&spec, ExecBudgets::default()).unwrap();
}

// Distinct prefixes must fail before retaining the entire index. A large
// run of identical postings has a one-value answer and fits in the budget.
fn covering_aggregates_stream_truncated_postings(db: &Database) {
    let budget = 16 * 1024;
    let run = |terminal| {
        let spec: QuerySpec = serde_json::from_value(json!({
            "source":{"kind":"type","typeName":"Doc"},
            "steps":[],"terminal":terminal, "explain":true
        }))
        .unwrap();
        let query = || db.execute_query_spec(&spec, ExecBudgets { max_heap_bytes: budget, ..Default::default() });
        drop(query());
        let profiler = dhat::Profiler::builder().testing().trim_backtraces(Some(4)).build();
        let result = query();
        let peak = dhat::HeapStats::get().max_bytes;
        drop(profiler);
        (result, peak)
    };
    let group = json!({"kind":"groupBy","countsOnly":true,"field":"a"});
    let (answer, peak) = run(group.clone());
    assert_eq!(answer.unwrap_err().code, ErrorCode::ResourceLimit);
    // Include an allowance for the allocator and fixed backend machinery.
    assert!(peak < 2 * budget, "retained too many truncated headers: {peak}");

    db.clear().unwrap();
    let long = "q".repeat(256);
    for batch in 0..9 {
        let rows = (0..256)
            .map(|i| WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some(format!("repeat-{batch}-{i}")),
                fields: vec![
                    ("a".into(), CanonicalValue::String(long.clone())),
                    ("b".into(), CanonicalValue::String("ok".into())),
                ],
            })
            .collect::<Vec<_>>();
        db.execute_batch(&rows).unwrap();
    }
    let (answer, peak) = run(group);
    let answer = answer.unwrap();
    assert_eq!(answer.explain.unwrap()["pushed_filters"], json!(["CoveringGroupBy"]));
    assert!(matches!(answer.body,elmdb::QueryAnswerBody::GroupCounts{groups} if groups==[(json!(long),9*256)]));
    assert!(peak < budget, "retained repeated group postings: {peak}");

    let (answer, peak) = run(json!({"kind":"minMax","field":"a"}));
    let answer = answer.unwrap();
    assert_eq!(answer.explain.unwrap()["pushed_filters"], json!(["CoveringMinMax"]));
    assert!(matches!(answer.body,elmdb::QueryAnswerBody::MinMax{min,max}
        if min == Some(json!(long)) && max == min));
    assert!(peak < budget, "retained extremum postings: {peak}");
}
