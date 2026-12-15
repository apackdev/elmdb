#![cfg(feature = "op-counts")]
use elmdb::{BuildPolicy, CanonicalValue, Database, ErrorCode, ExecBudgets, OpenOptions, QuerySpec, Schema, WireOp};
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
    }},"relations":{}}))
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
        }
    }
    assert!(!bad, "a limit-one query exceeded its heap budget without reporting ResourceLimit");
}
