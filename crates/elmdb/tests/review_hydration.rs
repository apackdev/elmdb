//! Measure when a row query enforces its limit. Run as its own test target.
use elmdb::{CanonicalValue, Database, ErrorCode, ExecBudgets, OpenOptions, QuerySpec, Schema, WireOp};
use serde_json::json;

#[global_allocator]
static ALLOCATOR: dhat::Alloc = dhat::Alloc;

#[test]
fn reject_oversize_rows_before_hydrating_the_entire_batch() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let schema: Schema = serde_json::from_value(json!({
        "types":{"Doc":{"fields":{"body":{"type":"string"}}}},"relations":{}
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();
    let budget = 128 * 1024;
    let mut peaks = [Vec::new(), Vec::new()];
    for (start, end) in [(0, 8), (8, 128)] {
        let ops: Vec<_> = (start..end)
            .map(|n| WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some(format!("d{n}")),
                fields: vec![("body".into(), CanonicalValue::String("x".repeat(64 * 1024)))],
            })
            .collect();
        db.execute_batch(&ops).unwrap();
        drop(ops);
        for (slot, kind) in ["rows", "hits"].iter().enumerate() {
            let spec: QuerySpec = serde_json::from_value(json!({
                "source":{"kind":"type","typeName":"Doc"},
                "steps":[],"terminal":{"kind":kind,"fields":["body"]}
            }))
            .unwrap();
            let query = || db.execute_query_spec(&spec, ExecBudgets { max_heap_bytes: budget, ..Default::default() });
            assert_eq!(query().unwrap_err().code, ErrorCode::ResourceLimit);
            let profiler = dhat::Profiler::builder().testing().trim_backtraces(Some(4)).build();
            let result = query();
            let peak = dhat::HeapStats::get().max_bytes;
            drop(profiler);
            assert_eq!(result.unwrap_err().code, ErrorCode::ResourceLimit);
            eprintln!("{kind} n={end} peak={peak} budget={budget} resource_limit=true");
            peaks[slot].push(peak);
        }
    }
    // Allow ample fixed allocator and decoder overhead. Both queries should
    // run out of budget after the same first two 64 KiB fields.
    for samples in peaks {
        assert!(samples[1] <= samples[0] + 4 * budget, "rejected batch retained megabytes of excess rows");
    }
}
