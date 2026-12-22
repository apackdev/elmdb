//! Bound temporary allocations for an induced subgraph whose only vertex has no internal edges.
use elmdb::{Database, EntityTarget, ErrorCode, ExecBudgets, OpenOptions, QuerySpec, Schema, WireOp};
use serde_json::json;

#[global_allocator]
static ALLOCATOR: dhat::Alloc = dhat::Alloc;

#[test]
fn excluded_neighbors_do_not_require_unbounded_scratch_space() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let schema: Schema = serde_json::from_value(json!({
        "types":{"Doc":{"fields":{}}},
        "relations":{"link":{"endpoints":[{"source":"Doc","target":"Doc"}]}}
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();
    let spec: QuerySpec = serde_json::from_value(json!({
        "source":{"kind":"ids","ids":["a"]},
        "steps":[{"kind":"graphWeakComponents","relKinds":["link"]}]
    }))
    .unwrap();
    let create = |id: String| WireOp::Create { type_name: "Doc".into(), external_id: Some(id), fields: vec![] };
    db.execute_batch(&[create("a".into())]).unwrap();
    let budget = 128 * 1024;
    let query = || db.execute_query_spec(&spec, ExecBudgets { max_heap_bytes: budget, ..Default::default() });
    query().unwrap();
    let mut peaks = vec![];
    for (start, end) in [(0, 16), (16, 8192)] {
        for base in (start..end).step_by(512) {
            let mut ops = Vec::new();
            for i in base..end.min(base + 512) {
                let id = format!("outside-{i}");
                ops.push(create(id.clone()));
                ops.push(WireOp::Link {
                    source: EntityTarget::ExternalId("a".into()),
                    rel_kind: "link".into(),
                    target: EntityTarget::ExternalId(id),
                    weight: None,
                    info: None,
                });
            }
            db.execute_batch(&ops).unwrap();
        }
        // Measure the first read at this commit, so a warm CSR cannot hide scratch space.
        let profiler = dhat::Profiler::builder().testing().trim_backtraces(Some(4)).build();
        let result = query();
        let peak = dhat::HeapStats::get().max_bytes;
        drop(profiler);
        eprintln!("excluded={end} peak={peak} budget={budget} success={}", result.is_ok());
        if let Err(error) = result {
            assert_eq!(error.code, ErrorCode::ResourceLimit);
        }
        peaks.push(peak);
    }
    assert!(peaks[1] <= peaks[0] + budget, "temporary storage grew beyond the query budget");
}
