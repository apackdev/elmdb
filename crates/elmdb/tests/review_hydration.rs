//! Measure when a row query enforces its limit. Run as its own test target.
use elmdb::{
    BuildPolicy, CanonicalValue, Database, ErrorCode, ExecBudgets, OpenOptions, QueryAnswerBody, QuerySpec, Schema,
    WireOp,
};
use serde_json::json;

#[global_allocator]
static ALLOCATOR: dhat::Alloc = dhat::Alloc;

#[test]
fn hydration_respects_live_heap_budget() {
    reject_oversize_rows_before_hydrating_the_entire_batch();
    // Five bytes of wire framing move the value to spill storage at 4092 bytes.
    for size in [4091, 4092, 65536] {
        covering_previews_and_deferred_rows(size);
    }
    collection_slots_and_cursor_output();
}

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

// Keep all DHAT scenarios in one test since its allocator is process-wide.
fn measured<T>(f: impl FnOnce() -> T) -> T {
    let guard = dhat::Profiler::builder().testing().trim_backtraces(Some(4)).build();
    let result = f();
    let peak = dhat::HeapStats::get().max_bytes;
    drop(guard);
    eprintln!("query peak {peak}");
    // Include fixed batch, decoder, and allocator overhead. The regressions
    // these checks cover previously peaked at 4–8 MiB.
    assert!(peak < 768 * 1024, "query materialized oversized values: {peak} bytes");
    result
}

fn covering_previews_and_deferred_rows(size: usize) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(
        dir.path(),
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
    )
    .unwrap();
    let schema: Schema = serde_json::from_value(json!({
        "types":{"Doc":{"fields":{"k":{"type":"integer"},"body":{"type":"string"}},
        "indexes":{"cov":{"kind":"value","fields":["k"],"include":["body"]}}}},"relations":{}
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();
    let ops: Vec<_> = (0..128)
        .map(|n| WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some(format!("d{n}")),
            fields: vec![
                ("k".into(), CanonicalValue::Int(n)),
                ("body".into(), CanonicalValue::String(format!("abcé{}", "x".repeat(size - 5)))),
            ],
        })
        .collect();
    db.execute_batch(&ops).unwrap();
    drop(ops);
    for ordered in [false, true] {
        let steps = if ordered {
            json!([{"kind":"orderSlice","by":"field","field":"k","dir":"asc","limit":128}])
        } else {
            json!([])
        };
        let mut wire = json!({"source":{"kind":"type","typeName":"Doc"},"steps":steps,
            "terminal":{"kind":"rows","fields":["body"]},"explain":true});
        let budgets = ExecBudgets { max_heap_bytes: 128 * 1024, ..Default::default() };
        let full: QuerySpec = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(measured(|| db.execute_query_spec(&full, budgets)).unwrap_err().code, ErrorCode::ResourceLimit);
        wire["terminal"]["previewFields"] = json!({"body":4});
        let preview: QuerySpec = serde_json::from_value(wire).unwrap();
        let answer = measured(|| db.execute_query_spec(&preview, budgets)).unwrap();
        assert_eq!(answer.explain.unwrap().to_string().contains("CoveringRows"), ordered);
        let QueryAnswerBody::Rows { rows } = answer.body else { panic!() };
        assert_eq!(rows.len(), 128);
        assert!(rows.iter().all(|r| r.fields["body"] == "abc"));
    }
}

fn collection_slots_and_cursor_output() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(
        dir.path(),
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
    )
    .unwrap();
    let schema: Schema = serde_json::from_value(json!({"types":{"Doc":{"fields":{
        "flags":{"type":"list","of":{"type":"boolean"}},"body":{"type":"string"}},
        "indexes":{"cov":{"kind":"value","fields":["body"]}}}},"relations":{}}))
    .unwrap();
    db.set_schema(&schema).unwrap();
    db.execute_batch(&[WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some("x".into()),
        fields: vec![
            ("flags".into(), CanonicalValue::Array(vec![CanonicalValue::Bool(true); 96000])),
            ("body".into(), CanonicalValue::String("x".repeat(1024 * 1024))),
        ],
    }])
    .unwrap();
    let budgets = ExecBudgets { max_heap_bytes: 128 * 1024, ..Default::default() };
    for kind in ["rows", "hits"] {
        let spec: QuerySpec = serde_json::from_value(json!({"source":{"kind":"type","typeName":"Doc"},
            "steps":[],"terminal":{"kind":kind,"fields":["flags"]}}))
        .unwrap();
        assert_eq!(measured(|| db.execute_query_spec(&spec, budgets)).unwrap_err().code, ErrorCode::ResourceLimit);
    }
    let spec: QuerySpec = serde_json::from_value(json!({"source":{"kind":"type","typeName":"Doc"},
        "steps":[{"kind":"orderSlice","by":"field","field":"body","dir":"asc","limit":1}],
        "terminal":{"kind":"ids"}}))
    .unwrap();
    let query = |max_heap_bytes| db.execute_query_spec(&spec, ExecBudgets { max_heap_bytes, ..Default::default() });
    let token = query(16 * 1024 * 1024).unwrap().next_cursor.unwrap();
    assert!(token.len() > 2 * 1024 * 1024);
    assert_eq!(measured(|| query(128 * 1024)).unwrap_err().code, ErrorCode::ResourceLimit);
    // Enough for decompression and the sort value, too little for the
    // simultaneously live value, raw token, and final hex output.
    assert_eq!(query(3 * 1024 * 1024).unwrap_err().code, ErrorCode::ResourceLimit);

    db.execute_batch(&[WireOp::Trash { target: elmdb::EntityTarget::ExternalId("x".into()) }]).unwrap();
    let mut next = serde_json::to_value(spec).unwrap();
    next["steps"][0]["afterCursor"] = token.into();
    let resume: QuerySpec = serde_json::from_value(next).unwrap();
    // Even with an empty source, the temporary binary token and owned key
    // have to fit simultaneously. Reject before allocating the binary token.
    assert_eq!(measured(|| db.execute_query_spec(&resume, budgets)).unwrap_err().code, ErrorCode::ResourceLimit);
    let canonical = elmdb::protocol::CanonicalQuerySpec::from_json_spec(resume);
    db.read_scoped(|view| {
        let budget = ExecBudgets { max_heap_bytes: 1536 * 1024, ..Default::default() };
        assert_eq!(view.execute_query_spec_canonical(&canonical, budget).unwrap_err().code, ErrorCode::ResourceLimit);
        Ok(())
    })
    .unwrap();
    db.transact_scoped(Default::default(), || {
        assert_eq!(db.execute_query_spec(&canonical.spec, budgets).unwrap_err().code, ErrorCode::ResourceLimit);
        Ok(())
    })
    .unwrap();
    let page = db.execute_query_spec_canonical(&canonical, Default::default()).unwrap();
    assert!(page.next_cursor.is_none());
}
