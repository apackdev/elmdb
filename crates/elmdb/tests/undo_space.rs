use elmdb::{CanonicalValue, Database, EntityTarget, OpenOptions, Schema, WireOp};
use serde_json::json;

#[global_allocator]
static ALLOCATOR: dhat::Alloc = dhat::Alloc;

#[test]
fn repeated_small_changes_to_one_row() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let schema: Schema = serde_json::from_value(json!({
        "types":{"Doc":{"fields":{"n":{"type":"integer"},"body":{"type":"string"}}}},"relations":{}
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();
    let bytes = 64 * 1024;
    db.execute_batch(&[WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some("d".into()),
        fields: vec![("body".into(), CanonicalValue::String("x".repeat(bytes))), ("n".into(), CanonicalValue::Int(0))],
    }])
    .unwrap();
    let mut peaks = Vec::new();
    for changes in [4, 16, 128] {
        let ops: Vec<_> = (0..changes)
            .map(|i| WireOp::Patch {
                target: EntityTarget::ExternalId("d".into()),
                fields: vec![("n".into(), CanonicalValue::Int(i))],
            })
            .collect();
        let prof = dhat::Profiler::builder().testing().trim_backtraces(Some(4)).build();
        let result = db.execute_batch(&ops);
        let peak = dhat::HeapStats::get().max_bytes;
        drop(prof);
        result.unwrap();
        assert_eq!(db.get_field("d", "body").unwrap(), Some(CanonicalValue::String("x".repeat(bytes))));
        assert_eq!(db.get_field("d", "n").unwrap(), Some(CanonicalValue::Int(changes - 1)));
        eprintln!("changes={changes} untouched_body={bytes} peak={peak}");
        peaks.push(peak);
    }
    assert!(
        peaks[2] < peaks[0] + 2 * 1024 * 1024,
        "one savepoint should not keep a copy of the untouched body per operation"
    );

    // A body already changed in the outer transaction is present in every
    // subsequent delta. Releasing each child must retain only the first image
    // in the enclosing savepoint, including across projection flushes.
    let mut nested_peaks = Vec::new();
    let mut nested_allocations = Vec::new();
    for changes in [4, 128] {
        let body = CanonicalValue::String(format!("{changes}-{}", "y".repeat(bytes)));
        let prof = dhat::Profiler::builder().testing().trim_backtraces(Some(4)).build();
        db.transact_scoped(Default::default(), || {
            db.execute_batch(&[WireOp::Patch {
                target: EntityTarget::ExternalId("d".into()),
                fields: vec![("body".into(), body.clone())],
            }])?;
            let before = db.get_field("d", "n")?;
            let result = db.transact_scoped(Default::default(), || {
                for n in 0..changes {
                    db.execute_batch(&[WireOp::Patch {
                        target: EntityTarget::ExternalId("d".into()),
                        fields: vec![("n".into(), CanonicalValue::Int(1000 + n))],
                    }])?;
                }
                Err::<(), _>(elmdb::Error::new(elmdb::ErrorCode::InvalidArgument, "rollback"))
            });
            assert_eq!(result.unwrap_err().message, "rollback");
            assert_eq!(db.get_field("d", "n")?, before);
            Ok(())
        })
        .unwrap();
        let stats = dhat::HeapStats::get();
        let peak = stats.max_bytes;
        nested_allocations.push(stats.total_bytes);
        drop(prof);
        assert_eq!(db.get_field("d", "body").unwrap(), Some(body));
        assert_eq!(db.get_field("d", "n").unwrap(), Some(CanonicalValue::Int(127)));
        eprintln!("nested changes={changes} changed_body={bytes} peak={peak}");
        nested_peaks.push(peak);
    }
    // The earlier body must not be cloned on each scalar update. Allow
    // ample room for per-operation storage and projection bookkeeping.
    assert!(nested_allocations[1] < nested_allocations[0] + 8 * 1024 * 1024, "{nested_allocations:?}");
    assert!(
        nested_peaks[1] < nested_peaks[0] + 2 * 1024 * 1024,
        "released children should retain one rollback image per key"
    );
}
