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
}
