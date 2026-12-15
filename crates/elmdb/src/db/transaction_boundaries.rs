use crate::{
    ChangedPosition, CursorAdvanceSpec, CursorPassTarget, CursorPositionTarget, Database, Error, ErrorCode,
    ExecBudgets, OpenOptions, QuerySpec, Schema, TransactOptions, TypeMask, WireOp, u64_to_seq,
};
use elmdb_storage::locks::sync::{AtomicUsize, Ordering};
use serde_json::json;
use std::sync::Arc;

fn open(path: &std::path::Path, types: &[&str]) -> Database {
    let db = Database::open(path, OpenOptions::default()).unwrap();
    let mut schema = json!({"types":{}, "relations":{}});
    for name in types {
        schema["types"][name] = json!({"fields":{}});
    }
    db.set_schema(&serde_json::from_value::<Schema>(schema).unwrap()).unwrap();
    db
}

fn insert(db: &Database, ty: &str, id: &str) {
    db.execute_batch(&[WireOp::Create { type_name: ty.into(), external_id: Some(id.into()), fields: vec![] }]).unwrap();
}

#[test]
fn equal_epochs_never_alias_catalogs_or_retarget_hooks() {
    let live = tempfile::tempdir().unwrap();
    let src = tempfile::tempdir().unwrap();
    let db = open(live.path(), &["Z"]);
    let sibling = Database::open(live.path(), OpenOptions::default()).unwrap();
    let source = open(src.path(), &["A", "Z"]);
    insert(&source, "A", "a");
    source.sync().unwrap();
    assert_eq!(db.schema().unwrap().epoch, source.schema().unwrap().epoch);
    let mut wants = TypeMask::empty();
    wants.insert(sibling.schema().unwrap().type_by_name("Z").unwrap().id);
    let calls = Arc::new(AtomicUsize::new(0));
    let marker = Arc::clone(&calls);
    sibling
        .register_host_before_commit(
            wants,
            Arc::new(move |_| {
                marker.fetch_add(1, Ordering::SeqCst);
                Ok(None)
            }),
        )
        .unwrap();
    db.replace_with(src.path()).unwrap();
    assert_eq!(sibling.get_row_resolved("a").unwrap_err().code, ErrorCode::DataReplaced);
    assert_eq!(sibling.read_scoped(|v| v.get_row("a")).unwrap_err().code, ErrorCode::DataReplaced);
    assert_eq!(sibling.read_tracked_watch(1, |v| v.get_row("a")).unwrap_err().code, ErrorCode::DataReplaced);
    let epoch = sibling.replaced_elsewhere().unwrap().unwrap();
    assert!(sibling.adopt_replacement(epoch).unwrap());
    insert(&sibling, "A", "a2");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    insert(&sibling, "Z", "z");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn page_tokens_bind_the_dataset_and_generation_but_a_reset_keeps_the_schema_readable() {
    let dir = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let db = open(dir.path(), &["A"]);
    let sibling = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let other = open(other.path(), &["A"]);
    for d in [&db, &other] {
        insert(d, "A", "one");
        insert(d, "A", "two");
    }
    let mut wire = json!({"source":{"kind":"type","typeName":"A"},
        "steps":[{"kind":"orderSlice","by":"entityKey","dir":"asc","limit":1}],"terminal":{"kind":"ids"}});
    let query = |d: &Database, wire: &serde_json::Value| {
        let spec: QuerySpec = serde_json::from_value(wire.clone()).unwrap();
        d.execute_query_spec(&spec, ExecBudgets::default())
    };
    wire["steps"][0]["afterCursor"] = json!(query(&db, &wire).unwrap().next_cursor.unwrap());
    assert!(query(&sibling, &wire).is_ok());
    assert_eq!(query(&other, &wire).unwrap_err().code, ErrorCode::InvalidArgument);
    db.clear().unwrap();
    insert(&db, "A", "new");
    assert!(sibling.get_row_resolved("new").unwrap().is_some());
    for d in [&db, &sibling] {
        assert_eq!(query(d, &wire).unwrap_err().code, ErrorCode::InvalidArgument);
    }
}

#[test]
fn rollback_does_not_recycle_revisions_and_invalid_keys_leave_the_pin_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), &["A"]);
    insert(&db, "A", "one");
    let spec =
        CursorAdvanceSpec { position: CursorPositionTarget::ReadsFrom, pass: CursorPassTarget::None, version: 1 };
    db.transact_scoped(TransactOptions::default(), || {
        let mut escaped = None;
        let abort: crate::Result<()> = db.transact_scoped(TransactOptions::default(), || {
            escaped = Some(db.advance_cursor("name", None, &spec)?);
            Err(Error::new(ErrorCode::InvalidArgument, "rollback"))
        });
        assert!(abort.is_err());
        let current = db.advance_cursor("name", None, &spec)?;
        assert!(current.rev > escaped.as_ref().unwrap().rev);
        assert!(db.advance_cursor("name", escaped.as_ref(), &spec).is_err());
        Ok(())
    })
    .unwrap();
    let original = db.read_cursor("name").unwrap().unwrap();
    let mut malformed = original.position.clone();
    malformed.key = Some("invalid".into());
    let invalid = CursorAdvanceSpec { position: CursorPositionTarget::Concrete(malformed), ..spec };
    assert!(
        db.transact_scoped(TransactOptions::default(), || db.advance_cursor("name", Some(&original), &invalid))
            .is_err()
    );
    assert_eq!(db.read_cursor("name").unwrap(), Some(original));
}

#[test]
fn future_feed_bounds_and_commit_dependencies_survive_scope_changes() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), &["A"]);
    let head = db.last_commit().unwrap();
    let future = ChangedPosition::at(u64_to_seq(head + 100));
    let start = ChangedPosition::at(u64_to_seq(head));
    db.read_tracked_watch(1, |v| Ok(v.read_seq())).unwrap();
    db.read_tracked_watch(2, |v| v.changed_since(&["A"], &start, 1)).unwrap();
    for id in [1, 2] {
        assert!(!db.tracked_watch_changed(id).unwrap());
    }
    let expected = db.changed_since(&["A"], &future, 1).unwrap();
    assert!(!expected.complete);
    assert_eq!(expected.next, future);
    assert_eq!(db.read_scoped(|v| v.changed_since(&["A"], &future, 1)).unwrap(), expected);
    db.transact_scoped(TransactOptions::default(), || {
        assert_eq!(db.changed_since(&["A"], &future, 1)?, expected);
        insert(&db, "A", "one");
        assert_eq!(db.changed_since(&["A"], &future, 1)?, expected);
        Ok(())
    })
    .unwrap();
    for id in [1, 2] {
        assert!(db.tracked_watch_changed(id).unwrap());
    }
}

#[test]
fn unlink_hook_resolves_both_endpoints_before_removing_the_rows() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let schema: Schema = serde_json::from_value(json!({
        "types":{"A":{"fields":{}}},
        "relations":{"connects":{"endpoints":[{"source":"A","target":"A"}]}}
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();
    let endpoint = |id: &str| crate::EntityTarget::ExternalId(id.into());
    insert(&db, "A", "left");
    insert(&db, "A", "right");
    db.execute_batch(&[WireOp::Link {
        source: endpoint("left"),
        target: endpoint("right"),
        rel_kind: "connects".into(),
        weight: None,
        info: None,
    }])
    .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let marker = Arc::clone(&calls);
    db.register_host_before_commit(
        TypeMask::all(),
        Arc::new(move |delta| {
            for edge in &delta.edges {
                assert_eq!(edge.op, "unlink");
                assert_eq!(edge.source_id, "left");
                assert_eq!(edge.target_id, "right");
                marker.fetch_add(1, Ordering::SeqCst);
            }
            Ok(None)
        }),
    )
    .unwrap();
    db.execute_batch(&[WireOp::Destroy { target: endpoint("left") }, WireOp::Destroy { target: endpoint("right") }])
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}
