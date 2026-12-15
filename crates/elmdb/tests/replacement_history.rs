//! Contracts spanning the engine, facade, and physical replacement timeline.
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use elmdb::{
    BackupInto, BeforeCommitHook, Database, ErrorCode, ExecBudgets, QueryAnswerBody, QuerySpec, Schema, TypeMask,
    WireOp,
};
use serde_json::json;

fn schema(names: &[&str]) -> Schema {
    let mut types = json!({});
    for name in names {
        types[name] = json!({"fields": {}});
    }
    serde_json::from_value(json!({"types": types,"relations":{}})).unwrap()
}

fn create(db: &Database, name: &str, id: &str) {
    db.execute_batch(&[WireOp::Create { type_name: name.into(), external_id: Some(id.into()), fields: vec![] }])
        .unwrap();
}

#[test]
fn hooks_resume_after_replacement_temporarily_removes_a_type() {
    // One replacement restores Z directly. For declarations, split the
    // declaration and rename across handles in both orders, without a write.
    for local_declaration in [None, Some(true), Some(false)] {
        let dir = tempfile::tempdir().unwrap();
        let open = |name: &str, names: &[&str]| {
            let db = Database::open(dir.path().join(name), Default::default()).unwrap();
            db.set_schema(&schema(names)).unwrap();
            db.sync().unwrap();
            db
        };
        let db = open("live", &["Z"]);
        let _absent = open("absent", &["A"]);
        let _restored = open("restored", &["A", "Z"]);
        let mut wants = TypeMask::empty();
        wants.insert(db.schema().unwrap().type_by_name("Z").unwrap().id);
        let rust = Arc::new(AtomicUsize::new(0));
        let host = Arc::new(AtomicUsize::new(0));
        let called = Arc::clone(&rust);
        let native_id = db
            .register_before_commit(BeforeCommitHook {
                wants: wants.clone(),
                callback: Arc::new(move |_| {
                    called.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                }),
            })
            .unwrap();
        let called = Arc::clone(&host);
        let host_id = db
            .register_host_before_commit(
                wants,
                Arc::new(move |_| {
                    called.fetch_add(1, Ordering::Relaxed);
                    Ok(None)
                }),
            )
            .unwrap();
        let counts = || (rust.load(Ordering::Relaxed), host.load(Ordering::Relaxed));
        create(&db, "Z", "first");
        db.replace_with(dir.path().join("absent")).unwrap();
        create(&db, "A", "reused");
        assert_eq!(counts(), (1, 1));
        if let Some(local) = local_declaration {
            let sibling = Database::open(dir.path().join("live"), Default::default()).unwrap();
            let (declarer, renamer) = if local { (&db, &sibling) } else { (&sibling, &db) };
            declarer.declare_schema(&schema(&["Z"])).unwrap();
            renamer.rename_type("Z", "Renamed", false).unwrap();
            create(&db, "Renamed", "second");
        } else {
            db.replace_with(dir.path().join("restored")).unwrap();
            create(&db, "Z", "second");
        }
        assert_eq!(counts(), (2, 2));
        assert!(db.unregister_before_commit(native_id));
        assert!(db.unregister_before_commit(host_id));
    }
}

#[test]
fn backup_preserves_only_current_page_cursors_across_reset_and_replace() {
    let dir = tempfile::tempdir().unwrap();
    let live = Database::open(dir.path().join("live"), Default::default()).unwrap();
    live.set_schema(&schema(&["Doc"])).unwrap();
    let page = |db: &Database, cursor: Option<&str>| {
        let spec: QuerySpec = serde_json::from_value(json!({
            "source":{"kind":"type","typeName":"Doc"},
            "steps":[{"kind":"orderSlice","by":"id","dir":"asc","limit":1,"afterCursor":cursor}],
            "terminal":{"kind":"ids"}
        }))
        .unwrap();
        db.execute_query_spec(&spec, ExecBudgets::default())
    };
    let backup = |db: &Database, label: &str| {
        let path = dir.path().join(label);
        db.backup_into(&path, BackupInto::New).unwrap();
        Database::open(path, Default::default()).unwrap()
    };
    create(&live, "Doc", "m");
    create(&live, "Doc", "n");
    let stale = page(&live, None).unwrap().next_cursor.unwrap();
    let _original = backup(&live, "original");
    live.clear().unwrap();
    create(&live, "Doc", "a");
    create(&live, "Doc", "b");
    let current = page(&live, None).unwrap().next_cursor.unwrap();
    let copy = backup(&live, "copy");
    for db in [&live, &copy] {
        assert_eq!(page(db, Some(&stale)).unwrap_err().code, ErrorCode::InvalidArgument);
        let QueryAnswerBody::Ids { ids } = page(db, Some(&current)).unwrap().body else { unreachable!() };
        assert_eq!(ids, ["b"]);
    }
    // Both branches now have physical replacement epoch one.
    copy.replace_with(dir.path().join("original")).unwrap();
    let replaced = backup(&copy, "replaced");
    for db in [&copy, &replaced] {
        for token in [&stale, &current] {
            assert_eq!(page(db, Some(token)).unwrap_err().code, ErrorCode::InvalidArgument);
        }
    }
}
