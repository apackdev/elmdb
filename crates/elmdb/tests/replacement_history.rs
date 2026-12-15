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

fn install_hooks(db: &Database) -> (u64, u64, impl Fn() -> (usize, usize) + use<>) {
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
    let counts = move || (rust.load(Ordering::Relaxed), host.load(Ordering::Relaxed));
    (native_id, host_id, counts)
}

#[test]
fn sibling_rename_preserves_hook_identity_across_clear_restore_and_adoption() {
    for restore in [false, true] {
        for adopt in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let live = dir.path().join("live");
            let db = Database::open(&live, Default::default()).unwrap();
            db.set_schema(&schema(&["Z"])).unwrap();
            let (_, _, counts) = install_hooks(&db);
            let sibling = Database::open(&live, Default::default()).unwrap();
            sibling.rename_type("Z", "Renamed", false).unwrap();

            // No schema read on the subscriber between rename and reset.
            let writer = if adopt { &sibling } else { &db };
            if restore {
                let source = dir.path().join("other");
                let other = Database::open(&source, Default::default()).unwrap();
                other.set_schema(&schema(&["A", "Renamed", "Z"])).unwrap();
                other.sync().unwrap();
                writer.replace_with(&source).unwrap();
            } else {
                writer.clear().unwrap();
                if adopt {
                    writer.reset().unwrap();
                }
                writer.declare_schema(&schema(&["Z"])).unwrap();
            }
            if adopt {
                let epoch = db.replaced_elsewhere().unwrap().unwrap();
                assert!(db.adopt_replacement(epoch).unwrap());
            }
            create(&db, "Renamed", "right");
            assert_eq!(counts(), (1, 1));
            create(&db, "Z", "wrong");
            assert_eq!(counts(), (1, 1));
        }
    }
}

#[test]
fn hooks_resume_after_replacement_temporarily_removes_a_type() {
    // One replacement restores Z directly. For declarations, split the
    // declaration and rename across handles in both orders, without a write.
    for handles in [None, Some((true, false)), Some((false, true)), Some((false, false))] {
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
        let (native_id, host_id, counts) = install_hooks(&db);
        create(&db, "Z", "first");
        db.replace_with(dir.path().join("absent")).unwrap();
        create(&db, "A", "reused");
        assert_eq!(counts(), (1, 1));
        if let Some((declare_here, rename_here)) = handles {
            let sibling = Database::open(dir.path().join("live"), Default::default()).unwrap();
            let declarer = if declare_here { &db } else { &sibling };
            let renamer = if rename_here { &db } else { &sibling };
            declarer.declare_schema(&schema(&["Z"])).unwrap();
            renamer.rename_type("Z", "Renamed", false).unwrap();
            sibling.declare_schema(&schema(&["Z"])).unwrap();
            create(&db, "Z", "unrelated");
            assert_eq!(counts(), (1, 1));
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
fn dormant_subscriber_observes_rename_before_the_next_restore() {
    let dir = tempfile::tempdir().unwrap();
    let live = dir.path().join("live");
    let source = dir.path().join("source");
    let db = Database::open(&live, Default::default()).unwrap();
    db.set_schema(&schema(&["Z"])).unwrap();
    let (_, _, counts) = install_hooks(&db);
    let other = Database::open(&source, Default::default()).unwrap();
    other.set_schema(&schema(&["A"])).unwrap();
    other.sync().unwrap();
    db.replace_with(&source).unwrap();
    let sibling = Database::open(&live, Default::default()).unwrap();
    sibling.declare_schema(&schema(&["Z"])).unwrap();
    sibling.rename_type("Z", "Renamed", false).unwrap();
    sibling.declare_schema(&schema(&["Z"])).unwrap();
    other.declare_schema(&schema(&["Z", "Renamed"])).unwrap();
    other.sync().unwrap();
    db.replace_with(&source).unwrap();
    create(&db, "Z", "wrong");
    assert_eq!(counts(), (0, 0));
    create(&db, "Renamed", "right");
    assert_eq!(counts(), (1, 1));
}

#[test]
fn skipped_restores_require_explicit_hook_registration() {
    let dir = tempfile::tempdir().unwrap();
    let live = dir.path().join("live");
    let source = dir.path().join("source");
    let db = Database::open(&live, Default::default()).unwrap();
    db.set_schema(&schema(&["Z"])).unwrap();
    let (rust, host, _) = install_hooks(&db);
    let sibling = Database::open(&live, Default::default()).unwrap();
    let other = Database::open(&source, Default::default()).unwrap();
    other.set_schema(&schema(&["Z"])).unwrap();
    other.sync().unwrap();
    sibling.replace_with(&source).unwrap();
    let stale = db.replaced_elsewhere().unwrap().unwrap();
    sibling.rename_type("Z", "Renamed", false).unwrap();
    sibling.replace_with(&source).unwrap();
    let epoch = db.replaced_elsewhere().unwrap().unwrap();
    assert!(!db.adopt_replacement(stale).unwrap());
    assert_eq!(db.adopt_replacement(epoch).unwrap_err().code, ErrorCode::DataReplaced);
    assert!(db.unregister_before_commit(host));
    assert_eq!(db.adopt_replacement(epoch).unwrap_err().code, ErrorCode::DataReplaced);
    assert_eq!(db.replaced_elsewhere().unwrap(), Some(epoch));
    assert!(db.unregister_before_commit(rust));
    assert!(db.adopt_replacement(epoch).unwrap());
    let (_, _, counts) = install_hooks(&db);
    create(&db, "Z", "fresh");
    assert_eq!(counts(), (1, 1));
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
