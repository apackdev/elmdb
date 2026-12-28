use super::*;

#[test]
fn batch_b_close_within_timeout_reports_error_for_writable_readonly_and_concurrent_waiters() {
    // 1. Writable DB: active op blocks drain -> `close_within` returns DurabilityFailed,
    //    concurrent waiter with shorter timeout times out cleanly, concurrent waiter without
    //    shorter timeout sees recorded DurabilityFailed, and `close_at_exit` returns Ok(()).
    {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(dir.path(), OpenOptions::default()).unwrap());
        let held_op = db.enter_op().unwrap();

        let db_closer = Arc::clone(&db);
        let closer = std::thread::spawn(move || db_closer.close_within(Some(Duration::from_millis(500))));
        while !db.lifecycle.closed.load(Ordering::SeqCst) {
            std::thread::yield_now();
        }
        // Waiter with shorter timeout fails immediately on waiter deadline (writable -> DurabilityFailed).
        let waiter_err = db.close_within(Some(Duration::from_millis(15))).unwrap_err();
        assert_eq!(waiter_err.code, ErrorCode::DurabilityFailed);
        assert!(waiter_err.message.contains("concurrent close"), "got: {}", waiter_err.message);
        // `close_at_exit` waiter timing out returns Ok(()).
        db.close_at_exit(Duration::from_millis(15)).unwrap();
        // Unbounded waiter waits for closer to finish and sees the recorded DurabilityFailed.
        let db_waiter = Arc::clone(&db);
        let waiter = std::thread::spawn(move || db_waiter.close());

        let err1 = closer.join().unwrap().unwrap_err();
        assert_eq!(err1.code, ErrorCode::DurabilityFailed);
        let err2 = waiter.join().unwrap().unwrap_err();
        assert_eq!(err2.code, ErrorCode::DurabilityFailed);
        db.close_at_exit(Duration::from_millis(10)).unwrap();
        drop(held_op);
    }

    // 1b. Concurrent waiter with generous timeout waits for a succeeding closer and returns Ok(()).
    {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(dir.path(), OpenOptions::default()).unwrap());
        let held_op = db.enter_op().unwrap();

        let db_closer = Arc::clone(&db);
        let closer = std::thread::spawn(move || db_closer.close_within(Some(Duration::from_secs(5))));
        while !db.lifecycle.closed.load(Ordering::SeqCst) {
            std::thread::yield_now();
        }
        // A timed-out waiter must leave the elected closer's sync queue alive.
        assert_eq!(db.close_within(Some(Duration::ZERO)).unwrap_err().code, ErrorCode::DurabilityFailed);
        db.close_at_exit(Duration::ZERO).unwrap();
        let db_waiter = Arc::clone(&db);
        let waiter = std::thread::spawn(move || db_waiter.close_within(Some(Duration::from_secs(5))));
        std::thread::sleep(Duration::from_millis(25));
        drop(held_op);

        closer.join().unwrap().unwrap();
        waiter.join().unwrap().unwrap();
    }

    // 2. First closer via `close_at_exit` on active-op drain timeout returns Ok(()) (does not propagate).
    {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
        let held_op = db.enter_op().unwrap();
        db.close_at_exit(Duration::from_millis(15)).unwrap();
        assert_eq!(db.close().unwrap_err().code, ErrorCode::DurabilityFailed);
        drop(held_op);
    }

    // 3. Read-only DB: active op blocks drain -> `close_within` and concurrent waiter return DatabaseLocked.
    {
        let dir = tempfile::tempdir().unwrap();
        let rw = Database::open(dir.path(), OpenOptions::default()).unwrap();
        rw.close().unwrap();

        let ro = Arc::new(Database::open(dir.path(), OpenOptions { read_only: true, ..Default::default() }).unwrap());
        let held_op = ro.enter_op().unwrap();
        let ro_closer = Arc::clone(&ro);
        let closer = std::thread::spawn(move || ro_closer.close_within(Some(Duration::from_millis(500))));
        while !ro.lifecycle.closed.load(Ordering::SeqCst) {
            std::thread::yield_now();
        }
        let ro_waiter_err = ro.close_within(Some(Duration::from_millis(15))).unwrap_err();
        assert_eq!(ro_waiter_err.code, ErrorCode::DatabaseLocked);
        assert!(ro_waiter_err.message.contains("concurrent close"), "got: {}", ro_waiter_err.message);
        let err = closer.join().unwrap().unwrap_err();
        assert_eq!(err.code, ErrorCode::DatabaseLocked);
        assert_eq!(ro.close().unwrap_err().code, ErrorCode::DatabaseLocked);
        drop(held_op);
    }

    // 4. Clean drain on writable DB succeeds and second `close()` is idempotent Ok(()).
    {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
        db.close().unwrap();
        db.close().unwrap();
    }
}

#[test]
fn batch_b_fs_publish_guards_self_descendant_and_atomic_file_no_overwrite() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src_db");
    let sibling = dir.path().join("sibling_backup");
    fs::create_dir_all(&src).unwrap();
    fs::create_dir_all(&sibling).unwrap();

    // Self, descendant, lexical `..` into self, and ancestor rejected; sibling on same filesystem allowed.
    assert_eq!(
        crate::fs_publish::ensure_not_self_or_descendant(&src, &src).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        crate::fs_publish::ensure_not_self_or_descendant(&src, &src.join("nested/sub")).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        crate::fs_publish::ensure_not_self_or_descendant(&src, &src.join("missing/../sub")).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    // `..` starting OUTSIDE `src` and resolving INTO `src` (kills `normalize_absolute`/`ParentDir` mutants on Linux).
    assert_eq!(
        crate::fs_publish::ensure_not_self_or_descendant(&src, &dir.path().join("missing/../src_db")).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        crate::fs_publish::ensure_not_self_or_descendant(&src, &dir.path().join("missing/../src_db/child"))
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        crate::fs_publish::ensure_not_self_or_descendant(&src, dir.path()).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    crate::fs_publish::ensure_not_self_or_descendant(&src, &sibling).unwrap();
    crate::fs_publish::ensure_not_self_or_descendant(&src, &dir.path().join("nonexistent_sibling")).unwrap();

    // `atomic_publish_file_no_overwrite` publishes into new path and refuses to overwrite existing file.
    let staged = |path: &Path| tempfile::TempPath::try_from_path(path).unwrap();
    let tmp1 = dir.path().join(".tmp1");
    let target = dir.path().join("out.json");
    fs::write(&tmp1, b"first").unwrap();
    crate::fs_publish::atomic_publish_file_no_overwrite(staged(&tmp1), &target).unwrap();
    assert!(!tmp1.exists());
    assert_eq!(fs::read(&target).unwrap(), b"first");

    let tmp2 = dir.path().join(".tmp2");
    fs::write(&tmp2, b"second").unwrap();
    let err = crate::fs_publish::atomic_publish_file_no_overwrite(staged(&tmp2), &target).unwrap_err();
    assert_eq!(err.code, ErrorCode::AlreadyExists);
    assert_eq!(fs::read(&target).unwrap(), b"first", "existing target file must remain intact");
    assert!(!tmp2.exists(), "publication failure must release staging");

    // Non-AlreadyExists errors map to Io (missing source file / missing target parent / regular file on Windows).
    assert_eq!(
        crate::fs_publish::atomic_publish_file_no_overwrite(
            staged(&dir.path().join("no_such_tmp")),
            &dir.path().join("x")
        )
        .unwrap_err()
        .code,
        ErrorCode::Io
    );
    let stage_io = dir.path().join("stage_io");
    fs::create_dir_all(&stage_io).unwrap();
    assert_eq!(
        crate::fs_publish::atomic_publish_dir_new(&stage_io, &dir.path().join("no_such_parent/child"))
            .unwrap_err()
            .code,
        ErrorCode::Io
    );
    let reg_file = dir.path().join("regular_file.txt");
    fs::write(&reg_file, b"file").unwrap();
    let reg_err = crate::fs_publish::atomic_publish_dir_new(&stage_io, &reg_file).unwrap_err();
    #[cfg(unix)]
    assert_eq!(reg_err.code, ErrorCode::AlreadyExists);
    #[cfg(not(unix))]
    assert_eq!(reg_err.code, ErrorCode::Io);

    // `atomic_publish_dir_new` directly rejects non-empty target dir with AlreadyExists.
    let non_empty = dir.path().join("non_empty_dir");
    fs::create_dir_all(&non_empty).unwrap();
    fs::write(non_empty.join("f.txt"), b"x").unwrap();
    let stage_ne = dir.path().join("stage_ne");
    fs::create_dir_all(&stage_ne).unwrap();
    assert_eq!(
        crate::fs_publish::atomic_publish_dir_new(&stage_ne, &non_empty).unwrap_err().code,
        ErrorCode::AlreadyExists
    );

    // A replacement accepts new or empty targets, and rejects unrelated data.
    let replace = |target: &Path| -> Result<()> {
        let run = crate::fs_publish::PublishRun::acquire(target)?;
        fs::create_dir(run.staging()).unwrap();
        fs::write(run.staging().join("ok.txt"), b"ok").unwrap();
        run.publish(BackupInto::Backups)
    };
    let fresh_target = dir.path().join("fresh_replace_target");
    replace(&fresh_target).unwrap();
    assert!(fresh_target.exists());

    let empty_replace_target = dir.path().join("empty_replace_target");
    fs::create_dir_all(&empty_replace_target).unwrap();
    replace(&empty_replace_target).unwrap();
    assert_eq!(fs::read(empty_replace_target.join("ok.txt")).unwrap(), b"ok");

    assert_eq!(replace(&non_empty).unwrap_err().code, ErrorCode::AlreadyExists);

    #[cfg(unix)]
    {
        let link_target = dir.path().join("symlink_backup");
        std::os::unix::fs::symlink(&fresh_target, &link_target).unwrap();
        assert_eq!(replace(&link_target).unwrap_err().code, ErrorCode::InvalidArgument);
        // Item 1.6 + P2-1: `atomic_publish_dir_new` & `atomic_publish_dir_replace` ALSO reject symlink
        // targets WITH OR WITHOUT trailing path separators without removing or following the symlink!
        let link_with_slash = PathBuf::from(format!("{}/", link_target.display()));
        assert_eq!(
            crate::fs_publish::atomic_publish_dir_new(&stage_io, &link_target).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(
            crate::fs_publish::atomic_publish_dir_new(&stage_io, &link_with_slash).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(replace(&link_with_slash).unwrap_err().code, ErrorCode::InvalidArgument);
        assert_eq!(
            crate::fs_publish::atomic_publish_dir_new(&stage_io, &dir.path().join(".")).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(
            crate::fs_publish::atomic_publish_dir_new(&stage_io, Path::new("")).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(
            crate::fs_publish::atomic_publish_dir_new(&stage_io, Path::new(".")).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        // Non-NotFound error (`ENOTDIR` traversing through a regular file) maps to `ErrorCode::Io`!
        assert_eq!(
            crate::fs_publish::atomic_publish_dir_new(&stage_io, &reg_file.join("child")).unwrap_err().code,
            ErrorCode::Io
        );
        assert_eq!(
            crate::fs_publish::ensure_not_self_or_descendant(&src, &reg_file.join("child")).unwrap_err().code,
            ErrorCode::Io
        );
        assert!(
            fs::symlink_metadata(&link_target).unwrap().file_type().is_symlink(),
            "symlink target must remain intact after failed atomic_publish_dir_new"
        );

        // Item 1.5: Symlink into `src/sub` + `../nonexistent_leaf` MUST be caught BEFORE lexical `..`!
        let src_sub = src.join("sub");
        fs::create_dir_all(&src_sub).unwrap();
        let sym_into_src = dir.path().join("sym_to_src_sub");
        std::os::unix::fs::symlink(&src_sub, &sym_into_src).unwrap();
        assert_eq!(
            crate::fs_publish::ensure_not_self_or_descendant(&src, &sym_into_src.join("../new_leaf")).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(
            crate::fs_publish::ensure_not_self_or_descendant(&src, &sym_into_src.join("..")).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        // Dangling symlink pointing into `src` must also be rejected fail-closed!
        let dangling = dir.path().join("dangling_into_src");
        std::os::unix::fs::symlink(src.join("nonexistent_child"), &dangling).unwrap();
        assert_eq!(
            crate::fs_publish::ensure_not_self_or_descendant(&src, &dangling).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        // Symlink to a valid sibling + `../other_nonexistent` is ALLOWED.
        let sib_sub = sibling.join("nested");
        fs::create_dir_all(&sib_sub).unwrap();
        let sym_sib = dir.path().join("sym_sib");
        std::os::unix::fs::symlink(&sib_sub, &sym_sib).unwrap();
        crate::fs_publish::ensure_not_self_or_descendant(&src, &sym_sib.join("../ok_leaf")).unwrap();
    }

    // `parent_dir` returns `.` for bare filenames and real parent for nested paths.
    assert_eq!(crate::fs_publish::parent_dir(Path::new("dump.json")), Path::new("."));
    assert_eq!(crate::fs_publish::parent_dir(&target), dir.path());

    // Phase 0B: `ensure_paths_disjoint` + `dump`/`load`/`backup` guards.
    let dump_file = dir.path().join("export.json");
    fs::write(&dump_file, b"{}").unwrap();
    assert_eq!(
        crate::fs_publish::ensure_paths_disjoint(&dump_file, &dump_file).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        crate::fs_publish::ensure_paths_disjoint(&dump_file, dir.path()).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    crate::fs_publish::ensure_paths_disjoint(&dump_file, &dir.path().join("other_dir")).unwrap();

    // Publication failure before the move must leave no partially copied file.
    let staged_file = dir.path().join("staged.tmp");
    fs::write(&staged_file, b"payload").unwrap();
    let absent = dir.path().join("absent/out.json");
    assert_eq!(
        crate::fs_publish::atomic_publish_file_no_overwrite(staged(&staged_file), &absent).unwrap_err().code,
        ErrorCode::Io
    );
    assert!(!absent.exists());
    assert!(!staged_file.exists());

    // Successful replacement retires the previous generation and its private run directory.
    let live_dir = dir.path().join("live_db_0b");
    let live_db = Database::open(&live_dir, OpenOptions::default()).unwrap();
    let bak_dir = dir.path().join("bak_replace_0b");
    live_db.backup_into(&bak_dir, BackupInto::New).unwrap();
    live_db.backup_into(&bak_dir, BackupInto::Backups).unwrap();
    let stray_old = fs::read_dir(dir.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .any(|e| e.file_name().to_string_lossy().starts_with(".elmdb-run-"));
    assert!(!stray_old, "replacement must remove its run directory");

    // `dump` refuses self/descendant target; `load` refuses overlapping or non-dir target; `backup_into` refuses regular file without leaking staging dir.
    assert_eq!(crate::dump::dump(&live_db, live_dir.join("inside.json")).unwrap_err().code, ErrorCode::InvalidArgument);
    let good_dump = dir.path().join("good_0b.json");
    crate::dump::dump(&live_db, &good_dump).unwrap();
    assert_eq!(crate::dump::load(&good_dump, dir.path()).unwrap_err().code, ErrorCode::InvalidArgument);
    let file_as_backup = dir.path().join("regular_file_target");
    fs::write(&file_as_backup, b"not a dir").unwrap();
    assert_eq!(crate::dump::load(&good_dump, &file_as_backup).unwrap_err().code, ErrorCode::AlreadyExists);
    assert_eq!(live_db.backup_into(&file_as_backup, BackupInto::New).unwrap_err().code, ErrorCode::AlreadyExists);
    let stray_tmp = fs::read_dir(dir.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .any(|e| e.file_name().to_string_lossy().starts_with(".elmdb-run-"));
    assert!(!stray_tmp, "backup must validate the target before creating a run");
    live_db.close().unwrap();
}

#[test]
fn pr268_batch1_transact_map_full_grows_for_retry_and_cross_db_nested_locks_and_backup_unacked() {
    use std::collections::BTreeMap;

    use elmdb_wire::{CanonicalValue, WireOp};

    use crate::protocol::{FieldDefinition, FieldSpec, Schema, TypeDefinition};

    // 1. Item 1.4: `transact_scoped()` with far more data than the new file holds commits at the first try, and
    //    its closure runs once.
    let dir1 = tempfile::tempdir().unwrap();
    let db1 = Database::open(dir1.path(), OpenOptions::default()).unwrap();
    let mut fields_def = BTreeMap::new();
    fields_def.insert("body".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    let mut types = BTreeMap::new();
    types.insert(
        "doc".into(),
        TypeDefinition {
            fields: fields_def,
            indexes: BTreeMap::new(),
            additional_fields: false,
            short_code: None,
            change_order: false,
            declared_by: None,
        },
    );
    let schema = Schema { dollar_schema: None, types, relations: BTreeMap::new() };
    db1.set_schema(&schema).unwrap();

    let _initial_map = db1.stats().unwrap().map_size_bytes;
    // Generate genuinely incompressible ASCII payloads (8 * 32 KiB = 256 KiB) so zstd blob compression
    // cannot shrink them and the data file has to grow.
    let payloads: Vec<String> = (0..8u64)
        .map(|i| {
            let mut s = String::with_capacity(32 * 1024);
            let mut x = 0x9E37_79B9_7F4A_7C15u64 ^ (i.wrapping_add(1).wrapping_mul(0xBF58_476D_1CE4_E5B9));
            for _ in 0..(32 * 1024) {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                s.push((b'!' + (x % 93) as u8) as char);
            }
            s
        })
        .collect();
    let mut calls = 0usize;
    db1.transact_scoped(TransactOptions::default(), || {
        calls += 1;
        for (i, payload) in payloads.iter().enumerate() {
            db1.execute_batch(&[WireOp::Create {
                type_name: "doc".into(),
                external_id: Some(format!("doc_{i}")),
                fields: vec![("body".into(), CanonicalValue::String(payload.clone()))],
            }])?;
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(calls, 1, "a batch of any size commits at the first try");
    assert!(db1.get_row("doc_7").unwrap().is_some());

    // 2. Item 1.8: Cross-DB nested read inside `db1.transact_scoped()` works in debug builds without lock-tracker panic!
    let dir2 = tempfile::tempdir().unwrap();
    let db2 = Database::open(dir2.path(), OpenOptions::default()).unwrap();
    db2.set_schema(&schema).unwrap();
    db2.execute_batch(&[WireOp::Create {
        type_name: "doc".into(),
        external_id: Some("other".into()),
        fields: vec![("body".into(), CanonicalValue::String("from_db2".into()))],
    }])
    .unwrap();

    let read_body = db1
        .transact_scoped(TransactOptions::default(), || {
            // Standalone feed reads have to wait on the actor even for its
            // owner. Direct row reads can safely use the owner reader.
            let err = db2.changed_since(&["doc"], &ChangedPosition::at(Seq::NONE), 1).unwrap_err();
            assert_eq!(err.code, ErrorCode::InvalidArgument);
            let fetched = db2.get_row("other")?.expect("db2 row visible inside db1.transact_scoped()");
            let text = match fetched.fields.get("body") {
                Some(CanonicalValue::String(s)) => s.clone(),
                other => panic!("unexpected value: {other:?}"),
            };
            db1.execute_batch(&[WireOp::Create {
                type_name: "doc".into(),
                external_id: Some("copied".into()),
                fields: vec![("body".into(), CanonicalValue::String(text.clone()))],
            }])?;
            Ok(text)
        })
        .unwrap();
    assert_eq!(read_body, "from_db2");
    assert!(db1.get_row("copied").unwrap().is_some());

    // 3. Corrupting `data` header fails closed with `Corrupted`.
    let dir3 = tempfile::tempdir().unwrap();
    {
        let db3 = Database::open(dir3.path(), OpenOptions::default()).unwrap();
        db3.set_schema(&schema).unwrap();
        db3.flush().unwrap();
        db3.close().unwrap();
    }
    let data_path = dir3.path().join("data");
    let mut data_bytes = fs::read(&data_path).unwrap();
    data_bytes[32] ^= 0xff;
    fs::write(&data_path, &data_bytes).unwrap();
    let err = Database::open(dir3.path(), OpenOptions::default())
        .err()
        .expect("corrupted hardwood data header must fail closed");
    assert_eq!(err.code, ErrorCode::Corrupted);
}

#[test]
fn nested_transact_panic_aborts_savepoint_and_restores_outer_txn() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let schema: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Task": {
                "fields": { "title": { "type": "string", "optional": true } }
            }
        }
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();

    db.transact_scoped(TransactOptions::default(), || {
        assert!(db.in_unit());
        db.execute_batch(&[WireOp::Create {
            type_name: "Task".into(),
            external_id: Some("outer".into()),
            fields: vec![("title".into(), CanonicalValue::String("keep".into()))],
        }])?;
        let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = db.transact_scoped(TransactOptions::default(), || -> Result<()> {
                db.execute_batch(&[WireOp::Create {
                    type_name: "Task".into(),
                    external_id: Some("inner".into()),
                    fields: vec![("title".into(), CanonicalValue::String("abort".into()))],
                }])?;
                panic!("inner savepoint panic");
            });
        }));
        assert!(caught.is_err());
        // Outer transaction must still commit cleanly after NestedGuard::drop aborted the inner savepoint.
        Ok(())
    })
    .unwrap();

    assert!(db.get_row("outer").unwrap().is_some());
    assert!(db.get_row("inner").unwrap().is_none(), "panicking nested transact must roll back its savepoint");
}

#[test]
fn visit_primary_streams_entities_and_relations_and_enforces_contracts() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let schema: Schema = serde_json::from_value(serde_json::json!({
        "types": { "Doc": { "fields": { "title": { "type": "string" } } } },
        "relations": { "refs": { "cardinality": "manyToMany" } }
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();
    db.execute_batch(&[
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d1".into()),
            fields: vec![("title".into(), CanonicalValue::String("one".into()))],
        },
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d2".into()),
            fields: vec![("title".into(), CanonicalValue::String("two".into()))],
        },
        WireOp::Link {
            source: EntityTarget::ExternalId("d1".into()),
            rel_kind: "refs".into(),
            target: EntityTarget::ExternalId("d2".into()),
            weight: None,
            info: Some(CanonicalValue::String("payload".into())),
        },
    ])
    .unwrap();

    let mut entities = 0usize;
    let mut relations = 0usize;
    db.visit_primary(|rec| {
        match rec {
            PrimaryRecord::Entity(r) => {
                assert!(r.id == "d1" || r.id == "d2");
                entities += 1;
            }
            PrimaryRecord::Relation(e) => {
                assert_eq!(e.kind_name, "refs");
                relations += 1;
            }
        }
        Ok(())
    })
    .unwrap();
    assert_eq!((entities, relations), (2, 1));

    // Propagates callback error immediately from both Entity and Relation callbacks.
    let err = db
        .visit_primary(|_| Err(ElmdbError::new(ErrorCode::Cancelled, "stop entity")))
        .expect_err("entity callback error must abort visit_primary");
    assert_eq!(err.code, ErrorCode::Cancelled);

    let rel_err = db
        .visit_primary(|rec| match rec {
            PrimaryRecord::Entity(_) => Ok(()),
            PrimaryRecord::Relation(_) => Err(ElmdbError::new(ErrorCode::Cancelled, "stop relation")),
        })
        .expect_err("relation callback error must abort visit_primary");
    assert_eq!(rel_err.code, ErrorCode::Cancelled);

    // Forbidden inside an active transact_scoped.
    let in_txn = db.transact_scoped(TransactOptions::default(), || db.visit_primary(|_| Ok(())));
    assert!(in_txn.is_err());

    // Forbidden after close().
    db.close().unwrap();
    assert_eq!(db.visit_primary(|_| Ok(())).unwrap_err().code, ErrorCode::Closed);
}

#[test]
fn open_read_only_propagates_flag_to_lmdb_store_and_get_field_works_in_and_out_of_txn() {
    use elmdb_storage::KvStore;

    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let schema: Schema = serde_json::from_value(serde_json::json!({
        "$schema": "https://elmdb.dev/schema/1.json",
        "types": {
            "Doc": {
                "fields": { "title": { "type": "string" } }
            }
        }
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();
    db.execute_batch(&[WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some("d1".into()),
        fields: vec![("title".into(), CanonicalValue::String("v1".into()))],
    }])
    .unwrap();
    assert_eq!(db.get_field("d1", "title").unwrap(), Some(CanonicalValue::String("v1".into())));
    assert_eq!(db.get_field("d1", "nonexistent").unwrap(), None);
    assert_eq!(db.get_field("missing", "title").unwrap(), None);

    // RYOW inside an active transaction sees uncommitted writes via `get_field`.
    db.transact_scoped(TransactOptions::default(), || {
        db.execute_batch(&[WireOp::Patch {
            target: EntityTarget::ExternalId("d1".into()),
            fields: vec![("title".into(), CanonicalValue::String("v2".into()))],
        }])?;
        assert_eq!(db.get_field("d1", "title")?, Some(CanonicalValue::String("v2".into())));
        Ok(())
    })
    .unwrap();
    assert_eq!(db.get_field("d1", "title").unwrap(), Some(CanonicalValue::String("v2".into())));
    db.flush().unwrap();
    db.close().unwrap();

    // Opening read-only must propagate `read_only: true` all the way to `LmdbStore`, not just `Database`.
    let ro = Database::open(dir.path(), OpenOptions { read_only: true, ..Default::default() }).unwrap();
    assert_eq!(ro.get_field("d1", "title").unwrap(), Some(CanonicalValue::String("v2".into())));
    {
        let eng = ro.enter_op().unwrap();
        let store = eng.store();
        assert!(
            store.begin_write().is_err(),
            "HardwoodKvStore opened with read_only: true must reject write transactions"
        );
    }
    ro.close().unwrap();
    assert_eq!(ro.get_field("d1", "title").unwrap_err().code, ErrorCode::Closed);
}

#[test]
fn read_only_open_propagates_and_backup_preserves_sibling_directories() {
    use elmdb_storage::KvStore;
    let dir = tempfile::tempdir().unwrap();
    let schema: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Note": {
                "fields": { "title": { "type": "string" } },
                "indexes": {}
            }
        },
        "relations": {}
    }))
    .unwrap();

    {
        let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
        db.set_schema(&schema).unwrap();
        db.execute_batch(&[WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("n1".into()),
            fields: vec![("title".into(), CanonicalValue::String("hello".into()))],
        }])
        .unwrap();
        db.close().unwrap();
    }

    // The underlying read-only handle must refuse writes.
    let ro_db = Database::open(dir.path(), OpenOptions { read_only: true, ..OpenOptions::default() }).unwrap();
    assert!(ro_db.get_row("n1").unwrap().is_some());
    {
        let eng = ro_db.enter_op().unwrap();
        let store = eng.store();
        assert!(
            store.begin_write().is_err(),
            "HardwoodKvStore opened with read_only: true must reject write transactions"
        );
    }
    ro_db.close().unwrap();

    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let parent = tempfile::tempdir().unwrap();
    let weekly = parent.path().join(".elmdb-backup-tmp-weekly");
    db.backup_into(&weekly, BackupInto::New).unwrap();
    let latest = parent.path().join("latest");
    let unrelated = [".elmdb-backup-tmp-999-1", ".elmdb-backup-old-999-1", ".elmdb-run-999-1", "other"];
    for name in unrelated {
        let path = parent.path().join(name);
        fs::create_dir(&path).unwrap();
        fs::write(path.join("keep"), b"unrelated").unwrap();
    }
    fs::write(parent.path().join(".elmdb-run-999-1.lock"), b"").unwrap();
    fs::write(parent.path().join(".elmdb-backup-old-999-1.target"), b"latest").unwrap();
    db.backup_into(&latest, BackupInto::New).unwrap();
    db.backup_into(&latest, BackupInto::Backups).unwrap();
    for backup in [weekly, latest] {
        let copy = Database::open(&backup, OpenOptions { read_only: true, ..Default::default() }).unwrap();
        assert!(copy.get_row("n1").unwrap().is_some());
        copy.close().unwrap();
    }
    for name in unrelated {
        assert_eq!(fs::read(parent.path().join(name).join("keep")).unwrap(), b"unrelated");
    }
    assert_eq!(
        db.backup_into(parent.path().join(".elmdb-run-reserved"), BackupInto::New).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    db.close().unwrap();
}

#[test]
fn adaptive_vec_drain_batch_scales_only_above_backpressure_threshold() {
    assert_eq!(adaptive_vec_drain_batch(0, 512), DEFAULT_DRAIN_BATCH);
    assert_eq!(adaptive_vec_drain_batch(PENDING_BACKPRESSURE_THRESHOLD, 512), DEFAULT_DRAIN_BATCH);
    assert_eq!(adaptive_vec_drain_batch(PENDING_BACKPRESSURE_THRESHOLD + 1, 512), 256);
    assert_eq!(adaptive_vec_drain_batch(PENDING_BACKPRESSURE_THRESHOLD + 1, 100), 100);
    assert_eq!(adaptive_vec_drain_batch(PENDING_BACKPRESSURE_THRESHOLD + 1, 10), DEFAULT_DRAIN_BATCH);
}

#[test]
fn stack3_is_stale_index_race_checks_code_and_epoch() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let eng = db.enter_op().unwrap();
    let epoch0 = eng.schema().epoch;
    let unk = ElmdbError::new(ErrorCode::UnknownIndex, "gone");
    let io = ElmdbError::new(ErrorCode::Io, "io");
    assert!(!is_stale_index_race(&eng, epoch0, &unk), "same epoch must NOT swallow UnknownIndex");
    assert!(is_stale_index_race(&eng, epoch0 + 1, &unk), "differing epoch with UnknownIndex is stale race");
    assert!(!is_stale_index_race(&eng, epoch0 + 1, &io), "non-UnknownIndex must NOT be swallowed");
    assert_eq!(ignore_stale_index_race(&eng, epoch0, Ok(7u32)).unwrap(), Some(7u32));
    assert_eq!(ignore_stale_index_race::<u32>(&eng, epoch0 + 1, Err(unk.clone())).unwrap(), None);
    assert_eq!(ignore_stale_index_race::<u32>(&eng, epoch0, Err(unk)).unwrap_err().code, ErrorCode::UnknownIndex);
    assert_eq!(ignore_stale_index_race::<u32>(&eng, epoch0 + 1, Err(io)).unwrap_err().code, ErrorCode::Io);
    drop(eng);
    db.close().unwrap();
}

#[test]
fn stack4_observe_watch_clock_boundaries_and_vector_drain_compact() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let base = 10_000_000u64;
    db.observe_watch_clock(base);
    assert_eq!(db.watch_clock_ms(), base);
    db.observe_watch_clock(base - MAX_BACKWARD_CLOCK_STEP_MS);
    assert_eq!(db.watch_clock_ms(), base, "exact MAX_BACKWARD_CLOCK_STEP_MS must stay monotonic");
    db.observe_watch_clock(base - MAX_BACKWARD_CLOCK_STEP_MS - 1);
    assert_eq!(
        db.watch_clock_ms(),
        base - MAX_BACKWARD_CLOCK_STEP_MS - 1,
        "beyond MAX_BACKWARD_CLOCK_STEP_MS must re-anchor"
    );
    db.observe_watch_clock(u64::MAX);
    assert_eq!(db.watch_clock_ms(), elmdb_invalidation::MAX_WATCH_NOW_MS);
    db.close().unwrap();

    // `drain_vector_pending` + `compact_vector_index` exercise unknown-index rejection,
    // pending drain without auto-compaction, and explicit shadow-slot compaction!
    let vdir = tempfile::tempdir().unwrap();
    let vdb = Database::open(vdir.path(), OpenOptions::default()).unwrap();
    let vschema: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "V": {
                "fields": { "t": { "type": "string" } },
                "indexes": {
                    "val_t": { "kind": "value", "fields": ["t"] },
                    "emb": { "kind": "vector", "fields": ["t"], "dims": 4, "quantization": "sq8" }
                }
            }
        },
        "relations": {}
    }))
    .unwrap();
    vdb.set_schema(&vschema).unwrap();
    assert_eq!(vdb.drain_vector_pending("missing", 8).unwrap_err().code, ErrorCode::UnknownIndex);
    assert_eq!(vdb.drain_vector_pending("val_t", 8).unwrap_err().code, ErrorCode::UnknownIndex);
    assert_eq!(vdb.compact_vector_index("missing").unwrap_err().code, ErrorCode::UnknownIndex);
    assert_eq!(vdb.compact_vector_index("val_t").unwrap_err().code, ErrorCode::UnknownIndex);
    vdb.execute_batch(&[
        WireOp::Create {
            type_name: "V".into(),
            external_id: Some("v1".into()),
            fields: vec![("t".into(), CanonicalValue::String("a".into()))],
        },
        WireOp::Create {
            type_name: "V".into(),
            external_id: Some("v2".into()),
            fields: vec![("t".into(), CanonicalValue::String("b".into()))],
        },
    ])
    .unwrap();
    vdb.set_embeddings("emb", "v1", &[vec![1.0, 0.0, 0.0, 0.0]]).unwrap();
    vdb.set_embeddings("emb", "v2", &[vec![0.0, 1.0, 0.0, 0.0]]).unwrap();
    assert_eq!(vdb.drain_vector_pending("emb", 1).unwrap(), 1);
    assert_eq!(vdb.drain_vector_pending("emb", 10).unwrap(), 1);
    assert_eq!(vdb.drain_vector_pending("emb", 10).unwrap(), 0);
    // Destroy v1 to leave a tombstone, drain without compact, then compact explicitly.
    vdb.execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId("v1".into()) }]).unwrap();
    let _ = vdb.drain_vector_pending("emb", 10).unwrap();
    vdb.compact_vector_index("emb").unwrap();
    let st = vdb.index_status().unwrap().into_iter().find(|s| s.name == "emb").unwrap();
    assert_eq!(st.tombstone_ratio, Some(0.0));
    vdb.close().unwrap();
}

#[test]
fn drive_background_work_honors_rank_push_budget() {
    assert_eq!(rank_drain_budget(0), 1);
    assert_eq!(rank_drain_budget(1), 1);
    assert_eq!(rank_drain_budget(64), 64);
    assert_eq!(rank_drain_budget(10_000), 10_000);
    assert_eq!(rank_drain_budget(usize::MAX), rank::FLUSH_PUSH_BUDGET);

    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let schema: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Doc": {
                "fields": { "name": { "type": "string" } },
                "indexes": { "r": { "kind": "rank", "relations": ["refs"], "weighted": false } }
            }
        },
        "relations": {
            "refs": { "cardinality": "manyToMany" }
        }
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();

    // Create 8 nodes in a ring so all 8 are initially dirty; `drive_background_work(1)` must
    // execute at most 1 push per call (requiring > 4 calls to converge, not converging in 1 call).
    let mut ops = Vec::new();
    for i in 0..8 {
        ops.push(WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some(format!("d{i}")),
            fields: vec![("name".into(), CanonicalValue::String(format!("d{i}")))],
        });
    }
    for i in 0..8 {
        ops.push(WireOp::Link {
            source: EntityTarget::ExternalId(format!("d{i}")),
            rel_kind: "refs".into(),
            target: EntityTarget::ExternalId(format!("d{}", (i + 1) % 8)),
            weight: None,
            info: None,
        });
    }
    db.execute_batch(&ops).unwrap();

    for step in 0..4 {
        assert!(
            db.drive_background_work(1).unwrap(),
            "drive_background_work(1) converged too early on step {step}; push budget floor was raised"
        );
    }
    // Now drain to convergence with a normal budget (64).
    let mut ticks = 0;
    while db.drive_background_work(64).unwrap() {
        ticks += 1;
        assert!(ticks < 64, "rank index failed to converge within 64 ticks");
    }
    assert!(ticks > 0);
    assert!(!db.drive_background_work(64).unwrap());
    db.close().unwrap();
}

#[cfg(not(loom))]
#[test]
fn hardwood_feed_cursors_elsewhere_replace_and_close_at_exit_contract() {
    use elmdb_hardwood::{CursorPassTarget, CursorPositionTarget, Seq};

    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let schema_json = serde_json::json!({
        "types": {
            "Doc": {
                "fields": { "title": { "type": "string" } },
                "indexes": { "by_title": { "kind": "value", "fields": ["title"] } }
            }
        },
        "relations": {
            "refs": {}
        }
    });
    let schema: Schema = serde_json::from_value(schema_json).unwrap();
    db.set_schema(&schema).unwrap();

    // 1. Feed entries across create, update, link/unlink (living endpoint), and destroy (destroyed endpoint skipped).
    let committed = db
        .execute_batch(&[
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d1".into()),
                fields: vec![("title".into(), CanonicalValue::String("one".into()))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d2".into()),
                fields: vec![("title".into(), CanonicalValue::String("two".into()))],
            },
        ])
        .unwrap()
        .commit_seq
        .unwrap();
    let c1 = db.changed_since(&["Doc"], &ChangedPosition::at(Seq::NONE), 64).unwrap();
    assert_eq!(c1.ids, vec!["d1", "d2"]);
    assert!(c1.destroyed.is_empty());
    assert!(c1.done);

    // Link d1 -> d2 touches both living endpoints; destroy d2 + unlink records d2 destroyed and d1 living.
    db.execute_batch(&[WireOp::Link {
        source: EntityTarget::ExternalId("d1".into()),
        rel_kind: "refs".into(),
        target: EntityTarget::ExternalId("d2".into()),
        weight: None,
        info: None,
    }])
    .unwrap();
    let c2 = db.changed_since(&["Doc"], &c1.next, 64).unwrap();
    assert_eq!(c2.ids, vec!["d1", "d2"]);

    db.execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId("d2".into()) }]).unwrap();
    let c3 = db.changed_since(&["Doc"], &c2.next, 64).unwrap();
    assert_eq!(c3.ids, vec!["d1"]);
    assert_eq!(c3.destroyed, vec!["d2"]);

    // 2. Durability queries + wait_durable_async settle.
    assert_eq!(db.durable(committed).unwrap(), Durability::NotYet);
    let (tx_d, rx_d) = std::sync::mpsc::channel();
    db.wait_durable_async(
        committed,
        Box::new(move |res| {
            let _ = tx_d.send(res);
        }),
    );
    assert!(matches!(
        rx_d.recv().unwrap().unwrap(),
        elmdb_hardwood::WaitDurableOutcome::Durable { durable_seq }
            if elmdb_hardwood::seq_to_u64(durable_seq) >= committed
    ));
    assert_eq!(db.durable(committed).unwrap(), Durability::Durable);

    // 3. Cursors: read_cursor, advance_cursor (error outside txn, RYOW inside txn, prune), reset_cursor (in-txn & standalone).
    assert!(db.read_cursor("idx").unwrap().is_none());
    assert!(!db.reset_cursor("idx").unwrap());
    let spec = CursorAdvanceSpec {
        position: CursorPositionTarget::Concrete(c3.next.clone()),
        pass: CursorPassTarget::None,
        version: 1,
    };
    assert_eq!(db.advance_cursor("idx", None, &spec).unwrap_err().code, ErrorCode::InvalidArgument);

    db.transact_scoped(TransactOptions::default(), || {
        // Inside txn: changed_since bounded at read_seq, read_cursor RYOW, advance_cursor + reset_cursor.
        let in_tx_changes = db.changed_since(&["Doc"], &ChangedPosition::at(Seq::NONE), 64)?;
        assert!(in_tx_changes.ids.contains(&"d1".to_owned()));
        let cur = db.advance_cursor("idx", None, &spec)?;
        assert_eq!(cur.version, 1);
        assert_eq!(db.read_cursor("idx")?.unwrap().rev, cur.rev);
        assert!(!db.reset_cursor("missing_cursor")?);
        Ok(())
    })
    .unwrap();
    assert!(db.read_cursor("idx").unwrap().is_some());

    db.transact_scoped(TransactOptions::default(), || {
        assert!(db.reset_cursor("idx")?);
        assert!(db.read_cursor("idx")?.is_none());
        Ok(())
    })
    .unwrap();
    assert!(db.read_cursor("idx").unwrap().is_none());

    db.transact_scoped(TransactOptions::default(), || {
        db.advance_cursor("idx2", None, &spec)?;
        Ok(())
    })
    .unwrap();
    assert!(db.reset_cursor("idx2").unwrap());
    assert!(!db.reset_cursor("idx2").unwrap());

    // 4. External change listener + changed_elsewhere + replace_with / clear / reset / replaced_elsewhere / adopt_replacement.
    let db2 = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let hits = Arc::new(StdAtomicU64::new(0));
    let hits_cb = Arc::clone(&hits);
    let listener_id = db2
        .on_found_elsewhere(Arc::new(move |_| {
            hits_cb.fetch_add(1, Ordering::SeqCst);
        }))
        .unwrap();
    assert!(!db2.changed_elsewhere().unwrap());
    db.execute_batch(&[WireOp::Patch {
        target: EntityTarget::ExternalId("d1".into()),
        fields: vec![("title".into(), CanonicalValue::String("updated".into()))],
    }])
    .unwrap();
    assert!(db2.changed_elsewhere().unwrap());
    assert!(!db2.changed_elsewhere().unwrap());
    assert!(db2.off_found_elsewhere(listener_id));
    assert!(!db2.off_found_elsewhere(listener_id));

    assert_eq!(db2.replaced_elsewhere().unwrap(), None);
    db.reset().unwrap();
    let epoch = db2.replaced_elsewhere().unwrap().expect("reset bumps replacement epoch");
    assert!(!db2.adopt_replacement(epoch + 99).unwrap());
    assert!(db2.adopt_replacement(epoch).unwrap());
    assert_eq!(db2.replaced_elsewhere().unwrap(), None);

    let src_dir = tempfile::tempdir().unwrap();
    let src_db = Database::open(src_dir.path(), OpenOptions::default()).unwrap();
    src_db.set_schema(&schema).unwrap();
    src_db
        .execute_batch(&[WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("from_src".into()),
            fields: vec![("title".into(), CanonicalValue::String("src".into()))],
        }])
        .unwrap();
    src_db.close().unwrap();
    db.replace_with(src_dir.path()).unwrap();
    assert!(db.get_row("from_src").unwrap().is_some());
    // Multi-chunk value index rebuild (exact 512 entities = 2 chunks of 256) verifies
    // `swap_index_slot_chunked` executes via the chunked path (1 reserve + 2 chunks = 3 commits,
    // not the 7-commit contended fallback or 4-commit off-by-one `>=` loop) and leaves `check()` clean.
    let bulk: Vec<WireOp> = (0..511)
        .map(|i| WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some(format!("bulk-{i:03}")),
            fields: vec![("title".into(), CanonicalValue::String(format!("t-{i:03}")))],
        })
        .collect();
    db.execute_batch(&bulk).unwrap();
    let seq_before_rebuild = elmdb_hardwood::seq_to_u64(db.store.committed().unwrap());
    db.rebuild(Some("by_title")).unwrap();
    let seq_after_rebuild = elmdb_hardwood::seq_to_u64(db.store.committed().unwrap());
    assert_eq!(
        seq_after_rebuild - seq_before_rebuild,
        3,
        "512-entity chunked rebuild must take 1 reserve + 2 chunk commits (not fallback or off-by-one)",
    );
    let chk = db.check(Some("by_title")).unwrap();
    assert!(chk.clean, "multi-chunk rebuild must leave index clean: {:?}", chk.mismatches);
    db2.close().unwrap();

    // 5. `wait_durable_async` after close reports Closed, and `close()` vs `close_at_exit()`
    //    distinguish `propagate_sync_err`: when the actor thread is already stopped, `close()`
    //    goes through `eng.sync()` and errors, while `close_at_exit()` falls back to direct sync.
    db.close().unwrap();
    let (tx_c, rx_c) = std::sync::mpsc::channel();
    db.wait_durable_async(
        0,
        Box::new(move |res| {
            let _ = tx_c.send(res);
        }),
    );
    assert!(matches!(rx_c.recv().unwrap(), Err(HardwoodError::Closed)));

    let dir_close = tempfile::tempdir().unwrap();
    let db_err = Database::open(dir_close.path(), OpenOptions::default()).unwrap();
    db_err.store.close_with_timeout(None);
    assert!(db_err.close().is_err(), "close() must propagate eng.sync() failure when actor is closed");

    let dir_exit = tempfile::tempdir().unwrap();
    let db_exit = Database::open(dir_exit.path(), OpenOptions::default()).unwrap();
    db_exit.store.close_with_timeout(None);
    db_exit
        .close_at_exit(Duration::from_millis(500))
        .expect("close_at_exit() must use sync_at_exit fallback when actor is closed");

    // `close_at_exit()` swallows its own return error (`propagate_sync_err == false`) while
    // recording the sync outcome for subsequent `close()` callers: it must invoke
    // `sync_at_exit` (recording an error when the closed actor's directory is gone).
    let dir_gone = tempfile::tempdir().unwrap();
    let db_gone = Database::open(dir_gone.path(), OpenOptions::default()).unwrap();
    db_gone.store.close_with_timeout(None);
    std::fs::remove_dir_all(dir_gone.path()).unwrap();
    db_gone.close_at_exit(Duration::from_millis(500)).unwrap();
    assert!(db_gone.close().is_err(), "close_at_exit() must invoke sync_at_exit and record its error",);
}

#[test]
fn read_view_read_cursor_nested_scope_guard_and_retry_boundary() {
    // 1. `ReadView::read_cursor` returns stored cursor value inside `read_scoped`.
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let schema: Schema = serde_json::from_value(serde_json::json!({
        "types": { "Note": { "fields": { "t": { "type": "string" } } } },
        "relations": { "LINKS": { "endpoints": [{ "source": "Note", "target": "Note" }] } }
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();
    db.execute_batch(&[WireOp::Create {
        type_name: "Note".into(),
        external_id: Some("n1".into()),
        fields: vec![("t".into(), CanonicalValue::String("hi".into()))],
    }])
    .unwrap();
    let pos = db.last_commit().unwrap();
    let stored = db
        .transact_scoped(TransactOptions::default(), || {
            db.advance_cursor(
                "proj/test",
                None,
                &CursorAdvanceSpec {
                    position: elmdb_hardwood::CursorPositionTarget::Concrete(ChangedPosition::at(
                        js_safe_to_seq(pos).unwrap(),
                    )),
                    pass: elmdb_hardwood::CursorPassTarget::None,
                    version: 7,
                },
            )
        })
        .unwrap();
    let cursor = db.read_scoped(|view| view.read_cursor("proj/test")).unwrap();
    let cursor = cursor.unwrap();
    assert_eq!(*cursor, *stored);
    assert!(stored.pending_id().is_some());
    assert_eq!(cursor.pending_id(), None);
    let missing = db.read_scoped(|view| view.read_cursor("proj/absent")).unwrap();
    assert!(missing.is_none());

    // 2. Nested `ReadScopeGuard::drop` must keep the outer scope registered when inner drops
    // (kills `if *count == 0` -> `if *count != 0` mutant in `ReadScopeGuard::drop`).
    db.read_scoped(|_| {
        db.read_scoped(|_| Ok(()))?;
        // Outer read_scoped is STILL active here: writes must still be refused!
        let err = db
            .execute_batch(&[WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n2".into()),
                fields: vec![("t".into(), CanonicalValue::String("blocked".into()))],
            }])
            .expect_err("write must still be refused after inner nested read_scoped drops");
        assert_eq!(err.code, ErrorCode::ReadOnly);
        Ok(())
    })
    .unwrap();
    // After outer read_scoped drops, writes succeed again.
    db.execute_batch(&[WireOp::Create {
        type_name: "Note".into(),
        external_id: Some("n2".into()),
        fields: vec![("t".into(), CanonicalValue::String("ok".into()))],
    }])
    .unwrap();

    // 3. `retry_on_snapshot_expired` executes at most `MAX_SNAPSHOT_EXPIRED_RETRIES + 1` attempts
    // (kills `attempt < MAX_SNAPSHOT_EXPIRED_RETRIES` -> `<=`, `&& -> ||`, and `+= -> *=` mutants).
    let mut always_fail_calls = 0usize;
    let err = retry_on_snapshot_expired::<()>(|| {
        always_fail_calls += 1;
        assert!(
            always_fail_calls <= MAX_SNAPSHOT_EXPIRED_RETRIES + 2,
            "retry_on_snapshot_expired entered an infinite retry loop"
        );
        Err(ElmdbError::new(ErrorCode::SnapshotExpired, "expired"))
    })
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::SnapshotExpired);
    assert_eq!(
        always_fail_calls,
        MAX_SNAPSHOT_EXPIRED_RETRIES + 1,
        "must run initial attempt + exact MAX_SNAPSHOT_EXPIRED_RETRIES retries"
    );

    let mut non_expired_calls = 0usize;
    let non_exp_err = retry_on_snapshot_expired::<()>(|| {
        non_expired_calls += 1;
        assert!(non_expired_calls <= 2, "must not retry non-SnapshotExpired errors");
        Err(ElmdbError::new(ErrorCode::InvalidArgument, "bad arg"))
    })
    .unwrap_err();
    assert_eq!(non_exp_err.code, ErrorCode::InvalidArgument);
    assert_eq!(non_expired_calls, 1);

    let mut succeed_on_last_calls = 0usize;
    let ok = retry_on_snapshot_expired(|| {
        succeed_on_last_calls += 1;
        if succeed_on_last_calls <= MAX_SNAPSHOT_EXPIRED_RETRIES {
            Err(ElmdbError::new(ErrorCode::SnapshotExpired, "expired"))
        } else {
            Ok(99u64)
        }
    })
    .unwrap();
    assert_eq!(ok, 99);
    assert_eq!(succeed_on_last_calls, MAX_SNAPSHOT_EXPIRED_RETRIES + 1);

    // 4. Exhaustive `ReadView` coverage (both Direct and Active txn), `next_counter_bounded`,
    // `apply_schema_change` cache clear, `is_read_seq_durable`, and `close_inner`.
    db.execute_batch(&[WireOp::Link {
        rel_kind: "LINKS".into(),
        source: EntityTarget::ExternalId("n1".into()),
        target: EntityTarget::ExternalId("n2".into()),
        weight: None,
        info: None,
    }])
    .unwrap();
    assert_eq!(db.next_counter_bounded("c1", 10).unwrap(), 1);
    assert_eq!(db.next_counter_bounded("c1", 10).unwrap(), 2);

    let q = crate::QuerySpec {
        source: crate::QuerySource::Type { type_name: "Note".into(), include_trashed: false },
        steps: vec![],
        terminal: Some(crate::QueryTerminal::Count),
        explain: false,
    };
    let assert_read_view = |v: &ReadView<'_, '_>| -> Result<()> {
        assert!(v.schema().type_by_name("Note").is_some());
        assert!(v.read_seq() > 0);
        assert!(v.get_row("n1")?.is_some());
        assert!(v.get_row("missing")?.is_none());
        assert!(v.get_row_resolved("n1")?.is_some());
        assert!(v.get_canonical_row_resolved("n1")?.is_some());
        assert_eq!(v.get_field("n1", "t")?, Some(CanonicalValue::String("hi".into())));
        assert_eq!(v.get_edges("n1", Some("LINKS"), EdgeDir::Out)?.len(), 1);
        assert_eq!(v.get_edges("n2", Some("LINKS"), EdgeDir::In)?.len(), 1);
        assert_eq!(v.get_edges("n1", Some("LINKS"), EdgeDir::Both)?.len(), 1);
        assert_eq!(v.get_edges_resolved("n1", Some("LINKS"), EdgeDir::Out)?.len(), 1);
        assert_eq!(v.get_canonical_edges_resolved("n1", Some("LINKS"), EdgeDir::Out)?.len(), 1);
        assert_eq!(v.get_canonical_edges_resolved_filtered("n1", Some("LINKS"), EdgeDir::Out, Some("n2"))?.len(), 1);
        assert!(v.get_canonical_edges_resolved_filtered("n1", Some("LINKS"), EdgeDir::Out, Some("n1"))?.is_empty());
        assert_eq!(v.get_counter("c1")?, 2);
        assert_eq!(v.list_counters()?.get("c1"), Some(&2));
        assert!(!v.changed_since(&["Note"], &ChangedPosition::at(elmdb_hardwood::Seq::NONE), 10)?.ids.is_empty());
        assert!(v.read_cursor("proj/test")?.is_some());
        let plan = crate::protocol::compile_query_spec(v.schema(), &q, &mut |_: &str| Ok(None))?;
        let out = v.execute_query(&plan, ExecBudgets::default())?;
        assert!(matches!(out.result, elmdb_query::QueryResult::Count(2)));
        let ans = v.execute_query_spec(&q, ExecBudgets::default())?;
        assert!(matches!(ans.body, crate::QueryAnswerBody::Count { count: 2 }));
        Ok(())
    };
    db.read_scoped(assert_read_view).unwrap();
    db.transact_scoped(TransactOptions::default(), || db.read_scoped(assert_read_view)).unwrap();

    // Populate query plan cache, then apply a real schema change (epoch bumps) and confirm
    // cache clears.
    let _ = db.execute_query_spec(&q, ExecBudgets::default()).unwrap();
    assert!(db.query_engine.cache_stats().entries >= 1);
    let schema2: Schema = serde_json::from_value(serde_json::json!({
        "types": { "Note": { "fields": { "t": { "type": "string" }, "extra": { "type": "string", "optional": true } } } },
        "relations": { "LINKS": { "endpoints": [{ "source": "Note", "target": "Note" }] } }
    }))
    .unwrap();
    db.set_schema(&schema2).unwrap();
    assert_eq!(db.query_engine.cache_stats().entries, 0, "schema epoch change must clear plan cache");

    // `is_read_seq_durable`: unsynced commit is not yet durable until `sync()` or `wait_durable_async()`.
    let dir_grp = tempfile::tempdir().unwrap();
    let db_grp = Database::open(dir_grp.path(), OpenOptions::default()).unwrap();
    assert!(db_grp.is_read_seq_durable(0).unwrap());
    assert_eq!(db_grp.durability_worker_sync_count(), 0);
    db_grp.set_schema(&schema).unwrap();
    let grp_seq = db_grp.last_commit().unwrap();
    assert!(grp_seq > 0);
    assert!(!db_grp.is_read_seq_durable(grp_seq).unwrap());
    let wait_seq = |seq: u64| {
        let (tx, rx) = std::sync::mpsc::channel();
        db_grp.wait_durable_async(
            seq,
            Box::new(move |res| {
                let _ = tx.send(res);
            }),
        );
        rx.recv().unwrap().unwrap()
    };
    let out1 = wait_seq(grp_seq);
    assert!(matches!(out1, elmdb_hardwood::WaitDurableOutcome::Durable { .. }));
    assert!(db_grp.is_read_seq_durable(grp_seq).unwrap());
    assert_eq!(db_grp.durability_worker_sync_count(), 1);
    db_grp
        .execute_batch(&[WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("g1".into()),
            fields: vec![("t".into(), CanonicalValue::String("v1".into()))],
        }])
        .unwrap();
    let grp_seq2 = db_grp.last_commit().unwrap();
    let out2 = wait_seq(grp_seq2);
    assert!(matches!(out2, elmdb_hardwood::WaitDurableOutcome::Durable { .. }));
    assert_eq!(db_grp.durability_worker_sync_count(), 2);
    db_grp.close().unwrap();

    // `close()` inside `read_scoped` is rejected with `ReadOnly`; outside it closes the handle.
    db.read_scoped(|_| {
        assert_eq!(db.close().unwrap_err().code, ErrorCode::ReadOnly);
        Ok(())
    })
    .unwrap();
    db.close().unwrap();
    assert_eq!(db.get_row("n1").unwrap_err().code, ErrorCode::Closed);
}

#[test]
fn stage1a_drop_closes_unclosed_database_and_owner_thread_override_enables_zero_hop_read() {
    let dir = tempfile::tempdir().unwrap();
    let main_tid = std::thread::current().id();
    let path = dir.path().to_path_buf();
    // Open on a background thread with `owner_thread: Some(main_tid)` (simulating `openAsync`).
    let db = std::thread::spawn(move || {
        Database::open(&path, OpenOptions { owner_thread: Some(main_tid), ..OpenOptions::default() }).unwrap()
    })
    .join()
    .unwrap();

    let schema: Schema = serde_json::from_value(serde_json::json!({
        "types": { "Note": { "fields": { "t": { "type": "string" } } } },
        "relations": {}
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();
    db.execute_batch(&[WireOp::Create {
        type_name: "Note".into(),
        external_id: Some("d1".into()),
        fields: vec![("t".into(), CanonicalValue::String("dropped".into()))],
    }])
    .unwrap();

    // Nested `read_scoped` + `last_commit` on main thread works without actor re-entrancy failure.
    let (title, head) = db
        .read_scoped(|v| {
            let row = v.get_row("d1")?.expect("d1");
            let head = db.last_commit()?;
            Ok((row.fields.get("t").cloned(), head))
        })
        .unwrap();
    assert_eq!(title, Some(CanonicalValue::String("dropped".into())));
    assert!(head > 0);

    // Intentionally drop WITHOUT calling `db.close()`: `Drop` must mark lifecycle closed and
    // sync/close cleanly so a subsequent open sees the committed data without leaking the actor thread.
    let lc = Arc::clone(&db.lifecycle);
    assert!(!lc.closed.load(Ordering::SeqCst));
    drop(db);
    assert!(lc.closed.load(Ordering::SeqCst), "Database::Drop must close lifecycle");

    let reopened = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let row = reopened.get_row("d1").unwrap().expect("d1 persisted across Drop");
    assert_eq!(row.fields.get("t"), Some(&CanonicalValue::String("dropped".into())));
    reopened.close().unwrap();
}

#[test]
fn stage1a_close_at_exit_drain_timeout_still_closes_store_without_hanging() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    // Hold a LifecycleGuard so `close_at_exit` hits drain timeout (`on_drained_close` skipped).
    let held = db.lifecycle.enter_op().unwrap();
    db.close_at_exit(Duration::from_millis(20)).unwrap();
    // Store must ALREADY be closed so pending `waitDurable` settles with `Closed` and Drop never hangs.
    assert!(matches!(db.store.committed(), Err(elmdb_hardwood::HardwoodError::Closed)));
    drop(held);
    drop(db);
}

#[test]
fn stage1b_transact_holds_kept_recovery_lost_commit_zero_write_and_nested() {
    use std::io::{Seek, SeekFrom, Write};

    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let schema: Schema = serde_json::from_value(serde_json::json!({
        "types": { "Note": { "fields": { "t": { "type": "string" } } } },
        "relations": {}
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();

    // Commit S1 durably.
    let r1 = db
        .transact_scoped_receipt(TransactOptions::default(), || {
            db.execute_batch(&[WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n1".into()),
                fields: vec![("t".into(), CanonicalValue::String("kept".into()))],
            }])
        })
        .unwrap();
    let s1 = r1.seq.expect("s1 committed");
    db.sync().unwrap();

    // Snapshot on-disk files with S1 durable, before S2.
    let crash_dir = tempfile::tempdir().unwrap();
    for entry in std::fs::read_dir(dir.path()).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if name_str == "data" || name_str.starts_with("journal-") {
            std::fs::copy(entry.path(), crash_dir.path().join(&name)).unwrap();
        }
    }

    // Commit S2 on live DB (not present in crash_dir).
    let r2 = db
        .transact_scoped_receipt(TransactOptions::default(), || {
            db.execute_batch(&[WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n2".into()),
                fields: vec![("t".into(), CanonicalValue::String("lost".into()))],
            }])
        })
        .unwrap();
    let s2 = r2.seq.expect("s2 committed");

    // Nested transaction with `holds` is rejected with InvalidArgument.
    let nested_err = db
        .transact_scoped(TransactOptions::default(), || {
            db.transact_scoped(TransactOptions { holds: Some(s2), ..TransactOptions::default() }, || Ok(()))
        })
        .unwrap_err();
    assert_eq!(nested_err.code, ErrorCode::InvalidArgument);

    // Zero-write transaction with `holds: Some(s2)` succeeds, returns `seq: None`, and does NOT advance `last_commit`.
    let head_before = db.last_commit().unwrap();
    let ro_holds = db
        .transact_scoped_receipt(TransactOptions { holds: Some(s2), ..TransactOptions::default() }, || db.get_row("n2"))
        .unwrap();
    assert!(ro_holds.seq.is_none());
    assert_eq!(ro_holds.read_seq, head_before);
    assert_eq!(db.last_commit().unwrap(), head_before);

    // Out-of-range `holds: Some(u64::MAX)` returns `InvalidArgument` (consistent with `durable()` / `wait_durable_async()`).
    let bad_seq_err = db
        .transact_scoped_receipt(TransactOptions { holds: Some(u64::MAX), ..TransactOptions::default() }, || Ok(()))
        .unwrap_err();
    assert_eq!(bad_seq_err.code, ErrorCode::InvalidArgument);

    // `holds: Some(0)` (Seq::NONE) always passes.
    let zero_holds = db
        .transact_scoped_receipt(TransactOptions { holds: Some(0), ..TransactOptions::default() }, || Ok(7u32))
        .unwrap();
    assert_eq!(zero_holds.value, 7);
    assert!(zero_holds.seq.is_none());

    // `holds` on a `read_only: true` DB handle returns `ReadOnly`.
    let ro_db = Database::open(dir.path(), OpenOptions { read_only: true, ..OpenOptions::default() }).unwrap();
    let ro_err = ro_db
        .transact_scoped(TransactOptions { holds: Some(s1), ..TransactOptions::default() }, || Ok(()))
        .unwrap_err();
    assert_eq!(ro_err.code, ErrorCode::ReadOnly);
    ro_db.close().unwrap();
    db.close().unwrap();

    // Inject torn journal tail past S1 in `crash_dir` and reopen -> real hardwood recovery bumps epoch!
    let seg = std::fs::read_dir(crash_dir.path())
        .unwrap()
        .filter_map(std::result::Result::ok)
        .map(|e| e.path())
        .find(|p| p.file_name().is_some_and(|n| n.to_string_lossy().starts_with("journal-")))
        .expect("journal segment");
    {
        let mut f = std::fs::OpenOptions::new().write(true).open(&seg).unwrap();
        f.seek(SeekFrom::Start(4 * 4096)).unwrap();
        f.write_all(&[0xAA; 2 * 4096]).unwrap();
        f.sync_all().unwrap();
    }
    let rec = Database::open(crash_dir.path(), OpenOptions::default()).unwrap();
    assert!(rec.open_report().restored.is_some(), "crash_dir must report restored");

    // Lost commit S2 is refused BEFORE callback runs with `ErrorCode::DurabilityLost` and zero writes.
    let mut called = false;
    let lost_err = rec
        .transact_scoped_receipt(TransactOptions { holds: Some(s2), ..TransactOptions::default() }, || {
            called = true;
            rec.execute_batch(&[WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("should-not-exist".into()),
                fields: vec![("t".into(), CanonicalValue::String("bad".into()))],
            }])
        })
        .unwrap_err();
    assert_eq!(lost_err.code, ErrorCode::DurabilityLost);
    assert!(!called, "callback must NOT run when holds check fails");
    assert!(rec.get_row("should-not-exist").unwrap().is_none());

    // Kept commit S1 SUCCEEDS across recovery epoch bump and commits cleanly!
    let kept_res = rec
        .transact_scoped_receipt(TransactOptions { holds: Some(s1), ..TransactOptions::default() }, || {
            let in_cb_head = rec.last_commit()?;
            rec.execute_batch(&[WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n3".into()),
                fields: vec![("t".into(), CanonicalValue::String("after-recovery".into()))],
            }])?;
            Ok(in_cb_head)
        })
        .unwrap();
    assert!(
        u64_to_seq(kept_res.value).epoch() > u64_to_seq(s1).epoch(),
        "last_commit() inside callback must already reflect the new recovery epoch (got {}, s1={})",
        kept_res.value,
        s1
    );
    assert!(kept_res.seq.expect("n3 committed") > kept_res.value);
    assert!(rec.get_row("n3").unwrap().is_some());
    rec.close().unwrap();
}

#[test]
fn stage1c_clear_and_replace_with_reset_watch_clocks_and_accept_subsequent_commits() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let schema: Schema = serde_json::from_value(serde_json::json!({
        "types": { "Note": { "fields": { "t": { "type": "string" } } } },
        "relations": {}
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();

    // Advance `commit_seq` several times before registering a live watch.
    for i in 0..5 {
        db.execute_batch(&[WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(format!("n{i}")),
            fields: vec![("t".into(), CanonicalValue::String(format!("v{i}")))],
        }])
        .unwrap();
    }
    use crate::QueryAnswerBody;
    let spec: QuerySpec = serde_json::from_value(serde_json::json!({
        "source": { "kind": "type", "typeName": "Note" },
        "terminal": { "kind": "count" }
    }))
    .unwrap();
    let policy = WatchPolicy { min_gap_ms: 0, ..WatchPolicy::default() };
    let (wid, init_ans) = db.register_query_watch(&spec, policy, 100).unwrap();
    assert!(matches!(init_ans.body, QueryAnswerBody::Count { count: 5 }));
    assert!(db.watches_settled());

    // 1. `clear()` resets engine state and re-anchors hub clocks to the post-clear commit_seq:
    //    watch becomes dirty, reruns cleanly, settles with count 0, and receives the very next
    //    commit without dropping it!
    db.clear().unwrap();
    let post_clear_seq = db.last_commit().unwrap();
    assert_eq!(db.hub.stats().latest_seq, post_clear_seq);
    assert_eq!(db.tick_watches(200).due_ids, vec![wid]);
    let (after_clear, changed) = db.rerun_query_watch(wid, &spec, 200, 1).unwrap();
    assert!(changed);
    assert!(matches!(after_clear.body, QueryAnswerBody::Count { count: 0 }));
    assert!(db.watches_settled(), "watch must settle cleanly after clear() without livelock");

    db.execute_batch(&[WireOp::Create {
        type_name: "Note".into(),
        external_id: Some("post-clear".into()),
        fields: vec![("t".into(), CanonicalValue::String("fresh".into()))],
    }])
    .unwrap();
    assert_eq!(db.tick_watches(300).due_ids, vec![wid], "post-clear commit must dirty watch");
    let (after_put, changed2) = db.rerun_query_watch(wid, &spec, 300, 1).unwrap();
    assert!(changed2);
    assert!(matches!(after_put.body, QueryAnswerBody::Count { count: 1 }));
    assert!(db.watches_settled());

    // 2. `replace_with()` from a donor DB with strictly LOWER commit_seq: watch reruns,
    //    delivers the donor's count, settles, and receives subsequent writes at lower seq!
    let donor_dir = tempfile::tempdir().unwrap();
    let donor = Database::open(donor_dir.path(), OpenOptions::default()).unwrap();
    donor.set_schema(&schema).unwrap();
    donor
        .execute_batch(&[
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("d1".into()),
                fields: vec![("t".into(), CanonicalValue::String("donor1".into()))],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("d2".into()),
                fields: vec![("t".into(), CanonicalValue::String("donor2".into()))],
            },
        ])
        .unwrap();
    let donor_seq = donor.last_commit().unwrap();
    donor.close().unwrap();

    // Bump target's `schema_epoch` above donor's epoch before replacing so `replace_with` lowers
    // `schema_epoch` (2 -> 1), verifying neither `InvalidationIndex` nor `WatchScheduler` stalls!
    let schema_v2: Schema = serde_json::from_value(serde_json::json!({
        "types": { "Note": { "fields": { "t": { "type": "string" }, "extra": { "type": "string", "optional": true } } } },
        "relations": {}
    }))
    .unwrap();
    db.set_schema(&schema_v2).unwrap();
    for i in 0..4 {
        db.execute_batch(&[WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(format!("pre-rep-{i}")),
            fields: vec![("t".into(), CanonicalValue::String("x".into()))],
        }])
        .unwrap();
    }
    let _ = db.rerun_query_watch(wid, &spec, 400, 1).unwrap();
    let pre_rep_seq = db.hub.stats().latest_seq;
    assert!(pre_rep_seq > donor_seq, "target seq ({pre_rep_seq}) must exceed donor seq ({donor_seq})");

    db.replace_with(donor_dir.path()).unwrap();
    let post_rep_seq = db.last_commit().unwrap();
    assert_eq!(
        db.hub.stats().latest_seq,
        post_rep_seq,
        "replace_with must reset hub latest_seq to post-replace commit_seq"
    );
    // The rows came to this directory in that commit, and so did what the indexes hold.
    assert_eq!(db.hub.stats().latest_maint_seq, post_rep_seq);
    assert_eq!(db.tick_watches(500).due_ids, vec![wid]);
    let (after_rep, changed3) = db.rerun_query_watch(wid, &spec, 500, 1).unwrap();
    assert!(changed3);
    assert!(matches!(after_rep.body, QueryAnswerBody::Count { count: 2 }));
    assert!(db.watches_settled());

    db.execute_batch(&[WireOp::Create {
        type_name: "Note".into(),
        external_id: Some("post-rep".into()),
        fields: vec![("t".into(), CanonicalValue::String("after".into()))],
    }])
    .unwrap();
    assert_eq!(db.tick_watches(600).due_ids, vec![wid]);
    let (after_rep_put, changed4) = db.rerun_query_watch(wid, &spec, 600, 1).unwrap();
    assert!(changed4);
    assert!(matches!(after_rep_put.body, QueryAnswerBody::Count { count: 3 }));
    assert!(db.watches_settled());

    assert!(!db.changed_elsewhere().unwrap());

    // 3. `catch_up_cross_process` detects commits written by a second handle on the same directory
    //    and returns the dirtied watch IDs.
    let db2 = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let (wid2, init2) = db2.register_query_watch(&spec, policy, 700).unwrap();
    assert!(matches!(init2.body, QueryAnswerBody::Count { count: 3 }));
    db.execute_batch(&[WireOp::Create {
        type_name: "Note".into(),
        external_id: Some("xhandle".into()),
        fields: vec![("t".into(), CanonicalValue::String("from-db1".into()))],
    }])
    .unwrap();
    let dirtied = db2.catch_up_cross_process(710).unwrap();
    assert_eq!(dirtied, vec![wid2], "catch_up_cross_process must return dirtied watch IDs");
    db2.close().unwrap();

    db.close().unwrap();
}

#[test]
fn stage2d_tracked_closure_watch_lifecycle_invalidation_and_guards() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let schema: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Doc": { "fields": { "title": { "type": "string" } } },
            "Other": { "fields": { "note": { "type": "string" } } }
        },
        "relations": {}
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();
    db.execute_batch(&[WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some("d1".into()),
        fields: vec![("title".into(), CanonicalValue::String("v1".into()))],
    }])
    .unwrap();

    // 1. Register tracked closure watch on `d1` (and an absent key `d-missing` on watch 2).
    let (title, seq1) = db.read_tracked_watch(1, |view| view.get_field("d1", "title")).unwrap();
    assert_eq!(title, Some(CanonicalValue::String("v1".into())));
    assert!(seq1 > 0);
    let (missing, _seq2) = db.read_tracked_watch(2, |view| view.get_row("d-missing")).unwrap();
    assert!(missing.is_none());

    // No commit yet -> fast path returns false!
    assert!(!db.tracked_watch_changed(1).unwrap());
    assert!(!db.tracked_watch_changed(2).unwrap());
    // Unknown watch ID fails safe -> true!
    assert!(db.tracked_watch_changed(999).unwrap());

    // 2. Unrelated write to `Other` -> BOTH watches report false!
    db.execute_batch(&[WireOp::Create {
        type_name: "Other".into(),
        external_id: Some("o1".into()),
        fields: vec![("note".into(), CanonicalValue::String("unrelated".into()))],
    }])
    .unwrap();
    assert!(!db.tracked_watch_changed(1).unwrap(), "unrelated commit must not dirty watch 1");
    assert!(!db.tracked_watch_changed(2).unwrap(), "unrelated commit must not dirty watch 2");
    // Second check after advancing `last_seq` hits O(1) `head == last_seq` fast path!
    assert!(!db.tracked_watch_changed(1).unwrap());

    // 3. Related write to `d1` -> watch 1 reports true, watch 2 still false!
    db.execute_batch(&[WireOp::Patch {
        target: EntityTarget::ExternalId("d1".into()),
        fields: vec![("title".into(), CanonicalValue::String("v2".into()))],
    }])
    .unwrap();
    assert!(db.tracked_watch_changed(1).unwrap(), "patching watched entity must dirty watch 1");
    assert!(!db.tracked_watch_changed(2).unwrap(), "watch 2 on absent key must remain clean");

    // Re-running watch 1 refreshes its ranges and resets to clean.
    let (title2, _) = db.read_tracked_watch(1, |view| view.get_field("d1", "title")).unwrap();
    assert_eq!(title2, Some(CanonicalValue::String("v2".into())));
    assert!(!db.tracked_watch_changed(1).unwrap());

    // 4. Creating previously absent `d-missing` -> watch 2 reports true, watch 1 still false AND
    //    watch 1's `last_seq` advances to the verified watermark!
    let seq_before_abs = db.tracked_watches.lock().unwrap().get(&1).unwrap().last_seq;
    db.execute_batch(&[WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some("d-missing".into()),
        fields: vec![("title".into(), CanonicalValue::String("born".into()))],
    }])
    .unwrap();
    assert!(db.tracked_watch_changed(2).unwrap(), "creating previously absent key must dirty watch 2");
    assert!(!db.tracked_watch_changed(1).unwrap(), "sibling entity create must not dirty watch 1");
    let seq_after_abs = db.tracked_watches.lock().unwrap().get(&1).unwrap().last_seq;
    assert!(seq_after_abs > seq_before_abs, "clean tracked_watch_changed must advance last_seq");

    // 5. Cross-handle schema evolution observed via `read_tracked_watch` invalidates AND publishes
    //    the newer schema monotonically on `db`! Also same-path cross-handle active write guard.
    let db2 = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let before_epoch = db.enter_op().unwrap().schema().epoch;
    db2.rename_field("Doc", "title", "headline").unwrap();
    assert!(db.tracked_watch_changed(1).unwrap(), "cross-handle schema change must dirty tracked watch");
    let (hdr_val, _) = db.read_tracked_watch(1, |view| view.get_field("d1", "headline")).unwrap();
    assert_eq!(hdr_val, Some(CanonicalValue::String("v2".into())));
    assert!(
        db.enter_op().unwrap().schema().epoch > before_epoch,
        "read_tracked_watch must publish newer cross-handle schema monotonically"
    );
    assert!(!db.tracked_watch_changed(1).unwrap());
    let same_path_err =
        db2.transact_scoped(TransactOptions::default(), || db.read_tracked_watch(1, |_| Ok(()))).unwrap_err();
    assert_eq!(same_path_err.code, ErrorCode::InvalidArgument);
    db2.close().unwrap();

    // 6. `clear()` resets tracked watch entries (`ranges = None`, `last_seq = Seq::NONE`).
    db.clear().unwrap();
    {
        let map = db.tracked_watches.lock().unwrap();
        let e = map.get(&1).unwrap();
        assert!(e.ranges.is_none());
        assert_eq!(e.last_seq, Seq::NONE);
    }
    assert!(db.tracked_watch_changed(1).unwrap(), "clear() must invalidate tracked watches");

    // 7. Re-entrancy guards (Critical #1): nesting `read_tracked_watch` OR `tracked_watch_changed`
    //    inside `read_scoped` or `transact_scoped` is refused without self-deadlock!
    let nested_ro = db.read_scoped(|_| db.read_tracked_watch(3, |_| Ok(()))).unwrap_err();
    assert_eq!(nested_ro.code, ErrorCode::ReadOnly);
    let nested_rw =
        db.transact_scoped(TransactOptions::default(), || db.read_tracked_watch(3, |_| Ok(()))).unwrap_err();
    assert_eq!(nested_rw.code, ErrorCode::InvalidArgument);
    let chk_in_ro = db.read_scoped(|_| db.tracked_watch_changed(1)).unwrap_err();
    assert_eq!(chk_in_ro.code, ErrorCode::ReadOnly);
    let chk_in_rw = db.transact_scoped(TransactOptions::default(), || db.tracked_watch_changed(1)).unwrap_err();
    assert_eq!(chk_in_rw.code, ErrorCode::InvalidArgument);

    // 8. `read_only: true` handle (Critical #2): `tracked_watch_changed` MUST fail safe (`true`)
    //    so external commits are never permanently masked by pinned `ReadOnly::seq()`!
    db.sync().unwrap();
    let db_ro = Database::open(dir.path(), OpenOptions { read_only: true, ..Default::default() }).unwrap();
    let _ = db_ro.read_tracked_watch(10, |view| view.get_row("d1")).unwrap();
    assert!(db_ro.tracked_watch_changed(10).unwrap(), "read_only tracked_watch_changed must fail safe");
    db_ro.close().unwrap();

    // 9. `unregister_tracked_watch`, `stop_watches()`, and `close()` all release tracked entries.
    assert!(db.unregister_tracked_watch(1));
    assert!(!db.unregister_tracked_watch(1));
    assert!(db.tracked_watch_changed(1).unwrap());
    let _ = db.read_tracked_watch(20, |view| view.get_row("d1")).unwrap();
    db.stop_watches();
    assert!(!db.unregister_tracked_watch(20), "stop_watches must clear tracked_watches");
    let _ = db.read_tracked_watch(21, |view| view.get_row("d1")).unwrap();
    db.close().unwrap();
    assert!(!db.unregister_tracked_watch(21), "close must clear tracked_watches");
}

/// The next run waits a multiple of what the last one took. The run before that has no say.
#[test]
fn a_run_costs_the_time_it_took_and_at_least_a_millisecond() {
    let now = std::time::Instant::now();
    assert!((1..1000).contains(&super::watches::cost_since(now)));
    let earlier = now.checked_sub(std::time::Duration::from_secs(7)).unwrap();
    assert!((7000..8000).contains(&super::watches::cost_since(earlier)));
}

#[test]
fn a_drained_watch_waits_by_the_cost_of_its_own_run() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    db.set_schema(&serde_json::from_value(serde_json::json!({ "types": { "Item": { "fields": {} } } })).unwrap())
        .unwrap();
    let count =
        serde_json::json!({ "source": { "kind": "type", "typeName": "Item" }, "terminal": { "kind": "count" } });
    let (wid, _) =
        db.register_query_watch(&serde_json::from_value(count).unwrap(), WatchPolicy::default(), 1_000).unwrap();
    let write = |id: &str| {
        let create = WireOp::Create { type_name: "Item".into(), external_id: Some(id.into()), fields: Vec::new() };
        db.execute_batch(&[create]).unwrap();
    };
    write("a");
    db.rerun_registered_watch(wid, 2_000, Some(10_000)).unwrap();
    write("b");
    assert!(matches!(
        db.drain_due_watch(30_000, 0, None),
        DrainDueWatch::Idle { next_wake_delay_ms: Some(12_000), .. }
    ));
    let DrainDueWatch::Ran { cost_ms, .. } = db.drain_due_watch(100_000, 0, None) else { panic!("due by then") };
    write("c");
    let due = 100_000 + (4 * cost_ms).max(16);
    assert!(matches!(db.drain_due_watch(due, 0, None), DrainDueWatch::Ran { .. }), "after a run of {cost_ms} ms");
}

#[test]
fn stage3b_drain_due_watch_and_rerun_registered_watch_unit() {
    use crate::QueryAnswerBody;

    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let schema: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Item": {
                "fields": { "score": { "type": "integer" } },
                "indexes": { "by_score": { "kind": "value", "fields": ["score"] } }
            }
        }
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();

    let q: QuerySpec = serde_json::from_value(serde_json::json!({
        "source": { "kind": "type", "typeName": "Item" },
        "steps": [{ "kind": "filter", "expr": { "op": "range", "field": "score", "low": [10, true], "high": [20, true] } }],
        "terminal": { "kind": "count" }
    }))
    .unwrap();
    let policy = WatchPolicy { min_gap_ms: 0, adaptive_multiplier: 0, ..WatchPolicy::default() };
    let (wid, init_ans) = db.register_query_watch(&q, policy, 1_000).unwrap();
    assert_eq!(init_ans.body, QueryAnswerBody::Count { count: 0 });

    // Unknown watch ID fails cleanly on `rerun_registered_watch`.
    let err = db.rerun_registered_watch(WatchId(999_999), 1_010, Some(1)).unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidArgument);

    // Idle when settled.
    assert!(matches!(db.drain_due_watch(1_010, 0, Some(1)), DrainDueWatch::Idle { settled: true, .. }));

    // Dirty watch via in-range write, verify `NeedsOwnerFilter` on mismatched expected count (both actual != expected).
    db.execute_batch(&[WireOp::Create {
        type_name: "Item".into(),
        external_id: Some("i1".into()),
        fields: vec![("score".into(), CanonicalValue::Int(15))],
    }])
    .unwrap();
    assert!(matches!(db.drain_due_watch(1_020, 0, Some(2)), DrainDueWatch::NeedsOwnerFilter));
    // `rerun_registered_watch` reruns the stored spec.
    assert!(db.begin_watch_run(wid));
    let (ans, changed) = db.rerun_registered_watch(wid, 1_020, Some(7)).unwrap();
    assert!(changed);
    assert_eq!(ans.into_json().body, QueryAnswerBody::Count { count: 1 });

    // Dirty again and drain via single-crossing `drain_due_watch`.
    db.execute_batch(&[WireOp::Create {
        type_name: "Item".into(),
        external_id: Some("i2".into()),
        fields: vec![("score".into(), CanonicalValue::Int(18))],
    }])
    .unwrap();
    match db.drain_due_watch(1_030, 0, Some(1)) {
        DrainDueWatch::Ran { watch_id, answer, changed, cost_ms } => {
            assert_eq!(watch_id, wid);
            assert!(changed);
            assert!(cost_ms >= 1);
            assert_eq!(answer.into_json().body, QueryAnswerBody::Count { count: 2 });
        }
        other => panic!("expected Ran, got {other:?}"),
    }

    // Dirty again and verify `WatchError` inside active transaction.
    db.execute_batch(&[WireOp::Create {
        type_name: "Item".into(),
        external_id: Some("i3".into()),
        fields: vec![("score".into(), CanonicalValue::Int(19))],
    }])
    .unwrap();
    db.transact_scoped(TransactOptions::default(), || {
        match db.drain_due_watch(1_040, 0, Some(1)) {
            DrainDueWatch::WatchError { watch_id, error } => {
                assert_eq!(watch_id, wid);
                assert_eq!(error.code, ErrorCode::InvalidArgument);
            }
            other => panic!("expected WatchError, got {other:?}"),
        }
        Ok(())
    })
    .unwrap();
    // The watch is still due, and runs once the pause after a failure is over.
    match db.drain_due_watch(100_000, 0, Some(1)) {
        DrainDueWatch::Ran { answer, .. } => assert_eq!(answer.into_json().body, QueryAnswerBody::Count { count: 3 }),
        other => panic!("expected Ran, got {other:?}"),
    }

    // Closed DB returns `Idle { settled: true }`.
    db.close().unwrap();
    assert!(matches!(db.drain_due_watch(1_050, 0, Some(1)), DrainDueWatch::Idle { settled: true, .. }));
}

#[cfg(not(loom))]
#[test]
fn db_split_accessors_watch_lifecycle_close_at_exit_and_host_hook_ops() {
    use std::sync::Mutex;

    use elmdb_invalidation::{WatchId, WatchPolicy};

    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    assert!(!db.is_read_only());
    assert!(!db.in_unit());
    assert_eq!(db.dir(), dir.path());
    assert_eq!(db.pending_commit_seq(), None);
    assert_eq!(db.durability_worker_sync_count(), 0);
    assert!(std::ptr::eq(db.open_report(), &db.open_report));
    assert!(db.open_report().restored.is_none());
    assert!(Arc::ptr_eq(db.registry(), &db.registry));
    assert!(std::ptr::eq(db.hub(), &db.hub));

    let schema: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Item": {
                "fields": { "title": { "type": "string" } },
                "indexes": {
                    "by_title": { "kind": "value", "fields": ["title"] },
                    "by_title_ord": { "kind": "order", "field": "title", "locale": "en" }
                }
            }
        },
        "relations": {
            "LINK": { "endpoints": [{ "source": "Item", "target": "Item" }] }
        }
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();

    // `registry()` returns the live ProjectionRegistry wired to this DB's schema indexes.
    {
        let eng = db.enter_op().unwrap();
        let statuses = db.registry().index_status(&eng).unwrap();
        assert_eq!(statuses.len(), 2);
        assert!(statuses.iter().any(|s| s.name == "by_title"));
    }

    // Read-only handle: `is_read_only() == true`, `register_host_before_commit` is refused, and
    // `adopt_replacement` with an unbuilt `Order` index must not attempt a maintenance write
    // (kills `delete !` on `if !self.read_only` in `rebuild_engine_after_replacement`).
    let ro = Database::open(dir.path(), OpenOptions { read_only: true, ..Default::default() }).unwrap();
    assert!(ro.is_read_only());
    let ro_err = ro.register_host_before_commit(elmdb_engine::TypeMask::all(), Arc::new(|_| Ok(None))).unwrap_err();
    assert_eq!(ro_err.code, ErrorCode::ReadOnly);
    assert!(ro.adopt_replacement(0).unwrap());
    ro.close().unwrap();

    // Host `beforeCommit` hook observes all 5 entity ops (`create`, `update`, `trash`, `restore`, `destroy`)
    // and edge ops (`link`, `update_edge`, `unlink`), and sees `pending_commit_seq().is_some()`.
    let seen_ops: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_edge_ops: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_ops_cb = Arc::clone(&seen_ops);
    let seen_edge_ops_cb = Arc::clone(&seen_edge_ops);
    let hook_id = db
        .register_host_before_commit(
            elmdb_engine::TypeMask::all(),
            Arc::new(move |delta| {
                let mut g = seen_ops_cb.lock().unwrap();
                for e in &delta.entities {
                    g.push(e.op);
                }
                let mut eg = seen_edge_ops_cb.lock().unwrap();
                for e in &delta.edges {
                    eg.push(e.op);
                }
                Ok(None)
            }),
        )
        .unwrap();

    db.transact_scoped(TransactOptions::default(), || {
        assert!(db.in_unit());
        db.execute_batch(&[WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("e1".into()),
            fields: vec![("title".into(), CanonicalValue::String("v1".into()))],
        }])?;
        assert!(db.pending_commit_seq().is_some());
        Ok(())
    })
    .unwrap();
    db.execute_batch(&[WireOp::Patch {
        target: EntityTarget::ExternalId("e1".into()),
        fields: vec![("title".into(), CanonicalValue::String("v2".into()))],
    }])
    .unwrap();
    // Self-loop edge link -> `EdgeDir::Both` dedup check -> unlink!
    db.execute_batch(&[WireOp::Link {
        source: EntityTarget::ExternalId("e1".into()),
        rel_kind: "LINK".into(),
        target: EntityTarget::ExternalId("e1".into()),
        weight: None,
        info: Some(CanonicalValue::Int(1)),
    }])
    .unwrap();
    let both_edges = db
        .read_scoped(|view| view.get_canonical_edges_resolved_filtered("e1", Some("LINK"), EdgeDir::Both, Some("e1")))
        .unwrap();
    assert_eq!(both_edges.len(), 1, "EdgeDir::Both must deduplicate self-loop edge");
    db.execute_batch(&[WireOp::Unlink {
        source: EntityTarget::ExternalId("e1".into()),
        rel_kind: Some("LINK".into()),
        target: Some(EntityTarget::ExternalId("e1".into())),
    }])
    .unwrap();
    db.execute_batch(&[WireOp::Trash { target: EntityTarget::ExternalId("e1".into()) }]).unwrap();
    db.execute_batch(&[WireOp::Restore { target: EntityTarget::ExternalId("e1".into()) }]).unwrap();
    db.execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId("e1".into()) }]).unwrap();
    assert_eq!(*seen_ops.lock().unwrap(), vec!["create", "update", "trash", "restore", "destroy"]);
    assert_eq!(*seen_edge_ops.lock().unwrap(), vec!["link", "unlink"]);
    assert!(db.unregister_before_commit(hook_id));
    assert!(!db.unregister_before_commit(hook_id));

    // Watch run lifecycle (`begin_watch_run` / `abort_watch_run` / `caught_up` / `watches_settled` / `stop_watches`).
    let q: QuerySpec = serde_json::from_value(serde_json::json!({
        "source": { "kind": "type", "typeName": "Item" },
        "steps": [],
        "terminal": { "kind": "count" }
    }))
    .unwrap();
    let policy = WatchPolicy { min_gap_ms: 0, adaptive_multiplier: 0, ..WatchPolicy::default() };
    let (wid, _) = db.register_query_watch(&q, policy, 100).unwrap();
    assert!(!db.begin_watch_run(WatchId(999_999)));
    assert!(db.begin_watch_run(wid));
    assert!(db.abort_watch_run(wid, true, 110));
    assert!(!db.abort_watch_run(WatchId(999_999), false, 110));
    assert_eq!(db.next_due_watch(10_000, 0).watch_id, Some(wid));
    assert!(!db.watches_settled());
    assert!(!db.hub().watches_settled());
    assert!(!db.caught_up(110, false));
    assert!(db.unregister_watch(wid));
    assert!(!db.unregister_watch(wid));
    assert!(db.watches_settled());
    assert!(db.caught_up(110, false));
    assert!(!db.unregister_tracked_watch(999_999));
    let ext_lid = db.on_found_elsewhere(Arc::new(|_| {})).unwrap();
    assert!(db.off_found_elsewhere(ext_lid));
    assert!(!db.off_found_elsewhere(ext_lid));
    db.stop_watches();
    db.close().unwrap();

    // `close_at_exit` inside an active `transact_scoped`: aborts thread-local txn and returns immediately
    // without waiting on its own OpGuard (`< 2s` kills `in_self_txn || in_self_read_scope` -> `&&`).
    let dir_tx = tempfile::tempdir().unwrap();
    let db_tx = Database::open(dir_tx.path(), OpenOptions::default()).unwrap();
    let t_tx = std::time::Instant::now();
    let res_tx = db_tx.transact_scoped(TransactOptions::default(), || {
        assert_eq!(db_tx.close().unwrap_err().code, ErrorCode::InvalidArgument);
        db_tx.close_at_exit(Duration::from_secs(5)).expect("close_at_exit inside txn must return Ok(())");
        Ok(())
    });
    assert_eq!(res_tx.unwrap_err().code, ErrorCode::Internal, "outer commit must fail after close_at_exit");
    assert!(t_tx.elapsed() < Duration::from_secs(2), "close_at_exit inside txn must not wait for 5s drain timeout");

    // `close_at_exit` inside an active `read_scoped`: skips waiting on own OpGuard immediately.
    let dir_ro = tempfile::tempdir().unwrap();
    let db_ro = Database::open(dir_ro.path(), OpenOptions::default()).unwrap();
    let t_ro = std::time::Instant::now();
    db_ro
        .read_scoped(|_| {
            assert_eq!(db_ro.close().unwrap_err().code, ErrorCode::ReadOnly);
            db_ro.close_at_exit(Duration::from_secs(5))?;
            Ok(())
        })
        .unwrap();
    assert!(
        t_ro.elapsed() < Duration::from_secs(2),
        "close_at_exit inside read_scoped must not wait for 5s drain timeout"
    );
}

#[test]
fn set_embeddings_batch_notifies_watches_and_enforces_scope_guards() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions { unsafe_test_no_sync: true, ..Default::default() }).unwrap();
    let schema: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Doc": {
                "fields": { "body": { "type": "string" } },
                "indexes": { "emb": { "kind": "vector", "fields": ["body"], "dims": 4 } }
            }
        }
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();
    db.execute_batch(&[
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d1".into()),
            fields: vec![("body".into(), CanonicalValue::String("a".into()))],
        },
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d2".into()),
            fields: vec![("body".into(), CanonicalValue::String("b".into()))],
        },
    ])
    .unwrap();

    // Empty batch is a clean no-op after scope checks.
    let seq_before = db.store.committed().unwrap();
    db.set_embeddings_batch(&[]).unwrap();
    assert_eq!(db.store.committed().unwrap(), seq_before, "empty batch must not execute a maintenance commit");

    // Refused inside read_scoped.
    let v1 = [vec![1.0f32, 0.0, 0.0, 0.0]];
    let v2 = [vec![0.0f32, 1.0, 0.0, 0.0]];
    db.read_scoped(|_| {
        assert_eq!(db.set_embeddings_batch(&[("emb", "d1", &v1)]).unwrap_err().code, ErrorCode::ReadOnly);
        Ok(())
    })
    .unwrap();

    // Register a vector query watch and verify `set_embeddings_batch` wakes it in 1 maintenance commit!
    let q_vec = QuerySpec {
        source: crate::protocol::QuerySource::Type { type_name: "Doc".into(), include_trashed: false },
        steps: vec![crate::protocol::QueryStep::Score {
            spec: crate::protocol::QueryScore::VectorNear {
                index: "emb".into(),
                vector: vec![1.0, 0.0, 0.0, 0.0],
                top_k: 5,
            },
        }],
        terminal: Some(crate::protocol::QueryTerminal::Ids),
        explain: false,
    };
    let (wid, init_ans) = db.register_query_watch(&q_vec, WatchPolicy::default(), db.watch_clock_ms()).unwrap();
    assert!(matches!(init_ans.body, crate::protocol::QueryAnswerBody::Ids { ref ids } if ids.is_empty()));
    assert!(db.watches_settled());

    db.set_embeddings_batch(&[("emb", "d1", &v1), ("emb", "d2", &v2)]).unwrap();
    assert_eq!(
        db.store.committed().unwrap().place(),
        seq_before.place() + 1,
        "batch must execute as a single maintenance write"
    );
    assert!(!db.watches_settled());
    let due_at = db.watch_clock_ms() + 1_000;
    assert_eq!(
        db.next_due_watch(due_at, 0).watch_id,
        Some(wid),
        "vector watch must become due after set_embeddings_batch"
    );
    let (rerun_ans, changed) = db.rerun_query_watch(wid, &q_vec, due_at, 1).unwrap();
    assert!(changed);
    assert!(matches!(rerun_ans.body, crate::protocol::QueryAnswerBody::Ids { ref ids } if ids.len() == 2));
    assert!(db.watches_settled());
    assert!(db.check(None).unwrap().is_clean());
    db.close().unwrap();
}

#[test]
fn replace_with_and_clear_reset_projection_build_failure_counters() {
    use elmdb_storage::{DbFlags, KvMut, KvStore};

    let make_building_corrupt_db = |path: &std::path::Path| {
        let d = Database::open(path, OpenOptions::default()).unwrap();
        let s1: Schema = serde_json::from_value(serde_json::json!({
            "types": { "Doc": { "fields": { "title": { "type": "string" } } } }
        }))
        .unwrap();
        d.set_schema(&s1).unwrap();
        d.execute_batch(&[WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d1".into()),
            fields: vec![("title".into(), CanonicalValue::String("ok".into()))],
        }])
        .unwrap();
        // Add deferred index (`BuildPolicy::DeferredWatermark` default -> `BuildState::Building`).
        let s2: Schema = serde_json::from_value(serde_json::json!({
            "types": {
                "Doc": {
                    "fields": { "title": { "type": "string" } },
                    "indexes": { "by_title": { "kind": "value", "fields": ["title"] } }
                }
            }
        }))
        .unwrap();
        d.set_schema(&s2).unwrap();
        // Corrupt `EntityKey(1)` in `entities` so `drive_background_work` hits non-deterministic `ErrorCode::Corrupted`.
        let mut w = d.store.begin_write().unwrap();
        let ent_db = w.open_subdb("entities", DbFlags::INTEGER_KEY).unwrap();
        w.put(ent_db, &1u64.to_ne_bytes(), b"bad").unwrap();
        w.commit().unwrap();
        d
    };

    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let db_a = make_building_corrupt_db(dir_a.path());
    let db_b = make_building_corrupt_db(dir_b.path());
    db_b.close().unwrap();

    // Two strikes on `db_a` (`IndexId(1)` at `built_up_to = EntityKey(0)`): both return `Err(Corrupted)`.
    assert_eq!(db_a.drive_background_work(10).unwrap_err().code, ErrorCode::Corrupted);
    assert_eq!(db_a.drive_background_work(10).unwrap_err().code, ErrorCode::Corrupted);

    // Replace `db_a` with `dir_b` (which ALSO has `IndexId(1)` at `built_up_to = EntityKey(0)`):
    // `rebuild_engine_after_replacement` MUST clear `build_failures` so strike 1 on the replaced DB
    // returns `Err(Corrupted)` rather than prematurely degrading on stale strike 3!
    db_a.replace_with(dir_b.path()).unwrap();
    assert_eq!(
        db_a.drive_background_work(10).unwrap_err().code,
        ErrorCode::Corrupted,
        "replace_with must reset non-deterministic build failure strikes"
    );
    db_a.close().unwrap();
}

#[test]
fn pre_resolve_source_ids_batches_multi_id_sources_and_skips_singleton_or_type() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions { unsafe_test_no_sync: true, ..Default::default() }).unwrap();
    let s: Schema = serde_json::from_value(serde_json::json!({
        "types": { "Doc": { "fields": { "t": { "type": "string", "optional": true } } } }
    }))
    .unwrap();
    db.set_schema(&s).unwrap();
    db.execute_batch(&[
        WireOp::Create { type_name: "Doc".into(), external_id: Some("d2".into()), fields: vec![] },
        WireOp::Create { type_name: "Doc".into(), external_id: Some("d1".into()), fields: vec![] },
    ])
    .unwrap();
    let k1 = db.get_row("d1").unwrap().unwrap().key;
    let k2 = db.get_row("d2").unwrap().unwrap().key;

    use crate::protocol::{QueryAnswerBody, QueryTerminal};
    let query = |source, terminal| QuerySpec { source, terminal: Some(terminal), steps: vec![], explain: false };
    let multi = query(
        QuerySource::Ids { ids: vec!["d2".into(), "missing".into(), "d1".into(), "d2".into()] },
        QueryTerminal::Ids,
    );
    let answer = db.execute_query_spec(&multi, ExecBudgets::default()).unwrap();
    assert!(matches!(answer.body, QueryAnswerBody::Ids { ids } if ids == ["d2", "d1", "d2"]));
    let missing =
        query(QuerySource::Ids { ids: (0..1024).map(|i| format!("missing-{i}")).collect() }, QueryTerminal::Count);
    let tight = ExecBudgets { max_heap_bytes: 4096, ..Default::default() };
    assert_eq!(db.execute_query_spec(&missing, tight).unwrap_err().code, ErrorCode::ResourceLimit);
    let count = db.execute_query_spec(&missing, ExecBudgets::default()).unwrap();
    assert!(matches!(count.body, QueryAnswerBody::Count { count: 0 }));

    let eng = db.enter_op().unwrap();
    let dbs = eng.dbs();
    eng.with_read_pinned(|ro, schema| {
        for source in [
            QuerySource::Type { type_name: "Doc".into(), include_trashed: false },
            QuerySource::Ids { ids: vec![] },
            QuerySource::Ids { ids: vec!["d1".into()] },
        ] {
            let single = query(source, QueryTerminal::Ids);
            assert!(QueryIds::new(&single, ExecBudgets::default(), false)?.source.is_empty());
        }
        // All four occurrences need a key slot while compiling, including
        // the miss. Only a watch also retains point-dependency slots.
        let keys = 4 * size_of::<EntityKey>();
        for watch in [false, true] {
            let peak = 4 * size_of::<SourceId>() + keys + if watch { keys } else { 0 };
            let budgets = |max_heap_bytes| ExecBudgets { max_heap_bytes, ..Default::default() };
            assert!(
                matches!(QueryIds::new(&multi, budgets(peak - 1), watch), Err(e) if e.code == ErrorCode::ResourceLimit)
            );
            let lookup = QueryIds::new(&multi, budgets(peak), watch)?;
            assert_eq!(lookup.compile_budget.max_heap_bytes, keys);
            assert_eq!(lookup.execution_budget.max_heap_bytes, 0);
        }
        let lookup = QueryIds::new(&multi, ExecBudgets::default(), false)?;
        assert_eq!(lookup.source.len(), 3);
        let (_, seed) = lookup.compile(ro, &dbs, schema, &[], None)?;
        assert_eq!(seed.len(), 2);
        assert!(seed.iter().any(|id| id.key == Some(k1) && id.name == Some("d1")));
        assert!(seed.iter().any(|id| id.key == Some(k2) && id.name == Some("d2")));
        let scalar = query(multi.source.clone(), QueryTerminal::Count);
        let lookup = QueryIds::new(&scalar, ExecBudgets::default(), false)?;
        assert_eq!(
            lookup.execution_budget.max_heap_bytes,
            ExecBudgets::default().max_heap_bytes - 4 * size_of::<EntityKey>()
        );
        let (_, seed) = lookup.compile(ro, &dbs, schema, &[], None)?;
        assert_eq!(seed.capacity(), 0);

        // Exercise the trait's default batched reader. It calls get per name,
        // so cancellation can be requested synchronously during the first lookup.
        use elmdb_storage::{KvBytes, SubDbHandle};
        use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
        struct CancelRead<'a, R>(&'a R, AtomicBool);
        impl<R: KvRead> KvRead for CancelRead<'_, R> {
            type Cursor<'a>
                = R::Cursor<'a>
            where
                Self: 'a;
            fn get(&self, db: SubDbHandle, key: &[u8]) -> std::result::Result<Option<KvBytes<'_>>, StorageError> {
                assert!(!self.1.swap(true, AtomicOrdering::Relaxed), "read past cancellation");
                self.0.get(db, key)
            }
            fn cursor(&self, db: SubDbHandle) -> std::result::Result<Self::Cursor<'_>, StorageError> {
                self.0.cursor(db)
            }
            fn entries(&self, db: SubDbHandle) -> std::result::Result<u64, StorageError> {
                self.0.entries(db)
            }
            fn txnid(&self) -> u64 {
                self.0.txnid()
            }
            fn open_subdb_existing(
                &self,
                name: &str,
                flags: DbFlags,
            ) -> std::result::Result<Option<SubDbHandle>, StorageError> {
                self.0.open_subdb_existing(name, flags)
            }
        }
        let cancelled = CancelRead(ro, AtomicBool::new(false));
        let budgets = ExecBudgets { cancel: Some(&cancelled.1), ..Default::default() };
        let mut lookup = QueryIds::new(&missing, budgets, false)?;
        assert_eq!(lookup.resolve(&cancelled, &dbs).unwrap_err().code, ErrorCode::Cancelled);

        // A dense graph needs only an optional name per key. The final
        // key is missing, so its slot must stay empty.
        let after = EntityKey(k1.0 + 1);
        let dense = elmdb_query::QueryResult::GraphGroups(vec![vec![k1, after, k2]]);
        let peak = 4 * size_of::<EntityKey>() + 3 * size_of::<Option<String>>() + "d1d2".len();
        let prefetch_dense = |remaining: &mut usize| {
            super::prefetch_unresolved_ext_ids_in_txn(
                ro,
                &dbs,
                &dense,
                FxHashMap::default(),
                Vec::new(),
                remaining,
                ExecBudgets::default(),
            )
        };
        let mut short = peak - 1;
        assert!(matches!(prefetch_dense(&mut short), Err(e) if e.code == ErrorCode::ResourceLimit));
        let mut exact = peak;
        let mut pref = prefetch_dense(&mut exact)?;
        assert!(matches!(&pref.sorted, PrefetchedRows::Dense { .. }));
        assert_eq!(exact, 4 * size_of::<EntityKey>());
        assert_eq!(pref.resolve(EntityKey(0)), None);
        assert_eq!(pref.resolve(EntityKey(u64::MAX)), None);
        assert_eq!(pref.resolve(after), None);
        assert_eq!(pref.resolve(k1).as_deref(), Some("d1"));
        assert_eq!(pref.resolve(k1), None);
        assert_eq!(pref.resolve(k2).as_deref(), Some("d2"));

        let mut remaining = ExecBudgets::default().max_heap_bytes;
        // Direct unit coverage for `prefetch_unresolved_ext_ids_in_txn` & `PrefetchedExtIds::resolve`
        // across `take_once` (`GraphPpr`, `GraphTopo`, `GraphGroups`) vs shared (`Ids`), `from_plan`,
        // source seeds (plan takes precedence), `sorted` binary search, and missing keys.
        for graph_res in [
            elmdb_query::QueryResult::GraphPpr(elmdb_query::PprResult {
                scores: vec![(k1, 0.5), (k2, 0.5), (EntityKey(999_999), 0.0)],
                converged: true,
                iterations: 1,
            }),
            elmdb_query::QueryResult::GraphTopo(elmdb_query::TopoResult {
                order: vec![k1, k2, EntityKey(999_999)],
                cycles: 0,
            }),
            elmdb_query::QueryResult::GraphGroups(vec![vec![k1], vec![k2, EntityKey(999_999)]]),
        ] {
            let mut from_plan = FxHashMap::default();
            from_plan.insert(k1, "from-plan-d1".into());
            let seed = vec![SourceId { key: Some(k1), name: Some("from-seed-ignored") }];
            let mut pref = super::prefetch_unresolved_ext_ids_in_txn(
                ro,
                &dbs,
                &graph_res,
                from_plan,
                seed,
                &mut remaining,
                ExecBudgets::default(),
            )?;
            assert!(matches!(&pref.sorted, PrefetchedRows::Sparse(_)));
            assert_eq!(pref.resolve(k1).as_deref(), Some("from-plan-d1"));
            assert_eq!(pref.resolve(k1), None, "take_once must move from_plan entry on first resolve");
            assert_eq!(pref.resolve(k2).as_deref(), Some("d2"));
            assert_eq!(pref.resolve(k2), None, "take_once must move sorted entry on first resolve");
            assert_eq!(pref.resolve(EntityKey(999_999)), None);
        }

        let ids_res = elmdb_query::QueryResult::Ids(vec![k1, k2, k1, k2, EntityKey(999_999)]);
        // The seed covers both occurrences of k1. The three remaining
        // occurrences occupy four scratch slots, then dedup to two result
        // slots. Only k2 contributes an owned name. Scratch is refunded.
        let scratch = 4 * size_of::<EntityKey>();
        let retained = 2 * size_of::<(EntityKey, Option<String>)>() + "d2".len();
        let peak = scratch + retained;
        let prefetch = |remaining: &mut usize| {
            let seed = vec![SourceId { key: Some(k1), name: Some("seeded-d1") }];
            super::prefetch_unresolved_ext_ids_in_txn(
                ro,
                &dbs,
                &ids_res,
                FxHashMap::default(),
                seed,
                remaining,
                ExecBudgets::default(),
            )
        };
        for limit in [size_of::<EntityKey>(), peak - 1] {
            let mut short = limit;
            assert!(matches!(prefetch(&mut short), Err(e) if e.code == ErrorCode::ResourceLimit));
            assert_eq!(short, limit);
        }
        let mut exact = peak;
        let mut pref_shared = prefetch(&mut exact)?;
        assert_eq!(exact, scratch);
        assert_eq!(pref_shared.resolve(k1).as_deref(), Some("seeded-d1"));
        assert_eq!(pref_shared.resolve(k1).as_deref(), Some("seeded-d1"), "shared Ids must clone repeatedly");
        assert_eq!(pref_shared.resolve(k2).as_deref(), Some("d2"));
        assert_eq!(pref_shared.resolve(k2).as_deref(), Some("d2"), "shared Ids must clone sorted entry repeatedly");
        assert_eq!(pref_shared.resolve(EntityKey(999_999)), None);

        // Cover every remaining `QueryResult` arm (`Rows` fields+extra, `Hits` key+row, `MinMax` min+max,
        // `GroupCounts`, `Groups` key+member, `Degrees`, and nested `Array`/`Object` `EntityRef`s)!
        let make_proj_row = |ref_k: EntityKey, extra_k: EntityKey| elmdb_query::ProjectedRow {
            key: k1,
            id: "d1".into(),
            type_id: elmdb_engine::TypeId(1),
            trashed: false,
            fields: BTreeMap::from([(
                elmdb_engine::FieldId(1),
                CanonicalValue::Array(vec![CanonicalValue::EntityRef(ref_k.0)]),
            )]),
            extra: BTreeMap::from([(
                "extRef".into(),
                CanonicalValue::Object(vec![("nested".into(), CanonicalValue::EntityRef(extra_k.0))]),
            )]),
        };
        for (res_arm, expected_k1, expected_k2) in [
            (elmdb_query::QueryResult::Rows(vec![make_proj_row(k1, k2)]), Some("d1"), Some("d2")),
            (
                elmdb_query::QueryResult::Hits(vec![elmdb_query::HitOutput {
                    key: k1,
                    score: 1.0,
                    row: Some(make_proj_row(k2, k2)),
                    highlights: None,
                }]),
                Some("d1"),
                Some("d2"),
            ),
            (
                elmdb_query::QueryResult::MinMax {
                    min: Some(CanonicalValue::EntityRef(k1.0)),
                    max: Some(CanonicalValue::EntityRef(k2.0)),
                },
                Some("d1"),
                Some("d2"),
            ),
            (elmdb_query::QueryResult::GroupCounts(vec![(CanonicalValue::EntityRef(k2.0), 3)]), None, Some("d2")),
            (
                elmdb_query::QueryResult::Groups(vec![(CanonicalValue::EntityRef(k1.0), vec![k2])]),
                Some("d1"),
                Some("d2"),
            ),
            (elmdb_query::QueryResult::Degrees(vec![(k2, 4)]), None, Some("d2")),
        ] {
            let mut pref_arm = super::prefetch_unresolved_ext_ids_in_txn(
                ro,
                &dbs,
                &res_arm,
                FxHashMap::default(),
                Vec::new(),
                &mut remaining,
                ExecBudgets::default(),
            )?;
            assert_eq!(pref_arm.resolve(k1).as_deref(), expected_k1);
            assert_eq!(pref_arm.resolve(k2).as_deref(), expected_k2);
            assert_eq!(pref_arm.resolve(k2).as_deref(), expected_k2);
        }
        Ok(())
    })
    .unwrap();
    drop(eng);
    db.close().unwrap();
}

#[test]
fn database_open_existing_rejects_missing_and_raw_hardwood_and_opens_initialized() {
    let tmp = tempfile::tempdir().unwrap();
    let opts = OpenOptions { unsafe_test_no_sync: true, ..OpenOptions::default() };

    // 1. Missing directory fails closed with `NoDatabase` without creating directory.
    let missing = tmp.path().join("missing-db");
    let err_missing = match Database::open_existing(&missing, opts.clone()) {
        Ok(_) => panic!("expected NoDatabase on missing dir"),
        Err(e) => e,
    };
    assert_eq!(err_missing.code, ErrorCode::NoDatabase);
    assert!(!missing.exists());

    // 2. Raw hardwood store without elmdb `meta` fails closed with `NoDatabase`.
    let raw_hw = tmp.path().join("raw-hw");
    let raw_store = HardwoodKvStore::open_with_options(&raw_hw, false, None, true, None).unwrap();
    raw_store.close();
    let err_raw = match Database::open_existing(&raw_hw, opts.clone()) {
        Ok(_) => panic!("expected NoDatabase on raw hardwood store without elmdb meta"),
        Err(e) => e,
    };
    assert_eq!(err_raw.code, ErrorCode::NoDatabase);

    // 3. Initialized elmdb directory opens writable via `Database::open_existing`.
    let valid_dir = tmp.path().join("valid-db");
    let db = Database::open(&valid_dir, opts.clone()).unwrap();
    db.close().unwrap();

    let reopened = Database::open_existing(&valid_dir, opts).unwrap();
    assert!(!reopened.is_read_only());
    reopened.close().unwrap();
}

#[test]
fn explicit_rerun_cannot_retarget_a_stored_watch() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let schema = serde_json::from_value(serde_json::json!({
        "types":{"Doc":{"fields":{}},"Other":{"fields":{}}}
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();
    let query = |name: &str| -> QuerySpec {
        serde_json::from_value(serde_json::json!({
            "source":{"kind":"type","typeName":name},"steps":[],"terminal":{"kind":"ids"}
        }))
        .unwrap()
    };
    let policy = WatchPolicy { min_gap_ms: 0, adaptive_multiplier: 0, ..WatchPolicy::default() };
    let (id, _) = db.register_query_watch(&query("Doc"), policy, 100).unwrap();
    let add = |ty: &str, key: &str| {
        db.execute_batch(&[WireOp::Create { type_name: ty.into(), external_id: Some(key.into()), fields: vec![] }])
            .unwrap();
    };
    add("Doc", "d");
    assert_eq!(db.next_due_watch(200, 0).watch_id, Some(id));
    let err = db.rerun_query_watch(id, &query("Other"), 200, 1).unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidArgument);
    let DrainDueWatch::Ran { answer, changed, .. } = db.drain_due_watch(1_000, 0, Some(1)) else {
        panic!("the rejected claim must be requeued")
    };
    assert!(changed);
    assert_eq!(answer.into_json().body, crate::QueryAnswerBody::Ids { ids: vec!["d".into()] });
    add("Other", "o");
    assert!(db.watches_settled());
    add("Doc", "e");
    assert!(!db.watches_settled());
    let (ans, changed) = db.rerun_query_watch(id, &query("Doc"), 1_100, 1).unwrap();
    assert!(changed);
    assert_eq!(ans.body, crate::QueryAnswerBody::Ids { ids: vec!["d".into(), "e".into()] });
    assert!(db.watches_settled());
}

#[test]
fn replacement_between_adoption_and_reload_preserves_typed_hook_bindings() {
    let dir = tempfile::tempdir().unwrap();
    let live = dir.path().join("live");
    let src = dir.path().join("src");
    let db = Database::open(&live, Default::default()).unwrap();
    let sibling = Database::open(&live, Default::default()).unwrap();
    let other = Database::open(&src, Default::default()).unwrap();
    let schema: Schema = serde_json::from_value(serde_json::json!({"types":{"Note":{"fields":{}}}})).unwrap();
    db.set_schema(&schema).unwrap();
    other.set_schema(&schema).unwrap();
    other.sync().unwrap();
    let mut wants = TypeMask::empty();
    wants.insert(db.schema().unwrap().type_by_name("Note").unwrap().id);
    let hook = db.register_host_before_commit(wants, Arc::new(|_| Ok(None))).unwrap();
    sibling.replace_with(&src).unwrap();
    let first = db.replaced_elsewhere().unwrap().unwrap();
    db.lifecycle
        .with_exclusive_replace(|old| {
            old.validate_hook_adoption(first, true)?;
            assert!(db.store.adopt_replacement(first).unwrap());
            sibling.replace_with(&src)?;
            let Err(error) = db.rebuild_engine_after_replacement(old, first) else {
                panic!("adopted a different epoch")
            };
            assert_eq!(error.code, ErrorCode::DataReplaced);
            Ok((None, ()))
        })
        .unwrap();
    let second = db.replaced_elsewhere().unwrap().unwrap();
    assert_eq!(db.adopt_replacement(second).unwrap_err().code, ErrorCode::DataReplaced);
    assert!(db.unregister_before_commit(hook));
    assert!(db.adopt_replacement(second).unwrap());
}

#[test]
fn read_only_barriers_advance_before_the_old_snapshot_expires() {
    let dir = tempfile::tempdir().unwrap();
    let writer = Database::open(dir.path(), Default::default()).unwrap();
    writer.set_counter("value", 1).unwrap();
    let db = Database::open(dir.path(), OpenOptions { read_only: true, ..Default::default() }).unwrap();
    assert_eq!(db.get_counter("value").unwrap(), 1);
    writer.set_counter("value", 2).unwrap();
    assert_eq!(db.last_commit().unwrap(), writer.last_commit().unwrap());
    assert_eq!(db.get_counter("value").unwrap(), 2);
    writer.set_counter("value", 3).unwrap();
    db.catch_up_cross_process(1).unwrap();
    assert_eq!(db.get_counter("value").unwrap(), 3);
}

#[test]
fn opposite_worker_reads_do_not_wait_on_each_others_actors() {
    let dir = tempfile::tempdir().unwrap();
    let a = Arc::new(Database::open(dir.path().join("a"), Default::default()).unwrap());
    let b = Arc::new(Database::open(dir.path().join("b"), Default::default()).unwrap());
    let gate = Arc::new(std::sync::Barrier::new(2));
    let (tx, rx) = std::sync::mpsc::channel();
    let mut workers = Vec::new();
    for (outer, inner) in [(&a, &b), (&b, &a)] {
        let (outer, inner, gate, tx) = (Arc::clone(outer), Arc::clone(inner), Arc::clone(&gate), tx.clone());
        workers.push(std::thread::spawn(move || {
            let check = || {
                gate.wait();
                assert_eq!(inner.get_row("key").unwrap_err().code, ErrorCode::InvalidArgument);
                assert_eq!(inner.last_commit().unwrap_err().code, ErrorCode::InvalidArgument);
                Ok(())
            };
            outer.read_scoped(|_| check()).unwrap();
            outer.transact_scoped(Default::default(), check).unwrap();
            tx.send(()).unwrap();
        }));
    }
    drop(tx);
    for _ in 0..2 {
        rx.recv_timeout(Duration::from_secs(10)).unwrap();
    }
    for worker in workers {
        worker.join().unwrap();
    }
}

/// A database with one `Doc` type and a vector index on each of two fields.
fn open_two_vector_indexes(dir: &std::path::Path) -> Database {
    let db = Database::open(dir, OpenOptions { unsafe_test_no_sync: true, ..Default::default() }).unwrap();
    let schema: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Doc": {
                "fields": { "title": { "type": "string" }, "body": { "type": "string" } },
                "indexes": {
                    "titleEmb": { "kind": "vector", "fields": ["title"], "dims": 2 },
                    "bodyEmb": { "kind": "vector", "fields": ["body"], "dims": 2 }
                }
            }
        }
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();
    db
}

fn create_doc(id: &str) -> WireOp {
    WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some(id.into()),
        fields: vec![
            ("title".into(), CanonicalValue::String("t".into())),
            ("body".into(), CanonicalValue::String("b".into())),
        ],
    }
}

fn near(index: &str) -> QuerySpec {
    QuerySpec {
        source: crate::protocol::QuerySource::Type { type_name: "Doc".into(), include_trashed: false },
        steps: vec![crate::protocol::QueryStep::Score {
            spec: crate::protocol::QueryScore::VectorNear { index: index.into(), vector: vec![1.0, 0.0], top_k: 5 },
        }],
        terminal: Some(crate::protocol::QueryTerminal::Ids),
        explain: false,
    }
}

fn near_ids(db: &Database, index: &str) -> Vec<String> {
    match db.execute_query_spec(&near(index), ExecBudgets::default()).unwrap().body {
        crate::protocol::QueryAnswerBody::Ids { ids } => ids,
        other => panic!("expected ids, got {other:?}"),
    }
}

/// Claims every due watch.
fn due_watches(db: &Database) -> Vec<WatchId> {
    let mut due = Vec::new();
    let now = db.watch_clock_ms() + 60_000;
    while let Some(id) = db.next_due_watch(now, 0).watch_id {
        due.push(id);
    }
    due.sort_unstable();
    due
}

#[test]
fn an_embedding_batch_wakes_the_watches_of_every_index_it_writes() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_two_vector_indexes(dir.path());
    db.execute_batch(&[create_doc("d")]).unwrap();
    let watch = |index| db.register_query_watch(&near(index), WatchPolicy::default(), db.watch_clock_ms()).unwrap().0;
    let mut watches = vec![watch("titleEmb"), watch("bodyEmb")];
    watches.sort_unstable();

    let v = [vec![1.0f32, 0.0]];
    db.set_embeddings_batch(&[("titleEmb", "d", &v), ("bodyEmb", "d", &v)]).unwrap();
    assert_eq!(due_watches(&db), watches);
}

#[test]
fn an_entity_and_its_embedding_commit_together() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_two_vector_indexes(dir.path());
    let hook_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&hook_calls);
    db.register_host_before_commit(
        elmdb_engine::TypeMask::all(),
        Arc::new(move |_: &HostHookDelta| {
            counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(None)
        }),
    )
    .unwrap();
    let title_watch =
        db.register_query_watch(&near("titleEmb"), WatchPolicy::default(), db.watch_clock_ms()).unwrap().0;
    let v = [vec![1.0f32, 0.0]];

    let committed = db
        .transact_scoped_receipt(TransactOptions::default(), || {
            db.execute_batch(&[create_doc("d")])?;
            db.set_embeddings("titleEmb", "d", &v)?;
            assert_eq!(near_ids(&db, "titleEmb"), ["d"], "the unit reads its own embedding");
            Ok(())
        })
        .unwrap();
    assert!(committed.seq.is_some());
    assert_eq!(near_ids(&db, "titleEmb"), ["d"]);
    assert_eq!(due_watches(&db), [title_watch]);
    assert_eq!(hook_calls.load(std::sync::atomic::Ordering::Relaxed), 1, "only the created row runs the hook");

    // A unit that writes nothing but an embedding still commits, and reports no entity change.
    let position = ChangedPosition::at(u64_to_seq(committed.seq.unwrap()));
    let only =
        db.transact_scoped_receipt(TransactOptions::default(), || db.set_embeddings("bodyEmb", "d", &v)).unwrap();
    assert!(only.seq > committed.seq);
    assert_eq!(near_ids(&db, "bodyEmb"), ["d"]);
    assert_eq!(hook_calls.load(std::sync::atomic::Ordering::Relaxed), 1);
    assert!(db.changed_since(&["Doc"], &position, 10).unwrap().ids.is_empty());
    assert!(db.check(None).unwrap().is_clean());
}

#[test]
fn a_write_to_one_index_leaves_the_watches_of_another_alone() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_two_vector_indexes(dir.path());
    db.execute_batch(&[create_doc("d"), create_doc("e")]).unwrap();
    let title_watch =
        db.register_query_watch(&near("titleEmb"), WatchPolicy::default(), db.watch_clock_ms()).unwrap().0;
    for doc in ["d", "e"] {
        db.set_embeddings("bodyEmb", doc, &[vec![1.0f32, 0.0]]).unwrap();
        assert_eq!(db.drain_vector_pending("bodyEmb", 10).unwrap(), 1);
        assert!(due_watches(&db).is_empty(), "the title index did not change");
    }
    db.set_embeddings("titleEmb", "d", &[vec![1.0f32, 0.0]]).unwrap();
    assert_eq!(due_watches(&db), [title_watch]);
}

#[test]
fn a_rolled_back_unit_leaves_no_embedding_and_wakes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_two_vector_indexes(dir.path());
    db.execute_batch(&[create_doc("d")]).unwrap();
    db.register_query_watch(&near("titleEmb"), WatchPolicy::default(), db.watch_clock_ms()).unwrap();
    let v = [vec![1.0f32, 0.0]];
    let fail = || ElmdbError::new(ErrorCode::ValidationFailed, "caller gave up");

    let outer: Result<()> = db.transact_scoped(TransactOptions::default(), || {
        db.set_embeddings("titleEmb", "d", &v)?;
        Err(fail())
    });
    assert_eq!(outer.unwrap_err().code, ErrorCode::ValidationFailed);
    assert!(near_ids(&db, "titleEmb").is_empty());
    assert!(due_watches(&db).is_empty());

    // A failed savepoint drops its embedding and keeps the rest of the unit.
    db.transact_scoped(TransactOptions::default(), || {
        db.set_embeddings("bodyEmb", "d", &v)?;
        let inner: Result<()> = db.transact_scoped(TransactOptions::default(), || {
            db.set_embeddings("titleEmb", "d", &v)?;
            Err(fail())
        });
        assert!(inner.is_err());
        // One bad entry undoes the whole call.
        let wrong_dims = [vec![1.0f32]];
        assert!(db.set_embeddings_batch(&[("titleEmb", "d", &v), ("titleEmb", "d", &wrong_dims)]).is_err());
        Ok(())
    })
    .unwrap();
    assert!(near_ids(&db, "titleEmb").is_empty());
    assert_eq!(near_ids(&db, "bodyEmb"), ["d"]);
    assert!(due_watches(&db).is_empty(), "the title index did not change");
    assert!(db.check(None).unwrap().is_clean());
}

#[test]
fn an_embedding_written_after_its_source_field_survives_the_unit() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_two_vector_indexes(dir.path());
    db.execute_batch(&[create_doc("d")]).unwrap();
    let v = [vec![1.0f32, 0.0]];
    let retitle = |title: &str| {
        db.execute_batch(&[WireOp::Patch {
            target: EntityTarget::ExternalId("d".into()),
            fields: vec![("title".into(), CanonicalValue::String(title.into()))],
        }])
    };
    db.transact_scoped(TransactOptions::default(), || {
        retitle("new")?;
        db.set_embeddings("titleEmb", "d", &v)
    })
    .unwrap();
    assert_eq!(near_ids(&db, "titleEmb"), ["d"]);
    db.transact_scoped(TransactOptions::default(), || {
        db.set_embeddings("titleEmb", "d", &v)?;
        retitle("newer").map(|_| ())
    })
    .unwrap();
    assert!(near_ids(&db, "titleEmb").is_empty(), "a later edit of the source field retires the embedding");
}

#[test]
fn purging_an_archived_type_tells_how_many_entities_it_destroyed() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_two_vector_indexes(dir.path());
    db.execute_batch(&["a", "b", "c"].map(create_doc)).unwrap();
    db.execute_batch(&[WireOp::Trash { target: EntityTarget::ExternalId("c".into()) }]).unwrap();
    let without = serde_json::from_value(serde_json::json!({ "types": { "Other": {} } })).unwrap();
    db.set_schema(&without).unwrap();
    assert_eq!(db.purge_archived("Doc").unwrap(), 3, "one in the trash counts too");
    assert!(db.get_row("a").unwrap().is_none());
    assert_eq!(db.purge_archived("Doc").unwrap(), 0, "nothing is left to destroy");
}

// `tests/vector_maintenance_bound.rs` sees a whole compaction through, which takes more vectors than fit here.
#[test]
fn a_compaction_step_wakes_the_watches_of_its_index_if_it_gives_searches_another_graph() {
    for (switched_graph, committed) in [(true, true), (false, true), (true, false)] {
        let dir = tempfile::tempdir().unwrap();
        let db = open_two_vector_indexes(dir.path());
        db.execute_batch(&[create_doc("d")]).unwrap();
        db.set_embeddings("titleEmb", "d", &[vec![1.0, 0.0]]).unwrap();
        let watch =
            |index| db.register_query_watch(&near(index), WatchPolicy::default(), db.watch_clock_ms()).unwrap().0;
        let (title_watch, _) = (watch("titleEmb"), watch("bodyEmb"));
        // The commit of a step, here one that only drains, which nobody is told of yet.
        let eng = db.enter_op().unwrap();
        let index = eng.schema().indexes.iter().find(|index| index.name == "titleEmb").unwrap().id;
        let (_, receipt) = elmdb_vec::drain_pending_batch_with_receipt(&eng, index, 1).unwrap();
        drop(eng);
        assert!(receipt.is_some());
        let step = elmdb_vec::CompactStep { switched_graph, needs_compaction: false };
        db.notify_compact_step(index, step, receipt.filter(|_| committed), db.watch_clock_ms());
        let expected = if switched_graph && committed { vec![title_watch] } else { vec![] };
        assert_eq!(due_watches(&db), expected, "{switched_graph} {committed}");
    }
}

#[test]
fn a_wire_batch_has_a_commit_of_its_own_only_outside_a_transaction() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_two_vector_indexes(dir.path());
    let batch = |id: &str| elmdb_wire::encode_batch(&[create_doc(id)]);
    let alone = db.execute_wire_batch(&batch("a")).unwrap();
    assert_eq!(alone.created_ids, ["a"]);
    let first = alone.commit_seq.expect("it committed");
    let within = db.transact_scoped(TransactOptions::default(), || db.execute_wire_batch(&batch("b"))).unwrap();
    assert_eq!(within.created_ids, ["b"]);
    assert_eq!(within.commit_seq, None, "the transaction may still be given up");
    assert_eq!(db.execute_wire_batch(&batch("c")).unwrap().commit_seq, Some(first + 2));
}
