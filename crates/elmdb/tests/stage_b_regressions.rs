//! Stage B failing-test-first regression suite for `elmdb` (`C1`, `C2` watch, `H6`, `M7`).

use elmdb::{
    BackupInto, BuildPolicy, CanonicalValue, ChangedPosition, Database, DrainDueWatch, Error, ErrorCode, OpenOptions,
    QuerySpec, Schema, TransactOptions, WatchPolicy, WireOp,
};
use elmdb_hardwood::u64_to_seq;
use tempfile::tempdir;

fn item_schema() -> Schema {
    serde_json::from_value(serde_json::json!({
        "types": {
            "Item": {
                "fields": {
                    "title": { "type": "string" }
                }
            }
        }
    }))
    .unwrap()
}

fn item_count_query() -> QuerySpec {
    serde_json::from_value(serde_json::json!({
        "source": { "kind": "type", "typeName": "Item" },
        "stages": [],
        "terminal": { "kind": "count" }
    }))
    .unwrap()
}

#[test]
fn c1a_false_durability_prevented_when_aborted_savepoint_upgrades_lazy_unit_onto_unsynced_commit() {
    let dir = tempdir().unwrap();
    let opts = OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() };
    let db1 = Database::open(dir.path(), opts.clone()).unwrap();
    let db2 = std::sync::Arc::new(Database::open(dir.path(), opts).unwrap());
    db1.set_schema(&item_schema()).unwrap();

    // Seed durable S1 and sync to disk.
    let s1 = db1
        .transact_scoped_receipt(TransactOptions { wait_durable: true, ..Default::default() }, || {
            db1.execute_batch(&[WireOp::Create {
                type_name: "Item".into(),
                external_id: Some("i1".into()),
                fields: vec![("title".into(), CanonicalValue::String("durable".into()))],
            }])
        })
        .unwrap()
        .seq
        .expect("s1 seq");

    let mut s2_seq = 0u64;
    let receipt = db1
        .transact_scoped_receipt(TransactOptions::default(), || {
            // 1. Read `"i1"` so lazy unit pins durable snapshot `S1`.
            assert!(db1.get_row("i1")?.is_some());
            assert_eq!(db1.last_commit()?, s1);

            // 2. Concurrent writer thread commits `"i2"` UNSYNCED at `S2` (no read conflict on `"i1"`).
            let db2_t = std::sync::Arc::clone(&db2);
            s2_seq = std::thread::spawn(move || {
                db2_t
                    .transact_scoped_receipt(TransactOptions::default(), || {
                        db2_t.execute_batch(&[WireOp::Create {
                            type_name: "Item".into(),
                            external_id: Some("i2".into()),
                            fields: vec![("title".into(), CanonicalValue::String("unsynced".into()))],
                        }])
                    })
                    .unwrap()
                    .seq
                    .expect("s2 seq")
            })
            .join()
            .unwrap();
            assert!(s2_seq > s1);

            // 3. Nested savepoint writes (upgrading the lazy unit onto unsynced `S2`) and then aborts.
            let nested_err = db1.transact_scoped(TransactOptions::default(), || {
                db1.execute_batch(&[WireOp::Create {
                    type_name: "Item".into(),
                    external_id: Some("temp".into()),
                    fields: vec![("title".into(), CanonicalValue::String("rolled back".into()))],
                }])?;
                Err::<(), _>(Error::new(ErrorCode::InvalidArgument, "deliberate rollback"))
            });
            assert!(nested_err.is_err());

            // 4. Subsequent outer reads observe `"i2"` from unsynced `S2`!
            let row2 = db1.get_row("i2")?.expect("upgraded unit reads from S2");
            Ok(row2.id)
        })
        .unwrap();

    assert_eq!(receipt.value, "i2");
    assert_eq!(receipt.seq, None);
    assert_eq!(
        receipt.read_seq, s2_seq,
        "after lazy upgrade + aborted savepoint, receipt.read_seq must report S2 (not pre-upgrade S1)"
    );
    assert!(!receipt.durable, "FALSE DURABILITY: receipt returned value from unsynced S2 but claimed durable: true!");

    db2.close().unwrap();
    db1.close().unwrap();
}

#[test]
fn c1b_in_txn_changed_since_last_commit_holds_and_m7_empty_batch_track_unit_phase() {
    let dir = tempdir().unwrap();
    let opts = OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() };
    let db1 = Database::open(dir.path(), opts.clone()).unwrap();
    let db2 = std::sync::Arc::new(Database::open(dir.path(), opts).unwrap());
    db1.set_schema(&item_schema()).unwrap();

    let s1 = db1
        .transact_scoped_receipt(TransactOptions::default(), || {
            db1.execute_batch(&[WireOp::Create {
                type_name: "Item".into(),
                external_id: Some("seed".into()),
                fields: vec![("title".into(), CanonicalValue::String("s1".into()))],
            }])
        })
        .unwrap()
        .seq
        .expect("s1");

    // 1. M7: Empty `execute_batch(&[])` inside an un-upgraded lazy `transact_scoped` must return
    //    `commit_seq == read_seq` (never `0`).
    db1.transact_scoped(TransactOptions::default(), || {
        let out = db1.execute_batch(&[])?;
        assert_eq!(
            out.commit_seq,
            db1.last_commit()?,
            "empty in-unit execute_batch(&[]) on un-upgraded lazy unit must report effective read_seq, not 0"
        );
        assert!(out.commit_seq >= s1);
        Ok(())
    })
    .unwrap();

    // 2. C1: After lazy upgrade from `S1` to `S2`, in-txn `last_commit()` and `changed_since()`
    //    must reflect `S2` (not frozen `S1`).
    db1.transact_scoped(TransactOptions::default(), || {
        assert_eq!(db1.last_commit()?, s1);

        let db2_t = std::sync::Arc::clone(&db2);
        let s2 = std::thread::spawn(move || {
            db2_t
                .transact_scoped_receipt(TransactOptions::default(), || {
                    db2_t.execute_batch(&[WireOp::Create {
                        type_name: "Item".into(),
                        external_id: Some("from_s2".into()),
                        fields: vec![("title".into(), CanonicalValue::String("ext".into()))],
                    }])
                })
                .unwrap()
                .seq
                .expect("s2")
        })
        .join()
        .unwrap();
        assert!(s2 > s1);

        // Upgrade `db1`'s lazy unit onto `S2` via `next_counter`.
        let _ = db1.next_counter("seq_ctr")?;
        assert_eq!(db1.last_commit()?, s2, "in-txn last_commit() must advance to S2 on lazy upgrade");

        let feed = db1.changed_since(&["Item"], &ChangedPosition::at(u64_to_seq(s1)), 50)?;
        assert_eq!(
            feed.ids,
            vec!["from_s2".to_owned()],
            "in-txn changed_since after lazy upgrade must include S2's delta instead of bounding at stale S1"
        );
        Ok(())
    })
    .unwrap();

    // 3. C1 `{ holds }`: passing non-zero `holds: Some(head)` must synchronize `TxnCtx` + `ActiveTxnSlot`
    //    to `UnitPhase::Writing` so `pending_commit_seq()` is `Some(...)`.
    let head = db1.last_commit().unwrap();
    db1.transact_scoped(TransactOptions { holds: Some(head), ..Default::default() }, || {
        assert!(
            db1.pending_commit_seq().is_some(),
            "transact with non-zero holds must upgrade TxnCtx/ActiveTxnSlot so pending_commit_seq() is Some"
        );
        Ok(())
    })
    .unwrap();

    db2.close().unwrap();
    db1.close().unwrap();
}

#[test]
fn c2_live_query_watch_fires_on_opened_backup_of_multi_epoch_database() {
    let src_dir = tempdir().unwrap();
    let bak_root = tempdir().unwrap();
    let bak_dir = bak_root.path().join("bak");
    let opts = OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() };

    // Advance source across 3 epochs (`Epoch >= 3`).
    {
        let db = Database::open(src_dir.path(), opts.clone()).unwrap();
        db.set_schema(&item_schema()).unwrap();
        db.execute_batch(&[WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("e1".into()),
            fields: vec![("title".into(), CanonicalValue::String("one".into()))],
        }])
        .unwrap();
        db.close().unwrap();
    }
    {
        let db = Database::open(src_dir.path(), opts.clone()).unwrap();
        db.execute_batch(&[WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("e2".into()),
            fields: vec![("title".into(), CanonicalValue::String("two".into()))],
        }])
        .unwrap();
        db.close().unwrap();
    }
    {
        let db = Database::open(src_dir.path(), opts.clone()).unwrap();
        db.execute_batch(&[WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("e3".into()),
            fields: vec![("title".into(), CanonicalValue::String("three".into()))],
        }])
        .unwrap();
        db.backup_into(&bak_dir, BackupInto::New).unwrap();
        db.close().unwrap();
    }

    // Open the backup (starts in Epoch 2, whereas source was in Epoch >= 3!).
    let bak = Database::open(&bak_dir, opts).unwrap();
    let (wid, init_ans) = bak.register_query_watch(&item_count_query(), WatchPolicy::default(), 100).unwrap();
    assert_eq!(serde_json::to_value(&init_ans.body).unwrap(), serde_json::json!({ "kind": "count", "count": 3 }));

    // Mutate the opened backup: live query watch MUST invalidate and fire!
    bak.execute_batch(&[WireOp::Create {
        type_name: "Item".into(),
        external_id: Some("b4".into()),
        fields: vec![("title".into(), CanonicalValue::String("four".into()))],
    }])
    .unwrap();

    match bak.drain_due_watch(200, 0, Some(1)) {
        DrainDueWatch::Ran { watch_id, changed, .. } => {
            assert_eq!(watch_id, wid);
            assert!(changed, "watch rerun on backup must detect count 3 -> 4");
        }
        other => panic!("live query watch on opened multi-epoch backup failed to fire: {other:?}"),
    }
    bak.close().unwrap();
}

#[test]
fn h6_readonly_database_handles_expired_snapshot_and_read_tracked_watch_runs_closure_at_most_once() {
    let dir = tempdir().unwrap();
    let rw_opts = OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() };
    {
        let db = Database::open(dir.path(), rw_opts.clone()).unwrap();
        db.set_schema(&item_schema()).unwrap();
        db.execute_batch(&[WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("init".into()),
            fields: vec![("title".into(), CanonicalValue::String("v0".into()))],
        }])
        .unwrap();
        db.close().unwrap();
    }

    // 1. Open `read_only: true` Database and prime its cached `ReadOnly` handle.
    let ro_db = Database::open(dir.path(), OpenOptions { read_only: true, ..Default::default() }).unwrap();
    assert!(ro_db.read_scoped(|v| v.get_row("init")).unwrap().is_some());

    // Advance 2 clean-close checkpoints via RW opens so `ro_db`'s cached `ReadOnly` handle expires.
    for step in 0..2 {
        let db = Database::open(dir.path(), rw_opts.clone()).unwrap();
        db.execute_batch(&[WireOp::Create {
            type_name: "Item".into(),
            external_id: Some(format!("cp_{step}")),
            fields: vec![("title".into(), CanonicalValue::String("cp".into()))],
        }])
        .unwrap();
        db.close().unwrap();
    }

    // `read_scoped`, `check`, and `dump` on `ro_db` must all succeed without throwing `SnapshotExpired`!
    assert!(
        ro_db.read_scoped(|v| v.get_row("cp_1")).unwrap().is_some(),
        "read_scoped on readOnly Database must pre-flight refresh expired ReadOnly handle"
    );
    assert!(ro_db.check(None).unwrap().clean);
    let dump_dir = tempdir().unwrap();
    let dumped = elmdb::dump::dump(&ro_db, dump_dir.path().join("dump")).unwrap();
    assert_eq!(dumped.entities, 3);
    ro_db.close().unwrap();

    // 2. `read_tracked_watch` accepts a single-run `FnOnce` closure, NEVER re-runs an
    //    already-executed callback if the snapshot expires mid-closure, AND invalidates stale
    //    tracked ranges to `None` (`tracked_watch_changed == true`) if a re-evaluation expires!
    let watcher_db =
        Database::open(dir.path(), OpenOptions { unsafe_test_feed_cap_segments: Some(1), ..rw_opts.clone() }).unwrap();
    // Also verify `holds: Some(0)` on writable `watcher_db` leaves `pending_commit_seq() == None` (#23).
    watcher_db
        .transact_scoped(TransactOptions { holds: Some(0), ..Default::default() }, || {
            assert_eq!(watcher_db.pending_commit_seq(), None, "holds: Some(0) on RW DB must not upgrade");
            Ok(())
        })
        .unwrap();
    // Register initial tracked ranges for watch_id 99 watching `"init"` (so unrelated writes don't dirty it).
    let (r0, _) = watcher_db.read_tracked_watch(99, |v| v.get_row("init")).unwrap();
    assert!(r0.is_some());
    assert!(!watcher_db.tracked_watch_changed(99).unwrap());

    // Non-`SnapshotExpired` user error from the closure must NOT wipe previously recorded tracked ranges!
    let user_err = watcher_db
        .read_tracked_watch::<()>(99, |_v| Err(Error::new(ErrorCode::InvalidArgument, "user err")))
        .unwrap_err();
    assert_eq!(user_err.code, ErrorCode::InvalidArgument);
    assert!(
        !watcher_db.tracked_watch_changed(99).unwrap(),
        "non-SnapshotExpired error must preserve prior valid tracked ranges"
    );

    let runs = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let runs_c = std::sync::Arc::clone(&runs);
    let once_token = String::from("moved-once");
    let err = watcher_db
        .read_tracked_watch::<()>(99, move |v| {
            let _consumed = once_token;
            runs_c.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let _ = v.get_row("init")?;
            Err(Error::new(ErrorCode::SnapshotExpired, "simulated mid-closure snapshot expiry"))
        })
        .expect_err("mid-closure SnapshotExpired must surface without retrying already-executed FnOnce");
    assert_eq!(runs.load(std::sync::atomic::Ordering::SeqCst), 1, "read_tracked_watch must run closure at most once");
    assert_eq!(err.code, ErrorCode::SnapshotExpired);
    assert!(
        watcher_db.tracked_watch_changed(99).unwrap(),
        "SnapshotExpired during re-evaluation must invalidate stale tracked ranges to dirty"
    );
    watcher_db.close().unwrap();
}

#[test]
fn m6_cursor_rev_hwm_does_not_force_full_cross_handle_watch_rebuild_and_low1_hook_phase_syncs() {
    let dir = tempdir().unwrap();
    let opts = OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() };
    let writer = Database::open(dir.path(), opts.clone()).unwrap();
    let schema: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Item": { "fields": { "title": { "type": "string" } } },
            "Other": { "fields": { "name": { "type": "string" } } }
        }
    }))
    .unwrap();
    writer.set_schema(&schema).unwrap();

    let observer = Database::open(dir.path(), opts).unwrap();
    let (wid, init_ans) = observer.register_query_watch(&item_count_query(), WatchPolicy::default(), 100).unwrap();
    assert_eq!(serde_json::to_value(&init_ans.body).unwrap(), serde_json::json!({ "kind": "count", "count": 0 }));

    // Writer advances a projection cursor (writing `b"cursor_rev_hwm"` into `meta`) and mutates ONLY
    // unwatched `"Other"`: observer catch-up MUST do targeted invalidation (0 reruns for `"Item"` watch)!
    writer
        .transact_scoped(TransactOptions::default(), || {
            writer.execute_batch(&[WireOp::Create {
                type_name: "Other".into(),
                external_id: Some("o1".into()),
                fields: vec![("name".into(), CanonicalValue::String("unrelated".into()))],
            }])?;
            writer.advance_cursor(
                "proj_cur",
                None,
                &elmdb::CursorAdvanceSpec {
                    position: elmdb::CursorPositionTarget::ThisCommit,
                    pass: elmdb::CursorPassTarget::None,
                    version: 1,
                },
            )?;
            Ok(())
        })
        .unwrap();

    observer.catch_up_cross_process(200).unwrap();
    assert!(
        matches!(observer.drain_due_watch(300, 0, Some(1)), DrainDueWatch::Idle { .. }),
        "cursor_rev_hwm in meta must NOT degrade cross-process catch-up to full watch rebuild (wid={wid:?})"
    );
    observer.close().unwrap();

    // `[LOW-1]`: When `db.transact(|ctx| ...)` parks `ctx` inside `RestoreCtxGuard` while `slot.phase`
    // is still `Reading` and `ctx` upgrades to `Writing`, `RestoreCtxGuard::drop` must resynchronize
    // `slot.phase` so subsequent host `beforeCommit` hooks observe `db.pending_commit_seq().is_some()`!
    let writer_arc = std::sync::Arc::new(writer);
    let w_for_host = std::sync::Arc::clone(&writer_arc);
    let saw_pending_in_host_hook = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let saw_c = std::sync::Arc::clone(&saw_pending_in_host_hook);
    writer_arc
        .register_host_before_commit(
            elmdb::TypeMask::all(),
            std::sync::Arc::new(move |_round| {
                saw_c.store(w_for_host.pending_commit_seq().is_some(), std::sync::atomic::Ordering::SeqCst);
                Ok(None)
            }),
        )
        .unwrap();
    writer_arc
        .transact(|ctx| {
            ctx.exec(&WireOp::Create {
                type_name: "Other".into(),
                external_id: Some("o2".into()),
                fields: vec![("name".into(), CanonicalValue::String("hook-test".into()))],
            })?;
            Ok(())
        })
        .unwrap();
    assert!(saw_pending_in_host_hook.load(std::sync::atomic::Ordering::SeqCst));
    writer_arc.close().unwrap();
}

#[test]
fn pending_cursor_receipt_cannot_be_replayed_on_another_handle() {
    let dir = tempdir().unwrap();
    let a = Database::open(dir.path(), OpenOptions::default()).unwrap();
    a.set_schema(&item_schema()).unwrap();
    let b = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let spec = elmdb::CursorAdvanceSpec {
        position: elmdb::CursorPositionTarget::ThisCommit,
        pass: elmdb::CursorPassTarget::None,
        version: 1,
    };
    let mut aborted = None;
    let outcome: Result<(), Error> = a.transact_scoped(TransactOptions::default(), || {
        let stored = a.advance_cursor("p", None, &spec)?;
        aborted = Some((stored.clone(), a.pending_cursor_receipt(stored.rev).unwrap()));
        Err(Error::new(ErrorCode::Cancelled, "abort"))
    });
    assert_eq!(outcome.unwrap_err().code, ErrorCode::Cancelled);
    let (aborted, expired) = aborted.unwrap();
    let (pending, token) = b
        .transact_scoped(TransactOptions::default(), || {
            let pending = b.advance_cursor("p", None, &spec)?;
            assert_eq!(pending.native_pin, aborted.native_pin);
            assert_eq!(pending.rev, aborted.rev);
            assert_eq!(b.advance_cursor("p", Some(&aborted), &spec).unwrap_err().code, ErrorCode::CursorMoved);
            let token = b.pending_cursor_receipt(pending.rev).unwrap();
            assert_ne!(expired, token);
            assert_eq!(b.resolve_pending_cursor_receipt(expired).unwrap_err().code, ErrorCode::CursorMoved);
            assert_eq!(b.resolve_pending_cursor_receipt(token)?, pending.rev);

            let mut child = None;
            let rollback: Result<(), Error> = b.transact_scoped(TransactOptions::default(), || {
                let inner = b.advance_cursor("p", Some(&pending), &spec)?;
                let receipt = b.pending_cursor_receipt(inner.rev).unwrap();
                assert_eq!(b.resolve_pending_cursor_receipt(receipt)?, inner.rev);
                child = Some(receipt);
                Err(Error::new(ErrorCode::Cancelled, "rollback child"))
            });
            assert_eq!(rollback.unwrap_err().code, ErrorCode::Cancelled);
            assert_eq!(b.read_cursor("p")?.as_ref(), Some(&pending));
            assert_eq!(b.resolve_pending_cursor_receipt(token)?, pending.rev);
            let retry = b.advance_cursor("p", Some(&pending), &spec)?;
            let current = b.pending_cursor_receipt(retry.rev).unwrap();
            assert_ne!(current, child.unwrap());
            assert_eq!(b.resolve_pending_cursor_receipt(child.unwrap()).unwrap_err().code, ErrorCode::CursorMoved);
            assert_eq!(b.resolve_pending_cursor_receipt(current)?, retry.rev);
            Ok((retry, current))
        })
        .unwrap();
    let committed = a.read_cursor("p").unwrap().unwrap();
    assert_eq!(*committed, *pending);
    assert_eq!(committed.pending_id(), None);
    for stale in [&aborted, &pending] {
        let result = a.transact_scoped(TransactOptions::default(), || a.advance_cursor("p", Some(stale), &spec));
        assert_eq!(result.unwrap_err().code, ErrorCode::CursorMoved);
    }
    assert_eq!(b.pending_cursor_receipt(pending.rev), None);
    for handle in [&a, &b] {
        for receipt in [expired, token] {
            assert_eq!(handle.resolve_pending_cursor_receipt(receipt).unwrap_err().code, ErrorCode::CursorMoved);
        }
    }
    b.close().unwrap();
    a.close().unwrap();
}
