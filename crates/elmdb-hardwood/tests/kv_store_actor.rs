//! Direct integration coverage for `HardwoodKvStore` (`kv_store/`): actor read/write/lazy-unit
//! transactions, savepoints, `DATA_REPLACED > WRITE_CONFLICT` precedence + sticky poisoning,
//! `replace_subdb_sorted`, feed/cursor/prune helpers, wake subscriptions, replacement/backup, and
//! `sync_at_exit`.

use std::ops::Bound;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use elmdb_hardwood::{
    ChangedPosition, CursorAdvanceSpec, CursorPassTarget, CursorPositionTarget, FeedDeltaEntry, HardwoodKvStore,
    seq_to_u64, u64_to_seq,
};
use elmdb_storage::{DbFlags, KvCursor, KvMut, KvRead, KvStore, KvWrite, StorageError};
use hardwood::{Durability, Seq};

#[test]
fn kv_store_actor_crud_cursors_savepoints_sorted_load_and_exit_sync() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = HardwoodKvStore::open_with_feed_cap(dir.path(), false, Some(2)).expect("open rw");
    assert!(store.was_fresh());
    assert!(!store.is_read_only());

    // Eager write (`begin_write`): KvMut + KvWrite methods, integer keys, savepoints, delete_range.
    let (str_db, int_db) = {
        let mut tx = store.begin_write().expect("begin_write");
        let str_db = KvMut::open_subdb(&mut tx, "items", DbFlags::DEFAULT).expect("open str");
        let int_db = KvMut::open_subdb(&mut tx, "nums", DbFlags::INTEGER_KEY).expect("open int");
        assert!(!tx.is_integer_key(str_db).expect("is_int str"));
        assert!(tx.is_integer_key(int_db).expect("is_int int"));
        assert_eq!(tx.savepoint_depth(), 0);

        KvMut::put(&mut tx, str_db, b"a", b"1").expect("put a");
        assert!(!KvMut::put_no_overwrite(&mut tx, str_db, b"a", b"2").expect("pno existing"));
        assert!(KvMut::put_no_overwrite(&mut tx, str_db, b"b", b"2").expect("pno new"));
        KvMut::put(&mut tx, str_db, b"c", b"3").expect("put c");
        KvMut::put(&mut tx, str_db, b"d", b"4").expect("put d");

        let d1 = tx.begin_savepoint().expect("sp1");
        assert_eq!(d1, 1);
        assert_eq!(tx.savepoint_depth(), 1);
        KvMut::put(&mut tx, str_db, b"tmp", b"gone").expect("put tmp");
        tx.abort_savepoint(d1).expect("abort sp1");
        assert_eq!(tx.savepoint_depth(), 0);
        assert_eq!(tx.get(str_db, b"tmp").expect("get tmp"), None);

        let d2 = tx.begin_savepoint().expect("sp2");
        assert_eq!(tx.savepoint_depth(), 1);
        assert!(KvMut::del(&mut tx, str_db, b"d").expect("del d"));
        assert!(!KvMut::del(&mut tx, str_db, b"missing").expect("del missing"));
        tx.commit_savepoint(d2).expect("commit sp2");
        assert_eq!(tx.savepoint_depth(), 0);

        let removed = KvMut::delete_range(&mut tx, str_db, Bound::Included(b"c".as_slice()), Bound::Unbounded)
            .expect("delete_range");
        assert_eq!(removed, 1);

        // Integer-key ordering and bulk sorted replace via `Tx::load` + `Tx::plant`.
        for n in [10u64, 2, 300] {
            KvMut::put(&mut tx, int_db, &n.to_ne_bytes(), &n.to_le_bytes()).expect("put int");
        }
        assert_eq!(tx.entries(int_db).expect("int entries"), 3);
        let mut sorted = vec![
            Ok((1u64.to_ne_bytes().to_vec(), b"one".to_vec())),
            Ok((20u64.to_ne_bytes().to_vec(), b"twenty".to_vec())),
            Ok((300u64.to_ne_bytes().to_vec(), b"three-hundred".to_vec())),
        ]
        .into_iter();
        tx.replace_subdb_sorted(int_db, &mut sorted).expect("replace_subdb_sorted");
        assert_eq!(tx.entries(int_db).expect("int entries after sorted"), 3);

        let receipt = tx.commit().expect("commit");
        assert!(receipt.txnid > 0);
        (str_db, int_db)
    };

    // Read-only transaction (`begin_read`): entries, count_in, cursor, open_subdb_existing, is_integer_key.
    {
        let ro = store.begin_read().expect("begin_read");
        assert!(ro.is_read_only());
        assert!(ro.txnid() > 0);
        assert_eq!(ro.entries(str_db).expect("ro entries str"), 2);
        assert_eq!(ro.entries(int_db).expect("ro entries int"), 3);
        assert_eq!(
            ro.count_in(str_db, Bound::Included(b"a".as_slice()), Bound::Included(b"b".as_slice())).expect("count_in"),
            Some(2)
        );
        assert_eq!(ro.open_subdb_existing("items", DbFlags::DEFAULT).expect("open existing"), Some(str_db));
        assert_eq!(ro.open_subdb_existing("nonexistent_tree", DbFlags::DEFAULT).expect("open missing"), None);
        assert!(ro.is_integer_key(int_db).expect("ro is_int"));
        let mut cur = ro.cursor(int_db).expect("ro cursor");
        let first = cur.first().expect("first").expect("some");
        assert_eq!(u64::from_ne_bytes(first.0.as_ref().try_into().unwrap()), 1);
        let next = cur.next().expect("next").expect("some");
        assert_eq!(u64::from_ne_bytes(next.0.as_ref().try_into().unwrap()), 20);
        let last = cur.last().expect("last").expect("some");
        assert_eq!(u64::from_ne_bytes(last.0.as_ref().try_into().unwrap()), 300);
    }

    // Durability + sync_at_exit + wait_durable_async.
    let tip = store.committed().expect("committed");
    store.sync_at_exit(Duration::from_secs(2)).expect("sync_at_exit");
    assert_eq!(store.durable(tip).expect("durable"), Durability::Durable);
    assert!(!store.has_unsynced_commits().expect("has_unsynced"));

    let (wtx, wrx) = std::sync::mpsc::channel();
    store.wait_durable_async(
        tip,
        Box::new(move |res| {
            let _ = wtx.send(res.expect("durable"));
        }),
    );
    assert_eq!(
        wrx.recv_timeout(Duration::from_secs(5)).expect("wait_durable settled"),
        elmdb_hardwood::WaitDurableOutcome::Durable { durable_seq: tip }
    );
    // Already-durable fast-path wait did not trigger any DurabilityWorker sync rounds.
    assert_eq!(store.durability_worker_sync_count(), 0);

    // Truncate in a maintenance write.
    {
        let mut tx = store.begin_write().expect("begin_write truncate");
        tx.mark_maintains().expect("mark_maintains");
        KvMut::truncate(&mut tx, str_db).expect("truncate");
        assert_eq!(tx.entries(str_db).expect("entries after truncate"), 0);
        tx.commit().expect("commit truncate");
    }
    store.close();
}

#[test]
fn kv_store_actor_lazy_unit_precedence_poisoning_feed_prune_and_wake() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store_a = HardwoodKvStore::open(dir.path(), false).expect("open a");
    let store_b = HardwoodKvStore::open(dir.path(), false).expect("open b");

    let items_db = {
        let mut tx = store_a.begin_write().expect("seed");
        let db = KvMut::open_subdb(&mut tx, "items", DbFlags::DEFAULT).expect("open items");
        KvMut::put(&mut tx, db, b"k1", b"v1").expect("put k1");
        let cseq = u64_to_seq(tx.commit_seq_override().expect("cseq"));
        tx.write_feed_entries_in_tx(
            cseq,
            vec![FeedDeltaEntry { entity_id: "e1".into(), type_id: 1, destroyed: false }],
        )
        .expect("write feed 1");
        tx.commit().expect("commit seed");
        db
    };

    // Write a second feed entry and verify `prune_unretained_feed_maint(Some(0))` actually prunes
    // unpinned feed rows (killing `Ok(None)` mutants on `prune_unretained_feed_maint`).
    let second_seq = {
        let mut tx = store_a.begin_write().expect("seed 2");
        let cseq = u64_to_seq(tx.commit_seq_override().expect("cseq2"));
        tx.write_feed_entries_in_tx(
            cseq,
            vec![FeedDeltaEntry { entity_id: "e2".into(), type_id: 1, destroyed: false }],
        )
        .expect("write feed 2");
        tx.commit().expect("commit 2");
        cseq
    };
    let before_page = store_a.changed_since(&[1], &ChangedPosition::at(Seq::NONE), 10).expect("changed_since");
    assert_eq!(before_page.ids, vec!["e1", "e2"]);
    let pruned = store_a.prune_unretained_feed_maint(Some(0)).expect("prune unpinned");
    assert_eq!(pruned, Some(second_seq));
    // `DeleteRange` pruning on `TREE_FEED` must NOT set `has_broad_change` in `journal_changes_since`!
    let prune_changes =
        elmdb_storage::KvStore::journal_changes_since(&store_a, seq_to_u64(second_seq)).unwrap().unwrap();
    assert!(!prune_changes.is_empty());
    assert!(
        prune_changes.iter().all(|c| !c.has_broad_change),
        "TREE_FEED DeleteRange prune must not report has_broad_change: {prune_changes:?}"
    );
    let after_page = store_a.changed_since(&[1], &ChangedPosition::at(Seq::NONE), 10).expect("changed_since after");
    assert!(!after_page.complete);

    // Lazy unit (`begin_write_owned`): savepoint before upgrade, normal conflict -> WRITE_CONFLICT + sticky poison.
    {
        let mut unit = store_a.begin_lazy_write().expect("begin lazy unit");
        assert!(unit.commit_seq_override().is_none());
        assert_eq!(unit.savepoint_depth(), 0);
        let sp = unit.begin_savepoint().expect("sp before write");
        assert_eq!(sp, 1);
        assert_eq!(unit.savepoint_depth(), 1);
        assert_eq!(unit.get(items_db, b"k1").expect("read k1").as_deref(), Some(b"v1".as_slice()));
        unit.commit_savepoint(sp).expect("release sp before write");
        assert_eq!(unit.savepoint_depth(), 0);

        // Concurrent external commit on `k1` from `store_b` (no replacement).
        {
            let mut other = store_b.begin_write().expect("other write");
            let other_db = KvMut::open_subdb(&mut other, "items", DbFlags::DEFAULT).expect("other open");
            KvMut::put(&mut other, other_db, b"k1", b"v2").expect("other put");
            other.commit().expect("other commit");
        }

        // First write in `unit` must fail with `WriteConflict` and poison the unit.
        assert!(matches!(unit.ensure_write_upgraded(), Err(StorageError::WriteConflict(_))));
        assert!(matches!(unit.unit_poison_error(), Some(StorageError::WriteConflict(_))));
        assert!(matches!(unit.commit(), Err(StorageError::WriteConflict(_))));
    }

    // Lazy unit + concurrent `reset()` from `store_b`: must surface `DataReplaced` (not `WriteConflict`)
    // and stay poisoned through subsequent writes and `unit_poison_error()`.
    {
        let mut unit = store_a.begin_lazy_write().expect("begin lazy unit 2");
        assert_eq!(unit.get(items_db, b"k1").expect("read k1 v2").as_deref(), Some(b"v2".as_slice()));
        let reset_rc = store_b.reset().expect("store_b reset");
        assert!(reset_rc.replacement_epoch >= 1);

        assert!(matches!(unit.ensure_write_upgraded(), Err(StorageError::DataReplaced { .. })));
        assert!(matches!(KvMut::put(&mut unit, items_db, b"k2", b"v2"), Err(StorageError::DataReplaced { .. })));
        assert!(matches!(unit.unit_poison_error(), Some(StorageError::DataReplaced { .. })));
        unit.abort();
    }

    // Adopt replacement on `store_a` and verify cursor + feed + wake + backup + clear work cleanly.
    let new_epoch = store_a.replaced_elsewhere().expect("replaced_elsewhere").expect("some epoch");
    assert!(store_a.adopt_replacement(new_epoch).expect("adopt"));

    let woken = Arc::new(AtomicUsize::new(0));
    let woken_c = Arc::clone(&woken);
    let sub_id = store_a
        .on_found_elsewhere(Arc::new(move |_seq| {
            woken_c.fetch_add(1, Ordering::SeqCst);
        }))
        .expect("on_found_elsewhere");

    {
        let mut unit = store_a.begin_lazy_write().expect("lazy cursor unit");
        let cur_val = unit
            .advance_cursor_in_tx(
                "proj",
                None,
                &CursorAdvanceSpec {
                    position: CursorPositionTarget::ThisCommit,
                    pass: CursorPassTarget::None,
                    version: 1,
                },
            )
            .expect("advance cursor");
        assert_eq!(cur_val.rev, 1);
        assert!(unit.read_cursor_in_tx("proj").expect("read cursor in tx").is_some());
        let rc = unit.commit().expect("commit cursor unit");
        assert!(rc.txnid > 0);
    }
    assert!(store_a.read_cursor("proj").expect("read cursor").is_some());
    assert!(store_a.reset_cursor_standalone("proj").expect("reset cursor"));
    assert!(store_a.read_cursor("proj").expect("read cursor after reset").is_none());

    // External commit on `store_b` triggers `changed_elsewhere` / `poll_external_changes`.
    let head_before = store_a.committed().expect("head before");
    {
        let mut tx = store_b.begin_write().expect("b write");
        let db = KvMut::open_subdb(&mut tx, "items", DbFlags::DEFAULT).expect("open");
        KvMut::put(&mut tx, db, b"ext", b"1").expect("put ext");
        tx.commit().expect("commit ext");
    }
    let poll = store_a.poll_external_changes().expect("poll external");
    assert!(
        poll.found_elsewhere || woken.load(Ordering::SeqCst) > 0,
        "external commit must be detected by poll_external_changes or on_found_elsewhere wake pump"
    );
    assert!(seq_to_u64(poll.head_seq) > seq_to_u64(head_before));
    assert!(store_a.changes(head_before).expect("changes").is_some());
    assert!(store_a.off_found_elsewhere(sub_id));

    // Backup, KvStore trait helpers (`Debug`, `open_subdb_ro`, `sync`, `map_size`, `page_size`,
    // `copy_compacted`, `KvMut::truncate`, `KvMut::delete_range`), & clear.
    {
        assert!(format!("{store_a:?}").contains("HardwoodKvStore"));
        let ro = store_a.begin_read().expect("begin_read");
        assert!(store_a.open_subdb_ro(&ro, "does_not_exist", DbFlags::DEFAULT).expect("open_subdb_ro").is_none());
        drop(ro);

        let unsynced_seq = {
            let mut tx = store_a.begin_write().expect("begin_write sync");
            let tmp_db = KvMut::open_subdb(&mut tx, "tmp_ops", DbFlags::DEFAULT).expect("open tmp_ops");
            KvMut::put(&mut tx, tmp_db, b"a", b"1").expect("put a");
            KvMut::put(&mut tx, tmp_db, b"b", b"2").expect("put b");
            KvMut::put(&mut tx, tmp_db, b"c", b"3").expect("put c");
            let deleted = KvMut::delete_range(
                &mut tx,
                tmp_db,
                std::ops::Bound::Included(b"a".as_slice()),
                std::ops::Bound::Excluded(b"c".as_slice()),
            )
            .expect("delete_range");
            assert_eq!(deleted, 2);
            assert_eq!(tx.entries(tmp_db).expect("entries after delete_range"), 1);
            KvMut::truncate(&mut tx, tmp_db).expect("KvMut::truncate");
            assert_eq!(tx.entries(tmp_db).expect("entries after KvMut::truncate"), 0);
            let rc = tx.commit().expect("commit tmp_ops");
            u64_to_seq(rc.txnid)
        };
        assert_eq!(store_a.durable(unsynced_seq).expect("durable before sync"), Durability::NotYet);
        store_a.sync().expect("sync");
        assert_eq!(store_a.durable(unsynced_seq).expect("durable after sync"), Durability::Durable);
        assert!(store_a.map_size() >= 4096);
        assert_eq!(store_a.page_size(), 4096);
    }
    let backup_dir = tempfile::tempdir().expect("backup dir");
    let bak_target = backup_dir.path().join("copy");
    let bak_rc = store_a.backup_to(&bak_target).expect("backup_to");
    let compacted_target = backup_dir.path().join("copy_kv");
    let kv_rc = store_a.copy_compacted(&compacted_target).expect("copy_compacted");
    assert_eq!(kv_rc.txnid, seq_to_u64(bak_rc.source_seq));
    assert!(seq_to_u64(bak_rc.source_seq) > 0);
    let _clear_rc = store_a.clear_with_meta(&[b"items"], &[]).expect("clear_with_meta");

    store_a.close();
    store_b.close();

    // Read-only preflight classification: empty dir -> NoDatabase, legacy v2 LMDB dir -> WrongFormat,
    // non-NotFound path error (child under regular file) -> Io rather than NoDatabase.
    let empty_dir = tempfile::tempdir().expect("empty dir");
    assert!(matches!(HardwoodKvStore::open(empty_dir.path(), true), Err(StorageError::NoDatabase(_))));

    let legacy_dir = tempfile::tempdir().expect("legacy dir");
    std::fs::write(legacy_dir.path().join("data.mdb"), b"not-hardwood").expect("write data.mdb");
    assert!(matches!(HardwoodKvStore::open(legacy_dir.path(), true), Err(StorageError::WrongFormat(_))));

    #[cfg(unix)]
    {
        let not_a_dir_parent = tempfile::tempdir().expect("not-a-dir parent");
        let regular_file = not_a_dir_parent.path().join("plain_file");
        std::fs::write(&regular_file, b"x").expect("write regular file");
        let err = HardwoodKvStore::open(regular_file.join("child"), true).expect_err("child of file must fail");
        assert!(
            !matches!(err, StorageError::NoDatabase(_)),
            "non-NotFound path error must not map to NoDatabase: {err:?}"
        );
    }
}
