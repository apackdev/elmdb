use super::txns::{DEFERRED_BYTES, DEFERRED_WRITES};
use super::*;

#[test]
fn queue_call_handles_reply_dropped_sender_and_closed_queue_without_deadlock() {
    let q: Arc<Queue<ReplyTx<u32>>> = Queue::new();
    let q_worker = Arc::clone(&q);
    let worker = std::thread::spawn(move || {
        let first = q_worker.recv().expect("first");
        first.send(42);
        let second = q_worker.recv().expect("second");
        drop(second);
    });
    assert_eq!(q.call(|tx| tx).unwrap(), 42);
    assert!(matches!(q.call(|tx| tx), Err(StorageError::Closed)));
    worker.join().unwrap();

    q.close();
    assert!(matches!(q.call(|tx| tx), Err(StorageError::Closed)));
}

#[test]
fn actor_read_txn_finish_propagates_end_read_snapshot_expired_and_nested_skips_end_read() {
    let ro_queue: Arc<Queue<RoCmd>> = Queue::new();
    let q_actor = Arc::clone(&ro_queue);
    let actor = std::thread::spawn(move || {
        let cmd = q_actor.recv().expect("expected EndRead");
        match cmd {
            RoCmd::EndRead { reply } => {
                reply
                    .expect("finish() must pass reply channel")
                    .send(Err(StorageError::SnapshotExpired("post-closure check failed".into())));
            }
            _ => panic!("unexpected RoCmd"),
        }
    });

    let scope = LockScopeId::fresh();
    let _ = try_with_actor_reads(|map| {
        map.borrow_mut()
            .insert(scope, ActiveActorRead { ro_queue: Arc::clone(&ro_queue), txnid: 7, kept: false, depth: 2 });
    });

    // Nested txn MUST NOT send EndRead or clear the outer entry.
    let nested = HardwoodActorReadTxn {
        ro_queue: Arc::clone(&ro_queue),
        txnid: 7,
        scope,
        is_nested: true,
        finished: false,
        _not_send: std::marker::PhantomData,
    };
    assert!(nested.finish().is_ok());
    assert!(
        try_with_actor_reads(|map| map.borrow().get(&scope).map(|e| e.depth)) == Some(Some(1)),
        "nested finish must decrement depth to 1 without removing outer entry"
    );

    // Outer txn MUST send EndRead with reply and surface SnapshotExpired!
    let outer = HardwoodActorReadTxn {
        ro_queue,
        txnid: 7,
        scope,
        is_nested: false,
        finished: false,
        _not_send: std::marker::PhantomData,
    };
    let err = outer.finish().expect_err("outer finish must propagate SnapshotExpired from actor");
    assert!(matches!(err, StorageError::SnapshotExpired(_)), "expected SnapshotExpired, got {err:?}");
    assert!(
        try_with_actor_reads(|map| map.borrow().contains_key(&scope)) == Some(false),
        "outer finish must remove ACTIVE_ACTOR_READS entry"
    );
    actor.join().unwrap();
}

#[test]
fn hardwood_kv_select_rank_integer_key_epoch_invalidation_and_sync_at_exit() {
    let dir = tempfile::tempdir().unwrap();
    let store = HardwoodKvStore::open(dir.path(), false).unwrap();

    // 1. `HardwoodActorWriteTxn::select`, `HardwoodDirectReadTxn::is_integer_key`,
    // `HardwoodActorReadTxn::rank`, and `WriteCmd::OpenSubDbExisting`.
    let (str_db, int_db) = {
        let mut w = store.begin_write().unwrap();
        let sdb = w.open_subdb("str_t", DbFlags::DEFAULT).unwrap();
        let idb = w.open_subdb("int_t", DbFlags::INTEGER_KEY).unwrap();
        w.put(sdb, b"a", b"1").unwrap();
        w.put(sdb, b"b", b"2").unwrap();
        w.put(sdb, b"c", b"3").unwrap();
        w.put(idb, &10u64.to_ne_bytes(), b"ten").unwrap();
        let sel = w.select(sdb, 1).unwrap().expect("select supported").expect("row 1 exists");
        assert_eq!(sel.0.as_ref(), b"b");
        assert_eq!(sel.1.as_ref(), b"2");
        assert!(w.select(sdb, 9).unwrap().expect("select supported").is_none());
        assert_eq!(w.rank(sdb, b"c").unwrap(), Some(2));
        assert!(w.open_subdb_existing("missing_tree", DbFlags::DEFAULT).unwrap().is_none());
        w.commit().unwrap();
        (sdb, idb)
    };
    let store = &store;

    store
        .with_read(|ro| -> Result<(), StorageError> {
            assert!(!ro.is_integer_key(str_db)?);
            assert!(ro.is_integer_key(int_db)?);
            let sel = ro.select(str_db, 1)?.expect("select supported").expect("row 1");
            assert_eq!(sel.0.as_ref(), b"b");
            assert_eq!(sel.1.as_ref(), b"2");
            Ok(())
        })
        .unwrap();

    {
        let ro = store.begin_read().unwrap();
        assert_eq!(ro.rank(str_db, b"c").unwrap(), Some(2));
        // 2. While the actor is serving this read the sync must bypass its
        // queue. Allow for worker startup and a real disk flush on slow hosts.
        assert!(store.actor.cmd_queue.state.lock().unwrap().items.is_empty());
        store.sync_at_exit(Duration::from_secs(2)).unwrap();
        assert!(
            store.actor.cmd_queue.state.lock().unwrap().items.is_empty(),
            "sync_at_exit inside actor read must bypass actor cmd_queue"
        );
        ro.finish().unwrap();
    }

    // 3. `invalidate_thread_readers` bumps `epoch_gen` and evicts TLS reader;
    // `with_read_inner` rejects a cached reader whose `epoch_gen != cur_epoch`.
    let scope = store.actor.lock_scope;
    assert_eq!(store.actor.epoch_gen.load(Ordering::Acquire), 0);
    store.invalidate_thread_readers();
    assert_eq!(store.actor.epoch_gen.load(Ordering::Acquire), 1);
    assert_eq!(
        try_with_thread_readers(|m| m.borrow().contains_key(&scope)),
        Some(false),
        "invalidate_thread_readers must evict cached TLS reader"
    );

    // Populate TLS reader at epoch 1, bump epoch_gen to 2 without evicting, then read again.
    store.with_read(|_| Ok::<_, StorageError>(())).unwrap();
    assert_eq!(try_with_thread_readers(|m| m.borrow().get(&scope).map(|e| e.epoch_gen)), Some(Some(1)));
    store.actor.epoch_gen.fetch_add(1, Ordering::AcqRel);
    store.with_read(|_| Ok::<_, StorageError>(())).unwrap();
    assert_eq!(
        try_with_thread_readers(|m| m.borrow().get(&scope).map(|e| e.epoch_gen)),
        Some(Some(2)),
        "stale TLS reader with mismatched epoch_gen must be replaced"
    );
    store.close();

    // 4. `HardwoodWriteTxn::{select, del}` directly via `HardwoodStore`.
    let dir2 = tempfile::tempdir().unwrap();
    let hw = crate::HardwoodStore::open(dir2.path()).unwrap();
    let reg = Arc::new(RwLock::new(crate::kv::SubDbRegistry::new()));
    hw.write(|tx| -> Result<(), StorageError> {
        let mut w = crate::kv::HardwoodWriteTxn::new(tx, &reg).map_err(StorageError::from)?;
        let db = w.open_subdb("direct_t", DbFlags::DEFAULT)?;
        w.put(db, b"k1", b"v1")?;
        w.put(db, b"k2", b"v2")?;
        let row = w.select(db, 1)?.expect("select supported").expect("row 1");
        assert_eq!(row.0.as_ref(), b"k2");
        assert_eq!(row.1.as_ref(), b"v2");
        assert!(w.select(db, 5)?.expect("select supported").is_none());
        assert!(w.del(db, b"k1")?);
        assert!(!w.del(db, b"missing")?);
        Ok(())
    })
    .unwrap();
    hw.close();

    // 5. `with_read_inner` maps missing `data` file (`ErrorKind::NotFound`) to `StorageError::NoDatabase`.
    let dir3 = tempfile::tempdir().unwrap();
    let store3 = HardwoodKvStore::open(dir3.path(), false).unwrap();
    store3.invalidate_thread_readers();
    std::fs::remove_file(dir3.path().join("data")).unwrap();
    let err = store3.with_read(|_| Ok::<_, StorageError>(())).unwrap_err();
    assert!(matches!(err, StorageError::NoDatabase(_)), "expected NoDatabase, got {err:?}");
    drop(store3);
}

#[test]
fn scan_range_bounded_validates_handle_on_zero_limit_across_ro_and_rw() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = HardwoodKvStore::open(dir.path(), false).expect("open");
    let bad = SubDbHandle::from_raw(999_999);
    let ro_err = store
        .with_read(|ro| ro.scan_range_bounded(bad, Bound::Unbounded, Bound::Unbounded, false, 0))
        .expect_err("zero-limit RO scan must reject invalid handle");
    assert!(matches!(ro_err, StorageError::InvalidSubDb { .. }), "expected InvalidSubDb, got {ro_err:?}");

    let rw = store.begin_write().expect("begin_write");
    let rw_err = rw
        .scan_range_bounded(bad, Bound::Unbounded, Bound::Unbounded, false, 0)
        .expect_err("zero-limit RW scan must reject invalid handle");
    assert!(matches!(rw_err, StorageError::InvalidSubDb { .. }), "expected InvalidSubDb, got {rw_err:?}");
    drop(rw);
    store.close();
}

#[test]
fn read_only_kv_store_zero_write_sync_unsynced_and_adapter() {
    assert!(matches!(
        DirectReadErrAdapter::<StorageError>::from(hardwood::Error::Expired),
        DirectReadErrAdapter::Expired
    ));
    assert!(matches!(
        DirectReadErrAdapter::<StorageError>::from(hardwood::Error::Poisoned),
        DirectReadErrAdapter::Inner(StorageError::Poisoned(_))
    ));

    // 0-commit DB: `ro.sync()` must still reject with `ReadOnly` (not fall through to Seq::NONE).
    let empty_dir = tempfile::tempdir().expect("empty tempdir");
    HardwoodStore::open(empty_dir.path()).expect("init empty").close();
    let ro_empty = HardwoodKvStore::open(empty_dir.path(), true).expect("open empty ro");
    assert!(matches!(ro_empty.sync(), Err(StorageError::ReadOnly)));
    assert!(!ro_empty.has_unsynced_commits().expect("has_unsynced empty ro"));
    ro_empty.close();

    let dir = tempfile::tempdir().expect("tempdir");
    {
        let rw = HardwoodStore::open(dir.path()).expect("open rw");
        let ((), c) = rw
            .write(|tx| {
                tx.put(crate::layout::TREE_META, b"k", b"v")?;
                Ok::<_, HardwoodError>(())
            })
            .expect("write");
        rw.wait_durable_strict(c.seq).expect("sync");
        rw.close();
    }

    let ro = HardwoodKvStore::open(dir.path(), true).expect("open ro");
    assert!(ro.is_read_only());
    assert!(!ro.has_unsynced_commits().expect("has_unsynced on ro"));
    assert!(matches!(ro.sync(), Err(StorageError::ReadOnly)));
    assert!(matches!(ro.sync_seq(0), Err(StorageError::ReadOnly)));
    assert!(matches!(ro.replace_with_dir(empty_dir.path()), Err(HardwoodError::ReadOnly)));
    assert!(matches!(ro.clear_with_meta(&[], &[]), Err(HardwoodError::ReadOnly)));
    assert!(matches!(ro.reset(), Err(HardwoodError::ReadOnly)));
    assert!(matches!(ro.reset_cursor_standalone("c1"), Err(HardwoodError::ReadOnly)));
    let v1 = ro
        .with_read(|txn| {
            let meta = txn.open_subdb_existing("meta", DbFlags::DEFAULT)?.expect("meta exists");
            Ok::<_, StorageError>(txn.get(meta, b"k")?.map(|b| b.into_owned()))
        })
        .expect("with_read ro");
    assert_eq!(v1.as_deref(), Some(&b"v"[..]));
    let v2 = ro
        .with_read_kept(|txn| {
            let meta = txn.open_subdb_existing("meta", DbFlags::DEFAULT)?.expect("meta exists");
            Ok::<_, StorageError>(txn.get(meta, b"k")?.map(|b| b.into_owned()))
        })
        .expect("with_read_kept ro");
    assert_eq!(v2.as_deref(), Some(&b"v"[..]));

    // High #2 & Medium #3: expire owner-thread `ThreadReader(ReadOnly)` via 2 clean-close
    // checkpoints, verify owner-thread eviction + actor RefreshReadOnly keep `committed()` coherent.
    let initial_seq = ro.committed().expect("initial committed");
    let mut latest_seq = initial_seq;
    for step in 0u8..2 {
        let rw = HardwoodStore::open(dir.path()).expect("open checkpoint writer");
        let key = format!("cp-{step}");
        let ((), c) = rw
            .write(|tx| {
                tx.put(crate::layout::TREE_META, key.as_bytes(), b"ok")?;
                Ok::<_, HardwoodError>(())
            })
            .expect("write checkpoint row");
        latest_seq = c.seq;
        rw.close();
    }
    // H6: pre-flight expired `ReadOnly` refreshes transparently on the first call AND refreshes
    // the actor's `ReadOnly` so `committed()` advances without throwing `SnapshotExpired`.
    let preflight_val = ro
        .with_read(|txn| {
            let meta = txn.open_subdb_existing("meta", DbFlags::DEFAULT)?.expect("meta");
            Ok::<_, StorageError>(txn.get(meta, b"cp-1")?.map(|b| b.into_owned()))
        })
        .expect("pre-flight expired owner-thread ReadOnly must refresh transparently");
    assert_eq!(preflight_val.as_deref(), Some(&b"ok"[..]));
    let after_seq = ro.committed().expect("committed after preflight refresh");
    assert!(after_seq >= latest_seq, "actor committed() must advance after owner-thread ReadOnly refresh");

    // Round-2 High #1 + H6: owner-thread `with_read()` pre-flight refreshing AND mid-closure
    // expiring while holding an active `begin_read()` must NOT self-deadlock on `ActorCmd::RefreshReadOnly`.
    let held_ro = ro.begin_read().expect("begin_read on ro");
    for step in 2u8..4 {
        let rw = HardwoodStore::open(dir.path()).expect("open checkpoint writer");
        let key = format!("cp-{step}");
        let ((), _) = rw
            .write(|tx| {
                tx.put(crate::layout::TREE_META, key.as_bytes(), b"ok2")?;
                Ok::<_, HardwoodError>(())
            })
            .expect("write checkpoint row");
        rw.close();
    }
    let nested_val = ro
        .with_read(|txn| {
            let meta = txn.open_subdb_existing("meta", DbFlags::DEFAULT)?.expect("meta");
            Ok::<_, StorageError>(txn.get(meta, b"cp-3")?.map(|b| b.into_owned()))
        })
        .expect("pre-flight refresh while holding begin_read must succeed without deadlocking");
    assert_eq!(nested_val.as_deref(), Some(&b"ok2"[..]));

    let mid_exp = ro
        .with_read(|txn| {
            let meta = txn.open_subdb_existing("meta", DbFlags::DEFAULT)?.expect("meta");
            let _ = txn.get(meta, b"k")?;
            for step in 4u8..6 {
                let rw = HardwoodStore::open(dir.path()).expect("open checkpoint writer mid-snap");
                let key = format!("cp-{step}");
                rw.write(|tx| {
                    tx.put(crate::layout::TREE_META, key.as_bytes(), b"ok3")?;
                    Ok::<_, HardwoodError>(())
                })
                .expect("write mid checkpoint row");
                rw.close();
            }
            Ok::<_, StorageError>(())
        })
        .expect_err("mid-closure 2-checkpoint expiry while holding begin_read must return SnapshotExpired");
    assert!(matches!(mid_exp, StorageError::SnapshotExpired(_)), "got {mid_exp:?}");
    drop(held_ro);
    ro.close();
}

#[test]
fn stage1a_p0_and_high_unit_tests() {
    use crate::{CursorPassTarget, CursorPositionTarget};
    use std::ops::Bound;

    let dir = tempfile::tempdir().expect("tempdir");
    let main_tid = std::thread::current().id();
    let path = dir.path().to_path_buf();
    // P0.1: `open_with_owner_thread(Some(main_tid))` from background thread enables zero-hop reads on main thread.
    let store = std::thread::spawn(move || {
        HardwoodKvStore::open_with_owner_thread(&path, false, None, Some(main_tid)).expect("open")
    })
    .join()
    .unwrap();
    assert_eq!(store.actor.owner_thread, main_tid);

    // Seed meta + entities + test H1 `HardwoodActorWriteTxn::delete_range` on eager & lazy txns.
    let (meta, entities) = {
        let mut tx = store.begin_write().expect("begin_write");
        let meta = KvMut::open_subdb(&mut tx, "meta", DbFlags::DEFAULT).expect("meta");
        let entities = KvMut::open_subdb(&mut tx, "entities", DbFlags::DEFAULT).expect("entities");
        KvMut::put(&mut tx, meta, b"seed", b"1").expect("put seed");
        for k in [b"a", b"b", b"c", b"d"] {
            KvMut::put(&mut tx, entities, k, k).expect("put ent");
        }
        assert_eq!(
            KvMut::delete_range(&mut tx, entities, Bound::Included(&b"b"[..]), Bound::Excluded(&b"d"[..])).unwrap(),
            2
        );
        let receipt = tx.commit().expect("commit");
        // P0.2: `sync_seq` accepts exact committed seq and rejects fabricated other-epoch seq.
        store.sync_seq(receipt.txnid).expect("sync_seq ok");
        let bogus = crate::layout::seq_to_u64(Seq::new(77, 1));
        assert!(store.sync_seq(bogus).is_err(), "sync_seq must reject wrong-epoch seq");
        (meta, entities)
    };

    // P0.4: `replace_subdb_sorted` on invalid handle returns InvalidSubDb without deadlocking;
    // iterator Err propagates that exact Err; valid sorted stream replaces entries cleanly.
    {
        let mut tx = store.begin_write().expect("begin_write p04");
        let rows = vec![Ok((b"k1".to_vec(), b"v1".to_vec()))];
        let mut iter = rows.into_iter();
        let err = tx.replace_subdb_sorted(SubDbHandle::from_raw(999_999), &mut iter).unwrap_err();
        assert!(matches!(err, StorageError::InvalidSubDb { .. }), "got {err:?}");

        type SortedRow = Result<(Vec<u8>, Vec<u8>), StorageError>;
        let err_rows: Vec<SortedRow> =
            vec![Ok((b"k1".to_vec(), b"v1".to_vec())), Err(StorageError::InvalidArgument("iter-boom".into()))];
        let mut err_iter = err_rows.into_iter();
        let err2 = tx.replace_subdb_sorted(entities, &mut err_iter).unwrap_err();
        assert!(matches!(err2, StorageError::InvalidArgument(ref m) if m == "iter-boom"), "got {err2:?}");

        // Valid sorted replacement including multi-chunk (>256 rows) exercises chunk ack loop.
        let big: Vec<SortedRow> = (0u16..300).map(|i| Ok((i.to_be_bytes().to_vec(), b"v".to_vec()))).collect();
        let mut big_iter = big.into_iter();
        tx.replace_subdb_sorted(entities, &mut big_iter).expect("valid replace_subdb_sorted");
        let _ = tx.commit().expect("commit p04");
    }

    // H5: all 5 mutating `*_in_tx` methods on a lazy unit upgrade and populate `commit_seq_override()`.
    {
        let spec =
            CursorAdvanceSpec { position: CursorPositionTarget::ThisCommit, pass: CursorPassTarget::None, version: 1 };
        let mut u1 = store.begin_lazy_write().expect("u1");
        let rf = u1.reads_from_seq().unwrap();
        assert_eq!(u1.commit_seq_override(), None);
        u1.advance_cursor_in_tx("p1", None, &spec).expect("advance_cursor_in_tx");
        assert!(u1.commit_seq_override().unwrap() > rf);
        let _ = u1.commit().expect("commit u1");

        let mut u2 = store.begin_lazy_write().expect("u2");
        let _ = u2.reset_cursor_in_tx("p1").expect("reset_cursor_in_tx");
        assert!(u2.commit_seq_override().is_some());
        u2.abort();

        let mut u3 = store.begin_lazy_write().expect("u3");
        let _ = u3.write_feed_entries_in_tx(Seq::new(0, 1), Vec::new()).expect("write_feed_entries_in_tx");
        assert!(u3.commit_seq_override().is_some());
        u3.abort();

        let mut u4 = store.begin_lazy_write().expect("u4");
        let _ = u4.prune_feed_to_active_cursors_in_tx().expect("prune_feed_to_active_cursors_in_tx");
        assert!(u4.commit_seq_override().is_some());
        u4.abort();

        let mut u5 = store.begin_lazy_write().expect("u5");
        u5.mark_maintains_in_tx().expect("mark_maintains_in_tx");
        assert!(u5.commit_seq_override().is_some());
        u5.abort();

        // Lazy unit delete_range + replace_subdb_sorted on invalid handle.
        let mut u6 = store.begin_lazy_write().expect("u6");
        assert!(KvMut::delete_range(&mut u6, entities, Bound::Unbounded, Bound::Unbounded).unwrap() >= 300);
        let mut bad_iter = std::iter::once(Ok((b"a".to_vec(), b"b".to_vec())));
        assert!(matches!(
            u6.replace_subdb_sorted(SubDbHandle::from_raw(999_998), &mut bad_iter),
            Err(StorageError::InvalidSubDb { .. })
        ));
        u6.abort();
    }

    // P0.3: poisoned lazy unit `CommitSavepoint` & `AbortSavepoint` unwind without spinning.
    {
        let mut unit = store.begin_lazy_write().expect("lazy p03");
        let _ = unit.get(meta, b"seed").expect("tracked read");
        let peer_dir = dir.path().to_path_buf();
        std::thread::spawn(move || {
            let peer = HardwoodStore::open(&peer_dir).expect("peer");
            peer.write(|tx| {
                tx.put(crate::layout::TREE_META, b"seed", b"conflict")?;
                Ok::<_, HardwoodError>(())
            })
            .expect("peer write");
            peer.close();
        })
        .join()
        .unwrap();
        let sp = unit.begin_savepoint().expect("sp");
        let _ = KvMut::put(&mut unit, meta, b"seed", b"mine"); // triggers WriteConflict & poisons unit
        assert!(unit.commit_savepoint(sp).is_err(), "CommitSavepoint on poisoned unit must return Err");
        assert_eq!(unit.savepoint_depth(), sp, "depth preserved after failed CommitSavepoint");
        unit.abort_savepoint(sp).expect("AbortSavepoint unwinds poisoned unit cleanly");
        assert_eq!(unit.savepoint_depth(), 0);
        unit.abort();
    }

    // P0.5: `ACTIVE_ACTOR_WRITES` rejects same-thread `begin_read`, `with_read`, `committed`,
    // `durable`, `sync`, `sync_seq`, `begin_write`; and `sync_at_exit` skips blocked actor cleanly.
    {
        let tx = store.begin_write().expect("active write p05");
        assert!(matches!(store.begin_read(), Err(StorageError::InvalidArgument(_))));
        assert!(matches!(store.with_read(|_| Ok::<_, StorageError>(())), Err(StorageError::InvalidArgument(_))));
        assert!(matches!(store.committed(), Err(HardwoodError::InvalidArgument(_))));
        assert!(matches!(store.durable(Seq::NONE), Err(HardwoodError::InvalidArgument(_))));
        assert!(matches!(store.sync(), Err(StorageError::InvalidArgument(_))));
        assert!(matches!(store.sync_seq(0), Err(StorageError::InvalidArgument(_))));
        assert!(matches!(store.begin_write(), Err(StorageError::InvalidArgument(_))));
        assert!(store.actor.cmd_queue.state.lock().unwrap().items.is_empty());
        store.sync_at_exit(Duration::from_secs(2)).expect("sync_at_exit falls back without deadlocking");
        assert!(
            store.actor.cmd_queue.state.lock().unwrap().items.is_empty(),
            "sync_at_exit while holding write must skip actor cmd_queue"
        );
        // Calling `close_with_timeout(Some(2s))` solo while holding an active write txn on the SAME thread
        // aborts the write, completes shutdown cleanly within budget, and marks `shutdown_done = true`.
        store.close_with_timeout(Some(Duration::from_secs(2)));
        assert!(*store.actor.shutdown_done.0.lock().unwrap(), "shutdown_done must be true after timed close");
        assert!(!store.actor.is_actor_alive(), "actor thread must have exited");
        drop(tx);
    }

    // Concurrent `close()` callers wait on `shutdown_done` latch cleanly.
    let dir2 = tempfile::tempdir().expect("tempdir2");
    let store2 = HardwoodKvStore::open(dir2.path(), false).expect("open2");
    let s2_clone = store2.clone();
    let h2 = std::thread::spawn(move || s2_clone.close());
    store2.close();
    h2.join().unwrap();
    assert!(*store2.actor.shutdown_done.0.lock().unwrap());
}

#[test]
fn stage1b_holds_in_tx_eager_lazy_poison_and_recovery() {
    use std::io::{Seek, SeekFrom, Write};

    let dir = tempfile::tempdir().expect("tempdir");
    let store = HardwoodKvStore::open(dir.path(), false).expect("open");

    // Commit S1 and sync durably.
    let s1 = {
        let mut tx = store.begin_write().expect("w1");
        let meta = KvMut::open_subdb(&mut tx, "meta", DbFlags::DEFAULT).expect("meta");
        KvMut::put(&mut tx, meta, b"k", b"v1").expect("put");
        let r = tx.commit().expect("c1");
        store.sync_seq(r.txnid).expect("sync s1");
        crate::layout::u64_to_seq(r.txnid)
    };

    // Snapshot directory state while S1 is durable in journal (before S2).
    let crash_dir = tempfile::tempdir().expect("crash_dir");
    for entry in std::fs::read_dir(dir.path()).expect("read_dir") {
        let entry = entry.expect("entry");
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if name_str == "data" || name_str.starts_with("journal-") {
            std::fs::copy(entry.path(), crash_dir.path().join(&name)).expect("copy");
        }
    }

    // Eager write txn `holds_in_tx`: NONE -> true, s1 -> true, next/future -> false, wrong epoch -> false.
    {
        let mut tx = store.begin_write().expect("eager");
        assert!(tx.holds_in_tx(Seq::NONE).unwrap());
        assert!(tx.holds_in_tx(s1).unwrap());
        let future = Seq::new(s1.epoch(), s1.place() + 1);
        assert!(!tx.holds_in_tx(future).unwrap(), "uncommitted future seq must not hold");
        assert!(!tx.holds_in_tx(Seq::new(s1.epoch() + 9, 1)).unwrap());
        tx.abort();
    }

    // Commit S2 on live store (will be absent/lost in crash_dir).
    let s2 = {
        let mut tx = store.begin_write().expect("w2");
        let meta = KvMut::open_subdb(&mut tx, "meta", DbFlags::DEFAULT).expect("meta");
        KvMut::put(&mut tx, meta, b"k", b"v2").expect("put2");
        let r = tx.commit().expect("c2");
        crate::layout::u64_to_seq(r.txnid)
    };

    // Lazy unit `holds_in_tx`: NONE stays lazy, s2 upgrades and updates commit_seq/reads_from, future is false.
    {
        let mut u = store.begin_lazy_write().expect("lazy");
        assert!(u.holds_in_tx(Seq::NONE).unwrap());
        assert_eq!(u.commit_seq_override(), None, "Seq::NONE must not upgrade lazy unit");
        assert!(u.holds_in_tx(s2).unwrap());
        assert!(u.commit_seq_override().is_some());
        assert_eq!(u.reads_from_seq(), Some(crate::layout::seq_to_u64(s2)));
        assert!(!u.holds_in_tx(Seq::new(s2.epoch(), s2.place() + 1)).unwrap());
        u.abort();
    }

    // Lazy unit `holds_in_tx`: when a peer commits S3 AFTER `begin_lazy_write` (opened at S2)
    // and BEFORE `holds_in_tx(s3)`, `holds_in_tx` must update `reads_from_seq()` to S3.
    {
        let mut u = store.begin_lazy_write().expect("lazy concurrent advance");
        assert_eq!(u.reads_from_seq(), Some(crate::layout::seq_to_u64(s2)));
        let peer_dir = dir.path().to_path_buf();
        let s3 = std::thread::spawn(move || {
            let peer = HardwoodStore::open(&peer_dir).unwrap();
            let ((), c) = peer
                .write(|tx| {
                    tx.put(crate::layout::TREE_ENTITIES, b"peer-key", b"v3")?;
                    Ok::<_, HardwoodError>(())
                })
                .unwrap();
            peer.close();
            c.seq
        })
        .join()
        .unwrap();
        assert!(u.holds_in_tx(s3).unwrap(), "concurrently committed s3 must hold after upgrade");
        assert_eq!(
            u.reads_from_seq(),
            Some(crate::layout::seq_to_u64(s3)),
            "holds_in_tx must advance reads_from_seq to post-upgrade writer head"
        );
        u.abort();
    }

    // Poisoned lazy unit propagates poison from `holds_in_tx`.
    {
        let mut u = store.begin_lazy_write().expect("lazy poison");
        let meta = u.open_subdb_existing("meta", DbFlags::DEFAULT).unwrap().unwrap();
        let _ = u.get(meta, b"k").unwrap();
        let peer_dir = dir.path().to_path_buf();
        std::thread::spawn(move || {
            let peer = HardwoodStore::open(&peer_dir).unwrap();
            peer.write(|tx| {
                tx.put(crate::layout::TREE_META, b"k", b"peer")?;
                Ok::<_, HardwoodError>(())
            })
            .unwrap();
            peer.close();
        })
        .join()
        .unwrap();
        let _ = KvMut::put(&mut u, meta, b"k", b"mine"); // poisons unit
        assert!(matches!(u.holds_in_tx(s2), Err(HardwoodError::WriteConflict(_))));
        u.abort();
    }
    store.close();

    // Inject torn journal tail in `crash_dir` past S1 so reopening triggers real hardwood recovery
    // (new epoch, S1 kept in `ends`, S2 lost!).
    let seg = std::fs::read_dir(crash_dir.path())
        .unwrap()
        .filter_map(Result::ok)
        .map(|e| e.path())
        .find(|p| p.file_name().is_some_and(|n| n.to_string_lossy().starts_with("journal-")))
        .expect("journal segment");
    {
        let mut f = std::fs::OpenOptions::new().write(true).open(&seg).unwrap();
        f.seek(SeekFrom::Start(4 * 4096)).unwrap();
        f.write_all(&[0xAA; 2 * 4096]).unwrap();
        f.sync_all().unwrap();
    }
    let rec = HardwoodKvStore::open(crash_dir.path(), false).expect("recover crash_dir");
    assert!(rec.open_report().restored.is_some(), "torn tail must trigger real recovery");
    let mut u_rec = rec.begin_lazy_write().expect("lazy on recovered");
    assert!(u_rec.holds_in_tx(s1).unwrap(), "kept commit S1 must hold across recovery epoch bump");
    assert!(!u_rec.holds_in_tx(s2).unwrap(), "lost commit S2 must NOT hold after recovery");
    u_rec.abort();
    rec.close();
}

#[test]
fn cursor_revision_survives_aborted_roots_across_lazy_and_eager_units() {
    let dir = tempfile::tempdir().unwrap();
    let store = HardwoodKvStore::open(dir.path(), false).unwrap();
    let spec = CursorAdvanceSpec {
        position: crate::CursorPositionTarget::ThisCommit,
        pass: crate::CursorPassTarget::None,
        version: 1,
    };
    let mut lazy = store.begin_lazy_write().unwrap();
    let aborted = lazy.advance_cursor_in_tx("p", None, &spec).unwrap();
    lazy.abort();
    let mut eager = store.begin_write().unwrap();
    let second = eager.advance_cursor_in_tx("p", None, &spec).unwrap();
    eager.abort();
    let mut next = store.begin_lazy_write().unwrap();
    let live = next.advance_cursor_in_tx("p", None, &spec).unwrap();
    assert_eq!(aborted.native_pin, live.native_pin);
    assert!(aborted.rev < second.rev && second.rev < live.rev);
    for stale in [aborted, second] {
        assert!(matches!(next.advance_cursor_in_tx("p", Some(&stale), &spec), Err(HardwoodError::CursorMoved)));
    }
    next.commit().unwrap();
    store.close();
}

#[test]
fn stage1c2b_list_cursors_for_dump_tracks_caught_up_behind_pass_reset_and_foreign_thread() {
    let dir = tempfile::tempdir().unwrap();
    let store = std::sync::Arc::new(HardwoodKvStore::open(dir.path(), false).unwrap());

    // 1. Write a feed entry and advance 4 cursors:
    //    - `behind`: at commit 1 (before commit 2's feed entry)
    //    - `reset_me`: created then reset (soft tombstone — must be omitted)
    //    - `mid_pass`: active `pass: ThisCommit` (must report `caught_up == false`)
    //    - `caught`: advanced at commit 2 after the final feed entry (must report `caught_up == true`)
    {
        let mut hw = store.begin_lazy_write().unwrap();
        let c_behind = hw
            .advance_cursor_in_tx(
                "behind",
                None,
                &CursorAdvanceSpec {
                    position: crate::CursorPositionTarget::ThisCommit,
                    pass: crate::CursorPassTarget::None,
                    version: 1,
                },
            )
            .unwrap();
        hw.write_feed_entries_in_tx(
            c_behind.position.sequence,
            vec![crate::feed::FeedDeltaEntry { entity_id: "e1".into(), type_id: 1, destroyed: false }],
        )
        .unwrap();
        hw.advance_cursor_in_tx(
            "reset_me",
            None,
            &CursorAdvanceSpec {
                position: crate::CursorPositionTarget::ThisCommit,
                pass: crate::CursorPassTarget::None,
                version: 2,
            },
        )
        .unwrap();
        hw.commit().unwrap();
    }
    {
        let mut hw = store.begin_lazy_write().unwrap();
        let c_caught = hw
            .advance_cursor_in_tx(
                "caught",
                None,
                &CursorAdvanceSpec {
                    position: crate::CursorPositionTarget::ThisCommit,
                    pass: crate::CursorPassTarget::None,
                    version: 3,
                },
            )
            .unwrap();
        hw.write_feed_entries_in_tx(
            c_caught.position.sequence,
            vec![crate::feed::FeedDeltaEntry { entity_id: "e2".into(), type_id: 1, destroyed: false }],
        )
        .unwrap();
        hw.advance_cursor_in_tx(
            "mid_pass",
            None,
            &CursorAdvanceSpec {
                position: crate::CursorPositionTarget::ThisCommit,
                pass: crate::CursorPassTarget::ThisCommit,
                version: 4,
            },
        )
        .unwrap();
        // A numeric continuation refers to published history, not a pending sequence.
        hw.commit().unwrap();
        let mut hw = store.begin_lazy_write().unwrap();
        hw.advance_cursor_in_tx(
            "mid_key",
            None,
            &CursorAdvanceSpec {
                position: crate::CursorPositionTarget::Concrete(crate::ChangedPosition {
                    sequence: c_caught.position.sequence,
                    key: Some(format!("0001@{:016x}:e2", crate::layout::seq_to_u64(c_caught.position.sequence))),
                }),
                pass: crate::CursorPassTarget::None,
                version: 5,
            },
        )
        .unwrap();
        assert!(hw.reset_cursor_in_tx("reset_me").unwrap());
        hw.commit().unwrap();
    }

    let check_list = |got: Vec<DumpCursorEntry>| {
        let map: std::collections::BTreeMap<String, (u32, bool)> =
            got.into_iter().map(|c| (c.name, (c.value.version, c.caught_up))).collect();
        assert_eq!(map.len(), 4, "reset tombstone must be omitted, got {map:?}");
        assert_eq!(map.get("behind"), Some(&(1, false)));
        assert_eq!(map.get("caught"), Some(&(3, true)));
        assert_eq!(map.get("mid_pass"), Some(&(4, false)));
        assert_eq!(map.get("mid_key"), Some(&(5, false)));
    };

    // Owner-thread `Snap` path:
    let direct = store
        .with_read(|ro| {
            let list = ro.list_cursors_for_dump().unwrap();
            let oldest = list.iter().find(|c| c.name == "behind").unwrap();
            assert_eq!(ro.read_cursor("behind").unwrap().as_ref(), Some(&oldest.value));
            Ok::<_, StorageError>(list)
        })
        .unwrap();
    check_list(direct);

    // Foreign-thread `Actor` path (`RoCmd::ListCursorsForDump`):
    let store_bg = std::sync::Arc::clone(&store);
    let foreign = std::thread::spawn(move || {
        store_bg.with_read(|ro| Ok::<_, StorageError>(ro.list_cursors_for_dump().unwrap())).unwrap()
    })
    .join()
    .unwrap();
    check_list(foreign);

    store.close();

    // Direct `has_feed_entries_after_snap` boundary (`deleted_through > after` vs `==`)
    // AND `list_cursors_for_dump_snap` desync detection (`native != Some(expected_pin)`):
    let dir2 = tempfile::tempdir().unwrap();
    let raw_hw = HardwoodStore::open(dir2.path()).unwrap();
    let (seq_k, _) = raw_hw
        .write(|tx| {
            let s = crate::store::tx_commit_seq(tx)?;
            tx.put(
                crate::layout::TREE_META,
                crate::layout::META_FEED_DELETED_THROUGH,
                &crate::layout::seq_to_be_bytes(s),
            )?;
            Ok::<_, HardwoodError>(s)
        })
        .unwrap();
    let seq_before = crate::layout::u64_to_seq(crate::layout::seq_to_u64(seq_k) - 1);
    raw_hw
        .read(|snap| {
            assert!(
                crate::feed::has_feed_entries_after_snap(snap, seq_before)?,
                "deleted_through > after must report true"
            );
            assert!(
                !crate::feed::has_feed_entries_after_snap(snap, seq_k)?,
                "deleted_through == after with no feed entries after k must report false"
            );
            Ok::<_, HardwoodError>(())
        })
        .unwrap();
    // Advance a cursor natively, then advance native `\0cursors` past the envelope pin to trigger desync!
    let (c_seq, _) = raw_hw
        .write(|tx| {
            let c = crate::cursors::advance_cursor_tx(
                tx,
                "desync_c",
                None,
                &CursorAdvanceSpec {
                    position: crate::CursorPositionTarget::ThisCommit,
                    pass: crate::CursorPassTarget::None,
                    version: 1,
                },
            )?;
            Ok::<_, HardwoodError>(c.native_pin)
        })
        .unwrap();
    raw_hw
        .write(|tx| {
            let s2 = crate::store::tx_commit_seq(tx)?;
            tx.advance(b"desync_c", Some(c_seq), s2)?;
            Ok::<_, HardwoodError>(())
        })
        .unwrap();
    let desync_err = raw_hw.read(crate::cursors::list_cursors_for_dump_snap).unwrap_err();
    assert!(matches!(desync_err, HardwoodError::Corrupted(_)), "expected Corrupted, got {desync_err:?}");
    raw_hw.close();
}

#[test]
fn stage2a_drop_subdb_drops_tree_and_unregisters_dynamic_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let store = HardwoodKvStore::open(dir.path(), false).unwrap();

    // 1. Create dynamic index tree via `open_subdb` and populate it.
    {
        let mut u = store.begin_lazy_write().unwrap();
        let h = u.open_subdb("idx/42/0", DbFlags::DEFAULT).unwrap();
        u.put(h, b"k", b"v").unwrap();
        u.commit().unwrap();
    }
    // Verify tree exists and is listed in META_TREE_MANIFEST.
    {
        let ro = store.begin_read().unwrap();
        let h = ro.open_subdb_existing("idx/42/0", DbFlags::DEFAULT).unwrap().expect("tree exists");
        assert_eq!(ro.get(h, b"k").unwrap().as_deref(), Some(b"v".as_slice()));
        let meta = ro.open_subdb_existing("meta", DbFlags::DEFAULT).unwrap().unwrap();
        let manifest = crate::layout::decode_tree_manifest(
            ro.get(meta, crate::layout::META_TREE_MANIFEST).unwrap().unwrap().as_ref(),
        )
        .unwrap();
        assert!(manifest.contains(&b"idx/42/0".to_vec()));
    }

    // 2. Drop the dynamic tree via `begin_lazy_write` (`run_lazy_unit_loop`) AND `begin_write` (`run_write_loop`).
    {
        let mut u = store.begin_lazy_write().unwrap();
        assert!(u.drop_subdb("idx/42/0").unwrap());
        assert!(!u.drop_subdb("idx/42/0").unwrap());
        assert!(!u.drop_subdb("idx/999/0").unwrap());
        u.commit().unwrap();
    }
    // Verify tree is gone AND removed from META_TREE_MANIFEST.
    {
        let ro = store.begin_read().unwrap();
        assert!(ro.open_subdb_existing("idx/42/0", DbFlags::DEFAULT).unwrap().is_none());
        let meta = ro.open_subdb_existing("meta", DbFlags::DEFAULT).unwrap().unwrap();
        assert!(ro.get(meta, crate::layout::META_TREE_MANIFEST).unwrap().is_none());
    }

    {
        let mut w = store.begin_write().unwrap();
        let h = w.open_subdb("idx/55/0", DbFlags::DEFAULT).unwrap();
        w.put(h, b"k55", b"v55").unwrap();
        w.commit().unwrap();
    }
    {
        let mut w = store.begin_write().unwrap();
        assert!(w.drop_subdb("idx/55/0").unwrap());
        assert!(!w.drop_subdb("idx/55/0").unwrap());
        w.commit().unwrap();
    }

    // 3. Dropping a primary tree does not corrupt META_TREE_MANIFEST (covers `!PRIMARY_TREES.contains`).
    {
        let mut u = store.begin_lazy_write().unwrap();
        let h = u.open_subdb("idx/77/0", DbFlags::DEFAULT).unwrap();
        u.put(h, b"a", b"b").unwrap();
        let _ = u.open_subdb("adj", DbFlags::DEFAULT).unwrap();
        assert!(u.drop_subdb("adj").unwrap());
        u.commit().unwrap();
    }
    {
        let ro = store.begin_read().unwrap();
        let meta = ro.open_subdb_existing("meta", DbFlags::DEFAULT).unwrap().unwrap();
        let manifest = crate::layout::decode_tree_manifest(
            ro.get(meta, crate::layout::META_TREE_MANIFEST).unwrap().unwrap().as_ref(),
        )
        .unwrap();
        assert_eq!(manifest, vec![b"idx/77/0".to_vec()]);
    }

    store.close();
}

#[test]
fn a_cursor_past_the_first_page_pins_history_until_replacement() {
    use crate::cursors::{advance_cursor_tx, min_active_cursor_pin_snap, min_active_cursor_pin_tx};

    let dir = tempfile::tempdir().unwrap();
    let store = HardwoodStore::open(dir.path()).unwrap();
    let spec = CursorAdvanceSpec {
        position: crate::CursorPositionTarget::ThisCommit,
        pass: crate::CursorPassTarget::None,
        version: 1,
    };
    let (first, _) = store.write(|tx| advance_cursor_tx(tx, "z", None, &spec)).unwrap();
    // Cursor scans read at most 64 names at a time. Put the oldest pin last.
    let (max_rev, _) = store
        .write(|tx| {
            let mut last = first.rev;
            for i in 0..64 {
                last = advance_cursor_tx(tx, &format!("a{i:02}"), None, &spec)?.rev;
            }
            assert_eq!(min_active_cursor_pin_tx(tx)?, Some(first.native_pin));
            Ok::<_, HardwoodError>(last)
        })
        .unwrap();
    assert_eq!(store.read(min_active_cursor_pin_snap).unwrap().0, Some(first.native_pin));
    store.clear(&[], &[]).unwrap();
    store
        .read(|snap| {
            assert_eq!(min_active_cursor_pin_snap(snap)?, None);
            assert_eq!(snap.cursor(b"z")?, None);
            Ok::<_, HardwoodError>(())
        })
        .unwrap();
    let (again, _) = store.write(|tx| advance_cursor_tx(tx, "z", None, &spec)).unwrap();
    assert!(again.rev > max_rev, "a replacement preserves all previously issued revisions");
}

#[test]
fn a_lazy_writer_without_reads_checks_for_replacement_at_upgrade() {
    let dir = tempfile::tempdir().unwrap();
    let store = HardwoodKvStore::open(dir.path(), false).unwrap();
    let peer = HardwoodKvStore::open(dir.path(), false).unwrap();
    let reader = HardwoodKvStore::open(dir.path(), true).unwrap();
    let read_gen = reader.actor.epoch_gen.load(Ordering::Acquire);
    let write_gen = store.actor.epoch_gen.load(Ordering::Acquire);

    // With no tracked reads, the writer can upgrade without a key conflict.
    // It still has to reject the old handle, even on a fresh snapshot.
    let before = store.begin_lazy_write().unwrap();
    let reset = peer.reset().unwrap();
    let reject = |mut tx: HardwoodActorWriteTxn| {
        assert!(matches!(
            tx.ensure_write_upgraded_hw(),
            Err(HardwoodError::DataReplaced { known_epoch: 0, current_epoch }) if current_epoch == reset.replacement_epoch
        ));
        assert!(matches!(tx.commit(), Err(StorageError::DataReplaced(_))));
        assert_eq!(peer.committed().unwrap(), reset.seq);
    };
    reject(before);
    reject(store.begin_lazy_write().unwrap());

    assert_eq!(store.replaced_elsewhere().unwrap(), Some(reset.replacement_epoch));
    assert_eq!(reader.replaced_elsewhere().unwrap(), Some(reset.replacement_epoch));
    assert_eq!(reader.actor.epoch_gen.load(Ordering::Acquire), read_gen + 1);
    assert_eq!(store.actor.epoch_gen.load(Ordering::Acquire), write_gen);
    assert!(store.adopt_replacement(reset.replacement_epoch).unwrap());
    let mut current = store.begin_lazy_write().unwrap();
    current.ensure_write_upgraded().unwrap();
    current.abort();
}

#[test]
fn lazy_catalog_entries_and_counts_agree_before_and_after_publication() {
    let dir = tempfile::tempdir().unwrap();
    let store = HardwoodKvStore::open(dir.path(), false).unwrap();
    let mut tx = store.begin_lazy_write().unwrap();
    let items = tx.open_subdb("items", DbFlags::DEFAULT).unwrap();
    for key in [b"a", b"b", b"c"] {
        tx.put(items, key, key).unwrap();
    }
    // The first count resolves the handle through the uncommitted catalog overlay.
    assert_eq!(tx.entries(items).unwrap(), 3);
    let integers = tx.open_subdb("ints", DbFlags::INTEGER_KEY).unwrap();
    tx.put(integers, &3_u64.to_ne_bytes(), b"third").unwrap();
    let committed = tx.commit().unwrap().txnid;
    store
        .with_read_tracked(|ro| {
            assert!(ro.tracks_reads());
            assert_eq!(ro.txnid(), committed);
            ro.entries(items)
        })
        .unwrap();
    let check = || {
        store
            .with_read(|ro| -> Result<(), StorageError> {
                assert_eq!(ro.txnid(), committed);
                assert!(!ro.tracks_reads());
                assert!(ro.is_integer_key(integers)?);
                assert_eq!(ro.open_subdb_existing("items", DbFlags::DEFAULT)?, Some(items));
                assert!(!ro.is_integer_key(items)?);
                assert_eq!(ro.entries(items)?, 3);
                assert_eq!(ro.count_in(items, Bound::Included(b"b"), Bound::Unbounded)?, Some(2));
                assert_eq!(ro.rank(items, b"c")?, Some(2));
                let (key, value) = ro.select(items, 1)?.unwrap().unwrap();
                assert_eq!((key.as_ref(), value.as_ref()), (&b"b"[..], &b"b"[..]));
                assert_eq!(ro.hw_get(b"items", b"b")?, Some(b"b".to_vec()));
                let rows = ro.hw_scan(b"items", &(Bound::Unbounded, Bound::Unbounded), true, 2)?;
                assert_eq!(rows, [(b"c".to_vec(), b"c".to_vec()), (b"b".to_vec(), b"b".to_vec())]);
                Ok(())
            })
            .unwrap();
    };
    check();
    std::thread::scope(|scope| scope.spawn(check).join().unwrap());
    store.close();
}

#[test]
fn file_geometry_and_catalog_survive_reopen_on_both_kinds_of_attachment() {
    use elmdb_storage::{KvStore, KvWrite};

    for bytes in [4096, 8192, 16384, 65536] {
        let dir = tempfile::tempdir().unwrap();
        let db = hardwood::Db::open_with(dir.path(), hardwood::Options::default().page_size(bytes)).unwrap();
        db.write(|tx| tx.put(b"foreign", b"key", b"value")).unwrap();
        let (_, commit) = db.write(|tx| tx.delete(b"foreign", b"key")).unwrap();
        db.wait_durable(commit.seq).unwrap();
        drop(db);
        for ro in [true, false] {
            let store = HardwoodKvStore::open(dir.path(), ro).unwrap();
            assert_eq!(store.page_size(), bytes as usize);
            // On a busy machine the answer can take longer than a caller waits for it.
            let free_pages = || {
                let until = Instant::now() + Duration::from_secs(20);
                loop {
                    let pages = store.free_pages().unwrap();
                    if ro || pages.is_some() {
                        return pages;
                    }
                    assert!(Instant::now() < until, "a handle that can write counts its free pages");
                    std::thread::sleep(Duration::from_millis(5));
                }
            };
            let available = free_pages();
            assert_eq!(available.is_none(), ro);
            std::thread::scope(|scope| {
                let worker = scope.spawn(|| {
                    let pages = free_pages();
                    assert_eq!(
                        try_with_thread_readers(|m| m.borrow().contains_key(&store.actor.lock_scope)),
                        Some(false),
                        "a stats call on a worker must not keep a thread-local database open"
                    );
                    pages
                });
                assert_eq!(worker.join().unwrap(), available);
            });
            store
                .with_read(|snap| -> Result<(), StorageError> {
                    assert!(store.has_user_trees(snap).unwrap());
                    Ok(())
                })
                .unwrap();
            if !ro {
                let mut write = store.begin_write().unwrap();
                assert!(write.started_non_empty().unwrap());
                drop(write);
                let mut lazy = store.begin_lazy_write().unwrap();
                assert!(lazy.started_non_empty().unwrap());
            }
            store.close();
        }
    }
}

#[test]
fn stage2b_open_subdb_ro_and_has_user_trees_regression() {
    use elmdb_storage::{DbFlags, KvMut, KvRead, KvStore, KvWrite};

    // 1. Existing 0-commit directory (simulating crash before first elmdb meta commit) must
    //    NOT be treated as a foreign non-empty DB, and `open_subdb_ro` returns None when `meta`
    //    is absent across both direct (`with_read`) and actor (`begin_read`) transactions.
    let dir = tempfile::tempdir().unwrap();
    HardwoodStore::open(dir.path()).unwrap().close();

    let store = HardwoodKvStore::open(dir.path(), false).unwrap();
    assert!(!store.was_fresh());
    store
        .with_read(|ro| -> Result<(), StorageError> {
            assert!(!store.has_user_trees(ro).unwrap(), "0-commit existing dir must not brick reopen");
            assert!(ro.open_subdb_ro("meta", DbFlags::DEFAULT)?.is_none());
            assert!(ro.open_subdb_ro("entities", DbFlags::INTEGER_KEY)?.is_none());
            Ok(())
        })
        .unwrap();
    let store_off = store.clone();
    std::thread::spawn(move || {
        store_off
            .with_read(|ro| -> Result<(), StorageError> {
                assert!(!store_off.has_user_trees(ro).unwrap(), "off-thread 0-commit dir must return false");
                Ok(())
            })
            .unwrap();
    })
    .join()
    .unwrap();
    {
        let ro = store.begin_read().unwrap();
        assert!(ro.open_subdb_ro("meta", DbFlags::DEFAULT).unwrap().is_none());
        assert!(ro.open_subdb_ro("entities", DbFlags::INTEGER_KEY).unwrap().is_none());
    }

    assert!(!store.begin_lazy_write().unwrap().started_non_empty().unwrap());

    // 2. Once `meta` exists (even if empty primary trees like `entities` are absent after `clear`),
    //    `open_subdb_ro` returns `Some` for primary trees and `None` for non-primary trees on
    //    both direct and actor read paths.
    {
        let mut w = store.begin_write().unwrap();
        let meta = w.open_subdb("meta", DbFlags::DEFAULT).unwrap();
        w.put(meta, b"v", b"1").unwrap();
        assert!(!w.started_non_empty().unwrap(), "uncommitted metadata is outside the base catalog");
        w.commit().unwrap();
    }
    store
        .with_read(|ro| -> Result<(), StorageError> {
            assert!(ro.open_subdb_ro("meta", DbFlags::DEFAULT)?.is_some());
            assert!(ro.open_subdb_ro("entities", DbFlags::INTEGER_KEY)?.is_some());
            assert!(ro.open_subdb_ro("idx/nonexistent/0", DbFlags::DEFAULT)?.is_none());
            Ok(())
        })
        .unwrap();
    {
        let ro = store.begin_read().unwrap();
        assert!(ro.open_subdb_ro("meta", DbFlags::DEFAULT).unwrap().is_some());
        assert!(ro.open_subdb_ro("entities", DbFlags::INTEGER_KEY).unwrap().is_some());
        assert!(ro.open_subdb_ro("idx/nonexistent/0", DbFlags::DEFAULT).unwrap().is_none());
    }
    store.close();

    // 3. A non-empty foreign hardwood directory (committed non-elmdb tree, no `meta`) MUST
    //    report `has_user_trees == true`.
    let foreign_dir = tempfile::tempdir().unwrap();
    {
        let raw = HardwoodStore::open(foreign_dir.path()).unwrap();
        let (_, commit) = raw.write(|tx| tx.put(b"foreign_tree", b"k", b"v").map_err(HardwoodError::from)).unwrap();
        raw.wait_durable(commit.seq).unwrap();
        raw.close();
    }
    let foreign_kv = HardwoodKvStore::open(foreign_dir.path(), false).unwrap();
    foreign_kv
        .with_read(|ro| -> Result<(), StorageError> {
            assert!(ro.open_subdb_ro("meta", DbFlags::DEFAULT)?.is_none());
            assert!(foreign_kv.has_user_trees(ro).unwrap());
            Ok(())
        })
        .unwrap();
    // Exercise the off-thread `Actor` branch of `HardwoodDirectReadTxn::has_catalog` as well.
    let foreign_off = foreign_kv.clone();
    std::thread::spawn(move || {
        foreign_off
            .with_read(|ro| -> Result<(), StorageError> {
                assert!(foreign_off.has_user_trees(ro).unwrap());
                Ok(())
            })
            .unwrap();
    })
    .join()
    .unwrap();
    foreign_kv.close();
}

#[test]
fn stage2d_read_tracked_ranges_changed_since_and_journal_changes() {
    let dir = tempfile::tempdir().unwrap();
    let store = std::sync::Arc::new(HardwoodKvStore::open(dir.path(), false).unwrap());
    let (h_meta, h_ent, h_adj, h_emb) = {
        let mut w = store.begin_write().unwrap();
        let h_meta = w.open_subdb("meta", DbFlags::DEFAULT).unwrap();
        let h_ent = w.open_subdb("entities", DbFlags::INTEGER_KEY).unwrap();
        let h_adj = w.open_subdb("adj", DbFlags::DEFAULT).unwrap();
        let h_emb = w.open_subdb("embeddings", DbFlags::DEFAULT).unwrap();
        w.put(h_ent, &1u64.to_ne_bytes(), b"e1").unwrap();
        w.put(h_ent, &2u64.to_ne_bytes(), b"e2").unwrap();
        w.put(h_adj, b"\x05\x00\x01", b"").unwrap();
        w.put(h_meta, b"commit_seq", &1u64.to_be_bytes()).unwrap();
        w.commit().unwrap();
        (h_meta, h_ent, h_adj, h_emb)
    };

    // 1. Owner-thread `with_read_tracked` captures exact ranges; unrelated write leaves them clean!
    let (v1, seq1, ranges_opt) = store
        .with_read_tracked(|ro| -> Result<Option<Vec<u8>>, StorageError> {
            Ok(ro.get(h_ent, &1u64.to_ne_bytes())?.map(|b| b.into_owned()))
        })
        .unwrap();
    assert_eq!(v1.as_deref(), Some(b"e1".as_slice()));
    let ranges = ranges_opt.expect("owner thread RW handle returns Some(Ranges)");
    assert_eq!(store.ranges_changed_since(&ranges, seq1).unwrap(), (false, seq1));

    // Write to an unrelated tree (`adj`): journal fast-path AND both `Snap`/`Actor` fallbacks return false!
    let seq_u64_1 = crate::layout::seq_to_u64(seq1);
    {
        let mut w = store.begin_write().unwrap();
        w.put(h_adj, b"\x05\x00\x09", b"").unwrap();
        w.commit().unwrap();
    }
    let (changed_adj, through_adj) = store.ranges_changed_since(&ranges, seq1).unwrap();
    assert!(!changed_adj);
    assert!(through_adj > seq1, "unchanged check must advance checked_through past seq1");
    // Exercise direct `Snap` fallback AND off-thread `Actor` fallback (`RoCmd::RangesChangedSince`)!
    assert!(!store.with_read(|ro| ro.ranges_changed_since(&ranges, seq1)).unwrap());
    let store_bg = std::sync::Arc::clone(&store);
    let ranges_bg = ranges.clone();
    assert!(
        !std::thread::spawn(move || store_bg.with_read(|ro| ro.ranges_changed_since(&ranges_bg, seq1)).unwrap())
            .join()
            .unwrap()
    );

    // Write to entity 2 on the same leaf page in `entities`: journal fast-path is exact key-level (`false`),
    // while `journal_changes_since` decodes entity 2's point key in BE without broad flag!
    let before_e2 = store.last_txnid().unwrap();
    {
        let mut w = store.begin_write().unwrap();
        w.put(h_ent, &2u64.to_ne_bytes(), b"e2-updated").unwrap();
        w.commit().unwrap();
    }
    assert!(!store.ranges_changed_since(&ranges, seq1).unwrap().0);
    let jc = store.journal_changes_since(before_e2).unwrap().expect("journal available");
    assert_eq!(jc.len(), 1);
    assert!(!jc[0].has_broad_change);
    assert!(jc[0].point_keys.iter().any(|(t, k)| t == "entities" && k.as_slice() == 2u64.to_be_bytes()));
    let jc_all = store.journal_changes_since(seq_u64_1).unwrap().expect("journal available");
    assert_eq!(jc_all.len(), 2);

    // Write to entity 1 (tracked): both journal fast path AND direct snap fallback report true!
    {
        let mut w = store.begin_write().unwrap();
        w.put(h_ent, &1u64.to_ne_bytes(), b"e1-updated").unwrap();
        w.commit().unwrap();
    }
    assert!(store.ranges_changed_since(&ranges, seq1).unwrap().0);
    assert!(store.with_read(|ro| ro.ranges_changed_since(&ranges, seq1)).unwrap());

    // Absent-key read tracked -> inserting that key triggers true!
    let (absent, seq_abs, abs_ranges_opt) = store
        .with_read_tracked(|ro| -> Result<Option<Vec<u8>>, StorageError> {
            Ok(ro.get(h_ent, &99u64.to_ne_bytes())?.map(|b| b.into_owned()))
        })
        .unwrap();
    assert!(absent.is_none());
    let abs_ranges = abs_ranges_opt.unwrap();
    {
        let mut w = store.begin_write().unwrap();
        w.put(h_ent, &99u64.to_ne_bytes(), b"created").unwrap();
        w.commit().unwrap();
    }
    assert!(store.ranges_changed_since(&abs_ranges, seq_abs).unwrap().0);

    // Embeddings write sets `has_broad_change = true` AND clears buffered point keys in `journal_changes_since`.
    let before_emb = store.last_txnid().unwrap();
    {
        let mut w = store.begin_write().unwrap();
        w.put(h_adj, b"\x05\x00\x02", b"").unwrap();
        w.put(h_meta, b"commit_seq", &5u64.to_be_bytes()).unwrap();
        w.put(h_emb, b"vec1", b"bytes").unwrap();
        w.commit().unwrap();
    }
    let jc_emb = store.journal_changes_since(before_emb).unwrap().unwrap();
    assert_eq!(jc_emb.len(), 1);
    assert!(jc_emb[0].has_broad_change);
    assert!(jc_emb[0].point_keys.is_empty());

    // `meta` point key is recorded; pure `"blobs"` write without `maintains` is skipped;
    // pure `"blobs"` write WITH `maintains` is NOT skipped; `drop_subdb` on an index tree
    // (non-point range outside `meta|entities|adj`) sets `has_broad_change = true`!
    let before_meta = store.last_txnid().unwrap();
    let h_blobs = {
        let mut w = store.begin_write().unwrap();
        let hb = w.open_subdb("blobs", DbFlags::DEFAULT).unwrap();
        w.put(h_meta, b"commit_seq", &6u64.to_be_bytes()).unwrap();
        w.commit().unwrap();
        hb
    };
    let jc_meta = store.journal_changes_since(before_meta).unwrap().unwrap();
    assert_eq!(jc_meta.len(), 1);
    assert!(!jc_meta[0].has_broad_change);
    assert!(jc_meta[0].point_keys.iter().any(|(t, k)| t == "meta" && k.as_slice() == b"commit_seq"));

    let before_blob = store.last_txnid().unwrap();
    {
        let mut w = store.begin_write().unwrap();
        w.put(h_blobs, b"b1", b"v1").unwrap();
        w.commit().unwrap();
    }
    assert!(store.journal_changes_since(before_blob).unwrap().unwrap().is_empty());

    let before_maint = store.last_txnid().unwrap();
    {
        let mut w = store.begin_write().unwrap();
        w.put(h_blobs, b"b2", b"v2").unwrap();
        w.mark_maintains().unwrap();
        w.commit().unwrap();
    }
    let jc_maint = store.journal_changes_since(before_maint).unwrap().unwrap();
    assert_eq!(jc_maint.len(), 1);
    assert!(jc_maint[0].maintains);
    assert!(!jc_maint[0].has_broad_change);

    {
        let mut w = store.begin_write().unwrap();
        let h_idx = w.open_subdb("idx/9/0", DbFlags::DEFAULT).unwrap();
        w.put(h_idx, b"k", b"v").unwrap();
        w.commit().unwrap();
    }
    let before_drop = store.last_txnid().unwrap();
    {
        let mut w = store.begin_write().unwrap();
        w.put(h_meta, b"commit_seq", &9u64.to_be_bytes()).unwrap();
        assert!(w.drop_subdb("idx/9/0").unwrap());
        w.commit().unwrap();
    }
    let jc_drop = store.journal_changes_since(before_drop).unwrap().unwrap();
    assert_eq!(jc_drop.len(), 1);
    assert!(jc_drop[0].has_broad_change);
    assert!(jc_drop[0].point_keys.is_empty());

    // Exact `POINT_KEY_CAP = 256` boundary in `journal_changes_since`: 256 stays non-broad, 257 trips broad.
    let before_256 = store.last_txnid().unwrap();
    {
        let mut w = store.begin_write().unwrap();
        for i in 0..256u32 {
            w.put(h_adj, &i.to_be_bytes(), b"").unwrap();
        }
        w.commit().unwrap();
    }
    let jc_256 = store.journal_changes_since(before_256).unwrap().unwrap();
    assert_eq!(jc_256.len(), 1);
    assert!(!jc_256[0].has_broad_change);
    assert_eq!(jc_256[0].point_keys.len(), 256);

    let before_257 = store.last_txnid().unwrap();
    {
        let mut w = store.begin_write().unwrap();
        for i in 0..257u32 {
            w.put(h_adj, &i.to_be_bytes(), b"").unwrap();
        }
        w.commit().unwrap();
    }
    let jc_257 = store.journal_changes_since(before_257).unwrap().unwrap();
    assert_eq!(jc_257.len(), 1);
    assert!(jc_257[0].has_broad_change);
    assert!(jc_257[0].point_keys.is_empty());

    // Absent-tree catalog check (`of_catalog()` without `of_trees()`): probing non-existent `"idx/future/0"`
    // via `open_subdb_ro` tracks its catalog entry; creating it flips `ro.ranges_changed_since` to `true`!
    let (absent_tree, seq_absent_tree, absent_tree_ranges) =
        store.with_read_tracked(|ro| ro.open_subdb_ro("idx/future/0", DbFlags::DEFAULT)).unwrap();
    assert!(absent_tree.is_none());
    let absent_tree_ranges = absent_tree_ranges.unwrap();
    assert!(!store.with_read(|ro| ro.ranges_changed_since(&absent_tree_ranges, seq_absent_tree)).unwrap());
    {
        let mut w = store.begin_write().unwrap();
        let hf = w.open_subdb("idx/future/0", DbFlags::DEFAULT).unwrap();
        w.put(hf, b"k", b"v").unwrap();
        w.commit().unwrap();
    }
    assert!(store.with_read(|ro| ro.ranges_changed_since(&absent_tree_ranges, seq_absent_tree)).unwrap());

    // Active-write re-entrancy guards (Critical #1): `committed()`, `changes()`, and `with_read_tracked`
    // must fail immediately with `InvalidArgument` (zero self-deadlock) while holding a write txn!
    {
        let w = store.begin_write().unwrap();
        assert!(matches!(store.committed(), Err(HardwoodError::InvalidArgument(_))));
        assert!(matches!(store.changes(seq1), Err(HardwoodError::InvalidArgument(_))));
        assert!(matches!(
            store.with_read_tracked(|_| Ok::<_, StorageError>(())),
            Err(StorageError::InvalidArgument(_))
        ));
        w.abort();
    }

    // Off-thread `with_read_tracked` degrades gracefully to `None`.
    let store_bg2 = std::sync::Arc::clone(&store);
    let (_, _, bg_ranges) = std::thread::spawn(move || {
        store_bg2
            .with_read_tracked(|ro| -> Result<Option<Vec<u8>>, StorageError> {
                Ok(ro.get(h_ent, &1u64.to_ne_bytes())?.map(|b| b.into_owned()))
            })
            .unwrap()
    })
    .join()
    .unwrap();
    assert!(bg_ranges.is_none());

    // ReadOnly handle: `with_read_tracked` -> None, `journal_changes_since` -> None,
    // `ranges_changed_since` ALWAYS fails safe (`true`) because `ReadOnly::seq()` stays pinned!
    store.sync().unwrap();
    let ro_store = HardwoodKvStore::open(dir.path(), true).unwrap();
    let (_, ro_seq, ro_ranges) = ro_store
        .with_read_tracked(|ro| -> Result<Option<Vec<u8>>, StorageError> {
            let ro_ent = ro.open_subdb_ro("entities", DbFlags::INTEGER_KEY)?.unwrap();
            Ok(ro.get(ro_ent, &1u64.to_ne_bytes())?.map(|b| b.into_owned()))
        })
        .unwrap();
    assert!(ro_ranges.is_none());
    assert!(ro_store.journal_changes_since(0).unwrap().is_none());
    assert!(ro_store.ranges_changed_since(&ranges, ro_seq).unwrap().0);
    assert!(ro_store.ranges_changed_since(&ranges, seq1).unwrap().0);
    ro_store.close();
    store.close();
    // Closed store refuses `with_read_tracked` with `StorageError::Closed`.
    assert!(matches!(store.with_read_tracked(|_| Ok::<_, StorageError>(())), Err(StorageError::Closed)));
}

#[test]
fn test_no_sync_open_reopen_mismatch_and_not_in_history_error() {
    // 1. read_only + test_no_sync is rejected immediately with InvalidArgument.
    let dir_ro = tempfile::tempdir().unwrap();
    let err = HardwoodKvStore::open_with_options(dir_ro.path(), true, None, true, None).unwrap_err();
    assert!(matches!(err, StorageError::InvalidArgument(_)), "expected InvalidArgument, got {err:?}");

    // 2. test_no_sync DB opens, persists across reopen with test_no_sync=true, and rejects normal open!
    let dir_nosync = tempfile::tempdir().unwrap();
    {
        let store = HardwoodKvStore::open_with_options(dir_nosync.path(), false, None, true, None).unwrap();
        let mut w = store.begin_write().unwrap();
        let h = w.open_subdb("meta", DbFlags::DEFAULT).unwrap();
        w.put(h, b"k", b"v").unwrap();
        w.commit().unwrap();
        store.close();
    }
    // Data header must have the `hardtest` magic (refused by normal `test_no_sync = false`).
    let header = std::fs::read(dir_nosync.path().join("data")).unwrap();
    assert!(header.starts_with(crate::layout::HARDWOOD_TEST_NO_SYNC_MAGIC));
    let mismatch = HardwoodKvStore::open_with_options(dir_nosync.path(), false, None, false, None).unwrap_err();
    assert!(matches!(mismatch, StorageError::WrongFormat(_)), "expected WrongFormat, got {mismatch:?}");
    // Read-only open on a `hardtest` DB MUST ALSO fail with WrongFormat (C2).
    let ro_mismatch = HardwoodKvStore::open_with_options(dir_nosync.path(), true, None, false, None).unwrap_err();
    assert!(matches!(ro_mismatch, StorageError::WrongFormat(_)), "expected WrongFormat on RO, got {ro_mismatch:?}");
    {
        let store = HardwoodKvStore::open_with_options(dir_nosync.path(), false, None, true, None).unwrap();
        let val = store
            .with_read(|ro| -> Result<Option<Vec<u8>>, StorageError> {
                let h = ro.open_subdb_ro("meta", DbFlags::DEFAULT)?.unwrap();
                Ok(ro.get(h, b"k")?.map(|b| b.into_owned()))
            })
            .unwrap();
        assert_eq!(val.as_deref(), Some(b"v".as_slice()));
        // Secondary opens (`wait_durable_async`, `on_found_elsewhere`, `sync_at_exit`) MUST work on test_no_sync (C1)!
        let mut w = store.begin_write().unwrap();
        let h = w.open_subdb("meta", DbFlags::DEFAULT).unwrap();
        w.put(h, b"k2", b"v2").unwrap();
        let receipt = w.commit().unwrap();
        let (tx, rx) = oneshot();
        store.wait_durable_async(Seq::from_be_bytes(receipt.txnid.to_be_bytes()), Box::new(move |res| tx.send(res)));
        let outcome = rx.recv().unwrap();
        assert!(
            matches!(outcome, Ok(crate::WaitDurableOutcome::Durable { .. })),
            "wait_durable_async failed: {outcome:?}"
        );
        let wake_id = store.on_found_elsewhere(Arc::new(|_| {})).unwrap();
        assert!(store.off_found_elsewhere(wake_id));
        // Exercise BOTH actor fast path AND `open_existing_with_test_no_sync` fallback (under active read) in `sync_at_exit`.
        store.sync_at_exit(Duration::from_secs(2)).unwrap();
        let active_ro = store.begin_read().unwrap();
        store.sync_at_exit(Duration::from_secs(2)).unwrap();
        drop(active_ro);
        store.close();
    }

    // 3. Normal DB refuses test_no_sync=true reopen with WrongFormat.
    let dir_normal = tempfile::tempdir().unwrap();
    {
        let store = HardwoodKvStore::open_with_options(dir_normal.path(), false, None, false, None).unwrap();
        let mut w = store.begin_write().unwrap();
        let h = w.open_subdb("meta", DbFlags::DEFAULT).unwrap();
        w.put(h, b"k", b"v").unwrap();
        w.commit().unwrap();
        store.close();
    }
    let mismatch2 = HardwoodKvStore::open_with_options(dir_normal.path(), false, None, true, None).unwrap_err();
    assert!(matches!(mismatch2, StorageError::WrongFormat(_)), "expected WrongFormat, got {mismatch2:?}");

    // 4. HardwoodError::NotInHistory maps cleanly to StorageError::NotInHistory.
    let mapped = StorageError::from(HardwoodError::NotInHistory { seq: Seq::from_be_bytes(1u64.to_be_bytes()) });
    assert!(matches!(mapped, StorageError::NotInHistory(_)), "expected NotInHistory, got {mapped:?}");
}

#[test]
fn hardwood_borrowed_reads_get_with_get_many_with_and_scan_with_across_all_txn_kinds() {
    let dir = tempfile::tempdir().unwrap();
    let store = HardwoodKvStore::open_with_options(dir.path(), false, None, true, None).unwrap();

    // Seed 50 byte-key entries and 50 INTEGER_KEY entries (exercising both <= 32 stack and > 32 heap paths,
    // plus > 32 chunk boundary in `actor_scan_with`), and test `HardwoodStore::write_kv` (`HardwoodWriteTxn`) directly!
    let (h_bytes, h_int) = {
        let mut rw = store.begin_write().unwrap();
        let hb = rw.open_subdb("bytes_t", DbFlags::DEFAULT).unwrap();
        let hi = rw.open_subdb("entities", DbFlags::INTEGER_KEY).unwrap();
        for i in 0u64..50 {
            let k = format!("k-{i:03}");
            let v = format!("v-{i:03}");
            rw.put(hb, k.as_bytes(), v.as_bytes()).unwrap();
            // Include boundary values 255 vs 256 (LE byte inversion) via `i * 100`.
            let ik = i * 100 + 55;
            rw.put(hi, &ik.to_ne_bytes(), v.as_bytes()).unwrap();
        }

        // RYOW inside `HardwoodActorWriteTxn` (eager write): `get_with`, `get_many_with` (> 32 keys), `scan_with` (> 32 rows).
        assert_eq!(rw.get_with::<_, StorageError>(hb, b"k-010", |v| Ok(v.to_vec())).unwrap(), Some(b"v-010".to_vec()));
        assert_eq!(rw.get_with::<_, StorageError>(hb, b"missing", |v| Ok(v.to_vec())).unwrap(), None);
        let int_keys: Vec<[u8; 8]> = (0u64..40).map(|i| (i * 100 + 55).to_ne_bytes()).collect();
        let mut rw_many = Vec::new();
        rw.get_many_with::<_, StorageError>(hi, &int_keys, |idx, opt_v| {
            rw_many.push((idx, opt_v.unwrap().to_vec()));
            Ok(())
        })
        .unwrap();
        assert_eq!(rw_many.len(), 40);
        assert_eq!(rw_many[39], (39, b"v-039".to_vec()));

        let mut rw_rev = Vec::new();
        let _: Option<()> = rw
            .scan_with(
                hi,
                Bound::Included(&(55u64.to_ne_bytes())[..]),
                Bound::Included(&(3955u64.to_ne_bytes())[..]),
                true,
                |k, v| {
                    let n = u64::from_ne_bytes(k.try_into().unwrap());
                    rw_rev.push((n, v.to_vec()));
                    Ok::<_, StorageError>(ControlFlow::Continue(()))
                },
            )
            .unwrap();
        assert_eq!(rw_rev.len(), 40);
        assert_eq!(rw_rev[0].0, 3955);
        assert_eq!(rw_rev[39].0, 55);
        rw.commit().unwrap();
        (hb, hi)
    };

    // 1. Owner-thread `with_read` (`HardwoodDirectReadTxn::Snap` — 0 actor hops!).
    store
        .with_read(|ro| -> Result<(), StorageError> {
            assert_eq!(ro.get_with::<_, StorageError>(h_bytes, b"k-049", |v| Ok(v.to_vec()))?, Some(b"v-049".to_vec()));
            assert_eq!(
                ro.get_with::<_, StorageError>(h_int, &255u64.to_ne_bytes(), |v| Ok(v.to_vec()))?,
                Some(b"v-002".to_vec())
            );

            // Stack path (<= 32) with duplicates and missing keys on both byte and INTEGER_KEY trees.
            let mut b_got = Vec::new();
            ro.get_many_with::<_, StorageError>(
                h_bytes,
                &[&b"k-000"[..], &b"k-000"[..], &b"k-001z"[..], &b"k-002"[..]],
                |idx, v| {
                    b_got.push((idx, v.map(<[u8]>::to_vec)));
                    Ok(())
                },
            )?;
            assert_eq!(
                b_got,
                vec![
                    (0, Some(b"v-000".to_vec())),
                    (1, Some(b"v-000".to_vec())),
                    (2, None),
                    (3, Some(b"v-002".to_vec()))
                ]
            );

            // Heap path (> 32) on both byte and INTEGER_KEY trees.
            let b_keys: Vec<Vec<u8>> = (0..40).map(|i| format!("k-{i:03}").into_bytes()).collect();
            let mut count_b = 0usize;
            ro.get_many_with::<_, StorageError>(h_bytes, &b_keys, |idx, v| {
                assert_eq!(v, Some(format!("v-{idx:03}").as_bytes()));
                count_b += 1;
                Ok(())
            })?;
            assert_eq!(count_b, 40);

            let i_keys: Vec<[u8; 8]> = (0u64..40).map(|i| (i * 100 + 55).to_ne_bytes()).collect();
            let mut count_i = 0usize;
            ro.get_many_with::<_, StorageError>(h_int, &i_keys, |idx, v| {
                assert_eq!(v, Some(format!("v-{idx:03}").as_bytes()));
                count_i += 1;
                Ok(())
            })?;
            assert_eq!(count_i, 40);

            // Out-of-order rejection -> InvalidArgument without calling closure.
            let mut called = 0usize;
            assert!(matches!(
                ro.get_many_with::<_, StorageError>(h_bytes, &[&b"k-002"[..], &b"k-001"[..]], |_, _| {
                    called += 1;
                    Ok(())
                }),
                Err(StorageError::InvalidArgument(_))
            ));
            assert!(matches!(
                ro.get_many_with::<_, StorageError>(h_int, &[255u64.to_ne_bytes(), 155u64.to_ne_bytes()], |_, _| {
                    called += 1;
                    Ok(())
                }),
                Err(StorageError::InvalidArgument(_))
            ));
            assert_eq!(called, 0);

            // Forward & reverse `scan_with` with early Break and closure Err propagation.
            let broke = ro.scan_with::<Vec<u8>, StorageError>(
                h_int,
                Bound::Included(&155u64.to_ne_bytes()),
                Bound::Excluded(&555u64.to_ne_bytes()),
                false,
                |k, v| {
                    if u64::from_ne_bytes(k.try_into().unwrap()) == 355 {
                        Ok(ControlFlow::Break(v.to_vec()))
                    } else {
                        Ok(ControlFlow::Continue(()))
                    }
                },
            )?;
            assert_eq!(broke, Some(b"v-003".to_vec()));

            let custom_err = ro
                .scan_with::<(), StorageError>(h_bytes, Bound::Unbounded, Bound::Unbounded, true, |_, _| {
                    Err(StorageError::InvalidArgument("custom".into()))
                })
                .unwrap_err();
            assert!(matches!(custom_err, StorageError::InvalidArgument(_)));
            Ok(())
        })
        .unwrap();

    // 2. Foreign-thread `with_read` (`HardwoodDirectReadTxn::Actor` / `HardwoodActorReadTxn`):
    //    `get_many_with` of 40 keys batches into ONE `RoCmd::GetMany`, and `scan_with` streams > 32 rows cleanly.
    let store_worker = store.clone();
    std::thread::spawn(move || {
        store_worker
            .with_read(|ro| -> Result<(), StorageError> {
                assert!(matches!(ro, HardwoodDirectReadTxn::Actor(_)));
                assert_eq!(
                    ro.get_with::<_, StorageError>(h_bytes, b"k-012", |v| Ok(v.to_vec()))?,
                    Some(b"v-012".to_vec())
                );
                let i_keys: Vec<[u8; 8]> = (0u64..40).map(|i| (i * 100 + 55).to_ne_bytes()).collect();
                let mut got = 0usize;
                ro.get_many_with::<_, StorageError>(h_int, &i_keys, |idx, v| {
                    assert_eq!(v, Some(format!("v-{idx:03}").as_bytes()));
                    got += 1;
                    Ok(())
                })?;
                assert_eq!(got, 40);

                // Forward `actor_scan_with` across > 32 rows (`chunk` boundary) + early `Break`.
                let mut fwd = Vec::new();
                let _: Option<()> = ro.scan_with(h_bytes, Bound::Unbounded, Bound::Unbounded, false, |k, _| {
                    fwd.push(k.to_vec());
                    Ok::<_, StorageError>(ControlFlow::Continue(()))
                })?;
                assert_eq!(fwd.len(), 50);
                assert_eq!(fwd[0], b"k-000");
                assert_eq!(fwd[49], b"k-049");

                let broke_fwd = ro.scan_with::<Vec<u8>, StorageError>(
                    h_bytes,
                    Bound::Unbounded,
                    Bound::Unbounded,
                    false,
                    |k, v| {
                        if k == b"k-035" { Ok(ControlFlow::Break(v.to_vec())) } else { Ok(ControlFlow::Continue(())) }
                    },
                )?;
                assert_eq!(broke_fwd, Some(b"v-035".to_vec()));

                let mut rev = Vec::new();
                let _: Option<()> = ro.scan_with(h_bytes, Bound::Unbounded, Bound::Unbounded, true, |k, _| {
                    rev.push(k.to_vec());
                    Ok::<_, StorageError>(ControlFlow::Continue(()))
                })?;
                assert_eq!(rev.len(), 50);
                assert_eq!(rev[0], b"k-049");
                assert_eq!(rev[49], b"k-000");
                Ok(())
            })
            .unwrap();
    })
    .join()
    .unwrap();

    // 3. Lazy unit (`begin_lazy_write`): bounded `scan_with` on `k-000..k-005` MUST NOT overshoot into `k-040..`,
    //    so a concurrent commit touching `k-045` does NOT trigger a spurious `WriteConflict` on upgrade!
    let mut lazy = store.begin_lazy_write().unwrap();
    let mut prefix_rows = Vec::new();
    let _: Option<()> = lazy
        .scan_with(h_bytes, Bound::Included(&b"k-000"[..]), Bound::Excluded(&b"k-005"[..]), false, |k, _| {
            prefix_rows.push(k.to_vec());
            Ok::<_, StorageError>(ControlFlow::Continue(()))
        })
        .unwrap();
    assert_eq!(prefix_rows.len(), 5);
    let mut lazy_many = Vec::new();
    lazy.get_many_with::<_, StorageError>(h_bytes, &[&b"k-001"[..], &b"k-002"[..]], |_, v| {
        lazy_many.push(v.unwrap().to_vec());
        Ok(())
    })
    .unwrap();
    assert_eq!(lazy_many.len(), 2);

    // Concurrent handle commits on disjoint key `k-045`.
    let store2 = HardwoodKvStore::open_with_options(dir.path(), false, None, true, None).unwrap();
    {
        let mut w2 = store2.begin_write().unwrap();
        let hb2 = w2.open_subdb_existing("bytes_t", DbFlags::DEFAULT).unwrap().unwrap();
        w2.put(hb2, b"k-045", b"updated-elsewhere").unwrap();
        w2.commit().unwrap();
    }
    store2.close();

    // Lazy unit upgrades on `k-000` with ZERO spurious conflict, and observes post-upgrade RYOW!
    lazy.put(h_bytes, b"k-000", b"updated-here").unwrap();
    assert_eq!(
        lazy.get_with::<_, StorageError>(h_bytes, b"k-000", |v| Ok(v.to_vec())).unwrap(),
        Some(b"updated-here".to_vec())
    );
    let mut ryow_many = Vec::new();
    lazy.get_many_with::<_, StorageError>(h_bytes, &[&b"k-000"[..], &b"k-045"[..]], |_, v| {
        ryow_many.push(v.unwrap().to_vec());
        Ok(())
    })
    .unwrap();
    assert_eq!(ryow_many, vec![b"updated-here".to_vec(), b"updated-elsewhere".to_vec()]);
    let ryow_first = lazy
        .scan_with::<Vec<u8>, StorageError>(h_bytes, Bound::Unbounded, Bound::Unbounded, false, |_, v| {
            Ok(ControlFlow::Break(v.to_vec()))
        })
        .unwrap();
    assert_eq!(ryow_first, Some(b"updated-here".to_vec()));
    lazy.commit().unwrap();
    store.close();

    // 4. Direct `HardwoodStore::write_kv` exercises `HardwoodWriteTxn::{get_with, get_many_with, scan_with}`
    //    across BOTH `DbFlags::DEFAULT` and `DbFlags::INTEGER_KEY`, `<= 32` and `> 32` keys, `None`, `Continue`, and closure `Err`.
    let hw = HardwoodStore::open_with_mode_options_and_no_sync(
        dir.path(),
        OpenMode::OpenExisting,
        hardwood::Options::default().test_no_sync(),
        true,
    )
    .unwrap();
    let hb_direct = hw.registry().write().unwrap().register("bytes_t", DbFlags::DEFAULT).unwrap();
    let hi_direct = hw.registry().write().unwrap().register("entities", DbFlags::INTEGER_KEY).unwrap();
    hw.write_kv(|w| -> Result<(), StorageError> {
        assert_eq!(
            w.get_with::<_, StorageError>(hb_direct, b"k-000", |v| Ok(v.to_vec()))?,
            Some(b"updated-here".to_vec())
        );
        assert_eq!(w.get_with::<_, StorageError>(hb_direct, b"absent", |v| Ok(v.to_vec()))?, None);
        assert_eq!(
            w.get_with::<_, StorageError>(hi_direct, &55u64.to_ne_bytes(), |v| Ok(v.to_vec()))?,
            Some(b"v-000".to_vec())
        );
        assert!(matches!(
            w.get_with::<(), StorageError>(hb_direct, b"k-000", |_| {
                Err(StorageError::InvalidArgument("custom".into()))
            }),
            Err(StorageError::InvalidArgument(_))
        ));

        let small_keys = [55u64.to_ne_bytes(), 155u64.to_ne_bytes()];
        let mut c = 0usize;
        w.get_many_with::<_, StorageError>(hi_direct, &small_keys, |_, _| {
            c += 1;
            Ok(())
        })?;
        assert_eq!(c, 2);

        let large_int_keys: Vec<[u8; 8]> = (0u64..40).map(|i| (i * 100 + 55).to_ne_bytes()).collect();
        let mut ci = 0usize;
        w.get_many_with::<_, StorageError>(hi_direct, &large_int_keys, |_, v| {
            assert!(v.is_some());
            ci += 1;
            Ok(())
        })?;
        assert_eq!(ci, 40);

        let large_byte_keys: Vec<Vec<u8>> = (0..40).map(|i| format!("k-{i:03}").into_bytes()).collect();
        let mut cb = 0usize;
        w.get_many_with::<_, StorageError>(hb_direct, &large_byte_keys, |_, v| {
            assert!(v.is_some());
            cb += 1;
            Ok(())
        })?;
        assert_eq!(cb, 40);
        assert!(matches!(
            w.get_many_with::<_, StorageError>(hb_direct, &[&b"k-000"[..], &b"k-001"[..]], |_, _| {
                Err(StorageError::InvalidArgument("custom".into()))
            }),
            Err(StorageError::InvalidArgument(_))
        ));

        let mut scanned_bytes = 0usize;
        let exhausted = w.scan_with::<(), StorageError>(
            hb_direct,
            Bound::Included(&b"k-000"[..]),
            Bound::Excluded(&b"k-003"[..]),
            false,
            |_, _| {
                scanned_bytes += 1;
                Ok(ControlFlow::Continue(()))
            },
        )?;
        assert_eq!(exhausted, None);
        assert_eq!(scanned_bytes, 3);
        assert!(matches!(
            w.scan_with::<(), StorageError>(hb_direct, Bound::Unbounded, Bound::Unbounded, false, |_, _| {
                Err(StorageError::InvalidArgument("custom".into()))
            }),
            Err(StorageError::InvalidArgument(_))
        ));

        let b = w.scan_with::<u64, StorageError>(hi_direct, Bound::Unbounded, Bound::Unbounded, false, |k, _| {
            Ok(ControlFlow::Break(u64::from_ne_bytes(k.try_into().unwrap())))
        })?;
        assert_eq!(b, Some(55));
        Ok(())
    })
    .unwrap();
    hw.close();

    // 5. `scan_bounded_with` across owner `Snap`, foreign-thread `Actor` reader, and `HardwoodActorWriteTxn`
    //    covering `limit = 0`, `ReachedLimit`, `Exhausted(n)`, and `Break(val)`.
    let store_b = HardwoodKvStore::open_with_options(dir.path(), false, None, true, None).unwrap();
    store_b
        .with_read(|ro| -> Result<(), StorageError> {
            let hb = ro.open_subdb_ro("bytes_t", DbFlags::DEFAULT)?.unwrap();
            assert_eq!(
                ro.scan_bounded_with::<(), StorageError>(hb, Bound::Unbounded, Bound::Unbounded, false, 0, |_, _| {
                    panic!("limit=0 must not call closure")
                })?,
                elmdb_storage::BoundedScanStop::ReachedLimit
            );
            let mut ks = Vec::new();
            let s1 = ro.scan_bounded_with::<(), StorageError>(
                hb,
                Bound::Included(&b"k-000"[..]),
                Bound::Excluded(&b"k-005"[..]),
                false,
                3,
                |k, _| {
                    ks.push(k.to_vec());
                    Ok(ControlFlow::Continue(()))
                },
            )?;
            assert_eq!(s1, elmdb_storage::BoundedScanStop::ReachedLimit);
            assert_eq!(ks.len(), 3);
            Ok(())
        })
        .unwrap();

    let store_b_bg = store_b.clone();
    std::thread::spawn(move || {
        store_b_bg
            .with_read(|ro| -> Result<(), StorageError> {
                assert!(matches!(ro, HardwoodDirectReadTxn::Actor(_)));
                let hb = ro.open_subdb_ro("bytes_t", DbFlags::DEFAULT)?.unwrap();
                assert_eq!(
                    ro.scan_bounded_with::<(), StorageError>(
                        hb,
                        Bound::Unbounded,
                        Bound::Unbounded,
                        false,
                        0,
                        |_, _| panic!("limit=0 must not call closure"),
                    )?,
                    elmdb_storage::BoundedScanStop::ReachedLimit
                );
                let mut cnt = 0usize;
                let s_lim = ro.scan_bounded_with::<(), StorageError>(
                    hb,
                    Bound::Included(&b"k-010"[..]),
                    Bound::Excluded(&b"k-020"[..]),
                    false,
                    4,
                    |_, _| {
                        cnt += 1;
                        Ok(ControlFlow::Continue(()))
                    },
                )?;
                assert_eq!(s_lim, elmdb_storage::BoundedScanStop::ReachedLimit);
                assert_eq!(cnt, 4);

                let s_exh = ro.scan_bounded_with::<(), StorageError>(
                    hb,
                    Bound::Included(&b"k-010"[..]),
                    Bound::Excluded(&b"k-013"[..]),
                    true,
                    10,
                    |_, _| Ok(ControlFlow::Continue(())),
                )?;
                assert_eq!(s_exh, elmdb_storage::BoundedScanStop::Exhausted(3));

                let s_brk = ro.scan_bounded_with::<Vec<u8>, StorageError>(
                    hb,
                    Bound::Included(&b"k-010"[..]),
                    Bound::Excluded(&b"k-020"[..]),
                    false,
                    5,
                    |k, v| {
                        if k == b"k-011" { Ok(ControlFlow::Break(v.to_vec())) } else { Ok(ControlFlow::Continue(())) }
                    },
                )?;
                assert_eq!(s_brk, elmdb_storage::BoundedScanStop::Break(b"v-011".to_vec()));
                Ok(())
            })
            .unwrap();
    })
    .join()
    .unwrap();

    {
        let rw_b = store_b.begin_write().unwrap();
        let hb = rw_b.open_subdb_existing("bytes_t", DbFlags::DEFAULT).unwrap().unwrap();
        let s_rw = rw_b
            .scan_bounded_with::<(), StorageError>(
                hb,
                Bound::Included(&b"k-000"[..]),
                Bound::Excluded(&b"k-002"[..]),
                false,
                5,
                |_, _| Ok(ControlFlow::Continue(())),
            )
            .unwrap();
        assert_eq!(s_rw, elmdb_storage::BoundedScanStop::Exhausted(2));
        let s_rw_lim = rw_b
            .scan_bounded_with::<(), StorageError>(
                hb,
                Bound::Included(&b"k-000"[..]),
                Bound::Excluded(&b"k-005"[..]),
                false,
                2,
                |_, _| Ok(ControlFlow::Continue(())),
            )
            .unwrap();
        assert_eq!(s_rw_lim, elmdb_storage::BoundedScanStop::ReachedLimit);
        rw_b.abort();
    }
    store_b.close();
}

#[test]
fn open_existing_with_options_rejects_missing_empty_and_unmade_without_side_effects() {
    let tmp = tempfile::tempdir().unwrap();

    // 1. Missing directory -> `NoDatabase` without creating directory.
    let missing = tmp.path().join("missing");
    assert!(matches!(
        HardwoodKvStore::open_existing_with_options(&missing, false, None, true, None),
        Err(StorageError::NoDatabase(_))
    ));
    assert!(HardwoodKvStore::sync_without_actor(&missing, false).is_err());
    assert!(!missing.exists());

    // 2. Empty existing directory -> `NoDatabase` without creating `data`.
    let empty = tmp.path().join("empty");
    std::fs::create_dir(&empty).unwrap();
    assert!(matches!(
        HardwoodKvStore::open_existing_with_options(&empty, false, None, true, None),
        Err(StorageError::NoDatabase(_))
    ));
    assert!(!empty.join("data").exists());

    // 3. Uninitialized 0-byte `data` file -> `NotADatabase` under `OpenMode::OpenExisting`
    //    (whereas `open_with_options` initializes it under `OpenMode::OpenOrCreate`).
    let unmade = tmp.path().join("unmade");
    std::fs::create_dir(&unmade).unwrap();
    std::fs::write(unmade.join("data"), b"").unwrap();
    assert!(matches!(
        HardwoodKvStore::open_existing_with_options(&unmade, false, None, true, None),
        Err(StorageError::NotADatabase(_))
    ));

    let created = HardwoodKvStore::open_with_options(&unmade, false, None, true, None).unwrap();
    created.close();

    // 4. Initialized directory opens writable via `open_existing_with_options`.
    let reopened = HardwoodKvStore::open_existing_with_options(&unmade, false, None, true, None).unwrap();
    let mut rw = reopened.begin_write().unwrap();
    let h = rw.open_subdb("t_open_existing", DbFlags::DEFAULT).unwrap();
    rw.put(h, b"k", b"v").unwrap();
    rw.commit().unwrap();
    reopened.close();
}

#[test]
fn exit_sync_deadline_cannot_restart_a_wait_behind_the_callers_writer() {
    let dir = tempfile::tempdir().unwrap();
    let owner = HardwoodKvStore::open(dir.path(), false).unwrap();
    let peer = HardwoodKvStore::open(dir.path(), false).unwrap();
    let stopped = HardwoodKvStore::open(dir.path(), false).unwrap();
    stopped.close();
    // Closing a peer can make the current tip durable. Publish another
    // change so the next sync actually has a commit to flush.
    let mut seed = owner.begin_write().unwrap();
    let db = seed.open_subdb("held", DbFlags::DEFAULT).unwrap();
    seed.put(db, b"k", b"seed").unwrap();
    seed.commit().unwrap();
    let mut tx = owner.begin_write().unwrap();
    tx.put(db, b"k", b"v").unwrap();
    // The held writer makes the sync impossible. A timeout may not retry
    // synchronously on the same thread, which must first release that writer.
    let start = Instant::now();
    for (name, store) in [("owner", &owner), ("peer", &peer), ("stopped", &stopped)] {
        let result = store.sync_at_exit(Duration::from_millis(30));
        assert!(matches!(result, Err(StorageError::Closed)), "{name}: {result:?}");
    }
    assert!(start.elapsed() < Duration::from_secs(2));
    tx.abort();
    peer.sync_at_exit(Duration::from_secs(2)).unwrap();
    stopped.sync_at_exit(Duration::from_secs(2)).unwrap();
    peer.close();
    owner.close();
}

#[test]
fn a_tracked_cursor_can_be_checked_after_the_journal_is_trimmed() {
    let dir = tempfile::tempdir().unwrap();
    let store = HardwoodKvStore::open_with_feed_cap(dir.path(), false, Some(1)).unwrap();
    let raw = hardwood::Db::open_with(dir.path(), hardwood::Options::default().feed_cap_segments(1)).unwrap();
    let spec = CursorAdvanceSpec {
        position: crate::CursorPositionTarget::ThisCommit,
        pass: crate::CursorPassTarget::None,
        version: 1,
    };
    let advance = |name, from: Option<&StoredCursorValue>| {
        raw.write(|tx| {
            crate::cursors::advance_cursor_tx(&mut Tx::new(tx, &mut ChangeLog::default()), name, from, &spec)
        })
        .unwrap();
    };
    advance("observed", None);
    let read = |ro: &HardwoodDirectReadTxn<'_>| ro.read_cursor("observed").map_err(StorageError::from);
    let (value, since, ranges) = store.with_read_tracked(read).unwrap();
    let pin = value.unwrap();
    let ranges = ranges.unwrap();
    assert_eq!(store.ranges_changed_since(&ranges, since).unwrap(), (false, since));

    // A different pin changes both the native cursor tree and the envelope tree.
    advance("other", None);
    assert_eq!(store.ranges_changed_since(&ranges, since).unwrap(), (false, raw.committed()));
    // Capture again after the other pin moved. Only unrelated data changes from here to the trim.
    let (_, since, ranges) = store.with_read_tracked(read).unwrap();
    let ranges = ranges.unwrap();
    for n in 0..120u32 {
        raw.write(|tx| tx.put(b"ordinary", &n.to_be_bytes(), &[n as u8; 300 << 10])).unwrap();
    }
    assert!(store.changes(since).unwrap().is_none(), "the journal no longer covers the read");
    assert_eq!(store.with_read(read).unwrap().as_ref(), Some(&pin));
    assert_eq!(store.ranges_changed_since(&ranges, since).unwrap(), (false, raw.committed()));
    advance("observed", Some(&pin));
    assert!(store.ranges_changed_since(&ranges, since).unwrap().0);
}

/// Runs `test` on a transaction that has the writer from the start and on one that takes it with its first write.
fn with_each_kind_of_write(test: impl Fn(&HardwoodKvStore, HardwoodActorWriteTxn, SubDbHandle)) {
    for lazy in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let store = HardwoodKvStore::open(dir.path(), false).unwrap();
        let mut tx = store.begin_write().unwrap();
        let items = tx.open_subdb("items", DbFlags::DEFAULT).unwrap();
        tx.put(items, b"before", b"1").unwrap();
        tx.commit().unwrap();
        let tx = if lazy { store.begin_lazy_write() } else { store.begin_write() }.unwrap();
        test(&store, tx, items);
        store.close();
    }
}

fn keys(store: &HardwoodKvStore, db: SubDbHandle) -> Vec<Vec<u8>> {
    let all = |ro: &HardwoodDirectReadTxn<'_>| {
        ro.scan_range_bounded(db, Bound::Unbounded, Bound::Unbounded, false, usize::MAX)
    };
    store.with_read(all).unwrap().unwrap().into_iter().map(|(key, _)| key).collect()
}

/// A write Hardwood refuses once the actor makes it. No caller can ask for one.
fn write_that_fails() -> DeferredWrite {
    DeferredWrite { tree: Arc::new(b"\0reserved".to_vec()), key: b"k".to_vec(), val: Some(b"v".to_vec()) }
}

#[test]
fn reads_in_a_transaction_see_every_write_before_them_in_order() {
    with_each_kind_of_write(|store, mut tx, items| {
        // Several batches' worth, by count and then by size.
        for n in 0..1500u32 {
            tx.put(items, &n.to_be_bytes(), b"old").unwrap();
            tx.put(items, &n.to_be_bytes(), &n.to_le_bytes()).unwrap();
        }
        assert_eq!(tx.entries(items).unwrap(), 1501);
        for n in (0..1500u32).step_by(2) {
            tx.remove(items, &n.to_be_bytes()).unwrap();
            if n % 100 == 0 {
                assert_eq!(tx.get(items, &n.to_be_bytes()).unwrap(), None);
                let kept = tx.get(items, &(n + 1).to_be_bytes()).unwrap().map(Cow::into_owned);
                assert_eq!(kept.as_deref(), Some(&(n + 1).to_le_bytes()[..]));
            }
        }
        tx.remove(items, b"was never there").unwrap();
        for n in 0..5u8 {
            tx.put(items, &[b'L', n], &vec![n; 400 << 10]).unwrap();
        }
        assert!(!tx.del(items, &0u32.to_be_bytes()).unwrap(), "it was removed before");
        tx.commit().unwrap();
        assert_eq!(keys(store, items).len(), 1 + 750 + 5);
    });
}

#[test]
fn a_failed_write_is_told_by_whatever_comes_next_and_nothing_commits() {
    type Next = fn(&mut HardwoodActorWriteTxn, SubDbHandle) -> Result<(), StorageError>;
    let nexts: [Next; 7] = [
        |tx, items| tx.get(items, b"before").map(drop),
        |tx, items| tx.scan_range_bounded(items, Bound::Unbounded, Bound::Unbounded, false, 1).map(drop),
        |tx, items| tx.del(items, b"before").map(drop),
        |tx, _| tx.begin_savepoint().map(drop),
        |tx, _| tx.open_subdb("more", DbFlags::DEFAULT).map(drop),
        |tx, items| tx.replace_subdb_sorted(items, &mut std::iter::empty()),
        |tx, _| tx.unit_poison_error().map_or(Ok(()), Err),
    ];
    with_each_kind_of_write(|store, tx, _| {
        let mut tx = tx;
        tx.ensure_write_upgraded().unwrap();
        tx.defer(write_that_fails()).unwrap();
        assert!(tx.commit().is_err());
        assert!(store.begin_write().is_ok(), "the writer was let go");
    });
    with_each_kind_of_write(|store, mut tx, items| {
        tx.put(items, b"good", b"1").unwrap();
        tx.defer(write_that_fails()).unwrap();
        for next in nexts {
            let err = next(&mut tx, items).expect_err("the failure is told, and told again");
            assert!(err.to_string().contains("0x00"), "{err}");
        }
        // A long run of writes with nothing between them hears of it too.
        let run = (0..5000u32).try_for_each(|n| tx.put(items, &n.to_be_bytes(), b"v"));
        assert!(run.is_err());
        assert!(tx.commit().is_err());
        assert_eq!(keys(store, items), [b"before".to_vec()]);
    });
}

#[test]
fn aborting_its_savepoint_takes_a_failed_write_back() {
    with_each_kind_of_write(|store, mut tx, items| {
        tx.put(items, b"outside", b"1").unwrap();
        let depth = tx.begin_savepoint().unwrap();
        tx.put(items, b"inside", b"1").unwrap();
        tx.defer(write_that_fails()).unwrap();
        assert!(tx.commit_savepoint(depth).is_err());
        assert_eq!(tx.savepoint_depth(), depth, "it is still open, to be aborted");
        tx.abort_savepoint(depth).unwrap();

        let failed: Result<(), StorageError> = tx.with_savepoint(|tx| {
            tx.put(items, b"inside", b"2")?;
            tx.defer(write_that_fails())
        });
        assert!(failed.is_err(), "the savepoint itself reports it");

        // Never sent: opening the savepoint sent what was before it, and the abort drops what was in it.
        let depth = tx.begin_savepoint().unwrap();
        tx.put(items, b"inside", b"3").unwrap();
        tx.abort_savepoint(depth).unwrap();

        tx.put(items, b"after", b"1").unwrap();
        tx.commit().unwrap();
        assert_eq!(keys(store, items), [b"after".to_vec(), b"before".to_vec(), b"outside".to_vec()]);
    });
}

#[test]
fn a_write_no_tree_could_take_is_refused_at_once_and_spoils_nothing() {
    with_each_kind_of_write(|store, mut tx, items| {
        let numbers = tx.open_subdb("numbers", DbFlags::INTEGER_KEY).unwrap();
        assert!(matches!(tx.put(numbers, b"short", b"v"), Err(StorageError::BadValSize { len: 5 })));
        assert!(matches!(tx.remove(numbers, b"short"), Err(StorageError::BadValSize { len: 5 })));
        let long = vec![b'k'; crate::kv::MAX_KEY_BYTES + 1];
        assert!(matches!(tx.put(items, &long, b"v"), Err(StorageError::BadValSize { len }) if len == long.len()));
        assert!(matches!(tx.put_no_overwrite(items, &long, b"v"), Err(StorageError::BadValSize { .. })));

        let depth = tx.begin_savepoint().unwrap();
        let gone = tx.open_subdb("gone", DbFlags::DEFAULT).unwrap();
        tx.put(gone, b"k", b"v").unwrap();
        tx.abort_savepoint(depth).unwrap();
        assert!(matches!(tx.put(gone, b"k", b"v"), Err(StorageError::InvalidSubDb { .. })));

        // The longest key goes in with a value that lies in a page and with one that has to lie elsewhere.
        tx.put(items, &long[1..], &[7; 2000]).unwrap();
        tx.put(items, &long[2..], &[7; 100 << 10]).unwrap();
        tx.put(numbers, &7u64.to_ne_bytes(), b"v").unwrap();
        tx.commit().unwrap();
        assert_eq!(keys(store, items).len(), 3);
        assert_eq!(keys(store, numbers), [7u64.to_ne_bytes().to_vec()]);
    });
}

#[test]
fn a_callback_that_uses_its_own_transaction_gets_an_error_and_no_panic() {
    use elmdb_storage::{KvCursor, USED_IN_ITS_OWN_CALLBACK};

    fn check<T: KvRead>(txn: &T, db: SubDbHandle) {
        let refused = |answer: Result<(), StorageError>| {
            let err = answer.expect_err("the page is held");
            assert!(matches!(&err, StorageError::InvalidArgument(msg) if msg == USED_IN_ITS_OWN_CALLBACK), "{err}");
        };
        let mut cursor = txn.cursor(db).unwrap();
        refused(txn.get_with(db, b"a", |_| txn.get(db, b"b").map(drop)).map(drop));
        refused(txn.get_with(db, b"a", |_| cursor.next().map(drop)).map(drop));
        refused(txn.get_many_with(db, &[b"a"], |_, _| txn.entries(db).map(drop)));
        refused(
            txn.scan_with(db, Bound::Unbounded, Bound::Unbounded, false, |_, _| {
                txn.get_with(db, b"b", |_| Ok::<_, StorageError>(()))?;
                Ok::<_, StorageError>(ControlFlow::<()>::Continue(()))
            })
            .map(drop),
        );
        assert_eq!(txn.entries(db).unwrap(), 2, "the transaction goes on");
    }

    let dir = tempfile::tempdir().unwrap();
    let store = HardwoodKvStore::open(dir.path(), false).unwrap();
    let mut write = store.begin_write().unwrap();
    let db = write.open_subdb("kv", DbFlags::DEFAULT).unwrap();
    write.put(db, b"a", b"1").unwrap();
    write.put(db, b"b", b"2").unwrap();
    write.commit().unwrap();
    store
        .with_read(|txn| {
            check(txn, db);
            Ok::<_, StorageError>(())
        })
        .unwrap();
    let direct = crate::store::HardwoodStore::open(dir.path()).unwrap();
    direct
        .write_kv(|txn| {
            let db = txn.open_subdb("kv", DbFlags::DEFAULT)?;
            check(txn, db);
            Ok::<_, StorageError>(())
        })
        .unwrap();
    direct.close();
    store.close();
}

#[test]
fn a_batch_is_sent_once_it_reaches_its_limit_and_the_next_waits_for_its_answer() {
    let write = |key: &[u8], len: usize| DeferredWrite {
        tree: Arc::new(b"items".to_vec()),
        key: key.to_vec(),
        val: Some(vec![0; len - key.len()]),
    };
    with_each_kind_of_write(|_, mut tx, _| {
        tx.ensure_write_upgraded().unwrap();
        // The first batch fails. Only what waits for its answer is told.
        let failing = write_that_fails();
        let first = failing.key.len() + failing.val.as_ref().unwrap().len();
        tx.defer(failing).unwrap();
        tx.defer(write(b"rest", DEFERRED_BYTES - first)).unwrap();
        tx.defer(write(b"most", DEFERRED_BYTES - 10)).unwrap();
        assert!(tx.defer(write(b"last", 10)).is_err(), "the second batch reached the limit too");
    });
    with_each_kind_of_write(|_, mut tx, _| {
        tx.ensure_write_upgraded().unwrap();
        tx.defer(write_that_fails()).unwrap();
        let told = (1..).find(|_| tx.defer(write(b"key", 4)).is_err()).unwrap();
        assert_eq!(told + 1, 2 * DEFERRED_WRITES);
    });
}

#[test]
fn the_thread_that_owns_a_store_learns_what_changed_while_another_thread_writes() {
    let dir = tempfile::tempdir().unwrap();
    let store = HardwoodKvStore::open(dir.path(), false).unwrap();
    let commit = |key: &[u8]| {
        let mut tx = store.begin_write().unwrap();
        // One of the trees whose keys the answer names.
        let entities = tx.open_subdb("entities", DbFlags::DEFAULT).unwrap();
        tx.put(entities, key, b"v").unwrap();
        tx.commit().unwrap().txnid
    };
    let first = commit(b"a");
    commit(b"b");
    let changed = || {
        let commits = store.journal_changes_since(first).unwrap().unwrap();
        commits.into_iter().flat_map(|commit| commit.point_keys).map(|(_, key)| key).collect::<Vec<_>>()
    };
    // The first answer comes from the journal, which the storage thread reads.
    assert_eq!(changed(), [b"b"]);

    let (holds, held) = std::sync::mpsc::channel();
    let (answered, wait) = std::sync::mpsc::channel();
    let other = store.clone();
    let writer = std::thread::spawn(move || {
        let tx = other.begin_write().unwrap();
        holds.send(()).unwrap();
        let answered = wait.recv_timeout(Duration::from_secs(10)).is_ok();
        tx.abort();
        answered
    });
    held.recv().unwrap();
    assert_eq!(changed(), [b"b"]);
    let _ = answered.send(());
    assert!(writer.join().unwrap(), "the answer had to wait for the writer");
    store.close();
}

#[test]
fn a_thread_is_in_a_callback_only_until_it_returns() {
    let [a, b] = [(); 2].map(|()| LockScopeId::fresh());
    let within = || (in_store_callback(a), in_store_callback(b));
    assert_eq!(within(), (false, false));
    run_store_callback(a, || {
        assert_eq!(within(), (true, false));
        run_store_callback(b, || assert_eq!(within(), (true, true)));
        assert_eq!(within(), (true, false));
    });
    assert_eq!(within(), (false, false));
    let unwound = std::panic::catch_unwind(|| run_store_callback(a, || std::panic::resume_unwind(Box::new(()))));
    assert!(unwound.is_err());
    assert_eq!(within(), (false, false), "a panic ends it as well");
}

#[test]
fn a_write_whose_thread_died_gets_an_error_and_no_silence() {
    for lazy in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let store = HardwoodKvStore::open(dir.path(), false).unwrap();
        let (say, said) = std::sync::mpsc::channel();
        // Not joined: without an answer it would wait for ever.
        std::thread::spawn(move || {
            let mut write = if lazy { store.begin_lazy_write() } else { store.begin_write() }.unwrap();
            let tree = write.open_subdb("kv", DbFlags::DEFAULT).unwrap();
            write.unit_queue.send(WriteCmd::Panic).unwrap();
            let answers = [write.del(tree, b"k").map(drop), write.get(tree, b"k").map(drop), write.commit().map(drop)];
            say.send((answers, store.committed().map(drop))).unwrap();
        });
        let (answers, after) = said.recv_timeout(Duration::from_secs(20)).expect("an answer");
        assert!(answers.iter().all(|answer| matches!(answer, Err(StorageError::Closed))), "{lazy}: {answers:?}");
        assert!(matches!(after, Err(HardwoodError::Closed)), "{after:?}");
    }
}

#[test]
fn a_cursor_reads_no_more_ahead_than_a_large_value_or_two() {
    use elmdb_storage::KvCursor;

    const VALUE: usize = 600 << 10;
    fn check<T: KvRead + HardwoodAccess>(txn: &T, db: SubDbHandle, how: &str) {
        let all = (Bound::Unbounded, Bound::Unbounded);
        for reverse in [false, true] {
            assert_eq!(txn.hw_scan(b"kv", &all, reverse, 64).unwrap().len(), 2, "{how}");
            assert_eq!(txn.hw_scan(b"kv", &all, reverse, 1).unwrap().len(), 1, "{how}");
        }
        assert_eq!(
            txn.scan_range_bounded(db, Bound::Unbounded, Bound::Unbounded, false, 6).unwrap().unwrap().len(),
            6,
            "{how}"
        );
        let mut cursor = txn.cursor(db).unwrap();
        let mut keys = Vec::new();
        let mut step = cursor.first().unwrap();
        while let Some((key, value)) = step {
            assert_eq!(value.len(), VALUE);
            keys.push(key[0]);
            step = cursor.next().unwrap();
        }
        while let Some((key, _)) = cursor.prev().unwrap() {
            keys.push(key[0]);
        }
        assert_eq!(keys, [0, 1, 2, 3, 4, 5, 6, 7, 7, 6, 5, 4, 3, 2, 1, 0], "{how}");
    }

    let dir = tempfile::tempdir().unwrap();
    let store = HardwoodKvStore::open(dir.path(), false).unwrap();
    let mut write = store.begin_write().unwrap();
    let db = write.open_subdb("kv", DbFlags::DEFAULT).unwrap();
    for key in 0..8 {
        write.put(db, &[key], &vec![key; VALUE]).unwrap();
    }
    check(&write, db, "a write");
    write.commit().unwrap();
    let read = |how: &str| {
        let checked = store.with_read(|txn| {
            check(txn, db, how);
            Ok::<_, StorageError>(())
        });
        checked.unwrap();
    };
    read("a direct read");
    std::thread::scope(|scope| scope.spawn(|| read("a worker's read")).join().unwrap());
    let unit = store.begin_lazy_write().unwrap();
    check(&unit, db, "a unit");
    unit.abort();
    store.close();
}

#[test]
fn the_handle_of_a_dropped_tree_is_good_for_nothing_but_older_snapshots() {
    let refused = |answer: Result<(), StorageError>| matches!(answer, Err(StorageError::InvalidSubDb { .. }));
    for lazy in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let store = HardwoodKvStore::open(dir.path(), false).unwrap();
        let begin = || if lazy { store.begin_lazy_write() } else { store.begin_write() }.unwrap();
        let mut write = begin();
        let old = write.open_subdb("idx/1/0", DbFlags::DEFAULT).unwrap();
        write.put(old, b"k", b"old").unwrap();
        write.commit().unwrap();

        // What a savepoint that is taken back dropped is still there.
        let mut write = begin();
        write.put(old, b"l", b"old").unwrap();
        let depth = write.begin_savepoint().unwrap();
        assert!(write.drop_subdb("idx/1/0").unwrap());
        assert!(refused(write.put(old, b"m", b"lost")));
        write.abort_savepoint(depth).unwrap();
        write.put(old, b"m", b"old").unwrap();
        write.commit().unwrap();

        let (began, begun) = std::sync::mpsc::channel();
        let (dropped, wait) = std::sync::mpsc::channel::<()>();
        std::thread::scope(|scope| {
            let store = &store;
            let reader = scope.spawn(move || {
                store.with_read(|txn| {
                    began.send(()).unwrap();
                    wait.recv().unwrap();
                    txn.entries(old)
                })
            });
            begun.recv().unwrap();
            let mut write = begin();
            write.put(old, b"n", b"old").unwrap();
            assert!(write.drop_subdb("idx/1/0").unwrap());
            for answer in [
                write.put(old, b"k", b"lost"),
                write.remove(old, b"k"),
                write.put_no_overwrite(old, b"k", b"lost").map(drop),
                write.get(old, b"k").map(drop),
                write.truncate(old),
            ] {
                assert!(refused(answer), "{lazy}");
            }
            // It can come back as a tree of another kind.
            let new = write.open_subdb("idx/1/0", DbFlags::INTEGER_KEY).unwrap();
            assert_ne!(new, old);
            write.put(new, &7u64.to_ne_bytes(), b"new").unwrap();
            assert!(refused(write.put(old, b"k", b"lost")));
            write.commit().unwrap();
            dropped.send(()).unwrap();
            assert_eq!(reader.join().unwrap().unwrap(), 3, "it began before the tree was dropped");

            let mut write = begin();
            assert!(refused(write.put(old, b"k", b"lost")));
            assert_eq!(write.open_subdb("idx/1/0", DbFlags::INTEGER_KEY).unwrap(), new);
            assert_eq!(write.entries(new).unwrap(), 1);
            write.abort();
        });
        store.close();
    }
}

#[test]
fn an_empty_or_an_overlong_key_is_refused_wherever_it_is_put() {
    let dir = tempfile::tempdir().unwrap();
    let store = HardwoodKvStore::open(dir.path(), false).unwrap();
    let mut write = store.begin_write().unwrap();
    let db = write.open_subdb("kv", DbFlags::DEFAULT).unwrap();
    let long = vec![1; crate::kv::MAX_KEY_BYTES + 1];
    for key in [&b""[..], &long] {
        let mut sorted = std::iter::once(Ok((key.to_vec(), Vec::new())));
        for answer in [
            write.put(db, key, b"v"),
            write.put_no_overwrite(db, key, b"v").map(drop),
            write.replace_subdb_sorted(db, &mut sorted),
        ] {
            assert!(matches!(answer, Err(StorageError::BadValSize { len }) if len == key.len()), "{answer:?}");
        }
    }
    write.put(db, &long[1..], b"v").unwrap();
    write.commit().unwrap();
    store.close();
}
