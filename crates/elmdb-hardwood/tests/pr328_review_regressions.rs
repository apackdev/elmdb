//! Red-first regression tests for PR #328 adversarial review findings C1, C2, C3, H1, and H7.

use std::sync::Arc;
use std::sync::mpsc;

use elmdb_hardwood::{HardwoodError, HardwoodKvStore};
use elmdb_storage::{DbFlags, KvMut, KvRead, KvStore, KvWrite, StorageError};
use elmdb_wire::{ElmdbError, ErrorCode};

/// C1: An aborted write transaction's registry rollback MUST NOT destroy or alias a committed
/// `SubDbHandle` opened concurrently by a zero-hop `with_read` reader.
#[test]
fn c1_aborted_write_rollback_does_not_destroy_or_alias_concurrent_reader_subdb_handle() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Seed a committed sub-DB `"tree_existing"` and close so a fresh handle starts with an empty registry.
    {
        let store = HardwoodKvStore::open(dir.path(), false).unwrap();
        let mut rw = store.begin_write().unwrap();
        let h = rw.open_subdb("tree_existing", DbFlags::DEFAULT).unwrap();
        rw.put(h, b"k", b"val_existing").unwrap();
        rw.commit().unwrap();
        store.close();
    }

    // 2. Reopen: `"tree_existing"` exists on disk, not yet registered in `SubDbRegistry`.
    let store = HardwoodKvStore::open(dir.path(), false).unwrap();

    // 3. Begin a write txn on a worker thread (captures registry checkpoint) while a concurrent
    //    zero-hop owner-thread `with_read` opens `"tree_existing"`.
    let (write_open_tx, write_open_rx) = mpsc::channel();
    let (abort_tx, abort_rx) = mpsc::channel();
    let store_writer = store.clone();
    let writer = std::thread::spawn(move || {
        let mut rw = store_writer.begin_write().unwrap();
        write_open_tx.send(()).unwrap();
        abort_rx.recv().unwrap();
        // 4. Write txn also creates an uncommitted tree and ABORTS.
        let _h_uncommitted = rw.open_subdb("tree_aborted", DbFlags::DEFAULT).unwrap();
        rw.abort();
    });
    write_open_rx.recv().unwrap();

    let h_existing = store
        .with_read(|ro| ro.open_subdb_existing("tree_existing", DbFlags::DEFAULT))
        .unwrap()
        .expect("tree_existing must exist on disk");

    // Verify it reads properly before the write aborts.
    let v_before = store.with_read(|ro| ro.get(h_existing, b"k").map(|v| v.map(|b| b.into_owned()))).unwrap();
    assert_eq!(v_before.as_deref(), Some(b"val_existing".as_slice()));

    abort_tx.send(()).unwrap();
    writer.join().unwrap();

    // 5. Committed `h_existing` MUST STILL BE VALID (not drained by `rollback_to`!).
    let v_after_abort = store
        .with_read(|ro| ro.get(h_existing, b"k").map(|v| v.map(|b| b.into_owned())))
        .expect("committed reader SubDbHandle must survive an unrelated write abort");
    assert_eq!(v_after_abort.as_deref(), Some(b"val_existing".as_slice()));

    // 6. Opening a new tree MUST NOT reuse/alias `h_existing`'s handle slot.
    let mut rw2 = store.begin_write().unwrap();
    let h_other = rw2.open_subdb("tree_other", DbFlags::DEFAULT).unwrap();
    rw2.put(h_other, b"k", b"val_other").unwrap();
    rw2.commit().unwrap();
    assert_ne!(h_other, h_existing, "new tree must not alias an existing committed SubDbHandle");

    let v_existing_final = store.with_read(|ro| ro.get(h_existing, b"k").map(|v| v.map(|b| b.into_owned()))).unwrap();
    assert_eq!(v_existing_final.as_deref(), Some(b"val_existing".as_slice()));
    store.close();
}

/// C2: Two-case reader policy — only the owner thread reads directly; every other thread is served by
/// the store's few reader threads and NEVER opens/leaks a `hardwood::Db` (`own-*` lock file / mmap) of its own.
#[test]
fn c2_foreign_thread_reads_do_not_leak_thread_local_hardwood_handles() {
    const WORKERS: usize = 12;
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(HardwoodKvStore::open(dir.path(), false).unwrap());
    {
        let mut rw = store.begin_write().unwrap();
        let h = rw.open_subdb("t", DbFlags::DEFAULT).unwrap();
        rw.put(h, b"a", b"1").unwrap();
        rw.commit().unwrap();
    }

    let own_files = |p: &std::path::Path| -> usize {
        std::fs::read_dir(p)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_str().is_some_and(|n| n.starts_with("own-") && !n.ends_with(".new")))
            .count()
    };

    // Owner thread does one direct read (1 actor `own-*` + 1 owner-thread `own-*` = 2 max).
    let _ = store.with_read(|ro| ro.open_subdb_existing("t", DbFlags::DEFAULT)).unwrap();
    let own_before_foreign = own_files(dir.path());

    // Foreign worker threads read one after another and stay alive (simulating a worker threadpool).
    let (done_tx, done_rx) = mpsc::channel();
    let mut release = Vec::new();
    let mut workers = Vec::new();
    for _ in 0..WORKERS {
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let (store_worker, done_tx) = (Arc::clone(&store), done_tx.clone());
        workers.push(std::thread::spawn(move || {
            let got = store_worker
                .with_read(|ro| {
                    let h = ro.open_subdb_existing("t", DbFlags::DEFAULT)?.unwrap();
                    Ok::<_, StorageError>(ro.get(h, b"a")?.map(|b| b.into_owned()))
                })
                .unwrap();
            assert_eq!(got.as_deref(), Some(b"1".as_slice()));
            done_tx.send(()).unwrap();
            let _ = release_rx.recv();
        }));
        release.push(release_tx);
        done_rx.recv().unwrap();
    }
    let opened = own_files(dir.path()) - own_before_foreign;
    assert!((1..=4).contains(&opened), "{WORKERS} foreign threads opened {opened} own-* handles between them");

    store.close();
    drop(release);
    for worker in workers {
        worker.join().unwrap();
    }
}

/// C3: `HardwoodError::SnapshotExpired` must map to a dedicated `StorageError` / `ErrorCode`
/// variant (not generic `InvalidState` / `ErrorCode::Internal`).
#[test]
fn c3_snapshot_expired_maps_to_dedicated_error_code() {
    let storage_err = StorageError::from(HardwoodError::SnapshotExpired("expired".into()));
    let elmdb_err = ElmdbError::from(storage_err);
    assert_ne!(
        elmdb_err.code,
        ErrorCode::Internal,
        "SnapshotExpired must have its own ErrorCode, not ErrorCode::Internal: {elmdb_err:?}"
    );
}

/// H1: A `read_only: true` handle calling `with_read` when `dir` / `data` is missing MUST fail
/// closed and MUST NEVER recreate the directory or a blank database on disk.
#[test]
fn h1_read_only_with_read_never_recreates_deleted_database_dir() {
    let dir = tempfile::tempdir().unwrap();
    {
        let store = HardwoodKvStore::open(dir.path(), false).unwrap();
        let mut rw = store.begin_write().unwrap();
        let h = rw.open_subdb("t", DbFlags::DEFAULT).unwrap();
        rw.put(h, b"k", b"v").unwrap();
        rw.commit().unwrap();
        store.close();
    }

    // Open read-only WITHOUT running `with_read` yet so owner-thread reader is not cached.
    let ro_store = HardwoodKvStore::open(dir.path(), true).unwrap();

    // Remove the data file externally while handle is open.
    let data_path = dir.path().join("data");
    std::fs::remove_file(&data_path).unwrap();
    assert!(!data_path.exists());

    // Calling `with_read` on the read-only handle MUST error and MUST NOT recreate `data`.
    let res = ro_store.with_read(|ro| ro.open_subdb_existing("t", DbFlags::DEFAULT));
    assert!(res.is_err(), "with_read on missing data file must fail, got {res:?}");
    assert!(!data_path.exists(), "read_only with_read MUST NOT recreate deleted `data` file on disk");
    ro_store.close();
}

/// H7: `KvRead::rank` and `KvRead::select` must work identically on `HardwoodActorReadTxn`
/// (`begin_read`) and `HardwoodActorWriteTxn` (`begin_write`), not silently return `Ok(None)`.
#[test]
fn h7_rank_and_select_parity_on_actor_read_and_write_txns() {
    let dir = tempfile::tempdir().unwrap();
    let store = HardwoodKvStore::open(dir.path(), false).unwrap();
    let h = {
        let mut rw = store.begin_write().unwrap();
        let h = rw.open_subdb("items", DbFlags::DEFAULT).unwrap();
        for k in [b"a", b"b", b"c", b"d"] {
            rw.put(h, k, k).unwrap();
        }
        // Check inside write txn BEFORE commit!
        assert_eq!(rw.rank(h, b"c").unwrap(), Some(2), "HardwoodActorWriteTxn::rank must return Some(2)");
        let sel = rw.select(h, 2).unwrap().expect("HardwoodActorWriteTxn::select must return Some(...)");
        assert_eq!(sel.map(|(k, v)| (k.into_owned(), v.into_owned())), Some((b"c".to_vec(), b"c".to_vec())));
        rw.commit().unwrap();
        h
    };

    // Check inside `begin_read` (`HardwoodActorReadTxn`).
    let ro = store.begin_read().unwrap();
    assert_eq!(ro.rank(h, b"c").unwrap(), Some(2), "HardwoodActorReadTxn::rank must return Some(2)");
    let sel = ro.select(h, 2).unwrap().expect("HardwoodActorReadTxn::select must return Some(...)");
    assert_eq!(sel.map(|(k, v)| (k.into_owned(), v.into_owned())), Some((b"c".to_vec(), b"c".to_vec())));
    drop(ro);
    store.close();
}

/// Round-2 H1: Foreign-thread nested `with_read` reuses the active actor snapshot without
/// deadlocking, and synchronous `ActorCmd` calls (e.g. `committed()`) inside an active foreign
/// read fail fast with `InvalidArgument` instead of deadlocking on `cmd_queue`.
#[test]
fn r2_h1_foreign_thread_nested_with_read_and_actor_cmd_do_not_deadlock() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(HardwoodKvStore::open(dir.path(), false).unwrap());
    let h = {
        let mut rw = store.begin_write().unwrap();
        let h = rw.open_subdb("items", DbFlags::DEFAULT).unwrap();
        rw.put(h, b"k", b"v1").unwrap();
        rw.commit().unwrap();
        h
    };

    let (tx, rx) = mpsc::channel();
    let store_worker = Arc::clone(&store);
    std::thread::spawn(move || {
        let res = store_worker.with_read(|outer| {
            let outer_txnid = outer.txnid();
            let nested_val = store_worker.with_read(|inner| {
                assert_eq!(inner.txnid(), outer_txnid, "nested foreign read must reuse outer snapshot");
                Ok::<_, StorageError>(inner.get(h, b"k")?.map(|b| b.into_owned()))
            })?;
            let cmd_err = store_worker
                .committed()
                .expect_err("synchronous ActorCmd inside foreign read must fail fast, not deadlock");
            assert!(matches!(cmd_err, HardwoodError::InvalidArgument(_)), "expected InvalidArgument, got {cmd_err:?}");
            Ok::<_, StorageError>(nested_val)
        });
        let _ = tx.send(res);
    });

    let val = rx
        .recv_timeout(std::time::Duration::from_secs(3))
        .expect("DEADLOCK: foreign-thread nested with_read / committed() hung")
        .unwrap();
    assert_eq!(val.as_deref(), Some(b"v1".as_slice()));
    store.close();
}

/// Round-2 C1: Foreign-thread `with_read` MUST synchronously complete `EndRead` / `Reader::check()`
/// before returning, and clean up `ACTIVE_ACTOR_READS` on both normal return and inner `Err` so
/// subsequent actor commands on the same thread succeed immediately.
#[test]
fn r2_c1_foreign_thread_with_read_completes_end_read_and_cleans_up_on_ok_and_err() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(HardwoodKvStore::open(dir.path(), false).unwrap());
    let h = {
        let mut rw = store.begin_write().unwrap();
        let h = rw.open_subdb("items", DbFlags::DEFAULT).unwrap();
        rw.put(h, b"k", b"v1").unwrap();
        rw.commit().unwrap();
        h
    };

    let (done_tx, done_rx) = mpsc::channel();
    let store_worker = Arc::clone(&store);
    std::thread::spawn(move || {
        // 1. Normal Ok return completes EndRead and clears TLS so `committed()` immediately works.
        let v = store_worker.with_read(|ro| Ok::<_, StorageError>(ro.get(h, b"k")?.map(|b| b.into_owned()))).unwrap();
        assert_eq!(v.as_deref(), Some(b"v1".as_slice()));
        let seq1 = store_worker.committed().unwrap();

        // 2. Inner Err return still completes EndRead and clears TLS so `committed()` immediately works.
        let err = store_worker
            .with_read(|_ro| Err::<(), StorageError>(StorageError::InvalidArgument("boom".into())))
            .expect_err("inner error must propagate");
        assert!(matches!(err, StorageError::InvalidArgument(_)));
        let seq2 = store_worker.committed().unwrap();
        assert_eq!(seq1, seq2);

        // 3. Panic inside closure still drops `HardwoodActorReadTxn`, sends EndRead, and clears TLS.
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = store_worker.with_read(|_ro| -> Result<(), StorageError> {
                panic!("simulated panic in foreign with_read");
            });
        }));
        assert!(panicked.is_err());
        let seq3 = store_worker.committed().unwrap();
        assert_eq!(seq1, seq3);

        done_tx.send(()).unwrap();
    });

    done_rx.recv_timeout(std::time::Duration::from_secs(3)).expect("foreign-thread with_read cleanup/EndRead hung");
    store.close();
}

/// Round-3 M1 & L1: Non-LIFO drop of overlapping `begin_read()` handles keeps the shared actor
/// snapshot alive until the final handle drops, and direct `store.close()` while holding a
/// `begin_read()` handle unblocks the actor instead of deadlocking.
#[test]
fn r3_non_lifo_begin_read_drop_and_close_while_holding_read_do_not_fail_or_deadlock() {
    let dir = tempfile::tempdir().unwrap();
    let store = HardwoodKvStore::open(dir.path(), false).unwrap();
    let h = {
        let mut rw = store.begin_write().unwrap();
        let h = rw.open_subdb("items", DbFlags::DEFAULT).unwrap();
        rw.put(h, b"k", b"v1").unwrap();
        rw.commit().unwrap();
        h
    };

    // Non-LIFO drop: open ro1 then ro2, drop ro1 FIRST; ro2 must still read cleanly!
    let ro1 = store.begin_read().unwrap();
    let ro2 = store.begin_read().unwrap();
    drop(ro1);
    let got = ro2.get(h, b"k").expect("ro2 must remain readable after non-LIFO drop of ro1");
    assert_eq!(got.as_deref(), Some(b"v1".as_slice()));
    drop(ro2);
    // After the last handle drops, actor commands work immediately.
    assert!(store.committed().is_ok());

    // Direct `store.close()` while holding an active `begin_read()` must not deadlock.
    let (done_tx, done_rx) = mpsc::channel();
    std::thread::spawn(move || {
        let ro = store.begin_read().unwrap();
        store.close();
        drop(ro);
        let _ = done_tx.send(());
    });
    done_rx
        .recv_timeout(std::time::Duration::from_secs(3))
        .expect("DEADLOCK: store.close() while holding begin_read() hung");
}
