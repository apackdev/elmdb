//! Stage B failing-test-first regression suite for `elmdb-hardwood` (`C2`, `C3`, `H2`–`H6`, `M5`, `M6`).

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use elmdb_hardwood::op_counts::measure;
use elmdb_hardwood::{
    CursorAdvanceSpec, CursorPassTarget, CursorPositionTarget, Durability, HardwoodError, HardwoodKvStore,
    HardwoodStore, META_CURSOR_ENV_PREFIX, META_FEED_DELETED_THROUGH, Seq, TREE_ENTITIES, TREE_META,
    WaitDurableOutcome, advance_cursor_tx, reset_cursor_tx, seq_from_be_bytes, seq_to_u64,
};
use elmdb_storage::{DbFlags, KvMut, KvRead, KvStore, KvWrite, StorageError};
use tempfile::tempdir;

/// Snapshots `data` and `journal-*` from a live open database (omitting `lock` and `own-*`) to
/// model a power-loss image where recovery replays up to the last flushed journal bytes and leaves
/// the next epoch unbegun until the first post-recovery write or sync.
fn snapshot_unclosed_db_files(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).expect("create crash snapshot dir");
    for entry in std::fs::read_dir(src).expect("read src dir") {
        let entry = entry.expect("dir entry");
        let name = entry.file_name();
        let Some(s) = name.to_str() else { continue };
        if s == "data" || s.starts_with("journal-") {
            std::fs::copy(entry.path(), dst.join(s)).expect("copy db file");
        }
    }
}

#[test]
fn c2_backup_to_rewrites_engine_commit_seq_for_multi_epoch_source() {
    let src_dir = tempdir().expect("src tempdir");
    let bak_dir = tempdir().expect("bak tempdir");

    // Advance source across 3 epochs so `commit_seq` has epoch >= 3.
    {
        let s1 = HardwoodStore::open(src_dir.path()).expect("open epoch 1");
        s1.write(|tx| {
            tx.put(TREE_META, b"format_magic", b"ELMDB\0\0\0")?;
            tx.put(TREE_ENTITIES, b"k1", b"v1")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("write e1");
        s1.close();
    }
    {
        let s2 = HardwoodStore::open(src_dir.path()).expect("open epoch 2");
        s2.write(|tx| {
            tx.put(TREE_ENTITIES, b"k2", b"v2")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("write e2");
        s2.close();
    }

    let s3 = HardwoodStore::open(src_dir.path()).expect("open epoch 3");
    let ((), c3) = s3
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"k3", b"v3")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("write e3");
    assert!(c3.seq.epoch() >= 3, "expected epoch >= 3, got {:?}", c3.seq);
    s3.write(|tx| {
        tx.put(TREE_META, b"commit_seq", &seq_to_u64(c3.seq).to_le_bytes())?;
        Ok::<_, HardwoodError>(())
    })
    .expect("stamp multi-epoch commit_seq");

    let target = bak_dir.path().join("backup");
    let receipt = s3.backup_to(&target, &[]).expect("backup_to");
    assert!(receipt.row_count >= 4);
    s3.close();

    let ro = HardwoodStore::open_read_only(&target).expect("open backup read-only");
    let ((raw_commit_seq, raw_deleted_through), _) = ro
        .read(|snap| {
            let cs = snap.get(TREE_META, b"commit_seq")?.expect("commit_seq present");
            let dt = snap.get(TREE_META, META_FEED_DELETED_THROUGH)?.expect("feed_deleted_through present");
            Ok::<_, HardwoodError>((cs, dt))
        })
        .expect("read backup meta");
    let backup_commit_seq = u64::from_le_bytes(raw_commit_seq.try_into().expect("8-byte commit_seq"));
    let deleted_through = seq_from_be_bytes(raw_deleted_through.try_into().expect("8-byte feed_deleted_through"));
    assert_eq!(
        backup_commit_seq,
        seq_to_u64(deleted_through),
        "backup_to must rewrite meta['commit_seq'] to backup's Epoch-1 timeline instead of copying multi-epoch source commit_seq"
    );
    assert_eq!(deleted_through.epoch(), 1);
}

#[test]
fn c3_bounded_close_with_timeout_does_not_hang_on_drop_or_panic_on_duration_max() {
    // 1. `Duration::MAX` must not panic with `Instant + Duration` overflow, and bounded `Some(2s)`
    //    must genuinely wait for an in-flight actor operation before returning.
    {
        let dir = tempdir().expect("tempdir max");
        let kv = HardwoodKvStore::open(dir.path(), false).expect("open kv");
        kv.close_with_timeout(Some(Duration::MAX));
        // Verify the actor actually exited and released its lock before `close_with_timeout` returned.
        let reopened = HardwoodStore::open(dir.path()).expect("reopen immediately after close_with_timeout");
        reopened.close();

        let kv2 = HardwoodKvStore::open(dir.path(), false).expect("open kv2");
        let kv2_r = kv2.clone();
        let (r_tx, r_rx) = std::sync::mpsc::channel();
        let reader_bg = std::thread::spawn(move || {
            let ro = kv2_r.begin_read().expect("bg begin_read");
            drop(kv2_r);
            r_tx.send(()).unwrap();
            std::thread::sleep(Duration::from_millis(35));
            drop(ro);
        });
        r_rx.recv().unwrap();
        let t_wait = Instant::now();
        kv2.close_with_timeout(Some(Duration::from_secs(2)));
        assert!(t_wait.elapsed() >= Duration::from_millis(20), "bounded close must wait for in-flight actor op");
        reader_bg.join().unwrap();
        let reopened2 = HardwoodStore::open(dir.path()).expect("reopen after waited bounded close");
        reopened2.close();
    }

    // 2. When `close_with_timeout(Some(budget))` times out while the actor thread is still busy,
    //    pending `wait_durable_async` callbacks must settle promptly with `Err(HardwoodError::Closed)`
    //    AND subsequently dropping `HardwoodKvStore` (`HardwoodActorHandle::drop`) must NOT block
    //    unboundedly waiting for the actor thread (`H4`/`C3`).
    let dir = tempdir().expect("tempdir bounded");
    let kv = HardwoodKvStore::open(dir.path(), false).expect("open kv");
    let unsynced_seq = {
        let mut w = kv.begin_write().expect("seed unsynced");
        let db = w.open_subdb("entities", DbFlags::DEFAULT).expect("entities");
        w.put(db, b"u", b"1").expect("put");
        elmdb_hardwood::u64_to_seq(w.commit().expect("commit").txnid)
    };

    // A writer lock alone does not guarantee that a sync stays in flight.
    // Park the worker in its first completion, outside its queue lock, until
    // the second waiter has been rejected and the writer can finish.
    let (parked, entered) = std::sync::mpsc::channel();
    let (unpark, proceed) = std::sync::mpsc::channel();
    let (w0_tx, w0_rx) = std::sync::mpsc::channel();
    let waiter = kv.clone();
    // Request from a foreign thread to bypass synchronous owner delivery.
    std::thread::spawn(move || {
        waiter.wait_durable_async(
            unsynced_seq,
            Box::new(move |result| {
                parked.send(()).unwrap();
                proceed.recv_timeout(Duration::from_secs(10)).expect("release worker");
                w0_tx.send(result).unwrap();
            }),
        );
    })
    .join()
    .unwrap();
    entered.recv_timeout(Duration::from_secs(5)).expect("worker entered the first callback");

    let kv_for_writer = kv.clone();
    let (started, ready) = std::sync::mpsc::channel();
    let (release, resume) = std::sync::mpsc::channel();

    let writer_thread = std::thread::spawn(move || {
        // Begin and mutate an eager write on the foreign thread, holding `hardwood`'s writer lock
        // and keeping `elmdb-hw-owner` inside `run_write_loop`, then drop `kv_for_writer` BEFORE
        // blocking so the main thread holds the last `Arc<HardwoodActorHandle>`.
        let mut txn = kv_for_writer.begin_write().expect("begin_write");
        let db = txn.open_subdb("entities", DbFlags::DEFAULT).expect("entities");
        txn.put(db, b"hold_lock", b"1").expect("put under writer lock");
        drop(kv_for_writer);
        started.send(()).unwrap();
        // Disconnection also releases the writer if an assertion unwinds.
        let _ = resume.recv_timeout(Duration::from_secs(10));
        drop(txn);
    });
    ready.recv_timeout(Duration::from_secs(5)).expect("writer acquired the lock");

    // The actor and worker are now independently parked. The second
    // request must still be queued when bounded shutdown takes the waiters.
    let (w1_tx, w1_rx) = std::sync::mpsc::channel();
    kv.wait_durable_async(
        Seq::new(unsynced_seq.epoch(), unsynced_seq.place() + 50),
        Box::new(move |res| {
            let _ = w1_tx.send(res);
        }),
    );

    let t0 = Instant::now();
    kv.close_with_timeout(Some(Duration::from_millis(30)));
    let (w2_tx, w2_rx) = std::sync::mpsc::channel();
    kv.wait_durable_async(
        unsynced_seq,
        Box::new(move |res| {
            let _ = w2_tx.send(res);
        }),
    );
    drop(kv);
    let elapsed = t0.elapsed();

    assert!(
        matches!(w1_rx.recv_timeout(Duration::from_millis(200)), Ok(Err(HardwoodError::Closed))),
        "queued wait_durable_async waiter must settle immediately with Closed on bounded close timeout"
    );
    assert!(
        matches!(w2_rx.recv_timeout(Duration::from_millis(200)), Ok(Err(HardwoodError::Closed))),
        "post-close wait_durable_async must reject immediately with Closed"
    );

    release.send(()).expect("writer still holding the lock");
    unpark.send(()).expect("worker still parked");
    writer_thread.join().expect("join writer thread");
    assert!(matches!(w0_rx.recv_timeout(Duration::from_secs(2)), Ok(Ok(WaitDurableOutcome::Durable { .. }))));

    assert!(
        elapsed < Duration::from_millis(500),
        "close_with_timeout(30ms) + drop(kv) hung for {elapsed:?} waiting unboundedly in HardwoodActorHandle::drop"
    );
}

#[test]
fn h2_durability_worker_settles_post_recovery_lost_commit_before_first_write() {
    let live_dir = tempdir().expect("live tempdir");
    let crash_root = tempdir().expect("crash tempdir");
    let crash_dir = crash_root.path().join("crash_img");

    let rw = HardwoodStore::open(live_dir.path()).expect("open live");
    let ((), c1) = rw
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"durable", b"yes")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("write c1");
    rw.wait_durable_strict(c1.seq).expect("sync c1");

    // Capture crash image while `rw` is still open (no clean close, so recovery runs on open).
    snapshot_unclosed_db_files(live_dir.path(), &crash_dir);

    // Pre-crash writer commits unsynced `c2` in Epoch 1 before power loss wipes `c2`.
    let ((), c2) = rw
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"unsynced", b"wiped")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("write c2");
    assert_eq!(c2.seq.epoch(), c1.seq.epoch());
    assert!(c2.seq > c1.seq);
    rw.close();

    // Reopen crash image WITHOUT performing any write yet (Epoch 2 is pending/unbegun).
    let recovered = HardwoodStore::open(&crash_dir).expect("open recovered");
    assert_eq!(recovered.committed().expect("committed"), c1.seq);
    assert_eq!(recovered.durable(c1.seq).expect("pre-seal durable(c1)"), Durability::NotYet);

    // Probing `waitDurable(c2)` must seal the recovery epoch and report `Lost` — NEVER `Err(DurabilityNotYet)`!
    let outcome = recovered.enqueue_wait_durable(c2.seq).wait().expect("wait_durable on wiped pre-crash commit");
    assert_eq!(outcome, WaitDurableOutcome::Lost);

    // And genuinely uncommitted future sequences (both in current Epoch 2 and far-future Epoch 99)
    // must STILL fail with `DurabilityNotYet` in 0 extra syncs!
    let syncs_before = recovered.durability_worker_sync_count();
    for future_seq in [Seq::new(2, 99), Seq::new(99, 1)] {
        let err = recovered.enqueue_wait_durable(future_seq).wait().expect_err("future seq must fail");
        assert!(matches!(err, HardwoodError::DurabilityNotYet { seq } if seq == future_seq));
        assert_eq!(recovered.durability_worker_sync_count(), syncs_before);
    }
    recovered.close();
}

#[test]
fn h3_direct_wait_durable_and_sync_seq_settle_earlier_epoch_across_unsynced_new_epoch() {
    let live_dir = tempdir().expect("live tempdir");
    let crash_root = tempdir().expect("crash tempdir");
    let crash_dir1 = crash_root.path().join("crash1");
    let crash_dir2 = crash_root.path().join("crash2");

    let rw = HardwoodStore::open(live_dir.path()).expect("open live");
    let ((), c1) = rw
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"k1", b"v1")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("write c1");
    rw.wait_durable_strict(c1.seq).expect("sync c1");
    snapshot_unclosed_db_files(live_dir.path(), &crash_dir1);
    snapshot_unclosed_db_files(live_dir.path(), &crash_dir2);
    let ((), c_lost) = rw
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"k_lost", b"wiped")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("write c_lost");
    rw.close();

    // 1. Direct `HardwoodStore::wait_durable` when Epoch 2 has an unsynced commit (`c1.epoch() < head.epoch()`).
    let rec = HardwoodStore::open(&crash_dir1).expect("open rec1");
    let ((), c_e2) = rec
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"k2", b"v2")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("unsynced write in epoch 2");
    assert!(c_e2.seq.epoch() > c1.seq.epoch());
    assert_eq!(rec.durable(c1.seq).expect("pre-sync durable(c1)"), Durability::NotYet);

    assert_eq!(rec.wait_durable(c1.seq).expect("wait_durable(c1)"), Durability::Durable);
    assert_eq!(rec.wait_durable(c_lost.seq).expect("wait_durable(c_lost)"), Durability::Lost);
    rec.close();

    // 2. `HardwoodKvStore::sync_seq` across the same unsynced epoch boundary.
    let kv = HardwoodKvStore::open(&crash_dir2, false).expect("open kv rec2");
    {
        let mut w = kv.begin_write().expect("begin_write");
        let db = w.open_subdb("entities", DbFlags::DEFAULT).expect("open_subdb");
        w.put(db, b"k2", b"v2").expect("put");
        w.commit().expect("commit unsynced epoch 2");
    }
    kv.sync_seq(seq_to_u64(c1.seq)).expect("kv.sync_seq(c1) across unsynced epoch boundary");
    let lost_err = kv.sync_seq(seq_to_u64(c_lost.seq)).expect_err("kv.sync_seq(c_lost) must fail");
    assert!(matches!(lost_err, StorageError::DurabilityFailed(_)), "unexpected err: {lost_err:?}");
    kv.close();
}

#[test]
fn h4_zero_hop_committed_durable_and_wait_durable_async_do_not_hop_or_deadlock() {
    let dir = tempdir().expect("tempdir");
    let kv = HardwoodKvStore::open(dir.path(), false).expect("open kv");
    let c1 = {
        let mut w = kv.begin_write().expect("begin_write");
        let db = w.open_subdb("entities", DbFlags::DEFAULT).expect("open_subdb");
        w.put(db, b"a", b"1").expect("put");
        w.commit().expect("commit").txnid
    };
    let c1_seq = elmdb_hardwood::u64_to_seq(c1);

    // Warm up owner-thread TLS reader once, then assert 0 actor hops for committed(), durable(), and wait_durable_async().
    kv.with_read(|_ro| Ok::<_, StorageError>(())).expect("warm owner reader");
    let owner_tid = std::thread::current().id();

    let (head, c_counts) = measure(|| kv.committed().expect("committed"));
    assert_eq!(head, c1_seq);
    assert_eq!(c_counts.actor_hops, 0, "owner-thread committed() must take 0 actor hops");

    let (_dur, d_counts) = measure(|| kv.durable(c1_seq).expect("durable"));
    assert_eq!(d_counts.actor_hops, 0, "owner-thread durable() must take 0 actor hops");

    // Sync `c1` and `c2` (so both are already durable), then commit unsynced `c3` and test owner-thread
    // 0-hop `committed()`, `durable()`, and `wait_durable_async()` WHILE `elmdb-hw-owner` is parked
    // inside a foreign-thread `begin_read()` (proving 0-hop without `op-counts` — any fallback to
    // `cmd_queue` deadlocks!).
    let c2_seq = {
        let mut w = kv.begin_write().expect("begin_write c2");
        let db = w.open_subdb("entities", DbFlags::DEFAULT).expect("open_subdb");
        w.put(db, b"b", b"2").expect("put");
        elmdb_hardwood::u64_to_seq(w.commit().expect("commit c2").txnid)
    };
    kv.sync_seq(seq_to_u64(c2_seq)).expect("sync c2");

    {
        let kv_park = kv.clone();
        let (p_ready_tx, p_ready_rx) = std::sync::mpsc::channel();
        let (p_rel_tx, p_rel_rx) = std::sync::mpsc::channel();
        let parker = std::thread::spawn(move || {
            let ro = kv_park.begin_read().expect("park actor in begin_read");
            p_ready_tx.send(()).unwrap();
            let _ = p_rel_rx.recv();
            drop(ro);
        });
        p_ready_rx.recv().unwrap();

        // Owner-thread `committed()` & `durable()` succeed immediately while `cmd_queue` is parked!
        assert_eq!(kv.committed().expect("0-hop committed while parked"), c2_seq);
        assert_eq!(kv.durable(c1_seq).expect("0-hop durable while parked"), Durability::Durable);

        // Already-durable `c1_seq < c2_seq == head`: callback fires synchronously on `owner_tid` with watermark `c2_seq`!
        let sync_called = Arc::new(AtomicBool::new(false));
        let sync_called_c = Arc::clone(&sync_called);
        let (c1_tx, c1_rx) = std::sync::mpsc::channel();
        kv.wait_durable_async(
            c1_seq,
            Box::new(move |res| {
                sync_called_c.store(std::thread::current().id() == owner_tid, Ordering::SeqCst);
                let _ = c1_tx.send(res);
            }),
        );
        assert!(
            sync_called.load(Ordering::SeqCst),
            "already-durable owner wait_durable_async must settle synchronously on owner_tid"
        );
        let settled_c1 = c1_rx.try_recv().expect("already settled").expect("c1 durable");
        assert_eq!(settled_c1, WaitDurableOutcome::Durable { durable_seq: c2_seq });

        // Already-durable `c2_seq == head`: watermark equals `c2_seq`.
        let (c2_tx, c2_rx) = std::sync::mpsc::channel();
        kv.wait_durable_async(
            c2_seq,
            Box::new(move |res| {
                let _ = c2_tx.send(res);
            }),
        );
        assert_eq!(
            c2_rx.try_recv().expect("c2 settled").expect("c2 durable"),
            WaitDurableOutcome::Durable { durable_seq: c2_seq }
        );

        let _ = p_rel_tx.send(());
        parker.join().unwrap();
    }

    // Commit unsynced `c3_seq > c2_seq`: `wait_durable_async(c1_seq)` on owner thread sees `head = c3_seq`
    // is NOT yet durable, so its watermark must NOT advance to unsynced `c3_seq`!
    let c3_seq = {
        let mut w = kv.begin_write().expect("begin_write c3");
        let db = w.open_subdb("entities", DbFlags::DEFAULT).expect("open_subdb");
        w.put(db, b"c", b"3").expect("put");
        elmdb_hardwood::u64_to_seq(w.commit().expect("commit c3").txnid)
    };
    {
        let (tx, rx) = std::sync::mpsc::channel();
        kv.wait_durable_async(
            c1_seq,
            Box::new(move |res| {
                let _ = tx.send(res);
            }),
        );
        assert_eq!(
            rx.try_recv().expect("c1 settled synchronously while c3 unsynced").expect("c1 durable"),
            WaitDurableOutcome::Durable { durable_seq: c1_seq }
        );
    }
    // Calling `wait_durable_async` while an active write is open on the owner thread must bypass
    // `acquire_owner_reader_hw` (`!self.is_in_actor_write()`) and settle asynchronously on `elmdb-hw-durable`!
    {
        let lazy_on_owner = kv.begin_lazy_write().expect("owner lazy write");
        let (tx, rx) = std::sync::mpsc::channel();
        kv.wait_durable_async(
            c3_seq,
            Box::new(move |res| {
                let _ = tx.send((std::thread::current().id(), res));
            }),
        );
        let (cb_tid, res) = rx.recv_timeout(Duration::from_secs(2)).expect("settle while owner holds lazy write");
        assert_ne!(cb_tid, owner_tid, "must settle on elmdb-hw-durable when owner holds active write");
        assert_eq!(res.expect("c3 durable"), WaitDurableOutcome::Durable { durable_seq: c3_seq });
        drop(lazy_on_owner);
    }
    // `Seq::NONE` settles immediately to `Seq::NONE`, and `read_only` store rejects with `ReadOnly`.
    {
        let (n_tx, n_rx) = std::sync::mpsc::channel();
        kv.wait_durable_async(
            Seq::NONE,
            Box::new(move |res| {
                let _ = n_tx.send(res);
            }),
        );
        assert_eq!(n_rx.try_recv().unwrap().unwrap(), WaitDurableOutcome::Durable { durable_seq: Seq::NONE });
    }

    // Hold BOTH an active foreign-thread `begin_read()` AND an active `begin_lazy_write()` (parking
    // `elmdb-hw-owner` inside `run_ro_loop` / `run_lazy_unit_loop` so `cmd_queue` is completely
    // unserviced), and enqueue `wait_durable_async(c1_seq)` on the unsynced commit: must take 0
    // actor hops and settle via `elmdb-hw-durable` without deadlocking on `cmd_queue`!
    for use_lazy_write in [false, true] {
        let c_unsynced = {
            let mut w = kv.begin_write().expect("begin_write");
            let db = w.open_subdb("entities", DbFlags::DEFAULT).expect("open_subdb");
            w.put(db, if use_lazy_write { b"lw" } else { b"ro" }, b"unsynced").expect("put");
            elmdb_hardwood::u64_to_seq(w.commit().expect("commit").txnid)
        };

        let kv_park = kv.clone();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let parker = std::thread::spawn(move || {
            if use_lazy_write {
                let lazy = kv_park.begin_lazy_write().expect("hold active lazy unit");
                ready_tx.send(()).unwrap();
                let _ = release_rx.recv();
                drop(lazy);
            } else {
                let ro = kv_park.begin_read().expect("hold active actor read");
                ready_tx.send(()).unwrap();
                let _ = release_rx.recv();
                drop(ro);
            }
        });
        ready_rx.recv().unwrap();

        let (tx, rx) = std::sync::mpsc::channel();
        let ((), w_counts) = measure(|| {
            kv.wait_durable_async(
                c_unsynced,
                Box::new(move |res| {
                    let _ = tx.send(res);
                }),
            );
        });
        let recv_res = rx.recv_timeout(Duration::from_secs(2));
        let _ = release_tx.send(());
        parker.join().unwrap();

        assert_eq!(w_counts.actor_hops, 0, "wait_durable_async must take 0 actor hops");
        let settled = recv_res.expect("wait_durable_async deadlocked behind active actor read/lazy unit on cmd_queue");
        assert!(matches!(settled, Ok(WaitDurableOutcome::Durable { durable_seq }) if durable_seq >= c_unsynced));
    }
    kv.close();
}

#[test]
fn h5_replace_with_dir_accepts_readonly_0555_and_test_no_sync_sources() {
    let src_ro_dir = tempdir().expect("src_ro tempdir");
    let src_nosync_dir = tempdir().expect("src_nosync tempdir");
    let dst_dir = tempdir().expect("dst tempdir");

    // 1. Populate normal source DB, close it, and chmod 0555 on Unix.
    {
        let s = HardwoodStore::open(src_ro_dir.path()).expect("open src_ro");
        s.write(|tx| {
            tx.put(TREE_ENTITIES, b"ro_key", b"ro_val")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("write src_ro");
        s.close();
    }

    #[cfg(unix)]
    struct ChmodRestoreGuard(std::path::PathBuf);
    #[cfg(unix)]
    impl Drop for ChmodRestoreGuard {
        fn drop(&mut self) {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
            if let Ok(entries) = std::fs::read_dir(&self.0) {
                for e in entries.flatten() {
                    let _ = std::fs::set_permissions(e.path(), std::fs::Permissions::from_mode(0o644));
                }
            }
        }
    }

    #[cfg(unix)]
    let _restore = {
        use std::os::unix::fs::PermissionsExt;
        for e in std::fs::read_dir(src_ro_dir.path()).expect("read src_ro").flatten() {
            std::fs::set_permissions(e.path(), std::fs::Permissions::from_mode(0o444)).expect("chmod 0444 file");
        }
        std::fs::set_permissions(src_ro_dir.path(), std::fs::Permissions::from_mode(0o555)).expect("chmod 0555 dir");
        ChmodRestoreGuard(src_ro_dir.path().to_path_buf())
    };

    let dst = HardwoodStore::open(dst_dir.path()).expect("open dst");
    dst.replace_with_dir(src_ro_dir.path(), &[]).expect("replace_with_dir from 0555 read-only source");
    let (v, _) = dst.read(|s| Ok::<_, HardwoodError>(s.get(TREE_ENTITIES, b"ro_key")?)).expect("read replaced");
    assert_eq!(v.as_deref(), Some(&b"ro_val"[..]));

    // 2. Populate `test_no_sync` (`hardtest`) source DB: durable `dst` must refuse it with
    //    `WrongFormat` (`api-decisions.md` §6), while a `test_no_sync` destination `dst_ns`
    //    replaces from it cleanly using the read-only source path!
    {
        let kv_ns = HardwoodKvStore::open_with_options(src_nosync_dir.path(), false, None, true, None)
            .expect("open test_no_sync source");
        let mut w = kv_ns.begin_write().expect("begin_write");
        let db = w.open_subdb("entities", DbFlags::DEFAULT).expect("open_subdb");
        w.put(db, b"ns_key", b"ns_val").expect("put");
        w.commit().expect("commit");
        kv_ns.close();
    }

    let mismatch = dst.replace_with_dir(src_nosync_dir.path(), &[]).expect_err("durable dst must refuse hardtest");
    assert!(matches!(mismatch, HardwoodError::WrongFormat(_)), "got {mismatch:?}");
    dst.close();

    let dst_ns_dir = tempdir().expect("dst_ns tempdir");
    let dst_ns = HardwoodKvStore::open_with_options(dst_ns_dir.path(), false, None, true, None).expect("open dst_ns");
    dst_ns.replace_with_dir(src_nosync_dir.path()).expect("test_no_sync dst replaces from test_no_sync source");
    let v2 = dst_ns
        .with_read(|ro| {
            let h = ro.open_subdb_existing("entities", DbFlags::DEFAULT)?.expect("entities");
            Ok::<_, StorageError>(ro.get(h, b"ns_key")?.map(|b| b.into_owned()))
        })
        .expect("read replaced dst_ns");
    assert_eq!(v2.as_deref(), Some(&b"ns_val"[..]));
    dst_ns.close();
}

#[test]
fn h6_readonly_preflight_refreshes_expired_handle_without_failing_first_call() {
    let dir = tempdir().expect("tempdir");
    {
        let rw = HardwoodStore::open(dir.path()).expect("open rw");
        rw.write(|tx| {
            tx.put(TREE_ENTITIES, b"init", b"v0")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("seed");
        rw.close();
    }

    let ro_kv =
        HardwoodKvStore::open_with_options(dir.path(), true, None, false, None).expect("open read_only kv_store");
    // Prime owner-thread cached `ReadOnly` reader.
    let v0 = ro_kv
        .with_read(|txn| {
            let h = txn.open_subdb_existing("entities", DbFlags::DEFAULT)?.expect("entities");
            Ok::<_, StorageError>(txn.get(h, b"init")?.map(|b| b.into_owned()))
        })
        .expect("initial ro read");
    assert_eq!(v0.as_deref(), Some(&b"v0"[..]));

    // Advance 2 clean-close checkpoints so the cached `ReadOnly` handle is expired before the next call starts.
    for step in 0u8..2 {
        let rw = HardwoodStore::open(dir.path()).expect("open writer");
        let k = format!("cp-{step}");
        rw.write(|tx| {
            tx.put(TREE_ENTITIES, k.as_bytes(), b"fresh")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("write cp");
        rw.close();
    }

    // First `with_read` call (zero outer retries!) must pre-flight refresh `ReadOnly` and succeed!
    let mut invocations = 0usize;
    let v_cp1 = ro_kv
        .with_read(|txn| {
            invocations += 1;
            let h = txn.open_subdb_existing("entities", DbFlags::DEFAULT)?.expect("entities");
            Ok::<_, StorageError>(txn.get(h, b"cp-1")?.map(|b| b.into_owned()))
        })
        .expect("pre-flight expired ReadOnly must refresh transparently before invoking closure");
    assert_eq!(invocations, 1);
    assert_eq!(v_cp1.as_deref(), Some(&b"fresh"[..]));

    // Advance 2 more checkpoints and verify `ro_kv.committed()`, foreign-thread `ro_kv.committed()`,
    // `ro_kv.wait_durable_async`, and direct `HardwoodStore::open_read_only(...).committed()` all
    // refresh cleanly (`MEDIUM-1`).
    let ro_direct = HardwoodStore::open_read_only(dir.path()).expect("open direct read_only");
    let pre_seq = ro_direct.committed().expect("direct pre_seq");
    let mut last_written = pre_seq;
    for step in 2u8..4 {
        let rw = HardwoodStore::open(dir.path()).expect("open writer");
        let k = format!("cp-{step}");
        let ((), cr) = rw
            .write(|tx| {
                tx.put(TREE_ENTITIES, k.as_bytes(), b"fresh2")?;
                Ok::<_, HardwoodError>(())
            })
            .expect("write cp2");
        last_written = cr.seq;
        rw.close();
    }
    assert!(ro_kv.committed().expect("owner ro_kv.committed() refresh") >= last_written);
    let ro_kv_foreign = ro_kv.clone();
    let foreign_seq =
        std::thread::spawn(move || ro_kv_foreign.committed().expect("foreign ro_kv.committed()")).join().unwrap();
    assert!(foreign_seq >= last_written, "foreign ro_kv.committed() must see refreshed ReadOnly seq");
    assert!(ro_direct.committed().expect("direct ReadOnly committed() refresh") >= last_written);
    let (ro_wtx, ro_wrx) = std::sync::mpsc::channel();
    ro_kv.wait_durable_async(
        last_written,
        Box::new(move |res| {
            let _ = ro_wtx.send(res);
        }),
    );
    assert!(matches!(ro_wrx.try_recv().unwrap(), Err(HardwoodError::ReadOnly)));
    ro_direct.close();
    ro_kv.close();
}

#[test]
fn m5_lazy_unit_handle_caching_upgrade_snap_seq_and_rolled_back_upgrade_wake_fidelity() {
    let dir = tempdir().expect("tempdir");
    let kv1 = HardwoodKvStore::open(dir.path(), false).expect("open kv1");
    let kv2 = HardwoodKvStore::open(dir.path(), false).expect("open kv2");

    // 1. Zero-write lazy units opening an existing committed sub-DB must cache it in `SubDbRegistry`
    //    instead of burning fresh `u32` handle IDs on every read-only `transact()`.
    {
        let mut w = kv1.begin_write().expect("begin_write");
        let h = w.open_subdb("dynamic_a", DbFlags::DEFAULT).expect("create dynamic_a");
        w.put(h, b"k", b"v1").expect("put");
        w.commit().expect("commit");
    }
    // Evict registry via replace/clear or open a fresh handle `kv2` whose `SubDbRegistry` hasn't cached `dynamic_a` yet!
    let mut seen_handles = Vec::new();
    for _ in 0..5 {
        let lazy = kv2.begin_lazy_write().expect("begin_lazy_write");
        let h = lazy.open_subdb_existing("dynamic_a", DbFlags::DEFAULT).expect("open_existing").expect("exists");
        seen_handles.push(h.raw());
        lazy.abort();
    }
    assert!(
        seen_handles.windows(2).all(|w| w[0] == w[1]),
        "zero-write lazy units burned distinct SubDbHandle IDs on cold open_subdb_existing: {seen_handles:?}"
    );

    // 2. When `kv2` starts a lazy unit at `S1`, `kv1` commits external `S2`, and `kv2`'s lazy unit
    //    upgrades onto `S2` inside a savepoint, rolls back that savepoint (0 mutations), and commits
    //    no-op (`Unit::commit()` returns `S2`), `kv2.changed_elsewhere()` MUST STILL report `true` for `S2`!
    let _ = kv2.changed_elsewhere().expect("baseline changed_elsewhere");
    let mut lazy = kv2.begin_lazy_write().expect("begin lazy at S1");
    let s1 = lazy.txnid();

    // External writer `kv1` commits `S2` on a key `lazy` never read (so upgrade succeeds!).
    let s2 = {
        let mut w1 = kv1.begin_write().expect("kv1 begin_write");
        let h1 = w1.open_subdb("dynamic_a", DbFlags::DEFAULT).expect("open dynamic_a");
        w1.put(h1, b"ext_key", b"ext_val").expect("put ext_key");
        w1.commit().expect("kv1 commit S2").txnid
    };
    assert!(s2 > s1);

    let sp = lazy.begin_savepoint().expect("begin sp");
    let h_lazy = lazy.open_subdb("dynamic_a", DbFlags::DEFAULT).expect("upgrade on open_subdb");
    lazy.put(h_lazy, b"temp_key", b"temp_val").expect("put temp_key");
    assert!(lazy.txnid() > s2, "upgraded lazy unit txnid must reflect pending commit seq > S2");
    lazy.abort_savepoint(sp).expect("rollback sp");
    let receipt = lazy.commit().expect("commit rolled-back upgraded lazy unit");
    assert_eq!(receipt.txnid, s2);

    assert!(
        kv2.changed_elsewhere().expect("changed_elsewhere after rolled-back lazy upgrade"),
        "rolled-back lazy upgrade must NOT mark external commit S2 as local and suppress changed_elsewhere!"
    );

    // 3. `[CRITICAL-1]` + `#205/#207/#209`:
    //    - Dropped sub-DB in `SubDbRegistry` must return `Ok(None)` from `lazy.open_subdb_existing`
    //      (never fabricating a ghost handle!).
    //    - Future-snapshot sub-DB cached in `SubDbRegistry` while `lazy` is pinned at older `S_old`
    //      must return `Ok(None)` at `S_old` AND record the `\0trees` catalog probe so `ensure_write_upgraded`
    //      detects `WriteConflict`!
    //    - Empty created sub-DB (`made.is_some() && count == 0`), raw unmade tree (`made.is_none() && count > 0`),
    //      and aborted upgraded sub-DB with different `DbFlags` must all behave accurately.
    {
        let mut w = kv2.begin_write().expect("begin_write drop_me + empty_subdb");
        let h_drop = w.open_subdb("drop_me", DbFlags::DEFAULT).expect("create drop_me");
        w.put(h_drop, b"x", b"1").expect("put");
        let _ = w.open_subdb("empty_subdb", DbFlags::DEFAULT).expect("create empty_subdb");
        w.commit().expect("commit");
    }
    // Cache `drop_me` in `kv2`'s `SubDbRegistry`, then drop it.
    kv2.with_read(|ro| ro.open_subdb_existing("drop_me", DbFlags::DEFAULT)).expect("cache drop_me").expect("exists");
    {
        let mut w = kv2.begin_write().expect("begin_write drop");
        assert!(w.drop_subdb("drop_me").expect("drop_subdb"));
        w.commit().expect("commit drop");
    }
    {
        let mut lazy_drop = kv2.begin_lazy_write().expect("lazy after drop");
        assert_eq!(
            lazy_drop.open_subdb_existing("drop_me", DbFlags::DEFAULT).expect("probe dropped unupgraded"),
            None,
            "unupgraded lazy unit must return None for dropped sub-DB even if SubDbRegistry had cached it"
        );
        // Empty sub-DB (`made.is_some() && count == 0`) must return `Some`.
        let mut kv_fresh_for_empty = HardwoodKvStore::open(dir.path(), false).expect("open kv_fresh_for_empty");
        let lazy_empty = kv_fresh_for_empty.begin_lazy_write().expect("lazy_empty");
        assert!(
            lazy_empty.open_subdb_existing("empty_subdb", DbFlags::DEFAULT).expect("empty_subdb").is_some(),
            "empty created sub-DB must exist via snap.made"
        );
        lazy_empty.abort();
        let _ = &mut kv_fresh_for_empty;
        kv_fresh_for_empty.close();

        lazy_drop.ensure_write_upgraded().expect("upgrade lazy_drop");
        assert_eq!(
            lazy_drop.open_subdb_existing("drop_me", DbFlags::DEFAULT).expect("probe dropped upgraded"),
            None,
            "upgraded lazy unit must return None for dropped sub-DB"
        );
        // Create `"aborted_flags"` with `DEFAULT` on upgraded lazy unit, call `open_subdb_existing`, then abort:
        // must NOT leak into committed `SubDbRegistry`, allowing subsequent `INTEGER_KEY` creation!
        let _ = lazy_drop.open_subdb("aborted_flags", DbFlags::DEFAULT).expect("create aborted_flags DEFAULT");
        assert!(lazy_drop.open_subdb_existing("aborted_flags", DbFlags::DEFAULT).expect("ryow open").is_some());
        lazy_drop.abort();

        let mut w_int = kv2.begin_write().expect("begin_write INTEGER_KEY");
        let _ = w_int
            .open_subdb("aborted_flags", DbFlags::INTEGER_KEY)
            .expect("aborted upgraded overlay must not leak DEFAULT flags into SubDbRegistry");
        w_int.abort();
    }

    // MVCC catalog conflict test: `lazy_old` (on a worker thread) probes non-existent `"future_subdb"`
    // at `S_old`; `kv1` creates `"future_subdb"` at `S_new`; owner-thread `kv2.with_read` caches
    // `"future_subdb"` in `kv2`'s `SubDbRegistry` at `S_new`; `lazy_old` MUST STILL see `None` at
    // `S_old` AND fail upgrade with `WriteConflict`!
    {
        let kv2_worker = kv2.clone();
        let (probed_tx, probed_rx) = std::sync::mpsc::channel();
        let (cached_tx, cached_rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let mut lazy_old = kv2_worker.begin_lazy_write().expect("lazy_old at S_old");
            assert_eq!(lazy_old.open_subdb_existing("future_subdb", DbFlags::DEFAULT).unwrap(), None);
            probed_tx.send(()).unwrap();
            cached_rx.recv().unwrap();
            // `lazy_old` is still pinned at `S_old`: must still see `None`!
            assert_eq!(
                lazy_old.open_subdb_existing("future_subdb", DbFlags::DEFAULT).unwrap(),
                None,
                "lazy unit at S_old must not see future_subdb cached by newer S_new reader"
            );
            let upg_err = lazy_old.ensure_write_upgraded().expect_err("catalog change must conflict on lazy upgrade");
            assert!(matches!(upg_err, StorageError::WriteConflict(_)), "expected WriteConflict, got {upg_err:?}");
            lazy_old.abort();
        });
        probed_rx.recv().unwrap();
        {
            let mut w1 = kv1.begin_write().expect("kv1 create future_subdb");
            let hf = w1.open_subdb("future_subdb", DbFlags::DEFAULT).expect("create future_subdb");
            w1.put(hf, b"k", b"v").expect("put");
            w1.commit().expect("commit future_subdb");
        }
        // Owner-thread zero-hop `kv2.with_read` populates `kv2`'s `SubDbRegistry` at `S_new` while `lazy_old` holds actor!
        assert!(
            kv2.with_read(|ro| ro.open_subdb_existing("future_subdb", DbFlags::DEFAULT))
                .expect("kv2 read S_new")
                .is_some()
        );
        cached_tx.send(()).unwrap();
        worker.join().unwrap();
    }

    kv2.close();
    kv1.close();

    // Raw unmade tree (`snap.made == None && snap.count > 0`) opened via cold `lazy.open_subdb_existing`:
    {
        let raw = HardwoodStore::open(dir.path()).expect("open raw HardwoodStore");
        raw.write(|tx| {
            tx.put(b"raw_unmade_tree", b"rk", b"rv")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("write raw_unmade_tree");
        raw.close();

        let kv_raw = HardwoodKvStore::open(dir.path(), false).expect("open kv_raw");
        let lazy_raw = kv_raw.begin_lazy_write().expect("begin_lazy_write");
        assert!(
            lazy_raw.open_subdb_existing("raw_unmade_tree", DbFlags::DEFAULT).expect("open raw_unmade_tree").is_some()
        );
        lazy_raw.abort();
        kv_raw.close();
    }
}

#[test]
fn m6_reset_cursor_and_clear_physically_delete_native_cursors_and_meta_envelopes() {
    let dir = tempdir().expect("tempdir");
    let store = HardwoodStore::open(dir.path()).expect("open store");

    let ((c_reset, c_clear), _) = store
        .write(|tx| {
            let c1 = advance_cursor_tx(
                tx,
                "cur_reset",
                None,
                &CursorAdvanceSpec {
                    position: CursorPositionTarget::ThisCommit,
                    pass: CursorPassTarget::None,
                    version: 1,
                },
            )?;
            let c2 = advance_cursor_tx(
                tx,
                "cur_clear",
                None,
                &CursorAdvanceSpec {
                    position: CursorPositionTarget::ThisCommit,
                    pass: CursorPassTarget::None,
                    version: 1,
                },
            )?;
            Ok::<_, HardwoodError>((c1, c2))
        })
        .expect("advance cursors");
    assert_eq!(c_reset.rev, 1);
    assert_eq!(c_clear.rev, 2);

    // 1. `reset_cursor_tx` on `"cur_reset"` (`rev = 1 < hwm = 2`) must delete BOTH `\0cursors["cur_reset"]`
    //    AND `meta["cursor_env/cur_reset"]` WITHOUT rewinding `META_CURSOR_REV_HWM` backwards!
    let (existed, _) = store.write(|tx| reset_cursor_tx(tx, "cur_reset")).expect("reset cur_reset");
    assert!(existed);
    let ((native_reset, env_reset), _) = store
        .read(|snap| {
            Ok::<_, HardwoodError>((snap.cursor(b"cur_reset")?, snap.get(TREE_META, b"cursor_env/cur_reset")?))
        })
        .expect("inspect after reset_cursor_tx");
    assert_eq!(native_reset, None, "reset_cursor_tx must call Tx::end_cursor so native \\0cursors pin is removed");
    assert_eq!(env_reset, None, "reset_cursor_tx must delete cursor_env/cur_reset instead of leaving a tombstone");

    let (c_recreated, _) = store
        .write(|tx| {
            advance_cursor_tx(
                tx,
                "cur_reset",
                None,
                &CursorAdvanceSpec {
                    position: CursorPositionTarget::ThisCommit,
                    pass: CursorPassTarget::None,
                    version: 1,
                },
            )
        })
        .expect("recreate cur_reset");
    assert_eq!(c_recreated.rev, 3, "recreating after resetting an older cursor must advance past global HWM 2");

    // 2. `clear_with_meta` must reject attempts to preserve internal `META_TREE_MANIFEST` or `META_CURSOR_REV_HWM`.
    assert!(matches!(
        store.clear_with_meta(&[], &[elmdb_hardwood::layout::META_TREE_MANIFEST], &[]),
        Err(HardwoodError::InvalidArgument(_))
    ));
    assert!(matches!(
        store.clear_with_meta(&[], &[elmdb_hardwood::layout::META_CURSOR_REV_HWM], &[]),
        Err(HardwoodError::InvalidArgument(_))
    ));

    // 3. `replace_with_trees` must end native cursors, strip source `cursor_env/*` and `cursor_rev_hwm`,
    //    preserve ordinary `TREE_META` entries, and keep post-replace cursor `rev` strictly monotonic!
    store
        .replace_with_trees(
            vec![
                (
                    TREE_META.to_vec(),
                    vec![
                        (b"cursor_env/stale_src".to_vec(), vec![0u8; 32]),
                        (elmdb_hardwood::layout::META_CURSOR_REV_HWM.to_vec(), 1u64.to_le_bytes().to_vec()),
                        (b"custom_meta".to_vec(), b"kept".to_vec()),
                    ],
                ),
                (TREE_ENTITIES.to_vec(), vec![(b"e1".to_vec(), b"v1".to_vec())]),
            ],
            &[],
        )
        .expect("replace_with_trees");
    let ((custom_meta, stale_src_env, native_after_replace), _) = store
        .read(|snap| {
            Ok::<_, HardwoodError>((
                snap.get(TREE_META, b"custom_meta")?,
                snap.get(TREE_META, b"cursor_env/stale_src")?,
                snap.cursor(b"cur_clear")?,
            ))
        })
        .expect("inspect after replace_with_trees");
    assert_eq!(custom_meta.as_deref(), Some(&b"kept"[..]));
    assert_eq!(stale_src_env, None, "replace_with_trees must strip source cursor_env/* rows");
    assert_eq!(native_after_replace, None, "replace_with_trees must end native cursors");
    let (c_post_replace, _) = store
        .write(|tx| {
            advance_cursor_tx(
                tx,
                "cur_clear",
                None,
                &CursorAdvanceSpec {
                    position: CursorPositionTarget::ThisCommit,
                    pass: CursorPassTarget::None,
                    version: 1,
                },
            )
        })
        .expect("recreate after replace_with_trees");
    assert_eq!(c_post_replace.rev, 4, "replace_with_trees must preserve target HWM 3 -> next rev 4");

    // 4. Whole-DB `clear` must end remaining native cursors and leave zero `cursor_env/*` tombstones.
    store.clear(&[], &[]).expect("clear store");
    let ((native_clear, env_rows), _) = store
        .read(|snap| {
            let rows = snap.scan(
                TREE_META,
                &(
                    std::ops::Bound::Included(META_CURSOR_ENV_PREFIX.to_vec()),
                    std::ops::Bound::Excluded(b"cursor_env0".to_vec()),
                ),
                false,
                64,
            )?;
            Ok::<_, HardwoodError>((snap.cursor(b"cur_clear")?, rows))
        })
        .expect("inspect after clear");
    assert_eq!(native_clear, None, "clear/replace must end native \\0cursors entries");
    assert!(env_rows.is_empty(), "clear/replace must plant zero cursor_env/* tombstones, got {env_rows:?}");
    store.close();
}
