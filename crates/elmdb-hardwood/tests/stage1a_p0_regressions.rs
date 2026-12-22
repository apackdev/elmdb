//! Stage 1A failing-first reproduction tests for storage & concurrency P0/High bugs:
//! - P0.2: `sync_seq` verifies the specific committed sequence (never falsely reports durable via `committed()`).
//! - P0.3: `with_savepoint` never infinite-loops when `commit_savepoint` / `abort_savepoint` fails.
//! - P0.4: `HardwoodActorWriteTxn::replace_subdb_sorted` never deadlocks on invalid `SubDbHandle`.
//! - P0.5: `ACTIVE_ACTOR_WRITES` prevents same-thread self-deadlock and owner-thread stale `with_read`.
//! - H4: `preflight_journal_segments` tolerates a partial header on the highest segment (matching hardwood).
//! - H5: `*_in_tx` mutations on a lazy unit update client-side `commit_seq_override()` / `txnid()`.

use std::sync::mpsc;
use std::time::Duration;

use elmdb_hardwood::{
    CursorAdvanceSpec, CursorPassTarget, CursorPositionTarget, HardwoodError, HardwoodKvStore, HardwoodStore, Seq,
    TREE_ENTITIES, seq_to_u64, u64_to_seq,
};
use elmdb_storage::{DbFlags, KvMut, KvRead, KvStore, KvWrite, StorageError, SubDbHandle, with_savepoint};
use tempfile::tempdir;

fn run_with_timeout<T: Send + 'static>(timeout: Duration, f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let out = f();
        let _ = tx.send(out);
    });
    rx.recv_timeout(timeout).expect("operation hung/deadlocked past timeout")
}

#[test]
fn p0_3_poisoned_lazy_unit_commit_savepoint_does_not_spin_forever() {
    run_with_timeout(Duration::from_secs(3), || {
        let dir = tempdir().expect("tempdir");
        let store = HardwoodKvStore::open(dir.path(), false).expect("open");

        // Seed meta so both handles see initial epoch.
        {
            let mut tx = store.begin_write().expect("seed write");
            let meta = KvMut::open_subdb(&mut tx, "meta", DbFlags::DEFAULT).expect("meta");
            KvMut::put(&mut tx, meta, b"seed", b"1").expect("put");
            tx.commit().expect("commit");
        }

        // Open a lazy unit, read a key (tracking it), enter a savepoint, then commit a conflicting
        // write from a second handle on the same key so upgrading inside the savepoint poisons the unit.
        let mut unit = store.begin_lazy_write().expect("begin lazy");
        let meta = unit.open_subdb_existing("meta", DbFlags::DEFAULT).expect("open_existing").expect("meta");
        let _ = unit.get(meta, b"seed").expect("tracked read");

        let other_dir = dir.path().to_path_buf();
        let writer = std::thread::spawn(move || {
            let other = HardwoodStore::open(&other_dir).expect("open peer");
            other
                .write(|tx| {
                    tx.put(elmdb_hardwood::TREE_META, b"seed", b"conflict")?;
                    Ok::<_, HardwoodError>(())
                })
                .expect("conflicting write");
            other.close();
        });
        writer.join().expect("join writer");

        // Trigger upgrade inside `with_savepoint`, catch the WriteConflict inside the closure and
        // return Ok(()) so `with_savepoint` calls `commit_savepoint(1)` on the poisoned unit.
        let res = with_savepoint(&mut unit, |tx| {
            let _ = KvMut::put(tx, meta, b"seed", b"mine"); // triggers WriteConflict & poisons unit
            Ok::<_, StorageError>(())
        });
        assert!(res.is_err(), "commit_savepoint on poisoned lazy unit must return Err, not Ok or spin forever");
        drop(unit);
        store.close();
    });
}

#[test]
fn p0_4_replace_subdb_sorted_invalid_handle_returns_err_instead_of_deadlocking() {
    run_with_timeout(Duration::from_secs(3), || {
        let dir = tempdir().expect("tempdir");
        let store = HardwoodKvStore::open(dir.path(), false).expect("open");
        let mut tx = store.begin_write().expect("begin_write");
        let rows: Vec<(Vec<u8>, Vec<u8>)> = vec![(b"a".to_vec(), b"1".to_vec()), (b"b".to_vec(), b"2".to_vec())];
        let mut iter = rows.into_iter().map(Ok::<_, StorageError>);
        let err = tx
            .replace_subdb_sorted(SubDbHandle::from_raw(999_999), &mut iter)
            .expect_err("invalid SubDbHandle must fail closed without deadlocking");
        assert!(matches!(err, StorageError::InvalidSubDb { .. }), "expected InvalidSubDb, got {err:?}");
        drop(tx);
        store.close();
    });
}

#[test]
fn p0_5_active_actor_write_rejects_same_thread_actor_cmds_and_with_read() {
    run_with_timeout(Duration::from_secs(3), || {
        let dir = tempdir().expect("tempdir");
        let store = HardwoodKvStore::open(dir.path(), false).expect("open");
        let tx = store.begin_write().expect("begin_write");

        let err_committed =
            store.committed().expect_err("committed() while holding write must fail fast, not deadlock");
        assert!(matches!(err_committed, HardwoodError::InvalidArgument(_)), "got {err_committed:?}");

        let err_durable = store.durable(Seq::NONE).expect_err("durable() while holding write must fail fast");
        assert!(matches!(err_durable, HardwoodError::InvalidArgument(_)), "got {err_durable:?}");

        let err_read =
            store.with_read(|_| Ok::<_, StorageError>(())).expect_err("with_read() while holding write must fail fast");
        assert!(matches!(err_read, StorageError::InvalidArgument(_)), "got {err_read:?}");

        assert!(
            matches!(store.begin_read(), Err(StorageError::InvalidArgument(_))),
            "begin_read() while holding write must fail fast, not deadlock"
        );

        drop(tx);
        // Once dropped, normal operations succeed again.
        assert!(store.committed().is_ok());
        assert!(store.with_read(|_| Ok::<_, StorageError>(())).is_ok());
        assert!(store.begin_read().is_ok());

        // Calling `close()` while holding an active write txn on the SAME thread aborts it cleanly without deadlocking.
        let tx2 = store.begin_write().expect("begin_write 2");
        store.close();
        drop(tx2);
    });
}

#[test]
fn h4_preflight_tolerates_partial_header_on_highest_journal_segment() {
    let dir = tempdir().expect("tempdir");
    {
        let rw = HardwoodStore::open(dir.path()).expect("open rw");
        let ((), c) = rw
            .write(|tx| {
                tx.put(TREE_ENTITIES, b"k", b"v")?;
                Ok::<_, HardwoodError>(())
            })
            .expect("write");
        rw.wait_durable_strict(c.seq).expect("sync");
        rw.close();
    }
    // Simulate a crash mid-`Journal::make` leaving a partial (valid prefix, <44B) header on segment 1.
    let seg1 = dir.path().join("journal-0000000000000001");
    let mut partial_hdr = Vec::from(&elmdb_hardwood::HARDWOOD_JOURNAL_MAGIC[..]);
    partial_hdr.extend_from_slice(&elmdb_hardwood::HARDWOOD_FORMAT_VERSION.to_le_bytes());
    std::fs::write(&seg1, &partial_hdr).expect("write partial seg1");

    let reopened = HardwoodStore::open_existing(dir.path())
        .expect("partial header on highest journal segment must be tolerated (matching hardwood contract)");
    let (val, _) = reopened.read(|s| Ok::<_, HardwoodError>(s.get(TREE_ENTITIES, b"k")?)).expect("read after reopen");
    assert_eq!(val.as_deref(), Some(&b"v"[..]));
    reopened.close();
}

#[test]
fn p0_2_sync_seq_verifies_requested_commit_and_rejects_wrong_epoch() {
    let dir = tempdir().expect("tempdir");
    let store = HardwoodKvStore::open(dir.path(), false).expect("open");

    let receipt = {
        let mut tx = store.begin_write().expect("begin_write");
        let meta = KvMut::open_subdb(&mut tx, "meta", DbFlags::DEFAULT).expect("meta");
        KvMut::put(&mut tx, meta, b"k1", b"v1").expect("put");
        tx.commit().expect("commit")
    };
    assert!(receipt.txnid > 0);
    // Real committed seq is durable.
    store.sync_seq(receipt.txnid).expect("sync_seq on committed seq must succeed");

    // A fabricated sequence from a higher/non-existent epoch must NOT be treated as durable.
    let bogus_seq = seq_to_u64(Seq::new(99, 1));
    assert_ne!(u64_to_seq(bogus_seq), Seq::NONE);
    let err = store.sync_seq(bogus_seq).expect_err("sync_seq on lost/other-epoch seq must fail");
    assert!(
        matches!(err, StorageError::DurabilityFailed(_) | StorageError::Io(_)),
        "expected StorageError::DurabilityFailed/Io, got {err:?}"
    );
    store.close();
}

#[test]
fn h1_write_txn_delete_range_deletes_half_open_bounds() {
    use std::ops::Bound;

    let dir = tempdir().expect("tempdir");
    let store = HardwoodKvStore::open(dir.path(), false).expect("open");

    let sub = {
        let mut tx = store.begin_write().expect("seed");
        let sub = KvMut::open_subdb(&mut tx, "entities", DbFlags::DEFAULT).expect("entities");
        for k in [b"a", b"b", b"c", b"d", b"e"] {
            KvMut::put(&mut tx, sub, k, k).expect("put");
        }
        tx.commit().expect("commit seed");
        sub
    };

    {
        let mut tx = store.begin_write().expect("delete_range tx");
        let deleted = KvMut::delete_range(&mut tx, sub, Bound::Included(&b"b"[..]), Bound::Excluded(&b"d"[..]))
            .expect("delete_range [b, d)");
        assert_eq!(deleted, 2);
        // Empty/inverted range deletes 0.
        assert_eq!(
            KvMut::delete_range(&mut tx, sub, Bound::Included(&b"d"[..]), Bound::Excluded(&b"b"[..]))
                .expect("inverted"),
            0
        );
        tx.commit().expect("commit delete_range");
    }

    let remaining = store
        .with_read(|r| {
            let mut out = Vec::new();
            for k in [b"a", b"b", b"c", b"d", b"e"] {
                if r.get(sub, k)?.is_some() {
                    out.push(k.to_vec());
                }
            }
            Ok::<_, StorageError>(out)
        })
        .expect("verify");
    assert_eq!(remaining, vec![b"a".to_vec(), b"d".to_vec(), b"e".to_vec()]);
    store.close();
}

#[test]
fn p1_4_concurrent_close_waits_for_shutdown_latch() {
    run_with_timeout(Duration::from_secs(5), || {
        let dir = tempdir().expect("tempdir");
        let store = HardwoodKvStore::open(dir.path(), false).expect("open");
        let s1 = store.clone();
        let s2 = store.clone();
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let b1 = barrier.clone();
        let b2 = barrier.clone();
        let t1 = std::thread::spawn(move || {
            b1.wait();
            s1.close();
        });
        let t2 = std::thread::spawn(move || {
            b2.wait();
            s2.close();
        });
        t1.join().expect("t1");
        t2.join().expect("t2");
        // Calling close again after shutdown is a fast idempotent no-op.
        store.close();
    });
}

#[test]
fn h5_lazy_unit_cursor_write_updates_client_commit_seq() {
    let dir = tempdir().expect("tempdir");
    let store = HardwoodKvStore::open(dir.path(), false).expect("open");
    {
        let rw = HardwoodStore::open(dir.path()).expect("seed");
        rw.write(|tx| {
            tx.put(TREE_ENTITIES, b"k", b"v")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("write");
        rw.close();
    }
    let mut tx = store.begin_lazy_write().expect("begin lazy");
    let reads_from = tx.reads_from_seq().expect("reads_from");
    assert_eq!(tx.commit_seq_override(), None);

    let spec =
        CursorAdvanceSpec { position: CursorPositionTarget::ThisCommit, pass: CursorPassTarget::None, version: 1 };
    let _ = tx.advance_cursor_in_tx("proj-1", None, &spec).expect("advance_cursor_in_tx");
    let cseq = tx.commit_seq_override().expect("commit_seq_override must be populated after advance_cursor_in_tx");
    assert!(cseq > reads_from, "commit_seq={cseq} must exceed reads_from={reads_from}");
    assert_eq!(tx.txnid(), cseq);
    drop(tx);
    store.close();
}
