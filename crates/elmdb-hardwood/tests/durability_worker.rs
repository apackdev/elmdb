//! Tests for `HardwoodStore`'s lazy coalescing durability worker and JS-safe `Seq` guard
//! (`apack-state#187` §4).

use elmdb_hardwood::{
    HardwoodError, HardwoodStore, MAX_JS_SAFE_EPOCH, MAX_JS_SAFE_SEQ_U64, Seq, TREE_ENTITIES, WaitDurableOutcome,
    js_safe_to_seq, seq_to_js_safe,
};
use tempfile::tempdir;

#[test]
fn durability_worker_starts_lazily_and_coalesces_many_waiters_into_bounded_syncs() {
    let dir = tempdir().expect("tempdir");
    let store = HardwoodStore::open(dir.path()).expect("open");

    // 1. Fresh open & fast-path Seq::NONE must NOT spawn the worker or issue any syncs.
    assert_eq!(store.durability_worker_sync_count(), 0);
    assert_eq!(
        store.enqueue_wait_durable(Seq::NONE).wait().expect("NONE"),
        WaitDurableOutcome::Durable { durable_seq: Seq::NONE }
    );
    assert_eq!(store.durability_worker_sync_count(), 0);

    // 2. Commit 50 rows back-to-back without syncing: silent writes trigger ZERO worker syncs.
    let mut seqs = Vec::with_capacity(50);
    for i in 0..50u32 {
        let k = format!("row-{i:03}");
        let ((), commit) = store
            .write(|tx| {
                tx.put(TREE_ENTITIES, k.as_bytes(), b"payload")?;
                Ok::<_, HardwoodError>(())
            })
            .expect("commit row");
        seqs.push(commit.seq);
    }
    assert_eq!(store.durability_worker_sync_count(), 0, "silent writes without wait_durable must issue 0 worker syncs");

    let head = seqs[49];
    let handles: Vec<_> = seqs.iter().map(|&seq| store.enqueue_wait_durable(seq)).collect();
    for (i, handle) in handles.into_iter().enumerate() {
        let outcome = handle.wait().expect("waiter settled");
        match outcome {
            WaitDurableOutcome::Durable { durable_seq } => {
                assert_eq!(durable_seq.epoch(), seqs[i].epoch(), "waiter {i} durable_seq must stay in asked epoch");
                assert!(durable_seq >= seqs[i], "waiter {i} durable_seq ({durable_seq:?}) < asked ({:?})", seqs[i]);
                assert!(durable_seq <= head, "waiter {i} durable_seq ({durable_seq:?}) > head ({head:?})");
            }
            other => panic!("waiter {i} expected Durable, got {other:?}"),
        }
    }

    // All 50 waiters must have coalesced into at most 2 sync rounds (in-flight + next).
    let syncs = store.durability_worker_sync_count();
    assert!((1..=2).contains(&syncs), "expected 50 waiters to coalesce into 1..=2 syncs, got {syncs}");

    // 3. Subsequent wait on an already-durable seq uses the zero-sync fast path and reports the
    //    latest durable head in the same epoch!
    assert_eq!(
        store.enqueue_wait_durable(seqs[0]).wait().expect("fast path earlier seq"),
        WaitDurableOutcome::Durable { durable_seq: head }
    );
    assert_eq!(
        store.enqueue_wait_durable(seqs[49]).wait().expect("fast path"),
        WaitDurableOutcome::Durable { durable_seq: head }
    );
    assert_eq!(store.durability_worker_sync_count(), syncs, "already-durable wait must not trigger another sync");

    // 4. Waiting on an earlier unsynced commit after newer commits exist in the same epoch advances
    //    `durable_seq` to the highest commit swept by the single fsync!
    let mut wave2 = Vec::new();
    for i in 0..5u32 {
        let k = format!("wave2-{i}");
        let ((), c) = store
            .write(|tx| {
                tx.put(TREE_ENTITIES, k.as_bytes(), b"payload")?;
                Ok::<_, HardwoodError>(())
            })
            .expect("commit wave2");
        wave2.push(c.seq);
    }
    let outcome = store.enqueue_wait_durable(wave2[0]).wait().expect("wave2[0] settled");
    assert_eq!(
        outcome,
        WaitDurableOutcome::Durable { durable_seq: wave2[4] },
        "waitDurable(wave2[0]) must report post-sync durable head wave2[4] in the same epoch"
    );
}

#[test]
fn close_runs_final_sync_to_settle_queued_waiters_and_rejects_post_close_waits_with_closed() {
    let dir = tempdir().expect("tempdir");
    let store = HardwoodStore::open(dir.path()).expect("open");

    let ((), c1) = store
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"final-sync-1", b"ok")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("commit c1");
    let ((), c2) = store
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"final-sync-2", b"ok")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("commit c2");

    // Enqueue waiters right before graceful shutdown: close() must run one final sync covering
    // them (settling them as Durable rather than dropping or reporting Lost).
    let w1 = store.enqueue_wait_durable(c1.seq);
    let w2 = store.enqueue_wait_durable(c2.seq);
    store.shutdown_durability_worker();

    assert!(matches!(
        w1.wait().expect("w1 settled by final sync"),
        WaitDurableOutcome::Durable { durable_seq } if durable_seq >= c1.seq && durable_seq.epoch() == c1.seq.epoch()
    ));
    assert_eq!(w2.wait().expect("w2 settled by final sync"), WaitDurableOutcome::Durable { durable_seq: c2.seq });

    // Any wait enqueued after shutdown/close must reject immediately with HardwoodError::Closed
    // (never hang and never report WaitDurableOutcome::Lost).
    let after_close = store.enqueue_wait_durable(c2.seq).wait();
    assert!(matches!(after_close, Err(HardwoodError::Closed)), "got: {after_close:?}");

    store.close();
}

#[test]
fn durability_worker_settles_old_epoch_lost_and_current_epoch_durable_accurately() {
    let dir = tempdir().expect("tempdir");

    // Epoch 1: commit c1 cleanly and close so epoch 2 opens cleanly on reopen.
    let c1_seq = {
        let s1 = HardwoodStore::open(dir.path()).expect("open epoch 1");
        let ((), c1) = s1
            .write(|tx| {
                tx.put(TREE_ENTITIES, b"ep1", b"v1")?;
                Ok::<_, HardwoodError>(())
            })
            .expect("commit ep1");
        s1.wait_durable_strict(c1.seq).expect("sync ep1");
        c1.seq
    };

    // Epoch 2: commit c2 unsynced; also construct a hypothetical lost seq past epoch 1's end.
    let s2 = HardwoodStore::open_existing(dir.path()).expect("open epoch 2");
    let ((), c2) = s2
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"ep2", b"v2")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("commit ep2");
    assert!(c2.seq.epoch() > c1_seq.epoch());
    let lost_ep1 = Seq::new(c1_seq.epoch(), c1_seq.place() + 99);

    let w_old_ok = s2.enqueue_wait_durable(c1_seq);
    let w_old_lost = s2.enqueue_wait_durable(lost_ep1);
    let w_cur = s2.enqueue_wait_durable(c2.seq);

    // Old-epoch waiter MUST keep `durable_seq` in epoch 1 (never leak epoch 2's `c2.seq`)!
    assert_eq!(
        w_old_ok.wait().expect("old durable"),
        WaitDurableOutcome::Durable { durable_seq: c1_seq },
        "cross-epoch waitDurable must return durable_seq in the asked seq's epoch"
    );
    assert_eq!(w_old_lost.wait().expect("old lost"), WaitDurableOutcome::Lost);
    assert_eq!(w_cur.wait().expect("current durable"), WaitDurableOutcome::Durable { durable_seq: c2.seq });
    // And after c2 is durable, fast-path wait on old-epoch c1_seq STILL stays in epoch 1!
    assert_eq!(
        s2.enqueue_wait_durable(c1_seq).wait().expect("fast-path old durable"),
        WaitDurableOutcome::Durable { durable_seq: c1_seq }
    );
}

#[test]
fn seq_to_js_safe_refuses_epoch_at_or_above_2_pow_21_instead_of_rounding() {
    assert_eq!(seq_to_js_safe(Seq::NONE).expect("NONE"), 0);
    let max_safe = Seq::new(MAX_JS_SAFE_EPOCH, u32::MAX);
    assert_eq!(seq_to_js_safe(max_safe).expect("max safe"), MAX_JS_SAFE_SEQ_U64);
    assert_eq!(js_safe_to_seq(MAX_JS_SAFE_SEQ_U64).expect("roundtrip max"), max_safe);

    let first_unsafe = Seq::new(MAX_JS_SAFE_EPOCH + 1, 0);
    assert!(
        matches!(seq_to_js_safe(first_unsafe), Err(HardwoodError::SequenceRangeExceeded { epoch }) if epoch == MAX_JS_SAFE_EPOCH + 1),
        "epoch 2^21 must be refused with named SequenceRangeExceeded rather than silently rounded in JS f64"
    );
    assert!(
        matches!(js_safe_to_seq(MAX_JS_SAFE_SEQ_U64 + 1), Err(HardwoodError::InvalidArgument(_))),
        "raw u64 > 2^53 - 1 must be refused"
    );
}

#[test]
fn panicking_callback_and_future_uncommitted_seq_do_not_wedge_worker_or_explode_syncs() {
    let dir = tempdir().expect("tempdir");
    let store = HardwoodStore::open(dir.path()).expect("open");

    let ((), c1) = store
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"cb-panic-1", b"v1")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("commit c1");
    let ((), c2) = store
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"cb-panic-2", b"v2")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("commit c2");

    // 1. Register a waiter whose callback panics alongside a healthy sibling waiter AND an
    //    uncommitted future sequence `c2 + 50`.
    store.wait_durable_async(
        c1.seq,
        Box::new(|_| {
            panic!("simulated panicking durability callback");
        }),
    );
    let sibling = store.enqueue_wait_durable(c2.seq);
    let future_seq = Seq::new(c2.seq.epoch(), c2.seq.place() + 50);
    let future_waiter = store.enqueue_wait_durable(future_seq);

    assert_eq!(
        sibling.wait().expect("sibling survives panicking callback"),
        WaitDurableOutcome::Durable { durable_seq: c2.seq }
    );
    assert!(
        matches!(future_waiter.wait(), Err(HardwoodError::DurabilityNotYet { seq }) if seq == future_seq),
        "future uncommitted seq must settle to DurabilityNotYet without stalling or claiming Lost"
    );

    // 2. Worker is still alive and serves subsequent commits cleanly!
    let ((), c3) = store
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"cb-after-panic", b"v3")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("commit c3");
    assert_eq!(
        store.enqueue_wait_durable(c3.seq).wait().expect("post-panic waiter"),
        WaitDurableOutcome::Durable { durable_seq: c3.seq }
    );

    // 3. Future-only batch issues ZERO syncs and settles immediately to DurabilityNotYet.
    let syncs_before = store.durability_worker_sync_count();
    let future_only = Seq::new(c3.seq.epoch(), c3.seq.place() + 99);
    assert!(matches!(
        store.enqueue_wait_durable(future_only).wait(),
        Err(HardwoodError::DurabilityNotYet { seq }) if seq == future_only
    ));
    assert_eq!(store.durability_worker_sync_count(), syncs_before, "future-only batch must issue 0 syncs");

    // 4. Synchronous rejection callback after shutdown must NOT hit RefCell BorrowMutError when
    //    re-entering `durability_worker_sync_count()`.
    store.shutdown_durability_worker();
    let mut saw_closed = false;
    store.wait_durable_async(c3.seq, Box::new(|_| {}));
    let _ = store.durability_worker_sync_count();
    let res = store.enqueue_wait_durable(c3.seq).wait();
    if matches!(res, Err(HardwoodError::Closed)) {
        saw_closed = true;
    }
    assert!(saw_closed);
}

#[test]
fn a_callback_that_closes_the_database_leaves_the_other_waits_their_answers() {
    use std::sync::mpsc::channel;

    use elmdb_storage::{DbFlags, KvMut, KvStore, KvWrite};

    let dir = tempdir().expect("tempdir");
    let kv = elmdb_hardwood::HardwoodKvStore::open(dir.path(), false).expect("open");
    let commit = || {
        let mut tx = kv.begin_write().expect("begin");
        let db = tx.open_subdb("a", DbFlags::DEFAULT).expect("tree");
        tx.put(db, b"k", b"v").expect("put");
        elmdb_hardwood::u64_to_seq(tx.commit().expect("commit").txnid)
    };
    // While the worker is in the first callback the other two waits queue up, so that it then takes both at once.
    let (entered, in_callback) = channel();
    let (go_on, may_go_on) = channel::<()>();
    let first = Box::new(move |_| {
        entered.send(()).expect("the test is listening");
        may_go_on.recv().expect("the test goes on");
    });
    kv.wait_durable_async(commit(), first);
    in_callback.recv().expect("the first callback");
    let seq = commit();
    let closer = kv.clone();
    kv.wait_durable_async(seq, Box::new(move |_| closer.close()));
    let (settle, settled) = channel();
    kv.wait_durable_async(seq, Box::new(move |answer| settle.send(answer).expect("the test is listening")));
    go_on.send(()).expect("the first callback waits");
    let answer = settled.recv_timeout(std::time::Duration::from_secs(20)).expect("settled");
    assert!(matches!(answer, Ok(WaitDurableOutcome::Durable { .. })), "{answer:?}");
}

// Windows moves no directory that holds an open file.
#[cfg(unix)]
#[test]
fn a_wait_starts_the_worker_again_after_it_failed_to_open() {
    let parent = tempfile::tempdir().expect("tempdir");
    let (dir, away) = (parent.path().join("db"), parent.path().join("away"));
    let kv = elmdb_hardwood::HardwoodKvStore::open(&dir, false).expect("open kv");
    let direct = HardwoodStore::open(&dir).expect("open direct");
    let seq = direct.write(|tx| tx.put(b"t", b"k", b"v").map_err(HardwoodError::from)).expect("write").1.seq;
    let wait = |on_kv: bool| {
        let (settle, settled) = std::sync::mpsc::channel();
        let cb = Box::new(move |outcome| settle.send(outcome).expect("the test is listening"));
        if on_kv {
            kv.wait_durable_async(seq, cb)
        } else {
            direct.wait_durable_async(seq, cb)
        }
        settled.recv_timeout(std::time::Duration::from_secs(20)).expect("settled")
    };

    // The worker opens the database by its path. Nothing else here does.
    std::fs::rename(&dir, &away).expect("move away");
    for on_kv in [true, false] {
        assert!(wait(on_kv).is_err(), "there is no database to open");
        assert!(wait(on_kv).is_err(), "nor is there now");
    }
    std::fs::rename(&away, &dir).expect("move back");
    for on_kv in [true, false] {
        assert!(matches!(wait(on_kv), Ok(WaitDurableOutcome::Durable { .. })), "kv: {on_kv}");
    }
    direct.close();
    kv.close();
}
