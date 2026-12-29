//! Shuttle concurrency model for `DurabilityWorker` (`crates/elmdb-hardwood/src/durability.rs`).
//!
//! Verifies under randomized & PCT-bounded interleavings that:
//! 1. Concurrent waiters coalesce into <= 2 syncs per waiter and report epoch-scoped `durable_seq`.
//! 2. Cross-epoch watermarks never cross epochs and `Lost` commits report `WaitDurableOutcome::Lost`.
//! 3. Uncommitted future `seq > committed()` fails fast with `DurabilityNotYet` without stalling valid waits.
//! 4. Sync refusals preserve already-`Durable`/`Lost` waiters and NEVER report refusals as `Lost`.
//! 5. Concurrent `try_enqueue` racing with `shutdown()` never leaks or wedges any waiter.
//! 6. Open failure, panicking callbacks, and backend panics settle all queued waiters cleanly.
//! 7. A close that gives up on the worker answers every waiter, whatever the worker holds and does meanwhile.

use std::collections::BTreeMap;

use elmdb_storage::locks::model::{catch_expected_panic, explore, suppress_expected_panic_hook};
use elmdb_storage::locks::sync::{Arc, AtomicU64, Mutex, Ordering};
use hardwood::{Durability, Seq};
use shuttle::thread;

use super::{DurabilityBackend, DurabilityWaitHandle, DurabilityWorker, WaitDurableOutcome, durable_watermark_for};
use crate::error::HardwoodError;

struct MockState {
    committed: Seq,
    status: BTreeMap<Seq, Durability>,
    unbegun_epoch: Option<u32>,
    epoch_ends: BTreeMap<u32, u32>,
    fail_sync_with: Option<String>,
    sync_calls: usize,
}

#[derive(Clone)]
struct MockBackend {
    state: Arc<Mutex<MockState>>,
}

impl MockBackend {
    fn new(committed: Seq, entries: &[(Seq, Durability)]) -> Self {
        let mut status = BTreeMap::new();
        for &(s, d) in entries {
            status.insert(s, d);
        }
        Self {
            state: Arc::new(Mutex::new(MockState {
                committed,
                status,
                unbegun_epoch: None,
                epoch_ends: BTreeMap::new(),
                fail_sync_with: None,
                sync_calls: 0,
            })),
        }
    }

    fn new_post_recovery(recovered_head: Seq, next_epoch: u32) -> Self {
        let mut epoch_ends = BTreeMap::new();
        if recovered_head != Seq::NONE {
            epoch_ends.insert(recovered_head.epoch(), recovered_head.place());
        } else {
            epoch_ends.insert(1, 0);
        }
        Self {
            state: Arc::new(Mutex::new(MockState {
                committed: recovered_head,
                status: BTreeMap::new(),
                unbegun_epoch: Some(next_epoch),
                epoch_ends,
                fail_sync_with: None,
                sync_calls: 0,
            })),
        }
    }

    fn commit(&self, seq: Seq) {
        let mut st = self.state.lock().unwrap();
        if seq > st.committed {
            st.committed = seq;
        }
        st.status.entry(seq).or_insert(Durability::NotYet);
    }

    fn mark_lost(&self, seq: Seq) {
        let mut st = self.state.lock().unwrap();
        st.status.insert(seq, Durability::Lost);
    }

    fn set_fail_sync(&self, msg: &str) {
        self.state.lock().unwrap().fail_sync_with = Some(msg.to_owned());
    }

    fn sync_calls(&self) -> usize {
        self.state.lock().unwrap().sync_calls
    }
}

impl DurabilityBackend for MockBackend {
    fn committed(&self) -> Result<Seq, HardwoodError> {
        Ok(self.state.lock().unwrap().committed)
    }

    fn durable(&self, seq: Seq) -> Result<Durability, HardwoodError> {
        if seq == Seq::NONE {
            return Ok(Durability::Durable);
        }
        let st = self.state.lock().unwrap();
        if st.unbegun_epoch.is_some() {
            return Ok(Durability::NotYet);
        }
        if let Some(&end_place) = st.epoch_ends.get(&seq.epoch()) {
            return Ok(if seq.place() <= end_place { Durability::Durable } else { Durability::Lost });
        }
        if let Some(&d) = st.status.get(&seq) {
            return Ok(d);
        }
        Ok(Durability::NotYet)
    }

    fn wait_durable(&self, target: Seq) -> Result<Durability, HardwoodError> {
        // Yield before acquiring the mock lock so concurrent submitters interleave mid-fsync.
        thread::yield_now();
        let mut st = self.state.lock().unwrap();
        st.sync_calls += 1;
        if let Some(msg) = st.fail_sync_with.clone() {
            return Err(HardwoodError::Poisoned(msg));
        }
        if let Some(next_ep) = st.unbegun_epoch.take() {
            let seal = Seq::new(next_ep, 1);
            st.committed = seal;
            st.status.insert(seal, Durability::Durable);
        }
        let head = st.committed;
        if let Some(&end_place) = st.epoch_ends.get(&target.epoch()) {
            return Ok(if target.place() <= end_place { Durability::Durable } else { Durability::Lost });
        }
        // Model hardwood#370 faithfully: syncing an earlier-epoch sequence directly when a newer
        // epoch has begun unsynced does NOT sync the epoch boundary and leaves it NotYet.
        if target.epoch() < head.epoch() {
            return Ok(Durability::NotYet);
        }
        let cover = target.max(head);
        for (&s, d) in st.status.iter_mut() {
            if *d == Durability::NotYet && s <= cover {
                *d = Durability::Durable;
            }
        }
        Ok(st.status.get(&target).copied().unwrap_or(Durability::NotYet))
    }
}

fn enqueue_wait(worker: &DurabilityWorker, seq: Seq) -> DurabilityWaitHandle {
    let (handle, cb) = DurabilityWaitHandle::pair();
    match worker.try_enqueue(seq, cb) {
        Ok(()) => handle,
        Err((cb, err)) => {
            cb(Err(err));
            handle
        }
    }
}

/// Model 2a: Concurrent waiters coalesce into <= 2 syncs and receive valid epoch-scoped watermarks.
#[test]
fn concurrent_waiters_coalesce_within_two_syncs_and_monotonic_watermarks() {
    explore(|| {
        let s1 = Seq::new(1, 1);
        let s2 = Seq::new(1, 2);
        let s3 = Seq::new(1, 3);
        let backend = MockBackend::new(s2, &[(s1, Durability::NotYet), (s2, Durability::NotYet)]);
        let sync_count = Arc::new(AtomicU64::new(0));
        let b_open = backend.clone();
        let worker = Arc::new(Mutex::new(
            DurabilityWorker::spawn_with_backend(move || Ok(b_open), Arc::clone(&sync_count)).unwrap(),
        ));

        let t1 = {
            let worker = Arc::clone(&worker);
            thread::spawn(move || {
                let h = {
                    let w = worker.lock().unwrap();
                    enqueue_wait(&w, s1)
                };
                h.wait().unwrap()
            })
        };

        let t2 = {
            let worker = Arc::clone(&worker);
            let backend = backend.clone();
            thread::spawn(move || {
                backend.commit(s3);
                let h = {
                    let w = worker.lock().unwrap();
                    enqueue_wait(&w, s3)
                };
                h.wait().unwrap()
            })
        };

        let r1 = t1.join().unwrap();
        let r2 = t2.join().unwrap();

        match r1 {
            WaitDurableOutcome::Durable { durable_seq } => {
                assert_eq!(durable_seq.epoch(), s1.epoch());
                assert!(durable_seq >= s1);
            }
            other => panic!("expected Durable for s1, got {other:?}"),
        }
        match r2 {
            WaitDurableOutcome::Durable { durable_seq } => {
                assert_eq!(durable_seq.epoch(), s3.epoch());
                assert!(durable_seq >= s3);
            }
            other => panic!("expected Durable for s3, got {other:?}"),
        }
        assert!(sync_count.load(Ordering::Acquire) <= 2, "must coalesce into <= 2 syncs");
        assert_eq!(sync_count.load(Ordering::Acquire) as usize, backend.sync_calls());
        worker.lock().unwrap().shutdown();
    });
}

/// Model 2b: Cross-epoch watermarks never cross epochs, Lost settles as Lost, and future `seq > head`
/// settles as `DurabilityNotYet` without breaking valid waiters.
#[test]
fn cross_epoch_lost_and_uncommitted_future_seq_isolation() {
    explore(|| {
        let e1_lost = Seq::new(1, 1);
        let e1_kept = Seq::new(1, 2);
        let e2_tip = Seq::new(2, 1);
        let e2_future = Seq::new(2, 99);

        assert_eq!(durable_watermark_for(e1_kept, Some(e2_tip)), e1_kept);
        assert_eq!(durable_watermark_for(Seq::NONE, Some(e2_tip)), Seq::NONE);

        let backend = MockBackend::new(
            e2_tip,
            &[(e1_lost, Durability::Lost), (e1_kept, Durability::NotYet), (e2_tip, Durability::NotYet)],
        );
        let sync_count = Arc::new(AtomicU64::new(0));
        let b_open = backend.clone();
        let mut worker = DurabilityWorker::spawn_with_backend(move || Ok(b_open), Arc::clone(&sync_count)).unwrap();

        let h_lost = enqueue_wait(&worker, e1_lost);
        let h_kept = enqueue_wait(&worker, e1_kept);
        let h_tip = enqueue_wait(&worker, e2_tip);
        let h_future = enqueue_wait(&worker, e2_future);

        assert_eq!(h_lost.wait().unwrap(), WaitDurableOutcome::Lost);
        assert_eq!(h_kept.wait().unwrap(), WaitDurableOutcome::Durable { durable_seq: e1_kept });
        assert_eq!(h_tip.wait().unwrap(), WaitDurableOutcome::Durable { durable_seq: e2_tip });
        assert!(matches!(h_future.wait(), Err(HardwoodError::DurabilityNotYet { seq }) if seq == e2_future));

        worker.shutdown();
    });
}

/// Model 2c: Sync refusal preserves already-`Durable`/`Lost` waiters and NEVER reports refusal as `Lost`.
#[test]
fn sync_refusal_preserves_durable_and_lost_and_never_reports_refusal_as_lost() {
    explore(|| {
        let s_dur = Seq::new(1, 1);
        let s_lost = Seq::new(1, 2);
        let s_unsynced = Seq::new(1, 3);
        let backend = MockBackend::new(
            s_unsynced,
            &[(s_dur, Durability::Durable), (s_lost, Durability::Lost), (s_unsynced, Durability::NotYet)],
        );
        backend.set_fail_sync("injected disk fault");
        let sync_count = Arc::new(AtomicU64::new(0));
        let b_open = backend.clone();
        let mut worker = DurabilityWorker::spawn_with_backend(move || Ok(b_open), sync_count).unwrap();

        let h_dur = enqueue_wait(&worker, s_dur);
        let h_lost = enqueue_wait(&worker, s_lost);
        let h_err = enqueue_wait(&worker, s_unsynced);

        assert_eq!(h_dur.wait().unwrap(), WaitDurableOutcome::Durable { durable_seq: s_dur });
        assert_eq!(h_lost.wait().unwrap(), WaitDurableOutcome::Lost);
        assert!(matches!(h_err.wait(), Err(HardwoodError::Poisoned(_))));

        // Mark lost after refusal and ensure subsequent Lost still settles without syncing.
        backend.mark_lost(s_unsynced);
        let h_now_lost = enqueue_wait(&worker, s_unsynced);
        assert_eq!(h_now_lost.wait().unwrap(), WaitDurableOutcome::Lost);

        worker.shutdown();
    });
}

/// Model 2d: Concurrent `try_enqueue` racing with `shutdown()` settles every waiter cleanly (zero leaks/hangs).
#[test]
fn concurrent_enqueue_and_shutdown_settles_every_waiter() {
    explore(|| {
        let s1 = Seq::new(1, 1);
        let s2 = Seq::new(1, 2);
        let backend = MockBackend::new(s2, &[(s1, Durability::NotYet), (s2, Durability::NotYet)]);
        let sync_count = Arc::new(AtomicU64::new(0));
        let b_open = backend.clone();
        let worker = Arc::new(elmdb_storage::locks::sync::RwLock::new(
            DurabilityWorker::spawn_with_backend(move || Ok(b_open), sync_count).unwrap(),
        ));

        let t1 = {
            let worker = Arc::clone(&worker);
            thread::spawn(move || {
                let h = {
                    let guard = worker.read().unwrap();
                    enqueue_wait(&guard, s1)
                };
                h.wait()
            })
        };
        let t2 = {
            let worker = Arc::clone(&worker);
            thread::spawn(move || {
                let h = {
                    let guard = worker.read().unwrap();
                    enqueue_wait(&guard, s2)
                };
                h.wait()
            })
        };

        worker.write().unwrap().shutdown();

        for (asked, res) in [(s1, t1.join().unwrap()), (s2, t2.join().unwrap())] {
            match res {
                Ok(WaitDurableOutcome::Durable { durable_seq }) => {
                    assert_eq!(durable_seq.epoch(), asked.epoch());
                    assert!(durable_seq >= asked);
                }
                Err(HardwoodError::Closed) => {}
                other => panic!("unexpected outcome during shutdown race for {asked:?}: {other:?}"),
            }
        }
    });
}

/// Model 2g: a close that gives up on a worker in the middle of a sync answers every waiter, and only the worker's
/// answer can be `Durable`.
#[test]
fn a_close_that_gives_up_settles_every_waiter() {
    explore(|| {
        let (first, second) = (Seq::new(1, 1), Seq::new(1, 2));
        let backend = MockBackend::new(second, &[(first, Durability::NotYet), (second, Durability::NotYet)]);
        let sync_count = Arc::new(AtomicU64::new(0));
        let mut worker = DurabilityWorker::spawn_with_backend(move || Ok(backend), sync_count).unwrap();
        let handles = [(first, enqueue_wait(&worker, first)), (second, enqueue_wait(&worker, second))];
        let ending = worker.begin_end();
        worker.give_up().fail_closed();
        for (seq, handle) in handles {
            match handle.wait() {
                Ok(WaitDurableOutcome::Durable { durable_seq }) => assert!(durable_seq >= seq),
                Err(HardwoodError::Closed) => {}
                other => panic!("{seq:?} settled as {other:?}"),
            }
        }
        ending.finish();
    });
}

/// Model 2e: Open failure, callback panic isolation, and `WorkerExitGuard` unwind drain all settle cleanly.
#[test]
fn open_failure_and_panic_isolation_settle_all_waiters() {
    explore(|| {
        // 1. Open failure: waiter settles with the open error (Corrupted), NOT Closed!
        let sync_count = Arc::new(AtomicU64::new(0));
        let mut fail_worker = DurabilityWorker::spawn_with_backend::<MockBackend, _>(
            || Err(HardwoodError::Corrupted("corrupt open".to_owned())),
            sync_count,
        )
        .unwrap();
        let h = enqueue_wait(&fail_worker, Seq::new(1, 1));
        assert!(matches!(h.wait(), Err(HardwoodError::Corrupted(_))));
        fail_worker.shutdown();

        // 2. Callback panic inside `settle_waiter` unwinds OUT of the callback and is caught by
        //    `settle_waiter`'s `catch_unwind` without terminating the worker or wedging siblings.
        let s1 = Seq::new(1, 1);
        let s2 = Seq::new(1, 2);
        let backend = MockBackend::new(s2, &[(s1, Durability::NotYet), (s2, Durability::NotYet)]);
        let b_open = backend.clone();
        let worker = DurabilityWorker::spawn_with_backend(move || Ok(b_open), Arc::new(AtomicU64::new(0))).unwrap();
        let _ = worker.try_enqueue(
            s1,
            Box::new(|_| {
                let _suppress = suppress_expected_panic_hook("deliberate cb panic");
                panic!("deliberate cb panic");
            }),
        );
        let h2 = enqueue_wait(&worker, s2);
        assert_eq!(h2.wait().unwrap(), WaitDurableOutcome::Durable { durable_seq: s2 });
        // Drop without calling `shutdown()` explicitly so `DurabilityWorker::drop` is exercised.
        drop(worker);

        // 2b. Dropping a `WaitSender` without settling wakes its `DurabilityWaitHandle` with `DurabilityUnknown`.
        let (h_dropped, cb_dropped) = DurabilityWaitHandle::pair();
        drop(cb_dropped);
        assert!(matches!(h_dropped.wait(), Err(HardwoodError::DurabilityUnknown(_))));

        // 3. `WorkerExitGuard` unwind directly drains queued waiters with `DurabilityUnknown` and marks `closed`.
        let shared = Arc::new(super::WorkerShared {
            state: Mutex::new(super::WorkerState {
                waiters: Vec::new(),
                in_flight: Vec::new(),
                closing: false,
                closed: false,
                terminal_error: None,
            }),
            cv: elmdb_storage::locks::sync::Condvar::new(),
            sync_count: Arc::new(AtomicU64::new(0)),
        });
        let (h_unwound, cb_unwound) = DurabilityWaitHandle::pair();
        shared.state.lock().unwrap().waiters.push(super::Waiter::new(s1, cb_unwound));
        let _ = catch_expected_panic("simulated worker unwind", || {
            let _guard = super::WorkerExitGuard { shared: Arc::clone(&shared), clean: false };
            panic!("simulated worker unwind");
        });
        assert!(matches!(h_unwound.wait(), Err(HardwoodError::DurabilityUnknown(_))));
        assert!(shared.state.lock().unwrap().closed);
    });
}

/// Model 2f (H2): Post-recovery unbegun epoch seals on first waitDurable so wiped pre-crash
/// commits (`seq > recovered_head`) settle to `Lost`, durable pre-crash commits settle to `Durable`,
/// and genuinely future uncommitted sequences settle to `DurabilityNotYet`.
#[test]
fn post_recovery_unbegun_epoch_settles_lost_and_durable_waiters_before_first_write() {
    explore(|| {
        let kept = Seq::new(1, 3);
        let wiped = Seq::new(1, 5);
        let future = Seq::new(99, 1);
        let backend = MockBackend::new_post_recovery(kept, 2);
        let sync_count = Arc::new(AtomicU64::new(0));
        let b_open = backend.clone();
        let worker = Arc::new(Mutex::new(
            DurabilityWorker::spawn_with_backend(move || Ok(b_open), Arc::clone(&sync_count)).unwrap(),
        ));

        let t_wiped = {
            let worker = Arc::clone(&worker);
            thread::spawn(move || {
                let h = enqueue_wait(&worker.lock().unwrap(), wiped);
                h.wait().unwrap()
            })
        };
        let t_kept = {
            let worker = Arc::clone(&worker);
            thread::spawn(move || {
                let h = enqueue_wait(&worker.lock().unwrap(), kept);
                h.wait().unwrap()
            })
        };
        let t_future = {
            let worker = Arc::clone(&worker);
            thread::spawn(move || {
                let h = enqueue_wait(&worker.lock().unwrap(), future);
                h.wait()
            })
        };

        assert_eq!(t_wiped.join().unwrap(), WaitDurableOutcome::Lost);
        assert_eq!(t_kept.join().unwrap(), WaitDurableOutcome::Durable { durable_seq: kept });
        assert!(matches!(t_future.join().unwrap(), Err(HardwoodError::DurabilityNotYet { seq }) if seq == future));
        worker.lock().unwrap().shutdown();
    });
}
