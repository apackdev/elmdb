use super::*;

#[test]
fn close_waiter_cannot_retire_an_admitted_writers_hooks() {
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), &["A"]);
    db.register_host_before_commit(
        TypeMask::all(),
        Arc::new(|_| Err(Error::new(ErrorCode::HookAborted, "reject staged row"))),
    )
    .unwrap();
    std::thread::scope(|scope| {
        let (staged, ready) = std::sync::mpsc::channel();
        let (resume, release) = std::sync::mpsc::channel();
        let writer = &db;
        let writing = scope.spawn(move || {
            writer.transact_scoped(TransactOptions::default(), || {
                insert(writer, "A", "staged");
                staged.send(()).unwrap();
                release.recv_timeout(Duration::from_secs(10)).unwrap();
                Ok(())
            })
        });
        ready.recv_timeout(Duration::from_secs(10)).unwrap();
        let closer = scope.spawn(|| db.close_within(None));
        let start = std::time::Instant::now();
        while !db.lifecycle.closed.load(Ordering::SeqCst) {
            assert!(!closer.is_finished(), "close returned before taking ownership");
            assert!(start.elapsed() < Duration::from_secs(5), "closer failed to start");
            std::thread::yield_now();
        }
        assert_eq!(db.close_within(Some(Duration::ZERO)).unwrap_err().code, ErrorCode::DurabilityFailed);
        resume.send(()).unwrap();
        assert_eq!(writing.join().unwrap().unwrap_err().code, ErrorCode::HookAborted);
        closer.join().unwrap().unwrap();
    });
    let reopened = Database::open(dir.path(), OpenOptions::default()).unwrap();
    assert!(reopened.get_row_resolved("staged").unwrap().is_none());
}

#[test]
fn crossed_writers_read_their_own_cursor_snapshots_without_actor_round_trips() {
    use std::sync::{Barrier, mpsc};
    use std::time::Duration;
    let (send_a, recv_a) = mpsc::channel();
    let (send_b, recv_b) = mpsc::channel();
    let barrier = Arc::new(Barrier::new(2));
    let (finished, completions) = mpsc::channel();
    for (send, receive) in [(send_a, recv_b), (send_b, recv_a)] {
        let barrier = Arc::clone(&barrier);
        let finished = finished.clone();
        std::thread::spawn(move || {
            let dir = tempfile::tempdir().unwrap();
            let own = Arc::new(open(dir.path(), &["A"]));
            send.send(Arc::clone(&own)).unwrap();
            let other: Arc<Database> = receive.recv().unwrap();
            other
                .transact_scoped(TransactOptions::default(), || {
                    insert(&other, "A", "other");
                    barrier.wait();
                    assert!(own.read_cursor("p")?.is_none());
                    Ok(())
                })
                .unwrap();
            barrier.wait();
            drop(other);
            own.close().unwrap();
            finished.send(()).unwrap();
        });
    }
    for _ in 0..2 {
        completions.recv_timeout(Duration::from_secs(10)).unwrap();
    }
}

#[test]
fn read_only_replacement_probes_refresh_without_an_intervening_barrier() {
    let dir = tempfile::tempdir().unwrap();
    let writer = open(dir.path(), &["A"]);
    insert(&writer, "A", "old");
    writer.sync().unwrap();
    let reader = Database::open(dir.path(), OpenOptions { read_only: true, ..Default::default() }).unwrap();
    assert!(reader.get_row_resolved("old").unwrap().is_some());
    writer.clear().unwrap();
    let first = reader.replaced_elsewhere().unwrap().unwrap();
    writer.clear().unwrap();
    insert(&writer, "A", "current");
    assert!(!reader.adopt_replacement(first).unwrap());
    let current = reader.replaced_elsewhere().unwrap().unwrap();
    assert!(current > first);
    assert!(reader.adopt_replacement(current).unwrap());
    assert_eq!(reader.replaced_elsewhere().unwrap(), None);
    assert!(reader.get_row_resolved("old").unwrap().is_none());
    assert!(reader.get_row_resolved("current").unwrap().is_some());
}

#[test]
fn external_change_is_acknowledged_only_after_a_successful_refresh_of_that_head() {
    let dir = tempfile::tempdir().unwrap();
    let writer = open(dir.path(), &["A"]);
    let reader = Database::open(dir.path(), OpenOptions::default()).unwrap();
    insert(&writer, "A", "one");
    assert!(reader.store.poll_external_changes().unwrap().found_elsewhere);
    assert_eq!(reader.store.acknowledge_external_change(|| Err(ErrorCode::Io)), Err(ErrorCode::Io));
    assert!(reader.changed_elsewhere().unwrap());
    assert!(!reader.changed_elsewhere().unwrap());

    insert(&writer, "A", "overlap");
    assert!(reader.store.poll_external_changes().unwrap().found_elsewhere);
    assert!(
        !reader
            .store
            .acknowledge_external_change(|| {
                assert!(reader.changed_elsewhere()?);
                Ok::<(), Error>(())
            })
            .unwrap()
    );

    insert(&writer, "A", "two");
    assert!(reader.store.poll_external_changes().unwrap().found_elsewhere);
    assert!(
        reader
            .store
            .acknowledge_external_change(|| {
                insert(&writer, "A", "three");
                assert!(reader.store.poll_external_changes()?.found_elsewhere);
                Ok::<(), elmdb_hardwood::HardwoodError>(())
            })
            .unwrap()
    );
    assert!(reader.changed_elsewhere().unwrap());
    assert!(!reader.changed_elsewhere().unwrap());
}

#[test]
fn synchronous_poll_can_deliver_a_listener_that_reads_from_the_same_actor() {
    use std::sync::mpsc;
    use std::time::Duration;
    let timeout = Duration::from_secs(10);
    let dir = tempfile::tempdir().unwrap();
    let writer = open(dir.path(), &["A"]);
    let reader = Arc::new(Database::open(dir.path(), OpenOptions::default()).unwrap());
    let weak = Arc::downgrade(&reader);
    let (entered, started) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let resume = std::sync::Mutex::new(resume);
    let (read, result) = mpsc::channel();
    let visits = AtomicUsize::new(0);
    let id = reader
        .on_found_elsewhere(Arc::new(move |_| {
            let db = weak.upgrade().unwrap();
            if visits.fetch_add(1, Ordering::SeqCst) == 0 {
                // Hold the background pump so the caller must discover the second write.
                entered.send(db.close().unwrap_err().code).unwrap();
                resume.lock().unwrap().recv_timeout(timeout).unwrap();
            } else {
                read.send(db.get_row_resolved("second").unwrap().is_some()).unwrap();
            }
        }))
        .unwrap();
    insert(&writer, "A", "first");
    assert_eq!(started.recv_timeout(timeout).unwrap(), ErrorCode::InvalidArgument);
    insert(&writer, "A", "second");
    let polling = Arc::clone(&reader);
    let poll = std::thread::spawn(move || polling.changed_elsewhere());
    assert!(result.recv_timeout(timeout).unwrap());
    release.send(()).unwrap();
    assert!(poll.join().unwrap().unwrap());
    assert!(reader.off_found_elsewhere(id));
    reader.close().unwrap();
}

#[test]
fn durability_worker_cannot_close_the_handle_that_joins_it() {
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(open(dir.path(), &["A"]));
    insert(&db, "A", "ready");
    let seq = db.last_commit().unwrap();
    let (send, receive) = std::sync::mpsc::channel();
    let caller = Arc::clone(&db);
    // A foreign caller bypasses the synchronous owner fast path.
    std::thread::spawn(move || {
        let handle = Arc::clone(&caller);
        caller.wait_durable_async(
            seq,
            Box::new(move |outcome| {
                outcome.unwrap();
                send.send(handle.close().unwrap_err().code).unwrap();
            }),
        );
    })
    .join()
    .unwrap();
    assert_eq!(receive.recv_timeout(Duration::from_secs(10)).unwrap(), ErrorCode::InvalidArgument);
    assert!(db.get_row_resolved("ready").unwrap().is_some());
    db.close().unwrap();
}
