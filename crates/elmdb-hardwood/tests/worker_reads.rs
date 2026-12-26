//! What is read away from the owner thread leaves the owner free to write, and is over before anything that would pull
//! the database out from under it: a replacement or a close.

#[path = "support/handles.rs"]
mod handles;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Barrier};
use std::thread::JoinHandle;
use std::time::Duration;

use elmdb_hardwood::HardwoodKvStore;
use elmdb_storage::{DbFlags, KvMut, KvRead, KvStore, KvWrite, StorageError, SubDbHandle};
use handles::open_handles;

/// Long enough that only something held up reaches it.
const HELD_UP: Duration = Duration::from_secs(5);

fn put(store: &HardwoodKvStore, key: &[u8], value: &[u8]) -> SubDbHandle {
    let mut tx = store.begin_write().expect("begin write");
    let items = tx.open_subdb("items", DbFlags::DEFAULT).expect("open items");
    tx.put(items, key, value).expect("put");
    tx.commit().expect("commit");
    items
}

/// What a read of `items["k"]` found at its beginning and after it was let go, and whether it was let go at all.
type Found = (Vec<u8>, Vec<u8>, bool);

/// A read on a worker thread that stays open until it is let go.
struct OpenRead {
    let_go: Sender<()>,
    began: Receiver<()>,
    thread: JoinHandle<Result<Found, StorageError>>,
}

fn read_on_a_worker(store: &HardwoodKvStore, items: SubDbHandle) -> OpenRead {
    let (let_go, wait) = channel();
    let (say_began, began) = channel();
    let store = store.clone();
    let thread = std::thread::spawn(move || {
        store.with_read(|snap| {
            let first = snap.get(items, b"k")?.expect("k").into_owned();
            say_began.send(()).expect("the test is listening");
            // Never forever: if the owner is held up by this very read, it ends and the test says so.
            let released = wait.recv_timeout(HELD_UP).is_ok();
            let second = snap.get(items, b"k")?.expect("k").into_owned();
            Ok((first, second, released))
        })
    });
    began.recv().expect("the read began");
    OpenRead { let_go, began, thread }
}

#[test]
fn a_write_commits_while_a_worker_is_still_reading() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = HardwoodKvStore::open(dir.path(), false).expect("open");
    let items = put(&store, b"k", b"before");

    let read = read_on_a_worker(&store, items);
    put(&store, b"k", b"after");
    let _ = read.let_go.send(());

    let (first, second, released) = read.thread.join().expect("worker").expect("read");
    assert!(released, "the write waited for the worker's read to end");
    assert_eq!((first.as_slice(), second.as_slice()), (b"before".as_slice(), b"before".as_slice()));
    let now = store.with_read(|snap| Ok::<_, StorageError>(snap.get(items, b"k")?.expect("k").into_owned()));
    assert_eq!(now.expect("owner read"), b"after");
    drop(read.began);
    store.close();
}

#[test]
fn writes_commit_while_a_backup_is_being_written() {
    const ROWS: u32 = 4_000;
    let dir = tempfile::tempdir().expect("tempdir");
    let store = HardwoodKvStore::open(dir.path().join("db"), false).expect("open");
    {
        let mut tx = store.begin_write().expect("begin write");
        let items = tx.open_subdb("items", DbFlags::DEFAULT).expect("open items");
        for n in 0..ROWS {
            tx.put(items, &n.to_be_bytes(), &[7u8; 3000]).expect("put");
        }
        tx.commit().expect("commit");
    }

    let target = dir.path().join("backup");
    let done = Arc::new(AtomicBool::new(false));
    let backup = {
        let (store, target, done) = (store.clone(), target.clone(), Arc::clone(&done));
        std::thread::spawn(move || {
            let receipt = store.backup_to(&target);
            done.store(true, Ordering::Release);
            receipt
        })
    };
    while !target.join("data").exists() {
        assert!(!done.load(Ordering::Acquire), "the backup ended before it was seen to begin");
        std::thread::yield_now();
    }
    let mut during = 0;
    while !done.load(Ordering::Acquire) {
        put(&store, b"during", b"x");
        if !done.load(Ordering::Acquire) {
            during += 1;
        }
    }
    let receipt = backup.join().expect("backup thread").expect("backup");
    assert!(receipt.row_count >= u64::from(ROWS));
    assert!(during > 0, "no write was committed until the backup had ended");
    store.close();
}

#[test]
fn a_replacement_waits_for_the_reads_in_progress() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = HardwoodKvStore::open(dir.path(), false).expect("open");
    let items = put(&store, b"k", b"before");

    let read = read_on_a_worker(&store, items);
    let replaced = Arc::new(AtomicBool::new(false));
    let reset = {
        let (store, replaced) = (store.clone(), Arc::clone(&replaced));
        std::thread::spawn(move || {
            let receipt = store.reset();
            replaced.store(true, Ordering::Release);
            receipt
        })
    };
    std::thread::sleep(Duration::from_millis(100));
    assert!(!replaced.load(Ordering::Acquire), "the handles of a read in progress were retired under it");
    read.let_go.send(()).expect("the read is still open");

    // Its handle still resolves: a replacement would have made this `InvalidSubDb`.
    let (_, second, _) = read.thread.join().expect("worker").expect("read");
    assert_eq!(second, b"before");
    reset.join().expect("reset thread").expect("reset");
    let after = std::thread::scope(|scope| {
        scope.spawn(|| store.with_read(|snap| snap.get(items, b"k").map(|v| v.is_some()))).join().expect("worker")
    });
    assert!(matches!(after, Err(StorageError::InvalidSubDb { .. })), "{after:?}");
    store.close();
}

#[test]
fn close_ends_with_no_thread_holding_the_database() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = HardwoodKvStore::open(dir.path(), false).expect("open");
    let items = put(&store, b"k", b"v");

    let read = read_on_a_worker(&store, items);
    let closed = Arc::new(AtomicBool::new(false));
    let close = {
        let (store, closed) = (store.clone(), Arc::clone(&closed));
        std::thread::spawn(move || {
            store.close();
            closed.store(true, Ordering::Release);
        })
    };
    std::thread::sleep(Duration::from_millis(100));
    assert!(!closed.load(Ordering::Acquire), "close returned while a worker was reading");
    assert!(open_handles(dir.path()) > 0);
    read.let_go.send(()).expect("the read is still open");
    assert_eq!(read.thread.join().expect("worker").expect("read").1, b"v");
    close.join().expect("close thread");

    assert_eq!(open_handles(dir.path()), 0, "a thread still has the database open");
    let refused = std::thread::scope(|scope| {
        scope.spawn(|| store.with_read(|snap| snap.get(items, b"k").map(|v| v.is_some()))).join().expect("worker")
    });
    assert!(matches!(refused, Err(StorageError::Closed)), "{refused:?}");
    assert!(store.backup_to(dir.path().join("late")).is_err());
    assert!(!dir.path().join("late").exists());
}

#[test]
fn any_number_of_workers_read_through_a_bounded_number_of_handles() {
    const WORKERS: usize = 16;
    let dir = tempfile::tempdir().expect("tempdir");
    let store = HardwoodKvStore::open(dir.path(), false).expect("open");
    let items = put(&store, b"k", b"v");

    let start = Barrier::new(WORKERS);
    let (now, most) = (AtomicUsize::new(0), AtomicUsize::new(0));
    std::thread::scope(|scope| {
        for _ in 0..WORKERS {
            scope.spawn(|| {
                start.wait();
                for _ in 0..5 {
                    let value = store.with_read(|snap| {
                        most.fetch_max(now.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                        std::thread::sleep(Duration::from_millis(1));
                        let value = snap.get(items, b"k")?.expect("k").into_owned();
                        now.fetch_sub(1, Ordering::SeqCst);
                        Ok::<_, StorageError>(value)
                    });
                    assert_eq!(value.expect("read"), b"v");
                }
            });
        }
    });
    let most = most.load(Ordering::SeqCst);
    assert!((2..=4).contains(&most), "{most} snapshots were open at once");
    // The actor's own handle and one for each reader thread.
    let handles = open_handles(dir.path());
    assert!((2..=5).contains(&handles), "{handles} handles are open");
    store.close();
}

#[test]
fn reads_of_a_read_only_database_hold_up_neither_the_owner_nor_each_other() {
    let dir = tempfile::tempdir().expect("tempdir");
    let writer = HardwoodKvStore::open(dir.path(), false).expect("open");
    put(&writer, b"k", b"old");
    let store = HardwoodKvStore::open(dir.path(), true).expect("open read-only");
    let items =
        store.begin_read().expect("read").open_subdb_ro("items", DbFlags::DEFAULT).expect("items").expect("there");
    let value = |store: &HardwoodKvStore| {
        store.with_read(|snap| Ok::<_, StorageError>(snap.get(items, b"k")?.expect("k").into_owned())).expect("read")
    };

    let reads = [read_on_a_worker(&store, items), read_on_a_worker(&store, items)];
    put(&writer, b"k", b"new");
    let head = store.committed().expect("the newest commit, whoever is reading");
    assert_eq!(head, writer.committed().expect("head"));
    // Whoever has asked for the newest commit is not shown anything older on another thread.
    std::thread::scope(|scope| scope.spawn(|| assert_eq!(value(&store), b"new")).join().expect("join"));
    assert_eq!(value(&store), b"new");
    let copy = tempfile::tempdir().expect("tempdir");
    store.backup_to(copy.path().join("backup")).expect("back up");

    for OpenRead { let_go, began: _, thread } in reads {
        let_go.send(()).expect("still reading");
        assert_eq!(thread.join().expect("join").expect("read"), (b"old".to_vec(), b"old".to_vec(), true));
    }
    store.close();
    writer.close();
}

#[test]
fn a_read_only_database_never_goes_back_in_time_from_one_thread_to_another() {
    let dir = tempfile::tempdir().expect("tempdir");
    let writer = HardwoodKvStore::open(dir.path(), false).expect("open");
    put(&writer, b"k", b"0");
    let store = HardwoodKvStore::open(dir.path(), true).expect("open read-only");
    let items =
        store.begin_read().expect("read").open_subdb_ro("items", DbFlags::DEFAULT).expect("items").expect("there");
    let at = || store.with_read(|snap| Ok::<_, StorageError>(snap.txnid())).expect("read");
    let on_a_worker = || std::thread::scope(|scope| scope.spawn(at).join().expect("join"));

    let mut newest = at();
    for round in 0..8u8 {
        put(&writer, b"k", &[round]);
        // One more thread serves each read that begins while those before it are open, and opens the newest snapshot.
        let open: Vec<_> = (0..round % 4).map(|_| read_on_a_worker(&store, items)).collect();
        for read in [on_a_worker(), at(), on_a_worker(), at()] {
            assert!(read >= newest, "{read} after {newest}");
            newest = read;
        }
        for OpenRead { let_go, began: _, thread } in open {
            let_go.send(()).expect("still reading");
            thread.join().expect("join").expect("read");
        }
    }
    store.close();
    writer.close();
}
