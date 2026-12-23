//! Hardwood takes the writer lock to say how many pages are free and whether a commit of an earlier epoch is durable.
//! Another process may keep that lock for as long as its write runs, and the thread that asks does not wait for it.
//! Nor does a thread ask for the lock while a write of its own holds it.

use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use elmdb_hardwood::{HardwoodError, HardwoodKvStore, HardwoodStore, WaitDurableOutcome};
use elmdb_storage::{DbFlags, KvMut, KvStore, KvWrite, StorageError};
use hardwood::{Durability, Seq};

/// How long the other write runs if nobody ends it, so a caller who waits for it fails and does not hang.
const WRITING: Duration = Duration::from_secs(6);
/// Well under `WRITING`, and generous for a busy machine.
const AT_ONCE: Duration = Duration::from_secs(3);

/// Another handle on another thread, as another process would be: it shares nothing with the store but the files.
struct WriteElsewhere {
    end: Sender<()>,
    thread: JoinHandle<()>,
}

impl WriteElsewhere {
    fn begin(dir: &Path) -> Self {
        let (end, ended) = channel();
        let (say_began, began) = channel();
        let dir: PathBuf = dir.to_owned();
        let thread = std::thread::spawn(move || {
            let store = HardwoodStore::open_existing(&dir).expect("open elsewhere");
            store
                .write(|tx| {
                    tx.put(b"items", b"elsewhere", b"1")?;
                    say_began.send(()).expect("the test is listening");
                    let _ = ended.recv_timeout(WRITING);
                    Ok::<_, HardwoodError>(())
                })
                .expect("write elsewhere");
            store.close();
        });
        began.recv().expect("it has the writer lock");
        Self { end, thread }
    }

    fn end(self) {
        let _ = self.end.send(());
        self.thread.join().expect("write elsewhere");
    }
}

/// A database whose newest commit is of an epoch before the one its next session will write in.
fn reopened(dir: &Path) -> (HardwoodKvStore, Seq) {
    let store = HardwoodKvStore::open(dir, false).expect("open");
    let mut tx = store.begin_write().expect("begin write");
    let items = tx.open_subdb("items", DbFlags::DEFAULT).expect("open items");
    tx.put(items, b"k", b"v").expect("put");
    tx.commit().expect("commit");
    let seq = store.committed().expect("committed");
    store.close();
    (HardwoodKvStore::open(dir, false).expect("reopen"), seq)
}

fn asked<T>(question: impl FnOnce() -> T) -> T {
    let started = Instant::now();
    let answer = question();
    assert!(started.elapsed() < AT_ONCE, "the caller waited {:?} for the other write", started.elapsed());
    answer
}

fn wait_durable(store: &HardwoodKvStore, seq: Seq) -> Receiver<Result<WaitDurableOutcome, HardwoodError>> {
    let (settle, settled) = channel();
    store.wait_durable_async(seq, Box::new(move |outcome| settle.send(outcome).expect("the test is listening")));
    settled
}

#[test]
fn a_write_elsewhere_holds_up_no_question_about_pages_or_durability() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, old) = reopened(dir.path());
    let write = WriteElsewhere::begin(dir.path());

    assert_eq!(asked(|| store.durable(old)).expect("durable"), Durability::NotYet);
    assert_eq!(asked(|| store.free_pages()).expect("free pages"), None);
    assert!(asked(|| store.has_unsynced_commits()).expect("unsynced"));
    let settled = asked(|| wait_durable(&store, old));
    // The caller before found the lock taken. One more pays nothing to find it still is.
    let started = Instant::now();
    for _ in 0..20 {
        assert_eq!(store.durable(old).expect("durable"), Durability::NotYet);
        assert_eq!(store.free_pages().expect("free pages"), None);
    }
    assert!(started.elapsed() < AT_ONCE);
    write.end();

    // The wait was never given up: it settles once the lock is free, and the questions are answered again.
    let outcome = settled.recv_timeout(Duration::from_secs(20)).expect("settled").expect("outcome");
    assert_eq!(outcome, WaitDurableOutcome::Durable { durable_seq: old });
    let until = Instant::now() + Duration::from_secs(20);
    while store.free_pages().expect("free pages").is_none()
        || store.durable(old).expect("durable") != Durability::Durable
    {
        assert!(Instant::now() < until, "the questions stayed unanswered");
        std::thread::sleep(Duration::from_millis(5));
    }
    store.close();
}

#[test]
fn an_answer_about_an_earlier_epoch_is_kept() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, old) = reopened(dir.path());
    assert_eq!(
        wait_durable(&store, old).recv_timeout(Duration::from_secs(20)).expect("settled").expect("outcome"),
        WaitDurableOutcome::Durable { durable_seq: old }
    );
    assert_eq!(store.durable(old).expect("durable"), Durability::Durable);
    let never = Seq::new(old.epoch(), old.place() + 100);
    assert_eq!(store.durable(never).expect("durable"), Durability::Lost);

    let write = WriteElsewhere::begin(dir.path());
    let started = Instant::now();
    assert_eq!(store.durable(old).expect("durable"), Durability::Durable);
    assert_eq!(store.durable(never).expect("durable"), Durability::Lost);
    let settled = wait_durable(&store, never).try_recv().expect("settled on the spot").expect("outcome");
    assert_eq!(settled, WaitDurableOutcome::Lost);
    assert!(started.elapsed() < Duration::from_millis(200), "{:?}", started.elapsed());
    write.end();
    store.close();
}

#[test]
fn closing_does_not_wait_for_a_question_that_a_write_elsewhere_holds_up() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (store, _) = reopened(dir.path());
    let write = WriteElsewhere::begin(dir.path());
    assert_eq!(asked(|| store.free_pages()).expect("free pages"), None);
    asked(|| store.close());
    write.end();
    let again = HardwoodKvStore::open(dir.path(), false).expect("open again");
    assert!(again.free_pages().expect("free pages").is_some());
    again.close();
}

#[test]
fn a_thread_never_waits_for_a_write_of_its_own_on_another_store() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (first, old) = reopened(dir.path());
    let second = HardwoodKvStore::open(dir.path(), false).expect("open a second store");
    let other_dir = tempfile::tempdir().expect("tempdir");
    let (other, _) = reopened(other_dir.path());
    let refused = |answer: Result<(), StorageError>| {
        let err = answer.expect_err("it would wait for this very thread");
        assert!(err.to_string().contains("open on this thread"), "{err}");
    };

    // A lazy transaction that only read so far is in nobody's way.
    let mut reading = second.begin_lazy_write().expect("begin lazy");
    let write = first.begin_write().expect("begin write");
    refused(reading.ensure_write_upgraded());
    drop(reading);
    refused(second.begin_write().map(drop));
    refused(second.reset().map(drop).map_err(StorageError::from));
    refused(second.reset_cursor_standalone("feed").map(drop).map_err(StorageError::from));
    refused(second.prune_unretained_feed_maint(Some(0)).map(drop).map_err(StorageError::from));
    other.begin_write().expect("another database has its own writer").abort();

    let settled = asked(|| wait_durable(&second, old));
    write.abort();
    let outcome = settled.recv_timeout(Duration::from_secs(20)).expect("settled").expect("outcome");
    assert_eq!(outcome, WaitDurableOutcome::Durable { durable_seq: old });

    // Once a lazy transaction writes it holds the writer like any other.
    let mut write = first.begin_lazy_write().expect("begin lazy");
    let begun = second.begin_write().expect("nothing holds the writer");
    refused(write.ensure_write_upgraded());
    begun.abort();
    write.ensure_write_upgraded().expect("upgrade");
    refused(second.begin_write().map(drop));
    drop(write);
    second.begin_write().expect("the writer was let go").abort();
    for store in [first, second, other] {
        store.close();
    }
}
