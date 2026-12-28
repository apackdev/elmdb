//! What the first durability wait of an open database does while another process writes.
//!
//! Another handle of the database stands in for the other process: to hardwood each is a writer of its own.

use std::path::Path;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::thread::JoinHandle;
use std::time::Duration;

use elmdb_hardwood::{HardwoodError, HardwoodKvStore, WaitDurableOutcome, u64_to_seq};
use elmdb_storage::{DbFlags, KvMut, KvStore, KvWrite};

/// Long enough for whatever nothing holds up
const LONG: Duration = Duration::from_secs(20);

type Answer = Result<WaitDurableOutcome, HardwoodError>;

fn open(dir: &Path) -> HardwoodKvStore {
    HardwoodKvStore::open(dir, false).unwrap()
}

fn begin_write(store: &HardwoodKvStore) -> impl KvWrite {
    write_in(store.begin_write().unwrap())
}

fn write_in(mut tx: impl KvWrite) -> impl KvWrite {
    let db = tx.open_subdb("a", DbFlags::DEFAULT).unwrap();
    tx.put(db, b"key", b"value").unwrap();
    tx
}

fn commit(store: &HardwoodKvStore) -> u64 {
    begin_write(store).commit().unwrap().txnid
}

fn wait(store: &HardwoodKvStore, seq: u64) -> Receiver<Answer> {
    let (tx, rx) = channel();
    store.wait_durable_async(u64_to_seq(seq), Box::new(move |answer| tx.send(answer).unwrap()));
    rx
}

/// A write of another process, which goes on until this is dropped
struct Elsewhere {
    end: Option<Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl Elsewhere {
    fn writes(dir: &Path) -> Self {
        let dir = dir.to_owned();
        let (end, ends) = channel::<()>();
        let (tx, begun) = channel();
        let thread = std::thread::spawn(move || {
            let store = open(&dir);
            let write = begin_write(&store);
            tx.send(()).unwrap();
            let _ = ends.recv();
            write.abort();
        });
        begun.recv().unwrap();
        Self { end: Some(end), thread: Some(thread) }
    }
}

impl Drop for Elsewhere {
    fn drop(&mut self) {
        drop(self.end.take());
        self.thread.take().unwrap().join().unwrap();
    }
}

fn is_durable_from(answer: Result<Answer, RecvTimeoutError>, seq: u64) -> bool {
    matches!(answer, Ok(Ok(WaitDurableOutcome::Durable { durable_seq })) if durable_seq >= u64_to_seq(seq))
}

#[test]
fn a_wait_for_commits_of_its_own_waits_for_no_write_elsewhere() {
    type Before = fn(&HardwoodKvStore);
    let befores: [(&str, Before); 4] = [
        ("nothing", |_| {}),
        ("a write it gave up", |store| begin_write(store).abort()),
        ("commits of its own", |store| {
            commit(store);
            commit(store);
        }),
        ("a commit elsewhere, and a sync", |store| {
            commit(&open(store.dir()));
            store.sync().unwrap();
        }),
    ];
    for (later_session, lazy) in [(false, false), (false, true), (true, false), (true, true)] {
        for (what, before) in befores {
            let dir = tempfile::tempdir().unwrap();
            if later_session {
                let store = open(dir.path());
                commit(&store);
                store.close();
            }
            let store = open(dir.path());
            before(&store);
            let case = format!("later session: {later_session}, lazy: {lazy}, after {what}");
            // The second wait is the worker's, whose handle was open before the commit.
            for nth in ["first", "second"] {
                let unit = if lazy { store.begin_lazy_write() } else { store.begin_write() };
                let seq = write_in(unit.unwrap()).commit().unwrap().txnid;
                let _write = Elsewhere::writes(dir.path());
                let answer = wait(&store, seq).recv_timeout(LONG);
                assert!(is_durable_from(answer, seq), "{case}: the {nth} wait");
            }
        }
    }
}

/// A sync may need the writer lock for these, and only the worker may wait for that.
#[test]
fn a_wait_that_may_need_the_writer_lock_leaves_the_database_free() {
    // Each opens the database in the other process first, and here after or before what that writes. It answers with
    // both, since the other one syncs what it wrote as it closes, and with the commit to wait for.
    type Before = fn(&Path, HardwoodKvStore) -> (HardwoodKvStore, HardwoodKvStore, u64);
    let befores: [(&str, Before); 3] = [
        ("a commit elsewhere", |dir, other| {
            commit(&other);
            let store = open(dir);
            let seq = commit(&store);
            (store, other, seq)
        }),
        ("a write given up elsewhere, which began the epoch", |dir, other| {
            begin_write(&other).abort();
            let store = open(dir);
            let seq = commit(&store);
            (store, other, seq)
        }),
        ("more commits elsewhere than a file of the journal holds", |dir, other| {
            let store = open(dir);
            let seq = commit(&store);
            for key in 0..20 {
                let mut tx = other.begin_write().unwrap();
                let db = tx.open_subdb("big", DbFlags::DEFAULT).unwrap();
                tx.put(db, &[key], &vec![key; 1 << 20]).unwrap();
                tx.commit().unwrap();
            }
            (store, other, seq)
        }),
    ];
    for (what, before) in befores {
        let dir = tempfile::tempdir().unwrap();
        commit(&open(dir.path()));
        let (store, _other, seq) = before(dir.path(), open(dir.path()));
        let write = Elsewhere::writes(dir.path());
        let answer = wait(&store, seq);
        let (tx, began) = channel();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                // Longer than the worker takes to start
                for _ in 0..25 {
                    store.begin_lazy_write().unwrap().abort();
                    tx.send(()).unwrap();
                    std::thread::sleep(Duration::from_millis(20));
                }
            });
            let transactions = (0..25).take_while(|_| began.recv_timeout(LONG).is_ok()).count();
            let early = answer.try_recv();
            // Before anything fails, or the thread above would never end.
            drop(write);
            assert_eq!(transactions, 25, "after {what}");
            assert!(early.is_err(), "after {what}: {early:?}");
        });
        assert!(is_durable_from(answer.recv_timeout(LONG), seq), "after {what}");
    }
}
