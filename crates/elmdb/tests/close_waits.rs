//! How long closing a database waits while another process writes to it.
//!
//! Another handle of the database stands in for the other process: to hardwood each is a writer of its own.

use std::path::Path;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::thread::JoinHandle;
use std::time::Duration;

use elmdb::protocol::Schema;
use elmdb::{CanonicalValue, Database, ErrorCode, OpenOptions, Result, TransactOptions, WireOp};
use elmdb_hardwood::{HardwoodError, WaitDurableOutcome};
use serde_json::json;

/// Long enough for whatever nothing holds up
const LONG: Duration = Duration::from_secs(20);
const BUDGET: Duration = Duration::from_secs(1);

type Answer = std::result::Result<WaitDurableOutcome, HardwoodError>;

fn open(dir: &Path) -> Arc<Database> {
    let db = Database::open(dir, OpenOptions::default()).unwrap();
    let schema = json!({ "types": { "Note": { "fields": { "body": { "type": "string" } } } } });
    db.set_schema(&serde_json::from_value::<Schema>(schema).unwrap()).unwrap();
    Arc::new(db)
}

fn put(db: &Database, body: &str) {
    let fields = vec![("body".to_owned(), CanonicalValue::String(body.into()))];
    db.execute_batch(&[WireOp::Create { type_name: "Note".into(), external_id: None, fields }]).unwrap();
}

/// Answers with the number of the commit.
fn add(db: &Database, body: &str) -> u64 {
    put(db, body);
    db.last_commit().unwrap()
}

fn wait(db: &Database, seq: u64) -> Receiver<Answer> {
    let (tx, rx) = channel();
    db.wait_durable_async(seq, Box::new(move |answer| tx.send(answer).unwrap()));
    rx
}

/// A write of another process, which goes on until this is dropped
struct Elsewhere {
    end: Option<Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl Elsewhere {
    fn writes(db: &Arc<Database>) -> Self {
        let db = Arc::clone(db);
        let (end, ends) = channel::<()>();
        let (tx, begun) = channel();
        let thread = std::thread::spawn(move || {
            db.transact_scoped(TransactOptions::default(), || {
                put(&db, "elsewhere");
                tx.send(()).unwrap();
                let _ = ends.recv();
                Ok(())
            })
            .unwrap();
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

fn close(db: &Arc<Database>, within: Option<Duration>) -> Receiver<Result<()>> {
    let db = Arc::clone(db);
    let (tx, rx) = channel();
    std::thread::spawn(move || tx.send(db.close_within(within)));
    rx
}

/// A database with a commit of an earlier session, whose durability a wait learns only with the writer lock
fn reopened(dir: &Path) -> (Arc<Database>, u64) {
    let before = open(dir);
    let earlier = add(&before, "earlier");
    before.close().unwrap();
    (open(dir), earlier)
}

#[test]
fn a_close_gives_up_on_a_wait_that_a_write_elsewhere_holds_up() {
    let dir = tempfile::tempdir().unwrap();
    let (db, earlier) = reopened(dir.path());
    let other = open(dir.path());
    let _write = Elsewhere::writes(&other);
    let answer = wait(&db, earlier);
    close(&db, Some(BUDGET)).recv_timeout(LONG).expect("the write holds up the close").unwrap();
    let answer = answer.recv_timeout(Duration::ZERO);
    assert!(matches!(answer, Ok(Err(HardwoodError::Closed))), "{answer:?}");
}

#[test]
fn a_close_without_a_limit_waits_for_the_write() {
    let dir = tempfile::tempdir().unwrap();
    let (db, earlier) = reopened(dir.path());
    let other = open(dir.path());
    let write = Elsewhere::writes(&other);
    let answer = wait(&db, earlier);
    let closed = close(&db, None);
    assert!(closed.recv_timeout(BUDGET).is_err());
    drop(write);
    closed.recv_timeout(LONG).unwrap().unwrap();
    let answer = answer.recv_timeout(Duration::ZERO);
    assert!(matches!(answer, Ok(Ok(WaitDurableOutcome::Durable { .. }))), "{answer:?}");
}

/// Opened after a commit that is not durable yet, a handle can sync only with the writer lock.
#[test]
fn a_close_that_cannot_sync_fails_only_if_that_leaves_commits_of_its_own() {
    for own in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let other = open(dir.path());
        add(&other, "not durable yet");
        let db = open(dir.path());
        if own {
            add(&db, "own");
        }
        let _write = Elsewhere::writes(&other);
        let closed = close(&db, Some(BUDGET)).recv_timeout(LONG).expect("the write holds up the close");
        assert_eq!(closed.err().map(|err| err.code), own.then_some(ErrorCode::DurabilityFailed), "own: {own}");
    }
}
