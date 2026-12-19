//! Exercise two real Hardwood handles. The wrapper only pauses before
//! opening particular write transactions. All database operations are delegated.
use elmdb::{
    BuildPolicy, CanonicalValue, Database, ExecBudgets, OpenOptions, PrimaryRecord, QueryAnswerBody, QuerySpec, Schema,
    WireOp,
};
use elmdb_engine::Engine;
use elmdb_hardwood::HardwoodKvStore as Hw;
use elmdb_projections::ProjectionRegistry;
use elmdb_storage::{DbFlags, KvRead, KvStore, LockScopeId, StorageError, SystemClock};
use serde_json::json;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
    mpsc,
};
use std::time::Duration;

struct Paused {
    inner: Hw,
    pause_on: usize,
    next: AtomicUsize,
    reached: mpsc::Sender<()>,
    resume: Mutex<mpsc::Receiver<()>>,
}
impl KvStore for Paused {
    type RoTxn<'a> = <Hw as KvStore>::RoTxn<'a>;
    type DirectRoTxn<'a> = <Hw as KvStore>::DirectRoTxn<'a>;
    type RwTxn = <Hw as KvStore>::RwTxn;
    fn begin_read(&self) -> Result<Self::RoTxn<'_>, StorageError> {
        self.inner.begin_read()
    }
    fn with_read<R, E: From<StorageError>, F: for<'a> FnOnce(&Self::DirectRoTxn<'a>) -> Result<R, E>>(
        &self,
        f: F,
    ) -> Result<R, E> {
        self.inner.with_read(f)
    }
    fn with_read_kept<R, E: From<StorageError>, F: for<'a> FnOnce(&Self::DirectRoTxn<'a>) -> Result<R, E>>(
        &self,
        f: F,
    ) -> Result<R, E> {
        self.inner.with_read_kept(f)
    }
    fn staging_lease(&self) -> Result<impl Sized + '_, StorageError> {
        self.inner.staging_lease()
    }
    fn try_staging_reclaim(&self) -> Result<Option<impl Sized + '_>, StorageError> {
        self.inner.try_staging_reclaim()
    }
    fn begin_write(&self) -> Result<Self::RwTxn, StorageError> {
        if self.next.fetch_add(1, Ordering::SeqCst) == self.pause_on {
            self.reached.send(()).unwrap();
            self.resume.lock().unwrap().recv_timeout(Duration::from_secs(30)).unwrap();
        }
        self.inner.begin_write()
    }
    fn sync(&self) -> Result<(), StorageError> {
        self.inner.sync()
    }
    fn lock_scope_id(&self) -> LockScopeId {
        self.inner.lock_scope_id()
    }
    fn last_txnid(&self) -> Result<u64, StorageError> {
        self.inner.last_txnid()
    }
    fn has_user_trees(&self, ro: &Self::DirectRoTxn<'_>) -> Result<bool, StorageError> {
        self.inner.has_user_trees(ro)
    }
    fn page_size(&self) -> usize {
        self.inner.page_size()
    }
}

#[test]
fn concurrent_rebuild_must_never_publish_an_incomplete_index() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(
        dir.path(),
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
    )
    .unwrap();
    let schema: Schema = serde_json::from_value(json!({"types":{"Doc":{
        "fields":{"n":{"type":"integer"}},
        "indexes":{"by_n":{"kind":"value","fields":["n"],"unique":true}}
    }},"relations":{}}))
    .unwrap();
    db.set_schema(&schema).unwrap();
    let ops: Vec<_> = (0..513)
        .map(|n| WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some(format!("d{n}")),
            fields: vec![("n".into(), CanonicalValue::Int(n))],
        })
        .collect();
    db.execute_batch(&ops).unwrap();
    let spec: QuerySpec = serde_json::from_value(json!({
        "source": {"kind":"type","typeName":"Doc"},
        "steps": [{"kind":"filter","expr":{"op":"range","field":"n","low":[0,true]}}],
        "terminal": {"kind":"count"}
    }))
    .unwrap();
    let count = || match db.execute_query_spec(&spec, ExecBudgets::default()).unwrap().body {
        QueryAnswerBody::Count { count } => count,
        _ => unreachable!(),
    };
    assert_eq!(count(), 513);
    let builder = |pause_on| {
        let (reached, wait) = mpsc::channel();
        let (go, resume) = mpsc::channel();
        let store = Paused {
            inner: Hw::open(dir.path(), false).unwrap(),
            pause_on,
            next: AtomicUsize::new(100),
            reached,
            resume: Mutex::new(resume),
        };
        let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
        let eng = Engine::open_with_projections(store, SystemClock::default(), reg.clone()).unwrap();
        let id = eng.schema().indexes[0].id;
        let run = move || {
            eng.store().next.store(1, Ordering::SeqCst);
            reg.rebuild(&eng, Some(id)).map(|_| eng.store().next.load(Ordering::SeqCst) - 1)
        };
        (run, wait, go)
    };
    // A writable open between chunks must not discard a live builder's work.
    let (run, wait, go) = builder(3);
    let active = std::thread::spawn(run);
    wait.recv_timeout(Duration::from_secs(30)).unwrap();
    let other = Database::open(dir.path(), OpenOptions::default()).unwrap();
    assert!(other.check(None).unwrap().clean);
    drop(other);
    go.send(()).unwrap();
    assert_eq!(active.join().unwrap().unwrap(), 4, "an idle opener restarted the rebuild");

    // Replacing during the next rebuild fences the builder. The old lease must
    // never cause its half-built tree to survive in the restore or another copy.
    let (run, wait, go) = builder(4);
    let active = std::thread::spawn(run);
    wait.recv_timeout(Duration::from_secs(30)).unwrap();
    let copies = tempfile::tempdir().unwrap();
    let backup = copies.path().join("copy");
    let again = copies.path().join("again");
    let staging = |path: &std::path::Path| {
        let store = Hw::open(path, true).unwrap();
        let ro = store.begin_read().unwrap();
        let meta = ro.open_subdb_existing("meta", DbFlags::DEFAULT).unwrap().unwrap();
        ro.get(meta, b"staging_trees").unwrap().map(|bytes| serde_json::from_slice::<Vec<String>>(&bytes).unwrap())
    };
    let staged = staging(dir.path()).unwrap();
    assert_eq!(staged.len(), 1);
    // Also import an unfiltered source directly. Inspect it without opening
    // a writable Engine, which would otherwise reclaim abandoned staging.
    let imported = copies.path().join("imported");
    Hw::open(&imported, false).unwrap().replace_with_dir(dir.path()).unwrap();
    db.backup_into(&backup, elmdb::BackupInto::New).unwrap();
    db.replace_with(&backup).unwrap();
    go.send(()).unwrap();
    assert_eq!(active.join().unwrap().unwrap_err().code, elmdb::ErrorCode::DataReplaced);
    db.backup_into(&again, elmdb::BackupInto::New).unwrap();
    for path in [imported.as_path(), backup.as_path(), dir.path(), again.as_path()] {
        assert!(staging(path).is_none());
        let store = Hw::open(path, true).unwrap();
        let ro = store.begin_read().unwrap();
        for name in &staged {
            assert!(ro.open_subdb_existing(name, DbFlags::DEFAULT).unwrap().is_none());
        }
    }
    assert_eq!(count(), 513);

    // Both handles are open before either starts. Each rebuild has
    // an initialization write, two 256-row writes and a final one-row write.
    let (run_a, wait_a, go_a) = builder(4);
    let (run_b, wait_b, go_b) = builder(3);
    let a = std::thread::spawn(run_a);
    wait_a.recv_timeout(Duration::from_secs(30)).unwrap();
    let b = std::thread::spawn(run_b);
    wait_b.recv_timeout(Duration::from_secs(30)).unwrap();
    go_a.send(()).unwrap();
    a.join().unwrap().unwrap();
    let n = count();
    let report = db.check(None).unwrap();
    eprintln!(
        "A finished while B paused: indexed count={n}, clean={}, mismatch={:?}",
        report.clean,
        report.mismatches.first()
    );
    let dup = db.execute_batch(&[WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some("duplicate".into()),
        fields: vec![("n".into(), CanonicalValue::Int(300))],
    }]);
    eprintln!("duplicate accepted? {} {:?}", dup.is_ok(), dup.as_ref().err());
    go_b.send(()).unwrap();
    b.join().unwrap().unwrap();
    eprintln!("After B finished: indexed count={}", count());
    db.sync().unwrap();
    drop(db);
    let reopened = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let mut rows = 0;
    let mut same_n = vec![];
    reopened
        .visit_primary(|record| {
            if let PrimaryRecord::Entity(row) = record {
                rows += 1;
                if row.fields.get("n") == Some(&CanonicalValue::Int(300)) {
                    same_n.push(row.id);
                }
            }
            Ok(())
        })
        .unwrap();
    let indexed = reopened.execute_query_spec(&spec, ExecBudgets::default()).unwrap().body;
    eprintln!("After reopen: primary={rows}, n=300 ids={same_n:?}, indexed={indexed:?}");
    assert_eq!(same_n, ["d300"]);
    assert_eq!(dup.unwrap_err().code, elmdb::ErrorCode::UniqueViolation);
    assert_eq!(rows, 513);
    assert!(matches!(indexed, QueryAnswerBody::Count { count: 513 }));
    assert_eq!(n, 513);
    assert!(report.clean);
}
