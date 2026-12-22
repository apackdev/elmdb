use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
use elmdb_storage::{CommitReceipt, DbFlags, KvBytes, KvMut, KvRead, KvStore, KvWrite, StorageError, SubDbHandle};

use crate::Engine;

#[test]
fn stage1a_txn_ctx_abort_savepoint_breaks_on_underlying_error() {
    struct WrapRw<W> {
        inner: W,
        fail_abort: Arc<AtomicBool>,
        abort_calls: Arc<AtomicUsize>,
    }
    impl<W: KvRead> KvRead for WrapRw<W> {
        type Cursor<'a>
            = W::Cursor<'a>
        where
            Self: 'a;
        fn get(&self, db: SubDbHandle, key: &[u8]) -> std::result::Result<Option<KvBytes<'_>>, StorageError> {
            self.inner.get(db, key)
        }
        fn cursor(&self, db: SubDbHandle) -> std::result::Result<Self::Cursor<'_>, StorageError> {
            self.inner.cursor(db)
        }
        fn entries(&self, db: SubDbHandle) -> std::result::Result<u64, StorageError> {
            self.inner.entries(db)
        }
        fn txnid(&self) -> u64 {
            self.inner.txnid()
        }
        fn open_subdb_existing(
            &self,
            name: &str,
            flags: DbFlags,
        ) -> std::result::Result<Option<SubDbHandle>, StorageError> {
            self.inner.open_subdb_existing(name, flags)
        }
        fn is_integer_key(&self, db: SubDbHandle) -> std::result::Result<bool, StorageError> {
            self.inner.is_integer_key(db)
        }
    }
    impl<W: KvMut> KvMut for WrapRw<W> {
        fn open_subdb(&mut self, name: &str, flags: DbFlags) -> std::result::Result<SubDbHandle, StorageError> {
            self.inner.open_subdb(name, flags)
        }
        fn put(&mut self, db: SubDbHandle, key: &[u8], val: &[u8]) -> std::result::Result<(), StorageError> {
            self.inner.put(db, key, val)
        }
        fn put_no_overwrite(
            &mut self,
            db: SubDbHandle,
            key: &[u8],
            val: &[u8],
        ) -> std::result::Result<bool, StorageError> {
            self.inner.put_no_overwrite(db, key, val)
        }
        fn del(&mut self, db: SubDbHandle, key: &[u8]) -> std::result::Result<bool, StorageError> {
            self.inner.del(db, key)
        }
        fn truncate(&mut self, db: SubDbHandle) -> std::result::Result<(), StorageError> {
            self.inner.truncate(db)
        }
    }
    impl<W: KvWrite> KvWrite for WrapRw<W> {
        fn started_non_empty(&mut self) -> std::result::Result<bool, StorageError> {
            self.inner.started_non_empty()
        }
        fn begin_savepoint(&mut self) -> std::result::Result<u32, StorageError> {
            self.inner.begin_savepoint()
        }
        fn commit_savepoint(&mut self, depth: u32) -> std::result::Result<(), StorageError> {
            self.inner.commit_savepoint(depth)
        }
        fn abort_savepoint(&mut self, depth: u32) -> std::result::Result<(), StorageError> {
            self.abort_calls.fetch_add(1, Ordering::SeqCst);
            if self.fail_abort.load(Ordering::SeqCst) {
                return Err(StorageError::Closed);
            }
            self.inner.abort_savepoint(depth)
        }
        fn savepoint_depth(&self) -> u32 {
            self.inner.savepoint_depth()
        }
        fn commit(self) -> std::result::Result<CommitReceipt, StorageError> {
            self.inner.commit()
        }
        fn abort(self) {
            self.inner.abort();
        }
    }
    struct WrapStore {
        inner: SimKvStore,
        fail_abort: Arc<AtomicBool>,
        abort_calls: Arc<AtomicUsize>,
    }
    impl KvStore for WrapStore {
        type RoTxn<'a> = <SimKvStore as KvStore>::RoTxn<'a>;
        type DirectRoTxn<'a> = <SimKvStore as KvStore>::DirectRoTxn<'a>;
        type RwTxn = WrapRw<<SimKvStore as KvStore>::RwTxn>;
        fn lock_scope_id(&self) -> elmdb_storage::locks::LockScopeId {
            self.inner.lock_scope_id()
        }
        fn begin_read(&self) -> std::result::Result<Self::RoTxn<'_>, StorageError> {
            self.inner.begin_read()
        }
        fn with_read<
            R,
            E: From<StorageError>,
            F: for<'a> FnOnce(&Self::DirectRoTxn<'a>) -> std::result::Result<R, E>,
        >(
            &self,
            f: F,
        ) -> std::result::Result<R, E> {
            self.inner.with_read(f)
        }
        fn staging_lease(&self) -> std::result::Result<impl Sized + '_, StorageError> {
            self.inner.staging_lease()
        }
        fn try_staging_reclaim(&self) -> std::result::Result<Option<impl Sized + '_>, StorageError> {
            self.inner.try_staging_reclaim()
        }
        fn begin_write(&self) -> std::result::Result<Self::RwTxn, StorageError> {
            Ok(WrapRw {
                inner: self.inner.begin_write()?,
                fail_abort: Arc::clone(&self.fail_abort),
                abort_calls: Arc::clone(&self.abort_calls),
            })
        }
        fn sync(&self) -> std::result::Result<(), StorageError> {
            self.inner.sync()
        }
        fn last_txnid(&self) -> std::result::Result<u64, StorageError> {
            self.inner.last_txnid()
        }
        fn page_size(&self) -> usize {
            self.inner.page_size()
        }
        fn has_user_trees(&self, ro: &Self::DirectRoTxn<'_>) -> std::result::Result<bool, StorageError> {
            self.inner.has_user_trees(ro)
        }
    }

    let fail_abort = Arc::new(AtomicBool::new(false));
    let abort_calls = Arc::new(AtomicUsize::new(0));
    let eng = Engine::open(
        WrapStore {
            inner: SimKvStore::new(SimKvConfig::default()),
            fail_abort: Arc::clone(&fail_abort),
            abort_calls: Arc::clone(&abort_calls),
        },
        SimClock::new(1),
    )
    .unwrap();

    let eng = Arc::new(eng);
    let mut ctx = eng.begin_owned_txn().unwrap();
    let guard = ctx.begin_savepoint_guard().unwrap();
    fail_abort.store(true, Ordering::SeqCst);
    drop(guard);
    assert_eq!(
        abort_calls.load(Ordering::SeqCst),
        1,
        "TxnCtx::abort_savepoint must break immediately on abort_savepoint Err"
    );
    drop(ctx);
}

#[test]
fn engine_sync_force_sync_and_read_only_write_refusal() {
    use elmdb_wire::ErrorCode;

    let store = SimKvStore::new(SimKvConfig::default());
    let eng = Arc::new(Engine::open(store.clone(), SimClock::new(100)).unwrap());
    eng.sync().unwrap();

    // 1. `finish_and_commit_with_sync(_, true)` syncs and reports `durable = true`, surviving `crash_power_loss`.
    let mut ctx_sync = eng.begin_owned_txn().unwrap();
    ctx_sync.set_counter("kept", 42).unwrap();
    let out_sync = ctx_sync.finish_and_commit_with_sync(false, true).unwrap().unwrap();
    assert!(out_sync.durable);

    // 2. `finish_and_commit_with_sync(_, false)` does NOT sync and reports `durable = false`.
    let mut ctx_unsync = eng.begin_owned_txn().unwrap();
    ctx_unsync.set_counter("lost", 99).unwrap();
    let out_unsync = ctx_unsync.finish_and_commit_with_sync(false, false).unwrap().unwrap();
    assert!(!out_unsync.durable);

    store.crash_power_loss();
    assert_eq!(eng.get_counter("kept").unwrap(), 42);
    assert_eq!(eng.get_counter("lost").unwrap(), 0);

    // 3. `Engine::sync()` seals a subsequent unsynced commit so it survives `crash_power_loss`.
    let mut ctx_after = eng.begin_owned_txn().unwrap();
    ctx_after.set_counter("synced_via_engine", 7).unwrap();
    let out_after = ctx_after.finish_and_commit_with_sync(false, false).unwrap().unwrap();
    assert!(!out_after.durable);
    eng.sync().unwrap();
    store.crash_power_loss();
    assert_eq!(eng.get_counter("synced_via_engine").unwrap(), 7);

    // 4. `Engine::open_with_options(..., true)` refuses both eager (`set_counter`) and lazy
    //    (`begin_owned_txn`) write acquisition with `ErrorCode::ReadOnly`.
    let ro_eng = Arc::new(
        Engine::open_with_options(store, SimClock::new(200), Arc::new(crate::commit::NoopProjectionSink), true)
            .unwrap(),
    );
    let err_eager = ro_eng.set_counter("ro", 1).expect_err("eager write must fail on read_only engine");
    assert_eq!(err_eager.code, ErrorCode::ReadOnly);
    let err_lazy = ro_eng.begin_owned_txn().err().expect("lazy write must fail on read_only engine");
    assert_eq!(err_lazy.code, ErrorCode::ReadOnly);
}
