use super::*;

/// Read-only transaction passed to [`KvStore::with_read`] and [`KvStore::with_read_kept`].
///
/// On the owner thread, the one that opened the store, it reads a thread-local `hardwood::Snap`
/// directly (`Snap`). On any other thread it holds a queue to the thread that keeps its snapshot
/// (`Actor`): one of the store's reader threads, or the actor for a read-only database. So foreign
/// threads never leak cached `hardwood::Db` handles, memory maps, or `own-*` session files.
pub enum HardwoodDirectReadTxn<'a> {
    Snap(HardwoodSnapTxn<'a>),
    Actor(HardwoodActorReadTxn),
}

impl HardwoodDirectReadTxn<'_> {
    pub fn changed_since(
        &self,
        type_ids: &[u16],
        position: &ChangedPosition,
        upper_seq: Seq,
        limit: usize,
    ) -> Result<ChangedEntities, HardwoodError> {
        match self {
            Self::Snap(s) => s.changed_since(type_ids, position, upper_seq, limit),
            Self::Actor(a) => a.changed_since(type_ids, position, upper_seq, limit),
        }
    }

    pub fn read_cursor(&self, name: &str) -> Result<Option<StoredCursorValue>, HardwoodError> {
        match self {
            Self::Snap(s) => s.read_cursor(name),
            Self::Actor(a) => a.read_cursor(name),
        }
    }

    pub fn list_cursors_for_dump(&self) -> Result<Vec<DumpCursorEntry>, HardwoodError> {
        match self {
            Self::Snap(s) => s.list_cursors_for_dump(),
            Self::Actor(a) => a.list_cursors_for_dump(),
        }
    }
}

impl HardwoodAccess for HardwoodDirectReadTxn<'_> {
    fn hw_get(&self, tree: &[u8], key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        match self {
            Self::Snap(s) => s.hw_get(tree, key),
            Self::Actor(a) => a.hw_get(tree, key),
        }
    }

    fn hw_scan(
        &self,
        tree: &[u8],
        range: &(Bound<Vec<u8>>, Bound<Vec<u8>>),
        reverse: bool,
        limit: usize,
    ) -> Result<Vec<Row>, StorageError> {
        match self {
            Self::Snap(s) => s.hw_scan(tree, range, reverse, limit),
            Self::Actor(a) => a.hw_scan(tree, range, reverse, limit),
        }
    }
}

fn actor_scan_bounded_with<R: KvRead, B, E: From<StorageError>>(
    txn: &R,
    db: SubDbHandle,
    start: Bound<&[u8]>,
    end: Bound<&[u8]>,
    reverse: bool,
    limit: usize,
    mut each: impl FnMut(&[u8], &[u8]) -> Result<ControlFlow<B>, E>,
) -> Result<elmdb_storage::BoundedScanStop<B>, E> {
    let rows = txn.scan_range_bounded(db, start, end, reverse, limit).map_err(E::from)?.unwrap_or_default();
    let fetched = rows.len();
    for (k, v) in rows {
        if let ControlFlow::Break(b) = each(&k, &v)? {
            return Ok(elmdb_storage::BoundedScanStop::Break(b));
        }
    }
    if fetched < limit {
        Ok(elmdb_storage::BoundedScanStop::Exhausted(fetched))
    } else {
        Ok(elmdb_storage::BoundedScanStop::ReachedLimit)
    }
}

fn actor_scan_with<R: KvRead, B, E: From<StorageError>>(
    txn: &R,
    db: SubDbHandle,
    start: Bound<&[u8]>,
    end: Bound<&[u8]>,
    reverse: bool,
    mut each: impl FnMut(&[u8], &[u8]) -> Result<ControlFlow<B>, E>,
) -> Result<Option<B>, E> {
    let mut chunk = 32usize;
    let mut cursor_key: Option<Vec<u8>> = None;
    loop {
        let (cur_start, cur_end) = match (&cursor_key, reverse) {
            (None, _) => (start, end),
            (Some(k), false) => (Bound::Excluded(k.as_slice()), end),
            (Some(k), true) => (start, Bound::Excluded(k.as_slice())),
        };
        let rows = txn.scan_range_bounded(db, cur_start, cur_end, reverse, chunk).map_err(E::from)?.unwrap_or_default();
        let fetched = rows.len();
        let mut last_k = None;
        for (k, v) in rows {
            if let ControlFlow::Break(b) = each(&k, &v)? {
                return Ok(Some(b));
            }
            last_k = Some(k);
        }
        if fetched < chunk {
            return Ok(None);
        }
        cursor_key = last_k;
        chunk = chunk.saturating_mul(4).min(256);
    }
}

impl KvRead for HardwoodDirectReadTxn<'_> {
    type Cursor<'b>
        = HardwoodCursor<'b, Self>
    where
        Self: 'b;

    fn get(&self, db: SubDbHandle, key: &[u8]) -> Result<Option<KvBytes<'_>>, StorageError> {
        match self {
            Self::Snap(s) => s.get(db, key),
            Self::Actor(a) => a.get(db, key),
        }
    }

    fn get_with<R, E>(&self, db: SubDbHandle, key: &[u8], f: impl FnOnce(&[u8]) -> Result<R, E>) -> Result<Option<R>, E>
    where
        E: From<StorageError>,
    {
        match self {
            Self::Snap(s) => s.get_with(db, key, f),
            Self::Actor(a) => a.get_with(db, key, f),
        }
    }

    fn get_many_with<K, E>(
        &self,
        db: SubDbHandle,
        keys: &[K],
        each: impl FnMut(usize, Option<&[u8]>) -> Result<(), E>,
    ) -> Result<(), E>
    where
        K: AsRef<[u8]>,
        E: From<StorageError>,
    {
        match self {
            Self::Snap(s) => s.get_many_with(db, keys, each),
            Self::Actor(a) => a.get_many_with(db, keys, each),
        }
    }

    fn scan_with<B, E>(
        &self,
        db: SubDbHandle,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        reverse: bool,
        each: impl FnMut(&[u8], &[u8]) -> Result<ControlFlow<B>, E>,
    ) -> Result<Option<B>, E>
    where
        E: From<StorageError>,
    {
        match self {
            Self::Snap(s) => s.scan_with(db, start, end, reverse, each),
            Self::Actor(a) => a.scan_with(db, start, end, reverse, each),
        }
    }

    fn scan_bounded_with<B, E>(
        &self,
        db: SubDbHandle,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        reverse: bool,
        limit: usize,
        each: impl FnMut(&[u8], &[u8]) -> Result<ControlFlow<B>, E>,
    ) -> Result<elmdb_storage::BoundedScanStop<B>, E>
    where
        E: From<StorageError>,
    {
        match self {
            Self::Snap(s) => s.scan_bounded_with(db, start, end, reverse, limit, each),
            Self::Actor(a) => a.scan_bounded_with(db, start, end, reverse, limit, each),
        }
    }

    fn cursor(&self, db: SubDbHandle) -> Result<Self::Cursor<'_>, StorageError> {
        let (tree, flags) = match self {
            Self::Snap(s) => s.resolve_arc(db)?,
            Self::Actor(a) => {
                let (t, f) = a.ro_queue.call(|reply| RoCmd::ResolveSubDb { db, reply })??;
                (Arc::new(t), f)
            }
        };
        Ok(HardwoodCursor::new(self, tree, flags))
    }

    fn entries(&self, db: SubDbHandle) -> Result<u64, StorageError> {
        match self {
            Self::Snap(s) => s.entries(db),
            Self::Actor(a) => a.entries(db),
        }
    }

    fn count_in(&self, db: SubDbHandle, start: Bound<&[u8]>, end: Bound<&[u8]>) -> Result<Option<u64>, StorageError> {
        match self {
            Self::Snap(s) => s.count_in(db, start, end),
            Self::Actor(a) => a.count_in(db, start, end),
        }
    }

    fn rank(&self, db: SubDbHandle, key: &[u8]) -> Result<Option<u64>, StorageError> {
        match self {
            Self::Snap(s) => s.rank(db, key),
            Self::Actor(a) => a.rank(db, key),
        }
    }

    fn select(&self, db: SubDbHandle, n: u64) -> Result<Option<Option<KvEntry<'_>>>, StorageError> {
        match self {
            Self::Snap(s) => s.select(db, n),
            Self::Actor(a) => a.select(db, n),
        }
    }

    fn scan_range_bounded(
        &self,
        db: SubDbHandle,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        reverse: bool,
        limit: usize,
    ) -> Result<Option<Vec<elmdb_storage::OwnedKvEntry>>, StorageError> {
        match self {
            Self::Snap(s) => s.scan_range_bounded(db, start, end, reverse, limit),
            Self::Actor(a) => a.scan_range_bounded(db, start, end, reverse, limit),
        }
    }

    fn txnid(&self) -> u64 {
        match self {
            Self::Snap(s) => s.txnid(),
            Self::Actor(a) => a.txnid(),
        }
    }

    fn tracks_reads(&self) -> bool {
        matches!(self, Self::Snap(s) if s.tracks_reads())
    }
    fn is_read_only(&self) -> bool {
        true
    }

    fn open_subdb_existing(&self, name: &str, flags: DbFlags) -> Result<Option<SubDbHandle>, StorageError> {
        match self {
            Self::Snap(s) => s.open_subdb_existing(name, flags),
            Self::Actor(a) => a.open_subdb_existing(name, flags),
        }
    }

    fn open_subdb_ro(&self, name: &str, flags: DbFlags) -> Result<Option<SubDbHandle>, StorageError> {
        match self {
            Self::Snap(s) => s.open_subdb_ro(name, flags),
            Self::Actor(a) => a.open_subdb_ro(name, flags),
        }
    }

    fn is_integer_key(&self, db: SubDbHandle) -> Result<bool, StorageError> {
        match self {
            Self::Snap(s) => s.is_integer_key(db),
            Self::Actor(a) => a.is_integer_key(db),
        }
    }
}

impl HardwoodDirectReadTxn<'_> {
    pub(crate) fn has_catalog(&self) -> Result<bool, StorageError> {
        match self {
            Self::Snap(s) => s.has_catalog(),
            Self::Actor(a) => a.has_catalog(),
        }
    }

    pub(crate) fn ranges_changed_since(&self, ranges: &Ranges, since: Seq) -> Result<bool, StorageError> {
        match self {
            Self::Snap(s) => s.ranges_changed_since(ranges, since),
            Self::Actor(a) => a.ranges_changed_since(ranges, since),
        }
    }
}

/// Read-only transaction backed by an active `hardwood::Snap` on the owner thread.
///
/// Intentionally `!Send`: `ACTIVE_ACTOR_READS` tracks live read handles in thread-local storage, so
/// handles must be finished/dropped on the thread that opened them.
pub struct HardwoodActorReadTxn {
    pub(super) ro_queue: Arc<Queue<RoCmd>>,
    pub(super) txnid: u64,
    pub(super) scope: LockScopeId,
    pub(super) is_nested: bool,
    pub(super) finished: bool,
    pub(super) _not_send: std::marker::PhantomData<*const ()>,
}

impl HardwoodActorReadTxn {
    pub(crate) fn has_catalog(&self) -> Result<bool, StorageError> {
        self.ro_queue.call(|reply| RoCmd::HasCatalog { reply })?
    }
    pub(crate) fn ranges_changed_since(&self, ranges: &Ranges, since: Seq) -> Result<bool, StorageError> {
        self.ro_queue.call(|reply| RoCmd::RangesChangedSince { ranges: ranges.clone(), since, reply })?
    }
    pub fn changed_since(
        &self,
        type_ids: &[u16],
        position: &ChangedPosition,
        upper_seq: Seq,
        limit: usize,
    ) -> Result<ChangedEntities, HardwoodError> {
        let (tx, rx) = oneshot();
        self.ro_queue
            .send(RoCmd::ChangedSince {
                type_ids: type_ids.to_vec(),
                position: position.clone(),
                upper_seq,
                limit,
                reply: tx,
            })
            .map_err(|_| HardwoodError::Closed)?;
        rx.recv().map_err(|_| HardwoodError::Closed)?
    }

    pub fn read_cursor(&self, name: &str) -> Result<Option<StoredCursorValue>, HardwoodError> {
        let (tx, rx) = oneshot();
        self.ro_queue
            .send(RoCmd::ReadCursor { name: name.to_owned(), reply: tx })
            .map_err(|_| HardwoodError::Closed)?;
        rx.recv().map_err(|_| HardwoodError::Closed)?
    }

    pub fn list_cursors_for_dump(&self) -> Result<Vec<DumpCursorEntry>, HardwoodError> {
        let (tx, rx) = oneshot();
        self.ro_queue.send(RoCmd::ListCursorsForDump { reply: tx }).map_err(|_| HardwoodError::Closed)?;
        rx.recv().map_err(|_| HardwoodError::Closed)?
    }

    /// Ends the actor-backed read transaction synchronously, waiting for `hardwood::Reader::check()`
    /// so post-closure `SnapshotExpired` errors are never silently dropped.
    pub fn finish(mut self) -> Result<(), StorageError> {
        self.finished = true;
        let should_end = release_active_actor_read(self.scope).unwrap_or(!self.is_nested);
        if !should_end {
            return Ok(());
        }
        let (tx, rx) = oneshot();
        let send_res = self.ro_queue.send(RoCmd::EndRead { reply: Some(tx) });
        self.ro_queue.close();
        send_res?;
        rx.recv()?
    }
}

impl Drop for HardwoodActorReadTxn {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        let should_end = release_active_actor_read(self.scope).unwrap_or(!self.is_nested);
        if should_end {
            let _ = self.ro_queue.send(RoCmd::EndRead { reply: None });
            self.ro_queue.close();
        }
    }
}

impl HardwoodAccess for HardwoodActorReadTxn {
    fn hw_get(&self, tree: &[u8], key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        self.ro_queue.call(|reply| RoCmd::HwGet { tree: tree.to_vec(), key: key.to_vec(), reply })?
    }

    fn hw_scan(
        &self,
        tree: &[u8],
        range: &(Bound<Vec<u8>>, Bound<Vec<u8>>),
        reverse: bool,
        limit: usize,
    ) -> Result<Vec<Row>, StorageError> {
        self.ro_queue.call(|reply| RoCmd::HwScan {
            tree: tree.to_vec(),
            range: range.clone(),
            reverse,
            limit,
            reply,
        })?
    }
}

impl KvRead for HardwoodActorReadTxn {
    type Cursor<'a>
        = HardwoodCursor<'a, Self>
    where
        Self: 'a;

    fn get(&self, db: SubDbHandle, key: &[u8]) -> Result<Option<KvBytes<'_>>, StorageError> {
        Ok(self.ro_queue.call(|reply| RoCmd::Get { db, key: key.to_vec(), reply })??.map(Cow::Owned))
    }

    fn get_many_with<K, E>(
        &self,
        db: SubDbHandle,
        keys: &[K],
        mut each: impl FnMut(usize, Option<&[u8]>) -> Result<(), E>,
    ) -> Result<(), E>
    where
        K: AsRef<[u8]>,
        E: From<StorageError>,
    {
        let owned_keys: Vec<Vec<u8>> = keys.iter().map(|k| k.as_ref().to_vec()).collect();
        let vals = self
            .ro_queue
            .call(|reply| RoCmd::GetMany { db, keys: owned_keys, reply })
            .map_err(E::from)?
            .map_err(E::from)?;
        for (idx, opt_v) in vals.iter().enumerate() {
            each(idx, opt_v.as_deref())?;
        }
        Ok(())
    }

    fn scan_with<B, E>(
        &self,
        db: SubDbHandle,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        reverse: bool,
        each: impl FnMut(&[u8], &[u8]) -> Result<ControlFlow<B>, E>,
    ) -> Result<Option<B>, E>
    where
        E: From<StorageError>,
    {
        actor_scan_with(self, db, start, end, reverse, each)
    }

    fn scan_bounded_with<B, E>(
        &self,
        db: SubDbHandle,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        reverse: bool,
        limit: usize,
        each: impl FnMut(&[u8], &[u8]) -> Result<ControlFlow<B>, E>,
    ) -> Result<elmdb_storage::BoundedScanStop<B>, E>
    where
        E: From<StorageError>,
    {
        actor_scan_bounded_with(self, db, start, end, reverse, limit, each)
    }

    fn cursor(&self, db: SubDbHandle) -> Result<Self::Cursor<'_>, StorageError> {
        let (tree, flags) = self.ro_queue.call(|reply| RoCmd::ResolveSubDb { db, reply })??;
        Ok(HardwoodCursor::new(self, Arc::new(tree), flags))
    }

    fn entries(&self, db: SubDbHandle) -> Result<u64, StorageError> {
        self.ro_queue.call(|reply| RoCmd::Entries { db, reply })?
    }

    fn count_in(&self, db: SubDbHandle, start: Bound<&[u8]>, end: Bound<&[u8]>) -> Result<Option<u64>, StorageError> {
        self.ro_queue.call(|reply| RoCmd::CountIn { db, start: own_bound(start), end: own_bound(end), reply })?
    }

    fn rank(&self, db: SubDbHandle, key: &[u8]) -> Result<Option<u64>, StorageError> {
        self.ro_queue.call(|reply| RoCmd::Rank { db, key: key.to_vec(), reply })?
    }

    fn select(&self, db: SubDbHandle, n: u64) -> Result<Option<Option<KvEntry<'_>>>, StorageError> {
        let row = self.ro_queue.call(|reply| RoCmd::Select { db, n, reply })??;
        Ok(row.map(|inner| inner.map(|(k, v)| (Cow::Owned(k), Cow::Owned(v)))))
    }

    fn scan_range_bounded(
        &self,
        db: SubDbHandle,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        reverse: bool,
        limit: usize,
    ) -> Result<Option<Vec<elmdb_storage::OwnedKvEntry>>, StorageError> {
        self.ro_queue.call(|reply| RoCmd::ScanRangeBounded {
            db,
            start: own_bound(start),
            end: own_bound(end),
            reverse,
            limit,
            reply,
        })?
    }

    fn txnid(&self) -> u64 {
        self.txnid
    }

    fn is_read_only(&self) -> bool {
        true
    }

    fn open_subdb_existing(&self, name: &str, flags: DbFlags) -> Result<Option<SubDbHandle>, StorageError> {
        self.ro_queue.call(|reply| RoCmd::OpenSubDbExisting { name: name.to_owned(), flags, reply })?
    }

    fn open_subdb_ro(&self, name: &str, flags: DbFlags) -> Result<Option<SubDbHandle>, StorageError> {
        self.ro_queue.call(|reply| RoCmd::OpenSubDbRo { name: name.to_owned(), flags, reply })?
    }

    fn is_integer_key(&self, db: SubDbHandle) -> Result<bool, StorageError> {
        self.ro_queue.call(|reply| RoCmd::IsIntegerKey { db, reply })?
    }
}

/// Read-write transaction backed by either an eager `hardwood::Tx` or a lazy read-to-write
/// `hardwood::Unit` on the owner thread. `'static` with zero `unsafe`.
pub struct HardwoodActorWriteTxn {
    pub(super) unit_queue: Arc<Queue<WriteCmd>>,
    pub(super) lock_scope: LockScopeId,
    pub(super) phase: elmdb_storage::UnitPhase,
    pub(super) savepoint_depth: u32,
    pub(super) finished: bool,
    pub(super) registry: Arc<RwLock<SubDbRegistry>>,
    pub(super) deferred: std::cell::RefCell<Deferred>,
    /// The registry still has the handles of that tree, so only the actor can say which are good.
    pub(super) dropped_a_tree: bool,
    pub(super) _not_send: std::marker::PhantomData<*const ()>,
}

/// How many writes, or how many bytes of them, a transaction holds before it sends them on.
pub(super) const DEFERRED_WRITES: usize = 512;
pub(super) const DEFERRED_BYTES: usize = 1 << 20;

/// Puts and removals the actor has not been sent yet, or has not answered.
#[derive(Default)]
pub(super) struct Deferred {
    writes: Vec<DeferredWrite>,
    bytes: usize,
    /// The answer to the last batch sent for its size. The next such batch waits for it, so at most two are ever on
    /// their way.
    applying: Option<ReplyRx<Result<(), StorageError>>>,
    /// The tree and flags of each handle written through, so that a write need not ask the actor.
    trees: HashMap<SubDbHandle, (Arc<Vec<u8>>, DbFlags)>,
}

impl HardwoodActorWriteTxn {
    /// Asks the actor, after everything written so far. Only an abort, which drops them,
    /// and a bulk load do not go through here.
    fn call<R>(&self, build: impl FnOnce(ReplyTx<R>) -> WriteCmd) -> Result<R, StorageError> {
        self.unit_queue.call_after(self.take_deferred(None), build)
    }

    fn take_deferred(&self, reply: Option<ReplyTx<Result<(), StorageError>>>) -> Option<WriteCmd> {
        let mut deferred = self.deferred.borrow_mut();
        deferred.bytes = 0;
        let writes = std::mem::take(&mut deferred.writes);
        (!writes.is_empty()).then_some(WriteCmd::Apply { writes, reply })
    }

    pub(super) fn defer(&mut self, write: DeferredWrite) -> Result<(), StorageError> {
        let deferred = self.deferred.get_mut();
        deferred.bytes += write.key.len() + write.val.as_ref().map_or(0, Vec::len);
        deferred.writes.push(write);
        if deferred.writes.len() < DEFERRED_WRITES && deferred.bytes < DEFERRED_BYTES {
            return Ok(());
        }
        if let Some(applying) = deferred.applying.take() {
            applying.recv()??;
        }
        let (tx, rx) = oneshot();
        deferred.applying = Some(rx);
        self.take_deferred(Some(tx)).map_or(Ok(()), |batch| self.unit_queue.send(batch))
    }

    /// The tree and flags of `db`, asked of the actor only for a handle that neither this transaction opened nor an
    /// earlier one committed.
    fn resolve(&mut self, db: SubDbHandle) -> Result<(Arc<Vec<u8>>, DbFlags), StorageError> {
        if let Some((tree, flags)) = self.deferred.get_mut().trees.get(&db) {
            return Ok((Arc::clone(tree), *flags));
        }
        let known = (!self.dropped_a_tree)
            .then(|| self.registry.read().unwrap_or_else(|e| e.into_inner()).resolve_for_write(db).ok())
            .flatten();
        let (tree, flags) = match known {
            Some(known) => known,
            None => {
                let (tree, flags) = self.call(|reply| WriteCmd::ResolveSubDb { db, reply })??;
                (Arc::new(tree), flags)
            }
        };
        self.deferred.get_mut().trees.insert(db, (Arc::clone(&tree), flags));
        Ok((tree, flags))
    }

    pub(super) fn ensure_write_upgraded_hw(&mut self) -> Result<(), HardwoodError> {
        if matches!(self.phase, elmdb_storage::UnitPhase::Writing { .. }) {
            return Ok(());
        }
        let (reads_from, commit_seq) = upgrade_active_actor_write(self.lock_scope, &self.unit_queue, || {
            self.call(|reply| WriteCmd::EnsureWriteUpgraded { reply }).map_err(|_| HardwoodError::Closed)?
        })?;
        self.phase = elmdb_storage::UnitPhase::Writing { reads_from, commit_seq };
        Ok(())
    }

    pub fn changed_since_in_tx(
        &self,
        type_ids: &[u16],
        position: &ChangedPosition,
        upper_seq: Seq,
        limit: usize,
    ) -> Result<ChangedEntities, HardwoodError> {
        self.call(|reply| WriteCmd::ChangedSince {
            type_ids: type_ids.to_vec(),
            position: position.clone(),
            upper_seq,
            limit,
            reply,
        })
        .map_err(|_| HardwoodError::Closed)?
    }

    pub fn read_cursor_in_tx(&self, name: &str) -> Result<Option<StoredCursorValue>, HardwoodError> {
        self.call(|reply| WriteCmd::ReadCursor { name: name.to_owned(), reply }).map_err(|_| HardwoodError::Closed)?
    }

    pub fn advance_cursor_in_tx(
        &mut self,
        name: &str,
        expected: Option<&StoredCursorValue>,
        spec: &CursorAdvanceSpec,
    ) -> Result<StoredCursorValue, HardwoodError> {
        self.ensure_write_upgraded_hw()?;
        self.call(|reply| WriteCmd::AdvanceCursor {
            name: name.to_owned(),
            expected: expected.cloned(),
            spec: spec.clone(),
            reply,
        })
        .map_err(|_| HardwoodError::Closed)?
    }

    pub fn reset_cursor_in_tx(&mut self, name: &str) -> Result<bool, HardwoodError> {
        self.ensure_write_upgraded_hw()?;
        self.call(|reply| WriteCmd::ResetCursor { name: name.to_owned(), reply }).map_err(|_| HardwoodError::Closed)?
    }

    pub fn write_feed_entries_in_tx(
        &mut self,
        commit_seq: Seq,
        entries: Vec<FeedDeltaEntry>,
    ) -> Result<usize, HardwoodError> {
        self.ensure_write_upgraded_hw()?;
        self.call(|reply| WriteCmd::WriteFeedEntries { commit_seq, entries, reply })
            .map_err(|_| HardwoodError::Closed)?
    }

    pub fn prune_feed_to_active_cursors_in_tx(&mut self) -> Result<Option<Seq>, HardwoodError> {
        self.ensure_write_upgraded_hw()?;
        self.call(|reply| WriteCmd::PruneFeedToActiveCursors { reply }).map_err(|_| HardwoodError::Closed)?
    }

    pub fn mark_maintains_in_tx(&mut self) -> Result<(), HardwoodError> {
        self.ensure_write_upgraded_hw()?;
        self.call(|reply| WriteCmd::MarkMaintains { reply }).map_err(|_| HardwoodError::Closed)?
    }

    /// Atomically verifies under the writer lock that the history this transaction builds on
    /// holds `seq` (`hardwood::Tx::holds`).
    ///
    /// Returns `Ok(true)` immediately for `Seq::NONE` without upgrading a lazy unit. For any
    /// non-zero sequence, upgrades a lazy unit to a writer and updates `reads_from` and
    /// `commit_seq` from the active writer state.
    pub fn holds_in_tx(&mut self, seq: Seq) -> Result<bool, HardwoodError> {
        if seq == Seq::NONE {
            return Ok(true);
        }
        let (held, reads_from, commit_seq) = upgrade_active_actor_write(self.lock_scope, &self.unit_queue, || {
            self.call(|reply| WriteCmd::Holds { seq, reply }).map_err(|_| HardwoodError::Closed)?
        })?;
        self.phase = elmdb_storage::UnitPhase::Writing { reads_from, commit_seq };
        Ok(held)
    }
}

impl Drop for HardwoodActorWriteTxn {
    fn drop(&mut self) {
        if !self.finished {
            let _ = self.unit_queue.send(WriteCmd::AbortRoot);
            self.unit_queue.close();
            self.finished = true;
        }
        release_active_actor_write(self.lock_scope, &self.unit_queue);
    }
}

impl HardwoodAccess for HardwoodActorWriteTxn {
    fn hw_get(&self, tree: &[u8], key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        self.call(|reply| WriteCmd::HwGet { tree: tree.to_vec(), key: key.to_vec(), reply })?
    }

    fn hw_scan(
        &self,
        tree: &[u8],
        range: &(Bound<Vec<u8>>, Bound<Vec<u8>>),
        reverse: bool,
        limit: usize,
    ) -> Result<Vec<Row>, StorageError> {
        self.call(|reply| WriteCmd::HwScan { tree: tree.to_vec(), range: range.clone(), reverse, limit, reply })?
    }
}

impl KvRead for HardwoodActorWriteTxn {
    type Cursor<'a>
        = HardwoodCursor<'a, Self>
    where
        Self: 'a;

    fn get(&self, db: SubDbHandle, key: &[u8]) -> Result<Option<KvBytes<'_>>, StorageError> {
        Ok(self.call(|reply| WriteCmd::Get { db, key: key.to_vec(), reply })??.map(Cow::Owned))
    }

    fn get_many_with<K, E>(
        &self,
        db: SubDbHandle,
        keys: &[K],
        mut each: impl FnMut(usize, Option<&[u8]>) -> Result<(), E>,
    ) -> Result<(), E>
    where
        K: AsRef<[u8]>,
        E: From<StorageError>,
    {
        let owned_keys: Vec<Vec<u8>> = keys.iter().map(|k| k.as_ref().to_vec()).collect();
        let vals =
            self.call(|reply| WriteCmd::GetMany { db, keys: owned_keys, reply }).map_err(E::from)?.map_err(E::from)?;
        for (idx, opt_v) in vals.iter().enumerate() {
            each(idx, opt_v.as_deref())?;
        }
        Ok(())
    }

    fn scan_with<B, E>(
        &self,
        db: SubDbHandle,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        reverse: bool,
        each: impl FnMut(&[u8], &[u8]) -> Result<ControlFlow<B>, E>,
    ) -> Result<Option<B>, E>
    where
        E: From<StorageError>,
    {
        actor_scan_with(self, db, start, end, reverse, each)
    }

    fn scan_bounded_with<B, E>(
        &self,
        db: SubDbHandle,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        reverse: bool,
        limit: usize,
        each: impl FnMut(&[u8], &[u8]) -> Result<ControlFlow<B>, E>,
    ) -> Result<elmdb_storage::BoundedScanStop<B>, E>
    where
        E: From<StorageError>,
    {
        actor_scan_bounded_with(self, db, start, end, reverse, limit, each)
    }

    fn cursor(&self, db: SubDbHandle) -> Result<Self::Cursor<'_>, StorageError> {
        let (tree, flags) = self.call(|reply| WriteCmd::ResolveSubDb { db, reply })??;
        Ok(HardwoodCursor::new(self, Arc::new(tree), flags))
    }

    fn entries(&self, db: SubDbHandle) -> Result<u64, StorageError> {
        self.call(|reply| WriteCmd::Entries { db, reply })?
    }

    fn count_in(&self, db: SubDbHandle, start: Bound<&[u8]>, end: Bound<&[u8]>) -> Result<Option<u64>, StorageError> {
        self.call(|reply| WriteCmd::CountIn { db, start: own_bound(start), end: own_bound(end), reply })?
    }

    fn rank(&self, db: SubDbHandle, key: &[u8]) -> Result<Option<u64>, StorageError> {
        self.call(|reply| WriteCmd::Rank { db, key: key.to_vec(), reply })?
    }

    fn select(&self, db: SubDbHandle, n: u64) -> Result<Option<Option<KvEntry<'_>>>, StorageError> {
        let row = self.call(|reply| WriteCmd::Select { db, n, reply })??;
        Ok(row.map(|inner| inner.map(|(k, v)| (Cow::Owned(k), Cow::Owned(v)))))
    }

    fn scan_range_bounded(
        &self,
        db: SubDbHandle,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        reverse: bool,
        limit: usize,
    ) -> Result<Option<Vec<elmdb_storage::OwnedKvEntry>>, StorageError> {
        self.call(|reply| WriteCmd::ScanRangeBounded {
            db,
            start: own_bound(start),
            end: own_bound(end),
            reverse,
            limit,
            reply,
        })?
    }

    fn txnid(&self) -> u64 {
        self.phase.effective_seq()
    }

    fn open_subdb_existing(&self, name: &str, flags: DbFlags) -> Result<Option<SubDbHandle>, StorageError> {
        self.call(|reply| WriteCmd::OpenSubDbExisting { name: name.to_owned(), flags, reply })?
    }

    fn is_integer_key(&self, db: SubDbHandle) -> Result<bool, StorageError> {
        self.call(|reply| WriteCmd::IsIntegerKey { db, reply })?
    }
}

impl KvMut for HardwoodActorWriteTxn {
    fn open_subdb(&mut self, name: &str, flags: DbFlags) -> Result<SubDbHandle, StorageError> {
        self.ensure_write_upgraded()?;
        let db = self.call(|reply| WriteCmd::OpenSubDb { name: name.to_owned(), flags, reply })??;
        self.deferred.get_mut().trees.insert(db, (Arc::new(name.as_bytes().to_vec()), flags));
        Ok(db)
    }

    fn put(&mut self, db: SubDbHandle, key: &[u8], val: &[u8]) -> Result<(), StorageError> {
        self.ensure_write_upgraded()?;
        let (tree, flags) = self.resolve(db)?;
        let key = encode_put_key(flags, key)?.into_owned();
        self.defer(DeferredWrite { tree, key, val: Some(val.to_vec()) })
    }

    fn remove(&mut self, db: SubDbHandle, key: &[u8]) -> Result<(), StorageError> {
        self.ensure_write_upgraded()?;
        let (tree, flags) = self.resolve(db)?;
        let key = encode_key(flags, key)?.into_owned();
        self.defer(DeferredWrite { tree, key, val: None })
    }

    fn put_no_overwrite(&mut self, db: SubDbHandle, key: &[u8], val: &[u8]) -> Result<bool, StorageError> {
        self.ensure_write_upgraded()?;
        self.call(|reply| WriteCmd::PutNoOverwrite { db, key: key.to_vec(), val: val.to_vec(), reply })?
    }

    fn del(&mut self, db: SubDbHandle, key: &[u8]) -> Result<bool, StorageError> {
        self.ensure_write_upgraded()?;
        self.call(|reply| WriteCmd::Del { db, key: key.to_vec(), reply })?
    }

    fn truncate(&mut self, db: SubDbHandle) -> Result<(), StorageError> {
        self.ensure_write_upgraded()?;
        self.call(|reply| WriteCmd::Truncate { db, reply })?
    }

    fn drop_subdb(&mut self, name: &str) -> Result<bool, StorageError> {
        self.ensure_write_upgraded()?;
        let dropped = self.call(|reply| WriteCmd::DropSubDb { name: name.to_owned(), reply })??;
        if dropped {
            self.dropped_a_tree = true;
            self.deferred.get_mut().trees.clear();
        }
        Ok(dropped)
    }

    fn delete_range(&mut self, db: SubDbHandle, start: Bound<&[u8]>, end: Bound<&[u8]>) -> Result<u64, StorageError> {
        self.ensure_write_upgraded()?;
        self.call(|reply| WriteCmd::DeleteRange { db, start: own_bound(start), end: own_bound(end), reply })?
    }
}

impl KvWrite for HardwoodActorWriteTxn {
    fn started_non_empty(&mut self) -> Result<bool, StorageError> {
        self.ensure_write_upgraded()?;
        self.call(|reply| WriteCmd::StartedNonEmpty { reply })?.map_err(StorageError::from)
    }

    fn begin_savepoint(&mut self) -> Result<u32, StorageError> {
        let d = self.call(|reply| WriteCmd::BeginSavepoint { reply })??;
        self.savepoint_depth = d;
        Ok(d)
    }

    fn commit_savepoint(&mut self, depth: u32) -> Result<(), StorageError> {
        if depth == 0 || depth != self.savepoint_depth {
            return Err(StorageError::SavepointMismatch { expected: self.savepoint_depth, actual: depth });
        }
        self.call(|reply| WriteCmd::CommitSavepoint { reply })??;
        self.savepoint_depth -= 1;
        Ok(())
    }

    fn abort_savepoint(&mut self, depth: u32) -> Result<(), StorageError> {
        if depth == 0 || depth != self.savepoint_depth {
            return Err(StorageError::SavepointMismatch { expected: self.savepoint_depth, actual: depth });
        }
        // What is not sent yet was written in this savepoint, as opening it sent everything before. The answer to a
        // batch on its way is of this savepoint too, or was already good.
        *self.deferred.get_mut() = Deferred::default();
        self.unit_queue.call(|reply| WriteCmd::AbortSavepoint { reply })??;
        self.savepoint_depth -= 1;
        Ok(())
    }

    fn savepoint_depth(&self) -> u32 {
        self.savepoint_depth
    }

    fn reads_from_seq(&self) -> Option<u64> {
        Some(self.phase.reads_from())
    }

    fn commit_seq_override(&self) -> Option<u64> {
        self.phase.pending_commit_seq()
    }

    fn ensure_write_upgraded(&mut self) -> Result<(), StorageError> {
        self.ensure_write_upgraded_hw().map_err(StorageError::from)
    }

    fn unit_poison_error(&self) -> Option<StorageError> {
        if self.finished {
            return None;
        }
        self.call(|reply| WriteCmd::CheckPoison { reply }).ok().flatten()
    }

    fn mark_maintains(&mut self) -> Result<(), StorageError> {
        self.mark_maintains_in_tx().map_err(StorageError::from)
    }

    fn replace_subdb_sorted(
        &mut self,
        db: SubDbHandle,
        entries: &mut dyn Iterator<Item = Result<(Vec<u8>, Vec<u8>), StorageError>>,
    ) -> Result<(), StorageError> {
        struct StreamDropGuard<'a>(&'a Queue<BulkLoadMsg>);
        impl Drop for StreamDropGuard<'_> {
            fn drop(&mut self) {
                self.0.close();
            }
        }
        fn send_chunk(
            stream: &Queue<BulkLoadMsg>,
            done_rx: &mut Option<ReplyRx<Result<(), StorageError>>>,
            rows: Vec<(Vec<u8>, Vec<u8>)>,
        ) -> Result<(), StorageError> {
            let (ack_tx, ack_rx) = oneshot();
            if stream.send(BulkLoadMsg::Chunk { rows, ack: ack_tx }).is_err() {
                let err = done_rx.take().and_then(|rx| rx.recv().ok()).and_then(Result::err);
                return Err(err.unwrap_or(StorageError::Closed));
            }
            match ack_rx.recv() {
                Ok(Ok(())) => Ok(()),
                Ok(Err(err)) => {
                    stream.close();
                    if let Some(rx) = done_rx.take() {
                        let _ = rx.recv();
                    }
                    Err(err)
                }
                Err(_) => {
                    let err = done_rx.take().and_then(|rx| rx.recv().ok()).and_then(Result::err);
                    Err(err.unwrap_or(StorageError::Closed))
                }
            }
        }

        self.ensure_write_upgraded()?;
        let stream = Queue::new();
        let _close_guard = StreamDropGuard(&stream);
        let (done_tx, done_rx) = oneshot();
        let mut done_rx = Some(done_rx);
        if let Some(batch) = self.take_deferred(None) {
            self.unit_queue.send(batch)?;
        }
        self.unit_queue.send(WriteCmd::ReplaceSubDbSorted { db, stream: Arc::clone(&stream), reply: done_tx })?;
        const CHUNK_ROWS: usize = 256;
        let mut buf: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(CHUNK_ROWS);
        for item in entries {
            let pair = match item {
                Ok(p) => p,
                Err(err) => {
                    stream.close();
                    if let Some(rx) = done_rx.take() {
                        let _ = rx.recv();
                    }
                    return Err(err);
                }
            };
            buf.push(pair);
            if buf.len() >= CHUNK_ROWS {
                let batch = std::mem::replace(&mut buf, Vec::with_capacity(CHUNK_ROWS));
                send_chunk(&stream, &mut done_rx, batch)?;
            }
        }
        if !buf.is_empty() {
            send_chunk(&stream, &mut done_rx, buf)?;
        }
        let _ = stream.send_and_close(BulkLoadMsg::Finish);
        done_rx.take().map_or(Err(StorageError::Closed), |rx| rx.recv()?)
    }

    fn commit(mut self) -> Result<CommitReceipt, StorageError> {
        if self.savepoint_depth != 0 {
            return Err(StorageError::SavepointMismatch { expected: 0, actual: self.savepoint_depth });
        }
        let receipt = self.call(|reply| WriteCmd::CommitRoot { reply })??;
        self.finished = true;
        self.unit_queue.close();
        Ok(receipt)
    }

    fn abort(self) {
        // Dropping it aborts.
    }
}
