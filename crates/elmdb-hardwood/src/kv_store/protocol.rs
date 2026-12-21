use super::*;

// ---------------------------------------------------------------------------
// Actor protocol
// ---------------------------------------------------------------------------

pub(super) type OwnedBound = (Bound<Vec<u8>>, Bound<Vec<u8>>);
pub(super) type ChangesResult = Result<Option<Vec<(Seq, Ranges)>>, HardwoodError>;

pub(super) fn own_bound(b: Bound<&[u8]>) -> Bound<Vec<u8>> {
    match b {
        Bound::Unbounded => Bound::Unbounded,
        Bound::Included(k) => Bound::Included(k.to_vec()),
        Bound::Excluded(k) => Bound::Excluded(k.to_vec()),
    }
}

pub(super) fn ref_bound(b: &Bound<Vec<u8>>) -> Bound<&[u8]> {
    match b {
        Bound::Unbounded => Bound::Unbounded,
        Bound::Included(k) => Bound::Included(k.as_slice()),
        Bound::Excluded(k) => Bound::Excluded(k.as_slice()),
    }
}

pub(super) type OwnedSelectResult = Result<Option<Option<(Vec<u8>, Vec<u8>)>>, StorageError>;
pub(super) type OwnedScanRangeResult = Result<Option<Vec<elmdb_storage::OwnedKvEntry>>, StorageError>;

pub(super) enum RoCmd {
    Get {
        db: SubDbHandle,
        key: Vec<u8>,
        reply: ReplyTx<Result<Option<Vec<u8>>, StorageError>>,
    },
    GetMany {
        db: SubDbHandle,
        keys: Vec<Vec<u8>>,
        reply: ReplyTx<Result<Vec<Option<Vec<u8>>>, StorageError>>,
    },
    HwGet {
        tree: Vec<u8>,
        key: Vec<u8>,
        reply: ReplyTx<Result<Option<Vec<u8>>, StorageError>>,
    },
    HwScan {
        tree: Vec<u8>,
        range: OwnedBound,
        reverse: bool,
        limit: usize,
        reply: ReplyTx<Result<Vec<Row>, StorageError>>,
    },
    ResolveSubDb {
        db: SubDbHandle,
        reply: ReplyTx<Result<(Vec<u8>, DbFlags), StorageError>>,
    },
    Entries {
        db: SubDbHandle,
        reply: ReplyTx<Result<u64, StorageError>>,
    },
    CountIn {
        db: SubDbHandle,
        start: Bound<Vec<u8>>,
        end: Bound<Vec<u8>>,
        reply: ReplyTx<Result<Option<u64>, StorageError>>,
    },
    Rank {
        db: SubDbHandle,
        key: Vec<u8>,
        reply: ReplyTx<Result<Option<u64>, StorageError>>,
    },
    Select {
        db: SubDbHandle,
        n: u64,
        reply: ReplyTx<OwnedSelectResult>,
    },
    ScanRangeBounded {
        db: SubDbHandle,
        start: Bound<Vec<u8>>,
        end: Bound<Vec<u8>>,
        reverse: bool,
        limit: usize,
        reply: ReplyTx<OwnedScanRangeResult>,
    },
    OpenSubDbExisting {
        name: String,
        flags: DbFlags,
        reply: ReplyTx<Result<Option<SubDbHandle>, StorageError>>,
    },
    OpenSubDbRo {
        name: String,
        flags: DbFlags,
        reply: ReplyTx<Result<Option<SubDbHandle>, StorageError>>,
    },
    HasCatalog {
        reply: ReplyTx<Result<bool, StorageError>>,
    },
    RangesChangedSince {
        ranges: Ranges,
        since: Seq,
        reply: ReplyTx<Result<bool, StorageError>>,
    },
    IsIntegerKey {
        db: SubDbHandle,
        reply: ReplyTx<Result<bool, StorageError>>,
    },
    ChangedSince {
        type_ids: Vec<u16>,
        position: ChangedPosition,
        upper_seq: Seq,
        limit: usize,
        reply: ReplyTx<Result<ChangedEntities, HardwoodError>>,
    },
    ReadCursor {
        name: String,
        reply: ReplyTx<Result<Option<StoredCursorValue>, HardwoodError>>,
    },
    ListCursorsForDump {
        reply: ReplyTx<Result<Vec<DumpCursorEntry>, HardwoodError>>,
    },
    EndRead {
        reply: Option<ReplyTx<Result<(), StorageError>>>,
    },
}

pub(super) enum BulkLoadMsg {
    Chunk { rows: Vec<(Vec<u8>, Vec<u8>)>, ack: ReplyTx<Result<(), StorageError>> },
    Finish,
}

pub(super) struct StreamCloseGuard<'a>(pub(super) &'a Queue<BulkLoadMsg>);

impl Drop for StreamCloseGuard<'_> {
    fn drop(&mut self) {
        let _ = self.0.close_and_drain();
    }
}

pub(super) fn bulk_load_sorted_tx(
    tx: &mut Tx<'_>,
    registry: &RwLock<SubDbRegistry>,
    overlay: &WriteSubDbOverlay,
    db: SubDbHandle,
    stream: &Queue<BulkLoadMsg>,
) -> Result<(), StorageError> {
    let _stream_guard = StreamCloseGuard(stream);
    let (tree, flags) = overlay.resolve_arc_with_registry(registry, db)?;
    let mut loader = tx.load();
    let mut finished = false;
    while let Some(msg) = stream.recv() {
        match msg {
            BulkLoadMsg::Chunk { rows, ack } => {
                let mut err_out = None;
                for (k, v) in rows {
                    match crate::kv::encode_key(flags, &k)
                        .and_then(|enc| loader.put(&enc, &v).map_err(|e| StorageError::from(HardwoodError::from(e))))
                    {
                        Ok(()) => {}
                        Err(err) => {
                            err_out = Some(err);
                            break;
                        }
                    }
                }
                if let Some(err) = err_out {
                    ack.send(Err(err));
                    return Ok(());
                }
                ack.send(Ok(()));
            }
            BulkLoadMsg::Finish => {
                finished = true;
                break;
            }
        }
    }
    if !finished {
        // Producer aborted mid-stream; drop `loader` cleanly without modifying `tree`.
        return Ok(());
    }
    let loaded = loader.seal().map_err(|e| StorageError::from(HardwoodError::from(e)))?;
    let _ = tx.drop_tree(&tree).map_err(|e| StorageError::from(HardwoodError::from(e)))?;
    tx.plant(&tree, &loaded).map_err(|e| StorageError::from(HardwoodError::from(e)))?;
    Ok(())
}

pub(super) enum WriteCmd {
    StartedNonEmpty {
        reply: ReplyTx<Result<bool, HardwoodError>>,
    },
    Get {
        db: SubDbHandle,
        key: Vec<u8>,
        reply: ReplyTx<Result<Option<Vec<u8>>, StorageError>>,
    },
    GetMany {
        db: SubDbHandle,
        keys: Vec<Vec<u8>>,
        reply: ReplyTx<Result<Vec<Option<Vec<u8>>>, StorageError>>,
    },
    HwGet {
        tree: Vec<u8>,
        key: Vec<u8>,
        reply: ReplyTx<Result<Option<Vec<u8>>, StorageError>>,
    },
    HwScan {
        tree: Vec<u8>,
        range: OwnedBound,
        reverse: bool,
        limit: usize,
        reply: ReplyTx<Result<Vec<Row>, StorageError>>,
    },
    ResolveSubDb {
        db: SubDbHandle,
        reply: ReplyTx<Result<(Vec<u8>, DbFlags), StorageError>>,
    },
    Entries {
        db: SubDbHandle,
        reply: ReplyTx<Result<u64, StorageError>>,
    },
    CountIn {
        db: SubDbHandle,
        start: Bound<Vec<u8>>,
        end: Bound<Vec<u8>>,
        reply: ReplyTx<Result<Option<u64>, StorageError>>,
    },
    Rank {
        db: SubDbHandle,
        key: Vec<u8>,
        reply: ReplyTx<Result<Option<u64>, StorageError>>,
    },
    Select {
        db: SubDbHandle,
        n: u64,
        reply: ReplyTx<OwnedSelectResult>,
    },
    ScanRangeBounded {
        db: SubDbHandle,
        start: Bound<Vec<u8>>,
        end: Bound<Vec<u8>>,
        reverse: bool,
        limit: usize,
        reply: ReplyTx<OwnedScanRangeResult>,
    },
    OpenSubDbExisting {
        name: String,
        flags: DbFlags,
        reply: ReplyTx<Result<Option<SubDbHandle>, StorageError>>,
    },
    OpenSubDb {
        name: String,
        flags: DbFlags,
        reply: ReplyTx<Result<SubDbHandle, StorageError>>,
    },
    IsIntegerKey {
        db: SubDbHandle,
        reply: ReplyTx<Result<bool, StorageError>>,
    },
    Put {
        db: SubDbHandle,
        key: Vec<u8>,
        val: Vec<u8>,
        reply: ReplyTx<Result<(), StorageError>>,
    },
    PutNoOverwrite {
        db: SubDbHandle,
        key: Vec<u8>,
        val: Vec<u8>,
        reply: ReplyTx<Result<bool, StorageError>>,
    },
    Del {
        db: SubDbHandle,
        key: Vec<u8>,
        reply: ReplyTx<Result<bool, StorageError>>,
    },
    Truncate {
        db: SubDbHandle,
        reply: ReplyTx<Result<(), StorageError>>,
    },
    DropSubDb {
        name: String,
        reply: ReplyTx<Result<bool, StorageError>>,
    },
    DeleteRange {
        db: SubDbHandle,
        start: Bound<Vec<u8>>,
        end: Bound<Vec<u8>>,
        reply: ReplyTx<Result<u64, StorageError>>,
    },
    BeginSavepoint {
        reply: ReplyTx<Result<u32, StorageError>>,
    },
    CommitSavepoint {
        reply: ReplyTx<Result<(), StorageError>>,
    },
    AbortSavepoint {
        reply: ReplyTx<Result<(), StorageError>>,
    },
    CommitRoot {
        reply: ReplyTx<Result<CommitReceipt, StorageError>>,
    },
    AbortRoot,
    // Hardwood v3 in-unit operations
    ChangedSince {
        type_ids: Vec<u16>,
        position: ChangedPosition,
        upper_seq: Seq,
        limit: usize,
        reply: ReplyTx<Result<ChangedEntities, HardwoodError>>,
    },
    ReadCursor {
        name: String,
        reply: ReplyTx<Result<Option<StoredCursorValue>, HardwoodError>>,
    },
    AdvanceCursor {
        name: String,
        expected: Option<StoredCursorValue>,
        spec: CursorAdvanceSpec,
        reply: ReplyTx<Result<StoredCursorValue, HardwoodError>>,
    },
    ResetCursor {
        name: String,
        reply: ReplyTx<Result<bool, HardwoodError>>,
    },
    WriteFeedEntries {
        commit_seq: Seq,
        entries: Vec<FeedDeltaEntry>,
        reply: ReplyTx<Result<usize, HardwoodError>>,
    },
    PruneFeedToActiveCursors {
        reply: ReplyTx<Result<Option<Seq>, HardwoodError>>,
    },
    MarkMaintains {
        reply: ReplyTx<Result<(), HardwoodError>>,
    },
    EnsureWriteUpgraded {
        reply: ReplyTx<Result<(u64, u64), HardwoodError>>,
    },
    CheckPoison {
        reply: ReplyTx<Option<StorageError>>,
    },
    ReplaceSubDbSorted {
        db: SubDbHandle,
        stream: Arc<Queue<BulkLoadMsg>>,
        reply: ReplyTx<Result<(), StorageError>>,
    },
    Holds {
        seq: Seq,
        reply: ReplyTx<Result<(bool, u64, u64), HardwoodError>>,
    },
}

pub(super) struct WriteStartInfo {
    pub(super) phase: elmdb_storage::UnitPhase,
}

pub(super) type ReplaceSourceValidator = Box<dyn FnOnce(&mut hardwood::Snap<'_>) -> Result<(), HardwoodError> + Send>;

pub(super) enum ActorCmd {
    BeginRead {
        kept: bool,
        ro_queue: Arc<Queue<RoCmd>>,
        reply: ReplyTx<Result<u64, StorageError>>,
    },
    BeginWrite {
        unit_queue: Arc<Queue<WriteCmd>>,
        reply: ReplyTx<Result<WriteStartInfo, StorageError>>,
    },
    BeginLazyUnit {
        unit_queue: Arc<Queue<WriteCmd>>,
        reply: ReplyTx<Result<WriteStartInfo, StorageError>>,
    },
    Committed {
        reply: ReplyTx<Result<Seq, HardwoodError>>,
    },
    Durable {
        seq: Seq,
        reply: ReplyTx<Result<Durability, HardwoodError>>,
    },
    SyncCommitted {
        reply: ReplyTx<Result<(), StorageError>>,
    },
    SyncSeq {
        seq: Seq,
        reply: ReplyTx<Result<(), StorageError>>,
    },
    HasUnsynced {
        reply: ReplyTx<Result<bool, StorageError>>,
    },
    ReplaceWithDir {
        source_dir: PathBuf,
        validate: Option<ReplaceSourceValidator>,
        reply: ReplyTx<Result<ReplaceReceipt, HardwoodError>>,
    },
    ClearWithMeta {
        preserve_trees: Vec<Vec<u8>>,
        preserve_meta_keys: Vec<Vec<u8>>,
        reply: ReplyTx<Result<ReplaceReceipt, HardwoodError>>,
    },
    ResetAll {
        reply: ReplyTx<Result<ReplaceReceipt, HardwoodError>>,
    },
    BackupTo {
        target_dir: PathBuf,
        reply: ReplyTx<Result<BackupReceipt, HardwoodError>>,
    },
    FreePages {
        reply: ReplyTx<Result<Option<u64>, HardwoodError>>,
    },
    ReplacedElsewhere {
        reply: ReplyTx<Result<Option<u64>, HardwoodError>>,
    },
    AdoptReplacement {
        epoch: u64,
        reply: ReplyTx<Result<bool, HardwoodError>>,
    },
    ChangedSince {
        type_ids: Vec<u16>,
        position: ChangedPosition,
        limit: usize,
        reply: ReplyTx<Result<ChangedEntities, HardwoodError>>,
    },
    ReadCursor {
        name: String,
        reply: ReplyTx<Result<Option<StoredCursorValue>, HardwoodError>>,
    },
    ResetCursorStandalone {
        name: String,
        reply: ReplyTx<Result<bool, HardwoodError>>,
    },
    StartFeedMaintenance {
        defer: bool,
        reply: ReplyTx<Result<(), StorageError>>,
    },
    PruneUnretainedFeedMaint {
        unpinned_max_rows: Option<u64>,
        reply: ReplyTx<Result<Option<Seq>, HardwoodError>>,
    },
    OnFoundElsewhere {
        listener: ExternalChangeListener,
        reply: ReplyTx<Result<u64, HardwoodError>>,
    },
    ChangedElsewhere {
        reply: ReplyTx<Result<bool, HardwoodError>>,
    },
    PollExternalChanges {
        reply: ReplyTx<Result<ExternalPollOutcome, HardwoodError>>,
    },
    Changes {
        after: Seq,
        reply: ReplyTx<ChangesResult>,
    },
    RefreshReadOnly {
        reply: ReplyTx<Result<Seq, HardwoodError>>,
    },
    Shutdown {
        reply: ReplyTx<()>,
    },
}

pub(super) enum WriteLoopExit {
    CommitSavepoint(ReplyTx<Result<(), StorageError>>),
    CommitRoot(ReplyTx<Result<CommitReceipt, StorageError>>),
}

pub(super) enum WriteLoopErr {
    AbortSavepoint(ReplyTx<Result<(), StorageError>>),
    AbortRoot,
    Hardwood(HardwoodError),
}

impl From<HardwoodError> for WriteLoopErr {
    fn from(err: HardwoodError) -> Self {
        Self::Hardwood(err)
    }
}

impl From<hardwood::Error> for WriteLoopErr {
    fn from(err: hardwood::Error) -> Self {
        Self::Hardwood(HardwoodError::from(err))
    }
}
