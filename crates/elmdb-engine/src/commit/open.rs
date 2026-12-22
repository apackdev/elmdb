use super::*;

impl<S: KvStore, C: Clock> Engine<S, C> {
    /// Opens an engine with the default no-op projection sink.
    pub fn open(store: S, clock: C) -> Result<Self> {
        Self::open_with_projections(store, clock, Arc::new(NoopProjectionSink))
    }

    /// Opens an engine with a custom `ProjectionSink` (e.g. `ProjectionRegistry`).
    pub fn open_with_projections(store: S, clock: C, projections: Arc<dyn ProjectionSink<S>>) -> Result<Self> {
        Self::open_with_options(store, clock, projections, false)
    }

    /// Opens an engine with explicit `read_only` enforcement (never opens a write transaction when `read_only == true`).
    pub fn open_with_options(
        store: S,
        clock: C,
        projections: Arc<dyn ProjectionSink<S>>,
        read_only: bool,
    ) -> Result<Self> {
        Self::open_with_mode(store, clock, projections, read_only, false)
    }

    /// Opens an engine with explicit `read_only` and `existing_only` enforcement.
    pub fn open_with_mode(
        store: S,
        clock: C,
        projections: Arc<dyn ProjectionSink<S>>,
        read_only: bool,
        existing_only: bool,
    ) -> Result<Self> {
        let store = Arc::new(store);
        let lock_scope = store.lock_scope_id();
        let writer_lock = WriterLock::new_in_scope(lock_scope, ());

        // Try read-only fast path first so reopening an existing DB never performs an
        // unnecessary write transaction on startup. Also fail closed on unknown/corrupt
        // `format_magic`/`format_version`, incompatible system sub-DBs, or a non-empty foreign
        // database without elmdb `meta`.
        let existing = open_existing_db_ro(&*store)?;

        let (dbs, schema, has_orphaned_staging) = match existing {
            Some(loaded) => loaded,
            None => {
                if read_only || existing_only {
                    return Err(ElmdbError::new(ErrorCode::NoDatabase, "database directory is not initialized"));
                }
                finish_open_under_write_lock(&*store, &writer_lock)?
            }
        };

        if has_orphaned_staging
            && !read_only
            && let Some(_lease) = store.try_staging_reclaim()?
        {
            let _guard = writer_lock.lock_arc();
            let mut txn = store.begin_write()?;
            txn.mark_maintains()?;
            let live_schema = load_schema(&txn, &dbs)?;
            reclaim_staging_trees(&mut txn, &dbs, &live_schema)?;
            txn.commit()?;
        }

        let engine = Self {
            store,
            writer_lock,
            read_only,
            clock,
            dbs,
            schema_state: SchemaEpochLock::new_in_scope(
                lock_scope,
                SchemaState { schema: Arc::new(schema), verified_seq: Arc::new(AtomicU64::new(0)) },
            ),
            hooks: MetaLock::new_in_scope(lock_scope, HookRegistry::default()),
            projections,
        };
        Ok(engine)
    }

    pub fn dbs(&self) -> SystemDbs {
        self.dbs
    }

    pub fn store_lock_scope_id(&self) -> LockScopeId {
        self.store.lock_scope_id()
    }

    /// Check before lifting a stale handle's write fence. A handle that missed
    /// multiple catalog replacements must explicitly register its filters again.
    pub fn validate_hook_adoption(&self, epoch: u64, has_typed_host_hooks: bool) -> Result<()> {
        let prior = self.schema();
        if epoch <= prior.replacement_epoch
            || !(has_typed_host_hooks || self.hooks.lock().hooks.iter().any(|hook| hook.filter.requires_catalog()))
        {
            return Ok(());
        }
        self.store.with_read(|ro| {
            // A previous adoption can invalidate the old engine's handles
            // before another replacement interrupts its reload. Resolve the
            // tables from this snapshot even when retrying on that engine.
            let dbs = try_open_system_dbs_ro(ro)?.ok_or_else(|| {
                ElmdbError::new(ErrorCode::Corrupted, "database is missing required elmdb system tables")
            })?;
            // A stale target is a no-op for the adoption caller.
            if read_generation(ro, &dbs, b"replacement_epoch")? != epoch {
                return Ok(());
            }
            let next = load_schema(ro, &dbs)?;
            let old = prior.hook_catalog.as_ref().map_or(0, |c| c.epoch);
            let known = match &next.hook_catalog {
                Some(c) => c.epoch == old || c.previous_epoch == old,
                // A legacy writer can replace a dataset without publishing
                // the outgoing name table. Never rebind from a cached name.
                None => prior.hook_catalog.is_none() && prior.dataset_id == next.dataset_id,
            };
            if !known {
                return Err(ElmdbError::new(
                    ErrorCode::DataReplaced,
                    "missing catalog transition. Unregister typed hooks before adopting and register them again",
                ));
            }
            Ok(())
        })
    }

    /// Transfers all registered Rust `beforeCommit` hooks from `old` into `self` during an
    /// in-place whole-DB replacement / clear / reset reload so hooks are never silently dropped.
    ///
    /// Releases `old.hooks` before acquiring `self.hooks` so both engines sharing the same
    /// `LockScopeId` never violate debug `MetaLock` non-reentrancy checks.
    pub fn take_hooks_from(&self, old: &Self) {
        let (next_id, mut hooks) = {
            let mut src = old.hooks.lock();
            (src.next_id, std::mem::take(&mut src.hooks))
        };
        let (prior, next) = (old.schema(), self.schema());
        for registration in &mut hooks {
            registration.filter.rebind(&prior, &next);
        }
        let mut dst = self.hooks.lock();
        dst.next_id = next_id;
        dst.hooks = hooks;
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    pub fn clock(&self) -> &C {
        &self.clock
    }

    /// Returns the currently cached `Arc<CompiledSchema>`.
    pub fn schema(&self) -> Arc<CompiledSchema> {
        Arc::clone(&self.schema_state.read().schema)
    }

    /// Registers a synchronous `beforeCommit` hook filtered by `TypeMask`; returns its unregister ID.
    pub fn register_before_commit(&self, hook: BeforeCommitHook<S, C>) -> u64 {
        let mut reg = self.hooks.lock();
        let id = reg.next_id;
        reg.next_id += 1;
        reg.hooks.push(RegisteredHook { id, filter: HookFilter::new(hook.wants), callback: hook.callback });
        id
    }

    pub fn unregister_before_commit(&self, id: u64) -> bool {
        let mut reg = self.hooks.lock();
        let before = reg.hooks.len();
        reg.hooks.retain(|h| h.id != id);
        reg.hooks.len() != before
    }

    pub fn has_matching_hooks(&self, touched: &TypeMask) -> bool {
        self.has_matching_hooks_in_schema(&self.schema(), touched)
    }

    pub fn has_matching_hooks_in_schema(&self, schema: &CompiledSchema, touched: &TypeMask) -> bool {
        self.hooks.lock().hooks.iter_mut().any(|h| h.filter.resolve(schema).intersects(touched))
    }

    pub fn has_any_hooks(&self) -> bool {
        !self.hooks.lock().hooks.is_empty()
    }

    /// Returns the union of all `TypeMask`s registered across Rust `beforeCommit` hooks
    /// (`TypeMask::empty()` when no Rust hooks are registered).
    pub fn hook_type_mask(&self) -> TypeMask {
        let schema = self.schema();
        let mut reg = self.hooks.lock();
        let mut mask = TypeMask::empty();
        for h in &mut reg.hooks {
            mask.union_with(h.filter.resolve(&schema));
        }
        mask
    }

    /// Flushes all committed writes to stable storage.
    pub fn sync(&self) -> Result<()> {
        self.store.sync()?;
        Ok(())
    }

    pub(super) fn begin_write_txn(&self) -> Result<EngineWriteTxn<S>> {
        if self.read_only {
            return Err(StorageError::ReadOnly.into());
        }
        let guard = self.writer_lock.lock_arc();
        let txn = self.store.begin_write()?;
        Ok(EngineWriteTxn { txn, _writer_guard: guard })
    }

    pub(super) fn begin_lazy_write_txn(&self) -> Result<EngineWriteTxn<S>> {
        if self.read_only {
            return Err(StorageError::ReadOnly.into());
        }
        let guard = self.writer_lock.lock_arc();
        let txn = self.store.begin_lazy_write()?;
        Ok(EngineWriteTxn { txn, _writer_guard: guard })
    }
}

pub(super) fn validate_meta_format<R: KvRead>(txn: &R, meta_db: SubDbHandle) -> Result<()> {
    let magic = txn
        .get(meta_db, META_FORMAT_MAGIC_KEY)?
        .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "database meta is missing elmdb format_magic"))?;
    if magic.as_ref() != DB_FORMAT_MAGIC {
        return Err(ElmdbError::new(
            ErrorCode::Corrupted,
            format!("unrecognized elmdb format_magic ({} bytes)", magic.len()),
        ));
    }
    let ver_bytes = txn
        .get(meta_db, META_FORMAT_VERSION_KEY)?
        .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "database meta is missing elmdb format_version"))?;
    let ver_arr: [u8; 4] = ver_bytes
        .as_ref()
        .try_into()
        .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "corrupt elmdb format_version length"))?;
    let ver = u32::from_le_bytes(ver_arr);
    if ver != DB_FORMAT_VERSION {
        return Err(ElmdbError::new(
            ErrorCode::WrongFormat,
            format!("unsupported elmdb database format_version {ver} (expected {DB_FORMAT_VERSION})"),
        ));
    }
    Ok(())
}

pub(super) const SYSTEM_SUBDB_SPECS: &[(&str, DbFlags)] = &[
    ("meta", DbFlags::DEFAULT),
    ("ext_id", DbFlags::DEFAULT),
    ("entities", DbFlags::INTEGER_KEY),
    ("blobs", DbFlags::DEFAULT),
    ("relations", DbFlags::INTEGER_KEY),
    ("embeddings", DbFlags::DEFAULT),
    ("sequences", DbFlags::DEFAULT),
    ("adj", DbFlags::DEFAULT),
];

/// Number of fixed system sub-DBs opened by `SystemDbs` (8).
pub const SYSTEM_DB_COUNT: usize = SYSTEM_SUBDB_SPECS.len();

pub(super) fn open_subdb_ro_or_corrupt<R: KvRead>(ro: &R, name: &str, flags: DbFlags) -> Result<Option<SubDbHandle>> {
    match ro.open_subdb_ro(name, flags) {
        Ok(handle) => Ok(handle),
        Err(StorageError::InvalidState(msg)) => Err(ElmdbError::new(
            ErrorCode::Corrupted,
            format!("incompatible or non-elmdb system sub-DB '{name}': {msg}"),
        )),
        Err(err) => Err(err.into()),
    }
}

pub(super) fn finish_open_under_write_lock<S: KvStore>(
    store: &S,
    writer_lock: &WriterLock<()>,
) -> Result<(SystemDbs, CompiledSchema, bool)> {
    let _guard = writer_lock.lock();
    let mut txn = store.begin_write()?;
    if txn.open_subdb_existing("meta", DbFlags::DEFAULT)?.is_some() {
        // Another opener committed between our RO check and `begin_write()`.
        // Drop the write txn untouched, then validate read-only.
        drop(txn);
        drop(_guard);
        return open_existing_db_ro(store)?.ok_or_else(|| {
            ElmdbError::new(ErrorCode::Corrupted, "concurrently initialized database is missing elmdb metadata")
        });
    }
    // The earlier read may predate a different consumer's first commit. Check the
    // writer's own base before creating even a single system tree.
    if txn.started_non_empty()? {
        return Err(foreign_database());
    }
    let dbs = SystemDbs::open_or_create(&mut txn)?;
    txn.put(dbs.meta, META_FORMAT_MAGIC_KEY, DB_FORMAT_MAGIC)?;
    txn.put(dbs.meta, META_FORMAT_VERSION_KEY, &DB_FORMAT_VERSION.to_le_bytes())?;
    let mut empty = CompiledSchema::empty();
    getrandom::fill(&mut empty.dataset_id)
        .map_err(|e| ElmdbError::new(ErrorCode::Internal, format!("cannot initialize dataset ID: {e}")))?;
    txn.put(dbs.meta, b"dataset_id", &empty.dataset_id)?;
    let encoded = serde_json::to_vec(&empty).map_err(|e| ElmdbError::new(ErrorCode::Internal, e.to_string()))?;
    txn.put(dbs.meta, META_SCHEMA_KEY, &encoded)?;
    txn.put(dbs.meta, META_SCHEMA_EPOCH_KEY, &empty.epoch.to_le_bytes())?;
    let init_commit_seq = txn.commit_seq_override().unwrap_or(0);
    txn.put(dbs.meta, META_COMMIT_SEQ_KEY, &init_commit_seq.to_le_bytes())?;
    txn.put(dbs.meta, META_MAINT_SEQ_KEY, &0u64.to_le_bytes())?;
    txn.commit()?;
    Ok((dbs, empty, false))
}

fn foreign_database() -> ElmdbError {
    ElmdbError::new(ErrorCode::Corrupted, "directory contains a non-empty foreign database, not an elmdb database")
}

pub(super) fn open_existing_db_ro<S: KvStore>(store: &S) -> Result<Option<(SystemDbs, CompiledSchema, bool)>> {
    store.with_read(|ro| {
        let meta_db_opt = open_subdb_ro_or_corrupt(ro, "meta", DbFlags::DEFAULT)?;
        if let Some(meta_db) = meta_db_opt {
            validate_meta_format(ro, meta_db)?;
            let dbs = try_open_system_dbs_ro(ro)?.ok_or_else(|| {
                ElmdbError::new(ErrorCode::Corrupted, "database is missing required elmdb system tables")
            })?;
            let schema = load_schema(ro, &dbs)?;
            let has_staging = !read_staging_trees(ro, &dbs)?.is_empty();
            Ok(Some((dbs, schema, has_staging)))
        } else if store.has_user_trees(ro)? {
            Err(foreign_database())
        } else {
            Ok(None)
        }
    })
}

pub(super) fn try_open_system_dbs_ro<R: KvRead>(ro: &R) -> Result<Option<SystemDbs>> {
    let (
        Some(meta),
        Some(ext_id),
        Some(entities),
        Some(blobs),
        Some(relations),
        Some(embeddings),
        Some(sequences),
        Some(adj),
    ) = (
        open_subdb_ro_or_corrupt(ro, "meta", DbFlags::DEFAULT)?,
        open_subdb_ro_or_corrupt(ro, "ext_id", DbFlags::DEFAULT)?,
        open_subdb_ro_or_corrupt(ro, "entities", DbFlags::INTEGER_KEY)?,
        open_subdb_ro_or_corrupt(ro, "blobs", DbFlags::DEFAULT)?,
        open_subdb_ro_or_corrupt(ro, "relations", DbFlags::INTEGER_KEY)?,
        open_subdb_ro_or_corrupt(ro, "embeddings", DbFlags::DEFAULT)?,
        open_subdb_ro_or_corrupt(ro, "sequences", DbFlags::DEFAULT)?,
        open_subdb_ro_or_corrupt(ro, "adj", DbFlags::DEFAULT)?,
    )
    else {
        return Ok(None);
    };
    Ok(Some(SystemDbs { meta, ext_id, entities, blobs, relations, embeddings, sequences, adj }))
}

pub(super) fn load_schema<R: KvRead>(txn: &R, dbs: &SystemDbs) -> Result<CompiledSchema> {
    let bytes = txn
        .get(dbs.meta, META_SCHEMA_KEY)?
        .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "missing meta schema"))?;
    let mut schema: CompiledSchema = serde_json::from_slice(&bytes)
        .map_err(|e| ElmdbError::new(ErrorCode::Corrupted, format!("corrupt meta schema: {e}")))?;
    // Earlier v3 databases have no dataset ID and keep the legacy zero identity.
    if let Some(id) = txn.get(dbs.meta, b"dataset_id")? {
        schema.dataset_id =
            id.as_ref().try_into().map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid dataset ID"))?;
    }
    schema.epoch = read_schema_epoch(txn, dbs)?;
    schema.replacement_epoch = read_generation(txn, dbs, b"replacement_epoch")?;
    if schema.replacement_epoch != 0
        && let Some(catalog) = txn.get(dbs.meta, elmdb_storage::hook_catalog::META_HOOK_CATALOG)?
    {
        schema.hook_catalog = Some(Arc::new(
            serde_json::from_slice(&catalog)
                .map_err(|e| ElmdbError::new(ErrorCode::Corrupted, format!("invalid hook catalog: {e}")))?,
        ));
    }
    // Before cursor_epoch was persisted the fingerprint included the physical fence.
    schema.cursor_epoch = read_optional_generation(txn, dbs, b"cursor_epoch")?.unwrap_or(schema.replacement_epoch);
    Ok(schema)
}

pub(super) fn read_staging_trees<R: KvRead>(txn: &R, dbs: &SystemDbs) -> Result<Vec<String>> {
    match txn.get(dbs.meta, META_STAGING_TREES_KEY)? {
        Some(bytes) => serde_json::from_slice(&bytes)
            .map_err(|e| ElmdbError::new(ErrorCode::Corrupted, format!("corrupt meta staging_trees: {e}"))),
        None => Ok(Vec::new()),
    }
}

pub(super) fn write_staging_trees<W: KvMut>(txn: &mut W, dbs: &SystemDbs, trees: &[String]) -> Result<()> {
    if trees.is_empty() {
        let _ = txn.del(dbs.meta, META_STAGING_TREES_KEY)?;
    } else {
        let bytes = serde_json::to_vec(trees).map_err(|e| ElmdbError::new(ErrorCode::Internal, e.to_string()))?;
        txn.put(dbs.meta, META_STAGING_TREES_KEY, &bytes)?;
    }
    Ok(())
}

pub(super) fn reclaim_staging_trees<W: KvMut>(
    txn: &mut W,
    dbs: &SystemDbs,
    live_schema: &CompiledSchema,
) -> Result<()> {
    let trees = read_staging_trees(txn, dbs)?;
    if trees.is_empty() {
        return Ok(());
    }
    for tree in &trees {
        if !live_schema.indexes.iter().any(|i| i.tree_name() == *tree) {
            let _ = txn.drop_subdb(tree)?;
        }
    }
    let _ = txn.del(dbs.meta, META_STAGING_TREES_KEY)?;
    Ok(())
}
