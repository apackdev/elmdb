use super::*;

pub(super) fn run_ro_loop(
    snap: &mut Snap<'_>,
    store: &HardwoodStore,
    snap_seq: Seq,
    queue: &Queue<RoCmd>,
) -> Option<ReplyTx<Result<(), StorageError>>> {
    let registry = store.registry();
    while let Some(cmd) = queue.recv() {
        match cmd {
            RoCmd::Get { db, key, reply } => {
                let txn = HardwoodSnapTxn::new(snap, registry, snap_seq);
                let res = txn.get(db, &key).map(|opt| opt.map(|v| v.into_owned()));
                reply.send(res);
            }
            RoCmd::GetMany { db, keys, reply } => {
                let txn = HardwoodSnapTxn::new(snap, registry, snap_seq);
                let mut out: Vec<Option<Vec<u8>>> = vec![None; keys.len()];
                let res = txn
                    .get_many_with::<_, StorageError>(db, &keys, |idx, opt_v| {
                        out[idx] = opt_v.map(<[u8]>::to_vec);
                        Ok(())
                    })
                    .map(|()| out);
                reply.send(res);
            }
            RoCmd::HwGet { tree, key, reply } => {
                crate::op_counts::record_hw_get(&tree);
                let res = snap.get(&tree, &key).map_err(|e| StorageError::from(HardwoodError::from(e)));
                reply.send(res);
            }
            RoCmd::HwScan { tree, range, reverse, limit, reply } => {
                reply.send(read_ahead(limit, |each| snap.scan_with(&tree, &range, reverse, each).map(drop)));
            }
            RoCmd::ResolveSubDb { db, reply } => {
                reply.send(registry.read().unwrap_or_else(|e| e.into_inner()).resolve(db));
            }
            RoCmd::Entries { db, reply } => {
                let txn = HardwoodSnapTxn::new(snap, registry, snap_seq);
                reply.send(txn.entries(db));
            }
            RoCmd::CountIn { db, start, end, reply } => {
                let txn = HardwoodSnapTxn::new(snap, registry, snap_seq);
                reply.send(txn.count_in(db, ref_bound(&start), ref_bound(&end)));
            }
            RoCmd::Rank { db, key, reply } => {
                let txn = HardwoodSnapTxn::new(snap, registry, snap_seq);
                reply.send(txn.rank(db, &key));
            }
            RoCmd::Select { db, n, reply } => {
                let txn = HardwoodSnapTxn::new(snap, registry, snap_seq);
                let res =
                    txn.select(db, n).map(|opt| opt.map(|inner| inner.map(|(k, v)| (k.into_owned(), v.into_owned()))));
                reply.send(res);
            }
            RoCmd::ScanRangeBounded { db, start, end, reverse, limit, reply } => {
                let txn = HardwoodSnapTxn::new(snap, registry, snap_seq);
                reply.send(txn.scan_range_bounded(db, ref_bound(&start), ref_bound(&end), reverse, limit));
            }
            RoCmd::OpenSubDbExisting { name, flags, reply } => {
                let txn = HardwoodSnapTxn::new(snap, registry, snap_seq);
                reply.send(txn.open_subdb_existing(&name, flags));
            }
            RoCmd::OpenSubDbRo { name, flags, reply } => {
                let txn = HardwoodSnapTxn::new(snap, registry, snap_seq);
                reply.send(txn.open_subdb_ro(&name, flags));
            }
            RoCmd::HasCatalog { reply } => {
                let txn = HardwoodSnapTxn::new(snap, registry, snap_seq);
                reply.send(txn.has_catalog());
            }
            RoCmd::RangesChangedSince { ranges, since, reply } => {
                let txn = HardwoodSnapTxn::new(snap, registry, snap_seq);
                reply.send(txn.ranges_changed_since(&ranges, since));
            }
            RoCmd::IsIntegerKey { db, reply } => {
                let txn = HardwoodSnapTxn::new(snap, registry, snap_seq);
                reply.send(txn.is_integer_key(db));
            }
            RoCmd::ChangedSince { type_ids, position, upper_seq, limit, reply } => {
                reply.send(store.feed_unreadable_through(&position).and_then(|unreadable| {
                    changed_since_snap(snap, &type_ids, &position, upper_seq, limit, unreadable)
                }));
            }
            RoCmd::ReadCursor { name, reply } => {
                reply.send(read_cursor_snap(snap, &name));
            }
            RoCmd::ListCursorsForDump { reply } => {
                reply.send(list_cursors_for_dump_snap(snap));
            }
            RoCmd::EndRead { reply } => return reply,
        }
    }
    None
}

#[allow(clippy::too_many_arguments)]
pub(super) fn run_write_loop(
    tx: &mut Tx<'_, '_>,
    registry: &RwLock<SubDbRegistry>,
    overlay: &mut WriteSubDbOverlay,
    reads_from: u64,
    commit_seq: u64,
    trimmed_through: Option<Seq>,
    depth: u32,
    issued: &mut u64,
    failed: &mut Option<UnitPoison>,
    queue: &Queue<WriteCmd>,
) -> Result<WriteLoopExit, WriteLoopErr> {
    while let Some(cmd) = queue.recv() {
        if let Some(why) = failed.as_ref()
            && !cmd.undoes()
        {
            cmd.refuse(why);
            continue;
        }
        match cmd {
            WriteCmd::Get { db, key, reply } => {
                let ov = std::mem::take(overlay);
                let txn = HardwoodWriteTxn::with_txnid_and_overlay(tx, registry, ov, commit_seq);
                let res = txn.get(db, &key).map(|opt| opt.map(|v| v.into_owned()));
                *overlay = txn.into_overlay();
                reply.send(res);
            }
            WriteCmd::GetMany { db, keys, reply } => {
                let ov = std::mem::take(overlay);
                let txn = HardwoodWriteTxn::with_txnid_and_overlay(tx, registry, ov, commit_seq);
                let mut out: Vec<Option<Vec<u8>>> = vec![None; keys.len()];
                let res = txn
                    .get_many_with::<_, StorageError>(db, &keys, |idx, opt_v| {
                        out[idx] = opt_v.map(<[u8]>::to_vec);
                        Ok(())
                    })
                    .map(|()| out);
                *overlay = txn.into_overlay();
                reply.send(res);
            }
            WriteCmd::HwGet { tree, key, reply } => {
                crate::op_counts::record_hw_get(&tree);
                let res = tx.get(&tree, &key).map_err(|e| StorageError::from(HardwoodError::from(e)));
                reply.send(res);
            }
            WriteCmd::HwScan { tree, range, reverse, limit, reply } => {
                reply.send(read_ahead(limit, |each| tx.scan_with(&tree, &range, reverse, each).map(drop)));
            }
            WriteCmd::ResolveSubDb { db, reply } => {
                reply.send(overlay.resolve_arc_with_registry(registry, db).map(|(t, f)| (t.to_vec(), f)));
            }
            WriteCmd::Entries { db, reply } => {
                let ov = std::mem::take(overlay);
                let txn = HardwoodWriteTxn::with_txnid_and_overlay(tx, registry, ov, commit_seq);
                let res = txn.entries(db);
                *overlay = txn.into_overlay();
                reply.send(res);
            }
            WriteCmd::CountIn { db, start, end, reply } => {
                let ov = std::mem::take(overlay);
                let txn = HardwoodWriteTxn::with_txnid_and_overlay(tx, registry, ov, commit_seq);
                let res = txn.count_in(db, ref_bound(&start), ref_bound(&end));
                *overlay = txn.into_overlay();
                reply.send(res);
            }
            WriteCmd::Rank { db, key, reply } => {
                let ov = std::mem::take(overlay);
                let txn = HardwoodWriteTxn::with_txnid_and_overlay(tx, registry, ov, commit_seq);
                let res = txn.rank(db, &key);
                *overlay = txn.into_overlay();
                reply.send(res);
            }
            WriteCmd::Select { db, n, reply } => {
                let ov = std::mem::take(overlay);
                let txn = HardwoodWriteTxn::with_txnid_and_overlay(tx, registry, ov, commit_seq);
                let res =
                    txn.select(db, n).map(|opt| opt.map(|inner| inner.map(|(k, v)| (k.into_owned(), v.into_owned()))));
                *overlay = txn.into_overlay();
                reply.send(res);
            }
            WriteCmd::ScanRangeBounded { db, start, end, reverse, limit, reply } => {
                let ov = std::mem::take(overlay);
                let txn = HardwoodWriteTxn::with_txnid_and_overlay(tx, registry, ov, commit_seq);
                let res = txn.scan_range_bounded(db, ref_bound(&start), ref_bound(&end), reverse, limit);
                *overlay = txn.into_overlay();
                reply.send(res);
            }
            WriteCmd::StartedNonEmpty { reply } => {
                reply.send(tx.started_with_user_trees().map_err(HardwoodError::from));
            }
            WriteCmd::OpenSubDbExisting { name, flags, reply } => {
                let ov = std::mem::take(overlay);
                let txn = HardwoodWriteTxn::with_txnid_and_overlay(tx, registry, ov, commit_seq);
                let res = txn.open_subdb_existing(&name, flags);
                *overlay = txn.into_overlay();
                reply.send(res);
            }
            WriteCmd::OpenSubDb { name, flags, reply } => {
                let ov = std::mem::take(overlay);
                let mut txn = HardwoodWriteTxn::with_txnid_and_overlay(tx, registry, ov, commit_seq);
                let res = txn.open_subdb(&name, flags);
                *overlay = txn.into_overlay();
                reply.send(res);
            }
            WriteCmd::IsIntegerKey { db, reply } => {
                reply.send(overlay.resolve_arc_with_registry(registry, db).map(|(_, f)| f.integer_key));
            }
            WriteCmd::Apply { writes, reply } => {
                let res = apply_deferred(tx, &writes);
                if let Err(err) = &res {
                    *failed = Some(UnitPoison::from_hardwood_error(err));
                }
                if let Some(reply) = reply {
                    reply.send(res.map_err(StorageError::from));
                }
            }
            WriteCmd::PutNoOverwrite { db, key, val, reply } => {
                let ov = std::mem::take(overlay);
                let mut txn = HardwoodWriteTxn::with_txnid_and_overlay(tx, registry, ov, commit_seq);
                let res = txn.put_no_overwrite(db, &key, &val);
                *overlay = txn.into_overlay();
                reply.send(res);
            }
            WriteCmd::Del { db, key, reply } => {
                let ov = std::mem::take(overlay);
                let mut txn = HardwoodWriteTxn::with_txnid_and_overlay(tx, registry, ov, commit_seq);
                let res = txn.del(db, &key);
                *overlay = txn.into_overlay();
                reply.send(res);
            }
            WriteCmd::Truncate { db, reply } => {
                let ov = std::mem::take(overlay);
                let mut txn = HardwoodWriteTxn::with_txnid_and_overlay(tx, registry, ov, commit_seq);
                let res = txn.truncate(db);
                *overlay = txn.into_overlay();
                reply.send(res);
            }
            WriteCmd::DropSubDb { name, reply } => {
                let ov = std::mem::take(overlay);
                let mut txn = HardwoodWriteTxn::with_txnid_and_overlay(tx, registry, ov, commit_seq);
                let res = txn.drop_subdb(&name);
                *overlay = txn.into_overlay();
                reply.send(res);
            }
            WriteCmd::DeleteRange { db, start, end, reply } => {
                let ov = std::mem::take(overlay);
                let mut txn = HardwoodWriteTxn::with_txnid_and_overlay(tx, registry, ov, commit_seq);
                let res = txn.delete_range(db, ref_bound(&start), ref_bound(&end));
                *overlay = txn.into_overlay();
                reply.send(res);
            }
            WriteCmd::BeginSavepoint { reply } => {
                let ov_mark = overlay.checkpoint();
                let next_depth = depth + 1;
                match tx.unit(|inner_tx| {
                    reply.send(Ok(next_depth));
                    run_write_loop(
                        inner_tx,
                        registry,
                        overlay,
                        reads_from,
                        commit_seq,
                        trimmed_through,
                        next_depth,
                        issued,
                        failed,
                        queue,
                    )
                }) {
                    Ok(WriteLoopExit::CommitSavepoint(sp_reply)) => {
                        sp_reply.send(Ok(()));
                    }
                    Ok(WriteLoopExit::CommitRoot(root_reply)) => {
                        overlay.rollback_to(ov_mark);
                        root_reply.send(Err(StorageError::SavepointMismatch { expected: 0, actual: next_depth }));
                        return Err(WriteLoopErr::AbortRoot);
                    }
                    Err(WriteLoopErr::AbortSavepoint(sp_reply)) => {
                        overlay.rollback_to(ov_mark);
                        sp_reply.send(Ok(()));
                    }
                    Err(WriteLoopErr::AbortRoot) => {
                        overlay.rollback_to(ov_mark);
                        return Err(WriteLoopErr::AbortRoot);
                    }
                    Err(WriteLoopErr::Hardwood(err)) => {
                        overlay.rollback_to(ov_mark);
                        return Err(WriteLoopErr::Hardwood(err));
                    }
                }
            }
            WriteCmd::CommitSavepoint { reply } => {
                if depth == 0 {
                    reply.send(Err(StorageError::SavepointMismatch { expected: 1, actual: 0 }));
                    continue;
                }
                return Ok(WriteLoopExit::CommitSavepoint(reply));
            }
            WriteCmd::AbortSavepoint { reply } => {
                if depth == 0 {
                    reply.send(Err(StorageError::SavepointMismatch { expected: 1, actual: 0 }));
                    continue;
                }
                // No savepoint opens or closes over a failed write, so the failure is of this one.
                *failed = None;
                return Err(WriteLoopErr::AbortSavepoint(reply));
            }
            WriteCmd::CommitRoot { reply } => {
                if depth != 0 {
                    reply.send(Err(StorageError::SavepointMismatch { expected: 0, actual: depth }));
                    continue;
                }
                return Ok(WriteLoopExit::CommitRoot(reply));
            }
            #[cfg(test)]
            WriteCmd::Panic => std::panic::resume_unwind(Box::new("in a write")),
            WriteCmd::AbortRoot => {
                return Err(WriteLoopErr::AbortRoot);
            }
            WriteCmd::ChangedSince { type_ids, position, upper_seq, limit, reply } => {
                reply.send(changed_since_tx(tx, &type_ids, &position, upper_seq, limit, trimmed_through));
            }
            WriteCmd::ReadCursor { name, reply } => {
                reply.send(read_cursor_tx(tx, &name));
            }
            WriteCmd::AdvanceCursor { name, expected, spec, reply } => {
                reply.send(advance_cursor_in_unit(tx, &name, expected.as_ref(), &spec, issued));
            }
            WriteCmd::ResetCursor { name, reply } => {
                reply.send(reset_cursor_tx(tx, &name));
            }
            WriteCmd::WriteFeedEntries { commit_seq, entries, reply } => {
                reply.send(write_feed_entries_tx(tx, commit_seq, &entries));
            }
            WriteCmd::PruneFeedToActiveCursors { reply } => {
                reply.send(prune_feed_to_active_cursors_tx(tx));
            }
            WriteCmd::MarkMaintains { reply } => {
                reply.send(tx.maintains().map_err(HardwoodError::from));
            }
            WriteCmd::EnsureWriteUpgraded { reply } => {
                reply.send(Ok((reads_from, commit_seq)));
            }
            WriteCmd::CheckPoison { reply } => {
                reply.send(None);
            }
            WriteCmd::ReplaceSubDbSorted { db, stream, reply } => {
                reply.send(bulk_load_sorted_tx(tx, registry, overlay, db, &stream));
            }
            WriteCmd::Holds { seq, reply } => {
                let res = (|| -> Result<(bool, u64, u64), HardwoodError> {
                    let rf = seq_to_js_safe(tx.reads_from()?)?;
                    let tx_seq = tx.seq()?;
                    let cseq = seq_to_js_safe(tx_seq)?;
                    let held = seq != tx_seq && tx.holds(seq)?;
                    Ok((held, rf, cseq))
                })();
                reply.send(res);
            }
        }
    }
    Err(WriteLoopErr::AbortRoot)
}

pub(super) struct ActorStartupInfo {
    pub(super) canonical_dir: PathBuf,
    pub(super) open_report: HardwoodOpenReport,
    pub(super) was_fresh: bool,
    pub(super) page_size: u32,
    pub(super) wake_shared: Arc<WakeShared>,
    pub(super) registry: Arc<RwLock<SubDbRegistry>>,
    pub(super) known_trimmed_through: Arc<Mutex<Option<Seq>>>,
    pub(super) durability_sync_count: Arc<AtomicU64>,
    pub(super) durability_worker: Arc<Mutex<Option<DurabilityWorker>>>,
    pub(super) readers: Arc<ReaderPool>,
    pub(super) questions: Arc<LockedQuestions>,
    pub(super) newest_shown: Arc<NewestShown>,
}

/// Ensures that any exit from `run_actor_thread` (normal shutdown OR panic unwind) marks
/// `closed = true` and `cmd_queue` closed, stops the reader threads and signals `shutdown_done`.
pub(super) struct ActorExitGuard {
    pub(super) cmd_queue: Arc<Queue<ActorCmd>>,
    pub(super) closed: Arc<AtomicBool>,
    pub(super) shutdown_done: Arc<(Mutex<bool>, Condvar)>,
    pub(super) readers: Option<(Arc<ReaderPool>, Arc<LockedQuestions>)>,
}

impl Drop for ActorExitGuard {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::Release);
        let _ = self.cmd_queue.close_and_drain();
        // `shutdown_done` says that no thread has the database open.
        if let Some((readers, questions)) = self.readers.take() {
            readers.shutdown();
            questions.shutdown();
        }
        let (mu, cv) = &*self.shutdown_done;
        let mut done = mu.lock().unwrap_or_else(|e| e.into_inner());
        *done = true;
        cv.notify_all();
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn run_actor_thread(
    dir: PathBuf,
    read_only: bool,
    existing_only: bool,
    feed_cap_segments: Option<u64>,
    test_no_sync: bool,
    cmd_queue: Arc<Queue<ActorCmd>>,
    closed: Arc<AtomicBool>,
    shutdown_done: Arc<(Mutex<bool>, Condvar)>,
    epoch_gen: Arc<AtomicU64>,
    startup_reply: ReplyTx<Result<ActorStartupInfo, StorageError>>,
) {
    let mut exit_guard = ActorExitGuard { cmd_queue: Arc::clone(&cmd_queue), closed, shutdown_done, readers: None };

    // Check `read_only` / `existing_only` empty/missing directory (following directory symlinks) before
    // opening so `NO_DATABASE` is returned without creating any files (`api-decisions.md` §4 & `apack-contract.spec.ts`).
    let data_existed = dir.join("data").exists();
    if read_only || existing_only {
        match std::fs::symlink_metadata(&dir) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                startup_reply.send(Err(StorageError::NoDatabase(format!(
                    "database directory '{}' does not exist",
                    dir.display()
                ))));
                return;
            }
            Ok(_) => {
                if let Ok(meta) = std::fs::metadata(&dir)
                    && meta.is_dir()
                {
                    let has_data = std::fs::symlink_metadata(dir.join("data")).is_ok();
                    let has_lmdb = std::fs::symlink_metadata(dir.join("data.mdb")).is_ok();
                    if !has_data && !has_lmdb {
                        startup_reply.send(Err(StorageError::NoDatabase(format!(
                            "directory '{}' does not contain a database",
                            dir.display()
                        ))));
                        return;
                    }
                }
            }
            _ => {}
        }
    }

    let store = if read_only {
        HardwoodStore::open_read_only(&dir)
    } else {
        let hw_options = store_options(feed_cap_segments, test_no_sync);
        let mode = if existing_only { OpenMode::OpenExisting } else { OpenMode::OpenOrCreate };
        HardwoodStore::open_with_mode_options_and_no_sync(&dir, mode, hw_options, test_no_sync)
    };
    let store = match store {
        Ok(s) => s,
        Err(err) => {
            startup_reply.send(Err(StorageError::from(err)));
            return;
        }
    };
    let source = ReaderSource {
        dir: store.dir().to_path_buf(),
        read_only,
        feed_cap_segments,
        test_no_sync,
        registry: Arc::clone(store.registry()),
        known_trimmed_through: store.known_trimmed_through_handle(),
        last_reading: Arc::clone(store.last_reading()),
        epoch_gen: Arc::clone(&epoch_gen),
        newest_shown: Arc::default(),
    };
    let newest_shown = Arc::clone(&source.newest_shown);
    let readers = ReaderPool::new(source.clone(), MAX_READER_THREADS);
    let questions = Arc::new(LockedQuestions::new(source));
    exit_guard.readers = Some((Arc::clone(&readers), Arc::clone(&questions)));
    let wake_shared = store.wake_shared_handle();
    let info = ActorStartupInfo {
        canonical_dir: store.dir().to_path_buf(),
        open_report: store.open_report(),
        was_fresh: !data_existed,
        page_size: store.page_size(),
        wake_shared: Arc::clone(&wake_shared),
        registry: Arc::clone(store.registry()),
        known_trimmed_through: store.known_trimmed_through_handle(),
        durability_sync_count: store.durability_sync_count_handle(),
        durability_worker: store.durability_worker_handle(),
        readers: Arc::clone(&readers),
        questions,
        newest_shown,
    };
    startup_reply.send(Ok(info));

    // Rolling back the root restores the persisted cursor counter, too.
    // Keep one issuance floor for every eager and lazy unit on this actor.
    let mut issued_cursor_rev = 0;
    // Raw Hardwood handles must not treat a foreign tree named "feed" as elmdb
    // data. Only the validated facade enables this countdown. It runs between
    // units on the existing owner thread, with no idle timer or worker to join.
    const FEED_MAINTENANCE_INTERVAL: u16 = 256;
    const UNPINNED_FEED_MAX_ROWS: u64 = 65_536;
    let mut writes_until_prune = 0;
    while let Some(cmd) = cmd_queue.recv() {
        let mut published = false;
        match cmd {
            ActorCmd::BeginWrite { unit_queue, reply } => {
                let _close = CloseOnExit(&unit_queue);
                if read_only {
                    reply.send(Err(StorageError::ReadOnly));
                    continue;
                }
                let trimmed = store.known_trimmed_through();
                let registry = store.registry();
                let mut overlay = WriteSubDbOverlay::new();
                let mut start_reply = Some(reply);
                let mut commit_reply_slot: Option<ReplyTx<Result<CommitReceipt, StorageError>>> = None;

                let write_res = store.write(|tx| {
                    let base = tx.reads_from()?;
                    let reads_from = seq_to_js_safe(base)?;
                    let next = tx_commit_seq(tx)?;
                    let commit_seq = seq_to_js_safe(next)?;
                    if let Some(r) = start_reply.take() {
                        r.send(Ok(WriteStartInfo {
                            phase: elmdb_storage::UnitPhase::Writing { reads_from, commit_seq },
                        }));
                    }
                    match run_write_loop(
                        tx,
                        registry,
                        &mut overlay,
                        reads_from,
                        commit_seq,
                        trimmed,
                        0,
                        &mut issued_cursor_rev,
                        &mut None,
                        &unit_queue,
                    )? {
                        WriteLoopExit::CommitRoot(cr) => {
                            commit_reply_slot = Some(cr);
                            Ok(base)
                        }
                        WriteLoopExit::CommitSavepoint(sp) => {
                            sp.send(Err(StorageError::SavepointMismatch { expected: 1, actual: 0 }));
                            Err(WriteLoopErr::AbortRoot)
                        }
                    }
                });

                match write_res {
                    Ok((base, commit)) => {
                        published = commit.seq > base;
                        if !overlay.is_empty() {
                            registry.write().unwrap_or_else(|e| e.into_inner()).commit_overlay(overlay);
                        }
                        if let Some(cr) = commit_reply_slot.take() {
                            match seq_to_js_safe(commit.seq) {
                                Ok(txnid) => cr.send(Ok(CommitReceipt { txnid })),
                                Err(err) => cr.send(Err(StorageError::from(err))),
                            }
                        }
                    }
                    Err(WriteLoopErr::AbortRoot) => {
                        if let Some(cr) = commit_reply_slot.take() {
                            cr.send(Err(StorageError::Closed));
                        }
                    }
                    Err(WriteLoopErr::AbortSavepoint(sp)) => {
                        sp.send(Err(StorageError::SavepointMismatch { expected: 1, actual: 0 }));
                    }
                    Err(WriteLoopErr::Hardwood(err)) => {
                        let se = StorageError::from(err);
                        if let Some(sr) = start_reply.take() {
                            sr.send(Err(se));
                        } else if let Some(cr) = commit_reply_slot.take() {
                            cr.send(Err(se));
                        }
                    }
                }
            }
            ActorCmd::BeginLazyUnit { unit_queue, reply } => {
                let _close = CloseOnExit(&unit_queue);
                if read_only {
                    reply.send(Err(StorageError::ReadOnly));
                    continue;
                }
                published = run_lazy_unit_loop(&store, &unit_queue, reply, &mut issued_cursor_rev);
            }
            ActorCmd::Committed { reply } => {
                reply.send(store.committed());
            }
            ActorCmd::Durable { seq, reply } => {
                reply.send(store.durable(seq));
            }
            ActorCmd::SyncCommitted { reply } => {
                if read_only {
                    reply.send(Err(StorageError::ReadOnly));
                    continue;
                }
                let res = store.committed().and_then(|seq| store.wait_durable_strict(seq)).map_err(StorageError::from);
                reply.send(res);
            }
            ActorCmd::SyncOwnCommits { seq } => store.sync_own_commits(seq),
            ActorCmd::SyncOwn { reply } => {
                let synced = store.sync_newest_own_commit();
                reply.send(synced.map_err(StorageError::from));
            }
            ActorCmd::SyncSeq { seq, reply } => {
                if read_only {
                    reply.send(Err(StorageError::ReadOnly));
                    continue;
                }
                let res = store.wait_durable_strict(seq).map_err(StorageError::from);
                reply.send(res);
            }
            ActorCmd::ReplaceWithDir { source_dir, validate, reply } => {
                if read_only {
                    reply.send(Err(HardwoodError::ReadOnly));
                    continue;
                }
                let _paused = readers.pause();
                let res = match validate {
                    Some(v) => store.replace_with_dir_validated(&source_dir, &[], v),
                    None => store.replace_with_dir(&source_dir, &[]),
                };
                reply.send(res);
            }
            ActorCmd::ClearWithMeta { preserve_trees, preserve_meta_keys, reply } => {
                if read_only {
                    reply.send(Err(HardwoodError::ReadOnly));
                    continue;
                }
                let _paused = readers.pause();
                let pt_refs: Vec<&[u8]> = preserve_trees.iter().map(Vec::as_slice).collect();
                let pm_refs: Vec<&[u8]> = preserve_meta_keys.iter().map(Vec::as_slice).collect();
                reply.send(store.clear_with_meta(&pt_refs, &pm_refs, &[]));
            }
            ActorCmd::ResetAll { reply } => {
                if read_only {
                    reply.send(Err(HardwoodError::ReadOnly));
                    continue;
                }
                let _paused = readers.pause();
                reply.send(store.reset(&[]));
            }
            ActorCmd::ReplacedElsewhere { reply } => {
                let result = store.replaced_elsewhere();
                // A read-only probe reopens the snapshot before sampling the epoch.
                // Invalidate cached readers even if reading that metadata failed.
                if read_only {
                    epoch_gen.fetch_add(1, Ordering::Release);
                }
                reply.send(result);
            }
            ActorCmd::AdoptReplacement { epoch, reply } => {
                // The caller already invalidates its cached readers on both sides of adoption.
                let _paused = readers.pause();
                reply.send(store.adopt_replacement(epoch));
            }
            ActorCmd::ChangedSince { type_ids, position, limit, reply } => {
                reply.send(store.changed_since(&type_ids, &position, limit));
            }
            ActorCmd::ReadCursor { name, reply } => {
                let res = store.read(|snap| read_cursor_snap(snap, &name)).map(|(val, _)| val);
                reply.send(res);
            }
            ActorCmd::ResetCursorStandalone { name, reply } => {
                if read_only {
                    reply.send(Err(HardwoodError::ReadOnly));
                    continue;
                }
                let res = store
                    .write(|tx| {
                        let removed = reset_cursor_tx(tx, &name)?;
                        if removed {
                            prune_feed_to_active_cursors_tx(tx)?;
                        }
                        Ok::<_, HardwoodError>(removed)
                    })
                    .map(|(val, _)| val);
                published = matches!(res, Ok(true));
                reply.send(res);
            }
            ActorCmd::StartFeedMaintenance { defer, reply } => {
                if read_only {
                    reply.send(Err(StorageError::ReadOnly));
                } else if defer {
                    writes_until_prune = 1;
                    reply.send(Ok(()));
                } else {
                    let res = store.prune_unretained_feed_maint(Some(UNPINNED_FEED_MAX_ROWS));
                    wake_shared.note_feed_prune(&res);
                    if res.is_ok() {
                        writes_until_prune = FEED_MAINTENANCE_INTERVAL;
                    }
                    reply.send(res.map(|_| ()).map_err(StorageError::from));
                }
            }
            ActorCmd::PruneUnretainedFeedMaint { unpinned_max_rows, reply } => {
                if read_only {
                    reply.send(Ok(None));
                    continue;
                }
                let res = store.prune_unretained_feed_maint(unpinned_max_rows);
                wake_shared.note_feed_prune(&res);
                reply.send(res);
            }
            ActorCmd::OnFoundElsewhere { listener, reply } => {
                reply.send(store.on_found_elsewhere(listener));
            }
            ActorCmd::PollExternalChanges { reply } => {
                reply.send(store.poll_pending());
            }
            ActorCmd::Changes { after, reply } => {
                reply.send(store.journal_db().and_then(|db| Ok(store.last_reading().changes(db, after)?.known())));
            }
            ActorCmd::ChangeWindow { after, reply } => {
                reply.send(store.journal_db().and_then(|db| store.last_reading().window(db, after)));
            }
            ActorCmd::RefreshReadOnly { reply } => {
                let res = store.refresh_read_only().and_then(|()| store.committed());
                if res.is_ok() {
                    epoch_gen.fetch_add(1, Ordering::Release);
                }
                reply.send(res);
            }
            ActorCmd::Shutdown { reply } => {
                store.close();
                reply.send(());
                return;
            }
        }
        if published {
            wake_shared.note_checkpoint(store.checkpoint_failed());
        }
        if published && writes_until_prune > 0 {
            writes_until_prune -= 1;
            if writes_until_prune == 0 && !exit_guard.closed.load(Ordering::Acquire) {
                // The receipt is already delivered. A failure here cannot change
                // that outcome. Retry from a fresh snapshot at the next interval.
                writes_until_prune = FEED_MAINTENANCE_INTERVAL;
                wake_shared.note_feed_prune(&store.prune_unretained_feed_maint(Some(UNPINNED_FEED_MAX_ROWS)));
            }
        }
    }
    store.close();
}

pub(super) struct HardwoodActorHandle {
    pub(super) cmd_queue: Arc<Queue<ActorCmd>>,
    pub(super) thread: Mutex<Option<JoinHandle<()>>>,
    pub(super) shutdown_done: Arc<(Mutex<bool>, Condvar)>,
    pub(super) wake_shared: Arc<WakeShared>,
    pub(super) registry: Arc<RwLock<SubDbRegistry>>,
    pub(super) known_trimmed_through: Arc<Mutex<Option<Seq>>>,
    pub(super) durability_sync_count: Arc<AtomicU64>,
    pub(super) durability_worker: Arc<Mutex<Option<DurabilityWorker>>>,
    pub(super) readers: Arc<ReaderPool>,
    pub(super) questions: Arc<LockedQuestions>,
    pub(super) newest_shown: Arc<NewestShown>,
    pub(super) canonical_dir: PathBuf,
    pub(super) open_report: HardwoodOpenReport,
    pub(super) was_fresh: bool,
    pub(super) page_size: u32,
    pub(super) read_only: bool,
    pub(super) feed_cap_segments: Option<u64>,
    pub(super) test_no_sync: bool,
    pub(super) owner_thread: std::thread::ThreadId,
    pub(super) lock_scope: LockScopeId,
    pub(super) closed: Arc<AtomicBool>,
    pub(super) bounded_shutdown_attempted: AtomicBool,
    pub(super) epoch_gen: Arc<AtomicU64>,
}

impl HardwoodActorHandle {
    pub(super) fn is_actor_alive(&self) -> bool {
        self.thread.lock().unwrap_or_else(|e| e.into_inner()).as_ref().is_some_and(|h| !h.is_finished())
    }

    /// Returns `true` iff the unjoined actor `JoinHandle` is still present (`Some`) and the OS
    /// thread has already terminated (for example, forced OS thread teardown during Windows
    /// `ExitProcess` where `ActorExitGuard` destructors do not run). Returns `false` once another
    /// closer has taken `self.thread`, so concurrent `close()` callers wait on `*done`.
    fn is_actor_os_terminated(&self) -> bool {
        // mutant-skip: replace HardwoodActorHandle::is_actor_os_terminated -> bool with false
        // `ActorExitGuard` always sets `*done = true` on normal exit and panic unwind; `is_finished() && !*done`
        // is reachable only under OS-forced thread termination at process exit.
        self.thread.lock().unwrap_or_else(|e| e.into_inner()).as_ref().is_some_and(std::thread::JoinHandle::is_finished)
    }

    /// Settles as `Closed` the durability waits that `take` takes from the worker, with no lock held.
    fn fail_waits(&self, take: impl FnOnce(&DurabilityWorker) -> AbortedWaiters) {
        let taken = self.durability_worker.lock().unwrap_or_else(|e| e.into_inner()).as_ref().map(take);
        if let Some(taken) = taken {
            taken.fail_closed();
        }
    }

    pub(super) fn shutdown(&self, timeout: Option<Duration>) {
        self.shutdown_within(timeout, timeout.is_some());
    }

    /// With `abort_waits` the durability waits that no sync has begun for settle as `Closed` at once. Without it they
    /// get their last sync, and settle so only when the time is up.
    pub(super) fn shutdown_within(&self, timeout: Option<Duration>, abort_waits: bool) {
        // The final handle may be dropped by a callback. Queue shutdown and let
        // the actor join this worker after the callback has returned.
        let (timeout, abort_waits) =
            if in_store_callback(self.lock_scope) { (Some(Duration::ZERO), true) } else { (timeout, abort_waits) };
        if timeout.is_some() {
            self.bounded_shutdown_attempted.store(true, Ordering::Release);
        }
        self.closed.store(true, Ordering::Release);
        evict_thread_reader(self.lock_scope);
        end_active_actor_read_for_shutdown(self.lock_scope);
        end_active_actor_write_for_shutdown(self.lock_scope);
        let (tx, _rx) = oneshot();
        // Atomically enqueue `Shutdown` AND close `cmd_queue` under the same mutex.
        let _ = self.cmd_queue.send_and_close(ActorCmd::Shutdown { reply: tx });

        if abort_waits {
            // Bounded `close_with_timeout(Some(_))` extracts queued `waitDurable` callbacks under
            // the lock and fails them with `Closed` outside the mutex (`HIGH-R2-1`); graceful
            // `shutdown(None)` lets `elmdb-hw-owner`'s `HardwoodStore::close()` run the final sync
            // and join `DurabilityWorker` before signaling `shutdown_done`.
            self.fail_waits(DurabilityWorker::take_aborted_waiters);
        }

        // Wait on `shutdown_done` (signaled by `ActorExitGuard::drop` strictly AFTER `HardwoodStore`
        // has dropped on the actor thread, even across panics or a prior timed-out close).
        let (mu, cv) = &*self.shutdown_done;
        let mut done = mu.lock().unwrap_or_else(|e| e.into_inner());
        let deadline = timeout.and_then(|budget| std::time::Instant::now().checked_add(budget));
        let finished = match deadline {
            None => {
                while !*done {
                    if self.is_actor_os_terminated() {
                        break;
                    }
                    done = cv.wait(done).unwrap_or_else(|e| e.into_inner());
                }
                true
            }
            Some(dl) => {
                while !*done {
                    if self.is_actor_os_terminated() {
                        break;
                    }
                    let Some(rem) = dl.checked_duration_since(std::time::Instant::now()) else {
                        break;
                    };
                    if rem.is_zero() {
                        break;
                    }
                    let (next, res) = cv.wait_timeout(done, rem).unwrap_or_else(|e| e.into_inner());
                    done = next;
                    if res.timed_out() {
                        break;
                    }
                }
                // mutant-skip: replace \|\| with && in HardwoodActorHandle::shutdown_within
                // As above: `ActorExitGuard` sets `*done = true` unless OS terminated background threads.
                *done || self.is_actor_os_terminated()
            }
        };
        drop(done);
        if !finished && !abort_waits {
            self.fail_waits(DurabilityWorker::give_up);
        }
        if finished && let Some(join) = self.thread.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = join.join();
        }
    }
}

impl Drop for HardwoodActorHandle {
    fn drop(&mut self) {
        if self.bounded_shutdown_attempted.load(Ordering::Acquire) {
            // mutant-skip: replace \|\| with && in <impl Drop for HardwoodActorHandle>::drop
            // As above: `ActorExitGuard` sets `*done = true` unless OS terminated background threads.
            if (*self.shutdown_done.0.lock().unwrap_or_else(|e| e.into_inner()) || self.is_actor_os_terminated())
                && let Some(join) = self.thread.lock().unwrap_or_else(|e| e.into_inner()).take()
            {
                let _ = join.join();
            }
            return;
        }
        self.shutdown(None);
    }
}
