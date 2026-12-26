use super::*;

#[derive(Clone)]
pub(super) enum UnitPoison {
    Closed,
    DataReplaced { known_epoch: u64, current_epoch: u64 },
    WriteConflict(String),
    SnapshotExpired(String),
    SequenceRangeExceeded { epoch: u32 },
    StorageFull(String),
    Io { kind: std::io::ErrorKind, msg: String },
    Corrupted(String),
    WrongFormat(String),
    ValueTooLarge(String),
    InvalidArgument(String),
    Poisoned(String),
}

impl UnitPoison {
    pub(super) fn from_hardwood_error(err: &HardwoodError) -> Self {
        match err {
            HardwoodError::Closed => Self::Closed,
            HardwoodError::DataReplaced { known_epoch, current_epoch } => {
                Self::DataReplaced { known_epoch: *known_epoch, current_epoch: *current_epoch }
            }
            HardwoodError::WriteConflict(msg) => Self::WriteConflict(msg.clone()),
            HardwoodError::SnapshotExpired(msg) => Self::SnapshotExpired(msg.clone()),
            HardwoodError::SequenceRangeExceeded { epoch } => Self::SequenceRangeExceeded { epoch: *epoch },
            HardwoodError::StorageFull(msg) => Self::StorageFull(msg.clone()),
            HardwoodError::Io(io) => Self::Io { kind: io.kind(), msg: io.to_string() },
            HardwoodError::Corrupted(msg) => Self::Corrupted(msg.clone()),
            HardwoodError::WrongFormat(msg) => Self::WrongFormat(msg.clone()),
            HardwoodError::ValueTooLarge(msg) => Self::ValueTooLarge(msg.clone()),
            HardwoodError::InvalidArgument(msg) => Self::InvalidArgument(msg.clone()),
            other => Self::Poisoned(other.to_string()),
        }
    }

    pub(super) fn to_hardwood_error(&self) -> HardwoodError {
        match self {
            Self::Closed => HardwoodError::Closed,
            Self::DataReplaced { known_epoch, current_epoch } => {
                HardwoodError::DataReplaced { known_epoch: *known_epoch, current_epoch: *current_epoch }
            }
            Self::WriteConflict(msg) => HardwoodError::WriteConflict(msg.clone()),
            Self::SnapshotExpired(msg) => HardwoodError::SnapshotExpired(msg.clone()),
            Self::SequenceRangeExceeded { epoch } => HardwoodError::SequenceRangeExceeded { epoch: *epoch },
            Self::StorageFull(msg) => HardwoodError::StorageFull(msg.clone()),
            Self::Io { kind, msg } => HardwoodError::Io(std::io::Error::new(*kind, msg.clone())),
            Self::Corrupted(msg) => HardwoodError::Corrupted(msg.clone()),
            Self::WrongFormat(msg) => HardwoodError::WrongFormat(msg.clone()),
            Self::ValueTooLarge(msg) => HardwoodError::ValueTooLarge(msg.clone()),
            Self::InvalidArgument(msg) => HardwoodError::InvalidArgument(msg.clone()),
            Self::Poisoned(msg) => HardwoodError::Poisoned(msg.clone()),
        }
    }

    pub(super) fn to_storage_error(&self) -> StorageError {
        StorageError::from(self.to_hardwood_error())
    }
}

pub(super) enum LazyDoorErr<E> {
    Hardwood(hardwood::Error),
    Inner(E),
}

impl<E> From<hardwood::Error> for LazyDoorErr<E> {
    fn from(err: hardwood::Error) -> Self {
        Self::Hardwood(err)
    }
}

pub(super) fn classify_unit_refusal(store: &HardwoodStore, err: hardwood::Error) -> UnitPoison {
    if matches!(err, hardwood::Error::Changed | hardwood::Error::Expired)
        && let Ok(Some(current_epoch)) = store.replaced_elsewhere()
    {
        return UnitPoison::DataReplaced { known_epoch: store.known_replacement_epoch(), current_epoch };
    }
    let hw = HardwoodError::from(err);
    UnitPoison::from_hardwood_error(&hw)
}

/// Where to go back to for a savepoint.
#[derive(Clone, Copy)]
pub(super) struct SavepointMarks {
    hardwood: usize,
    overlay: usize,
    log: usize,
}

pub(super) struct LazyUnitState<'a> {
    pub(super) store: &'a HardwoodStore,
    pub(super) overlay: WriteSubDbOverlay,
    pub(super) unit: Option<Unit<'a>>,
    pub(super) snap_seq: Seq,
    pub(super) upgraded_reads_from: Option<u64>,
    pub(super) upgraded_commit_seq: Option<u64>,
    pub(super) reads_from_upgrade: Seq,
    pub(super) local_guard: Option<LocalCommitGuard>,
    pub(super) sp_marks: Vec<SavepointMarks>,
    pub(super) log: ChangeLog,
    pub(super) poison: Option<UnitPoison>,
    /// A deferred write failed. Unlike poison, aborting the savepoint it was in clears it.
    pub(super) failed: Option<UnitPoison>,
}

impl<'a> LazyUnitState<'a> {
    pub(super) fn abort_inner(&mut self) {
        if let Some(lg) = self.local_guard.take() {
            lg.clear_in_flight();
        }
        if let Some(u) = self.unit.take() {
            let _ = u.abort();
        }
        self.overlay = WriteSubDbOverlay::new();
    }

    pub(super) fn poison_with(&mut self, poison: UnitPoison) -> StorageError {
        let err = poison.to_storage_error();
        self.abort_inner();
        self.poison = Some(poison);
        err
    }

    pub(super) fn ensure_upgraded(&mut self) -> Result<(u64, u64), StorageError> {
        self.ensure_upgraded_hw().map_err(StorageError::from)
    }

    pub(super) fn ensure_upgraded_hw(&mut self) -> Result<(u64, u64), HardwoodError> {
        if let Some(ref p) = self.poison {
            return Err(p.to_hardwood_error());
        }
        if let (Some(rf), Some(cseq)) = (self.upgraded_reads_from, self.upgraded_commit_seq) {
            return Ok((rf, cseq));
        }
        let Some(u) = self.unit.as_mut() else {
            return Err(HardwoodError::Closed);
        };
        let store = self.store;
        let log = &mut self.log;
        match u.write(|tx| {
            let tx = &mut Tx::new(tx, log);
            let (base, next) = check_tx_seq_in_js_safe_range(tx).map_err(LazyDoorErr::Inner)?;
            store.check_replacement_fence_tx(tx).map_err(LazyDoorErr::Inner)?;
            tx.note_changes(store.last_reading().log_after(base));
            Ok::<_, LazyDoorErr<HardwoodError>>((base, next))
        }) {
            Ok((base, next)) => {
                let rf = match seq_to_js_safe(base) {
                    Ok(v) => v,
                    Err(err) => {
                        let _ = self.poison_with(UnitPoison::from_hardwood_error(&err));
                        return Err(err);
                    }
                };
                let cseq = match seq_to_js_safe(next) {
                    Ok(v) => v,
                    Err(err) => {
                        let _ = self.poison_with(UnitPoison::from_hardwood_error(&err));
                        return Err(err);
                    }
                };
                let lg = store.begin_local_commit_guard();
                lg.mark_in_flight(next);
                self.local_guard = Some(lg);
                self.snap_seq = next;
                self.reads_from_upgrade = base;
                self.upgraded_reads_from = Some(rf);
                self.upgraded_commit_seq = Some(cseq);
                Ok((rf, cseq))
            }
            Err(LazyDoorErr::Hardwood(hw_err)) => {
                // `Unit::writing` already transitioned `unit` to `Is::Ended` on `Changed` / `Expired`.
                let _ = self.unit.take().map(Unit::abort);
                let poison = classify_unit_refusal(store, hw_err);
                let err = poison.to_hardwood_error();
                let _ = self.poison_with(poison);
                Err(err)
            }
            Err(LazyDoorErr::Inner(err)) => {
                let poison = UnitPoison::from_hardwood_error(&err);
                let _ = self.poison_with(poison);
                Err(err)
            }
        }
    }

    pub(super) fn run_read<T, E>(
        &mut self,
        f: impl FnOnce(&mut Snap<'_>, &WriteSubDbOverlay) -> Result<T, E>,
    ) -> Result<T, E>
    where
        E: From<StorageError>,
    {
        if let Some(ref p) = self.poison {
            return Err(E::from(p.to_storage_error()));
        }
        let Some(u) = self.unit.as_mut() else {
            return Err(E::from(StorageError::Closed));
        };
        let overlay = &self.overlay;
        match u.read(|snap| {
            let out = f(snap, overlay).map_err(LazyDoorErr::Inner);
            crate::op_counts::record_reads(snap);
            out
        }) {
            Ok(v) => Ok(v),
            Err(LazyDoorErr::Hardwood(hw_err)) => {
                if matches!(hw_err, hardwood::Error::Expired | hardwood::Error::Changed) {
                    let _ = self.unit.take().map(Unit::abort);
                    let poison = classify_unit_refusal(self.store, hw_err);
                    Err(E::from(self.poison_with(poison)))
                } else {
                    Err(E::from(StorageError::from(HardwoodError::from(hw_err))))
                }
            }
            Err(LazyDoorErr::Inner(err)) => Err(err),
        }
    }

    pub(super) fn run_write_storage<T>(
        &mut self,
        f: impl FnOnce(&mut Tx<'_, '_>, &mut WriteSubDbOverlay, u64) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let (_rf, cseq) = self.ensure_upgraded()?;
        let Some(u) = self.unit.as_mut() else {
            return Err(StorageError::Closed);
        };
        let (overlay, log) = (&mut self.overlay, &mut self.log);
        match u.write(|tx| f(&mut Tx::new(tx, log), overlay, cseq).map_err(LazyDoorErr::Inner)) {
            Ok(v) => Ok(v),
            Err(LazyDoorErr::Hardwood(hw_err)) => Err(StorageError::from(HardwoodError::from(hw_err))),
            Err(LazyDoorErr::Inner(err)) => Err(err),
        }
    }

    pub(super) fn run_write_hw<T>(
        &mut self,
        f: impl FnOnce(&mut Tx<'_, '_>) -> Result<T, HardwoodError>,
    ) -> Result<T, HardwoodError> {
        if let Some(ref p) = self.poison {
            return Err(p.to_hardwood_error());
        }
        if self.upgraded_commit_seq.is_none() {
            let _ = self.ensure_upgraded_hw()?;
        }
        let Some(u) = self.unit.as_mut() else {
            return Err(HardwoodError::Closed);
        };
        let log = &mut self.log;
        match u.write(|tx| f(&mut Tx::new(tx, log)).map_err(LazyDoorErr::Inner)) {
            Ok(v) => Ok(v),
            Err(LazyDoorErr::Hardwood(hw_err)) => Err(HardwoodError::from(hw_err)),
            Err(LazyDoorErr::Inner(err)) => Err(err),
        }
    }
}

/// Returns true only when the unit actually published a write.
pub(super) fn run_lazy_unit_loop(
    store: &HardwoodStore,
    queue: &Queue<WriteCmd>,
    start_reply: ReplyTx<Result<WriteStartInfo, StorageError>>,
    issued: &mut u64,
) -> bool {
    let mut unit = match store.begin_unit() {
        Ok(u) => u,
        Err(err) => {
            start_reply.send(Err(StorageError::from(err)));
            return false;
        }
    };
    crate::op_counts::record_snapshot();
    let snap_seq = match unit.read(|snap| Ok::<_, HardwoodError>(snap.seq()?)) {
        Ok(s) => s,
        Err(err) => {
            let _ = unit.abort();
            start_reply.send(Err(StorageError::from(err)));
            return false;
        }
    };
    let read_seq = match seq_to_js_safe(snap_seq) {
        Ok(v) => v,
        Err(err) => {
            let _ = unit.abort();
            start_reply.send(Err(StorageError::from(err)));
            return false;
        }
    };
    start_reply.send(Ok(WriteStartInfo { phase: elmdb_storage::UnitPhase::Reading { read_seq } }));

    let registry = store.registry();
    let mut state = LazyUnitState {
        store,
        overlay: WriteSubDbOverlay::new(),
        unit: Some(unit),
        snap_seq,
        upgraded_reads_from: None,
        upgraded_commit_seq: None,
        reads_from_upgrade: Seq::NONE,
        local_guard: None,
        sp_marks: Vec::new(),
        log: ChangeLog::default(),
        poison: None,
        failed: None,
    };

    while let Some(cmd) = queue.recv() {
        if let Some(why) = &state.failed
            && !cmd.undoes()
        {
            cmd.refuse(why);
            continue;
        }
        match cmd {
            WriteCmd::Get { db, key, reply } => {
                let seq = state.snap_seq;
                let res = state.run_read(|snap, ov| {
                    let txn = HardwoodSnapTxn::new_with_overlay(snap, registry, ov, seq);
                    txn.get(db, &key).map(|opt| opt.map(|v| v.into_owned()))
                });
                reply.send(res);
            }
            WriteCmd::GetMany { db, keys, reply } => {
                let seq = state.snap_seq;
                let res = state.run_read(|snap, ov| {
                    let txn = HardwoodSnapTxn::new_with_overlay(snap, registry, ov, seq);
                    let mut out: Vec<Option<Vec<u8>>> = vec![None; keys.len()];
                    txn.get_many_with::<_, StorageError>(db, &keys, |idx, opt_v| {
                        out[idx] = opt_v.map(<[u8]>::to_vec);
                        Ok(())
                    })?;
                    Ok(out)
                });
                reply.send(res);
            }
            WriteCmd::HwGet { tree, key, reply } => {
                let res = state.run_read(|snap, _ov| {
                    crate::op_counts::record_hw_get(&tree);
                    snap.get(&tree, &key).map_err(|e| StorageError::from(HardwoodError::from(e)))
                });
                reply.send(res);
            }
            WriteCmd::HwScan { tree, range, reverse, limit, reply } => {
                let res = state.run_read(|snap, _ov| {
                    let rows = snap
                        .scan(&tree, &range, reverse, limit)
                        .map_err(|e| StorageError::from(HardwoodError::from(e)))?;
                    crate::op_counts::record_hw_scan(rows.len());
                    Ok(rows)
                });
                reply.send(res);
            }
            WriteCmd::ResolveSubDb { db, reply } => {
                if let Some(ref p) = state.poison {
                    reply.send(Err(p.to_storage_error()));
                } else {
                    reply.send(state.overlay.resolve_arc_with_registry(registry, db).map(|(t, f)| (t.to_vec(), f)));
                }
            }
            WriteCmd::Entries { db, reply } => {
                let seq = state.snap_seq;
                let res = state.run_read(|snap, ov| {
                    let txn = HardwoodSnapTxn::new_with_overlay(snap, registry, ov, seq);
                    txn.entries(db)
                });
                reply.send(res);
            }
            WriteCmd::CountIn { db, start, end, reply } => {
                let seq = state.snap_seq;
                let res = state.run_read(|snap, ov| {
                    let txn = HardwoodSnapTxn::new_with_overlay(snap, registry, ov, seq);
                    txn.count_in(db, ref_bound(&start), ref_bound(&end))
                });
                reply.send(res);
            }
            WriteCmd::Rank { db, key, reply } => {
                let seq = state.snap_seq;
                let res = state.run_read(|snap, ov| {
                    let txn = HardwoodSnapTxn::new_with_overlay(snap, registry, ov, seq);
                    txn.rank(db, &key)
                });
                reply.send(res);
            }
            WriteCmd::Select { db, n, reply } => {
                let seq = state.snap_seq;
                let res = state.run_read(|snap, ov| {
                    let txn = HardwoodSnapTxn::new_with_overlay(snap, registry, ov, seq);
                    txn.select(db, n).map(|opt| opt.map(|inner| inner.map(|(k, v)| (k.into_owned(), v.into_owned()))))
                });
                reply.send(res);
            }
            WriteCmd::ScanRangeBounded { db, start, end, reverse, limit, reply } => {
                let seq = state.snap_seq;
                let res = state.run_read(|snap, ov| {
                    let txn = HardwoodSnapTxn::new_with_overlay(snap, registry, ov, seq);
                    txn.scan_range_bounded(db, ref_bound(&start), ref_bound(&end), reverse, limit)
                });
                reply.send(res);
            }
            WriteCmd::StartedNonEmpty { reply } => {
                reply.send(state.run_write_hw(|tx| tx.started_with_user_trees().map_err(HardwoodError::from)));
            }
            WriteCmd::OpenSubDbExisting { name, flags, reply } => {
                // Always verify live existence in the unit's MVCC snapshot (`snap.made` /
                // `snap.count`) first so dropped or future-snapshot trees never return ghost
                // handles and `\0trees` catalog probes are tracked for lazy upgrade conflict
                // detection (`kv.rs:993, 1368`).
                if let Some(ref p) = state.poison {
                    reply.send(Err(p.to_storage_error()));
                    continue;
                }
                let is_unupgraded = state.upgraded_commit_seq.is_none();
                let exists = state.run_read(|snap, _ov| {
                    crate::layout::validate_tree_name(name.as_bytes()).map_err(StorageError::from)?;
                    let b = name.as_bytes();
                    let found = snap.made(b).map_err(|e| StorageError::from(HardwoodError::from(e)))?.is_some()
                        || snap.count(b).map_err(|e| StorageError::from(HardwoodError::from(e)))? != 0;
                    Ok(found)
                });
                let res = match exists {
                    // While still `Is::Reading` against a committed snapshot, `name` is committed on
                    // disk: register it directly in `SubDbRegistry` so cold read-only `transact()`
                    // units cache the handle and burn 0 `u32` IDs on abort (`M5b`).
                    Ok(true) if is_unupgraded => {
                        registry.write().unwrap_or_else(|e| e.into_inner()).register(&name, flags).map(Some)
                    }
                    Ok(true) => state.overlay.insert_or_get(registry, &name, flags).map(Some),
                    Ok(false) => Ok(None),
                    Err(e) => Err(e),
                };
                reply.send(res);
            }
            WriteCmd::IsIntegerKey { db, reply } => {
                if let Some(ref p) = state.poison {
                    reply.send(Err(p.to_storage_error()));
                } else {
                    reply.send(state.overlay.resolve_arc_with_registry(registry, db).map(|(_, f)| f.integer_key));
                }
            }
            WriteCmd::ChangedSince { type_ids, position, upper_seq, limit, reply } => {
                if let Some(ref p) = state.poison {
                    reply.send(Err(p.to_hardwood_error()));
                    continue;
                }
                // Only the read phase may borrow the journal. The writer sees any trim observed here without having to
                // borrow it again, and knows itself which commits its history holds.
                let unreadable = if state.upgraded_commit_seq.is_some() {
                    state
                        .run_write_hw(|tx| Ok(tx.holds(position.read_through()?)?))
                        .map(|held| if held { store.known_trimmed_through() } else { Some(position.sequence) })
                } else {
                    store.feed_unreadable_through(&position)
                };
                let Some(u) = state.unit.as_mut() else {
                    reply.send(Err(HardwoodError::Closed));
                    continue;
                };
                let res = match u.read(|snap| {
                    let unreadable = unreadable.map_err(LazyDoorErr::Inner)?;
                    changed_since_snap(snap, &type_ids, &position, upper_seq, limit, unreadable)
                        .map_err(LazyDoorErr::Inner)
                }) {
                    Ok(page) => Ok(page),
                    Err(LazyDoorErr::Hardwood(hw_err)) => {
                        if matches!(hw_err, hardwood::Error::Expired | hardwood::Error::Changed) {
                            let _ = state.unit.take().map(Unit::abort);
                            let poison = classify_unit_refusal(store, hw_err);
                            let hw = poison.to_hardwood_error();
                            let _ = state.poison_with(poison);
                            Err(hw)
                        } else {
                            Err(HardwoodError::from(hw_err))
                        }
                    }
                    Err(LazyDoorErr::Inner(err)) => Err(err),
                };
                reply.send(res);
            }
            WriteCmd::ReadCursor { name, reply } => {
                if let Some(ref p) = state.poison {
                    reply.send(Err(p.to_hardwood_error()));
                    continue;
                }
                let Some(u) = state.unit.as_mut() else {
                    reply.send(Err(HardwoodError::Closed));
                    continue;
                };
                let res = match u.read(|snap| read_cursor_snap(snap, &name).map_err(LazyDoorErr::Inner)) {
                    Ok(v) => Ok(v),
                    Err(LazyDoorErr::Hardwood(hw_err)) => {
                        if matches!(hw_err, hardwood::Error::Expired | hardwood::Error::Changed) {
                            let _ = state.unit.take().map(Unit::abort);
                            let poison = classify_unit_refusal(store, hw_err);
                            let hw = poison.to_hardwood_error();
                            let _ = state.poison_with(poison);
                            Err(hw)
                        } else {
                            Err(HardwoodError::from(hw_err))
                        }
                    }
                    Err(LazyDoorErr::Inner(err)) => Err(err),
                };
                reply.send(res);
            }
            WriteCmd::EnsureWriteUpgraded { reply } => {
                reply.send(state.ensure_upgraded_hw());
            }
            WriteCmd::CheckPoison { reply } => {
                reply.send(state.poison.as_ref().map(UnitPoison::to_storage_error));
            }
            WriteCmd::ReplaceSubDbSorted { db, stream, reply } => {
                let _stream_guard = StreamCloseGuard(&stream);
                let res = state.run_write_storage(|tx, ov, _cseq| bulk_load_sorted_tx(tx, registry, ov, db, &stream));
                reply.send(res);
            }
            WriteCmd::OpenSubDb { name, flags, reply } => {
                let res = state.run_write_storage(|tx, ov, cseq| {
                    let owned_ov = std::mem::take(ov);
                    let mut txn = HardwoodWriteTxn::with_txnid_and_overlay(tx, registry, owned_ov, cseq);
                    let out = txn.open_subdb(&name, flags);
                    *ov = txn.into_overlay();
                    out
                });
                reply.send(res);
            }
            WriteCmd::Apply { writes, reply } => {
                let res = state.run_write_hw(|tx| apply_deferred(tx, &writes));
                if let Err(err) = &res {
                    state.failed = Some(UnitPoison::from_hardwood_error(err));
                }
                if let Some(reply) = reply {
                    reply.send(res.map_err(StorageError::from));
                }
            }
            WriteCmd::PutNoOverwrite { db, key, val, reply } => {
                let res = state.run_write_storage(|tx, ov, cseq| {
                    let owned_ov = std::mem::take(ov);
                    let mut txn = HardwoodWriteTxn::with_txnid_and_overlay(tx, registry, owned_ov, cseq);
                    let out = txn.put_no_overwrite(db, &key, &val);
                    *ov = txn.into_overlay();
                    out
                });
                reply.send(res);
            }
            WriteCmd::Del { db, key, reply } => {
                let res = state.run_write_storage(|tx, ov, cseq| {
                    let owned_ov = std::mem::take(ov);
                    let mut txn = HardwoodWriteTxn::with_txnid_and_overlay(tx, registry, owned_ov, cseq);
                    let out = txn.del(db, &key);
                    *ov = txn.into_overlay();
                    out
                });
                reply.send(res);
            }
            WriteCmd::Truncate { db, reply } => {
                let res = state.run_write_storage(|tx, ov, cseq| {
                    let owned_ov = std::mem::take(ov);
                    let mut txn = HardwoodWriteTxn::with_txnid_and_overlay(tx, registry, owned_ov, cseq);
                    let out = txn.truncate(db);
                    *ov = txn.into_overlay();
                    out
                });
                reply.send(res);
            }
            WriteCmd::DropSubDb { name, reply } => {
                let res = state.run_write_storage(|tx, ov, cseq| {
                    let owned_ov = std::mem::take(ov);
                    let mut txn = HardwoodWriteTxn::with_txnid_and_overlay(tx, registry, owned_ov, cseq);
                    let out = txn.drop_subdb(&name);
                    *ov = txn.into_overlay();
                    out
                });
                reply.send(res);
            }
            WriteCmd::DeleteRange { db, start, end, reply } => {
                let res = state.run_write_storage(|tx, ov, cseq| {
                    let owned_ov = std::mem::take(ov);
                    let mut txn = HardwoodWriteTxn::with_txnid_and_overlay(tx, registry, owned_ov, cseq);
                    let out = txn.delete_range(db, ref_bound(&start), ref_bound(&end));
                    *ov = txn.into_overlay();
                    out
                });
                reply.send(res);
            }
            WriteCmd::AdvanceCursor { name, expected, spec, reply } => {
                let res = state.run_write_hw(|tx| advance_cursor_in_unit(tx, &name, expected.as_ref(), &spec, issued));
                reply.send(res);
            }
            WriteCmd::ResetCursor { name, reply } => {
                let res = state.run_write_hw(|tx| reset_cursor_tx(tx, &name));
                reply.send(res);
            }
            WriteCmd::WriteFeedEntries { commit_seq, entries, reply } => {
                let res = state.run_write_hw(|tx| write_feed_entries_tx(tx, commit_seq, &entries));
                reply.send(res);
            }
            WriteCmd::PruneFeedToActiveCursors { reply } => {
                let res = state.run_write_hw(prune_feed_to_active_cursors_tx);
                reply.send(res);
            }
            WriteCmd::MarkMaintains { reply } => {
                let res = state.run_write_hw(|tx| tx.maintains().map_err(HardwoodError::from));
                reply.send(res);
            }
            WriteCmd::BeginSavepoint { reply } => {
                if let Some(ref p) = state.poison {
                    reply.send(Err(p.to_storage_error()));
                    continue;
                }
                let ov_mark = state.overlay.checkpoint();
                let Some(u) = state.unit.as_mut() else {
                    reply.send(Err(StorageError::Closed));
                    continue;
                };
                match u.savepoint() {
                    Ok(hardwood) => {
                        state.sp_marks.push(SavepointMarks { hardwood, overlay: ov_mark, log: state.log.mark() });
                        reply.send(Ok(state.sp_marks.len() as u32));
                    }
                    Err(err) => {
                        reply.send(Err(StorageError::from(HardwoodError::from(err))));
                    }
                }
            }
            WriteCmd::CommitSavepoint { reply } => {
                let Some(&SavepointMarks { hardwood: hw_mark, overlay: ov_mark, .. }) = state.sp_marks.last() else {
                    reply.send(Err(StorageError::SavepointMismatch { expected: 1, actual: 0 }));
                    continue;
                };
                if let Some(ref p) = state.poison {
                    state.overlay.rollback_to(ov_mark);
                    reply.send(Err(p.to_storage_error()));
                    continue;
                }
                let Some(u) = state.unit.as_mut() else {
                    state.overlay.rollback_to(ov_mark);
                    reply.send(Err(StorageError::Closed));
                    continue;
                };
                match u.release(hw_mark) {
                    Ok(()) => {
                        let _ = state.sp_marks.pop();
                        reply.send(Ok(()));
                    }
                    Err(err) => {
                        state.overlay.rollback_to(ov_mark);
                        reply.send(Err(StorageError::from(HardwoodError::from(err))));
                    }
                }
            }
            WriteCmd::AbortSavepoint { reply } => {
                let Some(&SavepointMarks { hardwood: hw_mark, overlay: ov_mark, log: log_mark }) =
                    state.sp_marks.last()
                else {
                    reply.send(Err(StorageError::SavepointMismatch { expected: 1, actual: 0 }));
                    continue;
                };
                state.overlay.rollback_to(ov_mark);
                // No savepoint opens or closes over a failed write, so the failure is of this one.
                state.failed = None;
                if state.poison.is_some() {
                    // Unit is already ended/aborted; unwind nested savepoint cleanly while keeping poison sticky.
                    let _ = state.sp_marks.pop();
                    reply.send(Ok(()));
                    continue;
                }
                let Some(u) = state.unit.as_mut() else {
                    let _ = state.sp_marks.pop();
                    reply.send(Ok(()));
                    continue;
                };
                match u.rollback(hw_mark) {
                    Ok(()) => {
                        state.log.undo_to(log_mark);
                        let _ = state.sp_marks.pop();
                        reply.send(Ok(()));
                    }
                    Err(err) => reply.send(Err(StorageError::from(HardwoodError::from(err)))),
                }
            }
            WriteCmd::CommitRoot { reply } => {
                if !state.sp_marks.is_empty() {
                    reply.send(Err(StorageError::SavepointMismatch {
                        expected: 0,
                        actual: state.sp_marks.len() as u32,
                    }));
                    continue;
                }
                if let Some(ref p) = state.poison {
                    let err = p.to_storage_error();
                    state.abort_inner();
                    reply.send(Err(err));
                    return false;
                }
                let Some(u) = state.unit.take() else {
                    state.abort_inner();
                    reply.send(Err(StorageError::Closed));
                    return false;
                };
                match u.commit() {
                    Ok(commit) => {
                        let committed_overlay = std::mem::take(&mut state.overlay);
                        if !committed_overlay.is_empty() {
                            registry.write().unwrap_or_else(|e| e.into_inner()).commit_overlay(committed_overlay);
                        }
                        let log = std::mem::take(&mut state.log);
                        store.last_reading().follow(state.reads_from_upgrade, commit.seq, log);
                        if let Some(lg) = state.local_guard.take() {
                            lg.commit(state.reads_from_upgrade, commit.seq);
                        }
                        match seq_to_js_safe(commit.seq) {
                            Ok(txnid) => reply.send(Ok(CommitReceipt { txnid })),
                            Err(err) => reply.send(Err(StorageError::from(err))),
                        }
                        return state.upgraded_commit_seq == Some(seq_to_u64(commit.seq));
                    }
                    Err(err) => {
                        state.abort_inner();
                        reply.send(Err(StorageError::from(HardwoodError::from(err))));
                    }
                }
                return false;
            }
            #[cfg(test)]
            WriteCmd::Panic => std::panic::resume_unwind(Box::new("in a unit")),
            WriteCmd::AbortRoot => {
                state.abort_inner();
                return false;
            }
            WriteCmd::Holds { seq, reply } => {
                let res = (|| -> Result<(bool, u64, u64), HardwoodError> {
                    let (held, rf_seq) = state.run_write_hw(|tx| {
                        let rf = tx.reads_from()?;
                        let tx_seq = tx.seq()?;
                        let held = seq != tx_seq && tx.holds(seq)?;
                        Ok((held, rf))
                    })?;
                    let cseq = state.upgraded_commit_seq.unwrap_or(0);
                    Ok((held, seq_to_js_safe(rf_seq)?, cseq))
                })();
                reply.send(res);
            }
        }
    }
    state.abort_inner();
    false
}
