use super::*;

impl Database {
    /// Rebuilds the live `Engine` handle against the existing `HardwoodKvStore` under an exclusive
    /// lifecycle barrier (`with_exclusive_replace`), preserving Rust `beforeCommit` hooks, reusing
    /// `self.registry`, validating collator versions, and refreshing caches + watches.
    pub(super) fn rebuild_engine_after_replacement(
        &self,
        old_engine: &Arc<EngineHandle>,
        expected_epoch: u64,
    ) -> Result<(EngineHandle, u64, u64, u64)> {
        let new_engine = Engine::open_with_options(
            self.store.clone(),
            SystemClock::default(),
            Arc::clone(&self.registry) as _,
            self.read_only,
        )?;
        // Sibling handles have independent lifecycle gates. A later replacement
        // must never consume hooks bound to the generation we just validated.
        let verify = |schema: &CompiledSchema| {
            if schema.replacement_epoch != expected_epoch {
                return Err(ElmdbError::new(ErrorCode::DataReplaced, "database replaced again during reload"));
            }
            Ok(())
        };
        verify(&new_engine.schema())?;
        if !self.read_only {
            self.registry.mark_mismatched_order_indexes_rebuilding(&new_engine)?;
        }
        let (commit_seq, maint_seq, schema_epoch) = retry_on_snapshot_expired(|| {
            new_engine.with_read_pinned(|ro, ro_schema| {
                verify(ro_schema)?;
                let seq = read_commit_seq(ro, &new_engine.dbs())?;
                let maint = read_maint_seq(ro, &new_engine.dbs())?;
                Ok((seq, maint, ro_schema.epoch))
            })
        })?;
        // Invalidate all tracked closure watch ranges across replacement/clear/reset/adopt so
        // `tracked_watch_changed` always forces a re-evaluation against the new database state.
        {
            let mut watches = self.tracked_watches.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            for entry in watches.values_mut() {
                entry.ranges = None;
                entry.last_seq = Seq::NONE;
            }
        }
        self.registry.clear_all_build_failures();
        // Transfer hooks LAST so any fallible step above cannot strip `old_engine`'s hooks on error.
        let (prior, next) = (old_engine.schema(), new_engine.schema());
        for hook in self.host_hooks.lock().unwrap_or_else(std::sync::PoisonError::into_inner).iter_mut().flatten() {
            hook.filter.rebind(&prior, &next);
        }
        new_engine.take_hooks_from(old_engine);
        Ok((new_engine, commit_seq, maint_seq, schema_epoch))
    }

    /// Atomically replaces this open database's contents with the hardwood database at `source_dir`
    /// in one fenced commit (`api-decisions.md` §16), refreshing caches and active watches.
    pub fn replace_with(&self, source_dir: impl AsRef<Path>) -> Result<()> {
        self.require_writable()?;
        self.forbid_inside_txn("replaceWith")?;
        let source = source_dir.as_ref();
        self.lifecycle.with_exclusive_replace(|old_eng| {
            let receipt = self
                .store
                .replace_with_dir_validated(source, |snap| {
                    let magic = snap.get(TREE_META, b"format_magic")?.ok_or_else(|| {
                        HardwoodError::Corrupted("source database meta is missing elmdb format_magic".to_owned())
                    })?;
                    if magic.as_slice() != DB_FORMAT_MAGIC {
                        return Err(HardwoodError::Corrupted(format!(
                            "unrecognized source elmdb format_magic ({} bytes)",
                            magic.len()
                        )));
                    }
                    let ver_bytes = snap.get(TREE_META, b"format_version")?.ok_or_else(|| {
                        HardwoodError::Corrupted("source database meta is missing elmdb format_version".to_owned())
                    })?;
                    let ver_arr: [u8; 4] = ver_bytes.as_slice().try_into().map_err(|_| {
                        HardwoodError::Corrupted("corrupt source elmdb format_version length".to_owned())
                    })?;
                    let ver = u32::from_le_bytes(ver_arr);
                    if ver != DB_FORMAT_VERSION {
                        return Err(HardwoodError::WrongFormat(format!(
                            "unsupported elmdb database format_version {ver} (expected {DB_FORMAT_VERSION})"
                        )));
                    }
                    Ok(())
                })
                .map_err(|e| ElmdbError::from(StorageError::from(e)))?;
            self.query_engine.clear_cache();
            let (new_eng, committed, maint_seq, schema_epoch) =
                self.rebuild_engine_after_replacement(old_eng, receipt.replacement_epoch)?;
            self.hub.reset_clocks_for_replacement(committed, maint_seq, schema_epoch, self.watch_clock_ms());
            Ok((Some(new_eng), ()))
        })?;
        Ok(())
    }

    /// Empties all entities, relations, counters, indexes, feed, and cursors in place while
    /// preserving the declared schema and refreshing active watches (`api-decisions.md` §16).
    pub fn clear(&self) -> Result<()> {
        self.require_writable()?;
        self.forbid_inside_txn("clear")?;
        // Omit `idx_state_*` keys so all declared indexes reset cleanly to empty `BuildState::Ready`
        // rather than retaining stale `Building`/`Rebuilding` progress over an empty database.
        const PRESERVE_META_KEYS: &[&[u8]] = &[
            b"format_magic",
            b"format_version",
            b"schema",
            b"schema_epoch",
            b"dataset_id",
            elmdb_storage::hook_catalog::META_HOOK_CATALOG,
        ];
        self.lifecycle.with_exclusive_replace(|old_eng| {
            let receipt = self
                .store
                .clear_with_meta(&[], PRESERVE_META_KEYS)
                .map_err(|e| ElmdbError::from(StorageError::from(e)))?;
            self.query_engine.clear_cache();
            let (new_eng, committed, maint_seq, schema_epoch) =
                self.rebuild_engine_after_replacement(old_eng, receipt.replacement_epoch)?;
            self.hub.reset_clocks_for_replacement(committed, maint_seq, schema_epoch, self.watch_clock_ms());
            Ok((Some(new_eng), ()))
        })?;
        Ok(())
    }

    /// Empties this open database in place while keeping its declared schema and incrementing
    /// `replacement_epoch` so other handles are fenced with `DATA_REPLACED` (`api-decisions.md` §16).
    pub fn reset(&self) -> Result<()> {
        self.clear()
    }

    /// Returns `Ok(Some(epoch))` if another handle/process replaced, cleared, or reset this
    /// database since this handle opened or last adopted; `Ok(None)` otherwise (`api-decisions.md` §16).
    pub fn replaced_elsewhere(&self) -> Result<Option<u64>> {
        let _eng = self.enter_op()?;
        self.forbid_inside_txn("replacedElsewhere")?;
        retry_on_snapshot_expired(|| {
            self.store.replaced_elsewhere().map_err(|e| ElmdbError::from(StorageError::from(e)))
        })
    }

    /// Adopts replacement `epoch` if it still matches head `meta["replacement_epoch"]`, clearing
    /// this handle's `DATA_REPLACED` write fence and refreshing schema/caches/watches.
    pub fn adopt_replacement(&self, epoch: u64) -> Result<bool> {
        self.forbid_inside_txn("adoptReplacement")?;
        self.lifecycle.with_exclusive_replace(|old_eng| {
            let typed_hooks = self
                .host_hooks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .iter()
                .flatten()
                .any(|hook| hook.filter.requires_catalog());
            let adopted = retry_on_snapshot_expired(|| {
                old_eng.validate_hook_adoption(epoch, typed_hooks)?;
                self.store.adopt_replacement(epoch).map_err(|e| ElmdbError::from(StorageError::from(e)))
            })?;
            if adopted {
                self.query_engine.clear_cache();
                let (new_eng, committed, maint_seq, schema_epoch) =
                    self.rebuild_engine_after_replacement(old_eng, epoch)?;
                self.hub.reset_clocks_for_replacement(committed, maint_seq, schema_epoch, self.watch_clock_ms());
                Ok((Some(new_eng), true))
            } else {
                Ok((None, false))
            }
        })
    }
}
