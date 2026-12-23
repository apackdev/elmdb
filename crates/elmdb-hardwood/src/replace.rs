//! Atomic whole-database `replace_with`, `clear`, `reset`, and online `backup_to` on `hardwood` (`#219`).
//!
//! Uses `Tx::load()` (`TxLoading::put` + `seal()`) + `Tx::drop_tree()` + `Tx::plant()` inside a
//! single fenced atomic commit, taking zero leases (`LEASES = 64` does not apply) so 80–100+ tree
//! `apack` restores complete atomically in one commit while advancing `meta["replacement_epoch"]`
//! and `meta["feed_deleted_through"]`.
//!
//! Both `replace_with_dir` and `backup_to` stream chunk-by-chunk directly from a validated
//! snapshot into the destination's `Tx::load()` — O(chunk) peak RAM regardless of
//! database size. Pre-replacement native `\0cursors` entries are physically ended via
//! `Tx::end_cursor` inside the replacement commit (`end_all_cursors_for_replacement_tx`).

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::path::{Path, PathBuf};

use elmdb_storage::hook_catalog::{HookCatalog, META_HOOK_CATALOG};
use hardwood::{Loaded, Row, Seq, Snap};
use serde::Deserialize;

use crate::cursors::end_all_cursors_for_replacement_tx;
use crate::error::HardwoodError;
use crate::layout::{
    META_CURSOR_ENV_PREFIX, META_CURSOR_REV_HWM, META_FEED_DELETED_THROUGH, META_FORMAT_VERSION,
    META_REPLACEMENT_EPOCH, META_TREE_MANIFEST, PRIMARY_TREES, TREE_BLOBS, TREE_FEED, TREE_META, decode_tree_manifest,
    encode_meta_u64, encode_tree_manifest, seq_to_be_bytes, validate_tree_name,
};
use crate::store::HardwoodStore;
use crate::tx::Tx;

/// A named tree paired with its strictly ascending `(key, value)` rows.
pub type NamedTreeRows = (Vec<u8>, Vec<Row>);

/// Rows fetched per paginated `Snap::scan` call during streaming `backup_to` / `replace_with_dir`.
const SCAN_CHUNK_ROWS: usize = 256;
/// Smaller chunk size for multi-MB blob trees to bound peak heap during streaming scans.
const BLOB_SCAN_CHUNK_ROWS: usize = 16;

/// Outcome of an atomic `replace_with`, `clear`, or `reset` commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplaceReceipt {
    /// Committed `hardwood::Seq` of the replacement transaction.
    pub seq: Seq,
    /// New `meta["replacement_epoch"]` published by the replacement commit.
    pub replacement_epoch: u64,
    /// Number of trees planted by the replacement commit.
    pub planted_trees: usize,
    /// Number of existing trees dropped in the replacement commit.
    pub dropped_trees: usize,
}

/// Outcome of a consistent online `backup_to` copy (`Db::read_kept`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackupReceipt {
    /// Snapshot `Seq` captured from the source database.
    pub source_seq: Seq,
    /// Number of trees planted in the backup database.
    pub tree_count: usize,
    /// Total rows copied across all trees (excluding synthesized backup metadata rows).
    pub row_count: u64,
}

/// Registers dynamic (non-primary) tree names into `meta["tree_manifest"]` inside an open write.
pub fn register_dynamic_trees_tx(tx: &mut Tx<'_, '_>, names: &[&[u8]]) -> Result<(), HardwoodError> {
    let mut set: BTreeSet<Vec<u8>> = read_manifest_tx(tx)?.into_iter().collect();
    let mut changed = false;
    for &name in names {
        validate_tree_name(name)?;
        if !is_primary_tree(name) && set.insert(name.to_vec()) {
            changed = true;
        }
    }
    if changed {
        let vec: Vec<Vec<u8>> = set.into_iter().collect();
        let encoded = encode_tree_manifest(&vec)?;
        tx.put(TREE_META, META_TREE_MANIFEST, &encoded)?;
    }
    Ok(())
}

/// Removes dynamic tree names from `meta["tree_manifest"]` inside an open write.
pub fn unregister_dynamic_trees_tx(tx: &mut Tx<'_, '_>, names: &[&[u8]]) -> Result<(), HardwoodError> {
    let mut set: BTreeSet<Vec<u8>> = read_manifest_tx(tx)?.into_iter().collect();
    let mut changed = false;
    for &name in names {
        if set.remove(name) {
            changed = true;
        }
    }
    if changed {
        if set.is_empty() {
            let _ = tx.delete(TREE_META, META_TREE_MANIFEST)?;
        } else {
            let vec: Vec<Vec<u8>> = set.into_iter().collect();
            let encoded = encode_tree_manifest(&vec)?;
            tx.put(TREE_META, META_TREE_MANIFEST, &encoded)?;
        }
    }
    Ok(())
}

impl HardwoodStore {
    /// Replaces this open database atomically with the contents of the existing hardwood database
    /// at `source_dir` in one fenced commit using streaming `Tx::load()` + `Tx::drop_tree()` +
    /// `Tx::plant()` (`#219`).
    ///
    /// - Streams O(chunk) rows directly from `source`'s `read_kept` snapshot into `self`'s `tx.load()`
    ///   (zero whole-database heap buffering, zero leases).
    /// - Refuses missing, empty, or uninitialized `source_dir` without creating any files there.
    /// - Refuses replacing a database with itself (immune to symlinks and CWD changes).
    /// - Enforces `DATA_REPLACED` fencing (`write_replacement`): a stale handle must adopt first.
    pub fn replace_with_dir(
        &self,
        source_dir: impl AsRef<Path>,
        extra_trees: &[&[u8]],
    ) -> Result<ReplaceReceipt, HardwoodError> {
        self.replace_with_dir_validated(source_dir, extra_trees, |_| Ok(()))
    }

    /// Like [`HardwoodStore::replace_with_dir`], but invokes `validate_source` against the exact
    /// source snapshot (`Snap`) before copying. Both application validation and Hardwood's
    /// final read check must succeed before the destination transaction can commit.
    pub fn replace_with_dir_validated<F>(
        &self,
        source_dir: impl AsRef<Path>,
        extra_trees: &[&[u8]],
        validate_source: F,
    ) -> Result<ReplaceReceipt, HardwoodError>
    where
        F: FnOnce(&mut Snap<'_>) -> Result<(), HardwoodError>,
    {
        self.check_not_reentrant()?;
        for &name in extra_trees {
            validate_tree_name(name)?;
        }
        let source_path = source_dir.as_ref();
        ensure_distinct_dirs(self.dir(), source_path, "replace_with_dir")?;

        // Pit of success: `open_read_only_with_no_sync` writes zero files (`0555`/EROFS-safe),
        // enforces matching `test_no_sync` (`hardwood` vs `hardtest`), and can NEVER create a fresh
        // empty DB at a typo path.
        let source = HardwoodStore::open_read_only_with_no_sync(source_path, self.is_test_no_sync())?;
        ensure_distinct_canonical(self.dir(), source.dir(), "replace_with_dir")?;

        // ReadOnly can expire even after its last successful page read.
        // Keep the transaction abortable until the source read returns.
        let ((planted_trees, dropped_trees), commit, next_epoch) = self.write_replacement(|tx, next_epoch| {
            let (counts, _) = source.read(|snap| {
                validate_source(snap)?;
                let selection = CopySelection::read(|key| Ok(snap.get(TREE_META, key)?))?;
                let source_trees = collect_live_source_trees(snap, extra_trees, &selection)?;
                let deleted_through = next_commit_seq(tx)?;

                let mut drop_set: BTreeSet<Vec<u8>> = BTreeSet::new();
                for &primary in PRIMARY_TREES {
                    drop_set.insert(primary.to_vec());
                }
                for existing in read_manifest_tx(tx)? {
                    drop_set.insert(existing);
                }
                for &extra in extra_trees {
                    drop_set.insert(extra.to_vec());
                }
                for name in &source_trees {
                    drop_set.insert(name.clone());
                }

                let incoming_dynamic: Vec<Vec<u8>> =
                    source_trees.iter().filter(|n| !is_primary_tree(n.as_slice())).cloned().collect();

                let mut loaded_trees: Vec<(Vec<u8>, Loaded)> = Vec::with_capacity(source_trees.len() + 1);
                let mut meta_rows: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();

                let preserved_cursor_rev_hwm = end_all_cursors_for_replacement_tx(tx)?;

                for name in &source_trees {
                    if name.as_slice() == TREE_META {
                        for (k, v) in scan_entire_tree(snap, TREE_META)? {
                            if selection.keep_meta(&k) {
                                meta_rows.insert(k, v);
                            }
                        }
                        continue;
                    }
                    let (loaded, _rows) = stream_tree_into_tx_load(snap, tx, name)?;
                    loaded_trees.push((name.clone(), loaded));
                }

                if let Some(hwm) = preserved_cursor_rev_hwm {
                    meta_rows.insert(META_CURSOR_REV_HWM.to_vec(), encode_meta_u64(hwm).to_vec());
                }
                capture_hook_catalog(tx, &mut meta_rows, next_epoch)?;
                start_replacement_timeline(&mut meta_rows, next_epoch, deleted_through)?;
                restart_counters(&mut meta_rows, deleted_through);
                if incoming_dynamic.is_empty() {
                    meta_rows.remove(META_TREE_MANIFEST);
                } else {
                    meta_rows.insert(META_TREE_MANIFEST.to_vec(), encode_tree_manifest(&incoming_dynamic)?);
                }
                let meta_sorted: Vec<Row> = meta_rows.into_iter().collect();
                loaded_trees.push((TREE_META.to_vec(), load_rows_in_tx(tx, &meta_sorted)?));

                let mut dropped_trees = 0usize;
                for name in &drop_set {
                    if tx.drop_tree(name)? {
                        dropped_trees += 1;
                    }
                }
                let planted_trees = loaded_trees.len();
                for (name, loaded) in &loaded_trees {
                    tx.plant(name, loaded)?;
                }
                Ok::<_, HardwoodError>((planted_trees, dropped_trees))
            })?;
            Ok::<_, HardwoodError>(counts)
        })?;
        Ok(ReplaceReceipt { seq: commit.seq, replacement_epoch: next_epoch, planted_trees, dropped_trees })
    }

    /// Replaces this open database atomically with caller-supplied `(tree_name, sorted_rows)` pairs
    /// in a single fenced commit using `Tx::load()` + `Tx::drop_tree()` + `Tx::plant()` (`#219`).
    ///
    /// Every tree's rows must be in strictly ascending key order (matching `TxLoading::put`).
    /// Any `TREE_FEED` entries in `trees` are ignored (replacement always starts with an empty feed).
    pub fn replace_with_trees(
        &self,
        trees: Vec<NamedTreeRows>,
        extra_drop_trees: &[&[u8]],
    ) -> Result<ReplaceReceipt, HardwoodError> {
        let mut by_name: BTreeMap<Vec<u8>, Vec<Row>> = BTreeMap::new();
        for (name, rows) in trees {
            validate_tree_name(&name)?;
            if name.as_slice() == TREE_FEED {
                continue;
            }
            for pair in rows.windows(2) {
                if pair[0].0 >= pair[1].0 {
                    return Err(HardwoodError::InvalidArgument(format!(
                        "replace_with_trees rows for tree '{}' must be strictly ascending by key",
                        String::from_utf8_lossy(&name)
                    )));
                }
            }
            if by_name.insert(name.clone(), rows).is_some() {
                return Err(HardwoodError::InvalidArgument(format!(
                    "duplicate tree '{}' in replace_with_trees",
                    String::from_utf8_lossy(&name)
                )));
            }
        }
        for &name in extra_drop_trees {
            validate_tree_name(name)?;
        }
        let selection = CopySelection::read(|key| {
            let Some(rows) = by_name.get(TREE_META) else { return Ok(None) };
            Ok(rows
                .binary_search_by(|(k, _)| k.as_slice().cmp(key))
                .ok()
                .and_then(|index| rows.get(index))
                .map(|(_, bytes)| bytes.clone()))
        })?;
        by_name.retain(|name, _| selection.keep_tree(name));

        let ((planted_trees, dropped_trees), commit, next_epoch) = self.write_replacement(|tx, next_epoch| {
            let deleted_through = next_commit_seq(tx)?;

            let mut drop_set: BTreeSet<Vec<u8>> = BTreeSet::new();
            for &primary in PRIMARY_TREES {
                drop_set.insert(primary.to_vec());
            }
            for existing in read_manifest_tx(tx)? {
                drop_set.insert(existing);
            }
            for &extra in extra_drop_trees {
                drop_set.insert(extra.to_vec());
            }
            for name in by_name.keys() {
                drop_set.insert(name.clone());
            }

            let incoming_dynamic: Vec<Vec<u8>> =
                by_name.keys().filter(|name| !is_primary_tree(name.as_slice())).cloned().collect();
            let manifest_bytes = encode_tree_manifest(&incoming_dynamic)?;

            let preserved_cursor_rev_hwm = end_all_cursors_for_replacement_tx(tx)?;

            let mut loaded_trees: Vec<(Vec<u8>, Loaded)> = Vec::with_capacity(by_name.len() + 1);
            let mut meta_rows: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
            for (name, rows) in &by_name {
                if name.as_slice() == TREE_META {
                    for (k, v) in rows {
                        if selection.keep_meta(k) {
                            meta_rows.insert(k.clone(), v.clone());
                        }
                    }
                    continue;
                }
                let loaded = load_rows_in_tx(tx, rows)?;
                loaded_trees.push((name.clone(), loaded));
            }

            if let Some(hwm) = preserved_cursor_rev_hwm {
                meta_rows.insert(META_CURSOR_REV_HWM.to_vec(), encode_meta_u64(hwm).to_vec());
            }
            capture_hook_catalog(tx, &mut meta_rows, next_epoch)?;
            start_replacement_timeline(&mut meta_rows, next_epoch, deleted_through)?;
            restart_counters(&mut meta_rows, deleted_through);
            if incoming_dynamic.is_empty() {
                meta_rows.remove(META_TREE_MANIFEST);
            } else {
                meta_rows.insert(META_TREE_MANIFEST.to_vec(), manifest_bytes);
            }
            let meta_sorted: Vec<Row> = meta_rows.into_iter().collect();
            loaded_trees.push((TREE_META.to_vec(), load_rows_in_tx(tx, &meta_sorted)?));

            let mut dropped_trees = 0usize;
            for name in &drop_set {
                if tx.drop_tree(name)? {
                    dropped_trees += 1;
                }
            }
            let planted_trees = loaded_trees.len();
            for (name, loaded) in &loaded_trees {
                tx.plant(name, loaded)?;
            }

            Ok::<_, HardwoodError>((planted_trees, dropped_trees))
        })?;

        Ok(ReplaceReceipt { seq: commit.seq, replacement_epoch: next_epoch, planted_trees, dropped_trees })
    }

    /// Empties this open database in place while preserving `preserve_trees` (typically
    /// `&[TREE_CATALOG]` for `engine.admin.clear()`) and automatically preserving
    /// [`META_FORMAT_VERSION`], advancing `replacement_epoch` and dropping `TREE_FEED` in one
    /// fenced atomic commit (`api-decisions.md` §16).
    pub fn clear(&self, preserve_trees: &[&[u8]], extra_drop_trees: &[&[u8]]) -> Result<ReplaceReceipt, HardwoodError> {
        self.clear_with_meta(preserve_trees, &[], extra_drop_trees)
    }

    /// Like [`HardwoodStore::clear`], also carrying caller-specified keys from `TREE_META`
    /// (`preserve_meta_keys`, e.g., engine schema/format keys) across the atomic clear.
    ///
    /// [`META_FORMAT_VERSION`] is always preserved when present; internal fence/manifest keys
    /// (`META_REPLACEMENT_EPOCH`, `META_FEED_DELETED_THROUGH`, `META_TREE_MANIFEST`) cannot be
    /// passed in `preserve_meta_keys`.
    pub fn clear_with_meta(
        &self,
        preserve_trees: &[&[u8]],
        preserve_meta_keys: &[&[u8]],
        extra_drop_trees: &[&[u8]],
    ) -> Result<ReplaceReceipt, HardwoodError> {
        for &name in preserve_trees {
            validate_tree_name(name)?;
            if name == TREE_META || name == TREE_FEED {
                return Err(HardwoodError::InvalidArgument(
                    "clear() cannot preserve 'meta' or 'feed' verbatim".to_owned(),
                ));
            }
        }
        for &k in preserve_meta_keys {
            if k == META_REPLACEMENT_EPOCH
                || k == META_FEED_DELETED_THROUGH
                || k == META_TREE_MANIFEST
                || k == META_CURSOR_REV_HWM
                || k.starts_with(META_CURSOR_ENV_PREFIX)
            {
                return Err(HardwoodError::InvalidArgument(format!(
                    "clear_with_meta() cannot preserve internal meta key '{}'",
                    String::from_utf8_lossy(k)
                )));
            }
        }
        for &name in extra_drop_trees {
            validate_tree_name(name)?;
        }

        let preserve_set: BTreeSet<Vec<u8>> = preserve_trees.iter().map(|n| n.to_vec()).collect();
        let ((planted_trees, dropped_trees), commit, next_epoch) = self.write_replacement(|tx, next_epoch| {
            let deleted_through = next_commit_seq(tx)?;
            let existing_manifest: BTreeSet<Vec<u8>> = read_manifest_tx(tx)?.into_iter().collect();

            let mut drop_set: BTreeSet<Vec<u8>> = BTreeSet::new();
            for &primary in PRIMARY_TREES {
                if !preserve_set.contains(primary) {
                    drop_set.insert(primary.to_vec());
                }
            }
            for existing in &existing_manifest {
                if !preserve_set.contains(existing) {
                    drop_set.insert(existing.clone());
                }
            }
            for &extra in extra_drop_trees {
                if !preserve_set.contains(extra) {
                    drop_set.insert(extra.to_vec());
                }
            }

            // Retain only dynamic preserved trees that actually exist in this database.
            let mut preserved_dynamic: Vec<Vec<u8>> = Vec::new();
            for name in &preserve_set {
                if !is_primary_tree(name.as_slice()) && tx.made(name)?.is_some() {
                    preserved_dynamic.push(name.clone());
                }
            }

            let preserved_cursor_rev_hwm = end_all_cursors_for_replacement_tx(tx)?;

            let mut meta_rows: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
            if let Some(fmt_val) = tx.get(TREE_META, META_FORMAT_VERSION)? {
                meta_rows.insert(META_FORMAT_VERSION.to_vec(), fmt_val);
            }
            for &meta_key in preserve_meta_keys {
                if let Some(val) = tx.get(TREE_META, meta_key)? {
                    meta_rows.insert(meta_key.to_vec(), val);
                }
            }
            if let Some(hwm) = preserved_cursor_rev_hwm {
                meta_rows.insert(META_CURSOR_REV_HWM.to_vec(), encode_meta_u64(hwm).to_vec());
            }
            start_replacement_timeline(&mut meta_rows, next_epoch, deleted_through)?;
            if !preserved_dynamic.is_empty() {
                meta_rows.insert(META_TREE_MANIFEST.to_vec(), encode_tree_manifest(&preserved_dynamic)?);
            }
            let meta_sorted: Vec<Row> = meta_rows.into_iter().collect();
            let loaded_meta = load_rows_in_tx(tx, &meta_sorted)?;

            let mut dropped_trees = 0usize;
            for name in &drop_set {
                if tx.drop_tree(name)? {
                    dropped_trees += 1;
                }
            }
            tx.plant(TREE_META, &loaded_meta)?;

            Ok::<_, HardwoodError>((1usize, dropped_trees))
        })?;

        Ok(ReplaceReceipt { seq: commit.seq, replacement_epoch: next_epoch, planted_trees, dropped_trees })
    }

    /// Empties the entire open database in place (including schema/catalog, while retaining
    /// [`META_FORMAT_VERSION`] if set), advancing `replacement_epoch` and dropping `TREE_FEED` in
    /// one fenced atomic commit (`api-decisions.md` §16).
    pub fn reset(&self, extra_drop_trees: &[&[u8]]) -> Result<ReplaceReceipt, HardwoodError> {
        self.clear_with_meta(&[], &[], extra_drop_trees)
    }

    /// Writes a consistent online backup of this open database into a non-existent or strictly empty
    /// `target_dir` by streaming chunk-by-chunk from a non-expiring `Db::read_kept` snapshot into
    /// the backup's `Tx::load()` + `Tx::plant()`, then waits until the backup commit is durable
    /// (`api-decisions.md` §16).
    ///
    /// - Refuses any existing non-empty `target_dir` (never merges stale backup trees).
    /// - Omits `TREE_FEED` and rewrites `TREE_META` to the backup's own clean timeline
    ///   (`replacement_epoch = 0`, `feed_deleted_through = backup_commit_seq`, rebuilt
    ///   `META_TREE_MANIFEST` including `extra_trees`).
    pub fn backup_to(
        &self,
        target_dir: impl AsRef<Path>,
        extra_trees: &[&[u8]],
    ) -> Result<BackupReceipt, HardwoodError> {
        self.check_not_reentrant()?;
        let target_path = target_dir.as_ref();
        for &name in extra_trees {
            validate_tree_name(name)?;
        }
        ensure_distinct_dirs(self.dir(), target_path, "backup_to")?;

        let target_preexisted = std::fs::symlink_metadata(target_path).is_ok();
        // Pit of success: `create_empty` refuses non-empty directories before touching anything.
        let backup = HardwoodStore::create_empty(target_path)?;

        let result = (|| -> Result<BackupReceipt, HardwoodError> {
            ensure_distinct_canonical(self.dir(), backup.dir(), "backup_to")?;

            let ((tree_count, row_count, commit_seq), source_seq) = self.read_kept(|snap| {
                let selection = CopySelection::read(|key| Ok(snap.get(TREE_META, key)?))?;
                let source_trees = collect_live_source_trees(snap, extra_trees, &selection)?;
                let ((tree_count, row_count), commit) = backup.write(|tx| {
                    let backup_deleted_through = next_commit_seq(tx)?;
                    let backup_dynamic: Vec<Vec<u8>> =
                        source_trees.iter().filter(|n| !is_primary_tree(n.as_slice())).cloned().collect();

                    let mut loaded_trees: Vec<(Vec<u8>, Loaded)> = Vec::with_capacity(source_trees.len() + 1);
                    let mut meta_rows: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
                    let mut total_rows = 0u64;

                    for name in &source_trees {
                        if name.as_slice() == TREE_META {
                            for (k, v) in scan_entire_tree(snap, TREE_META)? {
                                if k != META_REPLACEMENT_EPOCH
                                    && k != META_FEED_DELETED_THROUGH
                                    && k != META_TREE_MANIFEST
                                    && selection.keep_meta(&k)
                                {
                                    total_rows += 1;
                                    meta_rows.insert(k, v);
                                }
                            }
                            continue;
                        }
                        let (loaded, rows) = stream_tree_into_tx_load(snap, tx, name)?;
                        total_rows += rows;
                        loaded_trees.push((name.clone(), loaded));
                    }

                    // Author a clean, self-consistent backup metadata timeline.
                    // Capture the legacy cursor generation before resetting the backup's
                    // physical fence. Newer sources already carry a logical cursor_epoch.
                    if meta_rows.contains_key(b"format_magic".as_slice())
                        && !meta_rows.contains_key(b"cursor_epoch".as_slice())
                    {
                        let source_epoch = crate::store::read_replacement_epoch_snap(snap)?;
                        meta_rows.insert(b"cursor_epoch".to_vec(), encode_meta_u64(source_epoch).to_vec());
                    }
                    meta_rows.insert(META_REPLACEMENT_EPOCH.to_vec(), encode_meta_u64(0).to_vec());
                    meta_rows
                        .insert(META_FEED_DELETED_THROUGH.to_vec(), seq_to_be_bytes(backup_deleted_through).to_vec());
                    if meta_rows.contains_key(b"format_magic".as_slice()) {
                        meta_rows.insert(
                            b"commit_seq".to_vec(),
                            crate::layout::seq_to_u64(backup_deleted_through).to_le_bytes().to_vec(),
                        );
                    }
                    restart_counters(&mut meta_rows, backup_deleted_through);
                    if !backup_dynamic.is_empty() {
                        meta_rows.insert(META_TREE_MANIFEST.to_vec(), encode_tree_manifest(&backup_dynamic)?);
                    }
                    let meta_sorted: Vec<Row> = meta_rows.into_iter().collect();
                    loaded_trees.push((TREE_META.to_vec(), load_rows_in_tx(tx, &meta_sorted)?));

                    let planted = loaded_trees.len();
                    for (name, loaded) in &loaded_trees {
                        tx.plant(name, loaded)?;
                    }
                    Ok::<_, HardwoodError>((planted, total_rows))
                })?;
                Ok::<_, HardwoodError>((tree_count, row_count, commit.seq))
            })?;

            backup.wait_durable_strict(commit_seq)?;
            Ok(BackupReceipt { source_seq, tree_count, row_count })
        })();

        drop(backup);
        if result.is_err() {
            cleanup_failed_backup_dir(target_path, target_preexisted);
        }
        result
    }
}

// Project only the name table from the destination catalog while its writer
// is pinned. A handle's cached schema may predate a sibling's last rename.
fn capture_hook_catalog(
    tx: &mut Tx<'_, '_>,
    meta: &mut BTreeMap<Vec<u8>, Vec<u8>>,
    epoch: u64,
) -> Result<(), HardwoodError> {
    #[derive(Deserialize)]
    struct Catalog {
        types: Vec<Type>,
    }
    #[derive(Deserialize)]
    struct Type {
        id: u16,
        name: String,
    }
    if !meta.contains_key(b"format_magic".as_slice()) || tx.get(TREE_META, b"format_magic")?.is_none() {
        return Ok(());
    }
    let Some(bytes) = tx.get(TREE_META, b"schema")? else { return Ok(()) };
    let catalog: Catalog = decode_meta(&bytes)?;
    let previous: HookCatalog =
        tx.get(TREE_META, META_HOOK_CATALOG)?.map(|bytes| decode_meta(&bytes)).transpose()?.unwrap_or_default();
    let next = previous.replace(epoch, catalog.types.into_iter().map(|ty| (ty.id, ty.name)).collect());
    let bytes = serde_json::to_vec(&next).map_err(|e| HardwoodError::Corrupted(e.to_string()))?;
    meta.insert(META_HOOK_CATALOG.to_vec(), bytes);
    Ok(())
}

fn decode_meta<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, HardwoodError> {
    serde_json::from_slice(bytes).map_err(|e| HardwoodError::Corrupted(format!("invalid catalog metadata: {e}")))
}

/// A physical handle's replacement counter is local to one directory. Two
/// branches of a backup can both reach epoch 1 with unrelated contents.
fn start_replacement_timeline(
    meta: &mut BTreeMap<Vec<u8>, Vec<u8>>,
    next_epoch: u64,
    deleted_through: Seq,
) -> Result<(), HardwoodError> {
    meta.insert(META_REPLACEMENT_EPOCH.to_vec(), encode_meta_u64(next_epoch).to_vec());
    meta.insert(META_FEED_DELETED_THROUGH.to_vec(), seq_to_be_bytes(deleted_through).to_vec());
    if meta.contains_key(b"format_magic".as_slice()) {
        let mut generation = [0; 8];
        getrandom::fill(&mut generation).map_err(|e| HardwoodError::Io(std::io::Error::other(e.to_string())))?;
        meta.insert(b"cursor_epoch".to_vec(), generation.to_vec());
        meta.insert(b"commit_seq".to_vec(), crate::layout::seq_to_u64(deleted_through).to_le_bytes().to_vec());
    }
    Ok(())
}

/// The engine's counters follow the commit sequence of their directory, which the rows came to in `seq`.
fn restart_counters(meta: &mut BTreeMap<Vec<u8>, Vec<u8>>, seq: Seq) {
    for counter in [b"schema_epoch".as_slice(), b"maint_seq"] {
        if let Some(value) = meta.get_mut(counter) {
            *value = crate::layout::seq_to_u64(seq).to_le_bytes().to_vec();
        }
    }
}

fn is_primary_tree(name: &[u8]) -> bool {
    PRIMARY_TREES.contains(&name)
}

/// Computes the commit `Seq` that the active write transaction will publish (until stage-5 `Tx::seq()`).
fn next_commit_seq(tx: &mut Tx<'_, '_>) -> Result<Seq, HardwoodError> {
    crate::store::tx_commit_seq(tx)
}

fn load_rows_in_tx(tx: &mut Tx<'_, '_>, rows: &[Row]) -> Result<Loaded, HardwoodError> {
    let mut loader = tx.load();
    for (k, v) in rows {
        loader.put(k, v)?;
    }
    Ok(loader.seal()?)
}

/// Removes any partial backup artifacts created by a failed `backup_to` so callers never observe
/// a valid-looking empty or unsynced hardwood database at `target_path`.
fn cleanup_failed_backup_dir(target_path: &Path, target_preexisted: bool) {
    if !target_preexisted {
        let _ = std::fs::remove_dir_all(target_path);
        return;
    }
    if let Ok(entries) = std::fs::read_dir(target_path) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                let _ = std::fs::remove_dir_all(p);
            } else {
                let _ = std::fs::remove_file(p);
            }
        }
    }
}

/// Streams `tree` from `snap` directly into `tx.load()` in O(chunk) memory without buffering the
/// entire tree in RAM. Works for empty created trees (`0` rows -> `Loaded` with `create_tree`).
fn stream_tree_into_tx_load(
    snap: &mut Snap<'_>,
    tx: &mut Tx<'_, '_>,
    tree: &[u8],
) -> Result<(Loaded, u64), HardwoodError> {
    // mutant-skip: replace == with != in stream_tree_into_tx_load
    // Equivalent chunk-size tuning: BLOB_SCAN_CHUNK_ROWS vs SCAN_CHUNK_ROWS streams identical rows.
    let chunk_rows = if tree == TREE_BLOBS { BLOB_SCAN_CHUNK_ROWS } else { SCAN_CHUNK_ROWS };
    let mut loader = tx.load();
    let mut lower = Bound::Unbounded;
    let mut total_rows = 0u64;
    loop {
        let range = (lower, Bound::Unbounded);
        let chunk = snap.scan(tree, &range, false, chunk_rows)?;
        let got = chunk.len();
        if got == 0 {
            break;
        }
        let last_key = chunk[got - 1].0.clone();
        for (k, v) in &chunk {
            loader.put(k, v)?;
        }
        total_rows += got as u64;
        if got < chunk_rows {
            break;
        }
        lower = Bound::Excluded(last_key);
    }
    Ok((loader.seal()?, total_rows))
}

/// Local hook and rebuild state belongs to the source directory. Filter
/// transient trees and their registrations together for every copy path.
struct CopySelection {
    elmdb: bool,
    staging: BTreeSet<Vec<u8>>,
}

impl CopySelection {
    fn read(mut get: impl FnMut(&[u8]) -> Result<Option<Vec<u8>>, HardwoodError>) -> Result<Self, HardwoodError> {
        #[derive(Deserialize)]
        struct Catalog {
            indexes: Vec<Index>,
        }
        #[derive(Deserialize)]
        struct Index {
            id: u32,
            tree_gen: u64,
        }
        let mut selection = Self { elmdb: get(b"format_magic")?.is_some(), staging: BTreeSet::new() };
        if selection.elmdb
            && let Some(staged) = get(b"staging_trees")?
        {
            let staged: Vec<String> = decode_meta(&staged)?;
            let bytes =
                get(b"schema")?.ok_or_else(|| HardwoodError::Corrupted("staged index without catalog".to_owned()))?;
            let schema: Catalog = decode_meta(&bytes)?;
            selection.staging =
                staged.into_iter().filter(|name| name.starts_with("idx/")).map(String::into_bytes).collect();
            // As in orphan cleanup, a live index wins over a stale registration.
            for index in schema.indexes {
                selection.staging.remove(format!("idx/{}/{}", index.id, index.tree_gen).as_bytes());
            }
        }
        Ok(selection)
    }

    fn keep_meta(&self, key: &[u8]) -> bool {
        key != META_CURSOR_REV_HWM
            && !key.starts_with(META_CURSOR_ENV_PREFIX)
            && !(self.elmdb && matches!(key, b"staging_trees" | b"staging_attempt" | META_HOOK_CATALOG))
    }

    fn keep_tree(&self, name: &[u8]) -> bool {
        name != TREE_FEED && !self.staging.contains(name)
    }
}

/// Collects every live tree selected for copy, preserving empty created trees.
fn collect_live_source_trees(
    snap: &mut Snap<'_>,
    extra_trees: &[&[u8]],
    selection: &CopySelection,
) -> Result<Vec<Vec<u8>>, HardwoodError> {
    let mut names: BTreeSet<Vec<u8>> = BTreeSet::new();
    for &primary in PRIMARY_TREES {
        names.insert(primary.to_vec());
    }
    for dyn_tree in read_manifest_snap(snap)? {
        names.insert(dyn_tree);
    }
    for &extra in extra_trees {
        validate_tree_name(extra)?;
        names.insert(extra.to_vec());
    }
    names.retain(|n| selection.keep_tree(n));

    let mut live = Vec::new();
    for name in names {
        if snap.made(&name)?.is_some() || snap.count(&name)? > 0 {
            live.push(name);
        }
    }
    Ok(live)
}

fn read_manifest_snap(snap: &mut Snap<'_>) -> Result<Vec<Vec<u8>>, HardwoodError> {
    match snap.get(TREE_META, META_TREE_MANIFEST)? {
        Some(bytes) => decode_tree_manifest(&bytes),
        None => Ok(Vec::new()),
    }
}

fn read_manifest_tx(tx: &mut Tx<'_, '_>) -> Result<Vec<Vec<u8>>, HardwoodError> {
    match tx.get(TREE_META, META_TREE_MANIFEST)? {
        Some(bytes) => decode_tree_manifest(&bytes),
        None => Ok(Vec::new()),
    }
}

fn scan_entire_tree(snap: &mut Snap<'_>, tree: &[u8]) -> Result<Vec<Row>, HardwoodError> {
    let mut rows = Vec::new();
    let mut lower = Bound::Unbounded;
    loop {
        let range = (lower, Bound::Unbounded);
        let chunk = snap.scan(tree, &range, false, SCAN_CHUNK_ROWS)?;
        let got = chunk.len();
        if got == 0 {
            break;
        }
        let last_key = chunk[got - 1].0.clone();
        rows.extend(chunk);
        if got < SCAN_CHUNK_ROWS {
            break;
        }
        lower = Bound::Excluded(last_key);
    }
    Ok(rows)
}

/// Resolves `path` to a canonical path even if trailing leaf components do not exist yet.
fn resolve_canonical_best_effort(path: &Path) -> PathBuf {
    if let Ok(c) = std::fs::canonicalize(path) {
        return c;
    }
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir().map(|cwd| cwd.join(path)).unwrap_or_else(|_| path.to_path_buf())
    };
    let mut tail = Vec::new();
    let mut cur = abs.as_path();
    while let Some(parent) = cur.parent() {
        if let Some(name) = cur.file_name() {
            tail.push(name.to_os_string());
        }
        if let Ok(mut base) = std::fs::canonicalize(parent) {
            for comp in tail.into_iter().rev() {
                base.push(comp);
            }
            return base;
        }
        cur = parent;
    }
    abs
}

fn ensure_distinct_dirs(canonical_self: &Path, other: &Path, op: &str) -> Result<(), HardwoodError> {
    let resolved_other = resolve_canonical_best_effort(other);
    ensure_distinct_canonical(canonical_self, &resolved_other, op)
}

fn ensure_distinct_canonical(a: &Path, b: &Path, op: &str) -> Result<(), HardwoodError> {
    if a == b {
        return Err(HardwoodError::InvalidArgument(format!(
            "{op} source and target directories must be distinct ('{}')",
            a.display()
        )));
    }
    Ok(())
}

#[cfg(all(test, not(any(loom, shuttle))))]
mod tests {
    use super::*;
    use crate::layout::TREE_ENTITIES;
    use tempfile::tempdir;

    #[test]
    fn expired_source_aborts_before_publishing_replacement() -> Result<(), HardwoodError> {
        let src = tempdir()?;
        let dst = tempdir()?;
        HardwoodStore::open(src.path())?.close();
        let target = HardwoodStore::open(dst.path())?;
        target.write(|tx| {
            tx.put(TREE_ENTITIES, b"old", b"row")?;
            Ok::<_, HardwoodError>(())
        })?;
        let before = target.committed()?;
        let result = target.replace_with_dir_validated(src.path(), &[], |_| {
            // Rotate both source checkpoints after acquiring the snapshot.
            for step in 0..2u8 {
                let writer = HardwoodStore::open(src.path())?;
                writer.write(|tx| {
                    tx.put(TREE_ENTITIES, &[step], b"new")?;
                    Ok::<_, HardwoodError>(())
                })?;
                writer.close();
            }
            Ok(())
        });
        assert!(matches!(result, Err(HardwoodError::SnapshotExpired(_))), "{result:?}");
        assert_eq!(target.committed()?, before);
        target.read(|snap| {
            assert_eq!(snap.get(TREE_ENTITIES, b"old")?.as_deref(), Some(b"row".as_slice()));
            assert!(snap.get(TREE_META, META_REPLACEMENT_EPOCH)?.is_none());
            Ok::<_, HardwoodError>(())
        })?;
        Ok(())
    }

    #[test]
    fn a_store_is_never_copied_onto_itself() -> Result<(), HardwoodError> {
        let dir = tempdir()?;
        let store = HardwoodStore::open(dir.path())?;
        store.write(|tx| Ok::<_, HardwoodError>(tx.put(TREE_ENTITIES, b"k", b"row")?))?;
        let head = store.committed()?;
        let refused = |result: Result<(), HardwoodError>, op: &str| {
            let Err(HardwoodError::InvalidArgument(message)) = result else { panic!("{op}: {result:?}") };
            assert!(message.starts_with(op) && message.contains("must be distinct"), "{message}");
        };
        // Also by another way to write the path.
        for path in [dir.path().to_path_buf(), dir.path().join("..").join(dir.path().file_name().unwrap())] {
            refused(store.replace_with_dir(&path, &[]).map(drop), "replace_with_dir");
            refused(store.backup_to(&path, &[]).map(drop), "backup_to");
        }
        assert_eq!(store.committed()?, head);
        let other = tempdir()?;
        ensure_distinct_canonical(store.dir(), other.path(), "backup_to")
    }

    #[test]
    fn copies_keep_live_indexes_and_leave_rebuild_and_hook_state_local() -> Result<(), HardwoodError> {
        const LIVE: &[u8] = b"idx/2/3";
        const STAGED: &[u8] = b"idx/2/4";
        let schema = br#"{"types":[{"id":8,"name":"Incoming"}],"indexes":[{"id":2,"tree_gen":3}]}"#;
        let source_dir = tempdir()?;
        let source = HardwoodStore::open(source_dir.path())?;
        let (_, commit) = source.write(|tx| {
            tx.put(TREE_META, b"format_magic", b"ELMDBV2\0")?;
            tx.put(TREE_META, b"schema", schema)?;
            // Even a stale registration must not suppress a live index or primary data.
            tx.put(TREE_META, b"staging_trees", br#"["idx/2/3","idx/2/4","entities"]"#)?;
            tx.put(TREE_META, b"staging_attempt", b"builder")?;
            tx.put(TREE_META, META_HOOK_CATALOG, b"source-only")?;
            tx.put(TREE_META, META_CURSOR_REV_HWM, &encode_meta_u64(17))?;
            tx.put(TREE_META, b"cursor_env/source", b"local")?;
            for tree in [TREE_ENTITIES, TREE_FEED, LIVE, STAGED] {
                tx.put(tree, b"k", b"row")?;
            }
            register_dynamic_trees_tx(tx, &[LIVE, STAGED])
        })?;
        source.wait_durable_strict(commit.seq)?;
        let root = tempdir()?;
        // The backup must create its missing parent as well as the database directory.
        let backup_dir = root.path().join("backups").join("copy");
        let backup = source.backup_to(&backup_dir, &[STAGED])?;
        assert_eq!((backup.tree_count, backup.row_count), (3, 4));
        let target = HardwoodStore::open_existing(&backup_dir)?;
        let verify = |snap: &mut Snap<'_>| {
            assert_eq!(read_manifest_snap(snap)?, [LIVE.to_vec()]);
            assert_eq!(snap.get(TREE_META, b"schema")?.as_deref(), Some(schema.as_slice()));
            assert_eq!(snap.count(TREE_ENTITIES)?, 1);
            assert_eq!(snap.count(LIVE)?, 1);
            assert!(snap.made(STAGED)?.is_none());
            assert_eq!(snap.count(TREE_FEED)?, 0);
            for key in [META_CURSOR_REV_HWM, b"cursor_env/source", b"staging_trees", b"staging_attempt"] {
                assert_eq!(snap.get(TREE_META, key)?, None);
            }
            Ok::<_, HardwoodError>(snap.get(TREE_META, META_HOOK_CATALOG)?)
        };
        assert_eq!(target.read(verify)?.0, None);
        target.write(|tx| {
            // The destination staging tree must be dropped without being replanted.
            tx.put(STAGED, b"k", b"outgoing")?;
            tx.put(TREE_META, b"schema", br#"{"types":[{"id":3,"name":"Outgoing"}],"indexes":[]}"#)?;
            Ok::<_, HardwoodError>(())
        })?;
        drop(source);
        let receipt = target.replace_with_dir(source_dir.path(), &[STAGED])?;
        assert_eq!((receipt.dropped_trees, receipt.planted_trees), (4, 3));
        let transition: HookCatalog = decode_meta(&target.read(verify)?.0.unwrap())?;
        assert_eq!(transition.epoch, receipt.replacement_epoch);
        assert_eq!(transition.previous_names, BTreeMap::from([(3, "Outgoing".into())]));
        Ok(())
    }

    #[test]
    fn row_import_filters_staging_only_for_an_elmdb_catalog() -> Result<(), HardwoodError> {
        let dir = tempdir()?;
        let target = HardwoodStore::open(dir.path())?;
        let import = |elmdb: bool| {
            let mut meta = Vec::new();
            if elmdb {
                meta.push((b"format_magic".to_vec(), b"ELMDBV2\0".to_vec()));
                meta.push((b"schema".to_vec(), br#"{"types":[],"indexes":[]}"#.to_vec()));
            }
            meta.push((b"staging_trees".to_vec(), br#"["idx/5/1"]"#.to_vec()));
            let index = (b"idx/5/1".to_vec(), vec![(b"k".to_vec(), b"row".to_vec())]);
            target.replace_with_trees(vec![(TREE_META.to_vec(), meta), index], &[])
        };
        for elmdb in [true, false] {
            import(elmdb)?;
            target.read(|snap| {
                assert_eq!(snap.made(b"idx/5/1")?.is_some(), !elmdb);
                assert_eq!(snap.get(TREE_META, b"staging_trees")?.is_some(), !elmdb);
                assert_eq!(snap.get(TREE_META, META_HOOK_CATALOG)?, None);
                Ok::<_, HardwoodError>(())
            })?;
        }
        Ok(())
    }
}
