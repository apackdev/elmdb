//! Native `hardwood` projection cursor store + structured cursor envelopes (`api-decisions.md` §14).
//!
//! - Pins `hardwood`'s native `\0cursors[name]` via `Tx::advance(name, after, pin_seq)` (and reads
//!   via `Snap::cursor(name)`) so `hardwood`'s background checkpointer retains journal segments
//!   from `min(cursors())` onward up to `feed_cap`.
//! - Stores structured metadata (`rev`, `version`, `position { sequence, key? }`, `pass?`) under
//!   `TREE_META` key `cursor_env/<name>`.
//! - Supports symbolic `'thisCommit'` (resolved from `tx_commit_seq(tx)`) and `'readsFrom'`
//!   (resolved from `tx.reads_from()`) targets on both `position` and `pass`.
//! - While `pass` is active (multi-chunk full rebuild), pins `\0cursors[name]` at `pass` rather
//!   than the walking `position`, and enforces CAS on both `(native_pin, rev)` so concurrent
//!   updates that keep `pin_seq` unchanged never overwrite each other.
//! - Physically deletes both `hardwood`'s native `\0cursors[name]` (`Tx::end_cursor`) and
//!   `TREE_META` `cursor_env/<name>` on `reset_cursor_tx` and whole-DB replacement
//!   (`end_all_cursors_for_replacement_tx`), releasing journal retention pins immediately with zero
//!   per-cursor tombstones while preserving global ABA CAS monotonicity via a single lazy 8-byte
//!   `META_CURSOR_REV_HWM` counter.

use std::ops::Bound;

use hardwood::{Seq, Snap};

use crate::error::HardwoodError;
use crate::feed::{ChangedPosition, prune_feed_below_tx};
use crate::layout::{
    META_CURSOR_ENV_PREFIX, META_CURSOR_REV_HWM, TREE_META, decode_meta_u64, encode_meta_u64, seq_from_be_bytes,
    seq_to_be_bytes,
};
use crate::tx::Tx;

const ENVELOPE_FORMAT: u8 = 1;
const ENV_FLAG_HAS_POS_KEY: u8 = 0x01;
const ENV_FLAG_HAS_PASS: u8 = 0x02;
const ENV_FLAG_HAS_NATIVE_PIN: u8 = 0x04;
const ENV_FLAGS_KNOWN_MASK: u8 = 0b0000_0111;
const _: () = assert!(ENV_FLAGS_KNOWN_MASK == (ENV_FLAG_HAS_POS_KEY | ENV_FLAG_HAS_PASS | ENV_FLAG_HAS_NATIVE_PIN));
const MAX_CURSOR_NAME_BYTES: usize = 256;

/// Persisted value of a named projection cursor (`api-decisions.md` §14 `CursorValue`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredCursorValue {
    pub position: ChangedPosition,
    pub pass: Option<Seq>,
    pub version: u32,
    /// Exact sequence pinned in `hardwood`'s native `\0cursors[name]` (`pass.unwrap_or(position.sequence)`).
    pub native_pin: Seq,
    /// Monotonic per-cursor envelope revision incremented on every advance/reset so CAS detects
    /// concurrent updates even when `native_pin` stays unchanged (e.g., multi-chunk `pass` or
    /// same-commit `position.key` pagination).
    pub rev: u64,
}

/// Target for `position` on `advance_cursor_tx` (supports symbolic `'thisCommit'` and `'readsFrom'`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CursorPositionTarget {
    Concrete(ChangedPosition),
    ThisCommit,
    ReadsFrom,
}

/// Target for optional `pass` on `advance_cursor_tx`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CursorPassTarget {
    None,
    Concrete(Seq),
    ThisCommit,
    ReadsFrom,
}

/// Input to `advance_cursor_tx`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CursorAdvanceSpec {
    pub position: CursorPositionTarget,
    pub pass: CursorPassTarget,
    pub version: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CursorEnvelope {
    rev: u64,
    version: u32,
    position: ChangedPosition,
    pass: Option<Seq>,
    native_pin: Option<Seq>,
}

fn validate_cursor_name(name: &str) -> Result<(), HardwoodError> {
    if name.is_empty() || name.len() > MAX_CURSOR_NAME_BYTES || name.contains('\0') {
        return Err(HardwoodError::InvalidArgument(format!(
            "invalid cursor name '{name}': must be 1..={MAX_CURSOR_NAME_BYTES} bytes without NUL"
        )));
    }
    Ok(())
}

fn cursor_env_key(name: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(META_CURSOR_ENV_PREFIX.len() + name.len());
    key.extend_from_slice(META_CURSOR_ENV_PREFIX);
    key.extend_from_slice(name.as_bytes());
    key
}

pub(crate) fn cursor_env_range() -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
    // Prefix is `b"cursor_env/"` (ends with `/` = 0x2f); exclusive upper bound is `b"cursor_env0"` (0x30).
    let mut end = META_CURSOR_ENV_PREFIX.to_vec();
    *end.last_mut().expect("non-empty prefix") += 1;
    (Bound::Included(META_CURSOR_ENV_PREFIX.to_vec()), Bound::Excluded(end))
}

fn encode_envelope(env: &CursorEnvelope) -> Result<Vec<u8>, HardwoodError> {
    let mut flags = 0u8;
    if env.position.key.is_some() {
        flags |= ENV_FLAG_HAS_POS_KEY;
    }
    if env.pass.is_some() {
        flags |= ENV_FLAG_HAS_PASS;
    }
    if env.native_pin.is_some() {
        flags |= ENV_FLAG_HAS_NATIVE_PIN;
    }

    let mut buf = Vec::with_capacity(40);
    buf.push(ENVELOPE_FORMAT);
    buf.push(flags);
    buf.extend_from_slice(&env.rev.to_le_bytes());
    buf.extend_from_slice(&env.version.to_le_bytes());
    buf.extend_from_slice(&seq_to_be_bytes(env.position.sequence));
    if let Some(ref k) = env.position.key {
        let len = u32::try_from(k.len())
            .map_err(|_| HardwoodError::InvalidArgument("cursor continuation key exceeds u32::MAX".to_owned()))?;
        buf.extend_from_slice(&len.to_le_bytes());
        buf.extend_from_slice(k.as_bytes());
    }
    if let Some(pass) = env.pass {
        buf.extend_from_slice(&seq_to_be_bytes(pass));
    }
    if let Some(pin) = env.native_pin {
        buf.extend_from_slice(&seq_to_be_bytes(pin));
    }
    Ok(buf)
}

fn decode_envelope(raw: &[u8]) -> Result<CursorEnvelope, HardwoodError> {
    if raw.len() < 22 {
        return Err(HardwoodError::Corrupted(format!("cursor envelope too short ({} bytes)", raw.len())));
    }
    if raw[0] != ENVELOPE_FORMAT {
        return Err(HardwoodError::Corrupted(format!("unsupported cursor envelope version {}", raw[0])));
    }
    let flags = raw[1];
    if (flags & !ENV_FLAGS_KNOWN_MASK) != 0 {
        return Err(HardwoodError::Corrupted(format!("unknown cursor envelope flags 0x{flags:02x}")));
    }
    let rev = u64::from_le_bytes(raw[2..10].try_into().expect("8 bytes"));
    let version = u32::from_le_bytes([raw[10], raw[11], raw[12], raw[13]]);
    let pos_seq = seq_from_be_bytes(raw[14..22].try_into().expect("8 bytes"));
    let mut off = 22usize;

    let pos_key = if (flags & ENV_FLAG_HAS_POS_KEY) != 0 {
        if raw.len().saturating_sub(off) < 4 {
            return Err(HardwoodError::Corrupted("truncated cursor envelope key length".to_owned()));
        }
        let len = u32::from_le_bytes(raw[off..off + 4].try_into().expect("4 bytes")) as usize;
        off += 4;
        if raw.len().saturating_sub(off) < len {
            return Err(HardwoodError::Corrupted("truncated cursor envelope key bytes".to_owned()));
        }
        let k = std::str::from_utf8(&raw[off..off + len])
            .map_err(|e| HardwoodError::Corrupted(format!("invalid UTF-8 in cursor envelope key: {e}")))?
            .to_owned();
        off += len;
        Some(k)
    } else {
        None
    };

    let pass = if (flags & ENV_FLAG_HAS_PASS) != 0 {
        if raw.len().saturating_sub(off) < 8 {
            return Err(HardwoodError::Corrupted("truncated cursor envelope pass seq".to_owned()));
        }
        let s = seq_from_be_bytes(raw[off..off + 8].try_into().expect("8 bytes"));
        off += 8;
        Some(s)
    } else {
        None
    };

    let native_pin = if (flags & ENV_FLAG_HAS_NATIVE_PIN) != 0 {
        if raw.len().saturating_sub(off) < 8 {
            return Err(HardwoodError::Corrupted("truncated cursor envelope native_pin seq".to_owned()));
        }
        let s = seq_from_be_bytes(raw[off..off + 8].try_into().expect("8 bytes"));
        off += 8;
        Some(s)
    } else {
        None
    };

    if off != raw.len() {
        return Err(HardwoodError::Corrupted(format!("trailing bytes in cursor envelope ({} vs {})", raw.len(), off)));
    }

    Ok(CursorEnvelope { rev, version, position: ChangedPosition { sequence: pos_seq, key: pos_key }, pass, native_pin })
}

fn read_cursor_rev_hwm_tx(tx: &mut Tx<'_, '_>) -> Result<Option<u64>, HardwoodError> {
    match tx.get(TREE_META, META_CURSOR_REV_HWM)? {
        Some(raw) => Ok(Some(decode_meta_u64(&raw, "cursor_rev_hwm")?)),
        None => Ok(None),
    }
}

fn next_cursor_rev_tx(tx: &mut Tx<'_, '_>, floor: u64) -> Result<u64, HardwoodError> {
    let base = read_cursor_rev_hwm_tx(tx)?.unwrap_or(0).max(floor);
    let next = base.checked_add(1).ok_or_else(|| HardwoodError::Corrupted("cursor rev u64 overflow".to_owned()))?;
    tx.put(TREE_META, META_CURSOR_REV_HWM, &encode_meta_u64(next))?;
    Ok(next)
}

/// Reads the active projection cursor `name` from a `Snap`, verifying consistency with `hardwood`'s
/// native `Snap::cursor(name)` (recording `\0cursors[name]` in tracked reads).
pub fn read_cursor_snap(snap: &mut Snap<'_>, name: &str) -> Result<Option<StoredCursorValue>, HardwoodError> {
    validate_cursor_name(name)?;
    let native = snap.cursor(name.as_bytes())?;
    let Some(raw_env) = snap.get(TREE_META, &cursor_env_key(name))? else {
        return Ok(None);
    };
    let env = decode_envelope(&raw_env)?;
    let expected_pin = env.native_pin.unwrap_or(env.position.sequence);
    if native != Some(expected_pin) {
        return Err(HardwoodError::Corrupted(format!(
            "cursor '{name}' desync: native hardwood pin {native:?} != envelope pin {expected_pin:?}"
        )));
    }
    Ok(Some(StoredCursorValue {
        position: env.position,
        pass: env.pass,
        version: env.version,
        native_pin: expected_pin,
        rev: env.rev,
    }))
}

/// Reads the active projection cursor `name` inside an open `Tx`.
pub fn read_cursor_tx(tx: &mut Tx<'_, '_>, name: &str) -> Result<Option<StoredCursorValue>, HardwoodError> {
    validate_cursor_name(name)?;
    let Some(raw_env) = tx.get(TREE_META, &cursor_env_key(name))? else {
        return Ok(None);
    };
    let env = decode_envelope(&raw_env)?;
    let pin = env.native_pin.unwrap_or(env.position.sequence);
    Ok(Some(StoredCursorValue {
        position: env.position,
        pass: env.pass,
        version: env.version,
        native_pin: pin,
        rev: env.rev,
    }))
}

/// Advances (or creates) projection cursor `name` inside an open `Tx` with CAS against BOTH
/// `hardwood`'s native `\0cursors[name]` (`Tx::advance`) AND the envelope's monotonic `rev`,
/// resolving symbolic `'thisCommit'` and `'readsFrom'` targets and returning the concrete
/// [`StoredCursorValue`] written.
///
/// - `expected` is the [`StoredCursorValue`] observed when `read_cursor_*` ran (`None` when the
///   cursor was absent).
/// - Fails with [`HardwoodError::CursorMoved`] if another writer concurrently moved or reset `name`
///   (even if `native_pin` stayed unchanged during a multi-chunk `pass` or same-commit pagination),
///   or [`HardwoodError::NotInHistory`] if `pin_seq` or `position.sequence` is not in `hardwood`'s
///   history.
pub fn advance_cursor_tx(
    tx: &mut Tx<'_, '_>,
    name: &str,
    expected: Option<&StoredCursorValue>,
    spec: &CursorAdvanceSpec,
) -> Result<StoredCursorValue, HardwoodError> {
    advance_cursor_in_unit(tx, name, expected, spec, &mut 0)
}

/// The actor owns this high-water mark outside every savepoint. Rolling back a
/// savepoint restores the envelope and persisted counter, but cannot reissue a token.
pub(crate) fn advance_cursor_in_unit(
    tx: &mut Tx<'_, '_>,
    name: &str,
    expected: Option<&StoredCursorValue>,
    spec: &CursorAdvanceSpec,
    issued: &mut u64,
) -> Result<StoredCursorValue, HardwoodError> {
    validate_cursor_name(name)?;
    if let CursorPositionTarget::Concrete(p) = &spec.position
        && let Some(key) = &p.key
    {
        crate::feed::ContinuationKey::parse(key)?;
    }
    let reads_from = tx.reads_from()?;
    let this_commit = crate::store::tx_commit_seq(tx)?;

    // Hardwood accepts the pending sequence for symbolic placement. A numeric
    // target must already be in history, even if this very write would create it.
    let position = match &spec.position {
        CursorPositionTarget::Concrete(p) if p.sequence == this_commit => {
            return Err(HardwoodError::NotInHistory { seq: this_commit });
        }
        CursorPositionTarget::Concrete(p) => p.clone(),
        CursorPositionTarget::ThisCommit => ChangedPosition::at(this_commit),
        CursorPositionTarget::ReadsFrom => ChangedPosition::at(reads_from),
    };
    let pass = match spec.pass {
        CursorPassTarget::None => None,
        CursorPassTarget::Concrete(s) if s == this_commit => {
            return Err(HardwoodError::NotInHistory { seq: this_commit });
        }
        CursorPassTarget::Concrete(s) => Some(s),
        CursorPassTarget::ThisCommit => Some(this_commit),
        CursorPassTarget::ReadsFrom => Some(reads_from),
    };

    // Per `api-decisions.md` §14 item 5: while `pass` is active, pin hardwood's native cursor at
    // `pass` so journal segments from `pass` onward remain protected across full-pass chunks.
    let pin_seq = pass.unwrap_or(position.sequence);

    // Enforce envelope `(native_pin, rev)` CAS alongside native `Tx::advance` CAS
    // (catches concurrent updates that keep `pin_seq` unchanged and prevents ABA collisions across
    // delete/recreate via `META_CURSOR_REV_HWM`).
    let env_key = cursor_env_key(name);
    let existing_env = match tx.get(TREE_META, &env_key)? {
        Some(raw) => Some(decode_envelope(&raw)?),
        None => None,
    };
    let (native_after, rev_floor) = match expected {
        Some(exp) => match &existing_env {
            Some(env) if env.rev == exp.rev && env.native_pin.unwrap_or(env.position.sequence) == exp.native_pin => {
                (Some(exp.native_pin), env.rev)
            }
            _ => return Err(HardwoodError::CursorMoved),
        },
        None => match &existing_env {
            Some(_) => return Err(HardwoodError::CursorMoved),
            None => (None, 0),
        },
    };

    // Validate `position.sequence` against hardwood's history even when `pass` is active (since
    // `Tx::advance` only validates `pin_seq`).
    if position.sequence != pin_seq && !tx.holds(position.sequence)? {
        return Err(HardwoodError::NotInHistory { seq: position.sequence });
    }

    tx.advance(name.as_bytes(), native_after, pin_seq)?;
    let next_rev = next_cursor_rev_tx(tx, rev_floor.max(*issued))?;
    *issued = next_rev;

    let env = CursorEnvelope {
        rev: next_rev,
        version: spec.version,
        position: position.clone(),
        pass,
        native_pin: Some(pin_seq),
    };
    tx.put(TREE_META, &env_key, &encode_envelope(&env)?)?;

    Ok(StoredCursorValue { position, pass, version: spec.version, native_pin: pin_seq, rev: next_rev })
}

/// Resets (removes) projection cursor `name` inside an open `Tx` without read-modify-advance,
/// physically deleting both `hardwood`'s native `\0cursors[name]` (`Tx::end_cursor`) and the
/// `TREE_META` `cursor_env/<name>` entry so journal retention pins and metadata rows are released
/// immediately.
pub fn reset_cursor_tx(tx: &mut Tx<'_, '_>, name: &str) -> Result<bool, HardwoodError> {
    validate_cursor_name(name)?;
    let env_key = cursor_env_key(name);
    let Some(raw) = tx.get(TREE_META, &env_key)? else {
        return Ok(false);
    };
    let env = decode_envelope(&raw)?;
    let old_pin = env.native_pin.unwrap_or(env.position.sequence);
    // `META_CURSOR_REV_HWM` (>= `env.rev`) was already persisted atomically by `advance_cursor_tx`,
    // so deleting `cursor_env/<name>` preserves monotonic ABA revision numbers on future re-creates.
    tx.end_cursor(name.as_bytes(), old_pin)?;
    let _ = tx.delete(TREE_META, &env_key)?;
    Ok(true)
}

/// Ends every existing native `\0cursors[name]` entry in the target database inside a whole-DB
/// replacement commit (`replace_with_*` / `clear` / `reset`) BEFORE `TREE_META` is replaced, and
/// returns the preserved `META_CURSOR_REV_HWM` (if any cursors ever existed) so future cursor
/// creates remain strictly ABA-monotonic while leaving zero `cursor_env/*` tombstones or native
/// cursor pins behind.
pub(crate) fn end_all_cursors_for_replacement_tx(tx: &mut Tx<'_, '_>) -> Result<Option<u64>, HardwoodError> {
    let mut max_rev = read_cursor_rev_hwm_tx(tx)?;
    let range = cursor_env_range();
    let mut lower = range.0;
    loop {
        let rows = tx.scan(TREE_META, &(lower, range.1.clone()), false, 64)?;
        let got = rows.len();
        if got == 0 {
            break;
        }
        let last_k = rows[got - 1].0.clone();
        for (raw_k, raw_v) in rows {
            let Some(name_bytes) = raw_k.strip_prefix(META_CURSOR_ENV_PREFIX) else {
                continue;
            };
            let env = decode_envelope(&raw_v)?;
            max_rev = Some(max_rev.unwrap_or(0).max(env.rev));
            let old_pin = env.native_pin.unwrap_or(env.position.sequence);
            tx.end_cursor(name_bytes, old_pin)?;
        }
        if got < 64 {
            break;
        }
        lower = Bound::Excluded(last_k);
    }
    Ok(max_rev)
}

/// Returns the minimum `native_pin` across all active projection cursors in a `Snap`.
pub fn min_active_cursor_pin_snap(snap: &mut Snap<'_>) -> Result<Option<Seq>, HardwoodError> {
    let range = cursor_env_range();
    let mut min_pin: Option<Seq> = None;
    let mut lower = range.0;
    loop {
        let rows = snap.scan(TREE_META, &(lower, range.1.clone()), false, 64)?;
        let got = rows.len();
        if got == 0 {
            break;
        }
        let last_k = rows[got - 1].0.clone();
        for (_, raw_v) in rows {
            let env = decode_envelope(&raw_v)?;
            let pin = env.native_pin.unwrap_or(env.position.sequence);
            min_pin = Some(match min_pin {
                Some(cur) => cur.min(pin),
                None => pin,
            });
        }
        if got < 64 {
            break;
        }
        lower = Bound::Excluded(last_k);
    }
    Ok(min_pin)
}

/// Returns the minimum `native_pin` across all active projection cursors in an open `Tx`.
pub fn min_active_cursor_pin_tx(tx: &mut Tx<'_, '_>) -> Result<Option<Seq>, HardwoodError> {
    let range = cursor_env_range();
    let mut min_pin: Option<Seq> = None;
    let mut lower = range.0;
    loop {
        let rows = tx.scan(TREE_META, &(lower, range.1.clone()), false, 64)?;
        let got = rows.len();
        if got == 0 {
            break;
        }
        let last_k = rows[got - 1].0.clone();
        for (_, raw_v) in rows {
            let env = decode_envelope(&raw_v)?;
            let pin = env.native_pin.unwrap_or(env.position.sequence);
            min_pin = Some(match min_pin {
                Some(cur) => cur.min(pin),
                None => pin,
            });
        }
        if got < 64 {
            break;
        }
        lower = Bound::Excluded(last_k);
    }
    Ok(min_pin)
}

/// Active projection cursor snapshot returned by [`list_cursors_for_dump_snap`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DumpCursorEntry {
    pub name: String,
    pub value: StoredCursorValue,
    pub caught_up: bool,
}

/// Lists every active projection cursor in `snap` together with a `caught_up` flag (`true` iff
/// `pass == None`, `position.key == None`, and no `TREE_FEED` entries exist after `position.sequence`).
pub fn list_cursors_for_dump_snap(snap: &mut Snap<'_>) -> Result<Vec<DumpCursorEntry>, HardwoodError> {
    let range = cursor_env_range();
    let mut out = Vec::new();
    let mut lower = range.0;
    loop {
        let rows = snap.scan(TREE_META, &(lower, range.1.clone()), false, 64)?;
        let got = rows.len();
        if got == 0 {
            break;
        }
        let last_k = rows[got - 1].0.clone();
        for (raw_k, raw_v) in rows {
            let Some(name_bytes) = raw_k.strip_prefix(META_CURSOR_ENV_PREFIX) else {
                continue;
            };
            let env = decode_envelope(&raw_v)?;
            let name = std::str::from_utf8(name_bytes)
                .map_err(|e| HardwoodError::Corrupted(format!("invalid UTF-8 cursor name in TREE_META: {e}")))?
                .to_owned();
            let expected_pin = env.native_pin.unwrap_or(env.position.sequence);
            let native = snap.cursor(name_bytes)?;
            if native != Some(expected_pin) {
                return Err(HardwoodError::Corrupted(format!(
                    "cursor '{name}' desync: native hardwood pin {native:?} != envelope pin {expected_pin:?}"
                )));
            }
            let caught_up = env.pass.is_none()
                && env.position.key.is_none()
                && !crate::feed::has_feed_entries_after_snap(snap, env.position.sequence)?;
            out.push(DumpCursorEntry {
                name,
                value: StoredCursorValue {
                    position: env.position,
                    pass: env.pass,
                    version: env.version,
                    native_pin: expected_pin,
                    rev: env.rev,
                },
                caught_up,
            });
        }
        lower = Bound::Excluded(last_k);
    }
    Ok(out)
}

/// Part-1 active-cursor feed pruner (`api-decisions.md` §14 item 4): called once at unit commit
/// finalization whenever any cursor was advanced or reset, pruning `TREE_FEED` entries strictly
/// below `min(active cursors)` and raising `meta["feed_deleted_through"]`.
pub fn prune_feed_to_active_cursors_tx(tx: &mut Tx<'_, '_>) -> Result<Option<Seq>, HardwoodError> {
    let Some(floor) = min_active_cursor_pin_tx(tx)? else {
        return Ok(None);
    };
    prune_feed_below_tx(tx, floor)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_symbolic_targets_can_name_the_pending_commit() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::HardwoodStore::open(dir.path()).unwrap();
        let (cursor, commit) = store
            .write(|tx| {
                let pending = crate::tx_commit_seq(tx)?;
                let position = CursorPositionTarget::Concrete(ChangedPosition::at(pending));
                let pass = CursorPassTarget::Concrete(pending);
                for (pos, target) in [
                    (position.clone(), CursorPassTarget::None),
                    (position, CursorPassTarget::ReadsFrom),
                    (CursorPositionTarget::ReadsFrom, pass),
                ] {
                    let spec = CursorAdvanceSpec { position: pos, pass: target, version: 1 };
                    let result = advance_cursor_tx(tx, "test", None, &spec);
                    assert!(matches!(result,Err(HardwoodError::NotInHistory{seq}) if seq == pending));
                    assert!(read_cursor_tx(tx, "test")?.is_none());
                }
                let spec = CursorAdvanceSpec {
                    position: CursorPositionTarget::ThisCommit,
                    pass: CursorPassTarget::ThisCommit,
                    version: 1,
                };
                advance_cursor_tx(tx, "test", None, &spec)
            })
            .unwrap();
        assert_eq!(cursor.position.sequence, commit.seq);
        assert_eq!(cursor.pass, Some(commit.seq));
        let (next, _) = store
            .write(|tx| {
                let spec = CursorAdvanceSpec {
                    position: CursorPositionTarget::Concrete(cursor.position.clone()),
                    pass: CursorPassTarget::Concrete(commit.seq),
                    version: 2,
                };
                advance_cursor_tx(tx, "test", Some(&cursor), &spec)
            })
            .unwrap();
        assert_eq!(next.pass, Some(commit.seq));
        assert_eq!(next.position, cursor.position);
    }

    #[test]
    fn a_cursor_name_has_a_length_and_no_nul() {
        let longest = "n".repeat(MAX_CURSOR_NAME_BYTES);
        for name in ["n", "with space/and:signs", "\u{1f332}", longest.as_str()] {
            validate_cursor_name(name).unwrap();
        }
        let too_long = format!("{longest}n");
        // The limit is on bytes: this one has fewer characters than it allows.
        let too_long_in_bytes = "\u{1f332}".repeat(MAX_CURSOR_NAME_BYTES / 4 + 1);
        for name in ["", "\0", "a\0b", too_long.as_str(), too_long_in_bytes.as_str()] {
            let refused = validate_cursor_name(name);
            assert!(matches!(refused, Err(HardwoodError::InvalidArgument(_))), "{} bytes: {refused:?}", name.len());
        }
    }

    #[test]
    fn an_envelope_cut_short_anywhere_is_corrupt() {
        let position = ChangedPosition::at(Seq::new(2, 5));
        let least = CursorEnvelope { rev: 1, version: 7, position, pass: None, native_pin: None };
        let most = CursorEnvelope {
            position: ChangedPosition { sequence: Seq::new(2, 5), key: Some("0001@0000000200000005:note".to_owned()) },
            pass: Some(Seq::new(2, 4)),
            native_pin: Some(Seq::new(2, 3)),
            ..least.clone()
        };
        for (envelope, len) in [(least, 22), (most, 22 + 4 + 26 + 8 + 8)] {
            let whole = encode_envelope(&envelope).unwrap();
            assert_eq!(whole.len(), len);
            assert_eq!(decode_envelope(&whole).unwrap(), envelope);
            for kept in 0..len {
                let cut = decode_envelope(&whole[..kept]);
                assert!(matches!(cut, Err(HardwoodError::Corrupted(_))), "{kept} of {len} bytes: {cut:?}");
            }
        }
    }
}
