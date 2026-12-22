//! Order keys keep the exact score at insertion. A correction inside the
//! same cell updates only the node. The mask tracks live corrections.
//! Aliases share a reference count so removing one cannot hide another.
//! Unmarked cells retain direct Top-K and ordinal seeks.

use super::*;
use std::ops::Bound;

type Row = (EntityKey, f64);
type Prefix = [u8; 9];

// ceil(log2(1 / (256 * DEFAULT_TOLERANCE))) = 9. The format fixes
// precision independent of any platform's math library.
const SIGNIFICAND: u32 = 9;
const _: () = assert!(
    DEFAULT_TOLERANCE * 256.0 * ((1u32 << SIGNIFICAND) as f64) >= 1.0
        && DEFAULT_TOLERANCE * 256.0 * ((1u32 << SIGNIFICAND) as f64) < 2.0
);

const SHIFT: u32 = 52 - SIGNIFICAND;
const HALF: u64 = 1 << (SHIFT - 1);

// Round in sortable-bit space. Powers of two, especially the stationary
// score 1.0 on regular graphs, fall inside a cell instead of on its edge.
// Finite f64 keys leave at least one full exponent band at either end.
fn prefix(x: f64) -> Prefix {
    let bits = u64::from_be_bytes(inv_sortable_f64(x));
    let lower = ((bits + HALF) >> SHIFT << SHIFT) - HALF;
    let mut key = [TAG_ORDER; 9];
    key[1..].copy_from_slice(&lower.to_be_bytes());
    key
}

fn mask(cell: Prefix) -> u64 {
    let lower = u64::from_be_bytes(cell[1..].try_into().expect("8"));
    1 << ((lower >> SHIFT) & 63)
}

pub(super) fn same(a: f64, b: f64) -> bool {
    prefix(a) == prefix(b)
}

pub(super) fn marked(layout: RankLayout, x: f64) -> bool {
    matches!(layout, RankLayout::Cells(changed) if changed & mask(prefix(x)) != 0)
}

/// Count only transitions between an exact and a divergent physical score.
/// Successive corrections in the same cell do not change the count.
pub(super) fn track(budget: &mut RankBudget, indexed: f64, add: bool) -> Result<()> {
    let RankLayout::Cells(bits) = &mut budget.layout else {
        return Err(corrupt());
    };
    let bit = mask(prefix(indexed));
    let count = &mut budget.counts[bit.trailing_zeros() as usize];
    if add {
        *count = count.checked_add(1).ok_or_else(corrupt)?;
        *bits |= bit;
    } else {
        *count = count.checked_sub(1).ok_or_else(corrupt)?;
        if *count == 0 {
            *bits &= !bit;
        }
    }
    Ok(())
}

/// Both foreground maintenance and drain writeback use the original
/// physical score for rekeying, even across repeated in-cell corrections.
pub(super) fn write<W: KvMut>(
    txn: &mut W,
    db: SubDbHandle,
    budget: &mut RankBudget,
    key: EntityKey,
    old: Option<(f64, f64)>,
    node: RankNode,
) -> Result<()> {
    if let Some((indexed, previous)) = old {
        let shifted = matches!(budget.layout, RankLayout::Cells(_)) && indexed != node.x && same(indexed, node.x);
        if (previous != indexed) != shifted {
            track(budget, indexed, shifted)?;
        }
        if shifted {
            let mut raw = [0; 32];
            raw[..24].copy_from_slice(&node.encode());
            raw[24..].copy_from_slice(&indexed.to_le_bytes());
            txn.put(db, &node_key(key), &raw)?;
            return Ok(());
        }
        if indexed != node.x {
            txn.remove(db, &order_key(indexed, key))?;
        }
    }
    if old.is_none_or(|(indexed, _)| indexed != node.x) {
        txn.put(db, &order_key(node.x, key), &[])?;
    }
    txn.put(db, &node_key(key), &node.encode())?;
    Ok(())
}

fn corrupt() -> ElmdbError {
    ElmdbError::new(ErrorCode::Corrupted, "corrupt rank order cell")
}

pub(super) fn parse(key: &[u8]) -> Result<Row> {
    if key.len() != 17 {
        return Err(corrupt());
    }
    let x = decode_inv_sortable_f64(key[1..9].try_into().expect("8"))?;
    let ek = EntityKey::from_be_bytes(key[9..].try_into().expect("8"));
    Ok((ek, x))
}

fn compare(a: &Row, b: &Row) -> Ordering {
    b.1.partial_cmp(&a.1).expect("finite scores").then_with(|| a.0.cmp(&b.0))
}

// Batch the exact lookups in key order. Even a million-way tie
// requires a fixed amount of scratch space.
#[derive(Default)]
struct Pending {
    keys: [[u8; 9]; 32],
    len: usize,
}

impl Pending {
    fn flush<R: KvRead>(
        &mut self,
        txn: &R,
        db: SubDbHandle,
        cell: Prefix,
        mut visit: impl FnMut(Row) -> Result<()>,
    ) -> Result<()> {
        if self.len == 0 {
            return Ok(());
        }
        let keys = &mut self.keys[..self.len];
        keys.sort_unstable();
        txn.get_many_with(db, keys, |i, value| -> Result<()> {
            let x = StoredNode::decode(value.ok_or_else(corrupt)?)?.x;
            if prefix(x) != cell {
                return Err(corrupt());
            }
            visit((EntityKey::from_be_bytes(keys[i][1..].try_into().expect("8")), x))
        })?;
        self.len = 0;
        Ok(())
    }

    fn feed<R: KvRead>(
        &mut self,
        txn: &R,
        db: SubDbHandle,
        cell: Prefix,
        row: Row,
        visit: impl FnMut(Row) -> Result<()>,
    ) -> Result<()> {
        self.keys[self.len] = node_key(row.0);
        self.len += 1;
        if self.len == self.keys.len() {
            self.flush(txn, db, cell, visit)?;
        }
        Ok(())
    }
}

// The last cell can straddle the limit. Once full, use the remaining
// output slots as a worst-first heap. No second allocation proportional to K.
fn retain_best(heap: &mut [Row], row: Row, cmp: impl Fn(&Row, &Row) -> Ordering) {
    if cmp(&row, &heap[0]) != Ordering::Less {
        return;
    }
    let mut pos = 0;
    while pos * 2 + 1 < heap.len() {
        let mut child = pos * 2 + 1;
        if child + 1 < heap.len() && cmp(&heap[child], &heap[child + 1]) == Ordering::Less {
            child += 1;
        }
        if cmp(&heap[child], &row) != Ordering::Greater {
            break;
        }
        heap[pos] = heap[child];
        pos = child;
    }
    heap[pos] = row;
}

pub(super) fn ranked<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    changed: u64,
    reverse: bool,
    cap: usize,
    budget: &mut crate::ScanBudget<'_>,
) -> Result<Vec<Row>> {
    let cmp = |a: &Row, b: &Row| if reverse { compare(b, a) } else { compare(a, b) };
    let mut out = Vec::new();
    let mut start = 0;
    let mut cell = [0; 9];
    let mut pending = Pending::default();
    let mut offer = |rows: &mut Vec<Row>, from: usize, row| {
        if rows.len() == cap {
            budget.check_cancel()?;
            retain_best(&mut rows[from..], row, cmp);
        } else {
            budget.charge(16)?;
            rows.push(row);
            if rows.len() == cap {
                rows[from..].sort_unstable_by(|a, b| cmp(b, a));
            }
        }
        Ok(())
    };
    // Some write transactions hold the read-set lock throughout a scan
    // callback. A cursor lets us batch node gets between cursor steps.
    let mut cursor = txn.cursor(db)?;
    let mut entry = if reverse {
        match cursor.seek_ge(&[TAG_ORDER + 1])? {
            Some(_) => cursor.prev()?,
            None => cursor.last()?,
        }
    } else {
        cursor.seek_ge(&[TAG_ORDER])?
    };
    while let Some((key, _)) = entry {
        if key.first() != Some(&TAG_ORDER) {
            break;
        }
        let row = parse(&key)?;
        let next = prefix(row.1);
        if next != cell {
            pending.flush(txn, db, cell, |r| offer(&mut out, start, r))?;
            if out.len() == cap {
                break;
            }
            out[start..].sort_unstable_by(cmp);
            start = out.len();
            cell = next;
        }
        if changed & mask(cell) == 0 {
            offer(&mut out, start, row)?;
            if out.len() == cap {
                break;
            }
            start = out.len();
        } else {
            pending.feed(txn, db, cell, row, |r| offer(&mut out, start, r))?;
        }
        entry = if reverse { cursor.prev()? } else { cursor.next()? };
    }
    pending.flush(txn, db, cell, |r| offer(&mut out, start, r))?;
    out[start..].sort_unstable_by(cmp);
    Ok(out)
}

/// Share one count and one exact scan per marked cell. Return false when
/// the store cannot count the preceding keys.
pub(super) fn ordinals<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    targets: &mut [Row],
    budget: &crate::ScanBudget<'_>,
    visit: &mut impl FnMut(EntityKey, Option<u64>),
) -> Result<bool> {
    targets.sort_unstable_by(compare);
    for group in targets.chunk_by(|a, b| same(a.1, b.1)) {
        budget.check_cancel()?;
        let cell = prefix(group[0].1);
        let Some(mut rank) = txn.count_in(db, Bound::Included(&[TAG_ORDER]), Bound::Excluded(&cell))? else {
            return Ok(false);
        };
        // A row advances every target strictly after it. Increment the first
        // such slot and take a prefix sum at the end, O(log targets) per row.
        let mut steps = [0u64; ORDINAL_BATCH];
        let mut count = |row| {
            let i = group.partition_point(|target| compare(target, &row) != Ordering::Greater);
            if i < group.len() {
                steps[i] += 1;
            }
            Ok(())
        };
        let mut pending = Pending::default();
        let mut cursor = txn.cursor(db)?;
        let mut entry = cursor.seek_ge(&cell)?;
        while let Some((k, _)) = entry {
            budget.check_cancel()?;
            if k.first() != Some(&TAG_ORDER) {
                break;
            }
            let row = parse(&k)?;
            if prefix(row.1) != cell {
                break;
            }
            pending.feed(txn, db, cell, row, &mut count)?;
            entry = cursor.next()?;
        }
        budget.check_cancel()?;
        pending.flush(txn, db, cell, count)?;
        for (&(key, _), step) in group.iter().zip(steps) {
            budget.check_cancel()?;
            rank += step;
            visit(key, Some(rank));
        }
    }
    Ok(true)
}
