//! Lock-free storage operation counters for deterministic CI efficiency assertions.
//!
//! Completely compiled out (zero instructions, zero static memory) unless the `op-counts`
//! Cargo feature is explicitly enabled (e.g. `cargo test -p elmdb --features op-counts --test read_counts`).

#[cfg(feature = "op-counts")]
use crate::layout::{TREE_BLOBS, TREE_ENTITIES, TREE_EXT_ID, TREE_META};

/// Snapshot of hardwood storage and actor-crossing operation counts.
///
/// Read costs are summed per completed snapshot. Hardwood includes nested reads
/// on the same store in the outer snapshot's totals. Measure the inner call
/// separately when comparing copy costs across nested readers.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct OpCounts {
    /// Number of `hardwood::Db::read` / `read_kept` snapshots opened.
    pub snapshots: u64,
    /// Number of cross-thread channel crossings (`Queue::call` / `Queue::send` to the actor thread).
    pub actor_hops: u64,
    /// Number of `hardwood::Snap::get` point reads executed.
    pub hw_gets: u64,
    /// Number of `hardwood::Snap::scan` range scans executed.
    pub hw_scans: u64,
    /// Total rows returned across all `hardwood::Snap::scan` calls.
    pub hw_scan_rows: u64,
    /// Number of `hardwood::Snap::{count, count_in, rank, select}` order-statistic calls.
    pub hw_counts: u64,
    /// Subset of `hw_gets` targeting `meta`.
    pub meta_gets: u64,
    /// Subset of `hw_gets` targeting `ext_id`.
    pub ext_id_gets: u64,
    /// Subset of `hw_gets` targeting `entities`.
    pub entity_gets: u64,
    /// Subset of `hw_gets` targeting `blobs`.
    pub blob_gets: u64,
    /// Whole tree pages copied across snapshots (`hardwood::Snap::pages_read()`).
    pub pages_read: u64,
    /// Bytes in those whole pages, using each file's actual page size.
    pub page_bytes: u64,
    /// Bytes copied by Hardwood's partial tree page reads.
    pub partial_bytes: u64,
    /// Copies of spilled values and keys, which can each span multiple pages.
    pub overflow_reads: u64,
    /// Bytes in those copies, without rounding up to a page boundary.
    pub overflow_bytes: u64,
    /// Readings of the journal from its start (`hardwood::Db::changes` for anything before the head).
    pub journal_reads: u64,
}

impl OpCounts {
    /// Component-wise difference `self - earlier`.
    pub fn delta_since(self, earlier: Self) -> Self {
        Self {
            snapshots: self.snapshots.saturating_sub(earlier.snapshots),
            actor_hops: self.actor_hops.saturating_sub(earlier.actor_hops),
            hw_gets: self.hw_gets.saturating_sub(earlier.hw_gets),
            hw_scans: self.hw_scans.saturating_sub(earlier.hw_scans),
            hw_scan_rows: self.hw_scan_rows.saturating_sub(earlier.hw_scan_rows),
            hw_counts: self.hw_counts.saturating_sub(earlier.hw_counts),
            meta_gets: self.meta_gets.saturating_sub(earlier.meta_gets),
            ext_id_gets: self.ext_id_gets.saturating_sub(earlier.ext_id_gets),
            entity_gets: self.entity_gets.saturating_sub(earlier.entity_gets),
            blob_gets: self.blob_gets.saturating_sub(earlier.blob_gets),
            pages_read: self.pages_read.saturating_sub(earlier.pages_read),
            page_bytes: self.page_bytes.saturating_sub(earlier.page_bytes),
            partial_bytes: self.partial_bytes.saturating_sub(earlier.partial_bytes),
            overflow_reads: self.overflow_reads.saturating_sub(earlier.overflow_reads),
            overflow_bytes: self.overflow_bytes.saturating_sub(earlier.overflow_bytes),
            journal_reads: self.journal_reads.saturating_sub(earlier.journal_reads),
        }
    }
}

#[cfg(all(feature = "op-counts", not(any(loom, shuttle))))]
mod imp {
    use elmdb_storage::locks::sync::{AtomicU64, Ordering};

    use super::{OpCounts, TREE_BLOBS, TREE_ENTITIES, TREE_EXT_ID, TREE_META};

    static SNAPSHOTS: AtomicU64 = AtomicU64::new(0);
    static ACTOR_HOPS: AtomicU64 = AtomicU64::new(0);
    static HW_GETS: AtomicU64 = AtomicU64::new(0);
    static HW_SCANS: AtomicU64 = AtomicU64::new(0);
    static HW_SCAN_ROWS: AtomicU64 = AtomicU64::new(0);
    static HW_COUNTS: AtomicU64 = AtomicU64::new(0);
    static META_GETS: AtomicU64 = AtomicU64::new(0);
    static EXT_ID_GETS: AtomicU64 = AtomicU64::new(0);
    static ENTITY_GETS: AtomicU64 = AtomicU64::new(0);
    static BLOB_GETS: AtomicU64 = AtomicU64::new(0);
    static PAGES_READ: AtomicU64 = AtomicU64::new(0);
    static PAGE_BYTES: AtomicU64 = AtomicU64::new(0);
    static PARTIAL_BYTES: AtomicU64 = AtomicU64::new(0);
    static OVERFLOW_READS: AtomicU64 = AtomicU64::new(0);
    static OVERFLOW_BYTES: AtomicU64 = AtomicU64::new(0);
    static JOURNAL_READS: AtomicU64 = AtomicU64::new(0);

    pub fn snapshot() -> OpCounts {
        OpCounts {
            snapshots: SNAPSHOTS.load(Ordering::Relaxed),
            actor_hops: ACTOR_HOPS.load(Ordering::Relaxed),
            hw_gets: HW_GETS.load(Ordering::Relaxed),
            hw_scans: HW_SCANS.load(Ordering::Relaxed),
            hw_scan_rows: HW_SCAN_ROWS.load(Ordering::Relaxed),
            hw_counts: HW_COUNTS.load(Ordering::Relaxed),
            meta_gets: META_GETS.load(Ordering::Relaxed),
            ext_id_gets: EXT_ID_GETS.load(Ordering::Relaxed),
            entity_gets: ENTITY_GETS.load(Ordering::Relaxed),
            blob_gets: BLOB_GETS.load(Ordering::Relaxed),
            pages_read: PAGES_READ.load(Ordering::Relaxed),
            page_bytes: PAGE_BYTES.load(Ordering::Relaxed),
            partial_bytes: PARTIAL_BYTES.load(Ordering::Relaxed),
            overflow_reads: OVERFLOW_READS.load(Ordering::Relaxed),
            overflow_bytes: OVERFLOW_BYTES.load(Ordering::Relaxed),
            journal_reads: JOURNAL_READS.load(Ordering::Relaxed),
        }
    }

    pub fn record_snapshot() {
        SNAPSHOTS.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_actor_hop() {
        ACTOR_HOPS.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_hw_get(tree: &[u8]) {
        record_hw_get_many(tree, 1);
    }

    pub fn record_hw_get_many(tree: &[u8], count: usize) {
        let n = count as u64;
        if n == 0 {
            return;
        }
        HW_GETS.fetch_add(n, Ordering::Relaxed);
        if tree == TREE_META {
            META_GETS.fetch_add(n, Ordering::Relaxed);
        } else if tree == TREE_EXT_ID {
            EXT_ID_GETS.fetch_add(n, Ordering::Relaxed);
        } else if tree == TREE_ENTITIES {
            ENTITY_GETS.fetch_add(n, Ordering::Relaxed);
        } else if tree == TREE_BLOBS {
            BLOB_GETS.fetch_add(n, Ordering::Relaxed);
        }
    }

    pub fn record_hw_scan(rows: usize) {
        HW_SCANS.fetch_add(1, Ordering::Relaxed);
        HW_SCAN_ROWS.fetch_add(rows as u64, Ordering::Relaxed);
    }

    pub fn record_hw_count() {
        HW_COUNTS.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_journal_read() {
        JOURNAL_READS.fetch_add(1, Ordering::Relaxed);
    }

    #[inline(always)]
    pub fn record_reads(snap: &hardwood::Snap<'_>) {
        let counts = snap.read_counts();
        PAGES_READ.fetch_add(counts.pages_read, Ordering::Relaxed);
        PAGE_BYTES.fetch_add(counts.page_bytes, Ordering::Relaxed);
        PARTIAL_BYTES.fetch_add(counts.partial_bytes, Ordering::Relaxed);
        OVERFLOW_READS.fetch_add(counts.overflow_reads, Ordering::Relaxed);
        OVERFLOW_BYTES.fetch_add(counts.overflow_bytes, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod delta_tests {
    use super::OpCounts;

    #[test]
    fn op_counts_delta_since_subtracts_all_fields() {
        let earlier = OpCounts {
            snapshots: 1,
            actor_hops: 2,
            hw_gets: 3,
            hw_scans: 4,
            hw_scan_rows: 5,
            hw_counts: 6,
            meta_gets: 7,
            ext_id_gets: 8,
            entity_gets: 9,
            blob_gets: 10,
            pages_read: 11,
            page_bytes: 12,
            partial_bytes: 13,
            overflow_reads: 14,
            overflow_bytes: 15,
            journal_reads: 16,
        };
        let later = OpCounts {
            snapshots: 11,
            actor_hops: 22,
            hw_gets: 33,
            hw_scans: 44,
            hw_scan_rows: 55,
            hw_counts: 66,
            meta_gets: 77,
            ext_id_gets: 88,
            entity_gets: 99,
            blob_gets: 110,
            pages_read: 121,
            page_bytes: 132,
            partial_bytes: 143,
            overflow_reads: 154,
            overflow_bytes: 165,
            journal_reads: 176,
        };
        let d = later.delta_since(earlier);
        assert_eq!(
            d,
            OpCounts {
                snapshots: 10,
                actor_hops: 20,
                hw_gets: 30,
                hw_scans: 40,
                hw_scan_rows: 50,
                hw_counts: 60,
                meta_gets: 70,
                ext_id_gets: 80,
                entity_gets: 90,
                blob_gets: 100,
                pages_read: 110,
                page_bytes: 120,
                partial_bytes: 130,
                overflow_reads: 140,
                overflow_bytes: 150,
                journal_reads: 160,
            }
        );
    }
}

#[cfg(all(test, feature = "op-counts", not(any(loom, shuttle))))]
mod tests {
    use super::*;

    #[test]
    fn op_counts_record_hw_scan_and_snapshot_reads() {
        let dir = tempfile::tempdir().unwrap();
        let db = hardwood::Db::open_with(dir.path(), hardwood::Options::default().page_size(8192)).unwrap();
        db.write(|tx| tx.put(b"t", b"k", &[7; 3000])).unwrap();
        let before = snapshot();
        record_hw_get(TREE_BLOBS);
        record_hw_get_many(TREE_ENTITIES, 3);
        record_hw_get_many(TREE_ENTITIES, 0);
        record_hw_scan(7);
        db.read(|snap| {
            snap.get(b"t", b"k")?;
            record_reads(snap);
            // Another reader shares the checks of the first reader but has no cached leaf,
            // so its get reads the leaf by parts. Record each reader's work once.
            db.read(|other| {
                other.get(b"t", b"k")?;
                record_reads(other);
                Ok::<_, hardwood::Error>(())
            })?;
            Ok::<_, hardwood::Error>(())
        })
        .unwrap();
        let after = snapshot();
        let delta = after.delta_since(before);
        assert!(delta.blob_gets >= 1);
        assert!(delta.entity_gets >= 3);
        assert!(delta.hw_gets >= 4);
        assert!(delta.hw_scans >= 1);
        assert!(delta.hw_scan_rows >= 7);
        assert!(delta.pages_read > 0);
        assert!(delta.page_bytes >= 8192);
        assert!(delta.partial_bytes > 0);
        assert!(delta.overflow_reads >= 2);
        assert!(delta.overflow_bytes >= 6000);
    }
}

#[cfg(not(all(feature = "op-counts", not(any(loom, shuttle)))))]
mod imp {
    use super::OpCounts;

    #[inline(always)]
    pub fn snapshot() -> OpCounts {
        OpCounts::default()
    }
    #[inline(always)]
    pub fn record_snapshot() {}
    #[inline(always)]
    pub fn record_actor_hop() {}
    #[inline(always)]
    pub fn record_hw_get(_tree: &[u8]) {}
    #[inline(always)]
    pub fn record_hw_get_many(_tree: &[u8], _count: usize) {}
    #[inline(always)]
    pub fn record_hw_scan(_rows: usize) {}
    #[inline(always)]
    pub fn record_hw_count() {}
    #[inline(always)]
    pub fn record_journal_read() {}
    #[inline(always)]
    pub fn record_reads(_snap: &hardwood::Snap<'_>) {}
}

pub use imp::snapshot;
pub(crate) use imp::{
    record_actor_hop, record_hw_count, record_hw_get, record_hw_get_many, record_hw_scan, record_journal_read,
    record_reads, record_snapshot,
};

/// Zero-overhead row counter for [`HardwoodSnapTxn::scan_with`] and [`HardwoodWriteTxn::scan_with`].
/// Compiles to a 0-byte ZST when `op-counts` is disabled.
pub(crate) struct ScanRowCounter(#[cfg(all(feature = "op-counts", not(any(loom, shuttle))))] usize);

impl ScanRowCounter {
    #[inline(always)]
    pub(crate) fn new() -> Self {
        Self(
            #[cfg(all(feature = "op-counts", not(any(loom, shuttle))))]
            0,
        )
    }

    #[inline(always)]
    pub(crate) fn tick(&mut self) {
        #[cfg(all(feature = "op-counts", not(any(loom, shuttle))))]
        {
            self.0 += 1;
        }
    }

    #[inline(always)]
    pub(crate) fn finish(self) {
        #[cfg(all(feature = "op-counts", not(any(loom, shuttle))))]
        record_hw_scan(self.0);
    }
}

/// Runs `f` and returns `(result, OpCounts delta)` observed during `f`.
pub fn measure<R>(f: impl FnOnce() -> R) -> (R, OpCounts) {
    let before = snapshot();
    let res = f();
    let after = snapshot();
    (res, after.delta_since(before))
}
