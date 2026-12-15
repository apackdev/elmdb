#![forbid(unsafe_code)]

//! Clean-room elmdb v2 unified incremental projection engine:
//! - Single `ProjectionRegistry` implementing `elmdb_engine::ProjectionSink`
//! - 1 pooled LMDB sub-DB per index (`SubDbSlot`) with 1-byte table tags (zero `MDB_DBS_FULL` leaks!)
//! - Watermark-bounded chunked builds (`key <= built_up_to || key > high_water`, zero double-work)
//! - Exact `check()` differential verifier (`derived == rebuild(primary)`)
//! - Core projections: Value + Unique, ICU Collation Order, BM25F Full-Text with Block-Max WAND,
//!   and Rarest-First Trigram (`RoaringBitmap` + `trig_df`).

pub mod order;
pub mod rank;
pub mod registry;
pub mod state;
pub mod text;
pub mod trigram;
pub mod value;

pub use order::{CachedCollator, CollatorCache, CollatorStamp, SortKey};
pub use rank::{DEFAULT_DAMPING, DEFAULT_EPSILON, DEFAULT_PUSH_BUDGET, FLUSH_PUSH_BUDGET, RankMeta, RankNode};
pub use registry::{BuildPolicy, ExternalProjection, ProjectionRegistry};
pub use state::{BuildState, CheckReport, DEFAULT_BUILD_CHUNK, IndexMismatch, IndexStatus, ProjectionStats};
pub use text::{BmwSearchStats, TextHit, TextStats, map_utf8_spans_to_utf16};
pub use value::{
    COVERING_INLINE_LIMIT, CoveringFieldValue, DecodedCoveringValue, EncodedValueTuple, MAX_VALUE_PART_BYTES,
    truncate_utf8_prefix,
};

/// Per-pull limits for ordering truncated value keys. Each query may borrow
/// the collision cache only for the immutable snapshot that owns it.
pub struct CutScan<'a> {
    pub cache: Option<&'a value::CutCache>,
    pub max_heap_bytes: usize,
    pub cancel: Option<&'a std::sync::atomic::AtomicBool>,
}

/// Cooperative query heap-budget and cancellation sink threaded through projection scans so
/// `ExecBudgets::max_heap_bytes` (64 MiB default) and `cancel` cannot be bypassed before
/// materializing intermediate posting vectors.
pub struct ScanBudget<'a> {
    heap_used: Option<&'a mut usize>,
    max_heap_bytes: usize,
    cancel: Option<&'a std::sync::atomic::AtomicBool>,
}

impl<'a> ScanBudget<'a> {
    #[inline]
    pub const fn unbounded() -> Self {
        Self { heap_used: None, max_heap_bytes: usize::MAX, cancel: None }
    }

    #[inline]
    pub fn new(
        heap_used: &'a mut usize,
        max_heap_bytes: usize,
        cancel: Option<&'a std::sync::atomic::AtomicBool>,
    ) -> Self {
        Self { heap_used: Some(heap_used), max_heap_bytes, cancel }
    }

    #[inline]
    pub fn check_cancel(&self) -> elmdb_wire::Result<()> {
        if let Some(flag) = self.cancel
            && flag.load(std::sync::atomic::Ordering::Relaxed)
        {
            return Err(elmdb_wire::ElmdbError::new(elmdb_wire::ErrorCode::Cancelled, "query cancelled"));
        }
        Ok(())
    }

    #[inline]
    pub fn charge(&mut self, bytes: usize) -> elmdb_wire::Result<()> {
        self.check_cancel()?;
        if let Some(used) = self.heap_used.as_deref_mut() {
            let next = used.saturating_add(bytes);
            if next > self.max_heap_bytes {
                return Err(elmdb_wire::ElmdbError::new(
                    elmdb_wire::ErrorCode::ResourceLimit,
                    format!("query exceeded heap budget ({} B)", self.max_heap_bytes),
                ));
            }
            *used = next;
        }
        Ok(())
    }
}

#[cfg(test)]
mod scan_budget_tests {
    use super::ScanBudget;
    use elmdb_wire::ErrorCode;
    use std::sync::atomic::AtomicBool;

    #[test]
    fn scan_budget_enforces_exact_boundary_and_cancellation() {
        let mut unb = ScanBudget::unbounded();
        unb.charge(usize::MAX).unwrap();

        let mut used = 0usize;
        let flag = AtomicBool::new(false);
        {
            let mut b = ScanBudget::new(&mut used, 32, Some(&flag));
            b.charge(16).unwrap();
            b.charge(16).unwrap();
            assert_eq!(b.charge(1).unwrap_err().code, ErrorCode::ResourceLimit);
        }
        assert_eq!(used, 32, "exact max_heap_bytes boundary must succeed without mutating on subsequent overflow");

        flag.store(true, std::sync::atomic::Ordering::Relaxed);
        let mut b2 = ScanBudget::new(&mut used, 64, Some(&flag));
        assert_eq!(b2.check_cancel().unwrap_err().code, ErrorCode::Cancelled);
        assert_eq!(b2.charge(0).unwrap_err().code, ErrorCode::Cancelled);
    }
}
