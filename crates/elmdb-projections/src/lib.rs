#![forbid(unsafe_code)]

//! Derived indexes, kept up to date in the transaction that changes their rows.
//!
//! - [`ProjectionRegistry`] implements `elmdb_engine::ProjectionSink` and is the only caller of the index code. There
//!   is no trait that all indexes share: value, order, text, trigram and rank are modules with functions of their
//!   own. Only an index from another crate, such as `elmdb-vec`, implements a trait, [`ExternalProjection`].
//! - Every index has a named tree of its own, in which the first byte of a key tells the kinds of entries apart.
//! - An index added to existing rows is built in chunks (`key <= built_up_to || key > high_water`).
//! - `check()` proves that an index equals one that is computed from the rows.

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
    pub budget: ScanBudget<'a>,
}

pub use elmdb_wire::ScanBudget;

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
