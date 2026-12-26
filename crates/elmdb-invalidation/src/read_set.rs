//! Two-tier `ReadSet` implementing `elmdb_query::QueryReadRecorder`.
//!
//! - **Tier 1 (Structural Predicates):** `PointEntity`, `IndexedEq`, `EdgeAdj`, `TypeScan`, `AllEntities`.
//! - **Tier 2 (Sub-DB Byte Ranges):** `[low, high)` intervals per pooled `SubDbSlot`, sorted and coalesced
//!   (merging overlapping or adjacent intervals) before registration into `InvalidationIndex`'s flat byte slab.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use elmdb_engine::{EntityKey, FieldId, FieldMask, IndexId, RelKindId, TypeId};
use elmdb_query::{EdgeDir, OrderDir, QueryReadRecorder, compare_values_total};
use elmdb_wire::CanonicalValue;
use rustc_hash::{FxHashMap, FxHashSet};

/// Opaque handle identifying an active live watch or tracked query subscription.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WatchId(pub u64);

/// Field-level dependency on a single primary entity.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PointWatch {
    /// When `true`, ANY field change on the entity invalidates (e.g., unprojected `Rows { fields: None }`).
    pub all_fields: bool,
    /// Specific fields read on this entity. Liveness transitions (create/trash/restore/destroy) ALWAYS invalidate!
    pub fields: FieldMask,
}

impl PointWatch {
    pub fn merge_fields(&mut self, mask: &FieldMask) {
        if !self.all_fields {
            self.fields.union_with(mask);
        }
    }

    pub fn merge_all_fields(&mut self) {
        self.all_fields = true;
    }

    /// Returns `true` if a mutation with `(liveness_changed, changed_fields)` invalidates this dependency.
    #[inline]
    pub fn matches_mutation(&self, liveness_changed: bool, changed_fields: &FieldMask) -> bool {
        if liveness_changed {
            return true;
        }
        if self.all_fields {
            return !changed_fields.is_empty();
        }
        self.fields.intersects(changed_fields)
    }
}

/// Adjacency-list dependency on `(entity, rel_kinds, dir)`.
/// Empty `rel_kinds` means wildcard (any relation kind).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeAdjWatch {
    pub entity: EntityKey,
    /// Empty = any relation kind; otherwise sorted deduplicated `RelKindId`s.
    pub rel_kinds: Vec<RelKindId>,
    pub dir: EdgeDir,
}

impl EdgeAdjWatch {
    #[inline]
    pub fn matches_edge(&self, kind: RelKindId, edge_dir_from_entity: EdgeDir) -> bool {
        let dir_ok = match (self.dir, edge_dir_from_entity) {
            (EdgeDir::Both, _) | (_, EdgeDir::Both) => true,
            (a, b) => a == b,
        };
        dir_ok && (self.rel_kinds.is_empty() || self.rel_kinds.contains(&kind))
    }
}

/// Exact Top-K boundary watermark for unfiltered live
/// `OrderSlice(Source(Type), OrderSpec::Field { locale: None }, after: None, limit: Some(K))`
/// when execution returned a full `K`-row window whose worst (boundary) element is
/// `(boundary_val, boundary_key)`.
#[derive(Debug, Clone, PartialEq)]
pub struct TopKWatermark {
    pub type_id: TypeId,
    pub field_id: FieldId,
    pub dir: OrderDir,
    pub boundary_val: CanonicalValue,
    pub boundary_key: EntityKey,
}

impl TopKWatermark {
    /// Returns `true` if a live row with `(val, key)` can affect this Top-K window
    /// (i.e. sorts better than or equal to the current worst boundary element).
    #[inline]
    pub fn matches_candidate(&self, val: &CanonicalValue, key: EntityKey) -> bool {
        let cmp = compare_values_total(val, &self.boundary_val).then_with(|| key.cmp(&self.boundary_key));
        match self.dir {
            OrderDir::Asc => cmp != Ordering::Greater,
            OrderDir::Desc => cmp != Ordering::Less,
        }
    }
}

/// Coalesced half-open `[low, high)` byte interval on an index tree.
/// An empty `high` represents unbounded upper (`+inf`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoalescedRange {
    pub index_id: IndexId,
    pub low: Vec<u8>,
    /// Exclusive upper bound; empty `Vec` means unbounded (`+inf`).
    pub high: Vec<u8>,
}

type RawRangeList = Vec<(Vec<u8>, Vec<u8>)>;

/// Mutable recorder passed into `QueryEngine::execute_in_txn` / `execute_tracked`.
/// Collects Tier 1 structural predicates and Tier 2 raw ranges, coalescing them on demand.
#[derive(Debug, Default, Clone)]
pub struct ReadSet {
    /// Which entities exist and are live, across all types. Never covers a field or an edge.
    pub all_entities: bool,
    /// An ID resolved to nothing, so the answer can change when an entity is created.
    pub entity_created: bool,
    /// Which entities of these types exist and are live. Never covers a field or an edge.
    pub type_scans: FxHashSet<TypeId>,
    pub point_entities: FxHashMap<EntityKey, PointWatch>,
    pub indexed_eqs: FxHashSet<(IndexId, u64)>,
    pub edge_adjs: Vec<EdgeAdjWatch>,
    pub topk_watermarks: Vec<TopKWatermark>,
    raw_ranges: BTreeMap<IndexId, RawRangeList>,
}

impl ReadSet {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        !self.all_entities
            && !self.entity_created
            && self.type_scans.is_empty()
            && self.point_entities.is_empty()
            && self.indexed_eqs.is_empty()
            && self.edge_adjs.is_empty()
            && self.topk_watermarks.is_empty()
            && self.raw_ranges.is_empty()
    }

    /// Records that an ID resolved to nothing. Only a creation can change that.
    pub fn record_absent_id(&mut self) {
        self.entity_created = true;
    }

    /// Sorts and merges overlapping or adjacent `[low, high)` ranges per `IndexId`!
    pub fn coalesce_ranges(&self) -> Vec<CoalescedRange> {
        let mut out = Vec::new();
        for (&index_id, intervals) in &self.raw_ranges {
            if intervals.is_empty() {
                continue;
            }
            let mut sorted: Vec<(&[u8], &[u8])> = intervals.iter().map(|(l, h)| (l.as_slice(), h.as_slice())).collect();
            sorted.sort_unstable_by(|a, b| a.0.cmp(b.0).then_with(|| cmp_upper(a.1, b.1)));

            let mut cur_low = sorted[0].0;
            let mut cur_high = sorted[0].1;
            for &(low, high) in &sorted[1..] {
                // Overlapping or adjacent: `cur_high` is unbounded (`[]`) OR `low <= cur_high`.
                if cur_high.is_empty() || low <= cur_high {
                    if cmp_upper(high, cur_high) == std::cmp::Ordering::Greater {
                        cur_high = high;
                    }
                } else {
                    out.push(CoalescedRange { index_id, low: cur_low.to_vec(), high: cur_high.to_vec() });
                    cur_low = low;
                    cur_high = high;
                }
            }
            out.push(CoalescedRange { index_id, low: cur_low.to_vec(), high: cur_high.to_vec() });
        }
        out
    }

    /// Deduplicates and merges `edge_adjs` by `(entity, dir)` to keep Tier-1 tables compact.
    pub fn coalesce_edge_adjs(&self) -> Vec<EdgeAdjWatch> {
        let mut by_entity: FxHashMap<EntityKey, (Option<EdgeDir>, bool, Vec<RelKindId>)> = FxHashMap::default();
        for ea in &self.edge_adjs {
            let entry = by_entity.entry(ea.entity).or_insert((None, false, Vec::new()));
            entry.0 = Some(match entry.0 {
                None => ea.dir,
                Some(prev) if prev == ea.dir => prev,
                Some(_) => EdgeDir::Both,
            });
            if ea.rel_kinds.is_empty() {
                entry.1 = true;
                entry.2.clear();
            } else if !entry.1 {
                entry.2.extend_from_slice(&ea.rel_kinds);
            }
        }
        let mut out = Vec::with_capacity(by_entity.len());
        for (entity, (dir, wildcard, mut kinds)) in by_entity {
            if wildcard {
                kinds.clear();
            } else {
                kinds.sort_unstable();
                kinds.dedup();
            }
            out.push(EdgeAdjWatch { entity, rel_kinds: kinds, dir: dir.unwrap_or(EdgeDir::Both) });
        }
        out
    }
}

/// Compares two exclusive upper bounds where empty slice `&[]` denotes `+infinity`.
#[inline]
pub(crate) fn cmp_upper(a: &[u8], b: &[u8]) -> std::cmp::Ordering {
    match (a.is_empty(), b.is_empty()) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => std::cmp::Ordering::Greater,
        (false, true) => std::cmp::Ordering::Less,
        (false, false) => a.cmp(b),
    }
}

impl QueryReadRecorder for ReadSet {
    fn record_point_entity(&mut self, key: EntityKey, fields: &FieldMask) {
        self.point_entities.entry(key).or_default().merge_fields(fields);
    }

    fn record_point_entity_all_fields(&mut self, key: EntityKey) {
        self.point_entities.entry(key).or_default().merge_all_fields();
    }

    fn record_indexed_eq(&mut self, index_id: IndexId, value_hash: u64) {
        self.indexed_eqs.insert((index_id, value_hash));
    }

    fn record_edge_adj(&mut self, entity: EntityKey, rel_kinds: &[RelKindId], dir: EdgeDir) {
        self.edge_adjs.push(EdgeAdjWatch { entity, rel_kinds: rel_kinds.to_vec(), dir });
    }

    fn record_type_scan(&mut self, type_id: TypeId) {
        self.type_scans.insert(type_id);
    }

    fn record_all_entities(&mut self) {
        self.all_entities = true;
    }

    fn record_subdb_range(&mut self, index_id: IndexId, low: &[u8], high: &[u8]) {
        // Ignore empty inverted intervals `[low, high)` where non-empty `high <= low`.
        if !high.is_empty() && high <= low {
            return;
        }
        self.raw_ranges.entry(index_id).or_default().push((low.to_vec(), high.to_vec()));
    }

    fn record_topk_watermark(
        &mut self,
        type_id: TypeId,
        field_id: FieldId,
        dir: OrderDir,
        boundary_val: &CanonicalValue,
        boundary_key: EntityKey,
    ) {
        // Merge duplicate `(type_id, field_id, dir)` watermarks by keeping the more conservative
        // (wider) boundary so a single watch never drops coverage if two subplans touch the same field.
        if let Some(existing) =
            self.topk_watermarks.iter_mut().find(|wm| wm.type_id == type_id && wm.field_id == field_id && wm.dir == dir)
        {
            let cmp = compare_values_total(boundary_val, &existing.boundary_val)
                .then_with(|| boundary_key.cmp(&existing.boundary_key));
            let wider = match dir {
                OrderDir::Asc => cmp == Ordering::Greater,
                OrderDir::Desc => cmp == Ordering::Less,
            };
            if wider {
                existing.boundary_val = boundary_val.clone();
                existing.boundary_key = boundary_key;
            }
            return;
        }
        self.topk_watermarks.push(TopKWatermark {
            type_id,
            field_id,
            dir,
            boundary_val: boundary_val.clone(),
            boundary_key,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LINK: RelKindId = RelKindId(1);
    const CITE: RelKindId = RelKindId(2);

    #[test]
    fn reads_of_one_entity_merge_into_every_direction_and_relation_they_covered() {
        use EdgeDir::{Both, In, Out};
        type Read<'a> = (EdgeDir, &'a [RelKindId]);
        let cases: [(&[Read], Read); 8] = [
            (&[(Out, &[LINK])], (Out, &[LINK])),
            (&[(In, &[LINK]), (In, &[LINK])], (In, &[LINK])),
            (&[(Out, &[LINK]), (In, &[LINK])], (Both, &[LINK])),
            (&[(In, &[LINK]), (Out, &[LINK])], (Both, &[LINK])),
            (&[(Both, &[LINK]), (Out, &[LINK])], (Both, &[LINK])),
            (&[(Out, &[CITE, LINK]), (Out, &[LINK])], (Out, &[LINK, CITE])),
            // No relation means all of them, whichever read said so.
            (&[(Out, &[]), (Out, &[LINK])], (Out, &[])),
            (&[(Out, &[LINK]), (Out, &[])], (Out, &[])),
        ];
        for (reads, (dir, rel_kinds)) in cases {
            let mut set = ReadSet::new();
            for (dir, kinds) in reads {
                set.record_edge_adj(EntityKey(1), kinds, *dir);
            }
            let merged = EdgeAdjWatch { entity: EntityKey(1), rel_kinds: rel_kinds.to_vec(), dir };
            assert_eq!(set.coalesce_edge_adjs(), [merged], "{reads:?}");
        }
    }

    #[test]
    fn a_range_without_an_upper_bound_is_kept_and_one_that_holds_nothing_is_not() {
        let mut set = ReadSet::new();
        set.record_subdb_range(IndexId(1), b"b", b"b");
        set.record_subdb_range(IndexId(1), b"c", b"b");
        assert!(set.is_empty());
        set.record_subdb_range(IndexId(1), b"b", b"");
        set.record_subdb_range(IndexId(2), b"", b"");
        let unbounded = |index, low: &[u8]| CoalescedRange { index_id: IndexId(index), low: low.into(), high: vec![] };
        assert_eq!(set.coalesce_ranges(), [unbounded(1, b"b"), unbounded(2, b"")]);
    }
}
