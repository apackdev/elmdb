use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

/// Strictly monotonic, never-reused internal entity identifier (8-byte native-endian `INTEGER_KEY`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct EntityKey(pub u64);

impl EntityKey {
    pub const fn to_ne_bytes(self) -> [u8; 8] {
        self.0.to_ne_bytes()
    }

    pub const fn to_be_bytes(self) -> [u8; 8] {
        self.0.to_be_bytes()
    }

    pub const fn from_ne_bytes(bytes: [u8; 8]) -> Self {
        Self(u64::from_ne_bytes(bytes))
    }

    pub const fn from_be_bytes(bytes: [u8; 8]) -> Self {
        Self(u64::from_be_bytes(bytes))
    }
}

/// Strictly monotonic, never-reused internal relation identifier (8-byte native-endian `INTEGER_KEY`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RelKey(pub u64);

impl RelKey {
    pub const fn to_ne_bytes(self) -> [u8; 8] {
        self.0.to_ne_bytes()
    }

    pub const fn to_be_bytes(self) -> [u8; 8] {
        self.0.to_be_bytes()
    }

    pub const fn from_ne_bytes(bytes: [u8; 8]) -> Self {
        Self(u64::from_ne_bytes(bytes))
    }

    pub const fn from_be_bytes(bytes: [u8; 8]) -> Self {
        Self(u64::from_be_bytes(bytes))
    }
}

/// Monotonic, never-reused entity type identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TypeId(pub u16);

/// Monotonic, never-reused field identifier scoped to its owning `TypeId`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct FieldId(pub u16);

/// Monotonic, never-reused relation kind identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RelKindId(pub u16);

/// Strictly monotonic, never-reused logical index identifier (physical tree `idx/<id>/<tree_gen>`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct IndexId(pub u32);

/// Compact set of `TypeId`s with fast inline bitmask for `TypeId < 128`, overflow set beyond,
/// and an explicit `All` wildcard variant so callers cannot accidentally iterate `TypeMask::All`
/// as an empty set.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TypeMask {
    /// Matches every present and future `TypeId`.
    All,
    /// Matches the explicit set of `TypeId`s (`< 128` in `low`, `>= 128` in `high`).
    Specific { low: u128, high: BTreeSet<u16> },
}

impl Default for TypeMask {
    fn default() -> Self {
        Self::Specific { low: 0, high: BTreeSet::new() }
    }
}

impl TypeMask {
    pub fn empty() -> Self {
        // mutant-skip: replace TypeMask::empty -> Self with Default::default\(\)
        // `Self::default()` is the same call.
        Self::default()
    }

    pub fn all() -> Self {
        Self::All
    }

    pub fn is_all(&self) -> bool {
        matches!(self, Self::All)
    }

    pub fn insert(&mut self, id: TypeId) {
        if let Self::Specific { low, high } = self {
            if id.0 < 128 {
                *low |= 1u128 << id.0;
            } else {
                high.insert(id.0);
            }
        }
    }

    pub fn contains(&self, id: TypeId) -> bool {
        match self {
            Self::All => true,
            Self::Specific { low, high } => {
                if id.0 < 128 {
                    (*low & (1u128 << id.0)) != 0
                } else {
                    high.contains(&id.0)
                }
            }
        }
    }

    pub fn intersects(&self, other: &Self) -> bool {
        if self.is_empty() || other.is_empty() {
            return false;
        }
        match (self, other) {
            (Self::All, _) | (_, Self::All) => true,
            (Self::Specific { low: l1, high: h1 }, Self::Specific { low: l2, high: h2 }) => {
                (*l1 & *l2) != 0 || h1.iter().any(|id| h2.contains(id))
            }
        }
    }

    pub fn union_with(&mut self, other: &Self) {
        match other {
            Self::All => {
                *self = Self::All;
            }
            Self::Specific { low: o_low, high: o_high } => {
                if let Self::Specific { low, high } = self {
                    *low |= *o_low;
                    high.extend(o_high.iter().copied());
                }
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        matches!(self, Self::Specific { low: 0, high } if high.is_empty())
    }

    /// Returns `Some(ids)` when this mask is `Specific`, or `None` when it is `TypeMask::All`,
    /// forcing every caller to explicitly handle wildcard masks.
    pub fn specific_ids(&self) -> Option<Vec<TypeId>> {
        match self {
            Self::All => None,
            Self::Specific { low, high } => {
                let mut out = Vec::new();
                let mut bits = *low;
                while bits != 0 {
                    let tz = bits.trailing_zeros() as u16;
                    out.push(TypeId(tz));
                    bits &= bits - 1;
                }
                out.extend(high.iter().copied().map(TypeId));
                Some(out)
            }
        }
    }
}

/// Compact set of `FieldId`s changed on an entity (fast bitmask dispatch for `ProjectionRegistry`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FieldMask {
    low: u128,
    high: BTreeSet<u16>,
}

impl FieldMask {
    pub fn empty() -> Self {
        // mutant-skip: replace FieldMask::empty -> Self with Default::default\(\)
        // `Self::default()` is the same call.
        Self::default()
    }

    pub fn insert(&mut self, id: FieldId) {
        if id.0 < 128 {
            self.low |= 1u128 << id.0;
        } else {
            self.high.insert(id.0);
        }
    }

    pub fn contains(&self, id: FieldId) -> bool {
        if id.0 < 128 { (self.low & (1u128 << id.0)) != 0 } else { self.high.contains(&id.0) }
    }

    pub fn intersects(&self, other: &Self) -> bool {
        if (self.low & other.low) != 0 {
            return true;
        }
        self.high.iter().any(|id| other.high.contains(id))
    }

    pub fn union_with(&mut self, other: &Self) {
        self.low |= other.low;
        self.high.extend(other.high.iter().copied());
    }

    pub fn is_empty(&self) -> bool {
        self.low == 0 && self.high.is_empty()
    }

    pub fn iter(&self) -> Vec<FieldId> {
        let mut out = Vec::new();
        let mut bits = self.low;
        while bits != 0 {
            let tz = bits.trailing_zeros() as u16;
            out.push(FieldId(tz));
            bits &= bits - 1;
        }
        out.extend(self.high.iter().copied().map(FieldId));
        out
    }
}

#[cfg(test)]
mod stage1c2_ids_tests {
    use super::*;

    #[test]
    fn type_mask_enum_all_vs_specific_low_and_high_operations() {
        let mut empty = TypeMask::empty();
        assert!(empty.is_empty());
        assert!(!empty.is_all());
        assert_eq!(empty.specific_ids(), Some(Vec::new()));
        assert!(!empty.contains(TypeId(0)));
        assert!(!empty.contains(TypeId(128)));

        // Low (< 128) and high (>= 128) boundaries (including idempotent repeat insert).
        let mut m1 = TypeMask::empty();
        m1.insert(TypeId(1));
        m1.insert(TypeId(1));
        m1.insert(TypeId(127));
        m1.insert(TypeId(128));
        m1.insert(TypeId(300));
        assert!(!m1.is_empty());
        assert!(!m1.is_all());
        assert!(m1.contains(TypeId(1)));
        assert!(m1.contains(TypeId(127)));
        assert!(m1.contains(TypeId(128)));
        assert!(m1.contains(TypeId(300)));
        assert!(!m1.contains(TypeId(2)));
        // Idempotent overlapping low-bit union kills `|=` -> `^=`.
        let mut m_overlap = TypeMask::empty();
        m_overlap.insert(TypeId(127));
        m_overlap.insert(TypeId(2));
        m_overlap.union_with(&m1);
        assert!(m_overlap.contains(TypeId(127)));
        assert!(m_overlap.contains(TypeId(1)));
        assert!(m_overlap.contains(TypeId(2)));
        assert!(!m1.contains(TypeId(200)));
        assert_eq!(m1.specific_ids(), Some(vec![TypeId(1), TypeId(127), TypeId(128), TypeId(300)]));

        // `intersects` across low, high, disjoint, empty, and All.
        let mut m_low = TypeMask::empty();
        m_low.insert(TypeId(127));
        let mut m_high = TypeMask::empty();
        m_high.insert(TypeId(300));
        let mut m_disjoint = TypeMask::empty();
        m_disjoint.insert(TypeId(5));
        m_disjoint.insert(TypeId(250));
        assert!(m1.intersects(&m_low));
        assert!(m1.intersects(&m_high));
        assert!(!m1.intersects(&m_disjoint));
        assert!(!m1.intersects(&empty));
        assert!(!empty.intersects(&m1));
        assert!(!TypeMask::all().intersects(&empty));
        assert!(!empty.intersects(&TypeMask::all()));
        assert!(TypeMask::all().intersects(&m_low));
        assert!(m_low.intersects(&TypeMask::all()));

        // `All` wildcard semantics: never empty, contains every id, `specific_ids()` is `None`.
        let mut all = TypeMask::all();
        assert!(all.is_all());
        assert!(!all.is_empty());
        assert!(all.contains(TypeId(0)));
        assert!(all.contains(TypeId(500)));
        assert_eq!(all.specific_ids(), None);
        all.insert(TypeId(42));
        assert_eq!(all.specific_ids(), None);

        // `union_with`: Specific + Specific, Specific + All, All + Specific.
        empty.union_with(&m_low);
        empty.union_with(&m_high);
        assert_eq!(empty.specific_ids(), Some(vec![TypeId(127), TypeId(300)]));
        empty.union_with(&TypeMask::all());
        assert!(empty.is_all());
        assert_eq!(empty.specific_ids(), None);
        empty.union_with(&m_disjoint);
        assert!(empty.is_all());
    }

    #[test]
    fn a_field_mask_holds_exactly_the_ids_put_in() {
        // The mask changes its representation at 128.
        let ids = [0, 1, 126, 127, 128, 129, 255, 256, u16::MAX].map(FieldId);
        assert!(ids.iter().all(|&id| !FieldMask::empty().contains(id)));
        for inserted in ids {
            let mut mask = FieldMask::empty();
            mask.insert(inserted);
            assert_eq!(ids.map(|id| mask.contains(id)), ids.map(|id| id == inserted), "{inserted:?}");
        }
    }
}
