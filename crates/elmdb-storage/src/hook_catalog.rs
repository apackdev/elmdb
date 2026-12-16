//! Local type identities for live hooks crossing a catalog replacement.
//! Clear retains the catalog. Copies never import another handle's bindings.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

pub const META_HOOK_CATALOG: &[u8] = b"hook_catalog";

/// Only the most recent transition can translate IDs. Across that transition
/// a hook tracks a name until its first owner returns, then follows that ID.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HookCatalog {
    pub epoch: u64,
    pub previous_epoch: u64,
    pub previous_names: BTreeMap<u16, String>,
    pub previous_owners: BTreeMap<String, u16>,
    /// Eligibility is fixed at restore. Rename operations never grow this map.
    pub owners: BTreeMap<String, Option<u16>>,
}

impl HookCatalog {
    pub fn replace(self, epoch: u64, previous_names: BTreeMap<u16, String>) -> Self {
        let mut owners: BTreeMap<_, _> = previous_names.values().map(|name| (name.clone(), None)).collect();
        let mut previous_owners = BTreeMap::new();
        for (name, owner) in self.owners {
            if let Some(id) = owner {
                previous_owners.insert(name, id);
            } else if owners.len() < u16::MAX as usize {
                // Carry still-dormant names, bounded by one TypeId namespace.
                owners.entry(name).or_default();
            }
        }
        Self { epoch, previous_epoch: self.epoch, previous_names, previous_owners, owners }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outgoing_names_take_priority_over_dormant_names_at_the_type_limit() {
        let prior = HookCatalog {
            epoch: 7,
            owners: BTreeMap::from([("a".into(), None), ("b".into(), None), ("old".into(), Some(1))]),
            ..Default::default()
        };
        // Leave room for one dormant name. An already resolved owner must still
        // be recorded even when the eligibility table fills up before we reach it.
        let names = (1..u16::MAX).map(|id| (id, format!("T{id}"))).collect();
        let next = prior.replace(10, names);
        assert_eq!((next.previous_epoch, next.epoch), (7, 10));
        assert_eq!(next.previous_owners, BTreeMap::from([("old".into(), 1)]));
        assert_eq!(next.previous_names[&1], "T1");
        assert_eq!(next.owners.len(), usize::from(u16::MAX));
        assert_eq!(next.owners["a"], None);
        assert_eq!(next.owners["T1"], None);
        assert!(!next.owners.contains_key("b"));
    }
}
