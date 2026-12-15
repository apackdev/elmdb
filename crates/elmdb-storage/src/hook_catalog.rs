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
