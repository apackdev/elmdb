use super::*;

// ---------------------------------------------------------------------------
// Reports, Admin & Stats Protocol Types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS))]
#[serde(rename_all = "camelCase")]
pub struct RestoredReport {
    pub sequence: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS))]
#[cfg_attr(feature = "codegen", ts(export))]
#[serde(rename_all = "camelCase")]
pub struct OpenReport {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "codegen", ts(optional, inline))]
    pub restored: Option<RestoredReport>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS))]
#[cfg_attr(feature = "codegen", ts(export))]
#[serde(rename_all = "camelCase")]
pub struct SchemaChange {
    pub epoch: u64,
    pub added_indexes: Vec<String>,
    pub removed_index_ids: Vec<u32>,
}

impl SchemaChange {
    pub fn from_diff(schema: &CompiledSchema, diff: &SchemaDiff) -> Self {
        Self {
            epoch: schema.epoch,
            added_indexes: diff
                .added_indexes
                .iter()
                .filter_map(|id| schema.index_by_id(*id).map(|i| i.name.clone()))
                .collect(),
            removed_index_ids: diff.removed_indexes.iter().map(|i| i.0).collect(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS))]
#[cfg_attr(feature = "codegen", ts(export))]
#[serde(rename_all = "camelCase")]
pub struct BatchResult {
    /// The commit that the batch made. Null if it changed nothing, or joined a transaction, whose receipt then tells.
    pub commit_seq: Option<u64>,
    /// 0 without a commit.
    pub txnid: u64,
    pub created_ids: Vec<String>,
}

/// Embeddings kept for a vector index that is no longer declared.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS))]
#[cfg_attr(feature = "codegen", ts(export))]
#[serde(rename_all = "camelCase")]
pub struct RetainedVectors {
    pub type_name: String,
    pub index_name: String,
    pub dims: u32,
    /// An entity that was embedded in chunks counts once per chunk.
    pub embeddings: u64,
}

impl From<elmdb_engine::RetainedVectors> for RetainedVectors {
    fn from(retained: elmdb_engine::RetainedVectors) -> Self {
        Self {
            type_name: retained.type_name,
            index_name: retained.index_name,
            dims: retained.dims,
            embeddings: retained.embeddings,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS))]
#[cfg_attr(feature = "codegen", ts(export))]
#[serde(rename_all = "camelCase")]
pub struct IndexStatus {
    pub name: String,
    pub type_name: String,
    pub state: String,
    pub built_up_to: Option<u64>,
    pub high_water: Option<u64>,
    pub error: Option<String>,
    pub pending_count: Option<u64>,
    pub tombstone_ratio: Option<f64>,
    pub rank_residual_l1: Option<f64>,
}

impl IndexStatus {
    pub fn from_proj(schema: &CompiledSchema, st: &ProjIndexStatus) -> Self {
        let type_name = schema
            .index_by_id(st.index_id)
            .and_then(|d| schema.type_by_id(d.type_id))
            .map(|t| t.name.clone())
            .unwrap_or_default();
        let (state, built_up_to, high_water, error) = match &st.state {
            BuildState::Ready => ("ready".to_owned(), None, None, None),
            BuildState::Building { built_up_to, high_water } => {
                ("building".to_owned(), Some(built_up_to.0), Some(high_water.0), None)
            }
            BuildState::Rebuilding { built_up_to, high_water } => {
                ("rebuilding".to_owned(), Some(built_up_to.0), Some(high_water.0), None)
            }
            BuildState::Degraded { message, .. } => ("degraded".to_owned(), None, None, Some(message.clone())),
            BuildState::Failed { message, .. } => ("failed".to_owned(), None, None, Some(message.clone())),
        };
        Self {
            name: st.name.clone(),
            type_name,
            state,
            built_up_to,
            high_water,
            error,
            pending_count: None,
            tombstone_ratio: None,
            rank_residual_l1: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS))]
#[cfg_attr(feature = "codegen", ts(export))]
#[serde(rename_all = "camelCase")]
pub struct CheckReport {
    pub clean: bool,
    pub checked_indexes: usize,
    pub mismatches: Vec<String>,
}

impl CheckReport {
    pub fn is_clean(&self) -> bool {
        self.clean
    }

    pub fn from_proj(r: ProjCheckReport) -> Self {
        let clean = r.is_ok();
        let mismatches = r.mismatches.into_iter().map(|m| format!("{}: {}", m.index_name, m.detail)).collect();
        Self { clean, checked_indexes: r.checked_indexes, mismatches }
    }
}

/// What this handle's background work last failed with, and has not succeeded at since. The work goes on trying and no
/// commit is lost by it, so no other call reports it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS))]
#[serde(rename_all = "camelCase")]
pub struct BackgroundFailures {
    /// Taking a checkpoint. Until one succeeds the journal keeps growing.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    #[cfg_attr(feature = "codegen", ts(optional))]
    pub checkpoint: Option<String>,
    /// Pruning the change feed. Until it succeeds the feed keeps rows that nobody can ask for.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    #[cfg_attr(feature = "codegen", ts(optional))]
    pub feed_prune: Option<String>,
    /// Watching for other processes' commits. Until it succeeds live queries do not hear of them.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    #[cfg_attr(feature = "codegen", ts(optional))]
    pub wake: Option<String>,
}

impl From<elmdb_hardwood::BackgroundFailures> for BackgroundFailures {
    fn from(failures: elmdb_hardwood::BackgroundFailures) -> Self {
        let elmdb_hardwood::BackgroundFailures { checkpoint, feed_prune, wake } = failures;
        Self { checkpoint, feed_prune, wake }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS))]
#[cfg_attr(feature = "codegen", ts(export))]
#[serde(rename_all = "camelCase")]
pub struct DatabaseStats {
    /// Rises with every change of the schema, but not by one.
    pub schema_epoch: u64,
    pub commit_seq: u64,
    pub txnid: u64,
    /// The entities of each type, trashed ones included. A `count` query leaves those out.
    pub type_counts: BTreeMap<String, u64>,
    pub index_count: usize,
    pub active_watches: usize,
    pub tier2_live_ranges: usize,
    pub tier2_slab_bytes: usize,
    pub plan_cache_hits: u64,
    pub plan_cache_misses: u64,
    pub map_size_bytes: u64,
    pub page_size_bytes: u64,
    pub hnsw_pending_count: u64,
    pub hnsw_tombstone_ratio: f64,
    pub rank_residual_l1: f64,
    // Pages ready for reuse at the latest commit. Unavailable for read-only handles.
    pub freelist_pages: Option<u64>,
    #[cfg_attr(feature = "codegen", ts(inline))]
    pub background_failures: BackgroundFailures,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS))]
#[cfg_attr(feature = "codegen", ts(export))]
#[serde(rename_all = "camelCase")]
pub struct DumpReport {
    pub entities: u64,
    pub relations: u64,
    pub embeddings: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS))]
#[cfg_attr(feature = "codegen", ts(export))]
#[serde(rename_all = "camelCase")]
pub struct WatchTick {
    pub due_ids: Vec<u64>,
    pub next_wake_delay_ms: Option<u64>,
    pub settled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS))]
#[cfg_attr(feature = "codegen", ts(export))]
#[serde(rename_all = "camelCase")]
pub struct Row {
    pub id: String,
    pub type_name: String,
    pub trashed: bool,
    #[cfg_attr(feature = "codegen", ts(type = "Record<string, unknown>"))]
    pub fields: BTreeMap<String, serde_json::Value>,
}

impl Row {
    pub fn from_stored(r: &StoredRow) -> Self {
        let fields = r.fields.iter().map(|(k, v)| (k.clone(), canonical_to_json(v))).collect();
        Self { id: r.id.clone(), type_name: r.type_name.clone(), trashed: r.trashed, fields }
    }

    /// Materializes a `StoredRow` into an external `Row`, resolving all `EntityRef`s via `resolve_key`.
    pub fn from_stored_resolved<F>(r: &StoredRow, resolve_key: &mut F) -> Result<Self>
    where
        F: FnMut(EntityKey) -> Result<String>,
    {
        CanonicalRow::from_stored_resolved(r, resolve_key).map(CanonicalRow::into_json)
    }
}

/// Lossless canonical row preserving `Timestamp`, `Bytes`, exact `i64` integers, and resolved `EntityRef`s
/// without ever converting `Bytes` into a JSON number array or collapsing `Timestamp` into an integer.
#[derive(Debug, Clone, PartialEq)]
pub struct CanonicalRow {
    pub id: String,
    pub type_name: String,
    pub trashed: bool,
    pub fields: BTreeMap<String, CanonicalValue>,
}

impl CanonicalRow {
    pub fn from_stored_resolved<F>(r: &StoredRow, resolve_key: &mut F) -> Result<Self>
    where
        F: FnMut(EntityKey) -> Result<String>,
    {
        let mut fields = BTreeMap::new();
        for (k, v) in &r.fields {
            fields.insert(k.clone(), resolve_canonical_refs(v, resolve_key)?);
        }
        Ok(Self { id: r.id.clone(), type_name: r.type_name.clone(), trashed: r.trashed, fields })
    }

    pub fn into_json(self) -> Row {
        let fields = self.fields.into_iter().map(|(k, v)| (k, canonical_to_json(&v))).collect();
        Row { id: self.id, type_name: self.type_name, trashed: self.trashed, fields }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS))]
#[cfg_attr(feature = "codegen", ts(export))]
#[serde(rename_all = "camelCase")]
pub struct RelationRow {
    pub rel_kind: String,
    pub source_id: String,
    pub target_id: String,
    pub weight: f64,
    #[cfg_attr(feature = "codegen", ts(type = "unknown | null"))]
    pub info: Option<serde_json::Value>,
}

impl RelationRow {
    pub fn from_stored(e: &StoredEdge, source_id: String, target_id: String) -> Self {
        Self {
            rel_kind: e.kind_name.clone(),
            source_id,
            target_id,
            weight: e.weight,
            info: e.info.as_ref().map(canonical_to_json),
        }
    }
}

/// Lossless canonical relation edge preserving `Timestamp`/`Bytes` in `info`.
#[derive(Debug, Clone, PartialEq)]
pub struct CanonicalRelationRow {
    pub rel_kind: String,
    pub source_id: String,
    pub target_id: String,
    pub weight: f64,
    pub info: Option<CanonicalValue>,
}

impl CanonicalRelationRow {
    pub fn from_stored_resolved<F>(
        e: &StoredEdge,
        source_id: String,
        target_id: String,
        resolve_key: &mut F,
    ) -> Result<Self>
    where
        F: FnMut(EntityKey) -> Result<String>,
    {
        let info = e.info.as_ref().map(|v| resolve_canonical_refs(v, resolve_key)).transpose()?;
        Ok(Self { rel_kind: e.kind_name.clone(), source_id, target_id, weight: e.weight, info })
    }

    pub fn into_json(self) -> RelationRow {
        RelationRow {
            rel_kind: self.rel_kind,
            source_id: self.source_id,
            target_id: self.target_id,
            weight: self.weight,
            info: self.info.as_ref().map(canonical_to_json),
        }
    }
}
