//! Portable, lossless, atomic primary-state dump and load (`elmdb dump` / `elmdb load`).
//!
//! - Losslessly preserves every `CanonicalValue` variant (`Bytes`, `Timestamp { ms, ns }`,
//!   `Int(i64)` including `|i| > 2^53`, `Float(f64)`, `EntityRef(ext_id)`, `DanglingRef(ext_id)`).
//! - Preserves trashed entities (including their embeddings & unique-index collisions with live rows),
//!   forward/cyclic `EntityRef`s, and archived types.
//! - Both `dump()` and `load()` write to a staging path beside target and atomically rename into place,
//!   leaving zero partial files or half-loaded DB directories on error.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use elmdb_engine::EntityKey;
use elmdb_hardwood::{CursorAdvanceSpec, CursorPassTarget, CursorPositionTarget};
use elmdb_wire::{CanonicalValue, ElmdbError, EntityTarget, ErrorCode, Result, WireOp};
use serde::{Deserialize, Serialize};

use crate::db::{Database, OpenOptions, TransactOptions};
use crate::protocol::{
    DumpReport, FieldDefinition, FieldSpec, IndexDefinition, ProtocolCardinality, ProtocolOnDelete, Schema,
    compiled_to_protocol_schema, field_kind_to_spec,
};

const DUMP_FORMAT_VERSION: u32 = 3;

static NEXT_DUMP_NONCE: AtomicU64 = AtomicU64::new(1);

/// Lossless tagged JSON representation of every `CanonicalValue` variant.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "t", content = "v", rename_all = "camelCase")]
enum DumpValue {
    Null,
    Bool(bool),
    /// Encoded as decimal string so full signed 64-bit integers (`|i| > 2^53`) survive any JSON parser.
    Int(String),
    Float(f64),
    Timestamp {
        ms: i64,
        ns: u32,
    },
    /// Resolved external string ID of a live/referenced entity.
    EntityRef(String),
    /// External string ID of a dangling reference.
    DanglingRef(String),
    String(String),
    /// Hex-encoded raw bytes (lossless, zero extra dependency).
    Bytes(String),
    Array(Vec<DumpValue>),
    Object(Vec<(String, DumpValue)>),
}

impl DumpValue {
    fn from_canonical(v: &CanonicalValue, key_to_ext: &HashMap<EntityKey, String>) -> Self {
        match v {
            CanonicalValue::Null => Self::Null,
            CanonicalValue::Bool(b) => Self::Bool(*b),
            CanonicalValue::Int(i) => Self::Int(i.to_string()),
            CanonicalValue::Float(f) => Self::Float(*f),
            CanonicalValue::Timestamp { ms, ns } => Self::Timestamp { ms: *ms, ns: *ns },
            CanonicalValue::EntityRef(raw) => match key_to_ext.get(&EntityKey(*raw)) {
                Some(ext) => Self::EntityRef(ext.clone()),
                None => Self::DanglingRef(format!("__deleted:{raw}")),
            },
            CanonicalValue::DanglingRef(s) => Self::DanglingRef(s.clone()),
            CanonicalValue::String(s) => Self::String(s.clone()),
            CanonicalValue::Bytes(b) => Self::Bytes(encode_hex(b)),
            CanonicalValue::Array(items) => {
                Self::Array(items.iter().map(|i| Self::from_canonical(i, key_to_ext)).collect())
            }
            CanonicalValue::Object(entries) => Self::Object(
                entries.iter().map(|(k, val)| (k.clone(), Self::from_canonical(val, key_to_ext))).collect(),
            ),
        }
    }

    fn to_canonical(&self) -> Result<CanonicalValue> {
        match self {
            Self::Null => Ok(CanonicalValue::Null),
            Self::Bool(b) => Ok(CanonicalValue::Bool(*b)),
            Self::Int(s) => {
                let i: i64 = s.parse().map_err(|e| {
                    ElmdbError::new(ErrorCode::ValidationFailed, format!("invalid i64 in dump '{s}': {e}"))
                })?;
                Ok(CanonicalValue::Int(i))
            }
            Self::Float(f) => CanonicalValue::float(*f),
            Self::Timestamp { ms, ns } => {
                if *ns >= 1_000_000_000 {
                    return Err(ElmdbError::new(ErrorCode::ValidationFailed, "timestamp ns must be < 1e9"));
                }
                Ok(CanonicalValue::Timestamp { ms: *ms, ns: *ns })
            }
            Self::EntityRef(ext) => Ok(CanonicalValue::String(ext.clone())),
            Self::DanglingRef(ext) => Ok(CanonicalValue::DanglingRef(ext.clone())),
            Self::String(s) => Ok(CanonicalValue::String(s.clone())),
            Self::Bytes(hex) => Ok(CanonicalValue::Bytes(decode_hex(hex)?)),
            Self::Array(items) => {
                Ok(CanonicalValue::Array(items.iter().map(Self::to_canonical).collect::<Result<Vec<_>>>()?))
            }
            Self::Object(entries) => {
                let pairs =
                    entries.iter().map(|(k, v)| Ok((k.clone(), v.to_canonical()?))).collect::<Result<Vec<_>>>()?;
                CanonicalValue::object(pairs)
            }
        }
    }
}

fn field_spec_contains_ref(spec: &FieldSpec) -> bool {
    match spec {
        FieldSpec::Ref { .. } => true,
        FieldSpec::List { of } => field_spec_contains_ref(of),
        _ => false,
    }
}

fn relax_field_spec_for_staging(spec: &mut FieldSpec) {
    match spec {
        FieldSpec::Ref { on_delete, .. } => {
            *on_delete = ProtocolOnDelete::AllowDangling;
        }
        FieldSpec::List { of } => relax_field_spec_for_staging(of),
        _ => {}
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DumpEntity {
    key: u64,
    id: String,
    type_name: String,
    trashed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    created_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    updated_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    trashed_at_ms: Option<i64>,
    fields: BTreeMap<String, DumpValue>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    extra: BTreeMap<String, DumpValue>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DumpRelation {
    key: u64,
    rel_kind: String,
    source_id: String,
    target_id: String,
    weight: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    created_at_ms: Option<i64>,
    info: Option<DumpValue>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DumpEmbedding {
    index: String,
    id: String,
    vectors: Vec<Vec<f32>>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DumpCursor {
    name: String,
    version: u32,
    caught_up: bool,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DumpPayload {
    format_version: u32,
    schema: Schema,
    /// Full schema including archived types (used during load before re-archiving them).
    full_schema: Schema,
    /// Retired `__archived_*` fields (from archive + incompatible-kind revival), restored internally on load.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    retired_archived_fields: BTreeMap<String, BTreeMap<String, FieldDefinition>>,
    /// Per-archived-type list of field names whose `archived` flag was already `true`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    archived_type_fields: BTreeMap<String, Vec<String>>,
    archived_types: Vec<String>,
    next_entity_key: u64,
    next_rel_key: u64,
    entities: Vec<DumpEntity>,
    relations: Vec<DumpRelation>,
    embeddings: Vec<DumpEmbedding>,
    #[serde(default)]
    counters: BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    cursors: Vec<DumpCursor>,
}

struct FileCleanupGuard(Option<PathBuf>);
impl FileCleanupGuard {
    fn disarm(&mut self) {
        self.0 = None;
    }
}
impl Drop for FileCleanupGuard {
    fn drop(&mut self) {
        if let Some(p) = self.0.take() {
            let _ = fs::remove_file(p);
        }
    }
}

struct DirCleanupGuard(Option<PathBuf>);
impl DirCleanupGuard {
    fn disarm(&mut self) {
        self.0 = None;
    }
}
impl Drop for DirCleanupGuard {
    fn drop(&mut self) {
        if let Some(p) = self.0.take() {
            let _ = fs::remove_dir_all(p);
        }
    }
}

/// Atomically dumps `db`'s schema and primary state (entities, relations, embeddings) to a new file `target`.
pub fn dump(db: &Database, target: impl AsRef<Path>) -> Result<DumpReport> {
    let target = target.as_ref();
    crate::fs_publish::ensure_not_self_or_descendant(db.dir(), target)?;
    if target.symlink_metadata().is_ok() {
        return Err(ElmdbError::new(
            ErrorCode::AlreadyExists,
            format!("dump target '{}' already exists", target.display()),
        ));
    }
    let snap = db.snapshot_for_dump()?;
    let active_schema = compiled_to_protocol_schema(&snap.schema, false);
    let full_schema = compiled_to_protocol_schema(&snap.schema, true);
    let mut retired_archived_fields: BTreeMap<String, BTreeMap<String, FieldDefinition>> = BTreeMap::new();
    let mut archived_type_fields: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for td in &snap.schema.types {
        for fd in td.fields() {
            if fd.archived && fd.name.starts_with("__archived_") {
                retired_archived_fields.entry(td.name.clone()).or_default().insert(
                    fd.name.clone(),
                    FieldDefinition {
                        kind: field_kind_to_spec(&snap.schema, &fd.kind),
                        optional: fd.optional,
                        nullable: fd.nullable,
                    },
                );
            } else if td.archived && fd.archived {
                archived_type_fields.entry(td.name.clone()).or_default().push(fd.name.clone());
            }
        }
    }
    let archived_types: Vec<String> = snap.schema.types.iter().filter(|t| t.archived).map(|t| t.name.clone()).collect();

    let key_to_ext: HashMap<EntityKey, String> = snap.rows.iter().map(|(r, _)| (r.key, r.id.clone())).collect();

    let entities: Vec<DumpEntity> = snap
        .rows
        .iter()
        .map(|(r, extra)| DumpEntity {
            key: r.key.0,
            id: r.id.clone(),
            type_name: r.type_name.clone(),
            trashed: r.trashed,
            created_at_ms: Some(r.created_at_ms),
            updated_at_ms: Some(r.updated_at_ms),
            trashed_at_ms: Some(r.trashed_at_ms),
            fields: r.fields.iter().map(|(k, v)| (k.clone(), DumpValue::from_canonical(v, &key_to_ext))).collect(),
            extra: extra.iter().map(|(k, v)| (k.clone(), DumpValue::from_canonical(v, &key_to_ext))).collect(),
        })
        .collect();

    let relations: Vec<DumpRelation> = snap
        .edges
        .iter()
        .map(|e| DumpRelation {
            key: e.key.0,
            rel_kind: e.kind_name.clone(),
            source_id: key_to_ext.get(&e.src).cloned().unwrap_or_default(),
            target_id: key_to_ext.get(&e.dst).cloned().unwrap_or_default(),
            weight: e.weight,
            created_at_ms: Some(e.created_at_ms),
            info: e.info.as_ref().map(|v| DumpValue::from_canonical(v, &key_to_ext)),
        })
        .collect();

    let embeddings: Vec<DumpEmbedding> =
        snap.embeddings.into_iter().map(|(index, id, vectors)| DumpEmbedding { index, id, vectors }).collect();

    let report = DumpReport {
        entities: entities.len() as u64,
        relations: relations.len() as u64,
        embeddings: embeddings.len() as u64,
    };

    let cursors: Vec<DumpCursor> =
        snap.cursors.into_iter().map(|(name, version, caught_up)| DumpCursor { name, version, caught_up }).collect();

    let payload = DumpPayload {
        format_version: DUMP_FORMAT_VERSION,
        schema: active_schema,
        full_schema,
        retired_archived_fields,
        archived_type_fields,
        archived_types,
        next_entity_key: snap.next_entity_key,
        next_rel_key: snap.next_rel_key,
        entities,
        relations,
        embeddings,
        counters: snap.counters,
        cursors,
    };
    let bytes = serde_json::to_vec_pretty(&payload)
        .map_err(|e| ElmdbError::new(ErrorCode::Internal, format!("serialize dump: {e}")))?;

    let parent = crate::fs_publish::parent_dir(target);
    fs::create_dir_all(parent).map_err(|e| ElmdbError::new(ErrorCode::Io, e.to_string()))?;

    let nonce = NEXT_DUMP_NONCE.fetch_add(1, Ordering::Relaxed);
    let tmp_path = parent.join(format!(".elmdb-dump-tmp-{}-{nonce}.json", std::process::id()));
    let mut cleanup = FileCleanupGuard(Some(tmp_path.clone()));
    {
        use std::io::Write;
        let mut f = fs::File::create(&tmp_path).map_err(|e| ElmdbError::new(ErrorCode::Io, e.to_string()))?;
        f.write_all(&bytes).map_err(|e| ElmdbError::new(ErrorCode::Io, e.to_string()))?;
        f.sync_all().map_err(|e| ElmdbError::new(ErrorCode::Io, e.to_string()))?;
    }
    crate::fs_publish::atomic_publish_file_no_overwrite(&tmp_path, target)?;
    cleanup.disarm();
    Ok(report)
}

/// Atomically loads a v3 dump file into a brand-new database at `target_dir` (staged beside `target_dir`
/// so failures never leave a half-populated DB), rebuilding every derived index and verifying cleanliness.
pub fn load(dump_file: impl AsRef<Path>, target_dir: impl AsRef<Path>) -> Result<DumpReport> {
    let dump_file = dump_file.as_ref();
    let target_dir = target_dir.as_ref();
    let (clean_target, existing) = crate::fs_publish::normalize_non_symlink_target_dir(target_dir)?;
    let target_dir = clean_target.as_path();
    crate::fs_publish::ensure_paths_disjoint(dump_file, target_dir)?;
    if let Some(meta) = existing {
        if !meta.is_dir() {
            return Err(ElmdbError::new(
                ErrorCode::AlreadyExists,
                format!("load target '{}' is not a directory", target_dir.display()),
            ));
        }
        let mut it = fs::read_dir(target_dir).map_err(|e| ElmdbError::new(ErrorCode::Io, e.to_string()))?;
        if it.next().is_some() {
            return Err(ElmdbError::new(
                ErrorCode::AlreadyExists,
                format!("load target '{}' is not empty", target_dir.display()),
            ));
        }
    }

    let raw = fs::read(dump_file).map_err(|e| ElmdbError::new(ErrorCode::Io, e.to_string()))?;
    let payload: DumpPayload = serde_json::from_slice(&raw)
        .map_err(|e| ElmdbError::new(ErrorCode::InvalidArgument, format!("invalid dump file: {e}")))?;
    if payload.format_version != DUMP_FORMAT_VERSION {
        return Err(ElmdbError::new(
            ErrorCode::InvalidArgument,
            format!("unsupported dump format version {} (expected {DUMP_FORMAT_VERSION})", payload.format_version),
        ));
    }
    {
        let mut seen_cursors = std::collections::HashSet::with_capacity(payload.cursors.len());
        for c in &payload.cursors {
            if c.name.is_empty() || c.name.contains('\0') {
                return Err(ElmdbError::new(
                    ErrorCode::ValidationFailed,
                    format!("invalid cursor name '{}' in dump", c.name),
                ));
            }
            if !seen_cursors.insert(c.name.as_str()) {
                return Err(ElmdbError::new(
                    ErrorCode::ValidationFailed,
                    format!("duplicate cursor '{}' in dump", c.name),
                ));
            }
        }
    }

    let parent = crate::fs_publish::parent_dir(target_dir);
    fs::create_dir_all(parent).map_err(|e| ElmdbError::new(ErrorCode::Io, e.to_string()))?;
    let nonce = NEXT_DUMP_NONCE.fetch_add(1, Ordering::Relaxed);
    let staging = parent.join(format!(".elmdb-load-tmp-{}-{nonce}", std::process::id()));
    let mut cleanup = DirCleanupGuard(Some(staging.clone()));

    let db = Database::open(&staging, OpenOptions::default())?;

    // Build a staging schema so every type/field/relation catalog entry (including archived ones)
    // exists before Pass 1 restores exact EntityKeys, RelKeys, live/dangling refs, and extras.
    // Active field nullability and active relation constraints (`cardinality`, `acyclic`,
    // `weighted`, `endpoints`) are preserved from `payload.schema` so tampered dumps cannot bypass
    // schema invariants during Pass 1 / Pass 2.
    let mut staging_schema = payload.full_schema.clone();
    for (tname, tdef) in &mut staging_schema.types {
        tdef.additional_fields = true;
        let active_type = payload.schema.types.get(tname);
        for (fname, fdef) in &mut tdef.fields {
            fdef.optional = true;
            let active_nullable = active_type.and_then(|at| at.fields.get(fname)).map(|af| af.nullable);
            fdef.nullable = active_nullable.unwrap_or(true);
            if field_spec_contains_ref(&fdef.kind) {
                relax_field_spec_for_staging(&mut fdef.kind);
            }
        }
        // Keep only Vector indexes in staging (needed by Pass 3 `set_embeddings`); all other indexes
        // are installed cleanly by Pass 5 (`set_schema(&payload.schema)`) and built in Pass 7!
        let is_archived_type = payload.archived_types.iter().any(|a| a == tname);
        if is_archived_type {
            tdef.indexes.clear();
        } else {
            tdef.indexes.retain(|_, idx| matches!(idx, IndexDefinition::Vector { .. }));
        }
    }
    for (rname, rdef) in &mut staging_schema.relations {
        if let Some(active_rel) = payload.schema.relations.get(rname) {
            rdef.cardinality = active_rel.cardinality;
            rdef.acyclic = active_rel.acyclic;
            rdef.weighted = active_rel.weighted;
            rdef.endpoints = active_rel.endpoints.clone();
        } else {
            rdef.cardinality = ProtocolCardinality::ManyToMany;
            rdef.acyclic = false;
            rdef.weighted = true;
            rdef.endpoints.clear();
        }
    }
    db.set_schema(&staging_schema)?;

    // Pass 1: Restore all primary entities with exact `EntityKey`s, `SEQ_ENTITY_KEY` HWM, live
    // `EntityRef`s vs preserved `DanglingRef`s (never re-bound to reused IDs), `extra`, and timestamps!
    // Load initially with `trashed: false` so Pass 3 can restore embeddings for trashed entities too.
    let mut loaded_entities = Vec::with_capacity(payload.entities.len());
    let mut retired_values: Vec<(String, Vec<(String, CanonicalValue)>)> = Vec::new();
    let mut trashed_ids = Vec::new();
    let mut trashed_timestamps = Vec::new();

    for e in &payload.entities {
        let mut fields = Vec::new();
        let mut ent_retired = Vec::new();
        for (k, v) in &e.fields {
            let cv = v.to_canonical()?;
            if k.starts_with("__archived_") {
                ent_retired.push((k.clone(), cv));
            } else {
                fields.push((k.clone(), cv));
            }
        }
        let mut extra = BTreeMap::new();
        for (k, v) in &e.extra {
            extra.insert(k.clone(), v.to_canonical()?);
        }
        let created_at_ms = e.created_at_ms.unwrap_or(0);
        let updated_at_ms = e.updated_at_ms.unwrap_or(created_at_ms);
        let trashed_at_ms = e.trashed_at_ms.unwrap_or(0);
        loaded_entities.push(elmdb_engine::LoadedEntitySpec {
            key: EntityKey(e.key),
            id: e.id.clone(),
            type_name: e.type_name.clone(),
            trashed: false,
            created_at_ms,
            updated_at_ms,
            trashed_at_ms: 0,
            fields,
            extra,
        });
        if !ent_retired.is_empty() {
            retired_values.push((e.id.clone(), ent_retired));
        }
        if e.trashed {
            trashed_ids.push(e.id.clone());
            trashed_timestamps.push((e.id.clone(), created_at_ms, updated_at_ms, trashed_at_ms));
        }
    }
    db.restore_loaded_entities(&loaded_entities, payload.next_entity_key)?;

    // Pass 2: Restore all primary relations with exact `RelKey`s, `SEQ_REL_KEY` HWM, and timestamps.
    let mut loaded_relations = Vec::with_capacity(payload.relations.len());
    for rel in &payload.relations {
        let info = match &rel.info {
            Some(v) => Some(v.to_canonical()?),
            None => None,
        };
        loaded_relations.push(elmdb_engine::LoadedRelationSpec {
            key: elmdb_engine::RelKey(rel.key),
            rel_kind: rel.rel_kind.clone(),
            source_id: rel.source_id.clone(),
            target_id: rel.target_id.clone(),
            weight: rel.weight,
            created_at_ms: rel.created_at_ms.unwrap_or(0),
            info,
        });
    }
    db.restore_loaded_relations(&loaded_relations, payload.next_rel_key)?;

    // Pass 3: Restore primary embeddings (before trashing entities so trashed entities keep their embeddings!)
    // in bounded batches of 500, and batch all named transactional counters into a single unit.
    for chunk in payload.embeddings.chunks(500) {
        let batch: Vec<(&str, &str, &[Vec<f32>])> =
            chunk.iter().map(|emb| (emb.index.as_str(), emb.id.as_str(), emb.vectors.as_slice())).collect();
        db.set_embeddings_batch(&batch)?;
    }
    if !payload.counters.is_empty() {
        db.transact_scoped(TransactOptions::default(), || {
            for (name, &val) in &payload.counters {
                db.set_counter(name, val)?;
            }
            Ok(())
        })?;
    }

    // Pass 4: Trash entities that were trashed in the dump (also retiring their live HNSW entries)
    // and restore their exact `created_at_ms`/`updated_at_ms`/`trashed_at_ms` timestamps.
    if !trashed_ids.is_empty() {
        let trash_ops: Vec<WireOp> =
            trashed_ids.into_iter().map(|id| WireOp::Trash { target: EntityTarget::ExternalId(id) }).collect();
        db.execute_batch(&trash_ops)?;
        db.restore_loaded_timestamps(&trashed_timestamps, &[])?;
    }

    // Pass 5: Apply the active schema directly. Pass 1's staging schema already created catalog
    // entries for every archived type/field/relation, so applying `payload.schema` restores exact
    // active constraints (required, non-null, strict onDelete, unique indexes, relation rules)
    // and archives inactive types/fields/relations without falsely tightening archived fields.
    db.set_schema(&payload.schema)?;

    // Pass 6: Restore retired `__archived_*` declared field definitions/values AND exact per-field
    // `archived: true` flags on archived types losslessly (`restore_loaded_retired_fields` is a no-op
    // when all three inputs are empty).
    let mut archived_type_fields_flat = Vec::new();
    for (tname, fnames) in &payload.archived_type_fields {
        for fname in fnames {
            archived_type_fields_flat.push((tname.clone(), fname.clone()));
        }
    }
    let mut retired_defs = Vec::new();
    for (tname, fdefs) in &payload.retired_archived_fields {
        for (fname, fdef) in fdefs {
            retired_defs.push((
                tname.clone(),
                fname.clone(),
                elmdb_engine::RawField {
                    kind: elmdb_engine::RawFieldKind::from(&fdef.kind),
                    optional: fdef.optional,
                    nullable: fdef.nullable,
                },
            ));
        }
    }
    db.restore_loaded_retired_fields(&retired_defs, &retired_values, &archived_type_fields_flat)?;

    // Pass 7: Rebuild all derived projections cleanly, restore caught-up v3 projection cursors
    // at the final loaded commit sequence, and flush + fsync durability!
    db.rebuild(None)?;
    let caught_up_cursors: Vec<&DumpCursor> = payload.cursors.iter().filter(|c| c.caught_up).collect();
    if !caught_up_cursors.is_empty() {
        db.transact_scoped(TransactOptions::default(), || {
            for c in &caught_up_cursors {
                let spec = CursorAdvanceSpec {
                    position: CursorPositionTarget::ThisCommit,
                    pass: CursorPassTarget::None,
                    version: c.version,
                };
                db.advance_cursor(&c.name, None, &spec)?;
            }
            Ok(())
        })?;
    }
    db.flush()?;
    db.close()?;

    crate::fs_publish::atomic_publish_dir_new(&staging, target_dir)?;
    cleanup.disarm();

    Ok(DumpReport {
        entities: payload.entities.len() as u64,
        relations: payload.relations.len() as u64,
        embeddings: payload.embeddings.len() as u64,
    })
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0f) as usize] as char);
    }
    s
}

fn decode_hex(s: &str) -> Result<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return Err(ElmdbError::new(ErrorCode::ValidationFailed, "invalid hex length in dump bytes"));
    }
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len() / 2);
    for pair in b.as_chunks::<2>().0 {
        let hi = hex_nibble(pair[0])?;
        let lo = hex_nibble(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn hex_nibble(c: u8) -> Result<u8> {
    match c {
        b'0'..=b'9' => Ok(c - b'0'),
        b'a'..=b'f' => Ok(c - b'a' + 10),
        b'A'..=b'F' => Ok(c - b'A' + 10),
        _ => Err(ElmdbError::new(ErrorCode::ValidationFailed, "invalid hex character in dump bytes")),
    }
}

/// Exercises dump payload JSON deserialization and canonical value coercion without panicking.
#[doc(hidden)]
pub fn fuzz_parse_dump_payload(data: &[u8]) -> bool {
    let Ok(payload) = serde_json::from_slice::<DumpPayload>(data) else {
        return false;
    };
    if payload.format_version != DUMP_FORMAT_VERSION {
        return false;
    }
    for ent in &payload.entities {
        for v in ent.fields.values().chain(ent.extra.values()) {
            if v.to_canonical().is_err() {
                return false;
            }
        }
    }
    for rel in &payload.relations {
        if let Some(info) = &rel.info
            && info.to_canonical().is_err()
        {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod stage1c2b_dump_tests {
    use super::*;
    use crate::protocol::{RelationDefinition, TypeDefinition};

    #[test]
    fn dump_v3_roundtrips_caught_up_cursors_omits_stale_and_enforces_active_constraints() {
        let dir = tempfile::tempdir().unwrap();
        let src_dir = dir.path().join("src");
        let dump_file = dir.path().join("dump.json");
        let dst_dir = dir.path().join("dst");

        let db = Database::open(&src_dir, OpenOptions::default()).unwrap();
        let schema = Schema {
            dollar_schema: None,
            types: BTreeMap::from([(
                "Note".into(),
                TypeDefinition {
                    fields: BTreeMap::from([(
                        "title".into(),
                        FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false },
                    )]),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::from([
                (
                    "PARENT".into(),
                    RelationDefinition {
                        cardinality: ProtocolCardinality::ManyToMany,
                        acyclic: true,
                        weighted: false,
                        endpoints: vec![crate::protocol::RelationEndpoint {
                            source: "Note".into(),
                            target: "Note".into(),
                        }],
                        ..Default::default()
                    },
                ),
                ("ARCHIVED_REL".into(), RelationDefinition::default()),
            ]),
        };
        db.set_schema(&schema).unwrap();
        db.execute_batch(&[
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n1".into()),
                fields: vec![("title".into(), CanonicalValue::String("one".into()))],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n2".into()),
                fields: vec![("title".into(), CanonicalValue::String("two".into()))],
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("n1".into()),
                rel_kind: "PARENT".into(),
                target: EntityTarget::ExternalId("n2".into()),
                weight: None,
                info: None,
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("n1".into()),
                rel_kind: "ARCHIVED_REL".into(),
                target: EntityTarget::ExternalId("n2".into()),
                weight: None,
                info: None,
            },
        ])
        .unwrap();
        let mut active_schema = schema.clone();
        active_schema.relations.remove("ARCHIVED_REL");
        db.set_schema(&active_schema).unwrap();

        // Advance `behind` cursor before creating `n3`, then advance `caught` + `mid_pass` after `n3`.
        db.transact_scoped(TransactOptions::default(), || {
            db.set_counter("c1", 42)?;
            db.advance_cursor(
                "behind",
                None,
                &CursorAdvanceSpec {
                    position: CursorPositionTarget::ThisCommit,
                    pass: CursorPassTarget::None,
                    version: 2,
                },
            )?;
            Ok(())
        })
        .unwrap();
        db.execute_batch(&[WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("n3".into()),
            fields: vec![("title".into(), CanonicalValue::String("three".into()))],
        }])
        .unwrap();
        db.transact_scoped(TransactOptions::default(), || {
            db.advance_cursor(
                "caught",
                None,
                &CursorAdvanceSpec {
                    position: CursorPositionTarget::ThisCommit,
                    pass: CursorPassTarget::None,
                    version: 7,
                },
            )?;
            db.advance_cursor(
                "mid_pass",
                None,
                &CursorAdvanceSpec {
                    position: CursorPositionTarget::ThisCommit,
                    pass: CursorPassTarget::ThisCommit,
                    version: 5,
                },
            )?;
            Ok(())
        })
        .unwrap();

        dump(&db, &dump_file).unwrap();
        db.close().unwrap();

        // Verify dump JSON has formatVersion == 3 and all 3 cursors recorded with exact caughtUp flags.
        let raw_json: serde_json::Value = serde_json::from_slice(&fs::read(&dump_file).unwrap()).unwrap();
        assert_eq!(raw_json["formatVersion"], 3);
        let cursors_json = raw_json["cursors"].as_array().unwrap();
        assert_eq!(cursors_json.len(), 3);

        // Load into fresh DB and verify caught-up cursor is restored cleanly while behind/mid_pass are unset!
        load(&dump_file, &dst_dir).unwrap();
        let loaded = Database::open(&dst_dir, OpenOptions::default()).unwrap();
        assert_eq!(loaded.get_counter("c1").unwrap(), 42);
        let c_caught = loaded.read_cursor("caught").unwrap().expect("caught cursor must be restored");
        assert_eq!(c_caught.version, 7);
        assert!(c_caught.pass.is_none());
        assert!(c_caught.position.key.is_none());
        let feed_after = loaded.changed_since(&["Note"], &c_caught.position, 64).unwrap();
        assert!(feed_after.complete && feed_after.done && feed_after.ids.is_empty());
        assert!(
            loaded.read_cursor("behind").unwrap().is_none(),
            "behind cursor must not falsely advance to loaded tip"
        );
        assert!(loaded.read_cursor("mid_pass").unwrap().is_none(), "mid-pass cursor must not falsely advance");
        loaded.close().unwrap();

        // Tampered formatVersion 2 must fail with InvalidArgument:
        let mut v2_json = raw_json.clone();
        v2_json["formatVersion"] = serde_json::json!(2);
        let v2_path = dir.path().join("dump_v2.json");
        fs::write(&v2_path, serde_json::to_vec(&v2_json).unwrap()).unwrap();
        assert_eq!(load(&v2_path, dir.path().join("dst_v2")).unwrap_err().code, ErrorCode::InvalidArgument);

        // Tampered Null on non-nullable active field `title` must fail with ValidationFailed:
        let mut null_json = raw_json.clone();
        null_json["entities"][0]["fields"]["title"] = serde_json::json!({ "t": "null" });
        let null_path = dir.path().join("dump_null.json");
        fs::write(&null_path, serde_json::to_vec(&null_json).unwrap()).unwrap();
        assert_eq!(load(&null_path, dir.path().join("dst_null")).unwrap_err().code, ErrorCode::ValidationFailed);

        // Tampered cycle on active acyclic relation `PARENT` — even if `fullSchema` is tampered to
        // `acyclic: false` — must fail in Pass 2 (`would introduce a cycle`, not deferred to Pass 5)!
        let mut cyc_json = raw_json.clone();
        cyc_json["fullSchema"]["relations"]["PARENT"]["acyclic"] = serde_json::json!(false);
        cyc_json["relations"].as_array_mut().unwrap().push(serde_json::json!({
            "key": 99,
            "relKind": "PARENT",
            "sourceId": "n2",
            "targetId": "n1",
            "weight": 1.0,
            "createdAtMs": 1,
            "info": null
        }));
        let cyc_path = dir.path().join("dump_cyc.json");
        fs::write(&cyc_path, serde_json::to_vec(&cyc_json).unwrap()).unwrap();
        let cyc_err = load(&cyc_path, dir.path().join("dst_cyc")).unwrap_err();
        assert_eq!(cyc_err.code, ErrorCode::CycleDetected);
        assert!(
            cyc_err.message.contains("would introduce a cycle"),
            "cycle must be rejected in Pass 2 using active schema constraints: {cyc_err:?}"
        );

        // Duplicate cursor name and empty cursor name in dump must be rejected with ValidationFailed:
        let mut dup_cur = raw_json.clone();
        dup_cur["cursors"] = serde_json::json!([
            { "name": "dup", "version": 1, "caughtUp": true },
            { "name": "dup", "version": 1, "caughtUp": false }
        ]);
        let dup_cur_path = dir.path().join("dump_dup_cur.json");
        fs::write(&dup_cur_path, serde_json::to_vec(&dup_cur).unwrap()).unwrap();
        assert_eq!(load(&dup_cur_path, dir.path().join("dst_dup_cur")).unwrap_err().code, ErrorCode::ValidationFailed);

        let mut empty_cur = raw_json.clone();
        empty_cur["cursors"] = serde_json::json!([{ "name": "", "version": 1, "caughtUp": false }]);
        let empty_cur_path = dir.path().join("dump_empty_cur.json");
        fs::write(&empty_cur_path, serde_json::to_vec(&empty_cur).unwrap()).unwrap();
        assert_eq!(
            load(&empty_cur_path, dir.path().join("dst_empty_cur")).unwrap_err().code,
            ErrorCode::ValidationFailed
        );

        let mut nul_cur = raw_json;
        nul_cur["cursors"] = serde_json::json!([{ "name": "a\0b", "version": 1, "caughtUp": false }]);
        let nul_cur_path = dir.path().join("dump_nul_cur.json");
        fs::write(&nul_cur_path, serde_json::to_vec(&nul_cur).unwrap()).unwrap();
        assert_eq!(load(&nul_cur_path, dir.path().join("dst_nul_cur")).unwrap_err().code, ErrorCode::ValidationFailed);

        // Smoke-check `fuzz_parse_dump_payload` on valid dump bytes and invalid inputs.
        let valid_bytes = fs::read(&dump_file).unwrap();
        assert!(fuzz_parse_dump_payload(&valid_bytes));
        assert!(!fuzz_parse_dump_payload(b"not-json"));
        let mut bad_ver: serde_json::Value = serde_json::from_slice(&valid_bytes).unwrap();
        bad_ver["formatVersion"] = serde_json::json!(999);
        assert!(!fuzz_parse_dump_payload(&serde_json::to_vec(&bad_ver).unwrap()));
        let mut bad_field: serde_json::Value = serde_json::from_slice(&valid_bytes).unwrap();
        bad_field["entities"][0]["fields"]["bad"] = serde_json::json!({ "t": "int", "v": "not-an-int" });
        assert!(!fuzz_parse_dump_payload(&serde_json::to_vec(&bad_field).unwrap()));
        let mut bad_rel: serde_json::Value = serde_json::from_slice(&valid_bytes).unwrap();
        bad_rel["relations"][0]["info"] = serde_json::json!({ "t": "int", "v": "bad" });
        assert!(!fuzz_parse_dump_payload(&serde_json::to_vec(&bad_rel).unwrap()));
    }
}
