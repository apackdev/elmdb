//! Portable, lossless, atomic primary-state dump and load (`elmdb dump` / `elmdb load`).
//!
//! - Losslessly preserves every `CanonicalValue` variant (`Bytes`, `Timestamp { ms, ns }`,
//!   `Int(i64)` including `|i| > 2^53`, `Float(f64)`, `EntityRef(ext_id)`, `DanglingRef(ext_id)`).
//! - Preserves trashed entities (including their embeddings & unique-index collisions with live rows),
//!   forward/cyclic `EntityRef`s, and archived types.
//! - Preserves the embeddings of vector indexes that are no longer declared.
//! - Both `dump()` and `load()` write to a staging path beside target and atomically rename into place,
//!   leaving zero partial files or half-loaded DB directories on error.

use elmdb_storage::{KvCursor, KvRead, StorageError};
use std::collections::BTreeMap;
use std::fs;
use std::io::{BufWriter, Seek, Write};
use std::path::Path;
mod stream;
use stream::{Spool, dump_io};

use elmdb_engine::{CompiledSchema, EntityKey, RawSchema};
use elmdb_hardwood::{CursorAdvanceSpec, CursorPassTarget, CursorPositionTarget};
use elmdb_wire::{CanonicalValue, ElmdbError, ErrorCode, Result};
#[cfg(test)]
use elmdb_wire::{EntityTarget, WireOp};
use serde::{Deserialize, Serialize};

use crate::db::{Database, OpenOptions, TransactOptions};
use crate::fs_publish::PublishRun;
use crate::protocol::{DumpReport, FieldDefinition, Schema, compiled_to_protocol_schema, field_kind_to_spec};
#[cfg(test)]
use crate::protocol::{FieldSpec, ProtocolCardinality};

/// 1 until a release has users, like the format of the database.
const DUMP_FORMAT_VERSION: u32 = 1;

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
    fn from_canonical(v: &CanonicalValue, resolve: &impl Fn(EntityKey) -> Result<Option<String>>) -> Result<Self> {
        Ok(match v {
            CanonicalValue::Null => Self::Null,
            CanonicalValue::Bool(b) => Self::Bool(*b),
            CanonicalValue::Int(i) => Self::Int(i.to_string()),
            CanonicalValue::Float(f) => Self::Float(*f),
            CanonicalValue::Timestamp { ms, ns } => Self::Timestamp { ms: *ms, ns: *ns },
            CanonicalValue::EntityRef(raw) => match resolve(EntityKey(*raw))? {
                Some(ext) => Self::EntityRef(ext),
                None => Self::DanglingRef(format!("__deleted:{raw}")),
            },
            CanonicalValue::DanglingRef(s) => Self::DanglingRef(s.clone()),
            CanonicalValue::String(s) => Self::String(s.clone()),
            CanonicalValue::Bytes(b) => Self::Bytes(encode_hex(b)),
            CanonicalValue::Array(items) => {
                Self::Array(items.iter().map(|i| Self::from_canonical(i, resolve)).collect::<Result<_>>()?)
            }
            CanonicalValue::Object(entries) => Self::Object(
                entries
                    .iter()
                    .map(|(k, val)| Ok((k.clone(), Self::from_canonical(val, resolve)?)))
                    .collect::<Result<_>>()?,
            ),
        })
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
                if !(elmdb_wire::MIN_TIMESTAMP_MS..=elmdb_wire::MAX_TIMESTAMP_MS).contains(ms) {
                    return Err(ElmdbError::new(ErrorCode::ValidationFailed, "timestamp ms outside ECMA Date range"));
                }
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

// A key that nobody reads is an error: it is a damaged name, and what it held would be lost.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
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
#[serde(rename_all = "camelCase", deny_unknown_fields)]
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
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DumpEmbedding {
    index: String,
    id: String,
    /// Position in `retainedVectors` when no declared index owns these vectors.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retained: Option<usize>,
    vectors: Vec<Vec<f32>>,
}

/// A vector index that is no longer declared but whose embeddings are still stored.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DumpRetainedVectors {
    type_name: String,
    name: String,
    dims: u32,
    quantization: String,
    fields: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DumpCursor {
    name: String,
    version: u32,
    caught_up: bool,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DumpPayload<E = Vec<DumpEntity>, R = Vec<DumpRelation>, V = Vec<DumpEmbedding>> {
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
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    auto_id_hwms: BTreeMap<String, u64>,
    entities: E,
    relations: R,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    retained_vectors: Vec<DumpRetainedVectors>,
    embeddings: V,
    #[serde(default)]
    counters: BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    cursors: Vec<DumpCursor>,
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
    let parent = crate::fs_publish::parent_dir(target);
    let (run, file, report) = db.with_dump_snapshot(|ro, schema, dbs| {
        fs::create_dir_all(parent).map_err(dump_io)?;
        let run = PublishRun::acquire_for_file(target)?;
        let mut file = tempfile::NamedTempFile::new_in(run.path()).map_err(dump_io)?;
        let mut writer = BufWriter::new(file.as_file_mut());
        let report = write_snapshot(ro, schema, dbs, &mut writer)?;
        writer.flush().map_err(dump_io)?;
        drop(writer);
        Ok((run, file, report))
    })?;
    file.as_file().sync_all().map_err(dump_io)?;
    crate::fs_publish::atomic_publish_file_no_overwrite(file.into_temp_path(), target)?;
    run.finish();
    Ok(report)
}

fn write_snapshot(
    ro: &elmdb_hardwood::HardwoodDirectReadTxn<'_>,
    schema: &CompiledSchema,
    dbs: &elmdb_engine::SystemDbs,
    writer: impl Write,
) -> Result<DumpReport> {
    use elmdb_engine::row::{PackedEdge, decode_row_header_ref};
    use elmdb_engine::{IndexKind, RelKey};
    use stream::Records;
    let active_schema = compiled_to_protocol_schema(schema, false);
    let full_schema = compiled_to_protocol_schema(schema, true);
    let mut retired_archived_fields: BTreeMap<String, BTreeMap<String, FieldDefinition>> = BTreeMap::new();
    let mut archived_type_fields: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for td in &schema.types {
        for fd in td.fields() {
            if fd.archived && fd.name.starts_with("__archived_") {
                retired_archived_fields.entry(td.name.clone()).or_default().insert(
                    fd.name.clone(),
                    FieldDefinition {
                        kind: field_kind_to_spec(schema, &fd.kind, true),
                        optional: fd.optional,
                        nullable: fd.nullable,
                    },
                );
            } else if td.archived && fd.archived {
                archived_type_fields.entry(td.name.clone()).or_default().push(fd.name.clone());
            }
        }
    }
    let archived_types: Vec<String> = schema.types.iter().filter(|t| t.archived).map(|t| t.name.clone()).collect();

    let resolve = |key: EntityKey| -> Result<Option<String>> {
        ro.get_with(dbs.entities, &key.to_ne_bytes(), |raw| Ok(decode_row_header_ref(raw)?.0.ext_id.to_owned()))
    };
    let convert = |fields: BTreeMap<String, CanonicalValue>| -> Result<BTreeMap<String, DumpValue>> {
        fields.into_iter().map(|(name, v)| Ok((name, DumpValue::from_canonical(&v, &resolve)?))).collect()
    };
    let entities = Records::new(|emit: &mut dyn FnMut(DumpEntity) -> Result<()>| {
        let mut cur = ro.cursor(dbs.entities)?;
        let mut item = cur.first()?;
        while let Some((key, _)) = item {
            let key = EntityKey(u64::from_ne_bytes(
                key.as_ref().try_into().map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid entity key"))?,
            ));
            let (r, extra) = elmdb_engine::read_raw_dump_row(ro, schema, dbs, key)?
                .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "missing dump row"))?;
            emit(DumpEntity {
                key: key.0,
                id: r.id,
                type_name: r.type_name,
                trashed: r.trashed,
                created_at_ms: Some(r.created_at_ms),
                updated_at_ms: Some(r.updated_at_ms),
                trashed_at_ms: Some(r.trashed_at_ms),
                fields: convert(r.fields)?,
                extra: convert(extra)?,
            })?;
            item = cur.next()?;
        }
        Ok(())
    });
    let relations = Records::new(|emit: &mut dyn FnMut(DumpRelation) -> Result<()>| {
        let mut cur = ro.cursor(dbs.relations)?;
        let mut item = cur.first()?;
        while let Some((key, raw)) = item {
            let key = RelKey(u64::from_ne_bytes(
                key.as_ref().try_into().map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid relation key"))?,
            ));
            let e = PackedEdge::decode(key, &raw)?;
            let def = schema
                .relation_by_id(e.kind)
                .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "missing relation kind"))?;
            let endpoint =
                |k| resolve(k)?.ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "missing relation endpoint"));
            emit(DumpRelation {
                key: key.0,
                rel_kind: def.name.clone(),
                source_id: endpoint(e.src)?,
                target_id: endpoint(e.dst)?,
                weight: e.weight,
                created_at_ms: Some(e.created_at_ms),
                info: e.info.as_ref().map(|v| DumpValue::from_canonical(v, &resolve)).transpose()?,
            })?;
            item = cur.next()?;
        }
        Ok(())
    });
    let embeddings = Records::new(|emit: &mut dyn FnMut(DumpEmbedding) -> Result<()>| {
        let declared = schema.indexes.iter().map(|def| (None, def));
        let retained = schema.retained_vectors.iter().enumerate().map(|(position, def)| (Some(position), def));
        for (retained, def) in declared.chain(retained) {
            let IndexKind::Vector { dims, .. } = &def.kind else { continue };
            let mut cur = ro.cursor(dbs.entities)?;
            let mut item = cur.first()?;
            while let Some((key, raw)) = item {
                let (hdr, _) = decode_row_header_ref(&raw)?;
                if hdr.type_id == def.type_id {
                    let key = EntityKey(u64::from_ne_bytes(
                        key.as_ref()
                            .try_into()
                            .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid entity key"))?,
                    ));
                    let vectors = elmdb_vec::read_entity_embeddings(ro, dbs, def.id, key, *dims as usize)?;
                    if !vectors.is_empty() {
                        emit(DumpEmbedding { index: def.name.clone(), id: hdr.ext_id.to_owned(), retained, vectors })?;
                    }
                }
                item = cur.next()?;
            }
        }
        Ok(())
    });
    let mut retained_vectors = Vec::with_capacity(schema.retained_vectors.len());
    for def in &schema.retained_vectors {
        let IndexKind::Vector { fields, dims, quantization } = &def.kind else { continue };
        let corrupt = || ElmdbError::new(ErrorCode::Corrupted, "retained vector index names a missing type or field");
        let tdef = schema.type_by_id(def.type_id).ok_or_else(corrupt)?;
        let field_name = |&id: &_| tdef.field_by_id(id).map(|f| f.name.clone()).ok_or_else(corrupt);
        retained_vectors.push(DumpRetainedVectors {
            type_name: tdef.name.clone(),
            name: def.name.clone(),
            dims: *dims,
            quantization: quantization.clone(),
            fields: fields.iter().map(field_name).collect::<Result<_>>()?,
        });
    }
    let (next_entity_key, next_rel_key) = elmdb_engine::read_sequence_hwms_in_txn(ro, dbs)?;
    let cursors = ro
        .list_cursors_for_dump()
        .map_err(StorageError::from)?
        .into_iter()
        .map(|c| DumpCursor { name: c.name, version: c.value.version, caught_up: c.caught_up })
        .collect();
    let payload = DumpPayload {
        format_version: DUMP_FORMAT_VERSION,
        schema: active_schema,
        full_schema,
        retired_archived_fields,
        archived_type_fields,
        archived_types,
        next_entity_key,
        next_rel_key,
        auto_id_hwms: elmdb_engine::read_auto_id_hwms_in_txn(ro, schema, dbs)?,
        entities,
        relations,
        retained_vectors,
        embeddings,
        counters: elmdb_engine::list_counters_in_txn(ro, dbs)?,
        cursors,
    };
    if let Err(err) = serde_json::to_writer(writer, &payload) {
        return Err(payload
            .entities
            .error
            .take()
            .or_else(|| payload.relations.error.take())
            .or_else(|| payload.embeddings.error.take())
            .unwrap_or_else(|| dump_io(err)));
    }
    Ok(DumpReport {
        entities: payload.entities.count.get(),
        relations: payload.relations.count.get(),
        embeddings: payload.embeddings.count.get(),
    })
}

// An entity field starts under four containers (payload, entities, entity,
// fields/extra). Each tagged object adds three (tag, entries, key/value pair).
// The deepest scalar, a timestamp, needs two. Serde's default 128 cannot
// represent every legal wire value. Enforce our physical bound before decode.
const MAX_DUMP_DEPTH: usize = 4 + 3 * elmdb_wire::MAX_VALUE_DEPTH + 2;

fn check_dump_depth(raw: &[u8]) -> Result<()> {
    stream::Depth::default().check(raw).map_err(|e| ElmdbError::new(ErrorCode::InvalidArgument, e.to_string()))
}

type StagedDump = DumpPayload<Spool<DumpEntity>, Spool<DumpRelation>, Spool<DumpEmbedding>>;

fn check_dump_version(version: u32) -> Result<()> {
    if version == DUMP_FORMAT_VERSION {
        return Ok(());
    }
    Err(ElmdbError::new(
        ErrorCode::InvalidArgument,
        format!("unsupported dump format version {version} (expected {DUMP_FORMAT_VERSION})"),
    ))
}

/// Reads `file` again for its version alone, and returns the error when that is not the current one.
fn unsupported_version(mut file: &fs::File) -> Option<ElmdbError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Version {
        format_version: u32,
    }
    file.rewind().ok()?;
    let dump: Version = serde_json::from_reader(std::io::BufReader::new(file)).ok()?;
    check_dump_version(dump.format_version).err()
}

fn stage_dump(file: &fs::File) -> Result<StagedDump> {
    let checked = stream::CheckedReader(file, stream::Depth::default());
    let mut decoder = serde_json::Deserializer::from_reader(std::io::BufReader::new(checked));
    decoder.disable_recursion_limit();
    StagedDump::deserialize(&mut decoder)
        .and_then(|payload| decoder.end().map(|()| payload))
        .map_err(stream::stage_error)
}

fn parse_dump(raw: &[u8]) -> Result<DumpPayload> {
    check_dump_depth(raw)?;
    let mut decoder = serde_json::Deserializer::from_slice(raw);
    decoder.disable_recursion_limit();
    DumpPayload::deserialize(&mut decoder)
        .and_then(|payload| decoder.end().map(|()| payload))
        .map_err(|e| ElmdbError::new(ErrorCode::InvalidArgument, format!("invalid dump file: {e}")))
}

/// Atomically loads a dump file of the current format version into a brand-new database at `target_dir`,
/// rebuilding every derived index. Every value, reference and relation is validated as it is written, but
/// the result is not run through [`Database::check`]. The database is staged beside `target_dir`, so a
/// failure never leaves a half-populated one.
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

    let file = fs::File::open(dump_file)
        .map_err(|e| ElmdbError::new(ErrorCode::Io, format!("cannot open dump file '{}': {e}", dump_file.display())))?;
    // A dump of another version can have another shape, so its version explains why it does not parse.
    let mut payload = stage_dump(&file).map_err(|err| unsupported_version(&file).unwrap_or(err))?;
    check_dump_version(payload.format_version)?;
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
    let run = PublishRun::acquire(target_dir)?;
    let staging = tempfile::tempdir_in(run.path()).map_err(dump_io)?;

    // Assemble and compile the exact target `CompiledSchema` once up front — preserving both
    // active constraints from `payload.schema` and exact archived type/field/relation constraints
    // (including retired `__archived_*` definitions) from `payload.full_schema` without any staging
    // relaxation!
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
    let active_raw = RawSchema::from(&payload.schema);
    let full_raw = RawSchema::from(&payload.full_schema);
    let (mut compiled_schema, schema_diff) = CompiledSchema::compile_loaded_dump(
        &active_raw,
        &full_raw,
        &payload.archived_types,
        &payload.archived_type_fields,
        &retired_defs,
    )?;
    let retained_ids = payload
        .retained_vectors
        .iter()
        .map(|r| compiled_schema.retain_loaded_vectors(&r.type_name, &r.name, r.dims, &r.quantization, &r.fields))
        .collect::<Result<Vec<_>>>()?;

    let db = Database::open(staging.path(), OpenOptions::default())?;
    db.install_loaded_schema(compiled_schema, &schema_diff)?;

    // Pass 1: Restore all primary entities (including archived, trashed, and `__archived_*` fields)
    // with exact `EntityKey`s, `SEQ_ENTITY_KEY` HWM, live `EntityRef`s vs preserved `DanglingRef`s,
    // `extra`, timestamps, and strict required/non-null/onDelete validation!
    let entity = |e: DumpEntity| -> Result<elmdb_engine::LoadedEntitySpec> {
        let mut fields = Vec::with_capacity(e.fields.len());
        for (k, v) in &e.fields {
            fields.push((k.clone(), v.to_canonical()?));
        }
        let mut extra = BTreeMap::new();
        for (k, v) in &e.extra {
            extra.insert(k.clone(), v.to_canonical()?);
        }
        let created_at_ms = e.created_at_ms.unwrap_or(0);
        let updated_at_ms = e.updated_at_ms.unwrap_or(created_at_ms);
        let trashed_at_ms = e.trashed_at_ms.unwrap_or(0);
        Ok(elmdb_engine::LoadedEntitySpec {
            key: EntityKey(e.key),
            id: e.id,
            type_name: e.type_name,
            trashed: e.trashed,
            created_at_ms,
            updated_at_ms,
            trashed_at_ms,
            fields,
            extra,
        })
    };
    db.restore_loaded_entities_strict(payload.next_entity_key, |apply| payload.entities.batches(entity, apply))?;

    // Pass 2: Restore all primary relations with exact `RelKey`s, `SEQ_REL_KEY` HWM, timestamps,
    // and full active + archived cardinality / acyclicity / weighted / endpoint validation.
    let relation = |rel: DumpRelation| -> Result<elmdb_engine::LoadedRelationSpec> {
        let info = match &rel.info {
            Some(v) => Some(v.to_canonical()?),
            None => None,
        };
        Ok(elmdb_engine::LoadedRelationSpec {
            key: elmdb_engine::RelKey(rel.key),
            rel_kind: rel.rel_kind,
            source_id: rel.source_id,
            target_id: rel.target_id,
            weight: rel.weight,
            created_at_ms: rel.created_at_ms.unwrap_or(0),
            info,
        })
    };
    payload.relations.batches(relation, |rows| db.restore_loaded_relations(rows, payload.next_rel_key))?;

    // Pass 3: Restore primary embeddings (live entities enqueue `TAG_PENDING`; trashed entities and
    // retained indexes write `dbs.embeddings` directly), per-type `SEQ_AUTO_ID_PREFIX` HWMs, and named counters.
    payload.embeddings.batches(Ok, |chunk| {
        let mut declared: Vec<(&str, &str, &[Vec<f32>])> = Vec::with_capacity(chunk.len());
        let mut retained = Vec::new();
        for emb in chunk {
            match emb.retained {
                None => declared.push((&emb.index, &emb.id, &emb.vectors)),
                Some(position) => {
                    let &index = retained_ids.get(position).ok_or_else(|| {
                        ElmdbError::new(
                            ErrorCode::ValidationFailed,
                            format!(
                                "embedding of '{}' names retained vector index {position}, which the dump lacks",
                                emb.id
                            ),
                        )
                    })?;
                    retained.push((index, emb.id.as_str(), emb.vectors.as_slice()));
                }
            }
        }
        db.restore_loaded_embeddings_batch(&declared)?;
        db.restore_retained_embeddings(&retained)
    })?;
    db.restore_loaded_auto_id_hwms(&payload.auto_id_hwms)?;
    if !payload.counters.is_empty() {
        db.transact_scoped(TransactOptions::default(), || {
            for (name, &val) in &payload.counters {
                db.set_counter(name, val)?;
            }
            Ok(())
        })?;
    }

    // The maintenance import has no per-entity feed rows. Publish its history boundary
    // atomically with all caught-up cursors, even when the dump contains no cursors.
    db.rebuild(None)?;
    db.transact_scoped(TransactOptions::default(), || {
        db.record_loaded_feed_boundary()?;
        for c in payload.cursors.iter().filter(|c| c.caught_up) {
            let spec = CursorAdvanceSpec {
                position: CursorPositionTarget::ThisCommit,
                pass: CursorPassTarget::None,
                version: c.version,
            };
            db.advance_cursor(&c.name, None, &spec)?;
        }
        Ok(())
    })?;
    db.flush()?;
    db.close()?;

    crate::fs_publish::atomic_publish_dir_new(staging.path(), target_dir)?;
    let _ = staging.keep();
    run.finish();

    Ok(DumpReport {
        entities: payload.entities.count,
        relations: payload.relations.count,
        embeddings: payload.embeddings.count,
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
        // mutant-skip: replace \| with \^ in decode_hex
        // `hi << 4` occupies high nibble `0xF0` and `lo <= 15` occupies low nibble `0x0F`; disjoint bitfields make `|` and `^` identical.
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
    let Ok(payload) = parse_dump(data) else {
        return false;
    };
    if check_dump_version(payload.format_version).is_err() {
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
    fn a_dump_of_another_version_is_refused_for_its_version_whatever_its_shape() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("dump.json");
        let refusal = |json: &str| {
            fs::write(&file, json).unwrap();
            let err = load(&file, dir.path().join("loaded")).unwrap_err();
            assert_eq!(err.code, ErrorCode::InvalidArgument);
            err.message
        };
        let unsupported = format!("unsupported dump format version 99 (expected {DUMP_FORMAT_VERSION})");
        assert_eq!(refusal(r#"{"formatVersion":99,"entities":{"Doc":[]}}"#), unsupported);
        assert_eq!(refusal(r#"{"entities":{"Doc":[]},"formatVersion":99}"#), unsupported);
        let too_deep = "[".repeat(2 * MAX_DUMP_DEPTH) + &"]".repeat(2 * MAX_DUMP_DEPTH);
        assert_eq!(refusal(&format!(r#"{{"entities":{too_deep},"formatVersion":99}}"#)), unsupported);

        let current = refusal(&format!(r#"{{"formatVersion":{DUMP_FORMAT_VERSION},"entities":{{"Doc":[]}}}}"#));
        assert!(current.contains("expected an array of dump records"), "{current}");
        assert!(refusal(r#"{"entities":[]}"#).contains("invalid dump file"));
        assert!(refusal(r#"{"formatVersion":99,"#).contains("invalid dump file"));
    }

    /// Every record of a dump, with every key it can have.
    fn full_dump(dir: &Path) -> serde_json::Value {
        let db = Database::open(dir.join("src"), OpenOptions::default()).unwrap();
        let schema = |indexes: serde_json::Value| -> Schema {
            serde_json::from_value(serde_json::json!({
                "types": {
                    "Doc": {
                        "fields": { "title": { "type": "string" }, "note": { "type": "string", "optional": true } },
                        "indexes": indexes,
                        "additionalFields": true,
                        "shortCode": "DOC"
                    },
                    "Old": { "fields": { "x": { "type": "string", "optional": true } } }
                },
                "relations": { "cites": { "weighted": true } }
            }))
            .unwrap()
        };
        let vector = |name: &str| (name.to_owned(), serde_json::json!({"kind":"vector","fields":["title"],"dims":2}));
        db.set_schema(&schema([vector("kept"), vector("emb")].into_iter().collect())).unwrap();
        let text = |s: &str| CanonicalValue::String(s.into());
        let create = |id: Option<&str>| WireOp::Create {
            type_name: "Doc".into(),
            external_id: id.map(str::to_owned),
            fields: vec![("title".into(), text("a")), ("more".into(), text("undeclared"))],
        };
        let target = |id: &str| EntityTarget::ExternalId(id.into());
        let link = WireOp::Link {
            source: target("d"),
            rel_kind: "cites".into(),
            target: target("e"),
            weight: Some(2.0f64.to_bits()),
            info: Some(CanonicalValue::Object(vec![("page".into(), CanonicalValue::Int(3))])),
        };
        db.execute_batch(&[create(Some("d")), create(Some("e")), create(None), link]).unwrap();
        db.execute_batch(&[WireOp::Trash { target: target("e") }]).unwrap();
        for index in ["kept", "emb"] {
            db.set_embeddings(index, "d", &[vec![1.0, 0.0]]).unwrap();
        }
        db.set_schema(&schema([vector("emb")].into_iter().collect())).unwrap();
        db.set_counter("jobs", 4).unwrap();
        db.transact_scoped(TransactOptions::default(), || {
            let spec = CursorAdvanceSpec {
                position: CursorPositionTarget::ThisCommit,
                pass: CursorPassTarget::None,
                version: 1,
            };
            db.advance_cursor("seen", None, &spec)
        })
        .unwrap();
        let file = dir.join("dump.json");
        dump(&db, &file).unwrap();
        serde_json::from_slice(&fs::read(file).unwrap()).unwrap()
    }

    #[test]
    fn a_damaged_key_of_a_dump_is_an_error_and_not_a_value_less() {
        use serde_json::Value;
        // Each key that elmdb chose, as the path to it. The keys of these objects are names of the database instead.
        fn paths(value: &Value, at: &str, out: &mut Vec<String>) {
            let named = ["/fields", "/extra", "/counters", "/autoIdHwms", "/types", "/relations", "/indexes"];
            match value {
                Value::Object(entries) => {
                    for (key, inner) in entries {
                        let path = format!("{at}/{key}");
                        if !(named.iter().any(|name| at.ends_with(name))) {
                            out.push(path.clone());
                        }
                        paths(inner, &path, out);
                    }
                }
                Value::Array(items) => {
                    (0..).zip(items).for_each(|(i, item): (usize, _)| paths(item, &format!("{at}/{i}"), out))
                }
                _ => {}
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let whole = full_dump(dir.path());
        let mut found = Vec::new();
        paths(&whole, "", &mut found);
        let seen = |key: &str| found.iter().any(|path| path.ends_with(key));
        for key in
            ["/extra", "/info", "/createdAtMs", "/trashedAtMs", "/retained", "/caughtUp", "/counters", "/autoIdHwms"]
        {
            assert!(seen(key), "no {key} in {whole:#}");
        }

        assert!(parse_dump(whole.to_string().as_bytes()).is_ok());
        for path in found {
            let mut damaged = whole.clone();
            let (parent, key) = path.rsplit_once('/').unwrap();
            let entries = damaged.pointer_mut(parent).unwrap().as_object_mut().unwrap();
            let value = entries.shift_remove(key).unwrap();
            entries.insert(format!("{}~", &key[..key.len() - 1]), value);
            assert!(parse_dump(damaged.to_string().as_bytes()).is_err(), "{path}");
        }
    }

    #[test]
    fn load_refuses_an_undeclared_value_that_has_the_name_of_a_field() {
        let dir = tempfile::tempdir().unwrap();
        let mut payload = full_dump(dir.path());
        let file = dir.path().join("dump.json");
        let mut load_with = |name: &str, target: &str| {
            let extra = payload["entities"][0]["extra"].as_object_mut().unwrap();
            extra.insert(name.into(), serde_json::json!({"t":"string","v":"b"}));
            fs::write(&file, payload.to_string()).unwrap();
            load(&file, dir.path().join(target))
        };
        load_with("free", "good").unwrap();
        let loaded = Database::open(dir.path().join("good"), OpenOptions::default()).unwrap();
        assert!(loaded.check(None).unwrap().clean);
        // One field the entity has and one that it lacks
        for field in ["title", "note"] {
            let refused = load_with(field, field).unwrap_err();
            assert_eq!(refused.code, ErrorCode::ValidationFailed);
            assert!(refused.message.contains(&format!("'{field}'")) && refused.message.contains("'d'"), "{refused:?}");
        }
    }

    #[test]
    fn load_names_the_file_that_it_cannot_open() {
        let dir = tempfile::tempdir().unwrap();
        let refused = load(dir.path().join("missing.json"), dir.path().join("loaded")).unwrap_err();
        assert_eq!(refused.code, ErrorCode::Io);
        assert!(refused.message.contains("missing.json"), "{}", refused.message);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn dump_round_trips_the_full_wire_depth() {
        let dir = tempfile::tempdir().unwrap();
        let source = Database::open(dir.path().join("src"), OpenOptions::default()).unwrap();
        let schema = serde_json::from_value(serde_json::json!({
            "types":{"Doc":{"additionalFields":true,"fields":{}}},"relations":{}
        }))
        .unwrap();
        source.set_schema(&schema).unwrap();
        let mut fields = Vec::new();
        for (id, depth) in [("original", 42), ("objects", 64), ("arrays", 64), ("mixed", 64)] {
            let mut v = CanonicalValue::Timestamp { ms: 1, ns: 7 };
            for n in 0..depth {
                v = if id == "arrays" || (id == "mixed" && n % 2 == 0) {
                    CanonicalValue::Array(vec![v])
                } else {
                    CanonicalValue::Object(vec![("x\\\"[{".into(), v)])
                };
            }
            fields.push((id.to_string(), v));
        }
        source
            .execute_batch(&[WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("doc".into()),
                fields: fields.clone(),
            }])
            .unwrap();
        let file = dir.path().join("dump.json");
        let dest = dir.path().join("dest");
        let report = dump(&source, &file).unwrap();
        assert_eq!(load(&file, &dest).unwrap().entities, report.entities);
        let db = Database::open_existing(&dest, OpenOptions::default()).unwrap();
        let row = db.get_row("doc").unwrap().unwrap();
        assert_eq!(row.fields, fields.into_iter().collect());
        let mut data = fs::read(&file).unwrap();
        assert!(fuzz_parse_dump_payload(&data));
        data.push(b'0');
        assert!(!fuzz_parse_dump_payload(&data));
    }

    #[test]
    fn staged_batches_resolve_cycles_and_never_publish_an_invalid_tail() {
        use serde_json::json;
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path().join("src"), Default::default()).unwrap();
        db.set_schema(
            &serde_json::from_value(json!({"types":{"Note":{"fields":{
            "text":{"type":"string"}, "peer":{"type":"ref","to":["Note"],"optional":true}
        }}}, "relations":{}}))
            .unwrap(),
        )
        .unwrap();
        let file = dir.path().join("dump.json");
        dump(&db, &file).unwrap();
        let mut payload: serde_json::Value = serde_json::from_reader(fs::File::open(&file).unwrap()).unwrap();
        let mut rows = Vec::new();
        for key in 1..=257 {
            let mut row = json!({"key":key, "id":format!("n{key}"), "typeName":"Note", "trashed":false,
                "fields":{"text":{"t":"string","v":"x".repeat(1024)}}});
            if key == 1 || key == 257 {
                row["fields"]["peer"] = json!({"t":"entityRef","v":format!("n{}",258-key)});
            }
            rows.push(row);
        }
        payload["nextEntityKey"] = json!(257);
        payload["entities"] = json!(rows);
        let dest = dir.path().join("dest");
        fs::write(&file, serde_json::to_vec(&payload).unwrap()).unwrap();
        // Prove these references really cross the boundary before doing
        // any database work. A per-row restore would also round-trip.
        let mut windows = Vec::new();
        stage_dump(&fs::File::open(&file).unwrap())
            .unwrap()
            .entities
            .batches(
                |row| Ok(row.key),
                |keys| {
                    windows.push((keys[0], keys.len()));
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(windows, [(1, 256), (257, 1)]);
        assert_eq!(load(&file, &dest).unwrap().entities, 257);
        let restored = Database::open_existing(&dest, Default::default()).unwrap();
        let second = dir.path().join("again.json");
        dump(&restored, &second).unwrap();
        let round_trip = parse_dump(&fs::read(second).unwrap()).unwrap();
        for key in [1u64, 257] {
            let peer = format!("n{}", 258 - key);
            let row = restored.get_row(&format!("n{key}")).unwrap().unwrap();
            assert_eq!(row.fields["peer"], CanonicalValue::String(peer.clone()));
            let raw = round_trip.entities.iter().find(|r| r.key == key).unwrap();
            assert!(matches!(&raw.fields["peer"], DumpValue::EntityRef(id) if id == &peer));
        }
        let broken = dir.path().join("broken");
        payload["entities"][256]["fields"].as_object_mut().unwrap().remove("text");
        fs::write(&file, serde_json::to_vec(&payload).unwrap()).unwrap();
        assert_eq!(load(&file, &broken).unwrap_err().code, ErrorCode::ValidationFailed);
        assert!(!broken.exists());
    }

    #[test]
    fn dump_container_budget_counts_json_structure_only() {
        let limit = 198;
        for open in ['[', '{'] {
            check_dump_depth(open.to_string().repeat(limit).as_bytes()).unwrap();
            assert!(check_dump_depth(open.to_string().repeat(limit + 1).as_bytes()).is_err());
        }
        for pair in ["[]", "{}"] {
            check_dump_depth(pair.repeat(limit + 1).as_bytes()).unwrap();
        }
        // Ignore delimiters inside an escaped string, then resume counting
        // at the next value in the same array.
        let quoted = serde_json::to_string(&"a\\\"[{".repeat(limit)).unwrap();
        let siblings = |n| format!("[{quoted},{}0{}]", "[".repeat(n), "]".repeat(n));
        check_dump_depth(siblings(limit - 1).as_bytes()).unwrap();
        assert!(check_dump_depth(siblings(limit).as_bytes()).is_err());
    }

    #[test]
    fn dump_roundtrips_caught_up_cursors_omits_stale_and_enforces_active_constraints() {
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

        // Verify the dump JSON has the current format version and all 3 cursors recorded with exact caughtUp flags.
        let raw_json: serde_json::Value = serde_json::from_slice(&fs::read(&dump_file).unwrap()).unwrap();
        assert_eq!(raw_json["formatVersion"], DUMP_FORMAT_VERSION);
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

        let origin = crate::ChangedPosition::at(crate::u64_to_seq(0));
        let mut without_cursors = raw_json.clone();
        without_cursors["cursors"] = serde_json::json!([]);
        let no_pins = dir.path().join("no_pins");
        let no_pins_json = dir.path().join("no_pins.json");
        fs::write(&no_pins_json, serde_json::to_vec(&without_cursors).unwrap()).unwrap();
        load(&no_pins_json, &no_pins).unwrap();
        for read_only in [true, false] {
            for path in [&dst_dir, &no_pins] {
                let copy = Database::open(path, OpenOptions { read_only, ..Default::default() }).unwrap();
                assert!(!copy.changed_since(&["Note"], &origin, 64).unwrap().complete);
                if path == &dst_dir {
                    let page = copy.changed_since(&["Note"], &c_caught.position, 64).unwrap();
                    assert!(page.complete && page.done && page.ids.is_empty());
                }
                copy.close().unwrap();
            }
        }
        let copy = Database::open(&dst_dir, OpenOptions::default()).unwrap();
        copy.execute_batch(&[WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("later".into()),
            fields: vec![("title".into(), CanonicalValue::String("four".into()))],
        }])
        .unwrap();
        let page = copy.changed_since(&["Note"], &c_caught.position, 64).unwrap();
        assert!(page.complete && page.done);
        assert_eq!(page.ids, ["later"]);
        copy.close().unwrap();

        // Another formatVersion must fail with InvalidArgument:
        let mut other_json = raw_json.clone();
        other_json["formatVersion"] = serde_json::json!(2);
        let other_path = dir.path().join("dump_other.json");
        fs::write(&other_path, serde_json::to_vec(&other_json).unwrap()).unwrap();
        assert_eq!(load(&other_path, dir.path().join("dst_other")).unwrap_err().code, ErrorCode::InvalidArgument);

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

        // Exact ECMA Timestamp boundaries in `DumpValue::to_canonical`:
        for ok_ms in [elmdb_wire::MIN_TIMESTAMP_MS, elmdb_wire::MAX_TIMESTAMP_MS] {
            assert_eq!(
                DumpValue::Timestamp { ms: ok_ms, ns: 999_999_999 }.to_canonical().unwrap(),
                CanonicalValue::Timestamp { ms: ok_ms, ns: 999_999_999 }
            );
        }
        for bad_dv in [
            DumpValue::Timestamp { ms: elmdb_wire::MIN_TIMESTAMP_MS - 1, ns: 0 },
            DumpValue::Timestamp { ms: elmdb_wire::MAX_TIMESTAMP_MS + 1, ns: 0 },
            DumpValue::Timestamp { ms: 0, ns: 1_000_000_000 },
        ] {
            assert_eq!(bad_dv.to_canonical().unwrap_err().code, ErrorCode::ValidationFailed);
        }
    }

    #[test]
    fn hex_and_archived_field_partitions() {
        // 1. `encode_hex`, `decode_hex`, and `hex_nibble` across 0..=9, a..=f, A..=F, and invalid boundaries:
        let sample = [0x00, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0xa0, 0x5f, 0xff];
        let hex_lower = encode_hex(&sample);
        assert_eq!(hex_lower, "000123456789abcdefa05fff");
        assert_eq!(encode_hex(&[]), "");
        assert_eq!(decode_hex("").unwrap(), Vec::<u8>::new());
        assert_eq!(decode_hex(&hex_lower).unwrap(), sample);
        assert_eq!(decode_hex(&hex_lower.to_ascii_uppercase()).unwrap(), sample);
        assert_eq!(
            decode_hex("0A1B2C3D4E5F6a7b8c9d").unwrap(),
            vec![0x0a, 0x1b, 0x2c, 0x3d, 0x4e, 0x5f, 0x6a, 0x7b, 0x8c, 0x9d]
        );
        for invalid in ["a", "abc", "0/", "0:", "0@", "0G", "0`", "0g", "/0", ":0", "@0", "G0", "`0", "g0"] {
            assert_eq!(
                decode_hex(invalid).unwrap_err().code,
                ErrorCode::ValidationFailed,
                "expected ValidationFailed for {invalid:?}"
            );
        }

        let dir = tempfile::tempdir().unwrap();
        // 3. `retiredArchivedFields` (`fd.archived && fd.name.starts_with("__archived_")`) vs
        //    `archivedTypeFields` (`td.archived && fd.archived`):
        let db_dir = dir.path().join("db");
        let dump_path = dir.path().join("partition.json");
        let loaded_dir = dir.path().join("loaded");
        let req_str = || FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false };
        let opt_str = || FieldDefinition { kind: FieldSpec::String, optional: true, nullable: true };
        let opt_int = || FieldDefinition { kind: FieldSpec::Integer, optional: true, nullable: true };

        let db = Database::open(&db_dir, OpenOptions::default()).unwrap();
        // Step A: Declare `Note` (title, removed_note_field, morphed: Int) and `RetiredDoc` (kept_on_retire, dropped_before_retire).
        db.set_schema(&Schema {
            dollar_schema: None,
            types: BTreeMap::from([
                (
                    "Note".into(),
                    TypeDefinition {
                        fields: BTreeMap::from([
                            ("title".into(), req_str()),
                            ("removed_note_field".into(), opt_str()),
                            ("morphed".into(), opt_int()),
                        ]),
                        ..Default::default()
                    },
                ),
                (
                    "RetiredDoc".into(),
                    TypeDefinition {
                        fields: BTreeMap::from([
                            ("kept_on_retire".into(), req_str()),
                            ("dropped_before_retire".into(), opt_str()),
                        ]),
                        ..Default::default()
                    },
                ),
            ]),
            relations: BTreeMap::new(),
        })
        .unwrap();
        db.execute_batch(&[
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n1".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("hello".into())),
                    ("removed_note_field".into(), CanonicalValue::String("gone".into())),
                    ("morphed".into(), CanonicalValue::Int(7)),
                ],
            },
            WireOp::Create {
                type_name: "RetiredDoc".into(),
                external_id: Some("r1".into()),
                fields: vec![
                    ("kept_on_retire".into(), CanonicalValue::String("stay".into())),
                    ("dropped_before_retire".into(), CanonicalValue::String("drop_first".into())),
                ],
            },
        ])
        .unwrap();

        // Step B: Drop `removed_note_field` AND `morphed` on `Note`, and drop `dropped_before_retire` while `RetiredDoc` is still active.
        db.set_schema(&Schema {
            dollar_schema: None,
            types: BTreeMap::from([
                (
                    "Note".into(),
                    TypeDefinition { fields: BTreeMap::from([("title".into(), req_str())]), ..Default::default() },
                ),
                (
                    "RetiredDoc".into(),
                    TypeDefinition {
                        fields: BTreeMap::from([("kept_on_retire".into(), req_str())]),
                        ..Default::default()
                    },
                ),
            ]),
            relations: BTreeMap::new(),
        })
        .unwrap();

        // Step C: Re-introduce `Note.morphed` with a new kind (`String`, retiring the archived `Integer` slot as
        // `__archived_<id>_morphed`), and archive `RetiredDoc` completely (leaving `kept_on_retire` with
        // `td.archived == true, fd.archived == false` and `dropped_before_retire` with `td.archived == true, fd.archived == true`).
        db.set_schema(&Schema {
            dollar_schema: None,
            types: BTreeMap::from([(
                "Note".into(),
                TypeDefinition {
                    fields: BTreeMap::from([("title".into(), req_str()), ("morphed".into(), opt_str())]),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::new(),
        })
        .unwrap();

        dump(&db, &dump_path).unwrap();
        db.close().unwrap();

        let raw: serde_json::Value = serde_json::from_slice(&fs::read(&dump_path).unwrap()).unwrap();
        let retired = raw["retiredArchivedFields"].as_object().expect("retiredArchivedFields object");
        assert_eq!(retired.keys().collect::<Vec<_>>(), vec!["Note"]);
        let note_retired = retired["Note"].as_object().unwrap();
        assert_eq!(note_retired.len(), 1);
        assert!(note_retired.keys().all(|k| k.starts_with("__archived_") && k.ends_with("_morphed")));

        let arch_tf = raw["archivedTypeFields"].as_object().expect("archivedTypeFields object");
        assert_eq!(arch_tf.keys().collect::<Vec<_>>(), vec!["RetiredDoc"]);
        assert_eq!(arch_tf["RetiredDoc"], serde_json::json!(["dropped_before_retire"]));

        load(&dump_path, &loaded_dir).unwrap();
        let loaded = Database::open(&loaded_dir, OpenOptions::default()).unwrap();
        assert!(loaded.check(None).unwrap().clean);
        loaded.close().unwrap();
    }
}
