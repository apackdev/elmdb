//! Parse-don't-validate schema compiler and O(1) metadata evolution.
//!
//! - Assigns strictly monotonic, never-reused `TypeId`, `FieldId`, `RelKindId`, `IndexId`.
//! - Maps each live index to an unlimited per-index named tree (`idx/<id>/<tree_gen>`).
//! - Keeps removed types marked `archived: true` so uninstalled pack data remains readable/purgeable
//!   while refusing new writes with `ErrorCode::TypeArchived`.

use std::collections::{BTreeMap, BTreeSet};

use elmdb_wire::{ElmdbError, ErrorCode, Result};
use serde::{Deserialize, Serialize};

use crate::ids::{FieldId, FieldMask, IndexId, RelKindId, TypeId};

/// Maximum UTF-8 byte length of a declared entity type name.
pub const MAX_TYPE_NAME_LEN: usize = 64;
/// Maximum UTF-8 byte length of a declared field, relation, or index name.
pub const MAX_DECLARED_NAME_LEN: usize = 128;
/// Maximum UTF-8 byte length of a compiler-synthesized retired archived field name
/// (`__archived_<u16>_<u32>_<declared_name>`: `11 + 5 + 1 + 10 + 1 + 128 = 156`).
pub const MAX_SYNTHETIC_ARCHIVED_NAME_LEN: usize = 156;

fn is_valid_type_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_TYPE_NAME_LEN
        && !name.contains('-')
        && !name.contains('\0')
        && name != "__proto__"
        && !name.starts_with("__deleted:")
}

pub(crate) fn is_valid_short_code(code: &str) -> bool {
    is_valid_type_name(code)
}

fn is_valid_field_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_DECLARED_NAME_LEN
        && !name.contains('\0')
        && name != "__proto__"
        && !name.starts_with("__archived_")
}

fn is_valid_declared_name(name: &str) -> bool {
    !name.is_empty() && name.len() <= MAX_DECLARED_NAME_LEN && !name.contains('\0') && name != "__proto__"
}

/// Referential-integrity action enforced atomically via `ref_in` when a referenced entity is destroyed.
///
/// Trash does not count as deletion: a ref field may point at a trashed entity, and trashing an entity
/// never triggers this policy. A `Link` is stricter and refuses a trashed end with `ENTITY_TRASHED`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OnDeletePolicy {
    /// Default: refuse `destroy` with `ErrorCode::Referenced` while any entity references it. A trashed
    /// entity counts, because it can be restored. One of an archived type or in an archived field does
    /// not: its ref then dangles.
    #[default]
    Restrict,
    /// Atomically clear/null the referencing field on `destroy` (valid only on optional/nullable refs).
    SetNull,
    /// Atomically rewrite `EntityRef(key)` -> `DanglingRef(ext_id)` via `ref_in` before `destroy`.
    AllowDangling,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum RawFieldKind {
    String,
    Number,
    Integer,
    Int64,
    Boolean,
    Bytes,
    Timestamp,
    Enum {
        values: Vec<String>,
    },
    Ref {
        to: Vec<String>,
        #[serde(default)]
        on_delete: OnDeletePolicy,
    },
    List {
        of: Box<RawFieldKind>,
    },
    Object,
    Any,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RawField {
    #[serde(flatten)]
    pub kind: RawFieldKind,
    #[serde(default)]
    pub optional: bool,
    #[serde(default)]
    pub nullable: bool,
}

/// Maximum number of non-key fields allowed in a covering `Value` index `include` list.
/// Capping at 64 guarantees `header (<= 261 B) + 64 * 1 B <= 325 B << COVERING_INLINE_LIMIT (900 B)`.
pub const MAX_COVERING_INCLUDE_FIELDS: usize = 64;
/// Maximum UTF-8 byte length allowed for a covering `Value` index `preview_field` prefix.
pub const MAX_COVERING_PREVIEW_BYTES: u16 = 512;
const MAX_VECTOR_DIMS: u32 = 16_384;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum RawIndexKind {
    Value {
        fields: Vec<String>,
        #[serde(default)]
        unique: bool,
        #[serde(default = "default_true")]
        store_ext_id: bool,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        include: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        preview_field: Option<(String, u16)>,
    },
    Order {
        field: String,
        locale: String,
        #[serde(default = "default_true")]
        store_ext_id: bool,
    },
    Text {
        fields: Vec<(String, u16)>,
    },
    Trigram {
        fields: Vec<String>,
    },
    Vector {
        fields: Vec<String>,
        dims: u32,
        #[serde(default = "default_vec_quant")]
        quantization: String,
    },
    Rank {
        relations: Vec<String>,
        #[serde(default)]
        weighted: bool,
    },
}

fn default_vec_quant() -> String {
    "sq8".to_owned()
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RawIndex {
    #[serde(flatten)]
    pub kind: RawIndexKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RawType {
    #[serde(default)]
    pub fields: BTreeMap<String, RawField>,
    #[serde(default)]
    pub indexes: BTreeMap<String, RawIndex>,
    #[serde(default)]
    pub additional_fields: bool,
    #[serde(default)]
    pub short_code: Option<String>,
    #[serde(default)]
    pub change_order: bool,
    #[serde(default)]
    pub declared_by: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Cardinality {
    OneToOne,
    OneToMany,
    ManyToOne,
    #[default]
    ManyToMany,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RawEndpoint {
    pub source: String,
    pub target: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RawRelation {
    #[serde(default)]
    pub cardinality: Cardinality,
    #[serde(default)]
    pub acyclic: bool,
    #[serde(default)]
    pub weighted: bool,
    #[serde(default)]
    pub endpoints: Vec<RawEndpoint>,
    #[serde(default)]
    pub declared_by: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RawSchema {
    #[serde(default)]
    pub types: BTreeMap<String, RawType>,
    #[serde(default)]
    pub relations: BTreeMap<String, RawRelation>,
}

impl RawSchema {
    /// Names each relation of a rank index once, as a compiled schema does, so that the two compare equal.
    pub(crate) fn drop_repeated_relations(&mut self) {
        for index in self.types.values_mut().flat_map(|ty| ty.indexes.values_mut()) {
            if let RawIndexKind::Rank { relations, .. } = &mut index.kind {
                let mut seen = BTreeSet::new();
                relations.retain(|name| seen.insert(name.clone()));
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Compiled, invariant-bearing schema (integer catalog IDs, persisted in `meta`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum FieldKind {
    String,
    Number,
    Integer,
    Int64,
    Boolean,
    Bytes,
    Timestamp,
    Enum(Vec<String>),
    Ref { to: Vec<TypeId>, on_delete: OnDeletePolicy },
    List(Box<FieldKind>),
    Object,
    Any,
}

/// Compile-time capability table for a `FieldKind`, shared across schema compilation,
/// index projections, and the query optimizer/executor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FieldCapabilities {
    /// Whether non-null values of this field inhabit a single domain-comparable scalar rank
    /// (`Bool`, `Numeric`, `Timestamp`, `Ref`, `String`) supporting `FilterExpr::Range` bounds
    /// (`false` on `Bytes`, `List`, `Object`, and heterogeneous `Any`, though all `FieldKind`s
    /// encode into total-ordered `TAG_MAIN` keys for `Eq`, `In`, `IsNull`, and `OrderSlice`).
    pub ordered_value_key: bool,
    /// Whether this field can be used in an ICU `Order` index.
    pub order_index: bool,
    /// Whether this field can be indexed by a BM25F `Text` index.
    pub text_index: bool,
    /// Whether this field can be indexed by a `Trigram` substring/regex index.
    pub trigram_index: bool,
}

impl FieldKind {
    /// Authoritative capability lookup for every `FieldKind` variant.
    pub fn capabilities(&self) -> FieldCapabilities {
        match self {
            Self::String => {
                FieldCapabilities { ordered_value_key: true, order_index: true, text_index: true, trigram_index: true }
            }
            Self::Enum(_) => {
                FieldCapabilities { ordered_value_key: true, order_index: false, text_index: true, trigram_index: true }
            }
            Self::Number | Self::Integer | Self::Int64 | Self::Boolean | Self::Timestamp | Self::Ref { .. } => {
                FieldCapabilities {
                    ordered_value_key: true,
                    order_index: false,
                    text_index: false,
                    trigram_index: false,
                }
            }
            Self::List(inner) => {
                // `text` and `trigram` extractors descend exactly one list level (`List<String|Enum|Any>`).
                let one_level_text = matches!(inner.as_ref(), Self::String | Self::Enum(_) | Self::Any);
                FieldCapabilities {
                    ordered_value_key: false,
                    order_index: false,
                    text_index: one_level_text,
                    trigram_index: one_level_text,
                }
            }
            Self::Bytes | Self::Object => FieldCapabilities {
                ordered_value_key: false,
                order_index: false,
                text_index: false,
                trigram_index: false,
            },
            Self::Any => FieldCapabilities {
                ordered_value_key: false,
                order_index: false,
                text_index: true,
                trigram_index: true,
            },
        }
    }

    pub fn contains_ref(&self) -> bool {
        match self {
            Self::Ref { .. } => true,
            Self::List(inner) => inner.contains_ref(),
            _ => false,
        }
    }

    pub fn ref_policy(&self) -> Option<(&[TypeId], OnDeletePolicy)> {
        match self {
            Self::Ref { to, on_delete } => Some((to.as_slice(), *on_delete)),
            Self::List(inner) => inner.ref_policy(),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldDef {
    pub id: FieldId,
    pub name: String,
    pub kind: FieldKind,
    pub optional: bool,
    pub nullable: bool,
    pub archived: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum IndexKind {
    Value {
        fields: Vec<FieldId>,
        unique: bool,
        store_ext_id: bool,
        #[serde(default)]
        include: Vec<FieldId>,
        #[serde(default)]
        preview_field: Option<(FieldId, u16)>,
    },
    Order {
        field: FieldId,
        locale: String,
        store_ext_id: bool,
    },
    Text {
        fields: Vec<(FieldId, u16)>,
    },
    Trigram {
        fields: Vec<FieldId>,
    },
    Vector {
        fields: Vec<FieldId>,
        dims: u32,
        quantization: String,
    },
    Rank {
        relations: Vec<RelKindId>,
        weighted: bool,
    },
}

impl IndexKind {
    /// Embedding length of a vector index, `None` for every other kind.
    pub fn vector_dims(&self) -> Option<u32> {
        match self {
            Self::Vector { dims, .. } => Some(*dims),
            _ => None,
        }
    }
}

/// Formats the canonical named tree path for logical index `id` at generation `tree_gen`.
pub fn index_tree_name(id: IndexId, tree_gen: u64) -> String {
    format!("idx/{}/{tree_gen}", id.0)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexDef {
    pub id: IndexId,
    pub name: String,
    pub type_id: TypeId,
    /// Monotonic per-index physical tree generation (`idx/<id>/<tree_gen>`).
    pub tree_gen: u64,
    pub kind: IndexKind,
}

impl IndexDef {
    pub fn tree_name(&self) -> String {
        index_tree_name(self.id, self.tree_gen)
    }

    /// Whether embeddings stored for this index can serve a vector index declared as
    /// `(type_id, name, kind)`. The source fields and the quantization only shape the
    /// derived graph, so neither of them matters here.
    fn holds_vectors_for(&self, type_id: TypeId, name: &str, kind: &IndexKind) -> bool {
        self.type_id == type_id
            && self.name == name
            && kind.vector_dims().is_some()
            && self.kind.vector_dims() == kind.vector_dims()
    }

    pub fn field_mask(&self) -> FieldMask {
        let mut mask = FieldMask::empty();
        match &self.kind {
            IndexKind::Value { fields, include, .. } => {
                for &f in fields {
                    mask.insert(f);
                }
                for &f in include {
                    mask.insert(f);
                }
            }
            IndexKind::Trigram { fields } | IndexKind::Vector { fields, .. } => {
                for &f in fields {
                    mask.insert(f);
                }
            }
            IndexKind::Order { field, .. } => mask.insert(*field),
            IndexKind::Text { fields } => {
                for &(f, _) in fields {
                    mask.insert(f);
                }
            }
            IndexKind::Rank { .. } => {}
        }
        mask
    }
}

/// Lazily-computed O(1) field lookup and 3-tier precedence tables for a [`TypeDef`].
///
/// Shares the compiled `Arc<TypeFieldLookup>` on `Clone` (zero heap allocation / zero map rebuilds
/// on immutable clones), is automatically invalidated by [`TypeDef::fields_mut`] whenever fields are
/// mutated, is skipped by serde (rebuilt lazily after deserialization), and does not affect
/// `PartialEq`/`Eq` comparisons.
#[derive(Default)]
struct TypeFieldCache(std::sync::OnceLock<std::sync::Arc<TypeFieldLookup>>);

impl std::fmt::Debug for TypeFieldCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TypeFieldCache(..)")
    }
}

impl Clone for TypeFieldCache {
    fn clone(&self) -> Self {
        match self.0.get() {
            Some(arc) => Self(std::sync::OnceLock::from(std::sync::Arc::clone(arc))),
            None => Self(std::sync::OnceLock::new()),
        }
    }
}

impl PartialEq for TypeFieldCache {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for TypeFieldCache {}

#[derive(Debug)]
pub(crate) struct TypeFieldLookup {
    /// Active field name -> first index into `TypeDef::fields`.
    pub(crate) active_by_name: rustc_hash::FxHashMap<String, usize>,
    /// Dense `FieldId(u16)` -> `idx + 1` into `TypeDef::fields` (`O(1)` array lookup, 0 hashing).
    pub(crate) by_id: Vec<Option<std::num::NonZeroU32>>,
    /// Dense `FieldId(u16)` -> `group_id + 1` for archived fields whose name is NOT owned by an
    /// active declared field (enables true `O(present_fields)` 3-tier resolution).
    pub(crate) archived_group_by_id: Vec<Option<std::num::NonZeroU32>>,
    /// Archived field name (excluding names owned by an active field) -> indices into
    /// `TypeDef::fields` sorted strictly descending by `FieldId` (highest `FieldId` first).
    pub(crate) archived_by_name: rustc_hash::FxHashMap<String, Vec<usize>>,
}

impl TypeFieldLookup {
    fn build(fields: &[FieldDef]) -> Self {
        let mut active_by_name = rustc_hash::FxHashMap::default();
        let max_fid = fields.iter().map(|f| usize::from(f.id.0)).max().unwrap_or(0);
        let table_len = if fields.is_empty() { 0 } else { max_fid + 1 };
        let mut by_id: Vec<Option<std::num::NonZeroU32>> = vec![None; table_len];
        for (idx, fdef) in fields.iter().enumerate() {
            let slot = usize::from(fdef.id.0);
            // First-wins parity with `.iter().find(...)`.
            if by_id[slot].is_none() {
                by_id[slot] = std::num::NonZeroU32::new((idx as u32) + 1);
            }
            if !fdef.archived {
                active_by_name.entry(fdef.name.clone()).or_insert(idx);
            }
        }
        let mut archived_by_name: rustc_hash::FxHashMap<String, Vec<usize>> = rustc_hash::FxHashMap::default();
        let mut group_id_by_name: rustc_hash::FxHashMap<&str, std::num::NonZeroU32> = rustc_hash::FxHashMap::default();
        let mut archived_group_by_id: Vec<Option<std::num::NonZeroU32>> = vec![None; table_len];
        let mut next_group = 1u32;
        for (idx, fdef) in fields.iter().enumerate() {
            if fdef.archived && !active_by_name.contains_key(&fdef.name) {
                let gid = *group_id_by_name.entry(fdef.name.as_str()).or_insert_with(|| {
                    let g = std::num::NonZeroU32::new(next_group).expect("non-zero group id");
                    next_group += 1;
                    g
                });
                let slot = usize::from(fdef.id.0);
                if by_id[slot] == std::num::NonZeroU32::new((idx as u32) + 1) {
                    archived_group_by_id[slot] = Some(gid);
                }
                archived_by_name.entry(fdef.name.clone()).or_default().push(idx);
            }
        }
        for idxs in archived_by_name.values_mut() {
            idxs.sort_unstable_by_key(|&i| std::cmp::Reverse(fields[i].id));
        }
        Self { active_by_name, by_id, archived_group_by_id, archived_by_name }
    }

    #[inline]
    pub(crate) fn index_by_id(&self, id: FieldId) -> Option<usize> {
        self.by_id.get(usize::from(id.0)).copied().flatten().map(|nz| (nz.get() - 1) as usize)
    }

    #[inline]
    pub(crate) fn archived_group_of(&self, id: FieldId) -> Option<u32> {
        self.archived_group_by_id.get(usize::from(id.0)).copied().flatten().map(|nz| nz.get() - 1)
    }

    #[inline]
    pub(crate) fn archived_group_count(&self) -> usize {
        self.archived_by_name.len()
    }
}

fn yes() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TypeDef {
    pub id: TypeId,
    pub name: String,
    pub archived: bool,
    pub additional_fields: bool,
    /// Whether `additional_fields` was ever on, so that stored entities may hold undeclared values.
    #[serde(default = "yes")]
    pub may_hold_extras: bool,
    pub short_code: Option<String>,
    pub change_order: bool,
    pub declared_by: Option<String>,
    pub next_field_id: u16,
    fields: Vec<FieldDef>,
    #[serde(skip, default)]
    field_cache: TypeFieldCache,
}

impl TypeDef {
    /// Constructs a `TypeDef` with the given metadata and fields (for programmatic construction and tests).
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: TypeId,
        name: String,
        archived: bool,
        additional_fields: bool,
        short_code: Option<String>,
        change_order: bool,
        declared_by: Option<String>,
        next_field_id: u16,
        fields: Vec<FieldDef>,
    ) -> Self {
        Self {
            id,
            name,
            archived,
            additional_fields,
            may_hold_extras: additional_fields,
            short_code,
            change_order,
            declared_by,
            next_field_id,
            fields,
            field_cache: TypeFieldCache::default(),
        }
    }

    /// Immutable view of all declared (active and archived) fields on this type.
    #[inline]
    pub fn fields(&self) -> &[FieldDef] {
        &self.fields
    }

    /// Mutable access to this type's declared fields, automatically invalidating the lookup cache
    /// so stale `TypeFieldLookup` states are unrepresentable.
    #[inline]
    pub fn fields_mut(&mut self) -> &mut Vec<FieldDef> {
        self.field_cache.0.take();
        &mut self.fields
    }

    /// Forgets what an archived type declared. The type keeps its ID and never hands out a field ID
    /// twice, because relations and ref fields may still name the type.
    pub(crate) fn release_definition(&mut self) {
        self.fields_mut().clear();
        self.short_code = None;
        self.declared_by = None;
        self.change_order = false;
        self.additional_fields = false;
        self.may_hold_extras = false;
    }

    pub(crate) fn field_lookup(&self) -> &TypeFieldLookup {
        self.field_cache.0.get_or_init(|| std::sync::Arc::new(TypeFieldLookup::build(&self.fields)))
    }

    pub fn field_by_name(&self, name: &str) -> Option<&FieldDef> {
        self.field_lookup().active_by_name.get(name).and_then(|&idx| self.fields.get(idx))
    }

    pub fn field_by_id(&self, id: FieldId) -> Option<&FieldDef> {
        self.field_lookup().index_by_id(id).and_then(|idx| self.fields.get(idx))
    }

    /// The field that a row of this type shows as `name`: the declared one, or else the one that was dropped,
    /// whose values stay stored.
    pub fn shown_field(&self, name: &str) -> Option<&FieldDef> {
        let lookup = self.field_lookup();
        let dropped = || lookup.archived_by_name.get(name)?.first();
        lookup.active_by_name.get(name).or_else(dropped).and_then(|&idx| self.fields.get(idx))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelKindDef {
    pub id: RelKindId,
    pub name: String,
    pub archived: bool,
    pub cardinality: Cardinality,
    pub acyclic: bool,
    pub weighted: bool,
    pub endpoints: Vec<(TypeId, TypeId)>,
    pub declared_by: Option<String>,
}

/// Index trees added or retired during a schema transition so the commit pipeline can drop
/// retired trees and schedule builds for new indexes.
///
/// A vector index whose graph must be rebuilt over the embeddings it already has keeps its
/// `IndexId`, so the same ID is then listed as both removed and added.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SchemaDiff {
    pub added_indexes: Vec<IndexId>,
    pub removed_indexes: Vec<IndexId>,
    pub retired_trees: Vec<String>,
}

/// A value derived from a [`CompiledSchema`], filled on first use.
struct CompiledSchemaCache<T>(std::sync::OnceLock<T>);

impl<T> Default for CompiledSchemaCache<T> {
    fn default() -> Self {
        Self(std::sync::OnceLock::new())
    }
}

impl<T> std::fmt::Debug for CompiledSchemaCache<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CompiledSchemaCache(..)")
    }
}

impl<T> Clone for CompiledSchemaCache<T> {
    fn clone(&self) -> Self {
        // Fresh empty cache on clone so mutating `pub` fields on a cloned schema can never serve stale values.
        // mutant-skip: replace <impl Clone for CompiledSchemaCache<T>>::clone -> Self with Default::default\(\)
        // The replacement is what the code does already.
        Self::default()
    }
}

impl<T> PartialEq for CompiledSchemaCache<T> {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl<T> Eq for CompiledSchemaCache<T> {}

#[derive(Debug)]
struct CompiledSchemaLookup {
    // Unscoped queries bind names above the physical slot range. These IDs
    // only exist in query plans, never in a stored row or index definition.
    max_slot: u16,
    aliases: rustc_hash::FxHashMap<String, FieldId>,
    alias_names: Vec<String>,
    active_types_by_name: rustc_hash::FxHashMap<String, usize>,
    any_types_by_name: rustc_hash::FxHashMap<String, usize>,
    types_by_id: Vec<Option<std::num::NonZeroU32>>,
    active_rels_by_name: rustc_hash::FxHashMap<String, usize>,
    any_rels_by_name_last: rustc_hash::FxHashMap<String, usize>,
    rels_by_id: Vec<Option<std::num::NonZeroU32>>,
    indexes_by_id: rustc_hash::FxHashMap<IndexId, usize>,
    indexes_by_type: rustc_hash::FxHashMap<TypeId, Vec<usize>>,
}

impl CompiledSchemaLookup {
    fn build(types: &[TypeDef], relations: &[RelKindDef], indexes: &[IndexDef]) -> Self {
        let mut active_types_by_name = rustc_hash::FxHashMap::default();
        let mut any_types_by_name = rustc_hash::FxHashMap::default();
        let max_tid = types.iter().map(|t| usize::from(t.id.0)).max().unwrap_or(0);
        let mut types_by_id = vec![None; if types.is_empty() { 0 } else { max_tid + 1 }];
        for (i, td) in types.iter().enumerate() {
            let slot = usize::from(td.id.0);
            if types_by_id[slot].is_none() {
                types_by_id[slot] = std::num::NonZeroU32::new((i as u32) + 1);
            }
            any_types_by_name.entry(td.name.clone()).or_insert(i);
            if !td.archived {
                active_types_by_name.entry(td.name.clone()).or_insert(i);
            }
        }

        let mut active_rels_by_name = rustc_hash::FxHashMap::default();
        let mut any_rels_by_name_last = rustc_hash::FxHashMap::default();
        let max_rid = relations.iter().map(|r| usize::from(r.id.0)).max().unwrap_or(0);
        let mut rels_by_id = vec![None; if relations.is_empty() { 0 } else { max_rid + 1 }];
        for (i, rd) in relations.iter().enumerate() {
            let slot = usize::from(rd.id.0);
            if rels_by_id[slot].is_none() {
                rels_by_id[slot] = std::num::NonZeroU32::new((i as u32) + 1);
            }
            // Last-wins parity with `.iter().rev().find(...)`.
            any_rels_by_name_last.insert(rd.name.clone(), i);
            if !rd.archived {
                active_rels_by_name.entry(rd.name.clone()).or_insert(i);
            }
        }

        let mut indexes_by_id = rustc_hash::FxHashMap::default();
        let mut indexes_by_type: rustc_hash::FxHashMap<TypeId, Vec<usize>> = rustc_hash::FxHashMap::default();
        for (i, idx) in indexes.iter().enumerate() {
            indexes_by_id.entry(idx.id).or_insert(i);
            indexes_by_type.entry(idx.type_id).or_default().push(i);
        }

        let max_slot = types.iter().flat_map(TypeDef::fields).map(|f| f.id.0).max().unwrap_or(0);
        let mut aliases = rustc_hash::FxHashMap::default();
        let mut alias_names = Vec::new();
        if types.len() > 1 {
            for f in types.iter().flat_map(TypeDef::fields).filter(|f| !f.archived) {
                if !aliases.contains_key(&f.name)
                    && alias_names.len() < usize::from((u16::MAX - 1).saturating_sub(max_slot))
                {
                    let id = FieldId(u16::MAX - 1 - alias_names.len() as u16);
                    alias_names.push(f.name.clone());
                    aliases.insert(f.name.clone(), id);
                }
            }
        }
        Self {
            max_slot,
            aliases,
            alias_names,
            active_types_by_name,
            any_types_by_name,
            types_by_id,
            active_rels_by_name,
            any_rels_by_name_last,
            rels_by_id,
            indexes_by_id,
            indexes_by_type,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompiledSchema {
    /// Generation of the dataset in the snapshot. Never import this from serialized schema.
    #[serde(skip)]
    pub replacement_epoch: u64,
    /// Logical pagination generation. Backups retain it across a physical fence reset.
    #[serde(skip)]
    pub cursor_epoch: u64,
    /// Random identity of the initialized database. A backup shares its history.
    #[serde(skip)]
    pub dataset_id: [u8; 16],
    /// Local hook continuity is independent of portable schema metadata.
    #[serde(skip)]
    pub(crate) hook_catalog: Option<std::sync::Arc<elmdb_storage::hook_catalog::HookCatalog>>,
    pub epoch: u64,
    pub next_type_id: u16,
    pub next_rel_kind_id: u16,
    pub next_index_id: u32,
    pub types: Vec<TypeDef>,
    pub relations: Vec<RelKindDef>,
    pub indexes: Vec<IndexDef>,
    /// Vector indexes that are no longer declared but whose embeddings are still stored.
    ///
    /// Embeddings are caller data that elmdb cannot recompute. When an index is dropped, changes
    /// its dimensions, or loses its type, its definition moves here and its graph is deleted. A
    /// later index with the same type, name and dimensions takes the ID and the embeddings back.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub retained_vectors: Vec<IndexDef>,
    #[serde(skip)]
    lookup: CompiledSchemaCache<std::sync::Arc<CompiledSchemaLookup>>,
    /// Digest of the logical definitions, see [`CompiledSchema::logical_digest`]. It must depend only
    /// on what cannot change in place: index maintenance edits `epoch` and an index's `tree_gen` on a
    /// live schema, so neither may be hashed.
    #[serde(skip)]
    digest: CompiledSchemaCache<[u8; 32]>,
}

impl CompiledSchema {
    pub fn empty() -> Self {
        Self::from_parts(0, 1, 1, 1, Vec::new(), Vec::new(), Vec::new())
    }

    pub fn from_parts(
        epoch: u64,
        next_type_id: u16,
        next_rel_kind_id: u16,
        next_index_id: u32,
        types: Vec<TypeDef>,
        relations: Vec<RelKindDef>,
        indexes: Vec<IndexDef>,
    ) -> Self {
        Self {
            epoch,
            next_type_id,
            next_rel_kind_id,
            next_index_id,
            types,
            relations,
            indexes,
            retained_vectors: Vec::new(),
            replacement_epoch: 0,
            cursor_epoch: 0,
            dataset_id: [0; 16],
            hook_catalog: None,
            lookup: CompiledSchemaCache::default(),
            digest: CompiledSchemaCache::default(),
        }
    }

    pub fn invalidate_lookup(&mut self) {
        self.lookup = CompiledSchemaCache::default();
        self.digest = CompiledSchemaCache::default();
    }

    /// Digest of the logical definitions. The first call runs `compute`; later calls return its value.
    /// `compute` must leave out `epoch` and every `tree_gen`, which change without a new schema.
    pub fn logical_digest(&self, compute: impl FnOnce(&Self) -> [u8; 32]) -> &[u8; 32] {
        self.digest.0.get_or_init(|| compute(self))
    }

    #[inline]
    pub fn query_field(&self, name: &str) -> Option<FieldId> {
        self.lookup().aliases.get(name).copied()
    }

    pub fn is_query_binding(&self, field: FieldId) -> bool {
        field.0 > self.lookup().max_slot
    }

    /// The field of type `ty` that a query reads for `binding`. A row can match only by a value that it also shows.
    pub fn physical_field(&self, ty: TypeId, binding: FieldId) -> Option<FieldId> {
        if !self.is_query_binding(binding) {
            return Some(binding);
        }
        let idx = usize::from((u16::MAX - 1).checked_sub(binding.0)?);
        let name = self.lookup().alias_names.get(idx)?;
        self.type_by_id(ty)?.shown_field(name).map(|f| f.id)
    }

    pub fn projects_field(&self, ty: TypeId, mask: &FieldMask, slot: FieldId) -> bool {
        mask.contains(slot)
            // mutant-skip: replace > with >= in CompiledSchema::projects_field
            // A schema of one type has no shared bindings, so `query_field` finds none and the answer stays false. The count
            // only saves the lookups.
            || (self.types.len() > 1
                && self
                    .type_by_id(ty)
                    .and_then(|t| t.field_by_id(slot).filter(|f| t.shown_field(&f.name).is_some_and(|s| s.id == slot)))
                    .and_then(|f| self.query_field(&f.name))
                    .is_some_and(|id| mask.contains(id)))
    }

    fn lookup(&self) -> &CompiledSchemaLookup {
        self.lookup.0.get_or_init(|| {
            std::sync::Arc::new(CompiledSchemaLookup::build(&self.types, &self.relations, &self.indexes))
        })
    }

    pub fn type_by_name(&self, name: &str) -> Option<&TypeDef> {
        self.lookup().active_types_by_name.get(name).and_then(|&i| self.types.get(i))
    }

    pub fn type_by_name_any(&self, name: &str) -> Option<&TypeDef> {
        self.lookup().any_types_by_name.get(name).and_then(|&i| self.types.get(i))
    }

    pub fn type_by_id(&self, id: TypeId) -> Option<&TypeDef> {
        self.lookup()
            .types_by_id
            .get(usize::from(id.0))
            .and_then(|slot| *slot)
            .and_then(|nz| self.types.get((nz.get() - 1) as usize))
    }

    /// Whether `name` is `<type>.<index>` of `def`. Both parts may hold dots, so `name` alone does not show where one ends.
    pub fn qualifies(&self, def: &IndexDef, name: &str) -> bool {
        self.type_by_id(def.type_id)
            .and_then(|tdef| name.strip_prefix(tdef.name.as_str())?.strip_prefix('.'))
            .is_some_and(|index| index == def.name)
    }

    pub fn relation_by_name(&self, name: &str) -> Option<&RelKindDef> {
        self.lookup().active_rels_by_name.get(name).and_then(|&i| self.relations.get(i))
    }

    pub fn relation_by_name_any(&self, name: &str) -> Option<&RelKindDef> {
        self.lookup().any_rels_by_name_last.get(name).and_then(|&i| self.relations.get(i))
    }

    pub fn relation_by_id(&self, id: RelKindId) -> Option<&RelKindDef> {
        self.lookup()
            .rels_by_id
            .get(usize::from(id.0))
            .and_then(|slot| *slot)
            .and_then(|nz| self.relations.get((nz.get() - 1) as usize))
    }

    pub fn indexes_for_type(&self, type_id: TypeId) -> impl Iterator<Item = &IndexDef> {
        let indices: &[usize] = self.lookup().indexes_by_type.get(&type_id).map_or(&[], Vec::as_slice);
        indices.iter().filter_map(|&i| self.indexes.get(i))
    }

    /// Definition that owns the embeddings stored under `id`, whether the index is declared or retained.
    pub fn vector_owner(&self, id: IndexId) -> Option<&IndexDef> {
        self.index_by_id(id)
            .filter(|def| def.kind.vector_dims().is_some())
            .or_else(|| self.retained_vectors.iter().find(|def| def.id == id))
    }

    pub fn index_by_id(&self, id: IndexId) -> Option<&IndexDef> {
        self.lookup().indexes_by_id.get(&id).and_then(|&i| self.indexes.get(i))
    }

    /// Compiles `raw` against an optional previous schema, preserving monotonic IDs,
    /// archiving removed types/fields/relations, assigning named trees for new/changed indexes,
    /// and returning every diagnostic on invalid input.
    ///
    /// The type of a declared field never changes, also not while its whole type is archived. A field
    /// that was dropped from its type gives up its name: when it returns with the same type it gets
    /// its values back, and when it returns with another type it is a new field. The old values then
    /// stay readable as `__archived_<field id>_<name>`.
    pub fn compile(raw: &RawSchema, prev: Option<&CompiledSchema>) -> Result<(CompiledSchema, SchemaDiff)> {
        let mut errors: Vec<String> = Vec::new();
        let mut next_type_id = prev.map_or(1, |p| p.next_type_id);
        let mut next_rel_kind_id = prev.map_or(1, |p| p.next_rel_kind_id);
        let mut next_index_id = prev.map_or(1, |p| p.next_index_id);

        // Pass 1: Validate type names and assign/preserve TypeIds.
        let mut type_name_to_id: BTreeMap<String, TypeId> = BTreeMap::new();
        let mut types: Vec<TypeDef> = prev
            .map(|p| {
                p.types
                    .iter()
                    .cloned()
                    .map(|mut t| {
                        t.archived = true;
                        t
                    })
                    .collect()
            })
            .unwrap_or_default();

        for (name, raw_ty) in &raw.types {
            if !is_valid_type_name(name) {
                errors.push(format!(
                    "types.{name}: invalid type name (must be 1..={MAX_TYPE_NAME_LEN} chars, no '-' or NUL, not '__proto__' or '__deleted:*')"
                ));
                continue;
            }
            if let Some(ref sc) = raw_ty.short_code
                && !is_valid_short_code(sc)
            {
                errors.push(format!(
                    "types.{name}.shortCode: invalid shortCode (must be 1..={MAX_TYPE_NAME_LEN} chars, no '-' or NUL, not '__proto__' or '__deleted:*')"
                ));
                continue;
            }
            if let Some(existing) = types.iter_mut().find(|t| t.name == *name) {
                existing.archived = false;
                existing.additional_fields = raw_ty.additional_fields;
                existing.may_hold_extras |= raw_ty.additional_fields;
                existing.short_code = raw_ty.short_code.clone();
                existing.change_order = raw_ty.change_order;
                existing.declared_by = raw_ty.declared_by.clone();
                type_name_to_id.insert(name.clone(), existing.id);
            } else {
                let id = TypeId(next_type_id);
                next_type_id = next_type_id
                    .checked_add(1)
                    .ok_or_else(|| ElmdbError::new(ErrorCode::InvalidSchema, "TypeId u16 space exhausted"))?;
                types.push(TypeDef {
                    id,
                    name: name.clone(),
                    archived: false,
                    additional_fields: raw_ty.additional_fields,
                    may_hold_extras: raw_ty.additional_fields,
                    short_code: raw_ty.short_code.clone(),
                    change_order: raw_ty.change_order,
                    declared_by: raw_ty.declared_by.clone(),
                    next_field_id: 1,
                    fields: Vec::new(),
                    field_cache: TypeFieldCache::default(),
                });
                type_name_to_id.insert(name.clone(), id);
            }
        }

        // Enforce `short_code` uniqueness across all active AND archived types so an active type
        // cannot steal an archived type's `short_code` and prevent later revival.
        {
            let mut seen_short_codes: BTreeMap<&str, &str> = BTreeMap::new();
            for td in &types {
                if let Some(ref sc) = td.short_code
                    && let Some(&first_owner) = seen_short_codes.get(sc.as_str())
                {
                    errors.push(format!(
                        "types.{}.shortCode: duplicate shortCode '{sc}' (already used by type '{first_owner}')",
                        td.name
                    ));
                } else if let Some(ref sc) = td.short_code {
                    seen_short_codes.insert(sc.as_str(), td.name.as_str());
                }
            }
        }

        let active_type_ids: BTreeSet<TypeId> = type_name_to_id.values().copied().collect();
        let returning: BTreeSet<TypeId> = prev
            .iter()
            .flat_map(|prev| &prev.types)
            .filter(|t| t.archived && active_type_ids.contains(&t.id))
            .map(|t| t.id)
            .collect();
        // (type, retired field, field that took over its name)
        let mut replaced_fields: Vec<(TypeId, FieldId, FieldId)> = Vec::new();

        // Pass 2: Compile fields per type (validating ref targets & onDelete rules).
        for (type_name, raw_ty) in &raw.types {
            let Some(&type_id) = type_name_to_id.get(type_name) else {
                continue;
            };
            let tdef = types.iter_mut().find(|t| t.id == type_id).expect("type exists");
            // Invalidate any cloned lookup cache before mutating fields in Pass 2.
            tdef.field_cache.0.take();
            let mut seen_field_ids: BTreeSet<FieldId> = BTreeSet::new();
            for (fname, rfield) in &raw_ty.fields {
                if !is_valid_field_name(fname) {
                    errors.push(format!("types.{type_name}.fields.{fname}: invalid or reserved field name"));
                    continue;
                }
                let mut kind = match compile_field_kind(
                    &rfield.kind,
                    &type_name_to_id,
                    rfield.optional || rfield.nullable,
                    &format!("types.{type_name}.fields.{fname}"),
                    &mut errors,
                ) {
                    Some(k) => k,
                    None => continue,
                };
                // Prefer matching an active field first; fall back to the most recent archived field
                // with the same name so an earlier archived entry can never shadow an active field.
                let existing_idx = tdef
                    .fields
                    .iter()
                    .position(|f| !f.archived && f.name == *fname)
                    .or_else(|| tdef.fields.iter().rposition(|f| f.name == *fname));
                if let Some(idx) = existing_idx {
                    preserve_archived_ref_targets(&tdef.fields[idx].kind, &mut kind, &active_type_ids);
                    let mut old_kind = tdef.fields[idx].kind.clone();
                    if !tdef.fields[idx].archived {
                        // The schema stopped naming these targets while their types were gone. Whether a value still
                        // needs one of them is for `validate_schema_tightening` to say, which sees the data.
                        remove_ref_targets(&mut old_kind, &returning);
                    }
                    let compatible = field_kind_compatible(&old_kind, &kind);
                    if !tdef.fields[idx].archived && !compatible {
                        errors.push(format!(
                            "types.{type_name}.fields.{fname}: incompatible field kind change on existing field"
                        ));
                        seen_field_ids.insert(tdef.fields[idx].id);
                        continue;
                    }
                    if tdef.fields[idx].archived && !compatible {
                        // Previously archived field revived with a new kind -> allocate a fresh FieldId
                        // and retire the old archived name to a guaranteed-unique synthetic name.
                        let old_id = tdef.fields[idx].id.0;
                        let mut retired = format!("__archived_{old_id}_{fname}");
                        let mut suffix = 1u32;
                        while tdef.fields.iter().any(|f| f.name == retired) || raw_ty.fields.contains_key(&retired) {
                            retired = format!("__archived_{old_id}_{suffix}_{fname}");
                            suffix = suffix.saturating_add(1);
                        }
                        tdef.fields[idx].name = retired;
                        let fid = FieldId(tdef.next_field_id);
                        replaced_fields.push((type_id, tdef.fields[idx].id, fid));
                        tdef.next_field_id = tdef
                            .next_field_id
                            .checked_add(1)
                            .ok_or_else(|| ElmdbError::new(ErrorCode::InvalidSchema, "FieldId u16 space exhausted"))?;
                        tdef.fields.push(FieldDef {
                            id: fid,
                            name: fname.clone(),
                            kind,
                            optional: rfield.optional,
                            nullable: rfield.nullable,
                            archived: false,
                        });
                        seen_field_ids.insert(fid);
                    } else {
                        let existing = &mut tdef.fields[idx];
                        existing.kind = kind;
                        existing.optional = rfield.optional;
                        existing.nullable = rfield.nullable;
                        existing.archived = false;
                        seen_field_ids.insert(existing.id);
                    }
                } else {
                    let fid = FieldId(tdef.next_field_id);
                    tdef.next_field_id = tdef
                        .next_field_id
                        .checked_add(1)
                        .ok_or_else(|| ElmdbError::new(ErrorCode::InvalidSchema, "FieldId u16 space exhausted"))?;
                    tdef.fields.push(FieldDef {
                        id: fid,
                        name: fname.clone(),
                        kind,
                        optional: rfield.optional,
                        nullable: rfield.nullable,
                        archived: false,
                    });
                    seen_field_ids.insert(fid);
                }
            }
            for f in &mut tdef.fields {
                if !seen_field_ids.contains(&f.id) {
                    f.archived = true;
                }
            }
        }

        // Pass 3: Compile relations.
        let mut rel_name_to_id: BTreeMap<String, RelKindId> = BTreeMap::new();
        let mut relations: Vec<RelKindDef> = prev
            .map(|p| {
                p.relations
                    .iter()
                    .cloned()
                    .map(|mut r| {
                        r.archived = true;
                        r
                    })
                    .collect()
            })
            .unwrap_or_default();

        for (rname, rrel) in &raw.relations {
            if !is_valid_declared_name(rname) {
                errors.push(format!("relations.{rname}: invalid relation kind name"));
                continue;
            }
            let mut endpoints = Vec::with_capacity(rrel.endpoints.len());
            for (idx, ep) in rrel.endpoints.iter().enumerate() {
                match (type_name_to_id.get(&ep.source), type_name_to_id.get(&ep.target)) {
                    (Some(&src), Some(&dst)) => endpoints.push((src, dst)),
                    _ => errors.push(format!(
                        "relations.{rname}.endpoints[{idx}]: unknown endpoint type '{}' -> '{}'",
                        ep.source, ep.target
                    )),
                }
            }
            if let Some(existing) = relations.iter_mut().find(|r| r.name == *rname) {
                if !endpoints.is_empty() {
                    for &(src_tid, dst_tid) in &existing.endpoints {
                        if (!active_type_ids.contains(&src_tid) || !active_type_ids.contains(&dst_tid))
                            && !endpoints.contains(&(src_tid, dst_tid))
                        {
                            endpoints.push((src_tid, dst_tid));
                        }
                    }
                }
                existing.archived = false;
                existing.cardinality = rrel.cardinality;
                existing.acyclic = rrel.acyclic;
                existing.weighted = rrel.weighted;
                existing.endpoints = endpoints;
                existing.declared_by = rrel.declared_by.clone();
                rel_name_to_id.insert(rname.clone(), existing.id);
            } else {
                let id = RelKindId(next_rel_kind_id);
                next_rel_kind_id = next_rel_kind_id
                    .checked_add(1)
                    .ok_or_else(|| ElmdbError::new(ErrorCode::InvalidSchema, "RelKindId u16 space exhausted"))?;
                relations.push(RelKindDef {
                    id,
                    name: rname.clone(),
                    archived: false,
                    cardinality: rrel.cardinality,
                    acyclic: rrel.acyclic,
                    weighted: rrel.weighted,
                    endpoints,
                    declared_by: rrel.declared_by.clone(),
                });
                rel_name_to_id.insert(rname.clone(), id);
            }
        }

        // Pass 4: Compile indexes.
        let mut compiled_index_specs: Vec<(TypeId, String, IndexKind)> = Vec::new();
        for (type_name, raw_ty) in &raw.types {
            let Some(&type_id) = type_name_to_id.get(type_name) else {
                continue;
            };
            let tdef = types.iter().find(|t| t.id == type_id).expect("type exists");
            for (iname, ridx) in &raw_ty.indexes {
                let path = format!("types.{type_name}.indexes.{iname}");
                if !is_valid_declared_name(iname) {
                    errors.push(format!("{path}: invalid index name"));
                    continue;
                }
                let kind = match &ridx.kind {
                    RawIndexKind::Value { fields, unique, store_ext_id, include, preview_field } => {
                        if fields.is_empty() {
                            errors.push(format!("{path}: value index requires at least one field"));
                            continue;
                        }
                        if include.len() > MAX_COVERING_INCLUDE_FIELDS {
                            errors.push(format!(
                                "{path}: covering include list length {} exceeds max {MAX_COVERING_INCLUDE_FIELDS}",
                                include.len()
                            ));
                            continue;
                        }
                        if !include.is_empty() && !*store_ext_id {
                            errors.push(format!(
                                "{path}: covering value index with include fields requires storeExtId: true"
                            ));
                            continue;
                        }
                        let mut fids = Vec::with_capacity(fields.len());
                        for f in fields {
                            match tdef.field_by_name(f) {
                                Some(fd) => {
                                    if fids.contains(&fd.id) {
                                        errors.push(format!("{path}: duplicate field '{f}' in value index"));
                                    } else {
                                        fids.push(fd.id);
                                    }
                                }
                                None => errors.push(format!("{path}: unknown field '{f}'")),
                            }
                        }
                        let mut inc_fids = Vec::with_capacity(include.len());
                        for inc_name in include {
                            match tdef.field_by_name(inc_name) {
                                Some(fd) => {
                                    if fids.contains(&fd.id) {
                                        errors.push(format!(
                                            "{path}: include field '{inc_name}' is already an index key field"
                                        ));
                                    } else if inc_fids.contains(&fd.id) {
                                        errors.push(format!("{path}: duplicate include field '{inc_name}'"));
                                    } else {
                                        inc_fids.push(fd.id);
                                    }
                                }
                                None => errors.push(format!("{path}: unknown include field '{inc_name}'")),
                            }
                        }
                        let compiled_preview = match preview_field {
                            Some((pf_name, max_bytes)) => {
                                if *max_bytes == 0 || *max_bytes > MAX_COVERING_PREVIEW_BYTES {
                                    errors.push(format!(
                                        "{path}: previewField maxBytes {max_bytes} must be in 1..={MAX_COVERING_PREVIEW_BYTES}"
                                    ));
                                    None
                                } else {
                                    match tdef.field_by_name(pf_name) {
                                        Some(fd) => {
                                            if !inc_fids.contains(&fd.id) {
                                                errors.push(format!(
                                                    "{path}: previewField '{pf_name}' must also be listed in include"
                                                ));
                                                None
                                            } else if !matches!(fd.kind, FieldKind::String | FieldKind::Any) {
                                                errors.push(format!(
                                                    "{path}: previewField '{pf_name}' must have kind String or Any (got {:?})",
                                                    fd.kind
                                                ));
                                                None
                                            } else {
                                                Some((fd.id, *max_bytes))
                                            }
                                        }
                                        None => {
                                            errors.push(format!("{path}: unknown previewField '{pf_name}'"));
                                            None
                                        }
                                    }
                                }
                            }
                            None => None,
                        };
                        IndexKind::Value {
                            fields: fids,
                            unique: *unique,
                            store_ext_id: *store_ext_id,
                            include: inc_fids,
                            preview_field: compiled_preview,
                        }
                    }
                    RawIndexKind::Order { field, locale, store_ext_id } => {
                        if locale.is_empty() || locale.len() > 64 {
                            errors.push(format!("{path}: order index requires a non-empty locale"));
                            continue;
                        }
                        match tdef.field_by_name(field) {
                            Some(fd) if fd.kind.capabilities().order_index => {
                                IndexKind::Order { field: fd.id, locale: locale.clone(), store_ext_id: *store_ext_id }
                            }
                            Some(fd) => {
                                errors.push(format!(
                                    "{path}: order index field '{field}' must have kind String (got {:?})",
                                    fd.kind
                                ));
                                continue;
                            }
                            None => {
                                errors.push(format!("{path}: unknown field '{field}'"));
                                continue;
                            }
                        }
                    }
                    RawIndexKind::Text { fields } => {
                        if fields.is_empty() {
                            errors.push(format!("{path}: text index requires at least one field"));
                            continue;
                        }
                        if fields.len() > 256 {
                            errors
                                .push(format!("{path}: text index supports at most 256 fields (got {})", fields.len()));
                            continue;
                        }
                        let mut fids = Vec::with_capacity(fields.len());
                        let mut seen = BTreeSet::new();
                        for (f, w) in fields {
                            if *w == 0 {
                                errors.push(format!("{path}: text index field '{f}' weight must be >= 1"));
                                continue;
                            }
                            match tdef.field_by_name(f) {
                                Some(fd) if fd.kind.capabilities().text_index => {
                                    if !seen.insert(fd.id) {
                                        errors.push(format!("{path}: duplicate field '{f}' in text index"));
                                    } else {
                                        fids.push((fd.id, *w));
                                    }
                                }
                                Some(fd) => errors.push(format!(
                                    "{path}: text index field '{f}' does not support text indexing (got {:?})",
                                    fd.kind
                                )),
                                None => errors.push(format!("{path}: unknown field '{f}'")),
                            }
                        }
                        IndexKind::Text { fields: fids }
                    }
                    RawIndexKind::Trigram { fields } => {
                        if fields.is_empty() {
                            errors.push(format!("{path}: trigram index requires at least one field"));
                            continue;
                        }
                        let mut fids = Vec::with_capacity(fields.len());
                        for f in fields {
                            match tdef.field_by_name(f) {
                                Some(fd) if fd.kind.capabilities().trigram_index => {
                                    if fids.contains(&fd.id) {
                                        errors.push(format!("{path}: duplicate field '{f}' in trigram index"));
                                    } else {
                                        fids.push(fd.id);
                                    }
                                }
                                Some(fd) => errors.push(format!(
                                    "{path}: trigram index field '{f}' does not support trigram indexing (got {:?})",
                                    fd.kind
                                )),
                                None => errors.push(format!("{path}: unknown field '{f}'")),
                            }
                        }
                        IndexKind::Trigram { fields: fids }
                    }
                    RawIndexKind::Vector { fields, dims, quantization } => {
                        if fields.is_empty() {
                            errors.push(format!("{path}: vector index requires at least one field"));
                            continue;
                        }
                        if *dims == 0 || *dims > MAX_VECTOR_DIMS {
                            errors.push(format!("{path}: dims must be 1..={MAX_VECTOR_DIMS}"));
                            continue;
                        }
                        if !matches!(quantization.as_str(), "sq8" | "sq4" | "f16" | "f32") {
                            errors.push(format!("{path}: quantization must be sq8, sq4, f16, or f32"));
                            continue;
                        }
                        let mut fids = Vec::with_capacity(fields.len());
                        for f in fields {
                            match tdef.field_by_name(f) {
                                Some(fd) => {
                                    if fids.contains(&fd.id) {
                                        errors.push(format!("{path}: duplicate field '{f}' in vector index"));
                                    } else {
                                        fids.push(fd.id);
                                    }
                                }
                                None => errors.push(format!("{path}: unknown field '{f}'")),
                            }
                        }
                        IndexKind::Vector { fields: fids, dims: *dims, quantization: quantization.clone() }
                    }
                    RawIndexKind::Rank { relations: rel_names, weighted } => {
                        if rel_names.is_empty() {
                            errors.push(format!("{path}: rank index requires at least one relation"));
                            continue;
                        }
                        let mut rids = Vec::with_capacity(rel_names.len());
                        let mut seen = BTreeSet::new();
                        for rn in rel_names {
                            match rel_name_to_id.get(rn) {
                                Some(&rid) => {
                                    if seen.insert(rid) {
                                        rids.push(rid);
                                    }
                                }
                                None => errors.push(format!("{path}: unknown relation '{rn}'")),
                            }
                        }
                        IndexKind::Rank { relations: rids, weighted: *weighted }
                    }
                };
                compiled_index_specs.push((type_id, iname.clone(), kind));
            }
        }

        if !errors.is_empty() {
            return Err(ElmdbError::new(ErrorCode::InvalidSchema, errors.join("; ")));
        }

        // Reconcile indexes against `prev`.
        let mut diff = SchemaDiff::default();
        let mut kept_prev_ids: BTreeSet<IndexId> = BTreeSet::new();
        let mut reused_vector_ids: BTreeSet<IndexId> = BTreeSet::new();
        let mut indexes = Vec::with_capacity(compiled_index_specs.len());

        for (type_id, name, kind) in compiled_index_specs {
            if let Some(same) = prev.and_then(|p| {
                p.indexes.iter().find(|old| old.type_id == type_id && old.name == name && old.kind == kind)
            }) {
                kept_prev_ids.insert(same.id);
                indexes.push(same.clone());
                continue;
            }
            // The stored embeddings stay valid, so keep their ID and build a new graph beside the old one.
            let vectors = prev.and_then(|p| {
                p.indexes.iter().chain(&p.retained_vectors).find(|old| old.holds_vectors_for(type_id, &name, &kind))
            });
            let (id, tree_gen) = if let Some(old) = vectors {
                reused_vector_ids.insert(old.id);
                let tree_gen = old
                    .tree_gen
                    .checked_add(1)
                    .ok_or_else(|| ElmdbError::new(ErrorCode::ResourceLimit, "index tree generation overflow"))?;
                (old.id, tree_gen)
            } else {
                let id = IndexId(next_index_id);
                next_index_id = next_index_id
                    .checked_add(1)
                    .ok_or_else(|| ElmdbError::new(ErrorCode::InvalidSchema, "IndexId u32 space exhausted"))?;
                (id, 0)
            };
            indexes.push(IndexDef { id, name, type_id, tree_gen, kind });
            diff.added_indexes.push(id);
        }

        let mut retained_vectors = Vec::new();
        if let Some(p) = prev {
            for old in &p.indexes {
                if !kept_prev_ids.contains(&old.id) {
                    diff.removed_indexes.push(old.id);
                    diff.retired_trees.push(old.tree_name());
                    if old.kind.vector_dims().is_some() {
                        retained_vectors.push(old.clone());
                    }
                }
            }
            retained_vectors.extend(p.retained_vectors.iter().cloned());
            retained_vectors.retain(|def| !reused_vector_ids.contains(&def.id));
        }
        // A write to the field that now has the name still changes what the embedding describes.
        for def in &mut retained_vectors {
            if let IndexKind::Vector { fields, .. } = &mut def.kind {
                for &(type_id, retired, replacement) in &replaced_fields {
                    if def.type_id == type_id && fields.contains(&retired) {
                        fields.push(replacement);
                    }
                }
            }
        }

        let epoch = prev.map_or(1, |p| p.epoch.saturating_add(1));

        let mut next =
            CompiledSchema::from_parts(epoch, next_type_id, next_rel_kind_id, next_index_id, types, relations, indexes);
        next.retained_vectors = retained_vectors;
        next.replacement_epoch = prev.map_or(0, |p| p.replacement_epoch);
        next.cursor_epoch = prev.map_or(0, |p| p.cursor_epoch);
        next.dataset_id = prev.map_or([0; 16], |p| p.dataset_id);
        next.hook_catalog = prev.and_then(|p| p.hook_catalog.clone());
        Ok((next, diff))
    }

    /// O(1) metadata rename of a field on an active type (0 rows rewritten, 0 indexes rebuilt).
    pub fn rename_field(&self, type_name: &str, old_field: &str, new_field: &str) -> Result<Self> {
        if !is_valid_field_name(new_field) {
            return Err(ElmdbError::new(ErrorCode::InvalidArgument, "invalid or reserved new field name"));
        }
        let mut next = self.clone();
        let ty = next
            .types
            .iter_mut()
            .find(|t| !t.archived && t.name == type_name)
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownType, format!("unknown type '{type_name}'")))?;
        if ty.fields().iter().any(|f| f.name == new_field) {
            return Err(ElmdbError::new(
                ErrorCode::InvalidSchema,
                format!("field '{new_field}' already exists (or is archived) on '{type_name}'"),
            ));
        }
        let f = ty.fields_mut().iter_mut().find(|f| !f.archived && f.name == old_field).ok_or_else(|| {
            ElmdbError::new(ErrorCode::UnknownField, format!("unknown field '{old_field}' on '{type_name}'"))
        })?;
        f.name = new_field.to_owned();
        next.epoch = next.epoch.saturating_add(1);
        next.invalidate_lookup();
        Ok(next)
    }

    /// O(1) metadata rename of a relation kind (0 edges rewritten).
    pub fn rename_relation(&self, old_rel: &str, new_rel: &str) -> Result<Self> {
        if !is_valid_declared_name(new_rel) {
            return Err(ElmdbError::new(ErrorCode::InvalidArgument, "invalid new relation name"));
        }
        let mut next = self.clone();
        if next.relations.iter().any(|r| r.name == new_rel) {
            return Err(ElmdbError::new(
                ErrorCode::InvalidSchema,
                format!("relation '{new_rel}' already exists (or is archived)"),
            ));
        }
        let rel = next
            .relations
            .iter_mut()
            .find(|r| !r.archived && r.name == old_rel)
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownRelation, format!("unknown relation '{old_rel}'")))?;
        rel.name = new_rel.to_owned();
        next.epoch = next.epoch.saturating_add(1);
        next.invalidate_lookup();
        Ok(next)
    }

    /// O(1) metadata rename of an entity type (0 rows rewritten; external IDs stay immutable by default).
    pub fn rename_type(&self, old_type: &str, new_type: &str) -> Result<Self> {
        if !is_valid_type_name(new_type) {
            return Err(ElmdbError::new(ErrorCode::InvalidArgument, "invalid new type name"));
        }
        let mut next = self.clone();
        if next.types.iter().any(|t| t.name == new_type) {
            return Err(ElmdbError::new(
                ErrorCode::InvalidSchema,
                format!("type '{new_type}' already exists (or is archived)"),
            ));
        }
        let ty = next
            .types
            .iter_mut()
            .find(|t| !t.archived && t.name == old_type)
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownType, format!("unknown type '{old_type}'")))?;
        ty.name = new_type.to_owned();
        next.epoch = next.epoch.saturating_add(1);
        next.invalidate_lookup();
        Ok(next)
    }
}

impl CompiledSchema {
    /// Adds a retained vector index to a schema that `dump::load` is about to install.
    ///
    /// The fields are looked up among archived ones too: a source field can be archived after its index.
    pub fn retain_loaded_vectors(
        &mut self,
        type_name: &str,
        name: &str,
        dims: u32,
        quantization: &str,
        field_names: &[String],
    ) -> Result<IndexId> {
        let invalid = |why: String| {
            ElmdbError::new(ErrorCode::InvalidSchema, format!("retainedVectors.{type_name}.{name}: {why}"))
        };
        if !is_valid_declared_name(name) || !is_valid_vector_shape(dims, quantization) {
            return Err(invalid("invalid name, dims or quantization".into()));
        }
        let tdef = self.type_by_name_any(type_name).ok_or_else(|| invalid("unknown type".into()))?;
        let type_id = tdef.id;
        let fields = field_names
            .iter()
            .map(|field| {
                let found = tdef.fields().iter().find(|f| f.name == *field);
                found.map(|f| f.id).ok_or_else(|| invalid(format!("unknown field '{field}'")))
            })
            .collect::<Result<Vec<_>>>()?;
        let kind = IndexKind::Vector { fields, dims, quantization: quantization.to_owned() };
        if self.indexes.iter().chain(&self.retained_vectors).any(|def| def.holds_vectors_for(type_id, name, &kind)) {
            return Err(invalid("another index already holds these embeddings".into()));
        }
        let id = IndexId(self.next_index_id);
        self.next_index_id = self
            .next_index_id
            .checked_add(1)
            .ok_or_else(|| ElmdbError::new(ErrorCode::InvalidSchema, "IndexId u32 space exhausted"))?;
        self.retained_vectors.push(IndexDef { id, name: name.to_owned(), type_id, tree_gen: 0, kind });
        Ok(id)
    }
}

fn is_valid_vector_shape(dims: u32, quantization: &str) -> bool {
    (1..=MAX_VECTOR_DIMS).contains(&dims) && matches!(quantization, "sq8" | "sq4" | "f16" | "f32")
}

/// Compiles a standalone `RawFieldKind` against an existing `type_name -> TypeId` map (used by `dump::load`
/// when restoring retired `__archived_*` fields).
pub fn compile_detached_field_kind(
    raw: &RawFieldKind,
    types: &BTreeMap<String, TypeId>,
    can_be_null_or_absent: bool,
    path: &str,
) -> Result<FieldKind> {
    let mut errors = Vec::new();
    match compile_field_kind(raw, types, can_be_null_or_absent, path, &mut errors) {
        Some(kind) if errors.is_empty() => Ok(kind),
        _ => Err(ElmdbError::new(ErrorCode::InvalidSchema, errors.join("; "))),
    }
}

fn compile_field_kind(
    raw: &RawFieldKind,
    types: &BTreeMap<String, TypeId>,
    can_be_null_or_absent: bool,
    path: &str,
    errors: &mut Vec<String>,
) -> Option<FieldKind> {
    match raw {
        RawFieldKind::String => Some(FieldKind::String),
        RawFieldKind::Number => Some(FieldKind::Number),
        RawFieldKind::Integer => Some(FieldKind::Integer),
        RawFieldKind::Int64 => Some(FieldKind::Int64),
        RawFieldKind::Boolean => Some(FieldKind::Boolean),
        RawFieldKind::Bytes => Some(FieldKind::Bytes),
        RawFieldKind::Timestamp => Some(FieldKind::Timestamp),
        RawFieldKind::Enum { values } => {
            if values.is_empty() {
                errors.push(format!("{path}: enum must declare at least one value"));
                return None;
            }
            Some(FieldKind::Enum(values.clone()))
        }
        RawFieldKind::Ref { to, on_delete } => {
            if to.is_empty() {
                errors.push(format!("{path}: ref must declare at least one target type"));
                return None;
            }
            if *on_delete == OnDeletePolicy::SetNull && !can_be_null_or_absent {
                errors.push(format!("{path}: onDelete=setNull requires optional:true or nullable:true"));
                return None;
            }
            let mut ids = Vec::with_capacity(to.len());
            for target in to {
                match types.get(target) {
                    Some(&tid) => ids.push(tid),
                    None => errors.push(format!("{path}: ref target type '{target}' does not exist")),
                }
            }
            Some(FieldKind::Ref { to: ids, on_delete: *on_delete })
        }
        RawFieldKind::List { of } => {
            // Inside a list, SetNull removes the destroyed element cleanly without requiring nullable!
            let inner = compile_field_kind(of, types, true, &format!("{path}.of"), errors)?;
            Some(FieldKind::List(Box::new(inner)))
        }
        RawFieldKind::Object => Some(FieldKind::Object),
        RawFieldKind::Any => Some(FieldKind::Any),
    }
}

/// Returns true if an existing field of kind `old` can evolve in-place to `new` on the same `FieldId`
/// without corrupting already-persisted primary rows.
fn field_kind_compatible(old: &FieldKind, new: &FieldKind) -> bool {
    if old == new {
        return true;
    }
    match (old, new) {
        // Changing `onDelete` policy (e.g. AllowDangling -> Restrict / SetNull during dump::load)
        // or widening `Ref.to` keeps the exact same binary representation (`EntityRef` / `DanglingRef`).
        (FieldKind::Ref { to: old_to, .. }, FieldKind::Ref { to: new_to, .. }) => {
            old_to.iter().all(|tid| new_to.contains(tid))
        }
        // Widening enum values preserves all existing stored values.
        (FieldKind::Enum(old_vals), FieldKind::Enum(new_vals)) => old_vals.iter().all(|v| new_vals.contains(v)),
        (FieldKind::List(a), FieldKind::List(b)) => field_kind_compatible(a, b),
        _ => false,
    }
}

fn preserve_archived_ref_targets(old_kind: &FieldKind, new_kind: &mut FieldKind, active_type_ids: &BTreeSet<TypeId>) {
    match (old_kind, new_kind) {
        (FieldKind::Ref { to: old_to, .. }, FieldKind::Ref { to: new_to, .. }) => {
            for &tid in old_to {
                if !active_type_ids.contains(&tid) && !new_to.contains(&tid) {
                    new_to.push(tid);
                }
            }
        }
        (FieldKind::List(old_inner), FieldKind::List(new_inner)) => {
            preserve_archived_ref_targets(old_inner, new_inner, active_type_ids);
        }
        _ => {}
    }
}

fn remove_ref_targets(kind: &mut FieldKind, gone: &BTreeSet<TypeId>) {
    match kind {
        FieldKind::Ref { to, .. } => to.retain(|tid| !gone.contains(tid)),
        FieldKind::List(inner) => remove_ref_targets(inner, gone),
        _ => {}
    }
}

fn union_archived_raw_ref_targets(
    active_kind: &mut RawFieldKind,
    full_kind: &RawFieldKind,
    is_archived_target: &dyn Fn(&str) -> bool,
) {
    match (active_kind, full_kind) {
        (RawFieldKind::Ref { to: act_to, .. }, RawFieldKind::Ref { to: full_to, .. }) => {
            for target in full_to {
                if is_archived_target(target) && !act_to.contains(target) {
                    act_to.push(target.clone());
                }
            }
        }
        (RawFieldKind::List { of: act_inner }, RawFieldKind::List { of: full_inner }) => {
            union_archived_raw_ref_targets(act_inner, full_inner, is_archived_target);
        }
        _ => {}
    }
}

impl CompiledSchema {
    /// Assembles and compiles the exact `CompiledSchema` for `dump::load` directly from
    /// `(active_raw, full_raw, archived_types, archived_type_fields, retired_defs)`, preserving
    /// exact active AND archived constraints without any staging schema relaxation.
    pub fn compile_loaded_dump(
        active_raw: &RawSchema,
        full_raw: &RawSchema,
        archived_types: &[String],
        archived_type_fields: &BTreeMap<String, Vec<String>>,
        retired_defs: &[(String, String, RawField)],
    ) -> Result<(Self, SchemaDiff)> {
        // Every reachable valid active schema in `elmdb` is self-contained (active `Ref`s have
        // >= 1 active target, active relations are either wildcard `[]` or have >= 1 active-to-active
        // endpoint, and active indexes reference only active fields/relations). Validate `active_raw`
        // standalone first so tampered dumps cannot reference archived `fullSchema` artifacts from
        // active definitions.
        let _ = Self::compile(active_raw, None)?;

        for arch_tname in archived_types {
            if active_raw.types.contains_key(arch_tname) || !full_raw.types.contains_key(arch_tname) {
                return Err(ElmdbError::new(
                    ErrorCode::InvalidSchema,
                    format!("inconsistent archivedTypes entry '{arch_tname}' in dump"),
                ));
            }
        }
        for (tname, fname, _) in retired_defs {
            if !fname.starts_with("__archived_")
                || fname.len() > MAX_SYNTHETIC_ARCHIVED_NAME_LEN
                || fname.contains('\0')
            {
                return Err(ElmdbError::new(
                    ErrorCode::InvalidSchema,
                    format!("invalid retired archived field name '{tname}.{fname}'"),
                ));
            }
        }

        let is_archived_target = |name: &str| !active_raw.types.contains_key(name);

        let mut assembled_types = BTreeMap::new();
        for (tname, full_ty) in &full_raw.types {
            if let Some(act_ty) = active_raw.types.get(tname) {
                let mut fields = BTreeMap::new();
                for (fname, full_field) in &full_ty.fields {
                    if !act_ty.fields.contains_key(fname) {
                        fields.insert(fname.clone(), full_field.clone());
                    }
                }
                for (fname, act_field) in &act_ty.fields {
                    let mut kind = act_field.kind.clone();
                    if let Some(full_field) = full_ty.fields.get(fname) {
                        union_archived_raw_ref_targets(&mut kind, &full_field.kind, &is_archived_target);
                    }
                    fields.insert(
                        fname.clone(),
                        RawField { kind, optional: act_field.optional, nullable: act_field.nullable },
                    );
                }
                assembled_types.insert(
                    tname.clone(),
                    RawType {
                        fields,
                        indexes: act_ty.indexes.clone(),
                        additional_fields: act_ty.additional_fields,
                        short_code: act_ty.short_code.clone(),
                        change_order: act_ty.change_order,
                        declared_by: act_ty.declared_by.clone(),
                    },
                );
            } else {
                let mut arch_ty = full_ty.clone();
                arch_ty.indexes.clear();
                assembled_types.insert(tname.clone(), arch_ty);
            }
        }
        for (tname, act_ty) in &active_raw.types {
            assembled_types.entry(tname.clone()).or_insert_with(|| act_ty.clone());
        }

        let mut assembled_relations = BTreeMap::new();
        for (rname, full_rel) in &full_raw.relations {
            if let Some(act_rel) = active_raw.relations.get(rname) {
                let mut endpoints = act_rel.endpoints.clone();
                if !endpoints.is_empty() {
                    for ep in &full_rel.endpoints {
                        if (is_archived_target(&ep.source) || is_archived_target(&ep.target)) && !endpoints.contains(ep)
                        {
                            endpoints.push(ep.clone());
                        }
                    }
                }
                assembled_relations.insert(
                    rname.clone(),
                    RawRelation {
                        cardinality: act_rel.cardinality,
                        acyclic: act_rel.acyclic,
                        weighted: act_rel.weighted,
                        endpoints,
                        declared_by: act_rel.declared_by.clone(),
                    },
                );
            } else {
                assembled_relations.insert(rname.clone(), full_rel.clone());
            }
        }
        for (rname, act_rel) in &active_raw.relations {
            assembled_relations.entry(rname.clone()).or_insert_with(|| act_rel.clone());
        }

        let (mut compiled, diff) =
            Self::compile(&RawSchema { types: assembled_types, relations: assembled_relations }, None)?;
        // A dump does not say whether a type accepted undeclared fields in the past.
        for tdef in &mut compiled.types {
            tdef.may_hold_extras = true;
        }

        let type_name_to_id: BTreeMap<String, TypeId> = compiled.types.iter().map(|t| (t.name.clone(), t.id)).collect();

        for td in &mut compiled.types {
            if let Some(act_ty) = active_raw.types.get(&td.name) {
                for f in td.fields_mut() {
                    if !act_ty.fields.contains_key(&f.name) {
                        f.archived = true;
                    }
                }
            } else {
                td.archived = true;
                if let Some(arch_fnames) = archived_type_fields.get(&td.name) {
                    for f in td.fields_mut() {
                        if arch_fnames.iter().any(|n| n == &f.name) {
                            f.archived = true;
                        }
                    }
                }
            }
        }

        for (type_name, retired_name, rfield) in retired_defs {
            let td = compiled.types.iter_mut().find(|t| t.name == *type_name).ok_or_else(|| {
                ElmdbError::new(ErrorCode::UnknownType, format!("unknown type '{type_name}' for retired field"))
            })?;
            if td.fields().iter().any(|f| f.name == *retired_name) {
                continue;
            }
            let kind = compile_detached_field_kind(
                &rfield.kind,
                &type_name_to_id,
                rfield.optional || rfield.nullable,
                &format!("types.{type_name}.fields.{retired_name}"),
            )?;
            let fid = FieldId(td.next_field_id);
            td.next_field_id = td
                .next_field_id
                .checked_add(1)
                .ok_or_else(|| ElmdbError::new(ErrorCode::InvalidSchema, "FieldId u16 space exhausted"))?;
            td.fields_mut().push(FieldDef {
                id: fid,
                name: retired_name.clone(),
                kind,
                optional: rfield.optional,
                nullable: rfield.nullable,
                archived: true,
            });
        }

        for rd in &mut compiled.relations {
            if !active_raw.relations.contains_key(&rd.name) {
                rd.archived = true;
            }
        }

        compiled.invalidate_lookup();
        Ok((compiled, diff))
    }
}

fn field_kind_to_raw_filtered(
    schema: &CompiledSchema,
    kind: &FieldKind,
    keep_type: &dyn Fn(&TypeDef) -> bool,
) -> RawFieldKind {
    match kind {
        FieldKind::String => RawFieldKind::String,
        FieldKind::Number => RawFieldKind::Number,
        FieldKind::Integer => RawFieldKind::Integer,
        FieldKind::Int64 => RawFieldKind::Int64,
        FieldKind::Boolean => RawFieldKind::Boolean,
        FieldKind::Bytes => RawFieldKind::Bytes,
        FieldKind::Timestamp => RawFieldKind::Timestamp,
        FieldKind::Enum(values) => RawFieldKind::Enum { values: values.clone() },
        FieldKind::Ref { to, on_delete } => RawFieldKind::Ref {
            to: to
                .iter()
                .filter_map(|tid| schema.type_by_id(*tid).filter(|t| keep_type(t)).map(|t| t.name.clone()))
                .collect(),
            on_delete: *on_delete,
        },
        FieldKind::List(inner) => {
            RawFieldKind::List { of: Box::new(field_kind_to_raw_filtered(schema, inner, keep_type)) }
        }
        FieldKind::Object => RawFieldKind::Object,
        FieldKind::Any => RawFieldKind::Any,
    }
}

impl CompiledSchema {
    /// Converts all active (non-archived) types, fields, indexes, and relations back into a portable `RawSchema`.
    pub fn to_raw_schema(&self) -> RawSchema {
        self.to_raw_schema_filtered(&|t| !t.archived)
    }

    fn to_raw_schema_filtered(&self, keep_target_type: &dyn Fn(&TypeDef) -> bool) -> RawSchema {
        let mut types = BTreeMap::new();
        for td in &self.types {
            if td.archived {
                continue;
            }
            let mut fields = BTreeMap::new();
            for fd in td.fields() {
                if fd.archived {
                    continue;
                }
                fields.insert(
                    fd.name.clone(),
                    RawField {
                        kind: field_kind_to_raw_filtered(self, &fd.kind, keep_target_type),
                        optional: fd.optional,
                        nullable: fd.nullable,
                    },
                );
            }
            let mut indexes = BTreeMap::new();
            for idx in &self.indexes {
                if idx.type_id != td.id {
                    continue;
                }
                let fname = |fid: FieldId| td.field_by_id(fid).map(|f| f.name.clone()).unwrap_or_default();
                let kind = match &idx.kind {
                    IndexKind::Value { fields: fs, unique, store_ext_id, include, preview_field } => {
                        RawIndexKind::Value {
                            fields: fs.iter().copied().map(fname).collect(),
                            unique: *unique,
                            store_ext_id: *store_ext_id,
                            include: include.iter().copied().map(fname).collect(),
                            preview_field: preview_field.map(|(fid, max_b)| (fname(fid), max_b)),
                        }
                    }
                    IndexKind::Order { field, locale, store_ext_id } => RawIndexKind::Order {
                        field: fname(*field),
                        locale: locale.clone(),
                        store_ext_id: *store_ext_id,
                    },
                    IndexKind::Text { fields: fs } => {
                        RawIndexKind::Text { fields: fs.iter().map(|(fid, w)| (fname(*fid), *w)).collect() }
                    }
                    IndexKind::Trigram { fields: fs } => {
                        RawIndexKind::Trigram { fields: fs.iter().copied().map(fname).collect() }
                    }
                    IndexKind::Vector { fields: fs, dims, quantization } => RawIndexKind::Vector {
                        fields: fs.iter().copied().map(fname).collect(),
                        dims: *dims,
                        quantization: quantization.clone(),
                    },
                    IndexKind::Rank { relations, weighted } => RawIndexKind::Rank {
                        relations: relations
                            .iter()
                            .filter_map(|rk| self.relation_by_id(*rk).map(|r| r.name.clone()))
                            .collect(),
                        weighted: *weighted,
                    },
                };
                indexes.insert(idx.name.clone(), RawIndex { kind });
            }
            types.insert(
                td.name.clone(),
                RawType {
                    fields,
                    indexes,
                    additional_fields: td.additional_fields,
                    short_code: td.short_code.clone(),
                    change_order: td.change_order,
                    declared_by: td.declared_by.clone(),
                },
            );
        }

        let mut relations = BTreeMap::new();
        for rd in &self.relations {
            if rd.archived {
                continue;
            }
            let endpoints = rd
                .endpoints
                .iter()
                .filter_map(|(s, t)| {
                    let src_td = self.type_by_id(*s)?;
                    let dst_td = self.type_by_id(*t)?;
                    if !keep_target_type(src_td) || !keep_target_type(dst_td) {
                        return None;
                    }
                    Some(RawEndpoint { source: src_td.name.clone(), target: dst_td.name.clone() })
                })
                .collect();
            relations.insert(
                rd.name.clone(),
                RawRelation {
                    cardinality: rd.cardinality,
                    acyclic: rd.acyclic,
                    weighted: rd.weighted,
                    endpoints,
                    declared_by: rd.declared_by.clone(),
                },
            );
        }
        RawSchema { types, relations }
    }
}

fn merge_raw_field_kind_additive(
    type_name: &str,
    field_name: &str,
    existing: &RawFieldKind,
    incoming: &RawFieldKind,
) -> Result<RawFieldKind> {
    match (existing, incoming) {
        (RawFieldKind::Enum { values: old }, RawFieldKind::Enum { values: new }) => {
            if new.is_empty() {
                return Err(ElmdbError::new(
                    ErrorCode::InvalidSchema,
                    format!("field '{type_name}.{field_name}': enum must declare at least one value"),
                ));
            }
            let mut merged = old.clone();
            for v in new {
                if !merged.contains(v) {
                    merged.push(v.clone());
                }
            }
            Ok(RawFieldKind::Enum { values: merged })
        }
        (
            RawFieldKind::Ref { to: old_to, on_delete: old_del },
            RawFieldKind::Ref { to: new_to, on_delete: new_del },
        ) if old_del == new_del => {
            if new_to.is_empty() {
                return Err(ElmdbError::new(
                    ErrorCode::InvalidSchema,
                    format!("field '{type_name}.{field_name}': ref must declare at least one target type"),
                ));
            }
            let mut merged = old_to.clone();
            for t in new_to {
                if !merged.contains(t) {
                    merged.push(t.clone());
                }
            }
            Ok(RawFieldKind::Ref { to: merged, on_delete: *old_del })
        }
        (RawFieldKind::List { of: old_inner }, RawFieldKind::List { of: new_inner }) => {
            let merged_inner = merge_raw_field_kind_additive(type_name, field_name, old_inner, new_inner)?;
            Ok(RawFieldKind::List { of: Box::new(merged_inner) })
        }
        _ if existing == incoming => Ok(existing.clone()),
        _ => Err(ElmdbError::new(
            ErrorCode::InvalidSchema,
            format!("incompatible re-declaration of field '{type_name}.{field_name}': {existing:?} vs {incoming:?}"),
        )),
    }
}

fn indexes_equivalent_additive(existing: &RawIndex, incoming: &RawIndex) -> bool {
    match (&existing.kind, &incoming.kind) {
        (RawIndexKind::Rank { relations: a, weighted: wa }, RawIndexKind::Rank { relations: b, weighted: wb }) => {
            if wa != wb {
                return false;
            }
            let mut sa: Vec<&str> = a.iter().map(String::as_str).collect();
            sa.sort_unstable();
            sa.dedup();
            let mut sb: Vec<&str> = b.iter().map(String::as_str).collect();
            sb.sort_unstable();
            sb.dedup();
            sa == sb
        }
        _ => existing == incoming,
    }
}

fn check_archived_field_compatibility(
    base: &CompiledSchema,
    type_name: &str,
    td: &TypeDef,
    fname: &str,
    pfield: &RawField,
    keep_target_type: &dyn Fn(&TypeDef) -> bool,
) -> Result<RawField> {
    if let Some(pos) = td.fields().iter().rposition(|f| (td.archived || f.archived) && f.name == fname) {
        let arch_fd = &td.fields()[pos];
        let arch_raw_kind = field_kind_to_raw_filtered(base, &arch_fd.kind, keep_target_type);
        let merged_kind = match merge_raw_field_kind_additive(type_name, fname, &arch_raw_kind, &pfield.kind) {
            Ok(kind) => kind,
            // The name of a field that was dropped from its type is free, as it is in `compile`.
            Err(_) if arch_fd.archived => return Ok(pfield.clone()),
            Err(e) => return Err(e),
        };
        if arch_fd.optional && !pfield.optional {
            return Err(ElmdbError::new(
                ErrorCode::InvalidSchema,
                format!("cannot tighten archived optional field '{type_name}.{fname}' to required in declare()"),
            ));
        }
        if arch_fd.nullable && !pfield.nullable {
            return Err(ElmdbError::new(
                ErrorCode::InvalidSchema,
                format!("cannot tighten archived nullable field '{type_name}.{fname}' to non-nullable in declare()"),
            ));
        }
        return Ok(RawField { kind: merged_kind, optional: pfield.optional, nullable: pfield.nullable });
    }
    Ok(pfield.clone())
}

/// Monotonically merges `partial` into `base`'s active schema without archiving omitted types,
/// fields, indexes, or relations. Incompatible re-declarations (including against archived types and
/// relations) fail with `INVALID_SCHEMA`. A field that was dropped from its type may return with
/// another type; see [`CompiledSchema::compile`].
pub fn merge_additive_schema(base: &CompiledSchema, partial: &RawSchema) -> Result<RawSchema> {
    let is_active_after = |t: &TypeDef| !t.archived || partial.types.contains_key(&t.name);
    let mut merged = base.to_raw_schema_filtered(&is_active_after);
    let mut partial_short_codes: BTreeMap<&str, &str> = BTreeMap::new();

    for (type_name, ptype) in &partial.types {
        if let Some(ref sc) = ptype.short_code {
            let sc_path = format!("types.{type_name}.shortCode");
            if !is_valid_short_code(sc) {
                return Err(ElmdbError::new(
                    ErrorCode::InvalidSchema,
                    format!(
                        "{sc_path}: invalid shortCode '{sc}' (must be 1..={MAX_TYPE_NAME_LEN} chars, no '-' or NUL, not '__proto__' or '__deleted:*')"
                    ),
                )
                .with_path(sc_path));
            }
            if let Some(owner_td) =
                base.types.iter().find(|t| t.name != *type_name && t.short_code.as_deref() == Some(sc.as_str()))
            {
                let mut err = ElmdbError::new(
                    ErrorCode::InvalidSchema,
                    format!(
                        "duplicate shortCode '{sc}' on type '{type_name}' (already used by type '{}')",
                        owner_td.name
                    ),
                )
                .with_path(sc_path);
                if let Some(ref owner) = owner_td.declared_by {
                    err = err.with_declared_by(owner.clone());
                }
                return Err(err);
            }
            if let Some(&first_partial) = partial_short_codes.get(sc.as_str()) {
                return Err(ElmdbError::new(
                    ErrorCode::InvalidSchema,
                    format!(
                        "duplicate shortCode '{sc}' on type '{type_name}' (already used by type '{first_partial}')"
                    ),
                )
                .with_path(sc_path));
            }
            partial_short_codes.insert(sc.as_str(), type_name.as_str());
        }
        match merged.types.get_mut(type_name) {
            None => {
                // Validate against any archived type of the same name before reviving, preserving
                // archived type metadata and widened field definitions.
                let mut revived = ptype.clone();
                if let Some(arch_td) = base.type_by_name_any(type_name)
                    && arch_td.archived
                {
                    let with_arch_meta = |err: ElmdbError, path: String| -> ElmdbError {
                        let err = err.with_path(path);
                        match arch_td.declared_by.as_deref() {
                            Some(by) => err.with_declared_by(by),
                            None => err,
                        }
                    };
                    if let (Some(old_sc), Some(new_sc)) = (&arch_td.short_code, &ptype.short_code)
                        && old_sc != new_sc
                    {
                        return Err(with_arch_meta(
                            ElmdbError::new(
                                ErrorCode::InvalidSchema,
                                format!(
                                    "incompatible shortCode on archived type '{type_name}': '{old_sc}' vs '{new_sc}'"
                                ),
                            ),
                            format!("types.{type_name}.shortCode"),
                        ));
                    }
                    if revived.short_code.is_none() {
                        revived.short_code = arch_td.short_code.clone();
                    }
                    revived.additional_fields |= arch_td.additional_fields;
                    revived.change_order |= arch_td.change_order;
                    if let Some(ref db) = arch_td.declared_by {
                        revived.declared_by = Some(db.clone());
                    }
                    for (fname, pfield) in &ptype.fields {
                        let merged_field = check_archived_field_compatibility(
                            base,
                            type_name,
                            arch_td,
                            fname,
                            pfield,
                            &is_active_after,
                        )
                        .map_err(|e| with_arch_meta(e, format!("types.{type_name}.fields.{fname}")))?;
                        revived.fields.insert(fname.clone(), merged_field);
                    }
                }
                merged.types.insert(type_name.clone(), revived);
            }
            Some(existing) => {
                // Capture existing owner BEFORE mutating `existing.declared_by` so an unowned type
                // conflict never misattributes `declaredBy` to the incoming caller!
                let existing_owner = existing.declared_by.clone();
                let with_type_meta = |err: ElmdbError, path: String, owner: Option<&str>| -> ElmdbError {
                    let err = err.with_path(path);
                    match owner {
                        Some(by) => err.with_declared_by(by),
                        None => err,
                    }
                };
                if let (Some(old_sc), Some(new_sc)) = (&existing.short_code, &ptype.short_code)
                    && old_sc != new_sc
                {
                    return Err(with_type_meta(
                        ElmdbError::new(
                            ErrorCode::InvalidSchema,
                            format!("incompatible shortCode on type '{type_name}': '{old_sc}' vs '{new_sc}'"),
                        ),
                        format!("types.{type_name}.shortCode"),
                        existing_owner.as_deref(),
                    ));
                }
                if existing.short_code.is_none() {
                    existing.short_code = ptype.short_code.clone();
                }
                existing.additional_fields |= ptype.additional_fields;
                existing.change_order |= ptype.change_order;
                if existing.declared_by.is_none() {
                    existing.declared_by = ptype.declared_by.clone();
                }

                let active_td = base.type_by_name(type_name);
                for (fname, pfield) in &ptype.fields {
                    let field_path = format!("types.{type_name}.fields.{fname}");
                    match existing.fields.get_mut(fname) {
                        None => {
                            let merged_field = match active_td {
                                Some(td) => check_archived_field_compatibility(
                                    base,
                                    type_name,
                                    td,
                                    fname,
                                    pfield,
                                    &is_active_after,
                                )
                                .map_err(|e| with_type_meta(e, field_path.clone(), existing_owner.as_deref()))?,
                                None => pfield.clone(),
                            };
                            existing.fields.insert(fname.clone(), merged_field);
                        }
                        Some(efield) => {
                            if efield.optional && !pfield.optional {
                                return Err(with_type_meta(
                                    ElmdbError::new(
                                        ErrorCode::InvalidSchema,
                                        format!(
                                            "cannot tighten optional field '{type_name}.{fname}' to required in declare()"
                                        ),
                                    ),
                                    field_path,
                                    existing_owner.as_deref(),
                                ));
                            }
                            if efield.nullable && !pfield.nullable {
                                return Err(with_type_meta(
                                    ElmdbError::new(
                                        ErrorCode::InvalidSchema,
                                        format!(
                                            "cannot tighten nullable field '{type_name}.{fname}' to non-nullable in declare()"
                                        ),
                                    ),
                                    field_path,
                                    existing_owner.as_deref(),
                                ));
                            }
                            efield.kind = merge_raw_field_kind_additive(type_name, fname, &efield.kind, &pfield.kind)
                                .map_err(|e| with_type_meta(e, field_path, existing_owner.as_deref()))?;
                            efield.optional |= pfield.optional;
                            efield.nullable |= pfield.nullable;
                        }
                    }
                }

                for (iname, pidx) in &ptype.indexes {
                    match existing.indexes.get(iname) {
                        None => {
                            existing.indexes.insert(iname.clone(), pidx.clone());
                        }
                        Some(eidx) if indexes_equivalent_additive(eidx, pidx) => {}
                        Some(_) => {
                            return Err(with_type_meta(
                                ElmdbError::new(
                                    ErrorCode::InvalidSchema,
                                    format!("incompatible re-declaration of index '{type_name}.{iname}'"),
                                ),
                                format!("types.{type_name}.indexes.{iname}"),
                                existing_owner.as_deref(),
                            ));
                        }
                    }
                }
            }
        }
    }

    for (rel_name, prel) in &partial.relations {
        let rel_path = format!("relations.{rel_name}");
        match merged.relations.get_mut(rel_name) {
            None => {
                // Validate against any archived relation of the same name before reviving,
                // unioning archived endpoints monotonically (with `[]` as wildcard top).
                let mut revived = prel.clone();
                if let Some(pos) = base.relations.iter().rposition(|r| r.archived && r.name == *rel_name) {
                    let arch_rd = &base.relations[pos];
                    if arch_rd.cardinality != prel.cardinality
                        || arch_rd.acyclic != prel.acyclic
                        || arch_rd.weighted != prel.weighted
                    {
                        let mut err = ElmdbError::new(
                            ErrorCode::InvalidSchema,
                            format!("incompatible re-declaration of archived relation '{rel_name}'"),
                        )
                        .with_path(rel_path);
                        if let Some(ref owner) = arch_rd.declared_by {
                            err = err.with_declared_by(owner.clone());
                        }
                        return Err(err);
                    }
                    if arch_rd.endpoints.is_empty() || revived.endpoints.is_empty() {
                        revived.endpoints.clear();
                    } else {
                        for &(src_tid, dst_tid) in &arch_rd.endpoints {
                            if let (Some(src_td), Some(dst_td)) = (base.type_by_id(src_tid), base.type_by_id(dst_tid))
                                && is_active_after(src_td)
                                && is_active_after(dst_td)
                            {
                                let ep = RawEndpoint { source: src_td.name.clone(), target: dst_td.name.clone() };
                                if !revived.endpoints.contains(&ep) {
                                    revived.endpoints.push(ep);
                                }
                            }
                        }
                    }
                    if let Some(ref db) = arch_rd.declared_by {
                        revived.declared_by = Some(db.clone());
                    }
                }
                merged.relations.insert(rel_name.clone(), revived);
            }
            Some(existing) => {
                if existing.cardinality != prel.cardinality
                    || existing.acyclic != prel.acyclic
                    || existing.weighted != prel.weighted
                {
                    let mut err = ElmdbError::new(
                        ErrorCode::InvalidSchema,
                        format!("incompatible re-declaration of relation '{rel_name}'"),
                    )
                    .with_path(rel_path);
                    if let Some(ref owner) = existing.declared_by {
                        err = err.with_declared_by(owner.clone());
                    }
                    return Err(err);
                }
                // `endpoints: []` is wildcard (top of the endpoint lattice): widening with wildcard
                // or merging into an existing wildcard yields `[]`.
                if existing.endpoints.is_empty() || prel.endpoints.is_empty() {
                    existing.endpoints.clear();
                } else {
                    for ep in &prel.endpoints {
                        if !existing.endpoints.contains(ep) {
                            existing.endpoints.push(ep.clone());
                        }
                    }
                }
                if existing.declared_by.is_none() {
                    existing.declared_by = prel.declared_by.clone();
                }
            }
        }
    }

    Ok(merged)
}

#[cfg(test)]
mod capability_tests {
    use super::*;

    #[test]
    fn logical_digest_is_computed_once_per_compiled_schema() {
        let schema = CompiledSchema::empty();
        assert_eq!(schema.logical_digest(|_| [1; 32]), &[1; 32]);
        assert_eq!(schema.logical_digest(|_| [2; 32]), &[1; 32]);
        // A copy may be edited before use, so it starts without a digest.
        let mut copy = schema.clone();
        assert_eq!(copy.logical_digest(|_| [3; 32]), &[3; 32]);
        assert_eq!(copy, schema);
        copy.invalidate_lookup();
        assert_eq!(copy.logical_digest(|_| [4; 32]), &[4; 32]);
    }

    #[test]
    fn a_printed_schema_names_what_it_derives_without_its_contents() {
        let schema = CompiledSchema::empty();
        assert_eq!(schema.query_field("title"), None);
        let printed = format!("{schema:?}");
        assert!(printed.ends_with("lookup: CompiledSchemaCache(..), digest: CompiledSchemaCache(..) }"), "{printed}");
    }

    #[test]
    fn field_capabilities_cover_all_field_kinds() {
        let s = FieldKind::String.capabilities();
        assert_eq!(
            s,
            FieldCapabilities { ordered_value_key: true, order_index: true, text_index: true, trigram_index: true }
        );

        let en = FieldKind::Enum(vec!["a".into()]).capabilities();
        assert_eq!(
            en,
            FieldCapabilities { ordered_value_key: true, order_index: false, text_index: true, trigram_index: true }
        );

        for kind in [
            FieldKind::Number,
            FieldKind::Integer,
            FieldKind::Int64,
            FieldKind::Boolean,
            FieldKind::Timestamp,
            FieldKind::Ref { to: vec![TypeId(1)], on_delete: OnDeletePolicy::Restrict },
        ] {
            assert_eq!(
                kind.capabilities(),
                FieldCapabilities {
                    ordered_value_key: true,
                    order_index: false,
                    text_index: false,
                    trigram_index: false
                },
                "unexpected caps for {kind:?}"
            );
        }

        for kind in [
            FieldKind::Bytes,
            FieldKind::Object,
            FieldKind::List(Box::new(FieldKind::Int64)),
            FieldKind::List(Box::new(FieldKind::List(Box::new(FieldKind::String)))),
        ] {
            assert_eq!(
                kind.capabilities(),
                FieldCapabilities {
                    ordered_value_key: false,
                    order_index: false,
                    text_index: false,
                    trigram_index: false
                },
                "unexpected caps for {kind:?}"
            );
        }

        for inner in [FieldKind::String, FieldKind::Enum(vec!["x".into()]), FieldKind::Any] {
            assert_eq!(
                FieldKind::List(Box::new(inner.clone())).capabilities(),
                FieldCapabilities {
                    ordered_value_key: false,
                    order_index: false,
                    text_index: true,
                    trigram_index: true
                },
                "unexpected List<{inner:?}> caps"
            );
        }

        assert_eq!(
            FieldKind::Any.capabilities(),
            FieldCapabilities { ordered_value_key: false, order_index: false, text_index: true, trigram_index: true }
        );

        // Compile-time rejection of Text/Trigram on nested List<List<String>> vs acceptance on List<String>!
        let mk_list_schema = |list_kind: RawFieldKind, idx_kind: RawIndexKind| {
            let mut fields = BTreeMap::new();
            fields.insert("tags".into(), RawField { kind: list_kind, optional: false, nullable: false });
            let mut indexes = BTreeMap::new();
            indexes.insert("idx".into(), RawIndex { kind: idx_kind });
            let mut types = BTreeMap::new();
            types.insert("T".into(), RawType { fields, indexes, ..Default::default() });
            RawSchema { types, relations: BTreeMap::new() }
        };
        let nested_list =
            RawFieldKind::List { of: Box::new(RawFieldKind::List { of: Box::new(RawFieldKind::String) }) };
        let flat_list = RawFieldKind::List { of: Box::new(RawFieldKind::String) };
        assert_eq!(
            CompiledSchema::compile(
                &mk_list_schema(nested_list.clone(), RawIndexKind::Text { fields: vec![("tags".into(), 1)] }),
                None,
            )
            .unwrap_err()
            .code,
            ErrorCode::InvalidSchema
        );
        assert_eq!(
            CompiledSchema::compile(
                &mk_list_schema(nested_list, RawIndexKind::Trigram { fields: vec!["tags".into()] }),
                None,
            )
            .unwrap_err()
            .code,
            ErrorCode::InvalidSchema
        );
        assert!(
            CompiledSchema::compile(
                &mk_list_schema(flat_list, RawIndexKind::Trigram { fields: vec!["tags".into()] }),
                None,
            )
            .is_ok()
        );
    }

    #[test]
    fn type_def_field_cache_clone_rename_and_serde_invalidation() {
        let mut raw_fields = BTreeMap::new();
        raw_fields.insert("title".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
        raw_fields.insert("score".into(), RawField { kind: RawFieldKind::Number, optional: true, nullable: false });
        let mut types = BTreeMap::new();
        types.insert("Note".into(), RawType { fields: raw_fields, ..Default::default() });
        let (schema1, _) = CompiledSchema::compile(&RawSchema { types, relations: BTreeMap::new() }, None).unwrap();

        let note1 = schema1.type_by_name("Note").unwrap();
        assert!(format!("{note1:?}").contains("TypeFieldCache"));
        let title_id = note1.field_by_name("title").unwrap().id;
        assert_eq!(note1.field_by_id(title_id).unwrap().name, "title");
        assert!(note1.field_by_name("missing").is_none());

        // Warm Clone shares the exact same `Arc<TypeFieldLookup>` (0 rebuilds, 0 allocs).
        let note1_cloned = note1.clone();
        assert!(
            std::sync::Arc::ptr_eq(note1.field_cache.0.get().unwrap(), note1_cloned.field_cache.0.get().unwrap()),
            "warm TypeDef::clone must share Arc<TypeFieldLookup>"
        );
        // `fields_mut()` invalidates the cache on the clone without affecting `note1`.
        let mut note1_mut = note1_cloned;
        note1_mut.fields_mut().push(FieldDef {
            id: FieldId(99),
            name: "added_after_warm".into(),
            kind: FieldKind::String,
            optional: true,
            nullable: false,
            archived: false,
        });
        assert!(note1_mut.field_cache.0.get().is_none(), "fields_mut must clear cache");
        assert_eq!(note1_mut.field_by_name("added_after_warm").unwrap().id, FieldId(99));
        assert_eq!(note1_mut.field_by_id(FieldId(99)).unwrap().name, "added_after_warm");
        assert!(note1.field_by_name("added_after_warm").is_none());

        // First-wins parity on duplicate active name / duplicate FieldId (matches `.iter().find()`).
        let dup_td = TypeDef::new(
            TypeId(7),
            "Dup".into(),
            false,
            false,
            None,
            false,
            None,
            10,
            vec![
                FieldDef {
                    id: FieldId(1),
                    name: "x".into(),
                    kind: FieldKind::String,
                    optional: true,
                    nullable: false,
                    archived: false,
                },
                FieldDef {
                    id: FieldId(1),
                    name: "y".into(),
                    kind: FieldKind::Number,
                    optional: true,
                    nullable: false,
                    archived: false,
                },
                FieldDef {
                    id: FieldId(2),
                    name: "x".into(),
                    kind: FieldKind::Number,
                    optional: true,
                    nullable: false,
                    archived: false,
                },
                FieldDef {
                    id: FieldId(3),
                    name: "arch_a".into(),
                    kind: FieldKind::String,
                    optional: true,
                    nullable: false,
                    archived: true,
                },
                FieldDef {
                    id: FieldId(4),
                    name: "arch_b".into(),
                    kind: FieldKind::String,
                    optional: true,
                    nullable: false,
                    archived: true,
                },
                // Duplicate FieldId(5): slot 0 is shadowed by active "x", slot 1 is unshadowed "arch_b".
                // `archived_group_by_id[5]` must stay None (slot 1 is NOT the winning `by_id[5]` entry).
                FieldDef {
                    id: FieldId(5),
                    name: "x".into(),
                    kind: FieldKind::String,
                    optional: true,
                    nullable: false,
                    archived: true,
                },
                FieldDef {
                    id: FieldId(5),
                    name: "arch_b".into(),
                    kind: FieldKind::String,
                    optional: true,
                    nullable: false,
                    archived: true,
                },
            ],
        );
        assert_eq!(dup_td.field_by_id(FieldId(1)).unwrap().name, "x");
        assert_eq!(dup_td.field_by_name("x").unwrap().id, FieldId(1));
        assert_eq!(dup_td.field_lookup().archived_group_of(FieldId(3)), Some(0));
        assert_eq!(dup_td.field_lookup().archived_group_of(FieldId(4)), Some(1));
        assert_eq!(dup_td.field_lookup().archived_group_of(FieldId(5)), None);
        assert_eq!(dup_td.field_lookup().archived_group_count(), 2);

        // Clone + O(1) rename_field must invalidate the OnceLock cache so the renamed field resolves cleanly.
        let schema2 = schema1.rename_field("Note", "title", "heading").unwrap();
        let note2 = schema2.type_by_name("Note").unwrap();
        assert!(note2.field_by_name("title").is_none());
        assert_eq!(note2.field_by_name("heading").unwrap().id, title_id);
        assert_eq!(note2.field_by_id(title_id).unwrap().name, "heading");
        // Original schema1 cache remains intact and unaffected.
        assert_eq!(note1.field_by_name("title").unwrap().id, title_id);

        // Serde round-trip skips `field_cache` and rebuilds it lazily on first lookup.
        let json = serde_json::to_string(&schema2).unwrap();
        let roundtripped: CompiledSchema = serde_json::from_str(&json).unwrap();
        assert_eq!(roundtripped, schema2);
        let note_rt = roundtripped.type_by_name("Note").unwrap();
        assert_eq!(note_rt.field_by_name("heading").unwrap().id, title_id);
        assert_eq!(note_rt.field_by_id(title_id).unwrap().name, "heading");
    }

    #[test]
    fn merge_additive_schema_preserves_omitted_widens_compatible_and_rejects_conflicts() {
        let base_raw = RawSchema {
            types: BTreeMap::from([(
                "Note".into(),
                RawType {
                    short_code: Some("NOTE".into()),
                    fields: BTreeMap::from([
                        ("title".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false }),
                        (
                            "status".into(),
                            RawField {
                                kind: RawFieldKind::Enum { values: vec!["open".into()] },
                                optional: true,
                                nullable: true,
                            },
                        ),
                    ]),
                    indexes: BTreeMap::from([(
                        "by_title".into(),
                        RawIndex {
                            kind: RawIndexKind::Value {
                                fields: vec!["title".into()],
                                unique: false,
                                store_ext_id: true,
                                include: vec![],
                                preview_field: None,
                            },
                        },
                    )]),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::from([(
                "links".into(),
                RawRelation {
                    cardinality: Cardinality::ManyToMany,
                    acyclic: false,
                    weighted: false,
                    endpoints: vec![RawEndpoint { source: "Note".into(), target: "Note".into() }],
                    declared_by: None,
                },
            )]),
        };
        let (compiled, _) = CompiledSchema::compile(&base_raw, None).unwrap();

        // Additive merge: adds new type Widget, adds field to Note, widens enum & relation endpoints.
        let partial = RawSchema {
            types: BTreeMap::from([
                (
                    "Note".into(),
                    RawType {
                        fields: BTreeMap::from([
                            (
                                "status".into(),
                                RawField {
                                    kind: RawFieldKind::Enum { values: vec!["open".into(), "closed".into()] },
                                    optional: true,
                                    nullable: true,
                                },
                            ),
                            ("body".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false }),
                        ]),
                        additional_fields: true,
                        ..Default::default()
                    },
                ),
                (
                    "Widget".into(),
                    RawType {
                        fields: BTreeMap::from([(
                            "label".into(),
                            RawField { kind: RawFieldKind::String, optional: false, nullable: false },
                        )]),
                        ..Default::default()
                    },
                ),
            ]),
            relations: BTreeMap::from([(
                "links".into(),
                RawRelation {
                    cardinality: Cardinality::ManyToMany,
                    acyclic: false,
                    weighted: false,
                    endpoints: vec![RawEndpoint { source: "Note".into(), target: "Widget".into() }],
                    declared_by: None,
                },
            )]),
        };

        let merged = merge_additive_schema(&compiled, &partial).unwrap();
        assert!(merged.types.contains_key("Note"));
        assert!(merged.types.contains_key("Widget"));
        let note = &merged.types["Note"];
        assert_eq!(note.short_code.as_deref(), Some("NOTE"));
        assert!(note.fields.contains_key("title"));
        assert!(note.fields.contains_key("body"));
        assert!(note.indexes.contains_key("by_title"));
        assert!(note.additional_fields);
        let RawFieldKind::Enum { values } = &note.fields["status"].kind else { panic!("expected enum") };
        assert_eq!(values, &vec!["open".to_string(), "closed".to_string()]);
        let rel = &merged.relations["links"];
        assert!(rel.endpoints.contains(&RawEndpoint { source: "Note".into(), target: "Note".into() }));
        assert!(rel.endpoints.contains(&RawEndpoint { source: "Note".into(), target: "Widget".into() }));

        // Incompatible field kind rejected with InvalidSchema.
        let bad_kind = RawSchema {
            types: BTreeMap::from([(
                "Note".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "title".into(),
                        RawField { kind: RawFieldKind::Integer, optional: false, nullable: false },
                    )]),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::new(),
        };
        assert_eq!(merge_additive_schema(&compiled, &bad_kind).unwrap_err().code, ErrorCode::InvalidSchema);

        // Tightening optional/nullable rejected with InvalidSchema.
        let bad_tighten = RawSchema {
            types: BTreeMap::from([(
                "Note".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "status".into(),
                        RawField {
                            kind: RawFieldKind::Enum { values: vec!["open".into()] },
                            optional: false,
                            nullable: true,
                        },
                    )]),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::new(),
        };
        assert_eq!(merge_additive_schema(&compiled, &bad_tighten).unwrap_err().code, ErrorCode::InvalidSchema);

        // Conflicting short_code rejected with InvalidSchema.
        let bad_sc = RawSchema {
            types: BTreeMap::from([(
                "Note".into(),
                RawType { short_code: Some("OTHER".into()), ..Default::default() },
            )]),
            relations: BTreeMap::new(),
        };
        assert_eq!(merge_additive_schema(&compiled, &bad_sc).unwrap_err().code, ErrorCode::InvalidSchema);

        // Empty Enum or empty Ref on an existing field is rejected with InvalidSchema.
        let empty_enum = RawSchema {
            types: BTreeMap::from([(
                "Note".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "status".into(),
                        RawField { kind: RawFieldKind::Enum { values: vec![] }, optional: true, nullable: true },
                    )]),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::new(),
        };
        assert_eq!(merge_additive_schema(&compiled, &empty_enum).unwrap_err().code, ErrorCode::InvalidSchema);

        // Wildcard endpoints (`[]`) is top of the lattice: merging restricted endpoints into wildcard
        // keeps wildcard `[]`, and merging wildcard into restricted widens to `[]`.
        let wildcard_raw = RawSchema {
            types: base_raw.types.clone(),
            relations: BTreeMap::from([("any_link".into(), RawRelation { endpoints: vec![], ..Default::default() })]),
        };
        let (compiled_wc, _) = CompiledSchema::compile(&wildcard_raw, None).unwrap();
        let restrict_attempt = RawSchema {
            types: BTreeMap::new(),
            relations: BTreeMap::from([(
                "any_link".into(),
                RawRelation {
                    endpoints: vec![RawEndpoint { source: "Note".into(), target: "Note".into() }],
                    ..Default::default()
                },
            )]),
        };
        let merged_wc = merge_additive_schema(&compiled_wc, &restrict_attempt).unwrap();
        assert!(merged_wc.relations["any_link"].endpoints.is_empty());

        // Rank duplicate/reordered relations are idempotent in merge_additive_schema.
        let idx_raw = RawSchema {
            types: BTreeMap::from([(
                "Note".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "title".into(),
                        RawField { kind: RawFieldKind::String, optional: false, nullable: false },
                    )]),
                    indexes: BTreeMap::from([
                        ("ft".into(), RawIndex { kind: RawIndexKind::Text { fields: vec![("title".into(), 2)] } }),
                        (
                            "rk".into(),
                            RawIndex {
                                kind: RawIndexKind::Rank {
                                    relations: vec!["a".into(), "b".into(), "a".into()],
                                    weighted: false,
                                },
                            },
                        ),
                    ]),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::from([("a".into(), RawRelation::default()), ("b".into(), RawRelation::default())]),
        };
        let (compiled_idx, _) = CompiledSchema::compile(&idx_raw, None).unwrap();
        let redeclare_idx = RawSchema {
            types: BTreeMap::from([(
                "Note".into(),
                RawType {
                    indexes: BTreeMap::from([
                        ("ft".into(), RawIndex { kind: RawIndexKind::Text { fields: vec![("title".into(), 2)] } }),
                        (
                            "rk".into(),
                            RawIndex {
                                kind: RawIndexKind::Rank { relations: vec!["b".into(), "a".into()], weighted: false },
                            },
                        ),
                    ]),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::new(),
        };
        let merged_idx = merge_additive_schema(&compiled_idx, &redeclare_idx).unwrap();
        assert_eq!(merged_idx, compiled_idx.to_raw_schema());
        let bad_idx = RawSchema {
            types: BTreeMap::from([(
                "Note".into(),
                RawType {
                    indexes: BTreeMap::from([(
                        "ft".into(),
                        RawIndex { kind: RawIndexKind::Text { fields: vec![("title".into(), 3)] } },
                    )]),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::new(),
        };
        assert_eq!(merge_additive_schema(&compiled_idx, &bad_idx).unwrap_err().code, ErrorCode::InvalidSchema);

        // Archiving Note & links then attempting incompatible revival via merge_additive_schema fails with InvalidSchema.
        let (archived, _) = CompiledSchema::compile(&RawSchema::default(), Some(&compiled)).unwrap();
        let bad_revive_type = RawSchema {
            types: BTreeMap::from([(
                "Note".into(),
                RawType { short_code: Some("CONFLICT".into()), fields: BTreeMap::new(), ..Default::default() },
            )]),
            relations: BTreeMap::new(),
        };
        assert_eq!(merge_additive_schema(&archived, &bad_revive_type).unwrap_err().code, ErrorCode::InvalidSchema);
        let bad_revive_rel = RawSchema {
            types: BTreeMap::new(),
            relations: BTreeMap::from([(
                "links".into(),
                RawRelation { cardinality: Cardinality::OneToOne, ..Default::default() },
            )]),
        };
        assert_eq!(merge_additive_schema(&archived, &bad_revive_rel).unwrap_err().code, ErrorCode::InvalidSchema);
        let bad_revive_acyclic = RawSchema {
            types: BTreeMap::new(),
            relations: BTreeMap::from([("links".into(), RawRelation { acyclic: true, ..Default::default() })]),
        };
        assert_eq!(merge_additive_schema(&archived, &bad_revive_acyclic).unwrap_err().code, ErrorCode::InvalidSchema);
        let bad_revive_weighted = RawSchema {
            types: BTreeMap::new(),
            relations: BTreeMap::from([("links".into(), RawRelation { weighted: true, ..Default::default() })]),
        };
        assert_eq!(merge_additive_schema(&archived, &bad_revive_weighted).unwrap_err().code, ErrorCode::InvalidSchema);
    }

    #[test]
    fn stage1c2_merge_additive_archived_revival_relation_any_and_index_validation() {
        // 1. P1.2: Archive type with metadata + field + relation endpoints, then revive via
        //    `merge_additive_schema` with a widened field kind and new endpoints.
        let v1 = RawSchema {
            types: BTreeMap::from([
                (
                    "Note".into(),
                    RawType {
                        fields: BTreeMap::from([
                            (
                                "status".into(),
                                RawField {
                                    kind: RawFieldKind::Enum { values: vec!["open".into()] },
                                    optional: false,
                                    nullable: false,
                                },
                            ),
                            ("score".into(), RawField { kind: RawFieldKind::Number, optional: false, nullable: false }),
                            (
                                "kind".into(),
                                RawField {
                                    kind: RawFieldKind::Enum { values: vec!["a".into()] },
                                    optional: false,
                                    nullable: false,
                                },
                            ),
                        ]),
                        short_code: Some("NT".into()),
                        additional_fields: true,
                        change_order: true,
                        declared_by: Some("pack-a".into()),
                        ..Default::default()
                    },
                ),
                (
                    "Tag".into(),
                    RawType {
                        fields: BTreeMap::from([(
                            "label".into(),
                            RawField { kind: RawFieldKind::String, optional: false, nullable: false },
                        )]),
                        ..Default::default()
                    },
                ),
            ]),
            relations: BTreeMap::from([
                (
                    "tagged".into(),
                    RawRelation {
                        endpoints: vec![RawEndpoint { source: "Note".into(), target: "Tag".into() }],
                        declared_by: Some("pack-rel".into()),
                        ..Default::default()
                    },
                ),
                ("wild".into(), RawRelation { endpoints: vec![], ..Default::default() }),
            ]),
        };
        let (c1, _) = CompiledSchema::compile(&v1, None).unwrap();

        // Archive `Note`, `tagged`, and `wild` (keeping `Tag` active).
        let v2_archived =
            RawSchema { types: BTreeMap::from([("Tag".into(), v1.types["Tag"].clone())]), relations: BTreeMap::new() };
        let (c2, _) = CompiledSchema::compile(&v2_archived, Some(&c1)).unwrap();

        // H10: `relation_by_name_any` finds archived relations while `relation_by_name` returns None.
        assert!(c2.relation_by_name("tagged").is_none());
        assert_eq!(c2.relation_by_name_any("tagged").map(|r| r.name.as_str()), Some("tagged"));
        assert!(c2.relation_by_name_any("no_such_rel").is_none());

        // Incompatible kind on archived type revival (`Number` vs `Integer`) must fail with InvalidSchema.
        let bad_revive = RawSchema {
            types: BTreeMap::from([(
                "Note".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "score".into(),
                        RawField { kind: RawFieldKind::Integer, optional: false, nullable: false },
                    )]),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::new(),
        };
        assert_eq!(merge_additive_schema(&c2, &bad_revive).unwrap_err().code, ErrorCode::InvalidSchema);

        // Revive `Note` omitting metadata and widening `status` from `Enum(["open"])` with `Enum(["done"])`
        // (must produce union `["open", "done"]`), plus revive `tagged` with a second endpoint and
        // `wild` with a concrete endpoint (which must stay wildcard `[]`!).
        let revive = RawSchema {
            types: BTreeMap::from([(
                "Note".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "status".into(),
                        RawField {
                            kind: RawFieldKind::Enum { values: vec!["done".into()] },
                            optional: false,
                            nullable: false,
                        },
                    )]),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::from([
                (
                    "tagged".into(),
                    RawRelation {
                        endpoints: vec![RawEndpoint { source: "Tag".into(), target: "Tag".into() }],
                        ..Default::default()
                    },
                ),
                (
                    "wild".into(),
                    RawRelation {
                        endpoints: vec![RawEndpoint { source: "Note".into(), target: "Tag".into() }],
                        ..Default::default()
                    },
                ),
            ]),
        };
        let merged = merge_additive_schema(&c2, &revive).unwrap();
        let m_note = &merged.types["Note"];
        assert_eq!(m_note.short_code.as_deref(), Some("NT"), "archived short_code must be preserved");
        assert!(m_note.additional_fields, "archived additional_fields must be preserved");
        assert!(m_note.change_order, "archived change_order must be preserved");
        assert_eq!(m_note.declared_by.as_deref(), Some("pack-a"), "archived declared_by must be preserved");
        // Also verify both-true `additional_fields`/`change_order` (`|=` vs `^=`) and base-wins `declared_by`.
        let mut revive_both_true = revive.clone();
        let n_mut = revive_both_true.types.get_mut("Note").unwrap();
        n_mut.additional_fields = true;
        n_mut.change_order = true;
        n_mut.declared_by = Some("pack-override".into());
        revive_both_true.relations.get_mut("tagged").unwrap().declared_by = Some("pack-rel-override".into());
        let merged_both = merge_additive_schema(&c2, &revive_both_true).unwrap();
        assert!(merged_both.types["Note"].additional_fields);
        assert!(merged_both.types["Note"].change_order);
        assert_eq!(merged_both.types["Note"].declared_by.as_deref(), Some("pack-a"));
        assert_eq!(merged_both.relations["tagged"].declared_by.as_deref(), Some("pack-rel"));
        assert_eq!(
            m_note.fields["status"].kind,
            RawFieldKind::Enum { values: vec!["open".into(), "done".into()] },
            "widened enum kind from archived field must be kept in merged RawField"
        );
        let m_tagged = &merged.relations["tagged"];
        assert_eq!(
            m_tagged.declared_by.as_deref(),
            Some("pack-rel"),
            "archived relation declared_by must be preserved"
        );
        assert_eq!(m_tagged.endpoints.len(), 2, "archived relation endpoints must union with revived endpoints");
        assert!(m_tagged.endpoints.contains(&RawEndpoint { source: "Note".into(), target: "Tag".into() }));
        assert!(m_tagged.endpoints.contains(&RawEndpoint { source: "Tag".into(), target: "Tag".into() }));
        assert!(merged.relations["wild"].endpoints.is_empty(), "archived wildcard endpoints must remain wildcard");

        // Also test reviving an archived field on an ACTIVE type (preserving widened kind, widening
        // optional/nullable `false -> true`, and checking `.rposition()` on duplicate archived names).
        let (c3, _) = CompiledSchema::compile(&merged, Some(&c2)).unwrap();
        let revive_field = RawSchema {
            types: BTreeMap::from([(
                "Note".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "kind".into(),
                        RawField {
                            kind: RawFieldKind::Enum { values: vec!["b".into()] },
                            optional: true,
                            nullable: true,
                        },
                    )]),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::new(),
        };
        let merged_f = merge_additive_schema(&c3, &revive_field).unwrap();
        assert_eq!(
            merged_f.types["Note"].fields["kind"].kind,
            RawFieldKind::Enum { values: vec!["a".into(), "b".into()] }
        );
        assert!(merged_f.types["Note"].fields["kind"].optional);
        assert!(merged_f.types["Note"].fields["kind"].nullable);

        // Verify `.rposition()` selects the LAST archived field when multiple archived FieldDefs share a name.
        let synthetic_td = TypeDef::new(
            TypeId(99),
            "Synthetic".into(),
            false,
            false,
            None,
            false,
            None,
            3,
            vec![
                FieldDef {
                    id: FieldId(1),
                    name: "dup".into(),
                    kind: FieldKind::String,
                    optional: false,
                    nullable: false,
                    archived: true,
                },
                FieldDef {
                    id: FieldId(2),
                    name: "dup".into(),
                    kind: FieldKind::Enum(vec!["x".into()]),
                    optional: false,
                    nullable: false,
                    archived: true,
                },
            ],
        );
        let rpos_res = check_archived_field_compatibility(
            &c3,
            "Synthetic",
            &synthetic_td,
            "dup",
            &RawField { kind: RawFieldKind::Enum { values: vec!["y".into()] }, optional: false, nullable: false },
            &|t| !t.archived,
        )
        .unwrap();
        assert_eq!(
            rpos_res.kind,
            RawFieldKind::Enum { values: vec!["x".into(), "y".into()] },
            ".rposition() must pick the latest archived FieldDef (Enum [x]), not the earlier String"
        );

        // 2. H11: `CompiledSchema::compile` rejects invalid index definitions.
        let base_fields = BTreeMap::from([
            ("a".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false }),
            ("b".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false }),
        ]);
        let check_bad_idx = |idx: RawIndex| {
            let raw = RawSchema {
                types: BTreeMap::from([(
                    "Doc".into(),
                    RawType {
                        fields: base_fields.clone(),
                        indexes: BTreeMap::from([("idx".into(), idx)]),
                        ..Default::default()
                    },
                )]),
                relations: BTreeMap::new(),
            };
            assert_eq!(CompiledSchema::compile(&raw, None).unwrap_err().code, ErrorCode::InvalidSchema);
        };
        // Duplicate fields in Value, Text, Trigram, Vector:
        check_bad_idx(RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["a".into(), "a".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        });
        check_bad_idx(RawIndex { kind: RawIndexKind::Text { fields: vec![("a".into(), 1), ("a".into(), 2)] } });
        check_bad_idx(RawIndex { kind: RawIndexKind::Trigram { fields: vec!["a".into(), "a".into()] } });
        check_bad_idx(RawIndex {
            kind: RawIndexKind::Vector { fields: vec!["a".into(), "a".into()], dims: 4, quantization: "sq8".into() },
        });
        // Text weight 0:
        check_bad_idx(RawIndex { kind: RawIndexKind::Text { fields: vec![("a".into(), 0)] } });
        // previewField maxBytes == 0 and > MAX_COVERING_PREVIEW_BYTES fail, while == MAX_COVERING_PREVIEW_BYTES succeeds!
        check_bad_idx(RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["a".into()],
                unique: false,
                store_ext_id: true,
                include: vec!["b".into()],
                preview_field: Some(("b".into(), 0)),
            },
        });
        check_bad_idx(RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["a".into()],
                unique: false,
                store_ext_id: true,
                include: vec!["b".into()],
                preview_field: Some(("b".into(), MAX_COVERING_PREVIEW_BYTES + 1)),
            },
        });
        let ok_preview = RawSchema {
            types: BTreeMap::from([(
                "Doc".into(),
                RawType {
                    fields: base_fields.clone(),
                    indexes: BTreeMap::from([(
                        "idx".into(),
                        RawIndex {
                            kind: RawIndexKind::Value {
                                fields: vec!["a".into()],
                                unique: false,
                                store_ext_id: true,
                                include: vec!["b".into()],
                                preview_field: Some(("b".into(), MAX_COVERING_PREVIEW_BYTES)),
                            },
                        },
                    )]),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::new(),
        };
        assert!(CompiledSchema::compile(&ok_preview, None).is_ok());
        // Text index with 257 fields fails, while 256 fields succeeds!
        let mut many_fields = BTreeMap::new();
        let mut text_256 = Vec::new();
        for i in 0..257 {
            let name = format!("f{i:03}");
            many_fields.insert(name.clone(), RawField { kind: RawFieldKind::String, optional: true, nullable: false });
            if i < 256 {
                text_256.push((name, 1));
            }
        }
        let mut text_257 = text_256.clone();
        text_257.push(("f256".into(), 1));
        let raw_256 = RawSchema {
            types: BTreeMap::from([(
                "Wide".into(),
                RawType {
                    fields: many_fields.clone(),
                    indexes: BTreeMap::from([(
                        "ft".into(),
                        RawIndex { kind: RawIndexKind::Text { fields: text_256 } },
                    )]),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::new(),
        };
        assert!(CompiledSchema::compile(&raw_256, None).is_ok());
        let raw_257 = RawSchema {
            types: BTreeMap::from([(
                "Wide".into(),
                RawType {
                    fields: many_fields,
                    indexes: BTreeMap::from([(
                        "ft".into(),
                        RawIndex { kind: RawIndexKind::Text { fields: text_257 } },
                    )]),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::new(),
        };
        assert_eq!(CompiledSchema::compile(&raw_257, None).unwrap_err().code, ErrorCode::InvalidSchema);
    }

    #[test]
    fn compiled_schema_lookup_o1_indexes_and_invalidates_on_rename() {
        let raw = RawSchema {
            types: BTreeMap::from([(
                "Doc".into(),
                RawType {
                    fields: BTreeMap::from([
                        ("title".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false }),
                        ("rank".into(), RawField { kind: RawFieldKind::Integer, optional: true, nullable: false }),
                    ]),
                    indexes: BTreeMap::from([(
                        "by_title".into(),
                        RawIndex {
                            kind: RawIndexKind::Value {
                                fields: vec!["title".into()],
                                unique: false,
                                store_ext_id: true,
                                include: vec![],
                                preview_field: None,
                            },
                        },
                    )]),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::from([(
                "LINKS".into(),
                RawRelation {
                    cardinality: Cardinality::ManyToMany,
                    acyclic: false,
                    weighted: false,
                    ..Default::default()
                },
            )]),
        };
        let (sc, _) = CompiledSchema::compile(&raw, None).unwrap();
        let tid = sc.type_by_name("Doc").unwrap().id;
        let fid = sc.type_by_id(tid).unwrap().field_by_name("title").unwrap().id;
        let iid = sc.indexes[0].id;
        let rid = sc.relation_by_name("LINKS").unwrap().id;

        // Warm the lazy O(1) lookup cache.
        assert_eq!(sc.type_by_id(tid).unwrap().name, "Doc");
        assert_eq!(sc.type_by_id(tid).unwrap().field_by_id(fid).unwrap().name, "title");
        assert_eq!(sc.index_by_id(iid).unwrap().name, "by_title");
        assert_eq!(sc.indexes_for_type(tid).map(|i| i.id).collect::<Vec<_>>(), vec![iid]);
        assert_eq!(sc.relation_by_id(rid).unwrap().name, "LINKS");

        // Rename type, field, and relation -> each must invalidate the cached lookup so old names
        // return None and new names resolve to the exact same IDs.
        let sc = sc.rename_type("Doc", "Note").unwrap();
        assert!(sc.type_by_name("Doc").is_none());
        assert_eq!(sc.type_by_name("Note").unwrap().id, tid);

        let sc = sc.rename_field("Note", "title", "heading").unwrap();
        assert!(sc.type_by_id(tid).unwrap().field_by_name("title").is_none());
        assert_eq!(sc.type_by_id(tid).unwrap().field_by_id(fid).unwrap().name, "heading");

        let mut sc = sc.rename_relation("LINKS", "REFS").unwrap();
        assert!(sc.relation_by_name("LINKS").is_none());
        assert_eq!(sc.relation_by_name("REFS").unwrap().id, rid);
        assert_eq!(sc.relation_by_name_any("REFS").unwrap().id, rid);
        assert_eq!(sc.relation_by_id(rid).unwrap().name, "REFS");

        // Direct in-place mutation + `invalidate_lookup()` refreshes a warmed `OnceLock`.
        assert_eq!(sc.type_by_name("Note").unwrap().id, tid);
        sc.types[0].name = "Article".into();
        sc.invalidate_lookup();
        assert!(sc.type_by_name("Note").is_none());
        assert_eq!(sc.type_by_name("Article").unwrap().id, tid);
    }

    #[test]
    fn merge_additive_schema_conflicts_report_path_and_declared_by() {
        let base = RawSchema {
            types: BTreeMap::from([(
                "Task".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "title".into(),
                        RawField { kind: RawFieldKind::String, optional: false, nullable: false },
                    )]),
                    indexes: BTreeMap::from([(
                        "by_title".into(),
                        RawIndex {
                            kind: RawIndexKind::Value {
                                fields: vec!["title".into()],
                                unique: false,
                                store_ext_id: true,
                                include: vec![],
                                preview_field: None,
                            },
                        },
                    )]),
                    declared_by: Some("core-pack".into()),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::from([(
                "BLOCKS".into(),
                RawRelation {
                    cardinality: Cardinality::ManyToMany,
                    acyclic: false,
                    weighted: false,
                    endpoints: vec![RawEndpoint { source: "Task".into(), target: "Task".into() }],
                    declared_by: Some("core-pack".into()),
                },
            )]),
        };
        let (compiled, _) = CompiledSchema::compile(&base, None).unwrap();

        // 1. Conflicting field kind populates `path` and `declared_by`.
        let field_conflict = RawSchema {
            types: BTreeMap::from([(
                "Task".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "title".into(),
                        RawField { kind: RawFieldKind::Integer, optional: false, nullable: false },
                    )]),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::new(),
        };
        let err = merge_additive_schema(&compiled, &field_conflict).unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSchema);
        assert_eq!(err.path.as_deref(), Some("types.Task.fields.title"));
        assert_eq!(err.declared_by.as_deref(), Some("core-pack"));

        // 2. Conflicting index definition populates `path` and `declared_by`.
        let idx_conflict = RawSchema {
            types: BTreeMap::from([(
                "Task".into(),
                RawType {
                    fields: BTreeMap::new(),
                    indexes: BTreeMap::from([(
                        "by_title".into(),
                        RawIndex {
                            kind: RawIndexKind::Value {
                                fields: vec!["title".into()],
                                unique: true,
                                store_ext_id: true,
                                include: vec![],
                                preview_field: None,
                            },
                        },
                    )]),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::new(),
        };
        let err = merge_additive_schema(&compiled, &idx_conflict).unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSchema);
        assert_eq!(err.path.as_deref(), Some("types.Task.indexes.by_title"));
        assert_eq!(err.declared_by.as_deref(), Some("core-pack"));

        // 3. Conflicting relation definition populates `path` and `declared_by`.
        let rel_conflict = RawSchema {
            types: BTreeMap::new(),
            relations: BTreeMap::from([(
                "BLOCKS".into(),
                RawRelation {
                    cardinality: Cardinality::OneToMany,
                    acyclic: false,
                    weighted: false,
                    endpoints: vec![RawEndpoint { source: "Task".into(), target: "Task".into() }],
                    declared_by: Some("other-pack".into()),
                },
            )]),
        };
        let err = merge_additive_schema(&compiled, &rel_conflict).unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSchema);
        assert_eq!(err.path.as_deref(), Some("relations.BLOCKS"));
        assert_eq!(err.declared_by.as_deref(), Some("core-pack"));

        // 4. Conflicting relation without `declared_by` leaves `declared_by: None` while keeping `path`.
        let bare = RawSchema {
            types: BTreeMap::from([(
                "Item".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "x".into(),
                        RawField { kind: RawFieldKind::String, optional: true, nullable: false },
                    )]),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::from([(
                "LINKS".into(),
                RawRelation {
                    cardinality: Cardinality::ManyToMany,
                    acyclic: false,
                    weighted: false,
                    endpoints: vec![],
                    declared_by: None,
                },
            )]),
        };
        let (compiled_bare, _) = CompiledSchema::compile(&bare, None).unwrap();
        let rel_conflict_bare = RawSchema {
            types: BTreeMap::new(),
            relations: BTreeMap::from([(
                "LINKS".into(),
                RawRelation {
                    cardinality: Cardinality::ManyToMany,
                    acyclic: true,
                    weighted: false,
                    endpoints: vec![],
                    declared_by: None,
                },
            )]),
        };
        let err = merge_additive_schema(&compiled_bare, &rel_conflict_bare).unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSchema);
        assert_eq!(err.path.as_deref(), Some("relations.LINKS"));
        assert_eq!(err.declared_by, None);

        // 5. H3 regression: unowned base type (`declared_by: None`) MUST NOT misattribute `declared_by`
        //    to the incoming caller when a field/index conflicts!
        let unowned_conflict = RawSchema {
            types: BTreeMap::from([(
                "Item".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "x".into(),
                        RawField { kind: RawFieldKind::Integer, optional: true, nullable: false },
                    )]),
                    declared_by: Some("incoming-pack".into()),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::new(),
        };
        let err = merge_additive_schema(&compiled_bare, &unowned_conflict).unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSchema);
        assert_eq!(err.path.as_deref(), Some("types.Item.fields.x"));
        assert_eq!(err.declared_by, None, "must not attribute unowned type conflict to incoming caller");

        // 6. M8 regression: reviving an archived type with conflicting `shortCode` or field populates `path` + `declared_by`!
        let mut with_short = base.clone();
        with_short.types.get_mut("Task").unwrap().short_code = Some("TSK".into());
        let (sc_with_short, _) = CompiledSchema::compile(&with_short, None).unwrap();
        let (sc_archived, _) = CompiledSchema::compile(&RawSchema::default(), Some(&sc_with_short)).unwrap();
        let bad_revive_sc = RawSchema {
            types: BTreeMap::from([(
                "Task".into(),
                RawType { short_code: Some("OTHER".into()), ..Default::default() },
            )]),
            relations: BTreeMap::new(),
        };
        let err = merge_additive_schema(&sc_archived, &bad_revive_sc).unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSchema);
        assert_eq!(err.path.as_deref(), Some("types.Task.shortCode"));
        assert_eq!(err.declared_by.as_deref(), Some("core-pack"));

        let bad_revive_field = RawSchema {
            types: BTreeMap::from([(
                "Task".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "title".into(),
                        RawField { kind: RawFieldKind::Integer, optional: false, nullable: false },
                    )]),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::new(),
        };
        let err = merge_additive_schema(&sc_archived, &bad_revive_field).unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSchema);
        assert_eq!(err.path.as_deref(), Some("types.Task.fields.title"));
        assert_eq!(err.declared_by.as_deref(), Some("core-pack"));
    }

    #[test]
    fn declared_names_obey_the_utf8_byte_limit_and_reserved_forms() {
        let at_limit = "é".repeat(MAX_DECLARED_NAME_LEN / 2);
        assert!(is_valid_declared_name(&at_limit));
        assert!(!is_valid_declared_name(&(at_limit + "x")));
        for invalid in ["", "a\0b", "__proto__"] {
            assert!(!is_valid_declared_name(invalid), "{invalid:?}");
        }
    }

    #[test]
    fn stage_c_compile_loaded_dump_archived_targets_short_codes_and_tamper_guards() {
        // 1. `is_valid_short_code` exact 64 vs 65 boundary + invalid patterns.
        assert!(is_valid_short_code(&"X".repeat(MAX_TYPE_NAME_LEN)));
        assert!(!is_valid_short_code(&"X".repeat(MAX_TYPE_NAME_LEN + 1)));
        assert!(!is_valid_short_code(""));
        assert!(!is_valid_short_code("A-B"));
        assert!(!is_valid_short_code("A\0B"));
        assert!(!is_valid_short_code("__proto__"));
        assert!(!is_valid_short_code("__deleted:1"));

        // 2. `merge_additive_schema` `partial_short_codes` duplicate detection + idempotent self-redeclare.
        let (empty_sc, _) = CompiledSchema::compile(&RawSchema::default(), None).unwrap();
        let dup_partial = RawSchema {
            types: BTreeMap::from([
                (
                    "Note".into(),
                    RawType {
                        fields: BTreeMap::from([(
                            "v".into(),
                            RawField { kind: RawFieldKind::String, optional: false, nullable: false },
                        )]),
                        short_code: Some("NT".into()),
                        ..Default::default()
                    },
                ),
                (
                    "Task".into(),
                    RawType {
                        fields: BTreeMap::from([(
                            "v".into(),
                            RawField { kind: RawFieldKind::String, optional: false, nullable: false },
                        )]),
                        short_code: Some("NT".into()),
                        ..Default::default()
                    },
                ),
            ]),
            relations: BTreeMap::new(),
        };
        let dup_err = merge_additive_schema(&empty_sc, &dup_partial).unwrap_err();
        assert_eq!(dup_err.code, ErrorCode::InvalidSchema);
        assert_eq!(dup_err.path.as_deref(), Some("types.Task.shortCode"));

        let note_partial = RawSchema {
            types: BTreeMap::from([(
                "Note".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "v".into(),
                        RawField { kind: RawFieldKind::String, optional: false, nullable: false },
                    )]),
                    short_code: Some("NT".into()),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::new(),
        };
        let merged1 = merge_additive_schema(&empty_sc, &note_partial).unwrap();
        let (sc_note, _) = CompiledSchema::compile(&merged1, None).unwrap();
        let merged2 = merge_additive_schema(&sc_note, &note_partial).unwrap();
        assert_eq!(merged2.types["Note"].short_code.as_deref(), Some("NT"));

        // 3. `preserve_archived_ref_targets` (`Ref` + `List<Ref>`), symmetric archived endpoints
        //    `[(TypeA, TypeB), (TypeB, TypeA)]`, active-to-active endpoint narrowing (`(TypeA, TypeC)`
        //    dropped!), wildcard `endpoints: []` widening, and `compile_loaded_dump` roundtrip!
        let v1_raw = RawSchema {
            types: BTreeMap::from([
                (
                    "TypeA".into(),
                    RawType {
                        fields: BTreeMap::from([
                            (
                                "ref_single".into(),
                                RawField {
                                    kind: RawFieldKind::Ref {
                                        to: vec!["TypeA".into(), "TypeB".into()],
                                        on_delete: OnDeletePolicy::AllowDangling,
                                    },
                                    optional: true,
                                    nullable: false,
                                },
                            ),
                            (
                                "ref_list".into(),
                                RawField {
                                    kind: RawFieldKind::List {
                                        of: Box::new(RawFieldKind::Ref {
                                            to: vec!["TypeA".into(), "TypeB".into()],
                                            on_delete: OnDeletePolicy::AllowDangling,
                                        }),
                                    },
                                    optional: true,
                                    nullable: false,
                                },
                            ),
                        ]),
                        ..Default::default()
                    },
                ),
                (
                    "TypeB".into(),
                    RawType {
                        fields: BTreeMap::from([(
                            "b".into(),
                            RawField { kind: RawFieldKind::String, optional: true, nullable: false },
                        )]),
                        ..Default::default()
                    },
                ),
                (
                    "TypeC".into(),
                    RawType {
                        fields: BTreeMap::from([(
                            "c".into(),
                            RawField { kind: RawFieldKind::String, optional: true, nullable: false },
                        )]),
                        ..Default::default()
                    },
                ),
            ]),
            relations: BTreeMap::from([(
                "Links".into(),
                RawRelation {
                    cardinality: Cardinality::ManyToMany,
                    acyclic: false,
                    weighted: false,
                    endpoints: vec![
                        RawEndpoint { source: "TypeA".into(), target: "TypeA".into() },
                        RawEndpoint { source: "TypeA".into(), target: "TypeB".into() },
                        RawEndpoint { source: "TypeB".into(), target: "TypeA".into() },
                        RawEndpoint { source: "TypeA".into(), target: "TypeC".into() },
                    ],
                    declared_by: None,
                },
            )]),
        };
        let (sc1, _) = CompiledSchema::compile(&v1_raw, None).unwrap();
        let tid_a = sc1.type_by_name("TypeA").unwrap().id;
        let tid_b = sc1.type_by_name("TypeB").unwrap().id;
        let tid_c = sc1.type_by_name("TypeC").unwrap().id;

        // Narrowing `ref_single.to` from `["TypeA", "TypeB"]` to `["TypeA"]` while `TypeB` is STILL
        // ACTIVE must be rejected with `InvalidSchema` (`preserve_archived_ref_targets` must not
        // preserve active targets!).
        let mut bad_active_narrow = v1_raw.clone();
        bad_active_narrow.types.get_mut("TypeA").unwrap().fields.insert(
            "ref_single".into(),
            RawField {
                kind: RawFieldKind::Ref { to: vec!["TypeA".into()], on_delete: OnDeletePolicy::AllowDangling },
                optional: true,
                nullable: false,
            },
        );
        assert_eq!(CompiledSchema::compile(&bad_active_narrow, Some(&sc1)).unwrap_err().code, ErrorCode::InvalidSchema);

        // Archive `TypeB` while keeping `TypeA` and `TypeC` active, and narrow `Links` from
        // `(TypeA, TypeC)` down to `[(TypeA, TypeA)]`.
        let v2_raw = RawSchema {
            types: BTreeMap::from([
                (
                    "TypeA".into(),
                    RawType {
                        fields: BTreeMap::from([
                            (
                                "ref_single".into(),
                                RawField {
                                    kind: RawFieldKind::Ref {
                                        to: vec!["TypeA".into()],
                                        on_delete: OnDeletePolicy::AllowDangling,
                                    },
                                    optional: true,
                                    nullable: false,
                                },
                            ),
                            (
                                "ref_list".into(),
                                RawField {
                                    kind: RawFieldKind::List {
                                        of: Box::new(RawFieldKind::Ref {
                                            to: vec!["TypeA".into()],
                                            on_delete: OnDeletePolicy::AllowDangling,
                                        }),
                                    },
                                    optional: true,
                                    nullable: false,
                                },
                            ),
                        ]),
                        ..Default::default()
                    },
                ),
                ("TypeC".into(), v1_raw.types["TypeC"].clone()),
            ]),
            relations: BTreeMap::from([(
                "Links".into(),
                RawRelation {
                    cardinality: Cardinality::ManyToMany,
                    acyclic: false,
                    weighted: false,
                    endpoints: vec![RawEndpoint { source: "TypeA".into(), target: "TypeA".into() }],
                    declared_by: None,
                },
            )]),
        };
        let (sc2, _) = CompiledSchema::compile(&v2_raw, Some(&sc1)).unwrap();
        let td_a = sc2.type_by_name("TypeA").unwrap();
        assert_eq!(
            td_a.field_by_name("ref_single").unwrap().kind,
            FieldKind::Ref { to: vec![tid_a, tid_b], on_delete: OnDeletePolicy::AllowDangling }
        );
        assert_eq!(
            td_a.field_by_name("ref_list").unwrap().kind,
            FieldKind::List(Box::new(FieldKind::Ref {
                to: vec![tid_a, tid_b],
                on_delete: OnDeletePolicy::AllowDangling,
            }))
        );
        let links2 = sc2.relation_by_name("Links").unwrap();
        assert!(links2.endpoints.contains(&(tid_a, tid_a)));
        assert!(links2.endpoints.contains(&(tid_a, tid_b)));
        assert!(links2.endpoints.contains(&(tid_b, tid_a)));
        assert!(
            !links2.endpoints.contains(&(tid_a, tid_c)),
            "active-to-active endpoint (TypeA, TypeC) must NOT be preserved when narrowed away"
        );

        // `to_raw_schema` (`include_archived: false`) filters out archived `TypeB`:
        // Keep active `"TypeC"` (and duplicate archived `"TypeB"` / `(TypeA, TypeB)`) in `full_exported`
        // so `compile_loaded_dump` verifies that ONLY archived targets/endpoints are unioned (and
        // deduplicated) without re-adding narrowed-away active `"TypeC"`!
        let active_exported = sc2.to_raw_schema();
        let mut full_exported = v1_raw.clone();
        if let RawFieldKind::Ref { to, .. } =
            &mut full_exported.types.get_mut("TypeA").unwrap().fields.get_mut("ref_single").unwrap().kind
        {
            to.push("TypeB".into());
            to.push("TypeC".into());
        }
        full_exported
            .relations
            .get_mut("Links")
            .unwrap()
            .endpoints
            .push(RawEndpoint { source: "TypeA".into(), target: "TypeB".into() });
        assert_eq!(
            active_exported.relations["Links"].endpoints,
            vec![RawEndpoint { source: "TypeA".into(), target: "TypeA".into() }]
        );

        // `compile_loaded_dump` re-assembles `[tid_a, tid_b]` on both `ref_single` and `ref_list`
        // and `[(tid_a, tid_a), (tid_a, tid_b), (tid_b, tid_a)]` on `Links` (without `(tid_a, tid_c)`!),
        // plus retired fields (including 156 B boundary, SetNull optional/nullable variants, and
        // duplicate-name skip).
        let ok_156 = format!("__archived_{}", "x".repeat(MAX_SYNTHETIC_ARCHIVED_NAME_LEN - "__archived_".len()));
        assert_eq!(ok_156.len(), MAX_SYNTHETIC_ARCHIVED_NAME_LEN);
        let retired_defs = vec![
            (
                "TypeA".into(),
                ok_156.clone(),
                RawField {
                    kind: RawFieldKind::Ref { to: vec!["TypeB".into()], on_delete: OnDeletePolicy::SetNull },
                    optional: true,
                    nullable: false,
                },
            ),
            (
                "TypeA".into(),
                "__archived_setnull_nullable".into(),
                RawField {
                    kind: RawFieldKind::Ref { to: vec!["TypeB".into()], on_delete: OnDeletePolicy::SetNull },
                    optional: false,
                    nullable: true,
                },
            ),
            // Duplicate retired field name must be skipped without duplicating `FieldDef`:
            (
                "TypeA".into(),
                "__archived_setnull_nullable".into(),
                RawField {
                    kind: RawFieldKind::Ref { to: vec!["TypeB".into()], on_delete: OnDeletePolicy::SetNull },
                    optional: false,
                    nullable: true,
                },
            ),
        ];
        let (reloaded, _) = CompiledSchema::compile_loaded_dump(
            &active_exported,
            &full_exported,
            &["TypeB".into()],
            &BTreeMap::from([("TypeB".into(), vec!["b".into()])]),
            &retired_defs,
        )
        .unwrap();
        let r_a = reloaded.type_by_name("TypeA").unwrap();
        let r_b = reloaded.type_by_name_any("TypeB").unwrap();
        assert!(r_b.archived);
        assert!(r_b.fields().iter().find(|f| f.name == "b").unwrap().archived);
        assert_eq!(
            r_a.field_by_name("ref_single").unwrap().kind,
            FieldKind::Ref { to: vec![r_a.id, r_b.id], on_delete: OnDeletePolicy::AllowDangling }
        );
        assert_eq!(
            r_a.field_by_name("ref_list").unwrap().kind,
            FieldKind::List(Box::new(FieldKind::Ref {
                to: vec![r_a.id, r_b.id],
                on_delete: OnDeletePolicy::AllowDangling,
            }))
        );
        assert_eq!(r_a.fields().iter().filter(|f| f.name == "__archived_setnull_nullable").count(), 1);
        let r_links = reloaded.relation_by_name("Links").unwrap();
        assert_eq!(r_links.endpoints.len(), 3);

        // Widening `Links` to wildcard `endpoints: []` must remain `[]` in both `compile` and `compile_loaded_dump`!
        let mut wildcard_active = active_exported.clone();
        wildcard_active.relations.get_mut("Links").unwrap().endpoints.clear();
        let (sc_wild, _) = CompiledSchema::compile(&wildcard_active, Some(&sc2)).unwrap();
        assert!(sc_wild.relation_by_name("Links").unwrap().endpoints.is_empty());
        let (wild_loaded, _) = CompiledSchema::compile_loaded_dump(
            &wildcard_active,
            &full_exported,
            &["TypeB".into()],
            &BTreeMap::new(),
            &[],
        )
        .unwrap();
        assert!(wild_loaded.relation_by_name("Links").unwrap().endpoints.is_empty());

        // 4. `compile_loaded_dump` validation guards (`HIGH-1` tampered `active_raw` + `archived_types` + `retired_defs`):
        // (a) `archived_types` contains an active type or a ghost type missing from `full_raw`:
        assert_eq!(
            CompiledSchema::compile_loaded_dump(
                &active_exported,
                &full_exported,
                &["TypeA".into()],
                &BTreeMap::new(),
                &[],
            )
            .unwrap_err()
            .code,
            ErrorCode::InvalidSchema
        );
        assert_eq!(
            CompiledSchema::compile_loaded_dump(
                &active_exported,
                &full_exported,
                &["Ghost".into()],
                &BTreeMap::new(),
                &[],
            )
            .unwrap_err()
            .code,
            ErrorCode::InvalidSchema
        );
        // (b) `retired_defs` invalid names, unknown type, and non-optional/non-nullable `SetNull`:
        let too_long_157 = format!("{ok_156}y");
        for bad_retired in ["not_archived", &too_long_157, "__archived_bad\0name"] {
            assert_eq!(
                CompiledSchema::compile_loaded_dump(
                    &active_exported,
                    &full_exported,
                    &["TypeB".into()],
                    &BTreeMap::new(),
                    &[(
                        "TypeA".into(),
                        bad_retired.into(),
                        RawField { kind: RawFieldKind::String, optional: true, nullable: false },
                    )],
                )
                .unwrap_err()
                .code,
                ErrorCode::InvalidSchema
            );
        }
        assert_eq!(
            CompiledSchema::compile_loaded_dump(
                &active_exported,
                &full_exported,
                &["TypeB".into()],
                &BTreeMap::new(),
                &[(
                    "UnknownType".into(),
                    "__archived_x".into(),
                    RawField { kind: RawFieldKind::String, optional: true, nullable: false },
                )],
            )
            .unwrap_err()
            .code,
            ErrorCode::UnknownType
        );
        assert_eq!(
            CompiledSchema::compile_loaded_dump(
                &active_exported,
                &full_exported,
                &["TypeB".into()],
                &BTreeMap::new(),
                &[(
                    "TypeA".into(),
                    "__archived_bad_setnull".into(),
                    RawField {
                        kind: RawFieldKind::Ref { to: vec!["TypeB".into()], on_delete: OnDeletePolicy::SetNull },
                        optional: false,
                        nullable: false,
                    },
                )],
            )
            .unwrap_err()
            .code,
            ErrorCode::InvalidSchema
        );
        // (c) `HIGH-1`: Tampered `active_raw` referencing archived `TypeB`, archived field, or archived relation!
        let mut tampered_ref = active_exported.clone();
        tampered_ref.types.get_mut("TypeA").unwrap().fields.insert(
            "only_arch".into(),
            RawField {
                kind: RawFieldKind::Ref { to: vec!["TypeB".into()], on_delete: OnDeletePolicy::AllowDangling },
                optional: true,
                nullable: false,
            },
        );
        assert_eq!(
            CompiledSchema::compile_loaded_dump(
                &tampered_ref,
                &full_exported,
                &["TypeB".into()],
                &BTreeMap::new(),
                &[]
            )
            .unwrap_err()
            .code,
            ErrorCode::InvalidSchema
        );

        let mut tampered_rel = active_exported.clone();
        tampered_rel.relations.insert(
            "OnlyArchRel".into(),
            RawRelation {
                cardinality: Cardinality::ManyToMany,
                acyclic: false,
                weighted: false,
                endpoints: vec![RawEndpoint { source: "TypeA".into(), target: "TypeB".into() }],
                declared_by: None,
            },
        );
        assert_eq!(
            CompiledSchema::compile_loaded_dump(
                &tampered_rel,
                &full_exported,
                &["TypeB".into()],
                &BTreeMap::new(),
                &[]
            )
            .unwrap_err()
            .code,
            ErrorCode::InvalidSchema
        );

        let mut full_with_arch_artifacts = full_exported.clone();
        full_with_arch_artifacts
            .types
            .get_mut("TypeA")
            .unwrap()
            .fields
            .insert("arch_field".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false });
        full_with_arch_artifacts.relations.insert(
            "ArchRel".into(),
            RawRelation {
                cardinality: Cardinality::ManyToMany,
                acyclic: false,
                weighted: false,
                endpoints: vec![RawEndpoint { source: "TypeA".into(), target: "TypeA".into() }],
                declared_by: None,
            },
        );
        let mut tampered_idx = active_exported.clone();
        tampered_idx.types.get_mut("TypeA").unwrap().indexes.insert(
            "bad_idx".into(),
            RawIndex {
                kind: RawIndexKind::Value {
                    fields: vec!["arch_field".into()],
                    unique: false,
                    store_ext_id: true,
                    include: vec![],
                    preview_field: None,
                },
            },
        );
        assert_eq!(
            CompiledSchema::compile_loaded_dump(
                &tampered_idx,
                &full_with_arch_artifacts,
                &["TypeB".into()],
                &BTreeMap::new(),
                &[],
            )
            .unwrap_err()
            .code,
            ErrorCode::InvalidSchema
        );

        let mut tampered_rank = active_exported.clone();
        tampered_rank.types.get_mut("TypeA").unwrap().indexes.insert(
            "bad_rank".into(),
            RawIndex { kind: RawIndexKind::Rank { relations: vec!["ArchRel".into()], weighted: false } },
        );
        assert_eq!(
            CompiledSchema::compile_loaded_dump(
                &tampered_rank,
                &full_with_arch_artifacts,
                &["TypeB".into()],
                &BTreeMap::new(),
                &[],
            )
            .unwrap_err()
            .code,
            ErrorCode::InvalidSchema
        );
    }

    fn raw_schema(json: serde_json::Value) -> RawSchema {
        serde_json::from_value(json).unwrap()
    }

    fn field_def(id: u16, name: &str, kind: FieldKind, archived: bool) -> FieldDef {
        FieldDef { id: FieldId(id), name: name.into(), kind, optional: true, nullable: false, archived }
    }

    fn type_def(id: u16, name: &str, fields: Vec<FieldDef>) -> TypeDef {
        let next = fields.iter().map(|f| f.id.0).max().unwrap_or(0).saturating_add(1);
        TypeDef::new(TypeId(id), name.into(), false, false, None, false, None, next, fields)
    }

    fn schema_of(types: Vec<TypeDef>) -> CompiledSchema {
        CompiledSchema::from_parts(1, types.len() as u16 + 1, 1, 1, types, Vec::new(), Vec::new())
    }

    #[test]
    fn an_index_definition_may_leave_out_what_has_a_default() {
        let index = |json: serde_json::Value| serde_json::from_value::<RawIndex>(json).unwrap().kind;
        let RawIndexKind::Vector { quantization, .. } =
            index(serde_json::json!({ "kind": "vector", "fields": ["body"], "dims": 4 }))
        else {
            panic!("a vector index");
        };
        assert_eq!(quantization, "sq8");

        for (given, stores_ids) in [(None, true), (Some(true), true), (Some(false), false)] {
            let mut value = serde_json::json!({ "kind": "value", "fields": ["title"] });
            let mut order = serde_json::json!({ "kind": "order", "field": "title", "locale": "en" });
            if let Some(given) = given {
                value["store_ext_id"] = given.into();
                order["store_ext_id"] = given.into();
            }
            assert!(matches!(index(value), RawIndexKind::Value { store_ext_id, .. } if store_ext_id == stores_ids));
            assert!(matches!(index(order), RawIndexKind::Order { store_ext_id, .. } if store_ext_id == stores_ids));
        }
    }

    #[test]
    fn only_several_types_need_a_shared_binding_for_a_field_name() {
        let doc = type_def(1, "Doc", vec![field_def(1, "title", FieldKind::String, false)]);
        let alone = schema_of(vec![doc.clone()]);
        assert_eq!(alone.query_field("title"), None);

        let task =
            vec![field_def(1, "due", FieldKind::Integer, false), field_def(2, "title", FieldKind::String, false)];
        let both = schema_of(vec![doc, type_def(2, "Task", task)]);
        let title = both.query_field("title").unwrap();
        assert!(both.is_query_binding(title));
        assert_eq!(both.physical_field(TypeId(1), title), Some(FieldId(1)));
        assert_eq!(both.physical_field(TypeId(2), title), Some(FieldId(2)));
    }

    #[test]
    fn shared_bindings_never_reach_down_to_a_stored_field_id() {
        // Two IDs are free above the highest stored one, so the third name gets none.
        let highest = u16::MAX - 3;
        let wide = type_def(1, "Wide", vec![field_def(highest, "a", FieldKind::String, false)]);
        let rest = ["b", "c"].iter().enumerate().map(|(i, n)| field_def(i as u16 + 1, n, FieldKind::String, false));
        let schema = schema_of(vec![wide, type_def(2, "Rest", rest.collect())]);
        assert_eq!(
            ["a", "b", "c"].map(|n| schema.query_field(n)),
            [Some(FieldId(65_534)), Some(FieldId(65_533)), None]
        );
        assert!(!schema.is_query_binding(FieldId(highest)));
        assert_eq!(schema.physical_field(TypeId(1), FieldId(highest)), Some(FieldId(highest)));
    }

    #[test]
    fn a_shared_binding_projects_the_field_that_each_type_shows_by_that_name() {
        let text = || FieldKind::String;
        let doc = vec![field_def(1, "title", text(), false), field_def(2, "note", text(), true)];
        let task = vec![field_def(1, "note", text(), false), field_def(2, "title", text(), false)];
        let (doc, task) = (type_def(1, "Doc", doc), type_def(2, "Task", task));
        let schema = schema_of(vec![doc.clone(), task]);
        let projected = |schema: &CompiledSchema, field: FieldId| {
            let mut mask = FieldMask::empty();
            mask.insert(field);
            [(1, 1), (1, 2), (2, 1), (2, 2)].map(|(ty, slot)| schema.projects_field(TypeId(ty), &mask, FieldId(slot)))
        };
        assert_eq!(projected(&schema, schema.query_field("title").unwrap()), [true, false, false, true]);
        // Doc has dropped its `note`, but its rows go on showing the values.
        let note = schema.query_field("note").unwrap();
        assert_eq!(projected(&schema, note), [false, true, true, false]);
        assert_eq!([1, 2].map(|ty| schema.physical_field(TypeId(ty), note)), [Some(FieldId(2)), Some(FieldId(1))]);
        // A stored ID selects itself, whatever the type calls it.
        assert_eq!(projected(&schema, FieldId(2)), [false, true, false, true]);
        assert_eq!(projected(&schema_of(vec![doc]), FieldId(2)), [false, true, false, true]);
    }

    #[test]
    fn set_null_needs_a_field_that_may_be_absent_or_null() {
        for (optional, nullable) in [(false, false), (true, false), (false, true), (true, true)] {
            let raw = raw_schema(serde_json::json!({ "types": { "Doc": { "fields": { "parent": {
                "type": "ref", "to": ["Doc"], "on_delete": "setNull", "optional": optional, "nullable": nullable,
            } } } } }));
            let compiled = CompiledSchema::compile(&raw, None);
            assert_eq!(compiled.is_ok(), optional || nullable, "optional {optional}, nullable {nullable}");
        }
    }

    #[test]
    fn a_live_field_is_found_before_an_archived_one_of_the_same_name() {
        let kinds = [FieldKind::String, FieldKind::Integer, FieldKind::String];
        let fields = kinds.into_iter().zip(1..).map(|(kind, id)| field_def(id, "note", kind, id != 2)).collect();
        let prev = schema_of(vec![type_def(1, "Doc", fields)]);
        let raw = raw_schema(serde_json::json!({
            "types": { "Doc": { "fields": { "note": { "type": "integer", "optional": true } } } }
        }));
        let (next, _) = CompiledSchema::compile(&raw, Some(&prev)).unwrap();
        assert_eq!(next.types[0].fields(), prev.types[0].fields());
    }

    #[test]
    fn a_retired_field_gets_a_name_that_no_restored_one_has() {
        // Loading a dump numbers the fields anew, so a name with another field's old ID in it can already be there.
        let doc = |kind: Option<&str>| {
            let fields = kind.map(|kind| ("x", serde_json::json!({ "type": kind, "optional": true })));
            raw_schema(serde_json::json!({ "types": { "Doc": { "fields": BTreeMap::from_iter(fields) } } }))
        };
        let integer = doc(Some("integer"));
        let retired = RawField { kind: RawFieldKind::String, optional: true, nullable: false };
        let retired = [("Doc".into(), "__archived_1_x".into(), retired)];
        let (loaded, _) =
            CompiledSchema::compile_loaded_dump(&integer, &integer, &[], &BTreeMap::new(), &retired).unwrap();
        let (dropped, _) = CompiledSchema::compile(&doc(None), Some(&loaded)).unwrap();
        let (returned, _) = CompiledSchema::compile(&doc(Some("boolean")), Some(&dropped)).unwrap();
        let fields: Vec<_> =
            returned.types[0].fields().iter().map(|f| (f.id.0, f.name.as_str(), f.kind.clone(), f.archived)).collect();
        assert_eq!(
            fields,
            [
                (1, "__archived_1_1_x", FieldKind::Integer, true),
                (2, "__archived_1_x", FieldKind::String, true),
                (3, "x", FieldKind::Boolean, false),
            ]
        );
    }

    #[test]
    fn index_limits_hold_at_below_and_above_the_boundary() {
        let names: Vec<String> = (0..MAX_COVERING_INCLUDE_FIELDS + 1).map(|i| format!("f{i:02}")).collect();
        let mut fields = serde_json::Map::from_iter([("key".into(), serde_json::json!({ "type": "string" }))]);
        fields.extend(names.iter().map(|name| (name.clone(), serde_json::json!({ "type": "string" }))));
        let compile = |index: serde_json::Value| {
            let types = serde_json::json!({ "Doc": { "fields": fields, "indexes": { "i": index } } });
            CompiledSchema::compile(&raw_schema(serde_json::json!({ "types": types })), None)
        };
        let accepts = |index: serde_json::Value, reason: &str| match compile(index) {
            Ok(_) => true,
            Err(err) => {
                assert_eq!(err.code, ErrorCode::InvalidSchema);
                assert!(err.message.contains(reason), "{err}");
                false
            }
        };

        for (count, fits) in [(0, true), (1, true), (63, true), (64, true), (65, false)] {
            let index = serde_json::json!({ "kind": "value", "fields": ["key"], "include": names[..count] });
            assert_eq!(accepts(index, "covering include list length"), fits, "{count} included fields");
        }
        // Included values are read together with the ID, and an index without them may leave the ID out.
        for (count, fits) in [(0, true), (1, false)] {
            let index = serde_json::json!({
                "kind": "value", "fields": ["key"], "include": names[..count], "store_ext_id": false,
            });
            assert_eq!(accepts(index, "requires storeExtId: true"), fits, "{count} included fields without the ID");
        }
        for (len, fits) in [(0, false), (1, true), (63, true), (64, true), (65, false)] {
            let index = serde_json::json!({ "kind": "order", "field": "key", "locale": "x".repeat(len) });
            assert_eq!(accepts(index, "locale"), fits, "a locale of {len} bytes");
        }
        for (dims, fits) in [(0, false), (1, true), (16_383, true), (16_384, true), (16_385, false)] {
            let index = serde_json::json!({ "kind": "vector", "fields": ["key"], "dims": dims });
            assert_eq!(accepts(index, "dims must be 1..=16384"), fits, "{dims} dimensions");
        }
    }

    #[test]
    fn declaring_again_adds_to_a_type_and_never_takes_away() {
        let base = raw_schema(serde_json::json!({ "types": {
            "Doc": { "fields": {
                "owner": { "type": "ref", "to": ["User"], "on_delete": "setNull", "optional": true },
                "tags": { "type": "list", "of": { "type": "enum", "values": ["a", "b"] } },
                "plain": { "type": "string" },
                "both": { "type": "string", "optional": true, "nullable": true },
            } },
            "Kept": { "changeOrder": true, "additionalFields": true },
            "User": {}, "Team": {},
        } }));
        let (compiled, _) = CompiledSchema::compile(&base, None).unwrap();
        let declare = |json: serde_json::Value| merge_additive_schema(&compiled, &raw_schema(json));

        let merged = declare(serde_json::json!({ "types": {
            "Doc": { "changeOrder": true, "additionalFields": true, "fields": {
                "owner": { "type": "ref", "to": ["Team"], "on_delete": "setNull", "optional": true },
                "tags": { "type": "list", "of": { "type": "enum", "values": ["b", "c"] } },
                "plain": { "type": "string", "optional": true, "nullable": true },
                "both": { "type": "string", "optional": true, "nullable": true },
            } },
            "Kept": {},
        } }))
        .unwrap();
        let expected = raw_schema(serde_json::json!({ "types": {
            "Doc": { "changeOrder": true, "additionalFields": true, "fields": {
                "owner": { "type": "ref", "to": ["User", "Team"], "on_delete": "setNull", "optional": true },
                "tags": { "type": "list", "of": { "type": "enum", "values": ["a", "b", "c"] } },
                "plain": { "type": "string", "optional": true, "nullable": true },
                "both": { "type": "string", "optional": true, "nullable": true },
            } },
            "Kept": { "changeOrder": true, "additionalFields": true },
            "User": {}, "Team": {},
        } }));
        assert_eq!(merged, expected);

        // Another policy would change what deleting a user does, also when the targets are the same.
        for policy in ["restrict", "allowDangling"] {
            let owner = serde_json::json!({ "type": "ref", "to": ["User"], "on_delete": policy, "optional": true });
            let err = declare(serde_json::json!({ "types": { "Doc": { "fields": { "owner": owner } } } })).unwrap_err();
            assert_eq!((err.code, err.path.as_deref()), (ErrorCode::InvalidSchema, Some("types.Doc.fields.owner")));
        }
    }

    #[test]
    fn a_dropped_field_returns_as_lenient_as_it_was() {
        let note = |json: serde_json::Value| {
            raw_schema(serde_json::json!({ "types": { "Doc": { "fields": { "note": json } } } }))
        };
        let empty = raw_schema(serde_json::json!({ "types": { "Doc": {} } }));
        for (was_optional, was_nullable) in [(false, false), (true, false), (false, true), (true, true)] {
            let was = note(serde_json::json!({ "type": "string", "optional": was_optional, "nullable": was_nullable }));
            let (declared, _) = CompiledSchema::compile(&was, None).unwrap();
            let (dropped, _) = CompiledSchema::compile(&empty, Some(&declared)).unwrap();
            for (optional, nullable) in [(false, false), (true, false), (false, true), (true, true)] {
                let now = note(serde_json::json!({ "type": "string", "optional": optional, "nullable": nullable }));
                let merged = merge_additive_schema(&dropped, &now);
                let tightens = (was_optional && !optional) || (was_nullable && !nullable);
                let case = format!("was ({was_optional}, {was_nullable}), now ({optional}, {nullable})");
                match merged {
                    Ok(merged) => assert!(!tightens && merged == now, "{case}"),
                    Err(err) => assert!(tightens && err.code == ErrorCode::InvalidSchema, "{case}: {err}"),
                }
            }
        }
    }
}
