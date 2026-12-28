use super::*;

mod strict;

pub(super) use self::strict::no_other_keys;
pub use self::strict::{parse_query_spec, parse_schema, unknown_key};

// ---------------------------------------------------------------------------
// Schema Protocol Types (TS + JSON Schema)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS, JsonSchema))]
#[serde(rename_all = "camelCase")]
pub enum ProtocolOnDelete {
    #[default]
    Restrict,
    SetNull,
    AllowDangling,
}

impl From<ProtocolOnDelete> for OnDeletePolicy {
    fn from(p: ProtocolOnDelete) -> Self {
        match p {
            ProtocolOnDelete::Restrict => Self::Restrict,
            ProtocolOnDelete::SetNull => Self::SetNull,
            ProtocolOnDelete::AllowDangling => Self::AllowDangling,
        }
    }
}

impl From<OnDeletePolicy> for ProtocolOnDelete {
    fn from(p: OnDeletePolicy) -> Self {
        match p {
            OnDeletePolicy::Restrict => Self::Restrict,
            OnDeletePolicy::SetNull => Self::SetNull,
            OnDeletePolicy::AllowDangling => Self::AllowDangling,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS, JsonSchema))]
#[serde(tag = "type", rename_all = "camelCase", rename_all_fields = "camelCase", deny_unknown_fields)]
pub enum FieldSpec {
    #[serde(deserialize_with = "no_other_keys")]
    String,
    #[serde(deserialize_with = "no_other_keys")]
    Number,
    #[serde(deserialize_with = "no_other_keys")]
    Integer,
    #[serde(deserialize_with = "no_other_keys")]
    Int64,
    #[serde(deserialize_with = "no_other_keys")]
    Boolean,
    #[serde(deserialize_with = "no_other_keys")]
    Bytes,
    #[serde(deserialize_with = "no_other_keys")]
    Timestamp,
    Enum {
        values: Vec<String>,
    },
    Ref {
        to: Vec<String>,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(as = "Option<ProtocolOnDelete>", optional))]
        on_delete: ProtocolOnDelete,
    },
    List {
        of: Box<FieldSpec>,
    },
    #[serde(deserialize_with = "no_other_keys")]
    Object,
    #[serde(deserialize_with = "no_other_keys")]
    Any,
}

// Read by hand (`strict.rs`): serde cannot refuse unknown keys next to `flatten`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "codegen", derive(TS, JsonSchema), schemars(deny_unknown_fields))]
#[serde(rename_all = "camelCase")]
pub struct FieldDefinition {
    #[serde(flatten)]
    pub kind: FieldSpec,
    #[serde(default)]
    #[cfg_attr(feature = "codegen", ts(as = "Option<bool>", optional))]
    pub optional: bool,
    #[serde(default)]
    #[cfg_attr(feature = "codegen", ts(as = "Option<bool>", optional))]
    pub nullable: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS, JsonSchema))]
#[serde(tag = "kind", rename_all = "camelCase", rename_all_fields = "camelCase", deny_unknown_fields)]
pub enum IndexDefinition {
    Value {
        fields: Vec<String>,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(as = "Option<bool>", optional))]
        unique: bool,
        #[serde(default = "default_true")]
        #[cfg_attr(feature = "codegen", ts(as = "Option<bool>", optional))]
        store_ext_id: bool,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        #[cfg_attr(feature = "codegen", ts(as = "Option<Vec<String>>", optional))]
        include: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[cfg_attr(feature = "codegen", ts(optional))]
        preview_field: Option<(String, u16)>,
    },
    Order {
        field: String,
        locale: String,
        #[serde(default = "default_true")]
        #[cfg_attr(feature = "codegen", ts(as = "Option<bool>", optional))]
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
        #[cfg_attr(feature = "codegen", ts(as = "Option<String>", optional))]
        quantization: String,
    },
    Rank {
        relations: Vec<String>,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(as = "Option<bool>", optional))]
        weighted: bool,
    },
}

pub(super) fn default_true() -> bool {
    true
}

pub(super) fn default_vec_quant() -> String {
    "sq8".to_owned()
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS, JsonSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TypeDefinition {
    #[serde(default)]
    #[cfg_attr(feature = "codegen", ts(as = "Option<BTreeMap<String, FieldDefinition>>", optional))]
    pub fields: BTreeMap<String, FieldDefinition>,
    #[serde(default)]
    #[cfg_attr(feature = "codegen", ts(as = "Option<BTreeMap<String, IndexDefinition>>", optional))]
    pub indexes: BTreeMap<String, IndexDefinition>,
    #[serde(default)]
    #[cfg_attr(feature = "codegen", ts(as = "Option<bool>", optional))]
    pub additional_fields: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "codegen", ts(optional))]
    pub short_code: Option<String>,
    #[serde(default)]
    #[cfg_attr(feature = "codegen", ts(as = "Option<bool>", optional))]
    pub change_order: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "codegen", ts(optional))]
    pub declared_by: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS, JsonSchema))]
#[serde(rename_all = "camelCase")]
pub enum ProtocolCardinality {
    #[default]
    ManyToMany,
    ManyToOne,
    OneToMany,
    OneToOne,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS, JsonSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RelationEndpoint {
    pub source: String,
    pub target: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS, JsonSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RelationDefinition {
    #[serde(default)]
    #[cfg_attr(feature = "codegen", ts(as = "Option<ProtocolCardinality>", optional))]
    pub cardinality: ProtocolCardinality,
    #[serde(default)]
    #[cfg_attr(feature = "codegen", ts(as = "Option<bool>", optional))]
    pub acyclic: bool,
    #[serde(default)]
    #[cfg_attr(feature = "codegen", ts(as = "Option<bool>", optional))]
    pub weighted: bool,
    #[serde(default)]
    #[cfg_attr(feature = "codegen", ts(as = "Option<Vec<RelationEndpoint>>", optional))]
    pub endpoints: Vec<RelationEndpoint>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "codegen", ts(optional))]
    pub declared_by: Option<String>,
}

/// Top-level elmdb schema definition (exported to TS & JSON Schema).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS, JsonSchema))]
#[cfg_attr(feature = "codegen", ts(export))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Schema {
    #[serde(rename = "$schema", default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "codegen", ts(optional))]
    pub dollar_schema: Option<String>,
    #[serde(default)]
    #[cfg_attr(feature = "codegen", ts(as = "Option<BTreeMap<String, TypeDefinition>>", optional))]
    pub types: BTreeMap<String, TypeDefinition>,
    #[serde(default)]
    #[cfg_attr(feature = "codegen", ts(as = "Option<BTreeMap<String, RelationDefinition>>", optional))]
    pub relations: BTreeMap<String, RelationDefinition>,
}

impl From<&FieldSpec> for RawFieldKind {
    fn from(s: &FieldSpec) -> Self {
        match s {
            FieldSpec::String => Self::String,
            FieldSpec::Number => Self::Number,
            FieldSpec::Integer => Self::Integer,
            FieldSpec::Int64 => Self::Int64,
            FieldSpec::Boolean => Self::Boolean,
            FieldSpec::Bytes => Self::Bytes,
            FieldSpec::Timestamp => Self::Timestamp,
            FieldSpec::Enum { values } => Self::Enum { values: values.clone() },
            FieldSpec::Ref { to, on_delete } => Self::Ref { to: to.clone(), on_delete: (*on_delete).into() },
            FieldSpec::List { of } => Self::List { of: Box::new(RawFieldKind::from(of.as_ref())) },
            FieldSpec::Object => Self::Object,
            FieldSpec::Any => Self::Any,
        }
    }
}

impl From<&Schema> for RawSchema {
    fn from(s: &Schema) -> Self {
        let mut types = BTreeMap::new();
        for (tname, tdef) in &s.types {
            let fields = tdef
                .fields
                .iter()
                .map(|(fnm, fdef)| {
                    (
                        fnm.clone(),
                        RawField { kind: (&fdef.kind).into(), optional: fdef.optional, nullable: fdef.nullable },
                    )
                })
                .collect();
            let indexes = tdef
                .indexes
                .iter()
                .map(|(inm, idef)| {
                    let kind = match idef {
                        IndexDefinition::Value { fields, unique, store_ext_id, include, preview_field } => {
                            RawIndexKind::Value {
                                fields: fields.clone(),
                                unique: *unique,
                                store_ext_id: *store_ext_id,
                                include: include.clone(),
                                preview_field: preview_field.clone(),
                            }
                        }
                        IndexDefinition::Order { field, locale, store_ext_id } => RawIndexKind::Order {
                            field: field.clone(),
                            locale: locale.clone(),
                            store_ext_id: *store_ext_id,
                        },
                        IndexDefinition::Text { fields } => RawIndexKind::Text { fields: fields.clone() },
                        IndexDefinition::Trigram { fields } => RawIndexKind::Trigram { fields: fields.clone() },
                        IndexDefinition::Vector { fields, dims, quantization } => RawIndexKind::Vector {
                            fields: fields.clone(),
                            dims: *dims,
                            quantization: quantization.clone(),
                        },
                        IndexDefinition::Rank { relations, weighted } => {
                            RawIndexKind::Rank { relations: relations.clone(), weighted: *weighted }
                        }
                    };
                    (inm.clone(), RawIndex { kind })
                })
                .collect();
            types.insert(
                tname.clone(),
                RawType {
                    fields,
                    indexes,
                    additional_fields: tdef.additional_fields,
                    short_code: tdef.short_code.clone(),
                    change_order: tdef.change_order,
                    declared_by: tdef.declared_by.clone(),
                },
            );
        }
        let mut relations = BTreeMap::new();
        for (rname, rdef) in &s.relations {
            relations.insert(
                rname.clone(),
                RawRelation {
                    cardinality: match rdef.cardinality {
                        ProtocolCardinality::ManyToMany => Cardinality::ManyToMany,
                        ProtocolCardinality::ManyToOne => Cardinality::ManyToOne,
                        ProtocolCardinality::OneToMany => Cardinality::OneToMany,
                        ProtocolCardinality::OneToOne => Cardinality::OneToOne,
                    },
                    acyclic: rdef.acyclic,
                    weighted: rdef.weighted,
                    endpoints: rdef
                        .endpoints
                        .iter()
                        .map(|e| RawEndpoint { source: e.source.clone(), target: e.target.clone() })
                        .collect(),
                    declared_by: rdef.declared_by.clone(),
                },
            );
        }
        RawSchema { types, relations }
    }
}

/// Converts a compiled `CompiledSchema` back into a portable `RawSchema` (for `dump` and `getSchema`).
pub fn compiled_to_raw_schema(schema: &CompiledSchema) -> RawSchema {
    schema.to_raw_schema()
}

/// Converts a `CompiledSchema` into the canonical external `protocol::Schema` (camelCase JSON & TS contract).
/// When `include_archived` is `true`, archived types/fields/relations are included as well (used by lossless `dump`).
pub fn compiled_to_protocol_schema(schema: &CompiledSchema, include_archived: bool) -> Schema {
    let mut types = BTreeMap::new();
    for td in &schema.types {
        if td.archived && !include_archived {
            continue;
        }
        let mut fields = BTreeMap::new();
        for fd in td.fields() {
            if fd.archived && (!include_archived || fd.name.starts_with("__archived_")) {
                continue;
            }
            fields.insert(
                fd.name.clone(),
                FieldDefinition {
                    kind: field_kind_to_spec(schema, &fd.kind, include_archived),
                    optional: fd.optional,
                    nullable: fd.nullable,
                },
            );
        }
        let mut indexes = BTreeMap::new();
        for idx in schema.indexes.iter().filter(|i| i.type_id == td.id) {
            let kind = match &idx.kind {
                IndexKind::Value { fields: fids, unique, store_ext_id, include, preview_field } => {
                    IndexDefinition::Value {
                        fields: fids.iter().filter_map(|fid| td.field_by_id(*fid).map(|f| f.name.clone())).collect(),
                        unique: *unique,
                        store_ext_id: *store_ext_id,
                        include: include
                            .iter()
                            .filter_map(|fid| td.field_by_id(*fid).map(|f| f.name.clone()))
                            .collect(),
                        preview_field: preview_field
                            .and_then(|(fid, max_b)| td.field_by_id(fid).map(|f| (f.name.clone(), max_b))),
                    }
                }
                IndexKind::Order { field, locale, store_ext_id } => IndexDefinition::Order {
                    field: td.field_by_id(*field).map(|f| f.name.clone()).unwrap_or_default(),
                    locale: locale.clone(),
                    store_ext_id: *store_ext_id,
                },
                IndexKind::Text { fields: fids } => IndexDefinition::Text {
                    fields: fids
                        .iter()
                        .filter_map(|(fid, w)| td.field_by_id(*fid).map(|f| (f.name.clone(), *w)))
                        .collect(),
                },
                IndexKind::Trigram { fields: fids } => IndexDefinition::Trigram {
                    fields: fids.iter().filter_map(|fid| td.field_by_id(*fid).map(|f| f.name.clone())).collect(),
                },
                IndexKind::Vector { fields: fids, dims, quantization } => IndexDefinition::Vector {
                    fields: fids.iter().filter_map(|fid| td.field_by_id(*fid).map(|f| f.name.clone())).collect(),
                    dims: *dims,
                    quantization: quantization.clone(),
                },
                IndexKind::Rank { relations: rids, weighted } => IndexDefinition::Rank {
                    relations: rids
                        .iter()
                        .filter_map(|rid| schema.relation_by_id(*rid).map(|r| r.name.clone()))
                        .collect(),
                    weighted: *weighted,
                },
            };
            indexes.insert(idx.name.clone(), kind);
        }
        types.insert(
            td.name.clone(),
            TypeDefinition {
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
    for rd in &schema.relations {
        if rd.archived && !include_archived {
            continue;
        }
        let endpoints = rd
            .endpoints
            .iter()
            .filter_map(|(s, t)| {
                let src_td = schema.type_by_id(*s)?;
                let dst_td = schema.type_by_id(*t)?;
                if !include_archived && (src_td.archived || dst_td.archived) {
                    return None;
                }
                Some(RelationEndpoint { source: src_td.name.clone(), target: dst_td.name.clone() })
            })
            .collect();
        let cardinality = match rd.cardinality {
            Cardinality::ManyToMany => ProtocolCardinality::ManyToMany,
            Cardinality::ManyToOne => ProtocolCardinality::ManyToOne,
            Cardinality::OneToMany => ProtocolCardinality::OneToMany,
            Cardinality::OneToOne => ProtocolCardinality::OneToOne,
        };
        relations.insert(
            rd.name.clone(),
            RelationDefinition {
                cardinality,
                acyclic: rd.acyclic,
                weighted: rd.weighted,
                endpoints,
                declared_by: rd.declared_by.clone(),
            },
        );
    }

    Schema { dollar_schema: Some(SCHEMA_LANGUAGE.to_owned()), types, relations }
}

pub(crate) fn field_kind_to_spec(schema: &CompiledSchema, kind: &FieldKind, include_archived: bool) -> FieldSpec {
    match kind {
        FieldKind::String => FieldSpec::String,
        FieldKind::Number => FieldSpec::Number,
        FieldKind::Integer => FieldSpec::Integer,
        FieldKind::Int64 => FieldSpec::Int64,
        FieldKind::Boolean => FieldSpec::Boolean,
        FieldKind::Bytes => FieldSpec::Bytes,
        FieldKind::Timestamp => FieldSpec::Timestamp,
        FieldKind::Enum(values) => FieldSpec::Enum { values: values.clone() },
        FieldKind::Ref { to, on_delete } => FieldSpec::Ref {
            to: to
                .iter()
                .filter_map(|tid| {
                    schema.type_by_id(*tid).filter(|t| include_archived || !t.archived).map(|t| t.name.clone())
                })
                .collect(),
            on_delete: (*on_delete).into(),
        },
        FieldKind::List(of) => FieldSpec::List { of: Box::new(field_kind_to_spec(schema, of, include_archived)) },
        FieldKind::Object => FieldSpec::Object,
        FieldKind::Any => FieldSpec::Any,
    }
}
