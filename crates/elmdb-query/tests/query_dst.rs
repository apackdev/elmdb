use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use elmdb_engine::{
    Cardinality, CompiledSchema, Engine, EntityKey, FieldId, FieldMask, IndexId, PackedEdge, RawEndpoint, RawField,
    RawFieldKind, RawIndex, RawIndexKind, RawRelation, RawSchema, RawType, RelKey, RelKindId, TypeId, read_packed_row,
};
use elmdb_hardwood::HardwoodKvStore;
use elmdb_projections::{BuildPolicy, ProjectionRegistry, rank};
use elmdb_query::{
    Cursor, EdgeDir, ExactSum, ExecBudgets, FilterExpr, FuseMethod, GraphAnalyzeSpec, LogicalNode, LogicalPlan,
    OrderDir, OrderSpec, QueryEngine, QueryReadRecorder, QueryResult, ScoreSpec, SourceSpec, TerminalSpec,
    TraverseSpec, extract_regex_trigrams, leapfrog_intersect,
};
use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
use elmdb_storage::{KvCursor, KvMut, KvRead, KvStore, SystemClock};
use elmdb_vec::{VectorProjection, flush as flush_vec, set_entity_embeddings};
use elmdb_wire::{CanonicalValue, EntityTarget, ErrorCode, WireOp};
use tempfile::tempdir;

// ---------------------------------------------------------------------------
// Schema & engine test harness
// ---------------------------------------------------------------------------

fn test_schema() -> RawSchema {
    let mut note_fields = BTreeMap::new();
    note_fields.insert("title".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    note_fields.insert("body".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    note_fields.insert("score".into(), RawField { kind: RawFieldKind::Any, optional: true, nullable: true });
    note_fields.insert("tag".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    note_fields.insert("updated_at".into(), RawField { kind: RawFieldKind::Int64, optional: true, nullable: true });

    let mut note_indexes = BTreeMap::new();
    note_indexes.insert(
        "note_tag".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["tag".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    note_indexes.insert(
        "note_score".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["score".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    note_indexes.insert(
        "note_title_order".into(),
        RawIndex { kind: RawIndexKind::Order { field: "title".into(), locale: "en-US".into(), store_ext_id: true } },
    );
    note_indexes.insert(
        "note_text".into(),
        RawIndex { kind: RawIndexKind::Text { fields: vec![("title".into(), 2), ("body".into(), 1)] } },
    );
    note_indexes
        .insert("note_body_trigram".into(), RawIndex { kind: RawIndexKind::Trigram { fields: vec!["body".into()] } });
    note_indexes.insert(
        "note_vec".into(),
        RawIndex { kind: RawIndexKind::Vector { fields: vec!["title".into()], dims: 4, quantization: "sq8".into() } },
    );
    note_indexes.insert(
        "note_rank".into(),
        RawIndex { kind: RawIndexKind::Rank { relations: vec!["CITES".into()], weighted: true } },
    );

    let mut author_fields = BTreeMap::new();
    author_fields.insert("name".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });

    let mut types = BTreeMap::new();
    types.insert("Note".into(), RawType { fields: note_fields, indexes: note_indexes, ..Default::default() });
    types.insert("Author".into(), RawType { fields: author_fields, ..Default::default() });

    let mut relations = BTreeMap::new();
    relations.insert(
        "CITES".into(),
        RawRelation {
            cardinality: Cardinality::ManyToMany,
            acyclic: false,
            weighted: true,
            endpoints: vec![RawEndpoint { source: "Note".into(), target: "Note".into() }],
            declared_by: None,
        },
    );
    relations.insert(
        "AUTHORED_BY".into(),
        RawRelation {
            cardinality: Cardinality::ManyToMany,
            acyclic: false,
            weighted: false,
            endpoints: vec![RawEndpoint { source: "Note".into(), target: "Author".into() }],
            declared_by: None,
        },
    );

    RawSchema { types, relations }
}

struct Ids {
    note_type: TypeId,
    title: FieldId,
    body: FieldId,
    score: FieldId,
    tag: FieldId,
    updated_at: FieldId,
    cites: RelKindId,
    authored_by: RelKindId,
    idx_text: IndexId,
    idx_vec: IndexId,
    idx_rank: IndexId,
}

fn resolve_ids(schema: &CompiledSchema) -> Ids {
    let note = schema.type_by_name("Note").unwrap();
    Ids {
        note_type: note.id,
        title: note.field_by_name("title").unwrap().id,
        body: note.field_by_name("body").unwrap().id,
        score: note.field_by_name("score").unwrap().id,
        tag: note.field_by_name("tag").unwrap().id,
        updated_at: note.field_by_name("updated_at").unwrap().id,
        cites: schema.relation_by_name("CITES").unwrap().id,
        authored_by: schema.relation_by_name("AUTHORED_BY").unwrap().id,
        idx_text: schema.indexes.iter().find(|i| i.name == "note_text").unwrap().id,
        idx_vec: schema.indexes.iter().find(|i| i.name == "note_vec").unwrap().id,
        idx_rank: schema.indexes.iter().find(|i| i.name == "note_rank").unwrap().id,
    }
}

type SimHarness = (Engine<SimKvStore, SimClock>, Arc<ProjectionRegistry<SimKvStore>>, Ids);

fn open_sim(policy: BuildPolicy) -> SimHarness {
    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::new(1_700_000_000_000);
    let reg = Arc::new(ProjectionRegistry::new(policy).with_external(Arc::new(VectorProjection)));
    let engine = Engine::open_with_projections(store, clock, Arc::clone(&reg) as _).unwrap();
    engine.set_schema(&test_schema()).unwrap();
    let ids = resolve_ids(&engine.schema());
    (engine, reg, ids)
}

fn flush_all<S: KvStore, C: elmdb_storage::Clock>(engine: &Engine<S, C>, reg: &ProjectionRegistry<S>, ids: &Ids) {
    while reg.drive_build_chunk(engine, 1024).unwrap() {}
    flush_vec(engine, ids.idx_vec).unwrap();
    rank::flush_rank(engine, ids.idx_rank).unwrap();
}

/// Simple full-scan oracle for evaluating `FilterExpr` directly from primary `entities`.
fn oracle_filter<S: KvStore, C: elmdb_storage::Clock>(
    engine: &Engine<S, C>,
    type_id: TypeId,
    include_trashed: bool,
    expr: &FilterExpr,
) -> Vec<EntityKey> {
    let (txn, _schema) = engine.begin_read_pinned().unwrap();
    let dbs = engine.dbs();
    let mut all = Vec::new();
    let mut cur = txn.cursor(dbs.entities).unwrap();
    let mut item = cur.first().unwrap();
    while let Some((k, _)) = item {
        if k.len() == 8 {
            let ek = EntityKey(u64::from_ne_bytes(k.as_ref().try_into().unwrap()));
            if let Some(row) = read_packed_row(&txn, &dbs, ek).unwrap()
                && row.header.type_id == type_id
                && (include_trashed || !row.header.is_trashed())
                && oracle_eval_expr(&txn, &dbs, ek, &row.fields, expr)
            {
                all.push(ek);
            }
        }
        item = cur.next().unwrap();
    }
    all.sort();
    all
}

fn oracle_num(v: &CanonicalValue) -> Option<f64> {
    match v {
        CanonicalValue::Int(i) => Some(*i as f64),
        CanonicalValue::Float(f) => Some(*f),
        _ => None,
    }
}

fn oracle_eq(a: &CanonicalValue, b: &CanonicalValue) -> bool {
    if a == b {
        return true;
    }
    if let (Some(fa), Some(fb)) = (oracle_num(a), oracle_num(b)) {
        return fa == fb;
    }
    false
}

fn oracle_cmp(a: &CanonicalValue, b: &CanonicalValue) -> Option<std::cmp::Ordering> {
    if let (Some(fa), Some(fb)) = (oracle_num(a), oracle_num(b)) {
        return fa.partial_cmp(&fb);
    }
    match (a, b) {
        (CanonicalValue::String(sa), CanonicalValue::String(sb)) => Some(sa.cmp(sb)),
        (CanonicalValue::Bool(ba), CanonicalValue::Bool(bb)) => Some(ba.cmp(bb)),
        _ => None,
    }
}

fn oracle_eval_expr<R: KvRead>(
    txn: &R,
    dbs: &elmdb_engine::SystemDbs,
    ek: EntityKey,
    row_fields: &BTreeMap<FieldId, CanonicalValue>,
    expr: &FilterExpr,
) -> bool {
    match expr {
        FilterExpr::Eq(f, v) => row_fields.get(f).is_some_and(|rv| oracle_eq(rv, v)),
        FilterExpr::Ne(f, v) => row_fields.get(f).is_none_or(|rv| !oracle_eq(rv, v)),
        FilterExpr::In(f, vs) => row_fields.get(f).is_some_and(|rv| vs.iter().any(|v| oracle_eq(rv, v))),
        FilterExpr::SameIds { field, live, bare } => match (row_fields.get(field), live, bare) {
            (Some(CanonicalValue::Array(row)), CanonicalValue::Array(live), CanonicalValue::Array(bare)) => {
                row.len() == live.len() && (0..row.len()).all(|i| row[i] == live[i] || row[i] == bare[i])
            }
            _ => false,
        },
        FilterExpr::Range { field, low, high } => {
            let Some(rv) = row_fields.get(field) else { return false };
            if let Some((lv, inc)) = low {
                let Some(ord) = oracle_cmp(rv, lv) else { return false };
                if ord == std::cmp::Ordering::Less || (!inc && ord == std::cmp::Ordering::Equal) {
                    return false;
                }
            }
            if let Some((hv, inc)) = high {
                let Some(ord) = oracle_cmp(rv, hv) else { return false };
                if ord == std::cmp::Ordering::Greater || (!inc && ord == std::cmp::Ordering::Equal) {
                    return false;
                }
            }
            true
        }
        FilterExpr::StartsWith(f, p) => {
            matches!(row_fields.get(f), Some(CanonicalValue::String(s)) if s.starts_with(p.as_str()))
        }
        FilterExpr::Contains(f, p) => {
            matches!(row_fields.get(f), Some(CanonicalValue::String(s)) if s.to_lowercase().contains(&p.to_lowercase()))
        }
        FilterExpr::Regex(f, pat) => {
            let re = regex::Regex::new(pat).unwrap();
            matches!(row_fields.get(f), Some(CanonicalValue::String(s)) if re.is_match(s))
        }
        FilterExpr::IsNull(f) => matches!(row_fields.get(f), None | Some(CanonicalValue::Null)),
        FilterExpr::IsPresent(f) => !matches!(row_fields.get(f), None | Some(CanonicalValue::Null)),
        FilterExpr::OfTypes(types) => {
            elmdb_engine::read_row_header(txn, dbs, ek).unwrap().is_some_and(|header| types.contains(&header.type_id))
        }
        FilterExpr::HasLink { rel_kinds, dir, target } => {
            // Read primary `dbs.relations` directly so the oracle stays independent of `adj` scans.
            let mut cur = txn.cursor(dbs.relations).unwrap();
            let mut entry = cur.first().unwrap();
            let mut matched = false;
            while let Some((k, v)) = entry {
                let rk = RelKey::from_ne_bytes(k.as_ref().try_into().expect("8-byte RelKey"));
                let edge = PackedEdge::decode(rk, &v).unwrap();
                let kind_ok = rel_kinds.is_empty() || rel_kinds.contains(&edge.kind);
                if kind_ok {
                    let out_hit = matches!(dir, EdgeDir::Out | EdgeDir::Both)
                        && edge.src == ek
                        && target.is_none_or(|t| t == edge.dst);
                    let in_hit = matches!(dir, EdgeDir::In | EdgeDir::Both)
                        && edge.dst == ek
                        && target.is_none_or(|t| t == edge.src);
                    if out_hit || in_hit {
                        matched = true;
                        break;
                    }
                }
                entry = cur.next().unwrap();
            }
            matched
        }
        FilterExpr::And(parts) => parts.iter().all(|p| oracle_eval_expr(txn, dbs, ek, row_fields, p)),
        FilterExpr::Or(parts) => parts.iter().any(|p| oracle_eval_expr(txn, dbs, ek, row_fields, p)),
        FilterExpr::Not(inner) => !oracle_eval_expr(txn, dbs, ek, row_fields, inner),
    }
}

fn cf(v: f64) -> CanonicalValue {
    CanonicalValue::Float(v)
}

// ---------------------------------------------------------------------------
// 1. Predicates, Index Pushdowns, Leapfrog, Long Strings, Unified Numerics
// ---------------------------------------------------------------------------

#[test]
fn predicates_match_oracle_with_value_trigram_regex_leapfrog_and_long_strings() {
    let (engine, reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
    let qe = QueryEngine::default();

    let long_tag = "x".repeat(600); // > 448 B forces TAG_LONG in Value index!
    let long_body = format!("{} needle-superstring {}", "a".repeat(500), "b".repeat(500));

    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n1".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("Alpha Rust".into())),
                    ("body".into(), CanonicalValue::String("Zero copy LMDB B+tree storage engine".into())),
                    ("score".into(), CanonicalValue::Int(5)),
                    ("tag".into(), CanonicalValue::String("systems".into())),
                    ("updated_at".into(), CanonicalValue::Int(1000)),
                ],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n2".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("Beta Search".into())),
                    ("body".into(), CanonicalValue::String("Apple orchard and BM25F WAND ranking".into())),
                    ("score".into(), cf(5.0)), // unified numeric == Int(5)!
                    ("tag".into(), CanonicalValue::String("systems".into())),
                    ("updated_at".into(), CanonicalValue::Int(2000)),
                ],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n3".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("Gamma Long".into())),
                    ("body".into(), CanonicalValue::String(long_body)),
                    ("score".into(), CanonicalValue::Int(12)),
                    ("tag".into(), CanonicalValue::String(long_tag.clone())),
                    ("updated_at".into(), CanonicalValue::Int(3000)),
                ],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n4".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("Delta Null".into())),
                    ("body".into(), CanonicalValue::String("apple pie recipe".into())),
                    ("updated_at".into(), CanonicalValue::Int(4000)),
                ],
            },
            WireOp::Create {
                type_name: "Author".into(),
                external_id: Some("a1".into()),
                fields: vec![("name".into(), CanonicalValue::String("Ada".into()))],
            },
            WireOp::Link {
                rel_kind: "AUTHORED_BY".into(),
                source: EntityTarget::ExternalId("n1".into()),
                target: EntityTarget::ExternalId("a1".into()),
                weight: None,
                info: None,
            },
            WireOp::Link {
                rel_kind: "CITES".into(),
                source: EntityTarget::ExternalId("n2".into()),
                target: EntityTarget::ExternalId("n1".into()),
                weight: Some(2.0f64.to_bits()),
                info: None,
            },
        ])
        .unwrap();
    let ka1 = engine.get_row("a1").unwrap().unwrap().key;
    flush_all(&engine, &reg, &ids);

    let cases: Vec<FilterExpr> = vec![
        // Unified numeric: Float(5.0) must match both Int(5) and Float(5.0)!
        FilterExpr::Eq(ids.score, cf(5.0)),
        FilterExpr::Eq(ids.score, CanonicalValue::Int(5)),
        FilterExpr::Ne(ids.score, CanonicalValue::Int(5)),
        FilterExpr::In(ids.score, vec![CanonicalValue::Int(5), CanonicalValue::Int(12)]),
        FilterExpr::Range {
            field: ids.score,
            low: Some((CanonicalValue::Int(5), true)),
            high: Some((CanonicalValue::Int(12), false)),
        },
        FilterExpr::Range {
            field: ids.score,
            low: Some((cf(5.0), false)),
            high: Some((CanonicalValue::Int(12), true)),
        },
        // Long string (> 448 B) exact Eq + StartsWith on indexed field!
        FilterExpr::Eq(ids.tag, CanonicalValue::String(long_tag)),
        FilterExpr::StartsWith(ids.tag, "sys".into()),
        FilterExpr::StartsWith(ids.tag, "x".repeat(500)),
        // Trigram Contains + Regex HIR (with small character class `[aA]pple`)!
        FilterExpr::Contains(ids.body, "storage".into()),
        FilterExpr::Contains(ids.body, "needle-superstring".into()),
        FilterExpr::Regex(ids.body, "[aA]pple".into()),
        FilterExpr::Regex(ids.body, "BM25F.*WAND".into()),
        FilterExpr::Regex(ids.body, "(?i)APPLE P|Storage|missing".into()),
        // Null / Present
        FilterExpr::IsNull(ids.tag),
        FilterExpr::IsPresent(ids.tag),
        // HasLink drive-from-smaller-side
        FilterExpr::HasLink { rel_kinds: vec![ids.authored_by], dir: EdgeDir::Out, target: Some(ka1) },
        FilterExpr::HasLink { rel_kinds: vec![ids.cites], dir: EdgeDir::In, target: None },
        // Multi-index AND -> Leapfrog intersect!
        FilterExpr::And(vec![
            FilterExpr::Eq(ids.tag, CanonicalValue::String("systems".into())),
            FilterExpr::Eq(ids.score, CanonicalValue::Int(5)),
        ]),
        // OR + NOT
        FilterExpr::Or(vec![
            FilterExpr::Eq(ids.tag, CanonicalValue::String("systems".into())),
            FilterExpr::IsNull(ids.tag),
        ]),
        FilterExpr::Not(Box::new(FilterExpr::Eq(ids.tag, CanonicalValue::String("systems".into())))),
    ];

    for expr in &cases {
        let plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(LogicalNode::Filter {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type {
                        type_id: ids.note_type,
                        include_trashed: false,
                    })),
                    expr: expr.clone(),
                }),
                order: OrderSpec::EntityKey(OrderDir::Asc),
                after: None,
                limit: None,
            }),
            terminal: TerminalSpec::Ids,
        });
        let out = qe.execute(&engine, &plan, ExecBudgets::default()).unwrap();
        let expected = oracle_filter(&engine, ids.note_type, false, expr);
        assert_eq!(out.result, QueryResult::Ids(expected), "mismatch for expr: {expr:?}");
    }

    // Verify regex-HIR trigram extractor unit behavior (small class expansion + literal extraction)
    let trigs = extract_regex_trigrams("[aA]pple");
    assert!(!trigs.is_empty(), "expected trigrams extracted from [aA]pple");
    let trigs_star = extract_regex_trigrams(".*");
    assert!(trigs_star.is_empty());

    // Verify Spread-adaptive leapfrog_intersect against naive exact intersection
    let a: Vec<EntityKey> = (0..10_000).step_by(3).map(EntityKey).collect();
    let b: Vec<EntityKey> = vec![EntityKey(9), EntityKey(99), EntityKey(999), EntityKey(9999)];
    let c: Vec<EntityKey> = (0..10_000).step_by(9).map(EntityKey).collect();
    let got = leapfrog_intersect(vec![a, b, c]);
    assert_eq!(got, vec![EntityKey(9), EntityKey(99), EntityKey(999), EntityKey(9999)]);
}

// ---------------------------------------------------------------------------
// 2. Hybrid Scoring (BM25F, VectorNear/Like, RankIndex, FuzzyLabel, Recency, Fuse)
// ---------------------------------------------------------------------------

#[test]
fn scoring_bm25f_vector_rank_fuzzy_recency_and_hybrid_fusion() {
    let (engine, reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
    let qe = QueryEngine::default();

    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("doc_rust".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("Rust Embedded Database".into())),
                    ("body".into(), CanonicalValue::String("LMDB copy on write btree zero copy search".into())),
                    ("updated_at".into(), CanonicalValue::Int(1_700_000_000_000)),
                ],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("doc_graph".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("Graph Analytics".into())),
                    ("body".into(), CanonicalValue::String("PageRank Leiden community detection".into())),
                    ("updated_at".into(), CanonicalValue::Int(1_699_000_000_000)),
                ],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("doc_hybrid".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("Rust Search Graph".into())),
                    ("body".into(), CanonicalValue::String("Hybrid search combining BM25F vector and PageRank".into())),
                    ("updated_at".into(), CanonicalValue::Int(1_700_000_000_000)),
                ],
            },
            WireOp::Link {
                rel_kind: "CITES".into(),
                source: EntityTarget::ExternalId("doc_rust".into()),
                target: EntityTarget::ExternalId("doc_hybrid".into()),
                weight: Some(1.0f64.to_bits()),
                info: None,
            },
            WireOp::Link {
                rel_kind: "CITES".into(),
                source: EntityTarget::ExternalId("doc_graph".into()),
                target: EntityTarget::ExternalId("doc_hybrid".into()),
                weight: Some(1.0f64.to_bits()),
                info: None,
            },
        ])
        .unwrap();

    let k_rust = engine.get_row("doc_rust").unwrap().unwrap().key;
    let k_graph = engine.get_row("doc_graph").unwrap().unwrap().key;
    let k_hybrid = engine.get_row("doc_hybrid").unwrap().unwrap().key;

    set_entity_embeddings(&engine, ids.idx_vec, k_rust, &[vec![1.0, 0.0, 0.0, 0.0]]).unwrap();
    set_entity_embeddings(&engine, ids.idx_vec, k_graph, &[vec![0.0, 1.0, 0.0, 0.0]]).unwrap();
    set_entity_embeddings(&engine, ids.idx_vec, k_hybrid, &[vec![0.9, 0.4, 0.0, 0.0]]).unwrap();
    flush_all(&engine, &reg, &ids);

    let src = || LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false });

    // BM25F phrase search
    let bm25_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(src()),
            spec: ScoreSpec::Bm25f {
                index_id: ids.idx_text,
                query: "zero copy".into(),
                require_all: true,
                prefix: false,
                phrase: Some(vec!["zero".into(), "copy".into()]),
                top_k: Some(5),
            },
        }),
        terminal: TerminalSpec::Hits { fields: None, highlights: false },
    });
    let QueryResult::Hits(hits) = qe.execute(&engine, &bm25_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected Hits");
    };
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].key, k_rust);

    // VectorNear
    let vec_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(src()),
            spec: ScoreSpec::VectorNear { index_id: ids.idx_vec, vector: vec![1.0, 0.0, 0.0, 0.0], top_k: 2 },
        }),
        terminal: TerminalSpec::Hits { fields: None, highlights: false },
    });
    let QueryResult::Hits(vhits) = qe.execute(&engine, &vec_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected Hits");
    };
    assert_eq!(vhits[0].key, k_rust);
    assert_eq!(vhits[1].key, k_hybrid);

    // VectorLike (excludes seed itself)
    let vlike_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(src()),
            spec: ScoreSpec::VectorLike { index_id: ids.idx_vec, seed: k_rust, top_k: 2 },
        }),
        terminal: TerminalSpec::Hits { fields: None, highlights: false },
    });
    let QueryResult::Hits(vlhits) = qe.execute(&engine, &vlike_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected Hits");
    };
    assert!(vlhits.iter().all(|h| h.key != k_rust));
    assert_eq!(vlhits[0].key, k_hybrid);

    // The type source skips candidate materialization. Both scorers still
    // need a budget for their scan, even when only two hits are returned.
    for plan in [&vec_plan, &vlike_plan] {
        let tight = ExecBudgets { max_heap_bytes: 4096, ..Default::default() };
        assert_eq!(qe.execute(&engine, plan, tight).unwrap_err().code, ErrorCode::ResourceLimit);
    }
    for (spec, expected) in [
        (ScoreSpec::VectorNear { index_id: ids.idx_vec, vector: vec![1.0, 0.0, 0.0, 0.0], top_k: 129 }, 3),
        (ScoreSpec::VectorLike { index_id: ids.idx_vec, seed: k_rust, top_k: 128 }, 2),
    ] {
        let plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Score { input: Box::new(src()), spec }),
            terminal: TerminalSpec::Ids,
        });
        let QueryResult::Ids(keys) = qe.execute(&engine, &plan, ExecBudgets::default()).unwrap().result else {
            panic!("expected IDs");
        };
        assert_eq!(keys.len(), expected);
    }
    assert!(qe.execute(&engine, &vec_plan, ExecBudgets::default()).is_ok());

    // RankIndex (doc_hybrid cited by both others -> highest PageRank!)
    let rank_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Score {
                input: Box::new(src()),
                spec: ScoreSpec::RankIndex { index_id: ids.idx_rank },
            }),
            order: OrderSpec::Score(OrderDir::Desc),
            after: None,
            limit: Some(3),
        }),
        terminal: TerminalSpec::Hits { fields: None, highlights: false },
    });
    let QueryResult::Hits(rhits) = qe.execute(&engine, &rank_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected Hits");
    };
    assert_eq!(rhits[0].key, k_hybrid);

    // FuzzyLabel (Levenshtein distance <= 2 against title)
    let fuzzy_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(src()),
            spec: ScoreSpec::FuzzyLabel { field: ids.title, query: "Graph Analytiks".into(), max_distance: 2 },
        }),
        terminal: TerminalSpec::Hits { fields: None, highlights: false },
    });
    let QueryResult::Hits(fhits) = qe.execute(&engine, &fuzzy_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected Hits");
    };
    assert_eq!(fhits.len(), 1);
    assert_eq!(fhits[0].key, k_graph);

    // RecencyDecay (newer timestamp gets higher score)
    let rec_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Score {
                input: Box::new(src()),
                spec: ScoreSpec::RecencyDecay {
                    field: ids.updated_at,
                    now_ms: 1_700_000_000_000,
                    half_life_ms: 500_000_000.0,
                },
            }),
            order: OrderSpec::Score(OrderDir::Desc),
            after: None,
            limit: None,
        }),
        terminal: TerminalSpec::Hits { fields: None, highlights: false },
    });
    let QueryResult::Hits(rechits) = qe.execute(&engine, &rec_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected Hits");
    };
    assert_eq!(rechits.last().unwrap().key, k_graph);

    // Hybrid Fuse: RRF default
    let fuse_rrf = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(src()),
            spec: ScoreSpec::Fuse {
                inputs: vec![
                    (
                        ScoreSpec::Bm25f {
                            index_id: ids.idx_text,
                            query: "rust search".into(),
                            require_all: false,
                            prefix: false,
                            phrase: None,
                            top_k: Some(10),
                        },
                        1.0,
                    ),
                    (ScoreSpec::RankIndex { index_id: ids.idx_rank }, 1.0),
                ],
                method: FuseMethod::default(),
            },
        }),
        terminal: TerminalSpec::Hits { fields: None, highlights: false },
    });
    let QueryResult::Hits(rrf_hits) = qe.execute(&engine, &fuse_rrf, ExecBudgets::default()).unwrap().result else {
        panic!("expected Hits");
    };
    assert_eq!(rrf_hits[0].key, k_hybrid, "doc_hybrid should win RRF fusion");

    // Hybrid Fuse: LinearNormalized with constant-signal guard (max == min -> no NaN!)
    let fuse_lin = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![k_rust, k_hybrid]))),
            spec: ScoreSpec::Fuse {
                inputs: vec![
                    (
                        ScoreSpec::RecencyDecay {
                            field: ids.updated_at,
                            now_ms: 1_700_000_000_000,
                            half_life_ms: 1_000.0,
                        },
                        0.5,
                    ),
                    (ScoreSpec::RankIndex { index_id: ids.idx_rank }, 0.5),
                ],
                method: FuseMethod::LinearNormalized,
            },
        }),
        terminal: TerminalSpec::Hits { fields: None, highlights: false },
    });
    let QueryResult::Hits(lin_hits) = qe.execute(&engine, &fuse_lin, ExecBudgets::default()).unwrap().result else {
        panic!("expected Hits");
    };
    assert_eq!(lin_hits.len(), 2);
    assert!(lin_hits.iter().all(|h| h.score.is_finite()), "LinearNormalized must never emit NaN on constant signals");
    assert_eq!(lin_hits[0].key, k_hybrid);
}

#[test]
fn rrf_shares_marked_cell_and_honors_cancellation_inside_ordinal_scan() {
    use elmdb_query::{ExecMode, NoopReadRecorder};
    use elmdb_storage::{DbFlags, KvBytes, StorageError, SubDbHandle};
    use std::{cell::Cell, ops::Bound, sync::atomic::Ordering};

    // Start counting node gets at the first prefix count, after the initial
    // Top-K window. Cancel either there or inside a later exact-score batch.
    struct Observe<'a, R> {
        inner: &'a R,
        rank_db: SubDbHandle,
        counts: Cell<usize>,
        gets: Cell<usize>,
        cancel_at: Option<usize>,
        cancel: AtomicBool,
    }
    impl<R: KvRead> KvRead for Observe<'_, R> {
        type Cursor<'a>
            = R::Cursor<'a>
        where
            Self: 'a;
        fn get(&self, db: SubDbHandle, key: &[u8]) -> Result<Option<KvBytes<'_>>, StorageError> {
            if db == self.rank_db && self.counts.get() > 0 && key.first() == Some(&rank::TAG_NODES) {
                self.gets.set(self.gets.get() + 1);
                if self.cancel_at == Some(self.gets.get()) {
                    self.cancel.store(true, Ordering::Relaxed);
                }
            }
            self.inner.get(db, key)
        }
        fn count_in(
            &self,
            db: SubDbHandle,
            start: Bound<&[u8]>,
            end: Bound<&[u8]>,
        ) -> Result<Option<u64>, StorageError> {
            if db == self.rank_db {
                self.counts.set(self.counts.get() + 1);
                if self.cancel_at == Some(0) {
                    self.cancel.store(true, Ordering::Relaxed);
                }
            }
            self.inner.count_in(db, start, end)
        }
        fn cursor(&self, db: SubDbHandle) -> Result<Self::Cursor<'_>, StorageError> {
            self.inner.cursor(db)
        }
        fn entries(&self, db: SubDbHandle) -> Result<u64, StorageError> {
            self.inner.entries(db)
        }
        fn txnid(&self) -> u64 {
            self.inner.txnid()
        }
        fn open_subdb_existing(&self, name: &str, flags: DbFlags) -> Result<Option<SubDbHandle>, StorageError> {
            self.inner.open_subdb_existing(name, flags)
        }
        fn is_integer_key(&self, db: SubDbHandle) -> Result<bool, StorageError> {
            self.inner.is_integer_key(db)
        }
    }

    // Only n1 is outside the large cell. The second edge moves n2
    // within that cell, and all 64 text hits lie beyond the first window.
    let (engine, _reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
    let edge = |target: &str, weight: f64| WireOp::Link {
        source: EntityTarget::ExternalId("n0".into()),
        rel_kind: "CITES".into(),
        target: EntityTarget::ExternalId(target.into()),
        weight: Some(weight.to_bits()),
        info: None,
    };
    let mut ops: Vec<_> = (0..1152)
        .map(|i| WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(format!("n{i}")),
            fields: vec![("body".into(), CanonicalValue::String(if i >= 1088 { "latehit" } else { "other" }.into()))],
        })
        .collect();
    // Apply the small correction before adding the rest of the nodes.
    // Otherwise it falls below the large graph's convergence tolerance.
    let rest = ops.split_off(3);
    ops.push(edge("n1", 1.0));
    engine.execute_batch(&ops).unwrap();
    rank::flush_rank(&engine, ids.idx_rank).unwrap();
    engine.execute_batch(&[edge("n2", 0.0001)]).unwrap();
    rank::flush_rank(&engine, ids.idx_rank).unwrap();
    engine.execute_batch(&rest).unwrap();
    rank::flush_rank(&engine, ids.idx_rank).unwrap();
    let text = ScoreSpec::Bm25f {
        index_id: ids.idx_text,
        query: "latehit".into(),
        require_all: true,
        prefix: false,
        phrase: None,
        top_k: None,
    };
    let plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Score {
                input: Box::new(LogicalNode::Source(SourceSpec::Type {
                    type_id: ids.note_type,
                    include_trashed: false,
                })),
                spec: ScoreSpec::Fuse {
                    inputs: vec![(text, 10.0), (ScoreSpec::RankIndex { index_id: ids.idx_rank }, 0.01)],
                    method: FuseMethod::Rrf { k: 60.0 },
                },
            }),
            order: OrderSpec::Score(OrderDir::Desc),
            after: None,
            limit: Some(64),
        }),
        terminal: TerminalSpec::Hits { fields: None, highlights: false },
    });
    let qe = QueryEngine::default();
    let expected =
        qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    let (ro, schema) = engine.begin_read_pinned().unwrap();
    let tree = schema.index_by_id(ids.idx_rank).unwrap().tree_name();
    let rank_db = ro.open_subdb_existing(&tree, DbFlags::DEFAULT).unwrap().unwrap();
    for cancel_at in [None, Some(0), Some(37)] {
        let spy = Observe {
            inner: &ro,
            rank_db,
            counts: Cell::new(0),
            gets: Cell::new(0),
            cancel_at,
            cancel: AtomicBool::new(false),
        };
        let budgets = ExecBudgets { cancel: Some(&spy.cancel), ..Default::default() };
        let result = qe.execute_in_txn(&engine, &spy, &schema, &plan, budgets, &mut NoopReadRecorder);
        assert_eq!(spy.counts.get(), 1);
        if let Some(at) = cancel_at {
            assert_eq!(result.unwrap_err().code, ErrorCode::Cancelled);
            assert!(spy.gets.get() <= at.div_ceil(32) * 32, "read past cancelled batch");
        } else {
            assert_eq!(result.unwrap().result, expected.result);
            assert_eq!(spy.gets.get(), 1151);
        }
    }

    // Once the last corrections are gone, even a large tie regains
    // direct Top-1 and point-ordinal reads without a rebuild.
    drop(ro);
    engine
        .execute_batch(&["n0", "n1", "n2"].map(|id| WireOp::Trash { target: EntityTarget::ExternalId(id.into()) }))
        .unwrap();
    rank::flush_rank(&engine, ids.idx_rank).unwrap();
    let (ro, _) = engine.begin_read_pinned().unwrap();
    let spy = Observe {
        inner: &ro,
        rank_db,
        counts: Cell::new(1),
        gets: Cell::new(0),
        cancel_at: None,
        cancel: AtomicBool::new(false),
    };
    let winner = rank::scan_ranked(&spy, rank_db, false, Some(1)).unwrap()[0].0;
    assert_eq!(spy.gets.get(), 0);
    assert_eq!(rank::ordinal_rank_of(&spy, rank_db, winner).unwrap(), Some(Some(0)));
    assert_eq!(spy.gets.get(), 1);
}

// ---------------------------------------------------------------------------
// 3. Traversals (Hops, ShortestPath) & ALL 7 Deterministic Graph Analytics
// ---------------------------------------------------------------------------

#[test]
fn traversals_and_all_seven_graph_analytics() {
    let (engine, reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
    let qe = QueryEngine::default();

    // Component A: 0 -> 1 -> 2 -> 0 (3-cycle SCC), 0 -> 3, 1 -> 3 (0 and 1 share neighbor 3)
    // Component B: 4 -> 5 (DAG edge)
    let mut ops = Vec::new();
    for i in 0..6 {
        ops.push(WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(format!("n{i}")),
            fields: vec![("title".into(), CanonicalValue::String(format!("Node {i}")))],
        });
    }
    for &(u, v) in &[(0, 1), (1, 2), (2, 0), (0, 3), (1, 3), (4, 5)] {
        ops.push(WireOp::Link {
            rel_kind: "CITES".into(),
            source: EntityTarget::ExternalId(format!("n{u}")),
            target: EntityTarget::ExternalId(format!("n{v}")),
            weight: Some(1.0f64.to_bits()),
            info: None,
        });
    }
    engine.execute_batch(&ops).unwrap();
    let ks: Vec<EntityKey> = (0..6).map(|i| engine.get_row(&format!("n{i}")).unwrap().unwrap().key).collect();
    flush_all(&engine, &reg, &ids);

    // Traverse: Hops (1..=2 out from ks[0]) -> {ks[1], ks[3], ks[2]}
    let hops_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Traverse {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![ks[0]]))),
            spec: TraverseSpec::Hops { rel_kinds: vec![ids.cites], dir: EdgeDir::Out, min_hops: 1, max_hops: 2 },
        }),
        terminal: TerminalSpec::Ids,
    });
    let QueryResult::Ids(hops) = qe.execute(&engine, &hops_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected Ids");
    };
    assert_eq!(hops.into_iter().collect::<BTreeSet<_>>(), BTreeSet::from([ks[1], ks[2], ks[3]]));

    // Traverse: ShortestPath from ks[0] to ks[2] -> [ks[0], ks[1], ks[2]]
    let sp_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Traverse {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![ks[0]]))),
            spec: TraverseSpec::ShortestPath {
                rel_kinds: vec![ids.cites],
                dir: EdgeDir::Out,
                target: ks[2],
                max_hops: 5,
            },
        }),
        terminal: TerminalSpec::Ids,
    });
    let QueryResult::Ids(sp) = qe.execute(&engine, &sp_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected Ids");
    };
    assert_eq!(sp, vec![ks[0], ks[1], ks[2]]);

    let all_src = || LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false });

    // 1. WeakComponents -> 2 components: {0,1,2,3} and {4,5}
    let wcc_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(all_src()),
        spec: GraphAnalyzeSpec::WeakComponents { rel_kinds: vec![ids.cites] },
    });
    let QueryResult::GraphGroups(wcc) = qe.execute(&engine, &wcc_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected GraphGroups");
    };
    assert_eq!(wcc, vec![vec![ks[0], ks[1], ks[2], ks[3]], vec![ks[4], ks[5]]]);

    // 2. SCC -> {0,1,2} plus singletons {3}, {4}, {5}
    let scc_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(all_src()),
        spec: GraphAnalyzeSpec::Scc { rel_kinds: vec![ids.cites] },
    });
    let QueryResult::GraphGroups(sccs) = qe.execute(&engine, &scc_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected GraphGroups");
    };
    assert_eq!(sccs, vec![vec![ks[0], ks[1], ks[2]], vec![ks[3]], vec![ks[4]], vec![ks[5]]]);

    // 3. TopoSort over SCC condensation -> 1 cyclic SCC ({0,1,2}), all 6 nodes ordered with {0,1,2} before 3 and 4 before 5
    let topo_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(all_src()),
        spec: GraphAnalyzeSpec::TopoSort { rel_kinds: vec![ids.cites] },
    });
    let QueryResult::GraphTopo(topo) = qe.execute(&engine, &topo_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected GraphTopo");
    };
    assert_eq!(topo.cycles, 1);
    assert_eq!(topo.order.len(), 6);
    let pos0 = topo.order.iter().position(|k| *k == ks[0]).unwrap();
    let pos3 = topo.order.iter().position(|k| *k == ks[3]).unwrap();
    let pos4 = topo.order.iter().position(|k| *k == ks[4]).unwrap();
    let pos5 = topo.order.iter().position(|k| *k == ks[5]).unwrap();
    assert!(pos0 < pos3);
    assert!(pos4 < pos5);

    // 4. PPR seeded at ks[0] -> high mass on component A, zero on component B
    let ppr_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(all_src()),
        spec: GraphAnalyzeSpec::Ppr {
            rel_kinds: vec![ids.cites],
            weighted: false,
            seeds: vec![(ks[0], 1.0)],
            damping: 0.85,
            iterations: 60,
            tolerance: 1e-8,
        },
    });
    let QueryResult::GraphPpr(ppr) = qe.execute(&engine, &ppr_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected GraphPpr");
    };
    assert!(ppr.converged);
    let score_map: BTreeMap<EntityKey, f64> = ppr.scores.iter().copied().collect();
    assert!(score_map[&ks[0]] > 0.1);
    assert!(score_map[&ks[4]] < 1e-9);

    // 5. Leiden communities: strictly deterministic across repeated runs
    let leiden_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(all_src()),
        spec: GraphAnalyzeSpec::Leiden {
            rel_kinds: vec![ids.cites],
            weighted: false,
            resolution: 1.0,
            seed: 12345,
            iterations: 5,
        },
    });
    let QueryResult::GraphGroups(l1) = qe.execute(&engine, &leiden_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected GraphGroups");
    };
    let QueryResult::GraphGroups(l2) = qe.execute(&engine, &leiden_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected GraphGroups");
    };
    assert_eq!(l1, l2, "Leiden must be bit-for-bit deterministic for a given seed");
    assert!(l1.len() >= 2);

    // 6. Jaccard similarity from ks[0] (out neighbors {1,3}; ks[1] has {2,3} -> shared {3}, union {1,2,3} => 1/3)
    let jac_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(all_src()),
        spec: GraphAnalyzeSpec::Jaccard { rel_kinds: vec![ids.cites], dir: EdgeDir::Out, seed: ks[0], top_k: 5 },
    });
    let QueryResult::Hits(jac) = qe.execute(&engine, &jac_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected Hits");
    };
    assert_eq!(jac.len(), 1);
    assert_eq!(jac[0].key, ks[1]);
    assert!((jac[0].score - (1.0 / 3.0)).abs() < 1e-9);

    // 7. AdamicAdar similarity from ks[0] -> ks[1] via shared neighbor ks[3]
    let aa_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(all_src()),
        spec: GraphAnalyzeSpec::AdamicAdar { rel_kinds: vec![ids.cites], dir: EdgeDir::Out, seed: ks[0], top_k: 5 },
    });
    let QueryResult::Hits(aa) = qe.execute(&engine, &aa_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected Hits");
    };
    assert_eq!(aa.len(), 1);
    assert_eq!(aa[0].key, ks[1]);
    assert!(aa[0].score > 0.0 && aa[0].score.is_finite());
}

// ---------------------------------------------------------------------------
// 4. All 9 Terminals, Shewchuk ExactSum, O(1) Count Pushdown, ICU Order & Cursors
// ---------------------------------------------------------------------------

#[test]
fn terminals_count_pushdown_shewchuk_sum_icu_order_and_cursor_pagination() {
    let (engine, reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
    let qe = QueryEngine::default();

    // Shewchuk classic catastrophic cancellation test: 1e16 + 1.0 - 1e16 == 1.0!
    // ICU locale ordering: "éclair" sorts between "delta" and "foxtrot" in en-US (unlike UTF-8 byte order!)
    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("r1".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("foxtrot".into())),
                    ("score".into(), cf(1e16)),
                    ("tag".into(), CanonicalValue::String("g1".into())),
                ],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("r2".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("éclair".into())),
                    ("score".into(), cf(1.0)),
                    ("tag".into(), CanonicalValue::String("g1".into())),
                ],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("r3".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("delta".into())),
                    ("score".into(), cf(-1e16)),
                    ("tag".into(), CanonicalValue::String("g2".into())),
                ],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("r4".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("alpha".into())),
                    ("score".into(), CanonicalValue::Int(0)),
                    ("tag".into(), CanonicalValue::String("g1".into())),
                ],
            },
            WireOp::Link {
                rel_kind: "CITES".into(),
                source: EntityTarget::ExternalId("r1".into()),
                target: EntityTarget::ExternalId("r2".into()),
                weight: Some(1.0f64.to_bits()),
                info: None,
            },
            WireOp::Link {
                rel_kind: "CITES".into(),
                source: EntityTarget::ExternalId("r1".into()),
                target: EntityTarget::ExternalId("r3".into()),
                weight: Some(1.0f64.to_bits()),
                info: None,
            },
        ])
        .unwrap();
    let ks: Vec<EntityKey> =
        ["r1", "r2", "r3", "r4"].iter().map(|id| engine.get_row(id).unwrap().unwrap().key).collect();
    flush_all(&engine, &reg, &ids);

    let src = || LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false });

    // O(1) Count pushdown on `tag == "g1"` -> must NOT scan any rows!
    let count_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::Eq(ids.tag, CanonicalValue::String("g1".into())),
        }),
        terminal: TerminalSpec::Count,
    });
    let count_out = qe.execute(&engine, &count_plan, ExecBudgets::default()).unwrap();
    assert_eq!(count_out.result, QueryResult::Count(3));
    assert!(count_out.explain.count_pushdown);
    assert_eq!(count_out.explain.rows_scanned, 0);

    // Direct TerminalSpec::Rows (both unprojected and projected) must report exact `rows_scanned`
    // and return only projected fields when a FieldMask is supplied.
    let mut only_tag = FieldMask::empty();
    only_tag.insert(ids.tag);
    let proj_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(src()),
        terminal: TerminalSpec::Rows { fields: Some(only_tag.clone()), preview_fields: Default::default() },
    });
    let proj_out = qe.execute(&engine, &proj_plan, ExecBudgets::default()).unwrap();
    let QueryResult::Rows(proj_rows) = proj_out.result else { panic!("expected Rows") };
    assert_eq!(proj_rows.len(), 4);
    assert_eq!(proj_out.explain.rows_scanned, 4);
    assert!(proj_rows.iter().all(|r| r.fields.len() == 1 && r.fields.contains_key(&ids.tag)));

    // Filtered + projected path reads only `score` in Filter and only `tag` in Rows (never decoding full rows).
    let filtered_proj = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::Ne(ids.score, CanonicalValue::float(-999.0).unwrap()),
        }),
        terminal: TerminalSpec::Rows { fields: Some(only_tag.clone()), preview_fields: Default::default() },
    });
    let fp_out = qe.execute(&engine, &filtered_proj, ExecBudgets::default()).unwrap();
    let QueryResult::Rows(fp_rows) = fp_out.result else { panic!("expected Rows") };
    assert_eq!(fp_rows.len(), 4);
    assert_eq!(fp_out.explain.rows_scanned, 8);
    assert!(fp_rows.iter().all(|r| r.fields.len() == 1 && r.fields.contains_key(&ids.tag)));

    // The indexed projection must count each materialized row in `explain.rows_scanned`.
    let idx_proj = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::Eq(ids.tag, CanonicalValue::String("g1".into())),
        }),
        terminal: TerminalSpec::Rows { fields: Some(only_tag), preview_fields: Default::default() },
    });
    let idx_proj_out = qe.execute(&engine, &idx_proj, ExecBudgets::default()).unwrap();
    let QueryResult::Rows(idx_proj_rows) = idx_proj_out.result else { panic!("expected Rows") };
    assert_eq!(idx_proj_rows.len(), 3);
    assert_eq!(idx_proj_out.explain.rows_scanned, 3);
    assert!(idx_proj_rows.iter().all(|r| r.fields.len() == 1 && r.fields.contains_key(&ids.tag)));

    // Exists early stop
    let exists_plan =
        LogicalPlan::new(LogicalNode::Terminal { input: Box::new(src()), terminal: TerminalSpec::Exists });
    assert_eq!(qe.execute(&engine, &exists_plan, ExecBudgets::default()).unwrap().result, QueryResult::Exists(true));

    // Sum: Shewchuk exact sum!
    let sum_plan =
        LogicalPlan::new(LogicalNode::Terminal { input: Box::new(src()), terminal: TerminalSpec::Sum(ids.score) });
    let QueryResult::Sum(total) = qe.execute(&engine, &sum_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected Sum");
    };
    assert_eq!(total, 1.0, "Shewchuk exact sum must preserve 1.0 across ±1e16 cancellation");

    let mut es = ExactSum::default();
    for x in [1e16, 1.0, -1e16, 0.25] {
        es.add(x);
    }
    assert_eq!(es.total(), 1.25);

    // MinMax
    let mm_plan =
        LogicalPlan::new(LogicalNode::Terminal { input: Box::new(src()), terminal: TerminalSpec::MinMax(ids.score) });
    let QueryResult::MinMax { min, max } = qe.execute(&engine, &mm_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected MinMax");
    };
    assert_eq!(min, Some(cf(-1e16)));
    assert_eq!(max, Some(cf(1e16)));

    // GroupBy counts_only & full
    let gb_counts_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(src()),
        terminal: TerminalSpec::GroupBy { field: ids.tag, counts_only: true },
    });
    let QueryResult::GroupCounts(gc) = qe.execute(&engine, &gb_counts_plan, ExecBudgets::default()).unwrap().result
    else {
        panic!("expected GroupCounts");
    };
    assert_eq!(gc, vec![(CanonicalValue::String("g1".into()), 3), (CanonicalValue::String("g2".into()), 1),]);

    let gb_full_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(src()),
        terminal: TerminalSpec::GroupBy { field: ids.tag, counts_only: false },
    });
    let QueryResult::Groups(groups) = qe.execute(&engine, &gb_full_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected Groups");
    };
    assert_eq!(groups.len(), 2);
    assert_eq!(groups[0].1.len(), 3);

    // Degrees
    let deg_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(src()),
            order: OrderSpec::EntityKey(OrderDir::Asc),
            after: None,
            limit: None,
        }),
        terminal: TerminalSpec::Degrees { rel_kinds: vec![ids.cites], dir: EdgeDir::Out },
    });
    let QueryResult::Degrees(degs) = qe.execute(&engine, &deg_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected Degrees");
    };
    assert_eq!(degs[0], (ks[0], 2));
    assert_eq!(degs[1], (ks[1], 0));

    // Projected Rows with FieldMask (only `title`)
    let mut fm = FieldMask::empty();
    fm.insert(ids.title);
    let rows_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(src()),
            order: OrderSpec::Field { field: ids.title, dir: OrderDir::Asc, locale: Some("en-US".into()) },
            after: None,
            limit: Some(2),
        }),
        terminal: TerminalSpec::Rows { fields: Some(fm.clone()), preview_fields: Default::default() },
    });
    let page1_out = qe.execute(&engine, &rows_plan, ExecBudgets::default()).unwrap();
    assert_eq!(page1_out.explain.order_pushdown.as_deref(), Some("note_title_order"));
    let QueryResult::Rows(page1) = page1_out.result else { panic!("expected Rows") };
    assert_eq!(page1.len(), 2);
    assert_eq!(page1[0].fields.get(&ids.title), Some(&CanonicalValue::String("alpha".into())));
    assert_eq!(page1[1].fields.get(&ids.title), Some(&CanonicalValue::String("delta".into())));
    assert!(!page1[0].fields.contains_key(&ids.tag), "FieldMask projection must exclude unrequested fields");

    // Cursor pagination page 2 (must return "éclair" BEFORE "foxtrot" in en-US locale!)
    let cursor = Cursor::Field { value: page1[1].fields[&ids.title].clone(), key: page1[1].key };
    let page2_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(src()),
            order: OrderSpec::Field { field: ids.title, dir: OrderDir::Asc, locale: Some("en-US".into()) },
            after: Some(cursor),
            limit: Some(2),
        }),
        terminal: TerminalSpec::Rows { fields: Some(fm), preview_fields: Default::default() },
    });
    let QueryResult::Rows(page2) = qe.execute(&engine, &page2_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected Rows");
    };
    assert_eq!(page2.len(), 2);
    assert_eq!(page2[0].fields.get(&ids.title), Some(&CanonicalValue::String("éclair".into())));
    assert_eq!(page2[1].fields.get(&ids.title), Some(&CanonicalValue::String("foxtrot".into())));
}

// ---------------------------------------------------------------------------
// 5. Plan Cache, BuildState::Building Fallback, Budgets & ReadRecorder
// ---------------------------------------------------------------------------

#[derive(Default)]
struct CountingRecorder {
    point_entities: usize,
    indexed_eqs: usize,
    type_scans: usize,
    edge_adjs: usize,
}

impl QueryReadRecorder for CountingRecorder {
    fn record_point_entity(&mut self, _key: EntityKey, _fields: &FieldMask) {
        self.point_entities += 1;
    }
    fn record_indexed_eq(&mut self, _index_id: IndexId, _value_hash: u64) {
        self.indexed_eqs += 1;
    }
    fn record_edge_adj(&mut self, _entity: EntityKey, _rel_kinds: &[RelKindId], _dir: EdgeDir) {
        self.edge_adjs += 1;
    }
    fn record_type_scan(&mut self, _type_id: TypeId) {
        self.type_scans += 1;
    }
}

#[test]
fn plan_cache_shape_normalization_and_schema_epoch_invalidation() {
    let (engine, reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
    let qe = QueryEngine::default();

    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("a".into()),
                fields: vec![("tag".into(), CanonicalValue::String("t1".into()))],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("b".into()),
                fields: vec![("tag".into(), CanonicalValue::String("t2".into()))],
            },
        ])
        .unwrap();
    flush_all(&engine, &reg, &ids);

    let make_plan = |tag: &str| {
        LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(SourceSpec::Type {
                    type_id: ids.note_type,
                    include_trashed: false,
                })),
                expr: FilterExpr::Eq(ids.tag, CanonicalValue::String(tag.into())),
            }),
            terminal: TerminalSpec::Count,
        })
    };

    let mut rec = CountingRecorder::default();
    let o1 = qe.execute_tracked(&engine, &make_plan("t1"), ExecBudgets::default(), &mut rec).unwrap();
    assert!(!o1.explain.plan_cache_hit);
    assert_eq!(rec.indexed_eqs, 1);

    // Different literal ("t2"), identical normalized shape -> cache HIT!
    let o2 = qe.execute_tracked(&engine, &make_plan("t2"), ExecBudgets::default(), &mut rec).unwrap();
    assert!(o2.explain.plan_cache_hit);
    assert_eq!(qe.cache_stats().hits, 1);
    assert_eq!(qe.cache_stats().misses, 1);

    // Structural difference (`Null` vs non-null literal in Eq) -> cache MISS!
    let null_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false })),
            expr: FilterExpr::Eq(ids.tag, CanonicalValue::Null),
        }),
        terminal: TerminalSpec::Count,
    });
    let o3 = qe.execute_tracked(&engine, &null_plan, ExecBudgets::default(), &mut rec).unwrap();
    assert!(!o3.explain.plan_cache_hit);

    // Schema epoch advance clears plan cache cleanly!
    let mut s2 = test_schema();
    s2.relations.insert(
        "EXTRA".into(),
        RawRelation {
            cardinality: Cardinality::ManyToMany,
            acyclic: false,
            weighted: false,
            endpoints: vec![RawEndpoint { source: "Note".into(), target: "Note".into() }],
            declared_by: None,
        },
    );
    engine.set_schema(&s2).unwrap();
    let o4 = qe.execute_tracked(&engine, &make_plan("t1"), ExecBudgets::default(), &mut rec).unwrap();
    assert!(!o4.explain.plan_cache_hit, "schema_epoch bump must invalidate cached plans");
}

#[test]
fn building_index_falls_back_safely_to_primary_scan() {
    // Use BackgroundChunked so newly added indexes remain `BuildState::Building` until chunks are driven!
    let (engine, _reg, ids) = open_sim(BuildPolicy::DeferredWatermark);
    let qe = QueryEngine::default();

    let mut ops = Vec::new();
    for i in 0..10 {
        ops.push(WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(format!("n{i}")),
            fields: vec![
                ("title".into(), CanonicalValue::String(format!("title_{i}"))),
                ("tag".into(), CanonicalValue::String("common".into())),
            ],
        });
    }
    engine.execute_batch(&ops).unwrap();

    // Add a brand-new Value index on `title` without driving its build chunk!
    let mut s2 = test_schema();
    s2.types.get_mut("Note").unwrap().indexes.insert(
        "note_title_val".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["title".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    engine.set_schema(&s2).unwrap();

    let expr = FilterExpr::Eq(ids.title, CanonicalValue::String("title_7".into()));
    let plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false })),
            expr: expr.clone(),
        }),
        terminal: TerminalSpec::Ids,
    });
    let out = qe.execute(&engine, &plan, ExecBudgets::default()).unwrap();
    let expected = oracle_filter(&engine, ids.note_type, false, &expr);
    assert_eq!(out.result, QueryResult::Ids(expected));
    assert!(!out.explain.chosen_indexes.contains(&"note_title_val".to_string()));
}

#[test]
fn budgets_enforce_heap_traversal_and_cancellation() {
    let (engine, reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
    let qe = QueryEngine::default();

    let mut ops = Vec::new();
    for i in 0..50 {
        ops.push(WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(format!("k{i}")),
            fields: vec![("title".into(), CanonicalValue::String(format!("Item {i}")))],
        });
    }
    for i in 0..49 {
        ops.push(WireOp::Link {
            rel_kind: "CITES".into(),
            source: EntityTarget::ExternalId(format!("k{i}")),
            target: EntityTarget::ExternalId(format!("k{}", i + 1)),
            weight: Some(1.0f64.to_bits()),
            info: None,
        });
    }
    engine.execute_batch(&ops).unwrap();
    let k0 = engine.get_row("k0").unwrap().unwrap().key;
    flush_all(&engine, &reg, &ids);

    // 1. Cancellation
    let cancel = AtomicBool::new(true);
    let plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false })),
        terminal: TerminalSpec::Ids,
    });
    let err = qe.execute(&engine, &plan, ExecBudgets { cancel: Some(&cancel), ..Default::default() }).unwrap_err();
    assert_eq!(err.code, ErrorCode::Cancelled);

    // 2. Heap budget exceeded
    let err_heap = qe.execute(&engine, &plan, ExecBudgets { max_heap_bytes: 32, ..Default::default() }).unwrap_err();
    assert_eq!(err_heap.code, ErrorCode::ResourceLimit);

    // 3. Traversal visited budget exceeded
    let trav_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Traverse {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![k0]))),
            spec: TraverseSpec::Hops { rel_kinds: vec![ids.cites], dir: EdgeDir::Out, min_hops: 1, max_hops: 50 },
        }),
        terminal: TerminalSpec::Ids,
    });
    let err_trav =
        qe.execute(&engine, &trav_plan, ExecBudgets { max_traversal_visited: 5, ..Default::default() }).unwrap_err();
    assert_eq!(err_trav.code, ErrorCode::ResourceLimit);
}

// ---------------------------------------------------------------------------
// 6. End-to-End Verification on Real Storage
// ---------------------------------------------------------------------------

#[test]
fn live_lmdb_end_to_end_query_suite() {
    let dir = tempdir().unwrap();
    let db_dir = dir.path().join("db");
    let store = HardwoodKvStore::open(&db_dir, false).unwrap();
    let reg =
        Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange).with_external(Arc::new(VectorProjection)));
    let engine = Engine::open_with_projections(store, SystemClock::default(), Arc::clone(&reg) as _).unwrap();
    engine.set_schema(&test_schema()).unwrap();
    let ids = resolve_ids(&engine.schema());

    let mut ops = Vec::new();
    for i in 0..20 {
        ops.push(WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(format!("live_{i}")),
            fields: vec![
                ("title".into(), CanonicalValue::String(format!("Document {i:02}"))),
                ("body".into(), CanonicalValue::String(format!("Live LMDB query engine test body {i}"))),
                ("score".into(), CanonicalValue::Int(i as i64)),
                ("tag".into(), CanonicalValue::String(if i % 2 == 0 { "even" } else { "odd" }.into())),
            ],
        });
    }
    engine.execute_batch(&ops).unwrap();
    let ks: Vec<EntityKey> = (0..20).map(|i| engine.get_row(&format!("live_{i}")).unwrap().unwrap().key).collect();

    for (i, &k) in ks.iter().enumerate() {
        set_entity_embeddings(&engine, ids.idx_vec, k, &[vec![(i as f32) + 1.0, 1.0, 0.0, 0.0]]).unwrap();
    }
    flush_all(&engine, &reg, &ids);

    let qe = QueryEngine::default();
    let plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false })),
            expr: FilterExpr::And(vec![
                FilterExpr::Eq(ids.tag, CanonicalValue::String("even".into())),
                FilterExpr::Range {
                    field: ids.score,
                    low: Some((CanonicalValue::Int(4), true)),
                    high: Some((CanonicalValue::Int(14), true)),
                },
            ]),
        }),
        terminal: TerminalSpec::Ids,
    });
    let out = qe.execute(&engine, &plan, ExecBudgets::default()).unwrap();
    let expected = vec![ks[4], ks[6], ks[8], ks[10], ks[12], ks[14]];
    assert_eq!(out.result, QueryResult::Ids(expected));
}

// ---------------------------------------------------------------------------
// 7. Review Regression Tests (P0-1..P0-8, P1-1..P1-10, P2-1..P2-5)
// ---------------------------------------------------------------------------

#[test]
fn review_regression_compound_value_count_cache_and_cross_type_ranges() {
    // Schema with ONLY a compound Value index `["tag", "score"]` (no single-field index on `tag`)!
    let mut s = test_schema();
    s.types.get_mut("Note").unwrap().indexes.remove("note_tag");
    s.types.get_mut("Note").unwrap().indexes.insert(
        "note_tag_score".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["tag".into(), "score".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );

    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::new(1_700_000_000_000);
    let reg =
        Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange).with_external(Arc::new(VectorProjection)));
    let engine = Engine::open_with_projections(store, clock, Arc::clone(&reg) as _).unwrap();
    engine.set_schema(&s).unwrap();
    let ids = resolve_ids(&engine.schema());
    let qe = QueryEngine::default();

    let nul_heavy = "\0".repeat(300); // len == 300 <= 448, but escaped > 502 B -> TAG_LONG!
    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("c1".into()),
                fields: vec![
                    ("tag".into(), CanonicalValue::String("sys".into())),
                    ("score".into(), CanonicalValue::Int(5)),
                ],
            },
            // Trailing `score` omitted -> stored in TAG_WITHOUT of compound index!
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("c2".into()),
                fields: vec![("tag".into(), CanonicalValue::String("sys".into()))],
            },
            // Trailing `score` is Array -> stored in TAG_UNORDERED of compound index!
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("c3".into()),
                fields: vec![
                    ("tag".into(), CanonicalValue::String("sys".into())),
                    ("score".into(), CanonicalValue::Array(vec![CanonicalValue::Int(1)])),
                ],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("c4".into()),
                fields: vec![
                    ("tag".into(), CanonicalValue::String(nul_heavy.clone())),
                    ("score".into(), CanonicalValue::Int(9)),
                ],
            },
        ])
        .unwrap();
    flush_all(&engine, &reg, &ids);

    let src = || LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false });

    // P0-1(1) & P0-2: Count & Eq & In & StartsWith on leading field of compound index must find all 3 ("sys")!
    let count_sys = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::Eq(ids.tag, CanonicalValue::String("sys".into())),
        }),
        terminal: TerminalSpec::Count,
    });
    assert_eq!(qe.execute(&engine, &count_sys, ExecBudgets::default()).unwrap().result, QueryResult::Count(3));

    for expr in [
        FilterExpr::Eq(ids.tag, CanonicalValue::String("sys".into())),
        FilterExpr::In(ids.tag, vec![CanonicalValue::String("sys".into())]),
        FilterExpr::StartsWith(ids.tag, "sy".into()),
        FilterExpr::Eq(ids.tag, CanonicalValue::String(nul_heavy.clone())),
        // P0-3(1): cross-type Range bounds on Any field -> MUST be empty!
        FilterExpr::Range {
            field: ids.score,
            low: Some((CanonicalValue::Int(5), true)),
            high: Some((CanonicalValue::String("z".into()), true)),
        },
        // P0-3(2): open Range includes Array row!
        FilterExpr::Range { field: ids.score, low: None, high: None },
    ] {
        let plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(LogicalNode::Filter { input: Box::new(src()), expr: expr.clone() }),
                order: OrderSpec::EntityKey(OrderDir::Asc),
                after: None,
                limit: None,
            }),
            terminal: TerminalSpec::Ids,
        });
        let got = qe.execute(&engine, &plan, ExecBudgets::default()).unwrap().result;
        let expected = oracle_filter(&engine, ids.note_type, false, &expr);
        assert_eq!(got, QueryResult::Ids(expected), "compound/range mismatch for {expr:?}");
    }

    // P0-1(2): Cached O1CountPushdown on `score == Int(5)` must NOT collide with `score == Array([1])`!
    let cnt_int = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::Eq(ids.score, CanonicalValue::Int(5)),
        }),
        terminal: TerminalSpec::Count,
    });
    let cnt_arr = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::Eq(ids.score, CanonicalValue::Array(vec![CanonicalValue::Int(1)])),
        }),
        terminal: TerminalSpec::Count,
    });
    let o_int = qe.execute(&engine, &cnt_int, ExecBudgets::default()).unwrap();
    assert_eq!(o_int.result, QueryResult::Count(1));
    assert!(o_int.explain.count_pushdown);
    let o_arr = qe.execute(&engine, &cnt_arr, ExecBudgets::default()).unwrap();
    assert_eq!(o_arr.result, QueryResult::Count(1));
    assert!(o_arr.explain.count_pushdown, "non-cut Array Eq must use O(log N) TAG_MAIN count_pushdown");
    let cnt_cut_arr = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::Eq(ids.score, CanonicalValue::Array(vec![CanonicalValue::String("z".repeat(300))])),
        }),
        terminal: TerminalSpec::Count,
    });
    let o_cut_arr = qe.execute(&engine, &cnt_cut_arr, ExecBudgets::default()).unwrap();
    assert_eq!(o_cut_arr.result, QueryResult::Count(0));
    assert!(!o_cut_arr.explain.count_pushdown, "cut (>240 B) Eq must disable count_pushdown");
}

#[test]
fn review_regression_icu_missing_order_traverse_limit_phrase_and_greek_trigrams() {
    let (engine, reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
    let qe = QueryEngine::default();

    let mut ops = vec![
        WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("m_alpha".into()),
            fields: vec![
                ("title".into(), CanonicalValue::String("alpha".into())),
                ("body".into(), CanonicalValue::String("ΛΟΓΟΣ exact zero copy phrase".into())),
                ("tag".into(), CanonicalValue::String("keep".into())),
            ],
        },
        WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("m_null".into()),
            fields: vec![("tag".into(), CanonicalValue::String("keep".into()))],
        },
        WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("m_beta".into()),
            fields: vec![
                ("title".into(), CanonicalValue::String("beta".into())),
                ("tag".into(), CanonicalValue::String("keep".into())),
            ],
        },
        WireOp::Create {
            type_name: "Author".into(),
            external_id: Some("auth1".into()),
            fields: vec![("name".into(), CanonicalValue::String("Ada".into()))],
        },
    ];
    // Add 140 high-scoring non-phrase distractors containing "zero" and "copy" non-consecutively!
    for i in 0..140 {
        ops.push(WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(format!("dist_{i}")),
            fields: vec![
                ("title".into(), CanonicalValue::String("zero x copy zero x copy".into())),
                ("body".into(), CanonicalValue::String("zero gap copy zero gap copy".into())),
                ("tag".into(), CanonicalValue::String("dist".into())),
            ],
        });
    }
    // Chain for Traverse Score(Desc) test: m_alpha -> m_null -> m_beta
    ops.push(WireOp::Link {
        source: EntityTarget::ExternalId("m_alpha".into()),
        rel_kind: "CITES".into(),
        target: EntityTarget::ExternalId("m_null".into()),
        weight: Some(1.0f64.to_bits()),
        info: None,
    });
    ops.push(WireOp::Link {
        source: EntityTarget::ExternalId("m_null".into()),
        rel_kind: "CITES".into(),
        target: EntityTarget::ExternalId("m_beta".into()),
        weight: Some(1.0f64.to_bits()),
        info: None,
    });
    engine.execute_batch(&ops).unwrap();
    flush_all(&engine, &reg, &ids);

    let k_alpha = engine.get_row("m_alpha").unwrap().unwrap().key;
    let k_null = engine.get_row("m_null").unwrap().unwrap().key;
    let k_beta = engine.get_row("m_beta").unwrap().unwrap().key;
    let author_type = engine.schema().type_by_name("Author").unwrap().id;

    // P0-4: ICU Order fast path includes missing/null rows first in Asc and last in Desc!
    let src = || LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false });
    let asc_fast = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(src()),
            order: OrderSpec::Field { field: ids.title, dir: OrderDir::Asc, locale: Some("en-US".into()) },
            after: None,
            limit: Some(3),
        }),
        terminal: TerminalSpec::Ids,
    });
    let QueryResult::Ids(asc_ids) = qe.execute(&engine, &asc_fast, ExecBudgets::default()).unwrap().result else {
        panic!("expected Ids");
    };
    assert_eq!(asc_ids, vec![k_null, k_alpha, k_beta], "Asc ICU fast path must place missing/null first");

    let desc_fast = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(src()),
            order: OrderSpec::Field { field: ids.title, dir: OrderDir::Desc, locale: Some("en-US".into()) },
            after: None,
            limit: None,
        }),
        terminal: TerminalSpec::Ids,
    });
    let QueryResult::Ids(desc_ids) = qe.execute(&engine, &desc_fast, ExecBudgets::default()).unwrap().result else {
        panic!("expected Ids");
    };
    assert_eq!(desc_ids.last().copied(), Some(k_null), "Desc ICU fast path must place missing/null last");

    // P0-5: OrderSlice(Score(Desc), limit: 1) over Traverse(Hops) must return deepest node (depth 2: k_beta)!
    let trav_desc = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Traverse {
                input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![k_alpha]))),
                spec: TraverseSpec::Hops { rel_kinds: vec![ids.cites], dir: EdgeDir::Out, min_hops: 1, max_hops: 2 },
            }),
            order: OrderSpec::Score(OrderDir::Desc),
            after: None,
            limit: Some(1),
        }),
        terminal: TerminalSpec::Hits { fields: None, highlights: false },
    });
    let QueryResult::Hits(td) = qe.execute(&engine, &trav_desc, ExecBudgets::default()).unwrap().result else {
        panic!("expected Hits");
    };
    assert_eq!(td.iter().map(|h| (h.key, h.score)).collect::<Vec<_>>(), vec![(k_beta, 2.0)]);

    // P0-6: Cross-type Score guard + mixed-case BM25F phrase search past 140 higher-scoring distractors!
    let cross_type_score = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: author_type, include_trashed: false })),
            spec: ScoreSpec::Bm25f {
                index_id: ids.idx_text,
                query: "zero copy".into(),
                require_all: true,
                prefix: false,
                phrase: None,
                top_k: Some(5),
            },
        }),
        terminal: TerminalSpec::Hits { fields: None, highlights: false },
    });
    assert_eq!(
        qe.execute(&engine, &cross_type_score, ExecBudgets::default()).unwrap().result,
        QueryResult::Hits(Vec::new())
    );

    let wrong_kind = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(src()),
            spec: ScoreSpec::Bm25f {
                index_id: ids.idx_rank, // Rank index passed to Bm25f!
                query: "zero".into(),
                require_all: false,
                prefix: false,
                phrase: None,
                top_k: Some(5),
            },
        }),
        terminal: TerminalSpec::Hits { fields: None, highlights: false },
    });
    assert_eq!(qe.execute(&engine, &wrong_kind, ExecBudgets::default()).unwrap_err().code, ErrorCode::InvalidArgument);

    let phrase_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(src()),
            spec: ScoreSpec::Bm25f {
                index_id: ids.idx_text,
                query: "zero copy".into(),
                require_all: true,
                prefix: false,
                phrase: Some(vec!["Zero".into(), "Copy".into()]), // mixed-case phrase terms!
                top_k: Some(5),
            },
        }),
        terminal: TerminalSpec::Hits { fields: None, highlights: false },
    });
    let QueryResult::Hits(ph) = qe.execute(&engine, &phrase_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected Hits");
    };
    assert_eq!(ph.len(), 1);
    assert_eq!(ph[0].key, k_alpha);

    // P0-7: Greek final sigma (`"ΛΟΓΟΣ"` -> `"λογος"`) matches `Contains(body, "γος")` via trigram index!
    let greek_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(src()),
            expr: FilterExpr::Contains(ids.body, "γος".into()),
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(
        qe.execute(&engine, &greek_plan, ExecBudgets::default()).unwrap().result,
        QueryResult::Ids(vec![k_alpha])
    );
}

#[derive(Default)]
struct FullAuditRecorder {
    point_masks: Vec<(EntityKey, FieldMask)>,
    all_field_keys: Vec<EntityKey>,
    edge_adjs: Vec<(EntityKey, EdgeDir)>,
    subdb_ranges: Vec<(IndexId, Vec<u8>, Vec<u8>)>,
}

impl QueryReadRecorder for FullAuditRecorder {
    fn record_point_entity(&mut self, key: EntityKey, fields: &FieldMask) {
        self.point_masks.push((key, fields.clone()));
    }
    fn record_point_entity_all_fields(&mut self, key: EntityKey) {
        self.all_field_keys.push(key);
    }
    fn record_edge_adj(&mut self, entity: EntityKey, _rel_kinds: &[RelKindId], dir: EdgeDir) {
        self.edge_adjs.push((entity, dir));
    }
    fn record_subdb_range(&mut self, index_id: IndexId, low: &[u8], high: &[u8]) {
        self.subdb_ranges.push((index_id, low.to_vec(), high.to_vec()));
    }
}

#[test]
fn review_regression_read_recorder_building_transition_and_p1_p2_hardening() {
    let (engine, reg, ids) = open_sim(BuildPolicy::DeferredWatermark);
    let qe = QueryEngine::default();

    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("a1".into()),
                fields: vec![
                    ("tag".into(), CanonicalValue::String("t".into())),
                    ("updated_at".into(), CanonicalValue::Int(i64::MIN)),
                ],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("a2".into()),
                fields: vec![("tag".into(), CanonicalValue::String("t".into()))],
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("a1".into()),
                rel_kind: "CITES".into(),
                target: EntityTarget::ExternalId("a2".into()),
                weight: Some(1.0f64.to_bits()),
                info: None,
            },
        ])
        .unwrap();
    let k1 = engine.get_row("a1").unwrap().unwrap().key;
    let k2 = engine.get_row("a2").unwrap().unwrap().key;
    flush_all(&engine, &reg, &ids);

    // P0-8: Verify read recording across LiteralKeys, Rows(missing field), Rows(None), HasLink, GraphAnalyze, empty Score!
    let mut fm = FieldMask::empty();
    fm.insert(ids.title); // missing on `a1`!
    let mut rec = FullAuditRecorder::default();
    let rows_missing = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![k1]))),
        terminal: TerminalSpec::Rows { fields: Some(fm.clone()), preview_fields: Default::default() },
    });
    qe.execute_tracked(&engine, &rows_missing, ExecBudgets::default(), &mut rec).unwrap();
    assert!(rec.point_masks.iter().any(|(k, m)| *k == k1 && m.contains(ids.title)));

    let mut rec_all = FullAuditRecorder::default();
    let rows_all = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![k1]))),
        terminal: TerminalSpec::Rows { fields: None, preview_fields: Default::default() },
    });
    qe.execute_tracked(&engine, &rows_all, ExecBudgets::default(), &mut rec_all).unwrap();
    assert!(rec_all.all_field_keys.contains(&k1));

    let mut rec_link = FullAuditRecorder::default();
    let has_link = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false })),
            expr: FilterExpr::HasLink { rel_kinds: vec![ids.cites], dir: EdgeDir::Out, target: Some(k2) },
        }),
        terminal: TerminalSpec::Ids,
    });
    qe.execute_tracked(&engine, &has_link, ExecBudgets::default(), &mut rec_link).unwrap();
    assert!(rec_link.point_masks.iter().any(|(k, _)| *k == k1), "HasLink pushdown must record neighbor liveness");

    let mut rec_graph = FullAuditRecorder::default();
    let wcc_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![k1, k2]))),
        spec: GraphAnalyzeSpec::WeakComponents { rel_kinds: vec![ids.cites] },
    });
    qe.execute_tracked(&engine, &wcc_plan, ExecBudgets::default(), &mut rec_graph).unwrap();
    assert!(rec_graph.edge_adjs.iter().any(|(k, _)| *k == k1));

    // Empty vector index must still record subdb range!
    let mut rec_vec = FullAuditRecorder::default();
    let empty_vec = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false })),
            spec: ScoreSpec::VectorNear { index_id: ids.idx_vec, vector: vec![1.0, 0.0, 0.0, 0.0], top_k: 5 },
        }),
        terminal: TerminalSpec::Hits { fields: None, highlights: false },
    });
    qe.execute_tracked(&engine, &empty_vec, ExecBudgets::default(), &mut rec_vec).unwrap();
    assert!(!rec_vec.subdb_ranges.is_empty());

    // P1-1: Building -> Ready transition must immediately enable O1CountPushdown (not pinned as PrimaryScan!)
    let mut s2 = test_schema();
    s2.types.get_mut("Note").unwrap().indexes.insert(
        "note_updated_val".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["updated_at".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    engine.set_schema(&s2).unwrap();
    let cnt_upd = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false })),
            expr: FilterExpr::Eq(ids.updated_at, CanonicalValue::Int(i64::MIN)),
        }),
        terminal: TerminalSpec::Count,
    });
    let before_ready = qe.execute(&engine, &cnt_upd, ExecBudgets::default()).unwrap();
    assert!(!before_ready.explain.count_pushdown);
    while reg.drive_build_chunk(&engine, 1024).unwrap() {}
    let after_ready = qe.execute(&engine, &cnt_upd, ExecBudgets::default()).unwrap();
    assert!(after_ready.explain.count_pushdown, "PlanCache must not pin PrimaryScan across Building -> Ready!");
    assert_eq!(after_ready.result, QueryResult::Count(1));

    // P1-2: RecencyDecay does not overflow on `now_ms = 0, ms = i64::MIN`!
    let recency = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![k1]))),
            spec: ScoreSpec::RecencyDecay { field: ids.updated_at, now_ms: 0, half_life_ms: 1000.0 },
        }),
        terminal: TerminalSpec::Hits { fields: None, highlights: false },
    });
    let QueryResult::Hits(rh) = qe.execute(&engine, &recency, ExecBudgets::default()).unwrap().result else {
        panic!("expected Hits");
    };
    assert_eq!(rh.len(), 1);
    assert!(rh[0].score.is_finite());

    // P1-4: project_graph_terminal handles Count/Exists & rejects unsupported terminals
    let g_cnt = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::GraphAnalyze {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![k1, k2]))),
            spec: GraphAnalyzeSpec::WeakComponents { rel_kinds: vec![ids.cites] },
        }),
        terminal: TerminalSpec::Count,
    });
    assert_eq!(qe.execute(&engine, &g_cnt, ExecBudgets::default()).unwrap().result, QueryResult::Count(1));

    // P1-5: Mismatched cursor variant returns InvalidArgument
    let bad_cursor = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![k1]))),
            order: OrderSpec::EntityKey(OrderDir::Asc),
            after: Some(Cursor::Score { score: 1.0, key: k1 }),
            limit: Some(5),
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(qe.execute(&engine, &bad_cursor, ExecBudgets::default()).unwrap_err().code, ErrorCode::InvalidArgument);

    // P1-6: PPR huge seed weights `[1e308, 1e308]` normalize without overflowing to 0!
    let ppr_huge = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![k1, k2]))),
        spec: GraphAnalyzeSpec::Ppr {
            rel_kinds: vec![ids.cites],
            weighted: false,
            seeds: vec![(k1, 1e308), (k2, 1e308)],
            damping: 0.85,
            iterations: 20,
            tolerance: 1e-8,
        },
    });
    let QueryResult::GraphPpr(ppr_res) = qe.execute(&engine, &ppr_huge, ExecBudgets::default()).unwrap().result else {
        panic!("expected GraphPpr");
    };
    let ppr_sum: f64 = ppr_res.scores.iter().map(|(_, s)| *s).sum();
    assert!((ppr_sum - 1.0).abs() < 1e-6, "PPR scores must sum to 1.0 even for 1e308 seed weights");

    // P1-9: Negative Fuse weight returns InvalidArgument
    let bad_fuse = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![k1]))),
            spec: ScoreSpec::Fuse {
                inputs: vec![(ScoreSpec::RankIndex { index_id: ids.idx_rank }, -1.0)],
                method: FuseMethod::default(),
            },
        }),
        terminal: TerminalSpec::Hits { fields: None, highlights: false },
    });
    assert_eq!(qe.execute(&engine, &bad_fuse, ExecBudgets::default()).unwrap_err().code, ErrorCode::InvalidArgument);

    // P2-2: Invalid Regex fails immediately even on empty type!
    let author_type = engine.schema().type_by_name("Author").unwrap().id;
    let author_name = engine.schema().type_by_name("Author").unwrap().field_by_name("name").unwrap().id;
    let bad_re = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: author_type, include_trashed: false })),
            expr: FilterExpr::Regex(author_name, "[unclosed".into()),
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(qe.execute(&engine, &bad_re, ExecBudgets::default()).unwrap_err().code, ErrorCode::InvalidArgument);

    // P2-3 + Phase 0B: ExactSum is order-independent even across intermediate f64 overflow!
    // `[f64::MAX, f64::MAX, -f64::MAX]` and `[f64::MAX, -f64::MAX, f64::MAX]` both equal `f64::MAX`,
    // while `[f64::MAX, f64::MAX]` overflows cleanly at `try_total()` without poisoning non-finite `add`.
    let mut es = ExactSum::default();
    assert!(!es.add(f64::NAN));
    assert!(!es.add(f64::INFINITY));
    assert!(es.add(f64::MAX));
    assert!(es.add(f64::MAX));
    assert_eq!(es.try_total(), None, "unbalanced 2 * f64::MAX must report overflow");
    assert!(es.add(-f64::MAX));
    assert_eq!(es.try_total(), Some(f64::MAX), "intermediate overflow must cancel order-independently");
    assert_eq!(es.total(), f64::MAX);

    let mut es_tiny = ExactSum::default();
    assert!(es_tiny.add(f64::MAX));
    assert!(es_tiny.add(1e-300));
    assert!(es_tiny.add(-f64::MAX));
    assert_eq!(es_tiny.try_total(), Some(1e-300), "exact cancellation preserves sub-ULP low-band value");

    // Low-band cancellation + quantitative tiny fold + signed overflow + exact tie-break counterexamples!
    let mut es_neg_ov = ExactSum::default();
    assert!(es_neg_ov.add(-f64::MAX));
    assert!(es_neg_ov.add(-f64::MAX));
    assert_eq!(es_neg_ov.try_total(), None);
    assert_eq!(es_neg_ov.total(), f64::NEG_INFINITY);

    // High band cancels with low band to exact zero -> preserves tiny sub-2^-450 value bit-exactly!
    let two_512 = f64::from_bits((1023u64 + 512) << 52);
    let two_511 = f64::from_bits((1023u64 + 511) << 52);
    let mut es_cancel_tiny = ExactSum::default();
    assert!(es_cancel_tiny.add(two_512));
    assert!(es_cancel_tiny.add(-two_511));
    assert!(es_cancel_tiny.add(-two_511));
    assert!(es_cancel_tiny.add(1e-300));
    assert_eq!(es_cancel_tiny.try_total(), Some(1e-300));

    // High + low cancels to a small non-zero residual (`2^-449`) while `low` also keeps a separate
    // sub-`2^-450` part (`2^-502 + 2^-503`) in `tiny` -> MUST enter the unscaled fold branch so the
    // `tiny` part rounds `2^-449` up by 1 ULP (`2^-501`), killing inner `* -> +` on line 140!
    let two_neg_449 = f64::from_bits((1023u64 - 449) << 52);
    let two_neg_501 = f64::from_bits((1023u64 - 501) << 52);
    let two_neg_502 = f64::from_bits((1023u64 - 502) << 52);
    let two_neg_503 = f64::from_bits((1023u64 - 503) << 52);
    let mut es_fold = ExactSum::default();
    assert!(es_fold.add(two_512));
    assert!(es_fold.add(-two_511));
    assert!(es_fold.add(-two_511));
    assert!(es_fold.add(two_neg_449));
    assert!(es_fold.add(two_neg_502));
    assert!(es_fold.add(two_neg_503));
    assert_eq!(es_fold.try_total(), Some(two_neg_449 + two_neg_501));

    // `[f64::MAX, 2^970 (half-ULP), 1e-200]`: genuine positive overflow MUST stay in the scaled
    // branch and return `+inf` (never `NaN` from unscaled `f64::MAX + 2^970` inside `tiny`),
    // killing outer `* -> +` and `* -> /` on line 140!
    let half_ulp_max = f64::from_bits((1023u64 + 970) << 52);
    let mut es_pos_ov_tiny = ExactSum::default();
    assert!(es_pos_ov_tiny.add(f64::MAX));
    assert!(es_pos_ov_tiny.add(half_ulp_max));
    assert!(es_pos_ov_tiny.add(1e-200));
    assert_eq!(es_pos_ov_tiny.try_total(), None);
    assert_eq!(es_pos_ov_tiny.total(), f64::INFINITY);

    // Exact midpoint tie-breaks above 2^1000:
    // 1. `[2^1000, 2^947 (half-ULP), -1.0, 1e-200]`: true sum < midpoint -> rounds DOWN to `2^1000`!
    let two_1000 = f64::from_bits((1023u64 + 1000) << 52);
    let half_ulp_1000 = f64::from_bits((1023u64 + 947) << 52);
    let mut es_tie_down = ExactSum::default();
    assert!(es_tie_down.add(two_1000));
    assert!(es_tie_down.add(half_ulp_1000));
    assert!(es_tie_down.add(-1.0));
    assert!(es_tie_down.add(1e-200));
    assert_eq!(es_tie_down.try_total(), Some(two_1000));

    // 2. `[f64::MAX, 2^970 (half-ULP), -1.0, 1e-200]`: true sum < midpoint -> MUST NOT overflow (`Some(f64::MAX)`)!
    let mut es_no_spurious_ov = ExactSum::default();
    assert!(es_no_spurious_ov.add(f64::MAX));
    assert!(es_no_spurious_ov.add(half_ulp_max));
    assert!(es_no_spurious_ov.add(-1.0));
    assert!(es_no_spurious_ov.add(1e-200));
    assert_eq!(es_no_spurious_ov.try_total(), Some(f64::MAX));

    // 2b. `[f64::MAX, 2^970 (exact half-ULP), -1e-200]`: true sum is 1e-200 below exact midpoint ->
    //     MUST break the tie DOWNWARD to `Some(f64::MAX)` via `tiny_total != 0.0` (kills `!= -> ==`)!
    let mut es_tiny_tie_down = ExactSum::default();
    assert!(es_tiny_tie_down.add(f64::MAX));
    assert!(es_tiny_tie_down.add(half_ulp_max));
    assert!(es_tiny_tie_down.add(-1e-200));
    assert_eq!(es_tiny_tie_down.try_total(), Some(f64::MAX));

    // 3. `[2^1001, 2^948 (half-ULP), 1e-300]`: true sum > midpoint -> breaks tie UPWARD!
    let mut es_high_plus_tiny = ExactSum::default();
    let two_1001 = f64::from_bits((1023u64 + 1001) << 52);
    assert!(es_high_plus_tiny.add(two_1001));
    assert!(es_high_plus_tiny.add(f64::from_bits((1023u64 + 1001 - 53) << 52)));
    assert!(es_high_plus_tiny.add(1e-300));
    assert!(es_high_plus_tiny.try_total().unwrap() > two_1001);
}

#[test]
fn graph_analyze_filters_soft_trashed_literal_keys_and_records_read_set() {
    let (engine, _reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
    let qe = QueryEngine::default();

    // A -> B -> C with B soft-trashed (and C -> A so SCC would be 1 cycle if B leaked).
    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("A".into()),
                fields: vec![("title".into(), CanonicalValue::String("A".into()))],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("B".into()),
                fields: vec![("title".into(), CanonicalValue::String("B".into()))],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("C".into()),
                fields: vec![("title".into(), CanonicalValue::String("C".into()))],
            },
            WireOp::Link {
                rel_kind: "CITES".into(),
                source: EntityTarget::ExternalId("A".into()),
                target: EntityTarget::ExternalId("B".into()),
                weight: Some(1.0f64.to_bits()),
                info: None,
            },
            WireOp::Link {
                rel_kind: "CITES".into(),
                source: EntityTarget::ExternalId("B".into()),
                target: EntityTarget::ExternalId("C".into()),
                weight: Some(1.0f64.to_bits()),
                info: None,
            },
            WireOp::Link {
                rel_kind: "CITES".into(),
                source: EntityTarget::ExternalId("C".into()),
                target: EntityTarget::ExternalId("A".into()),
                weight: Some(1.0f64.to_bits()),
                info: None,
            },
            WireOp::Trash { target: EntityTarget::ExternalId("B".into()) },
        ])
        .unwrap();

    let ka = engine.get_row("A").unwrap().unwrap().key;
    let kb = engine.get_row("B").unwrap().unwrap().key;
    let kc = engine.get_row("C").unwrap().unwrap().key;
    let lit = || LogicalNode::Source(SourceSpec::LiteralKeys(vec![ka, kb, kc]));

    // 1. WeakComponents over LiteralKeys([A, B, C]) excludes trashed B (leaving {A}, {C} disconnected once C->A is removed)
    engine
        .execute_batch(&[WireOp::Unlink {
            rel_kind: Some("CITES".into()),
            source: EntityTarget::ExternalId("C".into()),
            target: Some(EntityTarget::ExternalId("A".into())),
        }])
        .unwrap();

    let wc_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(lit()),
        spec: GraphAnalyzeSpec::WeakComponents { rel_kinds: vec![ids.cites] },
    });
    let mut rec = FullAuditRecorder::default();
    let wc_out = qe.execute_tracked(&engine, &wc_plan, ExecBudgets::default(), &mut rec).unwrap();
    let QueryResult::GraphGroups(wc) = wc_out.result else { panic!("expected GraphGroups") };
    assert_eq!(wc, vec![vec![ka], vec![kc]], "trashed bridge B must not connect A and C");
    assert!(
        rec.point_masks.iter().any(|(k, _)| *k == kb),
        "ReadSet must track trashed node B for restore invalidation"
    );

    // 2. SCC, TopoSort, PPR, Leiden over LiteralKeys([A, B, C]) must all exclude trashed B.
    let scc_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(lit()),
        spec: GraphAnalyzeSpec::Scc { rel_kinds: vec![ids.cites] },
    });
    let QueryResult::GraphGroups(sccs) = qe.execute(&engine, &scc_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected GraphGroups");
    };
    assert!(!sccs.iter().flatten().any(|&k| k == kb));

    let topo_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(lit()),
        spec: GraphAnalyzeSpec::TopoSort { rel_kinds: vec![ids.cites] },
    });
    let QueryResult::GraphTopo(topo) = qe.execute(&engine, &topo_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected GraphTopo");
    };
    assert_eq!(topo.order, vec![ka, kc]);

    let ppr_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(lit()),
        spec: GraphAnalyzeSpec::Ppr {
            rel_kinds: vec![ids.cites],
            weighted: false,
            seeds: vec![(ka, 1.0), (kb, 1.0)],
            damping: 0.85,
            iterations: 20,
            tolerance: 1e-8,
        },
    });
    let QueryResult::GraphPpr(ppr) = qe.execute(&engine, &ppr_plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected GraphPpr");
    };
    assert!(!ppr.scores.iter().any(|&(k, _)| k == kb));

    let leiden_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(lit()),
        spec: GraphAnalyzeSpec::Leiden {
            rel_kinds: vec![ids.cites],
            weighted: false,
            resolution: 1.0,
            seed: 42,
            iterations: 5,
        },
    });
    let QueryResult::GraphGroups(comms) = qe.execute(&engine, &leiden_plan, ExecBudgets::default()).unwrap().result
    else {
        panic!("expected GraphGroups");
    };
    assert!(!comms.iter().flatten().any(|&k| k == kb));

    // 3. Contrast: SourceSpec::Type { include_trashed: true } DOES include B and bridges A -> B -> C!
    let wc_incl = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: true })),
        spec: GraphAnalyzeSpec::WeakComponents { rel_kinds: vec![ids.cites] },
    });
    let QueryResult::GraphGroups(wc_all) = qe.execute(&engine, &wc_incl, ExecBudgets::default()).unwrap().result else {
        panic!("expected GraphGroups");
    };
    assert_eq!(wc_all, vec![vec![ka, kb, kc]]);
}

#[test]
fn batch_d_bm25f_unbounded_query_succeeds_without_overflow() {
    let (engine, _reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
    let qe = QueryEngine::default();

    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("bm1".into()),
                fields: vec![("title".into(), CanonicalValue::String("nebula drift".into()))],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("bm2".into()),
                fields: vec![("title".into(), CanonicalValue::String("nebula cloud".into()))],
            },
        ])
        .unwrap();

    // ScoreSpec::Bm25f with `top_k: None` and no OrderSlice limit passes `usize::MAX` into BMW search.
    let plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false })),
            spec: ScoreSpec::Bm25f {
                index_id: ids.idx_text,
                query: "nebula".into(),
                require_all: false,
                prefix: false,
                phrase: None,
                top_k: None,
            },
        }),
        terminal: TerminalSpec::Hits { fields: None, highlights: false },
    });
    let QueryResult::Hits(hits) = qe.execute(&engine, &plan, ExecBudgets::default()).unwrap().result else {
        panic!("expected Hits");
    };
    assert_eq!(hits.len(), 2);
}

#[test]
fn batch_d_literal_keys_soft_trash_filtered_in_degrees_has_link_and_traversals() {
    let (engine, _reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
    let qe = QueryEngine::default();

    engine
        .execute_batch(&[
            WireOp::Create { type_name: "Note".into(), external_id: Some("A".into()), fields: vec![] },
            WireOp::Create { type_name: "Note".into(), external_id: Some("B".into()), fields: vec![] },
            WireOp::Create { type_name: "Note".into(), external_id: Some("C".into()), fields: vec![] },
            WireOp::Link {
                rel_kind: "CITES".into(),
                source: EntityTarget::ExternalId("A".into()),
                target: EntityTarget::ExternalId("B".into()),
                weight: Some(1.0f64.to_bits()),
                info: None,
            },
            WireOp::Link {
                rel_kind: "CITES".into(),
                source: EntityTarget::ExternalId("B".into()),
                target: EntityTarget::ExternalId("C".into()),
                weight: Some(1.0f64.to_bits()),
                info: None,
            },
            WireOp::Link {
                rel_kind: "CITES".into(),
                source: EntityTarget::ExternalId("A".into()),
                target: EntityTarget::ExternalId("C".into()),
                weight: Some(1.0f64.to_bits()),
                info: None,
            },
            WireOp::Trash { target: EntityTarget::ExternalId("B".into()) },
        ])
        .unwrap();

    let ka = engine.get_row("A").unwrap().unwrap().key;
    let kb = engine.get_row("B").unwrap().unwrap().key;
    let kc = engine.get_row("C").unwrap().unwrap().key;

    // 1. Degrees over LiteralKeys([A, B, C]) skips trashed B and counts only live edges (A->C = 1 each).
    let deg_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![ka, kb, kc]))),
        terminal: TerminalSpec::Degrees { rel_kinds: vec![ids.cites], dir: EdgeDir::Both },
    });
    let mut rec_deg = FullAuditRecorder::default();
    let deg_out = qe.execute_tracked(&engine, &deg_plan, ExecBudgets::default(), &mut rec_deg).unwrap();
    assert_eq!(deg_out.result, QueryResult::Degrees(vec![(ka, 1), (kc, 1)]));
    assert!(rec_deg.point_masks.iter().any(|(k, _)| *k == kb), "Degrees must track trashed subject for restore");

    // 2. HasLink over LiteralKeys([B]) returns empty even though B->C points to live C!
    let hl_any = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![ka, kb]))),
            expr: FilterExpr::HasLink { rel_kinds: vec![ids.cites], dir: EdgeDir::Out, target: None },
        }),
        terminal: TerminalSpec::Ids,
    });
    let mut rec_hl = FullAuditRecorder::default();
    let hl_out = qe.execute_tracked(&engine, &hl_any, ExecBudgets::default(), &mut rec_hl).unwrap();
    assert_eq!(hl_out.result, QueryResult::Ids(vec![ka]));
    assert!(rec_hl.point_masks.iter().any(|(k, _)| *k == kb), "HasLink must track trashed subject for restore");

    let hl_target = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![ka, kb]))),
            expr: FilterExpr::HasLink { rel_kinds: vec![ids.cites], dir: EdgeDir::Out, target: Some(kc) },
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(qe.execute(&engine, &hl_target, ExecBudgets::default()).unwrap().result, QueryResult::Ids(vec![ka]));

    // EdgeDir::In with explicit targets (live, trashed, and non-matching) on LiteralKeys([kc]).
    let hl_in_live = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![kc]))),
            expr: FilterExpr::HasLink { rel_kinds: vec![ids.cites], dir: EdgeDir::In, target: Some(ka) },
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(qe.execute(&engine, &hl_in_live, ExecBudgets::default()).unwrap().result, QueryResult::Ids(vec![kc]));

    let hl_in_trashed = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![kc]))),
            expr: FilterExpr::HasLink { rel_kinds: vec![ids.cites], dir: EdgeDir::In, target: Some(kb) },
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(qe.execute(&engine, &hl_in_trashed, ExecBudgets::default()).unwrap().result, QueryResult::Ids(vec![]));

    let hl_in_mismatch = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![kc]))),
            expr: FilterExpr::HasLink { rel_kinds: vec![ids.cites], dir: EdgeDir::In, target: Some(kc) },
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(qe.execute(&engine, &hl_in_mismatch, ExecBudgets::default()).unwrap().result, QueryResult::Ids(vec![]));

    // Live Type source pushes HasLink { target: Some(kc) } into `HasLinkDriveFromTarget`.
    let hl_pushdown = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false })),
            expr: FilterExpr::HasLink { rel_kinds: vec![ids.cites], dir: EdgeDir::Out, target: Some(kc) },
        }),
        terminal: TerminalSpec::Ids,
    });
    let hl_push_out = qe.execute(&engine, &hl_pushdown, ExecBudgets::default()).unwrap();
    assert_eq!(hl_push_out.result, QueryResult::Ids(vec![ka]));
    assert!(
        hl_push_out.explain.pushed_filters.iter().any(|s| s == "HasLinkDriveFromTarget"),
        "live Type HasLink with explicit target must push down via HasLinkDriveFromTarget: {:?}",
        hl_push_out.explain.pushed_filters
    );

    // 3. Hops & ShortestPath from LiteralKeys([B]) return empty while include_trashed: true includes B.
    let hops_trashed = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Traverse {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![kb]))),
            spec: TraverseSpec::Hops { rel_kinds: vec![ids.cites], dir: EdgeDir::Out, min_hops: 0, max_hops: 2 },
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(qe.execute(&engine, &hops_trashed, ExecBudgets::default()).unwrap().result, QueryResult::Ids(vec![]));

    let sp_trashed = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Traverse {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![kb]))),
            spec: TraverseSpec::ShortestPath { rel_kinds: vec![ids.cites], dir: EdgeDir::Out, target: kc, max_hops: 2 },
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(qe.execute(&engine, &sp_trashed, ExecBudgets::default()).unwrap().result, QueryResult::Ids(vec![]));

    // 4. Explicit `include_trashed: true` DOES include B in Degrees and HasLink.
    let deg_incl = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: true })),
        terminal: TerminalSpec::Degrees { rel_kinds: vec![ids.cites], dir: EdgeDir::Both },
    });
    assert_eq!(
        qe.execute(&engine, &deg_incl, ExecBudgets::default()).unwrap().result,
        QueryResult::Degrees(vec![(ka, 2), (kb, 2), (kc, 2)])
    );

    let hl_incl = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: true })),
            expr: FilterExpr::HasLink { rel_kinds: vec![ids.cites], dir: EdgeDir::Out, target: Some(kc) },
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(qe.execute(&engine, &hl_incl, ExecBudgets::default()).unwrap().result, QueryResult::Ids(vec![ka, kb]));
}

#[test]
fn batch_d_plan_cache_skips_failed_index_and_invalidates_on_maint_seq() {
    // 1. Direct PlanCache unit tests for `(schema_epoch, maint_seq)` versioning & stale put rejection.
    let cache = elmdb_query::PlanCache::new(16);
    let plan_a = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::AllEntities { include_trashed: false })),
        terminal: TerminalSpec::Count,
    });
    let plan_b = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::AllEntities { include_trashed: false })),
        terminal: TerminalSpec::Ids,
    });
    let strat_a = elmdb_query::CachedStrategy {
        access_label: "A".into(),
        chosen_index: None,
        use_count_pushdown: false,
        order_plan: None,
        use_trigram_index: None,
    };
    let strat_b = elmdb_query::CachedStrategy {
        access_label: "B".into(),
        chosen_index: None,
        use_count_pushdown: false,
        order_plan: None,
        use_trigram_index: None,
    };
    let scope = elmdb_storage::LockScopeId::DEFAULT;
    let ka_m0 = elmdb_query::PlanShapeKey::from_plan(scope, 1, 0, &plan_a);
    let kb_m0 = elmdb_query::PlanShapeKey::from_plan(scope, 1, 0, &plan_b);
    cache.put(ka_m0.clone(), strat_a.clone());
    cache.put(kb_m0.clone(), strat_b.clone());
    assert_eq!(cache.stats().entries, 2);
    assert_eq!(cache.get(&ka_m0).as_deref(), Some(&strat_a));
    assert_eq!(cache.get(&kb_m0).as_deref(), Some(&strat_b));
    assert_eq!(cache.stats().hits, 2);

    // Advancing `maint_seq` within the same `schema_epoch` clears prior entries automatically.
    let ka_m1 = elmdb_query::PlanShapeKey::from_plan(scope, 1, 1, &plan_a);
    assert_eq!(cache.get(&ka_m1), None);
    assert_eq!(cache.stats().entries, 0);
    assert_eq!(cache.stats().maint_seq, 1);
    cache.put(ka_m1.clone(), strat_a.clone());
    assert_eq!(cache.stats().entries, 1);

    // Stale `put` / `get` from an older `maint_seq` must be ignored and must not pollute the cache.
    cache.put(kb_m0.clone(), strat_a.clone());
    assert_eq!(cache.stats().entries, 1);
    assert_eq!(cache.get(&ka_m0), None);
    assert_eq!(cache.get(&ka_m1).as_deref(), Some(&strat_a));

    // Advancing `maint_seq` directly via `put()` clears old entries and updates version.
    let kb_m2 = elmdb_query::PlanShapeKey::from_plan(scope, 1, 2, &plan_b);
    cache.put(kb_m2.clone(), strat_a.clone());
    assert_eq!(cache.stats().entries, 1);
    assert_eq!(cache.stats().maint_seq, 2);
    assert_eq!(cache.get(&ka_m1), None);
    assert_eq!(cache.get(&kb_m2).as_deref(), Some(&strat_a));

    // 2. End-to-end: BuildState::Failed must not poison PlanCache; rebuild restores O1CountPushdown.
    let (engine, reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
    let qe = QueryEngine::default();
    let idx_tag = engine.schema().indexes.iter().find(|i| i.name == "note_tag").unwrap().id;
    engine
        .execute_batch(&[WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("f1".into()),
            fields: vec![("tag".into(), CanonicalValue::String("alpha".into()))],
        }])
        .unwrap();

    // Force `note_tag` index into BuildState::Failed at the current schema_epoch.
    engine
        .run_maintenance_write(|txn, _schema, dbs| {
            elmdb_projections::state::write_build_state(
                txn,
                dbs,
                idx_tag,
                &elmdb_projections::BuildState::Failed {
                    code: ErrorCode::InvalidArgument,
                    message: "simulated failure".into(),
                },
            )
        })
        .unwrap();

    let count_eq = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false })),
            expr: FilterExpr::Eq(ids.tag, CanonicalValue::String("alpha".into())),
        }),
        terminal: TerminalSpec::Count,
    });
    let degraded = qe.execute(&engine, &count_eq, ExecBudgets::default()).unwrap();
    assert!(!degraded.explain.count_pushdown);
    assert_eq!(degraded.result, QueryResult::Count(1));
    assert_eq!(qe.cache_stats().entries, 0, "degraded plan must not be cached while an index is Failed");

    // Rebuild index (same schema_epoch, advances maint_seq) -> O1CountPushdown immediately restored & cached!
    reg.rebuild(&engine, Some(idx_tag)).unwrap();
    let recovered = qe.execute(&engine, &count_eq, ExecBudgets::default()).unwrap();
    assert!(recovered.explain.count_pushdown, "O1CountPushdown must be restored immediately after rebuild");
    assert!(!recovered.explain.plan_cache_hit);
    assert_eq!(recovered.result, QueryResult::Count(1));
    let hit = qe.execute(&engine, &count_eq, ExecBudgets::default()).unwrap();
    assert!(hit.explain.plan_cache_hit);
    assert!(hit.explain.count_pushdown);

    // Maintenance write bumping `maint_seq` without calling `qe.clear_cache()` still invalidates PlanCache!
    engine.run_maintenance_write(|_txn, _schema, _dbs| Ok(())).unwrap();
    let post_maint = qe.execute(&engine, &count_eq, ExecBudgets::default()).unwrap();
    assert!(!post_maint.explain.plan_cache_hit, "PlanCache must self-invalidate on maint_seq advance");
    assert!(post_maint.explain.count_pushdown);
}

#[test]
fn batch_d_leiden_normalizes_extreme_weights_without_overflow() {
    let (engine, _reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
    let qe = QueryEngine::default();

    engine
        .execute_batch(&[
            WireOp::Create { type_name: "Note".into(), external_id: Some("L1".into()), fields: vec![] },
            WireOp::Create { type_name: "Note".into(), external_id: Some("L2".into()), fields: vec![] },
            WireOp::Create { type_name: "Note".into(), external_id: Some("L3".into()), fields: vec![] },
            WireOp::Create { type_name: "Note".into(), external_id: Some("L4".into()), fields: vec![] },
            // Mutual f64::MAX edges sum to f64::INFINITY without max_w normalization!
            WireOp::Link {
                rel_kind: "CITES".into(),
                source: EntityTarget::ExternalId("L1".into()),
                target: EntityTarget::ExternalId("L2".into()),
                weight: Some(f64::MAX.to_bits()),
                info: None,
            },
            WireOp::Link {
                rel_kind: "CITES".into(),
                source: EntityTarget::ExternalId("L2".into()),
                target: EntityTarget::ExternalId("L1".into()),
                weight: Some(f64::MAX.to_bits()),
                info: None,
            },
            WireOp::Link {
                rel_kind: "CITES".into(),
                source: EntityTarget::ExternalId("L3".into()),
                target: EntityTarget::ExternalId("L4".into()),
                weight: Some(f64::MAX.to_bits()),
                info: None,
            },
            WireOp::Link {
                rel_kind: "CITES".into(),
                source: EntityTarget::ExternalId("L4".into()),
                target: EntityTarget::ExternalId("L3".into()),
                weight: Some(f64::MAX.to_bits()),
                info: None,
            },
            // Tiny bridge underflows to 0.0 under max_w scaling and is safely skipped.
            WireOp::Link {
                rel_kind: "CITES".into(),
                source: EntityTarget::ExternalId("L2".into()),
                target: EntityTarget::ExternalId("L3".into()),
                weight: Some(f64::MIN_POSITIVE.to_bits()),
                info: None,
            },
        ])
        .unwrap();

    let k1 = engine.get_row("L1").unwrap().unwrap().key;
    let k2 = engine.get_row("L2").unwrap().unwrap().key;
    let k3 = engine.get_row("L3").unwrap().unwrap().key;
    let k4 = engine.get_row("L4").unwrap().unwrap().key;

    let weighted_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![k1, k2, k3, k4]))),
        spec: GraphAnalyzeSpec::Leiden {
            rel_kinds: vec![ids.cites],
            weighted: true,
            resolution: 1.0,
            seed: 7,
            iterations: 5,
        },
    });
    let QueryResult::GraphGroups(groups) = qe.execute(&engine, &weighted_plan, ExecBudgets::default()).unwrap().result
    else {
        panic!("expected GraphGroups");
    };
    assert_eq!(groups, vec![vec![k1, k2], vec![k3, k4]]);

    // Unweighted Leiden still groups connected edges cleanly (guards `max_w > 0.0` fallback to `scale = 1.0`).
    let unweighted_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![k1, k2, k3, k4]))),
        spec: GraphAnalyzeSpec::Leiden {
            rel_kinds: vec![ids.cites],
            weighted: false,
            resolution: 1.0,
            seed: 7,
            iterations: 5,
        },
    });
    let QueryResult::GraphGroups(unweighted_groups) =
        qe.execute(&engine, &unweighted_plan, ExecBudgets::default()).unwrap().result
    else {
        panic!("expected GraphGroups");
    };
    assert!(
        unweighted_groups.iter().any(|g| g.len() > 1),
        "unweighted Leiden must retain edges instead of returning all singletons: {unweighted_groups:?}"
    );

    // Direct CsrGraph with an injected f64::INFINITY weight must not poison `max_w` and drop finite edges.
    let manual = elmdb_query::CsrGraph {
        keys: vec![k1, k2, k3],
        offsets: vec![0, 2, 3, 3],
        targets: vec![1, 2, 0],
        weights: Some(vec![10.0, f64::INFINITY, 10.0]),
    };
    let manual_groups = elmdb_query::leiden_communities(&manual, 1.0, 7, 5, None).unwrap();
    assert_eq!(manual_groups, vec![vec![k1, k2], vec![k3]]);
}

#[test]
fn batch_d_order_index_checks_collator_stamp_when_limit_within_missing_keys() {
    let (engine, _reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
    let qe = QueryEngine::default();

    // 3 rows with missing title (in TAG_MISSING) + 1 row with string title (in TAG_ORDER).
    engine
        .execute_batch(&[
            WireOp::Create { type_name: "Note".into(), external_id: Some("m1".into()), fields: vec![] },
            WireOp::Create { type_name: "Note".into(), external_id: Some("m2".into()), fields: vec![] },
            WireOp::Create { type_name: "Note".into(), external_id: Some("m3".into()), fields: vec![] },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("s1".into()),
                fields: vec![("title".into(), CanonicalValue::String("Zebra".into()))],
            },
        ])
        .unwrap();

    // Corrupt TAG_STAMP (`0x00`) in the Order index sub-DB.
    let order_idx = engine.schema().indexes.iter().find(|i| i.name == "note_title_order").unwrap().clone();
    engine
        .run_maintenance_write(|txn, _schema, _dbs| {
            let db = txn.open_subdb(&order_idx.tree_name(), elmdb_storage::DbFlags::DEFAULT)?;
            txn.put(db, &[0x00], &[0xAA; 32])?;
            Ok(())
        })
        .unwrap();

    // Asc order with `limit: Some(2)` (<= 3 missing keys) MUST NOT trust the corrupted collator
    // stamp: optimizer skips the stale Order index (`order_pushdown == None`) and falls back cleanly
    // to primary scan + live ICU collation!
    let plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false })),
            order: OrderSpec::Field { field: ids.title, dir: OrderDir::Asc, locale: Some("en-US".into()) },
            after: None,
            limit: Some(2),
        }),
        terminal: TerminalSpec::Ids,
    });
    let out = qe.execute(&engine, &plan, ExecBudgets::default()).unwrap();
    assert_eq!(out.explain.order_pushdown, None, "corrupted stamp must prevent Order index pushdown");
    assert_eq!(out.explain.access_path, "PrimaryScan");
    assert_eq!(out.result, QueryResult::Ids(vec![EntityKey(1), EntityKey(2)]));
}

#[test]
fn phase0b_sum_order_independent_overflow_and_long_phrase_word() {
    let (engine, _reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
    let qe = QueryEngine::default();

    // 1. `TerminalSpec::Sum` with `[f64::MAX, f64::MAX, -f64::MAX]` succeeds with `f64::MAX` regardless of order!
    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n1".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("hello world".into())),
                    ("score".into(), CanonicalValue::Float(f64::MAX)),
                ],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n2".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("hello".into())),
                    ("score".into(), CanonicalValue::Float(f64::MAX)),
                ],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n3".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("cancel".into())),
                    ("score".into(), CanonicalValue::Float(-f64::MAX)),
                ],
            },
        ])
        .unwrap();

    let sum_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false })),
        terminal: TerminalSpec::Sum(ids.score),
    });
    match qe.execute(&engine, &sum_plan, ExecBudgets::default()).unwrap().result {
        QueryResult::Sum(v) => assert_eq!(v, f64::MAX),
        other => panic!("expected Sum(f64::MAX), got {other:?}"),
    }

    // Trashing `n3` leaves `[f64::MAX, f64::MAX]` -> genuine overflow -> `ResourceLimit`!
    engine.execute_batch(&[WireOp::Trash { target: EntityTarget::ExternalId("n3".into()) }]).unwrap();
    let ov_err = qe.execute(&engine, &sum_plan, ExecBudgets::default()).unwrap_err();
    assert_eq!(ov_err.code, ErrorCode::ResourceLimit);

    // 2. Phrase query ending on a word > 128 bytes MUST NOT falsely match `"hello"`!
    let long_word = "z".repeat(140);
    let phrase_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false })),
            spec: ScoreSpec::Bm25f {
                index_id: ids.idx_text,
                query: "hello".into(),
                require_all: false,
                prefix: false,
                phrase: Some(vec![format!("hello {long_word}")]),
                top_k: Some(10),
            },
        }),
        terminal: TerminalSpec::Ids,
    });
    match qe.execute(&engine, &phrase_plan, ExecBudgets::default()).unwrap().result {
        QueryResult::Ids(ids_out) => assert!(ids_out.is_empty(), "phrase ending on >128B word must not match 'hello'"),
        other => panic!("expected empty Ids, got {other:?}"),
    }
}

#[test]
fn pr273_review_oversized_text_rank_zero_unique_num_sum_and_inf() {
    let mut s = test_schema();
    s.types.get_mut("Note").unwrap().indexes.insert(
        "note_uniq_pair".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["title".into(), "score".into()],
                unique: true,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    let store = SimKvStore::new(SimKvConfig::default());
    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let engine = Engine::open_with_projections(store, SimClock::new(1_700_000_000_000), Arc::clone(&reg) as _).unwrap();
    engine.set_schema(&s).unwrap();
    let ids = resolve_ids(&engine.schema());
    let qe = QueryEngine::default();

    let big_str = "a".repeat(300); // forces TAG_LONG in compound unique index
    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("u1".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String(big_str.clone())),
                    ("body".into(), CanonicalValue::String("alpha beta".into())),
                    ("score".into(), CanonicalValue::Int(1)),
                ],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("s1".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("s1".into())),
                    ("score".into(), CanonicalValue::Int((1i64 << 60) + 1)),
                ],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("s2".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("s2".into())),
                    ("score".into(), CanonicalValue::Int(-(1i64 << 60))),
                ],
            },
        ])
        .unwrap();

    // 1. Compound TAG_LONG unique index treats Int(1) == Float(1.0) as duplicate.
    let dup_err = engine
        .execute_batch(&[WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("u2".into()),
            fields: vec![
                ("title".into(), CanonicalValue::String(big_str)),
                ("score".into(), CanonicalValue::Float(1.0)),
            ],
        }])
        .unwrap_err();
    assert_eq!(dup_err.code, ErrorCode::UniqueViolation);

    // 2. Oversized >128B term with `require_all: true` and `query + phrase` MUST return empty.
    let huge = "x".repeat(140);
    for (q, req_all, phrase) in
        [(format!("alpha {huge}"), true, None), (huge.clone(), false, Some(vec!["alpha beta".into()]))]
    {
        let plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Score {
                input: Box::new(LogicalNode::Source(SourceSpec::Type {
                    type_id: ids.note_type,
                    include_trashed: false,
                })),
                spec: ScoreSpec::Bm25f {
                    index_id: ids.idx_text,
                    query: q,
                    require_all: req_all,
                    prefix: false,
                    phrase,
                    top_k: Some(10),
                },
            }),
            terminal: TerminalSpec::Ids,
        });
        match qe.execute(&engine, &plan, ExecBudgets::default()).unwrap().result {
            QueryResult::Ids(out) => assert!(out.is_empty(), "oversized term must not be silently dropped"),
            other => panic!("expected empty Ids, got {other:?}"),
        }
    }

    // 3. `drain_rank_chunk_with_receipt(..., 0)` is a clean no-op `(0, None)`.
    let (pushes, receipt) = elmdb_projections::rank::drain_rank_chunk_with_receipt(&engine, ids.idx_rank, 0).unwrap();
    assert_eq!(pushes, 0);
    assert!(receipt.is_none());

    // 4. `TerminalSpec::Sum` preserves exact `i64 > 2^53` cancellation: 1 + ((1<<60)+1) + (-(1<<60)) == 2.0.
    let sum_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false })),
        terminal: TerminalSpec::Sum(ids.score),
    });
    match qe.execute(&engine, &sum_plan, ExecBudgets::default()).unwrap().result {
        QueryResult::Sum(v) => assert_eq!(v, 2.0, "i64 > 2^53 sum must cancel exactly"),
        other => panic!("expected Sum(2.0), got {other:?}"),
    }

    // 5. `compare_values_total` orders `Float(-inf) < Int(0) < Float(+inf)` in `OrderSlice` cursor comparisons,
    //    and `ScoreSpec::FuzzyLabel` charges DFA memory against `max_heap_bytes`.
    engine
        .execute_batch(&[WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("zero_int".into()),
            fields: vec![
                ("title".into(), CanonicalValue::String("fuzzy_target".into())),
                ("score".into(), CanonicalValue::Int(0)),
            ],
        }])
        .unwrap();
    let k_zi = engine.get_row("zero_int").unwrap().unwrap().key;
    let after_neg_inf = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![k_zi]))),
            order: elmdb_query::OrderSpec::Field { field: ids.score, dir: elmdb_query::OrderDir::Asc, locale: None },
            after: Some(elmdb_query::Cursor::Field {
                value: CanonicalValue::Float(f64::NEG_INFINITY),
                key: EntityKey(0),
            }),
            limit: None,
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(
        qe.execute(&engine, &after_neg_inf, ExecBudgets::default()).unwrap().result,
        QueryResult::Ids(vec![k_zi])
    );

    let after_pos_inf = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![k_zi]))),
            order: elmdb_query::OrderSpec::Field { field: ids.score, dir: elmdb_query::OrderDir::Asc, locale: None },
            after: Some(elmdb_query::Cursor::Field { value: CanonicalValue::Float(f64::INFINITY), key: EntityKey(0) }),
            limit: None,
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(qe.execute(&engine, &after_pos_inf, ExecBudgets::default()).unwrap().result, QueryResult::Ids(vec![]));

    let fuzzy_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![k_zi]))),
            spec: ScoreSpec::FuzzyLabel { field: ids.title, query: "fuzzy_target".into(), max_distance: 2 },
        }),
        terminal: TerminalSpec::Ids,
    });
    let budget_err =
        qe.execute(&engine, &fuzzy_plan, ExecBudgets { max_heap_bytes: 64, ..Default::default() }).unwrap_err();
    assert_eq!(budget_err.code, ErrorCode::ResourceLimit);

    // P1-7: Multi-byte UTF-8 FuzzyLabel query charges UTF-8 prefix expansion and rejects under tight budget.
    let mb_fuzzy = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![k_zi]))),
            spec: ScoreSpec::FuzzyLabel {
                field: ids.title,
                query: "東京大阪京都名古屋札幌福岡".into(),
                max_distance: 2,
            },
        }),
        terminal: TerminalSpec::Ids,
    });
    let mb_err =
        qe.execute(&engine, &mb_fuzzy, ExecBudgets { max_heap_bytes: 1024 * 1024, ..Default::default() }).unwrap_err();
    assert_eq!(mb_err.code, ErrorCode::ResourceLimit);

    // P1-9: Pre-cancelled Count fast-path returns Cancelled before scanning index!
    let cancel = std::sync::atomic::AtomicBool::new(true);
    let count_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false })),
            expr: FilterExpr::Eq(ids.score, CanonicalValue::Float(1.0)),
        }),
        terminal: TerminalSpec::Count,
    });
    let cancel_err =
        qe.execute(&engine, &count_plan, ExecBudgets { cancel: Some(&cancel), ..Default::default() }).unwrap_err();
    assert_eq!(cancel_err.code, ErrorCode::Cancelled);

    // P2-8: a page after a cursor seeks in the index of its order field and says so. A `Filter` over
    // `include_trashed: true` reads no index and claims none.
    let after_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false })),
            order: elmdb_query::OrderSpec::Field { field: ids.score, dir: elmdb_query::OrderDir::Asc, locale: None },
            after: Some(elmdb_query::Cursor::Field { value: CanonicalValue::Int(0), key: EntityKey(0) }),
            limit: Some(5),
        }),
        terminal: TerminalSpec::Ids,
    });
    let after_out = qe.execute(&engine, &after_plan, ExecBudgets::default()).unwrap();
    assert_eq!(after_out.explain.chosen_indexes.len(), 1);
    assert_eq!(after_out.explain.order_pushdown.as_ref(), after_out.explain.chosen_indexes.first());

    let trashed_filter = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: true })),
            expr: FilterExpr::Eq(ids.score, CanonicalValue::Float(1.0)),
        }),
        terminal: TerminalSpec::Ids,
    });
    let tf_out = qe.execute(&engine, &trashed_filter, ExecBudgets::default()).unwrap();
    assert!(tf_out.explain.chosen_indexes.is_empty(), "Filter over include_trashed must not claim ValueIndex pushdown");
}

#[test]
fn phase2_fast_path_telemetry_and_mutant_boundaries() {
    use elmdb_query::ExecMode;

    #[derive(Default)]
    struct SpyRecorder {
        point_entities: usize,
        indexed_eq: usize,
        edge_adj: usize,
        subdb_ranges: usize,
    }
    impl QueryReadRecorder for SpyRecorder {
        fn record_point_entity(&mut self, _key: EntityKey, _fields: &FieldMask) {
            self.point_entities += 1;
        }
        fn record_indexed_eq(&mut self, _index_id: IndexId, _value_hash: u64) {
            self.indexed_eq += 1;
        }
        fn record_edge_adj(&mut self, _entity: EntityKey, _rel_kinds: &[RelKindId], _dir: EdgeDir) {
            self.edge_adj += 1;
        }
        fn record_subdb_range(&mut self, _index_id: IndexId, _low: &[u8], _high: &[u8]) {
            self.subdb_ranges += 1;
        }
    }

    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::new(10_000);
    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let engine = Engine::open_with_projections(store, clock, Arc::clone(&reg) as _).unwrap();

    let mut rec_fields = BTreeMap::new();
    rec_fields.insert("b".into(), RawField { kind: RawFieldKind::Boolean, optional: true, nullable: true });
    rec_fields.insert("i".into(), RawField { kind: RawFieldKind::Integer, optional: true, nullable: true });
    rec_fields.insert("ts".into(), RawField { kind: RawFieldKind::Timestamp, optional: true, nullable: true });
    rec_fields.insert(
        "r".into(),
        RawField {
            kind: RawFieldKind::Ref { to: vec!["Rec".into()], on_delete: elmdb_engine::OnDeletePolicy::AllowDangling },
            optional: true,
            nullable: true,
        },
    );
    rec_fields.insert("s".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    rec_fields.insert("f".into(), RawField { kind: RawFieldKind::Any, optional: true, nullable: true });
    rec_fields.insert("a".into(), RawField { kind: RawFieldKind::Integer, optional: true, nullable: true });
    rec_fields.insert("c".into(), RawField { kind: RawFieldKind::Integer, optional: true, nullable: true });
    rec_fields.insert("d".into(), RawField { kind: RawFieldKind::Integer, optional: true, nullable: true });

    let mut rec_indexes = BTreeMap::new();
    rec_indexes.insert(
        "cov_all".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["b".into(), "i".into(), "ts".into(), "r".into(), "s".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    rec_indexes.insert(
        "idx_i".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["i".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    rec_indexes.insert(
        "idx_s".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["s".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    rec_indexes.insert(
        "idx_f".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["f".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    rec_indexes.insert(
        "idx_ab".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["a".into(), "c".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    rec_indexes.insert(
        "idx_a".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["a".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    rec_indexes.insert(
        "idx_d".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["d".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );

    let mut types = BTreeMap::new();
    types.insert("Rec".into(), RawType { fields: rec_fields, indexes: rec_indexes, ..Default::default() });
    let mut relations = BTreeMap::new();
    relations.insert(
        "link".into(),
        RawRelation {
            cardinality: Cardinality::ManyToMany,
            acyclic: false,
            weighted: true,
            endpoints: vec![RawEndpoint { source: "Rec".into(), target: "Rec".into() }],
            declared_by: None,
        },
    );
    engine.set_schema(&RawSchema { types, relations }).unwrap();

    let schema = engine.schema();
    let tid = schema.type_by_name("Rec").unwrap().id;
    let tdef = schema.type_by_id(tid).unwrap();
    let fb = tdef.field_by_name("b").unwrap().id;
    let fi = tdef.field_by_name("i").unwrap().id;
    let fts = tdef.field_by_name("ts").unwrap().id;
    let fr = tdef.field_by_name("r").unwrap().id;
    let fs = tdef.field_by_name("s").unwrap().id;
    let ff = tdef.field_by_name("f").unwrap().id;
    let fa = tdef.field_by_name("a").unwrap().id;
    let fc = tdef.field_by_name("c").unwrap().id;
    let fd = tdef.field_by_name("d").unwrap().id;
    let rlink = schema.relation_by_name("link").unwrap().id;

    // Seed 520 live entities + 1 trashed entity + 3-hop chain e0 -> e1 -> e2 -> e3.
    engine
        .execute_batch(&[WireOp::Create {
            type_name: "Rec".into(),
            external_id: Some("ref-seed".into()),
            fields: vec![],
        }])
        .unwrap();
    let mut ops = Vec::new();
    for idx in 0..520i64 {
        ops.push(WireOp::Create {
            type_name: "Rec".into(),
            external_id: Some(format!("e{idx}")),
            fields: vec![
                ("b".into(), CanonicalValue::Bool(idx % 2 == 0)),
                ("i".into(), CanonicalValue::Int(idx % 10)),
                ("ts".into(), CanonicalValue::Timestamp { ms: 1_000 + idx, ns: 5 }),
                ("r".into(), CanonicalValue::String("ref-seed".into())),
                ("s".into(), CanonicalValue::String(if idx == 0 { "alpha".into() } else { format!("item-{idx:04}") })),
                ("f".into(), CanonicalValue::Float(idx as f64)),
                ("a".into(), CanonicalValue::Int(if idx < 64 { 1 } else { 2 })),
                ("c".into(), CanonicalValue::Int(idx)),
                ("d".into(), CanonicalValue::Int(if idx < 513 { 1 } else { 2 })),
            ],
        });
    }
    ops.push(WireOp::Destroy { target: EntityTarget::ExternalId("ref-seed".into()) });
    engine.execute_batch(&ops).unwrap();
    let keys: Vec<EntityKey> = (0..520).map(|i| engine.get_row(&format!("e{i}")).unwrap().unwrap().key).collect();
    engine
        .execute_batch(&[
            WireOp::Create { type_name: "Rec".into(), external_id: Some("trashed".into()), fields: vec![] },
            WireOp::Link {
                rel_kind: "link".into(),
                source: EntityTarget::ExternalId("e0".into()),
                target: EntityTarget::ExternalId("e1".into()),
                weight: Some(1.0f64.to_bits()),
                info: None,
            },
            WireOp::Link {
                rel_kind: "link".into(),
                source: EntityTarget::ExternalId("e1".into()),
                target: EntityTarget::ExternalId("e2".into()),
                weight: Some(1.0f64.to_bits()),
                info: None,
            },
            WireOp::Link {
                rel_kind: "link".into(),
                source: EntityTarget::ExternalId("e2".into()),
                target: EntityTarget::ExternalId("e3".into()),
                weight: Some(1.0f64.to_bits()),
                info: None,
            },
            WireOp::Trash { target: EntityTarget::ExternalId("trashed".into()) },
        ])
        .unwrap();

    let qe = QueryEngine::default();

    // 1. CoveringRows across ALL 5 scalar hints (`Bool`, `Int`, `Timestamp`, `Ref`, `String`) and ALL 3 AST shapes!
    let mut all5 = FieldMask::empty();
    for f in [fb, fi, fts, fr, fs] {
        all5.insert(f);
    }
    let cov_filter = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            expr: FilterExpr::Eq(fb, CanonicalValue::Bool(true)),
        }),
        terminal: TerminalSpec::Rows { fields: Some(all5.clone()), preview_fields: Default::default() },
    });
    let cov_f_out = qe.execute(&engine, &cov_filter, ExecBudgets::default()).unwrap();
    assert!(cov_f_out.explain.pushed_filters.iter().any(|s| s == "CoveringRows"));
    assert!(cov_f_out.explain.batches_pulled >= 1);
    let QueryResult::Rows(ref f_rows) = cov_f_out.result else { panic!("rows") };
    assert_eq!(f_rows.len(), 260);
    assert_eq!(f_rows[0].fields.get(&fb), Some(&CanonicalValue::Bool(true)));
    assert!(matches!(f_rows[0].fields.get(&fts), Some(CanonicalValue::Timestamp { .. })));

    // OrderSlice(Source(Type), Desc, limit: 2) -> CoveringRows, exact 2 rows in Desc order.
    let mut mask_i = FieldMask::empty();
    mask_i.insert(fi);
    let cov_order = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            order: OrderSpec::Field { field: fi, dir: OrderDir::Desc, locale: None },
            after: None,
            limit: Some(2),
        }),
        terminal: TerminalSpec::Rows { fields: Some(mask_i.clone()), preview_fields: Default::default() },
    });
    let cov_o_out = qe.execute(&engine, &cov_order, ExecBudgets::default()).unwrap();
    assert!(cov_o_out.explain.pushed_filters.iter().any(|s| s == "CoveringRows"));
    assert_eq!(cov_o_out.explain.batches_pulled, 1);
    let QueryResult::Rows(ref o_rows) = cov_o_out.result else { panic!("rows") };
    assert_eq!(o_rows.len(), 2);
    assert_eq!(o_rows[0].fields.get(&fi), Some(&CanonicalValue::Int(9)));

    // OrderSlice(Filter(Source(Type)), Desc, limit: 2) on compound index `idx_ab (a, c)` -> CoveringRows!
    let mut mask_ac = FieldMask::empty();
    mask_ac.insert(fa);
    mask_ac.insert(fc);
    let cov_of = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                expr: FilterExpr::Eq(fa, CanonicalValue::Int(1)),
            }),
            order: OrderSpec::Field { field: fc, dir: OrderDir::Desc, locale: None },
            after: None,
            limit: Some(2),
        }),
        terminal: TerminalSpec::Rows { fields: Some(mask_ac.clone()), preview_fields: Default::default() },
    });
    let cov_of_out = qe.execute(&engine, &cov_of, ExecBudgets::default()).unwrap();
    assert!(cov_of_out.explain.pushed_filters.iter().any(|s| s == "CoveringRows"));
    let QueryResult::Rows(ref of_rows) = cov_of_out.result else { panic!("rows") };
    assert_eq!(of_rows.len(), 2);
    assert_eq!(of_rows[0].fields.get(&fc), Some(&CanonicalValue::Int(63)));

    // Unaligned OrderSlice(Filter) must NOT claim CoveringRows.
    let unaligned_of = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                expr: FilterExpr::Eq(fa, CanonicalValue::Int(1)),
            }),
            order: OrderSpec::Field { field: fi, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(2),
        }),
        terminal: TerminalSpec::Rows { fields: Some(mask_i.clone()), preview_fields: Default::default() },
    });
    let unal_out = qe.execute(&engine, &unaligned_of, ExecBudgets::default()).unwrap();
    assert!(!unal_out.explain.pushed_filters.iter().any(|s| s == "CoveringRows"));

    // Exact heap budget check on CoveringRows: 1 row (`e0`, len 2) with 1 Int field (`fi`, est 16) = 64 + 2 + 16 + 16 = 98 B.
    let cov_budget_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                expr: FilterExpr::And(vec![
                    FilterExpr::Eq(fa, CanonicalValue::Int(1)),
                    FilterExpr::Eq(fc, CanonicalValue::Int(0)),
                ]),
            }),
            order: OrderSpec::Field { field: fc, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(1),
        }),
        terminal: TerminalSpec::Rows {
            fields: Some({
                let mut m = FieldMask::empty();
                m.insert(fc);
                m
            }),
            preview_fields: Default::default(),
        },
    });
    assert!(qe.execute(&engine, &cov_budget_plan, ExecBudgets { max_heap_bytes: 98, ..Default::default() }).is_ok());
    assert_eq!(
        qe.execute(&engine, &cov_budget_plan, ExecBudgets { max_heap_bytes: 97, ..Default::default() })
            .unwrap_err()
            .code,
        ErrorCode::ResourceLimit
    );

    // 2. Single-col Count & ValueStream record_indexed_eq spy + ValueStream with 1 & 2 residual conjuncts.
    let single_eq_count = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            expr: FilterExpr::Eq(fa, CanonicalValue::Int(1)),
        }),
        terminal: TerminalSpec::Count,
    });
    let mut spy = SpyRecorder::default();
    let cnt_out = qe.execute_tracked(&engine, &single_eq_count, ExecBudgets::default(), &mut spy).unwrap();
    assert_eq!(cnt_out.result, QueryResult::Count(64));
    assert!(cnt_out.explain.count_pushdown);
    assert_eq!(spy.indexed_eq, 1);

    let single_eq_ids = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            expr: FilterExpr::Eq(fa, CanonicalValue::Int(1)),
        }),
        terminal: TerminalSpec::Ids,
    });
    let mut spy2 = SpyRecorder::default();
    let vs_out = qe.execute_tracked(&engine, &single_eq_ids, ExecBudgets::default(), &mut spy2).unwrap();
    assert!(vs_out.explain.pushed_filters.iter().any(|s| s.starts_with("ValueStream(")));
    assert_eq!(spy2.indexed_eq, 1);

    // ValueStream with compound exact-key order (2 bound cols) + 1 residual & + 2 residual conjuncts.
    let vs_res1 = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            expr: FilterExpr::And(vec![
                FilterExpr::Eq(fa, CanonicalValue::Int(1)),
                FilterExpr::Eq(fc, CanonicalValue::Int(5)),
                FilterExpr::Eq(fi, CanonicalValue::Int(5)),
            ]),
        }),
        terminal: TerminalSpec::Ids,
    });
    let vs_res1_out = qe.execute(&engine, &vs_res1, ExecBudgets::default()).unwrap();
    assert!(vs_res1_out.explain.pushed_filters.iter().any(|s| s.starts_with("ValueStream(")));
    assert_eq!(vs_res1_out.explain.residual_filters, 1);
    assert_eq!(vs_res1_out.result, QueryResult::Ids(vec![keys[5]]));

    let vs_res2 = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            expr: FilterExpr::And(vec![
                FilterExpr::Eq(fa, CanonicalValue::Int(1)),
                FilterExpr::Eq(fc, CanonicalValue::Int(5)),
                FilterExpr::Eq(fi, CanonicalValue::Int(5)),
                FilterExpr::Eq(fb, CanonicalValue::Bool(false)),
            ]),
        }),
        terminal: TerminalSpec::Ids,
    });
    let vs_res2_out = qe.execute(&engine, &vs_res2, ExecBudgets::default()).unwrap();
    assert!(vs_res2_out.explain.pushed_filters.iter().any(|s| s.starts_with("ValueStream(")));
    assert_eq!(vs_res2_out.explain.residual_filters, 2);
    assert_eq!(vs_res2_out.result, QueryResult::Ids(vec![keys[5]]));

    // 3. `eval_filter` cardinality short-circuit: `min_existing <= 64 && est > 512` skips `d == 1` (513 rows),
    // whereas `d == 2` (7 rows <= 512) IS pushed.
    let card_skip = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            expr: FilterExpr::And(vec![
                FilterExpr::Eq(fa, CanonicalValue::Int(1)),
                FilterExpr::Eq(fd, CanonicalValue::Int(1)),
            ]),
        }),
        terminal: TerminalSpec::Ids,
    });
    let cs_out = qe.execute(&engine, &card_skip, ExecBudgets::default()).unwrap();
    assert_eq!(cs_out.explain.pushed_filters.len(), 1);
    assert_eq!(cs_out.explain.residual_filters, 1);

    let card_push = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            expr: FilterExpr::And(vec![
                FilterExpr::Eq(fa, CanonicalValue::Int(1)),
                FilterExpr::Eq(fd, CanonicalValue::Int(2)),
            ]),
        }),
        terminal: TerminalSpec::Ids,
    });
    let cp_out = qe.execute(&engine, &card_push, ExecBudgets::default()).unwrap();
    assert_eq!(cp_out.explain.pushed_filters.len(), 2);
    assert_eq!(cp_out.explain.residual_filters, 0);

    // 4. CoveringSum & CoveringGroupBy (exact heap budget 64 vs 63 for 1 distinct Int group!).
    let cov_sum = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
        terminal: TerminalSpec::Sum(fi),
    });
    let sum_def = qe.execute(&engine, &cov_sum, ExecBudgets::default()).unwrap();
    assert!(sum_def.explain.pushed_filters.iter().any(|s| s == "CoveringSum"));
    let sum_unopt =
        qe.execute_with_mode(&engine, &cov_sum, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert!(!sum_unopt.explain.pushed_filters.iter().any(|s| s == "CoveringSum"));
    assert_eq!(sum_def.result, sum_unopt.result);

    let cov_gb = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
        terminal: TerminalSpec::GroupBy { field: fa, counts_only: true },
    });
    let gb_def = qe.execute(&engine, &cov_gb, ExecBudgets::default()).unwrap();
    assert!(gb_def.explain.pushed_filters.iter().any(|s| s == "CoveringGroupBy"));
    let gb_unopt =
        qe.execute_with_mode(&engine, &cov_gb, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert!(!gb_unopt.explain.pushed_filters.iter().any(|s| s == "CoveringGroupBy"));
    // `fa` has 2 distinct Int groups (`1`, `2`) -> 2 * (48 + 16) = 128 B exact!
    assert!(qe.execute(&engine, &cov_gb, ExecBudgets { max_heap_bytes: 128, ..Default::default() }).is_ok());
    assert_eq!(
        qe.execute(&engine, &cov_gb, ExecBudgets { max_heap_bytes: 127, ..Default::default() }).unwrap_err().code,
        ErrorCode::ResourceLimit
    );

    // 5. `SourceSpec::Types` (`include_trashed: false`), `SourceSpec::AllEntities` (>256 rows + trashed + Limit),
    // `StreamOp::Filter` (with Limit), and `LogicalNode::Distinct` (duplicates + Limit).
    let types_live = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::Types { type_ids: vec![tid], include_trashed: false })),
        terminal: TerminalSpec::Count,
    });
    assert_eq!(qe.execute(&engine, &types_live, ExecBudgets::default()).unwrap().result, QueryResult::Count(520));

    let all_live = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::AllEntities { include_trashed: false })),
        terminal: TerminalSpec::Count,
    });
    let all_live_out = qe.execute(&engine, &all_live, ExecBudgets::default()).unwrap();
    assert_eq!(all_live_out.result, QueryResult::Count(520));
    assert!(all_live_out.explain.batches_pulled >= 3);

    let all_incl = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::AllEntities { include_trashed: true })),
        terminal: TerminalSpec::Count,
    });
    assert_eq!(qe.execute(&engine, &all_incl, ExecBudgets::default()).unwrap().result, QueryResult::Count(521));

    let all_lim = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::AllEntities { include_trashed: false })),
            order: OrderSpec::EntityKey(OrderDir::Asc),
            after: None,
            limit: Some(5),
        }),
        terminal: TerminalSpec::Ids,
    });
    let all_lim_out = qe.execute(&engine, &all_lim, ExecBudgets::default()).unwrap();
    assert!(all_lim_out.explain.pushed_filters.iter().any(|s| s == "TopKHeap"));
    let QueryResult::Ids(ref lim_ids) = all_lim_out.result else { panic!("ids") };
    assert_eq!(lim_ids.len(), 5);

    let dist_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Distinct {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![
                keys[0], keys[0], keys[1], keys[1], keys[2], keys[3],
            ]))),
        }),
        terminal: TerminalSpec::Ids,
    });
    let dist_out = qe.execute(&engine, &dist_plan, ExecBudgets::default()).unwrap();
    assert_eq!(dist_out.result, QueryResult::Ids(vec![keys[0], keys[1], keys[2], keys[3]]));
    assert!(dist_out.explain.batches_pulled >= 1);

    let dist_exists = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Distinct {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![keys[0], keys[1], keys[2]]))),
        }),
        terminal: TerminalSpec::Exists,
    });
    let de_out = qe.execute(&engine, &dist_exists, ExecBudgets::default()).unwrap();
    assert_eq!(de_out.result, QueryResult::Exists(true));
    assert_eq!(de_out.explain.batches_pulled, 2);

    // Filter StreamOp with Limit(1) (`Exists`) on unindexed/residual filter.
    let filt_exists = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::AllEntities { include_trashed: false })),
            expr: FilterExpr::Eq(fi, CanonicalValue::Int(0)),
        }),
        terminal: TerminalSpec::Exists,
    });
    let fe_out = qe.execute(&engine, &filt_exists, ExecBudgets::default()).unwrap();
    assert_eq!(fe_out.result, QueryResult::Exists(true));
    assert_eq!(fe_out.explain.batches_pulled, 2);

    // 6. CompoundOrder (Default vs ForceUnoptimized + 1 & 2 residual conjuncts) and TopKHeap exact threshold!
    let co_res1 = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                expr: FilterExpr::And(vec![
                    FilterExpr::Eq(fa, CanonicalValue::Int(1)),
                    FilterExpr::Range {
                        field: fc,
                        low: Some((CanonicalValue::Int(0), true)),
                        high: Some((CanonicalValue::Int(20), true)),
                    },
                    FilterExpr::Eq(fi, CanonicalValue::Int(5)),
                ]),
            }),
            order: OrderSpec::Field { field: fc, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(5),
        }),
        terminal: TerminalSpec::Ids,
    });
    let co_out = qe.execute(&engine, &co_res1, ExecBudgets::default()).unwrap();
    assert!(co_out.explain.pushed_filters.iter().any(|s| s.starts_with("CompoundOrder(")));
    assert_eq!(co_out.explain.residual_filters, 1);
    let co_unopt =
        qe.execute_with_mode(&engine, &co_res1, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert!(!co_unopt.explain.pushed_filters.iter().any(|s| s.starts_with("CompoundOrder(")));
    assert_eq!(co_out.result, co_unopt.result);

    let co_res2 = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                expr: FilterExpr::And(vec![
                    FilterExpr::Eq(fa, CanonicalValue::Int(1)),
                    FilterExpr::Eq(fi, CanonicalValue::Int(5)),
                    FilterExpr::Eq(fb, CanonicalValue::Bool(false)),
                ]),
            }),
            order: OrderSpec::Field { field: fc, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(5),
        }),
        terminal: TerminalSpec::Ids,
    });
    let co2_out = qe.execute(&engine, &co_res2, ExecBudgets::default()).unwrap();
    assert!(co2_out.explain.pushed_filters.iter().any(|s| s.starts_with("CompoundOrder(")));
    assert_eq!(co2_out.explain.residual_filters, 2);

    // TopKHeap exact boundary: 16_384 uses TopKHeap; 16_385 & ForceUnoptimizedScan do not!
    let topk_16384 = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(keys[..10].to_vec()))),
            order: OrderSpec::EntityKey(OrderDir::Desc),
            after: None,
            limit: Some(16_384),
        }),
        terminal: TerminalSpec::Ids,
    });
    assert!(
        qe.execute(&engine, &topk_16384, ExecBudgets::default())
            .unwrap()
            .explain
            .pushed_filters
            .iter()
            .any(|s| s == "TopKHeap")
    );
    assert!(
        !qe.execute_with_mode(&engine, &topk_16384, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
            .unwrap()
            .explain
            .pushed_filters
            .iter()
            .any(|s| s == "TopKHeap")
    );
    let topk_16385 = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(keys[..10].to_vec()))),
            order: OrderSpec::EntityKey(OrderDir::Desc),
            after: None,
            limit: Some(16_385),
        }),
        terminal: TerminalSpec::Ids,
    });
    assert!(
        !qe.execute(&engine, &topk_16385, ExecBudgets::default())
            .unwrap()
            .explain
            .pushed_filters
            .iter()
            .any(|s| s == "TopKHeap")
    );

    // 7. GuidedFuzzyDfa: unfiltered Default vs ForceUnoptimized + exact 256 vs 257 candidate boundary!
    let fuzzy_unfilt = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            spec: ScoreSpec::FuzzyLabel { field: fs, query: "alpha".into(), max_distance: 1 },
        }),
        terminal: TerminalSpec::Ids,
    });
    let fu_def = qe.execute(&engine, &fuzzy_unfilt, ExecBudgets::default()).unwrap();
    assert!(fu_def.explain.pushed_filters.iter().any(|s| s == "GuidedFuzzyDfa"));
    assert_eq!(fu_def.result, QueryResult::Ids(vec![keys[0]]));
    let fu_unopt =
        qe.execute_with_mode(&engine, &fuzzy_unfilt, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert!(!fu_unopt.explain.pushed_filters.iter().any(|s| s == "GuidedFuzzyDfa"));
    assert_eq!(fu_unopt.result, fu_def.result);

    let fuzzy_256 = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(keys[..256].to_vec()))),
            spec: ScoreSpec::FuzzyLabel { field: fs, query: "alpha".into(), max_distance: 1 },
        }),
        terminal: TerminalSpec::Ids,
    });
    assert!(
        !qe.execute(&engine, &fuzzy_256, ExecBudgets::default())
            .unwrap()
            .explain
            .pushed_filters
            .iter()
            .any(|s| s == "GuidedFuzzyDfa")
    );

    let fuzzy_257 = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            spec: ScoreSpec::FuzzyLabel { field: fs, query: "alpha".into(), max_distance: 1 },
        }),
        terminal: TerminalSpec::Ids,
    });
    assert!(
        qe.execute(&engine, &fuzzy_257, ExecBudgets::default())
            .unwrap()
            .explain
            .pushed_filters
            .iter()
            .any(|s| s == "GuidedFuzzyDfa")
    );

    // 8. RecencyDecay on Timestamp field!
    let recency_ts = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![keys[0], keys[1]]))),
            spec: ScoreSpec::RecencyDecay { field: fts, now_ms: 2_000, half_life_ms: 500.0 },
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(
        qe.execute(&engine, &recency_ts, ExecBudgets::default()).unwrap().result,
        QueryResult::Ids(vec![keys[1], keys[0]])
    );

    // 9. BidirShortestPath (`max_hops >= 2` vs `max_hops == 1`, Default vs ForceUnoptimized, duplicate seeds)!
    let sp_bidir = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Traverse {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![keys[0], keys[0]]))),
            spec: TraverseSpec::ShortestPath {
                rel_kinds: vec![rlink],
                dir: EdgeDir::Out,
                target: keys[3],
                max_hops: 3,
            },
        }),
        terminal: TerminalSpec::Ids,
    });
    let sp_def = qe.execute(&engine, &sp_bidir, ExecBudgets::default()).unwrap();
    assert!(sp_def.explain.pushed_filters.iter().any(|s| s == "BidirShortestPath"));
    assert_eq!(sp_def.result, QueryResult::Ids(vec![keys[0], keys[1], keys[2], keys[3]]));
    let sp_unopt =
        qe.execute_with_mode(&engine, &sp_bidir, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert!(!sp_unopt.explain.pushed_filters.iter().any(|s| s == "BidirShortestPath"));
    assert_eq!(sp_unopt.result, sp_def.result);

    // Duplicate seeds with exact `max_traversal_visited = 2` on 1-hop path (kills `|| -> &&` on `fwd_dist.contains_key(&s)`).
    let sp_dup = |target| {
        LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Traverse {
                input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![keys[0], keys[0]]))),
                spec: TraverseSpec::ShortestPath { rel_kinds: vec![rlink], dir: EdgeDir::Out, target, max_hops: 2 },
            }),
            terminal: TerminalSpec::Ids,
        })
    };
    for mode in [ExecMode::Optimized, ExecMode::ForceUnoptimizedScan] {
        let path = |target, max_traversal_visited| {
            qe.execute_with_mode(
                &engine,
                &sp_dup(target),
                ExecBudgets { max_traversal_visited, ..Default::default() },
                mode,
            )
        };
        assert_eq!(path(keys[1], 2).unwrap().result, QueryResult::Ids(vec![keys[0], keys[1]]));
        assert_eq!(path(keys[1], 1).unwrap_err().code, ErrorCode::ResourceLimit);
        assert_eq!(path(keys[0], 1).unwrap().result, QueryResult::Ids(vec![keys[0]]));
        assert_eq!(path(keys[0], 0).unwrap_err().code, ErrorCode::ResourceLimit);
    }

    let sp_1hop = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Traverse {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![keys[0]]))),
            spec: TraverseSpec::ShortestPath {
                rel_kinds: vec![rlink],
                dir: EdgeDir::Out,
                target: keys[1],
                max_hops: 1,
            },
        }),
        terminal: TerminalSpec::Ids,
    });
    assert!(
        !qe.execute(&engine, &sp_1hop, ExecBudgets::default())
            .unwrap()
            .explain
            .pushed_filters
            .iter()
            .any(|s| s == "BidirShortestPath")
    );

    // 10. CSR cache hit telemetry, spy recorder on both Type & Nodes paths, ForceUnoptimized, RW txn, & `clear_cache`!
    let graph_type = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
        spec: GraphAnalyzeSpec::WeakComponents { rel_kinds: vec![rlink] },
    });
    let g1 = qe.execute(&engine, &graph_type, ExecBudgets::default()).unwrap();
    assert!(!g1.explain.pushed_filters.iter().any(|s| s == "CsrCacheHit"));
    let mut spy_csr = SpyRecorder::default();
    let g2 = qe.execute_tracked(&engine, &graph_type, ExecBudgets::default(), &mut spy_csr).unwrap();
    assert!(g2.explain.pushed_filters.iter().any(|s| s == "CsrCacheHit"));
    assert!(spy_csr.edge_adj >= 520);
    let g_unopt =
        qe.execute_with_mode(&engine, &graph_type, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert!(!g_unopt.explain.pushed_filters.iter().any(|s| s == "CsrCacheHit"));

    let graph_nodes = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![keys[0], keys[1], keys[2]]))),
        spec: GraphAnalyzeSpec::WeakComponents { rel_kinds: vec![rlink] },
    });
    let gn1 = qe.execute(&engine, &graph_nodes, ExecBudgets::default()).unwrap();
    assert!(!gn1.explain.pushed_filters.iter().any(|s| s == "CsrCacheHit"));
    let mut spy_gn = SpyRecorder::default();
    let gn2 = qe.execute_tracked(&engine, &graph_nodes, ExecBudgets::default(), &mut spy_gn).unwrap();
    assert!(gn2.explain.pushed_filters.iter().any(|s| s == "CsrCacheHit"));
    assert!(spy_gn.point_entities >= 3);
    assert!(spy_gn.edge_adj >= 3);

    // `QueryEngine::clear_cache` clears BOTH plan_cache AND csr_cache!
    assert!(qe.cache_stats().entries > 0);
    qe.clear_cache();
    assert_eq!(qe.cache_stats().entries, 0);
    let g3 = qe.execute(&engine, &graph_type, ExecBudgets::default()).unwrap();
    assert!(!g3.explain.pushed_filters.iter().any(|s| s == "CsrCacheHit"));

    // 11. Aux spillover (`TAG_WITHOUT` / `TAG_UNORDERED` / `TAG_LONG`) disables covering fast paths!
    engine
        .execute_batch(&[WireOp::Create {
            type_name: "Rec".into(),
            external_id: Some("null_c".into()),
            fields: vec![
                ("a".into(), CanonicalValue::Int(99)),
                ("f".into(), CanonicalValue::Array(vec![CanonicalValue::Int(1)])),
                ("s".into(), CanonicalValue::String("x".repeat(460))),
            ],
        }])
        .unwrap();
    // Single-partition `TAG_MAIN` keeps `CoveringRows`, `CoveringSum`, and `CoveringGroupBy` active
    // even when `Null`, `Array`, and `> 240 B` `cut` strings exist, matching `ForceUnoptimizedScan`!
    let cov_ab_spill = qe.execute(&engine, &cov_of, ExecBudgets::default()).unwrap();
    let cov_ab_raw =
        qe.execute_with_mode(&engine, &cov_of, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert!(cov_ab_spill.explain.pushed_filters.iter().any(|s| s == "CoveringRows"));
    assert_eq!(cov_ab_spill.result, cov_ab_raw.result);

    let cov_ab_all = qe.execute(&engine, &cov_budget_plan, ExecBudgets::default()).unwrap();
    assert!(cov_ab_all.explain.pushed_filters.iter().any(|s| s == "CoveringRows"));

    let cov_ord_spill = qe.execute(&engine, &cov_order, ExecBudgets::default()).unwrap();
    let cov_ord_raw =
        qe.execute_with_mode(&engine, &cov_order, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert!(cov_ord_spill.explain.pushed_filters.iter().any(|s| s == "CoveringRows"));
    assert_eq!(cov_ord_spill.result, cov_ord_raw.result);

    let sum_ff = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
        terminal: TerminalSpec::Sum(ff),
    });
    let sum_opt = qe.execute(&engine, &sum_ff, ExecBudgets::default()).unwrap();
    let sum_raw =
        qe.execute_with_mode(&engine, &sum_ff, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert!(sum_opt.explain.pushed_filters.iter().any(|s| s == "CoveringSum"));
    assert_eq!(sum_opt.result, sum_raw.result);

    let gb_fs = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
        terminal: TerminalSpec::GroupBy { field: fs, counts_only: true },
    });
    let gb_opt = qe.execute(&engine, &gb_fs, ExecBudgets::default()).unwrap();
    let gb_raw = qe.execute_with_mode(&engine, &gb_fs, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert!(gb_opt.explain.pushed_filters.iter().any(|s| s == "CoveringGroupBy"));
    assert_eq!(gb_opt.result, gb_raw.result);

    // Multi-row `> 240 B` `cut` tie group in `CoveringGroupBy` (duplicate `cut` value `*c += 1` + sibling
    // `cut` value sharing 240 B prefix + exact `max_heap_bytes` peak check!):
    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Rec".into(),
                external_id: Some("cut_dup".into()),
                fields: vec![
                    ("a".into(), CanonicalValue::Int(100)),
                    ("s".into(), CanonicalValue::String("x".repeat(460))),
                ],
            },
            WireOp::Create {
                type_name: "Rec".into(),
                external_id: Some("cut_sib".into()),
                fields: vec![
                    ("a".into(), CanonicalValue::Int(101)),
                    ("s".into(), CanonicalValue::String(format!("{}y", "x".repeat(459)))),
                ],
            },
        ])
        .unwrap();
    let gb_cut_opt = qe.execute(&engine, &gb_fs, ExecBudgets::default()).unwrap();
    let gb_cut_raw =
        qe.execute_with_mode(&engine, &gb_fs, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert!(gb_cut_opt.explain.pushed_filters.iter().any(|s| s == "CoveringGroupBy"));
    assert_eq!(gb_cut_opt.result, gb_cut_raw.result);
    let (mut lo, mut hi) = (1usize, 1_000_000usize);
    while lo < hi {
        let mid = (lo + hi) / 2;
        if qe.execute(&engine, &gb_fs, ExecBudgets { max_heap_bytes: mid, ..ExecBudgets::default() }).is_ok() {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    // One ordinary header is still pending when the last batch of cut keys
    // is decoded. Retain one long string as its own map key, then account
    // for both the decoded wire bytes and the next owned string at peak.
    let ordinary = (48 + 24 + "alpha".len()) + 518 * (48 + 24 + "item-0001".len());
    let retained = 460 + 48 + size_of::<(CanonicalValue, u64)>();
    let decode_peak = (1 + 4 + 460) + 460;
    assert_eq!(lo, ordinary + retained + decode_peak, "exact CoveringGroupBy heap peak");
    assert!(qe.execute(&engine, &gb_fs, ExecBudgets { max_heap_bytes: lo, ..ExecBudgets::default() }).is_ok());
    assert!(qe.execute(&engine, &gb_fs, ExecBudgets { max_heap_bytes: lo - 1, ..ExecBudgets::default() }).is_err());
    engine
        .execute_batch(&[
            WireOp::Destroy { target: EntityTarget::ExternalId("cut_dup".into()) },
            WireOp::Destroy { target: EntityTarget::ExternalId("cut_sib".into()) },
        ])
        .unwrap();
    // CompoundValue with `TAG_WITHOUT` on partial columns exercises `scan_without_keys` + `scan_unordered_keys`.
    let comp_partial_spill = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            expr: FilterExpr::And(vec![
                FilterExpr::Eq(fb, CanonicalValue::Bool(true)),
                FilterExpr::Eq(fi, CanonicalValue::Int(0)),
            ]),
        }),
        terminal: TerminalSpec::Ids,
    });
    let cps_def = qe.execute(&engine, &comp_partial_spill, ExecBudgets::default()).unwrap();
    let cps_unopt = qe
        .execute_with_mode(&engine, &comp_partial_spill, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
        .unwrap();
    assert_eq!(cps_def.result, cps_unopt.result);

    // 12. `compute_strategy` chooses ValueIndex for `FilterExpr::In` AND `TopKFieldEntry` replacement delta heap budget!
    let in_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            expr: FilterExpr::In(fa, vec![CanonicalValue::Int(1), CanonicalValue::Int(2)]),
        }),
        terminal: TerminalSpec::Ids,
    });
    let in_out = qe.execute(&engine, &in_plan, ExecBudgets::default()).unwrap();
    assert!(!in_out.explain.chosen_indexes.is_empty());

    // TopKFieldEntry heap replacement delta (`new_bytes - old_bytes`):
    // Insert two rows with short `"zz"` (old_bytes = 26) and long `"a".repeat(40)` (new_bytes = 64).
    // LiteralKeys([short, long]) charges 2*16 = 32; heap initial charges 32 + 26 = 58; replacement charges 64 - 26 = 38;
    // exact total = 128 B (whereas `64 + 26` -> 180 B > 128, and `64 / 26` -> 92 B <= 127).
    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Rec".into(),
                external_id: Some("tk_short".into()),
                fields: vec![("s".into(), CanonicalValue::String("zz".into()))],
            },
            WireOp::Create {
                type_name: "Rec".into(),
                external_id: Some("tk_long".into()),
                fields: vec![("s".into(), CanonicalValue::String("a".repeat(40)))],
            },
        ])
        .unwrap();
    let k_short = engine.get_row("tk_short").unwrap().unwrap().key;
    let k_long = engine.get_row("tk_long").unwrap().unwrap().key;
    let tk_field_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![k_short, k_long]))),
            order: OrderSpec::Field { field: fs, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(1),
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(
        qe.execute(&engine, &tk_field_plan, ExecBudgets { max_heap_bytes: 144, ..Default::default() }).unwrap().result,
        QueryResult::Ids(vec![k_long])
    );
    assert_eq!(
        qe.execute(&engine, &tk_field_plan, ExecBudgets { max_heap_bytes: 143, ..Default::default() })
            .unwrap_err()
            .code,
        ErrorCode::ResourceLimit
    );
}

#[test]
fn phase2_round2_mutant_kill_coverage() {
    use elmdb_query::ExecMode;
    use elmdb_query::optimizer::{find_best_compound_value_index, optimize_plan};

    let mut fields = BTreeMap::new();
    fields.insert("a".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    fields.insert("b".into(), RawField { kind: RawFieldKind::Any, optional: true, nullable: true });
    fields.insert("c".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    fields.insert("d".into(), RawField { kind: RawFieldKind::Int64, optional: true, nullable: true });
    fields.insert("lbl".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });

    let mut indexes = BTreeMap::new();
    indexes.insert(
        "idx_a".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["a".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "idx_lbl".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["lbl".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "idx_ab".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["a".into(), "b".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "idx_ba".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["b".into(), "a".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "idx_ac".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["a".into(), "c".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "idx_acd".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["a".into(), "c".into(), "d".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "idx_bdc".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["b".into(), "d".into(), "c".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    let mut types = BTreeMap::new();
    types.insert("M".into(), RawType { fields, indexes, ..Default::default() });
    let mut relations = BTreeMap::new();
    relations.insert(
        "rel".into(),
        RawRelation {
            cardinality: Cardinality::ManyToMany,
            acyclic: false,
            weighted: false,
            endpoints: vec![RawEndpoint { source: "M".into(), target: "M".into() }],
            declared_by: None,
        },
    );
    let raw = RawSchema { types, relations };

    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::default();
    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let engine = Engine::open_with_options(store, clock, reg as _, false).unwrap();
    engine.set_schema(&raw).unwrap();

    // Seed 270 entities (> BATCH_SIZE=256!) so TypeIndex/AllEntities/Filter/Distinct cross batch boundaries
    // and GuidedFuzzyDfa crosses the `c.len() > 256` threshold!
    let mut ops = Vec::new();
    for i in 0..270usize {
        let lbl = if i == 0 || i == 1 || i == 2 {
            "fuzzytarget".to_string()
        } else if i == 3 {
            "fuzzytarge".to_string()
        } else if i == 269 {
            // Long string > 448 B for TAG_LONG allowed-filter check!
            format!("long_{}", "x".repeat(480))
        } else {
            format!("other-{i:04}")
        };
        ops.push(WireOp::Create {
            type_name: "M".into(),
            external_id: Some(format!("m-{i:03}")),
            fields: vec![
                ("a".into(), CanonicalValue::String(if i < 260 { "g1".into() } else { "g2".into() })),
                ("b".into(), CanonicalValue::Int((i % 5) as i64)),
                ("c".into(), CanonicalValue::String(format!("pre-{i:03}"))),
                ("d".into(), if i == 5 { CanonicalValue::Null } else { CanonicalValue::Int(i as i64) }),
                ("lbl".into(), CanonicalValue::String(lbl)),
            ],
        });
    }
    // Also add a TAG_LONG row with `a = "g1", c = "pre-005", d = Null` (in TAG_WITHOUT of `idx_acd`!)
    // AND a long string on `c` so `idx_acd` has `has_long_keys == true` AND `has_without_keys == true`!
    ops.push(WireOp::Create {
        type_name: "M".into(),
        external_id: Some("m-long-c".into()),
        fields: vec![
            ("a".into(), CanonicalValue::String("g1".into())),
            ("b".into(), CanonicalValue::Int(99)),
            ("c".into(), CanonicalValue::String(format!("pre-{}", "z".repeat(480)))),
            ("d".into(), CanonicalValue::Int(999)),
            ("lbl".into(), CanonicalValue::String("unmatched".into())),
        ],
    });
    // And a TAG_LONG fuzzy match excluded from `a = "g1"`!
    ops.push(WireOp::Create {
        type_name: "M".into(),
        external_id: Some("m-long-fuzzy-g2".into()),
        fields: vec![
            ("a".into(), CanonicalValue::String("g2".into())),
            ("b".into(), CanonicalValue::Int(99)),
            ("c".into(), CanonicalValue::String("zzz".into())),
            ("d".into(), CanonicalValue::Int(1000)),
            ("lbl".into(), CanonicalValue::String("q".repeat(480))),
        ],
    });
    // Row with `b = 7, d = 7, c = Null` (in `TAG_WITHOUT` of 3-col `idx_bdc`, with no 2-col `(b, d)` prefix index)
    // so partial-prefix lookup on `idx_bdc` MUST scan `TAG_WITHOUT` (kills `delete !` on `!m.binds_all_columns()`)!
    ops.push(WireOp::Create {
        type_name: "M".into(),
        external_id: Some("m-bdc-null".into()),
        fields: vec![
            ("a".into(), CanonicalValue::String("g2".into())),
            ("b".into(), CanonicalValue::Int(7)),
            ("c".into(), CanonicalValue::Null),
            ("d".into(), CanonicalValue::Int(7)),
            ("lbl".into(), CanonicalValue::String("bdc-null".into())),
        ],
    });
    engine.execute_batch(&ops).unwrap();

    // Link m-000 -> m-001 -> m-002 and trash m-004 for shortest-path duplicate-seed / CSR cache tests!
    engine
        .execute_batch(&[
            WireOp::Link {
                source: EntityTarget::ExternalId("m-000".into()),
                rel_kind: "rel".into(),
                target: EntityTarget::ExternalId("m-001".into()),
                weight: None,
                info: None,
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("m-001".into()),
                rel_kind: "rel".into(),
                target: EntityTarget::ExternalId("m-002".into()),
                weight: None,
                info: None,
            },
            WireOp::Trash { target: EntityTarget::ExternalId("m-004".into()) },
        ])
        .unwrap();

    let schema = engine.schema();
    let td = schema.type_by_name("M").unwrap();
    let tid = td.id;
    let fa = td.field_by_name("a").unwrap().id;
    let fb = td.field_by_name("b").unwrap().id;
    let fc = td.field_by_name("c").unwrap().id;
    let fd = td.field_by_name("d").unwrap().id;
    let flbl = td.field_by_name("lbl").unwrap().id;
    let r_rel = schema.relation_by_name("rel").unwrap().id;

    let k0 = engine.get_row("m-000").unwrap().unwrap().key;
    let k1 = engine.get_row("m-001").unwrap().unwrap().key;
    let k2 = engine.get_row("m-002").unwrap().unwrap().key;
    let k4_trashed = engine.get_row("m-004").unwrap().unwrap().key;
    let qe = QueryEngine::new(32);

    // 1. Optimizer mutants (lines 198, 207, 242, 256, 669):
    {
        let (ro, _) = engine.begin_read_pinned().unwrap();
        let dbs = engine.dbs();
        // Line 198 (`lo_ok && hi_ok`): `idx_ba` is the ONLY index starting on `b` (no `idx_b`!).
        // Uncomparable `Null` upper bound is provably empty (`trailing_conjunct: Some(1), byte_range: None`),
        // unbounded `(None, None)` leaves `trailing_conjunct: None`, and 480 B String upper bound sets `has_cut_bound`!
        // One-hot `!lo_comp`, `!hi_comp`, and `pair_comp` in `find_best_compound_value_index` (kills `|| -> &&`):
        for empty_range in [
            FilterExpr::Range { field: fa, low: Some((CanonicalValue::Null, true)), high: None },
            FilterExpr::Range { field: fa, low: None, high: Some((CanonicalValue::Null, true)) },
            FilterExpr::Range {
                field: fa,
                low: Some((CanonicalValue::Int(1), true)),
                high: Some((CanonicalValue::String("z".into()), true)),
            },
        ] {
            let m_empty = find_best_compound_value_index(
                &ro,
                &dbs,
                &schema,
                tid,
                &[FilterExpr::Eq(fb, CanonicalValue::Int(1)), empty_range],
                None,
            )
            .unwrap()
            .expect("idx_ba must match and fold empty Range bound");
            assert_eq!(m_empty.index_name, "idx_ba");
            assert_eq!(m_empty.trailing_conjunct, Some(1));
            assert!(
                m_empty.byte_range.is_none(),
                "one-hot uncomparable/cross-type Range must fold to empty byte_range"
            );
        }

        let m_unbounded = find_best_compound_value_index(
            &ro,
            &dbs,
            &schema,
            tid,
            &[FilterExpr::Eq(fb, CanonicalValue::Int(1)), FilterExpr::Range { field: fa, low: None, high: None }],
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(m_unbounded.index_name, "idx_ba");
        assert!(m_unbounded.trailing_conjunct.is_none());
        assert!(m_unbounded.byte_range.is_some());

        let m_cut_hi = find_best_compound_value_index(
            &ro,
            &dbs,
            &schema,
            tid,
            &[
                FilterExpr::Eq(fb, CanonicalValue::Int(1)),
                FilterExpr::Range {
                    field: fa,
                    low: Some((CanonicalValue::String("a".into()), true)),
                    high: Some((CanonicalValue::String("x".repeat(480)), true)),
                },
            ],
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(m_cut_hi.index_name, "idx_ba");
        assert_eq!(m_cut_hi.trailing_conjunct, Some(1));
        assert!(m_cut_hi.has_cut_bound);

        // Line 207 (`StartsWith(field, prefix) if *field == trail_fid`):
        let m_sw = find_best_compound_value_index(
            &ro,
            &dbs,
            &schema,
            tid,
            &[FilterExpr::Eq(fa, CanonicalValue::String("g1".into())), FilterExpr::StartsWith(fc, "pre-".into())],
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(m_sw.index_name, "idx_ac");
        assert_eq!(m_sw.trailing_conjunct, Some(1));
        assert_eq!(m_sw.bound_cols(), 2);

        // Line 242 (`bound_cols = eq_conjuncts.len() + usize::from(trailing_conjunct.is_some())`):
        // Compare `idx_ab` (2 eq, 0 trailing -> 2+0=2 vs 2*0=0) against `idx_ac` (1 eq, 1 trailing -> 1+1=2 vs 1*1=1):
        // with `+`, `idx_ab` wins on more eq conjuncts; with `*`, `idx_ac` wrongly wins (`1 > 0`)!
        let m_plus = find_best_compound_value_index(
            &ro,
            &dbs,
            &schema,
            tid,
            &[
                FilterExpr::Eq(fa, CanonicalValue::String("g1".into())),
                FilterExpr::Eq(fb, CanonicalValue::Int(1)),
                FilterExpr::StartsWith(fc, "pre-".into()),
            ],
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(m_plus.index_name, "idx_ab", "2-eq index must beat 1-eq+1-trailing index (kills + -> *)");

        // Line 256 (`score > *best_score` deterministic first-index tie break between `idx_ab` and `idx_ba`):
        let m_tie = find_best_compound_value_index(
            &ro,
            &dbs,
            &schema,
            tid,
            &[FilterExpr::Eq(fa, CanonicalValue::String("g1".into())), FilterExpr::Eq(fb, CanonicalValue::Int(1))],
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(m_tie.index_name, "idx_ab", "first-defined tied index must win with strict >");

        // `Cursor::Field` on `CompoundValueOrder` now pushes down directly, whereas non-matching
        // `Cursor::EntityKey` on `OrderSpec::Field` disables `use_index_order` (`TopKHeap`)!
        let plan_with_field_cursor = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(LogicalNode::Filter {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                    expr: FilterExpr::Eq(fa, CanonicalValue::String("g1".into())),
                }),
                order: OrderSpec::Field { field: fb, dir: OrderDir::Asc, locale: None },
                after: Some(Cursor::Field { value: CanonicalValue::Int(1), key: k0 }),
                limit: Some(5),
            }),
            terminal: TerminalSpec::Ids,
        });
        let collators = elmdb_projections::CollatorCache::default();
        let (strat_fc, _) = optimize_plan(&ro, &dbs, &schema, &collators, &plan_with_field_cursor, None).unwrap();
        assert!(strat_fc.order_index_id().is_some(), "Cursor::Field must use CompoundValueOrder keyset pushdown");

        let plan_with_ek_cursor = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(LogicalNode::Filter {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                    expr: FilterExpr::Eq(fa, CanonicalValue::String("g1".into())),
                }),
                order: OrderSpec::Field { field: fb, dir: OrderDir::Asc, locale: None },
                after: Some(Cursor::EntityKey(k0)),
                limit: Some(5),
            }),
            terminal: TerminalSpec::Ids,
        });
        let (strat, _) = optimize_plan(&ro, &dbs, &schema, &collators, &plan_with_ek_cursor, None).unwrap();
        assert!(strat.order_index_id().is_none(), "incompatible Cursor::EntityKey must not pick index-order pushdown");
        assert_eq!(strat.order_plan, Some(elmdb_query::OrderPlan::TopKHeap));
    }

    // 2. StreamOp::next_batch mutants (lines 287, 319, 348, 371) + eval_filter line 2196 (`residual_filters += 1`):
    let type_all_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
        terminal: TerminalSpec::Ids,
    });
    let type_all_out = qe.execute(&engine, &type_all_plan, ExecBudgets::default()).unwrap();
    // 272 live rows / BATCH_SIZE(256) = exactly 2 batches (kills `>=` -> `<` at exec.rs:319 which pulls 272 batches!).
    assert_eq!(type_all_out.explain.batches_pulled, 2, "272 live rows must pull exactly 2 batches");

    let all_ent_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::AllEntities { include_trashed: false })),
        terminal: TerminalSpec::Ids,
    });
    let all_ent_out = qe.execute(&engine, &all_ent_plan, ExecBudgets::default()).unwrap();
    assert_eq!(all_ent_out.explain.batches_pulled, 2);

    // Filter over > 256 matching rows (non-indexed residual on `d` + Distinct over > 256 rows):
    let filt_dist_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Distinct {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                expr: FilterExpr::Range { field: fd, low: Some((CanonicalValue::Int(0), true)), high: None },
            }),
        }),
        terminal: TerminalSpec::Ids,
    });
    let fd_out = qe.execute(&engine, &filt_dist_plan, ExecBudgets::default()).unwrap();
    assert_eq!(fd_out.explain.residual_filters, 1);
    let QueryResult::Ids(fd_ids) = fd_out.result else { panic!("expected Ids") };
    assert!(fd_ids.len() > 256);

    // 3. `eval_filter` line 2051 & `eval_order_slice` line 3888 (`residual.len() == 1` with 2 residuals!):
    // `TerminalSpec::Exists` passes `limit_hint = Some(1)` directly into `eval_filter` Fast Path A (`ValueStream`).
    // `r0` (`d in 999..=1000`) rejects all `other-001*` rows (`d in 10..=19`), so `Exists` is `false`;
    // mutating `residual.len() == 1` to `!=` pops only `r1` and drops `r0`, flipping `Exists` to `true`!
    let two_res_val_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            expr: FilterExpr::And(vec![
                FilterExpr::Eq(fa, CanonicalValue::String("g1".into())),
                FilterExpr::Eq(fb, CanonicalValue::Int(1)),
                FilterExpr::Range {
                    field: fd,
                    low: Some((CanonicalValue::Int(999), true)),
                    high: Some((CanonicalValue::Int(1000), true)),
                },
                FilterExpr::StartsWith(flbl, "other-001".into()),
            ]),
        }),
        terminal: TerminalSpec::Exists,
    });
    let trv_opt = qe.execute(&engine, &two_res_val_plan, ExecBudgets::default()).unwrap();
    assert!(
        trv_opt.explain.pushed_filters.iter().any(|s| s.starts_with("ValueStream(")),
        "Exists+Eq+2 residuals must hit Fast Path A ValueStream (kills exec.rs:2051), got {:?}",
        trv_opt.explain.pushed_filters
    );
    assert_eq!(trv_opt.result, QueryResult::Exists(false));

    let two_res_ord_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                expr: FilterExpr::And(vec![
                    FilterExpr::Eq(fa, CanonicalValue::String("g1".into())),
                    FilterExpr::Range {
                        field: fd,
                        low: Some((CanonicalValue::Int(0), true)),
                        high: Some((CanonicalValue::Int(14), true)),
                    },
                    FilterExpr::StartsWith(flbl, "other-001".into()),
                ]),
            }),
            order: OrderSpec::Field { field: fb, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(100),
        }),
        terminal: TerminalSpec::Ids,
    });
    let tro_opt = qe.execute(&engine, &two_res_ord_plan, ExecBudgets::default()).unwrap();
    assert!(
        tro_opt.explain.pushed_filters.iter().any(|s| s.starts_with("CompoundOrder(")),
        "OrderSlice+Eq+2 residuals must hit CompoundOrder (kills exec.rs:3888)"
    );
    let tro_unopt = qe
        .execute_with_mode(&engine, &two_res_ord_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
        .unwrap();
    assert_eq!(tro_opt.result, tro_unopt.result);

    // 4. `eval_filter` line 2103 (`if !m.binds_all_columns()`): `idx_bdc` has 3 cols `(b, d, c)` with NO `(b, d)`
    // prefix index; `m-bdc-null` has `b=7, d=7, c=Null` (in `TAG_WITHOUT` of `idx_bdc`), so Path B MUST scan `TAG_WITHOUT`!
    let k_bdc_null = engine.get_row("m-bdc-null").unwrap().unwrap().key;
    let part_aux_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            expr: FilterExpr::And(vec![
                FilterExpr::Eq(fb, CanonicalValue::Int(7)),
                FilterExpr::Eq(fd, CanonicalValue::Int(7)),
                FilterExpr::IsNull(fc),
            ]),
        }),
        terminal: TerminalSpec::Ids,
    });
    let pa_out = qe.execute(&engine, &part_aux_plan, ExecBudgets::default()).unwrap();
    assert!(
        pa_out.explain.pushed_filters.iter().any(|s| s == "ValueStream(idx_bdc)"),
        "Eq + IsNull on idx_bdc must stream directly via ValueStream(idx_bdc), got {:?}",
        pa_out.explain.pushed_filters
    );
    assert_eq!(pa_out.result, QueryResult::Ids(vec![k_bdc_null]));

    // 5. `try_covering_rows` line 1312 (`!covers_all || (order_field.is_some() && !order_aligned)`):
    let mut a_mask = FieldMask::empty();
    a_mask.insert(fa);
    let unaligned_cov_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                expr: FilterExpr::Eq(fa, CanonicalValue::String("g1".into())),
            }),
            order: OrderSpec::Field { field: fd, dir: OrderDir::Desc, locale: None },
            after: None,
            limit: Some(3),
        }),
        terminal: TerminalSpec::Rows { fields: Some(a_mask), preview_fields: Default::default() },
    });
    let uc_opt = qe.execute(&engine, &unaligned_cov_plan, ExecBudgets::default()).unwrap();
    let uc_unopt = qe
        .execute_with_mode(&engine, &unaligned_cov_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
        .unwrap();
    assert_eq!(uc_opt.result, uc_unopt.result);
    assert!(!uc_opt.explain.pushed_filters.iter().any(|s| s == "CoveringRows"));

    // 6. `eval_terminal` Count lines 1446-1447 (single Eq -> `record_indexed_eq`; compound Eq -> `record_subdb_range`)!
    #[derive(Default)]
    struct CountAudit {
        indexed_eqs: usize,
        ranges: usize,
        points: usize,
    }
    impl QueryReadRecorder for CountAudit {
        fn record_indexed_eq(&mut self, _id: IndexId, _h: u64) {
            self.indexed_eqs += 1;
        }
        fn record_subdb_range(&mut self, _index_id: IndexId, _l: &[u8], _h: &[u8]) {
            self.ranges += 1;
        }
        fn record_point_entity(&mut self, _key: EntityKey, _fields: &FieldMask) {
            self.points += 1;
        }
    }
    {
        let (ro, _) = engine.begin_read_pinned().unwrap();
        // Wrap single Eq in `FilterExpr::And([Eq])` so it enters `eval_terminal` Count pushdown (exec.rs:1448-1449)
        // rather than the top-level single-Eq fast path!
        let single_cnt = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                expr: FilterExpr::And(vec![FilterExpr::Eq(fa, CanonicalValue::String("g1".into()))]),
            }),
            terminal: TerminalSpec::Count,
        });
        let mut rec1 = CountAudit::default();
        let out1 = qe.execute_in_txn(&engine, &ro, &schema, &single_cnt, ExecBudgets::default(), &mut rec1).unwrap();
        assert!(out1.explain.count_pushdown);
        assert_eq!(rec1.indexed_eqs, 1, "single-col Eq count in eval_terminal must use record_indexed_eq");
        assert_eq!(
            rec1.ranges, 0,
            "single-col Eq count must record zero subdb ranges (no spurious TAG_LONG aux or main-key range)"
        );

        let comp_cnt = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                expr: FilterExpr::And(vec![
                    FilterExpr::Eq(fa, CanonicalValue::String("g1".into())),
                    FilterExpr::Eq(fb, CanonicalValue::Int(1)),
                ]),
            }),
            terminal: TerminalSpec::Count,
        });
        let mut rec2 = CountAudit::default();
        qe.execute_in_txn(&engine, &ro, &schema, &comp_cnt, ExecBudgets::default(), &mut rec2).unwrap();
        assert_eq!(rec2.indexed_eqs, 0, "compound Eq count must NOT record single-col indexed_eq");
        assert!(rec2.ranges >= 1);

        // 7. `get_or_build_csr` line 1082 (`if !opts.include_trashed` on CSR cache hit):
        // `LiteralKeys([k0, k1, k2])` records 3 points during stream eval + 3 points on CSR cache hit = 6!
        let csr_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![k0, k1, k2]))),
            spec: GraphAnalyzeSpec::WeakComponents { rel_kinds: vec![r_rel] },
        });
        let mut rec_miss = CountAudit::default();
        qe.execute_in_txn(&engine, &ro, &schema, &csr_plan, ExecBudgets::default(), &mut rec_miss).unwrap();
        let mut rec_hit = CountAudit::default();
        let hit_out =
            qe.execute_in_txn(&engine, &ro, &schema, &csr_plan, ExecBudgets::default(), &mut rec_hit).unwrap();
        assert!(hit_out.explain.pushed_filters.iter().any(|s| s == "CsrCacheHit"));
        assert_eq!(
            rec_hit.points, 6,
            "CSR cache hit with include_trashed=false must replay point_entity for all 3 nodes"
        );
    }

    // 8. `eval_score` line 2671 + `eval_score_signal` lines 3050 & 3080 (`GuidedFuzzyDfa` thresholds & TAG_LONG filter):
    let fuzzy_src = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            spec: ScoreSpec::FuzzyLabel { field: flbl, query: "fuzzytarget".into(), max_distance: 1 },
        }),
        terminal: TerminalSpec::Hits { fields: None, highlights: false },
    });
    let fz_opt = qe.execute(&engine, &fuzzy_src, ExecBudgets::default()).unwrap();
    assert!(fz_opt.explain.pushed_filters.iter().any(|s| s == "GuidedFuzzyDfa"));
    let fz_unopt =
        qe.execute_with_mode(&engine, &fuzzy_src, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert!(!fz_unopt.explain.pushed_filters.iter().any(|s| s == "GuidedFuzzyDfa"));
    assert_eq!(fz_opt.result, fz_unopt.result);

    // Fuse(FuzzyLabel) over `Source(Type(M))` has `cand_set.len() == 271 > 256`, triggering `GuidedFuzzyDfa`!
    // Also add a `SmallM` check? Even simpler: fuse `FuzzyLabel` over `Source(Type(M))` (271 > 256 -> GuidedFuzzyDfa)
    // AND verify `FuzzyLabel` over `Filter(Eq(a, "g1"))` (where `m-long-fuzzy-g2` is in TAG_LONG with `a = "g2"`)!
    let fuzzy_fuse_big = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            spec: ScoreSpec::Fuse {
                method: FuseMethod::Rrf { k: 60.0 },
                inputs: vec![
                    (ScoreSpec::FuzzyLabel { field: flbl, query: "fuzzytarget".into(), max_distance: 1 }, 1.0),
                    (ScoreSpec::FuzzyLabel { field: flbl, query: "q".repeat(480), max_distance: 0 }, 1.0),
                ],
            },
        }),
        terminal: TerminalSpec::Ids,
    });
    let k_long_fuzzy_g2 = engine.get_row("m-long-fuzzy-g2").unwrap().unwrap().key;
    let fz_fuse_out = qe.execute(&engine, &fuzzy_fuse_big, ExecBudgets::default()).unwrap();
    assert!(
        fz_fuse_out.explain.pushed_filters.iter().any(|s| s == "GuidedFuzzyDfa"),
        "Fuse(FuzzyLabel) with > 256 candidates must use GuidedFuzzyDfa"
    );
    let QueryResult::Ids(ref fuse_ids) = fz_fuse_out.result else { panic!("expected Ids") };
    assert!(
        fuse_ids.contains(&k_long_fuzzy_g2),
        "TAG_LONG match inside allowed candidate set must be retained (kills delete ! at line 3080)"
    );

    // Trash 16 rows so live count of `M` is EXACTLY 256 (<= 256):
    // - `Fuse(FuzzyLabel)` has `cand_set = Some(256)` -> MUST NOT use `GuidedFuzzyDfa` (kills `>` vs `>=`)
    // - Direct `FuzzyLabel` over `Source(Type(M))` has `cand_set = None` -> MUST STILL use `GuidedFuzzyDfa`
    //   (kills `replace guard with false` and `delete !` at exec.rs:2675!)
    let mut trash_16 = Vec::new();
    for i in 240..256usize {
        trash_16.push(WireOp::Trash { target: EntityTarget::ExternalId(format!("m-{i:03}")) });
    }
    engine.execute_batch(&trash_16).unwrap();
    let fz_fuse_256 = qe.execute(&engine, &fuzzy_fuse_big, ExecBudgets::default()).unwrap();
    assert!(
        !fz_fuse_256.explain.pushed_filters.iter().any(|s| s == "GuidedFuzzyDfa"),
        "Fuse(FuzzyLabel) with exact 256 candidates must NOT use GuidedFuzzyDfa (kills > vs >=)"
    );
    let fz_direct_256 = qe.execute(&engine, &fuzzy_src, ExecBudgets::default()).unwrap();
    assert!(
        fz_direct_256.explain.pushed_filters.iter().any(|s| s == "GuidedFuzzyDfa"),
        "Direct FuzzyLabel over unfiltered Source(Type) must set cand_set=None and use GuidedFuzzyDfa even at <=256 rows"
    );
    // Restore the 16 rows so subsequent assertions see the full dataset.
    let mut restore_16 = Vec::new();
    for i in 240..256usize {
        restore_16.push(WireOp::Restore { target: EntityTarget::ExternalId(format!("m-{i:03}")) });
    }
    engine.execute_batch(&restore_16).unwrap();

    // 11. `ppr_cancellable` line 722 (`w > 0.0 && graph.idx_of(sk).is_some()`):
    // A missing seed with `f64::MAX` weight must NOT inflate `max_seed_w` and underflow a live seed's `1e-300` weight!
    let csr_small =
        elmdb_query::graph::CsrGraph { keys: vec![k0, k1], offsets: vec![0, 1, 2], targets: vec![1, 0], weights: None };
    let ppr_extreme = elmdb_query::graph::ppr_cancellable(
        &csr_small,
        &[(EntityKey(999_999), f64::MAX), (k0, 1e-300)],
        0.85,
        20,
        1e-9,
        None,
    )
    .unwrap();
    assert!(
        !ppr_extreme.scores.is_empty(),
        "missing seed with f64::MAX must not taint max_seed_w and underflow live seed (kills && -> || at graph.rs:722)"
    );

    // Filtered FuzzyLabel with `a = "g1"` excludes `m-long-fuzzy-g2` (`a = "g2"`, TAG_LONG)!
    let fuzzy_big = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                expr: FilterExpr::Eq(fa, CanonicalValue::String("g1".into())),
            }),
            spec: ScoreSpec::FuzzyLabel { field: flbl, query: "q".repeat(480), max_distance: 0 },
        }),
        terminal: TerminalSpec::Ids,
    });
    let fz_big_out = qe.execute(&engine, &fuzzy_big, ExecBudgets::default()).unwrap();
    assert_eq!(fz_big_out.result, QueryResult::Ids(vec![]), "TAG_LONG outside candidate set must be filtered out");

    // 9. Both the bounded heap and full sort break score ties by ascending key.
    // k0, k1, k2 tie at 1.0 and k3 scores 0.5.
    let k3 = engine.get_row("m-003").unwrap().unwrap().key;
    for limit in [Some(10), None] {
        for (dir, score, key, expected) in [
            (OrderDir::Desc, 1.0, k0, vec![k1, k2, k3]),
            (OrderDir::Asc, 0.5, k3, vec![k0, k1, k2]),
            (OrderDir::Asc, 1.0, k0, vec![k1, k2]),
        ] {
            let page = LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::OrderSlice {
                    input: Box::new(LogicalNode::Score {
                        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                        spec: ScoreSpec::FuzzyLabel { field: flbl, query: "fuzzytarget".into(), max_distance: 1 },
                    }),
                    order: OrderSpec::Score(dir),
                    after: Some(Cursor::Score { score, key }),
                    limit,
                }),
                terminal: TerminalSpec::Ids,
            });
            let result = qe.execute(&engine, &page, ExecBudgets::default()).unwrap();
            assert_eq!(result.result, QueryResult::Ids(expected), "{dir:?}, {key:?}, limit {limit:?}");
        }
    }

    // 10. `eval_shortest_path_bidir` line 3473 (`fwd_dist.contains_key(&s) || hidden.contains(&s)`):
    // Passing duplicate trashed seed `[k4_trashed, k4_trashed, k0]` with `max_traversal_visited = 4`
    // (k4_trashed + k0 + k2 + k1 = 4) succeeds ONLY if duplicate `k4_trashed` is deduplicated!
    let sp_dup = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Traverse {
            input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![k4_trashed, k4_trashed, k0, k0]))),
            spec: TraverseSpec::ShortestPath { rel_kinds: vec![r_rel], dir: EdgeDir::Out, target: k2, max_hops: 5 },
        }),
        terminal: TerminalSpec::Ids,
    });
    // Deduplicated seed buffers (128 B), hidden seed (16 B), two frontier roots
    // (64 B), one ranked parent (64 B), and three output pairs (48 B).
    // Charging either duplicate seed must cross the 320 B boundary.
    let sp_res = qe
        .execute(&engine, &sp_dup, ExecBudgets { max_traversal_visited: 4, max_heap_bytes: 320, ..Default::default() })
        .unwrap();
    assert_eq!(sp_res.result, QueryResult::Ids(vec![k0, k1, k2]));
    assert_eq!(
        qe.execute(
            &engine,
            &sp_dup,
            ExecBudgets { max_traversal_visited: 4, max_heap_bytes: 319, ..Default::default() }
        )
        .unwrap_err()
        .code,
        ErrorCode::ResourceLimit
    );
}

#[test]
fn phase4_topk_watermark_recording_and_covering_paths() {
    #[derive(Default)]
    struct TopKRec {
        ranges: Vec<(IndexId, Vec<u8>, Vec<u8>)>,
        watermarks: Vec<(TypeId, FieldId, OrderDir, CanonicalValue, EntityKey)>,
    }
    impl QueryReadRecorder for TopKRec {
        fn record_subdb_range(&mut self, index_id: IndexId, low: &[u8], high: &[u8]) {
            self.ranges.push((index_id, low.to_vec(), high.to_vec()));
        }
        fn record_topk_watermark(
            &mut self,
            type_id: TypeId,
            field_id: FieldId,
            dir: OrderDir,
            boundary_val: &CanonicalValue,
            boundary_key: EntityKey,
        ) {
            self.watermarks.push((type_id, field_id, dir, boundary_val.clone(), boundary_key));
        }
    }

    let mut fields = BTreeMap::new();
    fields.insert("seq".into(), RawField { kind: RawFieldKind::Int64, optional: false, nullable: false });
    fields.insert("tag".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    let mut indexes = BTreeMap::new();
    indexes.insert(
        "by_seq".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["seq".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "by_tag".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["tag".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    let mut types = BTreeMap::new();
    types.insert("Item".into(), RawType { fields, indexes, ..Default::default() });
    let raw = RawSchema { types, relations: BTreeMap::new() };

    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::default();
    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let engine = Engine::open_with_options(store, clock, reg as _, false).unwrap();
    engine.set_schema(&raw).unwrap();

    // Seed 280 rows (> BATCH_SIZE=256!) so `eval_order_slice` Top-K loop pulls multiple chunks!
    let ops: Vec<WireOp> = (1..=280i64)
        .map(|k| WireOp::Create {
            type_name: "Item".into(),
            external_id: Some(format!("it-{k:04}")),
            fields: vec![
                ("seq".into(), CanonicalValue::Int(k)),
                ("tag".into(), CanonicalValue::String(if k % 2 == 0 { "even".into() } else { "odd".into() })),
            ],
        })
        .collect();
    engine.execute_batch(&ops).unwrap();

    let schema = engine.schema();
    let td = schema.type_by_name("Item").unwrap();
    let tid = td.id;
    let f_seq = td.field_by_name("seq").unwrap().id;
    let f_tag = td.field_by_name("tag").unwrap().id;
    let mut seq_mask = FieldMask::empty();
    seq_mask.insert(f_seq);
    let mut tag_mask = FieldMask::empty();
    tag_mask.insert(f_tag);
    let qe = QueryEngine::new(32);

    let (ro, _) = engine.begin_read_pinned().unwrap();

    // 1. `eval_order_slice` multi-chunk full Top-K (`limit = 270 > BATCH_SIZE=256`):
    //    MUST pull 2 chunks, emit 1 TopKWatermark at seq=270, and 0 subdb ranges!
    let ids_270 = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            order: OrderSpec::Field { field: f_seq, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(270),
        }),
        terminal: TerminalSpec::Ids,
    });
    let mut rec = TopKRec::default();
    let out = qe.execute_in_txn(&engine, &ro, &schema, &ids_270, ExecBudgets::default(), &mut rec).unwrap();
    assert_eq!(
        out.explain.batches_pulled, 4,
        "270 rows must pull 2 ValueIndex chunks (256+14) + 2 StreamOp::from_vec batches = 4"
    );
    assert_eq!(rec.watermarks.len(), 1);
    assert_eq!(rec.watermarks[0].3, CanonicalValue::Int(270));
    assert!(rec.ranges.is_empty());
    let QueryResult::Ids(ids) = out.result else { panic!("expected Ids") };
    assert_eq!(ids.len(), 270);

    // 2. `eval_order_slice` partial (`limit = 400`), unbounded (`limit = None`), and huge (`limit = 20_000`):
    //    ALL MUST omit TopKWatermark and record `RANGE_MAIN` `[0x01, 0x02)`!
    for lim in [Some(400u64), None, Some(20_000)] {
        let p = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                order: OrderSpec::Field { field: f_seq, dir: OrderDir::Desc, locale: None },
                after: None,
                limit: lim,
            }),
            terminal: TerminalSpec::Ids,
        });
        let mut r = TopKRec::default();
        qe.execute_in_txn(&engine, &ro, &schema, &p, ExecBudgets::default(), &mut r).unwrap();
        assert!(r.watermarks.is_empty(), "limit={lim:?} must not emit TopKWatermark");
        assert!(r.ranges.iter().any(|(_, lo, hi)| lo == &[0x01] && hi == &[0x02]));
    }

    // 3. `try_covering_rows` (`Rows { fields: Some(seq_mask) }`):
    //    - full `limit = Some(5)` -> TopKWatermark at seq=276 (Desc), 0 ranges!
    //    - partial `limit = Some(400)` -> 0 watermarks, `[0x01, 0x02)` range!
    //    - `limit = Some(0)` -> 0 rows, 0 watermarks, `[0x01, 0x02)` range!
    //    - unbounded `limit = None` & huge `limit = Some(20_000)` -> 0 watermarks, `[0x01, 0x02)` range!
    let cov_full = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            order: OrderSpec::Field { field: f_seq, dir: OrderDir::Desc, locale: None },
            after: None,
            limit: Some(5),
        }),
        terminal: TerminalSpec::Rows { fields: Some(seq_mask.clone()), preview_fields: Default::default() },
    });
    let mut r_cf = TopKRec::default();
    let out_cf = qe.execute_in_txn(&engine, &ro, &schema, &cov_full, ExecBudgets::default(), &mut r_cf).unwrap();
    assert!(out_cf.explain.pushed_filters.iter().any(|s| s == "CoveringRows"));
    assert_eq!(r_cf.watermarks.len(), 1);
    assert_eq!(r_cf.watermarks[0].3, CanonicalValue::Int(276));
    assert!(r_cf.ranges.is_empty());

    for lim in [Some(400u64), Some(0), None, Some(20_000)] {
        let p = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                order: OrderSpec::Field { field: f_seq, dir: OrderDir::Asc, locale: None },
                after: None,
                limit: lim,
            }),
            terminal: TerminalSpec::Rows { fields: Some(seq_mask.clone()), preview_fields: Default::default() },
        });
        let mut r = TopKRec::default();
        qe.execute_in_txn(&engine, &ro, &schema, &p, ExecBudgets::default(), &mut r).unwrap();
        assert!(r.watermarks.is_empty(), "covering limit={lim:?} must not emit TopKWatermark");
        assert!(r.ranges.iter().any(|(_, lo, hi)| lo == &[0x01] && hi == &[0x02]));
    }

    // 4. Filtered covering rows (`Filter(Eq(tag, "even"))` WITH `OrderSlice(tag, Asc)` so
    //    `conjuncts.is_empty() == false && order_field.is_some() == true`!) records tight range (NOT `[0x01, 0x02)`!)
    let cov_filt = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                expr: FilterExpr::Eq(f_tag, CanonicalValue::String("even".into())),
            }),
            order: OrderSpec::Field { field: f_tag, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(5),
        }),
        terminal: TerminalSpec::Rows { fields: Some(tag_mask), preview_fields: Default::default() },
    });
    let mut r_filt = TopKRec::default();
    let out_filt = qe.execute_in_txn(&engine, &ro, &schema, &cov_filt, ExecBudgets::default(), &mut r_filt).unwrap();
    assert!(out_filt.explain.pushed_filters.iter().any(|s| s == "CoveringRows"));
    assert!(r_filt.watermarks.is_empty());
    assert!(
        !r_filt.ranges.iter().any(|(_, lo, hi)| lo == &[0x01] && hi == &[0x02]),
        "filtered covering rows must record tight equality prefix, not full [0x01, 0x02)"
    );
    drop(ro);

    // 5. > 240 B `cut` string on `by_tag`: `eval_order_slice` on `tag` STAYS on `ValueIndex` TopK fast path
    //    and records an exact `TopKWatermark`!
    let long_tag = "a".repeat(480);
    engine
        .execute_batch(&[WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("it-long".into()),
            fields: vec![("seq".into(), CanonicalValue::Int(999)), ("tag".into(), CanonicalValue::String(long_tag))],
        }])
        .unwrap();
    let (ro2, _) = engine.begin_read_pinned().unwrap();
    let long_ord = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            order: OrderSpec::Field { field: f_tag, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(5),
        }),
        terminal: TerminalSpec::Ids,
    });
    let mut r_long = TopKRec::default();
    let out_long = qe.execute_in_txn(&engine, &ro2, &schema, &long_ord, ExecBudgets::default(), &mut r_long).unwrap();
    assert_eq!(out_long.explain.order_pushdown.as_deref(), Some("by_tag"));
    assert_eq!(r_long.watermarks.len(), 1, "ValueIndex TopK must stay active even with > 240 B cut string");
    let QueryResult::Ids(long_ids) = out_long.result else { panic!("expected Ids") };
    drop(ro2);
    assert_eq!(long_ids[0], engine.get_row("it-long").unwrap().unwrap().key);
}

#[test]
fn stack3_exact_sum_covering_overflow_leiden_cancel_limits_and_plan_cache_consumption() {
    use elmdb_query::ExecMode;
    use elmdb_query::graph::{CsrGraph, ExactSum, MAX_GRAPH_ITERATIONS, leiden_communities, ppr_cancellable};
    use std::sync::atomic::AtomicBool;

    // 1. ExactSum::add_repeated overflow-cancellation exactness (`4 * 1e308` overflows f64::MAX,
    //    yet `+4*1e308 - 4*1e308 == 0.0` and `+5*1e308 - 4*1e308 == 1e308` bit-identical to plain scan!).
    let mut sum0 = ExactSum::default();
    assert!(sum0.add_repeated(1e308, 4));
    assert!(sum0.add_repeated(-1e308, 4));
    assert_eq!(sum0.try_total(), Some(0.0));

    let mut sum1 = ExactSum::default();
    assert!(sum1.add_repeated(1e308, 5));
    assert!(sum1.add_repeated(-1e308, 4));
    assert_eq!(sum1.try_total(), Some(1e308));

    let mut sum_small = ExactSum::default();
    assert!(sum_small.add_repeated(0.1, 10));
    assert!(sum_small.add_repeated(1.5, 0));
    let mut ref_small = ExactSum::default();
    for _ in 0..10 {
        assert!(ref_small.add(0.1));
    }
    assert_eq!(sum_small.try_total().map(f64::to_bits), ref_small.try_total().map(f64::to_bits));

    // Differential CoveringSum vs unoptimized PrimaryScan with cancelling `1e308` values!
    let (engine, _reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
    let qe = QueryEngine::default();
    let mut ops = Vec::new();
    for i in 0..4 {
        ops.push(WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(format!("pos_{i}")),
            fields: vec![
                ("title".into(), CanonicalValue::String(format!("pos {i}"))),
                ("score".into(), CanonicalValue::Float(1e308)),
            ],
        });
        ops.push(WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(format!("neg_{i}")),
            fields: vec![
                ("title".into(), CanonicalValue::String(format!("neg {i}"))),
                ("score".into(), CanonicalValue::Float(-1e308)),
            ],
        });
    }
    ops.push(WireOp::Create {
        type_name: "Note".into(),
        external_id: Some("rem".into()),
        fields: vec![
            ("title".into(), CanonicalValue::String("rem".into())),
            ("score".into(), CanonicalValue::Float(42.5)),
        ],
    });
    engine.execute_batch(&ops).unwrap();

    let sum_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false })),
        terminal: TerminalSpec::Sum(ids.score),
    });
    let opt_out = qe.execute(&engine, &sum_plan, ExecBudgets::default()).unwrap();
    let raw_out =
        qe.execute_with_mode(&engine, &sum_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert!(opt_out.explain.pushed_filters.iter().any(|s| s == "CoveringSum"));
    assert_eq!(opt_out.result, QueryResult::Sum(42.5));
    assert_eq!(opt_out.result, raw_out.result);

    // Non-cancelling overflow returns ResourceLimit identically on BOTH CoveringSum and PrimaryScan!
    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("ov1".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("ov1".into())),
                    ("score".into(), CanonicalValue::Float(1e308)),
                ],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("ov2".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("ov2".into())),
                    ("score".into(), CanonicalValue::Float(1e308)),
                ],
            },
        ])
        .unwrap();
    assert_eq!(qe.execute(&engine, &sum_plan, ExecBudgets::default()).unwrap_err().code, ErrorCode::ResourceLimit);
    assert_eq!(
        qe.execute_with_mode(&engine, &sum_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
            .unwrap_err()
            .code,
        ErrorCode::ResourceLimit
    );

    // 2. Graph iteration ceiling (`MAX_GRAPH_ITERATIONS = 10_000`) & Leiden mid-run cancellation!
    let g = CsrGraph {
        keys: vec![EntityKey(1), EntityKey(2), EntityKey(3), EntityKey(4)],
        offsets: vec![0, 1, 2, 3, 4],
        targets: vec![1, 2, 3, 0],
        weights: Some(vec![1.0, 1.0, 1.0, 1.0]),
    };
    assert_eq!(
        ppr_cancellable(&g, &[(EntityKey(1), 1.0)], 0.85, MAX_GRAPH_ITERATIONS + 1, 1e-6, None).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        leiden_communities(&g, 1.0, 42, MAX_GRAPH_ITERATIONS + 1, None).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    let cancelled = AtomicBool::new(true);
    assert_eq!(leiden_communities(&g, 1.0, 42, 10, Some(&cancelled)).unwrap_err().code, ErrorCode::Cancelled);
    let not_cancelled = AtomicBool::new(false);
    assert!(!leiden_communities(&g, 1.0, 42, 10, Some(&not_cancelled)).unwrap().is_empty());

    // 3. FuzzyLabel `max_distance > 2` rejected + Greek final sigma equivalence across DFA & PrimaryScan!
    let bad_fuzzy = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Score {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false })),
            spec: ScoreSpec::FuzzyLabel { field: ids.title, query: "hello".into(), max_distance: 3 },
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(qe.execute(&engine, &bad_fuzzy, ExecBudgets::default()).unwrap_err().code, ErrorCode::InvalidArgument);

    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("gr1".into()),
                fields: vec![("title".into(), CanonicalValue::String("ΟΔΥΣΣΕΥΣ".into()))],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("gr2".into()),
                fields: vec![("title".into(), CanonicalValue::String("οδυσσευς".into()))],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("gr3".into()),
                fields: vec![("title".into(), CanonicalValue::String("οδυσσευσ".into()))],
            },
        ])
        .unwrap();
    let gr_fuzzy = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Score {
                input: Box::new(LogicalNode::Source(SourceSpec::Type {
                    type_id: ids.note_type,
                    include_trashed: false,
                })),
                spec: ScoreSpec::FuzzyLabel { field: ids.title, query: "οδυσσευς".into(), max_distance: 0 },
            }),
            order: OrderSpec::Score(OrderDir::Desc),
            after: None,
            limit: Some(10),
        }),
        terminal: TerminalSpec::Ids,
    });
    let gr_opt = qe.execute(&engine, &gr_fuzzy, ExecBudgets::default()).unwrap();
    let gr_raw =
        qe.execute_with_mode(&engine, &gr_fuzzy, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    let QueryResult::Ids(ref gr_ids) = gr_opt.result else { panic!("expected Ids") };
    assert_eq!(gr_ids.len(), 3, "all three Greek sigma forms must match at max_distance=0");
    assert_eq!(gr_opt.result, gr_raw.result);

    // 4. PlanCache hit actually consumed by executor (Value, Trigram, Order)!
    let cache_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false })),
            order: OrderSpec::Field { field: ids.title, dir: OrderDir::Asc, locale: Some("en-US".into()) },
            after: None,
            limit: Some(5),
        }),
        terminal: TerminalSpec::Ids,
    });
    let r1 = qe.execute(&engine, &cache_plan, ExecBudgets::default()).unwrap();
    let r2 = qe.execute(&engine, &cache_plan, ExecBudgets::default()).unwrap();
    assert!(!r1.explain.plan_cache_hit);
    assert!(r2.explain.plan_cache_hit);
    assert_eq!(r1.result, r2.result);
    assert!(qe.cache_stats().hits >= 1);
}

#[test]
fn similarity_type_and_all_entities_fast_paths_match_unoptimized_and_record_reads() {
    use elmdb_query::ExecMode;

    let (engine, _reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
    let qe = QueryEngine::default();
    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n1".into()),
                fields: vec![("title".into(), CanonicalValue::String("n1".into()))],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n2".into()),
                fields: vec![("title".into(), CanonicalValue::String("n2".into()))],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n3".into()),
                fields: vec![("title".into(), CanonicalValue::String("n3".into()))],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n_trash".into()),
                fields: vec![("title".into(), CanonicalValue::String("nt".into()))],
            },
            WireOp::Create {
                type_name: "Author".into(),
                external_id: Some("a1".into()),
                fields: vec![("name".into(), CanonicalValue::String("Ada".into()))],
            },
            WireOp::Create {
                type_name: "Author".into(),
                external_id: Some("a2".into()),
                fields: vec![("name".into(), CanonicalValue::String("Grace".into()))],
            },
            // n1, n2, n_trash all link to a1 (AUTHORED_BY), and n1, n2, n3 cite each other.
            WireOp::Link {
                rel_kind: "AUTHORED_BY".into(),
                source: EntityTarget::ExternalId("n1".into()),
                target: EntityTarget::ExternalId("a1".into()),
                weight: None,
                info: None,
            },
            WireOp::Link {
                rel_kind: "AUTHORED_BY".into(),
                source: EntityTarget::ExternalId("n2".into()),
                target: EntityTarget::ExternalId("a1".into()),
                weight: None,
                info: None,
            },
            WireOp::Link {
                rel_kind: "AUTHORED_BY".into(),
                source: EntityTarget::ExternalId("n_trash".into()),
                target: EntityTarget::ExternalId("a1".into()),
                weight: None,
                info: None,
            },
            WireOp::Link {
                rel_kind: "AUTHORED_BY".into(),
                source: EntityTarget::ExternalId("n2".into()),
                target: EntityTarget::ExternalId("a2".into()),
                weight: None,
                info: None,
            },
            WireOp::Link {
                rel_kind: "CITES".into(),
                source: EntityTarget::ExternalId("n1".into()),
                target: EntityTarget::ExternalId("n3".into()),
                weight: None,
                info: None,
            },
            WireOp::Link {
                rel_kind: "CITES".into(),
                source: EntityTarget::ExternalId("n2".into()),
                target: EntityTarget::ExternalId("n3".into()),
                weight: None,
                info: None,
            },
            WireOp::Trash { target: EntityTarget::ExternalId("n_trash".into()) },
        ])
        .unwrap();

    let n1 = engine.get_row("n1").unwrap().unwrap().key;
    let a1 = engine.get_row("a1").unwrap().unwrap().key;
    let author_type = engine.schema().type_by_name("Author").unwrap().id;

    let sources = vec![
        SourceSpec::Type { type_id: ids.note_type, include_trashed: false },
        SourceSpec::Type { type_id: ids.note_type, include_trashed: true },
        SourceSpec::Type { type_id: author_type, include_trashed: false },
        SourceSpec::AllEntities { include_trashed: false },
        SourceSpec::AllEntities { include_trashed: true },
    ];
    for src in &sources {
        for seed in [n1, a1] {
            for spec in [
                GraphAnalyzeSpec::Jaccard { rel_kinds: vec![], dir: EdgeDir::Both, seed, top_k: 10 },
                GraphAnalyzeSpec::AdamicAdar { rel_kinds: vec![], dir: EdgeDir::Both, seed, top_k: 10 },
            ] {
                let plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
                    input: Box::new(LogicalNode::Source(src.clone())),
                    spec,
                });
                let opt = qe.execute(&engine, &plan, ExecBudgets::default()).unwrap();
                let raw = qe
                    .execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
                    .unwrap();
                assert_eq!(opt.result, raw.result, "mismatch for src={src:?} seed={seed:?}");
                assert_eq!(
                    opt.explain.batches_pulled, 0,
                    "Type/AllEntities similarity fast path must skip full candidate scan for src={src:?}"
                );
                assert!(raw.explain.batches_pulled > 0, "ForceUnoptimizedScan must scan candidates for src={src:?}");
            }
        }
    }

    #[derive(Default)]
    struct SimRec {
        type_scans: Vec<TypeId>,
        all_entities: usize,
        adjs: usize,
        entities: usize,
    }
    impl QueryReadRecorder for SimRec {
        fn is_noop(&self) -> bool {
            false
        }
        fn record_type_scan(&mut self, type_id: TypeId) {
            self.type_scans.push(type_id);
        }
        fn record_all_entities(&mut self) {
            self.all_entities += 1;
        }
        fn record_edge_adj(&mut self, _node: EntityKey, _rel_kinds: &[RelKindId], _dir: EdgeDir) {
            self.adjs += 1;
        }
        fn record_point_entity(&mut self, _key: EntityKey, _fields: &elmdb_engine::FieldMask) {
            self.entities += 1;
        }
    }
    let mut rec_type = SimRec::default();
    let p_type = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false })),
        spec: GraphAnalyzeSpec::AdamicAdar { rel_kinds: vec![], dir: EdgeDir::Both, seed: n1, top_k: 10 },
    });
    qe.execute_tracked(&engine, &p_type, ExecBudgets::default(), &mut rec_type).unwrap();
    assert_eq!(rec_type.type_scans, vec![ids.note_type]);
    assert!(rec_type.adjs > 0 && rec_type.entities > 0);

    let mut rec_all = SimRec::default();
    let p_all = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(LogicalNode::Source(SourceSpec::AllEntities { include_trashed: false })),
        spec: GraphAnalyzeSpec::Jaccard { rel_kinds: vec![], dir: EdgeDir::Both, seed: n1, top_k: 10 },
    });
    qe.execute_tracked(&engine, &p_all, ExecBudgets::default(), &mut rec_all).unwrap();
    assert_eq!(rec_all.all_entities, 1);
    assert!(rec_all.adjs > 0 && rec_all.entities > 0);
}

#[test]
fn similarity_matches_independent_relations_oracle_across_random_graphs() {
    use elmdb_query::ExecMode;

    // Small deterministic SplitMix64 PRNG so seeded graphs are 100% reproducible.
    struct Rng(u64);
    impl Rng {
        fn next_u64(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }
        fn usize(&mut self, upper: usize) -> usize {
            (self.next_u64() as usize) % upper
        }
    }

    let mut rng = Rng(0x51A1_1A21_7E57_2026);
    for graph_idx in 0..10usize {
        let (engine, _reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
        let qe = QueryEngine::default();
        let author_type = engine.schema().type_by_name("Author").unwrap().id;
        let cites_id = engine.schema().relation_by_name("CITES").unwrap().id;
        let authored_id = engine.schema().relation_by_name("AUTHORED_BY").unwrap().id;

        let n_notes = 6 + rng.usize(6);
        let n_authors = 3 + rng.usize(4);
        let mut ops = Vec::new();
        let mut note_ids = Vec::new();
        let mut author_ids = Vec::new();
        for i in 0..n_notes {
            let ext = format!("n{i}");
            ops.push(WireOp::Create {
                type_name: "Note".into(),
                external_id: Some(ext.clone()),
                fields: vec![("title".into(), CanonicalValue::String(ext.clone()))],
            });
            note_ids.push(ext);
        }
        for i in 0..n_authors {
            let ext = format!("a{i}");
            ops.push(WireOp::Create {
                type_name: "Author".into(),
                external_id: Some(ext.clone()),
                fields: vec![("name".into(), CanonicalValue::String(ext.clone()))],
            });
            author_ids.push(ext);
        }
        let n_edges = 14 + rng.usize(24);
        for _ in 0..n_edges {
            if rng.usize(2) == 0 {
                // CITES: Note -> Note (including self-loops and duplicate edges!).
                let s = &note_ids[rng.usize(n_notes)];
                let t = &note_ids[rng.usize(n_notes)];
                ops.push(WireOp::Link {
                    rel_kind: "CITES".into(),
                    source: EntityTarget::ExternalId(s.clone()),
                    target: EntityTarget::ExternalId(t.clone()),
                    weight: Some((1.0 + (rng.usize(5) as f64) * 0.5).to_bits()),
                    info: None,
                });
            } else {
                // AUTHORED_BY: Note -> Author (including duplicate edges!).
                let s = &note_ids[rng.usize(n_notes)];
                let t = &author_ids[rng.usize(n_authors)];
                ops.push(WireOp::Link {
                    rel_kind: "AUTHORED_BY".into(),
                    source: EntityTarget::ExternalId(s.clone()),
                    target: EntityTarget::ExternalId(t.clone()),
                    weight: None,
                    info: None,
                });
            }
        }
        // Trash a couple of entities so trashed/live filtering is exercised.
        let trash_n = note_ids[rng.usize(n_notes)].clone();
        let trash_a = author_ids[rng.usize(n_authors)].clone();
        ops.push(WireOp::Trash { target: EntityTarget::ExternalId(trash_n) });
        ops.push(WireOp::Trash { target: EntityTarget::ExternalId(trash_a) });
        engine.execute_batch(&ops).unwrap();

        // Snapshot primary `dbs.entities` and `dbs.relations` directly — zero `adj` / `graph.rs` code!
        let (ro, _schema) = engine.begin_read_pinned().unwrap();
        let mut entity_meta: BTreeMap<EntityKey, (bool, TypeId)> = BTreeMap::new();
        {
            let mut cur = ro.cursor(engine.dbs().entities).unwrap();
            let mut entry = cur.first().unwrap();
            while let Some((k, v)) = entry {
                let ek = EntityKey::from_ne_bytes(k.as_ref().try_into().expect("8-byte EntityKey"));
                let (hdr, _) = elmdb_engine::row::decode_row_header(&v).unwrap();
                entity_meta.insert(ek, (!hdr.is_trashed(), hdr.type_id));
                entry = cur.next().unwrap();
            }
        }
        let mut raw_edges: Vec<PackedEdge> = Vec::new();
        {
            let mut cur = ro.cursor(engine.dbs().relations).unwrap();
            let mut entry = cur.first().unwrap();
            while let Some((k, v)) = entry {
                let rk = RelKey::from_ne_bytes(k.as_ref().try_into().expect("8-byte RelKey"));
                raw_edges.push(PackedEdge::decode(rk, &v).unwrap());
                entry = cur.next().unwrap();
            }
        }
        drop(ro);

        // Standalone textbook Shewchuk grow-expansion on a Vec<f64> (independent of `graph.rs`'s `ExactSum`).
        fn oracle_sum(vals: &[f64]) -> f64 {
            let mut exp: Vec<f64> = Vec::new();
            for &x in vals {
                let mut q = x;
                let mut next = Vec::with_capacity(exp.len() + 1);
                for &e in &exp {
                    let s = q + e;
                    let b_virt = s - q;
                    let a_virt = s - b_virt;
                    let b_err = e - b_virt;
                    let a_err = q - a_virt;
                    let err = a_err + b_err;
                    if err != 0.0 {
                        next.push(err);
                    }
                    q = s;
                }
                if q != 0.0 {
                    next.push(q);
                }
                exp = next;
            }
            let mut acc = 0.0;
            for &e in &exp {
                acc += e;
            }
            acc
        }

        let all_keys: Vec<EntityKey> = entity_meta.keys().copied().collect();
        let subset_keys: Vec<EntityKey> = all_keys.iter().copied().step_by(2).collect();

        let oracle_neighbors = |node: EntityKey, kinds: &[RelKindId], dir: EdgeDir, inc_trashed: bool| {
            let mut set = BTreeSet::new();
            for e in &raw_edges {
                if !kinds.is_empty() && !kinds.contains(&e.kind) {
                    continue;
                }
                if matches!(dir, EdgeDir::Out | EdgeDir::Both)
                    && e.src == node
                    && let Some(&(live, _)) = entity_meta.get(&e.dst)
                    && (inc_trashed || live)
                {
                    set.insert(e.dst);
                }
                if matches!(dir, EdgeDir::In | EdgeDir::Both)
                    && e.dst == node
                    && let Some(&(live, _)) = entity_meta.get(&e.src)
                    && (inc_trashed || live)
                {
                    set.insert(e.src);
                }
            }
            set
        };

        let oracle_candidates = |src: &SourceSpec| -> BTreeSet<EntityKey> {
            match src {
                SourceSpec::Type { type_id, include_trashed } => entity_meta
                    .iter()
                    .filter(|&(_, &(live, tid))| tid == *type_id && (*include_trashed || live))
                    .map(|(&ek, _)| ek)
                    .collect(),
                SourceSpec::AllEntities { include_trashed } => {
                    entity_meta.iter().filter(|&(_, &(live, _))| *include_trashed || live).map(|(&ek, _)| ek).collect()
                }
                SourceSpec::LiteralKeys(keys) => keys.iter().copied().collect(),
                _ => unreachable!(),
            }
        };

        let sources = vec![
            SourceSpec::Type { type_id: ids.note_type, include_trashed: false },
            SourceSpec::Type { type_id: ids.note_type, include_trashed: true },
            SourceSpec::Type { type_id: author_type, include_trashed: false },
            SourceSpec::AllEntities { include_trashed: false },
            SourceSpec::AllEntities { include_trashed: true },
            SourceSpec::LiteralKeys(subset_keys),
        ];
        let kind_sets = [vec![], vec![cites_id], vec![authored_id], vec![cites_id, cites_id]];
        let seeds = [all_keys[0], all_keys[all_keys.len() / 2], *all_keys.last().unwrap()];

        for src in &sources {
            let inc_trashed = matches!(
                src,
                SourceSpec::Type { include_trashed: true, .. } | SourceSpec::AllEntities { include_trashed: true }
            );
            let cand_set = oracle_candidates(src);
            for &seed in &seeds {
                let seed_live = entity_meta.get(&seed).is_some_and(|&(live, _)| inc_trashed || live);
                for &dir in &[EdgeDir::Out, EdgeDir::In, EdgeDir::Both] {
                    let rev_dir = match dir {
                        EdgeDir::Out => EdgeDir::In,
                        EdgeDir::In => EdgeDir::Out,
                        EdgeDir::Both => EdgeDir::Both,
                    };
                    for kinds in &kind_sets {
                        for &top_k in &[1usize, 3, 100] {
                            // Independent naive Jaccard + Adamic-Adar directly from `raw_edges`.
                            let mut exp_j: Vec<(EntityKey, f64)> = Vec::new();
                            let mut exp_aa: Vec<(EntityKey, f64)> = Vec::new();
                            if seed_live {
                                let seed_nbrs = oracle_neighbors(seed, kinds, dir, inc_trashed);
                                if !seed_nbrs.is_empty() {
                                    let mut shared_counts: BTreeMap<EntityKey, usize> = BTreeMap::new();
                                    let mut aa_terms: BTreeMap<EntityKey, Vec<f64>> = BTreeMap::new();
                                    for &mid in &seed_nbrs {
                                        let mid_rev = oracle_neighbors(mid, kinds, rev_dir, inc_trashed);
                                        let deg = mid_rev.len();
                                        let contrib = if deg >= 2 { Some(1.0 / libm::log(deg as f64)) } else { None };
                                        for &other in &mid_rev {
                                            if other == seed || !cand_set.contains(&other) {
                                                continue;
                                            }
                                            *shared_counts.entry(other).or_insert(0) += 1;
                                            if let Some(c) = contrib {
                                                aa_terms.entry(other).or_default().push(c);
                                            }
                                        }
                                    }
                                    for (other, shared) in shared_counts {
                                        let other_nbrs = oracle_neighbors(other, kinds, dir, inc_trashed);
                                        let union = seed_nbrs.len() + other_nbrs.len() - shared;
                                        if union > 0 {
                                            exp_j.push((other, (shared as f64) / (union as f64)));
                                        }
                                    }
                                    exp_j.sort_by(|x, y| y.1.total_cmp(&x.1).then_with(|| x.0.cmp(&y.0)));
                                    exp_j.truncate(top_k);

                                    exp_aa = aa_terms.into_iter().map(|(k, ts)| (k, oracle_sum(&ts))).collect();
                                    exp_aa.sort_by(|x, y| y.1.total_cmp(&x.1).then_with(|| x.0.cmp(&y.0)));
                                    exp_aa.truncate(top_k);
                                }
                            }

                            for (spec, expected) in [
                                (GraphAnalyzeSpec::Jaccard { rel_kinds: kinds.clone(), dir, seed, top_k }, exp_j),
                                (GraphAnalyzeSpec::AdamicAdar { rel_kinds: kinds.clone(), dir, seed, top_k }, exp_aa),
                            ] {
                                let plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
                                    input: Box::new(LogicalNode::Source(src.clone())),
                                    spec,
                                });
                                let opt = qe.execute(&engine, &plan, ExecBudgets::default()).unwrap();
                                let raw = qe
                                    .execute_with_mode(
                                        &engine,
                                        &plan,
                                        ExecBudgets::default(),
                                        ExecMode::ForceUnoptimizedScan,
                                    )
                                    .unwrap();
                                assert_eq!(
                                    opt.result, raw.result,
                                    "opt vs unopt mismatch graph={graph_idx} src={src:?} seed={seed:?} dir={dir:?} kinds={kinds:?} top_k={top_k}"
                                );
                                let QueryResult::Hits(got) = opt.result else {
                                    panic!("expected Hits");
                                };
                                let got_bits: Vec<(EntityKey, u64)> =
                                    got.iter().map(|h| (h.key, h.score.to_bits())).collect();
                                let exp_bits: Vec<(EntityKey, u64)> =
                                    expected.iter().map(|&(k, s)| (k, s.to_bits())).collect();
                                assert_eq!(
                                    got_bits, exp_bits,
                                    "relations oracle mismatch graph={graph_idx} src={src:?} seed={seed:?} dir={dir:?} kinds={kinds:?} top_k={top_k}"
                                );
                            }
                        }
                    }
                }
            }
        }
    }
}

fn ordered_notes(
    ids: &Ids,
    expr: FilterExpr,
    dir: OrderDir,
    after: Option<Cursor>,
    limit: u64,
    terminal: TerminalSpec,
) -> LogicalPlan {
    LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(SourceSpec::Type {
                    type_id: ids.note_type,
                    include_trashed: false,
                })),
                expr,
            }),
            order: OrderSpec::Field { field: ids.score, dir, locale: None },
            after,
            limit: Some(limit),
        }),
        terminal,
    })
}

fn seed_ordered_notes(row: impl Fn(i64) -> (&'static str, CanonicalValue)) -> SimHarness {
    let (engine, reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
    let ops: Vec<_> = (0..2_000)
        .map(|i| {
            let (tag, score) = row(i);
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some(format!("n-{i:04}")),
                fields: vec![("tag".into(), CanonicalValue::String(tag.into())), ("score".into(), score)],
            }
        })
        .collect();
    engine.execute_batch(&ops).unwrap();
    (engine, reg, ids)
}

#[test]
fn filtered_order_probe_stops_before_cut_and_restarts_from_the_exact_cursor() {
    // The 25-key first pull sees 16 short keys, then a 1,984-row cut group
    // whose logical order is the reverse of its physical entity-key order.
    let (engine, _reg, ids) = seed_ordered_notes(|i| {
        let score = if i < 16 { format!("a-{i:04}") } else { format!("{}{:04}", "z".repeat(240), 2000 - i) };
        (if i % 25 == 0 { "open" } else { "closed" }, CanonicalValue::String(score))
    });
    let qe = QueryEngine::default();
    let budget = ExecBudgets { max_heap_bytes: 8_192, ..Default::default() };
    let expr = FilterExpr::Eq(ids.tag, CanonicalValue::String("open".into()));
    for dir in [OrderDir::Asc, OrderDir::Desc] {
        let mut after = None;
        for page in 0..3 {
            let plan = ordered_notes(&ids, expr.clone(), dir, after, 1, TerminalSpec::Ids);
            let out = qe.execute(&engine, &plan, budget).unwrap();
            let reference = qe
                .execute_with_mode(&engine, &plan, ExecBudgets::default(), elmdb_query::ExecMode::ForceUnoptimizedScan)
                .unwrap();
            assert_eq!(out.result, reference.result);
            assert_eq!(out.next_cursor, reference.next_cursor);
            assert_eq!(out.resolved_ext_ids.len(), 1);
            assert_eq!(out.explain.residual_filters, 1);
            if dir == OrderDir::Asc && page == 0 {
                assert_eq!(out.explain.order_pushdown.as_deref(), Some("note_score"));
                assert!(out.explain.rows_scanned <= 2);
            } else {
                assert!(out.explain.order_pushdown.is_none());
                assert!(out.explain.pushed_filters.iter().any(|name| name == "TopKHeap"));
            }
            after = out.next_cursor;
            assert!(after.is_some());
        }
    }
}

#[test]
fn filtered_order_skew_streams_exact_prefix_and_range_postings() {
    let (engine, _reg, ids) = seed_ordered_notes(|i| (if i < 680 { "closed" } else { "open" }, CanonicalValue::Int(i)));
    let qe = QueryEngine::default();
    let budget = ExecBudgets { max_heap_bytes: 1_024, ..Default::default() };
    for expr in [
        FilterExpr::StartsWith(ids.tag, "op".into()),
        FilterExpr::Range { field: ids.tag, low: Some((CanonicalValue::String("op".into()), true)), high: None },
    ] {
        for terminal in [TerminalSpec::Count, TerminalSpec::Ids, TerminalSpec::Exists] {
            let plan = ordered_notes(&ids, expr.clone(), OrderDir::Asc, None, 8, terminal);
            let out = qe.execute(&engine, &plan, budget).unwrap();
            let reference = qe
                .execute_with_mode(&engine, &plan, ExecBudgets::default(), elmdb_query::ExecMode::ForceUnoptimizedScan)
                .unwrap();
            assert_eq!(out.result, reference.result);
            assert_eq!(out.next_cursor, reference.next_cursor);
            assert!(out.explain.pushed_filters.iter().any(|name| name == "ValueStream(note_tag)"));
            if matches!(out.result, QueryResult::Exists(_)) {
                assert_eq!(out.explain.rows_scanned, 0);
            } else {
                // 660 misses, then all 1,320 postings, retaining only eight winners.
                assert!(out.explain.pushed_filters.iter().any(|name| name == "FilteredValueOrder(note_score)"));
                assert!(out.explain.rows_scanned <= 660 + 1320 + 8);
            }
        }
    }
}

#[test]
fn filtered_order_exists_needs_no_sort_key_until_a_cursor_excludes_rows() {
    let (engine, _reg, ids) = seed_ordered_notes(|i| {
        let score = if i < 680 {
            CanonicalValue::Int(i)
        } else {
            CanonicalValue::String(format!("{i:06}-{}", "z".repeat(2048)))
        };
        (if i < 680 { "closed" } else { "open" }, score)
    });
    let qe = QueryEngine::default();
    let plan = |after, limit| {
        ordered_notes(
            &ids,
            FilterExpr::Eq(ids.tag, CanonicalValue::String("open".into())),
            OrderDir::Asc,
            after,
            limit,
            TerminalSpec::Exists,
        )
    };
    let budget = ExecBudgets { max_heap_bytes: 1_024, ..Default::default() };
    for after in [None, Some(Cursor::Offset(0))] {
        let out = qe.execute(&engine, &plan(after, 8), budget).unwrap();
        assert_eq!(out.result, QueryResult::Exists(true));
        assert_eq!(out.remaining_heap_bytes, budget.max_heap_bytes);
        assert_eq!(out.explain.rows_scanned, 0);
    }
    let past_end = Cursor::Field { value: CanonicalValue::String("z".into()), key: EntityKey(1) };
    for query in [plan(None, 0), plan(Some(Cursor::Offset(1320)), 8), plan(Some(past_end), 8)] {
        assert_eq!(qe.execute(&engine, &query, ExecBudgets::default()).unwrap().result, QueryResult::Exists(false));
    }
}

#[test]
fn open_lowest_ten_order_index_drive_scans_bounded_batches() {
    use elmdb_query::ExecMode;
    let (engine, _reg, ids) = seed_ordered_notes(|i| {
        // Half the tags alternate. The "tail" probe encounters two early
        // hits, then a long run of misses before the other matches.
        let tag = if i % 2 == 0 {
            "open"
        } else if !(4..1364).contains(&i) {
            "tail"
        } else if i == 7 {
            "rare"
        } else {
            "other"
        };
        (tag, CanonicalValue::Int(i / 16))
    });
    let qe = QueryEngine::new(16);
    let make_plan = |tag: &str, dir, after, limit, terminal| {
        ordered_notes(&ids, FilterExpr::Eq(ids.tag, CanonicalValue::String(tag.into())), dir, after, limit, terminal)
    };
    let run = |tag: &str, dir, after, limit| {
        let plan = make_plan(tag, dir, after, limit, TerminalSpec::Ids);
        let out = qe.execute(&engine, &plan, ExecBudgets::default()).unwrap();
        let reference =
            qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
        assert_eq!(out.result, reference.result);
        assert_eq!(out.next_cursor, reference.next_cursor);
        out
    };

    for dir in [OrderDir::Asc, OrderDir::Desc] {
        let mut after = None;
        for _ in 0..2 {
            let page = run("open", dir, after, 10);
            assert_eq!(page.explain.order_pushdown.as_deref(), Some("note_score"));
            // One posting batch, one output batch. At most 20 predicate
            // reads and a single read of the cursor field, including ties.
            assert!(page.explain.batches_pulled <= 2, "{:?}", page.explain);
            assert!(page.explain.rows_scanned <= 21, "{:?}", page.explain);
            assert_eq!(page.resolved_ext_ids.len(), 10);
            after = page.next_cursor;
            assert!(after.is_some());
        }
    }

    // A budget that covers the winners needn't cover rejected postings.
    let plan = make_plan("open", OrderDir::Asc, None, 10, TerminalSpec::Ids);
    let bounded = |max_heap_bytes| ExecBudgets { max_heap_bytes, ..Default::default() };
    qe.execute(&engine, &plan, bounded(1_024)).unwrap();
    assert_eq!(qe.execute(&engine, &plan, bounded(128)).unwrap_err().code, ErrorCode::ResourceLimit);
    let cancelled = AtomicBool::new(true);
    let budgets = ExecBudgets { cancel: Some(&cancelled), ..Default::default() };
    assert_eq!(qe.execute(&engine, &plan, budgets).unwrap_err().code, ErrorCode::Cancelled);

    let exists = make_plan("open", OrderDir::Asc, None, 200, TerminalSpec::Exists);
    let found = qe.execute(&engine, &exists, ExecBudgets::default()).unwrap();
    assert_eq!(found.result, QueryResult::Exists(true));
    assert!(found.explain.rows_scanned <= 2);

    let sparse = run("rare", OrderDir::Asc, None, 10);
    assert!(sparse.explain.plan_cache_hit);
    assert!(sparse.explain.order_pushdown.is_none());
    assert!(sparse.explain.pushed_filters.iter().any(|name| name == "TopKHeap"));
    let skewed = run("tail", OrderDir::Asc, None, 8);
    assert!(skewed.explain.order_pushdown.is_none());
    assert!(skewed.explain.pushed_filters.iter().any(|name| name == "TopKHeap"));
    // 160 ordered probes + 320 filter hits + at most 8 winner IDs.
    assert!(skewed.explain.pushed_filters.iter().any(|name| name == "FilteredValueOrder(note_score)"));
    assert!(skewed.explain.rows_scanned <= 488, "{:?}", skewed.explain);
    assert_eq!(skewed.resolved_ext_ids.len(), 8);
    let plan = make_plan("tail", OrderDir::Asc, None, 8, TerminalSpec::Ids);
    assert_eq!(qe.execute(&engine, &plan, bounded(1_024)).unwrap().result, skewed.result);
    run("tail", OrderDir::Asc, skewed.next_cursor, 8);
    run("tail", OrderDir::Desc, None, 8);
    // The strict cost threshold rejects ties (2 * 250 * 2000 == 1000²).
    assert!(run("open", OrderDir::Asc, None, 249).explain.order_pushdown.is_some());
    assert!(run("open", OrderDir::Asc, None, 250).explain.order_pushdown.is_none());
    assert!(run("open", OrderDir::Asc, Some(Cursor::Offset(5)), 10).explain.order_pushdown.is_none());
    run("open", OrderDir::Asc, Some(Cursor::Field { value: CanonicalValue::Int(124), key: EntityKey(1998) }), 10);
}

#[test]
fn keyset_cursor_index_seeks_match_unoptimized_and_stay_bounded_with_watch_soundness() {
    use elmdb_query::ExecMode;

    let (engine, _reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
    let qe = QueryEngine::default();

    // Insert 400 notes: 390 distinct `score` & `tag` values + 10 duplicate `score = 200` / `tag = "t-0200"`.
    let mut ops = Vec::new();
    for i in 0..390i64 {
        ops.push(WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(format!("note-{i:04}")),
            fields: vec![
                ("tag".into(), CanonicalValue::String(format!("t-{:04}", (i * 37) % 390))),
                ("score".into(), CanonicalValue::Int(i)),
            ],
        });
    }
    for j in 0..10i64 {
        ops.push(WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(format!("dup-{j:02}")),
            fields: vec![
                ("tag".into(), CanonicalValue::String("t-0200".into())),
                ("score".into(), CanonicalValue::Int(200)),
            ],
        });
    }
    let res = engine.execute_batch(&ops).unwrap();
    let keys: Vec<EntityKey> = res.created_ids.iter().map(|id| engine.get_row(id).unwrap().unwrap().key).collect();
    // Trash one key near the end to exercise live vs include_trashed in TypeKeyOrder.
    engine.execute_batch(&[WireOp::Trash { target: EntityTarget::ExternalId("note-0360".into()) }]).unwrap();

    // 1. OrderSpec::EntityKey(Asc) with and without cursor, both live and include_trashed.
    for include_trashed in [false, true] {
        for after in [None, Some(Cursor::EntityKey(keys[350])), Some(Cursor::EntityKey(EntityKey(u64::MAX)))] {
            let plan = LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::OrderSlice {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed })),
                    order: OrderSpec::EntityKey(OrderDir::Asc),
                    after: after.clone(),
                    limit: Some(20),
                }),
                terminal: TerminalSpec::Ids,
            });
            let opt = qe.execute(&engine, &plan, ExecBudgets::default()).unwrap();
            let raw =
                qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
            assert_eq!(opt.result, raw.result, "TypeKeyOrder mismatch (trashed={include_trashed}, after={after:?})");
            assert!(opt.explain.pushed_filters.iter().any(|s| s == "TypeKeyOrder"));
            assert!(
                opt.explain.batches_pulled <= 2,
                "TypeKeyOrder near-end page must scan O(1) batches, got {}",
                opt.explain.batches_pulled
            );
        }
    }

    // 2. OrderSpec::Field (Int & String) Asc & Desc with keyset cursors (including duplicates & near-end).
    let field_cases: Vec<(FieldId, OrderDir, Cursor)> = vec![
        (ids.score, OrderDir::Asc, Cursor::Field { value: CanonicalValue::Int(350), key: keys[350] }),
        (ids.score, OrderDir::Desc, Cursor::Field { value: CanonicalValue::Int(40), key: keys[40] }),
        (ids.score, OrderDir::Asc, Cursor::Field { value: CanonicalValue::Int(200), key: keys[393] }),
        (ids.score, OrderDir::Desc, Cursor::Field { value: CanonicalValue::Int(200), key: keys[395] }),
        (ids.tag, OrderDir::Asc, Cursor::Field { value: CanonicalValue::String("t-0340".into()), key: EntityKey(0) }),
        (
            ids.tag,
            OrderDir::Desc,
            Cursor::Field { value: CanonicalValue::String("t-0050".into()), key: EntityKey(u64::MAX) },
        ),
    ];
    for (field, dir, cursor) in field_cases {
        let plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(LogicalNode::Source(SourceSpec::Type {
                    type_id: ids.note_type,
                    include_trashed: false,
                })),
                order: OrderSpec::Field { field, dir, locale: None },
                after: Some(cursor.clone()),
                limit: Some(25),
            }),
            terminal: TerminalSpec::Ids,
        });
        let opt = qe.execute(&engine, &plan, ExecBudgets::default()).unwrap();
        let raw = qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
        assert_eq!(opt.result, raw.result, "ValueKeysetOrder mismatch for ({field:?}, {dir:?}, {cursor:?})");
        assert!(
            opt.explain.pushed_filters.iter().any(|s| s.starts_with("ValueKeysetOrder(")),
            "expected ValueKeysetOrder pushdown, got {:?}",
            opt.explain.pushed_filters
        );
        assert!(
            opt.explain.batches_pulled <= 2,
            "ValueKeysetOrder near-end page must scan O(1) batches, got {}",
            opt.explain.batches_pulled
        );
    }

    // 3. Non-indexed cursor (Null) falls back cleanly and matches unoptimized scan.
    let null_cursor_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false })),
            order: OrderSpec::Field { field: ids.score, dir: OrderDir::Asc, locale: None },
            after: Some(Cursor::Field { value: CanonicalValue::Null, key: EntityKey(0) }),
            limit: Some(10),
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(
        qe.execute(&engine, &null_cursor_plan, ExecBudgets::default()).unwrap().result,
        qe.execute_with_mode(&engine, &null_cursor_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
            .unwrap()
            .result
    );

    // 4. Watch recording soundness: keyset field order records tightened subdb range inside `TAG_MAIN` (`[0x01, ..)..[0x02)`).
    #[derive(Default)]
    struct KeysetRec {
        subdb_ranges: Vec<(IndexId, Vec<u8>, Vec<u8>)>,
        topks: usize,
    }
    impl QueryReadRecorder for KeysetRec {
        fn is_noop(&self) -> bool {
            false
        }
        fn record_subdb_range(&mut self, index_id: IndexId, start_inc: &[u8], end_exc: &[u8]) {
            self.subdb_ranges.push((index_id, start_inc.to_vec(), end_exc.to_vec()));
        }
        fn record_topk_watermark(
            &mut self,
            _type_id: TypeId,
            _field: FieldId,
            _dir: OrderDir,
            _boundary_val: &CanonicalValue,
            _boundary_key: EntityKey,
        ) {
            self.topks += 1;
        }
    }
    let watched_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: false })),
            order: OrderSpec::Field { field: ids.score, dir: OrderDir::Asc, locale: None },
            after: Some(Cursor::Field { value: CanonicalValue::Int(350), key: keys[350] }),
            limit: Some(10),
        }),
        terminal: TerminalSpec::Ids,
    });
    let mut rec = KeysetRec::default();
    let _ = qe.execute_tracked(&engine, &watched_plan, ExecBudgets::default(), &mut rec).unwrap();
    let score_idx_id = engine.schema().indexes.iter().find(|i| i.name == "note_score").unwrap().id;
    assert_eq!(rec.topks, 0, "keyset page must not record a top-K watermark");
    assert!(
        rec.subdb_ranges.iter().any(|(s, a, b)| *s == score_idx_id && a.starts_with(&[0x01]) && b == &[0x02]),
        "keyset page must record tightened TAG_MAIN range [0x01.., 0x02) on note_score slot, got {:?}",
        rec.subdb_ranges
    );
}

mod keyset_seek_proptest {
    use super::*;
    use elmdb_query::ExecMode;
    use proptest::prelude::*;

    fn domain(i: u8) -> CanonicalValue {
        match i % 9 {
            0 => CanonicalValue::Int(0),
            1 => CanonicalValue::Int(1),
            2 => CanonicalValue::Int(2),
            3 => CanonicalValue::Float(2.5),
            4 => CanonicalValue::Int(3),
            5 => CanonicalValue::Float(3.0),
            6 => CanonicalValue::Int(-7),
            7 => CanonicalValue::String("a".into()),
            _ => CanonicalValue::String("b".into()),
        }
    }

    fn probe_val(i: u8) -> CanonicalValue {
        match i % 16 {
            0..=8 => domain(i),
            9 => CanonicalValue::Int(-100),
            10 => CanonicalValue::Float(1.5),
            11 => CanonicalValue::String("aa".into()),
            12 => CanonicalValue::Bool(true),
            13 => CanonicalValue::Null,
            14 => CanonicalValue::Int(1000),
            _ => CanonicalValue::Timestamp { ms: 5, ns: 0 },
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 60, ..ProptestConfig::default() })]
        #[test]
        fn keyset_seek_matches_scan(
            rows in proptest::collection::vec(0u8..9, 0..80),
            heavy in 0usize..700,
            heavy_val in 0u8..9,
            kill in proptest::collection::vec((0usize..1000, any::<bool>()), 0..40),
            probes in proptest::collection::vec((0u8..16, 0usize..2000, 0u8..6, any::<bool>(), 0u8..5), 1..30),
        ) {
            let (engine, _reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
            let qe = QueryEngine::default();
            let mut vals: Vec<u8> = rows;
            // Interleave heavy duplicates to force bucketed (> 256) postings.
            for j in 0..heavy {
                vals.insert((j * 7) % (vals.len() + 1), heavy_val);
            }
            let ops: Vec<WireOp> = vals
                .iter()
                .enumerate()
                .map(|(i, &v)| WireOp::Create {
                    type_name: "Note".into(),
                    external_id: Some(format!("n{i}")),
                    fields: vec![("score".into(), domain(v))],
                })
                .collect();
            let keys: Vec<EntityKey> = if ops.is_empty() {
                vec![]
            } else {
                let res = engine.execute_batch(&ops).unwrap();
                res.created_ids.iter().map(|id| engine.get_row(id).unwrap().unwrap().key).collect()
            };
            let mut dead = Vec::new();
            for &(ix, destroy) in &kill {
                if keys.is_empty() {
                    break;
                }
                let i = ix % keys.len();
                let t = EntityTarget::ExternalId(format!("n{i}"));
                let op = if destroy { WireOp::Destroy { target: t } } else { WireOp::Trash { target: t } };
                if engine.execute_batch(&[op]).is_ok() && destroy {
                    dead.push(keys[i]);
                }
            }
            for &(pv, pk, kk, desc, lim) in &probes {
                let key = match kk {
                    0 => EntityKey(0),
                    1 => EntityKey(u64::MAX),
                    _ if keys.is_empty() => EntityKey(pk as u64),
                    2 => keys[pk % keys.len()],
                    3 => EntityKey(keys[pk % keys.len()].0 + 1),
                    4 => EntityKey(keys[pk % keys.len()].0.saturating_sub(1)),
                    _ => dead.get(pk % dead.len().max(1)).copied().unwrap_or(EntityKey(pk as u64)),
                };
                let limit = match lim {
                    0 => Some(1),
                    1 => Some(7),
                    2 => Some(50),
                    3 => Some(400),
                    _ => None,
                };
                let dir = if desc { OrderDir::Desc } else { OrderDir::Asc };
                let mk = |order: OrderSpec, after: Cursor, inc: bool| {
                    LogicalPlan::new(LogicalNode::Terminal {
                        input: Box::new(LogicalNode::OrderSlice {
                            input: Box::new(LogicalNode::Source(SourceSpec::Type {
                                type_id: ids.note_type,
                                include_trashed: inc,
                            })),
                            order,
                            after: Some(after),
                            limit,
                        }),
                        terminal: TerminalSpec::Ids,
                    })
                };
                let plan = mk(
                    OrderSpec::Field { field: ids.score, dir, locale: None },
                    Cursor::Field { value: probe_val(pv), key },
                    false,
                );
                let opt = qe.execute(&engine, &plan, ExecBudgets::default()).unwrap();
                let raw = qe
                    .execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
                    .unwrap();
                prop_assert_eq!(
                    &opt.result,
                    &raw.result,
                    "field val={:?} key={:?} dir={:?} lim={:?} pushed={:?}",
                    probe_val(pv),
                    key,
                    dir,
                    limit,
                    opt.explain.pushed_filters
                );
                for inc in [false, true] {
                    let plan = mk(OrderSpec::EntityKey(OrderDir::Asc), Cursor::EntityKey(key), inc);
                    let opt = qe.execute(&engine, &plan, ExecBudgets::default()).unwrap();
                    let raw = qe
                        .execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
                        .unwrap();
                    prop_assert_eq!(
                        &opt.result,
                        &raw.result,
                        "typekey key={:?} inc={} lim={:?}",
                        key,
                        inc,
                        limit
                    );
                }
            }
        }
    }

    #[test]
    fn keyset_fast_path_is_hit_with_bucketed_value() {
        let (engine, _reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
        let qe = QueryEngine::default();
        let ops: Vec<WireOp> = (0..600)
            .map(|i| WireOp::Create {
                type_name: "Note".into(),
                external_id: Some(format!("n{i}")),
                fields: vec![("score".into(), CanonicalValue::Int(if i % 3 == 0 { i } else { 5 }))],
            })
            .collect();
        let res = engine.execute_batch(&ops).unwrap();
        let keys: Vec<EntityKey> = res.created_ids.iter().map(|id| engine.get_row(id).unwrap().unwrap().key).collect();
        for dir in [OrderDir::Asc, OrderDir::Desc] {
            for k in [keys[1], keys[299], keys[598], EntityKey(0), EntityKey(u64::MAX)] {
                let plan = LogicalPlan::new(LogicalNode::Terminal {
                    input: Box::new(LogicalNode::OrderSlice {
                        input: Box::new(LogicalNode::Source(SourceSpec::Type {
                            type_id: ids.note_type,
                            include_trashed: false,
                        })),
                        order: OrderSpec::Field { field: ids.score, dir, locale: None },
                        after: Some(Cursor::Field { value: CanonicalValue::Int(5), key: k }),
                        limit: Some(30),
                    }),
                    terminal: TerminalSpec::Ids,
                });
                let opt = qe.execute(&engine, &plan, ExecBudgets::default()).unwrap();
                let raw = qe
                    .execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
                    .unwrap();
                assert!(
                    opt.explain.pushed_filters.iter().any(|s| s.starts_with("ValueKeysetOrder(")),
                    "{:?}",
                    opt.explain.pushed_filters
                );
                assert!(
                    opt.explain.order_pushdown.is_some(),
                    "keyset Value index order should populate explain.order_pushdown"
                );
                assert_eq!(opt.result, raw.result, "dir={dir:?} k={k:?}");
            }
        }
    }

    #[test]
    fn similarity_include_trashed_enforces_max_heap_bytes_on_seed_and_scratch_nbrs() {
        use elmdb_query::graph::{
            GraphBuildOpts, SimilarityCandidates, adamic_adar_similar_tracked, jaccard_similar_tracked,
        };
        let (engine, _reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
        let mut ops = Vec::new();
        ops.push(WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("seed".into()),
            fields: vec![("score".into(), CanonicalValue::Int(0))],
        });
        ops.push(WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("hub".into()),
            fields: vec![("score".into(), CanonicalValue::Int(1))],
        });
        ops.push(WireOp::Link {
            source: EntityTarget::ExternalId("seed".into()),
            rel_kind: "CITES".into(),
            target: EntityTarget::ExternalId("hub".into()),
            weight: None,
            info: None,
        });
        // Give `hub` 32 incoming edges from peers so `scratch_nbrs` grows to 33 * 16 = 528 B
        // even when `candidates` is an empty set and `include_trashed == true`.
        for i in 0..32 {
            ops.push(WireOp::Create {
                type_name: "Note".into(),
                external_id: Some(format!("p{i}")),
                fields: vec![("score".into(), CanonicalValue::Int(i))],
            });
            ops.push(WireOp::Link {
                source: EntityTarget::ExternalId(format!("p{i}")),
                rel_kind: "CITES".into(),
                target: EntityTarget::ExternalId("hub".into()),
                weight: None,
                info: None,
            });
        }
        engine.execute_batch(&ops).unwrap();

        let seed_key = engine.get_row("seed").unwrap().unwrap().key;
        let hub_key = engine.get_row("hub").unwrap().unwrap().key;
        engine
            .run_maintenance_write(|txn, _schema, dbs| {
                let empty = rustc_hash::FxHashSet::default();
                let tight = GraphBuildOpts { max_heap_bytes: 64, cancel: None, include_trashed: true };

                // 1. `scratch_nbrs` bypass check: seed has 1 neighbor (`hub`), hub has 33 incoming peers,
                // candidates = empty set, include_trashed = true -> must fail closed with ResourceLimit.
                let j_err = jaccard_similar_tracked(
                    txn,
                    dbs,
                    SimilarityCandidates::Set(&empty),
                    &[ids.cites],
                    EdgeDir::Out,
                    seed_key,
                    10,
                    &tight,
                    &mut |_, _| {},
                    &mut |_| {},
                )
                .unwrap_err();
                assert_eq!(j_err.code, ErrorCode::ResourceLimit);

                let a_err = adamic_adar_similar_tracked(
                    txn,
                    dbs,
                    SimilarityCandidates::Set(&empty),
                    &[ids.cites],
                    EdgeDir::Out,
                    seed_key,
                    10,
                    &tight,
                    &mut |_, _| {},
                    &mut |_| {},
                )
                .unwrap_err();
                assert_eq!(a_err.code, ErrorCode::ResourceLimit);

                // 2. `seed_nbrs` pre-check bypass: `hub` itself has 33 incoming edges, include_trashed = true.
                let j_seed_err = jaccard_similar_tracked(
                    txn,
                    dbs,
                    SimilarityCandidates::Set(&empty),
                    &[ids.cites],
                    EdgeDir::In,
                    hub_key,
                    10,
                    &tight,
                    &mut |_, _| {},
                    &mut |_| {},
                )
                .unwrap_err();
                assert_eq!(j_seed_err.code, ErrorCode::ResourceLimit);

                let a_seed_err = adamic_adar_similar_tracked(
                    txn,
                    dbs,
                    SimilarityCandidates::Set(&empty),
                    &[ids.cites],
                    EdgeDir::In,
                    hub_key,
                    10,
                    &tight,
                    &mut |_, _| {},
                    &mut |_| {},
                )
                .unwrap_err();
                assert_eq!(a_seed_err.code, ErrorCode::ResourceLimit);

                // 3. `top_k = 0` always returns empty immediately without erroring.
                let j_zero = jaccard_similar_tracked(
                    txn,
                    dbs,
                    SimilarityCandidates::Any,
                    &[ids.cites],
                    EdgeDir::Out,
                    seed_key,
                    0,
                    &tight,
                    &mut |_, _| {},
                    &mut |_| {},
                )
                .unwrap();
                assert!(j_zero.is_empty());
                let a_zero = adamic_adar_similar_tracked(
                    txn,
                    dbs,
                    SimilarityCandidates::Any,
                    &[ids.cites],
                    EdgeDir::Out,
                    seed_key,
                    0,
                    &tight,
                    &mut |_, _| {},
                    &mut |_| {},
                )
                .unwrap();
                assert!(a_zero.is_empty());
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn keyset_plan_cache_distinguishes_indexable_and_unindexable_after_cursors() {
        let (engine, _reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
        let ops: Vec<WireOp> = (0..20)
            .map(|i| WireOp::Create {
                type_name: "Note".into(),
                external_id: Some(format!("n{i}")),
                fields: vec![("score".into(), CanonicalValue::Int(i))],
            })
            .collect();
        let res = engine.execute_batch(&ops).unwrap();
        let k5 = engine.get_row(&res.created_ids[5]).unwrap().unwrap().key;
        let mk_plan = |after_val: CanonicalValue| {
            LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::OrderSlice {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type {
                        type_id: ids.note_type,
                        include_trashed: false,
                    })),
                    order: OrderSpec::Field { field: ids.score, dir: OrderDir::Asc, locale: None },
                    after: Some(Cursor::Field { value: after_val, key: k5 }),
                    limit: Some(5),
                }),
                terminal: TerminalSpec::Ids,
            })
        };

        // 1. Both `Null` AND `Int(5)` cursors now push down directly to `ValueIndex` (`ValueKeysetOrder`)
        //    and share a unified `OrderPlan::ValueIndex` entry in `PlanCache`!
        let qe1 = QueryEngine::default();
        let null_out = qe1.execute(&engine, &mk_plan(CanonicalValue::Null), ExecBudgets::default()).unwrap();
        assert!(null_out.explain.order_pushdown.is_some(), "Null cursor must push down to TAG_MAIN PART_NULL");
        assert!(null_out.explain.pushed_filters.iter().any(|s| s.starts_with("ValueKeysetOrder(")));
        let int_out = qe1.execute(&engine, &mk_plan(CanonicalValue::Int(5)), ExecBudgets::default()).unwrap();
        assert!(int_out.explain.order_pushdown.is_some());
        assert!(int_out.explain.plan_cache_hit, "unified OrderPlan::ValueIndex must hit warm PlanCache");
        assert!(int_out.explain.pushed_filters.iter().any(|s| s.starts_with("ValueKeysetOrder(")));

        // 2. Reverse call sequence (`Int(5)` first, then `Null`) also pushes down and matches `ForceUnoptimizedScan`!
        let qe2 = QueryEngine::default();
        let int_first = qe2.execute(&engine, &mk_plan(CanonicalValue::Int(5)), ExecBudgets::default()).unwrap();
        assert!(int_first.explain.order_pushdown.is_some());
        let null_second = qe2.execute(&engine, &mk_plan(CanonicalValue::Null), ExecBudgets::default()).unwrap();
        assert!(null_second.explain.order_pushdown.is_some());
        assert!(null_second.explain.plan_cache_hit);
        let null_raw = qe2
            .execute_with_mode(
                &engine,
                &mk_plan(CanonicalValue::Null),
                ExecBudgets::default(),
                ExecMode::ForceUnoptimizedScan,
            )
            .unwrap();
        assert_eq!(null_second.result, null_raw.result);
    }

    #[test]
    fn similarity_exec_set_candidate_and_hits_heap_budget() {
        let (engine, _reg, ids) = open_sim(BuildPolicy::EagerInSchemaChange);
        let mut ops = Vec::new();
        // 1 seed (`s0`), 1 hub (`h0`), and 20 candidates (`c0..c19`) all linking to `h0`.
        ops.push(WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("s0".into()),
            fields: vec![("score".into(), CanonicalValue::Int(1))],
        });
        ops.push(WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("h0".into()),
            fields: vec![("score".into(), CanonicalValue::Int(1))],
        });
        ops.push(WireOp::Link {
            source: EntityTarget::ExternalId("s0".into()),
            rel_kind: "CITES".into(),
            target: EntityTarget::ExternalId("h0".into()),
            weight: None,
            info: None,
        });
        for i in 0..20 {
            ops.push(WireOp::Create {
                type_name: "Note".into(),
                external_id: Some(format!("c{i}")),
                fields: vec![("score".into(), CanonicalValue::Int(1))],
            });
            ops.push(WireOp::Link {
                source: EntityTarget::ExternalId(format!("c{i}")),
                rel_kind: "CITES".into(),
                target: EntityTarget::ExternalId("h0".into()),
                weight: None,
                info: None,
            });
        }
        engine.execute_batch(&ops).unwrap();
        let seed_key = engine.get_row("s0").unwrap().unwrap().key;
        let qe = QueryEngine::default();

        // Filter above Source takes the Set-candidate branch (`exec.rs:1296-1300`).
        // 22 Note rows: `collect_all_pairs` charges 22 * 16 = 352 B; `cand: FxHashSet` charges 22 * 16 = 352 B
        // (total 704 B before similarity!). Using `top_k: 1` keeps `hits` charge tiny (~128 B) so the
        // `704 + 992 - 1` boundary isolates `cand` charge (`1299`/`1307`) and `sim_opts` re-snapshot (`1310-1315`).
        let filtered_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(SourceSpec::Type {
                    type_id: ids.note_type,
                    include_trashed: true,
                })),
                expr: FilterExpr::Eq(ids.score, CanonicalValue::Int(1)),
            }),
            spec: GraphAnalyzeSpec::Jaccard { rel_kinds: vec![ids.cites], dir: EdgeDir::Out, seed: seed_key, top_k: 1 },
        });
        // Direct Type source with ForceUnoptimizedScan takes `exec.rs:1303-1307`.
        let type_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: ids.note_type, include_trashed: true })),
            spec: GraphAnalyzeSpec::Jaccard { rel_kinds: vec![ids.cites], dir: EdgeDir::Out, seed: seed_key, top_k: 1 },
        });

        // Similarity itself needs: seed_nbrs(1*16) + scratch_nbrs(21*16=336) + shared_counts(20*32=640) = 992 B.
        // At budget = 704 + 992 - 1 = 1695 B:
        // - If `cand` charge (+352 B) is deleted: remaining_heap = 1343 >= 992, and 352 + hits(~128) <= 1695 -> would PASS!
        // - If `sim_opts` re-snapshot is deleted: sim sees 1695 >= 992, and 704 + hits(~128) <= 1695 -> would PASS!
        // - With both intact: remaining_heap = 991 < 992 -> MUST fail with ResourceLimit!
        let exact_filtered_budget = 704 + 992;
        let resnap_fail = ExecBudgets { max_heap_bytes: exact_filtered_budget - 1, ..ExecBudgets::default() };
        assert_eq!(
            qe.execute(&engine, &filtered_plan, resnap_fail).unwrap_err().code,
            ErrorCode::ResourceLimit,
            "re-snapshotted remaining_heap (991 B) must reject 992 B similarity on filtered Set branch"
        );
        assert_eq!(
            qe.execute_with_mode(&engine, &type_plan, resnap_fail, ExecMode::ForceUnoptimizedScan).unwrap_err().code,
            ErrorCode::ResourceLimit,
            "re-snapshotted remaining_heap (991 B) must reject 992 B similarity on ForceUnoptimizedScan branch"
        );

        let ok = qe
            .execute(
                &engine,
                &filtered_plan,
                ExecBudgets { max_heap_bytes: exact_filtered_budget, ..ExecBudgets::default() },
            )
            .unwrap();
        assert_eq!(ok.explain.rows_returned, 1);
        let ok_unopt = qe
            .execute_with_mode(
                &engine,
                &type_plan,
                ExecBudgets { max_heap_bytes: exact_filtered_budget, ..ExecBudgets::default() },
                ExecMode::ForceUnoptimizedScan,
            )
            .unwrap();
        assert_eq!(ok_unopt.explain.rows_returned, 1);

        // Also pin `hits` charge specifically (`exec.rs:1369`) via a tiny similarity graph whose `hits_bytes`
        // exceeds similarity's own `approx_bytes` (100 candidates all sharing 1 hub -> top_k=100; with
        // `size_of::<HitOutput>() >= 64`, `hits_bytes >= 6400 > approx_bytes`!).
        let mut big_ops = Vec::new();
        for i in 20..80 {
            big_ops.push(WireOp::Create {
                type_name: "Note".into(),
                external_id: Some(format!("c{i}")),
                fields: vec![("score".into(), CanonicalValue::Int(1))],
            });
            big_ops.push(WireOp::Link {
                source: EntityTarget::ExternalId(format!("c{i}")),
                rel_kind: "CITES".into(),
                target: EntityTarget::ExternalId("h0".into()),
                weight: None,
                info: None,
            });
        }
        engine.execute_batch(&big_ops).unwrap();
        let hits_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
            input: Box::new(LogicalNode::Source(SourceSpec::AllEntities { include_trashed: true })),
            spec: GraphAnalyzeSpec::Jaccard {
                rel_kinds: vec![ids.cites],
                dir: EdgeDir::Out,
                seed: seed_key,
                top_k: 80,
            },
        });
        // `AllEntities` + `include_trashed: true` with 80 candidates:
        // similarity approx_bytes = meta_cache(80*32=2560) + seed(16) + scratch(81*16=1296) + shared(80*32=2560) = 6432 B
        // hits_bytes = 80 * size_of::<HitOutput>() (HitOutput >= 120 B => >= 9600 B > 6432 B!)
        let big_hits_bytes = 80 * std::mem::size_of::<elmdb_query::HitOutput>();
        assert!(big_hits_bytes > 6432, "expected HitOutput charge ({big_hits_bytes}) > similarity approx_bytes (6432)");
        assert_eq!(
            qe.execute(
                &engine,
                &hits_plan,
                ExecBudgets { max_heap_bytes: big_hits_bytes - 1, ..ExecBudgets::default() }
            )
            .unwrap_err()
            .code,
            ErrorCode::ResourceLimit,
            "ctx.charge_heap for similarity hits must reject budget = hits_bytes - 1"
        );
        let hits_ok = qe
            .execute(&engine, &hits_plan, ExecBudgets { max_heap_bytes: big_hits_bytes, ..ExecBudgets::default() })
            .unwrap();
        assert_eq!(hits_ok.explain.rows_returned, 80);
    }
}
