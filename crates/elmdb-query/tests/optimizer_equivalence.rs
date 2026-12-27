//! Phase 1.1: Randomized Optimizer Equivalence Oracle (`Optimized` vs `ForceUnoptimizedScan`).
//!
//! Generates deterministic seeded schemas, adversarial datasets (Null, missing optional fields,
//! Int/Float numeric ties including `> 2^53`, `> 448 B` `TAG_LONG` strings, Unicode ICU strings,
//! soft-trashed rows, edges/cycles, and `Building`/`Failed` index states), and complex nested
//! queries across all `FilterExpr`, `OrderSlice` (with keyset `Cursor`), and `TerminalSpec`
//! variants, asserting bit-for-bit result equivalence on both cold and warm `PlanCache`.

use std::collections::BTreeMap;
use std::sync::Arc;

use elmdb_engine::{
    Cardinality, CompiledSchema, Engine, EntityKey, FieldMask, RawEndpoint, RawField, RawFieldKind, RawIndex,
    RawIndexKind, RawRelation, RawSchema, RawType, TypeId, lookup_ext_id_in_txn,
};
use elmdb_projections::{BuildPolicy, BuildState, ProjectionRegistry, state::write_build_state};
use elmdb_query::{
    Cursor, EdgeDir, ExecBudgets, ExecMode, FilterExpr, FuseMethod, GraphAnalyzeSpec, LogicalNode, LogicalPlan,
    OrderDir, OrderSpec, QueryEngine, QueryResult, ScoreSpec, SourceSpec, TerminalSpec, TraverseSpec,
};
use elmdb_sim::{SimClock, SimKvConfig, SimKvStore, SimRng};
use elmdb_storage::{KvStore, KvWrite};
use elmdb_wire::{CanonicalValue, EntityTarget, ErrorCode, WireOp};

fn build_oracle_schema(rng: &mut SimRng) -> RawSchema {
    let mut fields = BTreeMap::new();
    fields.insert("cat".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    fields.insert("status".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    fields.insert("num".into(), RawField { kind: RawFieldKind::Any, optional: true, nullable: true });
    fields.insert("score".into(), RawField { kind: RawFieldKind::Int64, optional: true, nullable: true });
    fields.insert("title".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    fields.insert("uniq".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });

    let mut indexes = BTreeMap::new();
    if rng.gen_bool(4, 5) {
        let cov = rng.gen_bool(1, 2);
        indexes.insert(
            "idx_cat".into(),
            RawIndex {
                kind: RawIndexKind::Value {
                    fields: vec!["cat".into()],
                    unique: false,
                    store_ext_id: true,
                    include: if cov { vec!["status".into(), "title".into()] } else { vec![] },
                    preview_field: if cov && rng.gen_bool(1, 2) { Some(("title".into(), 64)) } else { None },
                },
            },
        );
    }
    if rng.gen_bool(4, 5) {
        indexes.insert(
            "idx_num".into(),
            RawIndex {
                kind: RawIndexKind::Value {
                    fields: vec!["num".into()],
                    unique: false,
                    store_ext_id: true,
                    include: vec![],
                    preview_field: None,
                },
            },
        );
    }
    if rng.gen_bool(4, 5) {
        indexes.insert(
            "idx_score".into(),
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
    }
    if rng.gen_bool(4, 5) {
        indexes.insert(
            "idx_title".into(),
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
    }
    if rng.gen_bool(4, 5) {
        indexes.insert(
            "idx_uniq".into(),
            RawIndex {
                kind: RawIndexKind::Value {
                    fields: vec!["uniq".into()],
                    unique: true,
                    store_ext_id: true,
                    include: vec![],
                    preview_field: None,
                },
            },
        );
    }
    if rng.gen_bool(4, 5) {
        let cov = rng.gen_bool(1, 2);
        indexes.insert(
            "idx_cat_status_score".into(),
            RawIndex {
                kind: RawIndexKind::Value {
                    fields: vec!["cat".into(), "status".into(), "score".into()],
                    unique: false,
                    store_ext_id: true,
                    include: if cov { vec!["title".into()] } else { vec![] },
                    preview_field: if cov { Some(("title".into(), 48)) } else { None },
                },
            },
        );
    }
    if rng.gen_bool(3, 4) {
        let locale = if rng.gen_bool(1, 2) { "en" } else { "de" };
        indexes.insert(
            "ord_title".into(),
            RawIndex { kind: RawIndexKind::Order { field: "title".into(), locale: locale.into(), store_ext_id: true } },
        );
    }
    if rng.gen_bool(3, 4) {
        indexes.insert("trig_title".into(), RawIndex { kind: RawIndexKind::Trigram { fields: vec!["title".into()] } });
    }
    if rng.gen_bool(1, 2) {
        indexes.insert("fts_title".into(), RawIndex { kind: RawIndexKind::Text { fields: vec![("title".into(), 2)] } });
    }

    let mut types = BTreeMap::new();
    types.insert("Item".into(), RawType { fields, indexes, ..Default::default() });

    let mut relations = BTreeMap::new();
    relations.insert(
        "links".into(),
        RawRelation {
            cardinality: Cardinality::ManyToMany,
            acyclic: false,
            weighted: false,
            endpoints: vec![RawEndpoint { source: "Item".into(), target: "Item".into() }],
            declared_by: None,
        },
    );

    RawSchema { types, relations }
}

const CATS: &[&str] = &["alpha", "beta", "gamma", "delta"];
const STATUSES: &[&str] = &["open", "closed", "pending"];
const TITLES: &[&str] = &[
    "rust lmdb engine",
    "Rust LMDB storage",
    "Äpfel und Birnen",
    "apfel strudel",
    "café graph search",
    "prefix_match_01",
    "prefix_match_02",
    "zebra_tail",
    "",
];

fn long_string(tag: usize) -> String {
    format!("long_prefix_{tag:02}_{}", "z".repeat(480))
}

fn gen_num_val(rng: &mut SimRng) -> CanonicalValue {
    match rng.gen_range(12) {
        0 => CanonicalValue::Int(0),
        1 => CanonicalValue::Float(-0.0),
        2 => CanonicalValue::Int(1),
        3 => CanonicalValue::Float(1.0),
        4 => CanonicalValue::Int(42),
        5 => CanonicalValue::Float(42.0),
        6 => CanonicalValue::Float(42.5),
        7 => CanonicalValue::Int(9_007_199_254_740_993), // 2^53 + 1
        8 => CanonicalValue::Int(9_007_199_254_740_992), // 2^53
        9 => CanonicalValue::Int(-9_007_199_254_740_993),
        10 => CanonicalValue::String("str_in_any".into()),
        _ => CanonicalValue::Null,
    }
}

fn gen_title_val(rng: &mut SimRng) -> CanonicalValue {
    match rng.gen_range(12) {
        0..=8 => CanonicalValue::String(TITLES[rng.gen_range(TITLES.len())].into()),
        9 => CanonicalValue::String(long_string(rng.gen_range(3))),
        10 => CanonicalValue::Null,
        _ => CanonicalValue::String(format!("note_{}", rng.gen_range(15))),
    }
}

fn populate_dataset(engine: &Engine<SimKvStore, SimClock>, rng: &mut SimRng) -> Vec<(String, EntityKey)> {
    let n = 25 + rng.gen_range(40);
    let mut ops = Vec::with_capacity(n);
    let mut ext_ids = Vec::with_capacity(n);

    for i in 0..n {
        let eid = format!("item-{i:03}");
        ext_ids.push(eid.clone());
        let mut fields = Vec::new();
        if rng.gen_bool(4, 5) {
            if rng.gen_bool(1, 8) {
                fields.push(("cat".into(), CanonicalValue::Null));
            } else if rng.gen_bool(1, 10) {
                fields.push(("cat".into(), CanonicalValue::String(long_string(i % 2))));
            } else {
                fields.push(("cat".into(), CanonicalValue::String(CATS[rng.gen_range(CATS.len())].into())));
            }
        }
        if rng.gen_bool(4, 5) {
            if rng.gen_bool(1, 8) {
                fields.push(("status".into(), CanonicalValue::Null));
            } else {
                fields.push(("status".into(), CanonicalValue::String(STATUSES[rng.gen_range(STATUSES.len())].into())));
            }
        }
        if rng.gen_bool(4, 5) {
            fields.push(("num".into(), gen_num_val(rng)));
        }
        if rng.gen_bool(4, 5) {
            let v = match rng.gen_range(8) {
                0 => CanonicalValue::Null,
                1 => CanonicalValue::Int(-100),
                2 => CanonicalValue::Int(0),
                3 => CanonicalValue::Int(10),
                4 => CanonicalValue::Int(20),
                5 => CanonicalValue::Int(50),
                6 => CanonicalValue::Int(9_007_199_254_740_993),
                _ => CanonicalValue::Int(rng.gen_range(100) as i64 - 20),
            };
            fields.push(("score".into(), v));
        }
        if rng.gen_bool(4, 5) {
            fields.push(("title".into(), gen_title_val(rng)));
        }
        if rng.gen_bool(3, 5) {
            fields.push(("uniq".into(), CanonicalValue::String(format!("u-{i:03}"))));
        }
        ops.push(WireOp::Create { type_name: "Item".into(), external_id: Some(eid), fields });
    }

    let _outcome = engine.execute_batch(&ops).expect("create dataset");
    let mut entities = Vec::with_capacity(n);
    {
        let (ro, _) = engine.begin_read_pinned().expect("read pinned");
        let dbs = engine.dbs();
        for eid in ext_ids {
            let ek = lookup_ext_id_in_txn(&ro, &dbs, &eid).expect("lookup").expect("created entity");
            entities.push((eid, ek));
        }
    }

    // Add edges (including cycles & self-loops) and soft-trash ~15% of entities.
    let mut post_ops = Vec::new();
    let edge_count = 10 + rng.gen_range(25);
    for _ in 0..edge_count {
        let s = &entities[rng.gen_range(entities.len())].0;
        let t = &entities[rng.gen_range(entities.len())].0;
        post_ops.push(WireOp::Link {
            source: EntityTarget::ExternalId(s.clone()),
            rel_kind: "links".into(),
            target: EntityTarget::ExternalId(t.clone()),
            weight: None,
            info: None,
        });
    }
    for (eid, _) in &entities {
        if rng.gen_bool(1, 7) {
            post_ops.push(WireOp::Trash { target: EntityTarget::ExternalId(eid.clone()) });
        }
    }
    if !post_ops.is_empty() {
        engine.execute_batch(&post_ops).expect("links + trash");
    }

    // Occasionally flip one random index to Building or Failed to exercise fallback equivalence!
    if rng.gen_bool(1, 4) {
        let schema = engine.schema();
        if !schema.indexes.is_empty() {
            let idx = &schema.indexes[rng.gen_range(schema.indexes.len())];
            let bad_state = if rng.gen_bool(1, 2) {
                BuildState::Building { built_up_to: EntityKey(0), high_water: EntityKey(100) }
            } else {
                BuildState::Failed { code: ErrorCode::Corrupted, message: "simulated".into() }
            };
            let mut wtx = engine.store().begin_write().expect("state write");
            write_build_state(&mut wtx, &engine.dbs(), idx.id, &bad_state).expect("write bad state");
            wtx.commit().expect("commit bad state");
        }
    }

    entities
}

fn gen_atomic_filter(rng: &mut SimRng, schema: &CompiledSchema, entities: &[(String, EntityKey)]) -> FilterExpr {
    let td = schema.type_by_name("Item").unwrap();
    let f_cat = td.field_by_name("cat").unwrap().id;
    let f_status = td.field_by_name("status").unwrap().id;
    let f_num = td.field_by_name("num").unwrap().id;
    let f_score = td.field_by_name("score").unwrap().id;
    let f_title = td.field_by_name("title").unwrap().id;
    let f_uniq = td.field_by_name("uniq").unwrap().id;
    let r_links = schema.relation_by_name("links").unwrap().id;

    match rng.gen_range(17) {
        0 => {
            let v = match rng.gen_range(5) {
                0 => CanonicalValue::String(CATS[rng.gen_range(CATS.len())].into()),
                1 => CanonicalValue::String(long_string(0)),
                2 => CanonicalValue::Null,
                3 => CanonicalValue::String("nonexistent".into()),
                _ => CanonicalValue::String(CATS[0].into()),
            };
            FilterExpr::Eq(f_cat, v)
        }
        1 => FilterExpr::Eq(f_status, CanonicalValue::String(STATUSES[rng.gen_range(STATUSES.len())].into())),
        2 => FilterExpr::Eq(f_num, gen_num_val(rng)),
        3 => {
            let s = match rng.gen_range(4) {
                0 => CanonicalValue::Int(10),
                1 => CanonicalValue::Float(10.0),
                2 => CanonicalValue::Int(9_007_199_254_740_993),
                _ => CanonicalValue::Null,
            };
            FilterExpr::Eq(f_score, s)
        }
        4 => FilterExpr::Ne(f_cat, CanonicalValue::String(CATS[rng.gen_range(CATS.len())].into())),
        5 => {
            let count = rng.gen_range(4);
            let mut vals = Vec::with_capacity(count);
            for _ in 0..count {
                if rng.gen_bool(1, 5) {
                    vals.push(CanonicalValue::String(long_string(0)));
                } else if rng.gen_bool(1, 6) {
                    vals.push(CanonicalValue::Null);
                } else {
                    vals.push(CanonicalValue::String(CATS[rng.gen_range(CATS.len())].into()));
                }
            }
            FilterExpr::In(f_cat, vals)
        }
        6 => {
            let lo = if rng.gen_bool(3, 4) {
                Some((CanonicalValue::Int(rng.gen_range(40) as i64 - 10), rng.gen_bool(1, 2)))
            } else {
                None
            };
            let hi = if rng.gen_bool(3, 4) {
                Some((CanonicalValue::Int(20 + rng.gen_range(60) as i64), rng.gen_bool(1, 2)))
            } else {
                None
            };
            FilterExpr::Range { field: f_score, low: lo, high: hi }
        }
        7 => {
            // Numeric range on `Any` field (`num`) including Int/Float boundary ties and occasional cross-type bounds
            let lo = if rng.gen_bool(2, 3) { Some((gen_num_val(rng), rng.gen_bool(1, 2))) } else { None };
            let hi = if rng.gen_bool(2, 3) { Some((gen_num_val(rng), rng.gen_bool(1, 2))) } else { None };
            FilterExpr::Range { field: f_num, low: lo, high: hi }
        }
        8 => {
            let prefix = match rng.gen_range(4) {
                0 => "prefix_",
                1 => "long_prefix_0",
                2 => "rust",
                _ => "",
            };
            FilterExpr::StartsWith(f_title, prefix.into())
        }
        9 => {
            let needle = match rng.gen_range(5) {
                0 => "lmdb",
                1 => "prefix_match",
                2 => "zzzz",
                3 => "apf",
                _ => "ab", // < 3 chars (trigram fallback)
            };
            FilterExpr::Contains(f_title, needle.into())
        }
        10 => {
            let pat = match rng.gen_range(4) {
                0 => "lmdb.*(engine|storage)",
                1 => "^prefix_match_[0-9]+$",
                2 => "(?i)rust",
                _ => "note_[0-9]",
            };
            FilterExpr::Regex(f_title, pat.into())
        }
        11 => FilterExpr::IsNull(if rng.gen_bool(1, 2) { f_cat } else { f_num }),
        12 => FilterExpr::IsPresent(if rng.gen_bool(1, 2) { f_score } else { f_uniq }),
        13 => {
            let dir = match rng.gen_range(3) {
                0 => EdgeDir::Out,
                1 => EdgeDir::In,
                _ => EdgeDir::Both,
            };
            let target = if rng.gen_bool(2, 3) { Some(entities[rng.gen_range(entities.len())].1) } else { None };
            FilterExpr::HasLink { rel_kinds: vec![r_links], dir, target }
        }
        14 => FilterExpr::Eq(f_uniq, CanonicalValue::String(format!("u-{:03}", rng.gen_range(entities.len() + 5)))),
        15 => FilterExpr::OfTypes(if rng.gen_bool(2, 3) { vec![td.id] } else { vec![TypeId(td.id.0 + 1)] }),
        _ => FilterExpr::Eq(f_title, gen_title_val(rng)),
    }
}

fn gen_filter(rng: &mut SimRng, schema: &CompiledSchema, entities: &[(String, EntityKey)], depth: usize) -> FilterExpr {
    if depth == 0 || rng.gen_bool(1, 2) {
        return gen_atomic_filter(rng, schema, entities);
    }
    match rng.gen_range(3) {
        0 => {
            let k = 2 + rng.gen_range(2);
            FilterExpr::And((0..k).map(|_| gen_filter(rng, schema, entities, depth - 1)).collect())
        }
        1 => {
            let k = 2 + rng.gen_range(2);
            FilterExpr::Or((0..k).map(|_| gen_filter(rng, schema, entities, depth - 1)).collect())
        }
        _ => FilterExpr::Not(Box::new(gen_filter(rng, schema, entities, depth - 1))),
    }
}

fn assert_results_equivalent(seed: u64, q_idx: usize, plan: &LogicalPlan, opt: &QueryResult, unopt: &QueryResult) {
    match (opt, unopt) {
        (QueryResult::Sum(a), QueryResult::Sum(b)) => {
            assert!(
                (a - b).abs() <= 1e-9 || (a.is_nan() && b.is_nan()),
                "seed={seed} q={q_idx} Sum mismatch: opt={a} unopt={b}\nplan={plan:#?}"
            );
        }
        _ => {
            assert_eq!(opt, unopt, "seed={seed} q={q_idx} optimizer/unoptimized mismatch!\nplan={plan:#?}");
        }
    }
}

#[test]
fn randomized_optimizer_equivalence_oracle() {
    let seeds: u64 = std::env::var("ELMDB_ORACLE_SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(500);
    let mut total_queries = 0usize;

    for seed in 0..seeds {
        let mut rng = SimRng::seeded(0xE1ED_0000_0000_0001u64.wrapping_add(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15)));
        let raw_schema = build_oracle_schema(&mut rng);
        let store = SimKvStore::new(SimKvConfig::default());
        let clock = SimClock::default();
        let registry = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
        let engine = Engine::open_with_options(store, clock, registry as _, false).expect("open oracle engine");
        engine.set_schema(&raw_schema).expect("set schema");
        let entities = populate_dataset(&engine, &mut rng);

        let schema = engine.schema();
        let td = schema.type_by_name("Item").unwrap();
        let tid = td.id;
        let f_cat = td.field_by_name("cat").unwrap().id;
        let f_score = td.field_by_name("score").unwrap().id;
        let f_num = td.field_by_name("num").unwrap().id;
        let f_title = td.field_by_name("title").unwrap().id;
        let r_links = schema.relation_by_name("links").unwrap().id;

        let qe = QueryEngine::new(32);

        for q_idx in 0..8 {
            let include_trashed = rng.gen_bool(1, 5);
            let mut node = LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed });

            if rng.gen_bool(4, 5) {
                let expr = gen_filter(&mut rng, &schema, &entities, 2);
                node = LogicalNode::Filter { input: Box::new(node), expr };
            }

            let mut order_for_cursor: Option<(OrderSpec, LogicalNode)> = None;
            if rng.gen_bool(3, 5) {
                let dir = if rng.gen_bool(1, 2) { OrderDir::Asc } else { OrderDir::Desc };
                let order = match rng.gen_range(7) {
                    0 => OrderSpec::EntityKey(dir),
                    1 => OrderSpec::Field { field: f_score, dir, locale: None },
                    2 => OrderSpec::Field { field: f_cat, dir, locale: None },
                    3 => OrderSpec::Field { field: f_num, dir, locale: None },
                    4 => OrderSpec::ExternalId(dir),
                    5 => OrderSpec::Input,
                    _ => {
                        let loc = match rng.gen_range(3) {
                            0 => None,
                            1 => Some("en".to_owned()),
                            _ => Some("de".to_owned()),
                        };
                        OrderSpec::Field { field: f_title, dir, locale: loc }
                    }
                };
                let limit = if rng.gen_bool(2, 3) { Some(1 + rng.gen_range(12) as u64) } else { None };
                order_for_cursor = Some((order.clone(), node.clone()));
                node = LogicalNode::OrderSlice { input: Box::new(node), order, after: None, limit };
            }

            let terminal = match rng.gen_range(9) {
                0 => TerminalSpec::Ids,
                1 => TerminalSpec::Rows { fields: None, preview_fields: Default::default() },
                2 => {
                    let mut mask = FieldMask::empty();
                    mask.insert(f_cat);
                    mask.insert(f_score);
                    TerminalSpec::Rows { fields: Some(mask), preview_fields: Default::default() }
                }
                3 => TerminalSpec::Count,
                4 => TerminalSpec::Exists,
                5 => TerminalSpec::Sum(if rng.gen_bool(1, 2) { f_score } else { f_num }),
                6 => TerminalSpec::MinMax(if rng.gen_bool(1, 2) { f_score } else { f_title }),
                7 => TerminalSpec::GroupBy {
                    field: if rng.gen_bool(1, 2) { f_cat } else { f_num },
                    counts_only: rng.gen_bool(1, 2),
                },
                _ => TerminalSpec::Degrees {
                    rel_kinds: vec![r_links],
                    dir: match rng.gen_range(3) {
                        0 => EdgeDir::Out,
                        1 => EdgeDir::In,
                        _ => EdgeDir::Both,
                    },
                },
            };

            let plan = LogicalPlan::new(LogicalNode::Terminal { input: Box::new(node), terminal });

            // Compare cold optimized, warm cached optimized, and ForceUnoptimizedScan.
            let opt_cold =
                qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::Optimized).expect("opt cold");
            let opt_warm =
                qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::Optimized).expect("opt warm");
            let unopt = qe
                .execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
                .expect("unopt");

            assert_eq!(unopt.explain.access_path, "ForceUnoptimizedScan");
            assert!(!opt_cold.explain.access_path.is_empty());
            assert_results_equivalent(seed, q_idx, &plan, &opt_cold.result, &unopt.result);
            assert_results_equivalent(seed, q_idx, &plan, &opt_warm.result, &unopt.result);
            total_queries += 1;

            // Also verify keyset cursor pagination equivalence when an OrderSlice was generated!
            if let Some((order_spec, base_input)) = order_for_cursor {
                let page1_plan = LogicalPlan::new(LogicalNode::Terminal {
                    input: Box::new(LogicalNode::OrderSlice {
                        input: Box::new(base_input.clone()),
                        order: order_spec.clone(),
                        after: None,
                        limit: Some(5),
                    }),
                    terminal: TerminalSpec::Rows { fields: None, preview_fields: Default::default() },
                });
                let p1 = qe
                    .execute_with_mode(&engine, &page1_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
                    .expect("page1");
                if let QueryResult::Rows(rows) = p1.result
                    && let Some(last) = rows.last()
                {
                    let cursor = match &order_spec {
                        OrderSpec::Input => Cursor::Offset(rows.len() as u64),
                        OrderSpec::EntityKey(_) => Cursor::EntityKey(last.key),
                        OrderSpec::ExternalId(_) => {
                            Cursor::Field { value: CanonicalValue::String(last.id.clone()), key: last.key }
                        }
                        OrderSpec::Field { field, .. } => Cursor::Field {
                            value: last.fields.get(field).cloned().unwrap_or(CanonicalValue::Null),
                            key: last.key,
                        },
                        OrderSpec::Score(_) => continue,
                    };
                    let page2_plan = LogicalPlan::new(LogicalNode::Terminal {
                        input: Box::new(LogicalNode::OrderSlice {
                            input: Box::new(base_input),
                            order: order_spec,
                            after: Some(cursor),
                            limit: Some(5),
                        }),
                        terminal: TerminalSpec::Ids,
                    });
                    let opt2 = qe
                        .execute_with_mode(&engine, &page2_plan, ExecBudgets::default(), ExecMode::Optimized)
                        .expect("page2 opt");
                    let unopt2 = qe
                        .execute_with_mode(&engine, &page2_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
                        .expect("page2 unopt");
                    assert_results_equivalent(seed, q_idx, &page2_plan, &opt2.result, &unopt2.result);
                    total_queries += 1;
                }
            }
        }
    }

    assert!(total_queries >= (seeds as usize) * 8);
}

#[test]
fn exec_mode_controls_explain_and_score_limit_pushdown() {
    let mut fields = BTreeMap::new();
    fields.insert("ts".into(), RawField { kind: RawFieldKind::Int64, optional: false, nullable: false });
    let mut indexes = BTreeMap::new();
    indexes.insert(
        "idx_ts".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["ts".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    let mut types = BTreeMap::new();
    types.insert("Doc".into(), RawType { fields, indexes, ..Default::default() });
    let raw = RawSchema { types, relations: BTreeMap::new() };

    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::default();
    let registry = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let engine = Engine::open_with_options(store, clock, registry as _, false).expect("open");
    engine.set_schema(&raw).expect("set schema");

    let mut ops = Vec::new();
    for i in 0..300i64 {
        ops.push(WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some(format!("doc-{i:04}")),
            fields: vec![("ts".into(), CanonicalValue::Int(1_700_000_000_000 - i * 1_000))],
        });
    }
    engine.execute_batch(&ops).expect("seed");

    let schema = engine.schema();
    let tdef = schema.type_by_name("Doc").unwrap();
    let f_ts = tdef.field_by_name("ts").unwrap().id;
    let qe = QueryEngine::default();

    let plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Score {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tdef.id, include_trashed: false })),
                spec: ScoreSpec::Fuse {
                    inputs: vec![(
                        ScoreSpec::RecencyDecay { field: f_ts, now_ms: 1_700_000_000_000, half_life_ms: 86_400_000.0 },
                        1.0,
                    )],
                    method: FuseMethod::Rrf { k: 60.0 },
                },
            }),
            order: OrderSpec::Score(OrderDir::Desc),
            after: None,
            limit: Some(2),
        }),
        terminal: TerminalSpec::Ids,
    });

    let opt = qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::Optimized).expect("opt");
    let unopt =
        qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).expect("unopt");

    assert_eq!(opt.result, unopt.result);
    assert_eq!(opt.explain.access_path, "PrimaryScan");
    assert_eq!(unopt.explain.access_path, "ForceUnoptimizedScan");
    // Optimized pushes `limit = 2` into `ScoreSpec::Fuse`, pulling fewer stream batches than ForceUnoptimizedScan
    // (300 items > BATCH_SIZE=256 requires an extra batch in ForceUnoptimizedScan).
    assert!(
        opt.explain.batches_pulled < unopt.explain.batches_pulled,
        "expected Optimized ({}) to pull fewer batches than ForceUnoptimizedScan ({})",
        opt.explain.batches_pulled,
        unopt.explain.batches_pulled
    );
}

#[test]
fn phase2_fuzzy_label_dfa_guided_unicode_and_long_equivalence() {
    let mut fields = BTreeMap::new();
    fields.insert("label".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    let mut indexes = BTreeMap::new();
    indexes.insert(
        "idx_label".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["label".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    let mut types = BTreeMap::new();
    types.insert("Word".into(), RawType { fields, indexes, ..Default::default() });
    let raw = RawSchema { types, relations: BTreeMap::new() };

    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::default();
    let registry = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let engine = Engine::open_with_options(store, clock, registry as _, false).expect("open");
    engine.set_schema(&raw).expect("set schema");

    let samples: Vec<String> = vec![
        "".into(),
        "a".into(),
        "Alpha".into(),
        "alpha".into(),
        "ALPHA".into(),
        "alhpa".into(),
        "alpa".into(),
        "alhpaa".into(),
        "beta".into(),
        "Hello".into(),
        "hElLo".into(),
        "hxllo".into(),
        "helo".into(),
        "helloo".into(),
        "jello".into(),
        "world".into(),
        "Äpfel".into(),
        "äpfel".into(),
        "apfel".into(),
        "café".into(),
        "CAFÉ".into(),
        "cafe".into(),
        "\u{212A}elvin".into(), // Kelvin sign lowercases to ASCII 'k'
        "kelvin".into(),
        "Kelvin".into(),
        "kelvim".into(),
        "A\u{03A3}".into(),    // Greek Final_Sigma context-sensitive test
        "A\u{03A3}!".into(),   // "AΣ!".to_lowercase() == "aς!"
        "A\u{03A3}!y".into(),  // d=1 prefix test
        "A\u{03A3}!yz".into(), // d=1 match for "aς!zz"
        "straße".into(),
        "zz_tail".into(),
        "long_fuzzy_".to_owned() + &"x".repeat(480),
        "long_fuzzi_".to_owned() + &"x".repeat(480),
    ];
    let mut ops: Vec<WireOp> = samples
        .iter()
        .enumerate()
        .map(|(i, s)| WireOp::Create {
            type_name: "Word".into(),
            external_id: Some(format!("w-{i:03}")),
            fields: vec![("label".into(), CanonicalValue::String(s.clone()))],
        })
        .collect();
    // Also add 400 distractor words spanning ASCII & Unicode to force many DFA B+Tree skips + bucketed postings!
    for i in 0..400 {
        ops.push(WireOp::Create {
            type_name: "Word".into(),
            external_id: Some(format!("d-{i:04}")),
            fields: vec![(
                "label".into(),
                CanonicalValue::String(if i < 300 { "distractor_bucket".into() } else { format!("m_{i:04}_word") }),
            )],
        });
    }
    engine.execute_batch(&ops).expect("seed words");

    let schema = engine.schema();
    let td = schema.type_by_name("Word").unwrap();
    let f_label = td.field_by_name("label").unwrap().id;
    let qe = QueryEngine::default();

    let queries = [
        "hello",
        "HELLO",
        "alpha",
        "äpfel",
        "café",
        "kelvin",
        "a\u{03C2}!",
        "a\u{03C2}!zz",
        "distractor_bucket",
        "",
        "a",
        &("long_fuzzy_".to_owned() + &"x".repeat(480)),
    ];
    for q in queries {
        for dist in [0u8, 1, 2] {
            let plan = LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::Score {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: false })),
                    spec: ScoreSpec::FuzzyLabel { field: f_label, query: q.to_owned(), max_distance: dist },
                }),
                terminal: TerminalSpec::Hits { fields: None, highlights: false },
            });
            let opt = qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::Optimized).expect("opt");
            let unopt = qe
                .execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
                .expect("unopt");
            assert_eq!(opt.result, unopt.result, "FuzzyLabel mismatch for query={q:?} dist={dist}");
        }
    }
}

#[test]
fn phase2_covering_compound_order_csr_cache_ryow_and_bidir_shortest_path() {
    let mut fields = BTreeMap::new();
    fields.insert("tenant".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    fields.insert("status".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    fields.insert("ts".into(), RawField { kind: RawFieldKind::Int64, optional: false, nullable: false });
    fields.insert("bucket".into(), RawField { kind: RawFieldKind::Integer, optional: false, nullable: false });
    let mut indexes = BTreeMap::new();
    indexes.insert(
        "by_tsc".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["tenant".into(), "status".into(), "ts".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "by_bucket".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["bucket".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    let mut types = BTreeMap::new();
    types.insert("Row".into(), RawType { fields, indexes, ..Default::default() });
    let mut relations = BTreeMap::new();
    relations.insert(
        "edge".into(),
        RawRelation {
            cardinality: Cardinality::ManyToMany,
            acyclic: false,
            weighted: false,
            endpoints: vec![RawEndpoint { source: "Row".into(), target: "Row".into() }],
            declared_by: None,
        },
    );
    let raw = RawSchema { types, relations };

    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::default();
    let registry = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let engine_raw = Engine::open_with_options(store, clock, registry as _, false).expect("open");
    let engine = Arc::new(engine_raw);
    engine.set_schema(&raw).expect("set schema");

    // Seed 650 rows so bucketed postings (>256) are exercised for BOTH forward and reverse ValueIndexChunkCursor!
    let mut ops = Vec::new();
    for i in 0..650i64 {
        ops.push(WireOp::Create {
            type_name: "Row".into(),
            external_id: Some(format!("r-{i:04}")),
            fields: vec![
                ("tenant".into(), CanonicalValue::String(format!("t{}", i % 3))),
                ("status".into(), CanonicalValue::String(if i % 2 == 0 { "open".into() } else { "closed".into() })),
                ("ts".into(), CanonicalValue::Int(1_000 + i)),
                ("bucket".into(), CanonicalValue::Int(i % 2)),
            ],
        });
    }
    engine.execute_batch(&ops).expect("seed rows");

    let schema = engine.schema();
    let td = schema.type_by_name("Row").unwrap();
    let f_tenant = td.field_by_name("tenant").unwrap().id;
    let f_status = td.field_by_name("status").unwrap().id;
    let f_ts = td.field_by_name("ts").unwrap().id;
    let f_bucket = td.field_by_name("bucket").unwrap().id;
    let r_edge = schema.relation_by_name("edge").unwrap().id;
    let qe = QueryEngine::default();

    // 1. Compound Filter + Order DESC + Limit 15 (Ids & Covering Rows & Compound Count)
    let mut cov_mask = FieldMask::empty();
    cov_mask.insert(f_tenant);
    cov_mask.insert(f_ts);
    for dir in [OrderDir::Asc, OrderDir::Desc] {
        let comp_filter = LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: false })),
            expr: FilterExpr::And(vec![
                FilterExpr::Eq(f_tenant, CanonicalValue::String("t1".into())),
                FilterExpr::Eq(f_status, CanonicalValue::String("open".into())),
                FilterExpr::Range { field: f_ts, low: Some((CanonicalValue::Int(1_100), false)), high: None },
            ]),
        };
        let ordered = LogicalNode::OrderSlice {
            input: Box::new(comp_filter.clone()),
            order: OrderSpec::Field { field: f_ts, dir, locale: None },
            after: None,
            limit: Some(15),
        };
        for term in [
            TerminalSpec::Ids,
            TerminalSpec::Rows { fields: Some(cov_mask.clone()), preview_fields: Default::default() },
        ] {
            let plan = LogicalPlan::new(LogicalNode::Terminal { input: Box::new(ordered.clone()), terminal: term });
            let opt = qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::Optimized).unwrap();
            let unopt =
                qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
            assert_eq!(opt.result, unopt.result);
            assert_eq!(opt.explain.order_pushdown.as_deref(), Some("by_tsc"));
        }
        // Compound Count pushdown (header-only!)
        let count_plan =
            LogicalPlan::new(LogicalNode::Terminal { input: Box::new(comp_filter), terminal: TerminalSpec::Count });
        let opt_c = qe.execute_with_mode(&engine, &count_plan, ExecBudgets::default(), ExecMode::Optimized).unwrap();
        let unopt_c =
            qe.execute_with_mode(&engine, &count_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
        assert_eq!(opt_c.result, unopt_c.result);
        assert!(opt_c.explain.count_pushdown);
    }

    // 2. Bucketed (>256) forward & reverse ValueIndexChunkCursor + Exists early stop (pulls 1 batch!)
    let exists_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: false })),
            expr: FilterExpr::Eq(f_bucket, CanonicalValue::Int(0)),
        }),
        terminal: TerminalSpec::Exists,
    });
    let ex_opt = qe.execute_with_mode(&engine, &exists_plan, ExecBudgets::default(), ExecMode::Optimized).unwrap();
    assert_eq!(ex_opt.result, QueryResult::Exists(true));
    assert_eq!(ex_opt.explain.batches_pulled, 1);

    let ord_bucket_desc = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: false })),
            order: OrderSpec::Field { field: f_bucket, dir: OrderDir::Desc, locale: None },
            after: None,
            limit: Some(400),
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_eq!(
        qe.execute_with_mode(&engine, &ord_bucket_desc, ExecBudgets::default(), ExecMode::Optimized).unwrap().result,
        qe.execute_with_mode(&engine, &ord_bucket_desc, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
            .unwrap()
            .result
    );

    // 3. Covering Sum & GroupBy(counts_only) over bucketed index
    for term in [TerminalSpec::Sum(f_bucket), TerminalSpec::GroupBy { field: f_bucket, counts_only: true }] {
        let plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: false })),
            terminal: term,
        });
        assert_eq!(
            qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::Optimized).unwrap().result,
            qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
                .unwrap()
                .result
        );
    }

    // 4. Bidirectional ShortestPath vs forward BFS across 100 random directed/undirected graphs + trashed nodes!
    let mut rng = SimRng::seeded(0xB1D1_7E57);
    let mut edge_ops = Vec::new();
    for _ in 0..180 {
        let u = rng.gen_range(60);
        let v = rng.gen_range(60);
        edge_ops.push(WireOp::Link {
            source: EntityTarget::ExternalId(format!("r-{u:04}")),
            target: EntityTarget::ExternalId(format!("r-{v:04}")),
            rel_kind: "edge".into(),
            weight: None,
            info: None,
        });
    }
    // Soft-trash a few intermediate nodes
    for t in [7, 19, 31, 43] {
        edge_ops.push(WireOp::Trash { target: EntityTarget::ExternalId(format!("r-{t:04}")) });
    }
    engine.execute_batch(&edge_ops).expect("seed graph");

    let mut keys = Vec::new();
    {
        let (ro, _) = engine.begin_read_pinned().unwrap();
        let dbs = engine.dbs();
        for i in 0..60 {
            keys.push(lookup_ext_id_in_txn(&ro, &dbs, &format!("r-{i:04}")).unwrap().unwrap());
        }
    }

    for trial in 0..100 {
        let s = keys[rng.gen_range(keys.len())];
        let t = keys[rng.gen_range(keys.len())];
        let dir = match trial % 3 {
            0 => EdgeDir::Out,
            1 => EdgeDir::In,
            _ => EdgeDir::Both,
        };
        let max_hops = 2 + (trial % 5) as u32;
        let plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Traverse {
                input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![s]))),
                spec: TraverseSpec::ShortestPath { rel_kinds: vec![r_edge], dir, target: t, max_hops },
            }),
            terminal: TerminalSpec::Ids,
        });
        let opt = qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::Optimized).unwrap();
        let unopt =
            qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
        assert_eq!(opt.result, unopt.result, "bidir ShortestPath mismatch on trial={trial} dir={dir:?}");
    }

    // 5. CsrCache hit, commit invalidation, AND RYOW safety (uncommitted edge inside RW txn must be visible!)
    let wc_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: false })),
        spec: GraphAnalyzeSpec::WeakComponents { rel_kinds: vec![r_edge] },
    });
    let wc1 = qe.execute(&engine, &wc_plan, ExecBudgets::default()).unwrap().result;
    let wc2 = qe.execute(&engine, &wc_plan, ExecBudgets::default()).unwrap().result;
    assert_eq!(wc1, wc2);

    // Connect two previously disconnected high-numbered nodes (`r-0648` -> `r-0649`) in a fresh commit;
    // CsrCache MUST invalidate and reflect the merged component!
    engine
        .execute_batch(&[WireOp::Link {
            source: EntityTarget::ExternalId("r-0648".into()),
            target: EntityTarget::ExternalId("r-0649".into()),
            rel_kind: "edge".into(),
            weight: None,
            info: None,
        }])
        .unwrap();
    let wc3 = qe.execute(&engine, &wc_plan, ExecBudgets::default()).unwrap().result;
    assert_ne!(wc1, wc3);
    assert_eq!(
        wc3,
        qe.execute_with_mode(&engine, &wc_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap().result
    );

    // Verify RYOW: inside an active write txn adding `r-0647 -> r-0648`, `execute_in_txn` MUST NOT
    // serve the cached RO `CsrGraph`!
    let mut wtxn = engine.begin_owned_txn().unwrap();
    wtxn.exec(&WireOp::Link {
        source: EntityTarget::ExternalId("r-0647".into()),
        target: EntityTarget::ExternalId("r-0648".into()),
        rel_kind: "edge".into(),
        weight: None,
        info: None,
    })
    .unwrap();
    let mut noop = elmdb_query::NoopReadRecorder;
    let wc_ryow =
        qe.execute_in_txn(&engine, wtxn.txn(), &schema, &wc_plan, ExecBudgets::default(), &mut noop).unwrap().result;
    assert_ne!(wc_ryow, wc3, "CsrCache must not serve stale graph inside an uncommitted RW txn");
    drop(wtxn);
}

#[test]
fn phase2_adversarial_review_regressions() {
    // Regression 1 (P0-1): Compound index `(a, b, c)` with a `TAG_LONG` row present MUST still
    // record `[0x02, 0x04)` (`TAG_WITHOUT`/`TAG_UNORDERED`) on `a = 1 AND b = 2` so inserting a
    // row with `(a = 1, b = 2, c = Null)` invalidates any watch!
    // Regression 2 (P1-4): Duplicate-field compound Value index `fields: ["a", "a"]` must NOT
    // double-count conjunct 0 and silently drop `b = 2` in Ids / Rows / Count!
    // Regression 3 (P1-3): Bidirectional ShortestPath must match ForceUnoptimizedScan forward BFS
    // on BOTH the 5-hop diamond tie-break AND unsorted multi-seed `[10, 2]` tie-break!
    struct RangeSpy(Vec<(elmdb_engine::IndexId, Vec<u8>, Vec<u8>)>);
    impl elmdb_query::QueryReadRecorder for RangeSpy {
        fn record_subdb_range(&mut self, index_id: elmdb_engine::IndexId, low: &[u8], high: &[u8]) {
            self.0.push((index_id, low.to_vec(), high.to_vec()));
        }
    }

    let mut fields = BTreeMap::new();
    fields.insert("a".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    fields.insert("b".into(), RawField { kind: RawFieldKind::Integer, optional: true, nullable: true });
    fields.insert("c".into(), RawField { kind: RawFieldKind::Integer, optional: true, nullable: true });
    let mut indexes = BTreeMap::new();
    indexes.insert(
        "by_abc".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["a".into(), "b".into(), "c".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    let mut types = BTreeMap::new();
    types.insert("Node".into(), RawType { fields: fields.clone(), indexes: indexes.clone(), ..Default::default() });
    let mut relations = BTreeMap::new();
    relations.insert(
        "e".into(),
        RawRelation {
            cardinality: Cardinality::ManyToMany,
            acyclic: false,
            weighted: false,
            endpoints: vec![RawEndpoint { source: "Node".into(), target: "Node".into() }],
            declared_by: None,
        },
    );
    let raw = RawSchema { types, relations: relations.clone() };

    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::default();
    let registry = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let engine = Engine::open_with_options(store, clock, registry as _, false).expect("open");
    // Stage 1C-2a (H11): duplicate-field value indexes (`["a", "a"]`) are now rejected at compile time!
    let mut dup_indexes = indexes;
    dup_indexes.insert(
        "by_aa_dup".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["a".into(), "a".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    let dup_raw = RawSchema {
        types: BTreeMap::from([("Node".into(), RawType { fields, indexes: dup_indexes, ..Default::default() })]),
        relations,
    };
    assert_eq!(engine.set_schema(&dup_raw).unwrap_err().code, elmdb_wire::ErrorCode::InvalidSchema);
    engine.set_schema(&raw).expect("set schema");

    // Seed an unrelated TAG_LONG row + rows for dup-index check + graph nodes for ShortestPath tie-breaks.
    let mut ops = vec![
        WireOp::Create {
            type_name: "Node".into(),
            external_id: Some("long-row".into()),
            fields: vec![
                ("a".into(), CanonicalValue::String("x".repeat(500))),
                ("b".into(), CanonicalValue::Int(99)),
                ("c".into(), CanonicalValue::Int(1)),
            ],
        },
        WireOp::Create {
            type_name: "Node".into(),
            external_id: Some("dup-hit".into()),
            fields: vec![
                ("a".into(), CanonicalValue::String("same".into())),
                ("b".into(), CanonicalValue::Int(2)),
                ("c".into(), CanonicalValue::Int(10)),
            ],
        },
        WireOp::Create {
            type_name: "Node".into(),
            external_id: Some("dup-miss".into()),
            fields: vec![
                ("a".into(), CanonicalValue::String("same".into())),
                ("b".into(), CanonicalValue::Int(999)),
                ("c".into(), CanonicalValue::Int(10)),
            ],
        },
    ];
    for id in [1, 2, 3, 4, 10, 50, 60, 70, 80, 100] {
        ops.push(WireOp::Create { type_name: "Node".into(), external_id: Some(format!("n-{id}")), fields: Vec::new() });
    }
    engine.execute_batch(&ops).unwrap();

    // Add edges for BOTH 5-hop single-seed and 2-hop multi-seed counterexamples.
    let link = |s: &str, t: &str| WireOp::Link {
        source: EntityTarget::ExternalId(s.into()),
        target: EntityTarget::ExternalId(t.into()),
        rel_kind: "e".into(),
        weight: None,
        info: None,
    };
    engine
        .execute_batch(&[
            link("n-1", "n-2"),
            link("n-1", "n-3"),
            link("n-1", "n-4"),
            link("n-2", "n-10"),
            link("n-10", "n-70"),
            link("n-10", "n-80"),
            link("n-70", "n-60"),
            link("n-80", "n-50"),
            link("n-50", "n-100"),
            link("n-60", "n-100"),
            // Multi-seed 2-hop paths: 10->50->100 vs 2->60->100
            link("n-10", "n-50"),
            link("n-2", "n-60"),
        ])
        .unwrap();

    let schema = engine.schema();
    let td = schema.type_by_name("Node").unwrap();
    let f_a = td.field_by_name("a").unwrap().id;
    let f_b = td.field_by_name("b").unwrap().id;
    let r_e = schema.relation_by_name("e").unwrap().id;
    let idx_abc = schema.indexes.iter().find(|i| i.name == "by_abc").unwrap();
    let qe = QueryEngine::default();

    // Verify P0-1: `WHERE a = "same" AND b = 2` records a prefix sub-DB range inside `TAG_MAIN`
    // (`[0x01, ...]..[0x01, ...]`) on `by_abc` that encloses `(a = "same", b = 2, c = Null)`!
    let p0_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: false })),
            expr: FilterExpr::And(vec![
                FilterExpr::Eq(f_a, CanonicalValue::String("same".into())),
                FilterExpr::Eq(f_b, CanonicalValue::Int(2)),
            ]),
        }),
        terminal: TerminalSpec::Ids,
    });
    let mut spy = RangeSpy(Vec::new());
    let out = qe.execute_tracked(&engine, &p0_plan, ExecBudgets::default(), &mut spy).unwrap();
    let unopt =
        qe.execute_with_mode(&engine, &p0_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    assert_eq!(out.result, unopt.result);
    let null_c_key = elmdb_projections::value::main_entity_key(
        &elmdb_projections::value::encode_compound_values(&[
            &CanonicalValue::String("same".into()),
            &CanonicalValue::Int(2),
            &CanonicalValue::Null,
        ])
        .payload,
        EntityKey(1),
    );
    assert!(
        spy.0.iter().any(|(idx_id, lo, hi)| *idx_id == idx_abc.id
            && lo.as_slice() <= null_c_key.as_slice()
            && null_c_key.as_slice() < hi.as_slice()),
        "prefix range on by_abc must enclose (a='same', b=2, c=Null) in TAG_MAIN; got {:?}",
        spy.0
    );

    // Verify P1-4: duplicate-field index `by_aa_dup` does NOT drop `b = 2` on Count/Rows/Ids!
    let mut fm = FieldMask::empty();
    fm.insert(f_a);
    for term in [
        TerminalSpec::Ids,
        TerminalSpec::Count,
        TerminalSpec::Rows { fields: Some(fm), preview_fields: Default::default() },
    ] {
        let plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: false })),
                expr: FilterExpr::And(vec![
                    FilterExpr::Eq(f_a, CanonicalValue::String("same".into())),
                    FilterExpr::Eq(f_b, CanonicalValue::Int(2)),
                ]),
            }),
            terminal: term,
        });
        assert_eq!(
            qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::Optimized).unwrap().result,
            qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
                .unwrap()
                .result
        );
    }

    // Verify P1-3: both 5-hop single-seed AND unsorted multi-seed `[n-10, n-2]` match ForceUnoptimizedScan!
    let (ro, _) = engine.begin_read_pinned().unwrap();
    let dbs = engine.dbs();
    let key_of = |name: &str| lookup_ext_id_in_txn(&ro, &dbs, name).unwrap().unwrap();
    let k1 = key_of("n-1");
    let k2 = key_of("n-2");
    let k10 = key_of("n-10");
    let k100 = key_of("n-100");
    drop(ro);

    for (seeds, max_hops) in [(vec![k1], 5u32), (vec![k10, k2], 2u32)] {
        let sp_plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Traverse {
                input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(seeds))),
                spec: TraverseSpec::ShortestPath { rel_kinds: vec![r_e], dir: EdgeDir::Out, target: k100, max_hops },
            }),
            terminal: TerminalSpec::Ids,
        });
        assert_eq!(
            qe.execute_with_mode(&engine, &sp_plan, ExecBudgets::default(), ExecMode::Optimized).unwrap().result,
            qe.execute_with_mode(&engine, &sp_plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
                .unwrap()
                .result
        );
    }
}

#[test]
fn step4_offset_pagination_and_covering_keyset_equivalence() {
    let mut fields = BTreeMap::new();
    fields.insert("cat".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    fields.insert("rank".into(), RawField { kind: RawFieldKind::Integer, optional: true, nullable: true });
    fields.insert("title".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    fields.insert("body".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    let mut indexes = BTreeMap::new();
    indexes.insert(
        "by_rank".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["rank".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "by_cat_rank".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["cat".into(), "rank".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "ord_title".into(),
        RawIndex { kind: RawIndexKind::Order { field: "title".into(), locale: "en".into(), store_ext_id: true } },
    );
    let mut types = BTreeMap::new();
    types.insert(
        "Doc".into(),
        RawType { fields, indexes, additional_fields: false, short_code: None, change_order: false, declared_by: None },
    );
    let schema = RawSchema { types, relations: BTreeMap::new() };

    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::default();
    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let engine = Engine::open_with_options(store, clock, reg.clone() as _, false).unwrap();
    engine.set_schema(&schema).unwrap();

    // Seed 30 docs including:
    // - duplicate ranks & categories
    // - missing/null `title` entries (for TAG_MISSING + TAG_ORDER offset straddling)
    // - 3-way >240 B cut-key tie group on `title` (for cut-tie offset boundary equivalence!)
    let long_prefix = "a".repeat(260);
    let mut ops = Vec::new();
    for i in 0..30i64 {
        let mut f = vec![
            ("cat".into(), CanonicalValue::String(if i % 3 == 0 { "alpha".into() } else { "beta".into() })),
            ("rank".into(), CanonicalValue::Int(i / 2)),
            ("body".into(), CanonicalValue::String(format!("body-{i}"))),
        ];
        if i % 7 != 0 {
            let title = if (10..=12).contains(&i) {
                format!("{long_prefix}-{}", 12 - i)
            } else {
                format!("title-{:02}", (i * 13) % 29)
            };
            f.push(("title".into(), CanonicalValue::String(title)));
        }
        ops.push(WireOp::Create { type_name: "Doc".into(), external_id: Some(format!("doc-{i:02}")), fields: f });
    }
    engine.execute_batch(&ops).unwrap();
    assert!(reg.check(&engine, None).unwrap().is_ok());

    let compiled = engine.schema();
    let td = compiled.type_by_name("Doc").unwrap();
    let f_cat = td.field_by_name("cat").unwrap().id;
    let f_rank = td.field_by_name("rank").unwrap().id;
    let f_title = td.field_by_name("title").unwrap().id;
    let qe = QueryEngine::default();

    let mut fm_rank = FieldMask::empty();
    fm_rank.insert(f_rank);
    let mut fm_cat_rank = FieldMask::empty();
    fm_cat_rank.insert(f_cat);
    fm_cat_rank.insert(f_rank);

    let assert_equiv = |plan: &LogicalPlan, label: &str| {
        let opt = qe.execute_with_mode(&engine, plan, ExecBudgets::default(), ExecMode::Optimized).unwrap();
        let ref_ = qe.execute_with_mode(&engine, plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
        assert_eq!(opt.result, ref_.result, "result mismatch on {label}");
        assert_eq!(opt.next_cursor, ref_.next_cursor, "next_cursor mismatch on {label}");
    };

    for dir in [OrderDir::Asc, OrderDir::Desc] {
        for off in [0u64, 1, 5, 11, 12, 24, 30, 50] {
            for lim in [Some(0u64), Some(1), Some(7), None] {
                // 1. EntityKey order + offset
                let p_ek = LogicalPlan::new(LogicalNode::Terminal {
                    input: Box::new(LogicalNode::OrderSlice {
                        input: Box::new(LogicalNode::Source(SourceSpec::Type {
                            type_id: td.id,
                            include_trashed: false,
                        })),
                        order: OrderSpec::EntityKey(dir),
                        after: Some(Cursor::Offset(off)),
                        limit: lim,
                    }),
                    terminal: TerminalSpec::Ids,
                });
                assert_equiv(&p_ek, &format!("ek {dir:?} off={off} lim={lim:?}"));

                // 2. Single-field Value index + offset (`Ids` and covering `Rows`)
                for term in [
                    TerminalSpec::Ids,
                    TerminalSpec::Rows { fields: Some(fm_rank.clone()), preview_fields: Default::default() },
                ] {
                    let p_val = LogicalPlan::new(LogicalNode::Terminal {
                        input: Box::new(LogicalNode::OrderSlice {
                            input: Box::new(LogicalNode::Source(SourceSpec::Type {
                                type_id: td.id,
                                include_trashed: false,
                            })),
                            order: OrderSpec::Field { field: f_rank, dir, locale: None },
                            after: Some(Cursor::Offset(off)),
                            limit: lim,
                        }),
                        terminal: term,
                    });
                    assert_equiv(&p_val, &format!("val {dir:?} off={off} lim={lim:?}"));
                }

                // 3. Compound Value index + offset (`Ids` and covering `Rows`)
                for term in [
                    TerminalSpec::Ids,
                    TerminalSpec::Rows { fields: Some(fm_cat_rank.clone()), preview_fields: Default::default() },
                ] {
                    let p_comp = LogicalPlan::new(LogicalNode::Terminal {
                        input: Box::new(LogicalNode::OrderSlice {
                            input: Box::new(LogicalNode::Filter {
                                input: Box::new(LogicalNode::Source(SourceSpec::Type {
                                    type_id: td.id,
                                    include_trashed: false,
                                })),
                                expr: FilterExpr::Eq(f_cat, CanonicalValue::String("beta".into())),
                            }),
                            order: OrderSpec::Field { field: f_rank, dir, locale: None },
                            after: Some(Cursor::Offset(off)),
                            limit: lim,
                        }),
                        terminal: term,
                    });
                    assert_equiv(&p_comp, &format!("comp {dir:?} off={off} lim={lim:?}"));
                }

                // 4. ICU Order index + offset (straddling TAG_MISSING and >240B cut-key ties)
                let p_ord = LogicalPlan::new(LogicalNode::Terminal {
                    input: Box::new(LogicalNode::OrderSlice {
                        input: Box::new(LogicalNode::Source(SourceSpec::Type {
                            type_id: td.id,
                            include_trashed: false,
                        })),
                        order: OrderSpec::Field { field: f_title, dir, locale: Some("en".into()) },
                        after: Some(Cursor::Offset(off)),
                        limit: lim,
                    }),
                    terminal: TerminalSpec::Ids,
                });
                assert_equiv(&p_ord, &format!("ord {dir:?} off={off} lim={lim:?}"));
            }
        }

        // 5. Keyset covering `Rows` (`Cursor::Field`)
        let p_keyset = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: false })),
                order: OrderSpec::Field { field: f_rank, dir, locale: None },
                after: Some(Cursor::Field { value: CanonicalValue::Int(7), key: EntityKey(15) }),
                limit: Some(6),
            }),
            terminal: TerminalSpec::Rows { fields: Some(fm_rank.clone()), preview_fields: Default::default() },
        });
        assert_equiv(&p_keyset, &format!("covering keyset {dir:?}"));
    }

    // Regression H2: nested `OrderSlice(field: rank) -> OrderSlice(field: cat) -> Ids` must emit
    // `next_cursor` carrying outer field `cat`'s value, NEVER inner field `rank`'s value!
    let p_nested = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: false })),
                order: OrderSpec::Field { field: f_rank, dir: OrderDir::Asc, locale: None },
                after: None,
                limit: Some(5),
            }),
            order: OrderSpec::Field { field: f_cat, dir: OrderDir::Desc, locale: None },
            after: None,
            limit: Some(5),
        }),
        terminal: TerminalSpec::Ids,
    });
    assert_equiv(&p_nested, "H2 nested OrderSlice outer field cursor");

    // Regression H1: `Order` index with `store_ext_id: false` must still be selected by optimizer
    // (`explain.order_pushdown == Some("ord_title_no_ext")`) and match ForceUnoptimizedScan!
    {
        let mut s2 = schema.clone();
        s2.types.get_mut("Doc").unwrap().indexes.clear();
        s2.types.get_mut("Doc").unwrap().indexes.insert(
            "ord_title_no_ext".into(),
            RawIndex { kind: RawIndexKind::Order { field: "title".into(), locale: "en".into(), store_ext_id: false } },
        );
        let store2 = SimKvStore::new(SimKvConfig::default());
        let reg2 = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
        let eng2 = Engine::open_with_options(store2, SimClock::default(), reg2.clone() as _, false).unwrap();
        eng2.set_schema(&s2).unwrap();
        eng2.execute_batch(&ops).unwrap();
        assert!(reg2.check(&eng2, None).unwrap().is_ok());
        let td2 = eng2.schema().type_by_name("Doc").unwrap().clone();
        let f_title2 = td2.field_by_name("title").unwrap().id;
        let p_ord_no_ext = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td2.id, include_trashed: false })),
                order: OrderSpec::Field { field: f_title2, dir: OrderDir::Asc, locale: Some("en".into()) },
                after: None,
                limit: Some(10),
            }),
            terminal: TerminalSpec::Ids,
        });
        let qe2 = QueryEngine::default();
        let opt = qe2.execute_with_mode(&eng2, &p_ord_no_ext, ExecBudgets::default(), ExecMode::Optimized).unwrap();
        let ref_ = qe2
            .execute_with_mode(&eng2, &p_ord_no_ext, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
            .unwrap();
        assert_eq!(opt.result, ref_.result);
        assert_eq!(
            opt.explain.order_pushdown.as_deref(),
            Some("ord_title_no_ext"),
            "storeExtId:false Order index must still push down order"
        );
        assert!(opt.resolved_ext_ids.is_empty(), "storeExtId:false must not populate resolved_ext_ids");
    }
}

#[test]
fn step5_covering_include_index_equivalence_and_watch_invalidation() {
    let mut fields = BTreeMap::new();
    fields.insert("threadId".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    fields.insert("seq".into(), RawField { kind: RawFieldKind::Integer, optional: false, nullable: false });
    fields.insert("sender".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    fields.insert("meta".into(), RawField { kind: RawFieldKind::Object, optional: true, nullable: true });
    fields.insert("text".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });

    let mut indexes = BTreeMap::new();
    // Plain index AND covering INCLUDE index sharing the same leading key columns:
    // covering `Rows` queries must select the covering index while preserving exact equivalence!
    indexes.insert(
        "by_thread_plain".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["threadId".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "by_thread_seq_cov".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["threadId".into(), "seq".into()],
                unique: false,
                store_ext_id: true,
                include: vec!["sender".into(), "meta".into(), "text".into()],
                preview_field: Some(("text".into(), 256)),
            },
        },
    );
    indexes.insert(
        "by_seq_uniq_cov".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["seq".into()],
                unique: true,
                store_ext_id: true,
                include: vec!["sender".into()],
                preview_field: None,
            },
        },
    );
    let mut types = BTreeMap::new();
    types.insert(
        "Msg".into(),
        RawType { fields, indexes, additional_fields: false, short_code: None, change_order: false, declared_by: None },
    );
    let schema = RawSchema { types, relations: BTreeMap::new() };

    let store = SimKvStore::new(SimKvConfig::default());
    let store_handle = store.clone();
    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let engine = Engine::open_with_options(store, SimClock::default(), reg.clone() as _, false).unwrap();
    engine.set_schema(&schema).unwrap();

    // Seed mixed short (200 B) + median (2 KiB, DeferredWithPreview) + absent-field rows.
    let mut ops = Vec::new();
    for i in 0..24i64 {
        let mut f = vec![
            ("threadId".into(), CanonicalValue::String(if i % 2 == 0 { "t1".into() } else { "t2".into() })),
            ("seq".into(), CanonicalValue::Int(i)),
        ];
        if i % 4 != 0 {
            f.push((
                "sender".into(),
                CanonicalValue::String(if i % 3 == 0 { "user".into() } else { "assistant".into() }),
            ));
        }
        if i % 3 != 0 {
            f.push(("meta".into(), CanonicalValue::Object(vec![("turn".into(), CanonicalValue::Int(i))])));
        }
        let text =
            if i % 2 == 0 { format!("short message #{i}") } else { format!("prefix-{i:02}-{}", "L".repeat(2000)) };
        f.push(("text".into(), CanonicalValue::String(text)));
        ops.push(WireOp::Create { type_name: "Msg".into(), external_id: Some(format!("Msg-{i:02}")), fields: f });
    }
    engine.execute_batch(&ops).unwrap();
    assert!(reg.check(&engine, None).unwrap().is_ok());

    let compiled = engine.schema();
    let td = compiled.type_by_name("Msg").unwrap();
    let f_thr = td.field_by_name("threadId").unwrap().id;
    let f_seq = td.field_by_name("seq").unwrap().id;
    let f_sender = td.field_by_name("sender").unwrap().id;
    let f_meta = td.field_by_name("meta").unwrap().id;
    let f_text = td.field_by_name("text").unwrap().id;
    let qe = QueryEngine::default();

    let mut fm_meta = FieldMask::empty();
    fm_meta.insert(f_thr);
    fm_meta.insert(f_seq);
    fm_meta.insert(f_sender);
    fm_meta.insert(f_meta);

    let mut fm_full = fm_meta.clone();
    fm_full.insert(f_text);

    let assert_equiv = |plan: &LogicalPlan, expect_covering: bool, label: &str| {
        let opt = qe.execute_with_mode(&engine, plan, ExecBudgets::default(), ExecMode::Optimized).unwrap();
        let ref_ = qe.execute_with_mode(&engine, plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
        assert_eq!(opt.result, ref_.result, "result mismatch on {label}");
        assert_eq!(opt.next_cursor, ref_.next_cursor, "next_cursor mismatch on {label}");
        if expect_covering {
            assert!(
                opt.explain.pushed_filters.iter().any(|s| s == "CoveringRows"),
                "expected CoveringRows on {label}, got {:?}",
                opt.explain
            );
        }
    };

    for tid_val in ["t1", "t2"] {
        for dir in [OrderDir::Asc, OrderDir::Desc] {
            for term in [
                TerminalSpec::Rows { fields: Some(fm_meta.clone()), preview_fields: Default::default() },
                TerminalSpec::Rows { fields: Some(fm_full.clone()), preview_fields: Default::default() },
                TerminalSpec::Rows { fields: None, preview_fields: Default::default() },
                TerminalSpec::Ids,
            ] {
                let expect_cov = matches!(term, TerminalSpec::Rows { .. });
                let plan = LogicalPlan::new(LogicalNode::Terminal {
                    input: Box::new(LogicalNode::OrderSlice {
                        input: Box::new(LogicalNode::Filter {
                            input: Box::new(LogicalNode::Source(SourceSpec::Type {
                                type_id: td.id,
                                include_trashed: false,
                            })),
                            expr: FilterExpr::Eq(f_thr, CanonicalValue::String(tid_val.into())),
                        }),
                        order: OrderSpec::Field { field: f_seq, dir, locale: None },
                        after: Some(Cursor::Offset(2)),
                        limit: Some(5),
                    }),
                    terminal: term.clone(),
                });
                assert_equiv(&plan, expect_cov, &format!("cov {tid_val} {dir:?} {term:?}"));
                // Verify `Ids` on covering index decodes clean `Msg-..` ext_ids (never raw covering header bytes!).
                if matches!(term, TerminalSpec::Ids) {
                    let opt =
                        qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::Optimized).unwrap();
                    for ext in opt.resolved_ext_ids.values() {
                        assert!(ext.starts_with("Msg-"), "corrupt ext_id decoded from covering index: {ext:?}");
                    }
                }
            }
        }
    }

    // Single-field unique covering index `by_seq_uniq_cov` with keyset cursor:
    let p_uniq_cov = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: false })),
            order: OrderSpec::Field { field: f_seq, dir: OrderDir::Asc, locale: None },
            after: Some(Cursor::Field { value: CanonicalValue::Int(5), key: EntityKey(6) }),
            limit: Some(4),
        }),
        terminal: TerminalSpec::Rows {
            fields: Some({
                let mut m = FieldMask::empty();
                m.insert(f_sender);
                m
            }),
            preview_fields: Default::default(),
        },
    });
    assert_equiv(&p_uniq_cov, true, "unique covering keyset (order field unprojected)");

    // Regression C1: key-only `scan_range` and `scan_prefix_string` over covering `Value` indexes
    // whose included fields contain binary (non-UTF-8) wire bytes (`Int(-1)`, `Int(200)`, `Object`)
    // must NEVER fail with `ErrorCode::Corrupted` and must match `ForceUnoptimizedScan`!
    {
        // Add a row with negative/large integer in `meta` (`Int(-1)` and `Int(500)` encode high bytes >= 0x80).
        engine
            .execute_batch(&[WireOp::Create {
                type_name: "Msg".into(),
                external_id: Some("Msg-bin".into()),
                fields: vec![
                    ("threadId".into(), CanonicalValue::String("t1-alpha".into())),
                    ("seq".into(), CanonicalValue::Int(999)),
                    ("sender".into(), CanonicalValue::String("bot".into())),
                    (
                        "meta".into(),
                        CanonicalValue::Object(vec![
                            ("big".into(), CanonicalValue::Int(500)),
                            ("neg".into(), CanonicalValue::Int(-1)),
                        ]),
                    ),
                    ("text".into(), CanonicalValue::String("binary-safe covering payload".into())),
                ],
            }])
            .unwrap();
        for term in [
            TerminalSpec::Rows { fields: Some(fm_meta.clone()), preview_fields: Default::default() },
            TerminalSpec::Count,
            TerminalSpec::Exists,
            TerminalSpec::Ids,
        ] {
            // `Range` filter on `by_seq_uniq_cov` (single-field covering index)
            let p_range = LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::Filter {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: false })),
                    expr: FilterExpr::Range {
                        field: f_seq,
                        low: Some((CanonicalValue::Int(2), true)),
                        high: Some((CanonicalValue::Int(999), true)),
                    },
                }),
                terminal: term.clone(),
            });
            assert_equiv(&p_range, false, &format!("C1 Range covering {term:?}"));

            // `StartsWith` filter on `by_thread_seq_cov` (`t1` prefix matches both `t1` and `t1-alpha`)
            let p_sw = LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::Filter {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: false })),
                    expr: FilterExpr::StartsWith(f_thr, "t1".into()),
                }),
                terminal: term.clone(),
            });
            assert_equiv(&p_sw, false, &format!("C1 StartsWith covering {term:?}"));

            // `In` filter on `by_seq_uniq_cov`
            let p_in = LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::Filter {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: false })),
                    expr: FilterExpr::In(f_seq, vec![CanonicalValue::Int(1), CanonicalValue::Int(999)]),
                }),
                terminal: term.clone(),
            });
            assert_equiv(&p_in, false, &format!("C1 In covering {term:?}"));

            // `Or` filter over covering index
            let p_or = LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::Filter {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: false })),
                    expr: FilterExpr::Or(vec![
                        FilterExpr::Eq(f_thr, CanonicalValue::String("t1-alpha".into())),
                        FilterExpr::Eq(f_seq, CanonicalValue::Int(0)),
                    ]),
                }),
                terminal: term.clone(),
            });
            assert_equiv(&p_or, false, &format!("C1 Or covering {term:?}"));
        }
    }

    // Streaming fold patch on a 2 KiB row (text grows past preview) + metadata patch -> check() stays 100% clean!
    engine
        .execute_batch(&[
            WireOp::Patch {
                target: EntityTarget::ExternalId("Msg-01".into()),
                fields: vec![("text".into(), CanonicalValue::String(format!("prefix-01-{}", "L".repeat(2600))))],
            },
            WireOp::Patch {
                target: EntityTarget::ExternalId("Msg-02".into()),
                fields: vec![("sender".into(), CanonicalValue::String("system".into()))],
            },
        ])
        .unwrap();
    assert!(reg.check(&engine, None).unwrap().is_ok());

    // Regression M2 (schema migration + rename_field + positive corruption check):
    // 1. Mutating `include` and `preview_field` on an existing index triggers slot retirement + rebuild.
    let mut s_mig = engine.schema().to_raw_schema();
    s_mig.types.get_mut("Msg").unwrap().indexes.insert(
        "by_thread_seq_cov".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["threadId".into(), "seq".into()],
                unique: false,
                store_ext_id: true,
                include: vec!["sender".into(), "text".into()],
                preview_field: Some(("text".into(), 128)),
            },
        },
    );
    engine.set_schema(&s_mig).unwrap();
    assert!(reg.check(&engine, None).unwrap().is_ok());

    // 2. `rename_field` on an included + preview field roundtrips `to_raw_schema()` cleanly.
    engine.rename_field("Msg", "text", "body").unwrap();
    let roundtrip = engine.schema().to_raw_schema();
    match &roundtrip.types["Msg"].indexes["by_thread_seq_cov"].kind {
        RawIndexKind::Value { include, preview_field, .. } => {
            assert_eq!(include, &vec!["sender".to_string(), "body".to_string()]);
            assert_eq!(preview_field, &Some(("body".to_string(), 128)));
        }
        other => panic!("expected Value index, got {other:?}"),
    }
    assert!(reg.check(&engine, None).unwrap().is_ok());

    // 3. `rename_type(..., rewrite_ids: true)` updates covering index `ext_id` atomically & `check()` stays clean!
    engine.rename_type("Msg", "ChatMsg", true).unwrap();
    assert!(reg.check(&engine, None).unwrap().is_ok());

    // 4. Positive corruption test: flipping a byte in a covering index entry MUST be caught by `check()`!
    {
        use elmdb_storage::{KvCursor, KvMut, KvRead, KvStore, KvWrite};
        let cov_def =
            engine.schema().indexes.iter().find(|i| i.name == "by_thread_seq_cov").expect("by_thread_seq_cov").clone();
        let mut rw = store_handle.begin_write().unwrap();
        let db = rw.open_subdb(&cov_def.tree_name(), elmdb_storage::DbFlags::DEFAULT).unwrap();
        let first_kv = {
            let mut cur = rw.cursor(db).unwrap();
            cur.seek_ge(&[0x01]).unwrap().map(|(k, v)| (k.into_owned(), v.into_owned()))
        };
        let (k, mut v) = first_kv.expect("at least one covering entry");
        let last = v.last_mut().expect("non-empty covering val");
        *last ^= 0xFF;
        rw.put(db, &k, &v).unwrap();
        rw.commit().unwrap();
        let corrupt_report = reg.check(&engine, None).unwrap();
        assert!(!corrupt_report.is_ok(), "check() MUST detect a drifted covering value byte-for-byte!");
    }

    // Regression H1: `additional_fields: true -> false` AND extra-only patch must preserve `row.extra`
    // identically to `ForceUnoptimizedScan` under covering `TerminalSpec::Rows { fields: None, preview_fields: Default::default() }`!
    {
        let mut f_h1 = BTreeMap::new();
        f_h1.insert("k".into(), RawField { kind: RawFieldKind::Integer, optional: false, nullable: false });
        f_h1.insert("v".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
        let mut idx_h1 = BTreeMap::new();
        idx_h1.insert(
            "by_k_cov".into(),
            RawIndex {
                kind: RawIndexKind::Value {
                    fields: vec!["k".into()],
                    unique: false,
                    store_ext_id: true,
                    include: vec!["v".into()],
                    preview_field: None,
                },
            },
        );
        let mut t_h1 = BTreeMap::new();
        t_h1.insert(
            "ExtraDoc".into(),
            RawType {
                fields: f_h1,
                indexes: idx_h1,
                additional_fields: true,
                short_code: None,
                change_order: false,
                declared_by: None,
            },
        );
        let mut s_h1 = RawSchema { types: t_h1, relations: BTreeMap::new() };
        let store_h1 = SimKvStore::new(SimKvConfig::default());
        let reg_h1 = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
        let eng_h1 = Engine::open_with_options(store_h1, SimClock::default(), reg_h1.clone() as _, false).unwrap();
        eng_h1.set_schema(&s_h1).unwrap();
        eng_h1
            .execute_batch(&[
                WireOp::Create {
                    type_name: "ExtraDoc".into(),
                    external_id: Some("ed-1".into()),
                    fields: vec![
                        ("k".into(), CanonicalValue::Int(1)),
                        ("v".into(), CanonicalValue::String("one".into())),
                        ("note".into(), CanonicalValue::String("persisted_extra".into())),
                    ],
                },
                WireOp::Create {
                    type_name: "ExtraDoc".into(),
                    external_id: Some("ed-2".into()),
                    fields: vec![
                        ("k".into(), CanonicalValue::Int(2)),
                        ("v".into(), CanonicalValue::String("two".into())),
                    ],
                },
            ])
            .unwrap();
        // Extra-only patch on `ed-2` (no declared field changed!) must update `COVERING_FLAG_HAS_EXTRA`.
        eng_h1
            .execute_batch(&[WireOp::Patch {
                target: EntityTarget::ExternalId("ed-2".into()),
                fields: vec![("added_later".into(), CanonicalValue::Int(77))],
            }])
            .unwrap();
        assert!(reg_h1.check(&eng_h1, None).unwrap().is_ok());

        // Transition `additional_fields: true -> false`: persisted `row.extra` MUST still be returned!
        s_h1.types.get_mut("ExtraDoc").unwrap().additional_fields = false;
        eng_h1.set_schema(&s_h1).unwrap();
        assert!(reg_h1.check(&eng_h1, None).unwrap().is_ok());

        let td_h1 = eng_h1.schema().type_by_name("ExtraDoc").unwrap().clone();
        let f_k = td_h1.field_by_name("k").unwrap().id;
        let p_all = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td_h1.id, include_trashed: false })),
                order: OrderSpec::Field { field: f_k, dir: OrderDir::Asc, locale: None },
                after: None,
                limit: Some(10),
            }),
            terminal: TerminalSpec::Rows { fields: None, preview_fields: Default::default() },
        });
        let opt = qe.execute_with_mode(&eng_h1, &p_all, ExecBudgets::default(), ExecMode::Optimized).unwrap();
        let ref_ =
            qe.execute_with_mode(&eng_h1, &p_all, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
        assert_eq!(opt.result, ref_.result, "H1: covering fields:None must preserve persisted row.extra");
        assert!(opt.explain.pushed_filters.iter().any(|s| s == "CoveringRows"));
        match &opt.result {
            QueryResult::Rows(rows) => {
                assert_eq!(rows.len(), 2);
                assert_eq!(rows[0].extra.get("note"), Some(&CanonicalValue::String("persisted_extra".into())));
                assert_eq!(rows[1].extra.get("added_later"), Some(&CanonicalValue::Int(77)));
            }
            other => panic!("expected Rows, got {other:?}"),
        }
    }
}

#[test]
fn stage3a_preview_fields_covering_matches_force_unoptimized_scan() {
    let mut fields = BTreeMap::new();
    fields.insert("threadId".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    fields.insert("seq".into(), RawField { kind: RawFieldKind::Integer, optional: false, nullable: false });
    fields.insert("meta".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false });
    fields.insert("text".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false });

    let mut indexes = BTreeMap::new();
    indexes.insert(
        "by_thread_seq".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["threadId".into(), "seq".into()],
                unique: false,
                store_ext_id: true,
                include: vec!["meta".into(), "text".into()],
                preview_field: Some(("text".into(), 200)),
            },
        },
    );
    let mut types = BTreeMap::new();
    types.insert(
        "Msg".into(),
        RawType { fields, indexes, additional_fields: false, short_code: None, change_order: false, declared_by: None },
    );
    let schema = RawSchema { types, relations: BTreeMap::new() };
    let store = SimKvStore::new(SimKvConfig::default());
    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let engine = Engine::open_with_options(store, SimClock::default(), reg.clone() as _, false).unwrap();
    engine.set_schema(&schema).unwrap();

    // Seed 5 varied rows: short inline, median 2 KiB with 4-byte emoji on byte boundary,
    // metadata-heavy trimmed preview, absent text, and 4 KiB blob.
    let emoji_boundary = format!("{}🦀{}", "a".repeat(198), "b".repeat(2000));
    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Msg".into(),
                external_id: Some("m1".into()),
                fields: vec![
                    ("threadId".into(), CanonicalValue::String("t1".into())),
                    ("seq".into(), CanonicalValue::Int(1)),
                    ("meta".into(), CanonicalValue::String("short".into())),
                    ("text".into(), CanonicalValue::String("brief".into())),
                ],
            },
            WireOp::Create {
                type_name: "Msg".into(),
                external_id: Some("m2".into()),
                fields: vec![
                    ("threadId".into(), CanonicalValue::String("t1".into())),
                    ("seq".into(), CanonicalValue::Int(2)),
                    ("meta".into(), CanonicalValue::String("ok".into())),
                    ("text".into(), CanonicalValue::String(emoji_boundary)),
                ],
            },
            WireOp::Create {
                type_name: "Msg".into(),
                external_id: Some("m3".into()),
                fields: vec![
                    ("threadId".into(), CanonicalValue::String("t1".into())),
                    ("seq".into(), CanonicalValue::Int(3)),
                    ("meta".into(), CanonicalValue::String("m".repeat(800))),
                    ("text".into(), CanonicalValue::String("z".repeat(4000))),
                ],
            },
            WireOp::Create {
                type_name: "Msg".into(),
                external_id: Some("m4".into()),
                fields: vec![
                    ("threadId".into(), CanonicalValue::String("t1".into())),
                    ("seq".into(), CanonicalValue::Int(4)),
                ],
            },
        ])
        .unwrap();

    let td = engine.schema().type_by_name("Msg").unwrap().clone();
    let f_thr = td.field_by_name("threadId").unwrap().id;
    let f_seq = td.field_by_name("seq").unwrap().id;
    let f_meta = td.field_by_name("meta").unwrap().id;
    let f_text = td.field_by_name("text").unwrap().id;
    let qe = QueryEngine::default();

    let mut fm = FieldMask::empty();
    fm.insert(f_seq);
    fm.insert(f_meta);
    fm.insert(f_text);

    for cap in [0u16, 40, 128, 200, 350] {
        let mut previews = BTreeMap::new();
        previews.insert(f_text, cap);
        let plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(LogicalNode::Filter {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: false })),
                    expr: FilterExpr::Eq(f_thr, CanonicalValue::String("t1".into())),
                }),
                order: OrderSpec::Field { field: f_seq, dir: OrderDir::Asc, locale: None },
                after: None,
                limit: Some(10),
            }),
            terminal: TerminalSpec::Rows { fields: Some(fm.clone()), preview_fields: previews },
        });
        let opt = qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::Optimized).unwrap();
        let ref_ =
            qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
        assert_eq!(opt.result, ref_.result, "preview_fields cap={cap} must match ForceUnoptimizedScan");
        assert!(opt.explain.pushed_filters.iter().any(|s| s == "CoveringRows"));
    }
}

#[test]
fn stage3c_hardwood_optimizer_equivalence_covering_preview_offset_and_cursor() {
    use elmdb_hardwood::HardwoodKvStore;
    use elmdb_storage::SystemClock;

    let dir = tempfile::tempdir().expect("tempdir");
    let store = HardwoodKvStore::open_with_options(dir.path(), false, None, true, None).expect("open hardwood");
    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let engine =
        Engine::open_with_options(store, SystemClock::new(), Arc::clone(&reg) as _, false).expect("open engine");

    let mut rng = SimRng::seeded(0x3C00_1111_2222_3333);
    let schema = build_oracle_schema(&mut rng);
    engine.set_schema(&schema).expect("set_schema");

    let mut ops = Vec::new();
    for i in 0..48i64 {
        ops.push(WireOp::Create {
            type_name: "Item".into(),
            external_id: Some(format!("hw-item-{i:03}")),
            fields: vec![
                ("cat".into(), CanonicalValue::String(CATS[(i as usize) % CATS.len()].into())),
                ("status".into(), CanonicalValue::String(STATUSES[(i as usize) % STATUSES.len()].into())),
                ("score".into(), if i % 7 == 0 { CanonicalValue::Null } else { CanonicalValue::Int(i * 3 - 20) }),
                (
                    "title".into(),
                    if i % 5 == 0 {
                        CanonicalValue::String(long_string((i as usize) % 3))
                    } else {
                        CanonicalValue::String(TITLES[(i as usize) % TITLES.len()].into())
                    },
                ),
            ],
        });
    }
    engine.execute_batch(&ops).expect("seed hardwood");

    let cs = engine.schema();
    let td = cs.type_by_name("Item").unwrap();
    let f_cat = td.field_by_name("cat").unwrap().id;
    let f_status = td.field_by_name("status").unwrap().id;
    let f_score = td.field_by_name("score").unwrap().id;
    let f_title = td.field_by_name("title").unwrap().id;
    let qe = QueryEngine::new(16);

    let mut fm = FieldMask::empty();
    fm.insert(f_cat);
    fm.insert(f_status);
    fm.insert(f_score);
    fm.insert(f_title);
    let mut previews = BTreeMap::new();
    previews.insert(f_title, 48u16);

    for (desc, offset) in [(false, 0u64), (false, 3), (true, 0), (true, 4)] {
        let dir = if desc { OrderDir::Desc } else { OrderDir::Asc };
        let base_filter = FilterExpr::And(vec![
            FilterExpr::Eq(f_cat, CanonicalValue::String("alpha".into())),
            FilterExpr::Eq(f_status, CanonicalValue::String("open".into())),
        ]);
        let plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(LogicalNode::Filter {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: false })),
                    expr: base_filter.clone(),
                }),
                order: OrderSpec::Field { field: f_score, dir, locale: None },
                after: (offset > 0).then_some(Cursor::Offset(offset)),
                limit: Some(4),
            }),
            terminal: TerminalSpec::Rows { fields: Some(fm.clone()), preview_fields: previews.clone() },
        });
        let opt = qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::Optimized).unwrap();
        let unopt =
            qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
        assert_eq!(opt.result, unopt.result, "hardwood covering/offset mismatch desc={desc} offset={offset}");
        assert_eq!(opt.next_cursor, unopt.next_cursor);

        // Follow keyset cursor to page 2 and verify equivalence on Hardwood!
        if let Some(cur) = opt.next_cursor {
            let plan2 = LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::OrderSlice {
                    input: Box::new(LogicalNode::Filter {
                        input: Box::new(LogicalNode::Source(SourceSpec::Type {
                            type_id: td.id,
                            include_trashed: false,
                        })),
                        expr: base_filter,
                    }),
                    order: OrderSpec::Field { field: f_score, dir, locale: None },
                    after: Some(cur),
                    limit: Some(4),
                }),
                terminal: TerminalSpec::Rows { fields: Some(fm.clone()), preview_fields: previews.clone() },
            });
            let opt2 = qe.execute_with_mode(&engine, &plan2, ExecBudgets::default(), ExecMode::Optimized).unwrap();
            let unopt2 =
                qe.execute_with_mode(&engine, &plan2, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
            assert_eq!(opt2.result, unopt2.result, "hardwood page-2 cursor mismatch desc={desc}");
        }
    }
    assert!(reg.check(&engine, None).unwrap().is_ok());
}
