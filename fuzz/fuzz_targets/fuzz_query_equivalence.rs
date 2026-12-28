#![no_main]

use std::collections::BTreeMap;
use std::sync::Arc;

use arbitrary::Arbitrary;
use elmdb_engine::{Engine, FieldMask, RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
use elmdb_projections::{BuildPolicy, ProjectionRegistry};
use elmdb_query::{
    Cursor, ExecBudgets, ExecMode, FilterExpr, LogicalNode, LogicalPlan, OrderDir, OrderSpec, QueryEngine, QueryResult,
    SourceSpec, TerminalSpec,
};
use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
use elmdb_wire::{CanonicalValue, EntityTarget, WireOp};
use libfuzzer_sys::fuzz_target;

#[derive(Debug, Arbitrary)]
struct FuzzQueryInput {
    include_trashed: bool,
    filter_kind: u8,
    cat_pick: u8,
    score_lo: i8,
    score_hi: i8,
    order_kind: u8,
    desc: bool,
    offset: u8,
    limit: Option<u8>,
    terminal_kind: u8,
    preview_cap: Option<u8>,
    rows: Vec<FuzzRow>,
}

#[derive(Debug, Arbitrary)]
struct FuzzRow {
    cat_pick: u8,
    score: Option<i8>,
    body_chars: Option<u8>,
    trashed: bool,
}

const MAX_FUZZ_ROWS: usize = 12;

fn pick_cat(v: u8) -> CanonicalValue {
    match v % 5 {
        0 => CanonicalValue::String("alpha".into()),
        1 => CanonicalValue::String("beta".into()),
        2 => CanonicalValue::String("gamma".into()),
        3 => CanonicalValue::Null,
        _ => CanonicalValue::String(format!("long_{}", "x".repeat(480))),
    }
}

fuzz_target!(|input: FuzzQueryInput| {
    let mut fields = BTreeMap::new();
    fields.insert("cat".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    fields.insert("score".into(), RawField { kind: RawFieldKind::Integer, optional: true, nullable: true });
    fields.insert("body".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    let mut indexes = BTreeMap::new();
    indexes.insert(
        "by_cat".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["cat".into()],
                unique: false,
                store_ext_id: true,
                include: vec!["score".into(), "body".into()],
                preview_field: Some(("body".into(), 32)),
            },
        },
    );
    indexes.insert(
        "by_cat_score".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["cat".into(), "score".into()],
                unique: false,
                store_ext_id: true,
                include: vec!["body".into()],
                preview_field: Some(("body".into(), 32)),
            },
        },
    );
    let mut types = BTreeMap::new();
    types.insert("Item".into(), RawType { fields, indexes, ..Default::default() });
    let raw_schema = RawSchema { types, relations: BTreeMap::new() };

    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::default();
    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let engine = Engine::open_with_options(store, clock, reg as _, false).unwrap();
    engine.set_schema(&raw_schema).unwrap();

    let mut ops = vec![
        WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("i1".into()),
            fields: vec![
                ("cat".into(), CanonicalValue::String("alpha".into())),
                ("score".into(), CanonicalValue::Int(10)),
                ("body".into(), CanonicalValue::String("short body".into())),
            ],
        },
        WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("i2".into()),
            fields: vec![
                ("cat".into(), CanonicalValue::String("beta".into())),
                ("score".into(), CanonicalValue::Int(20)),
                ("body".into(), CanonicalValue::String("long_body_".to_owned() + &"y".repeat(600))),
            ],
        },
        WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("i3".into()),
            fields: vec![("cat".into(), CanonicalValue::Null), ("score".into(), CanonicalValue::Int(-5))],
        },
        WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("i4".into()),
            fields: vec![
                ("cat".into(), CanonicalValue::String(format!("long_{}", "x".repeat(480)))),
                ("score".into(), CanonicalValue::Int(42)),
                ("body".into(), CanonicalValue::String("emoji 🚀 café boundary test".into())),
            ],
        },
        WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("trashed".into()),
            fields: vec![
                ("cat".into(), CanonicalValue::String("alpha".into())),
                ("score".into(), CanonicalValue::Int(15)),
                ("body".into(), CanonicalValue::String("in the trash".into())),
            ],
        },
        WireOp::Trash { target: EntityTarget::ExternalId("trashed".into()) },
    ];
    for (i, row) in input.rows.iter().take(MAX_FUZZ_ROWS).enumerate() {
        let id = format!("fuzz-{i}");
        let mut fields = vec![("cat".into(), pick_cat(row.cat_pick))];
        if let Some(score) = row.score {
            fields.push(("score".into(), CanonicalValue::Int(i64::from(score))));
        }
        if let Some(chars) = row.body_chars {
            let body = "aé🚀".chars().cycle().take(usize::from(chars)).collect();
            fields.push(("body".into(), CanonicalValue::String(body)));
        }
        ops.push(WireOp::Create { type_name: "Item".into(), external_id: Some(id.clone()), fields });
        if row.trashed {
            ops.push(WireOp::Trash { target: EntityTarget::ExternalId(id) });
        }
    }
    engine.execute_batch(&ops).unwrap();

    let schema = engine.schema();
    let td = schema.type_by_name("Item").unwrap();
    let f_cat = td.field_by_name("cat").unwrap().id;
    let f_score = td.field_by_name("score").unwrap().id;
    let f_body = td.field_by_name("body").unwrap().id;

    let mut node = LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: input.include_trashed });
    let expr = match input.filter_kind % 5 {
        0 => FilterExpr::Eq(f_cat, pick_cat(input.cat_pick)),
        1 => FilterExpr::Range {
            field: f_score,
            low: Some((CanonicalValue::Int(i64::from(input.score_lo)), true)),
            high: Some((CanonicalValue::Int(i64::from(input.score_hi)), true)),
        },
        2 => FilterExpr::And(vec![
            FilterExpr::Eq(f_cat, pick_cat(input.cat_pick)),
            FilterExpr::Range {
                field: f_score,
                low: Some((CanonicalValue::Int(i64::from(input.score_lo)), false)),
                high: None,
            },
        ]),
        3 => FilterExpr::IsNull(f_cat),
        _ => FilterExpr::Not(Box::new(FilterExpr::Eq(f_cat, pick_cat(input.cat_pick)))),
    };
    node = LogicalNode::Filter { input: Box::new(node), expr };

    let dir = if input.desc { OrderDir::Desc } else { OrderDir::Asc };
    let order = match input.order_kind % 3 {
        0 => OrderSpec::EntityKey(dir),
        1 => OrderSpec::Field { field: f_score, dir, locale: None },
        _ => OrderSpec::Field { field: f_cat, dir, locale: None },
    };
    let after = if input.offset % 4 == 0 { None } else { Some(Cursor::Offset(u64::from(input.offset % 4))) };
    node = LogicalNode::OrderSlice {
        input: Box::new(node),
        order,
        after,
        limit: input.limit.map(|l| u64::from(l % 8)),
    };
    let terminal = match input.terminal_kind % 6 {
        0 => TerminalSpec::Ids,
        1 => TerminalSpec::Count,
        2 => TerminalSpec::Exists,
        3 => TerminalSpec::Sum(f_score),
        4 => TerminalSpec::MinMax(f_score),
        _ => {
            let mut fm = FieldMask::empty();
            fm.insert(f_cat);
            fm.insert(f_score);
            fm.insert(f_body);
            let mut preview_fields = BTreeMap::new();
            if let Some(cap) = input.preview_cap {
                preview_fields.insert(f_body, u16::from((cap % 48) + 1));
            }
            TerminalSpec::Rows { fields: Some(fm), preview_fields }
        }
    };
    let plan = LogicalPlan::new(LogicalNode::Terminal { input: Box::new(node), terminal });

    let qe = QueryEngine::new(8);
    let opt = qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::Optimized).unwrap();
    let unopt = qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
    match (&opt.result, &unopt.result) {
        (QueryResult::Sum(a), QueryResult::Sum(b)) => assert!((a - b).abs() <= 1e-9),
        (a, b) => assert_eq!(a, b),
    }
});
