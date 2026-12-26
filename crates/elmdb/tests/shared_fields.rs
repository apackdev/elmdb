//! A field that several types declare is one field to a query, whatever slot each type stores it in.
//!
//! Slots come from the order in which fields were added, so the same schema has other slots after
//! an upgrade than in a new or restored database. Every answer here is compared across layouts,
//! with and without indexes, and against live watches.

use elmdb::{
    BuildPolicy, CanonicalValue, Database, EntityTarget, ErrorCode, ExecBudgets, OpenOptions, QuerySpec, Schema,
    WatchMode, WatchPolicy, WireOp,
};
use serde_json::{Value, json};

fn schema(padding: bool, indexed: bool) -> Schema {
    let shared = json!({
        "status": {"type":"enum","values":["open","done"],"optional":true},
        "n": {"type":"number","optional":true,"nullable":true},
        "at": {"type":"timestamp","optional":true},
        "title": {"type":"string","optional":true},
        "tags": {"type":"list","of":{"type":"string"},"optional":true},
        "owner": {"type":"ref","to":["Task"],"onDelete":"setNull","optional":true,"nullable":true},
        "mixed": {"type":"string","optional":true}
    });
    let mut note = shared.clone();
    note["status"]["values"] = json!(["open", "archived"]);
    note["owner"] = json!({"type":"ref","to":["Task","Note"],"onDelete":"allowDangling","optional":true});
    note["mixed"] = json!({"type":"number","optional":true});
    if padding {
        // Field IDs follow the names of a new type, so this moves every shared slot but one kind.
        note["aa"] = json!({"type":"string","optional":true});
        note["b"] = json!({"type":"string","optional":true});
    }
    let indexes = if indexed {
        json!({"s":{"kind":"value","fields":["status"]},"n":{"kind":"value","fields":["n"]},
               "t":{"kind":"order","field":"title","locale":"en"},"g":{"kind":"trigram","fields":["title"]}})
    } else {
        json!({})
    };
    serde_json::from_value(json!({
        "types": {
            "Task": {"fields": shared, "indexes": indexes},
            "Note": {"fields": note, "indexes": indexes},
            "Other": {"fields": {"body": {"type":"string","optional":true}}}
        },
        "relations": {"links": {"endpoints": [
            {"source":"Task","target":"Note"}, {"source":"Task","target":"Task"}, {"source":"Note","target":"Other"}
        ]}}
    }))
    .unwrap()
}

fn text(v: &str) -> CanonicalValue {
    CanonicalValue::String(v.into())
}

fn id(v: &str) -> EntityTarget {
    EntityTarget::ExternalId(v.into())
}

fn open(dir: &std::path::Path, padding: bool, indexed: bool) -> Database {
    let options =
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, unsafe_test_no_sync: true, ..Default::default() };
    let db = Database::open(dir, options).unwrap();
    db.set_schema(&schema(padding, indexed)).unwrap();
    let mut ops = Vec::new();
    for i in 0..12i64 {
        let note = i % 3 == 0;
        let mut fields = vec![
            ("title".to_owned(), text(["Alpha", "beta", "alpha two", "Gamma"][i as usize % 4])),
            ("at".into(), CanonicalValue::Timestamp { ms: 1_000 * i, ns: 0 }),
            ("mixed".into(), if note { CanonicalValue::Int(i) } else { text("m") }),
        ];
        if i % 4 != 1 {
            let other = if note { "archived" } else { "done" };
            fields.push(("status".into(), text(if i % 2 == 0 { "open" } else { other })));
        }
        if i != 7 {
            fields.push(("n".into(), CanonicalValue::Int(i % 5)));
        }
        if i % 5 == 0 {
            fields.push(("tags".into(), CanonicalValue::Array(vec![text("x"), text("alphabet")])));
        }
        ops.push(WireOp::Create {
            type_name: if note { "Note" } else { "Task" }.into(),
            external_id: Some(format!("e{i:02}")),
            fields,
        });
    }
    ops.push(WireOp::Create {
        type_name: "Other".into(),
        external_id: Some("other".into()),
        fields: vec![("body".into(), text("open"))],
    });
    for i in [1, 2, 3, 6] {
        ops.push(WireOp::Patch { target: id(&format!("e{i:02}")), fields: vec![("owner".into(), text("e04"))] });
    }
    for (a, b) in [("e01", "e03"), ("e01", "e02"), ("e02", "e06"), ("e03", "other")] {
        ops.push(WireOp::Link { source: id(a), rel_kind: "links".into(), target: id(b), weight: None, info: None });
    }
    db.execute_batch(&ops).unwrap();
    db
}

fn spec(source: &Value, steps: Value, terminal: &Value) -> QuerySpec {
    serde_json::from_value(json!({"source":source,"steps":steps,"terminal":terminal})).unwrap()
}

fn sources() -> Vec<(Value, Vec<Value>)> {
    let hops = json!({"kind":"hops","relKinds":["links"],"dir":"both","minHops":0,"maxHops":2});
    vec![
        (json!({"kind":"types","typeNames":["Task","Note"]}), vec![]),
        (json!({"kind":"types","typeNames":["Note","Task","Other"],"includeTrashed":true}), vec![]),
        (json!({"kind":"allEntities"}), vec![]),
        (json!({"kind":"ids","ids":["e09","e00","e01","missing","other","e02","e01","e03"]}), vec![]),
        (json!({"kind":"ids","ids":["e01"]}), vec![hops.clone()]),
        (json!({"kind":"type","typeName":"Task"}), vec![hops]),
    ]
}

fn operations() -> Vec<(Vec<Value>, Value)> {
    let filter = |expr: Value| vec![json!({"kind":"filter","expr":expr})];
    let order = |extra: Value| {
        let mut step = json!({"kind":"orderSlice","by":"field","dir":"asc"});
        step.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        vec![step]
    };
    let ids = json!({"kind":"ids"});
    let mut all: Vec<(Vec<Value>, Value)> = [
        json!({"op":"eq","field":"status","value":"open"}),
        json!({"op":"ne","field":"status","value":"open"}),
        json!({"op":"in","field":"status","values":["done","archived"]}),
        json!({"op":"eq","field":"status","value":null}),
        json!({"op":"isNull","field":"n"}),
        json!({"op":"isPresent","field":"status"}),
        json!({"op":"range","field":"n","low":[1,true],"high":[3,false]}),
        json!({"op":"range","field":"at","low":[3000,false]}),
        json!({"op":"eq","field":"owner","value":"e04"}),
        json!({"op":"startsWith","field":"title","prefix":"al"}),
        json!({"op":"contains","field":"title","needle":"ALPHA"}),
        json!({"op":"contains","field":"tags","needle":"alph"}),
        json!({"op":"regex","field":"title","pattern":"^(b|G)"}),
        json!({"op":"not","filter":{"op":"or","filters":[
            {"op":"eq","field":"status","value":"open"},{"op":"range","field":"n","high":[1,true]}]}}),
    ]
    .into_iter()
    .map(|expr| (filter(expr), ids.clone()))
    .collect();
    for extra in [
        json!({"field":"n"}),
        json!({"field":"n","dir":"desc","limit":4}),
        json!({"field":"title","locale":"en","limit":5}),
        json!({"field":"at","dir":"desc","offset":2,"limit":3}),
    ] {
        all.push((order(extra), ids.clone()));
    }
    for score in [
        json!({"kind":"fuzzyLabel","field":"title","query":"alpha","maxDistance":1}),
        json!({"kind":"recencyDecay","field":"at","nowMs":20_000,"halfLifeMs":5_000.0}),
    ] {
        let page = json!({"kind":"orderSlice","by":"score","dir":"desc","limit":5});
        all.push((vec![json!({"kind":"score","spec":score}), page], json!({"kind":"hits","fields":["title","n"]})));
    }
    for terminal in [
        json!({"kind":"sum","field":"n"}),
        json!({"kind":"minMax","field":"at"}),
        json!({"kind":"groupBy","field":"status","countsOnly":true}),
        json!({"kind":"groupBy","field":"owner","countsOnly":false}),
        json!({"kind":"rows","fields":["title","status","at"],"previewFields":{"title":3}}),
        json!({"kind":"rows"}),
    ] {
        all.push((vec![], terminal));
    }
    all
}

fn answer(db: &Database, spec: &QuerySpec) -> Value {
    let result = db.execute_query_spec(spec, ExecBudgets::default());
    let answer = result.unwrap_or_else(|e| panic!("{}: {e:?}", serde_json::to_string(spec).unwrap()));
    serde_json::to_value(answer.body).unwrap()
}

#[test]
fn answers_do_not_depend_on_field_slots_or_indexes() {
    let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
    let dbs: Vec<_> = (0..4).map(|i| open(dirs[i].path(), i & 1 != 0, i & 2 != 0)).collect();
    let slot = |db: &Database, ty: &str| {
        let schema = db.schema().unwrap();
        schema.type_by_name(ty).unwrap().field_by_name("status").unwrap().id
    };
    assert_eq!(slot(&dbs[0], "Task"), slot(&dbs[0], "Note"), "the reference layout has equal slots");
    assert_ne!(slot(&dbs[1], "Task"), slot(&dbs[1], "Note"), "the padded layout has different slots");

    let mut answers = 0;
    for (source, prefix) in sources() {
        for (steps, terminal) in operations() {
            let steps: Vec<Value> = prefix.iter().cloned().chain(steps).collect();
            let spec = spec(&source, json!(steps), &terminal);
            let expected = answer(&dbs[0], &spec);
            answers += usize::from(!expected.to_string().contains("[]"));
            for (i, db) in dbs.iter().enumerate().skip(1) {
                assert_eq!(answer(db, &spec), expected, "layout {i}: {}", serde_json::to_string(&spec).unwrap());
            }
        }
    }
    assert!(answers > 120, "only {answers} queries matched anything");
}

#[test]
fn ordered_pages_resume_over_different_slots() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), true, true);
    let source = json!({"kind":"types","typeNames":["Task","Note"]});
    let mut step = json!({"kind":"orderSlice","by":"field","field":"n","dir":"desc"});
    let run = |step: &Value| {
        let answer =
            db.execute_query_spec(&spec(&source, json!([step]), &json!({"kind":"ids"})), ExecBudgets::default());
        let answer = answer.unwrap();
        let elmdb::QueryAnswerBody::Ids { ids } = answer.body else { panic!() };
        (ids, answer.next_cursor)
    };
    let all = run(&step).0;
    assert_eq!(all.len(), 12);
    step["limit"] = json!(5);
    let mut paged = Vec::new();
    loop {
        let (ids, next) = run(&step);
        if ids.is_empty() {
            break;
        }
        paged.extend(ids);
        let Some(token) = next else { break };
        step["afterCursor"] = json!(token);
    }
    assert_eq!(paged, all);
}

#[test]
fn kinds_that_differ_are_rejected_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), true, false);
    for source in [json!({"kind":"types","typeNames":["Task","Note"]}), json!({"kind":"allEntities"})] {
        let steps = json!([{"kind":"filter","expr":{"op":"eq","field":"mixed","value":"m"}}]);
        let err =
            db.execute_query_spec(&spec(&source, steps, &json!({"kind":"ids"})), ExecBudgets::default()).unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidArgument);
        for part in ["'mixed'", "string on type 'Task'", "number on type 'Note'"] {
            assert!(err.message.contains(part), "{part} missing from: {}", err.message);
        }
    }
    // The same name is unambiguous once the scope holds one kind.
    let source = json!({"kind":"types","typeNames":["Task","Other"]});
    let steps = json!([{"kind":"filter","expr":{"op":"eq","field":"mixed","value":"m"}}]);
    assert_eq!(answer(&db, &spec(&source, steps, &json!({"kind":"count"}))), json!({"kind":"count","count":8}));
}

#[test]
fn watches_follow_shared_fields_in_every_slot() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), true, true);
    let policy = WatchPolicy { mode: WatchMode::Declarative, min_gap_ms: 0, adaptive_multiplier: 0 };
    let mut now = 1_000;
    let mut watches = Vec::new();
    for (source, prefix) in sources() {
        for (steps, terminal) in operations() {
            let steps: Vec<Value> = prefix.iter().cloned().chain(steps).collect();
            let spec = spec(&source, json!(steps), &terminal);
            let (id, first) = db.register_query_watch(&spec, policy, now).unwrap();
            watches.push((id, spec, serde_json::to_value(first.body).unwrap()));
        }
    }
    let set = |i: &str, field: &str, value| WireOp::Patch { target: id(i), fields: vec![(field.into(), value)] };
    let mut changed = 0;
    for write in [
        set("e00", "status", text("archived")),
        set("e02", "status", text("done")),
        set("e03", "n", CanonicalValue::Int(4)),
        set("e01", "title", text("Alphb")),
        set("e06", "title", text("zzz")),
        set("e09", "at", CanonicalValue::Timestamp { ms: 99_000, ns: 0 }),
        set("e03", "owner", text("e05")),
        set("e03", "tags", CanonicalValue::Array(vec![text("alpha")])),
        WireOp::Unset { target: id("e00"), fields: vec!["n".into()] },
        WireOp::Trash { target: id("e02") },
        WireOp::Destroy { target: id("e03") },
        WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("missing".into()),
            fields: vec![("status".into(), text("open")), ("n".into(), CanonicalValue::Int(2))],
        },
    ] {
        db.execute_batch(std::slice::from_ref(&write)).unwrap();
        now += 100;
        let due = db.tick_watches(now).due_ids;
        for (watch, spec, last) in &mut watches {
            let fresh = answer(&db, spec);
            if fresh != *last {
                changed += 1;
                assert!(due.contains(watch), "{write:?} missed {}", serde_json::to_string(spec).unwrap());
            }
            if due.contains(watch) {
                db.rerun_registered_watch(*watch, now, Some(1)).unwrap();
            }
            *last = fresh;
        }
    }
    assert!(changed > 100, "only {changed} answers changed");
}
