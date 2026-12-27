//! What wakes a live query. After every write, each watch is compared with a fresh execution: a
//! changed answer without a rerun is a missed invalidation. Unrelated writes must not wake a watch
//! whose answer only depends on which entities exist.

use elmdb::{
    BuildPolicy, CanonicalValue, Database, EdgeDir, EntityTarget, ExecBudgets, OpenOptions, QueryAnswer, QuerySpec,
    ReadView, WatchId, WatchMode, WatchPolicy, WireOp,
};
use elmdb_sim::SimRng;
use serde_json::{Value, json};

const POLICY: WatchPolicy = WatchPolicy { mode: WatchMode::Declarative, min_gap_ms: 0, adaptive_multiplier: 0 };
const WORDS: &[&str] = &["alpha", "beta", "gamma", "alphabet", "delta", "beta gamma", "alpha beta", "Alpha"];
const DIRS: &[&str] = &["asc", "desc"];
const EDGES: &[&str] = &["out", "in", "both"];
const TYPES: &[&[&str]] = &[&["Item"], &["Item"], &["Memo"], &["Item", "Memo"]];

fn pick<T: Copy>(rng: &mut SimRng, xs: &[T]) -> T {
    xs[rng.gen_range(xs.len())]
}

fn text(v: &str) -> CanonicalValue {
    CanonicalValue::String(v.into())
}

fn ext(id: &str) -> EntityTarget {
    EntityTarget::ExternalId(id.into())
}

fn patch(id: &str, field: &str, value: CanonicalValue) -> WireOp {
    WireOp::Patch { target: ext(id), fields: vec![(field.into(), value)] }
}

fn create(ty: &str, id: &str, fields: &[(&str, CanonicalValue)]) -> WireOp {
    let fields = fields.iter().map(|(name, value)| ((*name).to_owned(), value.clone())).collect();
    WireOp::Create { type_name: ty.into(), external_id: Some(id.into()), fields }
}

fn spec(query: &Value) -> QuerySpec {
    serde_json::from_value(query.clone()).unwrap()
}

fn image(answer: &QueryAnswer) -> Value {
    json!({"body": answer.body, "next": answer.next_cursor})
}

fn fresh(db: &Database, query: &Value) -> Value {
    let answer = db.execute_query_spec(&spec(query), ExecBudgets::default());
    image(&answer.unwrap_or_else(|e| panic!("{query}: {e:?}")))
}

fn define(db: &Database, rng: &mut SimRng) {
    let mut indexes = serde_json::Map::new();
    for (name, index) in [
        ("s", json!({"kind":"value","fields":["s"]})),
        ("n", json!({"kind":"value","fields":["n"]})),
        ("grp_n", json!({"kind":"value","fields":["grp","n"],"include":["s","u"]})),
        ("rf", json!({"kind":"value","fields":["rf"]})),
        ("grp_rf", json!({"kind":"value","fields":["grp","rf","n"]})),
        ("order", json!({"kind":"order","field":"s","locale":"en"})),
        ("trigram", json!({"kind":"trigram","fields":["s","lst"]})),
    ] {
        if rng.gen_bool(2, 3) {
            indexes.insert(name.into(), index);
        }
    }
    indexes.insert("text".into(), json!({"kind":"text","fields":[["s",2],["lst",1]]}));
    indexes.insert("rank".into(), json!({"kind":"rank","relations":["links"]}));
    let on_delete = pick(rng, &["setNull", "allowDangling"]);
    // The two types keep "n" and "s" in different slots.
    let schema = json!({
        "types": {
            "Item": {"fields": {
                "s": {"type":"string","optional":true,"nullable":true},
                "n": {"type":"number","optional":true,"nullable":true},
                "grp": {"type":"string","optional":true},
                "rf": {"type":"ref","to":["Item","Memo"],"onDelete":on_delete,"optional":true,"nullable":true},
                "lst": {"type":"list","of":{"type":"string"},"optional":true},
                "u": {"type":"string","optional":true},
                "at": {"type":"timestamp","optional":true}
            }, "indexes": indexes},
            "Memo": {"fields": {
                "n": {"type":"number","optional":true,"nullable":true},
                "s": {"type":"string","optional":true,"nullable":true},
                "z": {"type":"string","optional":true}
            }, "indexes": {"n": {"kind":"value","fields":["n"]}}}
        },
        "relations": {
            "links": {"weighted": true, "endpoints":[
                {"source":"Item","target":"Item"},{"source":"Item","target":"Memo"}]},
            "parent": {"cardinality":"manyToOne","endpoints":[{"source":"Item","target":"Item"}]}
        }
    });
    db.set_schema(&serde_json::from_value(schema).unwrap()).unwrap();
}

fn some_id(rng: &mut SimRng) -> String {
    format!("i{}", rng.gen_range(14))
}

fn some_text(rng: &mut SimRng) -> CanonicalValue {
    match rng.gen_range(8) {
        0 => CanonicalValue::Null,
        // Longer than an index key keeps, so ties are settled on the row.
        1 => text(&format!("{} {}", "long".repeat(80), rng.gen_range(3))),
        _ => text(pick(rng, WORDS)),
    }
}

fn some_number(rng: &mut SimRng) -> CanonicalValue {
    match rng.gen_range(6) {
        0 => CanonicalValue::Null,
        1 => CanonicalValue::Float(1.5),
        _ => CanonicalValue::Int(rng.gen_range(6) as i64),
    }
}

/// A random predicate. Only `Item` has every field, so other sources use the shared ones.
fn predicate(rng: &mut SimRng, item: bool, depth: usize) -> Value {
    if depth > 0 && rng.gen_bool(1, 2) {
        let parts = [predicate(rng, item, depth - 1), predicate(rng, item, depth - 1)];
        return match rng.gen_range(4) {
            0 | 1 => json!({"op":"and","filters":parts}),
            2 => json!({"op":"or","filters":parts}),
            _ => json!({"op":"not","filter":parts[0]}),
        };
    }
    let word = pick(rng, WORDS);
    match rng.gen_range(if item { 15 } else { 9 }) {
        0 => json!({"op":"eq","field":"s","value":word}),
        1 => json!({"op":"in","field":"n","values":[rng.gen_range(6), 1.5]}),
        2 => json!({"op":"range","field":"n","low":[rng.gen_range(4), rng.gen_bool(1, 2)]}),
        3 => json!({"op":"startsWith","field":"s","prefix":pick(rng, &["al", "be", "long"])}),
        4 => json!({"op":"contains","field":"s","needle":pick(rng, &["pha", "eta", "LONG"])}),
        5 => json!({"op":"regex","field":"s","pattern":pick(rng, &["^alp", "gam+a", "(?i)ALPHA"])}),
        6 => json!({"op":"isNull","field":pick(rng, &["s", "n"])}),
        7 => json!({"op":"isPresent","field":pick(rng, &["s", "n"])}),
        8 => {
            let target = rng.gen_bool(1, 2).then(|| some_id(rng));
            json!({"op":"hasLink","relKinds":["links"],"dir":pick(rng, EDGES),"targetId":target})
        }
        9 => json!({"op":"eq","field":"grp","value":pick(rng, &["a", "b"])}),
        10 => json!({"op":"ne","field":"grp","value":pick(rng, &["a", "b"])}),
        11 => json!({"op":pick(rng, &["eq", "eq", "ne"]),"field":"rf","value":some_id(rng)}),
        12 => json!({"op":"eq","field":"u","value":word}),
        13 => json!({"op":"isPresent","field":"rf"}),
        _ => json!({"op":"or","filters":[
            {"op":"eq","field":"s","value":word}, {"op":"isNull","field":"s"}, {"op":"eq","field":"s","value":"beta"}
        ]}),
    }
}

fn score(rng: &mut SimRng, depth: usize) -> Value {
    let word = pick(rng, WORDS);
    match rng.gen_range(if depth == 0 { 5 } else { 7 }) {
        0 => json!({"kind":"bm25f","index":"text","query":word,"requireAll":rng.gen_bool(1, 2)}),
        1 => json!({"kind":"bm25f","index":"text","query":word,"topK":1 + rng.gen_range(3),"prefix":true}),
        2 => json!({"kind":"rankIndex","index":"rank"}),
        3 => json!({"kind":"fuzzyLabel","field":"s","query":word,"maxDistance":1 + rng.gen_range(2)}),
        4 => json!({"kind":"recencyDecay","field":"at","nowMs":1_000_000,"halfLifeMs":1000.0}),
        _ => json!({"kind":"fuse","method":pick(rng, &["rrf", "linear"]),
                    "inputs":[[score(rng, 0), 1.0],[score(rng, 0), 0.5]]}),
    }
}

fn graph(rng: &mut SimRng) -> (Value, Option<Value>) {
    let id = some_id(rng);
    let dir = pick(rng, EDGES);
    let count = || Some(json!({"kind":"count"}));
    match rng.gen_range(7) {
        0 => {
            let seeds = json!([[id, 1.0], [some_id(rng), 0.5]]);
            let step = json!({"kind":"graphPpr","relKinds":["links"],"weighted":rng.gen_bool(1, 2),"seeds":seeds,
                              "damping":0.85,"iterations":30,"tolerance":1e-9});
            (step, Some(json!({"kind":"hits"})))
        }
        // Without a terminal these return their groups.
        1 => (json!({"kind":"graphWeakComponents","relKinds":["links"]}), None),
        2 => (json!({"kind":"graphScc","relKinds":["links"]}), if rng.gen_bool(1, 2) { None } else { count() }),
        3 => (json!({"kind":"graphTopoSort","relKinds":["parent"]}), Some(json!({"kind":"ids"}))),
        4 => {
            let step = json!({"kind":"graphLeiden","relKinds":["links"],"weighted":true,"resolution":1.0,"seed":7,
                              "iterations":4});
            (step, None)
        }
        5 => (json!({"kind":"graphJaccard","relKinds":["links"],"dir":dir,"seedId":id,"topK":5}), hits()),
        _ => (json!({"kind":"graphAdamicAdar","relKinds":["links"],"dir":dir,"seedId":id,"topK":5}), hits()),
    }
}

fn hits() -> Option<Value> {
    Some(json!({"kind":"hits"}))
}

fn query(rng: &mut SimRng) -> Value {
    let trashed = rng.gen_bool(1, 6);
    let source = match rng.gen_range(8) {
        0 => json!({"kind":"types","typeNames":["Item","Memo"],"includeTrashed":trashed}),
        1 => json!({"kind":"ids","ids":[some_id(rng), some_id(rng), some_id(rng)]}),
        2 => json!({"kind":"allEntities","includeTrashed":trashed}),
        _ => json!({"kind":"type","typeName":"Item","includeTrashed":trashed}),
    };
    let mut item = source["kind"] == "type";
    let mut steps = Vec::new();
    if !item && rng.gen_bool(1, 2) {
        let names = pick(rng, TYPES);
        steps.push(json!({"kind":"ofTypes","typeNames":names}));
        item = names == ["Item"];
    }
    if rng.gen_bool(2, 3) {
        steps.push(json!({"kind":"filter","expr":predicate(rng, item, 2)}));
    }
    let terminal = match rng.gen_range(12) {
        0..=5 => {
            if rng.gen_bool(2, 3) {
                let mut order = json!({"kind":"orderSlice","dir":pick(rng, DIRS)});
                match rng.gen_range(5) {
                    0 => order["by"] = json!("entityKey"),
                    1 => order["by"] = json!("externalId"),
                    2 => (order["by"], order["field"], order["locale"]) = (json!("field"), json!("s"), json!("en")),
                    3 => (order["by"], order["field"]) = (json!("field"), json!("s")),
                    _ => (order["by"], order["field"]) = (json!("field"), json!("n")),
                }
                if rng.gen_bool(4, 5) {
                    order["limit"] = json!(1 + rng.gen_range(5));
                }
                if rng.gen_bool(1, 6) {
                    order["offset"] = json!(rng.gen_range(4));
                }
                steps.push(order);
            }
            let group = if item { pick(rng, &["grp", "n", "rf"]) } else { "n" };
            Some(match rng.gen_range(9) {
                0 => json!({"kind":"ids"}),
                1 => json!({"kind":"rows"}),
                2 => json!({"kind":"rows","fields":["n"]}),
                3 => json!({"kind":"count"}),
                4 => json!({"kind":"exists"}),
                5 => json!({"kind":"sum","field":"n"}),
                6 => json!({"kind":"minMax","field":pick(rng, &["n", "s"])}),
                7 => json!({"kind":"groupBy","field":group,"countsOnly":rng.gen_bool(1, 2)}),
                _ => json!({"kind":"degrees","relKinds":["links"],"dir":pick(rng, EDGES)}),
            })
        }
        6 | 7 if item => {
            steps.push(json!({"kind":"score","spec":score(rng, 1)}));
            if rng.gen_bool(2, 3) {
                let limit = 1 + rng.gen_range(4);
                steps.push(json!({"kind":"orderSlice","by":"score","dir":pick(rng, DIRS),"limit":limit}));
            }
            Some(json!({"kind":"hits","highlights":rng.gen_bool(1, 2)}))
        }
        6..=8 => {
            let dir = pick(rng, EDGES);
            if rng.gen_bool(3, 5) {
                let low = rng.gen_range(3);
                let kind = pick(rng, &["links", "parent"]);
                let high = low + rng.gen_range(3);
                steps.push(json!({"kind":"hops","relKinds":[kind],"dir":dir,"minHops":low,"maxHops":high}));
                if rng.gen_bool(1, 2) {
                    steps.push(json!({"kind":"ofTypes","typeNames":pick(rng, TYPES)}));
                }
                if rng.gen_bool(1, 2) {
                    steps.push(json!({"kind":"filter","expr":predicate(rng, false, 1)}));
                }
            } else {
                let to = some_id(rng);
                steps.push(json!({"kind":"shortestPath","relKinds":["links"],"dir":dir,"targetId":to,"maxHops":4}));
            }
            Some(pick(rng, &["ids", "count"]).into()).map(|kind: Value| json!({"kind":kind}))
        }
        _ => {
            let (step, terminal) = graph(rng);
            steps.push(step);
            terminal
        }
    };
    json!({"source":source,"steps":steps,"terminal":terminal})
}

fn write(rng: &mut SimRng, db: &Database) -> String {
    let id = some_id(rng);
    let mut ops = Vec::new();
    for _ in 0..1 + rng.gen_range(2) {
        ops.push(match rng.gen_range(17) {
            0 | 1 => WireOp::Upsert {
                type_name: "Item".into(),
                external_id: some_id(rng),
                fields: vec![("s".into(), some_text(rng)), ("grp".into(), text(pick(rng, &["a", "b", "c"])))],
            },
            2 => create("Memo", &some_id(rng), &[("n", some_number(rng)), ("s", some_text(rng))]),
            3 | 4 => patch(&id, "s", some_text(rng)),
            5 | 6 => patch(&id, "n", some_number(rng)),
            7 => patch(&id, "u", text(pick(rng, WORDS))),
            8 => patch(&id, "rf", text(&some_id(rng))),
            9 => patch(&id, "lst", CanonicalValue::Array(vec![text(pick(rng, WORDS)), text("beta")])),
            10 => patch(&id, "at", CanonicalValue::Timestamp { ms: 990_000 + rng.gen_range(9_000) as i64, ns: 0 }),
            11 => WireOp::Unset { target: ext(&id), fields: vec![pick(rng, &["s", "n", "u", "rf"]).into()] },
            12 => WireOp::Trash { target: ext(&id) },
            13 => WireOp::Restore { target: ext(&id) },
            14 => WireOp::Destroy { target: ext(&id) },
            15 => WireOp::Link {
                source: ext(&id),
                rel_kind: pick(rng, &["links", "links", "parent"]).into(),
                target: ext(&some_id(rng)),
                weight: None,
                info: None,
            },
            _ => WireOp::Unlink { source: ext(&id), rel_kind: Some("links".into()), target: None },
        });
    }
    // Some of these are refused, for example a write to an ID that does not exist.
    let done = db.execute_batch(&ops).is_ok();
    format!("{done} {ops:?}")
}

struct Watch {
    id: WatchId,
    query: Value,
    last: Value,
}

fn watches_match_fresh_answers(seeds: std::ops::Range<u64>, watches: usize, another_process: bool) -> usize {
    let mut changes = 0;
    for seed in seeds {
        let mut rng = SimRng::seeded(0xDE9E_0000 + seed);
        let dir = tempfile::tempdir().unwrap();
        let options = OpenOptions {
            build_policy: BuildPolicy::EagerInSchemaChange,
            unsafe_test_no_sync: !another_process,
            ..Default::default()
        };
        let db = Database::open(dir.path(), options).unwrap();
        define(&db, &mut rng);
        // The rank index answers once it has scored something, whatever the writes below leave of it.
        db.execute_batch(&[create("Item", "i0", &[])]).unwrap();
        db.flush().unwrap();
        for _ in 0..40 {
            write(&mut rng, &db);
        }
        db.flush().unwrap();
        let reader = another_process
            .then(|| Database::open(dir.path(), OpenOptions { read_only: true, ..Default::default() }).unwrap());
        let reader = reader.as_ref().unwrap_or(&db);
        let mut now = 1_000;
        let mut watches: Vec<Watch> = (0..watches)
            .map(|_| {
                let query = query(&mut rng);
                let registered = reader.register_query_watch(&spec(&query), POLICY, now);
                let (id, answer) = registered.unwrap_or_else(|e| panic!("{query}: {e:?}"));
                Watch { id, query, last: image(&answer) }
            })
            .collect();
        for step in 0..40 {
            now += 100;
            let what = match rng.gen_range(12) {
                0 => {
                    db.flush().unwrap();
                    "flush".into()
                }
                1 => {
                    let mut log = Vec::new();
                    let result = db.transact_scoped(Default::default(), || {
                        log.extend((0..3).map(|_| write(&mut rng, &db)));
                        Ok(())
                    });
                    format!("transaction {:?} {log:?}", result.is_ok())
                }
                _ => write(&mut rng, &db),
            };
            if another_process {
                reader.catch_up_cross_process(now).unwrap();
            }
            let due = reader.tick_watches(now).due_ids;
            for watch in &mut watches {
                let expected = fresh(reader, &watch.query);
                let changed = expected != watch.last;
                changes += usize::from(changed);
                if due.contains(&watch.id) {
                    let (answer, delivered) = reader.rerun_registered_watch(watch.id, now, Some(1)).unwrap();
                    assert_eq!(image(&answer.into_json()), expected, "seed {seed} step {step}: {}", watch.query);
                    assert_eq!(delivered, changed, "seed {seed} step {step}: {}", watch.query);
                } else {
                    assert!(!changed, "seed {seed} step {step} missed\n{}\nafter {what}", watch.query);
                }
                watch.last = expected;
            }
        }
    }
    changes
}

#[test]
fn no_change_is_missed_in_this_process() {
    let changes = watches_match_fresh_answers(0..4, 40, false);
    assert!(changes > 150, "only {changes} answers changed");
}

#[test]
fn no_change_is_missed_from_another_process() {
    // Fewer watches: a read-only handle maps the file again for every read.
    let changes = watches_match_fresh_answers(101..102, 8, true);
    assert!(changes > 5, "only {changes} answers changed");
}

/// Three items and a watch per query. Returns how often each watch ran for a list of writes.
fn reruns(db: &Database, queries: &[Value], writes: &[WireOp]) -> Vec<usize> {
    let mut now = 1_000_000;
    let ids: Vec<_> =
        queries.iter().map(|query| db.register_query_watch(&spec(query), POLICY, now).unwrap().0).collect();
    let mut counts = vec![0; ids.len()];
    for op in writes {
        db.execute_batch(std::slice::from_ref(op)).unwrap();
        now += 100;
        for due in db.tick_watches(now).due_ids {
            if let Some(i) = ids.iter().position(|id| *id == due) {
                counts[i] += 1;
                db.rerun_registered_watch(due, now, Some(1)).unwrap();
            }
        }
    }
    ids.into_iter().for_each(|id| {
        db.unregister_watch(id);
    });
    counts
}

#[test]
fn unrelated_fields_do_not_wake_scans_or_absent_ids() {
    let dir = tempfile::tempdir().unwrap();
    let options = OpenOptions { unsafe_test_no_sync: true, ..Default::default() };
    let db = Database::open(dir.path(), options).unwrap();
    let fields = json!({"body":{"type":"string","optional":true},"n":{"type":"number","optional":true},
                        "s":{"type":"string","optional":true}});
    db.set_schema(
        &serde_json::from_value(json!({"types":{
            "Doc":{"fields":fields},
            "Memo":{"fields":{"n":{"type":"number","optional":true},"s":{"type":"string","optional":true}}}
        },"relations":{"links":{"endpoints":[{"source":"Doc","target":"Doc"}]}}}))
        .unwrap(),
    )
    .unwrap();
    let row = |i: i64| [("n", CanonicalValue::Int(i)), ("s", text("x"))];
    db.execute_batch(&[
        create("Doc", "d1", &row(1)),
        create("Doc", "d2", &row(2)),
        create("Doc", "gone", &row(3)),
        create("Memo", "m1", &row(4)),
        WireOp::Destroy { target: ext("gone") },
    ])
    .unwrap();

    let doc = json!({"kind":"type","typeName":"Doc"});
    let both = json!({"kind":"types","typeNames":["Doc","Memo"]});
    let all = json!({"kind":"allEntities"});
    let filter = json!({"kind":"filter","expr":{"op":"eq","field":"s","value":"x"}});
    let page = |by: &str| json!({"kind":"orderSlice","by":by,"dir":"asc","limit":5});
    let by_n = json!({"kind":"orderSlice","by":"field","field":"n","dir":"asc","limit":5});
    let kind = |kind: &str| json!({"kind":kind});
    let mut scans = Vec::new();
    for source in [&doc, &both, &all] {
        for (steps, terminal) in [
            (json!([]), kind("count")),
            (json!([]), kind("exists")),
            (json!([page("entityKey")]), kind("ids")),
            (json!([page("externalId")]), kind("ids")),
            (json!([by_n]), kind("ids")),
            (json!([filter]), kind("count")),
            (json!([]), json!({"kind":"groupBy","field":"s","countsOnly":true})),
            (json!([]), json!({"kind":"sum","field":"n"})),
            (json!([]), json!({"kind":"minMax","field":"n"})),
            (json!([]), json!({"kind":"rows","fields":["n","s"]})),
        ] {
            scans.push(json!({"source":source,"steps":steps,"terminal":terminal}));
        }
    }
    let body = |i: i32| patch("d1", "body", text(&format!("text {i}")));
    let link =
        WireOp::Link { source: ext("d1"), rel_kind: "links".into(), target: ext("d2"), weight: None, info: None };
    let mut writes: Vec<_> = (0..5).map(body).collect();
    writes.push(link);
    assert_eq!(reruns(&db, &scans, &writes), vec![0; scans.len()]);
    // One membership change wakes each of them once. "exists" reruns too: it read the type.
    let trash = [WireOp::Trash { target: ext("d2") }];
    assert_eq!(reruns(&db, &scans, &trash), vec![1; scans.len()]);

    let absent = |id: &str| json!({"source":{"kind":"ids","ids":["d1",id]},"steps":[],"terminal":{"kind":"ids"}});
    let ids = [absent("later"), absent("gone")];
    assert_eq!(reruns(&db, &ids, &writes[..5]), [0, 0]);
    let mut now = 2_000_000;
    let (watch, _) = db.register_query_watch(&spec(&absent("later")), POLICY, now).unwrap();
    db.execute_batch(&[create("Memo", "later", &[])]).unwrap();
    now += 100;
    assert_eq!(db.tick_watches(now).due_ids, [watch]);
    let (_, changed) = db.rerun_registered_watch(watch, now, Some(1)).unwrap();
    assert!(changed);
}

/// The links of all rows lie in one tree. A closure watch that reads those of one row must sleep through any link between
/// two others, wherever in the tree it falls, and must not sleep through one that changes its answer.
#[test]
fn a_closure_watch_of_one_rows_links_sleeps_through_those_of_others() {
    let dir = tempfile::tempdir().unwrap();
    let options = OpenOptions { unsafe_test_no_sync: true, ..Default::default() };
    let db = Database::open(dir.path(), options).unwrap();
    db.set_schema(
        &serde_json::from_value(json!({"types":{"Doc":{"fields":{}}},"relations":{"cites":{},"near":{}}})).unwrap(),
    )
    .unwrap();
    let ids = ["d0", "d1", "d2", "d3", "d4"];
    db.execute_batch(&ids.map(|id| create("Doc", id, &[]))).unwrap();
    let link = |source: &str, kind: &str, target: &str| WireOp::Link {
        source: ext(source),
        rel_kind: kind.into(),
        target: ext(target),
        weight: None,
        info: None,
    };
    // The first and the last row have none at first, and so have both ends of the tree.
    db.execute_batch(&[link("d1", "cites", "d2"), link("d2", "near", "d3"), link("d3", "cites", "d1")]).unwrap();

    type Read<'a> = Box<dyn Fn(&Database, u64) -> Value + 'a>;
    let mut reads: Vec<(&str, String, Read)> = Vec::new();
    for id in ids {
        for (dir, name) in [(EdgeDir::Out, "out"), (EdgeDir::In, "in"), (EdgeDir::Both, "both")] {
            for kind in [None, Some("cites")] {
                let what = format!("{id} {name} {kind:?}");
                reads.push((
                    id,
                    format!("edges of {what}"),
                    Box::new(move |db, watch| {
                        let edges =
                            db.read_tracked_watch(watch, |view| view.get_edges_resolved(id, kind, dir)).unwrap().0;
                        json!(edges.iter().map(|edge| [&edge.source_id, &edge.target_id]).collect::<Vec<_>>())
                    }),
                ));
                let kinds = json!(kind.map_or(vec![], |kind| vec![kind]));
                let hops = json!({"kind":"hops","relKinds":kinds,"dir":name,"minHops":1,"maxHops":1});
                let linked = json!({"kind":"filter","expr":{"op":"hasLink","relKinds":kinds,"dir":name}});
                let none = json!({"kind":"filter","expr":{"op":"not","filter":linked["expr"]}});
                let to = json!({"kind":"filter","expr":{"op":"hasLink","relKinds":kinds,"dir":name,"targetId":"d2"}});
                for step in [hops, linked, none, to] {
                    let query = json!({"source":{"kind":"ids","ids":[id]},"steps":[step],"terminal":{"kind":"ids"}});
                    reads.push((
                        id,
                        format!("{} of {what}", query["steps"][0]),
                        Box::new(move |db, watch| {
                            let run = |view: &ReadView| view.execute_query_spec(&spec(&query), ExecBudgets::default());
                            image(&db.read_tracked_watch(watch, run).unwrap().0)
                        }),
                    ));
                }
            }
        }
    }
    let mut answers: Vec<Value> = reads.iter().enumerate().map(|(i, (_, _, read))| read(&db, i as u64)).collect();
    let (mut slept, mut answered) = (0, 0);
    for source in ids {
        for target in ids {
            for kind in ["near", "cites"] {
                let unlink =
                    WireOp::Unlink { source: ext(source), rel_kind: Some(kind.into()), target: Some(ext(target)) };
                for op in [link(source, kind, target), unlink] {
                    db.execute_batch(std::slice::from_ref(&op)).unwrap();
                    for (i, (id, what, read)) in reads.iter().enumerate() {
                        let woken = db.tracked_watch_changed(i as u64).unwrap();
                        let answer = read(&db, i as u64);
                        assert!(woken || answer == answers[i], "{what} missed {op:?}");
                        // Who asks for the links to d2 may look at them from that end, whose list is as good.
                        let is_read = |end: &str| end == *id || (what.contains("targetId") && end == "d2");
                        if !is_read(source) && !is_read(target) {
                            assert!(!woken, "{what} was woken by {op:?}");
                            slept += 1;
                        }
                        answered += usize::from(answer != answers[i]);
                        answers[i] = answer;
                    }
                }
            }
        }
    }
    assert!(slept > 1_000 && answered > 100, "{slept} slept, {answered} answers changed");
}
