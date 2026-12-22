//! A reference reads as its target's ID, and filters and groups must agree with what a row shows.
//!
//! When the target of an `allowDangling` field is destroyed, its referrers keep the bare ID. If a new
//! entity then takes that ID, old and new referrers show the same ID but store it differently.

use elmdb::{
    BuildPolicy, CanonicalValue, Database, EntityTarget, ExecBudgets, OpenOptions, QueryAnswer, QueryAnswerBody,
    QuerySpec, WatchMode, WatchPolicy, WireOp,
};
use elmdb_sim::SimRng;
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn open(dir: &std::path::Path, indexes: Value) -> Database {
    let options =
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, unsafe_test_no_sync: true, ..Default::default() };
    let db = Database::open(dir, options).unwrap();
    let schema = json!({
        "types": {
            "Chat": {"fields": {"title": {"type":"string","optional":true}}},
            "Message": {"fields": {
                "chat": {"type":"ref","to":["Chat"],"onDelete":"allowDangling","optional":true,"nullable":true},
                "also": {"type":"list","of":{"type":"ref","to":["Chat"],"onDelete":"allowDangling"},"optional":true},
                "at": {"type":"number","optional":true},
                "role": {"type":"string","optional":true}
            }, "indexes": indexes}
        },
        "relations": {}
    });
    db.set_schema(&serde_json::from_value(schema).unwrap()).unwrap();
    db
}

fn text(v: &str) -> CanonicalValue {
    CanonicalValue::String(v.into())
}

fn ext(id: &str) -> EntityTarget {
    EntityTarget::ExternalId(id.into())
}

fn chat(id: &str) -> WireOp {
    WireOp::Create { type_name: "Chat".into(), external_id: Some(id.into()), fields: vec![] }
}

fn message(id: &str, chat: &str, at: i64) -> WireOp {
    WireOp::Create {
        type_name: "Message".into(),
        external_id: Some(id.into()),
        fields: vec![
            ("chat".into(), text(chat)),
            ("also".into(), CanonicalValue::Array(vec![text(chat)])),
            ("at".into(), CanonicalValue::Int(at)),
            ("role".into(), text("user")),
        ],
    }
}

fn run(db: &Database, steps: Value, terminal: Value) -> QueryAnswer {
    let spec: QuerySpec = serde_json::from_value(json!({
        "source": {"kind":"type","typeName":"Message"}, "steps": steps, "terminal": terminal, "explain": true
    }))
    .unwrap();
    db.execute_query_spec(&spec, ExecBudgets::default()).unwrap()
}

fn matching(db: &Database, filter: &Value) -> Vec<String> {
    let steps = json!([{"kind":"filter","expr":filter}, {"kind":"orderSlice","by":"externalId","dir":"asc"}]);
    let QueryAnswerBody::Ids { ids } = run(db, steps, json!({"kind":"ids"})).body else { panic!("ids") };
    ids
}

/// The chat that each message shows, by message ID.
fn shown(db: &Database) -> BTreeMap<String, Value> {
    let QueryAnswerBody::Rows { rows } = run(db, json!([]), json!({"kind":"rows"})).body else { panic!("rows") };
    rows.into_iter().map(|row| (row.id, row.fields.get("chat").cloned().unwrap_or(Value::Null))).collect()
}

fn layouts() -> [Value; 4] {
    let chat = json!({"kind":"value","fields":["chat"]});
    let by_time = json!({"kind":"value","fields":["chat","at"]});
    let by_role = json!({"kind":"value","fields":["role","chat"]});
    [
        json!({}),
        json!({"chat":chat}),
        json!({"by_time":by_time}),
        json!({"chat":chat,"by_time":by_time,"by_role":by_role}),
    ]
}

#[test]
fn filters_and_groups_agree_with_the_id_that_a_row_shows() {
    for (seed, indexes) in layouts().into_iter().enumerate() {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path(), indexes);
        let mut rng = SimRng::seeded(seed as u64);
        let mut reused = 0;
        let mut rows = BTreeMap::new();
        for step in 0..160 {
            let id = format!("c{}", rng.gen_range(4));
            let target = format!("m{}", rng.gen_range(12));
            let op = match rng.gen_range(6) {
                0 | 1 => chat(&id),
                2 => WireOp::Destroy { target: ext(&id) },
                3 => WireOp::Patch { target: ext(&target), fields: vec![("chat".into(), CanonicalValue::Null)] },
                4 => WireOp::Patch { target: ext(&target), fields: vec![("chat".into(), text(&id))] },
                _ => message(&target, &id, step),
            };
            let creates_chat = matches!(op, WireOp::Create { ref type_name, .. } if type_name == "Chat");
            let was_shown = rows.values().any(|chat| *chat == id);
            // Refused when the target is missing or the ID is taken.
            let done = db.execute_batch(&[op]).is_ok();
            reused += usize::from(done && creates_chat && was_shown);

            rows = shown(&db);
            let ids = |keep: &dyn Fn(&Value) -> bool| -> Vec<String> {
                rows.iter().filter(|(_, chat)| keep(chat)).map(|(id, _)| id.clone()).collect()
            };
            for id in ["c0", "c1", "c2"] {
                let is = |chat: &Value| chat == id;
                let role = json!({"op":"eq","field":"role","value":"user"});
                let eq = json!({"op":"eq","field":"chat","value":id});
                assert_eq!(matching(&db, &eq), ids(&is), "step {step} {id}");
                assert_eq!(matching(&db, &json!({"op":"and","filters":[role, eq]})), ids(&is), "step {step} {id}");
                let count = run(&db, json!([{"kind":"filter","expr":eq}]), json!({"kind":"count"}));
                assert_eq!(count.body, QueryAnswerBody::Count { count: ids(&is).len() as u64 }, "step {step} {id}");
                assert_eq!(matching(&db, &json!({"op":"not","filter":eq})), ids(&|c| !is(c)), "step {step} {id}");
                assert_eq!(
                    matching(&db, &json!({"op":"ne","field":"chat","value":id})),
                    ids(&|c| !is(c)),
                    "step {step} {id}"
                );
                assert_eq!(
                    matching(&db, &json!({"op":"in","field":"chat","values":[id, "c3", null]})),
                    ids(&|c| is(c) || c == "c3" || c.is_null()),
                    "step {step} {id}"
                );
                let ordered = run(
                    &db,
                    json!([{"kind":"filter","expr":eq}, {"kind":"orderSlice","by":"field","field":"at","dir":"desc","limit":3}]),
                    json!({"kind":"ids"}),
                );
                let QueryAnswerBody::Ids { ids: page } = ordered.body else { panic!("ids") };
                assert_eq!(page.len(), ids(&is).len().min(3), "step {step} {id}");
            }

            let mut expected: BTreeMap<String, Vec<String>> = BTreeMap::new();
            for (id, chat) in &rows {
                expected.entry(chat.to_string()).or_default().push(id.clone());
            }
            let groups = run(&db, json!([]), json!({"kind":"groupBy","field":"chat","countsOnly":false}));
            let QueryAnswerBody::Groups { groups } = groups.body else { panic!("groups") };
            let order: Vec<Value> = groups.iter().map(|(chat, _)| chat.clone()).collect();
            assert_eq!(groups.len(), expected.len(), "step {step}: {groups:?}");
            for (chat, mut members) in groups {
                members.sort();
                assert_eq!(expected[&chat.to_string()], members, "step {step} {chat}");
            }
            let counts = run(&db, json!([]), json!({"kind":"groupBy","field":"chat","countsOnly":true}));
            let QueryAnswerBody::GroupCounts { groups } = counts.body else { panic!("counts") };
            assert_eq!(groups.iter().map(|(chat, _)| chat.clone()).collect::<Vec<_>>(), order, "step {step}");
            for (chat, n) in groups {
                assert_eq!(expected[&chat.to_string()].len() as u64, n, "step {step} {chat}");
            }
        }
        assert!(reused > 3, "an ID that messages still show was reused {reused} times");
    }
}

#[test]
fn both_forms_of_a_list_of_references_share_a_group() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), json!({}));
    db.execute_batch(&[chat("c"), message("old", "c", 1)]).unwrap();
    db.execute_batch(&[WireOp::Destroy { target: ext("c") }]).unwrap();
    db.execute_batch(&[chat("c"), message("new", "c", 2)]).unwrap();
    let counts = run(&db, json!([]), json!({"kind":"groupBy","field":"also","countsOnly":true}));
    assert_eq!(counts.body, QueryAnswerBody::GroupCounts { groups: vec![(json!(["c"]), 2)] });
}

#[test]
fn an_id_that_was_never_reused_keeps_the_compound_index_and_the_count_pushdown() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(
        dir.path(),
        json!({"chat":{"kind":"value","fields":["chat"]},"by_time":{"kind":"value","fields":["chat","at"]}}),
    );
    db.execute_batch(&[chat("a"), chat("b")]).unwrap();
    for i in 0..40 {
        db.execute_batch(&[message(&format!("m{i:02}"), if i % 2 == 0 { "a" } else { "b" }, i)]).unwrap();
    }
    let latest = json!([
        {"kind":"filter","expr":{"op":"eq","field":"chat","value":"a"}},
        {"kind":"orderSlice","by":"field","field":"at","dir":"desc","limit":2}
    ]);
    let check = |pushed: bool, latest_ids: &[&str], count: u64| {
        let page = run(&db, latest.clone(), json!({"kind":"ids"}));
        assert_eq!(json!(page.body), json!({"kind":"ids","ids":latest_ids}));
        let explain = page.explain.unwrap();
        assert_eq!(explain["order_pushdown"].is_string(), pushed, "{explain}");
        let filter = json!([latest[0]]);
        let answer = run(&db, filter, json!({"kind":"count"}));
        assert_eq!(answer.body, QueryAnswerBody::Count { count });
        let path = answer.explain.unwrap()["access_path"].as_str().unwrap().to_owned();
        assert_eq!(path == "O1CountPushdown(chat)", pushed, "{path}");
    };
    check(true, &["m38", "m36"], 20);
    // Another chat with bare references does not matter.
    db.execute_batch(&[WireOp::Destroy { target: ext("b") }]).unwrap();
    check(true, &["m38", "m36"], 20);
    db.execute_batch(&[WireOp::Destroy { target: ext("a") }]).unwrap();
    db.execute_batch(&[chat("a"), message("new", "a", 37)]).unwrap();
    check(false, &["m38", "new"], 21);
}

#[test]
fn a_watch_follows_an_id_through_removal_and_reuse() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), json!({"chat":{"kind":"value","fields":["chat"]}}));
    db.execute_batch(&[chat("c"), chat("d"), message("m1", "c", 1)]).unwrap();
    let policy = WatchPolicy { mode: WatchMode::Declarative, min_gap_ms: 0, adaptive_multiplier: 0 };
    let queries = [
        json!({"source":{"kind":"type","typeName":"Message"},
               "steps":[{"kind":"filter","expr":{"op":"eq","field":"chat","value":"c"}}],"terminal":{"kind":"ids"}}),
        json!({"source":{"kind":"type","typeName":"Message"},"steps":[],
               "terminal":{"kind":"groupBy","field":"chat","countsOnly":true}}),
    ];
    let mut now = 1_000;
    let mut watches: Vec<_> = queries
        .iter()
        .map(|query| {
            let spec: QuerySpec = serde_json::from_value(query.clone()).unwrap();
            let (id, answer) = db.register_query_watch(&spec, policy, now).unwrap();
            (id, spec, answer.body)
        })
        .collect();
    for ops in [
        vec![WireOp::Destroy { target: ext("c") }],
        vec![chat("c")],
        vec![message("m2", "c", 2)],
        vec![message("m3", "d", 3)],
        vec![WireOp::Patch { target: ext("m1"), fields: vec![("chat".into(), text("d"))] }],
        vec![WireOp::Destroy { target: ext("c") }],
    ] {
        db.execute_batch(&ops).unwrap();
        now += 10;
        for due in db.tick_watches(now).due_ids {
            let watch = watches.iter_mut().find(|(id, ..)| *id == due).unwrap();
            watch.2 = db.rerun_registered_watch(due, now, 1).unwrap().0.into_json().body;
        }
        for (_, spec, seen) in &watches {
            assert_eq!(&db.execute_query_spec(spec, ExecBudgets::default()).unwrap().body, seen, "{ops:?}");
        }
    }
}
