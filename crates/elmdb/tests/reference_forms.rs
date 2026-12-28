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
            watch.2 = db.rerun_registered_watch(due, now, Some(1)).unwrap().0.into_json().body;
        }
        for (_, spec, seen) in &watches {
            assert_eq!(&db.execute_query_spec(spec, ExecBudgets::default()).unwrap().body, seen, "{ops:?}");
        }
    }
}

/// Every list of these IDs with up to `max` items.
fn lists_of(ids: &[&str], max: usize) -> Vec<Vec<String>> {
    let mut lists = vec![vec![]];
    let mut longest = lists.clone();
    for _ in 0..max {
        longest = longest
            .iter()
            .flat_map(|list: &Vec<String>| ids.iter().map(|id| [list.as_slice(), &[(*id).to_owned()]].concat()))
            .collect();
        lists.extend(longest.iter().cloned());
    }
    lists
}

fn fields_of(db: &Database, field: &str) -> BTreeMap<String, Value> {
    let QueryAnswerBody::Rows { rows } = run(db, json!([]), json!({"kind":"rows"})).body else { panic!("rows") };
    rows.into_iter().map(|row| (row.id, row.fields.get(field).cloned().unwrap_or(Value::Null))).collect()
}

/// Checks `eq`, `ne`, `in` and their counts for a value against what the rows show.
fn check_filters_on(db: &Database, field: &str, value: &Value, context: &str) {
    let rows = fields_of(db, field);
    let shows = |equal: bool| -> Vec<String> {
        rows.iter().filter(|(_, shown)| (*shown == value) == equal).map(|(id, _)| id.clone()).collect()
    };
    let eq = json!({"op":"eq","field":field,"value":value});
    let filters = [
        (eq.clone(), true),
        (json!({"op":"in","field":field,"values":[value]}), true),
        (json!({"op":"or","filters":[eq, eq]}), true),
        (json!({"op":"ne","field":field,"value":value}), false),
        (json!({"op":"not","filter":eq}), false),
    ];
    for (filter, equal) in filters {
        assert_eq!(matching(db, &filter), shows(equal), "{context}: {filter}");
        let count = run(db, json!([{"kind":"filter","expr":filter}]), json!({"kind":"count"})).body;
        assert_eq!(count, QueryAnswerBody::Count { count: shows(equal).len() as u64 }, "{context}: {filter}");
    }
}

#[test]
fn a_filter_on_a_list_of_references_matches_every_row_that_shows_the_list() {
    let also = json!({"kind":"value","fields":["also"]});
    let by_role = json!({"kind":"value","fields":["role","also"]});
    for indexes in [json!({}), json!({"also":also}), json!({"by_role":by_role})] {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path(), indexes.clone());
        let list = |ids: &[String]| CanonicalValue::Array(ids.iter().map(|id| text(id)).collect());
        let rows = lists_of(&["a", "b"], 3);
        let write = |prefix: &str| {
            let ops: Vec<_> = rows
                .iter()
                .enumerate()
                .map(|(i, ids)| WireOp::Create {
                    type_name: "Message".into(),
                    external_id: Some(format!("{prefix}{i:02}")),
                    fields: vec![("also".into(), list(ids)), ("role".into(), text("user"))],
                })
                .collect();
            db.execute_batch(&ops).unwrap();
        };
        db.execute_batch(&[chat("a"), chat("b"), chat("c")]).unwrap();
        write("before");
        // Rows with the bare form of `a` beside a reference to `b`, and then with the bare form of both.
        for reused in ["a", "b"] {
            db.execute_batch(&[WireOp::Destroy { target: ext(reused) }]).unwrap();
            db.execute_batch(&[chat(reused)]).unwrap();
            write(&format!("since_{reused}"));
        }
        for ids in lists_of(&["a", "b", "c", "gone"], 3) {
            check_filters_on(&db, "also", &json!(ids), &indexes.to_string());
        }
    }
}

#[test]
fn a_filter_on_a_long_list_of_references_matches_every_row_that_shows_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), json!({"also":{"kind":"value","fields":["also"]}}));
    let ids: Vec<String> = (0..12).map(|i| format!("c{i:02}")).collect();
    db.execute_batch(&ids.iter().map(|id| chat(id)).collect::<Vec<_>>()).unwrap();
    let list = |ids: &[String]| CanonicalValue::Array(ids.iter().map(|id| text(id)).collect());
    let write = |id: String, ids: &[String]| {
        let fields = vec![("also".into(), list(ids))];
        db.execute_batch(&[WireOp::Create { type_name: "Message".into(), external_id: Some(id), fields }]).unwrap();
    };
    let mut other = ids.clone();
    other.swap(0, 11);
    for (i, id) in ids.iter().enumerate() {
        write(format!("same{i:02}"), &ids);
        write(format!("short{i:02}"), &ids[..11]);
        write(format!("other{i:02}"), &other);
        if i % 3 == 0 {
            db.execute_batch(&[WireOp::Destroy { target: ext(id) }]).unwrap();
            db.execute_batch(&[chat(id)]).unwrap();
        }
    }
    for shown in [&ids[..], &ids[..11], &ids[..5], &ids[..4], &other[..], &ids[1..]] {
        check_filters_on(&db, "also", &json!(shown), "long");
    }
    let either = json!({"op":"in","field":"also","values":[ids, ids[..2], other]});
    assert_eq!(matching(&db, &either).len(), 24);
}

#[test]
fn a_filter_matches_the_references_that_a_type_or_field_returned_with() {
    let owner = |policy: &str| json!({"type":"ref","to":["Person"],"onDelete":policy});
    let ready = || OpenOptions {
        build_policy: BuildPolicy::EagerInSchemaChange,
        unsafe_test_no_sync: true,
        ..Default::default()
    };
    let person = |id: &str| WireOp::Create { type_name: "Person".into(), external_id: Some(id.into()), fields: vec![] };
    for policy in ["restrict", "setNull", "allowDangling"] {
        for indexed in [false, true] {
            for removed in ["type", "field"] {
                let context = format!("{policy}, indexed: {indexed}, removed: {removed}");
                let schema = |with_type: bool, with_fields: bool| {
                    let mut message = json!({"fields": {"title": {"type":"string","optional":true}}});
                    if with_fields {
                        message["fields"]["owner"] = owner(policy);
                        message["fields"]["owner"]["optional"] = json!(true);
                        message["fields"]["owners"] = json!({"type":"list","of":owner(policy),"optional":true});
                        if indexed {
                            message["indexes"] = json!({
                                "owner": {"kind":"value","fields":["owner"]},
                                "owners": {"kind":"value","fields":["owners"]}
                            });
                        }
                    }
                    let mut types = json!({"Person": {"fields": {}}});
                    if with_type {
                        types["Message"] = message;
                    }
                    serde_json::from_value(json!({"types": types, "relations": {}})).unwrap()
                };
                let dir = tempfile::tempdir().unwrap();
                let db = Database::open(dir.path(), ready()).unwrap();
                db.set_schema(&schema(true, true)).unwrap();
                let write = |id: &str, owner: &str| {
                    let list = CanonicalValue::Array(vec![text(owner), text("q")]);
                    let fields = vec![("owner".into(), text(owner)), ("owners".into(), list)];
                    let external_id = Some(id.into());
                    db.execute_batch(&[WireOp::Create { type_name: "Message".into(), external_id, fields }]).unwrap();
                };
                db.execute_batch(&[person("p"), person("q")]).unwrap();
                write("old", "p");
                write("other", "q");
                db.set_schema(&if removed == "type" { schema(false, false) } else { schema(true, false) }).unwrap();
                db.execute_batch(&[WireOp::Destroy { target: ext("p") }]).unwrap();
                db.set_schema(&schema(true, true)).unwrap();
                db.execute_batch(&[person("p")]).unwrap();
                write("new", "p");

                assert_eq!(matching(&db, &json!({"op":"eq","field":"owner","value":"p"})), ["new", "old"], "{context}");
                for id in ["p", "q", "gone"] {
                    check_filters_on(&db, "owner", &json!(id), &context);
                    check_filters_on(&db, "owners", &json!([id, "q"]), &context);
                }
            }
        }
    }
}

#[test]
fn a_count_of_other_references_needs_no_rows_while_no_row_has_the_bare_id() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), json!({"chat":{"kind":"value","fields":["chat"]}}));
    db.execute_batch(&[chat("a"), chat("b")]).unwrap();
    for i in 0..10 {
        db.execute_batch(&[message(&format!("m{i}"), if i < 3 { "a" } else { "b" }, i)]).unwrap();
    }
    let count = || {
        let steps = json!([{"kind":"filter","expr":{"op":"ne","field":"chat","value":"a"}}]);
        let answer = run(&db, steps, json!({"kind":"count"}));
        let explain = answer.explain.unwrap();
        (answer.body, explain["rows_scanned"].as_u64().unwrap())
    };
    assert_eq!(count(), (QueryAnswerBody::Count { count: 7 }, 0));
    db.execute_batch(&[WireOp::Destroy { target: ext("a") }]).unwrap();
    db.execute_batch(&[chat("a"), message("new", "b", 11)]).unwrap();
    assert_eq!(count().0, QueryAnswerBody::Count { count: 8 });
}

/// One page in the order by `field`, after the last row of the page before it.
fn page(db: &Database, field: &str, dir: &str, after: Option<(&str, &Value)>, limit: Option<u64>) -> Vec<String> {
    let mut order = json!({"kind":"orderSlice","by":"field","field":field,"dir":dir});
    if let Some((id, value)) = after {
        order["afterId"] = json!(id);
        order["afterValue"] = value.clone();
    }
    if let Some(limit) = limit {
        order["limit"] = json!(limit);
    }
    let QueryAnswerBody::Ids { ids } = run(db, json!([order]), json!({"kind":"ids"})).body else { panic!("ids") };
    ids
}

#[test]
fn pages_after_the_value_that_a_row_shows_have_each_row_once() {
    for indexes in layouts() {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path(), indexes.clone());
        db.execute_batch(&[chat("c"), chat("d"), message("m1", "c", 1), message("m2", "c", 2)]).unwrap();
        db.execute_batch(&[WireOp::Destroy { target: ext("c") }]).unwrap();
        db.execute_batch(&[chat("c"), message("m3", "c", 3), message("m4", "d", 4)]).unwrap();
        let mixed = CanonicalValue::Array(vec![text("c"), text("d")]);
        db.execute_batch(&[WireOp::Patch { target: ext("m2"), fields: vec![("also".into(), mixed)] }]).unwrap();
        for field in ["chat", "also"] {
            let shown = fields_of(&db, field);
            for dir in ["asc", "desc"] {
                let whole = page(&db, field, dir, None, None);
                assert_eq!(whole.len(), 4);
                let mut walked: Vec<String> = Vec::new();
                for _ in 0..whole.len() + 1 {
                    let last = walked.last().cloned();
                    walked.extend(page(&db, field, dir, last.as_ref().map(|id| (id.as_str(), &shown[id])), Some(1)));
                }
                assert_eq!(walked, whole, "{field} {dir} with {indexes}");
            }
        }
    }
}

/// The last row of a page may have changed since. Its ID and the value that it showed then still name a place.
#[test]
fn a_page_after_a_row_that_changed_takes_the_id_for_a_reference() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), json!({}));
    db.execute_batch(&[chat("c"), chat("d"), message("m1", "c", 1), message("m2", "d", 2)]).unwrap();
    db.execute_batch(&[WireOp::Patch { target: ext("m1"), fields: vec![("chat".into(), text("d"))] }]).unwrap();
    assert_eq!(page(&db, "chat", "asc", Some(("m1", &json!("c"))), None), ["m1", "m2"]);
    assert_eq!(page(&db, "chat", "asc", Some(("m1", &json!("d"))), None), ["m2"]);
}

/// The boundary of a page moves when the last row before it changes how it stores the same ID, and no other row moves.
#[test]
fn a_watch_of_a_later_page_follows_how_the_last_row_stores_its_id() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), json!({"chat":{"kind":"value","fields":["chat"]}}));
    db.execute_batch(&[chat("c"), chat("d"), message("m1", "c", 1), message("m2", "d", 2)]).unwrap();
    let policy = WatchPolicy { mode: WatchMode::Declarative, min_gap_ms: 0, adaptive_multiplier: 0 };
    let spec: QuerySpec = serde_json::from_value(json!({
        "source": {"kind":"type","typeName":"Message"},
        "steps": [{"kind":"orderSlice","by":"field","field":"chat","dir":"desc","afterId":"m1","afterValue":"c"}],
        "terminal": {"kind":"ids"}
    }))
    .unwrap();
    let ids = |body| match body {
        QueryAnswerBody::Ids { ids } => ids,
        _ => panic!("ids"),
    };
    let (watch, answer) = db.register_query_watch(&spec, policy, 1_000).unwrap();
    assert!(ids(answer.body).is_empty());
    db.execute_batch(&[WireOp::Destroy { target: ext("c") }]).unwrap();
    assert_eq!(db.tick_watches(1_010).due_ids, [watch]);
    assert_eq!(ids(db.rerun_registered_watch(watch, 1_010, Some(1)).unwrap().0.into_json().body), ["m2"]);
}

#[test]
fn a_reference_has_no_range_and_no_least_or_greatest_value() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), json!({"chat":{"kind":"value","fields":["chat"]}}));
    db.execute_batch(&[chat("c3"), chat("c1"), message("m1", "c1", 1), message("m3", "c3", 3)]).unwrap();
    let failure = |steps: Value, terminal: Value| {
        let source = json!({"kind":"type","typeName":"Message"});
        let spec = serde_json::from_value(json!({"source":source,"steps":steps,"terminal":terminal})).unwrap();
        let error = db.execute_query_spec(&spec, ExecBudgets::default()).unwrap_err();
        assert_eq!(error.code, elmdb::ErrorCode::InvalidArgument);
        error.message
    };
    let range = |field: &str, bound: Value| {
        let expr = json!({"op":"range","field":field,"low":[bound, true]});
        failure(json!([{"kind":"filter","expr":expr}]), json!({"kind":"ids"}))
    };
    let compares = "a range compares only strings, numbers, booleans and timestamps";
    assert_eq!(range("chat", json!("c1")), format!("filter on field 'chat' expects ref, got \"c1\"; {compares}"));
    assert_eq!(range("chat", json!("gone")), format!("filter on field 'chat' expects ref, got \"gone\"; {compares}"));
    let min_max = |field: &str| failure(json!([]), json!({"kind":"minMax","field":field}));
    assert_eq!(min_max("chat"), "minMax of field 'chat': a ref has no least or greatest value");
    assert_eq!(min_max("also"), "minMax of field 'also': a list of ref has no least or greatest value");
}
