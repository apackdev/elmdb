//! A sync fails and the recovery after it loses commits that this database handle made or has read. From then on it
//! must go by what is there, not by what it remembers.
//!
//! `cfg(unix)` because the tests write the lock file and the journal while they are open.

#![cfg(unix)]

use std::collections::HashMap;
use std::path::Path;

use elmdb::{
    BuildPolicy, CanonicalValue, Database, EntityTarget, ErrorCode, ExecBudgets, OpenOptions, QuerySpec, Schema,
    WatchId, WatchMode, WatchPolicy, WireOp,
};
use elmdb_sim::SimRng;
use serde_json::{Value, json};

#[path = "../../elmdb-hardwood/tests/support/lose.rs"]
mod lose;
use lose::lose;

const POLICY: WatchPolicy = WatchPolicy { mode: WatchMode::Declarative, min_gap_ms: 0, adaptive_multiplier: 0 };

fn open(dir: &Path) -> Database {
    let options = OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() };
    Database::open(dir, options).unwrap()
}

/// `Note` and the types in `more`, which all have a `title` and the indexes in `indexes`.
fn schema(more: &[&str], indexes: &Value) -> Schema {
    let types: serde_json::Map<String, Value> = std::iter::once(&"Note")
        .chain(more)
        .map(|name| {
            let title = json!({"type": "string", "optional": true});
            ((*name).to_owned(), json!({"fields": {"title": title}, "indexes": indexes}))
        })
        .collect();
    serde_json::from_value(json!({"types": types, "relations": {}})).unwrap()
}

fn create(ty: &str, id: &str, title: &str) -> WireOp {
    let fields = vec![("title".into(), CanonicalValue::String(title.into()))];
    WireOp::Create { type_name: ty.into(), external_id: Some(id.into()), fields }
}

fn all(ty: &str) -> QuerySpec {
    let query = json!({"source": {"kind": "type", "typeName": ty}, "steps": [], "terminal": {"kind": "ids"}});
    serde_json::from_value(query).unwrap()
}

fn answer(db: &Database, query: &QuerySpec) -> Value {
    match db.execute_query_spec(query, ExecBudgets::default()) {
        Ok(answer) => json!(answer.body),
        Err(err) => json!(format!("{:?}", err.code)),
    }
}

/// A database with one durable note, open twice.
fn opened_twice(dir: &Path) -> (Database, Database) {
    let db = open(dir);
    db.set_schema(&schema(&[], &json!({}))).unwrap();
    db.execute_batch(&[create("Note", "kept", "a")]).unwrap();
    db.close().unwrap();
    let db = open(dir);
    db.execute_batch(&[create("Note", "kept too", "b")]).unwrap();
    db.sync().unwrap();
    (db, open(dir))
}

#[test]
fn a_schema_that_was_lost_is_not_written_by() {
    let dir = tempfile::tempdir().unwrap();
    let (db, other) = opened_twice(dir.path());
    lose(dir.path(), || {
        db.set_schema(&schema(&["Task"], &json!({}))).unwrap();
        db.execute_batch(&[create("Task", "lost", "c")]).unwrap();
    });
    assert!(other.get_row("lost").unwrap().is_none());

    let refused = db.execute_batch(&[create("Task", "t", "d")]).unwrap_err();
    assert_eq!(refused.code, ErrorCode::UnknownType, "{refused:?}");
    db.execute_batch(&[create("Note", "n", "e")]).unwrap();
    assert!(db.schema().unwrap().type_by_name("Task").is_none());
    assert_eq!(answer(&db, &all("Note")), answer(&other, &all("Note")));
    assert_eq!(answer(&db, &all("Task")), json!("UnknownType"));
    for db in [db, other] {
        db.close().unwrap();
    }
}

#[test]
fn a_schema_made_after_a_loss_is_not_taken_for_the_lost_one() {
    let dir = tempfile::tempdir().unwrap();
    let (db, other) = opened_twice(dir.path());
    lose(dir.path(), || {
        db.set_schema(&schema(&["Task"], &json!({}))).unwrap();
        db.execute_batch(&[create("Task", "lost", "c")]).unwrap();
    });
    other.set_schema(&schema(&["Event"], &json!({}))).unwrap();
    other.execute_batch(&[create("Event", "e", "f")]).unwrap();

    assert_eq!(db.get_row("e").unwrap().unwrap().type_name, "Event");
    assert_eq!(answer(&db, &all("Event")), answer(&other, &all("Event")));
    assert_eq!(answer(&db, &all("Task")), json!("UnknownType"));
    for db in [db, other] {
        db.close().unwrap();
    }
}

/// Runs what is due until nothing is, and returns how often that was.
fn settle(db: &Database, id: WatchId, now: &mut u64) -> usize {
    for runs in 0..5 {
        *now += 100;
        if db.tick_watches(*now).due_ids.is_empty() {
            return runs;
        }
        db.rerun_registered_watch(id, *now, Some(1)).unwrap();
    }
    panic!("the watch never settles");
}

#[test]
fn a_watch_hears_that_what_it_read_was_lost_and_then_settles() {
    type Change<'a> = &'a dyn Fn(&Database);
    let lost: [(&str, Change<'_>); 3] = [
        ("a row", &|_| ()),
        ("a schema", &|db| drop(db.set_schema(&schema(&["Task"], &json!({}))).unwrap())),
        ("maintenance", &|db| db.rebuild(None).unwrap()),
    ];
    for (what, lose_more) in lost {
        let dir = tempfile::tempdir().unwrap();
        let (db, other) = opened_twice(dir.path());
        let mut now = 1_000;
        let (id, first) = db.register_query_watch(&all("Note"), POLICY, now).unwrap();
        lose(dir.path(), || {
            lose_more(&db);
            db.execute_batch(&[create("Note", "lost", "c")]).unwrap();
            assert!(settle(&db, id, &mut now) > 0, "{what}");
        });
        assert!(other.get_row("lost").unwrap().is_none());

        assert!(db.changed_elsewhere().unwrap(), "{what}");
        now += 100;
        assert_eq!(db.tick_watches(now).due_ids, [id], "{what}");
        let (again, delivered) = db.rerun_registered_watch(id, now, Some(1)).unwrap();
        assert!(delivered, "{what}");
        assert_eq!(json!(again.into_json().body), json!(first.body), "{what}");
        assert_eq!(settle(&db, id, &mut now), 0, "{what}");
        db.execute_batch(&[create("Note", "next", "d")]).unwrap();
        assert_eq!(settle(&db, id, &mut now), 1, "{what}");
        for db in [db, other] {
            db.close().unwrap();
        }
    }
}

const TYPES: [&str; 4] = ["Note", "Task", "Event", "Memo"];

fn random_write(db: &Database, rng: &mut SimRng) -> String {
    let id = format!("n{}", rng.gen_range(9));
    match rng.gen_range(9) {
        0 | 1 => {
            let more: Vec<&str> = TYPES[1..].iter().copied().filter(|_| rng.gen_bool(1, 2)).collect();
            let indexes = match rng.gen_range(3) {
                0 => json!({}),
                1 => json!({"title": {"kind": "value", "fields": ["title"]}}),
                _ => json!({"words": {"kind": "text", "fields": [["title", 1]]}}),
            };
            let done = db.set_schema(&schema(&more, &indexes)).map(drop).map_err(|err| err.code);
            format!("schema {more:?} {indexes} {done:?}")
        }
        2 => format!("rebuild {:?}", db.rebuild(None).map_err(|err| err.code)),
        3 => {
            let fields = vec![("title".into(), CanonicalValue::String(format!("patched {}", rng.gen_range(3))))];
            let patch = WireOp::Patch { target: EntityTarget::ExternalId(id.clone()), fields };
            format!("patch {id} {:?}", db.execute_batch(&[patch]).map(drop).map_err(|err| err.code))
        }
        4 => {
            let destroy = WireOp::Destroy { target: EntityTarget::ExternalId(id.clone()) };
            format!("destroy {id} {:?}", db.execute_batch(&[destroy]).map(drop).map_err(|err| err.code))
        }
        _ => {
            let ty = TYPES[rng.gen_range(TYPES.len())];
            let made = db.execute_batch(&[create(ty, &id, &format!("title {}", rng.gen_range(3)))]);
            format!("create {ty} {id} {:?}", made.map(drop).map_err(|err| err.code))
        }
    }
}

/// What `db` says of everything that `random_write` can have made.
fn image(db: &Database) -> Value {
    let rows: Vec<Value> = (0..9).map(|n| json!(format!("{:?}", db.get_row(&format!("n{n}")).unwrap()))).collect();
    let word = |ty: &str| {
        let score = json!({"kind": "score", "spec": {"kind": "bm25f", "index": "words", "query": "patched"}});
        let mut query = json!(all(ty));
        query["steps"] = json!([score]);
        serde_json::from_value::<QuerySpec>(query).unwrap()
    };
    let eq = |ty: &str| {
        let mut query = json!(all(ty));
        query["steps"] = json!([{"kind": "filter", "expr": {"op": "eq", "field": "title", "value": "title 1"}}]);
        serde_json::from_value::<QuerySpec>(query).unwrap()
    };
    let queries = TYPES.map(|ty| json!([answer(db, &all(ty)), answer(db, &eq(ty)), answer(db, &word(ty))]));
    let types: Vec<&str> = TYPES.into_iter().filter(|ty| db.schema().unwrap().type_by_name(ty).is_some()).collect();
    json!({"rows": rows, "queries": queries, "types": types})
}

/// Runs every watch that is due until none is, and returns what they delivered last.
fn settle_all(db: &Database, now: &mut u64) -> HashMap<WatchId, Value> {
    let mut last = HashMap::new();
    for _ in 0..5 {
        *now += 100;
        let due = db.tick_watches(*now).due_ids;
        if due.is_empty() {
            return last;
        }
        for id in due {
            let (answer, delivered) = db.rerun_registered_watch(id, *now, Some(1)).unwrap();
            if delivered {
                last.insert(id, json!(answer.into_json().body));
            }
        }
    }
    panic!("the watches never settle");
}

/// Nobody asks whether something changed elsewhere here: the next write, or a new watch, shows that commits are gone.
#[test]
fn the_next_use_of_the_watches_shows_a_loss() {
    type Change<'a> = &'a dyn Fn(&Database);
    let changes: [(&str, Change<'_>); 3] = [
        ("a row", &|db| drop(db.execute_batch(&[create("Note", "more", "e")]).unwrap())),
        ("a schema", &|db| drop(db.set_schema(&schema(&["Task"], &json!({}))).unwrap())),
        ("maintenance", &|db| db.rebuild(None).unwrap()),
    ];
    for (what, lose_more) in changes {
        let register: Change<'_> = &|db| drop(db.register_query_watch(&all("Note"), POLICY, 1_000).unwrap());
        for (then, change) in changes.into_iter().chain([("a new watch", register)]) {
            let dir = tempfile::tempdir().unwrap();
            let (db, other) = opened_twice(dir.path());
            let mut now = 1_000;
            let old = db.register_query_watch(&all("Note"), POLICY, now).unwrap().0;
            lose(dir.path(), || {
                db.execute_batch(&[create("Note", "lost", "c")]).unwrap();
                lose_more(&db);
                assert!(settle_all(&db, &mut now)[&old].to_string().contains("lost"));
            });

            change(&db);
            let there = answer(&other, &all("Note"));
            assert!(!there.to_string().contains("lost"));
            assert_eq!(settle_all(&db, &mut now).get(&old), Some(&there), "{what} lost, then {then}");

            db.execute_batch(&[create("Note", "last", "d")]).unwrap();
            let there = answer(&other, &all("Note"));
            for (id, delivered) in settle_all(&db, &mut now) {
                assert_eq!(delivered, there, "{what} lost, then {then}: {id:?}");
            }
            for db in [db, other] {
                db.close().unwrap();
            }
        }
    }
}

/// What an index holds can be part of any answer, so a commit that has nothing to do with a watch wakes it too if it
/// shows that such a write is gone.
#[test]
fn a_lost_write_to_an_index_wakes_the_watches_at_the_next_commit() {
    let dir = tempfile::tempdir().unwrap();
    let (db, other) = opened_twice(dir.path());
    db.set_schema(&schema(&["Task"], &json!({}))).unwrap();
    db.sync().unwrap();
    let mut now = 1_000;
    let id = db.register_query_watch(&all("Note"), POLICY, now).unwrap().0;
    db.execute_batch(&[create("Task", "t", "c")]).unwrap();
    assert_eq!(settle(&db, id, &mut now), 0, "it does not read tasks");
    db.sync().unwrap();
    lose(dir.path(), || {
        db.rebuild(None).unwrap();
        settle(&db, id, &mut now);
    });

    db.execute_batch(&[create("Task", "u", "d")]).unwrap();
    assert_eq!(settle(&db, id, &mut now), 1);
    db.execute_batch(&[create("Task", "v", "e")]).unwrap();
    assert_eq!(settle(&db, id, &mut now), 0);
    for db in [db, other] {
        db.close().unwrap();
    }
}

#[test]
fn a_handle_that_lived_through_losses_answers_as_one_that_did_not() {
    let mut lost = 0;
    for seed in 0..4 {
        let mut rng = SimRng::seeded(0x1057_0000 + seed);
        let dir = tempfile::tempdir().unwrap();
        let (db, other) = opened_twice(dir.path());
        let mut now = 1_000;
        let (id, first) = db.register_query_watch(&all("Note"), POLICY, now).unwrap();
        let mut seen = json!(first.body);
        let mut log = Vec::new();
        for step in 0..24 {
            let writes = 1 + rng.gen_range(3);
            if rng.gen_bool(1, 3) {
                db.sync().unwrap();
                lose(dir.path(), || {
                    for _ in 0..writes {
                        log.push(format!("lost: {}", random_write(&db, &mut rng)));
                        if rng.gen_bool(1, 2) {
                            image(&db);
                        }
                    }
                });
                lost += 1;
                // Someone notices. Then the loss is found with other commits after it, or on its own.
                let recovers = if rng.gen_bool(1, 2) { &other } else { &db };
                recovers.get_row("n0").unwrap();
            }
            for _ in 0..rng.gen_range(3) {
                let (who, writer) = if rng.gen_bool(1, 2) { ("other", &other) } else { ("db", &db) };
                log.push(format!("{who}: {}", random_write(writer, &mut rng)));
            }
            db.changed_elsewhere().unwrap();
            for round in 0.. {
                now += 100;
                if db.tick_watches(now).due_ids.is_empty() {
                    break;
                }
                assert!(round < 5, "seed {seed} step {step}: the watch never settles\n{log:#?}");
                seen = json!(db.rerun_registered_watch(id, now, Some(1)).unwrap().0.into_json().body);
            }
            let fresh = open(dir.path());
            let expected = image(&fresh);
            assert_eq!(seen, answer(&fresh, &all("Note")), "seed {seed} step {step}: the watch\n{log:#?}");
            assert_eq!(image(&db), expected, "seed {seed} step {step}\n{log:#?}");
            assert_eq!(image(&other), expected, "seed {seed} step {step}: the other handle\n{log:#?}");
            assert!(fresh.check(None).unwrap().mismatches.is_empty(), "seed {seed} step {step}\n{log:#?}");
            fresh.close().unwrap();
        }
        for db in [db, other] {
            db.close().unwrap();
        }
    }
    assert!(lost > 12, "{lost}");
}
