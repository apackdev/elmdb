//! A page in creation order over a filter starts at its cursor and stops at its limit.

use elmdb::{
    BuildPolicy, CanonicalValue, Database, EntityTarget, ExecBudgets, OpenOptions, QueryAnswerBody, QuerySpec, WireOp,
};
use serde_json::{Value, json};

const ROWS: usize = 1_200;

fn open(dir: &std::path::Path) -> Database {
    let options =
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, unsafe_test_no_sync: true, ..Default::default() };
    let db = Database::open(dir, options).unwrap();
    let fields = json!({
        "status": {"type":"string"}, "owner": {"type":"string"}, "plain": {"type":"string"}, "n": {"type":"number"}
    });
    let indexes = json!({
        "by_status": {"kind":"value","fields":["status"]},
        "by_status_owner": {"kind":"value","fields":["status","owner"]},
        "by_n": {"kind":"value","fields":["n"]}
    });
    let schema = json!({
        "types": {"Task": {"fields": fields, "indexes": indexes}, "Note": {"fields": fields}}, "relations": {}
    });
    db.set_schema(&serde_json::from_value(schema).unwrap()).unwrap();
    let text = |v: String| CanonicalValue::String(v);
    let rows: Vec<WireOp> = (0..ROWS)
        .map(|i| {
            // One status is long enough that an index stores only its start.
            let status = if i % 3 == 0 { "s".repeat(300) } else { "open".into() };
            WireOp::Create {
                type_name: if i % 5 == 0 { "Note" } else { "Task" }.into(),
                external_id: Some(format!("r{i:05}")),
                fields: vec![
                    ("status".into(), text(status)),
                    ("owner".into(), text(format!("o{}", i % 2))),
                    ("plain".into(), text(format!("p{}", i % 2))),
                    ("n".into(), CanonicalValue::Int((i * 7 % ROWS) as i64)),
                ],
            }
        })
        .collect();
    db.execute_batch(&rows).unwrap();
    let trash: Vec<WireOp> =
        (0..ROWS).step_by(11).map(|i| WireOp::Trash { target: EntityTarget::ExternalId(format!("r{i:05}")) }).collect();
    db.execute_batch(&trash).unwrap();
    db
}

struct Page {
    ids: Vec<String>,
    next: Option<String>,
    explain: Value,
}

fn page(db: &Database, source: &Value, filter: &Value, slice: Value) -> Page {
    let mut order = json!({"kind":"orderSlice","by":"id"});
    order.as_object_mut().unwrap().extend(slice.as_object().unwrap().clone());
    let spec: QuerySpec = serde_json::from_value(json!({
        "source": source, "steps": [{"kind":"filter","expr":filter}, order], "terminal": {"kind":"ids"}, "explain": true
    }))
    .unwrap();
    let answer = db.execute_query_spec(&spec, ExecBudgets::default()).unwrap();
    let QueryAnswerBody::Ids { ids } = answer.body else { panic!("ids") };
    Page { ids, next: answer.next_cursor, explain: answer.explain.unwrap() }
}

fn eq(field: &str, value: &str) -> Value {
    json!({"op":"eq","field":field,"value":value})
}

/// Without an index, a page reads about as many rows as it needs to fill, wherever it starts.
#[test]
fn a_page_reads_only_the_rows_around_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let task = json!({"kind":"type","typeName":"Task"});
    let both = json!({"kind":"types","typeNames":["Task","Note"]});
    for (source, middle) in [(&task, "r00601"), (&both, "r00601"), (&json!({"kind":"allEntities"}), "r00601")] {
        for dir in ["asc", "desc"] {
            if dir == "desc" && source["kind"] == "allEntities" {
                continue; // The entity table is only read forwards.
            }
            for after in [None, Some(middle)] {
                let got = page(&db, source, &eq("plain", "p1"), json!({"dir":dir,"limit":10,"afterId":after}));
                assert_eq!(got.ids.len(), 10);
                let read = got.explain["rows_scanned"].as_u64().unwrap();
                assert!(read < 100, "{source} {dir} {after:?}: read {read} rows");
            }
        }
    }
    // An index entry holds the ID, so nothing but the entries of the page is read.
    let got = page(&db, &task, &eq("status", "open"), json!({"dir":"desc","limit":10,"afterId":"r00601"}));
    assert_eq!(got.ids.len(), 10);
    assert_eq!(got.explain["batches_pulled"], 1, "{}", got.explain);
}

/// Pages by token and by offset, in both directions, add up to the full answer.
#[test]
fn pages_add_up_to_the_full_answer() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let long = "s".repeat(300);
    let filters = [
        eq("plain", "p1"),
        eq("status", "open"),
        eq("status", &long),
        json!({"op":"and","filters":[eq("status", "open"), eq("owner", "o1")]}),
        json!({"op":"and","filters":[eq("status", &long), eq("owner", "o1"), eq("plain", "p1")]}),
        json!({"op":"and","filters":[eq("status", "open"), eq("plain", "p1")]}),
        json!({"op":"range","field":"n","low":[100, true],"high":[900, true]}),
        json!({"op":"in","field":"status","values":["open", long]}),
        eq("status", "missing"),
    ];
    for source in [
        json!({"kind":"type","typeName":"Task"}),
        json!({"kind":"type","typeName":"Task","includeTrashed":true}),
        json!({"kind":"types","typeNames":["Note","Task"]}),
        json!({"kind":"types","typeNames":["Note","Task"],"includeTrashed":true}),
        json!({"kind":"allEntities"}),
    ] {
        for filter in &filters {
            // IDs are in creation order, so sorting the unordered answer gives the expected one.
            let spec: QuerySpec = serde_json::from_value(json!({
                "source": source, "steps": [{"kind":"filter","expr":filter}], "terminal": {"kind":"ids"}
            }))
            .unwrap();
            let QueryAnswerBody::Ids { mut ids } = db.execute_query_spec(&spec, ExecBudgets::default()).unwrap().body
            else {
                panic!("ids")
            };
            ids.sort();
            for dir in ["asc", "desc"] {
                let case = format!("{source} {filter} {dir}");
                assert_eq!(page(&db, &source, filter, json!({"dir":dir})).ids, ids, "{case}");
                let (mut walked, mut token) = (Vec::new(), None);
                loop {
                    let got = page(&db, &source, filter, json!({"dir":dir,"limit":70,"afterCursor":token}));
                    let done = got.ids.len() < 70;
                    walked.extend(got.ids);
                    token = got.next;
                    if done {
                        break;
                    }
                }
                assert_eq!(walked, ids, "{case} by token");
                let from = 100.min(ids.len());
                let got = page(&db, &source, filter, json!({"dir":dir,"limit":20,"offset":100}));
                assert_eq!(got.ids, ids[from..(from + 20).min(ids.len())], "{case} by offset");
                ids.reverse();
            }
        }
    }
}
