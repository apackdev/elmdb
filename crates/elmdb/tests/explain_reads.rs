//! `explain` reports what a query did: where its rows came from, which indexes it read, and how many
//! rows and links it looked at.

use elmdb::{BuildPolicy, CanonicalValue, Database, EntityTarget, ExecBudgets, OpenOptions, QuerySpec, WireOp};
use serde_json::{Value, json};

const DOCS: u64 = 40;

fn open(dir: &std::path::Path) -> Database {
    let options =
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, unsafe_test_no_sync: true, ..Default::default() };
    let db = Database::open(dir, options).unwrap();
    let schema = json!({
        "types": {
            "Doc": {
                "fields": {
                    "slug": {"type":"string"}, "status": {"type":"string"}, "title": {"type":"string"},
                    "n": {"type":"number"}, "plain": {"type":"number"}
                },
                "indexes": {
                    "by_slug": {"kind":"value","fields":["slug"]},
                    "by_status": {"kind":"value","fields":["status"]},
                    "by_n": {"kind":"value","fields":["n"]},
                    "sorted": {"kind":"order","field":"title","locale":"en"},
                    "words": {"kind":"text","fields":[["title",1]]},
                    "parts": {"kind":"trigram","fields":["title"]}
                }
            },
            "Tag": {"fields": {}}
        },
        "relations": {"has": {"endpoints": [{"source":"Doc","target":"Tag"}]}}
    });
    db.set_schema(&serde_json::from_value(schema).unwrap()).unwrap();
    let text = |v: String| CanonicalValue::String(v);
    let mut ops = vec![WireOp::Create { type_name: "Tag".into(), external_id: Some("tag".into()), fields: vec![] }];
    for i in 0..DOCS {
        ops.push(WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some(format!("d{i:02}")),
            fields: vec![
                ("slug".into(), text(format!("s{i}"))),
                ("status".into(), text("open".into())),
                ("title".into(), text(format!("title number{i}"))),
                ("n".into(), CanonicalValue::Int(i as i64)),
                ("plain".into(), CanonicalValue::Int(i as i64)),
            ],
        });
        ops.push(WireOp::Link {
            rel_kind: "has".into(),
            source: EntityTarget::ExternalId(format!("d{i:02}")),
            target: EntityTarget::ExternalId("tag".into()),
            weight: None,
            info: None,
        });
    }
    ops.push(WireOp::Create { type_name: "Tag".into(), external_id: Some("trashed".into()), fields: vec![] });
    ops.push(WireOp::Trash { target: EntityTarget::ExternalId("trashed".into()) });
    db.execute_batch(&ops).unwrap();
    db
}

#[test]
fn explain_names_the_step_that_found_the_rows() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let doc = json!({"kind":"type","typeName":"Doc"});
    let filter = |expr: Value| json!({"kind":"filter","expr":expr});
    let eq = |field: &str, value: Value| json!({"op":"eq","field":field,"value":value});
    let order = |by: &str| json!({"kind":"orderSlice","by":by,"dir":"asc","limit":3});
    let sorted_by = |field: &str, locale: Value| json!({"kind":"orderSlice","by":"field","field":field,"dir":"asc","limit":3,"locale":locale});
    let bm25 = json!({"kind":"score","spec":{"kind":"bm25f","index":"words","query":"number7"}});
    let linked_to = |id: &str| json!({"op":"hasLink","relKinds":["has"],"dir":"out","targetId":id});
    let tagged = linked_to("tag");
    let slug = eq("slug", json!("s7"));
    let (ids, count, hits) = (json!({"kind":"ids"}), json!({"kind":"count"}), json!({"kind":"hits"}));

    // (source, steps, terminal, access path, indexes read, rows, links)
    let all = DOCS;
    let cases = [
        (&doc, vec![], &ids, "PrimaryScan", vec![], None, 0),
        (&doc, vec![], &count, "TypeCount", vec![], Some(0), 0),
        (&doc, vec![filter(eq("plain", json!(7)))], &ids, "PrimaryScan", vec![], Some(all), 0),
        (&doc, vec![filter(slug.clone())], &ids, "ValueIndex(by_slug)", vec!["by_slug"], Some(0), 0),
        (&doc, vec![filter(slug.clone())], &count, "O1CountPushdown(by_slug)", vec!["by_slug"], Some(0), 0),
        (
            &doc,
            vec![filter(json!({"op":"contains","field":"title","needle":"number7"}))],
            &ids,
            "TrigramIndex(parts)",
            vec!["parts"],
            Some(1),
            0,
        ),
        // Both conditions read their index, the rare one first.
        (
            &doc,
            vec![filter(json!({"op":"and","filters":[eq("status", json!("open")), eq("slug", json!("s7"))]}))],
            &ids,
            "ValueIndex(by_slug)",
            vec!["by_slug", "by_status"],
            Some(0),
            0,
        ),
        (&doc, vec![filter(tagged.clone())], &ids, "Links", vec![], Some(all + 1), all),
        (&doc, vec![filter(linked_to("trashed"))], &ids, "Links", vec![], Some(1), 0),
        (
            &doc,
            vec![filter(json!({"op":"and","filters":[tagged, eq("plain", json!(7))]}))],
            &ids,
            "Links",
            vec![],
            Some(2 * all + 1),
            all,
        ),
        (&doc, vec![order("externalId")], &ids, "ExternalIds", vec![], None, 0),
        // The page token needs the order value of the last row.
        (&doc, vec![sorted_by("n", json!(null))], &ids, "ValueIndex(by_n)", vec!["by_n"], Some(1), 0),
        (&doc, vec![sorted_by("title", json!("en"))], &ids, "OrderIndex(sorted)", vec!["sorted"], Some(1), 0),
        (&doc, vec![bm25.clone()], &hits, "TextIndex(words)", vec!["words"], None, 0),
        // The filter finds the candidates, and the text index then scores them.
        (&doc, vec![filter(slug), bm25], &hits, "ValueIndex(by_slug)", vec!["by_slug", "words"], None, 0),
        (&json!({"kind":"ids","ids":["d01","d02"]}), vec![], &count, "Ids", vec![], Some(2), 0),
        (
            &json!({"kind":"ids","ids":["tag"]}),
            vec![json!({"kind":"hops","relKinds":["has"],"dir":"in","minHops":1,"maxHops":1})],
            &count,
            "Ids",
            vec![],
            None,
            all,
        ),
        (&doc, vec![], &json!({"kind":"degrees","relKinds":["has"],"dir":"out"}), "PrimaryScan", vec![], None, all),
        // The link of the seed, the links of its tag, and one for each of the five best candidates.
        (
            &json!({"kind":"allEntities"}),
            vec![json!({"kind":"graphJaccard","relKinds":["has"],"dir":"out","seedId":"d00","topK":5})],
            &hits,
            "Links",
            vec![],
            None,
            1 + all + 5,
        ),
        (&doc, vec![filter(json!({"op":"in","field":"slug","values":[]}))], &ids, "Empty", vec![], Some(0), 0),
    ];
    let mut wrong = Vec::new();
    for (source, steps, terminal, path, indexes, rows, links) in cases {
        let spec = json!({"source":source,"steps":steps,"terminal":terminal,"explain":true});
        let query: QuerySpec = serde_json::from_value(spec.clone()).unwrap();
        let explain = db.execute_query_spec(&query, ExecBudgets::default()).unwrap().explain.unwrap();
        let mut expected = explain.clone();
        expected["access_path"] = json!(path);
        expected["chosen_indexes"] = json!(indexes);
        expected["links_scanned"] = json!(links);
        if let Some(rows) = rows {
            expected["rows_scanned"] = json!(rows);
        }
        if explain != expected {
            wrong.push(format!("{spec}\n  got  {explain}\n  want {expected}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
