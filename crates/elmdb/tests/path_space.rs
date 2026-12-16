use elmdb::{Database, EntityTarget, ErrorCode, ExecBudgets, OpenOptions, QueryAnswerBody, QuerySpec, Schema, WireOp};
use serde_json::json;

#[global_allocator]
static ALLOCATOR: dhat::Alloc = dhat::Alloc;

#[test]
fn shortest_path_layer_width() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let schema: Schema = serde_json::from_value(json!({"types":{"Doc":{"fields":{}}},
        "relations":{"r":{"endpoints":[{"source":"Doc","target":"Doc"}]}}}))
    .unwrap();
    db.set_schema(&schema).unwrap();
    let spec: QuerySpec = serde_json::from_value(json!({
        "source":{"kind":"ids","ids":["s"]},
        "steps":[{"kind":"shortestPath","dir":"out","relKinds":["r"],"targetId":"t","maxHops":3}],
        "terminal":{"kind":"ids"}
    }))
    .unwrap();
    let n = 96;
    let create = |id: String| WireOp::Create { type_name: "Doc".into(), external_id: Some(id), fields: vec![] };
    let link = |a: String, b: String| WireOp::Link {
        source: EntityTarget::ExternalId(a),
        target: EntityTarget::ExternalId(b),
        rel_kind: "r".into(),
        weight: None,
        info: None,
    };
    let mut ops = vec![create("s".into()), create("t".into())];
    for i in 0..n {
        ops.push(create(format!("a{i}")));
        ops.push(create(format!("b{i}")));
        ops.push(link("s".into(), format!("a{i}")));
        ops.push(link(format!("a{i}"), format!("b{i}")));
        ops.push(link(format!("b{i}"), "t".into()));
    }
    db.execute_batch(&ops).unwrap();
    let mut limited = vec![];
    for dense in [false, true] {
        if dense {
            for start in (0..n).step_by(8) {
                let mut ops = Vec::new();
                for i in start..start + 8 {
                    for j in 0..n {
                        if i != j {
                            ops.push(link(format!("a{i}"), format!("b{j}")));
                        }
                    }
                }
                db.execute_batch(&ops).unwrap();
            }
        }
        let q = |max_heap_bytes| db.execute_query_spec(&spec, ExecBudgets { max_heap_bytes, ..Default::default() });
        let check = |body| match body {
            QueryAnswerBody::Ids { ids } => assert_eq!(ids, ["s", "a0", "b0", "t"]),
            _ => unreachable!(),
        };
        check(q(64 << 20).unwrap().body);
        let profiler = dhat::Profiler::builder().testing().trim_backtraces(Some(4)).build();
        let result = q(64 << 20);
        let peak = dhat::HeapStats::get().max_bytes;
        drop(profiler);
        check(result.unwrap().body);
        let small = q(128 << 10);
        eprintln!("dense={dense} width={n} peak={peak} budget=131072 success={}", small.is_ok());
        limited.push(small.is_err());
        match small {
            Ok(ok) => check(ok.body),
            Err(e) => assert_eq!(e.code, ErrorCode::ResourceLimit),
        }
    }
    // Performance goal for this fixture, not an existing API guarantee.
    assert_eq!(limited, [false, false]);
}
