//! Compare optimized directed traversal with a small independent FIFO oracle.
use elmdb::{Database, EntityTarget, ExecBudgets, OpenOptions, QueryAnswerBody, QuerySpec, Schema, WireOp};
use serde_json::json;
use std::collections::VecDeque;

fn forward(edges: &[Vec<usize>], starts: &[usize], target: usize, limit: usize) -> Vec<String> {
    let mut seen = vec![false; edges.len()];
    let mut queue = VecDeque::new();
    for &s in starts {
        if !seen[s] {
            seen[s] = true;
            queue.push_back(vec![s]);
        }
    }
    while let Some(path) = queue.pop_front() {
        let u = *path.last().unwrap();
        if u == target {
            return path.iter().map(usize::to_string).collect();
        }
        if path.len() > limit {
            continue;
        }
        for &v in &edges[u] {
            if !seen[v] {
                seen[v] = true;
                let mut next = path.clone();
                next.push(v);
                queue.push_back(next);
            }
        }
    }
    Vec::new()
}

#[test]
fn optimized_paths_respect_seed_order_and_lexicographic_ties() {
    const N: usize = 20;
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(temp.path(), OpenOptions::default()).unwrap();
    let schema: Schema = serde_json::from_value(json!({"types":{"V":{"fields":{}}},
        "relations":{"r":{"endpoints":[{"source":"V","target":"V"}]}}}))
    .unwrap();
    db.set_schema(&schema).unwrap();
    let mut ops: Vec<_> = (0..N)
        .map(|i| WireOp::Create { type_name: "V".into(), external_id: Some(i.to_string()), fields: vec![] })
        .collect();
    let mut edges = vec![Vec::new(); N];
    for (u, neighbors) in edges.iter_mut().enumerate() {
        // Reverse insertion order and multiple converging paths per layer.
        for v in (0..N).rev() {
            if u != v && (u + 3 * v + u * v) % 13 < 3 {
                neighbors.push(v);
                ops.push(WireOp::Link {
                    source: EntityTarget::ExternalId(u.to_string()),
                    target: EntityTarget::ExternalId(v.to_string()),
                    rel_kind: "r".into(),
                    weight: None,
                    info: None,
                });
            }
        }
        neighbors.sort_unstable();
    }
    db.execute_batch(&ops).unwrap();
    for seeds in [vec![0], vec![1, 4], vec![4, 1], vec![6, 11, 6]] {
        for limit in [2, 5] {
            for target in 0..N {
                let spec: QuerySpec = serde_json::from_value(json!({
                    "source":{"kind":"ids","ids":seeds.iter().map(usize::to_string).collect::<Vec<_>>()},
                    "steps":[{"kind":"shortestPath","dir":"out","relKinds":["r"],"targetId":target.to_string(),"maxHops":limit}],
                    "terminal":{"kind":"ids"}
                })).unwrap();
                let QueryAnswerBody::Ids { ids } = db.execute_query_spec(&spec, ExecBudgets::default()).unwrap().body
                else {
                    panic!("expected a path")
                };
                assert_eq!(ids, forward(&edges, &seeds, target, limit), "{seeds:?} to {target}, limit {limit}");
            }
        }
    }
}
