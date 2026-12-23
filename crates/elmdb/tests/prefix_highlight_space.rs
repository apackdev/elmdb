//! What the highlights of a prefix search keep in memory. Run as its own test target, because it counts what the whole
//! process allocates.
use elmdb::{
    BuildPolicy, CanonicalValue, Database, ExecBudgets, OpenOptions, QueryAnswerBody, QuerySpec, Schema, WireOp,
};
use serde_json::json;

#[global_allocator]
static ALLOCATOR: dhat::Alloc = dhat::Alloc;

const NOTES: usize = 128;
const WORDS: usize = 64;

#[test]
fn highlights_of_a_prefix_do_not_hold_every_word_that_starts_with_it() {
    let dir = tempfile::tempdir().unwrap();
    let options = OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() };
    let db = Database::open(dir.path(), options).unwrap();
    let schema: Schema = serde_json::from_value(json!({
        "types": {"Note": {
            "fields": {"body": {"type": "string"}},
            "indexes": {"words": {"kind": "text", "fields": [["body", 1]]}},
        }},
        "relations": {},
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();
    // No two notes share a word, and all words start with "a".
    let word =
        |n: usize| format!("a{}", n.to_string().bytes().map(|d| char::from(d - b'0' + b'b')).collect::<String>());
    for start in (0..NOTES).step_by(32) {
        let notes = (start..start + 32).map(|note| {
            let words: Vec<String> = (0..WORDS).map(|i| word(note * WORDS + i)).collect();
            let body = CanonicalValue::String(format!("{} zebra", words.join(" ")));
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some(format!("n{note}")),
                fields: vec![("body".into(), body)],
            }
        });
        db.execute_batch(&notes.collect::<Vec<_>>()).unwrap();
    }

    let budgets = ExecBudgets { max_heap_bytes: 1 << 20, ..Default::default() };
    let measured = |highlights: bool| {
        let spec: QuerySpec = serde_json::from_value(json!({
            "source": {"kind": "type", "typeName": "Note"},
            "steps": [{"kind": "score", "spec": {"kind": "bm25f", "index": "words", "query": "a", "prefix": true, "topK": 1}}],
            "terminal": {"kind": "hits", "fields": ["body"], "highlights": highlights},
        }))
        .unwrap();
        let profiler = dhat::Profiler::builder().testing().trim_backtraces(Some(4)).build();
        let answer = db.execute_query_spec(&spec, budgets).unwrap();
        let peak = dhat::HeapStats::get().max_bytes;
        drop(profiler);
        let QueryAnswerBody::Hits { mut hits } = answer.body else { panic!("hits") };
        assert_eq!(hits.len(), 1);
        (hits.remove(0), peak)
    };
    let (_, without) = measured(false);
    let (hit, with) = measured(true);
    assert_eq!(hit.highlights.unwrap()["body"].len(), WORDS, "every word but the zebra is marked");
    assert!(with < without + (128 << 10), "highlights took {} bytes more", with - without);
}
