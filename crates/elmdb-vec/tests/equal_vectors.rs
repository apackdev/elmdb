//! Equal and near-equal embeddings ("ok", "Untitled", a repeated log line) must not hide other vectors, whatever
//! order they arrive in. Every search is compared with a scan over all vectors.

use std::collections::BTreeMap;
use std::sync::Arc;

use elmdb_engine::{Engine, IndexId, RawSchema};
use elmdb_projections::{BuildPolicy, ProjectionRegistry};
use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
use elmdb_storage::{DbFlags, KvRead};
use elmdb_vec::{SearchNearOpts, VectorProjection, search_near};
use elmdb_wire::{EntityTarget, WireOp};

const DIMS: usize = 16;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn vector(&mut self) -> Vec<f32> {
        (0..DIMS).map(|_| (self.next() >> 40) as f32 / (1u64 << 23) as f32 - 1.0).collect()
    }
}

/// An engine with one vector index, and the same vectors in a plain map.
struct Notes {
    engine: Engine<SimKvStore, SimClock>,
    registry: Arc<ProjectionRegistry<SimKvStore>>,
    index: IndexId,
    vectors: BTreeMap<String, Vec<f32>>,
}

impl Notes {
    fn new(quantization: &str) -> Self {
        let registry = Arc::new(
            ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange).with_external(Arc::new(VectorProjection)),
        );
        let clock = SimClock::new(1_700_000_000_000);
        let store = SimKvStore::new(SimKvConfig::default());
        let engine = Engine::open_with_projections(store, clock, Arc::clone(&registry) as _).unwrap();
        let schema: RawSchema = serde_json::from_value(serde_json::json!({"types": {"Note": {
            "fields": {"body": {"type": "string"}},
            "indexes": {"emb": {"kind": "vector", "fields": ["body"], "dims": DIMS, "quantization": quantization}},
        }}}))
        .unwrap();
        engine.set_schema(&schema).unwrap();
        let index = engine.schema().indexes[0].id;
        Self { engine, registry, index, vectors: BTreeMap::new() }
    }

    fn set(&mut self, id: &str, vector: Vec<f32>) {
        if !self.vectors.contains_key(id) {
            self.engine
                .execute_batch(&[WireOp::Create {
                    type_name: "Note".into(),
                    external_id: Some(id.into()),
                    fields: vec![("body".into(), elmdb_wire::CanonicalValue::String(id.into()))],
                }])
                .unwrap();
        }
        elmdb_vec::set_entity_embeddings_by_ext_id(&self.engine, "emb", id, std::slice::from_ref(&vector)).unwrap();
        self.vectors.insert(id.into(), vector);
    }

    fn destroy(&mut self, id: &str) {
        self.engine.execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId(id.into()) }]).unwrap();
        self.vectors.remove(id);
    }

    fn drain(&self) {
        elmdb_vec::flush(&self.engine, self.index).unwrap();
    }

    fn assert_clean(&self, context: &str) {
        let report = self.registry.check(&self.engine, Some(self.index)).unwrap();
        assert!(report.mismatches.is_empty(), "{context}: {:?}", report.mismatches);
    }

    fn near(&self, query: &[f32], top_k: usize) -> Vec<(String, f32)> {
        self.engine
            .with_read_pinned(|txn, schema| {
                let def = &schema.indexes[0];
                let db = txn.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT)?.unwrap();
                let dbs = self.engine.dbs();
                let hits = search_near(txn, &dbs, def, db, query, SearchNearOpts::new(top_k))?;
                hits.into_iter()
                    .map(|hit| Ok((elmdb_engine::read_row_header(txn, &dbs, hit.key)?.unwrap().ext_id, hit.score)))
                    .collect()
            })
            .unwrap()
    }

    /// Fraction of the true `top_k` that `near` returned over `queries` stored vectors.
    fn recall(&self, rng: &mut Rng, queries: usize, top_k: usize) -> f64 {
        let ids: Vec<&String> = self.vectors.keys().collect();
        let mut found = 0usize;
        for _ in 0..queries {
            let query = &self.vectors[ids[rng.below(ids.len())]];
            let mut scores: Vec<f32> = self.vectors.values().map(|v| cosine(query, v)).collect();
            scores.sort_by(|a, b| b.total_cmp(a));
            let cutoff = scores[top_k - 1] - 1e-5;
            let hits = self.near(query, top_k);
            assert_eq!(hits.len(), top_k);
            found += hits.iter().filter(|(_, score)| *score >= cutoff).count();
        }
        found as f64 / (queries * top_k) as f64
    }
}

fn cosine(a: &[f32], b: &[f32]) -> f32 {
    let dot = |x: &[f32], y: &[f32]| x.iter().zip(y).map(|(x, y)| f64::from(*x) * f64::from(*y)).sum::<f64>();
    (dot(a, b) / (dot(a, a) * dot(b, b)).sqrt()) as f32
}

#[test]
fn equal_vectors_do_not_hide_others_in_any_insertion_order() {
    for (quantization, equal) in [("sq8", 33), ("sq8", 80), ("sq8", 300), ("sq4", 80), ("f16", 80), ("f32", 80)] {
        let mut rng = Rng(equal as u64 + 1);
        let mut notes = Notes::new(quantization);
        let same = rng.vector();
        for i in 0..equal {
            // Cosine ignores length, so a longer copy is still an equal vector.
            let scale = if i % 3 == 0 { 2.0 } else { 1.0 };
            notes.set(&format!("same{i:03}"), same.iter().map(|x| x * scale).collect());
        }
        notes.drain();
        for i in 0..150 {
            notes.set(&format!("other{i:03}"), rng.vector());
        }
        notes.drain();
        for round in ["inserted", "rebuilt"] {
            let context = format!("{quantization}, {equal} equal vectors first, {round}");
            notes.assert_clean(&context);
            let same_hits = notes.near(&same, equal.min(60));
            assert!(same_hits.iter().all(|(id, _)| id.starts_with("same")), "{context}: {same_hits:?}");
            assert_eq!(same_hits.len(), equal.min(60), "{context}");
            assert_eq!(same_hits[0].0, "same000", "{context}: equal scores come back in entity order");
            for (id, vector) in notes.vectors.iter().filter(|(id, _)| id.starts_with("other")) {
                assert_eq!(&notes.near(vector, 5)[0].0, id, "{context}: a note must find itself");
            }
            let recall = notes.recall(&mut rng, 40, 10);
            assert!(recall >= 0.95, "{context}: recall@10 {recall}");
            notes.registry.rebuild(&notes.engine, Some(notes.index)).unwrap();
        }
    }
}

#[test]
fn nearly_equal_vectors_do_not_hide_others() {
    for noise in [1e-7f32, 1e-6, 1e-4, 1e-2] {
        let mut rng = Rng(7);
        let mut notes = Notes::new("sq8");
        let center = rng.vector();
        for i in 0..200 {
            let jitter = rng.vector();
            notes.set(&format!("same{i:03}"), center.iter().zip(jitter).map(|(c, j)| c + noise * j).collect());
        }
        for i in 0..200 {
            notes.set(&format!("other{i:03}"), rng.vector());
        }
        notes.drain();
        notes.assert_clean(&format!("noise {noise}"));
        for (id, vector) in notes.vectors.iter().filter(|(id, _)| id.starts_with("other")) {
            assert_eq!(&notes.near(vector, 5)[0].0, id, "noise {noise}");
        }
    }
}

#[test]
fn deleting_and_updating_members_of_an_equal_group_keeps_search_right() {
    let mut rng = Rng(11);
    let mut notes = Notes::new("sq8");
    let groups: Vec<Vec<f32>> = (0..3).map(|_| rng.vector()).collect();
    for i in 0..120 {
        let vector = if i < 100 { groups[i % 3].clone() } else { rng.vector() };
        notes.set(&format!("n{i:03}"), vector);
    }
    for step in 0..400 {
        let id = format!("n{:03}", rng.below(140));
        match rng.below(5) {
            0 | 1 => notes.destroy_if_present(&id),
            2 | 3 => notes.set(&id, groups[rng.below(3)].clone()),
            _ => {
                let vector = rng.vector();
                notes.set(&id, vector);
            }
        }
        if step % 7 == 0 {
            notes.drain();
        }
        if step % 40 == 39 {
            let context = format!("step {step}");
            notes.assert_clean(&context);
            for group in &groups {
                let expected: Vec<&String> =
                    notes.vectors.iter().filter(|(_, v)| *v == group).map(|(id, _)| id).collect();
                let mut hits: Vec<String> = notes.near(group, expected.len()).into_iter().map(|(id, _)| id).collect();
                hits.sort();
                assert_eq!(hits.iter().collect::<Vec<_>>(), expected, "{context}");
            }
            for (id, vector) in &notes.vectors {
                if !groups.contains(vector) {
                    assert_eq!(&notes.near(vector, 1)[0].0, id, "{context}");
                }
            }
        }
    }
    // Emptying a group leaves nothing of it in results, and an equal vector may come back later.
    let members: Vec<String> =
        notes.vectors.iter().filter(|(_, v)| **v == groups[0]).map(|(id, _)| id.clone()).collect();
    notes.drain();
    for id in &members {
        notes.destroy(id);
    }
    notes.assert_clean("group emptied");
    assert!(notes.near(&groups[0], 10).iter().all(|(id, score)| !members.contains(id) && *score < 0.9999));
    notes.set("back", groups[0].clone());
    notes.drain();
    notes.assert_clean("group refilled");
    assert_eq!(notes.near(&groups[0], 1)[0].0, "back");
}

impl Notes {
    fn destroy_if_present(&mut self, id: &str) {
        if self.vectors.contains_key(id) {
            self.destroy(id);
        }
    }
}
