//! A vector index next to a plain map of the same vectors.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::sync::Arc;

use elmdb_engine::{Engine, IndexId, RawSchema};
use elmdb_projections::{BuildPolicy, ProjectionRegistry};
use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
use elmdb_storage::{DbFlags, KvRead};
use elmdb_vec::{SearchNearOpts, VectorProjection, search_near};
use elmdb_wire::{EntityTarget, WireOp};

pub const DIMS: usize = 16;

pub struct Rng(pub u64);
impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    pub fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    pub fn vector(&mut self) -> Vec<f32> {
        (0..DIMS).map(|_| (self.next() >> 40) as f32 / (1u64 << 23) as f32 - 1.0).collect()
    }
}

/// An engine with one vector index, and the same vectors in a plain map.
pub struct Notes {
    pub engine: Engine<SimKvStore, SimClock>,
    pub registry: Arc<ProjectionRegistry<SimKvStore>>,
    pub index: IndexId,
    pub vectors: BTreeMap<String, Vec<f32>>,
}

impl Notes {
    pub fn new(quantization: &str) -> Self {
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

    pub fn set(&mut self, id: &str, vector: Vec<f32>) {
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

    pub fn destroy(&mut self, id: &str) {
        self.engine.execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId(id.into()) }]).unwrap();
        self.vectors.remove(id);
    }

    pub fn drain(&self) {
        elmdb_vec::flush(&self.engine, self.index).unwrap();
    }

    pub fn assert_clean(&self, context: &str) {
        let report = self.registry.check(&self.engine, Some(self.index)).unwrap();
        assert!(report.mismatches.is_empty(), "{context}: {:?}", report.mismatches);
    }

    pub fn near(&self, query: &[f32], top_k: usize) -> Vec<(String, f32)> {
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
    pub fn recall(&self, rng: &mut Rng, queries: usize, top_k: usize) -> f64 {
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

pub fn cosine(a: &[f32], b: &[f32]) -> f32 {
    let dot = |x: &[f32], y: &[f32]| x.iter().zip(y).map(|(x, y)| f64::from(*x) * f64::from(*y)).sum::<f64>();
    (dot(a, b) / (dot(a, a) * dot(b, b)).sqrt()) as f32
}
