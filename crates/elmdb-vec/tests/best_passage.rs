//! The score of an entity with several vectors is that of its nearest one, whatever the graph's vectors are quantized to.
mod support;

use elmdb_wire::{CanonicalValue, WireOp};
use support::{Notes, Rng, cosine};

#[test]
fn a_note_scores_as_its_best_passage() {
    for quantization in ["sq4", "sq8"] {
        let mut rng = Rng(23);
        let mut near = |topic: &[f32], spread: f32| -> Vec<f32> {
            topic.iter().zip(rng.vector()).map(|(t, x)| t + spread * x).collect()
        };
        let notes = Notes::new(quantization);
        let passages: Vec<Vec<Vec<f32>>> = (0..80)
            .map(|_| {
                let topic = near(&[0.0; support::DIMS], 1.0);
                (0..8).map(|_| near(&topic, 0.3)).collect()
            })
            .collect();
        for (i, vectors) in passages.iter().enumerate() {
            let id = format!("n{i}");
            let fields = vec![("body".into(), CanonicalValue::String(id.clone()))];
            let create = WireOp::Create { type_name: "Note".into(), external_id: Some(id.clone()), fields };
            notes.engine.execute_batch(&[create]).unwrap();
            elmdb_vec::set_entity_embeddings_by_ext_id(&notes.engine, "emb", &id, vectors).unwrap();
        }
        notes.drain();
        for i in 0..80 {
            let query = near(&passages[i][0], 0.5);
            let hits = notes.near(&query, 5);
            assert_eq!(hits.len(), 5);
            for (id, score) in hits {
                let note: usize = id[1..].parse().unwrap();
                let best = passages[note].iter().map(|p| cosine(&query, p)).fold(f32::NEG_INFINITY, f32::max);
                assert!((score - best).abs() < 1e-5, "{quantization} {id}: {score}, best passage {best}");
            }
        }
    }
}
