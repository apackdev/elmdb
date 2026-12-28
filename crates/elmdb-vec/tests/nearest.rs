//! What a search of the graph finds, next to a comparison with every vector.
mod support;

use elmdb_wire::{CanonicalValue, WireOp};
use support::{DIMS, Notes, cosine};

fn add(notes: &Notes, ids: &[String], vectors: &[Vec<Vec<f32>>]) {
    let create = |id: &String| WireOp::Create {
        type_name: "Note".into(),
        external_id: Some(id.clone()),
        fields: vec![("body".into(), CanonicalValue::String("x".into()))],
    };
    notes.engine.execute_batch(&ids.iter().map(create).collect::<Vec<_>>()).unwrap();
    let entries: Vec<(&str, &str, &[Vec<f32>])> =
        ids.iter().zip(vectors).map(|(id, chunks)| ("emb", id.as_str(), chunks.as_slice())).collect();
    elmdb_vec::set_entity_embeddings_batch_by_ext_id(&notes.engine, &entries).unwrap();
}

/// Two passages of one note can differ by less than a step of the quantized vectors, which are then equal.
#[test]
fn a_note_scores_as_its_best_passage_when_two_of_them_quantize_alike() {
    for (quantization, small) in [("sq4", 0.03), ("sq8", 0.0019)] {
        // One large part, and small ones below half a step.
        let passage = |at: std::ops::Range<usize>| {
            let mut vector = vec![0.0; DIMS];
            vector[0] = 1.0;
            vector[at].fill(small);
            vector
        };
        let mut rival = vec![0.0; DIMS];
        (rival[0], rival[8]) = (1.0, 2.0 * small);
        let vectors = [vec![passage(1..8), passage(8..15)], vec![rival]];
        let notes = Notes::new(quantization);
        add(&notes, &["best".into(), "rival".into()], &vectors);
        let mut query = passage(8..15);
        query[0] = 0.0;
        let expected = [("best", cosine(&query, &vectors[0][1])), ("rival", cosine(&query, &vectors[1][0]))];
        for drained in [false, true] {
            if drained {
                notes.drain();
                assert_eq!(elmdb_vec::stats(&notes.engine, notes.index).unwrap().live_nodes, 2, "{quantization}");
            }
            let hits = notes.near(&query, 2);
            for ((id, score), (best_id, best_score)) in hits.iter().zip(expected) {
                assert_eq!(id, best_id, "{quantization}, drained: {drained}");
                assert!((score - best_score).abs() < 1e-5, "{quantization} {id}: {score}, not {best_score}");
            }
            assert_eq!(hits.len(), 2);
        }
    }
}
