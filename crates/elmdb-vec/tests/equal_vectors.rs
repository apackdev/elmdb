//! Equal and near-equal embeddings ("ok", "Untitled", a repeated log line) must not hide other vectors, whatever
//! order they arrive in. Every search is compared with a scan over all vectors.

mod support;

use support::{Notes, Rng};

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
