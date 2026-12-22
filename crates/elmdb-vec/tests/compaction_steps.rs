//! Compaction in small steps, with the index changing between them.

mod support;

use elmdb_vec::{CompactStep, compact_now, compact_step, drain_pending_batch, stats};
use elmdb_wire::{EntityTarget, WireOp};
use support::{Notes, Rng};

/// `count` notes of which a third is gone again, so that compaction is due.
fn with_dead_nodes(rng: &mut Rng, count: usize) -> Notes {
    let mut notes = Notes::new("sq8");
    let same = rng.vector();
    for i in 0..count {
        // Some equal vectors, because those share a node.
        notes.set(&format!("n{i:04}"), if i % 20 == 7 { same.clone() } else { rng.vector() });
    }
    while drain_pending_batch(&notes.engine, notes.index, 64).unwrap().processed > 0 {}
    for i in (0..count).filter(|i| i % 3 == 0) {
        notes.destroy(&format!("n{i:04}"));
    }
    assert!(stats(&notes.engine, notes.index).unwrap().needs_compaction);
    notes
}

fn step(notes: &Notes, max_vectors: usize) -> CompactStep {
    compact_step(&notes.engine, notes.index, max_vectors).unwrap()
}

/// Every note must find itself, and searches must find nearly all that a full scan finds.
fn assert_searchable(notes: &Notes, rng: &mut Rng, context: &str) {
    notes.assert_clean(context);
    let recall = notes.recall(rng, 20, 10);
    assert!(recall >= 0.95, "{context}: recall@10 {recall}");
}

#[test]
fn compaction_in_steps_keeps_the_index_right_while_it_changes() {
    let mut rng = Rng(11);
    let mut notes = with_dead_nodes(&mut rng, 1_100);
    let mut switched = 0;
    let mut steps = 0;
    let same = notes.vectors["n0007"].clone();
    loop {
        let result = step(&notes, 40);
        steps += 1;
        switched += usize::from(result.switched_graph);
        if !result.needs_compaction {
            break;
        }
        // New, changed, removed, trashed and restored vectors on both sides of the copied range.
        for change in 0..6 {
            let ids: Vec<String> = notes.vectors.keys().cloned().collect();
            let id = &ids[rng.below(ids.len())];
            match change {
                0 => notes.set(&format!("new{steps:03}"), rng.vector()),
                1 => notes.set(id, rng.vector()),
                2 => notes.set(id, same.clone()),
                3 => notes.destroy(id),
                _ => {
                    let target = || EntityTarget::ExternalId(id.clone());
                    notes.engine.execute_batch(&[WireOp::Trash { target: target() }]).unwrap();
                    if change == 4 {
                        notes.engine.execute_batch(&[WireOp::Restore { target: target() }]).unwrap();
                    } else {
                        notes.vectors.remove(id);
                    }
                }
            }
        }
        // Some of the changes stay queued across the next step.
        drain_pending_batch(&notes.engine, notes.index, 3).unwrap();
        if steps % 10 == 0 || result.switched_graph {
            assert_searchable(&notes, &mut rng, &format!("step {steps}, switched {switched}"));
        } else if steps % 3 == 0 {
            notes.assert_clean(&format!("step {steps}"));
        }
    }
    assert_eq!(switched, 1);
    notes.drain();
    assert_searchable(&notes, &mut rng, "after the last step");
    // The second half of the node IDs is in use now, and the next compaction goes back to the first.
    for id in notes.vectors.keys().take(notes.vectors.len() / 2).cloned().collect::<Vec<_>>() {
        notes.destroy(&id);
    }
    while notes.vectors.len() < 750 {
        notes.set(&format!("more{:04}", notes.vectors.len()), rng.vector());
    }
    while drain_pending_batch(&notes.engine, notes.index, 64).unwrap().processed > 0 {}
    assert!(stats(&notes.engine, notes.index).unwrap().needs_compaction);
    while step(&notes, 100).needs_compaction {
        notes.assert_clean("second compaction");
    }
    assert_searchable(&notes, &mut rng, "after the second compaction");
    let after = stats(&notes.engine, notes.index).unwrap();
    assert_eq!(after.dead_nodes, 0);
    compact_now(&notes.engine, notes.index).unwrap();
    assert_eq!(stats(&notes.engine, notes.index).unwrap(), after, "the same nodes as compaction in one commit");
}

#[test]
fn compaction_ends_although_new_vectors_keep_arriving() {
    let mut rng = Rng(12);
    let mut notes = with_dead_nodes(&mut rng, 1_100);
    let live = notes.vectors.len();
    let mut copy_steps = 0;
    while !step(&notes, 20).switched_graph {
        copy_steps += 1;
        assert!(copy_steps <= live / 20, "each step must bring the switch closer");
        for i in 0..25 {
            notes.set(&format!("z{copy_steps:03}-{i}"), rng.vector());
        }
        drain_pending_batch(&notes.engine, notes.index, 25).unwrap();
    }
    assert_searchable(&notes, &mut rng, "right after the switch");
}

#[test]
fn an_index_without_live_vectors_compacts_to_nothing() {
    let mut rng = Rng(13);
    let mut notes = with_dead_nodes(&mut rng, 1_100);
    for id in notes.vectors.keys().cloned().collect::<Vec<_>>() {
        notes.destroy(&id);
    }
    assert!(step(&notes, 10).switched_graph, "there is nothing to copy");
    // A vector that arrives while the old graph is being deleted.
    notes.set("late", rng.vector());
    drain_pending_batch(&notes.engine, notes.index, 10).unwrap();
    while step(&notes, 10).needs_compaction {
        notes.assert_clean("clearing");
    }
    notes.assert_clean("done");
    let after = stats(&notes.engine, notes.index).unwrap();
    assert_eq!((after.live_nodes, after.dead_nodes), (1, 0));
    assert_eq!(notes.near(&notes.vectors["late"], 5).len(), 1);
}

#[test]
fn a_rebuild_or_full_compaction_replaces_one_in_progress() {
    let mut rng = Rng(14);
    for rebuild in [true, false] {
        let notes = with_dead_nodes(&mut rng, 1_100);
        for _ in 0..5 {
            assert!(!step(&notes, 20).switched_graph);
        }
        if rebuild {
            notes.registry.rebuild(&notes.engine, Some(notes.index)).unwrap();
        } else {
            compact_now(&notes.engine, notes.index).unwrap();
        }
        assert_eq!(step(&notes, 20), CompactStep { switched_graph: false, needs_compaction: false });
        assert_searchable(&notes, &mut rng, &format!("rebuild {rebuild}"));
    }
}
