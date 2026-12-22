//! How many storage operations a text index needs for one change and for one search.

mod support;

use std::collections::BTreeMap;

use elmdb_engine::{EntityKey, FieldId, PackedRow, RowHeader, TypeId};
use elmdb_projections::text;
use elmdb_sim::{SimKvConfig, SimKvStore, SimRng};
use elmdb_storage::{DbFlags, KvMut, KvStore};
use elmdb_wire::CanonicalValue;
use support::Counted;

const FIELDS: [(FieldId, u16); 1] = [(FieldId(1), 1)];

fn row(text: &str) -> PackedRow {
    PackedRow {
        header: RowHeader::new(TypeId(1), 1, "note".into(), 1, 0, 0, 0),
        fields: BTreeMap::from([(FieldId(1), CanonicalValue::String(text.to_owned()))]),
        extra: BTreeMap::new(),
    }
}

fn word(rank: usize) -> String {
    const SYLLABLES: [&str; 8] = ["ka", "lo", "mi", "ten", "ra", "su", "vor", "ne"];
    format!("{:o}", rank + 64).bytes().map(|digit| SYLLABLES[usize::from(digit - b'0')]).collect()
}

/// Text of `words` words in which the word of rank `r` is about `1 / r` as frequent as the first.
fn message(rng: &mut SimRng, words: usize) -> String {
    let words: Vec<String> = (0..words)
        .map(|_| {
            let unit = rng.gen_range(1 << 30) as f64 / f64::from(1 << 30);
            word(4000f64.powf(unit) as usize)
        })
        .collect();
    words.join(" ")
}

#[test]
fn appending_a_word_leaves_the_postings_of_the_other_words_alone() {
    let store = SimKvStore::new(SimKvConfig::default());
    let mut txn = store.begin_write().unwrap();
    let db = txn.open_subdb("words", DbFlags::DEFAULT).unwrap();
    let mut rng = SimRng::seeded(5);
    let texts: Vec<String> = (0..400).map(|_| message(&mut rng, 200)).collect();
    for (key, text) in (0u64..).zip(&texts) {
        text::apply_delta(&mut txn, db, &FIELDS, EntityKey(key), None, Some(&row(text))).unwrap();
    }
    for (key, addition) in [(100usize, texts[100].split(' ').next().unwrap().to_owned()), (101, word(5000))] {
        let (before, after) = (row(&texts[key]), row(&format!("{} {addition}", texts[key])));
        let mut counted = Counted::new(&mut txn);
        text::apply_delta(&mut counted, db, &FIELDS, EntityKey(key as u64), Some(&before), Some(&after)).unwrap();
        println!("append to {} B: {:?}", texts[key].len(), counted.counts);
        // Statistics, the note's terms, the length table, and the dictionary entry, posting block and
        // position block of the one word.
        assert!(counted.counts.gets.get() <= 7, "{:?}", counted.counts);
        assert!(counted.counts.puts.get() <= 6, "{:?}", counted.counts);
        assert_eq!(counted.counts.scans.get(), 0);
    }
}

#[test]
fn a_search_for_a_common_word_reads_each_bucket_at_most_once() {
    let store = SimKvStore::new(SimKvConfig::default());
    let mut txn = store.begin_write().unwrap();
    let db = txn.open_subdb("words", DbFlags::DEFAULT).unwrap();
    let mut rng = SimRng::seeded(9);
    let notes = 3_840u64;
    let buckets = notes as usize / 128;
    for key in 0..notes {
        // Every note has the common word, and a few have it often.
        let filler = 5 + rng.gen_range(60);
        let repeats = if (1000..1020).contains(&key) { 12 } else { 1 };
        let text = format!("{} {}", vec!["common"; repeats].join(" "), message(&mut rng, filler));
        text::apply_delta(&mut txn, db, &FIELDS, EntityKey(key), None, Some(&row(&text))).unwrap();
    }
    for (query, terms) in
        [("common".to_owned(), 1), (format!("common {}", word(1)), 2), (format!("common {}", word(3000)), 2)]
    {
        let counted = Counted::new(&mut txn);
        let (hits, stats) = text::search_bmw_full(&counted, db, &query, 10, false, false, None, None).unwrap();
        println!("{query:?}: scored {} of {notes}, {:?}", stats.docs_scored, counted.counts);
        // Statistics, a dictionary entry per term, and one length table per bucket for all terms together.
        assert!(counted.counts.gets.get() <= 1 + terms + buckets, "{query:?}: {:?}", counted.counts);
        assert!(stats.docs_scored < notes as usize, "{query:?}: no block was skipped");
        assert_eq!(hits, text::search_exhaustive_reference(&txn, db, &query, 10, false, None).unwrap(), "{query:?}");
    }
    // Once the notes with many repeats are found, no other block can beat them, whatever its lengths.
    let counted = Counted::new(&mut txn);
    text::search_bmw_full(&counted, db, "common", 10, false, false, None, None).unwrap();
    assert!(counted.counts.gets.get() < buckets / 2, "{:?}", counted.counts);
}
