//! How many storage operations a text index needs for one change and for one search.

use std::cell::Cell;
use std::collections::BTreeMap;

use elmdb_engine::{EntityKey, FieldId, PackedRow, RowHeader, TypeId};
use elmdb_projections::text;
use elmdb_sim::{SimKvConfig, SimKvStore, SimRng};
use elmdb_storage::{DbFlags, KvBytes, KvCursor, KvMut, KvRead, KvStore, StorageError, SubDbHandle};
use elmdb_wire::CanonicalValue;

type Stored<T> = Result<T, StorageError>;

#[derive(Debug, Default)]
struct Counts {
    gets: Cell<usize>,
    puts: Cell<usize>,
    dels: Cell<usize>,
    /// Cursor seeks and steps.
    scans: Cell<usize>,
    bytes_read: Cell<usize>,
    bytes_written: Cell<usize>,
}

fn add(cell: &Cell<usize>, n: usize) {
    cell.set(cell.get() + n);
}

/// A transaction that counts what goes through it.
struct Counted<'t, T> {
    txn: &'t mut T,
    counts: Counts,
}

impl<'t, T> Counted<'t, T> {
    fn new(txn: &'t mut T) -> Self {
        Self { txn, counts: Counts::default() }
    }
}

struct CountedCursor<'a, C> {
    cursor: C,
    counts: &'a Counts,
}

type Entry<'a> = Option<(KvBytes<'a>, KvBytes<'a>)>;

impl<C> CountedCursor<'_, C> {
    fn count<'e>(&self, entry: Entry<'e>) -> Entry<'e> {
        add(&self.counts.scans, 1);
        add(&self.counts.bytes_read, entry.as_ref().map_or(0, |(k, v)| k.len() + v.len()));
        entry
    }
}

impl<'a, C: KvCursor<'a>> KvCursor<'a> for CountedCursor<'_, C> {
    fn first(&mut self) -> Stored<Entry<'a>> {
        let entry = self.cursor.first()?;
        Ok(self.count(entry))
    }
    fn last(&mut self) -> Stored<Entry<'a>> {
        let entry = self.cursor.last()?;
        Ok(self.count(entry))
    }
    fn seek_ge(&mut self, key: &[u8]) -> Stored<Entry<'a>> {
        let entry = self.cursor.seek_ge(key)?;
        Ok(self.count(entry))
    }
    fn seek_exact(&mut self, key: &[u8]) -> Stored<Option<KvBytes<'a>>> {
        add(&self.counts.scans, 1);
        self.cursor.seek_exact(key)
    }
    fn next(&mut self) -> Stored<Entry<'a>> {
        let entry = self.cursor.next()?;
        Ok(self.count(entry))
    }
    fn prev(&mut self) -> Stored<Entry<'a>> {
        let entry = self.cursor.prev()?;
        Ok(self.count(entry))
    }
}

impl<T: KvRead> KvRead for Counted<'_, T> {
    type Cursor<'a>
        = CountedCursor<'a, T::Cursor<'a>>
    where
        Self: 'a;
    fn get(&self, db: SubDbHandle, key: &[u8]) -> Stored<Option<KvBytes<'_>>> {
        let value = self.txn.get(db, key)?;
        add(&self.counts.gets, 1);
        add(&self.counts.bytes_read, value.as_ref().map_or(0, |v| v.len()));
        Ok(value)
    }
    fn cursor(&self, db: SubDbHandle) -> Stored<Self::Cursor<'_>> {
        Ok(CountedCursor { cursor: self.txn.cursor(db)?, counts: &self.counts })
    }
    fn entries(&self, db: SubDbHandle) -> Stored<u64> {
        self.txn.entries(db)
    }
    fn open_subdb_existing(&self, name: &str, flags: DbFlags) -> Stored<Option<SubDbHandle>> {
        self.txn.open_subdb_existing(name, flags)
    }
    fn is_integer_key(&self, db: SubDbHandle) -> Stored<bool> {
        self.txn.is_integer_key(db)
    }
    fn txnid(&self) -> u64 {
        self.txn.txnid()
    }
    // As on hardwood, where counting the skipped blocks of a term reads none of them.
    fn count_in(&self, _: SubDbHandle, _: std::ops::Bound<&[u8]>, _: std::ops::Bound<&[u8]>) -> Stored<Option<u64>> {
        Ok(Some(0))
    }
}

impl<T: KvMut> KvMut for Counted<'_, T> {
    fn open_subdb(&mut self, name: &str, flags: DbFlags) -> Stored<SubDbHandle> {
        self.txn.open_subdb(name, flags)
    }
    fn put(&mut self, db: SubDbHandle, key: &[u8], value: &[u8]) -> Stored<()> {
        add(&self.counts.puts, 1);
        add(&self.counts.bytes_written, key.len() + value.len());
        self.txn.put(db, key, value)
    }
    fn put_no_overwrite(&mut self, db: SubDbHandle, key: &[u8], value: &[u8]) -> Stored<bool> {
        add(&self.counts.puts, 1);
        self.txn.put_no_overwrite(db, key, value)
    }
    fn del(&mut self, db: SubDbHandle, key: &[u8]) -> Stored<bool> {
        add(&self.counts.dels, 1);
        self.txn.del(db, key)
    }
    fn truncate(&mut self, db: SubDbHandle) -> Stored<()> {
        self.txn.truncate(db)
    }
}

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
