//! Counts the storage operations of a transaction.

use std::cell::Cell;

use elmdb_storage::{DbFlags, KvBytes, KvCursor, KvMut, KvRead, StorageError, SubDbHandle};

type Stored<T> = Result<T, StorageError>;

#[derive(Debug, Default)]
pub struct Counts {
    pub gets: Cell<usize>,
    pub puts: Cell<usize>,
    pub dels: Cell<usize>,
    /// Cursor seeks and steps.
    pub scans: Cell<usize>,
    pub bytes_read: Cell<usize>,
    pub bytes_written: Cell<usize>,
}

fn add(cell: &Cell<usize>, n: usize) {
    cell.set(cell.get() + n);
}

/// A transaction that counts what goes through it.
pub struct Counted<'t, T> {
    txn: &'t mut T,
    pub counts: Counts,
}

impl<'t, T> Counted<'t, T> {
    pub fn new(txn: &'t mut T) -> Self {
        Self { txn, counts: Counts::default() }
    }
}

pub struct CountedCursor<'a, C> {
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
    fn seek_within(&mut self, prefix: &[u8], from: &[u8]) -> Stored<Entry<'a>> {
        let entry = self.cursor.seek_within(prefix, from)?;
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
