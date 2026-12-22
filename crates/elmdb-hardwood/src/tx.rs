//! A write that notes what it changes.
//!
//! Hardwood tells what a commit changed by reading the journal from its start. Every write of this crate goes through
//! [`Tx`], so what a commit of this process changed is known without that, and [`crate::journal`] adds it to what it
//! last read.

use std::ops::{Bound, ControlFlow};

use hardwood::{Error, Loaded, Ranges, Row, Sealed, Seq, TxLoading};

pub(crate) type KeyRange = (Bound<Vec<u8>>, Bound<Vec<u8>>);

/// Hardwood's tree of feed consumers' cursors, which [`Tx::advance`] and [`Tx::end_cursor`] write.
const HARDWOOD_CURSORS_TREE: &[u8] = b"\0cursors";

/// About how much memory the notes of one write may take. Of a larger one the journal is asked.
const NOTED_BYTES: usize = 16 << 20;

/// What one commit changed.
#[derive(Debug, Clone)]
pub(crate) struct CommitChange {
    pub(crate) seq: Seq,
    pub(crate) ranges: Ranges,
    /// Whether the commit said that it changes only how things are stored. Beside `ranges`, because nothing but
    /// Hardwood can say so in them.
    pub(crate) maintains: bool,
}

impl From<(Seq, Ranges)> for CommitChange {
    fn from((seq, ranges): (Seq, Ranges)) -> Self {
        let maintains = ranges.maintains();
        Self { seq, ranges, maintains }
    }
}

/// What a write has changed so far. It holds at least what Hardwood will say of the commit
/// (`hardwood_kernel::tracked::dirty`), or nothing if that is not known.
#[derive(Default)]
pub(crate) struct ChangeLog(Option<Noted>);

#[derive(Default)]
struct Noted {
    trees: Vec<NotedTree>,
    changes: Vec<Change>,
    bytes: usize,
}

struct NotedTree {
    name: Vec<u8>,
    /// Whether the write is known to have the tree, or its name is noted. A put makes a tree that is not there.
    there: bool,
}

/// A change of the tree at an index of [`Noted::trees`].
enum Change {
    Key(usize, Vec<u8>),
    Range(usize, KeyRange),
    /// The tree was made, so whoever found none by its name found something else.
    Name(usize),
    Maintains,
}

impl ChangeLog {
    /// A log that notes, until it can not.
    pub(crate) fn noting() -> Self {
        Self(Some(Noted::default()))
    }

    /// Where to go back to if what follows is undone.
    pub(crate) fn mark(&self) -> usize {
        self.0.as_ref().map_or(0, |noted| noted.changes.len())
    }

    pub(crate) fn undo_to(&mut self, mark: usize) {
        if let Some(noted) = &mut self.0 {
            for undone in noted.changes.drain(mark..) {
                noted.bytes -= undone.size();
            }
            // A tree the undone part made is gone, and one it dropped is back.
            noted.trees.iter_mut().for_each(|tree| tree.there = false);
        }
    }

    /// Something happened of which it is not known what it changed.
    pub(crate) fn give_up(&mut self) {
        self.0 = None;
    }

    fn note(&mut self, tree: &[u8], change: impl FnOnce(usize) -> Change) {
        let Some(noted) = &mut self.0 else { return };
        let tree = noted.tree(tree);
        let change = change(tree);
        noted.bytes += change.size();
        noted.changes.push(change);
        if noted.bytes > NOTED_BYTES {
            self.give_up();
        }
    }

    fn note_key(&mut self, tree: &[u8], key: &[u8]) {
        self.note(tree, |tree| Change::Key(tree, key.to_vec()));
    }

    /// The tree is another one now, or none.
    fn note_tree(&mut self, tree: &[u8]) {
        self.note(tree, |tree| Change::Range(tree, (Bound::Unbounded, Bound::Unbounded)));
        self.note(tree, Change::Name);
    }

    /// The cursor of `name` moved or ended. Whether that made Hardwood's tree of cursors is not said, so it may have.
    fn note_cursor(&mut self, name: &[u8]) {
        self.note_key(HARDWOOD_CURSORS_TREE, name);
        self.note(HARDWOOD_CURSORS_TREE, Change::Name);
    }

    /// What the write changed, as the commit `seq`, or `None` if that is not known.
    pub(crate) fn into_change(self, seq: Seq) -> Option<CommitChange> {
        let Noted { trees, mut changes, .. } = self.0?;
        // `Ranges` adds what begins past its last range at once, and moves those behind anything else.
        changes.sort_unstable_by(|a, b| a.begins().cmp(&b.begins()));
        let mut ranges = Ranges::new();
        let mut maintains = false;
        for change in changes {
            match change {
                Change::Key(tree, key) => ranges.key(&trees[tree].name, &key),
                Change::Range(tree, range) => ranges.range(&trees[tree].name, range),
                Change::Name(tree) => ranges.name(&trees[tree].name),
                Change::Maintains => maintains = true,
            }
        }
        Some(CommitChange { seq, ranges, maintains })
    }
}

impl Noted {
    fn tree(&mut self, name: &[u8]) -> usize {
        self.trees.iter().position(|tree| tree.name == name).unwrap_or_else(|| {
            self.trees.push(NotedTree { name: name.to_vec(), there: false });
            self.trees.len() - 1
        })
    }
}

impl Change {
    /// Its tree, and about where in it the change begins.
    fn begins(&self) -> (usize, &[u8]) {
        match self {
            Self::Key(tree, key) | Self::Range(tree, (Bound::Included(key) | Bound::Excluded(key), _)) => (*tree, key),
            Self::Range(tree, (Bound::Unbounded, _)) | Self::Name(tree) => (*tree, &[]),
            Self::Maintains => (0, &[]),
        }
    }

    fn size(&self) -> usize {
        let bound = |bound: &Bound<Vec<u8>>| match bound {
            Bound::Included(key) | Bound::Excluded(key) => key.len(),
            Bound::Unbounded => 0,
        };
        size_of::<Self>()
            + match self {
                Self::Key(_, key) => key.len(),
                Self::Range(_, (start, end)) => bound(start) + bound(end),
                Self::Name(_) | Self::Maintains => 0,
            }
    }
}

/// Hardwood's write transaction, which also notes what it changes. Its methods are those of [`hardwood::Tx`].
pub struct Tx<'a, 'r> {
    tx: &'a mut hardwood::Tx<'r>,
    log: &'a mut ChangeLog,
}

enum UnitError<E> {
    Hardwood(Error),
    Inner(E),
}

impl<E> From<Error> for UnitError<E> {
    fn from(err: Error) -> Self {
        Self::Hardwood(err)
    }
}

/// The operations that change something.
impl<'a, 'r> Tx<'a, 'r> {
    pub(crate) fn new(tx: &'a mut hardwood::Tx<'r>, log: &'a mut ChangeLog) -> Self {
        Self { tx, log }
    }

    pub(crate) fn reborrow(&mut self) -> Tx<'_, 'r> {
        Tx { tx: self.tx, log: self.log }
    }

    /// Notes what the write changes from here on. It has changed nothing yet.
    pub(crate) fn note_changes(&mut self, log: ChangeLog) {
        *self.log = log;
    }

    /// Runs `change` and notes what it did. What a refused change left is not known.
    fn changing<T>(
        &mut self,
        change: impl FnOnce(&mut hardwood::Tx<'r>) -> Result<T, Error>,
        note: impl FnOnce(&mut ChangeLog, &T),
    ) -> Result<T, Error> {
        let changed = change(self.tx);
        match &changed {
            Ok(changed) => note(self.log, changed),
            Err(_) => self.log.give_up(),
        }
        changed
    }

    /// Notes that a put makes `tree`, if it is not there.
    fn before_put(&mut self, tree: &[u8]) {
        let Some(noted) = &mut self.log.0 else { return };
        let at = noted.tree(tree);
        if noted.trees[at].there {
            return;
        }
        noted.trees[at].there = true;
        match self.tx.made(tree) {
            Ok(Some(_)) => {}
            Ok(None) => self.log.note(tree, Change::Name),
            Err(_) => self.log.give_up(),
        }
    }

    pub fn put(&mut self, tree: &[u8], key: &[u8], value: &[u8]) -> Result<bool, Error> {
        self.before_put(tree);
        self.changing(|tx| tx.put(tree, key, value), |log, _| log.note_key(tree, key))
    }

    pub fn append(&mut self, tree: &[u8], key: &[u8], bytes: &[u8]) -> Result<bool, Error> {
        self.before_put(tree);
        self.changing(|tx| tx.append(tree, key, bytes), |log, _| log.note_key(tree, key))
    }

    pub fn link(&mut self, tree: &[u8], key: &[u8], sealed: &Sealed) -> Result<bool, Error> {
        self.before_put(tree);
        self.changing(|tx| tx.link(tree, key, sealed), |log, _| log.note_key(tree, key))
    }

    pub fn delete(&mut self, tree: &[u8], key: &[u8]) -> Result<bool, Error> {
        self.changing(
            |tx| tx.delete(tree, key),
            |log, was| {
                if *was {
                    log.note_key(tree, key);
                }
            },
        )
    }

    pub fn delete_range(&mut self, tree: &[u8], range: &KeyRange) -> Result<u64, Error> {
        self.changing(
            |tx| tx.delete_range(tree, range),
            |log, gone| {
                if *gone > 0 {
                    log.note(tree, |tree| Change::Range(tree, range.clone()));
                }
            },
        )
    }

    pub fn plant(&mut self, tree: &[u8], loaded: &Loaded) -> Result<(), Error> {
        self.changing(
            |tx| tx.plant(tree, loaded),
            // Without rows it is made as a put makes it.
            |log, ()| if loaded.count() == 0 { log.note(tree, Change::Name) } else { log.note_tree(tree) },
        )
    }

    pub fn drop_tree(&mut self, tree: &[u8]) -> Result<bool, Error> {
        self.changing(
            |tx| tx.drop_tree(tree),
            |log, was| {
                if *was {
                    log.note_tree(tree);
                }
            },
        )
    }

    pub fn advance(&mut self, name: &[u8], after: Option<Seq>, seq: Seq) -> Result<(), Error> {
        self.changing(|tx| tx.advance(name, after, seq), |log, ()| log.note_cursor(name))
    }

    pub fn end_cursor(&mut self, name: &[u8], after: Seq) -> Result<(), Error> {
        self.changing(|tx| tx.end_cursor(name, after), |log, ()| log.note_cursor(name))
    }

    pub fn maintains(&mut self) -> Result<(), Error> {
        self.tx.maintains()?;
        if let Some(noted) = &mut self.log.0 {
            noted.changes.push(Change::Maintains);
            noted.bytes += Change::Maintains.size();
        }
        Ok(())
    }

    pub fn unit<T, E: From<Error>>(&mut self, unit: impl FnOnce(&mut Tx<'_, '_>) -> Result<T, E>) -> Result<T, E> {
        let mark = self.log.mark();
        let log = &mut *self.log;
        let answer = self.tx.unit(|tx| unit(&mut Tx { tx, log: &mut *log }).map_err(UnitError::Inner));
        answer.map_err(|err| match err {
            UnitError::Inner(err) => {
                log.undo_to(mark);
                err
            }
            // Whether the unit's work was kept or undone is not said.
            UnitError::Hardwood(err) => {
                log.give_up();
                E::from(err)
            }
        })
    }
}

/// The operations that change nothing.
impl Tx<'_, '_> {
    /// Loads a tree aside. Only [`Tx::plant`] puts it into the database.
    pub fn load(&mut self) -> TxLoading<'_> {
        self.tx.load()
    }

    pub fn get(&mut self, tree: &[u8], key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        self.tx.get(tree, key)
    }

    pub fn scan(&mut self, tree: &[u8], range: &KeyRange, reverse: bool, limit: usize) -> Result<Vec<Row>, Error> {
        self.tx.scan(tree, range, reverse, limit)
    }

    pub fn get_with<T>(&mut self, tree: &[u8], key: &[u8], with: impl FnOnce(&[u8]) -> T) -> Result<Option<T>, Error> {
        self.tx.get_with(tree, key, with)
    }

    pub fn get_many_with<K: AsRef<[u8]>>(
        &mut self,
        tree: &[u8],
        keys: &[K],
        each: impl FnMut(usize, Option<&[u8]>),
    ) -> Result<(), Error> {
        self.tx.get_many_with(tree, keys, each)
    }

    pub fn scan_with<B>(
        &mut self,
        tree: &[u8],
        range: &KeyRange,
        reverse: bool,
        each: impl FnMut(&[u8], &[u8]) -> ControlFlow<B>,
    ) -> Result<Option<B>, Error> {
        self.tx.scan_with(tree, range, reverse, each)
    }

    pub fn made(&mut self, tree: &[u8]) -> Result<Option<Seq>, Error> {
        self.tx.made(tree)
    }

    pub fn count(&mut self, tree: &[u8]) -> Result<u64, Error> {
        self.tx.count(tree)
    }

    pub fn count_in(&mut self, tree: &[u8], range: &KeyRange) -> Result<u64, Error> {
        self.tx.count_in(tree, range)
    }

    pub fn rank(&mut self, tree: &[u8], key: &[u8]) -> Result<u64, Error> {
        self.tx.rank(tree, key)
    }

    pub fn select(&mut self, tree: &[u8], n: u64) -> Result<Option<Row>, Error> {
        self.tx.select(tree, n)
    }

    pub fn holds(&mut self, seq: Seq) -> Result<bool, Error> {
        self.tx.holds(seq)
    }

    pub fn reads_from(&self) -> Result<Seq, Error> {
        self.tx.reads_from()
    }

    pub fn started_with_user_trees(&mut self) -> Result<bool, Error> {
        self.tx.started_with_user_trees()
    }

    pub fn seq(&self) -> Result<Seq, Error> {
        self.tx.seq()
    }
}

#[cfg(test)]
mod tests;
