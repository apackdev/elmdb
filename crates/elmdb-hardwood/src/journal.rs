//! What the journal says changed, read once for every question about one head.
//!
//! Hardwood answers `Db::changes` by reading the journal from its start, up to 64 MiB of it. Each closure watch asks
//! after each commit, so what one reading found is kept until the head moves on.

use std::cmp::Ordering;
use std::ops::Bound;

use elmdb_storage::locks::sync::{Arc, Mutex};
use hardwood::{Db, Ranges, Seq};

use crate::error::HardwoodError;

/// What there is to say of the commits after some sequence number.
#[derive(Debug)]
pub(crate) enum After<T> {
    /// Every one of them.
    Known(T),
    /// The journal no longer holds them all.
    Trimmed,
    /// A recovery lost the commit of that number, so what was read of it may have been taken back. The commits since
    /// do not say what.
    Lost,
}

impl<T> After<T> {
    pub(crate) fn known(self) -> Option<T> {
        match self {
            Self::Known(changes) => Some(changes),
            Self::Trimmed | Self::Lost => None,
        }
    }
}

/// About how much memory the ranges kept may take.
const KEPT_BYTES: usize = 16 << 20;

/// What the commits after one sequence number changed, up to the newest there was.
#[derive(Debug)]
pub(crate) struct ChangeWindow {
    after: Seq,
    through: Seq,
    /// Commits too large to keep key by key: the last of them, and every tree and name that any of them changed.
    folded: Option<(Seq, Ranges)>,
    /// The commits after those, oldest first.
    commits: Vec<(Seq, Ranges)>,
}

impl ChangeWindow {
    /// `commits` is every commit after `after` up to `through`, oldest first.
    fn new(after: Seq, through: Seq, mut commits: Vec<(Seq, Ranges)>, budget: usize) -> Self {
        let mut bytes = 0;
        let newest_kept = commits.iter().rposition(|(_, ranges)| {
            bytes += size_of_ranges(ranges);
            bytes > budget
        });
        let mut folded = None;
        if let Some(last) = newest_kept {
            let mut all = Ranges::new();
            for (_, ranges) in &commits[..=last] {
                for (tree, _) in ranges.of_trees() {
                    all.tree(tree);
                }
                for names in ranges.of_catalog() {
                    all.names(names.clone());
                }
            }
            folded = Some((commits[last].0, all));
            commits.drain(..=last);
            commits.shrink_to_fit();
        }
        Self { after, through, folded, commits }
    }

    /// The newest commit there was when the journal was read.
    pub(crate) fn through(&self) -> Seq {
        self.through
    }

    /// Whether a commit after `after` may have changed something in `read`.
    pub(crate) fn meets(&self, after: Seq, read: &Ranges) -> bool {
        self.folded(after).is_some_and(|(_, ranges)| ranges.meets(read))
            || self.kept(after).iter().any(|(_, ranges)| ranges.meets(read))
    }

    /// The commits after `after` that are not kept key by key, as the last of them and all they touched.
    pub(crate) fn folded(&self, after: Seq) -> Option<&(Seq, Ranges)> {
        self.folded.as_ref().filter(|(last, _)| *last > after)
    }

    /// The commits after `after` that are kept key by key, oldest first.
    pub(crate) fn kept(&self, after: Seq) -> &[(Seq, Ranges)] {
        &self.commits[self.commits.partition_point(|(seq, _)| *seq <= after)..]
    }
}

fn size_of_ranges(ranges: &Ranges) -> usize {
    let bound = |bound: &Bound<Vec<u8>>| match bound {
        Bound::Included(key) | Bound::Excluded(key) => key.len(),
        Bound::Unbounded => 0,
    };
    let range = |(start, end): &(Bound<Vec<u8>>, Bound<Vec<u8>>)| {
        size_of::<(Bound<Vec<u8>>, Bound<Vec<u8>>)>() + bound(start) + bound(end)
    };
    size_of::<Ranges>()
        + ranges.of_catalog().iter().map(range).sum::<usize>()
        + ranges.of_trees().map(|(tree, held)| tree.len() + held.iter().map(range).sum::<usize>()).sum::<usize>()
}

/// Which commits of earlier epochs the history still holds.
///
/// Every session begins an epoch, and so does the recovery of one that failed. Only a recovery loses commits, and a
/// number is never given twice, so any number of the newest commit's own epoch is of the history. Of an earlier epoch
/// the history holds the commits up to one of them. What is known here is good until the next epoch begins.
#[derive(Default)]
struct History {
    /// The epoch of the newest commit when the journal was read.
    epoch: u32,
    /// The last commit of each earlier epoch that has one after `from`.
    ends: Vec<Seq>,
    from: Seq,
    from_is_held: bool,
}

impl History {
    /// Whether the history to `head` holds `seq`, or `None` if the journal must be read to say.
    fn holds(&self, head: Seq, seq: Seq) -> Option<bool> {
        if seq == Seq::NONE || seq > head || seq.epoch() == head.epoch() {
            return Some(seq <= head);
        }
        if self.epoch != head.epoch() {
            return None;
        }
        if let Some(end) = self.ends.iter().find(|end| end.epoch() == seq.epoch()) {
            return Some(seq <= *end);
        }
        match seq.cmp(&self.from) {
            Ordering::Greater => Some(false),
            Ordering::Equal if self.from_is_held => Some(true),
            _ => None,
        }
    }

    /// Learns from `commits`, which are all after `from`.
    fn learn(&mut self, from: Seq, from_is_held: bool, commits: &[(Seq, Ranges)]) {
        let Some((head, _)) = commits.last() else { return };
        if self.epoch == head.epoch() && (self.from, !self.from_is_held) <= (from, !from_is_held) {
            return;
        }
        let ends = commits.windows(2).filter(|pair| pair[0].0.epoch() != pair[1].0.epoch()).map(|pair| pair[0].0);
        *self = Self { epoch: head.epoch(), ends: ends.collect(), from, from_is_held };
    }
}

/// The last reading of one database's journal, shared by every thread that asks what changed.
#[derive(Default)]
pub(crate) struct LastReading(Mutex<Reading>);

#[derive(Default)]
struct Reading {
    window: Option<Arc<ChangeWindow>>,
    history: History,
    /// The journal no longer holds every commit after this one. What it drops does not come back.
    trimmed_through: Option<Seq>,
}

impl Reading {
    /// What is known of the commits after `after` with `head` the newest, or `None` if the journal must be read.
    fn known(&self, head: Seq, after: Seq) -> Option<After<Arc<ChangeWindow>>> {
        let held = self.history.holds(head, after);
        if held == Some(false) {
            return Some(After::Lost);
        }
        if self.trimmed_through.is_some_and(|trimmed| after <= trimmed) {
            return Some(After::Trimmed);
        }
        let window = self.window.as_ref().filter(|_| held == Some(true))?;
        (window.through == head && window.after <= after).then(|| After::Known(Arc::clone(window)))
    }
}

impl LastReading {
    pub(crate) fn known(&self, head: Seq, after: Seq) -> Option<After<Arc<ChangeWindow>>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).known(head, after)
    }

    /// What the commits after `after` changed. Threads that ask at once wait for one reading.
    pub(crate) fn window(&self, db: &Db, after: Seq) -> Result<After<Arc<ChangeWindow>>, HardwoodError> {
        let mut reading = self.0.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            let head = db.committed();
            if let Some(known) = reading.known(head, after) {
                return Ok(known);
            }
            // Read from before a commit of an earlier epoch, it is the first one found, or a recovery lost it.
            let before = if after.epoch() == head.epoch() {
                after
            } else {
                Seq::new(after.epoch(), after.place().saturating_sub(1))
            };
            // A second start at the same head takes all the journal holds, so that there is no third reading.
            let mut from = before;
            if reading.window.as_ref().is_some_and(|window| window.through == head) {
                from = before.min(db.changes_floor()?);
            }
            let mut commits = read(db, from)?;
            if commits.is_none() && from < after {
                // The journal may begin right after `after`, or was trimmed since the floor was read.
                from = after;
                commits = read(db, from)?;
            }
            let Some(commits) = commits else {
                reading.trimmed_through = reading.trimmed_through.max(Some(after));
                return Ok(After::Trimmed);
            };
            let through = commits.last().map_or(after, |(seq, _)| *seq);
            if through.epoch() != head.epoch() {
                // An epoch began since the head was read, perhaps with a recovery.
                continue;
            }
            // Where the journal begins is either a commit or before every commit of its epoch.
            reading.history.learn(from, from != before || before == after, &commits);
            if commits.is_empty() {
                // Nothing followed `after`, which Hardwood can tell without the journal.
                return Ok(After::Known(Arc::new(ChangeWindow::new(after, after, commits, KEPT_BYTES))));
            }
            let window = Arc::new(ChangeWindow::new(from, through, commits, KEPT_BYTES));
            reading.window = Some(Arc::clone(&window));
            return Ok(match reading.history.holds(through, after) {
                Some(false) => After::Lost,
                _ => After::Known(window),
            });
        }
    }

    /// The ranges of each commit after `after`, key by key.
    pub(crate) fn changes(&self, db: &Db, after: Seq) -> Result<After<Vec<(Seq, Ranges)>>, HardwoodError> {
        Ok(match self.window(db, after)? {
            After::Trimmed => After::Trimmed,
            After::Lost => After::Lost,
            After::Known(window) if window.folded(after).is_none() => After::Known(window.kept(after).to_vec()),
            After::Known(_) => read(db, after)?.map_or(After::Trimmed, After::Known),
        })
    }

    /// Whether the history still holds the commit of `seq`. Also no if the journal was trimmed past it and cannot say.
    pub(crate) fn holds(&self, db: &Db, seq: Seq) -> Result<bool, HardwoodError> {
        let held = self.0.lock().unwrap_or_else(|e| e.into_inner()).history.holds(db.committed(), seq);
        match held {
            Some(held) => Ok(held),
            None => Ok(self.window(db, seq)?.known().is_some()),
        }
    }
}

/// Every commit after `after`, oldest first, or `None` if the journal no longer holds them all.
pub(crate) fn read(db: &Db, after: Seq) -> Result<Option<Vec<(Seq, Ranges)>>, HardwoodError> {
    if after != db.committed() {
        crate::op_counts::record_journal_read();
    }
    Ok(db.changes(after)?)
}

#[cfg(all(test, not(any(loom, shuttle))))]
mod tests {
    use super::*;

    fn seq(place: u32) -> Seq {
        Seq::new(1, place)
    }

    fn key(tree: &[u8], key: &[u8]) -> Ranges {
        let mut ranges = Ranges::new();
        ranges.key(tree, key);
        ranges
    }

    #[test]
    fn a_window_answers_for_every_later_start() {
        let commits = vec![(seq(2), key(b"a", b"2")), (seq(3), key(b"b", b"3")), (seq(4), key(b"a", b"4"))];
        let window = ChangeWindow::new(seq(1), seq(4), commits, KEPT_BYTES);
        assert_eq!(window.through(), seq(4));
        for (after, kept) in [(1, 3), (2, 2), (3, 1), (4, 0)] {
            assert_eq!(window.kept(seq(after)).len(), kept);
            assert!(window.folded(seq(after)).is_none());
        }
        assert!(window.meets(seq(1), &key(b"a", b"2")));
        assert!(!window.meets(seq(2), &key(b"a", b"2")), "that commit is behind the start");
        assert!(window.meets(seq(3), &key(b"a", b"4")));
        assert!(!window.meets(seq(1), &key(b"a", b"3")));
    }

    #[test]
    fn what_is_too_large_to_keep_by_key_is_kept_by_tree() {
        let mut large = Ranges::new();
        for n in 0..100u32 {
            large.key(b"a", &n.to_be_bytes());
        }
        large.name(b"made");
        let small = key(b"b", b"4");
        let budget = size_of_ranges(&small) * 2;
        let commits =
            vec![(seq(2), key(b"c", b"2")), (seq(3), large), (seq(4), small.clone()), (seq(5), key(b"b", b"5"))];
        let window = ChangeWindow::new(seq(1), seq(5), commits, budget);

        assert_eq!(window.kept(seq(1)).iter().map(|(seq, _)| *seq).collect::<Vec<_>>(), [seq(4), seq(5)]);
        assert_eq!(window.folded(seq(1)).map(|(last, _)| *last), Some(seq(3)));
        assert!(window.folded(seq(3)).is_none(), "nothing after that commit was folded");
        assert!(window.meets(seq(1), &key(b"a", b"any key of that tree")));
        assert!(window.meets(seq(2), &key(b"c", b"2")), "folded commits are told apart no more, so it may have");
        let mut name = Ranges::new();
        name.name(b"made");
        assert!(window.meets(seq(1), &name));
        assert!(!window.meets(seq(1), &key(b"b", b"6")), "what is kept by key still answers by key");
        assert!(!window.meets(seq(3), &key(b"a", b"any key of that tree")));
        assert!(window.meets(seq(3), &small));

        let all_folded = ChangeWindow::new(seq(1), seq(2), vec![(seq(2), key(b"a", b"2"))], 0);
        assert!(all_folded.kept(seq(1)).is_empty());
        assert!(all_folded.meets(seq(1), &key(b"a", b"3")));
        assert_eq!(all_folded.through(), seq(2));
    }

    #[test]
    fn a_reading_serves_until_the_head_moves_and_remembers_what_was_trimmed() {
        let window = Arc::new(ChangeWindow::new(seq(2), seq(4), vec![(seq(4), key(b"a", b"4"))], KEPT_BYTES));
        let reading = Reading { window: Some(window), history: History::default(), trimmed_through: Some(seq(1)) };
        assert!(matches!(reading.known(seq(4), seq(2)), Some(After::Known(_))));
        assert!(matches!(reading.known(seq(4), seq(4)), Some(After::Known(_))));
        assert!(reading.known(seq(5), seq(2)).is_none(), "a newer commit is not in it");
        assert!(matches!(reading.known(seq(4), seq(5)), Some(After::Lost)), "the head never goes back otherwise");
        assert!(matches!(reading.known(seq(5), seq(1)), Some(After::Trimmed)));
        assert!(Reading { trimmed_through: None, ..reading }.known(seq(4), seq(1)).is_none());
    }

    #[test]
    fn an_earlier_epoch_is_held_up_to_where_it_ended() {
        let at = Seq::new;
        let commits = |seqs: &[Seq]| seqs.iter().map(|seq| (*seq, Ranges::new())).collect::<Vec<_>>();
        let mut history = History::default();
        let head = at(5, 2);
        for (seq, held) in [(Seq::NONE, true), (at(5, 1), true), (head, true), (at(5, 3), false), (at(6, 1), false)] {
            assert_eq!(history.holds(head, seq), Some(held), "{seq:?} needs no reading");
        }
        assert_eq!(history.holds(head, at(3, 8)), None);

        // Read from right before (3, 8), which is not there. Epoch 4 made no commit that lasted.
        history.learn(at(3, 7), false, &commits(&[at(5, 1), head]));
        assert_eq!(history.holds(head, at(3, 8)), Some(false));
        assert_eq!(history.holds(head, at(4, 1)), Some(false));
        assert_eq!(history.holds(head, at(3, 7)), None, "nothing said that this one is");
        history.learn(at(3, 7), true, &commits(&[at(5, 1), head]));
        assert_eq!(history.holds(head, at(3, 7)), Some(true));

        history.learn(at(2, 9), false, &commits(&[at(3, 1), at(3, 7), at(5, 1), head]));
        for (seq, held) in [(at(3, 1), true), (at(3, 7), true), (at(3, 8), false), (at(2, 10), false)] {
            assert_eq!(history.holds(head, seq), Some(held), "{seq:?}");
        }
        // A later reading that starts later knows less.
        history.learn(at(5, 1), true, &commits(&[head]));
        assert_eq!(history.holds(at(5, 9), at(3, 7)), Some(true));
        assert_eq!(history.holds(at(6, 1), at(3, 7)), None, "another epoch may have begun with a recovery");
    }
}
