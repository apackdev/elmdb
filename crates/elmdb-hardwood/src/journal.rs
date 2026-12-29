//! What the journal says changed, read once for every question about one head.
//!
//! Hardwood answers `Db::changes` by reading the journal from its start, up to 64 MiB of it. Each closure watch asks
//! after each commit, so what one reading found is kept, and what this process then commits is added to it. A commit
//! that anyone else makes, or of which it is not known exactly what it changed, takes another reading.

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::ops::Bound;

use elmdb_storage::locks::sync::{Arc, Mutex};
use hardwood::{Db, Ranges, Seq};

use crate::error::HardwoodError;
use crate::tx::{ChangeLog, CommitChange, KeyRange};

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

/// How many commits in a row are added to a reading that nobody asks for. Then nobody watches any more.
const UNASKED_COMMITS: u32 = 1024;

/// What the commits after one sequence number changed, up to the newest there was.
#[derive(Debug, Clone)]
pub(crate) struct ChangeWindow {
    after: Seq,
    through: Seq,
    /// Commits too large to keep key by key: the last of them, and every tree and name that any of them changed.
    folded: Option<(Seq, Ranges)>,
    /// The commits after those, oldest first.
    commits: VecDeque<Arc<CommitChange>>,
    /// About how much memory those take.
    bytes: usize,
}

impl ChangeWindow {
    /// `commits` is every commit after `after` up to `through`, oldest first.
    fn new(after: Seq, through: Seq, commits: Vec<(Seq, Ranges)>, budget: usize) -> Self {
        let bytes = commits.iter().map(|(_, ranges)| size_of_ranges(ranges)).sum();
        let commits = commits.into_iter().map(|commit| Arc::new(commit.into())).collect();
        let mut window = Self { after, through, folded: None, commits, bytes };
        window.fold_to(budget);
        window
    }

    /// Adds the commit right after the last.
    fn push(&mut self, change: CommitChange, budget: usize) {
        self.through = change.seq;
        self.bytes += size_of_ranges(&change.ranges);
        self.commits.push_back(Arc::new(change));
        self.fold_to(budget);
    }

    fn fold_to(&mut self, budget: usize) {
        while self.bytes > budget
            && let Some(oldest) = self.commits.pop_front()
        {
            self.bytes -= size_of_ranges(&oldest.ranges);
            let (last, all) = self.folded.get_or_insert_with(|| (oldest.seq, Ranges::new()));
            *last = oldest.seq;
            for (tree, _) in oldest.ranges.of_trees() {
                all.tree(tree);
            }
            for names in oldest.ranges.of_catalog() {
                all.names(names.clone());
            }
        }
    }

    /// The newest commit it tells of.
    pub(crate) fn through(&self) -> Seq {
        self.through
    }

    /// Whether a commit after `after` may have changed something in `read`.
    pub(crate) fn meets(&self, after: Seq, read: &Ranges) -> bool {
        self.folded(after).is_some_and(|(_, ranges)| ranges.meets(read))
            || self.kept(after).any(|commit| commit.ranges.meets(read))
    }

    /// The commits after `after` that are not kept key by key, as the last of them and all they touched.
    pub(crate) fn folded(&self, after: Seq) -> Option<&(Seq, Ranges)> {
        self.folded.as_ref().filter(|(last, _)| *last > after)
    }

    /// The commits after `after` that are kept key by key, oldest first.
    pub(crate) fn kept(&self, after: Seq) -> impl ExactSizeIterator<Item = &CommitChange> {
        self.commits.range(self.commits.partition_point(|commit| commit.seq <= after)..).map(|commit| &**commit)
    }
}

/// About how much memory `ranges` take. A map has room for eleven entries once it has one, and a list for four.
fn size_of_ranges(ranges: &Ranges) -> usize {
    let bound = |bound: &Bound<Vec<u8>>| match bound {
        Bound::Included(key) | Bound::Excluded(key) => key.len(),
        Bound::Unbounded => 0,
    };
    let list = |ranges: &[KeyRange]| {
        let room = if ranges.is_empty() { 0 } else { ranges.len().max(4) };
        room * size_of::<KeyRange>() + ranges.iter().map(|(start, end)| bound(start) + bound(end)).sum::<usize>()
    };
    let (mut trees, mut held) = (0, 0);
    for (tree, ranges) in ranges.of_trees() {
        trees += 1;
        held += tree.len() + list(ranges);
    }
    let room = usize::next_multiple_of(trees, 11) * size_of::<(Vec<u8>, Vec<KeyRange>)>();
    size_of::<CommitChange>() + list(ranges.of_catalog()) + room + held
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
        // mutant-skip: replace > with >= in History::holds
        // `head` itself is of its own epoch, so the last condition holds for it anyway.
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
    /// How many commits were added to the window since anyone asked for it.
    unasked: u32,
}

impl Reading {
    /// What is known of the commits after `after` with `head` the newest, or `None` if the journal must be read.
    fn known(&mut self, head: Seq, after: Seq) -> Option<After<Arc<ChangeWindow>>> {
        self.unasked = 0;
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

    /// Adds `change`, the commit right after `base`, if the window ends at `base`.
    fn follow(&mut self, base: Seq, change: CommitChange, budget: usize) {
        let Some(window) = self.window.as_mut().filter(|window| window.through == base) else { return };
        self.unasked += 1;
        if self.unasked > UNASKED_COMMITS {
            self.window = None;
        } else if let Some(window) = Arc::get_mut(window) {
            window.push(change, budget);
        } else {
            let mut longer = (**window).clone();
            longer.push(change, budget);
            *window = Arc::new(longer);
        }
    }
}

impl LastReading {
    pub(crate) fn known(&self, head: Seq, after: Seq) -> Option<After<Arc<ChangeWindow>>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).known(head, after)
    }

    /// A log for a write that builds on `base`. It notes nothing if there is no reading to add the commit to.
    pub(crate) fn log_after(&self, base: Seq) -> ChangeLog {
        // Whoever has the lock may be reading the journal, up to `base` it may be.
        let ends_here = self
            .0
            .try_lock()
            .map_or(true, |reading| reading.window.as_ref().is_some_and(|window| window.through == base));
        if ends_here { ChangeLog::noting() } else { ChangeLog::default() }
    }

    /// Adds what a write that built on `base` committed as `seq`. Hardwood's own commit of a new epoch comes between
    /// the two if one was made, and one that wrote nothing is no commit.
    pub(crate) fn follow(&self, base: Seq, seq: Seq, log: ChangeLog) {
        if seq.epoch() != base.epoch() || Some(seq.place()) != base.place().checked_add(1) {
            return;
        }
        let Some(change) = log.into_change(seq) else { return };
        // A commit does not wait for whoever reads the journal: that reading may have this commit, or takes another.
        if let Ok(mut reading) = self.0.try_lock() {
            reading.follow(base, change, KEPT_BYTES);
        }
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
            reading.history.learn(from, begins_at_a_commit(from, before, after), &commits);
            if commits.is_empty() {
                // Nothing followed `after`, which Hardwood can tell without the journal. What follows is added to this,
                // unless what is kept goes further back.
                let window = Arc::new(ChangeWindow::new(after, after, commits, KEPT_BYTES));
                if reading.window.as_ref().is_none_or(|kept| kept.through != after) {
                    reading.window = Some(Arc::clone(&window));
                }
                return Ok(After::Known(window));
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
            // Only Hardwood can say in ranges that a commit maintains.
            After::Known(window)
                if window.folded(after).is_none()
                    && window.kept(after).all(|commit| commit.maintains == commit.ranges.maintains()) =>
            {
                After::Known(window.kept(after).map(|commit| (commit.seq, commit.ranges.clone())).collect())
            }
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

/// Whether the history holds `from`, after which a reading began that was asked for the commits after `after`. It would
/// have begun after `before`, which is `after` itself or the number right before it, which no commit may have.
fn begins_at_a_commit(from: Seq, before: Seq, after: Seq) -> bool {
    // Where the journal begins is either a commit or before every commit of its epoch.
    from != before || before == after
}

/// Every commit after `after`, oldest first, or `None` if the journal no longer holds them all.
pub(crate) fn read(db: &Db, after: Seq) -> Result<Option<Vec<(Seq, Ranges)>>, HardwoodError> {
    // mutant-skip: replace != with == in read
    // Only a counter depends on it, which is compiled out without `op-counts` (`crates/elmdb/tests/read_counts.rs`).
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

        assert_eq!(window.kept(seq(1)).map(|commit| commit.seq).collect::<Vec<_>>(), [seq(4), seq(5)]);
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
        assert_eq!(all_folded.kept(seq(1)).len(), 0);
        assert!(all_folded.meets(seq(1), &key(b"a", b"3")));
        assert_eq!(all_folded.through(), seq(2));
    }

    #[test]
    fn what_ranges_take_counts_the_room_of_every_map_and_list() {
        let mut ranges = Ranges::new();
        let commit = size_of::<CommitChange>();
        assert_eq!(size_of_ranges(&ranges), commit);
        ranges.names((Bound::Included(b"made".to_vec()), Bound::Unbounded));
        let catalog = 4 * size_of::<KeyRange>() + 4;
        assert_eq!(size_of_ranges(&ranges), commit + catalog);

        let entry = size_of::<(Vec<u8>, Vec<KeyRange>)>();
        // Each tree has a name of one byte and one range with two ends of two bytes.
        let tree = 1 + 4 * size_of::<KeyRange>() + 4;
        for (trees, room) in (1u8..=12).zip([11; 11].into_iter().chain([22])) {
            ranges.range(&[trees], (Bound::Included(b"ab".to_vec()), Bound::Excluded(b"cd".to_vec())));
            let expected = commit + catalog + room * entry + usize::from(trees) * tree;
            assert_eq!(size_of_ranges(&ranges), expected, "{trees} trees");
        }
        // A list of five has outgrown the room for four.
        for n in 1..5u8 {
            ranges.range(&[1], (Bound::Included(vec![b'd', n]), Bound::Excluded(vec![b'd', n, 0])));
        }
        let expected = commit + catalog + 22 * entry + 12 * tree + size_of::<KeyRange>() + 4 * 5;
        assert_eq!(size_of_ranges(&ranges), expected);
    }

    #[test]
    fn a_reading_serves_until_the_head_moves_and_remembers_what_was_trimmed() {
        let window = Arc::new(ChangeWindow::new(seq(2), seq(4), vec![(seq(4), key(b"a", b"4"))], KEPT_BYTES));
        let mut reading = Reading { window: Some(window), trimmed_through: Some(seq(1)), ..Reading::default() };
        assert!(matches!(reading.known(seq(4), seq(2)), Some(After::Known(_))));
        assert!(matches!(reading.known(seq(4), seq(4)), Some(After::Known(_))));
        assert!(reading.known(seq(5), seq(2)).is_none(), "a newer commit is not in it");
        assert!(matches!(reading.known(seq(4), seq(5)), Some(After::Lost)), "the head never goes back otherwise");
        assert!(matches!(reading.known(seq(5), seq(1)), Some(After::Trimmed)));
        assert!(Reading { trimmed_through: None, ..reading }.known(seq(4), seq(1)).is_none());
    }

    #[test]
    fn a_commit_is_added_only_right_after_the_last_and_while_somebody_asks() {
        let change = |place: u32| CommitChange::from((seq(place), key(b"a", &place.to_be_bytes())));
        let window = Arc::new(ChangeWindow::new(seq(1), seq(2), vec![(seq(2), key(b"a", b"2"))], KEPT_BYTES));
        let mut reading = Reading { window: Some(Arc::clone(&window)), ..Reading::default() };
        reading.follow(seq(3), change(4), KEPT_BYTES);
        assert_eq!(reading.window.as_ref().unwrap().through(), seq(2), "a commit is missing between");
        reading.follow(seq(2), change(3), KEPT_BYTES);
        assert_eq!(window.through(), seq(2), "whoever has the window keeps what they had");
        let Some(After::Known(longer)) = reading.known(seq(3), seq(1)) else { panic!("known") };
        assert!(longer.meets(seq(2), &key(b"a", &3u32.to_be_bytes())));
        assert!(longer.meets(seq(1), &key(b"a", b"2")));
        assert!(!longer.meets(seq(2), &key(b"a", b"2")));
        drop((window, longer));

        for place in 4..4 + UNASKED_COMMITS {
            reading.follow(seq(place - 1), change(place), KEPT_BYTES);
        }
        assert_eq!(reading.window.as_ref().unwrap().through(), seq(3 + UNASKED_COMMITS));
        assert!(reading.known(seq(3 + UNASKED_COMMITS), seq(1)).is_some(), "asked in time");
        for place in 4 + UNASKED_COMMITS..5 + 2 * UNASKED_COMMITS {
            reading.follow(seq(place - 1), change(place), KEPT_BYTES);
        }
        assert!(reading.window.is_none());
    }

    #[test]
    fn only_the_very_next_commit_of_the_same_epoch_follows() {
        let through = |committed: Seq| {
            let window = ChangeWindow::new(seq(1), seq(2), vec![(seq(2), key(b"a", b"2"))], KEPT_BYTES);
            let last = LastReading(Mutex::new(Reading { window: Some(Arc::new(window)), ..Reading::default() }));
            last.follow(seq(2), committed, ChangeLog::noting());
            last.0.into_inner().unwrap().window.unwrap().through()
        };
        assert_eq!(through(seq(3)), seq(3));
        assert_eq!(through(seq(2)), seq(2), "it wrote nothing");
        assert_eq!(through(seq(4)), seq(2));
        assert_eq!(through(Seq::new(seq(2).epoch() + 1, 3)), seq(2), "the epoch's own commit came first");
    }

    #[test]
    fn a_window_stays_within_its_budget_as_commits_are_added() {
        let commit = |place: u32| CommitChange::from((seq(place), key(b"a", &place.to_be_bytes())));
        let one = size_of_ranges(&commit(2).ranges);
        let mut window = ChangeWindow::new(seq(1), seq(1), Vec::new(), KEPT_BYTES);
        for place in 2..50 {
            window.push(commit(place), one * 5);
            assert_eq!(window.bytes, window.kept(seq(1)).map(|kept| size_of_ranges(&kept.ranges)).sum::<usize>());
        }
        assert_eq!(window.kept(seq(1)).len(), 5);
        assert_eq!(window.folded(seq(1)).unwrap().0, seq(44));
        for place in 2..50u32 {
            assert!(window.meets(seq(place - 1), &key(b"a", &place.to_be_bytes())));
        }
    }

    #[test]
    fn only_the_second_reading_up_to_a_commit_takes_all_that_the_journal_holds() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).unwrap();
        let commit = |key: &[u8]| db.write(|tx| tx.put(b"t", key, b"")).unwrap().1.seq;
        let [_, second, third] = [b"a", b"b", b"c"].map(|key| commit(key));
        let floor = db.changes_floor().unwrap();
        let last = LastReading::default();
        let read_from = |after: Seq| {
            assert!(matches!(last.window(&db, after).unwrap(), After::Known(_)));
            last.0.lock().unwrap().window.as_ref().unwrap().after
        };
        let head = commit(b"d");
        assert_eq!(read_from(third), third);
        assert_eq!(db.committed(), head);
        assert_eq!(read_from(second), floor);
        commit(b"e");
        assert_eq!(read_from(third), third, "of a new head, only what was asked for");
    }

    #[test]
    fn a_reading_begins_at_a_commit_unless_it_begins_right_before_the_one_asked_about() {
        assert!(begins_at_a_commit(seq(5), seq(5), seq(5)), "a commit of the newest epoch");
        assert!(!begins_at_a_commit(seq(4), seq(4), seq(5)), "nothing says that there is a commit 4");
        assert!(begins_at_a_commit(seq(5), seq(4), seq(5)), "the journal begins right after the one asked about");
        assert!(begins_at_a_commit(seq(2), seq(4), seq(5)), "it is read from where it begins");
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
