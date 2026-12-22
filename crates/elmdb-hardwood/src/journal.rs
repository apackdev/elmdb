//! What the journal says changed, read once for every question about one head.
//!
//! Hardwood answers `Db::changes` by reading the journal from its start, up to 64 MiB of it. Each closure watch asks
//! after each commit, so what one reading found is kept until the head moves on.

use std::ops::Bound;

use elmdb_storage::locks::sync::{Arc, Mutex};
use hardwood::{Ranges, Seq};

use crate::error::HardwoodError;
use crate::store::HardwoodStore;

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

/// The last reading of one database's journal, shared by every thread that asks what changed.
#[derive(Default)]
pub(crate) struct LastReading(Mutex<Reading>);

#[derive(Default)]
struct Reading {
    window: Option<Arc<ChangeWindow>>,
    /// The journal no longer holds every commit after this one. What it drops does not come back.
    trimmed_through: Option<Seq>,
}

impl Reading {
    /// What is known of the commits after `after` with `head` the newest: outer `None` if the journal must be read,
    /// inner `None` if it no longer holds them all.
    fn known(&self, head: Seq, after: Seq) -> Option<Option<Arc<ChangeWindow>>> {
        if self.trimmed_through.is_some_and(|trimmed| after <= trimmed) {
            return Some(None);
        }
        let window = self.window.as_ref()?;
        (window.through == head && window.after <= after && after <= head).then(|| Some(Arc::clone(window)))
    }
}

impl LastReading {
    pub(crate) fn known(&self, head: Seq, after: Seq) -> Option<Option<Arc<ChangeWindow>>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).known(head, after)
    }

    /// What the commits after `after` changed, or `None` if the journal no longer holds them all. Threads that ask
    /// at once wait for one reading.
    pub(crate) fn window(&self, store: &HardwoodStore, after: Seq) -> Result<Option<Arc<ChangeWindow>>, HardwoodError> {
        let mut reading = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let head = store.committed()?;
        if let Some(known) = reading.known(head, after) {
            return Ok(known);
        }
        // A second start at the same head takes all the journal holds, so that there is no third reading.
        let mut from = after;
        if reading.window.as_ref().is_some_and(|window| window.through == head) {
            from = after.min(store.changes_floor()?);
        }
        let mut commits = store.changes(from)?;
        if commits.is_none() && from < after {
            // Trimmed since the floor was read.
            from = after;
            commits = store.changes(from)?;
        }
        let Some(commits) = commits else {
            reading.trimmed_through = reading.trimmed_through.max(Some(after));
            return Ok(None);
        };
        let Some(through) = commits.last().map(|(seq, _)| *seq) else {
            // Nothing followed `after`, which Hardwood can tell without the journal.
            return Ok(Some(Arc::new(ChangeWindow::new(after, after, commits, KEPT_BYTES))));
        };
        let window = Arc::new(ChangeWindow::new(from, through, commits, KEPT_BYTES));
        reading.window = Some(Arc::clone(&window));
        Ok(Some(window))
    }

    /// The ranges of each commit after `after`, key by key, or `None` if the journal no longer holds them all.
    pub(crate) fn changes(
        &self,
        store: &HardwoodStore,
        after: Seq,
    ) -> Result<Option<Vec<(Seq, Ranges)>>, HardwoodError> {
        match self.window(store, after)? {
            None => Ok(None),
            Some(window) if window.folded(after).is_none() => Ok(Some(window.kept(after).to_vec())),
            Some(_) => store.changes(after),
        }
    }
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
        let reading = Reading { window: Some(window), trimmed_through: Some(seq(1)) };
        assert!(matches!(reading.known(seq(4), seq(2)), Some(Some(_))));
        assert!(matches!(reading.known(seq(4), seq(4)), Some(Some(_))));
        assert!(reading.known(seq(5), seq(2)).is_none(), "a newer commit is not in it");
        assert!(reading.known(seq(4), seq(5)).is_none(), "nor is a start past the head");
        assert!(matches!(reading.known(seq(5), seq(1)), Some(None)));
        assert!(Reading { trimmed_through: None, ..reading }.known(seq(4), seq(1)).is_none());
    }
}
