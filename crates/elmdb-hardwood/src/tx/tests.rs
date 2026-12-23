//! What a write notes against what Hardwood says of its commit.

use std::collections::VecDeque;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};

use elmdb_sim::SimRng;
use elmdb_storage::{DbFlags, KvMut, KvStore, KvWrite, StorageError, SubDbHandle};

use super::*;
use crate::cursors::{
    CursorAdvanceSpec, CursorPassTarget, CursorPositionTarget, advance_cursor_tx, read_cursor_tx, reset_cursor_tx,
};
use crate::error::HardwoodError;
use crate::feed::{FeedDeltaEntry, prune_feed_below_tx, write_feed_entries_tx};
use crate::journal::{After, ChangeWindow};
use crate::kv_store::{HardwoodActorWriteTxn, HardwoodKvStore};
use crate::layout::TREE_META;
use crate::store::HardwoodStore;

const TREES: [&[u8]; 4] = [b"a", b"b", b"c", b"d"];
const KEYS: usize = 24;
const CHILD_DIR: &str = "ELMDB_HW_NOTED_CHANGES_DIR";

/// What a random write did, as far as it says what to expect of its notes.
#[derive(Default)]
struct Did {
    /// Something other than putting and deleting keys.
    more: bool,
    /// Something with a cursor, of which the notes say more than Hardwood does.
    wide: bool,
    refused: bool,
}

fn key(rng: &mut SimRng) -> Vec<u8> {
    format!("k{:02}", rng.gen_range(KEYS)).into_bytes()
}

fn key_range(rng: &mut SimRng) -> KeyRange {
    let bound = |rng: &mut SimRng| match rng.gen_range(5) {
        0 => Bound::Unbounded,
        1 | 2 => Bound::Included(key(rng)),
        _ => Bound::Excluded(key(rng)),
    };
    (bound(rng), bound(rng))
}

fn random_write(tx: &mut Tx<'_, '_>, rng: &mut SimRng, did: &mut Did, depth: u32) -> Result<(), HardwoodError> {
    let plain = depth == 0 && rng.gen_bool(2, 5);
    for _ in 0..=rng.gen_range(7) {
        let tree = TREES[rng.gen_range(TREES.len())];
        let choice = rng.gen_range(if plain { 9 } else { 24 });
        did.more |= choice >= 9;
        match choice {
            0..=5 => {
                let len = if rng.gen_bool(1, 20) { 5000 } else { 5 };
                tx.put(tree, &key(rng), &vec![7; len])?;
            }
            6..=8 => {
                tx.delete(tree, &key(rng))?;
            }
            9 | 10 => {
                tx.append(tree, &key(rng), b"more")?;
            }
            11 | 12 => {
                tx.delete_range(tree, &key_range(rng))?;
            }
            13 | 14 => {
                tx.drop_tree(tree)?;
            }
            15 | 16 => {
                let mut loading = tx.load();
                let rows = rng.gen_range(4);
                for n in 0..rows {
                    loading.put(format!("k{n:02}").as_bytes(), b"planted")?;
                }
                let loaded = loading.seal()?;
                tx.drop_tree(tree)?;
                tx.plant(tree, &loaded)?;
            }
            17..=19 if depth < 3 => {
                let keep = rng.gen_bool(1, 2);
                let undone = tx.unit(|tx| {
                    random_write(tx, rng, did, depth + 1)?;
                    if keep { Ok(()) } else { Err(HardwoodError::Closed) }
                });
                assert!(matches!((&undone, keep), (Ok(()), true) | (Err(HardwoodError::Closed), false)), "{undone:?}");
            }
            20 => {
                let name = if rng.gen_bool(1, 2) { "one" } else { "two" };
                let was = read_cursor_tx(tx, name)?;
                let spec = CursorAdvanceSpec {
                    position: CursorPositionTarget::ThisCommit,
                    pass: CursorPassTarget::None,
                    version: 1,
                };
                advance_cursor_tx(tx, name, was.as_ref(), &spec)?;
                did.wide = true;
            }
            21 => {
                reset_cursor_tx(tx, if rng.gen_bool(1, 2) { "one" } else { "two" })?;
                did.wide = true;
            }
            22 => tx.maintains()?,
            23 if rng.gen_bool(3, 10) => {
                if rng.gen_bool(1, 2) {
                    assert!(tx.put(b"\0reserved", b"k", b"v").is_err());
                } else {
                    tx.put(tree, b"k00", b"there")?;
                    let loaded = tx.load().seal()?;
                    assert!(tx.plant(tree, &loaded).is_err(), "a tree is there");
                }
                did.refused = true;
            }
            _ => {
                let seq = tx.seq()?;
                let entity_id = format!("e{}", rng.gen_range(3));
                write_feed_entries_tx(tx, seq, &[FeedDeltaEntry { entity_id, type_id: 1, destroyed: false }])?;
                if rng.gen_bool(1, 5) {
                    prune_feed_below_tx(tx, seq)?;
                }
            }
        }
    }
    Ok(())
}

fn random_read(rng: &mut SimRng) -> Ranges {
    let mut read = Ranges::new();
    for _ in 0..=rng.gen_range(3) {
        let tree = [b"a".as_slice(), b"b", b"c", b"d", TREE_META, HARDWOOD_CURSORS_TREE][rng.gen_range(6)];
        match rng.gen_range(6) {
            0 => read.tree(tree),
            1 => read.name(tree),
            2 => read.range(tree, key_range(rng)),
            3 if tree == HARDWOOD_CURSORS_TREE => read.key(tree, b"one"),
            _ => read.key(tree, &key(rng)),
        }
    }
    read
}

fn same_ranges(one: &Ranges, other: &Ranges) -> bool {
    one.of_trees().eq(other.of_trees()) && one.of_catalog() == other.of_catalog()
}

/// Whether adding what Hardwood says to what was noted changes nothing.
fn holds_all_of(noted: &Ranges, told: &Ranges) -> bool {
    let mut both = noted.clone();
    both.extend(told);
    same_ranges(&both, noted)
}

/// Compares the last commit of `window` with what the journal says of it, and what both answer to random reads.
fn assert_as_told(
    db: &hardwood::Db,
    window: &ChangeWindow,
    base: Seq,
    after: Seq,
    did: &Did,
    all_plain: bool,
    rng: &mut SimRng,
) {
    let all = db.changes(after).unwrap().expect("the journal holds every commit of this test");
    assert!(all.iter().map(|(seq, _)| *seq).eq(window.kept(after).map(|commit| commit.seq)));
    let (seq, told) = all.last().unwrap();
    let noted: Vec<_> = window.kept(base).collect();
    let [noted] = noted.as_slice() else { panic!("one commit noted after {base:?}: {noted:?}") };
    assert_eq!((noted.seq, noted.maintains), (*seq, told.maintains()));
    assert!(holds_all_of(&noted.ranges, told), "noted {:?}\ntold  {told:?}", noted.ranges);
    if !did.wide {
        assert!(same_ranges(&noted.ranges, told), "noted {:?}\ntold  {told:?}", noted.ranges);
    }

    for _ in 0..8 {
        let read = random_read(rng);
        let told = all.iter().any(|(_, ranges)| ranges.meets(&read));
        let noted = window.meets(after, &read);
        assert!(noted || !told, "{read:?} is said to be unchanged");
        assert!(!all_plain || noted == told, "{read:?} is said to be changed");
    }
}

/// A process that writes to the same database whenever it is told to.
struct Peer {
    child: Child,
    ask: ChildStdin,
    answers: BufReader<ChildStdout>,
}

impl Peer {
    fn of(dir: &Path) -> Self {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tx::tests::writes_whenever_it_is_told_to", "--ignored", "--nocapture"])
            .env(CHILD_DIR, dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let (ask, answers) = (child.stdin.take().unwrap(), BufReader::new(child.stdout.take().unwrap()));
        Self { child, ask, answers }
    }

    fn write(&mut self, seed: u64) {
        writeln!(self.ask, "{seed}").unwrap();
        for line in (&mut self.answers).lines() {
            if line.unwrap().ends_with("peer wrote") {
                return;
            }
        }
        panic!("the other process ended");
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
#[ignore = "run by a_kept_reading_follows_the_commits_of_this_process as its second process"]
fn writes_whenever_it_is_told_to() {
    let store = HardwoodStore::open_existing(Path::new(&std::env::var_os(CHILD_DIR).unwrap())).unwrap();
    for seed in std::io::stdin().lines() {
        let mut rng = SimRng::seeded(seed.unwrap().parse().unwrap());
        store.write(|tx| random_write(tx, &mut rng, &mut Did::default(), 0)).unwrap();
        println!("peer wrote");
    }
}

/// How often each thing happened that a test is about.
#[derive(Default, Debug)]
struct Seen {
    followed: u32,
    plain: u32,
    stale: u32,
    refused: u32,
}

#[test]
fn a_kept_reading_follows_the_commits_of_this_process() {
    let mut seen = Seen::default();
    // Hardwood reads the whole journal for each comparison, so none of them gets long.
    for seed in 0..8 {
        follow_random_commits(seed, &mut seen);
    }
    assert!(seen.followed > 500 && seen.plain > 150 && seen.stale > 10 && seen.refused > 10, "{seen:?}");
}

fn follow_random_commits(seed: u64, seen: &mut Seen) {
    let dir = tempfile::tempdir().unwrap();
    let store = HardwoodStore::open(dir.path()).unwrap();
    let other = HardwoodStore::open(dir.path()).unwrap();
    let mut peer = Peer::of(dir.path());
    let db = store.journal_db().unwrap();
    let mut rng = SimRng::seeded(seed);
    let first = db.committed();
    // The commits since this one only put and deleted keys.
    let mut plain_since = first;
    let mut heads = VecDeque::from([first; 20]);
    for step in 0..100 {
        heads.pop_front();
        heads.push_back(db.committed());
        if rng.gen_bool(3, 4) {
            // Somebody asks.
            store.last_reading().window(db, first).unwrap();
        }
        let base = db.committed();
        match rng.gen_range(20) {
            0 => {
                other.write(|tx| random_write(tx, &mut rng, &mut Did::default(), 0)).unwrap();
            }
            1 => peer.write(rng.next_u64()),
            2 => {
                let given_up = store.write(|tx| {
                    random_write(tx, &mut rng, &mut Did::default(), 0)?;
                    Err::<(), _>(HardwoodError::Closed)
                });
                assert!(matches!(given_up, Err(HardwoodError::Closed)));
                assert_eq!(db.committed(), base);
                continue;
            }
            _ => {
                let was_known = store.last_reading().known(base, first).is_some();
                let mut did = Did::default();
                let ((), commit) = store.write(|tx| random_write(tx, &mut rng, &mut did, 0)).unwrap();
                if commit.seq == base {
                    continue;
                }
                let known = store.last_reading().known(commit.seq, first);
                assert_eq!(known.is_some(), was_known && !did.refused, "step {step}");
                let Some(After::Known(window)) = known else {
                    seen.stale += u32::from(!was_known);
                    seen.refused += u32::from(did.refused);
                    plain_since = commit.seq;
                    continue;
                };
                if did.more {
                    plain_since = commit.seq;
                } else {
                    seen.plain += 1;
                }
                seen.followed += 1;
                // Of a few commits, or of only the plain ones among them.
                let all_plain = !did.more;
                let after = if all_plain { plain_since.max(heads[0]) } else { heads[0] };
                assert_as_told(db, &window, base, after, &did, all_plain, &mut rng);
                continue;
            }
        }
        plain_since = db.committed();
        let known = store.last_reading().known(db.committed(), first);
        assert!(known.is_none() || db.committed() == base, "a commit of someone else was not read");
    }
}

#[test]
fn a_linked_value_is_noted_by_its_key() {
    let dir = tempfile::tempdir().unwrap();
    let store = HardwoodStore::open(dir.path()).unwrap();
    let db = store.journal_db().unwrap();
    let mut rng = SimRng::seeded(1);
    for tree in [b"a", b"a", b"b"] {
        let mut staged = store.stage(9000).unwrap();
        staged.fill(&[7; 9000]).unwrap();
        let sealed = staged.seal().unwrap();
        let base = db.committed();
        store.last_reading().window(db, base).unwrap();
        let (_, commit) = store.write(|tx| tx.link(tree, b"k01", &sealed).map_err(HardwoodError::from)).unwrap();
        let Some(After::Known(window)) = store.last_reading().known(commit.seq, base) else { panic!("not followed") };
        assert_as_told(db, &window, base, base, &Did::default(), true, &mut rng);
    }
}

#[test]
fn a_noted_change_takes_its_own_room_and_that_of_its_keys() {
    let start = || Bound::Included(vec![7; 3]);
    let end = || Bound::Excluded(vec![7; 4]);
    for (change, keys) in [
        (Change::Key(0, vec![7; 5]), 5),
        (Change::Range(0, (start(), end())), 7),
        (Change::Range(0, (start(), Bound::Unbounded)), 3),
        (Change::Range(0, (Bound::Unbounded, end())), 4),
        (Change::Range(0, (Bound::Unbounded, Bound::Unbounded)), 0),
        (Change::Name(0), 0),
        (Change::Maintains, 0),
    ] {
        assert_eq!(change.size(), size_of::<Change>() + keys);
    }
}

#[test]
fn a_write_too_large_to_note_is_left_to_the_journal() {
    let large = vec![7; NOTED_BYTES * 2 / 3];
    let mut log = ChangeLog::noting();
    let mark = log.mark();
    log.note_key(b"a", &large);
    log.undo_to(mark);
    log.note_key(b"a", &large);
    assert!(log.0.is_some(), "what was undone takes no room");
    log.note_key(b"a", &large);
    assert!(log.into_change(Seq::new(1, 1)).is_none());
}

fn random_unit(
    tx: &mut HardwoodActorWriteTxn,
    dbs: &[SubDbHandle],
    rng: &mut SimRng,
    did: &mut Did,
    depth: u32,
) -> Result<(), StorageError> {
    for _ in 0..=rng.gen_range(7) {
        let at = rng.gen_range(dbs.len());
        let db = dbs[at];
        match rng.gen_range(16) {
            0..=4 => tx.put(db, &key(rng), b"value")?,
            5 => tx.remove(db, &key(rng))?,
            6 => {
                tx.del(db, &key(rng))?;
            }
            7 => {
                let (start, end) = key_range(rng);
                tx.delete_range(db, start.as_ref().map(Vec::as_slice), end.as_ref().map(Vec::as_slice))?;
            }
            8 => tx.truncate(db)?,
            9 => {
                let rows = rng.gen_range(4);
                let mut rows = (0..rows).map(|n| Ok((format!("k{n:02}").into_bytes(), b"planted".to_vec())));
                tx.replace_subdb_sorted(db, &mut rows)?;
            }
            10 => {
                tx.advance_cursor_in_tx(
                    "one",
                    tx.read_cursor_in_tx("one")?.as_ref(),
                    &CursorAdvanceSpec {
                        position: CursorPositionTarget::ThisCommit,
                        pass: CursorPassTarget::None,
                        version: 1,
                    },
                )?;
                did.wide = true;
            }
            11 => tx.mark_maintains_in_tx()?,
            _ if depth < 3 => {
                let keep = rng.gen_bool(1, 2);
                let mark = tx.begin_savepoint()?;
                random_unit(tx, dbs, rng, did, depth + 1)?;
                if keep {
                    tx.commit_savepoint(mark)?
                } else {
                    tx.abort_savepoint(mark)?
                };
            }
            _ => {}
        }
    }
    Ok(())
}

#[test]
fn a_kept_reading_follows_units_and_their_savepoints() {
    let dir = tempfile::tempdir().unwrap();
    let store = HardwoodKvStore::open(dir.path(), false).unwrap();
    let mut tx = store.begin_write().unwrap();
    let dbs: Vec<_> = ["a", "b", "c", "d"].map(|name| tx.open_subdb(name, DbFlags::DEFAULT).unwrap()).into();
    tx.commit().unwrap();
    let raw = hardwood::Db::open(dir.path()).unwrap();
    let first = raw.committed();
    let mut rng = SimRng::seeded(0x5A7E);
    let mut nothing = Ranges::new();
    nothing.key(b"no such tree", b"k");
    let mut followed = 0;
    let mut heads = VecDeque::from([first; 20]);
    for step in 0..300 {
        heads.pop_front();
        heads.push_back(raw.committed());
        // Somebody asks, and reads the journal only where another handle wrote.
        store.ranges_changed_since(&nothing, first).unwrap();
        let base = raw.committed();
        if rng.gen_bool(1, 20) {
            raw.write(|tx| tx.put(b"a", b"k01", b"from outside")).unwrap();
            assert!(store.last_reading().known(raw.committed(), first).is_none());
            continue;
        }
        let mut tx = if rng.gen_bool(1, 2) { store.begin_lazy_write() } else { store.begin_write() }.unwrap();
        let mut did = Did::default();
        random_unit(&mut tx, &dbs, &mut rng, &mut did, 0).unwrap();
        if rng.gen_bool(1, 10) {
            drop(tx);
            assert!(store.last_reading().known(base, first).is_some());
            continue;
        }
        tx.commit().unwrap();
        let head = raw.committed();
        if head == base {
            continue;
        }
        let Some(After::Known(window)) = store.last_reading().known(head, first) else {
            panic!("step {step}: the reading did not follow {base:?} to {head:?}")
        };
        followed += 1;
        assert_as_told(&raw, &window, base, heads[0], &did, false, &mut rng);
    }
    assert!(followed > 180, "{followed}");
    store.close();
}
