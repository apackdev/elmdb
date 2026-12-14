//! Cross-process recovery durability tests for `HardwoodStore` (`durable` / `wait_durable`).
//!
//! Built to exercise `hardwood`'s `Hold::durable` recovery-window race fix (on `hardwood`'s
//! `sync-under-a-unit` branch), `Db::durable` mending, and `Seq::NONE -> Durable` across epochs:
//!
//! 1. **External recovery between commit and `durable()` ask (`Expired` path):**
//!    - First-call `durable(c1)` on an expired handle after OS child Process B recovered into
//!      epoch 2, plus `durable(c2)` (replayed unsynced commit) and `wait_durable(Seq::NONE)`.
//!    - Dedicated round where `durable(lost_seq)` is the *very first* call on a freshly expired
//!      handle, proving `Expired -> mend -> Durability::Lost` works without any prior read.
//! 2. **Unrecovered `Poisoned` session mended directly by `durable()` and `wait_durable()`:**
//!    - Lockfile is poisoned with NO external recovery first; Process A calls `durable()` first
//!      (round 1) and `wait_durable()` first (round 2) and must drive recovery cleanly itself.
//! 3. **`wait_durable()` as the very first call on an expired handle** (both durable and lost).
//! 4. **Concurrent cross-process recovery storm** while Process A commits and queries `durable()` /
//!    `wait_durable()` / `Seq::NONE` right across live epoch bumps, verifying both `Durable` and
//!    `Lost` monotonicity and post-storm storage truth.
//!
//! Gated to `cfg(unix)` because `poison_lockfile` writes word 3 of `dir/lock` through the
//! filesystem (coherent with POSIX `MAP_SHARED` unified buffer cache, whereas Windows
//! `CreateFileMappingW` / `MapViewOfFile` does not guarantee coherence with `WriteFile`).
#![cfg(unix)]

use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus};
use std::time::{Duration, Instant};

use elmdb_hardwood::{Durability, HardwoodError, HardwoodStore, Seq, TREE_ENTITIES, seq_to_u64, u64_to_seq};
use tempfile::tempdir;

/// `hardwood-kernel` lockfile layout constants (`crates/kernel/src/lockfile.rs` @ `45f2227d`).
const LOCKFILE_LAYOUT_V5: u64 = u64::from_le_bytes(*b"hwlock\x05\x00");
const LOCKFILE_GENERATION_WORD: u64 = 3;
const LOCKFILE_POISONED_BIT: u64 = 1u64 << 63;

const ENV_CHILD_DIR: &str = "ELMDB_HW_RECOVERY_TEST_DIR";
const ENV_CHILD_KEY: &str = "ELMDB_HW_RECOVERY_TEST_KEY";
const ENV_STORM_ROUNDS: &str = "ELMDB_HW_RECOVERY_STORM_ROUNDS";

/// RAII guard ensuring a spawned storm child is killed and reaped on panic or timeout so it never
/// leaks inherited stdio pipes (which hang `cargo nextest`) or file handles inside `tempdir`.
struct ChildGuard(Option<Child>);

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self(Some(child))
    }

    fn try_wait(&mut self) -> std::io::Result<Option<ExitStatus>> {
        match self.0.as_mut() {
            Some(child) => {
                let status = child.try_wait()?;
                if status.is_some() {
                    self.0 = None;
                }
                Ok(status)
            }
            None => Ok(None),
        }
    }

    fn wait(mut self) -> std::io::Result<Option<ExitStatus>> {
        match self.0.take() {
            Some(mut child) => child.wait().map(Some),
            None => Ok(None),
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// Reads `(generation_number, is_poisoned)` from `dir/lock` after verifying `hwlock\x05\x00`.
fn read_lockfile_generation(dir: &Path) -> (u64, bool) {
    let mut file = std::fs::OpenOptions::new().read(true).open(dir.join("lock")).expect("open lockfile");
    let mut header = [0u8; 32];
    file.read_exact(&mut header).expect("read lockfile words 0..4");
    let layout = u64::from_ne_bytes(header[0..8].try_into().unwrap());
    assert_eq!(
        layout, LOCKFILE_LAYOUT_V5,
        "unexpected hardwood lockfile layout word {layout:#x}; update lockfile constants for newer hardwood format"
    );
    let gen_word = u64::from_ne_bytes(header[24..32].try_into().unwrap());
    (gen_word & !LOCKFILE_POISONED_BIT, (gen_word & LOCKFILE_POISONED_BIT) != 0)
}

/// Sets the `POISONED` flag on word 3 (`GENERATION`) of `dir/lock`, matching `LockFile::poison()`.
///
/// Opens `dir/lock` once, verifies `hwlock\x05\x00`, sets bit 63 on word 3, and returns the
/// generation number observed in that read.
fn poison_lockfile(dir: &Path) -> u64 {
    let mut file = std::fs::OpenOptions::new().read(true).write(true).open(dir.join("lock")).expect("open lockfile rw");
    let mut header = [0u8; 32];
    file.read_exact(&mut header).expect("read lockfile words 0..4");
    let layout = u64::from_ne_bytes(header[0..8].try_into().unwrap());
    assert_eq!(
        layout, LOCKFILE_LAYOUT_V5,
        "unexpected hardwood lockfile layout word {layout:#x}; update lockfile constants for newer hardwood format"
    );
    let current = u64::from_ne_bytes(header[24..32].try_into().unwrap());
    let poisoned = current | LOCKFILE_POISONED_BIT;
    file.seek(SeekFrom::Start(LOCKFILE_GENERATION_WORD * 8)).expect("seek gen word write");
    file.write_all(&poisoned.to_ne_bytes()).expect("write poisoned gen word");
    current & !LOCKFILE_POISONED_BIT
}

fn spawn_child_recover_and_commit(dir: &Path, key: &str) -> Seq {
    let exe = std::env::current_exe().expect("current_exe");
    let out = Command::new(exe)
        .arg("--exact")
        .arg("child_recover_and_commit_helper")
        .arg("--ignored")
        .arg("--nocapture")
        .env(ENV_CHILD_DIR, dir)
        .env(ENV_CHILD_KEY, key)
        .output()
        .expect("spawn child recovery helper");
    assert!(
        out.status.success(),
        "child recovery helper failed (status={:?}):\nstdout:\n{}\nstderr:\n{}",
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let raw = stdout
        .lines()
        .find_map(|line| line.strip_prefix("CHILD_COMMIT_SEQ="))
        .unwrap_or_else(|| panic!("missing CHILD_COMMIT_SEQ in child stdout:\n{stdout}"))
        .trim()
        .parse::<u64>()
        .expect("parse child commit seq u64");
    u64_to_seq(raw)
}

/// Retries a transient `SnapshotExpired` / `Poisoned` error during the high-frequency recovery
/// storm where back-to-back child poisons can outpace `hardwood`'s internal `AGAIN = 3` cap on
/// busy CI runners.
fn retry_storm<T>(label: &str, mut f: impl FnMut() -> Result<T, HardwoodError>) -> T {
    const MAX_ATTEMPTS: usize = 8;
    for attempt in 0..MAX_ATTEMPTS {
        match f() {
            Ok(v) => return v,
            Err(HardwoodError::SnapshotExpired(_) | HardwoodError::Poisoned(_)) if attempt + 1 < MAX_ATTEMPTS => {
                std::thread::yield_now();
            }
            Err(err) => panic!("{label} failed after {} attempt(s): {err:?}", attempt + 1),
        }
    }
    unreachable!()
}

#[test]
#[ignore = "child process entrypoint invoked by cross-process recovery tests"]
fn child_recover_and_commit_helper() {
    let dir = PathBuf::from(std::env::var_os(ENV_CHILD_DIR).expect("ENV_CHILD_DIR set"));
    let key = std::env::var(ENV_CHILD_KEY).expect("ENV_CHILD_KEY set");
    let store = HardwoodStore::open_existing(&dir).expect("child open_existing");
    let ((), commit) = store
        .write(|tx| {
            tx.put(TREE_ENTITIES, key.as_bytes(), b"recovered-by-child")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("child write after recovery");
    store.wait_durable_strict(commit.seq).expect("child wait_durable_strict");
    println!("CHILD_COMMIT_SEQ={}", seq_to_u64(commit.seq));
}

#[test]
#[ignore = "child process entrypoint invoked by cross-process recovery storm test"]
fn child_recovery_storm_helper() {
    let dir = PathBuf::from(std::env::var_os(ENV_CHILD_DIR).expect("ENV_CHILD_DIR set"));
    let rounds: usize = std::env::var(ENV_STORM_ROUNDS).expect("ENV_STORM_ROUNDS set").parse().expect("parse rounds");
    let store = HardwoodStore::open_existing(&dir).expect("storm child open_existing");
    for round in 0..rounds {
        std::thread::sleep(Duration::from_millis(20));
        let _ = poison_lockfile(&dir);
        let key = format!("storm-child-{round}");
        let ((), commit) = retry_storm("storm child write", || {
            store.write(|tx| {
                tx.put(TREE_ENTITIES, key.as_bytes(), b"child-recovered")?;
                Ok::<_, HardwoodError>(())
            })
        });
        retry_storm("storm child wait_durable_strict", || store.wait_durable_strict(commit.seq));
    }
}

#[test]
fn cross_process_recovery_between_commit_and_durable_ask_reports_exact_durability() {
    let dir = tempdir().expect("tempdir");
    let store = HardwoodStore::open(dir.path()).expect("open primary");

    // 1. Commit c1 and sync it durably in epoch 1.
    let ((), c1) = store
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"k1-durable", b"v1")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("commit c1");
    store.wait_durable_strict(c1.seq).expect("sync c1");

    // 2. Commit c2 in epoch 1 WITHOUT syncing it first.
    let ((), c2) = store
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"k2-unsynced", b"v2")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("commit c2");
    assert_eq!(c2.seq.epoch(), c1.seq.epoch());

    // 3. Poison the lockfile and spawn a separate OS process B to recover the database into epoch 2.
    let gen_before = poison_lockfile(dir.path());
    let c3_seq = spawn_child_recover_and_commit(dir.path(), "k3-child-epoch2");
    assert!(
        c3_seq.epoch() > c2.seq.epoch(),
        "child recovery must advance epoch: before={}, after={}",
        c2.seq.epoch(),
        c3_seq.epoch()
    );
    let (gen_after, still_poisoned) = read_lockfile_generation(dir.path());
    assert!(gen_after > gen_before, "child recovery must bump generation: {gen_before} -> {gen_after}");
    assert!(!still_poisoned, "child recovery must clear POISONED flag");

    // 4. Process A's handle is STILL attached to old generation `gen_before` (epoch 1).
    //    Asking `durable(c1)` FIRST must mend/re-attach cleanly and answer accurately across epochs!
    assert_eq!(
        store.durable(c1.seq).expect("durable(c1) after external recovery"),
        Durability::Durable,
        "pre-recovery durable commit c1 must remain Durable"
    );
    assert_eq!(store.wait_durable(c1.seq).expect("wait_durable(c1)"), Durability::Durable);
    assert_eq!(store.durable(Seq::NONE).expect("durable(NONE) in epoch 2"), Durability::Durable);
    assert_eq!(store.wait_durable(Seq::NONE).expect("wait_durable(NONE) in epoch 2"), Durability::Durable);

    // c2 was written to the journal before recovery so child B replayed it into epoch 1's end.
    assert_eq!(
        store.durable(c2.seq).expect("durable(c2) after external recovery"),
        Durability::Durable,
        "replayed epoch-1 commit c2 must be Durable once epoch 2's epoch commit is durable"
    );
    assert_eq!(store.wait_durable(c2.seq).expect("wait_durable(c2)"), Durability::Durable);

    // 5. Commit c4 in epoch 2, let child B recover into epoch 3, and ask `durable(lost_seq)` as
    //    the VERY FIRST call on Process A's freshly expired handle!
    let ((), c4) = store
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"k4-epoch2", b"v4")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("commit c4 in epoch 2");
    assert_eq!(c4.seq.epoch(), c3_seq.epoch());
    let lost_seq = Seq::new(c4.seq.epoch(), c4.seq.place() + 10);

    let _ = poison_lockfile(dir.path());
    let c5_seq = spawn_child_recover_and_commit(dir.path(), "k5-child-epoch3");
    assert!(c5_seq.epoch() > c4.seq.epoch());

    assert_eq!(
        store.durable(lost_seq).expect("durable(lost_seq) as VERY FIRST call on expired handle"),
        Durability::Lost,
        "epoch-2 sequence past recovered end must report Lost immediately on first expired call"
    );
    assert_eq!(store.wait_durable(lost_seq).expect("wait_durable(lost_seq)"), Durability::Lost);
    assert!(matches!(
        store.wait_durable_strict(lost_seq),
        Err(HardwoodError::DurabilityLost { seq }) if seq == lost_seq
    ));

    // 6. Process A sees all durable writes across all 3 epochs.
    let ((v1, v2, v3, v4, v5), _) = store
        .read(|snap| {
            Ok::<_, HardwoodError>((
                snap.get(TREE_ENTITIES, b"k1-durable")?,
                snap.get(TREE_ENTITIES, b"k2-unsynced")?,
                snap.get(TREE_ENTITIES, b"k3-child-epoch2")?,
                snap.get(TREE_ENTITIES, b"k4-epoch2")?,
                snap.get(TREE_ENTITIES, b"k5-child-epoch3")?,
            ))
        })
        .expect("read after recovery");
    assert_eq!(v1.as_deref(), Some(&b"v1"[..]));
    assert_eq!(v2.as_deref(), Some(&b"v2"[..]));
    assert_eq!(v3.as_deref(), Some(&b"recovered-by-child"[..]));
    assert_eq!(v4.as_deref(), Some(&b"v4"[..]));
    assert_eq!(v5.as_deref(), Some(&b"recovered-by-child"[..]));
}

#[test]
fn unrecovered_poisoned_session_returns_not_yet_on_durable_without_syncing_and_recovers_on_wait_durable() {
    let dir = tempdir().expect("tempdir");
    let store = HardwoodStore::open(dir.path()).expect("open primary");

    let ((), c1) = store
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"poison-r1", b"v1")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("commit c1");
    store.wait_durable_strict(c1.seq).expect("sync c1");

    // Round 1 (apack-state#187 §4 Req 3): Poison lockfile with NO child recovering it first.
    // `durable(c1)` MUST return `NotYet` WITHOUT driving recovery or syncing on the caller thread!
    let gen1 = poison_lockfile(dir.path());
    assert_eq!(
        store.durable(c1.seq).expect("durable(c1) on Poisoned must return NotYet without syncing"),
        Durability::NotYet
    );
    let (gen1_still, poisoned1_still) = read_lockfile_generation(dir.path());
    assert_eq!(gen1_still, gen1, "durable() must NOT advance lockfile generation on Poisoned");
    assert!(poisoned1_still, "durable() must NOT recover or clear POISONED flag");

    // Now the off-thread durability worker (or blocking wait_durable) drives recovery and settles c1!
    assert_eq!(
        store.enqueue_wait_durable(c1.seq).wait().expect("worker wait_durable(c1) drives recovery from Poisoned"),
        elmdb_hardwood::WaitDurableOutcome::Durable { durable_seq: c1.seq }
    );
    let (gen1_after, poisoned1_after) = read_lockfile_generation(dir.path());
    assert!(gen1_after > gen1, "wait_durable worker must recover poisoned lockfile");
    assert!(!poisoned1_after, "POISONED flag must be cleared after worker recovery");

    // Round 2: Commit in the new epoch, poison lockfile again with NO external recovery ->
    // blocking `wait_durable(c2)` drives recovery itself and settles cleanly!
    let ((), c2) = store
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"poison-r2", b"v2")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("commit c2");
    assert!(c2.seq.epoch() > c1.seq.epoch());
    store.wait_durable_strict(c2.seq).expect("sync c2");

    let gen2 = poison_lockfile(dir.path());
    assert_eq!(
        store.wait_durable(c2.seq).expect("wait_durable(c2) drives recovery from Poisoned"),
        Durability::Durable
    );
    let (gen2_after, poisoned2) = read_lockfile_generation(dir.path());
    assert!(gen2_after > gen2, "wait_durable() must recover poisoned lockfile");
    assert!(!poisoned2, "POISONED flag must be cleared after wait_durable() recovery");
}

#[test]
fn cross_process_wait_durable_first_on_expired_session_mends_for_both_durable_and_lost() {
    let dir = tempdir().expect("tempdir");
    let store = HardwoodStore::open(dir.path()).expect("open primary");

    let ((), c1) = store
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"first-durable", b"ok")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("commit c1");
    store.wait_durable_strict(c1.seq).expect("sync c1");

    // Round 1: Call `wait_durable(c1)` as the VERY FIRST operation after child B recovers.
    let _ = poison_lockfile(dir.path());
    let c2_seq = spawn_child_recover_and_commit(dir.path(), "child-r1");
    assert!(c2_seq.epoch() > c1.seq.epoch());
    assert_eq!(
        store.wait_durable(c1.seq).expect("wait_durable(c1) as first call on expired handle"),
        Durability::Durable
    );
    assert_eq!(store.wait_durable(Seq::NONE).expect("wait_durable(NONE)"), Durability::Durable);

    // Round 2: Commit in epoch 2, let child B recover into epoch 3, and call `wait_durable(lost)`
    // as the VERY FIRST operation on the newly expired handle.
    let ((), c3) = store
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"epoch2-row", b"ok")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("commit c3");
    let lost_in_epoch2 = Seq::new(c3.seq.epoch(), c3.seq.place() + 25);

    let _ = poison_lockfile(dir.path());
    let c4_seq = spawn_child_recover_and_commit(dir.path(), "child-r2");
    assert!(c4_seq.epoch() > c3.seq.epoch());
    assert_eq!(
        store.wait_durable(lost_in_epoch2).expect("wait_durable(lost) as first call on expired handle"),
        Durability::Lost
    );
    assert_eq!(store.durable(c1.seq).expect("c1 still durable in epoch 3"), Durability::Durable);
    assert_eq!(store.durable(c3.seq).expect("c3 replayed durable in epoch 3"), Durability::Durable);
}

#[test]
fn cross_process_concurrent_recovery_storm_during_commit_and_durable_asks() {
    let dir = tempdir().expect("tempdir");
    let store = HardwoodStore::open(dir.path()).expect("open primary");

    let ((), seed) = store
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"seed", b"always-durable")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("seed commit");
    store.wait_durable_strict(seed.seq).expect("sync seed");

    // Spawn concurrent child process repeatedly poisoning & recovering the database.
    const STORM_ROUNDS: usize = 6;
    let exe = std::env::current_exe().expect("current_exe");
    let mut child = ChildGuard::new(
        Command::new(exe)
            .arg("--exact")
            .arg("child_recovery_storm_helper")
            .arg("--ignored")
            .arg("--nocapture")
            .env(ENV_CHILD_DIR, dir.path())
            .env(ENV_STORM_ROUNDS, STORM_ROUNDS.to_string())
            .spawn()
            .expect("spawn recovery storm child"),
    );

    let mut reported_durable: Vec<(String, Seq)> = Vec::new();
    let mut reported_lost: Vec<(String, Seq)> = Vec::new();
    let mut child_done = false;
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut iter = 0usize;

    loop {
        if !child_done && let Some(status) = child.try_wait().expect("try_wait child") {
            assert!(status.success(), "storm child failed mid-storm: {status:?}");
            child_done = true;
        }
        if child_done && iter >= 12 {
            break;
        }
        assert!(Instant::now() < deadline, "recovery storm test timed out after {iter} iterations");

        let key = format!("storm-parent-{iter}");
        let ((), commit) = retry_storm("parent write during storm", || {
            store.write(|tx| {
                tx.put(TREE_ENTITIES, key.as_bytes(), b"parent-val")?;
                Ok::<_, HardwoodError>(())
            })
        });

        // Pre-storm durable seed: on a live recovery window, `durable()` returns `NotYet` when
        // `POISONED` is transiently set (never syncing on the caller thread) and `Durable` once
        // recovered — it must NEVER falsely report `Lost`!
        assert_eq!(
            retry_storm("durable(NONE) during storm", || store.durable(Seq::NONE)),
            Durability::Durable,
            "Seq::NONE regressed at iter {iter}"
        );
        assert_eq!(
            retry_storm("wait_durable(NONE) during storm", || store.wait_durable(Seq::NONE)),
            Durability::Durable,
            "wait_durable(Seq::NONE) regressed at iter {iter}"
        );
        let seed_instant = retry_storm("durable(seed) during storm", || store.durable(seed.seq));
        assert_ne!(seed_instant, Durability::Lost, "pre-storm durable seed was falsely reported Lost at iter {iter}");
        assert_eq!(
            retry_storm("wait_durable(seed) during storm", || store.wait_durable(seed.seq)),
            Durability::Durable,
            "pre-storm durable seed must remain Durable at iter {iter}"
        );

        // Immediately ask `durable()` and then `wait_durable()` right across the recovery race window.
        let instant_state = retry_storm("durable(commit) during storm", || store.durable(commit.seq));
        let final_state = retry_storm("wait_durable(commit) during storm", || store.wait_durable(commit.seq));
        assert_ne!(final_state, Durability::NotYet, "wait_durable must settle to Durable or Lost");
        if instant_state == Durability::Durable {
            assert_eq!(final_state, Durability::Durable, "a Durable commit must never later become Lost");
        }
        if instant_state == Durability::Lost {
            assert_eq!(final_state, Durability::Lost, "a Lost commit must never later become Durable");
        }
        match final_state {
            Durability::Durable => reported_durable.push((key, commit.seq)),
            Durability::Lost => reported_lost.push((key, commit.seq)),
            Durability::NotYet => unreachable!(),
        }
        iter += 1;
    }

    if let Some(status) = child.wait().expect("wait storm child") {
        assert!(status.success(), "storm child exited unsuccessfully: {status:?}");
    }

    // Confirm real recoveries occurred across the storm (epoch advanced by at least STORM_ROUNDS).
    let head = store.committed().expect("head committed");
    assert!(
        head.epoch() >= seed.seq.epoch() + STORM_ROUNDS as u32,
        "expected at least {STORM_ROUNDS} epoch bumps during storm: seed={:?}, head={head:?}",
        seed.seq
    );

    // Every commit reported Durable must be present, every commit reported Lost must be absent,
    // and every child recovery round must be readable.
    assert!(!reported_durable.is_empty(), "expected durable parent commits during storm");
    store
        .read(|snap| {
            assert_eq!(snap.get(TREE_ENTITIES, b"seed")?.as_deref(), Some(&b"always-durable"[..]));
            for (key, seq) in &reported_durable {
                assert_eq!(
                    snap.get(TREE_ENTITIES, key.as_bytes())?.as_deref(),
                    Some(&b"parent-val"[..]),
                    "commit {seq:?} ({key}) was reported Durable but is missing after recovery storm"
                );
            }
            for (key, seq) in &reported_lost {
                assert_eq!(
                    snap.get(TREE_ENTITIES, key.as_bytes())?,
                    None,
                    "commit {seq:?} ({key}) was reported Lost but is present after recovery storm"
                );
            }
            for round in 0..STORM_ROUNDS {
                let ckey = format!("storm-child-{round}");
                assert_eq!(
                    snap.get(TREE_ENTITIES, ckey.as_bytes())?.as_deref(),
                    Some(&b"child-recovered"[..]),
                    "missing child storm round {round}"
                );
            }
            Ok::<_, HardwoodError>(())
        })
        .expect("post-storm verification read");
}
