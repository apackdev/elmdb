//! LazyFS power-loss and torn-write crash verification for elmdb (`HardwoodStore` journal + data).
//!
//! Run nightly and on every pull request by `.github/workflows/lossy-filesystem.yml`:
//! 1. `a_filesystem_that_drops_what_was_not_synced_leaves_each_database_at_its_last_sync`:
//!    - Writer calls `flush()` every `SYNC_EVERY` commits, writes 1..=4 unsynced commits, and aborts.
//!    - LazyFS clears its unsynced page cache (`lazyfs::clear-cache`) and drops kernel page caches.
//!    - Reopened DB MUST pass `check(None)` and hold exact `model_after(synced)`.
//!    - With `ELMDB_LOSSY_UNSYNCED=1` (negative control skipping `flush()`),
//!      LazyFS drops the claimed synced writes and the test MUST fail at the model check.
//! 2. `a_filesystem_that_tears_a_write_leaves_each_database_at_its_last_sync`:
//!    - LazyFS `torn-op` splits a write to `journal-0000000000000000` into 3 parts (`persist=[1,3]`)
//!      and crashes.
//!    - Writer flushes every commit until the torn write kills it.
//!    - After remounting LazyFS, reopened DB MUST pass `check(None)` and hold `model_after(synced)`
//!      (or `model_after(synced + 1)` if the tear happened after the commit finished).
//! 3. `torn_journal_tail_recovers_cleanly_and_corrupt_header_fails_closed` (always-on unit test, no FUSE required):
//!    - Appends torn non-zero bytes to the newest hardwood journal segment and verifies clean
//!      recovery (`restored.is_some()`), then corrupts `data` header and verifies fail-closed rejection.

use std::collections::BTreeMap;
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::Command;

use elmdb::protocol::{FieldDefinition, FieldSpec, IndexDefinition, OpenReport, Schema, TypeDefinition};
use elmdb::{BuildPolicy, CanonicalValue, Database, EntityTarget, ErrorCode, OpenOptions, WireOp};

const COMMITS: usize = 24;
const SYNC_EVERY: usize = 6;

type Model = BTreeMap<String, String>;

fn schema() -> Schema {
    let mut fields = BTreeMap::new();
    fields.insert("c".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    let mut indexes = BTreeMap::new();
    indexes.insert("by_c".into(), IndexDefinition::Text { fields: vec![("c".into(), 1)] });
    let mut types = BTreeMap::new();
    types.insert("Task".into(), TypeDefinition { fields, indexes, ..Default::default() });
    Schema { dollar_schema: None, types, relations: BTreeMap::new() }
}

fn wide(n: usize, what: &str) -> String {
    // Incompressible deterministic payload large enough to span multiple 4 KiB/16 KiB pages.
    let mut state = 0x9e37_79b9_u32 ^ (n as u32).wrapping_mul(2_654_435_761) ^ what.len() as u32;
    let text: String = (0..5000 + 370 * (n % 9))
        .map(|_| {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            char::from(b'!' + (state >> 24) as u8 % 90)
        })
        .collect();
    format!("{what} {text}")
}

fn commit(db: &Database, model: &mut Model, n: usize) -> u64 {
    let id = |i: usize| format!("Task-{i:03}");
    let mut ops = vec![WireOp::Create {
        type_name: "Task".into(),
        external_id: Some(id(n)),
        fields: vec![("c".into(), CanonicalValue::String(wide(n, "made")))],
    }];
    model.insert(id(n), wide(n, "made"));
    if n > 0 && model.contains_key(&id(n - 1)) {
        ops.push(WireOp::Patch {
            target: EntityTarget::ExternalId(id(n - 1)),
            fields: vec![("c".into(), CanonicalValue::String(wide(n, "changed")))],
        });
        model.insert(id(n - 1), wide(n, "changed"));
    }
    if n % 5 == 4 {
        ops.push(WireOp::Destroy { target: EntityTarget::ExternalId(id(n - 3)) });
        model.remove(&id(n - 3));
    }
    db.execute_batch(&ops).unwrap().commit_seq.unwrap()
}

fn model_after(count: usize) -> Model {
    let mut model = Model::new();
    let id = |i: usize| format!("Task-{i:03}");
    for n in 0..count {
        model.insert(id(n), wide(n, "made"));
        if n > 0 && model.contains_key(&id(n - 1)) {
            model.insert(id(n - 1), wide(n, "changed"));
        }
        if n % 5 == 4 {
            model.remove(&id(n - 3));
        }
    }
    model
}

fn newest_journal_segment(dir: &Path) -> PathBuf {
    let mut segments: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.starts_with("journal-")))
        .collect();
    segments.sort();
    segments.pop().expect("at least one hardwood journal-* segment")
}

fn held_at(dir: &Path, ids: usize) -> Result<(Model, OpenReport), String> {
    let db = Database::open(dir, OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() })
        .map_err(|e| format!("open: {e}"))?;
    let open_report = db.open_report().clone();
    let report = db.check(None).map_err(|e| format!("check: {e}"))?;
    if !report.clean {
        return Err(format!("check not clean: {report:?}"));
    }
    let mut model = Model::new();
    for i in 0..ids {
        let id = format!("Task-{i:03}");
        if let Some(row) = db.get_row_resolved(&id).map_err(|e| format!("get {id}: {e}"))? {
            let val = row
                .fields
                .get("c")
                .and_then(|v| v.as_str())
                .ok_or_else(|| format!("missing string field c on {id}"))?;
            model.insert(id, val.to_owned());
        }
    }
    db.close().map_err(|e| format!("close failed: {e}"))?;
    Ok((model, open_report))
}

#[test]
fn torn_journal_tail_recovers_cleanly_and_corrupt_header_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(
        dir.path(),
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
    )
    .unwrap();
    db.set_schema(&schema()).unwrap();
    let mut model = Model::new();
    for n in 0..4 {
        commit(&db, &mut model, n);
    }
    db.close().unwrap();

    // 1. Clean reopen omits `restored` and matches exact model.
    let (recovered, report) = held_at(dir.path(), 4).unwrap();
    assert_eq!(recovered, model);
    assert!(report.restored.is_none());

    // 2. Inject non-zero torn bytes past the committed tail in the newest journal segment:
    //    reopen must recover cleanly to `model` with `restored.is_some()`.
    let seg = newest_journal_segment(dir.path());
    {
        let raw = std::fs::read(&seg).unwrap();
        let tail = raw.iter().rposition(|&b| b != 0).map_or(4096, |i| i + 1) as u64;
        let tear_off = tail + 64;
        let mut f = std::fs::OpenOptions::new().write(true).open(&seg).unwrap();
        f.seek(SeekFrom::Start(tear_off)).unwrap();
        f.write_all(&vec![0xAA; 4096]).unwrap();
        f.sync_all().unwrap();
    }
    let (recovered, report) = held_at(dir.path(), 4).unwrap();
    assert_eq!(recovered, model);
    assert!(report.restored.is_some());

    // 3. Corrupting the hardwood `data` header fails closed with Corrupted or NotADatabase.
    std::fs::write(dir.path().join("data"), b"corrupt-hardwood-data-header-bytes").unwrap();
    let err = Database::open(
        dir.path(),
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
    )
    .err()
    .expect("corrupting hardwood data header must fail closed");
    assert!(matches!(err.code, ErrorCode::Corrupted | ErrorCode::NotADatabase), "got {err:?}");
}

/// Child writer invoked by the LazyFS lossy-filesystem tests below.
#[test]
#[ignore = "run only by the LazyFS lossy-filesystem tests as a child process"]
fn child_writes_until_it_dies() {
    let (Ok(path), Ok(round)) = (std::env::var("ELMDB_LOSSY_DB"), std::env::var("ELMDB_LOSSY_ROUND")) else {
        return;
    };
    let round: usize = round.parse().unwrap();
    let unsynced = std::env::var("ELMDB_LOSSY_UNSYNCED").is_ok();
    let torn = std::env::var("ELMDB_LOSSY_TORN").is_ok();
    let use_wait_durable = std::env::var("ELMDB_LOSSY_WAIT_DURABLE").is_ok();

    let db =
        Database::open(&path, OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() })
            .unwrap();
    db.set_schema(&schema()).unwrap();
    if !unsynced {
        // Persist initial schema before starting workload so even synced == 0 is clean.
        db.flush().unwrap();
    }

    let mut model = Model::new();
    for n in 0..COMMITS {
        let seq = commit(&db, &mut model, n);
        if torn {
            db.flush().unwrap();
            println!("synced {}", n + 1);
            let _ = std::io::stdout().flush();
            continue;
        }
        if (n + 1) % SYNC_EVERY == 0 {
            if !unsynced {
                if use_wait_durable {
                    let (tx, rx) = std::sync::mpsc::channel();
                    db.wait_durable_async(
                        seq,
                        Box::new(move |res| {
                            let _ = tx.send(res);
                        }),
                    );
                    let outcome = rx
                        .recv()
                        .expect("wait_durable_async callback delivered")
                        .expect("wait_durable_async succeeded");
                    match outcome {
                        elmdb_hardwood::WaitDurableOutcome::Durable { durable_seq } => {
                            assert!(
                                elmdb_hardwood::seq_to_u64(durable_seq) >= seq,
                                "durable_seq ({durable_seq:?}) must cover asked seq ({seq})"
                            );
                        }
                        elmdb_hardwood::WaitDurableOutcome::Lost => {
                            panic!("wait_durable_async unexpectedly reported Lost for live commit {seq}");
                        }
                    }
                } else {
                    db.flush().unwrap();
                }
            }
            println!("synced {}", n + 1);
            let _ = std::io::stdout().flush();
        }
        // Crash 1..=4 unsynced commits after the 2nd sync (at commit 12), before the 3rd sync (at commit 18).
        if n + 1 == 2 * SYNC_EVERY + 1 + (round % 4) {
            std::process::abort();
        }
    }
    println!("wrote every commit of the workload");
    let _ = std::io::stdout().flush();
}

/// Run over LazyFS (`.github/workflows/lossy-filesystem.yml`): drops all unsynced writes after child aborts.
#[test]
#[ignore = "run by the lossy-filesystem job, which mounts LazyFS and clears its unsynced cache"]
fn a_filesystem_that_drops_what_was_not_synced_leaves_each_database_at_its_last_sync() {
    let dir = std::path::PathBuf::from(std::env::var("ELMDB_LOSSY_DIR").expect("ELMDB_LOSSY_DIR"));
    let lose = std::env::var("ELMDB_LOSSY_LOSE").expect("ELMDB_LOSSY_LOSE");
    let unsynced = std::env::var("ELMDB_LOSSY_UNSYNCED").is_ok();

    for round in 0..4usize {
        let path = dir.join(format!("round-{round}"));
        let mut cmd = Command::new(std::env::current_exe().unwrap());
        cmd.args(["--ignored", "--exact", "child_writes_until_it_dies", "--nocapture"])
            .env("ELMDB_LOSSY_DB", &path)
            .env("ELMDB_LOSSY_ROUND", round.to_string());
        if unsynced {
            cmd.env("ELMDB_LOSSY_UNSYNCED", "1");
        }
        let child = cmd.output().unwrap();
        let said = String::from_utf8_lossy(&child.stdout);
        let stderr = String::from_utf8_lossy(&child.stderr);
        assert!(
            !child.status.success(),
            "round {round}: child should have aborted mid-workload\nstdout:\n{said}\nstderr:\n{stderr}"
        );
        let synced = said
            .lines()
            .filter_map(|line| line.split("synced ").nth(1))
            .filter_map(|count| count.trim().parse::<usize>().ok())
            .next_back()
            .unwrap_or(0);
        assert!(
            synced > 0,
            "round {round}: writer never reached a sync (status={:?})\nstdout:\n{said}\nstderr:\n{stderr}",
            child.status
        );

        let dropped = Command::new("sh").arg(&lose).status().unwrap();
        assert!(dropped.success(), "round {round}: lose.sh failed");

        let (actual, _open_report) = held_at(&path, COMMITS).unwrap_or_else(|e| {
            panic!("round {round}, synced at {synced}: failed to reopen/check after cache drop: {e}")
        });
        assert_eq!(actual, model_after(synced), "round {round}, synced at {synced}");
    }
}

/// Run over LazyFS (`.github/workflows/lossy-filesystem.yml`): verifies `wait_durable_async`
/// barrier holds across LazyFS unsynced cache drops after child aborts.
#[test]
#[ignore = "run by the lossy-filesystem job, which mounts LazyFS and clears its unsynced cache"]
fn a_filesystem_that_drops_what_was_not_synced_honors_wait_durable_barrier() {
    let dir = std::path::PathBuf::from(std::env::var("ELMDB_LOSSY_DIR").expect("ELMDB_LOSSY_DIR"));
    let lose = std::env::var("ELMDB_LOSSY_LOSE").expect("ELMDB_LOSSY_LOSE");

    for round in 0..4usize {
        let path = dir.join(format!("wait-durable-round-{round}"));
        let mut cmd = Command::new(std::env::current_exe().unwrap());
        cmd.args(["--ignored", "--exact", "child_writes_until_it_dies", "--nocapture"])
            .env("ELMDB_LOSSY_DB", &path)
            .env("ELMDB_LOSSY_ROUND", round.to_string())
            .env("ELMDB_LOSSY_WAIT_DURABLE", "1");
        let child = cmd.output().unwrap();
        let said = String::from_utf8_lossy(&child.stdout);
        let stderr = String::from_utf8_lossy(&child.stderr);
        assert!(
            !child.status.success(),
            "round {round}: child should have aborted mid-workload\nstdout:\n{said}\nstderr:\n{stderr}"
        );
        let synced = said
            .lines()
            .filter_map(|line| line.split("synced ").nth(1))
            .filter_map(|count| count.trim().parse::<usize>().ok())
            .next_back()
            .unwrap_or(0);
        assert!(
            synced > 0,
            "round {round}: writer never reached a wait_durable barrier (status={:?})\nstdout:\n{said}\nstderr:\n{stderr}",
            child.status
        );

        let dropped = Command::new("sh").arg(&lose).status().unwrap();
        assert!(dropped.success(), "round {round}: lose.sh failed");

        let (actual, _open_report) = held_at(&path, COMMITS).unwrap_or_else(|e| {
            panic!("round {round}, wait_durable at {synced}: failed to reopen/check after cache drop: {e}")
        });
        assert_eq!(actual, model_after(synced), "round {round}, wait_durable at {synced}");
    }
}

/// Run over LazyFS (`.github/workflows/lossy-filesystem.yml`): tears a write to hardwood's journal and crashes LazyFS.
#[test]
#[ignore = "run by the lossy-filesystem job, which mounts LazyFS and injects torn-op crashes"]
fn a_filesystem_that_tears_a_write_leaves_each_database_at_its_last_sync() {
    let dir = std::path::PathBuf::from(std::env::var("ELMDB_TORN_DIR").expect("ELMDB_TORN_DIR"));
    let arm = std::env::var("ELMDB_TORN_ARM").expect("ELMDB_TORN_ARM");
    let heal = std::env::var("ELMDB_TORN_HEAL").expect("ELMDB_TORN_HEAL");

    // Tear writes at multiple points across the workload (early, mid, and late) on hardwood's journal segment 0.
    for (round, write) in [4usize, 10, 18, 26].into_iter().enumerate() {
        let path = dir.join(format!("round-{round}"));
        let set = std::process::Command::new("sh")
            .args([&arm, path.join("journal-0000000000000000").to_str().unwrap(), &write.to_string()])
            .status()
            .unwrap();
        assert!(set.success(), "round {round}: arm.sh failed");

        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", "child_writes_until_it_dies", "--nocapture"])
            .env("ELMDB_LOSSY_DB", &path)
            .env("ELMDB_LOSSY_ROUND", round.to_string())
            .env("ELMDB_LOSSY_TORN", "1")
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&child.stdout);
        let stderr = String::from_utf8_lossy(&child.stderr);
        assert!(
            !said.lines().any(|line| line.contains("wrote every commit of the workload")),
            "round {round}: write {write} was not torn and writer finished\nstdout:\n{said}\nstderr:\n{stderr}"
        );
        let synced = said
            .lines()
            .filter_map(|line| line.split("synced ").nth(1))
            .filter_map(|count| count.trim().parse::<usize>().ok())
            .next_back()
            .unwrap_or(0);

        let healed = std::process::Command::new("sh").arg(&heal).status().unwrap();
        assert!(healed.success(), "round {round}: heal.sh failed");

        let (actual, _open_report) = held_at(&path, COMMITS).unwrap_or_else(|e| {
            panic!("round {round}, synced at {synced}: failed to reopen/check after torn write {write}: {e}")
        });
        let expected_synced = model_after(synced);
        let expected_next = model_after((synced + 1).min(COMMITS));
        assert!(
            actual == expected_synced || actual == expected_next,
            "round {round}, synced at {synced}: reopened state matches neither commit {synced} nor {}",
            (synced + 1).min(COMMITS)
        );
    }
}
