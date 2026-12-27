#![forbid(unsafe_code)]

//! The `elmdb` command: inspect, check, rebuild, back up, dump, load, and purge what the schema no longer declares.
//! Each opens the database itself; `inspect`, `check`, `backup`, `dump` and `retained` open it read-only.

use std::fmt::Display;
use std::io::{self, Write};
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use elmdb::{Database, OpenOptions};

#[derive(Parser)]
#[command(name = "elmdb", version, about = "Inspect, check, rebuild, back up, dump, load and purge elmdb databases")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Prints database stats: schema epoch, commit sequence, entity counts per type, index count, sizes
    Inspect { dir: PathBuf },
    /// Compares every derived index projection against primary state; exits 1 if any mismatch is found
    Check {
        dir: PathBuf,
        /// Optional single index name to check
        #[arg(long)]
        index: Option<String>,
    },
    /// Rebuilds every derived index (or one named index) cleanly from primary state
    Rebuild {
        dir: PathBuf,
        /// Optional single index name to rebuild
        #[arg(long)]
        index: Option<String>,
    },
    /// Creates a live compacted copy into a new, empty, or previously backed-up directory
    Backup { dir: PathBuf, target: PathBuf },
    /// Exports schema and primary data (entities, relations, embeddings) to a new JSON file
    Dump { dir: PathBuf, target: PathBuf },
    /// Loads a dump file into a new database and rebuilds all derived indexes
    Load { dump: PathBuf, target: PathBuf },
    /// Permanently destroys all entities of an archived type (requires --yes)
    Purge {
        dir: PathBuf,
        type_name: String,
        /// Confirm permanent destruction of archived entities
        #[arg(long)]
        yes: bool,
    },
    /// Lists the embeddings kept for vector indexes that are no longer declared
    Retained { dir: PathBuf },
    /// Permanently deletes the embeddings that `retained` lists for one index (requires --yes)
    PurgeRetained {
        dir: PathBuf,
        type_name: String,
        index_name: String,
        /// Confirm permanent deletion of the embeddings
        #[arg(long)]
        yes: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Ok,
    CheckFailed,
    UsageError,
}

/// What a write of an answer came to. A reader that has gone, as `head` goes, is no failure: the work is done, and the exit
/// code says how it went.
fn printed(wrote: io::Result<()>) -> elmdb::Result<()> {
    match wrote {
        Err(error) if error.kind() != io::ErrorKind::BrokenPipe => {
            Err(elmdb::Error::new(elmdb::ErrorCode::Io, format!("cannot write the answer: {error}")))
        }
        _ => Ok(()),
    }
}

/// `println!`, which panics when it can't write
fn print(answer: impl Display) -> elmdb::Result<()> {
    let mut out = io::stdout().lock();
    printed(writeln!(out, "{answer}").and_then(|()| out.flush()))
}

/// `eprintln!`, which panics when it can't write. There is nobody left to tell.
fn tell(message: impl Display) {
    let _ = writeln!(io::stderr(), "{message}");
}

fn read_only(dir: &PathBuf) -> elmdb::Result<Database> {
    told(Database::open(dir, OpenOptions { read_only: true, ..Default::default() })?)
}

fn existing(dir: &PathBuf) -> elmdb::Result<Database> {
    told(Database::open_existing(dir, OpenOptions::default())?)
}

fn rollback_notice(report: &elmdb::OpenReport) -> Option<String> {
    report.restored.as_ref().map(|restored| match restored.sequence {
        Some(seq) => format!("Notice: database automatically rolled back unsynced commits to sequence {seq}."),
        None => "Notice: database automatically rolled back unsynced commits to empty state.".to_owned(),
    })
}

fn told(db: Database) -> elmdb::Result<Database> {
    if let Some(msg) = rollback_notice(db.open_report()) {
        tell(msg);
    }
    Ok(db)
}

fn run(command: Command) -> elmdb::Result<Outcome> {
    match command {
        Command::Inspect { dir } => {
            let db = read_only(&dir)?;
            let stats = db.stats()?;
            db.close()?;
            print(serde_json::to_string_pretty(&stats).expect("stats serialize"))?;
            Ok(Outcome::Ok)
        }
        Command::Check { dir, index } => {
            let db = read_only(&dir)?;
            let report = db.check(index.as_deref())?;
            db.close()?;
            print(serde_json::to_string_pretty(&report).expect("report serializes"))?;
            Ok(if report.is_clean() { Outcome::Ok } else { Outcome::CheckFailed })
        }
        Command::Rebuild { dir, index } => {
            let db = existing(&dir)?;
            db.rebuild(index.as_deref())?;
            db.close()?;
            print(format_args!("Rebuilt indexes of {}", dir.display()))?;
            Ok(Outcome::Ok)
        }
        Command::Backup { dir, target } => {
            let db = read_only(&dir)?;
            db.backup_into(&target, elmdb::BackupInto::Backups)?;
            db.close()?;
            print(format_args!("{} copied to {}", dir.display(), target.display()))?;
            Ok(Outcome::Ok)
        }
        Command::Dump { dir, target } => {
            let db = read_only(&dir)?;
            let report = elmdb::dump::dump(&db, &target)?;
            db.close()?;
            print(serde_json::to_string_pretty(&report).expect("report serializes"))?;
            Ok(Outcome::Ok)
        }
        Command::Load { dump, target } => {
            let report = elmdb::dump::load(&dump, &target)?;
            print(serde_json::to_string_pretty(&report).expect("report serializes"))?;
            Ok(Outcome::Ok)
        }
        Command::Purge { dir, type_name, yes } => {
            if !yes {
                tell(format_args!(
                    "Refusing to permanently destroy archived '{type_name}' entities without --yes confirmation."
                ));
                return Ok(Outcome::UsageError);
            }
            let db = existing(&dir)?;
            let count = db.purge_archived(&type_name)?;
            db.close()?;
            print(format_args!("Purged {count} archived '{type_name}' entities"))?;
            Ok(Outcome::Ok)
        }
        Command::Retained { dir } => {
            let db = read_only(&dir)?;
            let retained = db.retained_vectors()?;
            db.close()?;
            print(serde_json::to_string_pretty(&retained).expect("list serializes"))?;
            Ok(Outcome::Ok)
        }
        Command::PurgeRetained { dir, type_name, index_name, yes } => {
            if !yes {
                tell(format_args!(
                    "Refusing to permanently delete the embeddings kept for '{type_name}.{index_name}' without --yes confirmation."
                ));
                return Ok(Outcome::UsageError);
            }
            let db = existing(&dir)?;
            let count = db.purge_retained_vectors(&type_name, &index_name)?;
            db.close()?;
            print(format_args!("Deleted {count} embeddings kept for '{type_name}.{index_name}'"))?;
            Ok(Outcome::Ok)
        }
    }
}

/// Exit codes:
/// - `0`: success
/// - `1`: integrity check found mismatches
/// - `2`: CLI usage / argument error (matches clap's default) or missing `--yes` confirmation
/// - `3`: runtime / database / I/O error
fn outcome_exit_code(res: elmdb::Result<Outcome>) -> ExitCode {
    match res {
        Ok(Outcome::Ok) => ExitCode::SUCCESS,
        Ok(Outcome::CheckFailed) => ExitCode::from(1),
        Ok(Outcome::UsageError) => ExitCode::from(2),
        Err(error) => {
            tell(error);
            ExitCode::from(3)
        }
    }
}

fn main() -> ExitCode {
    outcome_exit_code(run(Cli::parse().command))
}

#[cfg(test)]
mod tests {
    use std::process::ExitCode;

    use super::{Outcome, outcome_exit_code, rollback_notice};

    #[test]
    fn rollback_notice_fires_only_when_restored_is_present() {
        let rb = elmdb::OpenReport { restored: Some(elmdb::protocol::RestoredReport { sequence: Some(7) }) };
        assert!(rollback_notice(&rb).is_some_and(|s| s.contains("7")));
        let rb_empty = elmdb::OpenReport { restored: Some(elmdb::protocol::RestoredReport { sequence: None }) };
        assert!(rollback_notice(&rb_empty).is_some_and(|s| s.contains("empty")));
        let clean = elmdb::OpenReport { restored: None };
        assert!(rollback_notice(&clean).is_none());
    }

    #[test]
    fn an_answer_nobody_reads_is_no_failure_and_one_that_is_lost_is() {
        use std::io::{Error, ErrorKind};
        assert!(super::printed(Ok(())).is_ok());
        assert!(super::printed(Err(Error::from(ErrorKind::BrokenPipe))).is_ok());
        let lost = super::printed(Err(Error::from(ErrorKind::StorageFull))).unwrap_err();
        assert_eq!(lost.code, elmdb::ErrorCode::Io);
        assert_eq!(outcome_exit_code(Err(lost)), ExitCode::from(3));
    }

    #[test]
    fn exit_codes_distinguish_ok_check_failed_usage_and_runtime_errors() {
        assert_eq!(outcome_exit_code(Ok(Outcome::Ok)), ExitCode::SUCCESS);
        assert_eq!(outcome_exit_code(Ok(Outcome::CheckFailed)), ExitCode::from(1));
        assert_eq!(outcome_exit_code(Ok(Outcome::UsageError)), ExitCode::from(2));
        assert_eq!(outcome_exit_code(Err(elmdb::Error::new(elmdb::ErrorCode::Io, "boom"))), ExitCode::from(3));
    }
}
