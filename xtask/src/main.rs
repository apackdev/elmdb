//! The repository's own tasks, run as `cargo xtask <task>`:
//!
//! - `generate`: writes the TypeScript declarations of the protocol's types into `crates/elmdb-node/protocol/`, and
//!   the schema's JSON Schema, whose `$id` is the schema language's URL.
//! - `check-generated`: fails when what `generate` would write differs from what is committed.
//! - `notices`: writes the npm package's notices into `crates/elmdb-node/`: `THIRD-PARTY-NOTICES`, the licenses and
//!   notices of the crates its `.node` files are built from, with cargo-about (`CARGO_ABOUT`) and the configuration and
//!   template beside it; the Rust standard library's, from the toolchain; and copies of the repository's license files.
//! - `check-notices`: fails when what `notices` would write differs from what is committed, or when package.json's
//!   `files` leaves one of those files out of the package.
//! - `check-versions`: fails unless the workspace's `Cargo.toml`, the binding's `package.json` and EARS' hold one
//!   version, EARS' peer `elmdb` names exactly it, so the pair a release packs installs only together, the binding's
//!   `optionalDependencies` name each of its `napi.targets`' platform package at exactly it, and `napi.targets` matches
//!   the targets declared in `deny.toml` and `.github/workflows/release.yml`.
//! - `check-workspace-deps`: fails when root `Cargo.toml`'s `[workspace.dependencies]` declares a dependency that no
//!   workspace member crate references via `workspace = true`.
//! - `check-layers`: enforces the workspace crate dependency DAG (no inverted storage layer, no concrete storage
//!   backends in middle crates' `[dependencies]`, and no Layer 6 facade bypasses).
//! - `check-no-lmdb`: fails if the dependency tree holds any LMDB `-sys` crate (elmdb runs solely on Hardwood).
//! - `check-exact`: fails unless every ICU crate the lockfile holds, and each crate whose output an index stores
//!   (`INDEXED`), is a dependency of `elmdb` required at exactly the locked version, so whoever builds elmdb builds the
//!   collator its stored sort keys are stamped with, and the tokenizer, stemmer and graph its indexes were built by.
//! - `check-diagnostics-off`: fails when a default build of the workspace has `elmdb` depend on `tracing` itself,
//!   which only its `diagnostics` feature may make it do.
//! - `check-leiden-serial`: fails when the workspace builds `leiden-rs` with any feature, `rayon` among them, whose
//!   parallel moves would make a partition depend on the threads' timing rather than on its seed alone.
//! - `check-sync`: fails when v2 engine crate code outside `elmdb-storage/src/locks.rs` locks, waits or keeps per-thread
//!   state through `std` or `parking_lot` directly rather than through `elmdb-storage::locks`, unless the file is listed
//!   in `UNMODELLED` with its reason; a listed file that no longer does is stale.
//! - `check-commits`: fails when non-test code under `crates/` reintroduces raw `commit_raw` or
//!   `mdb_txn_commit` paths outside `KvWrite::commit`.
//! - `mutant-exclusions`: writes `target/mutants.toml`, the configuration a mutation run reads with `--config`, and
//!   prints its path: `.cargo/mutants.toml` with an `exclude_re` for each `// mutant-skip:` comment in the source, which
//!   sits above the line it excuses and holds the reason. Nothing it writes is committed, so the comment is the one
//!   place a line's exclusion lives, and no merge has one to reconcile. It writes nothing from a `.cargo/mutants.toml`
//!   whose `exclude_re` names a line, so no run reads one.
//! - `check-mutant-exclusions`: fails when a `// mutant-skip:` comment, or an `exclude_re` of `.cargo/mutants.toml`,
//!   matches none of the mutants cargo-mutants lists, so the mutant it was written for is reported again; and when an
//!   `exclude_re` there names a line, which only a comment may.
//! - `compare`: runs one command on two revisions in turn and prints each reading beside the load as its run ended; it
//!   reports and decides nothing (`docs/architecture/testing.md`, Comparing two revisions).
//! - `sweep`: bounds each build directory this checkout uses, its target, the models' and the scratch target, removing
//!   what no recent build used, through `cargo-sweep`, and the incremental directories it leaves (`docs/architecture/
//!   testing.md`, The build directory).
//! - `scratch-target`: makes and prints the directory a mutated or scratch copy of the tree builds into, beside this
//!   checkout's target, which `sweep` bounds with the rest.
//! - `pre-push`: every check CI runs on a change, the change's mutants included, cheapest first, stopping at the first
//!   that fails: what to run before a push. Among them is `deny.toml`'s, which CI runs as `cargo deny` itself: the
//!   bans, the sources and the RustSec advisories.

use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};

mod build_dir;
mod commits;
mod compare;
mod docs;
mod generate;
mod layers;
mod mutants;
mod packaging;
mod pre_push;
mod rust_scan;
mod sync;
mod toml_util;

#[cfg(test)]
mod tests;

use commits::{check_commits, check_napi_vecs};
use docs::{check_docs, check_model_parity};
use layers::check_layers;
use mutants::{check_mutant_exclusions, mutant_exclusions};
use packaging::{
    check_deny, check_diagnostics_off, check_exact, check_failpoints_off, check_fuzz_compile, check_generated,
    check_leiden_serial, check_no_lmdb, check_notices, check_op_counts_off, check_versions, check_workspace_deps,
    write_notices,
};
use sync::check_sync;

fn main() -> ExitCode {
    let task = std::env::args().nth(1);
    let result = match task.as_deref() {
        Some("generate") => generate::write(&generated_dir()),
        Some("compare") => compare::compare(&workspace_root(), &std::env::args().skip(2).collect::<Vec<_>>()),
        Some("check-generated") => check_generated(),
        Some("notices") => write_notices(&workspace_root()),
        Some("check-notices") => check_notices(&workspace_root()),
        Some("check-versions") => check_versions(&workspace_root()),
        Some("check-workspace-deps") => check_workspace_deps(&workspace_root()),
        Some("check-layers") => check_layers(&workspace_root()),
        Some("check-no-lmdb") => check_no_lmdb(&workspace_root()),
        Some("check-exact") => check_exact(&workspace_root()),
        Some("check-diagnostics-off") => check_diagnostics_off(&workspace_root()),
        Some("check-failpoints-off") => check_failpoints_off(&workspace_root()),
        Some("check-op-counts-off") => check_op_counts_off(&workspace_root()),
        Some("check-leiden-serial") => check_leiden_serial(&workspace_root()),
        Some("sweep") => build_dir::sweep(&workspace_root()),
        Some("scratch-target") => scratch_target(&workspace_root()),
        Some("check-sync") => check_sync(&workspace_root()),
        Some("check-commits") => check_commits(&workspace_root()),
        Some("check-napi-vecs") => check_napi_vecs(&workspace_root()),
        Some("check-model-parity") => check_model_parity(&workspace_root()),
        Some("check-docs") => check_docs(&workspace_root()),
        Some("mutant-exclusions") => mutant_exclusions(&workspace_root()),
        Some("check-mutant-exclusions") => check_mutant_exclusions(&workspace_root()),
        Some("check-fuzz-compile") => check_fuzz_compile(&workspace_root()),
        Some("bench-scale") => bench_scale(&workspace_root(), &std::env::args().skip(2).collect::<Vec<_>>()),
        Some("pre-push") => {
            let root = workspace_root();
            pre_push::pre_push(
                &root,
                &std::env::args().skip(2).collect::<Vec<_>>(),
                &[
                    ("generated protocol", &check_generated),
                    ("one version", &|| check_versions(&root)),
                    ("workspace dependencies used", &|| check_workspace_deps(&root)),
                    ("workspace crate layer DAG", &|| check_layers(&root)),
                    ("no LMDB", &|| check_no_lmdb(&root)),
                    ("exact crates", &|| check_exact(&root)),
                    ("diagnostics off by default", &|| check_diagnostics_off(&root)),
                    ("failpoints off by default", &|| check_failpoints_off(&root)),
                    ("op-counts off by default", &|| check_op_counts_off(&root)),
                    ("serial Leiden", &|| check_leiden_serial(&root)),
                    ("elmdb-storage::locks", &|| check_sync(&root)),
                    ("one place commits", &|| check_commits(&root)),
                    ("bounded N-API array extraction", &|| check_napi_vecs(&root)),
                    ("model parity across CI and scripts", &|| check_model_parity(&root)),
                    ("docs path and command integrity", &|| check_docs(&root)),
                    ("fuzz targets compile (--locked)", &|| check_fuzz_compile(&root)),
                    ("third-party notices", &|| check_notices(&root)),
                    ("bans, sources and advisories", &|| check_deny(env!("CARGO"), &root)),
                    ("mutant exclusions", &|| check_mutant_exclusions(&root)),
                ],
            )
        }
        _ => Err(
            "usage: cargo xtask <generate | check-generated | notices | check-notices | check-versions | check-workspace-deps | check-layers | check-no-lmdb | check-exact | check-diagnostics-off | check-failpoints-off | check-op-counts-off | check-leiden-serial | check-sync | check-commits | check-napi-vecs | check-model-parity | check-docs | check-fuzz-compile | bench-scale | mutant-exclusions | check-mutant-exclusions | compare | sweep | scratch-target | pre-push>"
                .to_owned(),
        ),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("{message}");
            ExitCode::FAILURE
        }
    }
}

/// `cargo xtask scratch-target`: the scratch target, made, its path printed for a copy to build into with
/// `CARGO_TARGET_DIR`
fn scratch_target(root: &Path) -> Result<(), String> {
    let scratch = build_dir::scratch(&build_dir::target_dir(root)?);
    std::fs::create_dir_all(&scratch).map_err(|e| format!("{}: {e}", scratch.display()))?;
    println!("{}", scratch.display());
    Ok(())
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).parent().expect("xtask sits in the workspace root").to_path_buf()
}

fn generated_dir() -> PathBuf {
    workspace_root().join("crates/elmdb-node/protocol")
}

/// Known `cargo xtask <subcommand>` names accepted by `xtask/src/main.rs` (checked against docs).
const XTASK_SUBCOMMANDS: &[&str] = &[
    "generate",
    "check-generated",
    "notices",
    "check-notices",
    "check-versions",
    "check-workspace-deps",
    "check-layers",
    "check-no-lmdb",
    "check-exact",
    "check-diagnostics-off",
    "check-failpoints-off",
    "check-op-counts-off",
    "check-leiden-serial",
    "check-sync",
    "check-commits",
    "check-napi-vecs",
    "check-model-parity",
    "check-docs",
    "check-fuzz-compile",
    "bench-scale",
    "mutant-exclusions",
    "check-mutant-exclusions",
    "compare",
    "sweep",
    "scratch-target",
    "pre-push",
];

/// Runs the Phase 1 real-scale & churn benchmark suite (`crates/elmdb/examples/bench_scale.rs`).
fn bench_scale(root: &Path, args: &[String]) -> Result<(), String> {
    let mut cmd = Command::new(env!("CARGO"));
    cmd.args(["run", "--release", "-p", "elmdb", "--example", "bench_scale", "--"]);
    cmd.args(args);
    let status = cmd.current_dir(root).status().map_err(|e| format!("failed to run bench_scale: {e}"))?;
    if !status.success() {
        return Err(format!("bench_scale failed with {status}"));
    }
    Ok(())
}
