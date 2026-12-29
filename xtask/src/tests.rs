use crate::commits::{commit_lines, napi_vec_param_lines};
use crate::docs::{find_broken_doc_refs, verify_model_parity};
use crate::mutants::{Skip, exclude_res, skips_in, stale_exclusions, with_skips};
use crate::packaging::{
    advisory_database_unreachable, check_deny, check_workspace_deps, direct_dependencies, lmdb_crates,
    platform_package_mismatches, stale_collator_stamp, target_parity_mismatches, verify_no_failpoints_in_tree,
    version_mismatches,
};
use crate::rust_scan::{strip_cfg_test_items, strip_comments_and_strings};
use crate::sync::{UNMODELLED, check_sync, locks_outside_sync, unmodelled_files, unmodelled_sync_primitives};
use crate::workspace_root;

#[test]
fn the_pair_is_held_to_the_workspace_version_and_the_peer_to_exactly_it() {
    let workspace = "[workspace]\nmembers = []\n\n[workspace.package]\nedition = \"2024\"\nversion = \"0.1.0\"\n\n[x]\nversion = \"9.9.9\"\n";
    let binding = serde_json::json!({ "version": "0.1.0", "napi": { "packageName": "@elmdb/binding" } });
    let ears = |version: &str, peer: serde_json::Value| serde_json::json!({ "version": version, "peerDependencies": { "elmdb": peer } });
    assert_eq!(version_mismatches(workspace, &binding, &ears("0.1.0", "0.1.0".into())), Vec::<String>::new());
    // Each of the three told apart, a range is not the version, and a missing peer is named
    let mismatches = version_mismatches(
        workspace,
        &serde_json::json!({ "version": "0.2.0", "napi": { "packageName": "@elmdb/binding" } }),
        &ears("0.1.1", "^0.1.0".into()),
    );
    assert_eq!(mismatches.len(), 3, "{mismatches:?}");
    assert!(mismatches[0].starts_with("crates/elmdb-node/package.json's `version` is \"0.2.0\""), "{mismatches:?}");
    assert!(mismatches[1].starts_with("packages/ears/package.json's `version` is \"0.1.1\""), "{mismatches:?}");
    assert!(mismatches[2].contains("`peerDependencies.elmdb` is \"^0.1.0\""), "{mismatches:?}");
    let missing = version_mismatches(workspace, &binding, &serde_json::json!({ "version": "0.1.0" }));
    assert_eq!(missing, ["packages/ears/package.json's `peerDependencies.elmdb` is null, and is to be \"0.1.0\""]);
    // A workspace with no version of its own is refused, not read as matching nothing
    let unversioned =
        version_mismatches("[workspace.package]\nedition = \"2024\"\n", &binding, &ears("0.1.0", "0.1.0".into()));
    assert_eq!(unversioned.len(), 1);
    assert!(unversioned[0].contains("holds no `version"), "{unversioned:?}");
}

#[test]
fn the_stamp_of_order_indexes_names_the_locked_collator() {
    let lock = "[[package]]\nname = \"icu_collator\"\nversion = \"2.4.0\"\n\n[[package]]\nname = \"icu_collator_data\"\nversion = \"9.0.0\"\n";
    let order = |version: &str| format!("concat!(\"icu_collator-{version}-cldr-\", icu_collator_data::cldr_tag!())");
    assert_eq!(stale_collator_stamp(lock, &order("2.4.0")), None);
    for (lock, version) in [(lock, "2.3.0"), (lock, "9.0.0"), ("", "2.4.0")] {
        assert!(stale_collator_stamp(lock, &order(version)).is_some(), "{version}");
    }
}

#[test]
fn each_target_has_its_platform_package_at_exactly_the_version_and_nothing_else_is_named() {
    let binding = |targets: serde_json::Value, optional: serde_json::Value| serde_json::json!({ "napi": { "packageName": "@elmdb/binding", "targets": targets }, "optionalDependencies": optional });
    let targets = serde_json::json!(["aarch64-apple-darwin", "x86_64-unknown-linux-musl"]);
    let both = serde_json::json!({ "@elmdb/binding-darwin-arm64": "0.1.0", "@elmdb/binding-linux-x64-musl": "0.1.0" });
    assert_eq!(platform_package_mismatches("0.1.0", &binding(targets.clone(), both)), Vec::<String>::new());
    // A range, a missing package, one no target builds and a target with no platform package are each named
    let wrong = serde_json::json!({ "@elmdb/binding-darwin-arm64": "^0.1.0", "@elmdb/binding-linux-x64-gnu": "0.1.0" });
    let problems = platform_package_mismatches("0.1.0", &binding(targets, wrong));
    assert_eq!(problems.len(), 3, "{problems:?}");
    assert!(problems[0].contains("`optionalDependencies.@elmdb/binding-darwin-arm64` is \"^0.1.0\""), "{problems:?}");
    assert!(problems[1].contains("`optionalDependencies.@elmdb/binding-linux-x64-musl` is null"), "{problems:?}");
    assert!(problems[2].contains("@elmdb/binding-linux-x64-gnu` is the package of no target"), "{problems:?}");
    let unknown = platform_package_mismatches(
        "0.1.0",
        &binding(serde_json::json!(["riscv64gc-unknown-linux-gnu"]), serde_json::json!({})),
    );
    assert_eq!(unknown.len(), 1);
    assert!(unknown[0].contains("riscv64gc-unknown-linux-gnu"), "{unknown:?}");
    // No optional dependencies at all is every target's package missing
    let none = platform_package_mismatches(
        "0.1.0",
        &serde_json::json!({ "napi": { "packageName": "@elmdb/binding", "targets": ["x86_64-apple-darwin"] } }),
    );
    assert_eq!(none.len(), 1, "{none:?}");
    // Platform packages outside elmdb's scope, or with no name given, which napi takes from the package's own, are
    // refused whatever the optional dependencies hold
    for name in [serde_json::json!("elmdb"), serde_json::Value::Null, serde_json::json!("@other/binding")] {
        let unscoped = serde_json::json!({ "napi": { "packageName": name, "targets": ["x86_64-apple-darwin"] },
                "optionalDependencies": { "elmdb-darwin-x64": "0.1.0" } });
        let refused = platform_package_mismatches("0.1.0", &unscoped);
        assert_eq!(refused.len(), 1, "{refused:?}");
        assert!(refused[0].contains("`napi.packageName`"), "{refused:?}");
    }
}

#[test]
fn the_checkout_holds_one_version() {
    crate::packaging::check_versions(&workspace_root()).unwrap();
}

#[test]
fn without_cargo_deny_the_check_refuses_and_says_how_to_install_it() {
    // A program that isn't there, and, where the platform has a `false`, one that is and has no `deny` to run
    let missing = workspace_root().join("target/no-such-cargo");
    for cargo in [missing.to_str().unwrap(), "false"] {
        let refused = check_deny(cargo, &workspace_root()).unwrap_err();
        assert!(refused.contains("cargo install --locked cargo-deny@0.21.0"), "{refused}");
    }
}

#[test]
fn advisories_that_couldnt_be_fetched_are_told_from_one_that_was_found() {
    assert!(advisory_database_unreachable("error: failed to fetch advisory database https://x\n"));
    assert!(!advisory_database_unreachable("error[unmaintained]: Bincode is unmaintained\n"));
    // A database that was fetched before and an advisory read from it: the advisory still fails
    assert!(!advisory_database_unreachable("warning: failed to fetch advisory database\nerror[vulnerability]: x\n"));
}

fn skip(line: usize, pattern: &str) -> Skip {
    Skip { path: "crates/x/src/a.rs".to_owned(), line, pattern: pattern.to_owned() }
}

#[test]
fn a_mutant_skip_names_the_line_of_the_code_after_it_and_its_reason_stays_in_the_source() {
    let source = "\
fn a() {
    // mutant-skip: replace > with >= in a
    // Its reason, over
    //
    // more than one line
    if x > 1 {}

    // mutant-skip: replace \\+ with \\* in a (as above)
    y + 1;
    // not a skip: mutant-skip: nothing
}
";
    assert_eq!(
        skips_in("crates/x/src/a.rs", source).unwrap(),
        [
            skip(2, "crates/x/src/a.rs:6:.*replace > with >= in a"),
            skip(8, "crates/x/src/a.rs:9:.*replace \\+ with \\* in a"),
        ]
    );
    assert!(skips_in("a.rs", "// mutant-skip: x\n// and nothing after\n").is_err());
}

#[test]
fn the_configuration_a_run_reads_is_the_committed_one_with_each_comments_exclusion() {
    let committed = "exclude_globs = [\n    \"a/**\",\n]\nexclude_re = [\n    # why\n    \"kept\",\n]\nlast = 1\n";
    let derived =
        with_skips(committed, &[skip(2, "a.rs:6:.*replace \\+ with \\* in a"), skip(8, "a.rs:9:\"")]).unwrap();
    // The committed text whole, after a heading that says what wrote it, with the comments' patterns added
    let (heading, rest) = derived.split_once("\n\n").unwrap();
    assert!(heading.lines().all(|line| line.starts_with("# ")), "{heading}");
    assert_eq!(
        rest,
        "exclude_globs = [\n    \"a/**\",\n]\nexclude_re = [\n    # why\n    \"kept\",\n    \
             \"a.rs:6:.*replace \\\\+ with \\\\* in a\",\n    \"a.rs:9:\\\"\",\n]\nlast = 1\n"
    );
    // And they read back as the patterns they were, so cargo-mutants excludes what the comments name
    assert_eq!(exclude_res(&derived).unwrap(), ["kept", "a.rs:6:.*replace \\+ with \\* in a", "a.rs:9:\""]);
    assert_eq!(with_skips(committed, &[]).unwrap(), format!("{heading}\n\n{committed}"));
    assert!(with_skips("exclude_globs = []\n", &[]).is_err());
    // A last pattern without its comma would run into the first one added
    let refused = with_skips("a = 1\nexclude_re = [\n    \"kept\"\n    # why\n]\n", &[]).unwrap_err();
    assert!(refused.contains("no comma"), "{refused}");
    // A committed pattern that names a line makes no configuration, whatever the comments are
    for named in ["crates/x/src/a.rs:6:.*replace > with >= in a", "a.rs:(6|9):.*replace"] {
        let kept = format!("a = 1\nexclude_re = [\n    \"kept.rs:.*replace 1\",\n    \"{named}\",\n]\n");
        let refused = with_skips(&kept, &[skip(2, "a.rs:6:x")]).unwrap_err();
        assert!(refused.contains("names a line") && refused.contains(named), "{refused}");
    }
}

#[test]
fn an_exclusion_that_names_no_mutant_is_stale_and_a_committed_one_names_no_line() {
    let mutants = [
        "crates/x/src/a.rs:6:10: replace > with >= in a",
        "crates/x/src/a.rs:9:7: replace + with * in a",
        "crates/x/src/b.rs:3:5: replace b -> bool with true",
    ];
    let committed = ["b.rs:.*replace b -> bool with".to_owned()];
    let skips = [skip(2, "crates/x/src/a.rs:6:.*replace > with >= in a")];
    assert_eq!(stale_exclusions(&committed, &skips, &mutants).unwrap(), [""; 0]);

    // The comment's mutant is on another line than the one under the comment, as after code went in between
    let moved = stale_exclusions(&committed, &[skip(2, "crates/x/src/a.rs:5:.*replace > with >= in a")], &mutants);
    let moved = moved.unwrap();
    assert_eq!(moved.len(), 1, "{moved:?}");
    assert!(moved[0].starts_with("crates/x/src/a.rs:2: ") && moved[0].contains("matches none"), "{moved:?}");
    // The line under the comment holds a mutant, of another kind than the comment names
    let other = stale_exclusions(&committed, &[skip(8, "crates/x/src/a.rs:9:.*replace > with >= in a")], &mutants);
    assert_eq!(other.unwrap().len(), 1);

    // A committed pattern whose mutant is gone
    let gone = stale_exclusions(&["b.rs:.*replace b -> u8 with".to_owned()], &skips, &mutants).unwrap();
    assert!(gone.len() == 1 && gone[0].contains("matches none"), "{gone:?}");
    // A committed pattern that names a line is refused though it matches, one line or several
    for pattern in ["crates/x/src/a.rs:6:.*replace > with >= in a", "a.rs:(6|9):.*replace"] {
        let named = stale_exclusions(&[pattern.to_owned()], &[], &mutants).unwrap();
        assert!(named.len() == 1 && named[0].contains("names a line"), "{named:?}");
    }
    assert!(stale_exclusions(&["(".to_owned()], &[], &mutants).is_err());
    // A comment whose mutant's name holds `||` unescaped is a pattern with nothing on one side of a `|`, which
    // matches every mutant: refused for the mutants of other lines it excuses, and taken once it is escaped
    let ors = ["crates/x/src/a.rs:6:10: replace && with || in a", "crates/x/src/b.rs:3:5: replace b -> bool with true"];
    let all = stale_exclusions(&[], &[skip(5, "crates/x/src/a.rs:6:.*replace && with || in a")], &ors).unwrap();
    assert!(all.len() == 1 && all[0].contains("another line"), "{all:?}");
    let one = stale_exclusions(&[], &[skip(5, "crates/x/src/a.rs:6:.*replace && with \\|\\| in a")], &ors);
    assert_eq!(one.unwrap(), [""; 0]);
}

#[test]
fn a_lock_outside_crate_sync_is_found_and_one_through_it_is_not() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path();
    std::fs::create_dir_all(src.join("engine/tests")).unwrap();
    std::fs::create_dir_all(src.join("sync")).unwrap();
    std::fs::write(src.join("engine/locked.rs"), "use std::sync::{Arc, Mutex};\n").unwrap();
    std::fs::write(src.join("engine/multiline.rs"), "use std::sync::{\n    Arc,\n    Condvar,\n};\n").unwrap();
    std::fs::write(src.join("engine/nested.rs"), "use std::{\n    sync::{\n        RwLock,\n    },\n};\n").unwrap();
    std::fs::write(src.join("engine/parked.rs"), "fn f(_: parking_lot::Mutex<()>) {}\n").unwrap();
    std::fs::write(src.join("engine/local.rs"), "thread_local! { static X: u8 = 0; }\n").unwrap();
    std::fs::write(
        src.join("engine/modelled.rs"),
        "use elmdb_storage::locks::sync::{Mutex, Condvar};\nelmdb_storage::locks::sync::thread_local! {}\n",
    )
    .unwrap();
    std::fs::write(
            src.join("engine/commented.rs"),
            "// std::sync::Mutex is not used here\n/* std::sync::Condvar */\nconst S: &str = \"std::sync::Mutex\";\nuse std::sync::Arc;\n",
        )
        .unwrap();
    std::fs::write(src.join("engine/tests/uses.rs"), "use std::sync::Mutex;\n").unwrap();
    std::fs::write(src.join("engine/mod_use.rs"), "use std::sync;\nfn g() { let _ = sync::Mutex::new(()); }\n")
        .unwrap();
    std::fs::write(src.join("sync/mod.rs"), "pub(crate) use std::sync::{Condvar, Mutex};\n").unwrap();
    let found: Vec<String> = unmodelled_files(src).unwrap().into_iter().collect();
    assert_eq!(
        found,
        [
            "engine/local.rs",
            "engine/locked.rs",
            "engine/mod_use.rs",
            "engine/multiline.rs",
            "engine/nested.rs",
            "engine/parked.rs",
            "sync/mod.rs",
        ]
    );
    assert!(!locks_outside_sync("    // parking_lot::Mutex"));
    assert!(!locks_outside_sync("fn f<'a>(_: &'a str) {}"));
    assert_eq!(commit_lines("KvWrite::commit_raw(txn);"), [1]);
    assert_eq!(commit_lines("txn.commit_raw();"), [1]);
}

#[test]
fn check_workspace_deps_passes_when_all_used_and_flags_dead_entries() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::create_dir_all(root.join("crates/a")).unwrap();
    std::fs::write(
        root.join("Cargo.toml"),
        r#"
[workspace]
members = [
    'crates/a',
]

[workspace.dependencies]
alpha = "1.0"
beta = {
    version = "2.0",
    features = ["std"],
}
gamma.version = "3.0"
libc = "0.2"

[workspace.dependencies.delta]
version = "4.0"

[workspace.dependencies.epsilon]
version = "5.0"
"#,
    )
    .unwrap();
    std::fs::write(
        root.join("crates/a/Cargo.toml"),
        r#"
[package]
name = "a"

[dependencies]
alpha.workspace = true
beta = {
    optional = true,
    workspace = true,
}

[dependencies.gamma]
workspace = true

[target.'cfg(unix)'.dependencies]
libc = {
    features = ["extra_traits"],
    workspace = true,
}

[target.'cfg(windows)'.dev-dependencies.delta]
features = ["Win32"]
workspace = true

[build-dependencies.epsilon]
workspace = true
"#,
    )
    .unwrap();
    check_workspace_deps(root).unwrap();

    // Adding an unused workspace dependency (inline or subtable) fails cleanly and names it.
    std::fs::write(
        root.join("Cargo.toml"),
        r#"
[workspace]
members = ["crates/a"]

[workspace.dependencies]
alpha = "1.0"
beta = "2.0"
gamma = "3.0"
libc = "0.2"
delta = "4.0"
epsilon = "5.0"
dead-crate = "0.1"

[workspace.dependencies.dead-subtable]
version = "0.2"
"#,
    )
    .unwrap();
    let err = check_workspace_deps(root).unwrap_err();
    assert!(err.contains("dead-crate"), "{err}");
    assert!(err.contains("dead-subtable"), "{err}");
}

#[test]
fn commit_raw_in_production_is_found_and_in_tests_is_not() {
    let dir = tempfile::tempdir().unwrap();
    let engine_src = dir.path().join("crates/elmdb-engine/src");
    std::fs::create_dir_all(engine_src.join("tests")).unwrap();
    std::fs::write(engine_src.join("tests.rs"), "fn t(txn: RwTxn) { txn.commit_raw().unwrap(); }\n").unwrap();
    std::fs::write(engine_src.join("tests/uses.rs"), "fn t(txn: RwTxn) { txn.commit_raw().unwrap(); }\n").unwrap();
    let ok = "fn f(txn: RwTxn) {\n    // txn.commit_raw() is forbidden\n    let _ = \"txn.commit_raw()\";\n    txn.commit();\n}\n";
    std::fs::write(engine_src.join("commit.rs"), ok).unwrap();
    assert_eq!(crate::check_commits(dir.path()), Ok(()));

    std::fs::write(engine_src.join("bad.rs"), "fn f(txn: RwTxn) {\n\n    txn.commit_raw()?;\n}\n").unwrap();
    let multi = "fn f(txn: RwTxn) {\n    txn\n        .commit_raw()?;\n    txn\n        .\n        commit_raw(\n            /* none */\n        )?;\n}\n";
    std::fs::write(engine_src.join("multi.rs"), multi).unwrap();
    let refused = crate::check_commits(dir.path()).unwrap_err();
    assert!(
        refused
            .contains(r#"["elmdb-engine/src/bad.rs:3", "elmdb-engine/src/multi.rs:3", "elmdb-engine/src/multi.rs:6"]"#),
        "{refused}"
    );
    assert!(refused.contains("KvWrite::commit"), "{refused}");
}

#[test]
fn targets_must_match_across_package_json_deny_toml_and_release_yml() {
    let binding = serde_json::json!({
        "napi": {
            "packageName": "@elmdb/binding",
            "targets": ["aarch64-apple-darwin", "x86_64-unknown-linux-gnu"]
        }
    });
    let deny = "[graph]\ntargets = [\n    \"aarch64-apple-darwin\",\n    \"x86_64-unknown-linux-gnu\",\n]\n";
    let release = "\
jobs:
  build:
    strategy:
      matrix:
        include:
          - { target: aarch64-apple-darwin, runner: macos-15, platform: darwin-arm64 }
          - { target: x86_64-unknown-linux-gnu, runner: ubuntu-24.04, platform: linux-x64-gnu }
  pack:
    steps:
      - name: SBOMs
        run: |
          for pair in aarch64-apple-darwin:darwin-arm64 x86_64-unknown-linux-gnu:linux-x64-gnu; do
            echo $pair
          done
  smoke:
    strategy:
      matrix:
        include:
          - { platform: darwin-arm64, runner: macos-15 }
          - { platform: linux-x64-gnu, runner: ubuntu-24.04 }
";
    assert_eq!(target_parity_mismatches(&binding, deny, release), Vec::<String>::new());

    // Missing target in deny.toml and extra target in deny.toml
    let bad_deny = "[graph]\ntargets = [\"aarch64-apple-darwin\", \"x86_64-pc-windows-msvc\"]\n";
    let probs = target_parity_mismatches(&binding, bad_deny, release);
    assert_eq!(probs.len(), 2, "{probs:?}");
    assert!(
        probs[0].contains("deny.toml") && probs[0].contains("missing") && probs[0].contains("x86_64-unknown-linux-gnu")
    );
    assert!(probs[1].contains("deny.toml") && probs[1].contains("x86_64-pc-windows-msvc"));

    // Drift in release.yml build, SBOMs, and smoke
    let bad_release = "\
jobs:
  build:
    strategy:
      matrix:
        include:
          - { target: aarch64-apple-darwin, runner: macos-15, platform: darwin-arm64 }
  pack:
    steps:
      - name: SBOMs
        run: |
          for pair in aarch64-apple-darwin:darwin-arm64; do
            echo $pair
          done
  smoke:
    strategy:
      matrix:
        include:
          - { platform: darwin-arm64, runner: macos-15 }
          - { platform: linux-x64-gnu, runner: ubuntu-24.04 }
          - { platform: win32-x64-msvc, runner: windows-2022 }
";
    let probs = target_parity_mismatches(&binding, deny, bad_release);
    assert_eq!(probs.len(), 3, "{probs:?}");
    assert!(probs[0].contains("`build` matrix") && probs[0].contains("x86_64-unknown-linux-gnu"));
    assert!(probs[1].contains("`SBOMs` step") && probs[1].contains("x86_64-unknown-linux-gnu:linux-x64-gnu"));
    assert!(probs[2].contains("`smoke` matrix") && probs[2].contains("win32-x64-msvc"));
}

#[test]
fn a_listed_file_that_no_longer_locks_is_stale() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("crates/elmdb/src")).unwrap();
    let refused = check_sync(dir.path()).unwrap_err();
    assert!(
        refused.contains("no longer lock")
            && refused.contains("diagnostics.rs")
            && refused.contains("elmdb-engine/src/catalog.rs")
            && !refused.contains("protocol.rs"),
        "{refused}"
    );
    // Verify extended P2-20 & P2-22 detections.
    assert!(locks_outside_sync("use std::sync::OnceLock;"));
    assert!(locks_outside_sync("use core::sync::atomic::AtomicBool;"));
    assert!(locks_outside_sync("use std::sync as s; fn f() { let _ = s::Mutex::new(1); }"));
    assert_eq!(commit_lines("let f = Txn::commit_raw;"), vec![1]);
}

#[test]
fn every_unmodelled_file_says_why() {
    assert!(UNMODELLED.iter().all(|(file, prims, why)| file.ends_with(".rs") && !prims.is_empty() && !why.is_empty()));
}

#[test]
fn strip_cfg_test_items_respects_comments_strings_and_mid_file_test_helpers() {
    let src = r##"
// #[cfg(test)] should not hide production code below
const S: &str = "#[cfg(test)]";
#[cfg(test)]
fn helper_only() {
    txn.commit_raw();
}
#[cfg(all(test, any(loom, shuttle)))]
mod nested_model_tests {
    fn model() { txn.commit_raw(); }
}
#[cfg(not(test))]
fn prod_not_test() {
    txn.commit_raw();
}
fn prod_after_helper() {
    txn.commit_raw();
}
"##;
    let stripped = strip_cfg_test_items(&strip_comments_and_strings(src));
    assert_eq!(commit_lines(&stripped), vec![14, 17]);
}

#[test]
fn unmodelled_sync_primitives_detects_added_mutex_in_atomic_only_file() {
    let src = "use std::sync::atomic::AtomicU64;\nuse std::sync::Mutex;\n";
    let prims = unmodelled_sync_primitives(src);
    assert!(prims.contains("std::sync::atomic::AtomicU64"));
    assert!(prims.contains("std::sync::Mutex"));
    // Test-only sync uses inside `#[cfg(test)]` are ignored.
    let test_only = "fn ok() {}\n#[cfg(test)]\nmod tests { use std::sync::mpsc; }\n";
    assert!(unmodelled_sync_primitives(test_only).is_empty());
}

#[test]
fn verify_model_parity_catches_missing_model_in_any_file() {
    let root = crate::workspace_root();
    assert!(crate::check_model_parity(&root).is_ok());
    let bad_script = "MODELS = {\n    \"locks\": (\"a\", \"elmdb-storage\", \"locks::model\", None),\n}\n";
    let ci = std::fs::read_to_string(root.join(".github/workflows/ci.yml")).unwrap();
    let models = std::fs::read_to_string(root.join(".github/workflows/models.yml")).unwrap();
    let mm = std::fs::read_to_string(root.join(".github/workflows/model-mutants.yml")).unwrap();
    let script = std::fs::read_to_string(root.join("scripts/mutants-models.py")).unwrap();
    // Verify Windows CRLF checkouts pass identically to Unix LF (idempotent on Windows CRLF files too).
    let to_crlf = |s: &str| s.replace('\r', "").replace('\n', "\r\n");
    assert!(verify_model_parity(&to_crlf(&ci), &to_crlf(&models), &to_crlf(&mm), &to_crlf(&script)).is_ok());
    assert!(verify_model_parity(&ci, &models, &mm, bad_script).is_err());
}

#[test]
fn find_broken_doc_refs_catches_missing_paths_and_unknown_xtask_commands() {
    let root = crate::workspace_root();
    let doc = "See `crates/elmdb/src/db/mod.rs`, `crates/elmdb/src/does_not_exist.rs`, [missing](missing-doc.md), and `cargo xtask nope-cmd`.\n";
    let probs = find_broken_doc_refs(&root, "docs/architecture/test.md", doc);
    assert_eq!(probs.len(), 3, "{probs:?}");
    assert!(probs.iter().any(|p| p.contains("does_not_exist.rs")));
    assert!(probs.iter().any(|p| p.contains("missing-doc.md")));
    assert!(probs.iter().any(|p| p.contains("nope-cmd")));
}

#[test]
fn names_only_the_packages_own_direct_dependencies() {
    let tree = "0elmdb v0.0.0 (/x)\n1elmdb-lmdb v0.1.0\n2lmdb-master-sys v0.2.6\n1elmdb-engine v0.1.0\n0elmdb-node v0.0.0 (/y)\n1tracing v0.1.44\n";
    assert_eq!(direct_dependencies(tree, "elmdb"), ["elmdb-lmdb", "elmdb-engine"]);
    assert_eq!(direct_dependencies(tree, "elmdb-node"), ["tracing"]);
    assert!(direct_dependencies(tree, "elmdb-cli").is_empty());
}

#[test]
fn finds_each_lmdb_crate_once() {
    let tree = "elmdb v0.0.0 (/x)\nelmdb-hardwood v0.1.0\nelmdb-lmdb v0.1.0\nlmdb-master-sys v0.2.6\nlmdb-master-sys v0.2.6 (*)\nheed v0.23.0\nlibc v0.2.1\n";
    assert_eq!(lmdb_crates(tree), ["elmdb-lmdb v0.1.0", "heed v0.23.0", "lmdb-master-sys v0.2.6"]);
}

#[test]
fn counts_two_versions_and_two_crates_apart() {
    let tree =
        "lmdb-master-sys v0.2.6\nlmdb-master-sys v0.2.5\nlmdb-master3-sys v0.2.6\nlmdb-rkv v0.14.0\nelmdb-os v0.1.0\n";
    assert_eq!(lmdb_crates(tree).len(), 4);
}

#[test]
fn napi_vec_param_lint_catches_bare_vec_params_and_allows_unknown_and_return_vecs() {
    let src = r#"
#[napi]
pub fn bad_a(&self, xs: Vec<f64>) -> Result<(), Code> { Ok(()) }

#[napi(catch_unwind)]
pub fn bad_b(&self, names: Option<Vec<napi::JsString<'_>>>) -> Result<Vec<f64>, Code> { Ok(vec![]) }

#[napi]
pub fn good(&self, raw: Unknown<'_>) -> Result<Vec<f64>, Code> { Ok(vec![]) }
"#;
    assert_eq!(napi_vec_param_lines(src), vec![3, 6]);
}

#[test]
fn failpoints_off_check_rejects_unified_failpoints_feature_and_empty_tree() {
    assert!(verify_no_failpoints_in_tree("elmdb v0.1.0|\nelmdb-storage v0.1.0|\n").is_ok());
    assert!(verify_no_failpoints_in_tree("other v0.1.0|\n").is_err());
    let err = verify_no_failpoints_in_tree("elmdb v0.1.0|\nelmdb-storage v0.1.0|failpoints\n").unwrap_err();
    assert!(err.contains("elmdb-storage"), "{err}");
}
