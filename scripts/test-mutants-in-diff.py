"""Tests for scripts/mutants-in-diff.py's cfg attribute parsing, orphan copy sweep, and narrow filter passthrough."""
import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

try:
    import fcntl
except ImportError:
    fcntl = None

SPEC = importlib.util.spec_from_file_location("mutants_in_diff", Path(__file__).with_name("mutants-in-diff.py"))
assert SPEC and SPEC.loader
mid = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(mid)

NOW = 1_800_000_000.0
OLD = NOW - mid.IN_USE_SECS - 600
RECENT = NOW - 300

CRATES = [
    ("elmdb", "crates/elmdb", {"diagnostics": []}),
    ("elmdb-cli", "crates/elmdb-cli", {}),
    ("elmdb-node", "crates/elmdb-node", {"diagnostics": []}),
]

CHANGED_RUST = [
    "crates/elmdb/src/lib.rs",
    "crates/elmdb/src/engine/ranks.rs",
    "crates/elmdb/src/store/wake.rs",
    "crates/elmdb-cli/src/main.rs",
    "crates/elmdb-node/src/lib.rs",
]


def set_mtimes(paths, mtime):
    for path in paths:
        os.utime(path, (mtime, mtime))


class SelectCrateFilesTests(unittest.TestCase):
    def test_defaults_select_only_touched_crates(self):
        self.assertEqual(
            mid.select_crate_files(CRATES, ["crates/elmdb/src/engine/ranks.rs"], None, []),
            {"elmdb": ["crates/elmdb/**"], "elmdb-cli": [], "elmdb-node": []},
        )
        self.assertEqual(
            mid.select_crate_files(CRATES, [], None, []),
            {"elmdb": [], "elmdb-cli": [], "elmdb-node": []},
        )

    def test_narrow_file_routes_only_to_matching_crate(self):
        self.assertEqual(
            mid.select_crate_files(CRATES, CHANGED_RUST, None, ["./crates/elmdb/src/engine/ranks.rs"]),
            {"elmdb": ["crates/elmdb/src/engine/ranks.rs"], "elmdb-cli": [], "elmdb-node": []},
        )

    def test_windows_backslash_and_deduplication(self):
        self.assertEqual(
            mid.select_crate_files(
                CRATES,
                CHANGED_RUST,
                None,
                ["crates\\elmdb\\src\\engine\\ranks.rs", "./crates/elmdb/src/engine/ranks.rs"],
            ),
            {"elmdb": ["crates/elmdb/src/engine/ranks.rs"], "elmdb-cli": [], "elmdb-node": []},
        )

    def test_directory_targets_expand_to_matching_changed_files(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            (root / "crates/elmdb/src/store").mkdir(parents=True)
            self.assertEqual(
                mid.select_crate_files(
                    CRATES,
                    CHANGED_RUST,
                    None,
                    ["crates/elmdb/src/store", "crates/elmdb-cli/"],
                    root=root,
                ),
                {
                    "elmdb": ["crates/elmdb/src/store/wake.rs"],
                    "elmdb-cli": ["crates/elmdb-cli/src/main.rs"],
                    "elmdb-node": [],
                },
            )
            self.assertEqual(
                mid.select_crate_files(CRATES, CHANGED_RUST, None, ["crates/elmdb"], root=root),
                {
                    "elmdb": [
                        "crates/elmdb/src/lib.rs",
                        "crates/elmdb/src/engine/ranks.rs",
                        "crates/elmdb/src/store/wake.rs",
                    ],
                    "elmdb-cli": [],
                    "elmdb-node": [],
                },
            )

    def test_cross_crate_globs_route_each_file_to_its_owning_crate(self):
        self.assertEqual(
            mid.select_crate_files(CRATES, CHANGED_RUST, None, ["crates/*/src/lib.rs"]),
            {
                "elmdb": ["crates/elmdb/src/lib.rs"],
                "elmdb-cli": [],
                "elmdb-node": ["crates/elmdb-node/src/lib.rs"],
            },
        )
        self.assertEqual(
            mid.select_crate_files(CRATES, CHANGED_RUST, None, ["crates/"]),
            {
                "elmdb": [
                    "crates/elmdb/src/lib.rs",
                    "crates/elmdb/src/engine/ranks.rs",
                    "crates/elmdb/src/store/wake.rs",
                ],
                "elmdb-cli": ["crates/elmdb-cli/src/main.rs"],
                "elmdb-node": ["crates/elmdb-node/src/lib.rs"],
            },
        )

    def test_windows_only_glob_semantics(self):
        scope = [
            "crates/elmdb/src/lib.rs",
            "crates/elmdb/src/store/wake.rs",
        ]
        # `**/` matches zero or more directories; `*` stays within a single path segment
        self.assertEqual(
            mid.select_crate_files(CRATES, CHANGED_RUST, scope, ["crates/elmdb/src/**/*.rs"]),
            {"elmdb": scope, "elmdb-cli": [], "elmdb-node": []},
        )
        self.assertEqual(
            mid.select_crate_files(CRATES, CHANGED_RUST, scope, ["crates/elmdb/src/*.rs"]),
            {"elmdb": ["crates/elmdb/src/lib.rs"], "elmdb-cli": [], "elmdb-node": []},
        )
        self.assertEqual(
            mid.select_crate_files(CRATES, CHANGED_RUST, scope, ["crates/elmdb/src/store/*.rs"]),
            {"elmdb": ["crates/elmdb/src/store/wake.rs"], "elmdb-cli": [], "elmdb-node": []},
        )
        self.assertEqual(
            mid.select_crate_files(CRATES, CHANGED_RUST, scope, ["crates/elmdb"]),
            {"elmdb": scope, "elmdb-cli": [], "elmdb-node": []},
        )
        # Valid changed file with no Windows-only code yields empty work rather than raising
        self.assertEqual(
            mid.select_crate_files(CRATES, CHANGED_RUST, scope, ["crates/elmdb/src/engine/ranks.rs"]),
            {"elmdb": [], "elmdb-cli": [], "elmdb-node": []},
        )

    def test_longest_crate_path_wins(self):
        nested = [("outer", "crates/outer", {}), ("inner", "crates/outer/inner", {})]
        changed = ["crates/outer/inner/src/lib.rs"]
        self.assertEqual(
            mid.select_crate_files(nested, changed, None, ["crates/outer/inner/src/lib.rs"]),
            {"outer": [], "inner": ["crates/outer/inner/src/lib.rs"]},
        )

    def test_refuses_untouched_unmatched_or_invalid_paths(self):
        for bad in (
            "crates/elmdb/src/untouched.rs",
            "docs/README.md",
            "/crates/elmdb/src/lib.rs",
            "../crates/elmdb/src/lib.rs",
            ".",
        ):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    mid.select_crate_files(CRATES, CHANGED_RUST, None, [bad])


class CommandAndArgsTests(unittest.TestCase):
    def test_build_mutants_command_suite_args_and_test_filter(self):
        default_cmd = mid.build_mutants_command(
            "2", Path("out/elmdb"), ["--in-diff", "branch.diff"], [], "elmdb", ["--features", "diagnostics"]
        )
        self.assertEqual(default_cmd[-4:], ["--test-package", "elmdb", "--features", "diagnostics"])

        layered_cmd = mid.build_mutants_command(
            "2", Path("out/elmdb-query"), ["--in-diff", "branch.diff"], [], "elmdb-query", []
        )
        self.assertEqual(layered_cmd[-4:], ["--test-package", "elmdb-query", "--test-package", "elmdb"])

        storage_cmd = mid.build_mutants_command(
            "2", Path("out/elmdb-storage"), ["--in-diff", "branch.diff"], [], "elmdb-storage", []
        )
        self.assertEqual(
            storage_cmd[-8:],
            [
                "--test-package", "elmdb-storage",
                "--test-package", "elmdb-sim",
                "--test-package", "elmdb-hardwood",
                "--test-package", "elmdb",
            ],
        )

        filtered_cmd = mid.build_mutants_command(
            "2", Path("out/elmdb"), ["--in-diff", "branch.diff"], ["--re", "ranks\\.rs:42:"],
            "elmdb", ["--features", "diagnostics"], test_filter="binary(rank_default)",
        )
        self.assertEqual(filtered_cmd[-3:], ["--", "-E", "binary(rank_default)"])
        self.assertIn("--re", filtered_cmd)
        self.assertIn("ranks\\.rs:42:", filtered_cmd)

    def test_validate_test_filter_scope_refuses_multi_crate_selection(self):
        mid.validate_test_filter_scope({"elmdb": ["crates/elmdb/**"], "elmdb-cli": []}, "binary(rank_default)")
        mid.validate_test_filter_scope({"elmdb": [], "elmdb-cli": []}, "binary(rank_default)")
        mid.validate_test_filter_scope(
            {"elmdb": ["crates/elmdb/**"], "elmdb-cli": ["crates/elmdb-cli/**"]},
            None,
        )
        with self.assertRaises(ValueError) as ctx:
            mid.validate_test_filter_scope(
                {"elmdb": ["crates/elmdb/**"], "elmdb-cli": ["crates/elmdb-cli/**"]},
                "binary(rank_default)",
            )
        self.assertIn("elmdb, elmdb-cli", str(ctx.exception))
        self.assertIn("--file", str(ctx.exception))

    def test_parse_args_happy_paths_and_summary(self):
        full = mid.parse_args(["origin/main"])
        self.assertEqual(mid.format_scope_summary(full), "the change")

        sharded = mid.parse_args(["origin/main", "2", "--shard", "1/4"])
        self.assertEqual(mid.format_scope_summary(sharded), "the change, shard 1/4")

        narrow = mid.parse_args([
            "origin/main", "2",
            "--file", "crates/elmdb/src/engine/ranks.rs",
            "--file", "crates/elmdb/src/store/wake.rs",
            "--re", "ranks\\.rs:42:",
            "--re", "wake\\.rs:10:",
            "--test-filter", "binary(rank_default)",
        ])
        self.assertEqual(narrow.files, ["crates/elmdb/src/engine/ranks.rs", "crates/elmdb/src/store/wake.rs"])
        self.assertEqual(narrow.patterns, ["ranks\\.rs:42:", "wake\\.rs:10:"])
        self.assertEqual(narrow.test_filter, "binary(rank_default)")
        self.assertEqual(
            mid.format_scope_summary(narrow),
            "the change, files: crates/elmdb/src/engine/ranks.rs, crates/elmdb/src/store/wake.rs, "
            "re: ranks\\.rs:42:, wake\\.rs:10:, test-filter: binary(rank_default)",
        )

    def test_parse_args_refuses_invalid_combinations_and_empty_values(self):
        cases = [
            ["origin/main", "2", "--windows-only", "--re", "wake\\.rs:"],
            ["origin/main", "2", "--file", ""],
            ["origin/main", "2", "--file", "   "],
            ["origin/main", "2", "--re", ""],
            ["origin/main", "2", "--test-filter", ""],
            ["origin/main", "2", "--test-filter", "   "],
        ]
        for argv in cases:
            with self.subTest(argv=argv):
                stderr = io.StringIO()
                with contextlib.redirect_stderr(stderr):
                    with self.assertRaises(SystemExit) as ctx:
                        mid.parse_args(argv)
                self.assertEqual(ctx.exception.code, 2)


class ProcessDetectionTests(unittest.TestCase):
    def test_ps_parser_detects_macos_and_linux_cargo_mutants(self):
        self.assertTrue(mid._ps_has_cargo_mutants("  101 /Users/dev/.cargo/bin/cargo-mutants\n", self_pid=999))
        self.assertTrue(mid._ps_has_cargo_mutants("  202 cargo-mutants\n", self_pid=999))
        self.assertFalse(mid._ps_has_cargo_mutants("  303 /usr/bin/python3\n  304 cargo\n", self_pid=999))
        self.assertFalse(mid._ps_has_cargo_mutants("  999 cargo-mutants\n", self_pid=999))

    def test_cargo_mutants_running_fails_closed_when_ps_errors(self):
        with mock.patch.object(mid.subprocess, "run", side_effect=OSError("no ps")):
            self.assertTrue(mid.cargo_mutants_running())
        failed = subprocess.CompletedProcess(["ps"], 1, stdout="", stderr="err")
        with mock.patch.object(mid.subprocess, "run", return_value=failed):
            self.assertTrue(mid.cargo_mutants_running())


@unittest.skipIf(fcntl is None, "Unix flock sweep is skipped on platforms without fcntl")
class OrphanSweepTests(unittest.TestCase):
    def test_sweep_skips_entirely_when_cargo_mutants_is_running(self):
        with tempfile.TemporaryDirectory() as scratch:
            tmp = Path(scratch)
            idle = tmp / "cargo-mutants-elmdb-old.tmp"
            idle.mkdir()
            set_mtimes((idle,), OLD)

            removed = mid.sweep_orphaned_copies(tmp, now=NOW, is_running=lambda: True)
            self.assertEqual(removed, [])
            self.assertTrue(idle.exists())

    def test_sweep_respects_activity_locks_symlinks_and_permissions(self):
        with tempfile.TemporaryDirectory() as scratch:
            tmp = Path(scratch)

            # 1. Idle, unlocked cargo-mutants-* copy is removed
            orphaned = tmp / "cargo-mutants-elmdb-old.tmp"
            orphaned_profile = orphaned / "target/mutants"
            (orphaned_profile / "deps").mkdir(parents=True)
            (orphaned_profile / ".cargo-lock").write_bytes(b"")
            set_mtimes((orphaned_profile / "deps", orphaned_profile, orphaned / "target", orphaned), OLD)

            # 2. Idle copy with no target/ directory at all (crashed mid-copy) is removed
            no_target = tmp / "cargo-mutants-elmdb-partial.tmp"
            no_target.mkdir()
            set_mtimes((no_target,), OLD)

            # 3. Idle copy containing read-only files and directories is still removed cleanly
            readonly = tmp / "cargo-mutants-elmdb-readonly.tmp"
            ro_dir = readonly / "fixture"
            ro_dir.mkdir(parents=True)
            ro_file = ro_dir / "locked.txt"
            ro_file.write_text("data", encoding="utf-8")
            set_mtimes((ro_file, ro_dir, readonly), OLD)
            os.chmod(ro_file, 0o444)
            os.chmod(ro_dir, 0o555)

            # 4. Exact IN_USE_SECS boundary is kept; one second past is removed
            at_boundary = tmp / "cargo-mutants-elmdb-boundary.tmp"
            at_boundary.mkdir()
            set_mtimes((at_boundary,), NOW - mid.IN_USE_SECS)

            just_past = tmp / "cargo-mutants-elmdb-past.tmp"
            just_past.mkdir()
            set_mtimes((just_past,), NOW - mid.IN_USE_SECS - 1)

            # 5. Old top-level dir whose per-crate incremental subdir was written recently is kept
            active_inc = tmp / "cargo-mutants-elmdb-incremental.tmp"
            active_profile = active_inc / "target/mutants"
            crate_inc = active_profile / "incremental/elmdb-deadbeef"
            crate_inc.mkdir(parents=True)
            (active_profile / ".cargo-lock").write_bytes(b"")
            set_mtimes(
                (active_profile / "incremental", active_profile, active_inc / "target", active_inc),
                OLD,
            )
            set_mtimes((crate_inc,), RECENT)

            # 6. Idle copy whose depth-2 target-triple .cargo-lock is held is kept
            locked = tmp / "cargo-mutants-elmdb-locked.tmp"
            locked_profile = locked / "target/aarch64-apple-darwin/mutants"
            (locked_profile / "deps").mkdir(parents=True)
            lock_file = locked_profile / ".cargo-lock"
            lock_file.write_bytes(b"")
            set_mtimes(
                (locked_profile / "deps", locked_profile, locked / "target/aarch64-apple-darwin", locked / "target", locked),
                OLD,
            )

            # 7. Unrelated dir and symlink are ignored
            unrelated = tmp / "other-old-dir"
            unrelated.mkdir()
            set_mtimes((unrelated,), OLD)
            symlink = tmp / "cargo-mutants-symlink.tmp"
            symlink.symlink_to(unrelated)

            held_fd = os.open(lock_file, os.O_RDONLY)
            try:
                fcntl.flock(held_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                removed = mid.sweep_orphaned_copies(tmp, now=NOW, is_running=lambda: False)
            finally:
                os.close(held_fd)

            self.assertEqual(set(removed), {orphaned, no_target, readonly, just_past})
            for gone in (orphaned, no_target, readonly, just_past):
                self.assertFalse(gone.exists(), f"expected {gone} to be swept")
            for kept in (at_boundary, active_inc, locked, unrelated):
                self.assertTrue(kept.exists(), f"expected {kept} to be kept")
            self.assertTrue(symlink.is_symlink())


class CfgParsingTests(unittest.TestCase):
    def test_multiple_attributes_on_one_line(self):
        source = "\n".join([
            "fn always_kept() {}",
            "#[cfg(windows)] #[allow(dead_code)] fn win_first() { let x = 1; }",
            "fn between() {}",
            "#[allow(dead_code)] #[cfg(windows)] fn win_second() { let y = 2; }",
            "fn after_all() {}",
        ]) + "\n"
        self.assertEqual(mid.compiled_out_text(source, "linux"), {2, 4})
        self.assertEqual(mid.compiled_out_text(source, "windows"), set())

    def test_multiline_cfg_and_followup_attributes(self):
        source = "\n".join([
            "fn kept() {}",
            "#[cfg(all(",
            "    windows,",
            "    not(unix),",
            "))]",
            "#[allow(",
            "    dead_code,",
            ")]",
            "fn only_win() {",
            "    let a = 1;",
            "}",
            "fn kept_after() {}",
        ]) + "\n"
        self.assertEqual(mid.compiled_out_text(source, "linux"), set(range(6, 12)))
        self.assertEqual(mid.compiled_out_text(source, "windows"), set())

    def test_multiline_inner_cfg_excludes_whole_file(self):
        source = "\n".join([
            "#![cfg(",
            '    target_os = "windows"',
            ")]",
            "fn win_file() {}",
        ]) + "\n"
        self.assertEqual(mid.compiled_out_text(source, "linux"), {1, 2, 3, 4})
        self.assertEqual(mid.compiled_out_text(source, "windows"), set())

    def test_not_unix_and_any_windows_test(self):
        source = "\n".join([
            "#[cfg(not(unix))]",
            "fn fallback_non_unix() {}",
            "#[cfg(any(windows, test))]",
            "fn win_or_test() {}",
            "#[cfg(unix)]",
            "fn unix_only() {}",
        ]) + "\n"
        # `not(unix)` is compiled out on linux and kept on windows; `any(windows, test)` is unknown on linux (because
        # `test` is unknown) and True on windows, so neither excludes it.
        self.assertEqual(mid.compiled_out_text(source, "linux"), {2})
        self.assertEqual(mid.compiled_out_text(source, "windows"), {6})

    def test_loom_and_shuttle_cfg_blocks_are_excluded_in_plain_builds(self):
        source = "\n".join([
            "#[cfg(not(any(loom, shuttle)))]",
            "fn plain_only() {}",
            "#[cfg(any(loom, shuttle))]",
            "fn model_only() {}",
            "#[cfg(loom)]",
            "fn loom_only() {}",
            "#[cfg(shuttle)]",
            "fn shuttle_only() {}",
            "#[cfg(any(debug_assertions, loom, shuttle))]",
            "fn debug_or_model() {}",
        ]) + "\n"
        self.assertEqual(mid.compiled_out_text(source, "linux"), {4, 6, 8})
        self.assertEqual(mid.compiled_out_text(source, "windows"), {4, 6, 8})
        # On `--windows-only` (`linux - windows`), loom/shuttle blocks cancel out cleanly.
        self.assertEqual(
            mid.compiled_out_text(source, "linux") - mid.compiled_out_text(source, "windows"),
            set(),
        )
        # Under `shuttle-linux` (used by scripts/mutants-models.py), plain-only and loom-only are excluded.
        self.assertEqual(mid.compiled_out_text(source, "shuttle-linux"), {2, 6})

    def test_string_literals_and_comments_containing_cfg_are_ignored(self):
        source = "\n".join([
            "fn kept() {",
            '    let outer = "#[cfg(windows)]";',
            '    let inner = "#![cfg(windows)]";',
            '    let raw = r#"#[cfg(windows)]"#;',
            '    let multi = r#"',
            "        #[cfg(windows)]",
            '    "#;',
            "    // #[cfg(windows)]",
            "    /* #[cfg(windows)] */",
            "    let quote = '\"';",
            "}",
            "#[cfg(windows)] fn real_win() { let q = '\"'; }",
        ]) + "\n"
        self.assertEqual(mid.compiled_out_text(source, "linux"), {12})
        self.assertEqual(mid.compiled_out_text(source, "windows"), set())

    def test_balanced_parens_in_holds_and_compiled_out(self):
        self.assertIs(mid.holds('all(target_os = "windows", feature = "a)b")', "linux"), False)
        self.assertIs(mid.holds('all(target_os = "windows", feature = "a)b")', "windows"), None)
        self.assertIs(mid.holds("all(windows, not(unix),)", "linux"), False)
        self.assertIs(mid.holds("all(windows, not(unix),)", "windows"), True)
        # Malformed or empty predicates fail safely without raising IndexError
        for malformed in ("", "not()", "target_os =", "target_os"):
            with self.subTest(predicate=malformed):
                self.assertIsNone(mid.holds(malformed, "linux"))
        self.assertIs(mid.holds("all(windows", "linux"), False)

        source = "\n".join([
            '#[cfg(all(target_os = "windows", feature = "paren)inside"))]',
            "fn win_with_paren() {",
            '    let url = "https://example.com"; // comment with }',
            "}",
            "fn kept() {}",
        ]) + "\n"
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            rel = "src/lib.rs"
            (root / "src").mkdir()
            (root / rel).write_text(source, encoding="utf-8")
            self.assertEqual(mid.compiled_out(root, rel, "linux"), {2, 3, 4})
            self.assertEqual(mid.compiled_out(root, rel, "windows"), set())

    def test_generic_commas_in_cfg_windows_fn_signature_and_struct_field(self):
        source = "\n".join([
            "struct S {",
            "    #[cfg(windows)]",
            "    field: Result<(), i32>,",
            "    kept: u32,",
            "}",
            "impl S {",
            "    #[cfg(windows)]",
            "    fn ensure_ro_view_fresh(&self) -> Result<(), String> {",
            "        if true {",
            "            return Ok(());",
            "        }",
            "        Ok(())",
            "    }",
            "    fn kept_fn(&self) {}",
            "}",
        ]) + "\n"
        self.assertEqual(mid.compiled_out_text(source, "linux"), {3, 8, 9, 10, 11, 12, 13})
        self.assertEqual(mid.compiled_out_text(source, "windows"), set())

    def test_standalone_cfg_first_stmt_and_lexer_edge_cases(self):
        source = "\n".join([
            "fn compiled_fn(a: i32, b: i32) -> i32 {",
            "    #[cfg(windows)]",
            "    let cmp = a < b;",
            "    #[cfg(windows)]",
            "    const MASK: u32 = 1 << 4;",
            "    let kept = a + b;",
            "    kept",
            "}",
            "#[cfg(windows)]",
            "fn with_chars_comments_and_raw() {",
            "    let close = '}'; /* nested /* } */ } */",
            '    let raw = r#"',
            "        }",
            '    "#;',
            "    let still_win = 1;",
            "}",
            "fn kept_after() {}",
        ]) + "\n"
        # Standalone `#[cfg(windows)]` lines (2, 4, 9) are NOT excluded so whole-body mutants on
        # `compiled_fn` (anchored on line 2) are never silently dropped; `<` and `<<` stop at `;`
        # without swallowing `let kept`, and `'}'`, `/* } */`, and raw `r#"\n}\n"#` do not close early.
        self.assertEqual(mid.compiled_out_text(source, "linux"), {3, 5, 10, 11, 12, 13, 14, 15, 16})
        self.assertEqual(mid.compiled_out_text(source, "windows"), set())

    def test_escaped_quote_char_literal_and_nested_inner_cfg(self):
        # Escaped double-quote char literal `'\"'` must not blind subsequent `#[cfg(...)]` attributes.
        src_escaped_quote = "\n".join([
            "fn before() -> char { '\\\"' }",
            "#[cfg(windows)]",
            "fn win_after() {",
            "    let x = 1;",
            "}",
        ]) + "\n"
        self.assertEqual(mid.compiled_out_text(src_escaped_quote, "linux"), {3, 4, 5})

        # Nested `#![cfg(...)]` inside an inline `mod` excludes only that module, not sibling items.
        src_nested_inner = "\n".join([
            "fn before() {}",
            "mod win_only {",
            "    #![cfg(windows)]",
            "    pub fn inside() {}",
            "}",
            "fn after() {}",
        ]) + "\n"
        self.assertEqual(mid.compiled_out_text(src_nested_inner, "linux"), {2, 3, 4, 5})
        self.assertEqual(mid.compiled_out_text(src_nested_inner, "windows"), set())

    def test_macos_platform_pointer_width_and_if_else_let_blocks(self):
        # P1-14 + P1-15: macos platform, target_pointer_width = 64, if/else chains, let/const blocks, const fn.
        src = "\n".join([
            '#[cfg(target_os = "macos")]',
            "fn mac_only() {",
            "    let a = 1;",
            "}",
            '#[cfg(target_pointer_width = "32")]',
            "fn only_32() {}",
            "fn mixed() {",
            "    #[cfg(windows)]",
            "    if true {",
            "        let a = 1;",
            "    } else {",
            "        let b = 2;",
            "    }",
            "    #[cfg(windows)]",
            "    let c = {",
            "        3",
            "    };",
            "    let kept = 4;",
            "}",
            "#[cfg(windows)]",
            "const fn win_const_fn() -> usize {",
            "    7",
            "}",
            "fn after_const_fn() {}",
        ]) + "\n"
        self.assertEqual(mid.compiled_out_text(src, "macos"), {6, 9, 10, 11, 12, 13, 15, 16, 17, 21, 22, 23})
        self.assertEqual(mid.compiled_out_text(src, "linux"), {2, 3, 4, 6, 9, 10, 11, 12, 13, 15, 16, 17, 21, 22, 23})
        self.assertEqual(mid.compiled_out_text(src, "windows"), {2, 3, 4, 6})


class TwoStageSamplingAndPlanTests(unittest.TestCase):
    def test_build_mutants_command_lib_only_and_copy_target(self):
        cmd_s1 = mid.build_mutants_command(
            "2", Path("out/elmdb-storage/stage1"), ["--config", "s1.toml"], [],
            "elmdb-storage", ["--features", "elmdb-storage/diagnostics"],
            lib_only=True, copy_target=True,
        )
        self.assertIn("--copy-target", cmd_s1)
        self.assertEqual(cmd_s1[cmd_s1.index("--copy-target") + 1], "true")
        self.assertEqual(cmd_s1.count("--test-package"), 1)
        self.assertIn("elmdb-storage", cmd_s1)
        self.assertNotIn("elmdb-sim", cmd_s1)
        self.assertEqual(cmd_s1[-3:], ["--", "--lib", "--no-tests=pass"])

        cmd_s2 = mid.build_mutants_command(
            "2", Path("out/elmdb-storage"), ["--config", "s2.toml"], [],
            "elmdb-storage", [], lib_only=False, copy_target=True,
        )
        self.assertIn("elmdb-sim", cmd_s2)
        self.assertIn("elmdb", cmd_s2)
        self.assertNotIn("--lib", cmd_s2)

    def test_only_downstream_suites_need_a_longer_minimum(self):
        def make_cmd(owner, **options):
            return mid.build_mutants_command("1", Path("out"), [], [], owner, [], **options)

        flag = "--minimum-test-timeout"
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertNotIn(flag, make_cmd("elmdb"))
            self.assertNotIn(flag, make_cmd("elmdb-storage", lib_only=True))
            for owner in ("elmdb-storage", "elmdb-engine", "elmdb-query"):
                cmd = make_cmd(owner)
                self.assertEqual(cmd[cmd.index(flag) + 1], "180")
            os.environ["CARGO_MUTANTS_MINIMUM_TEST_TIMEOUT"] = "300"
            self.assertNotIn(flag, make_cmd("elmdb-storage"))

    def test_supports_two_stage(self):
        self.assertTrue(mid.supports_two_stage("elmdb-storage", ["lib"]))
        self.assertTrue(mid.supports_two_stage("elmdb-vec", ["lib", "test"]))
        self.assertTrue(mid.supports_two_stage("elmdb", ["bench", "lib", "test"]))
        self.assertFalse(mid.supports_two_stage("elmdb-cli", ["bin", "test"]))
        self.assertFalse(mid.supports_two_stage("elmdb-node", ["cdylib", "custom-build"]))
        self.assertFalse(mid.supports_two_stage("unknown-leaf", ["lib"]))

    def test_stratified_sample_preserves_every_crate_and_determinism(self):
        per_crate = {
            "elmdb-a": [f"a:{i}" for i in range(100)],
            "elmdb-b": [f"b:{i}" for i in range(20)],
            "elmdb-c": ["c:0"],
            "elmdb-empty": [],
        }
        # Exhaustive when max_mutants == 0 or total <= max_mutants
        self.assertEqual(mid.stratified_sample(per_crate, 0, seed="s1"), per_crate)
        self.assertEqual(mid.stratified_sample(per_crate, 200, seed="s1"), per_crate)

        # Capped sampling: exact total, every non-empty crate >= 1, deterministic per seed
        s1 = mid.stratified_sample(per_crate, 15, seed="deadbeef")
        s2 = mid.stratified_sample(per_crate, 15, seed="deadbeef")
        self.assertEqual(s1, s2)
        self.assertEqual(sum(len(v) for v in s1.values()), 15)
        self.assertGreaterEqual(len(s1["elmdb-a"]), 1)
        self.assertGreaterEqual(len(s1["elmdb-b"]), 1)
        self.assertEqual(s1["elmdb-c"], ["c:0"])
        self.assertEqual(s1["elmdb-empty"], [])

        # Fewer slots than touched crates still yields exact count deterministically
        tiny = mid.stratified_sample(per_crate, 2, seed="deadbeef")
        self.assertEqual(sum(len(v) for v in tiny.values()), 2)

    def test_assign_global_shard_balances_across_single_mutant_crates(self):
        per_crate = {"c0": ["m0"], "c1": ["m1"], "c2": ["m2"], "c3": ["m3"]}
        shards, _ = mid.balance(per_crate, 4)
        counts = [sum(len(v) for v in sh.values()) for sh in shards]
        self.assertEqual(counts, [1, 1, 1, 1])
        combined = sorted(m for sh in shards for v in sh.values() for m in v)
        self.assertEqual(combined, ["m0", "m1", "m2", "m3"])

        for bad in ("1", "-1/4", "4/4", "0/0", "x/y"):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    mid.parse_shard_spec(bad)

    def test_compute_plan_dynamic_sharding_and_sampling(self):
        empty, _, _ = mid.plan_mutants({"a": []}, max_mutants=150, per_shard=20, max_shards=8)
        self.assertEqual(empty["shard_count"], 0)
        self.assertEqual(empty["shards"], [])
        self.assertFalse(empty["sampled"])

        small, _, _ = mid.plan_mutants({"a": [f"a:{i}" for i in range(35)]}, max_mutants=150, per_shard=20, max_shards=8)
        self.assertEqual(small["total"], 35)
        self.assertEqual(small["effective"], 35)
        self.assertFalse(small["sampled"])
        self.assertEqual(small["shard_count"], 2)
        self.assertEqual(small["shards"], [0, 1])

        huge, _, _ = mid.plan_mutants(
            {"a": [f"a:{i}" for i in range(600)], "b": [f"b:{i}" for i in range(400)]},
            max_mutants=150, per_shard=20, max_shards=8, seed="abc",
        )
        self.assertEqual(huge["total"], 1000)
        self.assertEqual(huge["effective"], 150)
        self.assertTrue(huge["sampled"])
        self.assertEqual(huge["shard_count"], 8)
        self.assertEqual(huge["shards"], list(range(8)))
        self.assertEqual(sum(huge["crates"].values()), 150)

    def test_sample_ignores_test_line_movement_and_discovery_order(self):
        def candidates(offset):
            return [f"src/file.rs:{line + offset}:8: replace + with * in repeated" for line in range(1, 501)]

        def plan(names, seed="pr-299"):
            return mid.plan_mutants({"a": names}, 50, seed=seed)

        def sites(shards, shift):
            return [[mid.site_key(m)[1] - shift for m in sh["a"]] for sh in shards]

        original, shards, _ = plan(candidates(0))
        self.assertEqual(original, plan(list(reversed(candidates(0))))[0])
        self.assertEqual(sites(shards, 0), sites(plan(candidates(90))[1], 90))
        self.assertNotEqual(sites(shards, 0), sites(plan(candidates(0), "pr-300")[1], 0))
        self.assertNotEqual(original["digest"], plan(candidates(90))[0]["digest"])
        self.assertEqual(original, plan([m.replace("/", "\\") for m in candidates(0)])[0])

    def test_replays_are_additive_in_scope_and_resolve_line_moves(self):
        population = [f"src/a.rs:{i}:5: change in f{i}" for i in range(1, 301)]
        crates = {"a": population}
        sample = set(mid.stratified_sample(crates, 150)["a"])
        overlap = next(iter(sample))
        extra = next(m for m in population if m not in sample)
        moved = extra.replace(".rs:", ".rs:9")
        plan, shards, required = mid.plan_mutants(
            crates, 150, regressions=[overlap, moved], history=[moved, "win.rs:1:1: other"],
        )
        self.assertEqual(required, {overlap, extra})
        self.assertEqual(plan["effective"], 151)
        self.assertEqual(plan["required"], 2)
        self.assertEqual([m for shard in shards for m in shard["a"]], [m for m in population if m in sample | {extra}])
        self.assertEqual(mid.plan_mutants(crates, 0, history=[extra])[0]["effective"], len(population))
        self.assertEqual(mid.plan_mutants({}, history=[extra])[0]["shards"], [])

    def test_ambiguous_replay_keeps_every_matching_site(self):
        a, b, c = [f"x.rs:{pos}: + in f" for pos in ("10:3", "20:3", "30:8")]
        crates = {"a": [a, b, c]}
        self.assertEqual(mid.resolve_regressions(crates, [a]), {a, b, c})
        self.assertEqual(mid.resolve_regressions(crates, ["x.rs:13:3: + in f"]), {a, b, c})
        self.assertEqual(mid.resolve_regressions(crates, ["x.rs:13:1: + in f"]), {a, b, c})
        self.assertEqual(mid.resolve_regressions(crates, [a, "x.rs:13:1: + in f"]), {a, b, c})

    def test_context_tracks_the_whole_column_including_unpinned_operators(self):
        def case(line, column=4):
            return f"quant.rs:{line}:{column}: replace + with * in decode"

        with tempfile.TemporaryDirectory() as temp, contextlib.chdir(temp):
            source = Path("quant.rs")
            body = "SQ8\nif + 12\nSQ4\nif + 12\nF16\nif + 4\nF32\nif + 4\nother\n  if + 4\n"
            source.write_text(body)
            pin = case(6)
            tied = [case(i) for i in (2, 4, 6, 8)]
            contexts = {pin: mid.column_context(tied, {})}
            cases = [*tied, case(10, 6)]

            def replay(items):
                return mid.plan_mutants({"vec": items}, 1, regressions=[pin], contexts=contexts)[2]

            self.assertEqual(replay(cases), set(tied))
            source.write_text("\n" + body)
            self.assertEqual(replay([case(11, 6), *[case(i) for i in (3, 5, 7, 9)]]),
                             {case(i) for i in (3, 5, 7, 9)})

            # The old column still has three matches, but none of them is F16.
            source.write_text(body.replace("F16\nif + 4", "F16\nif (+ 4)"))
            moved = case(6, 5)
            changed = [moved if n == pin else n for n in cases]
            self.assertEqual(replay(changed), set(changed))
            # Even a replacement on the old line and column cannot hide the move.
            self.assertEqual(replay([*changed, pin]), set(changed) | {pin})
            crates = {"vec": changed}
            with self.assertRaisesRegex(SystemExit, "Review"):
                mid.resolve_regressions(crates, [pin], strict=True)
            self.assertEqual(mid.plan_mutants(crates, 1, history=[pin])[2], set(changed))

    def test_moved_replays_survive_other_operators_taking_their_old_lines(self):
        def case(line):
            return f"crates/elmdb-invalidation/src/index.rs:{line}:21: replace && with || in entry_matches_local_commit"

        # Adding four lines puts two other operators exactly at the recorded locations.
        pins = [case(1647), case(1658)]
        shifted = [case(line + 4) for line in (1643, 1647, 1654, 1658)]
        for source in ("regressions", "history"):
            with self.subTest(source=source):
                plan, shards, required = mid.plan_mutants(
                    {"elmdb-invalidation": shifted}, max_mutants=1, **{source: pins},
                )
                self.assertEqual(required, set(shifted))
                self.assertEqual(plan["effective"], len(shifted))
                self.assertEqual([m for shard in shards for m in shard["elmdb-invalidation"]], shifted)

    def test_same_column_replays_do_not_collapse_after_reindentation(self):
        def case(line, column):
            return f"src/index.rs:{line}:{column}: delete ! in notify"

        first, second = case(1375, 12), case(1446, 12)
        moved, other = case(1446, 16), case(1375, 44)
        crates = {"a": [first, other, moved]}
        for options in ({"regressions": [first, second]}, {"history": [first, second]},
                        {"regressions": [first], "history": [second]}):
            with self.subTest(options=options):
                plan, _, required = mid.plan_mutants(crates, 1, **options)
                self.assertEqual(required, {first, moved, other})
                self.assertEqual(plan["effective"], 3)
        self.assertEqual(mid.resolve_regressions(crates, [first, first]), {first, other, moved})

    def test_only_actual_recent_misses_get_the_second_stage_allowance(self):
        cases = [f"q.rs:{i}:17: replace + with - in dot" for i in range(1, 29)]
        crates = {"elmdb-vec": cases}
        setup, unit = mid.COSTS["elmdb-vec"]
        for records in ([cases[7]], [cases[7], cases[7]], ["q.rs:88:17: replace + with - in dot"]):
            with self.subTest(records=records):
                plan, _, required = mid.plan_mutants(crates, 1, history=records, shard_count=1)
                self.assertEqual(required, set(cases))
                self.assertEqual(plan["seconds"], [setup + 27 * unit + 205])
        for count in (0, 2):
            plan, _, required = mid.plan_mutants(crates, 1, history=cases, recent=cases[:count], shard_count=1)
            self.assertEqual(required, set(cases))
            self.assertEqual(plan["seconds"], [setup + (28 - count) * unit + count * 205])

    def test_balancing_minimizes_the_largest_contiguous_cost(self):
        from itertools import combinations
        crates = {"elmdb-hardwood": ["a", "b", "c"], "elmdb-wire": ["d", "e", "f", "g"], "other": ["h"]}
        work = [(crate, m) for crate, mutants in crates.items() for m in mutants]

        def seconds(rows):
            setup = sum(mid.COSTS.get(crate, (30, 30))[0] for crate in {c for c, m in rows})
            return setup + sum(205 if m == "b" else mid.COSTS.get(c, (30, 30))[1] for c, m in rows)

        for count in range(1, len(work) + 1):
            shards, loads = mid.balance(crates, count, {"b"})
            actual = [[(c, m) for c, items in sh.items() for m in items] for sh in shards]
            self.assertEqual([row for rows in actual for row in rows], work)
            self.assertEqual([seconds(rows) for rows in actual], loads)
            self.assertTrue(all(loads))
            costs = []
            for cuts in combinations(range(1, len(work)), count - 1):
                costs.append(max(seconds(work[a:b]) for a, b in zip((0, *cuts), (*cuts, len(work)))))
            self.assertEqual(max(loads), min(costs))

    def test_live_regressions_size_shards_by_seconds_and_preserve_coverage(self):
        names = [f"f.rs:{i}:3: change {i}" for i in range(1, 31)]
        crates = {"elmdb-query": names}
        plan, shards, _ = mid.plan_mutants(crates, 150, history=names)
        self.assertGreater(plan["shard_count"], 2)
        self.assertEqual(plan["digest"], mid.plan_mutants(crates, 150, history=names, shard_count=len(shards))[0]["digest"])
        self.assertEqual([m for sh in shards for m in sh["elmdb-query"]], names)

    def test_time_budget_is_independent_of_parallelism_and_includes_split_setup(self):
        cases = [f"f.rs:{i}:3: op{i}" for i in range(1, 49)]
        crates = {"elmdb-query": cases}
        plan, shards, required = mid.plan_mutants(crates, 150, history=cases)
        self.assertEqual(len(shards), 12)
        self.assertEqual(required, set(cases))
        self.assertLessEqual(max(plan["seconds"]), mid.PR_WORK_SECONDS)
        self.assertEqual(plan, mid.plan_mutants(crates, 150, history=cases, shard_count=12)[0])
        limited = mid.plan_mutants(crates, 150, history=cases, max_shards=8)[0]
        self.assertGreater(max(limited["seconds"]), mid.PR_WORK_SECONDS)

    def test_checked_in_regressions_are_unique_cargo_mutants_names(self):
        cases = Path(__file__).with_name("mutant-regressions.txt").read_text(encoding="utf-8").splitlines()
        cases = [line for line in cases if line and not line.startswith("#")]
        self.assertGreater(len(cases), 0)
        pins, contexts = mid.load_pins()
        self.assertEqual(pins, cases)
        self.assertTrue(contexts)
        for tag in contexts.values():
            self.assertRegex(tag, r"^[0-9a-f]{20}$")
        self.assertEqual(len(set(cases)), len(cases))
        for case in cases:
            self.assertRegex(case, r"^crates/[^:]+\.rs:\d+:\d+: .+")

    def worker_result(self, name, outcomes, *, prior=(), cap=None, explicit=None, workspace=None, extra=(), full=None, tree='tree1',
                      siblings=()):
        directory = contextlib.nullcontext(workspace) if workspace else tempfile.TemporaryDirectory()
        with directory as temp, contextlib.chdir(temp):
            path, line, _, _ = mid.site_key(name)
            src = Path(path)
            src.parent.mkdir(parents=True, exist_ok=True)
            src.write_text("\n" * (line - 1) + "fn f() -> bool { !false }\n")
            owner = src.parts[1]
            package = Path("crates", owner).resolve()
            metadata = {"packages": [{
                "name": owner, "manifest_path": str(package / "Cargo.toml"),
                "features": {}, "targets": [{"kind": ["lib"]}, {"kind": ["test"]}]}]}
            Path("prior.json").write_text(json.dumps(prior))
            Path("base.toml").write_text("")
            args = ["HEAD", *extra]
            if cap is not None:
                args += ["--max-mutants", str(cap)]
            responses = [json.dumps(metadata)]
            if explicit is not None:
                Path("list.txt").write_text(explicit + "\n")
                args += ["--mutants-file", "list.txt"]
            else:
                responses += [b"change"]
                if "--plan" not in args:
                    responses += [b"", tree]
                responses += [path]
            responses += ["base.toml"]
            results = iter(outcomes)

            def run(argv, **kwargs):
                outcome = next(results)
                folder = Path(argv[argv.index("-o") + 1]) / "mutants.out"
                folder.mkdir(parents=True)
                if isinstance(outcome, dict):
                    for kind, cases in outcome.items():
                        (folder / (kind + ".txt")).write_text("\n".join(cases) + "\n")
                    return subprocess.CompletedProcess(argv, 2 if "missed" in outcome else 0)
                if outcome == "damaged_then_interrupted":
                    (folder / "log.txt").write_text("No such file or directory")
                    record = {"summary": "Unviable", "log_path": "log.txt",
                              "scenario": {"Mutant": {"name": name}}}
                    (folder / "outcomes.json").write_text(json.dumps({"outcomes": [record]}))
                    return subprocess.CompletedProcess(argv, 1)
                kind = "missed" if outcome == "interrupted" else outcome
                (folder / (kind + ".txt")).write_text(name + "\n")
                return subprocess.CompletedProcess(argv, {"missed": 2, "timeout": 3, "interrupted": 1}.get(outcome, 0))

            with (
                mock.patch.dict(os.environ, {"CI": "1", "MUTANT_HISTORY_FILE": "prior.json"}, clear=True),
                mock.patch.object(mid, "_list_crate_mutants",
                                  side_effect=lambda config, diff, *a, **kw: full if diff is None and full else [name, *siblings]),
                mock.patch.object(subprocess, "check_output", side_effect=responses),
                mock.patch.object(subprocess, "run", side_effect=run),
                contextlib.redirect_stdout(io.StringIO()),
            ):
                if "--plan" in args:
                    return mid.main(args)
                with self.assertRaises(SystemExit) as stopped:
                    mid.main(args)
            folder = Path("target/mutants-in-diff")
            saved = (folder / "explicit" if explicit is not None else folder) / "failures.json"
            return stopped.exception.code, json.loads(saved.read_text()) if saved.exists() else None

    def test_new_attempt_invalidates_cached_catch_before_resume(self):
        name = next(pin for pin in mid.load_pins()[0] if "BackupRunLock::run_key" in pin)
        with tempfile.TemporaryDirectory() as workspace:
            def run(outcomes, *args):
                return self.worker_result(name, outcomes, workspace=workspace, extra=args)

            self.assertEqual(run(["caught"]), (0, []))
            self.assertEqual(run([], "--resume"), (0, []))
            self.assertEqual(run(["missed", "missed"]), (1, [name]))
            self.assertEqual(run(["timeout"], "--resume"), (1, []))
            self.assertEqual(run(["caught"], "--resume"), (0, []))
            self.assertEqual(run([], "--resume"), (0, []))

    def test_source_proof_requires_a_unique_location_and_original_operation(self):
        with tempfile.TemporaryDirectory() as temp, contextlib.chdir(temp):
            source = Path("quant.rs")
            body = "F16\nif pos + 4\ntruncated F16\n"
            source.write_text(body)
            pin = "quant.rs:2:8: replace + with * in decode"
            proof = mid.site_proof(pin)
            self.assertEqual(mid.map_proven_site(pin, proof), pin)
            source.write_text("other\n" + body)
            self.assertEqual(mid.map_proven_site(pin, proof), pin.replace(":2:", ":3:"))
            self.assertIsNone(mid.map_proven_site(pin.replace("decode", "other"), proof))
            source.write_text(body * 2)
            self.assertIsNone(mid.map_proven_site(pin, proof))
            source.write_text(body.replace("+ 4", "+ 8"))
            self.assertIsNone(mid.map_proven_site(pin, proof))

    def test_windows_plan_checks_site_evidence(self):
        case = "crates/a/src/lib.rs:1:1: delete ! in f"
        prior = case.replace(":1:1:", ":4:1:")
        def windows_only(root, path, platform):
            return {1, 4} if platform == "linux" else set()

        with mock.patch.object(mid, "compiled_out", side_effect=windows_only):
            with self.assertRaisesRegex(SystemExit, "Cannot identify prior failure"):
                self.worker_result(case, [], prior=[prior], extra=["--plan", "--windows-only"])
            self.worker_result(case, [], prior=[case], extra=["--plan", "--windows-only"])

    def test_replacement_must_be_required_in_its_own_lane(self):
        old = "old.rs:1:1: delete ! in f"
        with tempfile.TemporaryDirectory() as temp, contextlib.chdir(temp):
            source = Path("new.rs")
            source.write_text("#[cfg(windows)]\nfn g() -> bool { !false }\nfn h() -> bool { !false }\n")
            for line, function, windows in ((2, "g", True), (3, "h", False)):
                new = f"new.rs:{line}:18: delete ! in {function}"
                with mock.patch.object(Path, "read_text", return_value=f"# replaces: {old}\n{new}\n"):
                    replacements = {}
                    self.assertEqual(mid.load_pins(replacements)[0], [new])
                self.assertEqual(replacements, {old: new})
                def check(required, lane):
                    mid.check_replacements(replacements, {old}, required, Path.cwd(), ["new.rs"], lane)
                check([], not windows)
                check([new], windows)
                with self.assertRaisesRegex(SystemExit, "current required site"):
                    check([], windows)

    def test_extracted_site_cannot_be_verified_by_sibling_additions(self):
        with tempfile.TemporaryDirectory() as temp, contextlib.chdir(temp):
            source = Path("quant.rs")
            source.write_text("F16\nif pos + 4\nshort f16\nF32\nif pos + 4\nshort f32\n")
            pin = "quant.rs:2:8: replace + with * in decode"
            sibling = pin.replace(":2:", ":5:")
            sites = {pin: mid.site_proof(pin)}
            context = {pin: mid.column_context([pin, sibling], {})}
            full = [pin, sibling]
            # The complete file still proves the pin outside the diff hunk.
            mid.check_replay_sources([pin], context, [pin], sites, {sibling}, [str(source)], lambda _: full)
            source.write_text("F16\nif end(pos)\nshort f16\nF32\nif pos + 4\nshort f32\nfn end(pos) { pos + 4 }\n")
            current = [sibling, "quant.rs:7:19: replace + with * in end"]
            with self.assertRaisesRegex(SystemExit, "Review"):
                mid.resolve_regressions({"vec": current}, [pin], strict=True)
            for pins, history in (([pin], []), ([], [pin])):
                with self.assertRaisesRegex(SystemExit, "Review"):
                    mid.check_replay_sources(pins, context, history, sites, {sibling}, [str(source)], lambda _: current)

    def test_explicit_verification_is_fresh_exact_and_isolated_from_local_resume(self):
        case = 'crates/a/src/lib.rs:1:1: delete ! in f'
        with tempfile.TemporaryDirectory() as workspace:
            def run(outcomes, **kw):
                return self.worker_result(case, outcomes, workspace=workspace, prior=[case], **kw)

            self.assertEqual(run(["missed", "missed"]), (1, [case]))
            sibling = case.replace(":1:1:", ":3:1:")
            self.assertEqual(run(["caught"], explicit=case, extra=["--exact-sites"], full=[case, sibling]), (0, []))
            out = Path(workspace) / "target/mutants-in-diff"
            self.assertEqual(json.loads((out / "explicit/summary.json").read_text())["verified"], [case])
            self.assertEqual(json.loads((out / "failures.json").read_text()), [case])
            self.assertEqual(run(["missed", "missed"], extra=["--resume"]), (1, [case]))
            self.assertEqual(run(["caught"]), (0, []))
            self.assertEqual(run(["timeout"], extra=["--resume"], tree="rebased"), (1, []))
            self.assertEqual(run(["caught"]), (0, []))
            self.assertEqual(run(["timeout"], extra=["--resume", "--single-stage"]), (1, []))

    def test_interrupted_runner_saves_completed_misses_before_diagnostics(self):
        case = "crates/a/src/lib.rs:1:1: delete ! in f"
        original = Path.write_text
        for mode in ("interrupt", "truncated"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as workspace:
                def write(path, text, *args, **kwargs):
                    result = original(path, text, *args, **kwargs)
                    if path.parts[-3:] == ("a", "mutants.out", "missed.txt"):
                        if mode == "interrupt":
                            raise KeyboardInterrupt
                        original(path.with_name("outcomes.json"), '{"outcomes":[')
                    return result

                with mock.patch.object(Path, "write_text", write):
                    with self.assertRaises(KeyboardInterrupt if mode == "interrupt" else json.JSONDecodeError):
                        self.worker_result(case, ["missed", "interrupted"], workspace=workspace)
                out = Path(workspace) / "target/mutants-in-diff"
                self.assertEqual(json.loads((out / "failures.json").read_text()), [case])
                self.assertRegex(json.loads((out / "sites.json").read_text())[case], "^[0-9a-f]{20}$")

    def test_recovery_uses_only_active_final_stage_and_assigned_names(self):
        case = "crates/a/src/lib.rs:1:1: delete ! in f"
        extra = case.replace("in f", "in g")
        with tempfile.TemporaryDirectory() as workspace, contextlib.chdir(workspace):
            out = Path("target/mutants-in-diff")
            for rel in ["a/mutants.out", "a/stage1/mutants.out", "b/mutants.out"]:
                path = out / rel
                path.mkdir(parents=True)
                (path / "missed.txt").write_text(case + "\n" + extra + "\n")
            mid.save_failures(out, [])
            pending = {"attempt": ["other", "99"], "crate": "a", "cases": [case]}
            mid.atomic_json(out / "pending.json", pending)
            mid.main(["--recover"])
            self.assertEqual(json.loads((out / "failures.json").read_text()), [])
            pending["attempt"] = mid.attempt_id()
            mid.atomic_json(out / "pending.json", pending)
            mid.main(["--recover"])
            mid.main(["--recover"])
            self.assertEqual(json.loads((out / "failures.json").read_text()), [case])
            self.assertFalse((out / "pending.json").exists())

    def test_planner_warns_about_unmatched_pins_only_in_touched_files(self):
        name = next(pin for pin in mid.load_pins()[0] if "BackupRunLock::run_key" in pin)
        with contextlib.redirect_stderr(io.StringIO()) as errors:
            self.worker_result(name.replace("::run_key", "::staging_key"), [], extra=["--plan"])
        self.assertIn(name, errors.getvalue())
        self.assertNotIn("quant.rs", errors.getvalue())

    def test_unchanged_pin_outside_the_diff_hunk_is_not_a_rename(self):
        file = "crates/elmdb/src/fs_publish.rs"
        full = [pin for pin in mid.load_pins()[0] if pin.startswith(file + ":")]
        self.assertTrue(full)
        with contextlib.redirect_stderr(io.StringIO()) as errors:
            self.worker_result(f"{file}:1:1: delete ! in unrelated", [], extra=["--plan"], full=full)
        self.assertEqual(errors.getvalue(), "")

    def test_worker_replays_need_an_actual_catch_and_only_final_misses_persist(self):
        name = "crates/a/src/lib.rs:1:1: delete ! in f"
        cases = [
            (["caught"], 0, []),
            (["missed", "caught"], 0, []),
            (["missed", "missed"], 1, [name]),
            (["timeout"], 1, []),
            (["missed", "timeout"], 1, []),
            (["unviable"], 1, []),
            (["absent"], 1, []),
            (["missed", "interrupted"], "cargo-mutants Stage 2 failed", [name]),
            (["damaged_then_interrupted"], "cargo-mutants Stage 1 failed", [name]),
            (["interrupted"], "cargo-mutants Stage 1 failed", []),
        ]
        for outcomes, status, saved in cases:
            with self.subTest(outcomes=outcomes):
                code, actual = self.worker_result(name, outcomes, prior=[name], cap=150)
                if isinstance(status, int):
                    self.assertEqual(code, status)
                else:
                    self.assertIn(status, str(code))
                self.assertEqual(actual, saved)

    def test_uncapped_workers_also_require_pinned_catches(self):
        pin = next(s for s in Path(__file__).with_name("mutant-regressions.txt").read_text().splitlines()
                   if s and not s.startswith("#"))
        for cap in (None, 0, 150):
            with self.subTest(cap=cap):
                self.assertEqual(self.worker_result(pin, ["timeout"], cap=cap), (1, []))
                self.assertEqual(self.worker_result(pin, ["caught"], cap=cap), (0, []))
        self.assertEqual(self.worker_result("crates/a/src/lib.rs:1:1: delete ! in f", ["timeout"]), (0, []))

    def test_every_assignment_needs_a_result_even_without_a_replay(self):
        case = "crates/a/src/lib.rs:1:1: delete ! in f"
        for cap in (0, 150):
            for extra, first in (([], []), ([], ["missed"]), (["--single-stage"], [])):
                with self.subTest(cap=cap, extra=extra, first=first):
                    for result in ("caught", "timeout", "unviable"):
                        self.assertEqual(self.worker_result(case, [*first, result], cap=cap, extra=extra), (0, []))
                    with tempfile.TemporaryDirectory() as workspace:
                        result = self.worker_result(case, [*first, "absent"], cap=cap, extra=extra, workspace=workspace)
                        self.assertEqual(result, (1, []))
                        summary = Path(workspace) / "target/mutants-in-diff/summary.json"
                        self.assertEqual(json.loads(summary.read_text())["unconfirmed"], [case])

    def test_downstream_unviable_on_a_shared_line_cannot_cover_a_missing_first_stage_result(self):
        survivor = "crates/a/src/lib.rs:1:1: delete ! in f"
        sibling = "crates/a/src/lib.rs:1:9: delete field value from Row"
        for first, status in [({"missed": [survivor]}, 1), ({"missed": [survivor, sibling]}, 0)]:
            with self.subTest(first=first), tempfile.TemporaryDirectory() as workspace:
                second = {"caught": [survivor], "unviable": [sibling]}
                result = self.worker_result(survivor, [first, second], siblings=[sibling], workspace=workspace)
                self.assertEqual(result, (status, []))
                summary = Path(workspace) / "target/mutants-in-diff/summary.json"
                self.assertEqual(json.loads(summary.read_text())["unconfirmed"], [sibling] if status else [])

    def test_explicit_survivors_require_positive_identification_and_catches(self):
        old = "crates/a/src/lib.rs:1:1: delete ! in f"
        current = old.replace(":1:1:", ":2:4:")
        # Callers map source proofs first. A stale location cannot silently select a sibling.
        self.assertNotEqual(self.worker_result(current, [], explicit=old)[0], 0)
        for outcome in ("timeout", "unviable", "absent"):
            self.assertEqual(self.worker_result(current, [outcome], explicit=current), (1, []))
        self.assertEqual(self.worker_result(current, ["missed", "missed"], explicit=current), (1, [current]))
        self.assertEqual(self.worker_result(current, ["caught"], explicit=current), (0, []))
        for targets in ("", old + "oo", old + "\n" + current):
            with self.subTest(targets=targets):
                code, _ = self.worker_result(current, ["caught"], explicit=targets)
                self.assertNotEqual(code, 0)

    def test_exact_shard_preserves_unrelated_catches_when_a_function_was_renamed(self):
        current = "crates/a/src/lib.rs:1:1: delete ! in f"
        stale = "crates/a/src/lib.rs:9:1: delete ! in g"
        listing = [current, stale.replace("in g", "in renamed")]
        with tempfile.TemporaryDirectory() as workspace:
            for targets, outcomes, caught in [(stale, [], []), (stale + "\n" + current, ["caught"], [current])]:
                with self.subTest(targets=targets):
                    result = self.worker_result(current, outcomes, explicit=targets, full=listing,
                                                workspace=workspace, extra=["--exact-sites"])
                    self.assertEqual(result, (1, []))
                    summary = json.loads((Path(workspace) / "target/mutants-in-diff/explicit/summary.json").read_text())
                    self.assertEqual(summary["verified"], caught)
                    self.assertEqual(summary["unconfirmed"], [stale])

    def test_write_examine_config_valid_toml(self):
        import tomllib
        with tempfile.TemporaryDirectory() as d:
            dest = mid.write_examine_config(
                'test_tool = "nextest"\nexclude_re = ["foo"]\n',
                ["crates/elmdb-vec/src/hnsw.rs:42:9: replace fn(a) -> Result<Vec<u8>> with Ok(vec![])"],
                Path(d) / "run.toml",
            )
            parsed = tomllib.loads(dest.read_text(encoding="utf-8"))
            self.assertEqual(parsed["test_tool"], "nextest")
            self.assertEqual(parsed["exclude_re"], ["foo"])
            self.assertEqual(len(parsed["examine_re"]), 1)
            self.assertTrue(parsed["examine_re"][0].startswith("^"))
            self.assertTrue(parsed["examine_re"][0].endswith("$"))

            # Inserts top-level `examine_re` before any `[table]` section and rejects duplicates.
            with_section = mid.write_examine_config(
                'test_tool = "nextest"\n\n[profile]\nname = "x"\n',
                ["crates/a/src/lib.rs:1:1: replace f with ()"],
                Path(d) / "sec.toml",
            )
            parsed_sec = tomllib.loads(with_section.read_text(encoding="utf-8"))
            self.assertEqual(len(parsed_sec["examine_re"]), 1)
            self.assertEqual(parsed_sec["profile"]["name"], "x")
            with self.assertRaises(ValueError):
                mid.write_examine_config('examine_re = ["a"]\n', ["m"], Path(d) / "dup.toml")

    def test_filter_listed_mutants_and_expected_block_struct_field_leaks(self):
        # Exact reproduction of cargo-mutants 27.1.0 StructField leak on db.rs and main.rs:61.
        raw = [
            "crates/elmdb/src/db.rs:322:13: delete field read_only from struct LmdbConfig expression in Database::open",
            "crates/elmdb/src/db.rs:2776:5: replace win_only with ()",
            "crates/elmdb/src/db.rs:2800:5: replace skipped_fn with ()",
        ]
        # --windows-only include_lines drops cross-platform StructField on line 322
        win = mid.filter_listed_mutants(raw, include_lines={"crates/elmdb/src/db.rs": {2776}})
        self.assertEqual(win, ["crates/elmdb/src/db.rs:2776:5: replace win_only with ()"])

        # Linux exclude_lines drops Windows line 2776, and exclude_patterns drops skipped_fn
        lin = mid.filter_listed_mutants(
            raw,
            exclude_lines={"crates/elmdb/src/db.rs": {2776}},
            exclude_patterns=[r"skipped_fn"],
        )
        self.assertEqual(
            lin,
            ["crates/elmdb/src/db.rs:322:13: delete field read_only from struct LmdbConfig expression in Database::open"],
        )

        # --re include_patterns drops non-matching StructField
        re_only = mid.filter_listed_mutants(raw, include_patterns=[r"win_only"])
        self.assertEqual(re_only, ["crates/elmdb/src/db.rs:2776:5: replace win_only with ()"])

        # Shared-line StructField leak filtered strictly against assigned set
        assigned = {"crates/elmdb-cli/src/main.rs:61:5: replace read_only with false"}
        leaked_out = [
            "crates/elmdb-cli/src/main.rs:61:5: replace read_only with false",
            "crates/elmdb-cli/src/main.rs:61:44: delete field read_only from struct OpenOptions expression in main",
        ]
        self.assertEqual(mid.filter_to_expected(leaked_out, assigned), list(assigned))

    def test_write_scoped_diff_targets_only_assigned_lines(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root / "crates/a/src").mkdir(parents=True)
            (root / "crates/a/src/lib.rs").write_text("fn a() {}\nfn b() {}\nfn c() {}\n", encoding="utf-8")
            diff_path = mid.write_scoped_diff(
                root,
                ["crates/a/src/lib.rs:2:5: replace b with ()"],
                root / "out/stage1.diff",
            )
            diff_text = diff_path.read_text(encoding="utf-8")
            self.assertIn("@@ -2,0 +2,1 @@\n+fn b() {}\n", diff_text)
            self.assertNotIn("fn a()", diff_text)
            self.assertNotIn("fn c()", diff_text)

    def test_parse_args_new_flags(self):
        parsed = mid.parse_args([
            "origin/main", "2", "--plan", "--max-mutants", "150", "--seed", "abc",
            "--per-shard", "20", "--max-shards", "8", "--copy-target", "--single-stage", "--shard", "1/4",
        ])
        self.assertTrue(parsed.plan)
        self.assertEqual(parsed.max_mutants, 150)
        self.assertEqual(parsed.seed, "abc")
        self.assertEqual(parsed.per_shard, 20)
        self.assertEqual(parsed.max_shards, 8)
        self.assertTrue(parsed.copy_target)
        self.assertTrue(parsed.single_stage)
        self.assertEqual(parsed.shard, "1/4")

        mf = mid.parse_args(["HEAD", "2", "--mutants-file", "list.txt"])
        self.assertEqual(mf.mutants_file, "list.txt")
        with self.assertRaises(SystemExit):
            mid.parse_args(["HEAD", "--mutants-file", "list.txt", "--windows-only"])
        with self.assertRaises(SystemExit):
            mid.parse_args(["HEAD", "--mutants-file", "list.txt", "--file", "crates/a/**"])


if __name__ == "__main__":
    unittest.main()
