"""Exercise main mutation reporting and verification without calling GitHub or Cargo."""

from contextlib import chdir, redirect_stdout
from io import StringIO
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import call, patch

import mutant_issues as issues


WORKFLOW = Path(__file__).resolve().parents[1] / ".github/workflows/mutants-main.yml"
ROOT = "repos/spankyed/elmdb"
LIST = ["gh", "api", f"{ROOT}/issues?state=open&labels=mutants&per_page=100", "--paginate", "--slurp"]
HEAD = "a" * 40
FIRST = "crates/a/src/lib.rs:2:1: delete ! in f"
SECOND = "crates/b/src/lib.rs:2:1: delete ! in g"
WINDOWS = f"<!-- mutants-windows-list\n{SECOND}\n-->"


def linux_report(*cases):
    lines = [f"{issues.mutants.site_proof(case)} {case}" for case in cases]
    visible = [f"- `{case}`" for case in cases]
    return "\n".join([*visible, "", "<!-- mutants-linux-list", *lines, "-->"])


def issue(number, body, **fields):
    return {"number": number, "title": "Main sweep", "body": body, "state": "open",
            "labels": [{"name": "mutants"}], **fields}


class IssueTests(unittest.TestCase):
    def setUp(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.enterContext(chdir(directory))
        self.enterContext(redirect_stdout(StringIO()))
        self.enterContext(patch.dict(
            os.environ, clear=True, GITHUB_REF="refs/heads/main", GITHUB_SHA=HEAD,
            GH_REPO="spankyed/elmdb", RUN="first-run", GITHUB_RUN_ATTEMPT="1", RUNNER_TEMP=str(directory),
            GITHUB_OUTPUT="output", BASE="base", SHARD_COUNT="1", HAS_WINDOWS="false",
            PLAN_RESULT="success", LINUX_RESULT="failure", WIN_RESULT="skipped",
        ))
        self.query = self.enterContext(patch("subprocess.check_output", return_value=b"[[]]"))
        self.run = self.enterContext(patch("subprocess.run", return_value=subprocess.CompletedProcess([], 0)))

        for crate, function in [("a", "f"), ("b", "g")]:
            src = Path(f"crates/{crate}/src/lib.rs")
            src.parent.mkdir(parents=True)
            src.write_text(f"fn {function}(x: bool) -> bool {{\n!x\n}}\n")

    def receipt(self, index, caught, pending=(), attempt="1"):
        folder = Path(f"verified/mutant-proof-{attempt}-{index}")
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "summary.json").write_text(json.dumps(dict(verified=caught, unconfirmed=pending)))

    def summary(self, shard="linux-0", *, missed=(), unconfirmed=(), damaged=()):
        path = Path(f"reports/mutants-main-{shard}-attempt-{os.environ['GITHUB_RUN_ATTEMPT']}/summary.json")
        path.parent.mkdir(exist_ok=True, parents=True)
        path.write_text(json.dumps(dict(missed=missed, unconfirmed=unconfirmed, damaged=damaged)))

    def created_issue(self, number):
        args = self.run.call_args.args[0]
        self.assertEqual(args[1:3], ["issue", "create"])
        return issue(number, self.run.call_args.kwargs["input"], title=args[args.index("--title") + 1])

    def test_only_unfiltered_main_runs_manage_issues(self):
        workflow = WORKFLOW.read_text()
        for job in ("report", "verify-open-issues", "close-issues"):
            condition = workflow.split(f"\n  {job}:\n")[1].split("runs-on:")[0]
            self.assertIn("github.ref == 'refs/heads/main' && !inputs.base && !inputs.files", condition)
        self.assertEqual(workflow.count("mutants-in-diff.py --recover"), 2)
        self.assertEqual(workflow.count("target/mutants-in-diff/failures.json"), 2)
        self.assertIn("pattern: mutants-main-*-attempt-*", workflow)
        self.assertIn("--exact-sites", workflow)
        self.assertIn("max-parallel: 8", workflow)
        self.assertIn("target/mutants-in-diff/explicit/summary.json", workflow)
        os.environ["GITHUB_REF"] = "refs/heads/feature"
        for action in ("report", "find", "verify"):
            with self.assertRaisesRegex(SystemExit, "Only main"):
                issues.main([action])
        self.query.assert_not_called()
        self.run.assert_not_called()

    def test_both_lookups_page_past_ineligible_issues_and_skip_pull_requests(self):
        self.summary(missed=[FIRST])
        issues.main(["report"])
        existing = self.created_issue(201)
        existing["body"] = existing["body"].replace("\n", "\r\n")
        self.run.reset_mock()
        self.query.reset_mock()
        pages = [[issue(i, WINDOWS) for i in range(1, 101)], [issue(200, linux_report(FIRST), pull_request={}), existing]]
        self.query.return_value = json.dumps(pages)
        os.environ["RUN"] = "rerun"
        issues.main(["report"])
        self.run.assert_not_called()
        issues.main(["find"])
        self.assertEqual(self.query.call_args_list, [call(LIST), call(LIST)])
        self.assertIn("count=1\n", Path("output").read_text())
        self.assertEqual(json.loads(Path("verifiable.json").read_text())["issues"][0]["number"], 201)

    def test_new_failures_and_scopes_cannot_replace_open_cases(self):
        self.summary(missed=[FIRST])
        issues.main(["report"])
        previous = self.created_issue(1)
        self.query.return_value = json.dumps([[previous]])
        self.assertIn(linux_report(FIRST), previous["body"])
        for sha, base, case in [(HEAD, "base", SECOND), (HEAD, "weekly-base", FIRST),
                                (HEAD[:8] + "b" * 32, "base", FIRST)]:
            with self.subTest(sha=sha, base=base, case=case):
                os.environ.update(GITHUB_SHA=sha, BASE=base)
                self.summary(unconfirmed=[case])
                self.run.reset_mock()
                issues.main(["report"])
                self.assertEqual([c.args[0][1:3] for c in self.run.call_args_list],
                                 [["label", "create"], ["issue", "create"]])
                self.assertIn(case, self.run.call_args.kwargs["input"])

    def test_partial_windows_and_damaged_sweeps_never_request_linux_only_closure(self):
        self.summary(missed=[FIRST])
        os.environ.update(SHARD_COUNT="2")
        self.assertNotIn(linux_report(FIRST), issues.report_body())
        self.summary("linux-2", missed=[SECOND])  # right count, wrong shard
        self.assertNotIn("<!--", issues.report_body())
        os.environ.update(SHARD_COUNT="3", HAS_WINDOWS="true")
        self.summary("linux-1")
        self.assertNotIn("<!--", issues.report_body())
        self.summary("windows", unconfirmed=[SECOND])
        body = issues.report_body()
        self.assertIn(WINDOWS, body)
        self.summary("linux-1", damaged=[SECOND])
        self.assertNotIn("<!--", issues.report_body())
        duplicate = linux_report(FIRST) + "\n" + linux_report(FIRST)
        self.query.return_value = json.dumps([[issue(1, body), issue(2, WINDOWS), issue(3, duplicate)]])
        issues.main(["find"])
        self.assertIn("count=0\n", Path("output").read_text())

    def test_partial_reports_keep_recovered_failures_and_link_each_attempt(self):
        os.environ.update(SHARD_COUNT="2")
        for attempt, case in [("1", FIRST), ("2", FIRST), ("3", SECOND)]:
            os.environ.update(RUN=f"run/attempts/{attempt}", GITHUB_RUN_ATTEMPT=attempt)
            self.summary("linux-1")
            folder = Path(f"reports/mutants-main-linux-0-attempt-{attempt}")
            folder.mkdir(exist_ok=True)
            (folder / "failures.json").write_text(json.dumps([case]))
            if attempt == "3":
                (folder / "summary.json").write_text('{"missed":')
            self.run.reset_mock()
            issues.main(["report"])
            previous = self.created_issue(1)
            self.query.return_value = json.dumps([[previous]])
            body = previous["body"]
            self.assertIn(case, body)
            self.assertIn(f"/attempts/{attempt}", body)
            self.assertIn("Missing summaries for mutants-main-linux-0", body)
            self.assertNotIn("<!--", body)

    def test_report_only_retry_links_previous_evidence_without_counting_it_as_current(self):
        self.summary(missed=[FIRST])
        folder = Path("reports/mutants-main-linux-0-attempt-2")
        folder.mkdir()
        (folder / "failures.json").write_text(json.dumps([SECOND]))
        os.environ.update(RUN="run/attempts/3", GITHUB_RUN_ATTEMPT="3")
        body = issues.report_body()
        self.assertIn("Missing summaries for mutants-main-linux-0", body)
        self.assertIn("run/attempts/3", body)
        for attempt, case in [(1, FIRST), (2, SECOND)]:
            self.assertIn(f"run/attempts/{attempt}", body)
            self.assertIn(case, body)
        self.assertNotIn("<!--", body)

        # A complete newer summary supersedes both older results, including on a later report-only retry.
        self.summary(unconfirmed=[FIRST])
        full = issues.report_body()
        self.assertIn(linux_report(FIRST), full)
        self.assertNotIn(SECOND, full)
        os.environ.update(RUN="run/attempts/4", GITHUB_RUN_ATTEMPT="4")
        retry = issues.report_body()
        self.assertIn("run/attempts/3", retry)
        self.assertIn(FIRST, retry)
        self.assertNotIn(SECOND, retry)
        self.assertNotIn("<!--", retry)

    def test_oversized_reports_keep_manual_hold_and_full_artifact(self):
        cases = [f"crates/elmdb-query/src/exec/terminal.rs:{i}:42: replace && with || in eval_terminal"
                 for i in range(1, 350)]
        src = Path("crates/elmdb-query/src/exec/terminal.rs")
        src.parent.mkdir(parents=True)
        src.write_text("".join(f"a{i} && b\n" for i in range(len(cases))))
        self.summary(missed=cases)
        issues.main(["report"])
        report = self.created_issue(42)
        full = Path("mutant-report.md").read_bytes()
        self.assertGreater(len(full), 65536)
        self.assertIn(cases[-1].encode(), full)
        self.assertLessEqual(len(report["body"].encode()), 65536)
        self.assertIn(hashlib.sha256(full).hexdigest(), report["body"])
        self.assertIn("(349)", report["body"])
        self.assertIn("Manual verification", report["body"])
        self.assertNotIn("<!--", report["body"])

    def test_unproven_legacy_malformed_or_ambiguous_cases_stay_open(self):
        linux = linux_report(FIRST)
        for body in [f"<!-- mutants-linux-list\n{FIRST}\n-->", linux + "\n" + linux, linux + "\n" + WINDOWS,
                     linux.replace("crates/a", "crates/.."), linux.replace(":2:", ":bad:")]:
            self.assertEqual(issues.proven_cases(body), [])
        pair = linux_report(FIRST, SECOND)
        self.assertEqual(issues.proven_cases(pair), [FIRST, SECOND])
        truncated = pair.replace(f"{issues.mutants.site_proof(SECOND)} {SECOND}\n", "")
        self.assertEqual(issues.proven_cases(truncated), [])
        src = Path("crates/a/src/lib.rs")
        src.write_text(src.read_text() * 2)
        self.assertEqual(issues.proven_cases(pair), [])
        src.write_text("fn f(x: bool) -> bool { negate(x) }\nfn negate(x: bool) -> bool { !x }\n")
        self.assertEqual(issues.proven_cases(pair), [])
        self.summary(missed=[FIRST.replace(":2:1:", ":300:1:"), "file:bad:0: truncated"])
        self.assertNotIn("<!--", issues.report_body())

    def test_report_stays_manual_if_only_a_sibling_survives_a_refactor(self):
        src = Path("crates/a/src/lib.rs")
        branch = "if cond {\n!x\n}\n"
        src.write_text(branch * 2)
        self.summary(missed=[FIRST])
        report = issues.report_body()
        src.write_text(branch.replace("!x", "negate(x)") + branch)
        self.assertEqual(issues.proven_cases(report), [])
        self.assertIn("manual verification", report)

    def test_large_issues_share_a_balanced_union_and_close_independently(self):
        cases = [f"crates/elmdb-query/src/lib.rs:{i}:1: delete ! in f" for i in range(1, 98)]
        src = Path("crates/elmdb-query/src/lib.rs")
        src.parent.mkdir(parents=True)
        src.write_text("".join(f"!x{i}\n" for i in range(1, 98)))
        big = issue(1, linux_report(*cases))
        small = issue(2, linux_report(cases[0]))
        self.query.return_value = json.dumps([[big, small]])
        issues.main(["find"])
        shards = json.loads(Path("verifiable.json").read_text())["shards"]
        self.assertEqual(len(shards), 9)
        self.assertEqual([n for batch in shards for n in batch], cases)
        for i, batch in enumerate(shards):
            self.assertEqual(Path(f"cases-{i}.txt").read_text().splitlines(), batch)
            self.assertLessEqual(len(batch), 12)
        self.assertIn("timeout=60\n", Path("output").read_text())
        # One shard saw a survivor, another didn't finish. The small issue still has complete proof.
        self.receipt(0, shards[0][:1], shards[0][1:])
        self.query.reset_mock()
        self.query.side_effect = [json.dumps(small), json.dumps({"object": {"sha": HEAD}})]
        issues.main(["verify"])
        self.assertEqual(self.run.call_count, 1)
        self.assertEqual(self.run.call_args.args[0][:4], ["gh", "issue", "close", "2"])

    def test_close_only_when_tested_commit_and_open_report_are_still_current(self):
        self.summary(missed=[FIRST])
        original = issue(42, issues.report_body())
        self.query.return_value = json.dumps([[original]])
        src = Path("crates/a/src/lib.rs")
        src.write_text("// preamble\n" + src.read_text())
        moved = FIRST.replace(":2:1:", ":3:1:")
        issues.main(["find"])
        self.assertEqual(Path("cases-0.txt").read_text(), moved + "\n")
        self.receipt(0, [moved])
        for fields in [dict(body=WINDOWS), dict(state="closed"), dict(title="edited"), dict(labels=[])]:
            self.query.return_value = json.dumps({**original, **fields})
            issues.main(["verify"])
            self.run.assert_not_called()
        for sha in ("new-tip", HEAD):
            self.query.reset_mock()
            self.query.side_effect = [json.dumps(original), json.dumps({"object": {"sha": sha}})]
            issues.main(["verify"])
            self.assertEqual(self.query.call_args_list, [
                call(["gh", "api", f"{ROOT}/issues/42"]), call(["gh", "api", f"{ROOT}/git/ref/heads/main"]),
            ])
            if sha == HEAD:
                self.assertEqual(self.run.call_args.args[0][:4], ["gh", "issue", "close", "42"])
            else:
                self.run.assert_not_called()

    def test_incomplete_unexpected_or_stale_worker_results_never_close(self):
        self.query.return_value = json.dumps([[issue(1, linux_report(FIRST, SECOND))]])
        issues.main(["find"])
        self.receipt(0, [FIRST, SECOND], attempt="0")
        issues.main(["verify"])
        for caught, pending in [([FIRST], []), ([FIRST], [SECOND]), ([FIRST, SECOND], [SECOND]),
                                ([FIRST, SECOND, "unexpected"], [])]:
            self.receipt(0, caught, pending)
            issues.main(["verify"])
        os.environ["GITHUB_SHA"] = "new-tip"
        with self.assertRaisesRegex(SystemExit, "different commit"):
            issues.main(["verify"])
        self.run.assert_not_called()
        self.query.assert_called_once_with(LIST)


if __name__ == "__main__":
    unittest.main()
