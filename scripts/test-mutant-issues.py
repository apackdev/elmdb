"""Exercise main mutation reporting and verification without calling GitHub or Cargo."""

from contextlib import chdir, redirect_stdout
from io import StringIO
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
FIRST = "crates/a/src/lib.rs:1:1: delete ! in f"
SECOND = "crates/b/src/lib.rs:2:1: delete ! in g"
LINUX = f"<!-- mutants-linux-list\n{FIRST}\n-->"
WINDOWS = f"<!-- mutants-windows-list\n{SECOND}\n-->"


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
            GH_REPO="spankyed/elmdb", RUN="first-run", RUNNER_TEMP=str(directory),
            GITHUB_OUTPUT="output", BASE="base", SHARD_COUNT="1", HAS_WINDOWS="false",
            PLAN_RESULT="success", LINUX_RESULT="failure", WIN_RESULT="skipped",
        ))
        self.query = self.enterContext(patch("subprocess.check_output", return_value=b"[[]]"))
        self.run = self.enterContext(patch("subprocess.run", return_value=subprocess.CompletedProcess([], 0)))

    def summary(self, shard="linux-0", *, missed=(), unconfirmed=(), damaged=()):
        path = Path(f"reports/mutants-main-{shard}/summary.json")
        path.parent.mkdir(exist_ok=True, parents=True)
        path.write_text(json.dumps(dict(missed=missed, unconfirmed=unconfirmed, damaged=damaged)))

    def created_issue(self, number):
        args = self.run.call_args.args[0]
        self.assertEqual(args[1:3], ["issue", "create"])
        return issue(number, self.run.call_args.kwargs["input"], title=args[args.index("--title") + 1])

    def test_only_unfiltered_main_runs_manage_issues(self):
        workflow = WORKFLOW.read_text()
        for job in ("report", "verify-open-issues"):
            condition = workflow.split(f"\n  {job}:\n")[1].split("runs-on:")[0]
            self.assertIn("github.ref == 'refs/heads/main' && !inputs.base && !inputs.files", condition)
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
        pages = [[issue(i, WINDOWS) for i in range(1, 101)], [issue(200, LINUX, pull_request={}), existing]]
        self.query.return_value = json.dumps(pages)
        os.environ["RUN"] = "rerun"
        issues.main(["report"])
        self.run.assert_not_called()
        issues.main(["find"])
        self.assertEqual(self.query.call_args_list, [call(LIST), call(LIST)])
        self.assertEqual(Path("output").read_text(), "count=1\n")
        self.assertEqual(json.loads(Path("verifiable.json").read_text())[0]["number"], 201)

    def test_new_failures_and_scopes_cannot_replace_open_cases(self):
        self.summary(missed=[FIRST])
        issues.main(["report"])
        previous = self.created_issue(1)
        self.query.return_value = json.dumps([[previous]])
        self.assertIn(LINUX, previous["body"])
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
        self.assertNotIn(LINUX, issues.report_body())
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
        self.query.return_value = json.dumps([[issue(1, body), issue(2, WINDOWS), issue(3, LINUX + "\n" + LINUX)]])
        issues.main(["find"])
        self.assertEqual(Path("output").read_text(), "count=0\n")

    def test_close_only_when_tested_commit_and_open_report_are_still_current(self):
        original = issue(42, LINUX)
        self.query.return_value = json.dumps([[original]])
        issues.main(["find"])
        for fields in [dict(body=LINUX + "\n" + WINDOWS), dict(state="closed"), dict(title="edited"), dict(labels=[])]:
            self.run.reset_mock()
            self.query.return_value = json.dumps({**original, **fields})
            issues.main(["verify"])
            self.assertEqual(self.run.call_count, 1)
        for sha in ("new-tip", HEAD):
            self.run.reset_mock()
            self.query.reset_mock()
            self.query.side_effect = [json.dumps(original), json.dumps({"object": {"sha": sha}})]
            issues.main(["verify"])
            self.assertEqual(self.query.call_args_list, [
                call(["gh", "api", f"{ROOT}/issues/42"]), call(["gh", "api", f"{ROOT}/git/ref/heads/main"]),
            ])
            worker = self.run.call_args_list[0].args[0]
            self.assertEqual(worker[:-1], ["python3", "scripts/mutants-in-diff.py", "HEAD", "2",
                                           "--copy-target", "--mutants-file"])
            self.assertEqual(Path(worker[-1]).read_text(), FIRST + "\n")
            if sha == HEAD:
                self.assertEqual(self.run.call_args.args[0][:4], ["gh", "issue", "close", "42"])
            else:
                self.assertEqual(self.run.call_count, 1)

    def test_failed_replay_keeps_issue_open(self):
        self.query.return_value = json.dumps([[issue(1, LINUX)]])
        issues.main(["find"])
        self.run.return_value = subprocess.CompletedProcess([], 1)
        issues.main(["verify"])
        self.run.assert_called_once()
        self.query.assert_called_once_with(LIST)


if __name__ == "__main__":
    unittest.main()
