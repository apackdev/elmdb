"""Exercise mutation replay lookup without a network connection."""
from contextlib import redirect_stdout
from io import BytesIO, StringIO
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import call, patch
from zipfile import BadZipFile, ZipFile

import mutant_history as history


REPO = "spankyed/elmdb"
ROOT = f"repos/{REPO}/actions"
EVENT = {
    "number": 299, "repository": {"id": 10},
    "pull_request": {"head": {"repo": {"id": 20}, "ref": "feat/elmdb-v3", "sha": "new"}},
}
RUN = {
    "id": 42, "run_attempt": 1, "status": "completed", "event": "pull_request", "path": ".github/workflows/mutants.yml", "repository": {"id": 10},
    "head_repository": {"id": 20}, "head_branch": "feat/elmdb-v3", "head_sha": "old", "pull_requests": [],
}
ARTIFACT = {
    "created_at": "2026-12-20T19:56:11Z",
    "id": 99, "name": "mutant-replay-299", "expired": False, "size_in_bytes": 200, "workflow_run": {"id": 42},
}
FIRST = "crates/elmdb-hardwood/src/store.rs:895:9: replace check -> Result<(), Error> with Ok(())"
SECOND = "crates/elmdb-vec/src/quant.rs:353:25: replace + with * in QuantVecRef<'a>::decode"


def listing(*artifacts):
    return json.dumps([{"total_count": len(artifacts), "artifacts": artifacts}]).encode()


def runs(*items):
    return json.dumps([{"total_count": len(items), "workflow_runs": items}]).encode()


def worker(artifact_id, attempt=1, shard="linux-0", pr=299, when="2026-12-20T19:57:11Z"):
    return dict(ARTIFACT, id=artifact_id, name=f"mutant-cases-{pr}-{attempt}-{shard}", created_at=when)


def archive(files):
    data = BytesIO()
    with ZipFile(data, "w") as out:
        for name, value in files.items():
            out.writestr(name, json.dumps(value))
    return data.getvalue()


class HistoryTests(unittest.TestCase):
    @patch("subprocess.check_output")
    def test_latest_snapshot_survives_a_new_commit_and_merges_every_worker(self, gh):
        # On #391, the older snapshot had the larger ID.
        older = dict(ARTIFACT, id=105, created_at="2026-12-20T19:49:10Z", expired=True, workflow_run={"id": 41})
        pages = [{"total_count": 2, "artifacts": [a]} for a in (older, ARTIFACT)]
        gh.side_effect = [
            json.dumps(pages).encode(), json.dumps(RUN).encode(),
            archive({"previous.json": [SECOND], "linux/0.json": [SECOND, FIRST], "windows.json": []}), runs(),
        ]
        with tempfile.TemporaryDirectory() as directory, redirect_stdout(StringIO()) as output:
            event = Path(directory, "event.json")
            event.write_text(json.dumps(EVENT))
            with patch.dict(os.environ, GITHUB_REPOSITORY=REPO, GITHUB_EVENT_PATH=str(event)):
                history.main([])
        self.assertEqual(json.loads(output.getvalue()), [FIRST, SECOND])
        self.assertEqual(gh.call_args_list, [
            call(["gh", "api", f"{ROOT}/artifacts?name=mutant-replay-299&per_page=100", "--paginate", "--slurp"]),
            call(["gh", "api", f"{ROOT}/runs/42"]),
            call(["gh", "api", f"{ROOT}/artifacts/99/zip"]),
            call(["gh", "api", f"{ROOT}/workflows/mutants.yml/runs?branch=feat%2Felmdb-v3&event=pull_request&per_page=100",
                  "--paginate", "--slurp"]),
        ])

    @patch("subprocess.check_output")
    def test_snapshots_created_in_the_same_second_keep_both_sets_of_cases(self, gh):
        tied = dict(ARTIFACT, id=98, workflow_run={"id": 43})
        gh.side_effect = [
            listing(ARTIFACT, tied),
            json.dumps(RUN), archive({"mutant-cases-linux-0/failures.json": [FIRST]}),
            json.dumps(dict(RUN, id=43)), archive({"mutant-cases-windows/failures.json": [SECOND]}), runs(),
        ]
        recent = set()
        self.assertEqual(history.history(REPO, EVENT, recent=recent), [FIRST, SECOND])
        self.assertEqual(recent, {FIRST, SECOND})

    @patch("subprocess.check_output")
    def test_only_last_worker_failures_incur_another_second_stage_estimate(self, gh):
        gh.side_effect = [
            listing(ARTIFACT), json.dumps(RUN), archive({
                "mutant-cases-base/prior.json": [FIRST],
                "mutant-cases-base/recent.json": [FIRST],
                "mutant-cases-linux-0/failures.json": [SECOND],
                "mutant-cases-windows/failures.json": [],
            }), runs(),
            listing(ARTIFACT), json.dumps(RUN), archive({"previous.json": [FIRST]}), runs(),
            listing(), runs(),
        ]
        with tempfile.TemporaryDirectory() as directory:
            event = Path(directory, "event.json")
            event.write_text(json.dumps(EVENT))
            recent = Path(directory, "recent.json")
            for expected_prior, expected_recent in (([FIRST, SECOND], [SECOND]), ([FIRST], []), ([], [])):
                with (
                    patch.dict(os.environ, GITHUB_REPOSITORY=REPO, GITHUB_EVENT_PATH=str(event)),
                    redirect_stdout(StringIO()) as output,
                ):
                    history.main(["--recent", str(recent)])
                self.assertEqual(json.loads(output.getvalue()), expected_prior)
                self.assertEqual(json.loads(recent.read_text()), expected_recent)

    @patch("subprocess.check_output")
    def test_missing_publisher_cannot_erase_a_miss_on_partial_retry(self, gh):
        # Attempt one uploaded its miss but never published the aggregate. A partial retry
        # reuses the empty plan, times out and uploads [] under its own immutable name.
        first, second = worker(91), worker(92, attempt=2)
        retry = dict(RUN, status="in_progress", run_attempt=2)
        missing = [listing(), runs(retry), listing(first, second), archive({"failures.json": [FIRST]})]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            plan = root / "mutant-cases-base" / "prior.json"
            plan.parent.mkdir()
            plan.write_text("[]")
            event = root / "event"
            event.write_text(json.dumps(EVENT))
            for artifact, cases in ((first, [FIRST]), (second, [])):
                path = root / artifact["name"] / "failures.json"
                path.parent.mkdir()
                path.write_text(json.dumps(cases))
            # Even with a delayed listing, the gate has the earlier attempt's immutable directory.
            for responses in (missing, [listing(), runs()]):
                gh.side_effect = responses
                with patch.dict(os.environ, GITHUB_REPOSITORY=REPO, GITHUB_EVENT_PATH=str(event),
                                GITHUB_RUN_ID="42", GITHUB_RUN_ATTEMPT="2"):
                    history.main(["--publish", directory])
                self.assertEqual(json.loads((root / "latest.json").read_text()), [FIRST])
                with self.assertRaisesRegex(SystemExit, "Re-run all jobs"):
                    history.main(["--check-retry", directory])
            # The fresh plan must replay the miss, but does not charge it as a second new miss.
            snapshot = archive({p.relative_to(root).as_posix(): json.loads(p.read_text()) for p in root.rglob("*.json")})
            gh.side_effect = [listing(ARTIFACT), json.dumps(RUN), snapshot, runs(dict(RUN, run_attempt=2))]
            recent = set()
            self.assertEqual(history.history(REPO, EVENT, recent=recent), [FIRST])
            self.assertEqual(recent, set())

    @patch("subprocess.check_output")
    def test_unpublished_workers_are_scoped_to_the_pr_and_checkpoint_only_completed_attempts(self, gh):
        # Unfinished runs can upload again after discovery. A rerun can add results even
        # when its original attempt has already been included in a previous snapshot.
        retry = dict(RUN, run_attempt=2)
        active = dict(RUN, id=43, status="in_progress")
        unrelated = [dict(RUN, id=44, pull_requests=[{"number": 300}]),
                     dict(RUN, id=45, head_repository={"id": 21}), dict(RUN, id=46, head_branch="other")]
        gh.side_effect = [
            listing(ARTIFACT), json.dumps(RUN),
            archive({"previous.json": [SECOND], "covered.json": {"42": 1}}),
            runs(retry, active, *unrelated),
            listing(worker(1), worker(2, attempt=2), worker(3, attempt=2, pr=300)),
            archive({"failures.json": [FIRST]}),
            listing(worker(4, shard="windows", when="2026-12-20T19:58:11Z")),
            archive({"failures.json": [SECOND]}),
        ]
        recent, covered = set(), {}
        self.assertEqual(history.history(REPO, EVENT, recent=recent, covered=covered), [FIRST, SECOND])
        self.assertEqual(recent, {SECOND})
        self.assertEqual(covered, {"42": 2})
        downloads = [c.args[0][-1] for c in gh.call_args_list if c.args[0][-1].endswith("/zip")]
        self.assertEqual(downloads, [f"{ROOT}/artifacts/{i}/zip" for i in (99, 2, 4)])

    @patch("subprocess.check_output")
    def test_unpublished_run_survives_new_commit_and_keeps_every_shard(self, gh):
        # No aggregate at all. An empty shard that finished later must not hide the earlier ones.
        gh.side_effect = [
            listing(), runs(RUN),
            listing(worker(1), worker(2, shard="windows"), worker(3, shard="linux-1", when="2026-12-20T19:58:11Z")),
            archive({"failures.json": [FIRST]}), archive({"failures.json": [SECOND]}), archive({"failures.json": []}),
        ]
        recent = set()
        self.assertEqual(history.history(REPO, EVENT, recent=recent), [FIRST, SECOND])
        self.assertEqual(recent, {FIRST, SECOND})

    @patch("subprocess.check_output")
    def test_worker_recovery_rejects_incomplete_listings(self, gh):
        for responses in ([listing(), runs(RUN, RUN)], [listing(), runs(RUN), listing(worker(1), worker(1))],
                          [listing(), runs(RUN), listing(dict(worker(1), expired=True))]):
            gh.side_effect = responses
            with self.assertRaises(ValueError):
                history.history(REPO, EVENT)

    def test_previous_cost_hints_cannot_create_replay_obligations(self):
        data = archive({"mutant-cases-base/prior.json": [], "mutant-cases-base/recent.json": [FIRST]})
        self.assertEqual(history.read_archive(data), [])

    def test_partial_retry_cannot_pass_with_an_older_plan(self):
        # A stale worker may exit zero on a timeout, an unviable build or no result.
        # The gate needs a fresh plan even when that worker reported no more misses.
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            prior = root / "mutant-cases-base" / "prior.json"
            prior.parent.mkdir()
            prior.write_text(json.dumps([FIRST]))
            worker = "mutant-cases-linux-0/failures.json"
            previous = archive({"mutant-cases-base/prior.json": [FIRST], worker: [SECOND]})
            args = ["--check-retry", directory]
            for _ in range(2):
                latest = history.read_archive(previous)
                self.assertEqual(latest, [FIRST, SECOND])
                (root / "latest.json").write_text(json.dumps(latest))
                previous = archive({"mutant-cases-base/prior.json": [FIRST], worker: [], "latest.json": latest})
                with self.assertRaisesRegex(SystemExit, "Re-run all jobs"):
                    history.main(args)
            # Replanning with the cumulative snapshot makes the retry eligible to pass.
            prior.write_text(json.dumps(history.read_archive(previous)))
            history.main(args)
            (root / "latest.json").write_text("[]")
            history.main(args)

    @patch("subprocess.check_output")
    def test_first_run_and_clean_snapshot(self, gh):
        gh.side_effect = [
            listing(), runs(), listing(ARTIFACT), json.dumps(dict(RUN, pull_requests=[{"number": 299}])),
            archive({"previous.json": []}), runs(),
        ]
        self.assertEqual(history.history(REPO, EVENT), [])
        self.assertEqual(history.history(REPO, EVENT), [])

    @patch("subprocess.check_output")
    def test_missing_history_is_distinct_from_failed_lookup(self, gh):
        for response in (b"[]", b'[{"total_count":1,"artifacts":[]}]',
                         listing(dict(ARTIFACT, id=98, created_at="2026-12-19T00:00:00Z"), dict(ARTIFACT, expired=True)),
                         listing(dict(ARTIFACT, name="mutant-replay-300")),
                         listing(dict(ARTIFACT, size_in_bytes=history.MAX_BYTES + 1))):
            with self.subTest(response=response), self.assertRaises(ValueError):
                gh.return_value = response
                history.history(REPO, EVENT)
        gh.side_effect = subprocess.CalledProcessError(1, "gh")
        with self.assertRaises(subprocess.CalledProcessError):
            history.history(REPO, EVENT)

    @patch("subprocess.check_output")
    def test_wrong_source_stops_before_download(self, gh):
        for field, value in (("event", "push"), ("path", ".github/workflows/ci.yml"), ("repository", {"id": 11}),
                             ("head_repository", {"id": 21}), ("head_branch", "other"),
                             ("pull_requests", [{"number": 300}])):
            gh.side_effect = [listing(ARTIFACT), json.dumps({**RUN, field: value})]
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "does not match"):
                history.history(REPO, EVENT)

    def test_invalid_archive_cannot_erase_a_previous_miss(self):
        with self.assertRaises(BadZipFile):
            history.read_archive(b"not a zip")
        for files in ({}, {"worker.log": []}, {"worker.json": {}}, {"worker.json": [FIRST, 1]},
                      {"covered.json": {"1": False}}, {"worker.json": ["no location"]}, {"worker.json": [FIRST + "\n" + SECOND]}):
            with self.subTest(files=files), self.assertRaises(ValueError):
                history.read_archive(archive(files))
        with self.assertRaisesRegex(ValueError, "different pull request"):
            history.read_archive(archive({"mutant-cases-300-1-linux-0/failures.json": [FIRST]}), number=299)
        with patch.object(history, "MAX_BYTES", 10), self.assertRaises(ValueError):
            history.read_archive(archive({"worker.json": [FIRST]}))


if __name__ == "__main__":
    unittest.main()
