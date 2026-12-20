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
    "id": 42, "event": "pull_request", "path": ".github/workflows/mutants.yml", "repository": {"id": 10},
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
            archive({"previous.json": [SECOND], "linux/0.json": [SECOND, FIRST], "windows.json": []}),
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
        ])

    @patch("subprocess.check_output")
    def test_snapshots_created_in_the_same_second_keep_both_sets_of_cases(self, gh):
        tied = dict(ARTIFACT, id=98, workflow_run={"id": 43})
        gh.side_effect = [
            listing(ARTIFACT, tied),
            json.dumps(RUN), archive({"mutant-cases-linux-0/failures.json": [FIRST]}),
            json.dumps(dict(RUN, id=43)), archive({"mutant-cases-windows/failures.json": [SECOND]}),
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
            }),
            listing(ARTIFACT), json.dumps(RUN), archive({"previous.json": [FIRST]}),
            listing(),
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
            listing(), listing(ARTIFACT), json.dumps(dict(RUN, pull_requests=[{"number": 299}])),
            archive({"previous.json": []}),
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
                      {"worker.json": ["no location"]}, {"worker.json": [FIRST + "\n" + SECOND]}):
            with self.subTest(files=files), self.assertRaises(ValueError):
                history.read_archive(archive(files))
        with patch.object(history, "MAX_BYTES", 10), self.assertRaises(ValueError):
            history.read_archive(archive({"worker.json": [FIRST]}))


if __name__ == "__main__":
    unittest.main()
