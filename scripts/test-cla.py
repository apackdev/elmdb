"""Exercise the CLA event handlers without writing to GitHub."""
import base64
import json
import subprocess
import unittest
from unittest.mock import call, patch

import cla


def pr(total, base="base", head="head", uid=1, login="spankyed"):
    return {"commits": total, "base": {"sha": base}, "head": {"sha": head, "label": "fork:topic"},
            "user": {"id": uid, "login": login}}


def commit(sha, uid=1, login="spankyed"):
    return {"sha": sha, "author": {"id": uid, "login": login}}


def page(commits, total):
    return {"total_commits": total, "commits": commits}


def event(body, uid=42):
    return {"issue": {"pull_request": {}, "number": 299}, "repository": {"id": 7},
            "comment": {"user": {"id": uid}, "id": 5, "created_at": "today", "body": body}}


class TestCla(unittest.TestCase):
    @patch("cla.api")
    def test_all_267_commits_including_the_last_author(self, api):
        commits = [commit(str(i)) for i in range(266)] + [commit("head", 2, "other")]
        pages = [page(commits[i:i + 100], 267) for i in range(0, 267, 100)]
        api.side_effect = [pr(267), pages, pr(267)]
        accounts = cla.contributors(299, "head")
        self.assertEqual(accounts, {1: "spankyed", 2: "other"})
        self.assertEqual(cla.unsigned(accounts, {"corporations": []}, {"signedContributors": []}), {2: "other"})
        meta = call(f"{cla.ROOT}/pulls/299")
        self.assertEqual(api.call_args_list, [
            meta, call(f"{cla.ROOT}/compare/base...head?per_page=100", pages=True), meta,
        ])
        api.side_effect = [pr(267), pages[:2] + [page(commits[200:250], 267)], pr(267)]
        with self.assertRaisesRegex(ValueError, "250 of 267"):
            cla.contributors(299, "head")

    @patch("cla.contents")
    @patch("cla.api")
    def test_the_account_that_opened_the_pr_must_be_covered(self, api, contents):
        # Every commit names the maintainer as its author, which whoever made it wrote
        pages = [page([commit("head")], 1)]
        corporate = {"corporations": [{"accounts": ["employee"]}]}
        ledger = {"signedContributors": [{"name": "signer", "id": 4}]}
        for uid, login, missing in [(1, "spankyed", {}), (2, "ci[bot]", {}), (3, "Employee", {}), (4, "signer", {}),
                                    (5, "stranger", {5: "stranger"})]:
            with self.subTest(login=login):
                opened = pr(1, uid=uid, login=login)
                api.side_effect = [opened, pages, opened]
                contents.side_effect = [("", corporate), ("ledger", ledger)]
                self.assertEqual(cla.review(299, "head")[0], missing)
        for unknown in [None, {"id": None, "login": "ghost"}, {"id": 5, "login": ""}]:
            with self.subTest(unknown=unknown), self.assertRaisesRegex(ValueError, "no account"):
                api.side_effect = [dict(pr(1), user=unknown)]
                cla.contributors(299, "head")

    @patch("cla.api")
    def test_incomplete_comparisons_fail_closed(self, api):
        cases = {
            "empty": [],
            "missing head": [page([commit("one"), commit("two")], 2)],
            "duplicate": [page([commit("head")], 2), page([commit("head")], 2)],
            "extra": [page([commit("one"), commit("two"), commit("head")], 2)],
            "inconsistent count": [page([commit("one")], 2), page([commit("head")], 1)],
            "unlinked": [page([commit("one"), {"sha": "head", "author": None}], 2)],
        }
        for name, pages in cases.items():
            with self.subTest(case=name), self.assertRaises(ValueError):
                api.side_effect = [pr(2), pages, pr(2)]
                cla.contributors(299, "head")

    @patch("cla.api")
    def test_pr_must_stay_at_the_same_revision(self, api):
        api.return_value = pr(1, head="different")
        with self.assertRaises(ValueError):
            cla.contributors(299, "head")
        api.assert_called_once()
        for moved in [pr(1, base="new"), pr(1, head="new"), pr(2), pr(1, uid=2, login="other")]:
            with self.subTest(moved=moved), self.assertRaises(ValueError):
                api.side_effect = [pr(1), [page([commit("head")], 1)], moved]
                cla.contributors(299, "head")

    def test_exemptions_and_numeric_signatures(self):
        accounts = {1: "spankyed", 2: "ci[bot]", 3: "Employee", 4: "renamed", 5: "former"}
        corporate = {"corporations": [{"accounts": ["employee"]}]}
        signed = {"signedContributors": [{"name": "former", "id": 4}]}
        self.assertEqual(cla.unsigned(accounts, corporate, signed), {5: "former"})

    @patch("cla.api")
    @patch("cla.review")
    def test_prompt_only_once_for_an_unsigned_pr(self, review, api):
        run = {"display_title": "CLA for PR #299", "head_sha": "head"}
        review.return_value = ({42: "author"}, None, None)
        api.return_value = [[]]
        cla.prompt(run)
        review.assert_called_once_with(299, "head")
        message = api.call_args.kwargs["data"]["body"]
        self.assertIn(cla.SIGN, message)
        api.reset_mock()
        api.return_value = [[], [{"user": {"login": "github-actions[bot]"}, "body": message}]]
        cla.prompt(run)
        self.assertEqual(api.call_count, 1)
        review.return_value = ({}, None, None)
        cla.prompt(run)
        self.assertEqual(api.call_count, 1)

    @patch("cla.retry")
    @patch("cla.review")
    @patch("cla.api")
    def test_only_an_exact_author_signature_is_recorded(self, api, review, retry):
        api.return_value = {"head": {"sha": "head"}}
        review.return_value = ({42: "author"}, "old", {"signedContributors": []})
        cla.record(event("quoted: " + cla.SIGN))
        cla.record(event("please recheck"))
        api.assert_not_called()
        cla.record(event("recheck"))
        retry.assert_called_once_with(299, "head")
        review.assert_not_called()
        cla.record(event(cla.SIGN, 55))
        self.assertEqual(api.call_count, 2)
        cla.record(event(" " + cla.SIGN + "\n"))
        self.assertEqual(api.call_args.args[0], cla.LEDGER)
        data = api.call_args.kwargs["data"]
        self.assertEqual((data["branch"], data["sha"]), ("cla-signatures", "old"))
        entry, = json.loads(base64.b64decode(data["content"]))["signedContributors"]
        self.assertEqual((entry["id"], entry["comment_id"], entry["pullRequestNo"]), (42, 5, 299))

    @patch("cla.contents")
    @patch("cla.review")
    @patch("cla.api")
    def test_concurrent_signatures_preserve_both_records(self, api, review, contents):
        review.return_value = ({42: "author"}, "old", {"signedContributors": []})
        api.side_effect = [subprocess.CalledProcessError(1, "gh", output='{"status":"409"}'), None]
        contents.return_value = ("new", {"signedContributors": [{"id": 9}]})
        cla.sign(299, "head", event(cla.SIGN)["comment"], 7)
        data = api.call_args.kwargs["data"]
        self.assertEqual(data["sha"], "new")
        records = json.loads(base64.b64decode(data["content"]))["signedContributors"]
        self.assertEqual([row["id"] for row in records], [9, 42])

    @patch("cla.time.sleep")
    @patch("cla.api")
    def test_only_retry_a_failed_check_for_the_same_pr_and_head(self, api, sleep):
        run = {"display_title": "CLA for PR #299", "status": "in_progress", "id": 7}
        other = dict(run, display_title="CLA for PR #123", conclusion="failure", id=1)
        api.side_effect = [[{"workflow_runs": [other, run]}], dict(run, status="completed", conclusion="failure"), None]
        cla.retry(299, "head")
        self.assertIn("head_sha=head&", api.call_args_list[0].args[0])
        self.assertTrue(api.call_args.args[0].endswith("/runs/7/rerun-failed-jobs"))
        sleep.assert_called_once()
        api.reset_mock()
        api.side_effect = [[{"workflow_runs": [dict(run, status="completed", conclusion="success")]}]]
        cla.retry(299, "head")
        self.assertEqual(api.call_count, 1)


if __name__ == "__main__":
    unittest.main()
