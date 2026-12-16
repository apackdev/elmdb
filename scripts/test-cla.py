"""Exercise the CLA event handlers without writing to GitHub."""
import base64
import json
import subprocess
import unittest
from unittest.mock import patch

import cla


def page(users, total, head="head"):
    nodes = [{"commit": {"author": {"user": user}}} for user in users]
    return {"data": {"repository": {"pullRequest": {
        "headRefOid": head, "commits": {"totalCount": total, "nodes": nodes},
    }}}}


def event(body, uid=42):
    return {"issue": {"pull_request": {}, "number": 299}, "repository": {"id": 7},
            "comment": {"user": {"id": uid}, "id": 5, "created_at": "today", "body": body}}


class TestCla(unittest.TestCase):
    @patch("cla.api")
    def test_every_page_and_every_account(self, api):
        first = page([{"databaseId": 1, "login": "spankyed"}] * 100, 101)
        last = page([{"databaseId": 2, "login": "other"}], 101)
        api.return_value = [first, last]
        self.assertEqual(cla.authors(299, "head"), {1: "spankyed", 2: "other"})
        self.assertTrue(api.call_args.kwargs["pages"])
        for bad in ([first], [first, page([None], 101)], [first, last, last],
                    [first, page([], 100)], [first, page([], 101, "moved")]):
            with self.subTest(bad=bad[-1]["data"]["repository"]["pullRequest"]["headRefOid"]):
                api.return_value = bad
                with self.assertRaises(ValueError):
                    cla.authors(299, "head")

    def test_author_exemptions_and_numeric_signatures(self):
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
