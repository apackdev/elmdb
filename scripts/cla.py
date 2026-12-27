"""Check the PR's opener and commit authors. Only default-branch events can prompt or record a signature."""
import base64
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

REPO = os.environ.get("GITHUB_REPOSITORY", "apackdev/elmdb")
ROOT = f"repos/{REPO}"
BRANCH = "cla-signatures"
LEDGER = f"{ROOT}/contents/signatures/version1/cla.json"
SIGN = "I have read the CLA Document and I hereby sign the CLA"
MARKER = "<!-- elmdb-cla-v1 -->"


def api(path, *, pages=False, method=None, data=None):
    command = ["gh", "api", path]
    if pages:
        command.extend(["--paginate", "--slurp"])
    if method:
        command.extend(["--method", method])
    if data is not None:
        command.extend(["--input", "-"])
    output = subprocess.check_output(command, input=json.dumps(data) if data is not None else None, text=True)
    return json.loads(output) if output.strip() else None


def revision(number):
    pr = api(f"{ROOT}/pulls/{number}")
    return pr["base"]["sha"], pr["head"]["sha"], pr["commits"], pr["user"]


def contributors(number, head):
    # The PR commit list can stop at 250. Compare immutable SHAs in the base
    # repository so pagination also works for forks and moving branch names.
    before = base, current, total, opener = revision(number)
    if head != current:
        raise ValueError("The PR changed before the CLA check. Check its latest revision.")
    # Whoever makes a commit writes its author's email, which can be anyone's.
    # Only the account that opened the PR is one that GitHub signed in.
    if not opener or not opener["id"] or not opener["login"]:
        raise ValueError("GitHub names no account that opened the PR. Cannot establish CLA coverage.")
    accounts = {opener["id"]: opener["login"]}
    seen = set()
    for page in api(f"{ROOT}/compare/{base}...{head}?per_page=100", pages=True):
        if page["total_commits"] != total:
            raise ValueError("The comparison and PR disagree on the commit count.")
        for commit in page["commits"]:
            sha = commit["sha"]
            if not sha or sha in seen:
                raise ValueError("Missing or duplicate commit in the CLA comparison.")
            seen.add(sha)
            user = commit["author"]
            if not user or not user["id"] or not user["login"]:
                raise ValueError("Link each commit author's email to a GitHub account before signing.")
            accounts[user["id"]] = user["login"]
    if len(seen) != total or head not in seen:
        raise ValueError(f"Read {len(seen)} of {total} commits. Cannot establish CLA coverage.")
    if revision(number) != before:
        raise ValueError("The PR changed during the CLA check. Check its latest revision.")
    print(f"PR #{number} at {head} — opened by {opener['login']}, commits checked: {total}, "
          f"accounts: {len(accounts)}")
    return accounts


def contents(path):
    blob = api(path)
    return blob["sha"], json.loads(base64.b64decode(blob["content"]))


def unsigned(accounts, corporate, ledger):
    covered = {"spankyed"}
    for company in corporate["corporations"]:
        covered.update(login.lower() for login in company["accounts"])
    signed = {int(entry["id"]) for entry in ledger["signedContributors"]}
    return {uid: name for uid, name in accounts.items()
            if uid not in signed and name.lower() not in covered and not name.endswith("[bot]")}


def review(number, head):
    accounts = contributors(number, head)
    _, corporate = contents(f"{ROOT}/contents/.github/cla-corporate.json?ref=main")
    sha, ledger = contents(f"{LEDGER}?ref={BRANCH}")
    return unsigned(accounts, corporate, ledger), sha, ledger


def prompt(run):
    # Fork runs may have no linked PRs. Use our run name and confirm its head.
    match = re.fullmatch(r"CLA for PR #(\d+)", run["display_title"])
    if not match:
        return
    number = int(match[1])
    missing, _, _ = review(number, run["head_sha"])
    if not missing:
        return
    path = f"{ROOT}/issues/{number}/comments"
    for page in api(f"{path}?per_page=100", pages=True):
        if any(c["user"]["login"] == "github-actions[bot]" and MARKER in c["body"] for c in page):
            return
    body = (f"{MARKER}\nPlease read the [Contributor License Agreement](https://github.com/{REPO}/blob/main/CLA.md). "
            f"Each account listed in the CLAAssistant check can sign by posting the following comment on its own."
            f"\n\n```text\n{SIGN}\n```\n\nIf you have already signed, comment `recheck`.")
    api(path, method="POST", data={"body": body})


def retry(number, head):
    path = f"{ROOT}/actions/workflows/cla.yml/runs?event=pull_request&head_sha={head}&per_page=100"
    for page in api(path, pages=True):
        for run in page["workflow_runs"]:
            if run["display_title"] == f"CLA for PR #{number}":
                # A signature may arrive after the running check read the ledger.
                while run["status"] == "in_progress":
                    time.sleep(3)
                    run = api(f"{ROOT}/actions/runs/{run['id']}")
                if run["conclusion"] == "failure":
                    api(f"{ROOT}/actions/runs/{run['id']}/rerun-failed-jobs", method="POST")
                return
    print("No CLA run on this revision. A maintainer can add a label to start one.")


def sign(number, head, comment, repo_id):
    uid = comment["user"]["id"]
    missing, sha, ledger = review(number, head)
    if uid not in missing:
        return
    entry = {
        "name": missing[uid], "id": uid, "comment_id": comment["id"], "body": SIGN,
        "created_at": comment["created_at"], "repoId": repo_id, "pullRequestNo": number,
    }
    # Concurrent signers share a file. Compare its SHA on every write and
    # append to the newer ledger if another signer got there first.
    for attempt in range(4):
        ledger["signedContributors"].append(entry)
        content = base64.b64encode((json.dumps(ledger, indent=2) + "\n").encode()).decode()
        try:
            api(LEDGER, method="PUT", data={
                "branch": BRANCH, "sha": sha, "content": content,
                "message": f"chore(cla): {missing[uid]} signed the CLA in {REPO}#{number}",
            })
            return
        except subprocess.CalledProcessError as error:
            if attempt == 3 or json.loads(error.output or "{}").get("status") != "409":
                raise
            sha, ledger = contents(f"{LEDGER}?ref={BRANCH}")
            if any(int(row["id"]) == uid for row in ledger["signedContributors"]):
                return


def record(event):
    comment = event["comment"]
    body = comment["body"].strip()
    if "pull_request" not in event["issue"] or body not in (SIGN, "recheck"):
        return
    number = event["issue"]["number"]
    head = api(f"{ROOT}/pulls/{number}")["head"]["sha"]
    if body == SIGN:
        sign(number, head, comment, event["repository"]["id"])
    retry(number, head)


def main():
    if len(sys.argv) == 3:
        number, head = int(sys.argv[1]), sys.argv[2]
    else:
        event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
        kind = os.environ["GITHUB_EVENT_NAME"]
        if kind == "issue_comment":
            return record(event)
        if kind == "workflow_run":
            return prompt(event["workflow_run"])
        if kind != "pull_request":
            raise ValueError("Expected a pull request event")
        number, head = event["number"], event["pull_request"]["head"]["sha"]
    missing, _, _ = review(number, head)
    if missing:
        raise SystemExit("Please sign CLA.md as described in CONTRIBUTING.md. Missing accounts: "
                         + ", ".join(sorted(missing.values())))
    print("The account that opened the PR and all commit authors are covered.")


if __name__ == "__main__":
    main()
