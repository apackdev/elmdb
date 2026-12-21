"""File immutable main sweep reports and verify Linux-only cases against the current main tip."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess


def api(path, *args):
    return json.loads(subprocess.check_output(["gh", "api", f"repos/{os.environ['GH_REPO']}/{path}", *args]))


def open_issues():
    # The REST issues endpoint includes pull requests. Both callers need all pages of issues.
    pages = api("issues?state=open&labels=mutants&per_page=100", "--paginate", "--slurp")
    for page in pages:
        for item in page:
            if "pull_request" not in item:
                yield item


def report_body():
    linux, windows, damaged = set(), set(), set()
    expected = {f"mutants-main-linux-{n}" for n in range(int(os.environ.get("SHARD_COUNT") or "0"))}
    if os.environ.get("HAS_WINDOWS") == "true":
        expected.add("mutants-main-windows")
    received = set()
    for path in sorted(Path("reports").glob("mutants-main-*/summary.json")):
        name = path.parent.name
        received.add(name)
        data = json.loads(path.read_text(encoding="utf-8"))
        cases = windows if name == "mutants-main-windows" else linux
        cases.update(data["missed"])
        cases.update(data["unconfirmed"])
        damaged.update(data["damaged"])
    linux -= damaged
    windows -= damaged

    base = os.environ.get("BASE", "").strip()
    scope = f"{base}...HEAD" if base else "HEAD"
    lines = [
        f"Exhaustive main mutation sweep on `{os.environ['GITHUB_SHA']}` (`{scope}`) failed.",
        "",
        f"- `plan`: `{os.environ['PLAN_RESULT']}`",
        f"- `sweep` (Linux): `{os.environ['LINUX_RESULT']}`",
        f"- `sweep-windows`: `{os.environ['WIN_RESULT']}`",
        "",
    ]
    for title, cases in [
        ("Linux survivors and unconfirmed replays", linux),
        ("Windows-only survivors and unconfirmed replays", windows),
        ("Untested / damaged mutants", damaged),
    ]:
        if cases:
            lines.append(f"### {title} ({len(cases)})")
            lines.extend(f"- `{case}`" for case in sorted(cases))
            lines.append("")

    if os.environ["PLAN_RESULT"] != "success" or received != expected:
        lines.append(f"Plan failed or incomplete sweep ({len(received & expected)}/{len(expected)} summaries). "
                     "Manual verification required.")
    elif damaged:
        lines.append("Damaged builds require manual verification.")
    elif not linux and not windows:
        lines.append("Sweep failed without reporting surviving mutants. Inspect the run logs.")
    else:
        for platform, cases in (("linux", linux), ("windows", windows)):
            if cases:
                lines.extend([f"<!-- mutants-{platform}-list", *sorted(cases), "-->"])
    return "\n".join(lines)


def report():
    # A push, weekly sweep and rerun can all report different failures on the same commit.
    # Deduplicate only a complete match, excluding the link to the run. Never edit an open report.
    body = report_body()
    title = f"Surviving mutants on main ({os.environ['GITHUB_SHA'][:8]})"
    for issue in open_issues():
        previous = (issue["body"] or "").replace("\r\n", "\n")
        if issue["title"] == title and previous.partition("\n")[2].strip() == body:
            print(f"Already reported in #{issue['number']}.")
            return
    subprocess.run(["gh", "label", "create", "mutants", "--color", "B60205",
                    "--description", "Surviving mutants detected by main mutation sweep"], check=False)
    subprocess.run(["gh", "issue", "create", "--label", "mutants", "--title", title, "--body-file", "-"],
                   input=f"[Workflow run]({os.environ['RUN']})\n\n{body}\n", text=True, check=True)


def find(manifest):
    verifiable = []
    for issue in open_issues():
        body = issue["body"] or ""
        # A single complete Linux list is the only format this verifier can resolve.
        if body.count("<!-- mutants-linux-list") != 1 or "<!-- mutants-windows-list" in body:
            continue
        match = re.search(r"<!-- mutants-linux-list\r?\n(.*?)\r?\n-->", body, re.S)
        if match:
            cases = [line.strip() for line in match[1].splitlines() if line.strip()]
            if cases:
                verifiable.append({"number": issue["number"], "title": issue["title"], "body": body, "mutants": cases})
    manifest.write_text(json.dumps(verifiable), encoding="utf-8")
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as out:
        out.write(f"count={len(verifiable)}\n")
    print(f"Found {len(verifiable)} open Linux-verifiable mutants issue(s).")


def verify(manifest):
    commit = os.environ["GITHUB_SHA"]
    for item in json.loads(manifest.read_text(encoding="utf-8")):
        num = item["number"]
        cases = item["mutants"]
        mfile = manifest.parent / f"issue-{num}-mutants.txt"
        mfile.write_text("\n".join(cases) + "\n", encoding="utf-8")
        print(f"Re-verifying issue #{num} ({len(cases)} mutants) against {commit}...", flush=True)
        res = subprocess.run(["python3", "scripts/mutants-in-diff.py", "HEAD", "2",
                              "--copy-target", "--mutants-file", str(mfile)])
        if res.returncode:
            print(f"Issue #{num} still has unresolved cases.")
            continue

        # A replay may take minutes. An edit or a new push invalidates this proof.
        current = api(f"issues/{num}")
        if (current["state"] != "open" or current["body"] != item["body"] or current["title"] != item["title"]
                or not any(label["name"] == "mutants" for label in current["labels"])):
            print(f"Issue #{num} changed during verification. Skipping closure.")
            continue
        if api("git/ref/heads/main")["object"]["sha"] != commit:
            print("Main advanced during verification. Leaving remaining issues open.")
            return
        subprocess.run(["gh", "issue", "close", str(num), "--comment",
                        f"Confirmed all {len(cases)} recorded mutations on `{commit}`. {os.environ['RUN']}"], check=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("report", "find", "verify"))
    action = parser.parse_args(argv).action
    if os.environ["GITHUB_REF"] != "refs/heads/main":
        raise SystemExit("Only main may manage mutation issues.")
    if action == "report":
        report()
    else:
        manifest = Path(os.environ["RUNNER_TEMP"]) / "verifiable.json"
        (find if action == "find" else verify)(manifest)


if __name__ == "__main__":
    main()
