"""File immutable main sweep reports and verify Linux-only cases against the current main tip."""

import argparse
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import subprocess


# Use the same site identity and cost model as the diff gate.
spec = importlib.util.spec_from_file_location("mutants_in_diff", Path(__file__).with_name("mutants-in-diff.py"))
mutants = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mutants)

ISSUE_LIMIT = 65_536
# Only workspace Rust paths are eligible for lookup. Issue contents never become command arguments.
CASE = re.compile(r"crates/[\w-]+/(?:[\w-]+/)*[\w-]+\.rs:[1-9][0-9]{0,8}:[1-9][0-9]{0,8}: \S[^\x00-\x1f]*")


def api(path, *args):
    return json.loads(subprocess.check_output(["gh", "api", f"repos/{os.environ['GH_REPO']}/{path}", *args]))


def open_issues():
    # The REST issues endpoint includes pull requests. Both callers need all pages of issues.
    pages = api("issues?state=open&labels=mutants&per_page=100", "--paginate", "--slurp")
    for page in pages:
        for item in page:
            if "pull_request" not in item:
                yield item


def read_cases(path, *keys):
    """Keep a manual release hold even when a worker's final write was interrupted."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        groups = [data[key] for key in keys] if keys else [data]
        if all(isinstance(g, list) and all(isinstance(case, str) for case in g) for g in groups):
            return groups
    except (OSError, ValueError, KeyError, TypeError):
        pass
    return None


def worker_cases(folder):
    summary = read_cases(folder / "summary.json", "missed", "unconfirmed", "damaged")
    if summary is not None:
        return True, summary
    return False, read_cases(folder / "failures.json") or []


def previous_failures(previous, received):
    # Keep earlier evidence separate. A complete worker summary supersedes older attempts of that shard.
    run = os.environ["RUN"].rsplit("/attempts/", 1)[0]
    for name in sorted(previous.keys() - received):
        for attempt, folder in sorted(previous[name], reverse=True):
            complete, result = worker_cases(folder)
            cases = set().union(*result)
            if cases:
                yield f"Earlier findings for {name} from [attempt {attempt}]({run}/attempts/{attempt})", cases
            if complete:
                break


def report_body():
    linux, windows, damaged, partial = set(), set(), set(), set()
    expected = {f"mutants-main-linux-{n}" for n in range(int(os.environ.get("SHARD_COUNT") or "0"))}
    if os.environ.get("HAS_WINDOWS") == "true":
        expected.add("mutants-main-windows")
    attempt = int(os.environ["GITHUB_RUN_ATTEMPT"])
    previous, received = {}, set()
    for folder in sorted(Path("reports").glob("mutants-main-*")):
        name, _, number = folder.name.rpartition("-attempt-")
        if not number.isdecimal() or int(number) > attempt:
            continue
        if int(number) < attempt:
            previous.setdefault(name, []).append((int(number), folder))
            continue
        complete, result = worker_cases(folder)
        if not complete:
            partial.update(*result)
            continue
        received.add(name)
        missed, unconfirmed, untested = result
        cases = windows if name == "mutants-main-windows" else linux
        cases.update(missed, unconfirmed)
        damaged.update(untested)
    linux -= damaged
    windows -= damaged

    base = os.environ.get("BASE", "").strip()
    scope = f"{base}...HEAD" if base else "HEAD"
    header = [
        f"Exhaustive main mutation sweep on `{os.environ['GITHUB_SHA']}` (`{scope}`) failed.",
        "",
        f"- `plan`: `{os.environ['PLAN_RESULT']}`",
        f"- `sweep` (Linux): `{os.environ['LINUX_RESULT']}`",
        f"- `sweep-windows`: `{os.environ['WIN_RESULT']}`",
        "",
    ]
    incomplete = os.environ["PLAN_RESULT"] != "success" or received != expected or bool(partial)
    if incomplete:
        # Two incomplete attempts with the same count can carry different evidence.
        missing = ", ".join(sorted(expected - received)) or "none"
        header.extend([f"Plan failed or incomplete sweep. Missing summaries for {missing}.",
                       f"Manual verification required for [this attempt]({os.environ['RUN']}).", ""])
    groups = [
        ("Linux survivors and unconfirmed assignments", linux),
        ("Windows-only survivors and unconfirmed assignments", windows),
        ("Untested / damaged mutants", damaged),
        ("Known failures from incomplete shards", partial),
    ]
    earlier = list(previous_failures(previous, received)) if incomplete else []
    lines = list(header)
    for title, cases in groups + earlier:
        if cases:
            lines.append(f"### {title} ({len(cases)})")
            lines.extend(f"- `{case}`" for case in sorted(cases))
            lines.append("")

    if not incomplete:
        if damaged:
            lines.append("Damaged builds require manual verification.")
        elif windows:
            lines.extend(["<!-- mutants-windows-list", *sorted(windows), "-->"])
        elif linux:
            records = [f"{proof} {name}" for name in sorted(linux)
                       if CASE.fullmatch(name) and (proof := mutants.site_proof(name))]
            if len(records) == len(linux):
                lines.extend(["<!-- mutants-linux-list", *records, "-->"])
            else:
                lines.append("Unresolved source sites require manual verification.")
        else:
            lines.append("Sweep failed without reporting surviving mutants. Inspect the run logs.")

    body = "\n".join(lines).strip()
    if len(render(body).encode("utf-8")) <= ISSUE_LIMIT:
        return body

    # Never truncate a list that could subsequently be mistaken for the whole report.
    content = body.encode("utf-8")
    Path("mutant-report.md").write_bytes(content)
    counts = [f"- {title} ({len(cases)})" for title, cases in groups if cases]
    if earlier:
        counts.append(f"- Findings from earlier attempts ({sum(len(cases) for _, cases in earlier)})")
    return "\n".join(header + counts + ["", "Oversized report. Manual verification required.",
                     "Download the full mutant-report artifact from the linked workflow attempt.",
                     f"SHA-256 `{hashlib.sha256(content).hexdigest()}`"])


def render(body):
    return f"[Workflow run]({os.environ['RUN']})\n\n{body}\n"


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
                   input=render(body), text=True, check=True)


def proven_cases(body):
    """Skip legacy, partial and ambiguous reports. Every site needs its own source proof."""
    if body.count("<!-- mutants-linux-list") != 1 or "<!-- mutants-windows-list" in body:
        return []
    body = body.replace("\r\n", "\n")
    match = re.search(r"<!-- mutants-linux-list\n(.*?)\n-->\s*\Z", body, re.S)
    if not match:
        return []
    cases, recorded = [], []
    for line in match[1].splitlines():
        proof, _, name = line.partition(" ")
        if not CASE.fullmatch(name):
            return []
        recorded.append(name)
        current = mutants.map_proven_site(name, proof)
        if current is None:
            return []
        cases.append(current)
    # A truncated machine list cannot account for the other visible survivors.
    if re.findall(r"^- `(crates/.+)`$", body[:match.start()], re.M) != recorded:
        return []
    return cases if len(cases) == len(set(cases)) else []


def find(manifest):
    verifiable = []
    for issue in open_issues():
        body = issue["body"] or ""
        cases = proven_cases(body)
        if cases:
            verifiable.append({"number": issue["number"], "title": issue["title"], "body": body, "mutants": cases})
        elif "<!-- mutants-linux-list" in body:
            print(f"Issue #{issue['number']} lacks unique current source matches. Review manually.")

    # Test the union once. Budget a second stage for every survivor, leaving room for setup
    # in a typical 60-minute worker. Larger plans run in waves, with up to eight workers at a time.
    unique = {name for item in verifiable for name in item["mutants"]}
    by_crate = {}
    for name in sorted(unique, key=mutants.site_key):
        by_crate.setdefault(name.split("/")[1], []).append(name)
    shards, loads = mutants.balance(by_crate, min(256, math.ceil(len(unique) / 12)), expensive=unique)
    assignments = [[name for rows in shard.values() for name in rows] for shard in shards]
    for i, names in enumerate(assignments):
        (manifest.parent / f"cases-{i}.txt").write_text("\n".join(names) + "\n", encoding="utf-8")
    plan = {"commit": os.environ["GITHUB_SHA"], "issues": verifiable, "shards": assignments}
    manifest.write_text(json.dumps(plan), encoding="utf-8")
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as out:
        timeout = min(350, max(60, math.ceil(max(loads, default=0) / 60) + 15))
        out.write(f"timeout={timeout}\ncount={len(verifiable)}\nshards={json.dumps(list(range(len(shards))) or [0])}\n")
    print(f"Verifiable reports: {len(verifiable)}. Unique sites: {len(unique)}. Shards: {len(shards)}.")


def verify(manifest):
    commit = os.environ["GITHUB_SHA"]
    plan = json.loads(manifest.read_text(encoding="utf-8"))
    if plan["commit"] != commit:
        raise SystemExit("Issue replay plan belongs to a different commit.")
    confirmed = set()
    for i, names in enumerate(plan["shards"]):
        folder = Path("verified") / f"mutant-proof-{os.environ['GITHUB_RUN_ATTEMPT']}-{i}"
        result = read_cases(folder / "summary.json", "verified", "unconfirmed")
        if result:
            caught, pending = map(set, result)
            if caught.isdisjoint(pending) and caught | pending == set(names):
                confirmed.update(caught)

    for item in plan["issues"]:
        num = item["number"]
        cases = item["mutants"]
        if not cases or not confirmed.issuperset(cases):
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
