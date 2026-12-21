"""Load cumulative replay obligations and the last run's actual failures."""
import argparse
from io import BytesIO
import json
import os
from pathlib import Path
import re
import subprocess
from urllib.parse import urlencode
from zipfile import ZipFile


MAX_BYTES = 16 * 1024 * 1024
MUTANT = re.compile(r"[^:\x00-\x1f]+:[1-9][0-9]*:[1-9][0-9]*: \S[^\x00-\x1f]*")
WORKER = re.compile(r"mutant-cases-(?:(?P<pr>[0-9]+)-(?P<attempt>[0-9]+)-)?(?:linux-[0-9]+|windows)")


def read_batch(data, filename):
    batch = json.loads(data.decode("utf-8"))
    if not isinstance(batch, list) or not all(isinstance(m, str) and MUTANT.fullmatch(m) for m in batch):
        raise ValueError(f"Invalid mutation replay list in {filename}")
    return batch


def read_archive(data, *, recent=None, covered=None, number=None):
    names = set()
    last_attempt = -1
    observed = set()
    has_results = False
    with ZipFile(BytesIO(data)) as archive:
        files = [info for info in archive.infolist() if not info.is_dir()]
        if not files or sum(info.file_size for info in files) > MAX_BYTES:
            raise ValueError("Empty or oversized mutation replay archive")
        for info in files:
            if not info.filename.endswith(".json"):
                raise ValueError("Unexpected file in mutation replay archive")
            if info.filename == "covered.json":
                attempts = json.loads(archive.read(info))
                if not isinstance(attempts, dict) or not all(
                    run.isdecimal() and type(n) is int and n > 0 for run, n in attempts.items()
                ):
                    raise ValueError("Invalid mutation replay checkpoint")
                if covered is not None:
                    for run, n in attempts.items():
                        covered[run] = max(n, covered.get(run, 0))
                continue
            batch = read_batch(archive.read(info), info.filename)
            # Prior cost hints have no bearing on this run's results.
            path = Path(info.filename)
            if path.name == "recent.json":
                continue
            has_results = True
            names.update(batch)
            worker = WORKER.fullmatch(path.parent.name)
            if worker and path.name == "failures.json":
                if number is not None and worker["pr"] not in (None, str(number)):
                    raise ValueError("Worker belongs to a different pull request")
                attempt = int(worker["attempt"] or 1)
                if attempt > last_attempt:
                    observed.clear()
                    last_attempt = attempt
                if attempt == last_attempt:
                    observed.update(batch)
    if not has_results:
        raise ValueError("Missing mutation replay results")
    if recent is not None:
        recent.update(observed)
    return sorted(names)


def listing(endpoint, key="artifacts"):
    pages = json.loads(subprocess.check_output([
        "gh", "api", endpoint, "--paginate", "--slurp",
    ]))
    items = [item for page in pages for item in page[key]]
    if not pages or len(items) != pages[0]["total_count"] or len({it["id"] for it in items}) != len(items):
        raise ValueError(f"Incomplete {key} listing for {endpoint}")
    return items


def matches(run, event):
    head = event["pull_request"]["head"]
    # GitHub sometimes returns an empty pull_requests list. In that case require a PR-specific artifact name.
    return (run["event"] == "pull_request" and run["path"] == ".github/workflows/mutants.yml"
            and run["repository"]["id"] == event["repository"]["id"]
            and run["head_repository"] and run["head_repository"]["id"] == head["repo"]["id"]
            and run["head_branch"] == head["ref"]
            and (not run["pull_requests"] or any(pr["number"] == event["number"] for pr in run["pull_requests"])))


def download(root, artifact, *, event=None):
    if artifact["expired"] or artifact["size_in_bytes"] > MAX_BYTES:
        raise ValueError(f"Expired or oversized artifact: {artifact['name']}")
    if event:
        run_id = artifact["workflow_run"]["id"]
        run = json.loads(subprocess.check_output(["gh", "api", f"{root}/runs/{run_id}"]))
        if not matches(run, event):
            raise ValueError(f"Run {run_id} does not match the source of {artifact['name']}")
    return subprocess.check_output(["gh", "api", f"{root}/artifacts/{artifact['id']}/zip"])


def history(repo, event, *, recent=None, covered=None):
    number = event["number"]
    name = f"mutant-replay-{number}"
    root = f"repos/{repo}/actions"
    artifacts = listing(f"{root}/artifacts?name={name}&per_page=100")
    # Artifact IDs do not follow publication order. GitHub reports UTC creation times to the second.
    latest = max((a["created_at"] for a in artifacts), default="")
    names = set()
    if covered is None:
        covered = {}
    for artifact in artifacts:
        if artifact["created_at"] != latest:
            continue
        if artifact["name"] != name:
            raise ValueError(f"Unexpected artifact for {name}")
        snapshot = download(root, artifact, event=event)
        names.update(read_archive(snapshot, recent=recent, covered=covered, number=number))

    # A cancelled or failed publisher can leave durable worker uploads outside the newest snapshot.
    # Only inspect runs of this workflow on this branch, skipping attempts already folded into it.
    query = urlencode({"branch": event["pull_request"]["head"]["ref"], "event": "pull_request", "per_page": 100})
    runs = listing(f"{root}/workflows/mutants.yml/runs?{query}", "workflow_runs")
    orphaned = {}
    for run in runs:
        run_id = str(run["id"])
        if not matches(run, event) or run["run_attempt"] <= covered.get(run_id, 0):
            continue
        current = run_id == os.environ.get("GITHUB_RUN_ID")
        if current and run["run_attempt"] == 1:
            continue
        for artifact in listing(f"{root}/runs/{run_id}/artifacts?per_page=100"):
            worker = WORKER.fullmatch(artifact["name"])
            if not worker or worker["pr"] != str(number):
                continue
            attempt = int(worker["attempt"])
            if attempt <= covered.get(run_id, 0):
                continue
            if current and attempt == int(os.environ["GITHUB_RUN_ATTEMPT"]):
                continue
            batch = read_archive(download(root, artifact))
            names.update(batch)
            orphaned.setdefault((run_id, attempt), []).append((artifact["created_at"], batch))
        if run["status"] == "completed":
            covered[run_id] = run["run_attempt"]
    if recent is not None and orphaned:
        newest = max(when for entries in orphaned.values() for when, _ in entries)
        if newest > latest:
            recent.clear()
        if newest >= latest:
            for entries in orphaned.values():
                if max(when for when, _ in entries) == newest:
                    recent.update(case for _, batch in entries for case in batch)
    return sorted(names)


def check_retry(directory):
    """A partial retry can reuse a successful plan from before the first miss."""
    planned = directory / "mutant-cases-base" / "prior.json"
    latest = directory / "latest.json"
    missing = set(read_batch(latest.read_bytes(), latest)) - set(read_batch(planned.read_bytes(), planned))
    if missing:
        raise SystemExit(
            f"::error::The reused plan lacks {len(missing)} recorded mutation case(s). "
            "Re-run all jobs to plan and verify the complete replay list."
        )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    options = parser.add_mutually_exclusive_group()
    options.add_argument("--check-retry", type=Path, metavar="DIR", help="check a saved retry against its plan")
    options.add_argument("--recent", type=Path, metavar="FILE", help="write the latest worker failures separately")
    options.add_argument("--publish", type=Path, metavar="DIR", help="include outstanding attempts before publishing")
    args = parser.parse_args(argv)
    if args.check_retry:
        check_retry(args.check_retry)
        return

    event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text(encoding="utf-8"))
    recent = set()
    covered = {}
    prior = history(os.environ["GITHUB_REPOSITORY"], event, recent=recent, covered=covered)
    if args.publish:
        attempt = int(os.environ["GITHUB_RUN_ATTEMPT"])
        # Earlier attempts downloaded by the gate also count, even if the REST listing is delayed.
        pending = set(prior)
        for path in args.publish.glob("mutant-cases-*/failures.json"):
            worker = WORKER.fullmatch(path.parent.name)
            if not worker or worker["pr"] != str(event["number"]):
                raise ValueError(f"Unexpected worker result in {path}")
            if int(worker["attempt"]) < attempt:
                pending.update(read_batch(path.read_bytes(), path))
        covered[os.environ["GITHUB_RUN_ID"]] = attempt
        (args.publish / "covered.json").write_text(json.dumps(covered), encoding="utf-8")
        (args.publish / "latest.json").write_text(json.dumps(sorted(pending)), encoding="utf-8")
        return
    if args.recent:
        args.recent.write_text(json.dumps(sorted(recent)), encoding="utf-8")
    print(json.dumps(prior))


if __name__ == "__main__":
    main()
