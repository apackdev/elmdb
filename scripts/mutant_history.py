"""Load cumulative replay obligations and the last run's actual failures."""
import argparse
from collections import defaultdict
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
WORKER = re.compile(r"mutant-cases-(?:(?P<pr>[0-9]+)-(?P<attempt>[1-9][0-9]*)-)?(?P<shard>linux-[0-9]+|windows)")


def read_batch(data, filename):
    batch = json.loads(data.decode("utf-8"))
    if not isinstance(batch, list) or not all(isinstance(m, str) and MUTANT.fullmatch(m) for m in batch):
        raise ValueError(f"Invalid mutation replay list in {filename}")
    return batch


def merge_sites(sites, data):
    proofs = json.loads(data)
    if not isinstance(proofs, dict):
        raise ValueError("Invalid mutation site proofs")
    for name, proof in proofs.items():
        valid = proof is None or (isinstance(proof, str) and re.fullmatch(r"[0-9a-f]{20}", proof))
        if not MUTANT.fullmatch(name) or not valid:
            raise ValueError("Invalid mutation site proof")
        # A location can acquire a different meaning. Never resolve a conflict by download order.
        sites[name] = proof if sites.get(name, proof) == proof else None


def read_plan(data):
    plan = json.loads(data)
    if not (isinstance(plan, dict) and type(plan.get("attempt")) is int and plan["attempt"] > 0
            and type(plan.get("linux")) is int and 0 <= plan["linux"] <= 256
            and type(plan.get("windows")) is bool):
        raise ValueError("Invalid mutation worker plan")
    expected = {f"linux-{i}" for i in range(plan["linux"])}
    if plan["windows"]:
        expected.add("windows")
    return plan["attempt"], expected


class Observations:
    """A full replan resets all costs. A partial retry supersedes only the shards that ran."""

    def __init__(self):
        self.generation = 1
        self.shards = {}

    def observe(self, worker, batch):
        shard = worker["shard"]
        attempt = int(worker["attempt"] or 1)
        if attempt < self.generation:
            return
        if shard not in self.shards or self.shards[shard][0] < attempt:
            self.shards[shard] = (attempt, set(batch))
        elif self.shards[shard][0] == attempt:
            self.shards[shard][1].update(batch)

    def cases(self):
        return {name for _, batch in self.shards.values() for name in batch}


def read_archive(data, *, recent=None, covered=None, number=None, sites=None, observations=None):
    names = set()
    if observations is None:
        observations = Observations()
    if sites is None:
        sites = {}
    has_results = False
    with ZipFile(BytesIO(data)) as archive:
        files = [info for info in archive.infolist() if not info.is_dir()]
        if not files or sum(info.file_size for info in files) > MAX_BYTES:
            raise ValueError("Empty or oversized mutation replay archive")
        plan = "mutant-cases-base/plan.json"
        has_plan = plan in archive.namelist()
        if has_plan:
            observations.generation = read_plan(archive.read(plan))[0]
        for info in files:
            if info.filename == plan:
                continue
            if not info.filename.endswith(".json"):
                raise ValueError("Unexpected file in mutation replay archive")
            if info.filename == "covered.json":
                attempts = json.loads(archive.read(info))
                if not isinstance(attempts, dict) or not all(
                    run.isdecimal() and type(n) is int and n > 0 for run, n in attempts.items()
                ):
                    raise ValueError("Invalid mutation replay checkpoint")
                # Legacy archives marked completed runs covered without checking their inventory.
                # Keep their obligations but rediscover any omitted worker uploads once upgraded.
                if has_plan and covered is not None:
                    for run, n in attempts.items():
                        covered[run] = max(n, covered.get(run, 0))
                continue
            path = Path(info.filename)
            if path.name in ("sites.json", "prior-sites.json", "latest-sites.json"):
                merge_sites(sites, archive.read(info))
                continue
            batch = read_batch(archive.read(info), info.filename)
            # Prior cost hints have no bearing on this run's results.
            if path.name == "recent.json":
                continue
            has_results = True
            names.update(batch)
            worker = WORKER.fullmatch(path.parent.name)
            if worker and path.name == "failures.json":
                if number is not None and worker["pr"] not in (None, str(number)):
                    raise ValueError("Worker belongs to a different pull request")
                observations.observe(worker, batch)
    if not has_results:
        raise ValueError("Missing mutation replay results")
    if recent is not None:
        recent.update(observations.cases())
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


def history(repo, event, *, recent=None, covered=None, sites=None):
    number = event["number"]
    name = f"mutant-replay-{number}"
    root = f"repos/{repo}/actions"
    artifacts = listing(f"{root}/artifacts?name={name}&per_page=100")
    # Artifact IDs do not follow publication order. GitHub reports UTC creation times to the second.
    latest = max((a["created_at"] for a in artifacts), default="")
    names = set()
    observed = defaultdict(Observations)
    timestamps = {}
    if sites is None:
        sites = {}
    if covered is None:
        covered = {}
    for artifact in artifacts:
        if artifact["created_at"] != latest:
            continue
        if artifact["name"] != name:
            raise ValueError(f"Unexpected artifact for {name}")
        snapshot = download(root, artifact, event=event)
        run_id = str(artifact["workflow_run"]["id"])
        timestamps[run_id] = latest
        names.update(read_archive(snapshot, covered=covered, number=number, sites=sites,
                                  observations=observed[run_id]))

    # Even a completed run can still have uploads missing from the API listing. Only a
    # publisher with the plan and a complete inventory may advance its checkpoint.
    # Only inspect runs of this workflow on this branch, skipping attempts already folded into it.
    # Attempt-specific worker uploads shipped in 145c5e47 on Dec 21 UTC. Include a day of
    # margin. An earlier run cannot produce these artifacts, even if retried after deployment.
    query = urlencode({"branch": event["pull_request"]["head"]["ref"], "event": "pull_request",
                       "created": ">=2026-12-20", "per_page": 100})
    runs = listing(f"{root}/workflows/mutants.yml/runs?{query}", "workflow_runs")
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
            batch = read_archive(download(root, artifact), sites=sites)
            names.update(batch)
            observed[run_id].observe(worker, batch)
            timestamps[run_id] = max(timestamps.get(run_id, ""), artifact["created_at"])
    if recent is not None and timestamps:
        newest = max(timestamps.values())
        for run_id, timestamp in timestamps.items():
            if timestamp == newest:
                recent.update(observed[run_id].cases())
    return sorted(names)


def write_sites(path, cases, sites):
    selected = {case: sites[case] for case in cases if case in sites}
    path.write_text(json.dumps(selected, sort_keys=True), encoding="utf-8")


def publish(directory, number, prior, covered, sites):
    """Publish all evidence. Checkpoint only a verified, contiguous run of complete attempts."""
    generation, expected = read_plan((directory / "mutant-cases-base/plan.json").read_bytes())
    run_id = os.environ["GITHUB_RUN_ID"]
    attempt = int(os.environ["GITHUB_RUN_ATTEMPT"])
    if generation > attempt or not expected:
        raise ValueError("Cannot publish a future or empty mutation worker plan")
    received = set()
    pending = set(prior)
    for path in directory.glob("mutant-cases-*/failures.json"):
        worker = WORKER.fullmatch(path.parent.name)
        if not worker or worker["pr"] != str(number) or int(worker["attempt"]) > attempt:
            raise ValueError(f"Unexpected worker result in {path}")
        batch = read_batch(path.read_bytes(), path)
        sidecar = path.with_name("sites.json")
        if sidecar.exists():
            merge_sites(sites, sidecar.read_bytes())
        if int(worker["attempt"]) == attempt:
            received.add(worker["shard"])
        else:
            # The gate may see earlier attempts before the REST listing catches up.
            pending.update(batch)
    if received == expected and covered.get(run_id, 0) == attempt - 1:
        covered[run_id] = attempt
    (directory / "covered.json").write_text(json.dumps(covered), encoding="utf-8")
    (directory / "latest.json").write_text(json.dumps(sorted(pending)), encoding="utf-8")
    write_sites(directory / "latest-sites.json", pending, sites)


def check_retry(directory):
    """A partial retry can reuse a successful plan from before the first miss."""
    generation, expected = read_plan((directory / "mutant-cases-base/plan.json").read_bytes())
    # Partial reruns keep successful siblings from the same plan. A full replan invalidates them.
    for path in directory.glob("mutant-cases-*/failures.json"):
        worker = WORKER.fullmatch(path.parent.name)
        if worker and int(worker["attempt"] or 1) >= generation:
            expected.discard(worker["shard"])
    if expected:
        raise SystemExit(f"::error::Missing worker results for {', '.join(sorted(expected))}. Re-run all jobs.")
    planned = directory / "mutant-cases-base" / "prior.json"
    latest = directory / "latest.json"
    missing = set(read_batch(latest.read_bytes(), latest)) - set(read_batch(planned.read_bytes(), planned))
    # A newer observation can also change a proof without changing the recorded name.
    latest_sites = directory / "latest-sites.json"
    if latest_sites.exists():
        proofs = json.loads(latest_sites.read_bytes())
        prior_sites = planned.with_name("prior-sites.json")
        previous = json.loads(prior_sites.read_bytes()) if prior_sites.exists() else {}
        missing.update(case for case, proof in proofs.items() if case not in previous or proof != previous[case])
    if missing:
        raise SystemExit(
            f"::error::The reused plan lacks current evidence for {len(missing)} mutation case(s). "
            "Re-run all jobs to plan and verify the complete replay list."
        )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    options = parser.add_mutually_exclusive_group()
    options.add_argument("--check-retry", type=Path, metavar="DIR", help="check a saved retry against its plan")
    options.add_argument("--recent", type=Path, metavar="FILE", help="write the latest worker failures separately")
    options.add_argument("--publish", type=Path, metavar="DIR", help="include outstanding attempts before publishing")
    parser.add_argument("--sites", type=Path, metavar="FILE", help="write source site proofs alongside prior cases")
    args = parser.parse_args(argv)
    if args.check_retry:
        check_retry(args.check_retry)
        return

    event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text(encoding="utf-8"))
    recent = set()
    covered = {}
    sites = {}
    prior = history(os.environ["GITHUB_REPOSITORY"], event, recent=recent, covered=covered, sites=sites)
    if args.publish:
        publish(args.publish, event["number"], prior, covered, sites)
        return
    if args.sites:
        write_sites(args.sites, prior, sites)
    if args.recent:
        args.recent.write_text(json.dumps(sorted(recent)), encoding="utf-8")
    print(json.dumps(prior))


if __name__ == "__main__":
    main()
