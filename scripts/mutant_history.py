"""Load cumulative replay obligations and the last run's actual failures."""
import argparse
from io import BytesIO
import json
import os
from pathlib import Path
import re
import subprocess
from zipfile import ZipFile


MAX_BYTES = 16 * 1024 * 1024
MUTANT = re.compile(r"[^:\x00-\x1f]+:[1-9][0-9]*:[1-9][0-9]*: \S[^\x00-\x1f]*")
WORKER_FAILURES = re.compile(r"mutant-cases-(?:linux-[0-9]+|windows)/failures\.json")


def read_batch(data, filename):
    batch = json.loads(data.decode("utf-8"))
    if not isinstance(batch, list) or not all(isinstance(m, str) and MUTANT.fullmatch(m) for m in batch):
        raise ValueError(f"Invalid mutation replay list in {filename}")
    return batch


def read_archive(data, *, recent=None):
    names = set()
    with ZipFile(BytesIO(data)) as archive:
        files = [info for info in archive.infolist() if not info.is_dir()]
        if not files or sum(info.file_size for info in files) > MAX_BYTES:
            raise ValueError("Empty or oversized mutation replay archive")
        for info in files:
            if not info.filename.endswith(".json"):
                raise ValueError("Unexpected file in mutation replay archive")
            batch = read_batch(archive.read(info), info.filename)
            # Prior cost hints have no bearing on this run's results.
            if Path(info.filename).name == "recent.json":
                continue
            names.update(batch)
            if recent is not None and WORKER_FAILURES.fullmatch(info.filename):
                recent.update(batch)
    return sorted(names)


def history(repo, event, *, recent=None):
    number = event["number"]
    name = f"mutant-replay-{number}"
    root = f"repos/{repo}/actions"
    pages = json.loads(subprocess.check_output([
        "gh", "api", f"{root}/artifacts?name={name}&per_page=100", "--paginate", "--slurp",
    ]))
    artifacts = [artifact for page in pages for artifact in page["artifacts"]]
    if not pages or len(artifacts) != pages[0]["total_count"]:
        raise ValueError(f"Incomplete artifact listing for {name}")
    if not artifacts:
        return []
    # Artifact IDs do not follow publication order. GitHub reports UTC creation times to the second.
    latest = max(artifact["created_at"] for artifact in artifacts)
    names = set()
    for artifact in artifacts:
        if artifact["created_at"] == latest:
            names.update(read_archive(download_snapshot(root, event, name, artifact), recent=recent))
    return sorted(names)


def download_snapshot(root, event, name, artifact):
    number = event["number"]
    head = event["pull_request"]["head"]
    if artifact["name"] != name or artifact["expired"] or artifact["size_in_bytes"] > MAX_BYTES:
        raise ValueError(f"Unexpected, expired or oversized artifact for {name}")

    # A new commit on this branch must retain the previous commit's misses. GitHub
    # can return an empty pull_requests list even for a pull_request run.
    run_id = artifact["workflow_run"]["id"]
    run = json.loads(subprocess.check_output(["gh", "api", f"{root}/runs/{run_id}"]))
    if (run["event"] != "pull_request" or run["path"] != ".github/workflows/mutants.yml"
            or run["repository"]["id"] != event["repository"]["id"]
            or run["head_repository"]["id"] != head["repo"]["id"] or run["head_branch"] != head["ref"]
            or (run["pull_requests"] and not any(pr["number"] == number for pr in run["pull_requests"]))):
        raise ValueError(f"Run {run_id} does not match the source of {name}")
    return subprocess.check_output(["gh", "api", f"{root}/artifacts/{artifact['id']}/zip"])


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
    args = parser.parse_args(argv)
    if args.check_retry:
        check_retry(args.check_retry)
        return

    event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text(encoding="utf-8"))
    recent = set()
    prior = history(os.environ["GITHUB_REPOSITORY"], event, recent=recent)
    if args.recent:
        args.recent.write_text(json.dumps(sorted(recent)), encoding="utf-8")
    print(json.dumps(prior))


if __name__ == "__main__":
    main()
