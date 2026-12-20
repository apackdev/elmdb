"""Load the last cumulative mutation replay list for this pull request."""
from io import BytesIO
import json
import os
from pathlib import Path
import re
import subprocess
from zipfile import ZipFile


MAX_BYTES = 16 * 1024 * 1024
MUTANT = re.compile(r"[^:\x00-\x1f]+:[1-9][0-9]*:[1-9][0-9]*: \S[^\x00-\x1f]*")


def read_archive(data):
    names = set()
    with ZipFile(BytesIO(data)) as archive:
        files = [info for info in archive.infolist() if not info.is_dir()]
        if not files or sum(info.file_size for info in files) > MAX_BYTES:
            raise ValueError("Empty or oversized mutation replay archive")
        for info in files:
            if not info.filename.endswith(".json"):
                raise ValueError("Unexpected file in mutation replay archive")
            batch = json.loads(archive.read(info).decode("utf-8"))
            if not isinstance(batch, list) or not all(isinstance(m, str) and MUTANT.fullmatch(m) for m in batch):
                raise ValueError(f"Invalid mutation replay list in {info.filename}")
            names.update(batch)
    return sorted(names)


def history(repo, event):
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
            names.update(snapshot(root, event, name, artifact))
    return sorted(names)


def snapshot(root, event, name, artifact):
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
    return read_archive(subprocess.check_output(["gh", "api", f"{root}/artifacts/{artifact['id']}/zip"]))


def main():
    event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text(encoding="utf-8"))
    print(json.dumps(history(os.environ["GITHUB_REPOSITORY"], event)))


if __name__ == "__main__":
    main()
