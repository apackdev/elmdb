"""Check real Linux EROFS read-only mount behavior on hardwood, including a firing disposable-copy mutation."""
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile

# Zero-write read-only open landed in spankyed/hardwood#263 (`hardwood::ReadOnly`).
SKIP_REASON = None

if SKIP_REASON is not None:
    print(f"SKIPPED check-read-only-mount.py: {SKIP_REASON}")
    sys.exit(0)


def executable(root: Path, env: dict[str, str]) -> str:
    built = subprocess.run(
        ["cargo", "test", "--offline", "-p", "elmdb", "--test", "read_only_mount", "--no-run", "--message-format=json"],
        cwd=root,
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        check=True,
    )
    binaries = [
        row["executable"]
        for line in built.stdout.splitlines()
        if (row := json.loads(line)).get("reason") == "compiler-artifact"
        and row.get("target", {}).get("name") == "read_only_mount"
        and row.get("profile", {}).get("test")
        and row.get("executable")
    ]
    assert len(binaries) == 1, binaries
    return binaries[0]


def mounted(binary: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            "sudo",
            "-n",
            "unshare",
            "--mount",
            "--propagation",
            "private",
            "env",
            "ELMDB_TEST_READ_ONLY_MOUNT=1",
            binary,
            "--exact",
            "read_only_mount_opens_without_writing_locks_and_blocks_writes",
            "--ignored",
            "--nocapture",
        ],
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )


scratch_target = subprocess.check_output(["cargo", "xtask", "scratch-target"], cwd=Path.cwd(), text=True).strip()
positive = mounted(executable(Path.cwd(), dict(os.environ)))
print(positive.stdout)
assert positive.returncode == 0 and "ELMDB_READ_ONLY_MOUNT_OK" in positive.stdout

# Disposable-copy negative control: force `read_only: true` open to pass `read_only = false` into
# `HardwoodKvStore::open_with_options`, proving the real Linux EROFS bind-mount test fails loudly
# when a read-only open attempts to create hardwood session files (`own-<id>.new`).
with tempfile.TemporaryDirectory(prefix="elmdb-erofs-mutation-") as temporary:
    root = Path(temporary)
    with tarfile.open(fileobj=io.BytesIO(subprocess.check_output(["git", "archive", "HEAD"]))) as archive:
        archive.extractall(root)
    source = root / "crates/elmdb/src/db/open.rs"
    code = source.read_text()
    target = "HardwoodKvStore::open_with_options(\n                &dir,\n                opts.read_only,\n                opts.unsafe_test_feed_cap_segments,\n                opts.unsafe_test_no_sync,\n                opts.owner_thread,\n            )"
    replacement = "HardwoodKvStore::open_with_options(\n                &dir,\n                false,\n                opts.unsafe_test_feed_cap_segments,\n                opts.unsafe_test_no_sync,\n                opts.owner_thread,\n            )"
    assert code.count(target) == 1, "expected exact HardwoodKvStore open call in db/open.rs"
    source.write_text(code.replace(target, replacement))
    negative = mounted(executable(root, {**os.environ, "CARGO_TARGET_DIR": scratch_target}))
    if not (
        negative.returncode != 0
        and "running 1 test" in negative.stdout
        and "read_only open must succeed on real EROFS mount" in negative.stdout
        and "FAILED" in negative.stdout
    ):
        print(negative.stdout)
        raise SystemExit("the EROFS negative-control mutation did not fire its regression")
    print("Actual EROFS regression rejects writable hardwood session creation on read_only opens")
