"""Disposable-copy negative controls proving core verification tests fail loudly when invariants break."""
import io
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile


def run_test(root: Path, env: dict[str, str], pkg: str, test_bin: str, test_name: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["cargo", "test", "--offline", "-p", pkg, "--test", test_bin, "--", "--exact", test_name, "--nocapture"],
        cwd=root,
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )


def main() -> None:
    test_name = "durability_worker_starts_lazily_and_coalesces_many_waiters_into_bounded_syncs"
    # 1. Positive control on current tree: DurabilityWorker coalescing & sync verification passes.
    positive = run_test(
        Path.cwd(),
        dict(os.environ),
        "elmdb-hardwood",
        "durability_worker",
        test_name,
    )
    if positive.returncode != 0:
        print(positive.stdout)
        raise SystemExit("positive control failed before mutation")
    print("Positive control passed: DurabilityWorker coalescing & sync test")

    # 2. Disposable-copy negative control: skip hardwood's `wait_durable(sync_target)` in `durability.rs`
    #    and prove the DurabilityWorker integration test fails loudly!
    scratch_target = subprocess.check_output(["cargo", "xtask", "scratch-target"], cwd=Path.cwd(), text=True).strip()
    with tempfile.TemporaryDirectory(prefix="elmdb-neg-control-") as temporary:
        root = Path(temporary)
        with tarfile.open(fileobj=io.BytesIO(subprocess.check_output(["git", "archive", "HEAD"]))) as archive:
            archive.extractall(root)

        durability = root / "crates/elmdb-hardwood/src/durability.rs"
        code = durability.read_text()
        target = "let sync_res = worker_store.wait_durable(sync_target);"
        assert code.count(target) == 1, f"expected 1 wait_durable(sync_target) call site, found {code.count(target)}"
        durability.write_text(
            code.replace(target, "let sync_res = Ok(Durability::NotYet); // deliberate negative-control mutation")
        )

        negative = run_test(
            root,
            {**os.environ, "CARGO_TARGET_DIR": scratch_target},
            "elmdb-hardwood",
            "durability_worker",
            test_name,
        )
        if not (negative.returncode != 0 and "running 1 test" in negative.stdout and "FAILED" in negative.stdout):
            print(negative.stdout)
            raise SystemExit("negative control did not fire when DurabilityWorker sync was skipped")
        print("Negative control fired as expected: skipping DurabilityWorker sync broke coalescing test")


if __name__ == "__main__":
    main()
