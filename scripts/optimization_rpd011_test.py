#!/usr/bin/env python3
"""Run the RPD-011 characterization test and remove all task-owned scratch."""

from __future__ import annotations

import subprocess
import sys
import tempfile
from pathlib import Path


def main() -> int:
    repo = Path(__file__).resolve().parents[1]
    runner = repo / "scripts" / "optimization_go_test_runner.py"
    scratch_path: Path
    with tempfile.TemporaryDirectory(prefix="hatrie-rpd011-test.", dir="/tmp") as scratch:
        scratch_path = Path(scratch)
        evidence = Path(scratch) / "evidence"
        command = [
            sys.executable,
            "-B",
            str(runner),
            "--mode",
            "test",
            "--package",
            "./hat/hatStorage",
            "--run",
            "^TestRemotePartCacheRPD011(MultiVictimEvictionParity|BenchmarkWorkloadEvictsExpectedVictims)$",
            "--verbose",
            "--evidence",
            str(evidence),
        ]
        result = subprocess.run(
            command,
            cwd=repo,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            check=False,
        )
        output = result.stdout
    removed = not scratch_path.exists()

    if output:
        for line in output.splitlines():
            if line.startswith("evidence="):
                print("evidence=<private /tmp; removed after run>")
            else:
                print(line)
    print(f"task_scratch_removed={removed}")
    return result.returncode


if __name__ == "__main__":
    raise SystemExit(main())
