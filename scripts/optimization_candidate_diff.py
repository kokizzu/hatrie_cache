#!/usr/bin/env python3
"""Show only the current MZ025 checkpoint diff, excluding unrelated work."""

import hashlib
import subprocess
from pathlib import Path


PATHS = [
    "BENCHMARK.md",
    "GOAL_PROGRESS.md",
    "TMP_TEST_CLEANUP_20261010.md",
    "hat/hatSql/typed_table_arrangements_test.go",
    "hat/hatSql/typed_table_arrangements_benchmark_test.go",
    "make/optimization-candidate-review.mk",
    "scripts/optimization_checkpoint_view.py",
    "scripts/optimization_candidate_diff.py",
    "scripts/optimization_stage_mz025_active_count.py",
    "recovery-artifacts/mz025-active-count-20261205/test-20261205T141938.155177Z.log",
    "recovery-artifacts/mz025-active-count-20261205/benchmark-20261205T142122.633545Z.log",
]
ROOT = Path(__file__).resolve().parents[1]
EVIDENCE_LOGS = [
    "recovery-artifacts/mz025-active-count-20261205/test-20261205T141938.155177Z.log",
    "recovery-artifacts/mz025-active-count-20261205/benchmark-20261205T142122.633545Z.log",
]


def main() -> int:
    failed = False
    for title, command in (
        (
            "unstaged candidate diff (raw evidence logs shown by hash below)",
            [
                "git",
                "diff",
                "--",
                *PATHS,
                ":!recovery-artifacts/mz025-active-count-20261205/*.log",
            ],
        ),
        (
            "staged candidate diff (raw evidence logs shown by hash below)",
            [
                "git",
                "diff",
                "--cached",
                "--",
                *PATHS,
                ":!recovery-artifacts/mz025-active-count-20261205/*.log",
            ],
        ),
    ):
        result = subprocess.run(
            command,
            check=False,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        print(f"--- {title} ---")
        if result.stderr:
            print(result.stderr, end="")
        print(result.stdout, end="")
        failed = failed or result.returncode != 0
    for relative in EVIDENCE_LOGS:
        data = (ROOT / relative).read_bytes()
        digest = hashlib.sha256(data).hexdigest()
        print(f"evidence={relative} bytes={len(data)} sha256={digest}")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
