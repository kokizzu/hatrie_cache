#!/usr/bin/env python3
"""Syntax-check replay helpers without running tests or workloads."""

from __future__ import annotations

import ast
import subprocess
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
PYTHON_FILES = (
    "scripts/branch_review_restore_wire_values_test.py",
    "scripts/optimization_fixture_syntax.py",
    "scripts/optimization_tmp_status.py",
    "scripts/optimization_expected_red.py",
    "scripts/optimization_test_run.py",
    "scripts/optimization_wire_values_review.py",
    "scripts/optimization_summarize_values_benchmarks.py",
    "scripts/optimization_publish_values.py",
    "scripts/optimization_normalize_benchmark_logs.py",
)


def main() -> int:
    for relative in PYTHON_FILES:
        path = ROOT / relative
        ast.parse(path.read_text(), filename=relative)
        print(f"python syntax passed: {relative}")
    runner = subprocess.run(
        ["bash", "-n", "scripts/go-test-isolated.sh"], cwd=ROOT,
        text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False,
    )
    if runner.returncode:
        print(runner.stdout, end="")
        return runner.returncode
    print("bash syntax passed: scripts/go-test-isolated.sh")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
