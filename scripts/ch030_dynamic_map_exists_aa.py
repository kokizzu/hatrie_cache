#!/usr/bin/env python3
"""Preflight and run the registered CH-030 current-source A/A control."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from t_u50_benchmark_gate import HostSample, inspect_host_gate


ROW_COUNTS = (1024, 10_000)
PRESENCE_PERCENTAGES = (10, 75)
PATH_COUNTS = (2, 8, 32)
PAIR_COUNT = 8
ARM_DURATION = "2s"
EVIDENCE_DIR = "recovery-artifacts/ch030-dynamic-map-exists-20261215-v2"
TEST_RUN = r"^TestCH030DynamicMapExistsUnchangedSourceAA$"


def build_runner_command(repo: Path) -> list[str]:
    """Build the isolated Go test command used for the A/A schedule."""
    return [
        sys.executable,
        str(repo / "scripts/optimization_go_test_runner.py"),
        "--mode",
        "test",
        "--package",
        "./hat/hatSql",
        "--run",
        TEST_RUN,
        "--cpu",
        "1",
        "--gomaxprocs",
        "1",
        "--verbose",
        "--evidence",
        EVIDENCE_DIR,
    ]


def inspect_current_host() -> tuple[HostSample, tuple[str, ...]]:
    """Read a fresh load and logical CPU sample through the shared 8/8 parser."""
    loadavg_text = Path("/proc/loadavg").read_text(encoding="utf-8")
    cpu_result = subprocess.run(
        ["nproc"], capture_output=True, check=True, text=True
    )
    logical_cpus = int(cpu_result.stdout.strip())
    return inspect_host_gate(loadavg_text, logical_cpus)


def main() -> int:
    print(
        "CH-030 FTS-011 v2 schedule is closed; use "
        "benchmark-ch030-dynamic-map-exists-aa-v3",
        file=sys.stderr,
    )
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
