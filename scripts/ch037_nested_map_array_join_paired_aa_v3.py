#!/usr/bin/env python3
"""Preflight and run the preregistered CH-037 fixed-work A/A calibration."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from t_u50_benchmark_gate import HostSample, inspect_host_gate


EVIDENCE_DIR = "recovery-artifacts/ch037-nested-map-array-join-paired-aa-v3-20261217"
TEST_RUN = r"^TestCH037NestedMapArrayJoinPairedAAV3$"


def build_runner_command(repo: Path) -> list[str]:
    """Build the isolated, pinned Go test command for the v3 calibration."""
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
        "--pin-one-cpu",
        "--verbose",
        "--evidence",
        EVIDENCE_DIR,
    ]


def inspect_current_host() -> tuple[HostSample, tuple[str, ...]]:
    """Read the registered 8/8 host gate before compiling the Go package."""
    loadavg_text = Path("/proc/loadavg").read_text(encoding="utf-8")
    cpu_result = subprocess.run(["nproc"], capture_output=True, check=True, text=True)
    logical_cpus = int(cpu_result.stdout.strip())
    return inspect_host_gate(loadavg_text, logical_cpus)


def main() -> int:
    repo = Path(__file__).resolve().parents[1]
    try:
        sample, failures = inspect_current_host()
    except (OSError, subprocess.CalledProcessError, ValueError) as error:
        print(f"host_gate=error reason={error}; runner_not_invoked", file=sys.stderr)
        return 1

    if failures:
        print(
            f"host_gate=defer load={sample.load_text} runnable={sample.runnable} "
            f"cpus={sample.cpus} limit=8/8 on 32 CPUs "
            f"failed={','.join(failures)}; runner_not_invoked",
            flush=True,
        )
        return 0

    print(
        f"host_gate=pass load={sample.load_text} runnable={sample.runnable} "
        f"cpus={sample.cpus} limit=8/8",
        flush=True,
    )
    environment = os.environ.copy()
    environment["HATRIE_CH037_NESTED_MAP_ARRAY_JOIN_PAIRED_AA_V3"] = "1"
    return subprocess.run(
        build_runner_command(repo), cwd=repo, env=environment, check=False
    ).returncode


if __name__ == "__main__":
    raise SystemExit(main())
