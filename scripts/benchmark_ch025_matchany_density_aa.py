#!/usr/bin/env python3
"""Gate and run the preregistered CH-025 MatchAny A/A control."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

from t_u50_benchmark_gate import HostSample, inspect_host_gate as parse_host_gate


BLOCK_COUNT = 12
ARM_CPU_WINDOW_NS = 250_000_000
PHASE_ENV = "HATRIE_CH025_MATCHANY_DENSITY_AA_PHASE"
HOST_CPUS_ENV = "HATRIE_CH025_MATCHANY_DENSITY_AA_HOST_CPUS"
TEST_RUN = r"^TestCH025MatchAnyDensityAACalibration$"
EVIDENCE_DIR = "recovery-artifacts/ch025-matchany-density-20261222"
CONTROL_PASS_MARKER = "CH025_MATCHANY_DENSITY_AA_CONTROL=PASS"
CONTROL_DEFER_MARKER = "CH025_MATCHANY_DENSITY_AA_CONTROL=DEFER"


def inspect_host_gate(loadavg_text: str, logical_cpus: int) -> tuple[HostSample, tuple[str, ...]]:
    """Apply the registered inclusive 8/8 load and runnable gate on 32 CPUs."""
    return parse_host_gate(loadavg_text, logical_cpus)


def inspect_current_host() -> tuple[HostSample, tuple[str, ...]]:
    """Read a fresh host sample before setup or starting the Go runner."""
    loadavg_text = Path("/proc/loadavg").read_text(encoding="utf-8")
    cpu_result = subprocess.run(
        ["getconf", "_NPROCESSORS_ONLN"],
        capture_output=True,
        check=True,
        text=True,
    )
    return inspect_host_gate(loadavg_text, int(cpu_result.stdout.strip()))


def build_runner_command(repo: Path) -> list[str]:
    """Build the isolated, pinned Go test command for the A/A control."""
    return [
        sys.executable,
        str(repo / "scripts/optimization_go_test_runner.py"),
        "--mode",
        "test",
        "--package",
        "./hat/hatDataStructure",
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


def audit_owned_tmp(repo: Path) -> bool:
    """Require an empty repository-owned Go-test temporary inventory."""
    result = subprocess.run(
        ["make", "-s", "optimization-tmp-current-status"],
        cwd=repo,
        capture_output=True,
        check=False,
        text=True,
    )
    try:
        status = json.loads(result.stdout)
    except json.JSONDecodeError:
        print("owned_tmp_audit=error invalid_status_json", file=sys.stderr)
        if result.stderr:
            print(result.stderr, end="", file=sys.stderr)
        return False
    clean = (
        result.returncode == 0
        and status.get("total") == 0
        and status.get("remaining") == []
    )
    print(
        "owned_tmp_audit=pass total=0 remaining=[]"
        if clean
        else f"owned_tmp_audit=fail total={status.get('total')} remaining={status.get('remaining')}"
    )
    if not clean and result.stderr:
        print(result.stderr, end="", file=sys.stderr)
    return clean


def run_control(repo: Path) -> tuple[int | None, str]:
    """Gate once outside the runner, then audit runner-owned temporary files."""
    try:
        sample, failures = inspect_current_host()
    except (OSError, subprocess.CalledProcessError, ValueError) as error:
        print(f"control_host_gate=error reason={error}; runner_not_invoked", file=sys.stderr)
        return 1, ""

    if failures:
        print(
            f"control_host_gate=defer load={sample.load_text} "
            f"runnable={sample.runnable} cpus={sample.cpus} limit=8/8 on 32 CPUs "
            f"failed={','.join(failures)}; runner_not_invoked",
            flush=True,
        )
        return None, ""

    print(
        f"control_host_gate=pass load={sample.load_text} "
        f"runnable={sample.runnable} cpus={sample.cpus} limit=8/8",
        flush=True,
    )
    environment = os.environ.copy()
    environment[PHASE_ENV] = "control"
    environment[HOST_CPUS_ENV] = str(sample.cpus)
    try:
        result = subprocess.run(
            build_runner_command(repo),
            cwd=repo,
            env=environment,
            capture_output=True,
            check=False,
            text=True,
        )
    except OSError as error:
        print(f"control_runner=error reason={error}", file=sys.stderr)
        if not audit_owned_tmp(repo):
            return 2, ""
        return 1, ""

    if result.stdout:
        print(result.stdout, end="" if result.stdout.endswith("\n") else "\n")
    if result.stderr:
        print(result.stderr, end="" if result.stderr.endswith("\n") else "\n", file=sys.stderr)
    if not audit_owned_tmp(repo):
        return 2, result.stdout
    if result.returncode != 0:
        return result.returncode, result.stdout
    if CONTROL_DEFER_MARKER in result.stdout:
        return None, result.stdout
    if CONTROL_PASS_MARKER not in result.stdout:
        print("control_result=error reason=pass_receipt_missing", file=sys.stderr)
        return 2, result.stdout
    return 0, result.stdout


def main() -> int:
    repo = Path(__file__).resolve().parents[1]
    status, _ = run_control(repo)
    if status is None:
        print("control_result=deferred reason=host_gate")
        return 0
    return status


if __name__ == "__main__":
    raise SystemExit(main())
