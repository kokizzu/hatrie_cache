#!/usr/bin/env python3
"""Gate and sequence the CH-048 dynamic BETWEEN thread-CPU calibration."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

from t_u50_benchmark_gate import HostSample, inspect_host_gate


PAIR_COUNT = 8
QUERY_COUNTS = {256: 4096, 4096: 256}
PHASE_ENV = "HATRIE_CH048_DYNAMIC_BETWEEN_THREAD_CPU_PHASE"
TEST_RUN = r"^TestCH048DynamicBetweenThreadCPUCalibration$"
EVIDENCE_DIR = "recovery-artifacts/ch048-dynamic-numeric-between-thread-cpu-20261221"
CONTROL_PASS_MARKER = "CH048_THREAD_CPU_CONTROL=PASS"
CONTROL_DEFER_MARKER = "CH048_THREAD_CPU_CONTROL=DEFER"
CANDIDATE_PASS_MARKER = "CH048_THREAD_CPU_CANDIDATE=PASS"
CANDIDATE_DEFER_MARKER = "CH048_THREAD_CPU_CANDIDATE=DEFER"


def inspect_current_host() -> tuple[HostSample, tuple[str, ...]]:
    """Read a fresh load sample before each isolated Go-test phase."""
    loadavg_text = Path("/proc/loadavg").read_text(encoding="utf-8")
    cpu_result = subprocess.run(
        ["nproc"], capture_output=True, check=True, text=True
    )
    return inspect_host_gate(loadavg_text, int(cpu_result.stdout.strip()))


def build_runner_command(repo: Path, phase: str) -> list[str]:
    """Build the pinned isolated Go test command for the full calibration."""
    if phase != "full":
        raise ValueError(f"unsupported CH-048 thread-CPU phase: {phase}")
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


def audit_owned_tmp(repo: Path) -> bool:
    """Require an empty repository-owned Go test temporary inventory."""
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


def run_phase(repo: Path, phase: str) -> tuple[int | None, str]:
    """Gate and run one Go phase, then audit its temporary files immediately."""
    try:
        sample, failures = inspect_current_host()
    except (OSError, subprocess.CalledProcessError, ValueError) as error:
        print(f"{phase}_host_gate=error reason={error}; runner_not_invoked", file=sys.stderr)
        return 1, ""
    if failures:
        print(
            f"{phase}_host_gate=defer load={sample.load_text} "
            f"runnable={sample.runnable} cpus={sample.cpus} limit=8/8 on 32 CPUs "
            f"failed={','.join(failures)}; runner_not_invoked",
            flush=True,
        )
        return None, ""

    print(
        f"{phase}_host_gate=pass load={sample.load_text} "
        f"runnable={sample.runnable} cpus={sample.cpus} limit=8/8",
        flush=True,
    )
    environment = os.environ.copy()
    environment[PHASE_ENV] = phase
    try:
        result = subprocess.run(
            build_runner_command(repo, phase),
            cwd=repo,
            env=environment,
            capture_output=True,
            check=False,
            text=True,
        )
    except OSError as error:
        print(f"{phase}_runner=error reason={error}", file=sys.stderr)
        if not audit_owned_tmp(repo):
            return 2, ""
        return 1, ""

    if result.stdout:
        print(result.stdout, end="" if result.stdout.endswith("\n") else "\n")
    if result.stderr:
        print(result.stderr, end="" if result.stderr.endswith("\n") else "\n", file=sys.stderr)
    if not audit_owned_tmp(repo):
        return 2, result.stdout
    return result.returncode, result.stdout


def main() -> int:
    print("schedule=002 closed reason=result_byte_budget_CP4208 runner_not_invoked")
    return 3


def evaluate_calibration() -> int:
    """Retain the receipt checks for tests of the retired protocol."""
    repo = Path(__file__).resolve().parents[1]
    status, output = run_phase(repo, "full")
    if status is None:
        print("calibration_result=deferred reason=outer_host_gate")
        return 0
    if status != 0:
        return status
    if CONTROL_DEFER_MARKER in output:
        print("control_result=deferred reason=inner_host_gate")
        return 0
    if CONTROL_PASS_MARKER not in output:
        print("control_result=error reason=pass_receipt_missing", file=sys.stderr)
        return 2
    if CANDIDATE_DEFER_MARKER in output:
        print("candidate_result=deferred reason=inner_host_gate")
        return 0
    if CANDIDATE_PASS_MARKER not in output:
        print("candidate_result=error reason=pass_receipt_missing", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
