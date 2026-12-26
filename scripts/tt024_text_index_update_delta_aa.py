#!/usr/bin/env python3
"""Gate and sequence the TT-024 text-index update A/A and candidate phases."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

from t_u50_benchmark_gate import HostSample, inspect_host_gate as parse_host_gate


HOST_LOAD_LIMIT = 8.0
HOST_RUNNABLE_LIMIT = 8
HOST_CPU_COUNT = 32
PAIR_COUNT = 8
UPDATE_COUNT = 524_288
EVIDENCE_DIR = "recovery-artifacts/tt024-text-index-update-delta-aa-20261214"
TEST_RUN = r"^TestTT024TextIndexUpdateDeltaCalibration$"
PHASE_ENV = "HATRIE_TT024_TEXT_INDEX_UPDATE_DELTA_PHASE"
CONTROL_PASS_MARKER = "TT024_AA_CONTROL=PASS"
CONTROL_DEFER_MARKER = "TT024_AA_CONTROL=DEFER"
CANDIDATE_PASS_MARKER = "TT024_AA_CANDIDATE=PASS"
CANDIDATE_DEFER_MARKER = "TT024_AA_CANDIDATE=DEFER"
THREAD_CPU_PAIR_COUNT = 8
THREAD_CPU_UPDATE_COUNT = 131_072
THREAD_CPU_TEST_RUN = r"^TestTT024TextIndexUpdateDeltaThreadCPUCalibration$"
THREAD_CPU_EVIDENCE_DIR = "recovery-artifacts/tt024-text-index-update-delta-thread-cpu-20261219"
THREAD_CPU_PHASE_ENV = "HATRIE_TT024_TEXT_INDEX_UPDATE_DELTA_THREAD_CPU_PHASE"
THREAD_CPU_CONTROL_PASS_MARKER = "TT024_THREAD_CPU_CONTROL=PASS"
THREAD_CPU_CONTROL_DEFER_MARKER = "TT024_THREAD_CPU_CONTROL=DEFER"
THREAD_CPU_CANDIDATE_PASS_MARKER = "TT024_THREAD_CPU_CANDIDATE=PASS"
THREAD_CPU_CANDIDATE_DEFER_MARKER = "TT024_THREAD_CPU_CANDIDATE=DEFER"


def inspect_host_gate(loadavg_text: str, logical_cpus: int) -> tuple[HostSample, tuple[str, ...]]:
    """Apply the preregistered 8/8 gate to all load windows and runnable count."""
    return parse_host_gate(loadavg_text, logical_cpus)


def inspect_current_host() -> tuple[HostSample, tuple[str, ...]]:
    """Read a fresh host sample before each isolated Go-test phase."""
    loadavg_text = Path("/proc/loadavg").read_text(encoding="utf-8")
    cpu_result = subprocess.run(
        ["nproc"], capture_output=True, check=True, text=True
    )
    return parse_host_gate(loadavg_text, int(cpu_result.stdout.strip()))


def build_runner_command(repo: Path, phase: str) -> list[str]:
    """Build one isolated process that gates control before candidate timing."""
    if phase != "full":
        raise ValueError(f"unsupported TT-024 A/A phase: {phase}")
    return [
        sys.executable,
        str(repo / "scripts/optimization_go_test_runner.py"),
        "--mode",
        "test",
        "--package",
        "./hat/hatSchema",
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


def build_thread_cpu_runner_command(repo: Path, phase: str) -> list[str]:
    """Build the Linux thread-CPU calibration runner with a pinned OS thread."""
    if phase != "full":
        raise ValueError(f"unsupported TT-024 thread-CPU phase: {phase}")
    return [
        sys.executable,
        str(repo / "scripts/optimization_go_test_runner.py"),
        "--mode",
        "test",
        "--package",
        "./hat/hatSchema",
        "--run",
        THREAD_CPU_TEST_RUN,
        "--cpu",
        "1",
        "--gomaxprocs",
        "1",
        "--pin-one-cpu",
        "--verbose",
        "--evidence",
        THREAD_CPU_EVIDENCE_DIR,
    ]


def audit_owned_tmp(repo: Path) -> bool:
    """Verify the repository's test-owned /tmp inventory after a Go-test run."""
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


def _run_phase(repo: Path, phase: str) -> tuple[int | None, str]:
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


def main_wall_clock() -> int:
    repo = Path(__file__).resolve().parents[1]
    status, output = _run_phase(repo, "full")
    if status is None:
        print("calibration=deferred reason=external_host_gate", flush=True)
        return 0
    if status != 0:
        if CONTROL_PASS_MARKER in output:
            print("candidate_result=reject reason=runner_failed_after_stable_control", flush=True)
        else:
            print("candidate_not_run reason=control_failed_or_runner_error", flush=True)
        return status
    if CONTROL_DEFER_MARKER in output:
        print("calibration=deferred reason=control_internal_host_gate", flush=True)
        return 0
    if CANDIDATE_DEFER_MARKER in output:
        print("candidate_result=deferred reason=candidate_internal_host_gate", flush=True)
        return 0
    if CONTROL_PASS_MARKER not in output or CANDIDATE_PASS_MARKER not in output:
        print("calibration=error reason=pass_receipt_missing", flush=True)
        return 2
    return 0


def main_thread_cpu() -> int:
    """Run the one-shot, thread-CPU schedule after a fresh external host gate."""
    repo = Path(__file__).resolve().parents[1]
    try:
        sample, failures = inspect_current_host()
    except (OSError, subprocess.CalledProcessError, ValueError) as error:
        print(
            f"thread_cpu_host_gate=error reason={error}; runner_not_invoked",
            file=sys.stderr,
        )
        return 1

    if failures:
        print(
            f"thread_cpu_host_gate=defer load={sample.load_text} "
            f"runnable={sample.runnable} cpus={sample.cpus} limit=8/8 on 32 CPUs "
            f"failed={','.join(failures)}; runner_not_invoked",
            flush=True,
        )
        return 0

    print(
        f"thread_cpu_host_gate=pass load={sample.load_text} "
        f"runnable={sample.runnable} cpus={sample.cpus} limit=8/8",
        flush=True,
    )
    environment = os.environ.copy()
    environment[THREAD_CPU_PHASE_ENV] = "full"
    try:
        result = subprocess.run(
            build_thread_cpu_runner_command(repo, "full"),
            cwd=repo,
            env=environment,
            capture_output=True,
            check=False,
            text=True,
        )
    except OSError as error:
        print(f"thread_cpu_runner=error reason={error}", file=sys.stderr)
        if not audit_owned_tmp(repo):
            return 2
        return 1

    if result.stdout:
        print(result.stdout, end="" if result.stdout.endswith("\n") else "\n")
    if result.stderr:
        print(result.stderr, end="" if result.stderr.endswith("\n") else "\n", file=sys.stderr)
    if not audit_owned_tmp(repo):
        return 2
    if result.returncode != 0:
        if THREAD_CPU_CONTROL_PASS_MARKER in result.stdout:
            print("thread_cpu_candidate=reject reason=runner_failed_after_stable_control", flush=True)
        else:
            print("thread_cpu_candidate_not_run reason=control_failed_or_runner_error", flush=True)
        return result.returncode
    if THREAD_CPU_CONTROL_DEFER_MARKER in result.stdout:
        print("thread_cpu_calibration=deferred reason=control_internal_host_gate", flush=True)
        return 0
    if THREAD_CPU_CANDIDATE_DEFER_MARKER in result.stdout:
        print("thread_cpu_candidate=deferred reason=candidate_internal_host_gate", flush=True)
        return 0
    if (
        THREAD_CPU_CONTROL_PASS_MARKER not in result.stdout
        or THREAD_CPU_CANDIDATE_PASS_MARKER not in result.stdout
    ):
        print("thread_cpu_calibration=error reason=pass_receipt_missing", flush=True)
        return 2
    return 0


def main() -> int:
    """Keep the historical wall-clock controller entry point for callers/tests."""
    return main_wall_clock()


def main_cli(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--thread-cpu",
        action="store_true",
        help="run the preregistered Linux thread-CPU schedule",
    )
    args = parser.parse_args(argv)
    if args.thread_cpu:
        return main_thread_cpu()
    return main_wall_clock()


if __name__ == "__main__":
    raise SystemExit(main_cli())
