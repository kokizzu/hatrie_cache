#!/usr/bin/env python3
"""Run the preregistered M052aa join-frame control once after host gating."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

from t_u50_benchmark_gate import HostSample, inspect_host_gate as inspect_common_host_gate


EVIDENCE_DIR = "recovery-artifacts/m052aa-join-frame-reuse-20261219"
RECEIPT_PATH = f"{EVIDENCE_DIR}/pinned-aa-control-receipt.json"
TEST_RUN = r"^TestM052AAJoinFramePinnedCalibration$"
RUNNER_ENV = "HATRIE_M052AA_JOIN_FRAME_AA"


def inspect_m052aa_host_gate(
    loadavg_text: str, logical_cpus: int
) -> tuple[HostSample, tuple[str, ...]]:
    """Apply the strict 8/8 load, runnable-task, and CPU-count limits."""
    sample, common_failures = inspect_common_host_gate(loadavg_text, logical_cpus)
    failures = list(common_failures)
    for name, value in (
        ("load1", sample.load1),
        ("load5", sample.load5),
        ("load15", sample.load15),
    ):
        if value >= 8.0 and name not in failures:
            failures.append(name)
    return sample, tuple(failures)


def build_runner_command(repo: Path) -> list[str]:
    """Build the isolated, one-process and CPU-pinned Go test command."""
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


def is_candidate_process(command: str, process_cwd: Path | None, repo: Path) -> bool:
    """Recognize an active Go test/benchmark runner for this checkout."""
    if process_cwd is None:
        return False
    try:
        process_cwd.resolve().relative_to(repo.resolve())
    except ValueError:
        return False
    normalized = command.lower()
    return (
        "optimization_go_test_runner.py" in normalized
        or "go test" in normalized
        or ("/tmp/go-build" in normalized and "-test." in normalized)
    )


def find_candidate_processes(repo: Path) -> tuple[int, ...]:
    """Find concurrent same-checkout Go test/benchmark processes."""
    result = subprocess.run(
        ["ps", "-eo", "pid=,args="], capture_output=True, check=True, text=True
    )
    ignored = {os.getpid(), os.getppid()}
    found: list[int] = []
    for line in result.stdout.splitlines():
        fields = line.strip().split(maxsplit=1)
        if len(fields) != 2:
            continue
        try:
            pid = int(fields[0])
        except ValueError:
            continue
        if pid in ignored:
            continue
        command = fields[1]
        normalized = command.lower()
        if not (
            "optimization_go_test_runner.py" in normalized
            or "go test" in normalized
            or ("/tmp/go-build" in normalized and "-test." in normalized)
        ):
            continue
        try:
            process_cwd = Path(f"/proc/{pid}/cwd").resolve()
        except OSError:
            process_cwd = None
        if is_candidate_process(command, process_cwd, repo):
            found.append(pid)
    return tuple(sorted(set(found)))


def write_receipt(repo: Path, receipt: dict[str, object]) -> None:
    """Atomically save the single-run receipt beside the raw test log."""
    receipt_path = repo / RECEIPT_PATH
    receipt_path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=receipt_path.parent,
            prefix=".m052aa-join-frame-receipt-",
            suffix=".tmp",
            delete=False,
        ) as output:
            temporary_path = Path(output.name)
            json.dump(receipt, output, indent=2, sort_keys=True)
            output.write("\n")
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary_path, receipt_path)
        temporary_path = None
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)


def read_receipt(repo: Path) -> dict[str, object] | None:
    receipt_path = repo / RECEIPT_PATH
    if not receipt_path.exists():
        return None
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    if not isinstance(receipt, dict):
        raise ValueError("pinned A/A receipt must contain a JSON object")
    return receipt


def receipt_blocks_retry(receipt: dict[str, object] | None) -> bool:
    """Treat unknown states as spent; only pre-schedule deferrals may retry."""
    return receipt is not None and receipt.get("status") not in {
        "deferred",
        "retryable_error",
    }


def inspect_current_host() -> tuple[HostSample, tuple[str, ...]]:
    loadavg_text = Path("/proc/loadavg").read_text(encoding="utf-8")
    cpu_result = subprocess.run(["nproc"], capture_output=True, check=True, text=True)
    logical_cpus = int(cpu_result.stdout.strip())
    return inspect_m052aa_host_gate(loadavg_text, logical_cpus)


def audit_runner_temporary_paths(
    repo: Path,
) -> tuple[int | None, int | None, tuple[str, ...], str]:
    """Verify runner scratch removal and the repository-owned temp inventory."""
    status = subprocess.run(
        ["make", "-s", "optimization-tmp-current-status"],
        cwd=repo,
        capture_output=True,
        check=False,
        text=True,
    )
    total: int | None = None
    try:
        status_json = json.loads(status.stdout)
        total = int(status_json["total"])
    except (json.JSONDecodeError, KeyError, TypeError, ValueError):
        pass
    leftovers = tuple(sorted(str(path) for path in Path("/tmp").glob("hatrie-sql-in-*")))
    return status.returncode, total, leftovers, status.stderr


def main() -> int:
    repo = Path(__file__).resolve().parents[1]
    overall_started = time.monotonic()
    try:
        previous_receipt = read_receipt(repo)
    except (OSError, json.JSONDecodeError, ValueError) as error:
        print(f"receipt=error reason={error}; runner_not_invoked", file=sys.stderr)
        return 1
    if receipt_blocks_retry(previous_receipt):
        print(
            f"receipt=present status={previous_receipt.get('status')} "
            "same_schedule_not_retried; runner_not_invoked"
        )
        return 0

    try:
        candidate_pids = find_candidate_processes(repo)
        sample, failures = inspect_current_host()
    except (OSError, subprocess.CalledProcessError, ValueError) as error:
        print(f"host_gate=error reason={error}; runner_not_invoked", file=sys.stderr)
        return 1

    if candidate_pids:
        print(
            f"host_gate=defer concurrent_candidate_pids={','.join(map(str, candidate_pids))}; "
            "runner_not_invoked"
        )
        return 0
    if failures:
        print(
            f"host_gate=defer load={sample.load_text} runnable={sample.runnable} "
            f"cpus={sample.cpus} limit=strict-8/8 on 32 CPUs "
            f"failed={','.join(failures)}; runner_not_invoked"
        )
        return 0

    print(
        f"m052aa_host_gate=pass load={sample.load_text} runnable={sample.runnable} "
        f"cpus={sample.cpus} limit=strict-8/8",
        flush=True,
    )
    receipt: dict[str, object] = {
        "schedule": "CANDIDATE-M052AA-JOIN-FRAME-REUSE-001-revised-pinned-control",
        "status": "running",
        "started_at_utc": datetime.now(timezone.utc).isoformat(),
        "host_load": sample.load_text,
        "host_runnable": sample.runnable,
        "host_logical_cpus": sample.cpus,
        "outer_host_gate": "pass",
    }
    try:
        write_receipt(repo, receipt)
    except OSError as error:
        print(f"receipt=write_error reason={error}; runner_not_invoked", file=sys.stderr)
        return 1

    environment = os.environ.copy()
    environment[RUNNER_ENV] = "1"
    runner_started = time.monotonic()
    try:
        completed = subprocess.run(
            build_runner_command(repo),
            cwd=repo,
            env=environment,
            capture_output=True,
            check=False,
            text=True,
        )
    except OSError as error:
        receipt.update(
            {
                "status": "retryable_error",
                "finished_at_utc": datetime.now(timezone.utc).isoformat(),
                "error": str(error),
            }
        )
        write_receipt(repo, receipt)
        print(
            f"runner=error reason={error}; elapsed_seconds={time.monotonic() - runner_started:.3f}"
        )
        return 1

    runner_elapsed = time.monotonic() - runner_started
    runner_output = completed.stdout + completed.stderr
    print(f"runner_elapsed_seconds={runner_elapsed:.3f} command_exit={completed.returncode}")
    print(runner_output, end="" if runner_output.endswith("\n") else "\n")

    cleanup_started = time.monotonic()
    cleanup_exit, cleanup_total, cleanup_leftovers, cleanup_stderr = audit_runner_temporary_paths(repo)
    cleanup_elapsed = time.monotonic() - cleanup_started
    scratch_removed = "scratch_removed=true" in runner_output.lower()
    cleanup_ok = (
        cleanup_exit == 0
        and cleanup_total == 0
        and not cleanup_leftovers
        and scratch_removed
    )
    print(
        f"cleanup_exit={cleanup_exit} tmp_status_total={cleanup_total} "
        f"exact_leftovers={list(cleanup_leftovers)} scratch_removed={scratch_removed} "
        f"cleanup_elapsed_seconds={cleanup_elapsed:.3f}"
    )
    if cleanup_stderr:
        print(cleanup_stderr, end="" if cleanup_stderr.endswith("\n") else "\n")

    schedule_started = "m052aa_schedule_started=true" in runner_output.lower()
    deferred_in_test = "m052aa_host_gate=defer" in runner_output.lower()
    schedule_complete = "m052aa_schedule_complete=true" in runner_output.lower()
    if deferred_in_test:
        status = "deferred"
    elif completed.returncode == 0 and schedule_complete:
        status = "passed"
    elif schedule_started:
        status = "closed"
    else:
        status = "retryable_error"

    receipt.update(
        {
            "status": status,
            "finished_at_utc": datetime.now(timezone.utc).isoformat(),
            "runner_exit_code": completed.returncode,
            "runner_elapsed_seconds": round(runner_elapsed, 3),
            "schedule_started": schedule_started and not deferred_in_test,
            "evidence_dir": EVIDENCE_DIR,
            "cleanup_exit_code": cleanup_exit,
            "cleanup_tmp_status_total": cleanup_total,
            "cleanup_exact_leftovers": list(cleanup_leftovers),
            "cleanup_scratch_removed": scratch_removed,
            "cleanup_elapsed_seconds": round(cleanup_elapsed, 3),
        }
    )
    try:
        write_receipt(repo, receipt)
    except OSError as error:
        print(f"receipt=finalize_error reason={error}", file=sys.stderr)
        return 1
    print(f"schedule_status={status} receipt={RECEIPT_PATH}")
    print(f"total_elapsed_seconds={time.monotonic() - overall_started:.3f}")
    if not cleanup_ok:
        return 2
    return completed.returncode


if __name__ == "__main__":
    raise SystemExit(main())
