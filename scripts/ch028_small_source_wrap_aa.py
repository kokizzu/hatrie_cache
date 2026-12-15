#!/usr/bin/env python3
"""Gate and run the preregistered CH-028 unchanged-source A/A schedule."""

from __future__ import annotations

import argparse
import json
import math
import os
import statistics
import subprocess
import sys
import time
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path

from t_u50_benchmark_gate import HostSample, inspect_host_gate


ROW_COUNTS = (8, 64, 1024, 4096)
WORKER_COUNTS = (0, 2)
QUERY_CASES = ("default-eight", "max-threads-eight")
SCHEDULE_ID = "PREREG-CH028-SMALL-SOURCE-WRAP-006"
PAIR_COUNT = 12
ARM_DURATION = "2s"
SUBWINDOW_COUNT = 5
SUBWINDOW_DURATION = "400ms"
EVIDENCE_DIR = "recovery-artifacts/ch028-small-source-wrap-20261215-r006"
TEST_RUN = r"^TestCH028SmallSourceWrapUnchangedSourceAA$"
TEST_SETUP_RUN = r"^TestCH028"
RESULT_MARKER = "CH028_AA_RESULT_JSON="
FAILURE_MARKER = "CH028_AA_FAILURE_JSON="
MAX_SPREAD = 0.05
HOST_GATE_REQUIRED_SAMPLES = 3
HOST_GATE_SAMPLE_INTERVAL_SECONDS = 30
HOST_GATE_MAX_WAIT_SECONDS = 600


def build_runner_command(repo: Path, *, setup: bool = False) -> list[str]:
    """Build the isolated, pinned Go test command for setup or one A/A round."""
    return [
        sys.executable,
        str(repo / "scripts/optimization_go_test_runner.py"),
        "--mode",
        "test",
        "--package",
        "./hat/hatSql",
        "--run",
        TEST_SETUP_RUN if setup else TEST_RUN,
        "--cpu",
        "1",
        "--gomaxprocs",
        "1",
        "--pin-one-cpu",
        "--verbose",
        "--evidence",
        EVIDENCE_DIR,
    ]


def parse_round_result(contents: str) -> dict[str, object]:
    """Extract the single machine-readable result emitted by the Go test."""
    for line in contents.splitlines():
        marker_index = line.find(RESULT_MARKER)
        if marker_index < 0:
            continue
        payload = line[marker_index + len(RESULT_MARKER) :]
        try:
            value = json.loads(payload)
        except json.JSONDecodeError as error:
            raise ValueError(f"invalid result marker JSON: {error}") from error
        if not isinstance(value, dict):
            raise ValueError("result marker must contain a JSON object")
        return value
    raise ValueError("test output is missing the CH028 A/A result marker")


def parse_failure_diagnostics(contents: str) -> dict[str, object] | None:
    """Extract a partial A/A sample record from a failing Go test, if present."""
    for line in contents.splitlines():
        marker_index = line.find(FAILURE_MARKER)
        if marker_index < 0:
            continue
        payload = line[marker_index + len(FAILURE_MARKER) :]
        try:
            value = json.loads(payload)
        except json.JSONDecodeError as error:
            raise ValueError(f"invalid failure diagnostic JSON: {error}") from error
        if not isinstance(value, dict):
            raise ValueError("failure diagnostic marker must contain a JSON object")
        return value
    return None


def _spread(values: list[float]) -> float:
    if not values or any(not math.isfinite(value) or value <= 0 for value in values):
        return math.inf
    return max(values) / min(values) - 1


def _cell_map(result: dict[str, object]) -> dict[str, dict[str, object]]:
    cells = result.get("cells")
    if not isinstance(cells, list):
        raise ValueError("A/A result has no cells list")
    mapped: dict[str, dict[str, object]] = {}
    for cell in cells:
        if not isinstance(cell, dict) or not isinstance(cell.get("name"), str):
            raise ValueError("A/A result contains an invalid cell")
        name = cell["name"]
        if name in mapped:
            raise ValueError(f"A/A result contains duplicate cell {name}")
        mapped[name] = cell
    expected = {
        *(f"wrap_rows_{rows}_workers_{workers}" for rows in ROW_COUNTS for workers in WORKER_COUNTS),
        *QUERY_CASES,
    }
    if set(mapped) != expected:
        raise ValueError("A/A result cell names do not match the registered matrix")
    return mapped


def validate_round_result(result: dict[str, object], expected_round: int) -> None:
    """Check the result shape, integer resource units, and within-round stability."""
    if result.get("round") != expected_round:
        raise ValueError(f"expected round {expected_round}, got {result.get('round')!r}")
    if (
        result.get("pair_count") != PAIR_COUNT
        or result.get("arm_duration") != ARM_DURATION
        or result.get("subwindow_count") != SUBWINDOW_COUNT
        or result.get("subwindow_duration") != SUBWINDOW_DURATION
    ):
        raise ValueError("A/A result does not match the registered sample schedule")
    for name, cell in _cell_map(result).items():
        arrays: dict[str, list[float]] = {}
        for key in ("a_ns", "b_ns", "a_bytes", "b_bytes", "a_allocs", "b_allocs"):
            values = cell.get(key)
            if not isinstance(values, list) or len(values) != PAIR_COUNT:
                raise ValueError(f"cell {name} has invalid {key} samples")
            try:
                arrays[key] = [float(value) for value in values]
            except (TypeError, ValueError) as error:
                raise ValueError(f"cell {name} has nonnumeric {key} samples") from error
            if key in ("a_bytes", "b_bytes", "a_allocs", "b_allocs") and any(
                value < 0 or not value.is_integer() for value in arrays[key]
            ):
                raise ValueError(
                    f"cell {name} {key} samples are not integer benchmark resource units"
                )
        checksums = cell.get("checksums")
        if not isinstance(checksums, list) or len(checksums) != PAIR_COUNT:
            raise ValueError(f"cell {name} has invalid checksum samples")
        if any(checksum != checksums[0] for checksum in checksums[1:]):
            raise ValueError(f"cell {name} checksum samples are not stable")
        if arrays["a_bytes"] != arrays["b_bytes"] or arrays["a_allocs"] != arrays["b_allocs"]:
            raise ValueError(f"cell {name} has A/A resource differences")
        for key in ("a_bytes", "b_bytes", "a_allocs", "b_allocs"):
            if len(set(arrays[key])) != 1:
                raise ValueError(f"cell {name} {key} resource samples are not stable")
        for arm in ("a", "b"):
            key = f"{arm}_subwindow_ns"
            samples = cell.get(key)
            if not isinstance(samples, list) or len(samples) != PAIR_COUNT:
                raise ValueError(f"cell {name} has invalid {key} samples")
            for pair, values in enumerate(samples):
                if not isinstance(values, list) or len(values) != SUBWINDOW_COUNT:
                    raise ValueError(
                        f"cell {name} {key} pair {pair + 1} must contain five subwindow timings"
                    )
                try:
                    parsed = [float(value) for value in values]
                except (TypeError, ValueError) as error:
                    raise ValueError(
                        f"cell {name} {key} pair {pair + 1} has nonnumeric timings"
                    ) from error
                if any(not math.isfinite(value) or value <= 0 for value in parsed):
                    raise ValueError(
                        f"cell {name} {key} pair {pair + 1} has invalid timings"
                    )
                if not math.isclose(
                    statistics.median(parsed),
                    arrays[f"{arm}_ns"][pair],
                    rel_tol=1e-12,
                    abs_tol=1e-12,
                ):
                    raise ValueError(
                        f"cell {name} {arm}_ns pair {pair + 1} does not match the subwindow median"
                    )
        ratios = [a / b for a, b in zip(arrays["a_ns"], arrays["b_ns"])]
        spreads = {
            "a_spread": _spread(arrays["a_ns"]),
            "b_spread": _spread(arrays["b_ns"]),
            "paired_spread": _spread(ratios),
        }
        for key, spread in spreads.items():
            reported = cell.get(key)
            if (
                isinstance(reported, bool)
                or not isinstance(reported, (int, float))
                or not math.isfinite(reported)
                or not math.isclose(reported, spread, rel_tol=1e-12, abs_tol=1e-12)
            ):
                raise ValueError(f"cell {name} {key} diagnostic does not match its samples")
        if spreads["paired_spread"] > MAX_SPREAD:
            raise ValueError(
                f"cell {name} paired spread {spreads['paired_spread']:.4f} exceeds 5%; close this schedule"
            )


def validate_round_pair(
    first: dict[str, object], second: dict[str, object]
) -> tuple[str, ...]:
    """Require each cell's A, B, and paired medians to agree across rounds."""
    validate_round_result(first, 1)
    validate_round_result(second, 2)
    first_cells = _cell_map(first)
    second_cells = _cell_map(second)
    failures: list[str] = []
    for name in sorted(first_cells):
        for key in ("a_bytes", "b_bytes", "a_allocs", "b_allocs", "checksums"):
            if first_cells[name].get(key) != second_cells[name].get(key):
                raise ValueError(f"{name} cross-round resource or checksum samples differ")
        medians: dict[str, list[float]] = {"A": [], "B": [], "paired": []}
        for result_cells in (first_cells, second_cells):
            cell = result_cells[name]
            a = [float(value) for value in cell["a_ns"]]
            b = [float(value) for value in cell["b_ns"]]
            medians["A"].append(statistics.median(a))
            medians["B"].append(statistics.median(b))
            medians["paired"].append(statistics.median(x / y for x, y in zip(a, b)))
        for label, values in medians.items():
            spread = _spread(values)
            if spread > MAX_SPREAD:
                failures.append(f"{name} {label} cross-round spread={spread:.4f}")
    if failures:
        raise ValueError("cross-round spread exceeded 5%; close this schedule: " + "; ".join(failures))
    return ()


def inspect_current_host() -> tuple[HostSample, tuple[str, ...]]:
    """Read a fresh load/runnable sample and apply the shared 8/8 gate."""
    loadavg_text = Path("/proc/loadavg").read_text(encoding="utf-8")
    cpu_result = subprocess.run(["nproc"], capture_output=True, check=True, text=True)
    return inspect_host_gate(loadavg_text, int(cpu_result.stdout.strip()))


def wait_for_sustained_host_gate(
    inspect_fn: Callable[[], tuple[HostSample, tuple[str, ...]]] | None = None,
    sleep_fn: Callable[[float], None] | None = None,
    monotonic_fn: Callable[[], float] | None = None,
    *,
    max_wait_seconds: float = HOST_GATE_MAX_WAIT_SECONDS,
) -> tuple[HostSample | None, list[tuple[HostSample, tuple[str, ...]]], str | None]:
    """Wait for three consecutive eligible host samples without relaxing 8/8."""
    if max_wait_seconds < 0:
        raise ValueError("max_wait_seconds must be nonnegative")
    inspect_fn = inspect_fn or inspect_current_host
    sleep_fn = sleep_fn or time.sleep
    monotonic_fn = monotonic_fn or time.monotonic
    started = monotonic_fn()
    consecutive = 0
    observations: list[tuple[HostSample, tuple[str, ...]]] = []
    while True:
        sample, failures = inspect_fn()
        observations.append((sample, failures))
        if failures:
            consecutive = 0
        else:
            consecutive += 1
            if consecutive >= HOST_GATE_REQUIRED_SAMPLES:
                print(
                    f"host_gate=stable samples={HOST_GATE_REQUIRED_SAMPLES} "
                    f"load={sample.load_text} runnable={sample.runnable} cpus={sample.cpus}",
                    flush=True,
                )
                return sample, observations, None
        print(
            f"host_gate_sample={len(observations)} load={sample.load_text} "
            f"runnable={sample.runnable} cpus={sample.cpus} "
            f"failed={','.join(failures) or 'none'} consecutive={consecutive}",
            flush=True,
        )
        remaining = max_wait_seconds - (monotonic_fn() - started)
        if remaining <= 0:
            return None, observations, "no sustained eligible 8/8 host window before timeout"
        sleep_fn(min(HOST_GATE_SAMPLE_INTERVAL_SECONDS, remaining))


def _host_gate_observation(
    sample: HostSample, failures: tuple[str, ...]
) -> dict[str, object]:
    return {
        "load1": sample.load1,
        "load5": sample.load5,
        "load15": sample.load15,
        "runnable": sample.runnable,
        "cpus": sample.cpus,
        "failed": list(failures),
    }


def _atomic_json(path: Path, value: dict[str, object]) -> None:
    temporary = path.with_name(path.name + ".tmp")
    if temporary.exists():
        raise RuntimeError(f"incomplete state file requires review: {temporary}")
    temporary.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    temporary.replace(path)


def _audit_owned_temporary_files(repo: Path) -> tuple[int, str]:
    result = subprocess.run(
        ["make", "-s", "optimization-tmp-current-status"],
        cwd=repo,
        capture_output=True,
        check=False,
        text=True,
    )
    return result.returncode, result.stdout


def _run_runner(repo: Path, *, setup: bool, round_number: int | None = None) -> tuple[int, str, int, str]:
    environment = os.environ.copy()
    environment.pop("HATRIE_CH028_SMALL_SOURCE_WRAP_AA_SETUP", None)
    environment.pop("HATRIE_CH028_SMALL_SOURCE_WRAP_AA", None)
    environment.pop("HATRIE_CH028_SMALL_SOURCE_WRAP_AA_ROUND", None)
    if setup:
        environment["HATRIE_CH028_SMALL_SOURCE_WRAP_AA_SETUP"] = "1"
    else:
        environment["HATRIE_CH028_SMALL_SOURCE_WRAP_AA"] = "1"
        environment["HATRIE_CH028_SMALL_SOURCE_WRAP_AA_ROUND"] = str(round_number)
    completed = subprocess.run(
        build_runner_command(repo, setup=setup),
        cwd=repo,
        env=environment,
        capture_output=True,
        check=False,
        text=True,
    )
    # The next process action is the project's owned-temp audit, even on failure.
    audit_code, audit_output = _audit_owned_temporary_files(repo)
    return completed.returncode, completed.stdout + completed.stderr, audit_code, audit_output


def _state_path(evidence: Path, round_number: int) -> Path:
    return evidence / f"aa-round-{round_number}-state.json"


def _summary_path(evidence: Path, round_number: int) -> Path:
    return evidence / f"aa-round-{round_number}-summary.json"


def _run_setup(repo: Path) -> int:
    print("setup=starting CH-028 matrix validation", flush=True)
    runner_code, runner_output, audit_code, audit_output = _run_runner(repo, setup=True)
    print(runner_output, end="" if runner_output.endswith("\n") else "\n")
    print(audit_output, end="" if audit_output.endswith("\n") else "\n")
    if audit_code != 0:
        print("temporary_audit=failed", file=sys.stderr)
        return audit_code or 1
    if "scratch_removed=True" not in runner_output:
        print("runner did not confirm scratch removal", file=sys.stderr)
        return 1
    return runner_code


def _run_round(repo: Path, round_number: int) -> int:
    evidence = repo / EVIDENCE_DIR
    evidence.mkdir(parents=True, exist_ok=True)
    state_path = _state_path(evidence, round_number)
    if state_path.with_name(state_path.name + ".tmp").exists():
        print(f"schedule=closed reason=round-{round_number}-state-write-incomplete", file=sys.stderr)
        return 2
    if state_path.exists():
        state = json.loads(state_path.read_text(encoding="utf-8"))
        if state.get("schedule") != SCHEDULE_ID or state.get("status") not in {
            "pending-host-window",
            "waiting-host-window",
        }:
            print(f"schedule=closed reason=round-{round_number}-already-attempted", file=sys.stderr)
            return 2
    else:
        state = {
            "round": round_number,
            "status": "pending-host-window",
            "schedule": SCHEDULE_ID,
            "host_gate_attempts": [],
        }
    if round_number == 2:
        first_state_path = _state_path(evidence, 1)
        first_summary_path = _summary_path(evidence, 1)
        if not first_state_path.exists() or not first_summary_path.exists():
            print("schedule=closed reason=round-1-has-no-verified-result", file=sys.stderr)
            return 2
        first_state = json.loads(first_state_path.read_text(encoding="utf-8"))
        if first_state.get("status") != "within-round-stable":
            print("schedule=closed reason=round-1-did-not-pass", file=sys.stderr)
            return 2

    attempts = state.get("host_gate_attempts")
    if not isinstance(attempts, list):
        attempts = []
    if attempts and isinstance(attempts[-1], dict) and attempts[-1].get("status") == "waiting-host-window":
        attempts[-1].update(
            status="interrupted-while-waiting",
            finished_utc=datetime.now(timezone.utc).isoformat(),
        )
    attempt: dict[str, object] = {
        "started_utc": datetime.now(timezone.utc).isoformat(),
        "status": "waiting-host-window",
        "observations": [],
    }
    attempts.append(attempt)
    state["host_gate_attempts"] = attempts
    state["round"] = round_number
    state["status"] = "waiting-host-window"
    state["schedule"] = SCHEDULE_ID
    state.pop("reason", None)
    _atomic_json(state_path, state)
    try:
        sample, observations, wait_reason = wait_for_sustained_host_gate()
    except (OSError, subprocess.CalledProcessError, ValueError) as error:
        attempt.update(
            status="pending-host-window",
            finished_utc=datetime.now(timezone.utc).isoformat(),
            reason=f"host gate inspection failed: {error}",
        )
        state.update(status="pending-host-window", reason=str(error))
        _atomic_json(state_path, state)
        print(f"host_gate=error reason={error}; runner_not_invoked", file=sys.stderr)
        return 1
    attempt["observations"] = [
        _host_gate_observation(sampled, failures) for sampled, failures in observations
    ]
    if sample is None:
        attempt.update(
            status="pending-host-window",
            finished_utc=datetime.now(timezone.utc).isoformat(),
            reason=wait_reason,
        )
        state.update(status="pending-host-window", reason=wait_reason)
        _atomic_json(state_path, state)
        print(
            f"host_gate=defer reason={wait_reason}; runner_not_invoked; "
            "schedule_remains_pending",
            flush=True,
        )
        return 0

    attempt.update(status="eligible-host-window", finished_utc=datetime.now(timezone.utc).isoformat())
    state["host_gate"] = {
        **_host_gate_observation(sample, ()),
        "limit": "8/8 on 32 CPUs",
        "required_consecutive_samples": HOST_GATE_REQUIRED_SAMPLES,
        "sample_interval_seconds": HOST_GATE_SAMPLE_INTERVAL_SECONDS,
    }
    state["status"] = "running"
    _atomic_json(state_path, state)
    print(
        f"host_gate=pass load={sample.load_text} runnable={sample.runnable} "
        f"cpus={sample.cpus} limit=8/8 round={round_number}; runner_started",
        flush=True,
    )
    runner_code, runner_output, audit_code, audit_output = _run_runner(
        repo, setup=False, round_number=round_number
    )
    print(runner_output, end="" if runner_output.endswith("\n") else "\n")
    print(audit_output, end="" if audit_output.endswith("\n") else "\n")
    if audit_code != 0 or "scratch_removed=True" not in runner_output:
        state.update(
            status="closed-cleanup-failure",
            finished_utc=datetime.now(timezone.utc).isoformat(),
            reason="runner scratch or owned temporary-file audit did not pass",
        )
        _atomic_json(state_path, state)
        return audit_code or 1
    if runner_code != 0:
        try:
            failure_diagnostics = parse_failure_diagnostics(runner_output)
        except ValueError as error:
            state["failure_diagnostics_error"] = str(error)
        else:
            if failure_diagnostics is not None:
                state["failure_diagnostics"] = failure_diagnostics
        state.update(
            status="closed-runner-failure",
            finished_utc=datetime.now(timezone.utc).isoformat(),
            runner_exit=runner_code,
        )
        _atomic_json(state_path, state)
        return runner_code

    try:
        result = parse_round_result(runner_output)
        validate_round_result(result, round_number)
        if round_number == 2:
            first_result = json.loads(_summary_path(evidence, 1).read_text(encoding="utf-8"))
            validate_round_pair(first_result, result)
    except (OSError, ValueError, json.JSONDecodeError) as error:
        state.update(
            status="closed-unstable-or-invalid-result",
            finished_utc=datetime.now(timezone.utc).isoformat(),
            reason=str(error),
        )
        _atomic_json(state_path, state)
        print(f"schedule=closed reason={error}", file=sys.stderr)
        return 1

    _atomic_json(_summary_path(evidence, round_number), result)
    status = "within-round-stable" if round_number == 1 else "complete-stable"
    state.update(status=status, finished_utc=datetime.now(timezone.utc).isoformat())
    _atomic_json(state_path, state)
    print(f"round={round_number} result={status}", flush=True)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    selection = parser.add_mutually_exclusive_group(required=True)
    selection.add_argument("--setup", action="store_true")
    selection.add_argument("--round", type=int, choices=(1, 2))
    args = parser.parse_args()
    repo = Path(__file__).resolve().parents[1]
    if args.setup:
        return _run_setup(repo)
    return _run_round(repo, args.round)


if __name__ == "__main__":
    raise SystemExit(main())
