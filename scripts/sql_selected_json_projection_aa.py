#!/usr/bin/env python3
"""Run and evaluate the preregistered SQL selected-JSON AA-003 control."""

from __future__ import annotations

import glob
import json
import math
import os
import re
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path


SCHEDULE_ID = "PREREG-SQL-JSON-SELECTED-STRUCTURAL-SCAN-AA-003"
HOST_LIMIT = 8
EXPECTED_CPU_COUNT = 32
BENCHTIME = "2s"
SAMPLE_COUNT = 10
WINDOW_SIZE = 5
BENCHMARK = "^BenchmarkSQLSelectedJSONProjection$"
PACKAGE = "./hat/hatCache"
EVIDENCE_DIR = "recovery-artifacts/sql-selected-fields-20261209"
WORKLOADS = (
    "selected_batch",
    "all_fields_batch",
    "selected_query",
    "all_fields_query",
)
OWNED_TEMP_GLOBS = (
    "/tmp/hatrie-sql-in-*",
    "/tmp/hatrie-go-test-values.*",
)
BENCHMARK_LINE = re.compile(
    r"^BenchmarkSQLSelectedJSONProjection/(?P<workload>[a-z_]+)\s+"
    r"(?P<iterations>[0-9]+)\s+"
    r"(?P<ns_op>[0-9]+(?:\.[0-9]+)?) ns/op\s+"
    r"(?P<bytes_op>[0-9]+(?:\.[0-9]+)?) B/op\s+"
    r"(?P<allocs_op>[0-9]+(?:\.[0-9]+)?) allocs/op$"
)


def parse_loadavg(contents: str) -> tuple[float, int]:
    """Return load1 and runnable task count from Linux /proc/loadavg text."""
    fields = contents.split()
    if len(fields) < 4:
        raise ValueError("load average sample has fewer than four fields")
    try:
        load1 = float(fields[0])
        runnable_text = fields[3].split("/", 1)[0]
        runnable = int(runnable_text)
    except (ValueError, IndexError) as error:
        raise ValueError("malformed /proc/loadavg sample") from error
    if not math.isfinite(load1) or load1 < 0 or runnable < 0:
        raise ValueError("invalid load1 or runnable task count")
    return load1, runnable


def host_gate_eligible(
    sample: tuple[float, int],
    limit: int = HOST_LIMIT,
    allowed_cpu_count: int = EXPECTED_CPU_COUNT,
) -> bool:
    """Apply the registered load1 and runnable-task host limits."""
    load1, runnable = sample
    return (
        allowed_cpu_count == EXPECTED_CPU_COUNT
        and load1 <= limit
        and runnable <= limit
    )


def build_runner_command(repo: Path) -> list[str]:
    """Build the fixed AA-003 command; do not accept schedule overrides."""
    return [
        sys.executable,
        "-B",
        str(repo / "scripts" / "optimization_go_test_runner.py"),
        "--mode",
        "benchmark",
        "--package",
        PACKAGE,
        "--bench",
        BENCHMARK,
        "--benchtime",
        BENCHTIME,
        "--count",
        str(SAMPLE_COUNT),
        "--cpu",
        "1",
        "--gomaxprocs",
        "1",
        "--pin-one-cpu",
        "--verbose",
        "--evidence",
        EVIDENCE_DIR,
    ]


def parse_benchmark_output(output: str) -> dict[str, list[dict[str, int | float]]]:
    """Parse and validate the four ten-sample benchmark series."""
    samples: dict[str, list[dict[str, int | float]]] = {name: [] for name in WORKLOADS}
    matched_rows = 0
    for line in output.splitlines():
        match = BENCHMARK_LINE.match(line.strip())
        if match is None:
            if line.startswith("BenchmarkSQLSelectedJSONProjection/"):
                raise ValueError(f"unrecognized benchmark sample: {line.strip()}")
            continue
        values = match.groupdict()
        workload = values["workload"]
        if workload not in samples:
            raise ValueError(f"unexpected workload: {workload}")
        samples[workload].append(
            {
                "iterations": int(values["iterations"]),
                "ns_op": float(values["ns_op"]),
                "bytes_op": float(values["bytes_op"]),
                "allocs_op": float(values["allocs_op"]),
            }
        )
        matched_rows += 1
    if matched_rows != len(WORKLOADS) * SAMPLE_COUNT:
        raise ValueError(
            f"parsed {matched_rows} benchmark samples, want {len(WORKLOADS) * SAMPLE_COUNT}"
        )
    for workload, rows in samples.items():
        if len(rows) != SAMPLE_COUNT:
            raise ValueError(f"{workload} has {len(rows)} samples, want {SAMPLE_COUNT}")
    return samples


def _spread(values: list[float]) -> float:
    median = statistics.median(values)
    if median <= 0:
        raise ValueError("benchmark sample median must be positive")
    return (max(values) - min(values)) / median


def evaluate_samples(
    samples: dict[str, list[dict[str, int | float]]],
) -> dict[str, object]:
    """Apply per-window, cross-window, and exact resource gates."""
    if set(samples) != set(WORKLOADS):
        raise ValueError("benchmark workload set does not match the preregistered four cells")
    result: dict[str, object] = {"stable": True, "workloads": {}, "failures": []}
    workload_results: dict[str, dict[str, object]] = {}
    failures: list[str] = []
    for workload in WORKLOADS:
        rows = samples[workload]
        if len(rows) != SAMPLE_COUNT:
            raise ValueError(f"{workload} has {len(rows)} samples, want {SAMPLE_COUNT}")
        ns_values = [float(row["ns_op"]) for row in rows]
        first = ns_values[:WINDOW_SIZE]
        second = ns_values[WINDOW_SIZE:]
        first_median = statistics.median(first)
        second_median = statistics.median(second)
        first_spread = _spread(first)
        second_spread = _spread(second)
        window_median_spread = _spread([first_median, second_median])
        resources = {(row["bytes_op"], row["allocs_op"]) for row in rows}
        resource_stable = len(resources) == 1
        workload_results[workload] = {
            "sample_count": len(rows),
            "ns_op": ns_values,
            "bytes_op": [row["bytes_op"] for row in rows],
            "allocs_op": [row["allocs_op"] for row in rows],
            "first_window_median_ns_op": first_median,
            "second_window_median_ns_op": second_median,
            "first_window_spread": first_spread,
            "second_window_spread": second_spread,
            "window_median_spread": window_median_spread,
            "resources_stable": resource_stable,
        }
        if first_spread > 0.05:
            failures.append(f"{workload} first window spread {first_spread:.2%} exceeds 5%")
        if second_spread > 0.05:
            failures.append(f"{workload} second window spread {second_spread:.2%} exceeds 5%")
        if window_median_spread > 0.05:
            failures.append(
                f"{workload} window median spread {window_median_spread:.2%} exceeds 5%"
            )
        if not resource_stable:
            failures.append(
                f"{workload} resource counts (bytes/op or allocations/op) changed across samples"
            )
    result["workloads"] = workload_results
    result["failures"] = failures
    result["stable"] = not failures
    return result


def _parse_runner_metadata(output: str) -> dict[str, str]:
    metadata: dict[str, str] = {}
    for line in output.splitlines():
        key, separator, value = line.partition("=")
        if separator and key in {
            "command_exit",
            "pinned_cpu",
            "cpu_pin_selection",
            "evidence",
            "scratch_removed",
        }:
            metadata[key] = value
    return metadata


def _runner_test_output(output: str) -> str:
    marker = "--- output ---\n"
    marker_offset = output.rfind(marker)
    if marker_offset < 0:
        raise ValueError("isolated runner omitted its Go test output section")
    return output[marker_offset + len(marker) :]


def _temp_paths() -> set[str]:
    return {path for pattern in OWNED_TEMP_GLOBS for path in glob.glob(pattern)}


def _run_temp_audit(repo: Path) -> dict[str, object]:
    result = subprocess.run(
        ["make", "-s", "optimization-tmp-current-status"],
        cwd=repo,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    if result.returncode != 0:
        return {"exit_code": result.returncode, "parse_error": result.stderr[-1000:]}
    try:
        inventory = json.loads(result.stdout)
    except json.JSONDecodeError as error:
        return {
            "exit_code": result.returncode,
            "parse_error": str(error),
            "stdout_tail": result.stdout[-1000:],
        }
    return inventory


def _write_report(repo: Path, report: dict[str, object]) -> str:
    evidence_dir = repo / EVIDENCE_DIR
    evidence_dir.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    report_path = evidence_dir / f"aa-003-analysis-{timestamp}.json"
    with report_path.open("x", encoding="utf-8") as report_file:
        json.dump(report, report_file, indent=2, sort_keys=True)
        report_file.write("\n")
    return str(report_path.relative_to(repo))


def fixed_schedule_override_errors() -> list[str]:
    expected = {
        "SQL_JSON_HOST_LIMIT": str(HOST_LIMIT),
        "SQL_JSON_BENCHTIME": BENCHTIME,
        "SQL_JSON_BENCH_COUNT": str(SAMPLE_COUNT),
    }
    return [
        f"{name}={os.environ[name]!r} conflicts with preregistered value {value!r}"
        for name, value in expected.items()
        if name in os.environ and os.environ[name] != value
    ]


def main() -> int:
    repo = Path(__file__).resolve().parents[1]
    override_errors = fixed_schedule_override_errors()
    if override_errors:
        for error in override_errors:
            print(f"schedule_error={error}", file=sys.stderr)
        return 2
    try:
        host_sample = parse_loadavg(Path("/proc/loadavg").read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        print(f"host_gate_error={error}", file=sys.stderr)
        return 2
    host_report = {
        "load1": host_sample[0],
        "runnable": host_sample[1],
        "limit": HOST_LIMIT,
        "allowed_cpu_count": len(os.sched_getaffinity(0))
        if hasattr(os, "sched_getaffinity")
        else None,
    }
    started = time.monotonic()
    existing_temp_paths = _temp_paths()
    report: dict[str, object] = {
        "schedule_id": SCHEDULE_ID,
        "started_utc": datetime.now(timezone.utc).isoformat(),
        "host_gate": host_report,
    }
    if not host_gate_eligible(
        host_sample,
        allowed_cpu_count=host_report["allowed_cpu_count"] or 0,
    ):
        report["status"] = "host-gate-skip"
        report["runner_invoked"] = False
        audit = _run_temp_audit(repo)
        new_temp_paths = sorted(_temp_paths() - existing_temp_paths)
        report["temp_audit"] = audit
        report["new_owned_temp_paths"] = new_temp_paths
        report["elapsed_seconds"] = time.monotonic() - started
        report_path = _write_report(repo, report)
        print(
            f"host_gate=skip load1={host_sample[0]:g} runnable={host_sample[1]} "
            f"limit={HOST_LIMIT}/{HOST_LIMIT} runner_not_invoked=true"
        )
        print(f"temp_audit_total={audit.get('total', 'unknown')}")
        print(f"new_owned_temp_paths={new_temp_paths}")
        print(f"evidence={report_path}")
        audit_valid = isinstance(audit.get("total"), int) and isinstance(
            audit.get("remaining"), list
        )
        return 0 if audit_valid and not new_temp_paths else 2

    print(
        f"host_gate=pass load1={host_sample[0]:g} runnable={host_sample[1]} "
        f"limit={HOST_LIMIT}/{HOST_LIMIT}"
    )
    command = build_runner_command(repo)
    runner_started = time.monotonic()
    runner = subprocess.run(
        command,
        cwd=repo,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        check=False,
    )
    runner_elapsed = time.monotonic() - runner_started
    print(runner.stdout, end="" if runner.stdout.endswith("\n") else "\n")
    audit = _run_temp_audit(repo)
    new_temp_paths = sorted(_temp_paths() - existing_temp_paths)
    metadata = _parse_runner_metadata(runner.stdout)
    report["command"] = command
    report["runner"] = {
        "exit_code": runner.returncode,
        "elapsed_seconds": runner_elapsed,
        **metadata,
    }
    report["temp_audit"] = audit
    report["new_owned_temp_paths"] = new_temp_paths
    report["elapsed_seconds"] = time.monotonic() - started
    audit_valid = isinstance(audit.get("total"), int) and isinstance(
        audit.get("remaining"), list
    )
    cleanup_ok = (
        metadata.get("scratch_removed") == "True"
        and not new_temp_paths
        and audit_valid
    )
    if runner.returncode != 0:
        report["status"] = "runner-failed"
        report_path = _write_report(repo, report)
        print(f"benchmark_status=runner-failed evidence={report_path}")
        return runner.returncode or 1
    try:
        benchmark_output = _runner_test_output(runner.stdout)
        if "PASS" not in benchmark_output:
            raise ValueError("Go test output lacks PASS")
        samples = parse_benchmark_output(benchmark_output)
        evaluation = evaluate_samples(samples)
        selection_ok = (
            metadata.get("pinned_cpu", "none").isdigit()
            and metadata.get("cpu_pin_selection") == "least-busy-sample"
        )
        if not selection_ok:
            evaluation["failures"].append("runner did not select and pin the least-busy CPU")
            evaluation["stable"] = False
        report["evaluation"] = evaluation
        report["status"] = "stable" if evaluation["stable"] else "closed-unstable"
    except ValueError as error:
        report["status"] = "invalid-run-output"
        report["output_error"] = str(error)
        report_path = _write_report(repo, report)
        print(f"benchmark_status=invalid-run-output error={error} evidence={report_path}")
        return 2
    report_path = _write_report(repo, report)
    print(f"temp_audit_total={audit.get('total', 'unknown')}")
    print(f"new_owned_temp_paths={new_temp_paths}")
    print(f"cleanup_ok={cleanup_ok}")
    print(f"benchmark_status={report['status']}")
    print(f"evidence={report_path}")
    if not cleanup_ok:
        return 2
    return 0 if report["status"] == "stable" else 1


if __name__ == "__main__":
    raise SystemExit(main())
