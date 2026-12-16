#!/usr/bin/env python3
"""Run gated current-source A/A measurements for the RPD-011 workload."""

from __future__ import annotations

import json
import os
import re
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import datetime
from pathlib import Path


CELLS = (1, 16, 64)
SAMPLES_PER_GROUP = 8
TOTAL_SAMPLES = SAMPLES_PER_GROUP * 2
MAX_SPREAD_PERCENT = 5.0
MAX_LOAD = 8.0
MAX_RUNNABLE = 8
EXPECTED_CPUS = 32
BENCHMARK_LINE = re.compile(
    r"^BenchmarkRemotePartCacheRPD011MultiVictimEviction/victims=(1|16|64)"
    r"(?:-\d+)?\s+\d+\s+([0-9.]+)\s+ns/op\s+([0-9.]+)\s+B/op"
    r"\s+([0-9.]+)\s+allocs/op\s*$"
)


def evaluate_host_gate(loadavg_text: str, cpu_count: int, affinity_count: int) -> dict[str, object]:
    fields = loadavg_text.split()
    if len(fields) < 4:
        raise ValueError("/proc/loadavg did not contain load averages and runnable count")
    loads = [float(value) for value in fields[:3]]
    runnable = int(fields[3].split("/", 1)[0])
    failures = []
    if cpu_count != EXPECTED_CPUS or affinity_count != EXPECTED_CPUS:
        failures.append(
            f"expected 32 CPUs and 32 allowed CPUs, got {cpu_count}/{affinity_count}"
        )
    for window, load in zip(("load1", "load5", "load15"), loads):
        if load > MAX_LOAD:
            failures.append(f"{window}={load:.2f} exceeds {MAX_LOAD:.2f}")
    if runnable > MAX_RUNNABLE:
        failures.append(f"runnable={runnable} exceeds {MAX_RUNNABLE}")
    return {
        "sampled_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "cpu_count": cpu_count,
        "affinity_count": affinity_count,
        "load1": loads[0],
        "load5": loads[1],
        "load15": loads[2],
        "runnable": runnable,
        "eligible": not failures,
        "failures": failures,
    }


def parse_samples(output: str) -> dict[int, list[dict[str, float]]]:
    samples = {cell: [] for cell in CELLS}
    for line in output.splitlines():
        match = BENCHMARK_LINE.match(line.strip())
        if not match:
            continue
        cell, ns_per_op, bytes_per_op, allocs_per_op = match.groups()
        samples[int(cell)].append(
            {
                "ns_per_op": float(ns_per_op),
                "bytes_per_op": float(bytes_per_op),
                "allocs_per_op": float(allocs_per_op),
            }
        )
    return samples


def spread_percent(samples: list[dict[str, float]]) -> float | None:
    values = [sample["ns_per_op"] for sample in samples]
    if not values or min(values) <= 0:
        return None
    return (max(values) - min(values)) * 100.0 / min(values)


def summarize_cell(samples: list[dict[str, float]]) -> dict[str, object]:
    issues = []
    if len(samples) != TOTAL_SAMPLES:
        issues.append(f"expected {TOTAL_SAMPLES} samples, got {len(samples)}")
    first = samples[:SAMPLES_PER_GROUP]
    second = samples[SAMPLES_PER_GROUP:TOTAL_SAMPLES]
    first_spread = spread_percent(first)
    second_spread = spread_percent(second)
    first_median = statistics.median(sample["ns_per_op"] for sample in first) if first else None
    second_median = statistics.median(sample["ns_per_op"] for sample in second) if second else None
    median_difference = None
    if first_median is not None and second_median is not None:
        denominator = min(first_median, second_median)
        median_difference = (
            abs(first_median - second_median) * 100.0 / denominator
            if denominator > 0
            else None
        )
    resources = {
        (sample["bytes_per_op"], sample["allocs_per_op"])
        for sample in samples
    }
    if len(resources) != 1:
        issues.append("B/op or allocs/op differs across unchanged-source samples")
    for group, spread in (("first", first_spread), ("second", second_spread)):
        if spread is None:
            issues.append(f"{group} eight-sample spread is unavailable")
        elif spread > MAX_SPREAD_PERCENT:
            issues.append(f"{group} eight-sample spread is {spread:.2f}%")
    if median_difference is None:
        issues.append("A/A group median difference is unavailable")
    elif median_difference > MAX_SPREAD_PERCENT:
        issues.append(f"A/A group median difference is {median_difference:.2f}%")
    resource = next(iter(resources)) if len(resources) == 1 else None
    return {
        "sample_count": len(samples),
        "samples": samples,
        "samples_ns_per_op": [sample["ns_per_op"] for sample in samples],
        "first_group_median_ns_per_op": first_median,
        "second_group_median_ns_per_op": second_median,
        "first_group_spread_percent": first_spread,
        "second_group_spread_percent": second_spread,
        "group_median_difference_percent": median_difference,
        "bytes_per_op": resource[0] if resource else None,
        "allocs_per_op": resource[1] if resource else None,
        "stable": not issues,
        "issues": issues,
    }


def _read_host_gate() -> dict[str, object]:
    affinity_count = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else 0
    return evaluate_host_gate(
        Path("/proc/loadavg").read_text(encoding="ascii"),
        os.cpu_count() or 0,
        affinity_count,
    )


def _run() -> tuple[dict[str, object], str, int, float, bool]:
    repo = Path(__file__).resolve().parents[1]
    runner = repo / "scripts" / "optimization_go_test_runner.py"
    with tempfile.TemporaryDirectory(prefix="hatrie-rpd011-bench.", dir="/tmp") as scratch:
        scratch_path = Path(scratch)
        evidence = scratch_path / "evidence"
        command = [
            sys.executable,
            "-B",
            str(runner),
            "--mode",
            "benchmark",
            "--package",
            "./hat/hatStorage",
            "--bench",
            "^BenchmarkRemotePartCacheRPD011MultiVictimEviction$",
            "--benchtime",
            "200ms",
            "--count",
            str(TOTAL_SAMPLES),
            "--cpu",
            "1",
            "--gomaxprocs",
            "1",
            "--pin-one-cpu",
            "--evidence",
            str(evidence),
        ]
        started = time.monotonic()
        result = subprocess.run(
            command,
            cwd=repo,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            check=False,
        )
        elapsed = time.monotonic() - started
        output = result.stdout
        runner_scratch_removed = "scratch_removed=True" in output
    return _read_host_gate(), output, result.returncode, elapsed, runner_scratch_removed and not scratch_path.exists()


def main() -> int:
    try:
        host_gate = _read_host_gate()
    except (OSError, ValueError) as error:
        print(json.dumps({"status": "host_gate_error", "error": str(error)}, indent=2))
        return 2
    if not host_gate["eligible"]:
        print(json.dumps({"status": "host_gate_failed", "host_gate": host_gate}, indent=2))
        return 2

    try:
        second_gate, output, command_exit, elapsed, scratch_removed = _run()
    except (OSError, subprocess.SubprocessError) as error:
        print(json.dumps({"status": "runner_error", "host_gate": host_gate, "error": str(error)}, indent=2))
        return 2
    samples = parse_samples(output)
    cells = {str(cell): summarize_cell(samples[cell]) for cell in CELLS}
    stable = (
        command_exit == 0
        and second_gate["eligible"]
        and scratch_removed
        and all(cell["stable"] for cell in cells.values())
    )
    result = {
        "status": "stable_current_source_aa" if stable else "closed_before_candidate_timing",
        "candidate_timing_allowed": stable,
        "host_gate_before_run": host_gate,
        "host_gate_after_run": second_gate,
        "command_exit": command_exit,
        "elapsed_seconds": round(elapsed, 3),
        "task_and_runner_scratch_removed": scratch_removed,
        "runner_metadata": {
            line.split("=", 1)[0]: line.split("=", 1)[1]
            for line in output.splitlines()
            if line.startswith(("pinned_cpu=", "cpu_pin_selection=", "scratch_removed="))
        },
        "cells": cells,
    }
    if not stable:
        tail = output.splitlines()[-30:]
        result["runner_output_tail"] = "\n".join(
            "evidence=<private /tmp>" if line.startswith("evidence=") else line
            for line in tail
        )
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0 if stable else 1


if __name__ == "__main__":
    raise SystemExit(main())
