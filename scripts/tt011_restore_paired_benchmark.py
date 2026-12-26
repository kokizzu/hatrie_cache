#!/usr/bin/env python3
"""Retain the TT-011 paired protocol for review. Schedule 002 is closed."""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import shutil
import statistics
import subprocess
import tarfile
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path

from optimization_go_test_runner import read_proc_stat_cpu_times, select_least_busy_cpu
from t_u50_benchmark_gate import inspect_host_gate


PAIR_COUNT = 10
BENCHTIME = "2s"
BENCHMARKS = (
    ("default", "^BenchmarkTT011RestoreDefault$"),
    ("point-in-time", "^BenchmarkTT011RestorePointInTime$"),
)
SOURCE_FILES = (
    "hat/hatBackup/reports.go",
    "hat/hatCache/backup_partition_restore.go",
    "hat/hatCache/backup_point_in_time_restore.go",
    "hat/hatCache/backup_restore.go",
    "hat/hatCache/backup_partition_restore_test.go",
    "hat/hatCache/tt011_restore_benchmark_test.go",
    "hat/hatCache/tt011_restore_pit_benchmark_test.go",
)


@dataclass(frozen=True)
class Measurement:
    pair: int
    case: str
    variant: str
    ns_per_op: float
    bytes_per_op: int
    allocs_per_op: int


def build_pair_schedule(pair_count: int) -> list[tuple[int, str, str]]:
    """Return per-workload baseline/candidate runs with alternating arm order."""
    if pair_count < 1:
        raise ValueError("pair_count must be positive")

    schedule: list[tuple[int, str, str]] = []
    for pair in range(1, pair_count + 1):
        arms = ("baseline", "candidate") if pair % 2 else ("candidate", "baseline")
        for case, _ in BENCHMARKS:
            for variant in arms:
                schedule.append((pair, case, variant))
    return schedule


def build_runner_command(benchmark: str) -> list[str]:
    """Build one fixed-work Go benchmark invocation."""
    return [
        "go",
        "test",
        "-run",
        "^$",
        "-bench",
        benchmark,
        "-benchmem",
        f"-benchtime={BENCHTIME}",
        "-count=1",
        "-cpu=1",
        "./hat/hatCache",
    ]


def build_warmup_command() -> list[str]:
    """Compile and start the test binary without running a measured benchmark."""
    return [
        "go",
        "test",
        "-run",
        "^$",
        "-bench",
        "^$",
        "-count=1",
        "-cpu=1",
        "./hat/hatCache",
    ]


def warm_workspaces(workspaces: dict[str, Path], private_temp: Path) -> None:
    """Build each source arm before taking the measurement host gate."""
    for variant, workspace in workspaces.items():
        environment = os.environ.copy()
        environment["GOMAXPROCS"] = "1"
        environment["GOCACHE"] = str(private_temp / "gocache")
        environment["GOTMPDIR"] = str(private_temp)
        environment["TMPDIR"] = str(private_temp)
        environment["GOWORK"] = "off"
        started = time.monotonic()
        result = subprocess.run(
            build_warmup_command(),
            cwd=workspace,
            env=environment,
            capture_output=True,
            check=False,
            text=True,
        )
        elapsed = time.monotonic() - started
        if result.returncode:
            print(result.stdout, end="")
            print(result.stderr, end="")
            raise RuntimeError(
                f"warmup failed variant={variant} exit={result.returncode} "
                f"wall_seconds={elapsed:.3f}"
            )
        print(f"warmup variant={variant} wall_seconds={elapsed:.3f}", flush=True)


def parse_benchmark_output(output: str, benchmark_name: str) -> tuple[float, int, int]:
    """Extract ns/op, B/op, and allocs/op for one Go benchmark result."""
    pattern = re.compile(
        rf"^{re.escape(benchmark_name)}-\d+\s+\d+\s+([\d.]+)\s+ns/op\s+"
        rf"(\d+)\s+B/op\s+(\d+)\s+allocs/op\s*$"
    )
    for line in output.splitlines():
        match = pattern.match(line.strip())
        if match:
            return float(match.group(1)), int(match.group(2)), int(match.group(3))
    raise ValueError(f"missing complete benchmark result for {benchmark_name}")


def summarize_pairs(
    measurements: list[Measurement], pair_count: int
) -> dict[str, dict[str, float | int]]:
    """Summarize paired candidate/baseline ratios without choosing a winner."""
    by_key = {(item.pair, item.case, item.variant): item for item in measurements}
    summary: dict[str, dict[str, float | int]] = {}
    for case, _ in BENCHMARKS:
        ratios: list[float] = []
        baseline_bytes: list[int] = []
        candidate_bytes: list[int] = []
        baseline_allocs: list[int] = []
        candidate_allocs: list[int] = []
        for pair in range(1, pair_count + 1):
            baseline = by_key[(pair, case, "baseline")]
            candidate = by_key[(pair, case, "candidate")]
            ratios.append(candidate.ns_per_op / baseline.ns_per_op)
            baseline_bytes.append(baseline.bytes_per_op)
            candidate_bytes.append(candidate.bytes_per_op)
            baseline_allocs.append(baseline.allocs_per_op)
            candidate_allocs.append(candidate.allocs_per_op)
        median_ratio = statistics.median(ratios)
        median_baseline_bytes = statistics.median(baseline_bytes)
        median_candidate_bytes = statistics.median(candidate_bytes)
        median_baseline_allocs = statistics.median(baseline_allocs)
        median_candidate_allocs = statistics.median(candidate_allocs)
        summary[case] = {
            "median_ns_ratio": round(median_ratio, 6),
            "pairs_within_10pct": sum(0.9 <= ratio <= 1.1 for ratio in ratios),
            "median_baseline_bytes_per_op": median_baseline_bytes,
            "median_candidate_bytes_per_op": median_candidate_bytes,
            "median_baseline_allocs_per_op": median_baseline_allocs,
            "median_candidate_allocs_per_op": median_candidate_allocs,
        }
    return summary


def evaluate_aa_calibration(
    measurements: list[Measurement], pair_count: int
) -> tuple[bool, dict[str, dict[str, float | int]]]:
    """Apply the preregistered stability limits to identical-source A/A arms."""
    expected = {
        (pair, case, variant)
        for pair in range(1, pair_count + 1)
        for case, _ in BENCHMARKS
        for variant in ("baseline", "candidate")
    }
    actual = [(item.pair, item.case, item.variant) for item in measurements]
    if len(actual) != len(set(actual)) or set(actual) != expected:
        return False, {}

    summaries = summarize_pairs(measurements, pair_count)
    required_pairs = math.ceil(pair_count * 0.8)
    accepted = True
    for summary in summaries.values():
        median_ratio = float(summary["median_ns_ratio"])
        accepted = accepted and 0.95 <= median_ratio <= 1.05
        accepted = accepted and int(summary["pairs_within_10pct"]) >= required_pairs
        accepted = accepted and (
            summary["median_baseline_bytes_per_op"]
            == summary["median_candidate_bytes_per_op"]
        )
        accepted = accepted and (
            summary["median_baseline_allocs_per_op"]
            == summary["median_candidate_allocs_per_op"]
        )
    return accepted, summaries


def archive_primary(repo: Path, destination: Path) -> None:
    destination.mkdir(parents=True)
    archive_path = destination.parent / f"{destination.name}.tar"
    with archive_path.open("wb") as archive_file:
        subprocess.run(
            ["git", "archive", "HEAD"], cwd=repo, stdout=archive_file, check=True
        )
    try:
        with tarfile.open(archive_path, "r:") as archive:
            archive.extractall(destination, filter="data")
    finally:
        archive_path.unlink(missing_ok=True)


def overlay_candidate_sources(repo: Path, destination: Path) -> None:
    for relative_path in SOURCE_FILES:
        source = repo / relative_path
        if not source.is_file():
            raise FileNotFoundError(f"candidate source is missing: {relative_path}")
        target = destination / relative_path
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, target)


def inspect_current_host() -> tuple[object, tuple[str, ...]]:
    loadavg = Path("/proc/loadavg").read_text(encoding="utf-8")
    cpus = int(subprocess.run(["nproc"], check=True, capture_output=True, text=True).stdout)
    return inspect_host_gate(loadavg, cpus)


def pin_to_least_busy_cpu() -> tuple[int | None, str]:
    if not hasattr(os, "sched_getaffinity") or not hasattr(os, "sched_setaffinity"):
        return None, "affinity-unavailable"
    allowed = sorted(os.sched_getaffinity(0))
    if not allowed:
        return None, "no-allowed-cpus"
    before = read_proc_stat_cpu_times()
    time.sleep(0.25)
    after = read_proc_stat_cpu_times()
    cpu, method = select_least_busy_cpu(allowed, before, after)
    return cpu, method


def run_benchmark(
    workspace: Path,
    benchmark: str,
    private_temp: Path,
    pair: int,
    case: str,
    variant: str,
    pinned_cpu: int | None,
) -> Measurement:
    environment = os.environ.copy()
    environment["GOMAXPROCS"] = "1"
    environment["GOCACHE"] = str(private_temp / "gocache")
    environment["GOTMPDIR"] = str(private_temp)
    environment["TMPDIR"] = str(private_temp)
    environment["GOWORK"] = "off"
    started = time.monotonic()
    result = subprocess.run(
        build_runner_command(benchmark),
        cwd=workspace,
        env=environment,
        capture_output=True,
        check=False,
        text=True,
        preexec_fn=(
            (lambda: os.sched_setaffinity(0, {pinned_cpu}))
            if pinned_cpu is not None
            else None
        ),
    )
    elapsed = time.monotonic() - started
    if result.returncode:
        print(result.stdout, end="")
        print(result.stderr, end="")
        raise RuntimeError(
            f"benchmark failed pair={pair} case={case} variant={variant} "
            f"exit={result.returncode} wall_seconds={elapsed:.3f}"
        )
    ns_per_op, bytes_per_op, allocs_per_op = parse_benchmark_output(
        result.stdout, benchmark.removeprefix("^").removesuffix("$")
    )
    print(
        f"sample pair={pair:02d} case={case} variant={variant} "
        f"ns_op={ns_per_op:g} bytes_op={bytes_per_op} allocs_op={allocs_per_op} "
        f"wall_seconds={elapsed:.3f}",
        flush=True,
    )
    return Measurement(pair, case, variant, ns_per_op, bytes_per_op, allocs_per_op)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=("aa", "compare"), required=True)
    parser.parse_args()
    print("schedule=002 closed reason=snapshot_error_precedence_CP4209 runner_not_invoked")
    return 3


def run_protocol(args: argparse.Namespace) -> int:
    repo = Path(__file__).resolve().parents[1]
    try:
        initial_sample, initial_failures = inspect_current_host()
    except (OSError, subprocess.CalledProcessError, ValueError) as error:
        print(f"host_gate=error reason={error}; runner_not_invoked")
        return 2
    if initial_failures:
        print(
            f"host_gate=defer phase=prewarm load={initial_sample.load_text} "
            f"runnable={initial_sample.runnable} cpus={initial_sample.cpus} "
            f"failed={','.join(initial_failures)}; runner_not_invoked"
        )
        return 2
    print(
        f"host_gate=pass phase=prewarm load={initial_sample.load_text} "
        f"runnable={initial_sample.runnable} cpus={initial_sample.cpus} limit=8/8",
        flush=True,
    )

    measurements: list[Measurement] = []
    with tempfile.TemporaryDirectory(prefix="hatrie-tt011-paired-", dir="/tmp") as scratch:
        private_temp = Path(scratch)
        baseline_workspace = private_temp / "baseline"
        candidate_workspace = private_temp / "candidate"
        archive_primary(repo, baseline_workspace)
        archive_primary(repo, candidate_workspace)
        if args.mode == "compare":
            overlay_candidate_sources(repo, candidate_workspace)

        workspaces = {
            "baseline": baseline_workspace,
            "candidate": candidate_workspace,
        }
        try:
            warm_workspaces(workspaces, private_temp)
        except (OSError, RuntimeError, subprocess.CalledProcessError) as error:
            print(f"warmup=error reason={error}; runner_not_invoked")
            return 2

        try:
            pinned_cpu, pin_method = pin_to_least_busy_cpu()
        except OSError as error:
            print(f"cpu_pin=error reason={error}; runner_not_invoked")
            return 2
        print(f"cpu_pin={pinned_cpu if pinned_cpu is not None else 'none'} method={pin_method}")

        try:
            host_sample, failures = inspect_current_host()
        except (OSError, subprocess.CalledProcessError, ValueError) as error:
            print(f"host_gate=error phase=post-warmup reason={error}; runner_not_invoked")
            return 2
        if failures:
            print(
                f"host_gate=defer phase=post-warmup load={host_sample.load_text} "
                f"runnable={host_sample.runnable} cpus={host_sample.cpus} "
                f"failed={','.join(failures)}; runner_not_invoked"
            )
            return 2
        print(
            f"host_gate=pass phase=post-warmup load={host_sample.load_text} "
            f"runnable={host_sample.runnable} cpus={host_sample.cpus} limit=8/8",
            flush=True,
        )

        for pair, case, variant in build_pair_schedule(PAIR_COUNT):
            benchmark = dict(BENCHMARKS)[case]
            workspace = baseline_workspace if variant == "baseline" else candidate_workspace
            measurements.append(
                run_benchmark(
                    workspace,
                    benchmark,
                    private_temp,
                    pair,
                    case,
                    variant,
                    pinned_cpu,
                )
            )

    if args.mode == "aa":
        accepted, summaries = evaluate_aa_calibration(measurements, PAIR_COUNT)
        print(f"aa_summary={json.dumps(summaries, sort_keys=True)}")
        print(f"aa_calibration={'pass' if accepted else 'fail'}")
        return 0 if accepted else 1

    summaries = summarize_pairs(measurements, PAIR_COUNT)
    print(f"candidate_summary={json.dumps(summaries, sort_keys=True)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
