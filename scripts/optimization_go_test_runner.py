#!/usr/bin/env python3
"""Run a focused Go test or benchmark with disposable build and temp state."""

from __future__ import annotations

import argparse
import os
import subprocess
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path


def parse_proc_stat_cpu_times(contents: str) -> dict[int, tuple[int, int]]:
    """Return per-CPU (total, idle-plus-iowait) counters from /proc/stat."""
    counters: dict[int, tuple[int, int]] = {}
    for line in contents.splitlines():
        fields = line.split()
        if not fields or not fields[0].startswith("cpu"):
            continue
        cpu_number = fields[0][3:]
        if not cpu_number.isdigit() or len(fields) < 5:
            continue
        try:
            values = [int(value) for value in fields[1:]]
        except ValueError:
            continue
        if len(values) < 4:
            continue
        total = sum(values[:8])
        idle = values[3] + (values[4] if len(values) > 4 else 0)
        if total >= idle:
            counters[int(cpu_number)] = (total, idle)
    return counters


def select_least_busy_cpu(
    allowed_cpus: list[int] | tuple[int, ...] | set[int],
    before: dict[int, tuple[int, int]],
    after: dict[int, tuple[int, int]],
) -> tuple[int, str]:
    """Choose the least busy allowed CPU from a pair of /proc/stat samples."""
    cpus = sorted(set(allowed_cpus))
    if not cpus:
        raise ValueError("no allowed CPUs")

    samples: list[tuple[float, int]] = []
    for cpu in cpus:
        previous = before.get(cpu)
        current = after.get(cpu)
        if previous is None or current is None:
            continue
        total_delta = current[0] - previous[0]
        idle_delta = current[1] - previous[1]
        if total_delta <= 0 or idle_delta < 0 or idle_delta > total_delta:
            continue
        busy_fraction = (total_delta - idle_delta) / total_delta
        samples.append((busy_fraction, cpu))

    if not samples:
        return cpus[0], "first-allowed-fallback"
    return min(samples)[1], "least-busy-sample"


def format_evidence_path(log_path: Path, repo: Path) -> str:
    """Prefer a checkout-relative evidence path, retaining external paths."""
    try:
        return str(log_path.relative_to(repo))
    except ValueError:
        return str(log_path)


def read_proc_stat_cpu_times() -> dict[int, tuple[int, int]]:
    try:
        return parse_proc_stat_cpu_times(Path("/proc/stat").read_text(encoding="utf-8"))
    except OSError:
        return {}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=("test", "benchmark"), required=True)
    parser.add_argument("--package", required=True)
    parser.add_argument("--run", default="^$")
    parser.add_argument("--bench", default="^$")
    parser.add_argument("--benchtime", default="1s")
    parser.add_argument("--count", type=int, default=1)
    parser.add_argument("--cpu")
    parser.add_argument("--gomaxprocs", type=int)
    parser.add_argument("--pin-one-cpu", action="store_true")
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument("--evidence", required=True)
    args = parser.parse_args()

    pinned_cpu = None
    cpu_pin_selection = None
    host_cpu_limit = None
    if args.pin_one_cpu:
        if not hasattr(os, "sched_getaffinity") or not hasattr(os, "sched_setaffinity"):
            parser.error("--pin-one-cpu requires OS CPU-affinity support")
        allowed_cpus = sorted(os.sched_getaffinity(0))
        if not allowed_cpus:
            parser.error("--pin-one-cpu found no allowed CPUs")
        host_cpu_limit = len(allowed_cpus)
        before = read_proc_stat_cpu_times()
        time.sleep(0.25)
        after = read_proc_stat_cpu_times()
        pinned_cpu, cpu_pin_selection = select_least_busy_cpu(allowed_cpus, before, after)
        try:
            os.sched_setaffinity(0, {pinned_cpu})
        except OSError as error:
            parser.error(f"--pin-one-cpu could not pin the runner: {error}")

    repo = Path(__file__).resolve().parents[1]
    evidence_dir = repo / args.evidence
    evidence_dir.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    log_path = evidence_dir / f"{args.mode}-{timestamp}.log"

    command = ["go", "test"]
    if args.mode == "test":
        command.extend(("-count=1", "-run", args.run, f"-benchtime={args.benchtime}"))
        if args.cpu:
            command.append(f"-cpu={args.cpu}")
    else:
        command.extend(
            (
                "-run",
                "^$",
                "-bench",
                args.bench,
                "-benchmem",
                f"-benchtime={args.benchtime}",
                f"-count={args.count}",
            )
        )
        if args.cpu:
            command.append(f"-cpu={args.cpu}")
    if args.verbose:
        command.append("-v")
    command.append(args.package)

    result_code = 1
    output = ""
    with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-", dir="/tmp") as scratch:
        environment = os.environ.copy()
        if host_cpu_limit is not None:
            environment["HATRIE_OPTIMIZATION_HOST_CPU_LIMIT"] = str(host_cpu_limit)
        else:
            environment.pop("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT", None)
        environment["TMPDIR"] = scratch
        environment["GOTMPDIR"] = scratch
        environment["GOCACHE"] = str(Path(scratch) / "gocache")
        if args.gomaxprocs is not None:
            environment["GOMAXPROCS"] = str(args.gomaxprocs)
        scratch_path = Path(scratch)
        scratch_log = scratch_path / "go-test.log"
        try:
            with scratch_log.open("w", encoding="utf-8") as output_file:
                result = subprocess.run(
                    command,
                    cwd=repo,
                    env=environment,
                    text=True,
                    stdout=output_file,
                    stderr=subprocess.STDOUT,
                    check=False,
                )
            result_code = result.returncode
        finally:
            if scratch_log.exists():
                output = scratch_log.read_text(encoding="utf-8")
                log_path.write_text(output, encoding="utf-8")

    print(f"command_exit={result_code}")
    print(f"pinned_cpu={pinned_cpu if pinned_cpu is not None else 'none'}")
    print(f"cpu_pin_selection={cpu_pin_selection if cpu_pin_selection is not None else 'none'}")
    print(f"evidence={format_evidence_path(log_path, repo)}")
    print(f"scratch_removed={not scratch_path.exists()}")
    print("--- output ---")
    print(output, end="" if output.endswith("\n") else "\n")

    return result_code


if __name__ == "__main__":
    raise SystemExit(main())
