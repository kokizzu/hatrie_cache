#!/usr/bin/env python3
"""Gate the focused T-U50 unchanged-source cursor benchmark."""

from __future__ import annotations

import math
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path


HOST_LOAD_LIMIT = 8.0
HOST_RUNNABLE_LIMIT = 8
HOST_CPU_COUNT = 32
BENCHTIME = "3s"
SAMPLE_COUNT = 5
BENCHMARK_EVIDENCE = "recovery-artifacts/t-u50-config-watch-cursor-aa-3s-20261213"


@dataclass(frozen=True)
class HostSample:
    load1: float
    load5: float
    load15: float
    runnable: int
    cpus: int

    @property
    def load_text(self) -> str:
        return f"{self.load1:g}/{self.load5:g}/{self.load15:g}"


def inspect_host_gate(loadavg_text: str, logical_cpus: int) -> tuple[HostSample, tuple[str, ...]]:
    """Parse a /proc/loadavg sample and return every failed 8/8 gate."""
    fields = loadavg_text.split()
    if len(fields) < 4:
        raise ValueError("loadavg must contain three load averages and a runnable/total field")

    try:
        load1, load5, load15 = (float(value) for value in fields[:3])
    except ValueError as error:
        raise ValueError("loadavg contains a nonnumeric load average") from error
    if any(not math.isfinite(value) or value < 0 for value in (load1, load5, load15)):
        raise ValueError("load averages must be finite and nonnegative")

    runnable_fields = fields[3].split("/")
    if len(runnable_fields) != 2:
        raise ValueError("loadavg runnable field must have the form running/total")
    try:
        runnable, total = (int(value) for value in runnable_fields)
    except ValueError as error:
        raise ValueError("loadavg runnable field must contain integers") from error
    if runnable < 0 or total < runnable:
        raise ValueError("loadavg runnable counts are inconsistent")
    if logical_cpus < 1:
        raise ValueError("logical CPU count must be positive")

    sample = HostSample(load1, load5, load15, runnable, logical_cpus)
    failures = []
    if load1 > HOST_LOAD_LIMIT:
        failures.append("load1")
    if load5 > HOST_LOAD_LIMIT:
        failures.append("load5")
    if load15 > HOST_LOAD_LIMIT:
        failures.append("load15")
    if runnable > HOST_RUNNABLE_LIMIT:
        failures.append("runnable")
    if logical_cpus != HOST_CPU_COUNT:
        failures.append("cpus")
    return sample, tuple(failures)


def main() -> int:
    repo = Path(__file__).resolve().parents[1]
    try:
        loadavg_text = Path("/proc/loadavg").read_text(encoding="utf-8")
        cpu_result = subprocess.run(
            ["nproc"], capture_output=True, check=True, text=True
        )
        logical_cpus = int(cpu_result.stdout.strip())
        sample, failures = inspect_host_gate(loadavg_text, logical_cpus)
    except (OSError, subprocess.CalledProcessError, ValueError) as error:
        print(f"host_gate=error reason={error}; runner_not_invoked", file=sys.stderr)
        return 1

    if failures:
        print(
            f"host_gate=skip load={sample.load_text} runnable={sample.runnable} "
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
    command = [
        sys.executable,
        str(repo / "scripts/optimization_go_test_runner.py"),
        "--mode",
        "benchmark",
        "--package",
        "./hat/hatTopology",
        "--bench",
        "^BenchmarkConfigWatchReadAfterCursor$",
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
        BENCHMARK_EVIDENCE,
    ]
    return subprocess.run(command, cwd=repo, check=False).returncode


if __name__ == "__main__":
    raise SystemExit(main())
