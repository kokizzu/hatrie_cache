#!/usr/bin/env python3
"""Gate and run the registered CH-039 AUTO_COUNT_DISTINCT baseline."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

from t_u50_benchmark_gate import HostSample, inspect_host_gate


BENCHMARK = r"^BenchmarkSQLAutoDistinct$"
BENCHTIME = "1s"
COUNT = 5
EVIDENCE_DIR = "recovery-artifacts/ch039-auto-distinct-raw-string-20261215"


def build_runner_command(repo: Path) -> list[str]:
    """Build the isolated runner command with the registered benchmark settings."""
    return [
        sys.executable,
        str(repo / "scripts/optimization_go_test_runner.py"),
        "--mode",
        "benchmark",
        "--package",
        "./hat/hatSql",
        "--bench",
        BENCHMARK,
        "--benchtime",
        BENCHTIME,
        "--count",
        str(COUNT),
        "--evidence",
        EVIDENCE_DIR,
    ]


def inspect_current_host() -> tuple[HostSample, tuple[str, ...]]:
    """Read a fresh 8/8 load and runnable-task sample on the 32-CPU host."""
    loadavg_text = Path("/proc/loadavg").read_text(encoding="utf-8")
    cpu_result = subprocess.run(["nproc"], capture_output=True, check=True, text=True)
    return inspect_host_gate(loadavg_text, int(cpu_result.stdout.strip()))


def run_benchmark(
    repo: Path, sample: HostSample, failures: tuple[str, ...]
) -> int:
    """Skip on an ineligible host; otherwise run the isolated five-sample baseline."""
    if failures:
        print(
            f"host_gate=defer load={sample.load_text} runnable={sample.runnable} "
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
    return subprocess.run(build_runner_command(repo), cwd=repo, check=False).returncode


def main() -> int:
    repo = Path(__file__).resolve().parents[1]
    try:
        sample, failures = inspect_current_host()
    except (OSError, subprocess.CalledProcessError, ValueError) as error:
        print(f"host_gate=error reason={error}; runner_not_invoked", file=sys.stderr)
        return 1
    return run_benchmark(repo, sample, failures)


if __name__ == "__main__":
    raise SystemExit(main())
