#!/usr/bin/env python3
"""Gate and run the preregistered CH-019 planner benchmark with cleanup."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path
from typing import TextIO

from t_u50_benchmark_gate import HostSample, inspect_host_gate


EVIDENCE_DIR = "recovery-artifacts/ch019-replica-repair-20261213"
BENCHMARK = "^BenchmarkCH019"
BENCHTIME = "1s"
SAMPLE_COUNT = 3


def inspect_sample(loadavg_text: str, logical_cpus: int) -> tuple[HostSample, tuple[str, ...]]:
    """Apply the shared 8/8 load and runnable-task gate."""
    return inspect_host_gate(loadavg_text, logical_cpus)


def build_runner_command(repo: Path) -> list[str]:
    """Build the isolated benchmark command that removes its own /tmp scratch."""
    return [
        sys.executable,
        str(repo / "scripts/optimization_go_test_runner.py"),
        "--mode",
        "benchmark",
        "--package",
        "./hat/hatReplication",
        "--bench",
        BENCHMARK,
        "--benchtime",
        BENCHTIME,
        "--count",
        str(SAMPLE_COUNT),
        "--evidence",
        EVIDENCE_DIR,
    ]


def run_benchmark_if_eligible(
    repo: Path,
    loadavg_text: str,
    logical_cpus: int,
    *,
    runner=subprocess.run,
    stream: TextIO | None = None,
) -> int:
    """Skip before setup if the host is busy; otherwise invoke the cleanup runner."""
    sample, failures = inspect_sample(loadavg_text, logical_cpus)
    output = stream if stream is not None else sys.stdout
    if failures:
        print(
            f"host_gate=defer load={sample.load_text} runnable={sample.runnable} "
            f"cpus={sample.cpus} limit=8/8 on 32 CPUs "
            f"failed={','.join(failures)}; runner_not_invoked",
            file=output,
            flush=True,
        )
        return 0

    print(
        f"host_gate=pass load={sample.load_text} runnable={sample.runnable} "
        f"cpus={sample.cpus} limit=8/8",
        file=output,
        flush=True,
    )
    return runner(build_runner_command(repo), cwd=repo, check=False).returncode


def main() -> int:
    repo = Path(__file__).resolve().parents[1]
    try:
        loadavg_text = Path("/proc/loadavg").read_text(encoding="utf-8")
        cpu_result = subprocess.run(["nproc"], capture_output=True, check=True, text=True)
        logical_cpus = int(cpu_result.stdout.strip())
        return run_benchmark_if_eligible(repo, loadavg_text, logical_cpus)
    except (OSError, subprocess.CalledProcessError, ValueError) as error:
        print(f"host_gate=error reason={error}; runner_not_invoked", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
