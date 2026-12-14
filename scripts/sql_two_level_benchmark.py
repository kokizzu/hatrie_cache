#!/usr/bin/env python3
"""Gate and run the focused SQL two-level aggregation benchmark."""

from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from t_u50_benchmark_gate import inspect_host_gate


def main() -> int:
    repo = Path(__file__).resolve().parents[1]
    benchtime = os.environ.get("BENCHTIME", "1s")
    if not re.fullmatch(r"[0-9]+(?:\.[0-9]+)?(?:ns|us|µs|ms|s|m|h)", benchtime):
        print(f"invalid BENCHTIME: {benchtime}", file=sys.stderr)
        return 2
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
        "./hat/hatSql",
        "--bench",
        "^BenchmarkSQLColumnarTwoLevelGroupAggregate$",
        "--benchtime",
        benchtime,
        "--count",
        "5",
        "--cpu",
        "2",
        "--gomaxprocs",
        "2",
        "--verbose",
        "--evidence",
        "recovery-artifacts/sql-two-level-group-merge-seed-20261214",
    ]
    return subprocess.run(command, cwd=repo, check=False).returncode


if __name__ == "__main__":
    raise SystemExit(main())
