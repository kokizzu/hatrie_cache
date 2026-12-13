#!/usr/bin/env python3
"""Gate and run the matched real-cache CH-042 sampling measurements."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path

from t_u50_benchmark_gate import HostSample, inspect_host_gate


PACKAGE = "./hat/hatCache"
TEST_RUN = r"^TestCH042HatTrieTableSampleMeasurement$"
EVIDENCE_DIR = "recovery-artifacts/ch042-hattrie-sampling-20261214"
PHASE_ENV = "HATRIE_CH042_HATTRIE_SAMPLE_PHASE"


def build_runner_command(repo: Path) -> list[str]:
    """Build the isolated Go test command used for one measurement phase."""
    return [
        sys.executable,
        str(repo / "scripts/optimization_go_test_runner.py"),
        "--mode",
        "test",
        "--package",
        PACKAGE,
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


def inspect_current_host() -> tuple[HostSample, tuple[str, ...]]:
    """Read a fresh load and logical CPU sample through the shared 8/8 parser."""
    loadavg_text = Path("/proc/loadavg").read_text(encoding="utf-8")
    cpu_result = subprocess.run(["nproc"], capture_output=True, check=True, text=True)
    return inspect_host_gate(loadavg_text, int(cpu_result.stdout.strip()))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--phase", choices=("control", "candidate"), required=True)
    args = parser.parse_args(argv)
    repo = Path(__file__).resolve().parents[1]
    try:
        sample, failures = inspect_current_host()
    except (OSError, subprocess.CalledProcessError, ValueError) as error:
        print(f"host_gate=error reason={error}; runner_not_invoked", file=sys.stderr)
        return 1

    if failures:
        print(
            f"host_gate=defer phase={args.phase} load={sample.load_text} "
            f"runnable={sample.runnable} cpus={sample.cpus} limit=8/8 on 32 CPUs "
            f"failed={','.join(failures)}; runner_not_invoked",
            flush=True,
        )
        return 0

    print(
        f"host_gate=pass phase={args.phase} load={sample.load_text} "
        f"runnable={sample.runnable} cpus={sample.cpus} limit=8/8",
        flush=True,
    )
    environment = os.environ.copy()
    environment[PHASE_ENV] = args.phase
    return subprocess.run(
        build_runner_command(repo), cwd=repo, env=environment, check=False
    ).returncode


if __name__ == "__main__":
    raise SystemExit(main())
