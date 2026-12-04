#!/usr/bin/env python3
"""Run one isolated optimization check and always verify its scratch cleanup."""

from __future__ import annotations

import argparse
import os
import subprocess
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--expect", choices=("pass", "red"), required=True)
    parser.add_argument("--package", required=True)
    parser.add_argument("--run", required=True)
    parser.add_argument("--log", required=True)
    parser.add_argument("--mode", choices=("test", "race", "benchmark", "vet"), default="test")
    parser.add_argument("--bench", default="")
    parser.add_argument("--expected-failure", action="append", default=[])
    args = parser.parse_args()

    log_path = ROOT / args.log
    if log_path.exists():
        raise SystemExit(f"refusing to overwrite durable log: {args.log}")
    env = os.environ.copy()
    env.update({
        "GO_TEST_PACKAGE": args.package,
        "GO_TEST_RUN": args.run,
        "GO_TEST_LOG": args.log,
        "GO_TEST_MODE": args.mode,
        "GO_TEST_SCRATCH_PREFIX": "hatrie-go-test-values",
    })
    if args.bench:
        env["GO_TEST_BENCH"] = args.bench

    runner = subprocess.run(["bash", "scripts/go-test-isolated.sh"], cwd=ROOT, env=env, check=False)
    cleanup = subprocess.run(["make", "optimization-tmp-current-status"], cwd=ROOT, check=False)
    if cleanup.returncode:
        print("temporary cleanup verification failed")
        return cleanup.returncode

    if args.expect == "pass":
        if runner.returncode:
            print(f"test check failed with exit code {runner.returncode}")
            return runner.returncode
        print("test check passed; owned temporary inventory is empty")
        return 0

    if runner.returncode == 0:
        raise SystemExit("expected the unchanged-source assertions to fail")
    text = log_path.read_text(errors="replace") if log_path.exists() else ""
    missing = [assertion for assertion in args.expected_failure if assertion not in text]
    if not args.expected_failure or missing:
        raise SystemExit(
            "expected-red run lacked assertion-specific failure markers: "
            + ", ".join(missing or ["no markers configured"])
        )
    print("expected-red assertions matched; owned temporary inventory is empty")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
