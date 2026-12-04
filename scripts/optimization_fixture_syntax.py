#!/usr/bin/env python3
"""Parse a Go fixture without running tests or benchmarks."""

from __future__ import annotations

import argparse
import subprocess
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_FIXTURE = "hat/hatCommand/wire_values_test.go"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--fixture", default=DEFAULT_FIXTURE)
    args = parser.parse_args()
    fixture = (ROOT / args.fixture).resolve()
    if ROOT not in fixture.parents or fixture.suffix != ".go":
        raise SystemExit("fixture must be a Go source file inside the repository")
    if not fixture.is_file():
        raise SystemExit(f"fixture missing: {fixture.relative_to(ROOT)}")
    result = subprocess.run(
        ["gofmt", "-d", str(fixture)], cwd=ROOT, text=True,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False,
    )
    if result.returncode:
        print(result.stdout, end="")
        return result.returncode
    if result.stdout:
        print(result.stdout, end="")
        raise SystemExit("fixture parses but needs gofmt; review formatting before tests")
    print("Go fixture syntax and formatting passed; no workload executed")
    benchmark_names = [
        line.strip().split("(", 1)[0].removeprefix("func ")
        for line in fixture.read_text().splitlines()
        if line.startswith("func Benchmark")
    ]
    print(f"fixture benchmark functions: {', '.join(benchmark_names) if benchmark_names else '(none)'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
