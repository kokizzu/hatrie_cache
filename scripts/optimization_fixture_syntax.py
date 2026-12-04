#!/usr/bin/env python3
"""Parse a Go fixture without running tests or benchmarks."""

from __future__ import annotations

import subprocess
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "hat/hatCommand/wire_values_test.go"


def main() -> int:
    if not FIXTURE.is_file():
        raise SystemExit(f"fixture missing: {FIXTURE.relative_to(ROOT)}")
    result = subprocess.run(
        ["gofmt", "-d", str(FIXTURE)], cwd=ROOT, text=True,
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
        for line in FIXTURE.read_text().splitlines()
        if line.startswith("func Benchmark")
    ]
    print(f"fixture benchmark functions: {', '.join(benchmark_names) if benchmark_names else '(none)'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
