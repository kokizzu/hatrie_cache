#!/usr/bin/env python3
"""Print benchmark samples and medians from an isolated Go test log."""

from __future__ import annotations

import re
import statistics
import sys
from collections import defaultdict
from pathlib import Path


BENCHMARK_LINE = re.compile(
    r"^(Benchmark\S+)\s+\d+\s+([0-9.]+)\s+ns/op"
    r"(?:\s+([0-9.]+)\s+B/op\s+([0-9.]+)\s+allocs/op)?$"
)


def main() -> int:
    if len(sys.argv) != 2:
        raise SystemExit("usage: optimization_benchmark_log_report.py LOG_OR_DIRECTORY")
    path = Path(sys.argv[1])
    logs = sorted(path.glob("go-test-*.log")) if path.is_dir() else [path]
    if not logs or any(not log.is_file() for log in logs):
        raise SystemExit(f"benchmark log or non-empty evidence directory does not exist: {path}")
    for log in logs:
        samples: dict[str, list[tuple[float, float | None, float | None]]] = defaultdict(list)
        for line in log.read_text(encoding="utf-8", errors="replace").splitlines():
            match = BENCHMARK_LINE.match(line.strip())
            if match is None:
                continue
            name, ns, bytes_per_op, allocs_per_op = match.groups()
            samples[name].append(
                (
                    float(ns),
                    float(bytes_per_op) if bytes_per_op is not None else None,
                    float(allocs_per_op) if allocs_per_op is not None else None,
                )
            )
        if not samples:
            raise SystemExit(f"no Go benchmark samples found in {log}")
        print(f"log: {log}")
        for name, values in samples.items():
            print(f"{name}: ns/op samples={[row[0] for row in values]}")
            print(f"  median ns/op={statistics.median(row[0] for row in values)}")
            if values[0][1] is not None:
                print(f"  B/op={sorted({row[1] for row in values})}; allocs/op={sorted({row[2] for row in values})}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
