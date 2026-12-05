#!/usr/bin/env python3
"""Summarize the latest isolated command-response marshal A/A benchmark."""

from __future__ import annotations

import json
import re
import statistics
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
LOG_DIR = ROOT / "recovery-artifacts/wire-response-marshal-aa-20261205"
BENCHMARK = "BenchmarkCommandResponseMarshalSizeAABaseline"
LINE = re.compile(
    rf"^{BENCHMARK}/(?P<workload>[^/]+)/(?P<arm>baseline-[ab])(?:-\d+)?\s+"
    r"\d+\s+(?P<ns>[0-9.]+)\s+ns/op\s+"
    r"(?P<bytes>[0-9.]+)\s+B/op\s+(?P<allocs>[0-9.]+)\s+allocs/op$"
)


def spread(values: list[float]) -> float:
    if not values or min(values) <= 0:
        return float("inf")
    return (max(values) / min(values) - 1) * 100


def main() -> int:
    logs = sorted(LOG_DIR.glob("go-test-*.log"), key=lambda path: path.name)
    if not logs:
        raise SystemExit(f"no isolated benchmark log found under {LOG_DIR}")
    log = logs[-1]
    samples: dict[str, dict[str, list[dict[str, float]]]] = {}
    log_lines = log.read_text(encoding="utf-8").splitlines()
    raw_benchmark_lines = [line.strip() for line in log_lines if line.startswith(BENCHMARK)]
    for raw_line in log_lines:
        match = LINE.match(raw_line.strip())
        if not match:
            continue
        groups = match.groupdict()
        samples.setdefault(groups["workload"], {}).setdefault(groups["arm"], []).append(
            {
                "ns_op": float(groups["ns"]),
                "bytes_op": float(groups["bytes"]),
                "allocs_op": float(groups["allocs"]),
            }
        )

    summary: dict[str, object] = {}
    all_stable = bool(samples)
    for workload, arms in sorted(samples.items()):
        a = arms.get("baseline-a", [])
        b = arms.get("baseline-b", [])
        if len(a) != 8 or len(b) != 8:
            all_stable = False
            summary[workload] = {"baseline_a_samples": len(a), "baseline_b_samples": len(b)}
            continue
        a_ns = [sample["ns_op"] for sample in a]
        b_ns = [sample["ns_op"] for sample in b]
        paired = [left / right for left, right in zip(a_ns, b_ns)]
        a_spread = spread(a_ns)
        b_spread = spread(b_ns)
        paired_spread = spread(paired)
        stable = max(a_spread, b_spread, paired_spread) <= 5
        all_stable = all_stable and stable
        summary[workload] = {
            "baseline_a_ns_op": a_ns,
            "baseline_b_ns_op": b_ns,
            "baseline_a_median_ns_op": statistics.median(a_ns),
            "baseline_b_median_ns_op": statistics.median(b_ns),
            "baseline_a_spread_pct": a_spread,
            "baseline_b_spread_pct": b_spread,
            "paired_a_over_b": paired,
            "paired_spread_pct": paired_spread,
            "bytes_op": [sample["bytes_op"] for sample in a],
            "allocs_op": [sample["allocs_op"] for sample in a],
            "stable_within_5_pct": stable,
        }
    print(
        json.dumps(
            {
                "log": str(log.relative_to(ROOT)),
                "workloads": summary,
                "all_controls_stable_within_5_pct": all_stable and len(summary) == 4,
                "unparsed_benchmark_lines": raw_benchmark_lines if not samples else [],
            },
            indent=2,
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
