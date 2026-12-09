#!/usr/bin/env python3
"""Summarize the registered SQL6 unchanged-source A/A benchmark log."""

from __future__ import annotations

import argparse
import re
import statistics
from dataclasses import dataclass
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
WORKLOADS = (
    "packed_4096_75pct_null",
    "packed_100000_75pct_null",
    "plain_16",
    "numeric_16",
    "plain_4096",
    "numeric_4096",
    "filtered_packed_4096_75pct_null",
    "count_star_metadata_100000",
)
PAIRS = range(1, 9)
BENCHMARK_LINE = re.compile(
    r"^BenchmarkSQL6PackedCountCurrentPathAA/(?P<workload>[^/]+)/pair_(?P<pair>[0-9]{2})/arm_(?P<arm>[AB])(?:-[0-9]+)?"
    r"\s+[0-9]+\s+(?P<ns>[0-9]+(?:\.[0-9]+)?)\s+ns/op"
    r"\s+(?P<bytes>[0-9]+(?:\.[0-9]+)?)\s+B/op"
    r"\s+(?P<allocs>[0-9]+(?:\.[0-9]+)?)\s+allocs/op\s*$"
)


@dataclass(frozen=True)
class Sample:
    ns_per_op: float
    bytes_per_op: float
    allocs_per_op: float


@dataclass(frozen=True)
class WorkloadSummary:
    name: str
    median_a: float
    spread_a: float
    median_b: float
    spread_b: float
    median_ratio: float
    spread_ratio: float
    bytes_per_op: float | None
    allocs_per_op: float | None
    failures: tuple[str, ...]


def parse_samples(log_text: str) -> dict[str, dict[int, dict[str, Sample]]]:
    samples: dict[str, dict[int, dict[str, Sample]]] = {name: {} for name in WORKLOADS}
    prefix = "BenchmarkSQL6PackedCountCurrentPathAA/"
    for line in log_text.splitlines():
        if not line.startswith(prefix):
            continue
        match = BENCHMARK_LINE.match(line)
        if match is None:
            raise ValueError(f"unrecognized SQL6 benchmark record: {line}")
        workload = match.group("workload")
        if workload not in samples:
            raise ValueError(f"unexpected SQL6 workload: {workload}")
        pair = int(match.group("pair"))
        arm = match.group("arm")
        if pair not in PAIRS:
            raise ValueError(f"unexpected pair {pair} for {workload}")
        pair_samples = samples[workload].setdefault(pair, {})
        if arm in pair_samples:
            raise ValueError(f"duplicate arm {arm} for {workload} pair {pair}")
        pair_samples[arm] = Sample(
            ns_per_op=float(match.group("ns")),
            bytes_per_op=float(match.group("bytes")),
            allocs_per_op=float(match.group("allocs")),
        )

    for workload in WORKLOADS:
        for pair in PAIRS:
            pair_samples = samples[workload].get(pair, {})
            missing = {"A", "B"} - pair_samples.keys()
            if missing:
                arms = ",".join(sorted(missing))
                raise ValueError(f"missing arm {arms} for {workload} pair {pair}")
    return samples


def spread_percent(values: list[float]) -> float:
    median = statistics.median(values)
    if median == 0:
        return 0.0 if max(values) == min(values) else float("inf")
    return (max(values) - min(values)) / median * 100


def summarize(log_text: str) -> list[WorkloadSummary]:
    samples = parse_samples(log_text)
    summaries: list[WorkloadSummary] = []
    for workload in WORKLOADS:
        arm_a = [samples[workload][pair]["A"] for pair in PAIRS]
        arm_b = [samples[workload][pair]["B"] for pair in PAIRS]
        ns_a = [sample.ns_per_op for sample in arm_a]
        ns_b = [sample.ns_per_op for sample in arm_b]
        ratios = [samples[workload][pair]["B"].ns_per_op / samples[workload][pair]["A"].ns_per_op for pair in PAIRS]
        resources = {(sample.bytes_per_op, sample.allocs_per_op) for sample in arm_a + arm_b}
        failures: list[str] = []
        spread_a = spread_percent(ns_a)
        spread_b = spread_percent(ns_b)
        spread_ratio = spread_percent(ratios)
        if spread_a > 5:
            failures.append(f"arm A spread {spread_a:.2f}% exceeds 5%")
        if spread_b > 5:
            failures.append(f"arm B spread {spread_b:.2f}% exceeds 5%")
        if spread_ratio > 5:
            failures.append(f"paired-ratio spread {spread_ratio:.2f}% exceeds 5%")
        if len(resources) != 1:
            failures.append("bytes/op or allocations/op changed between arms or pairs")
            bytes_per_op = None
            allocs_per_op = None
        else:
            bytes_per_op, allocs_per_op = next(iter(resources))
        summaries.append(
            WorkloadSummary(
                name=workload,
                median_a=statistics.median(ns_a),
                spread_a=spread_a,
                median_b=statistics.median(ns_b),
                spread_b=spread_b,
                median_ratio=statistics.median(ratios),
                spread_ratio=spread_ratio,
                bytes_per_op=bytes_per_op,
                allocs_per_op=allocs_per_op,
                failures=tuple(failures),
            )
        )
    return summaries


def render_markdown(summaries: list[WorkloadSummary]) -> str:
    lines = [
        "| Workload | Arm A median ns/op | A spread | Arm B median ns/op | B spread | B/A median | Ratio spread | B/op | allocs/op | Result |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    for item in summaries:
        memory = "unsteady" if item.bytes_per_op is None else f"{item.bytes_per_op:g}"
        allocations = "unsteady" if item.allocs_per_op is None else f"{item.allocs_per_op:g}"
        result = "PASS" if not item.failures else "FAIL"
        lines.append(
            f"| {item.name} | {item.median_a:.1f} | {item.spread_a:.2f}% | {item.median_b:.1f} | "
            f"{item.spread_b:.2f}% | {item.median_ratio:.5f} | {item.spread_ratio:.2f}% | "
            f"{memory} | {allocations} | {result} |"
        )
        lines.extend(f"  - {failure}" for failure in item.failures)
    stable = all(not item.failures for item in summaries)
    lines.append("")
    lines.append(f"Unchanged-source A/A stability: {'PASS' if stable else 'FAIL'}")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("log", help="repository-relative SQL6 A/A benchmark log")
    args = parser.parse_args()
    path = (ROOT / args.log).resolve()
    try:
        path.relative_to(ROOT)
    except ValueError:
        parser.error("log must be inside the repository")
    if not path.is_file():
        parser.error(f"benchmark log missing: {path.relative_to(ROOT)}")
    try:
        result = summarize(path.read_text(encoding="utf-8", errors="replace"))
    except ValueError as error:
        parser.error(str(error))
    print(render_markdown(result))
    return 0 if all(not item.failures for item in result) else 1


if __name__ == "__main__":
    raise SystemExit(main())
