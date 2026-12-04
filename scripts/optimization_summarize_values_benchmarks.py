#!/usr/bin/env python3
"""Compare the saved unchanged-source and candidate Values benchmark logs."""

from __future__ import annotations

import re
import statistics
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
BASELINE = ROOT / "recovery-artifacts/cmd-proto-values-reuse-upstream-20261204/baseline-benchmark.log"
CANDIDATE = ROOT / "recovery-artifacts/cmd-proto-values-reuse-upstream-20261204/candidate-benchmark.log"
LINE = re.compile(
    r"BenchmarkCommandRequestBodyProtobufValues/(\d+)-\d+\s+\d+\s+([\d.]+)\s+ns/op.*?([\d.]+)\s+B/op\s+(\d+)\s+allocs/op"
)
COUNTS = (0, 1, 16, 17, 256)


def parse(path: Path) -> dict[int, list[tuple[float, float, int]]]:
    if not path.is_file():
        raise SystemExit(f"benchmark log missing: {path.relative_to(ROOT)}")
    result: dict[int, list[tuple[float, float, int]]] = {count: [] for count in COUNTS}
    for line in path.read_text(errors="replace").splitlines():
        match = LINE.search(line)
        if match:
            count, ns, bytes_per_op, allocs = match.groups()
            result[int(count)].append((float(ns), float(bytes_per_op), int(allocs)))
    for count, samples in result.items():
        if len(samples) != 7:
            raise SystemExit(f"expected 7 samples for {count} values in {path.name}; found {len(samples)}")
    return result


def main() -> int:
    baseline, candidate = parse(BASELINE), parse(CANDIDATE)
    print("Values | baseline median ns/op | candidate median ns/op | change | baseline B/allocs | candidate B/allocs | raw candidate ns/op")
    for count in COUNTS:
        before, after = baseline[count], candidate[count]
        before_ns = statistics.median(sample[0] for sample in before)
        after_ns = statistics.median(sample[0] for sample in after)
        change = (after_ns / before_ns - 1) * 100
        before_mem = f"{statistics.median(s[1] for s in before):g}/{statistics.median(s[2] for s in before):g}"
        after_mem = f"{statistics.median(s[1] for s in after):g}/{statistics.median(s[2] for s in after):g}"
        raw = ", ".join(f"{sample[0]:g}" for sample in after)
        print(f"{count} | {before_ns:g} | {after_ns:g} | {change:+.2f}% | {before_mem} | {after_mem} | {raw}")
    print("Unpaired medians are descriptive; treat small CPU differences as noise without a stable paired follow-up.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
