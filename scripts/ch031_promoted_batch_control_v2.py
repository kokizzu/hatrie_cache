"""Parse and evaluate the CH-031 control-first benchmark receipt."""

from __future__ import annotations

import math
import re
import statistics
from dataclasses import dataclass


ARM_LINE = re.compile(
    r"^CH031V2 arm workload=(?P<workload>[124]) "
    r"phase=(?P<phase>control|candidate) pair=(?P<pair>[1-9][0-9]*) "
    r"side=(?P<side>[a-z_]+) ns/op=(?P<ns>\d+(?:\.\d+)?(?:[eE][+-]?\d+)?) "
    r"B/op=(?P<bytes>[0-9]+) allocs/op=(?P<allocs>[0-9]+)$"
)
PAIR_COUNT = 4
MAX_SPREAD_PERCENT = 5.0


@dataclass(frozen=True)
class ArmRecord:
    workload: int
    phase: str
    pair: int
    side: str
    ns_per_op: float
    bytes_per_op: int
    allocs_per_op: int


@dataclass(frozen=True)
class Evaluation:
    ok: bool
    reasons: tuple[str, ...]
    median_ratio: float | None = None
    spread_percent: float | None = None


def parse_arm_records(output: str) -> list[ArmRecord]:
    """Parse CH031V2 records and ignore ordinary Go test output."""
    records = []
    for line in output.splitlines():
        if not line.startswith("CH031V2 arm "):
            continue
        match = ARM_LINE.fullmatch(line)
        if match is None:
            raise ValueError(f"malformed CH031V2 arm record: {line}")
        groups = match.groupdict()
        ns_per_op = float(groups["ns"])
        if not math.isfinite(ns_per_op) or ns_per_op <= 0:
            raise ValueError(f"invalid CH031V2 ns/op value: {groups['ns']}")
        records.append(
            ArmRecord(
                workload=int(groups["workload"]),
                phase=groups["phase"],
                pair=int(groups["pair"]),
                side=groups["side"],
                ns_per_op=ns_per_op,
                bytes_per_op=int(groups["bytes"]),
                allocs_per_op=int(groups["allocs"]),
            )
        )
    return records


def _spread_percent(values: list[float]) -> float:
    median = statistics.median(values)
    if median <= 0:
        return float("inf")
    return (max(values) - min(values)) / median * 100.0


def _paired_records(
    records: list[ArmRecord], phase: str, workload: int, expected_sides: tuple[str, str]
) -> tuple[dict[int, dict[str, ArmRecord]], list[str]]:
    grouped: dict[int, dict[str, ArmRecord]] = {}
    reasons = []
    for record in records:
        if record.phase != phase or record.workload != workload:
            continue
        if record.side not in expected_sides:
            reasons.append(f"unexpected side {record.side!r} in pair {record.pair}")
            continue
        pair = grouped.setdefault(record.pair, {})
        if record.side in pair:
            reasons.append(f"duplicate {record.side} arm in pair {record.pair}")
            continue
        pair[record.side] = record

    for pair_number in range(1, PAIR_COUNT + 1):
        pair = grouped.get(pair_number, {})
        if set(pair) != set(expected_sides):
            reasons.append(f"pair {pair_number} is incomplete")
    unexpected_pairs = sorted(set(grouped) - set(range(1, PAIR_COUNT + 1)))
    if unexpected_pairs:
        reasons.append(f"unexpected pair numbers: {unexpected_pairs}")
    return grouped, reasons


def _resources_match(pairs: dict[int, dict[str, ArmRecord]], sides: tuple[str, str]) -> list[str]:
    reasons = []
    all_arms = [pair[side] for pair in pairs.values() for side in sides if side in pair]
    if all_arms:
        expected = (all_arms[0].bytes_per_op, all_arms[0].allocs_per_op)
        for arm in all_arms[1:]:
            actual = (arm.bytes_per_op, arm.allocs_per_op)
            if actual != expected:
                reasons.append(
                    f"resource mismatch across arms: expected {expected[0]} B/op, "
                    f"{expected[1]} allocs/op; saw {actual[0]} B/op, {actual[1]} allocs/op"
                )
                break
    for pair_number in sorted(pairs):
        pair = pairs[pair_number]
        if not all(side in pair for side in sides):
            continue
        left, right = (pair[side] for side in sides)
        if (left.bytes_per_op, left.allocs_per_op) != (right.bytes_per_op, right.allocs_per_op):
            reasons.append(
                f"resource mismatch in pair {pair_number}: "
                f"{left.bytes_per_op} B/op, {left.allocs_per_op} allocs/op vs "
                f"{right.bytes_per_op} B/op, {right.allocs_per_op} allocs/op"
            )
    return reasons


def evaluate_control(records: list[ArmRecord], workload: int) -> Evaluation:
    """Require stable same-source pairs and identical rounded resources."""
    sides = ("same_a", "same_b")
    pairs, reasons = _paired_records(records, "control", workload, sides)
    reasons.extend(_resources_match(pairs, sides))
    complete_pairs = [pairs[number] for number in range(1, PAIR_COUNT + 1) if set(pairs.get(number, {})) == set(sides)]
    if len(complete_pairs) != PAIR_COUNT:
        return Evaluation(False, tuple(reasons))

    all_arms = [pair[side].ns_per_op for pair in complete_pairs for side in sides]
    ratios = [pair["same_b"].ns_per_op / pair["same_a"].ns_per_op for pair in complete_pairs]
    arm_spread = _spread_percent(all_arms)
    ratio_spread = _spread_percent(ratios)
    median_ratio = statistics.median(ratios)
    if arm_spread > MAX_SPREAD_PERCENT:
        reasons.append(f"same-source arm spread {arm_spread:.3f}% exceeds 5%")
    if ratio_spread > MAX_SPREAD_PERCENT:
        reasons.append(f"same-source paired-ratio spread {ratio_spread:.3f}% exceeds 5%")
    if abs(median_ratio - 1.0) * 100.0 > MAX_SPREAD_PERCENT:
        reasons.append(f"same-source median paired ratio {median_ratio:.5f} is outside 5% of 1.0")
    return Evaluation(not reasons, tuple(reasons), median_ratio, max(arm_spread, ratio_spread))


def evaluate_candidate(records: list[ArmRecord], workload: int) -> Evaluation:
    """Apply stability, resource, and per-workload adoption limits."""
    sides = ("baseline", "candidate")
    pairs, reasons = _paired_records(records, "candidate", workload, sides)
    reasons.extend(_resources_match(pairs, sides))
    complete_pairs = [pairs[number] for number in range(1, PAIR_COUNT + 1) if set(pairs.get(number, {})) == set(sides)]
    if len(complete_pairs) != PAIR_COUNT:
        return Evaluation(False, tuple(reasons))

    baseline_times = [pair["baseline"].ns_per_op for pair in complete_pairs]
    candidate_times = [pair["candidate"].ns_per_op for pair in complete_pairs]
    ratios = [pair["candidate"].ns_per_op / pair["baseline"].ns_per_op for pair in complete_pairs]
    baseline_spread = _spread_percent(baseline_times)
    candidate_spread = _spread_percent(candidate_times)
    ratio_spread = _spread_percent(ratios)
    median_ratio = statistics.median(ratios)
    if baseline_spread > MAX_SPREAD_PERCENT:
        reasons.append(f"baseline arm spread {baseline_spread:.3f}% exceeds 5%")
    if candidate_spread > MAX_SPREAD_PERCENT:
        reasons.append(f"candidate arm spread {candidate_spread:.3f}% exceeds 5%")
    if ratio_spread > MAX_SPREAD_PERCENT:
        reasons.append(f"paired-ratio spread {ratio_spread:.3f}% exceeds 5%")
    adoption_limit = 0.95 if workload == 4 else 1.03
    if median_ratio > adoption_limit:
        if workload == 4:
            reasons.append(f"four-path median ratio {median_ratio:.5f} does not meet the 5% improvement gate")
        else:
            reasons.append(f"{workload}-path median ratio {median_ratio:.5f} exceeds the 3% regression limit")
    return Evaluation(not reasons, tuple(reasons), median_ratio, max(baseline_spread, candidate_spread, ratio_spread))
