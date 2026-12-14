"""Parse and evaluate the CH-031 control-first benchmark receipt."""

from __future__ import annotations

import math
import os
import re
import shutil
import subprocess
import statistics
import sys
import tempfile
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

from t_u50_benchmark_gate import HostSample, inspect_host_gate


ARM_LINE = re.compile(
    r"^CH031V2 arm workload=(?P<workload>[124]) "
    r"phase=(?P<phase>control|candidate) pair=(?P<pair>[1-9][0-9]*) "
    r"side=(?P<side>[a-z_]+) ns/op=(?P<ns>\d+(?:\.\d+)?(?:[eE][+-]?\d+)?) "
    r"B/op=(?P<bytes>[0-9]+) allocs/op=(?P<allocs>[0-9]+)$"
)
PAIR_COUNT = 4
MAX_SPREAD_PERCENT = 5.0
CH031_SOURCE_FILES = (
    "hat/hatSql/ch031_automatic_json_subcolumn.go",
    "hat/hatSql/ch031_automatic_json_subcolumn_test.go",
    "hat/hatSql/ch031_automatic_json_subcolumn_benchmark_test.go",
    "hat/hatSql/ch031_promoted_batch_canonical_lookup_test.go",
    "hat/hatSql/ch031_promoted_batch_control_v2_test.go",
)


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
        record_start = line.find("CH031V2 arm ")
        if record_start < 0:
            continue
        line = line[record_start:]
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


def _git_text(repo: Path, *args: str) -> str:
    result = subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True, text=True)
    return result.stdout.strip()


def _current_host_gate() -> tuple[HostSample, tuple[str, ...]]:
    loadavg = Path("/proc/loadavg").read_text(encoding="utf-8")
    cpus = int(subprocess.run(["nproc"], check=True, capture_output=True, text=True).stdout.strip())
    return inspect_host_gate(loadavg, cpus)


def _format_gate(sample: HostSample, failures: tuple[str, ...]) -> str:
    status = "skip" if failures else "pass"
    return (
        f"host_gate={status} load={sample.load_text} runnable={sample.runnable} "
        f"cpus={sample.cpus} limit=8/8 on 32 CPUs"
        + (f" failed={','.join(failures)}" if failures else "")
    )


def _copy_ch031_inputs(primary: Path, worktree: Path) -> None:
    for relative in CH031_SOURCE_FILES:
        source = primary / relative
        if not source.is_file():
            raise FileNotFoundError(f"required CH-031 input is missing: {relative}")
        destination = worktree / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, destination)

    asof_join = worktree / "hat/hatSql/asof_join.go"
    if not asof_join.exists():
        revision = _git_text(primary, "log", "-n", "1", "--format=%H", "--", "hat/hatSql/asof_join.go")
        content = subprocess.run(
            ["git", "show", f"{revision}:hat/hatSql/asof_join.go"],
            cwd=primary,
            check=True,
            capture_output=True,
        ).stdout
        asof_join.write_bytes(content)


def _run_go_phase(worktree: Path, primary: Path, phase: str) -> tuple[int, str]:
    evidence = primary / "recovery-artifacts" / f"ch031-promoted-batch-control-v2-{datetime.now(timezone.utc):%Y%m%d}"
    command = [
        sys.executable,
        str(worktree / "scripts/optimization_go_test_runner.py"),
        "--mode",
        "test",
        "--package",
        "./hat/hatSql",
        "--run",
        "^TestCH031PromotedBatchControlV2$",
        "--benchtime",
        "2s",
        "--cpu",
        "1",
        "--gomaxprocs",
        "1",
        "--verbose",
        "--evidence",
        str(evidence),
    ]
    environment = dict(os.environ)
    environment["HATRIE_CH031_PROMOTED_BATCH_PHASE"] = phase
    result = subprocess.run(command, cwd=worktree, env=environment, check=False, capture_output=True, text=True)
    output = result.stdout + result.stderr
    sys.stdout.write(output)
    return result.returncode, output


def _phase_complete(output: str, phase: str) -> bool:
    return f"CH031V2 complete phase={phase}" in output


def _evaluate_phase(
    output: str,
    phase: str,
    evaluator: Callable[[list[ArmRecord], int], Evaluation],
) -> tuple[bool, list[str]]:
    records = parse_arm_records(output)
    reports = []
    passed = True
    for workload in (1, 2, 4):
        result = evaluator(records, workload)
        reports.append(
            f"{phase}_workload={workload} status={'pass' if result.ok else 'reject'} "
            f"median_ratio={result.median_ratio if result.median_ratio is not None else 'n/a'} "
            f"spread_percent={result.spread_percent if result.spread_percent is not None else 'n/a'}"
        )
        reports.extend(f"{phase}_workload={workload} reason={reason}" for reason in result.reasons)
        passed = passed and result.ok
    return passed, reports


def _run_benchmark() -> int:
    primary = Path(__file__).resolve().parents[1]
    try:
        sample, failures = _current_host_gate()
    except (OSError, subprocess.CalledProcessError, ValueError) as error:
        print(f"host_gate=error reason={error}; runner_not_invoked", file=sys.stderr)
        return 1
    print(_format_gate(sample, failures), flush=True)
    if failures:
        print("runner_not_invoked; no worktree or benchmark setup created", flush=True)
        return 0

    if _git_text(primary, "branch", "--show-current") != "master":
        print("error: CH-031 control run requires the verified primary master branch", file=sys.stderr)
        return 2
    if _git_text(primary, "remote", "get-url", "origin") != "git@github.com:kokizzu/hatrie_cache.git":
        print("error: origin identity differs from the registered Hatrie repository", file=sys.stderr)
        return 2
    head = _git_text(primary, "rev-parse", "HEAD")
    upstream = _git_text(primary, "rev-parse", "refs/remotes/origin/master")
    if head != upstream:
        print(f"error: primary is not synchronized: HEAD={head} origin/master={upstream}", file=sys.stderr)
        return 2

    owned_root = Path(tempfile.mkdtemp(prefix="hatrie-ch031-control-v2.", dir="/tmp"))
    worktree = owned_root / "worktree"
    worktree_added = False
    try:
        print(f"worktree_add={worktree}", flush=True)
        added = subprocess.run(
            ["git", "worktree", "add", "--detach", str(worktree), "HEAD"],
            cwd=primary,
            check=False,
            capture_output=True,
            text=True,
        )
        if added.returncode != 0:
            sys.stderr.write(added.stdout + added.stderr)
            return 2
        worktree_added = True
        _copy_ch031_inputs(primary, worktree)

        control_code, control_output = _run_go_phase(worktree, primary, "control")
        if control_code != 0:
            print(f"control_runner_exit={control_code}; candidate phase not started", flush=True)
            return control_code
        if not _phase_complete(control_output, "control"):
            print("control=deferred; host gate skipped or control phase incomplete; candidate phase not started", flush=True)
            return 0
        control_ok, control_reports = _evaluate_phase(control_output, "control", evaluate_control)
        for report in control_reports:
            print(report, flush=True)
        if not control_ok:
            print("control=reject; candidate phase not started", flush=True)
            return 0

        candidate_code, candidate_output = _run_go_phase(worktree, primary, "candidate")
        if candidate_code != 0:
            print(f"candidate_runner_exit={candidate_code}", flush=True)
            return candidate_code
        if not _phase_complete(candidate_output, "candidate"):
            print("candidate=deferred; host gate skipped or candidate phase incomplete", flush=True)
            return 0
        candidate_ok, candidate_reports = _evaluate_phase(candidate_output, "candidate", evaluate_candidate)
        for report in candidate_reports:
            print(report, flush=True)
        if candidate_ok:
            print("microbenchmark_gates=pass; matched CH044 end-to-end gate is still required", flush=True)
        else:
            print("candidate=reject; production remains unchanged", flush=True)
        return 0
    finally:
        if worktree_added:
            print(f"cleanup_preview=git worktree remove --force {worktree}", flush=True)
            removed = subprocess.run(
                ["git", "worktree", "remove", "--force", str(worktree)],
                cwd=primary,
                check=False,
                capture_output=True,
                text=True,
            )
            if removed.returncode != 0:
                sys.stderr.write(removed.stdout + removed.stderr)
                print(f"cleanup_failed_preserved={worktree}", file=sys.stderr, flush=True)
                return 2
            if worktree.exists():
                print(f"cleanup_failed_path_still_exists={worktree}", file=sys.stderr, flush=True)
                return 2
        if owned_root.exists():
            if any(owned_root.iterdir()):
                print(f"cleanup_failed_nonempty_root_preserved={owned_root}", file=sys.stderr, flush=True)
                return 2
            owned_root.rmdir()
        print(f"scratch_removed={not owned_root.exists()}", flush=True)


def main() -> int:
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("benchmark",), required=True)
    arguments = parser.parse_args()
    if arguments.mode == "benchmark":
        return _run_benchmark()
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
