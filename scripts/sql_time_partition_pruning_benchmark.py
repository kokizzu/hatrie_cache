#!/usr/bin/env python3
"""Run and evaluate the preregistered SQL time-partition A/A control."""

from __future__ import annotations

import json
import math
import os
import re
import statistics
import subprocess
import sys
import tempfile
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from t_u50_benchmark_gate import inspect_host_gate


BENCHMARK_NAME = "BenchmarkSQLTimePartitionPruningPlanCurrentAA"
BENCHTIME = "200ms"
ROUND_COUNT = 6
CASE_NAMES = (
    "8-selective",
    "16384-first",
    "16384-middle",
    "16384-last",
    "16384-empty",
    "16384-full",
)
MAX_SPREAD = 0.05
EVIDENCE_DIRECTORY = "recovery-artifacts/sql-time-partition-pruning-aa-20261217"
SCHEDULE_RECEIPT = "aa-schedule-001.json"

_BENCHMARK_PATTERN = re.compile(
    rf"^{re.escape(BENCHMARK_NAME)}/(?P<case>[^/\s]+)/r(?P<round>\d{{2}})/"
    r"(?P<arm>A|B)-\d+\s+\d+\s+"
    r"(?P<ns>[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)\s+ns/op\s+"
    r"(?P<bytes>\d+)\s+B/op\s+(?P<allocs>\d+)\s+allocs/op$"
)


@dataclass(frozen=True)
class BenchmarkSample:
    case: str
    round_number: int
    arm: str
    ns_per_op: float
    bytes_per_op: int
    allocs_per_op: int


@dataclass(frozen=True)
class CaseEvaluation:
    name: str
    a_median_ns_per_op: float | None
    b_median_ns_per_op: float | None
    a_spread_pct: float | None
    b_spread_pct: float | None
    paired_median_ratio: float | None
    paired_spread_pct: float | None
    resource_bytes: int | None
    resource_allocs: int | None
    passed: bool
    failures: tuple[str, ...]


@dataclass(frozen=True)
class ControlEvaluation:
    passed: bool
    cases: tuple[CaseEvaluation, ...]
    failures: tuple[str, ...]


def parse_benchmark_output(output: str) -> list[BenchmarkSample]:
    """Extract the registered benchmark cells and reject malformed duplicates."""
    prefix = BENCHMARK_NAME + "/"
    samples: list[BenchmarkSample] = []
    seen: set[tuple[str, int, str]] = set()
    for raw_line in output.splitlines():
        line = raw_line.strip()
        if not line.startswith(prefix) or " ns/op " not in line:
            continue
        match = _BENCHMARK_PATTERN.fullmatch(line)
        if match is None:
            raise ValueError(f"malformed benchmark result line: {line}")
        case = match.group("case")
        round_number = int(match.group("round"))
        arm = match.group("arm")
        if case not in CASE_NAMES or round_number >= ROUND_COUNT:
            raise ValueError(f"unexpected benchmark cell: {case}/r{round_number:02d}/{arm}")
        key = (case, round_number, arm)
        if key in seen:
            raise ValueError(f"duplicate benchmark cell: {case}/r{round_number:02d}/{arm}")
        seen.add(key)
        sample = BenchmarkSample(
            case=case,
            round_number=round_number,
            arm=arm,
            ns_per_op=float(match.group("ns")),
            bytes_per_op=int(match.group("bytes")),
            allocs_per_op=int(match.group("allocs")),
        )
        if not math.isfinite(sample.ns_per_op) or sample.ns_per_op <= 0:
            raise ValueError(f"invalid latency in {case}/r{round_number:02d}/{arm}")
        samples.append(sample)
    return samples


def _spread(values: list[float]) -> float | None:
    if not values or min(values) <= 0:
        return None
    return max(values) / min(values) - 1.0


def evaluate_control(samples: list[BenchmarkSample]) -> ControlEvaluation:
    """Apply the exact-cell, 5% arm/pair spread, and resource parity gates."""
    failures: list[str] = []
    cases: list[CaseEvaluation] = []
    for case_name in CASE_NAMES:
        case_samples = [sample for sample in samples if sample.case == case_name]
        case_failures: list[str] = []
        by_cell = {
            (sample.round_number, sample.arm): sample for sample in case_samples
        }
        expected = {
            (round_number, arm)
            for round_number in range(ROUND_COUNT)
            for arm in ("A", "B")
        }
        missing = sorted(expected - set(by_cell))
        if missing:
            cells = ",".join(f"r{round_number:02d}/{arm}" for round_number, arm in missing)
            case_failures.append(f"missing cells {cells}")

        arm_values: dict[str, list[float]] = {"A": [], "B": []}
        for arm in ("A", "B"):
            arm_values[arm] = [
                by_cell[(round_number, arm)].ns_per_op
                for round_number in range(ROUND_COUNT)
                if (round_number, arm) in by_cell
            ]
            spread = _spread(arm_values[arm])
            if spread is not None and spread > MAX_SPREAD + 1e-12:
                case_failures.append(f"{arm} spread {spread * 100:.2f}% exceeds 5%")

        paired_ratios = [
            by_cell[(round_number, "A")].ns_per_op
            / by_cell[(round_number, "B")].ns_per_op
            for round_number in range(ROUND_COUNT)
            if (round_number, "A") in by_cell and (round_number, "B") in by_cell
        ]
        paired_spread = _spread(paired_ratios)
        if paired_spread is not None and paired_spread > MAX_SPREAD + 1e-12:
            case_failures.append(f"paired-ratio spread {paired_spread * 100:.2f}% exceeds 5%")

        resources = {
            (sample.bytes_per_op, sample.allocs_per_op) for sample in case_samples
        }
        if len(resources) > 1:
            case_failures.append("resource bytes/allocations differ between control samples")
        resource_bytes, resource_allocs = next(iter(resources)) if len(resources) == 1 else (None, None)

        case_result = CaseEvaluation(
            name=case_name,
            a_median_ns_per_op=statistics.median(arm_values["A"]) if arm_values["A"] else None,
            b_median_ns_per_op=statistics.median(arm_values["B"]) if arm_values["B"] else None,
            a_spread_pct=_spread(arm_values["A"]),
            b_spread_pct=_spread(arm_values["B"]),
            paired_median_ratio=statistics.median(paired_ratios) if paired_ratios else None,
            paired_spread_pct=paired_spread,
            resource_bytes=resource_bytes,
            resource_allocs=resource_allocs,
            passed=not case_failures,
            failures=tuple(case_failures),
        )
        cases.append(case_result)
        failures.extend(f"{case_name}: {failure}" for failure in case_failures)
    return ControlEvaluation(not failures, tuple(cases), tuple(failures))


def _host_gate() -> tuple[dict[str, object], tuple[str, ...]]:
    loadavg = Path("/proc/loadavg").read_text(encoding="utf-8")
    cpu_result = subprocess.run(["nproc"], capture_output=True, check=True, text=True)
    sample, failures = inspect_host_gate(loadavg, int(cpu_result.stdout.strip()))
    return asdict(sample) | {"load_text": sample.load_text}, failures


def _atomic_write_json(path: Path, value: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, prefix=path.name + ".", delete=False
        ) as temporary:
            temporary_path = Path(temporary.name)
            json.dump(value, temporary, indent=2, sort_keys=True)
            temporary.write("\n")
        os.replace(temporary_path, path)
        temporary_path = None
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)


def _temporary_audit(repo: Path) -> tuple[dict[str, object] | None, bool]:
    result = subprocess.run(
        ["make", "-s", "optimization-tmp-current-status"],
        cwd=repo,
        capture_output=True,
        check=False,
        text=True,
    )
    try:
        status = json.loads(result.stdout)
    except json.JSONDecodeError:
        return None, False
    clean = (
        result.returncode == 0
        and status.get("total") == 0
        and status.get("remaining") == []
    )
    return status, clean


def _benchmark_command(repo: Path) -> list[str]:
    return [
        sys.executable,
        str(repo / "scripts/optimization_go_test_runner.py"),
        "--mode",
        "benchmark",
        "--package",
        "./hat/hatCache",
        "--bench",
        f"^{BENCHMARK_NAME}$",
        "--benchtime",
        BENCHTIME,
        "--count",
        "1",
        "--gomaxprocs",
        "1",
        "--pin-one-cpu",
        "--verbose",
        "--evidence",
        EVIDENCE_DIRECTORY,
    ]


def main() -> int:
    repo = Path(__file__).resolve().parents[1]
    evidence_dir = repo / EVIDENCE_DIRECTORY
    receipt_path = evidence_dir / SCHEDULE_RECEIPT
    if receipt_path.exists():
        print(f"schedule=closed existing_receipt={EVIDENCE_DIRECTORY}/{SCHEDULE_RECEIPT}; do_not_retry_unchanged")
        return 2

    try:
        host_before, host_failures = _host_gate()
    except (OSError, subprocess.CalledProcessError, ValueError) as error:
        print(f"host_gate=error reason={error}; runner_not_invoked", file=sys.stderr)
        return 1
    if host_failures:
        print(
            f"host_gate=skip load={host_before['load_text']} runnable={host_before['runnable']} "
            f"cpus={host_before['cpus']} limit=8/8 on 32 CPUs "
            f"failed={','.join(host_failures)}; runner_not_invoked",
            flush=True,
        )
        return 0

    started_at = datetime.now(timezone.utc).isoformat()
    receipt: dict[str, object] = {
        "schedule": "aa-001",
        "status": "started",
        "started_at_utc": started_at,
        "host_before": host_before,
        "host_gate": "8/8 on 32 CPUs",
        "rounds": ROUND_COUNT,
        "benchtime": BENCHTIME,
        "cases": list(CASE_NAMES),
        "no_retry_unchanged": True,
    }
    _atomic_write_json(receipt_path, receipt)

    started = time.monotonic()
    runner = subprocess.run(_benchmark_command(repo), cwd=repo, capture_output=True, check=False, text=True)
    elapsed_seconds = time.monotonic() - started
    print(runner.stdout, end="" if runner.stdout.endswith("\n") else "\n")
    if runner.stderr:
        print(runner.stderr, file=sys.stderr, end="" if runner.stderr.endswith("\n") else "\n")

    failures: list[str] = []
    try:
        samples = parse_benchmark_output(runner.stdout)
        evaluation = evaluate_control(samples)
        failures.extend(evaluation.failures)
    except ValueError as error:
        samples = []
        evaluation = ControlEvaluation(False, (), (str(error),))
        failures.append(str(error))

    if runner.returncode != 0:
        failures.append(f"runner exited {runner.returncode}")
    if "host gate failed before" in runner.stdout:
        host_skip = next(
            (line.strip() for line in runner.stdout.splitlines() if "host gate failed before" in line),
            "in-run host gate failed",
        )
        failures.append(host_skip)
    scratch_removed = "scratch_removed=True" in runner.stdout
    if not scratch_removed:
        failures.append("isolated runner did not confirm scratch removal")

    try:
        host_after, host_after_failures = _host_gate()
    except (OSError, subprocess.CalledProcessError, ValueError) as error:
        host_after, host_after_failures = {"error": str(error)}, ("post-run host sample failed",)
    if host_after_failures:
        failures.append("post-run host gate failed: " + ",".join(host_after_failures))
    benchmark_evidence = re.search(r"(?m)^evidence=(.+)$", runner.stdout)

    temporary_status, temporary_clean = _temporary_audit(repo)
    if not temporary_clean:
        failures.append("task-owned temporary-path audit was not empty")

    for case in evaluation.cases:
        print(
            f"case={case.name} a_median_ns={case.a_median_ns_per_op} "
            f"b_median_ns={case.b_median_ns_per_op} a_spread_pct={case.a_spread_pct} "
            f"b_spread_pct={case.b_spread_pct} paired_median_ratio={case.paired_median_ratio} "
            f"paired_spread_pct={case.paired_spread_pct} bytes_op={case.resource_bytes} "
            f"allocs_op={case.resource_allocs} pass={case.passed}"
        )
    passed = evaluation.passed and not failures
    receipt.update(
        {
            "status": "passed" if passed else "closed",
            "finished_at_utc": datetime.now(timezone.utc).isoformat(),
            "elapsed_seconds": round(elapsed_seconds, 3),
            "host_after": host_after,
            "runner_returncode": runner.returncode,
            "runner_scratch_removed": scratch_removed,
            "temporary_status": temporary_status,
            "temporary_clean": temporary_clean,
            "sample_count": len(samples),
            "samples": [asdict(sample) for sample in samples],
            "benchmark_evidence": benchmark_evidence.group(1) if benchmark_evidence else None,
            "cases_evaluated": [asdict(case) for case in evaluation.cases],
            "failures": failures,
            "no_retry_unchanged": True,
        }
    )
    _atomic_write_json(receipt_path, receipt)
    print(f"control_pass={passed} samples={len(samples)} elapsed_seconds={elapsed_seconds:.3f}")
    print(f"temporary_audit_clean={temporary_clean}")
    if failures:
        print("control_failures=" + " | ".join(failures))
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
