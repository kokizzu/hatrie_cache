#!/usr/bin/env python3
"""Gate and run a matched A/A plus indexed LIMIT BY callback benchmark."""

from __future__ import annotations

import os
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from t_u50_benchmark_gate import HostSample, inspect_host_gate


ROOT = Path(__file__).resolve().parents[1]
SCHEDULE = "v3"
EVIDENCE = f"recovery-artifacts/sql-limit-by-indexed-callback-aa-{SCHEDULE}-20261221"
BENCHTIME = "1s"
SAMPLE_COUNT = 5
COMPILE_PARALLELISM = 2
MAX_AA_DRIFT = 0.05
MAX_REGRESSION = 0.05
MIN_IMPROVEMENT = 0.05
SGT = ZoneInfo("Asia/Singapore")
PARITY_TESTS = (
    "TestSQLLimitByIndexedOrderCallbackStopsAfterGlobalLimit",
    "TestSQLLimitByIndexedOrderCallbackMatchesMaterializedWithUnselectedNullableGroupKey",
    "TestSQLLimitByIndexedOrderCallbackPreservesConfiguredBudgetFallback",
)


def now_sgt() -> str:
    return datetime.now(SGT).strftime("%Y-%m-%d %H:%M:%S SGT")


def current_host_sample() -> tuple[HostSample, tuple[str, ...]]:
    loadavg = Path("/proc/loadavg").read_text(encoding="utf-8")
    return inspect_host_gate(loadavg, os.cpu_count() or 0)


def gate(phase: str) -> bool:
    try:
        sample, failures = current_host_sample()
    except (OSError, ValueError) as error:
        print(f"host_gate=error phase={phase} sampled_at={now_sgt()} reason={error}; runner_not_invoked")
        return False
    status = "pass" if not failures else "defer"
    suffix = "" if not failures else f" failed={','.join(failures)}; runner_not_invoked"
    print(
        f"host_gate={status} phase={phase} sampled_at={now_sgt()} "
        f"load={sample.load_text} runnable={sample.runnable} cpus={sample.cpus} "
        f"limit=8/8 on 32 CPUs{suffix}",
        flush=True,
    )
    return not failures


def active_sql_test_processes() -> list[str]:
    result = subprocess.run(
        ["pgrep", "-af", "[g]o test.*hat/hatSql|[B]enchmarkSQLLimitByIndexedCallback"],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode == 1:
        return []
    if result.returncode != 0:
        raise RuntimeError(f"pgrep exited {result.returncode}: {result.stderr.strip()}")
    return result.stdout.splitlines()


def existing_evidence() -> bool:
    evidence_dir = ROOT / EVIDENCE
    return evidence_dir.exists() and any(evidence_dir.iterdir())


def parse_benchmark_samples(output: str, arm: str) -> list[tuple[float, float, float]]:
    benchmark = f"BenchmarkSQLLimitByIndexedCallback/{arm}"
    samples: list[tuple[float, float, float]] = []
    for line in output.splitlines():
        fields = line.split()
        if not fields:
            continue
        label = fields[0]
        if label != benchmark and not (
            label.startswith(benchmark + "-") and label[len(benchmark) + 1 :].isdecimal()
        ):
            continue
        try:
            ns = float(fields[fields.index("ns/op") - 1])
            heap = float(fields[fields.index("B/op") - 1])
            allocations = float(fields[fields.index("allocs/op") - 1])
        except (ValueError, IndexError) as error:
            raise ValueError(f"could not parse benchmark sample for {arm}") from error
        samples.append((ns, heap, allocations))
    if len(samples) != SAMPLE_COUNT:
        raise ValueError(f"got {len(samples)} {arm} samples, want {SAMPLE_COUNT}")
    return samples


def compile_command(output: str | Path) -> list[str]:
    return [
        "go",
        "test",
        f"-p={COMPILE_PARALLELISM}",
        "-c",
        "-o",
        str(output),
        "./hat/hatSql",
    ]


def compile_environment(scratch: str | Path) -> dict[str, str]:
    scratch_path = Path(scratch)
    environment = os.environ.copy()
    environment["GOMAXPROCS"] = str(COMPILE_PARALLELISM)
    environment["GOCACHE"] = str(scratch_path / "gocache")
    environment["GOTMPDIR"] = str(scratch_path)
    environment["TMPDIR"] = str(scratch_path)
    return environment


def medians(samples: list[tuple[float, float, float]]) -> tuple[float, float, float]:
    return tuple(statistics.median(sample[index] for sample in samples) for index in range(3))


def sample_spreads(samples: list[tuple[float, float, float]]) -> tuple[float, float, float]:
    if not samples:
        raise ValueError("cannot calculate spread for an empty benchmark window")
    spreads = []
    for metric in range(3):
        values = [sample[metric] for sample in samples]
        minimum = min(values)
        if minimum <= 0:
            raise ValueError("benchmark metrics must be positive")
        spreads.append(max(values) / minimum - 1)
    return tuple(spreads)


def relative_median_drift(
    first: tuple[float, float, float], repeat: tuple[float, float, float]
) -> float:
    return max(
        max(first[index], repeat[index]) / min(first[index], repeat[index]) - 1
        for index in range(3)
    )


def write_evidence(name: str, output: str) -> Path:
    evidence_dir = ROOT / EVIDENCE
    evidence_dir.mkdir(parents=True, exist_ok=True)
    path = evidence_dir / f"{name}.log"
    path.write_text(output, encoding="utf-8")
    return path


def run_arm(binary: Path, scratch: Path, arm: str, phase: str) -> list[tuple[float, float, float]] | None:
    command = [
        str(binary),
        "-test.run=^$",
        f"-test.bench=^BenchmarkSQLLimitByIndexedCallback/{arm}$",
        "-test.benchmem",
        f"-test.benchtime={BENCHTIME}",
        f"-test.count={SAMPLE_COUNT}",
        "-test.cpu=1",
    ]
    environment = os.environ.copy()
    environment["GOMAXPROCS"] = "1"
    environment["TMPDIR"] = str(scratch)
    environment["GOTMPDIR"] = str(scratch)
    started = time.monotonic()
    result = subprocess.run(command, cwd=ROOT, env=environment, capture_output=True, text=True, check=False)
    elapsed = time.monotonic() - started
    print(f"stage={phase} elapsed={elapsed:.3f}s exit={result.returncode}")
    if result.stdout:
        print(result.stdout, end="" if result.stdout.endswith("\n") else "\n")
    if result.stderr:
        print(result.stderr, end="" if result.stderr.endswith("\n") else "\n", file=sys.stderr)
    output = result.stdout + ("\n" + result.stderr if result.stderr else "")
    evidence_path = write_evidence(phase, output)
    print(f"evidence={evidence_path.relative_to(ROOT)}")
    if result.returncode != 0:
        return None
    try:
        return parse_benchmark_samples(output, arm)
    except ValueError as error:
        print(f"benchmark_output=error reason={error}")
        return None


def temp_audit() -> bool:
    started = time.monotonic()
    result = subprocess.run(
        ["make", "-s", "optimization-tmp-current-status"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    print(f"temp_audit_elapsed={time.monotonic() - started:.3f}s exit={result.returncode}")
    if result.stderr:
        print(result.stderr, end="" if result.stderr.endswith("\n") else "\n", file=sys.stderr)
    if result.stdout:
        print(result.stdout, end="" if result.stdout.endswith("\n") else "\n")
    return result.returncode == 0 and '"total": 0' in result.stdout and '"remaining": []' in result.stdout


def verify_parity(binary: Path, environment: dict[str, str]) -> bool:
    # A successful test process may have matched zero tests on primary.
    started = time.monotonic()
    result = subprocess.run(
        [str(binary), "-test.v", "-test.run=^(" + "|".join(PARITY_TESTS) + ")$"],
        cwd=ROOT, env=environment, capture_output=True, text=True, check=False,
    )
    print(f"stage=parity elapsed={time.monotonic() - started:.3f}s exit={result.returncode}")
    passed = {line.split()[2] for line in result.stdout.splitlines()
              if line.startswith("--- PASS: ") and len(line.split()) >= 3}
    missing = set(PARITY_TESTS) - passed
    if result.returncode or missing:
        print(f"schedule=blocked missing_passes={','.join(sorted(missing))}")
        print(result.stdout, result.stderr, file=sys.stderr)
        return False
    return True


def run_schedule() -> int:
    with tempfile.TemporaryDirectory(prefix="hatrie-sql-limit-by-aa.", dir="/tmp") as scratch_name:
        scratch = Path(scratch_name)
        binary = scratch / "hatSql.test"
        environment = compile_environment(scratch)

        if not gate("pre-compile"):
            return 2
        compile_started = time.monotonic()
        compile_result = subprocess.run(
            compile_command(binary),
            cwd=ROOT,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
        )
        print(f"stage=compile elapsed={time.monotonic() - compile_started:.3f}s exit={compile_result.returncode}")
        if compile_result.stdout:
            print(compile_result.stdout, end="" if compile_result.stdout.endswith("\n") else "\n")
        if compile_result.stderr:
            print(compile_result.stderr, end="" if compile_result.stderr.endswith("\n") else "\n", file=sys.stderr)
        if compile_result.returncode != 0:
            return 1
        if not verify_parity(binary, environment):
            return 1

        if not gate("post-compile-control-A"):
            return 2
        control_first = run_arm(binary, scratch, "control", "control-A")
        if control_first is None:
            return 1
        first_spreads = sample_spreads(control_first)
        print(
            "control_A_spread="
            + "/".join(f"{spread * 100:.2f}%" for spread in first_spreads)
            + f" metrics=ns/B/allocs limit={MAX_AA_DRIFT * 100:.2f}%"
        )
        if max(first_spreads) > MAX_AA_DRIFT:
            print(f"candidate=not_run reason=unstable_control_A evidence={EVIDENCE}")
            return 3

        if not gate("pre-control-B"):
            return 2
        control_repeat = run_arm(binary, scratch, "control", "control-B")
        if control_repeat is None:
            return 1
        repeat_spreads = sample_spreads(control_repeat)
        print(
            "control_B_spread="
            + "/".join(f"{spread * 100:.2f}%" for spread in repeat_spreads)
            + f" metrics=ns/B/allocs limit={MAX_AA_DRIFT * 100:.2f}%"
        )
        if max(repeat_spreads) > MAX_AA_DRIFT:
            print(f"candidate=not_run reason=unstable_control_B evidence={EVIDENCE}")
            return 3

        first_median = medians(control_first)
        repeat_median = medians(control_repeat)
        aa_drift = relative_median_drift(first_median, repeat_median)
        print(
            "control_A_median="
            + "/".join(f"{metric:.0f}" for metric in first_median)
            + " ns/B/allocs; control_B_median="
            + "/".join(f"{metric:.0f}" for metric in repeat_median)
            + " ns/B/allocs; "
            f"aa_drift={aa_drift * 100:.2f}% limit={MAX_AA_DRIFT * 100:.2f}%"
        )
        if aa_drift > MAX_AA_DRIFT:
            print(f"candidate=not_run reason=unstable_unchanged_source evidence={EVIDENCE}")
            return 3

        if not gate("pre-indexed-candidate"):
            return 2
        candidate = run_arm(binary, scratch, "candidate", "candidate")
        if candidate is None:
            return 1
        baseline = first_median
        candidate_median = medians(candidate)
        ratios = tuple(candidate_median[index] / baseline[index] for index in range(3))
        candidate_spreads = sample_spreads(candidate)
        within_tradeoff = all(ratio <= 1 + MAX_REGRESSION for ratio in ratios)
        noticeable_gain = any(ratio <= 1 - MIN_IMPROVEMENT for ratio in ratios)
        accepted = max(candidate_spreads) <= MAX_AA_DRIFT and within_tradeoff and noticeable_gain
        print(
            "candidate_median="
            + "/".join(f"{metric:.0f}" for metric in candidate_median)
            + " ns/B/allocs; "
            f"ratios_vs_control={ratios[0]:.3f}x/{ratios[1]:.3f}x/{ratios[2]:.3f}x; "
            + "candidate_spread="
            + "/".join(f"{spread * 100:.2f}%" for spread in candidate_spreads)
            + " metrics=ns/B/allocs"
        )
        print(f"candidate={'accept' if accepted else 'reject'} evidence={EVIDENCE}")
        return 0 if accepted else 3


def main() -> int:
    if SCHEDULE in {"v1", "v2", "v3"}:
        print(f"schedule={SCHEDULE} closed see=CP4207 runner_not_invoked")
        return 3
    try:
        active = active_sql_test_processes()
    except RuntimeError as error:
        print(f"process_check=error reason={error}; runner_not_invoked")
        return 1
    if active:
        print("process_check=busy matching_sql_test=active; runner_not_invoked")
        for line in active:
            print(line)
        return 2
    if existing_evidence():
        print(f"schedule=closed evidence={EVIDENCE}; same schedule will not be retried")
        return 3

    result = 1
    schedule_started = time.monotonic()
    try:
        result = run_schedule()
    finally:
        print(f"schedule_elapsed={time.monotonic() - schedule_started:.3f}s completed_at={now_sgt()}")
        print(f"scratch_cleanup=complete schedule_finished_at={now_sgt()}")
        audit_ok = temp_audit()
        if not audit_ok:
            print("temp_audit=failed")
            result = 1
    return result


if __name__ == "__main__":
    raise SystemExit(main())
