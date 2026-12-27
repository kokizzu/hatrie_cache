#!/usr/bin/env python3
"""Run the preregistered paired CH-038 bitmap set-operation gate."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import shutil
import statistics
import subprocess
import tarfile
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path

from optimization_go_test_runner import read_proc_stat_cpu_times, select_least_busy_cpu
from t_u50_benchmark_gate import inspect_host_gate


PAIR_COUNT = 10
BENCHTIME = "500ms"
BENCHMARK_NAME = "BenchmarkCH038BitmapSetOps"
SHAPES = (
    "dense-dense-overlap",
    "sparse-sparse-overlap-disjoint",
    "mixed-sparse-dense",
)
OPERATIONS = ("BITMAP_OR", "BITMAP_AND", "BITMAP_XOR")
WORKLOADS = tuple(f"{shape}/{operation}" for shape in SHAPES for operation in OPERATIONS)
FIXTURE_FILES = ("hat/hatSql/ch038_bitmap_setops_benchmark_test.go",)
CANDIDATE_SOURCE_FILES = ("hat/hatSql/bitmap_aggregates.go",)
STREAMING_FRAGMENT = "hat/hatSql/testdata/ch038_streaming.go.txt"
PRIMARY_SHA = "79aedf9750a68790bdec4df0d4e884ac3494f5a9e6155ac60d5a09703f8929e1"
CANDIDATE_SHA = "cd8ab7e7899f3c8d6661b594fbbe6a82d39e6fdb298c5dd04c14138388b7c8a8"
FIXTURE_SHA = "6c2ccf7e9eee380a055ee7eecd326f2996e4df8964b833976fa3d941e08820b4"
SCHEDULE_002_RECEIPT = (
    "recovery-artifacts/ch038-bitmap-setops-schedule-002-20261223/receipt.json"
)


@dataclass(frozen=True)
class Measurement:
    pair: int
    case: str
    variant: str
    ns_per_op: float
    bytes_per_op: int
    allocs_per_op: int


def validate_schedule_id(schedule_id: str) -> str:
    """Refuse replay of schedule 001 and accept only the preregistered 002."""
    if schedule_id == "001":
        raise ValueError("schedule 001 is closed; use its recorded result")
    if schedule_id != "002":
        raise ValueError(f"unsupported CH-038 schedule {schedule_id!r}; only 002 is open")
    return schedule_id


def ensure_schedule_available(receipt_path: Path) -> None:
    """Reject a schedule whose one-shot receipt already exists."""
    if receipt_path.exists():
        raise RuntimeError(
            f"schedule receipt already exists; refusing replay: {receipt_path}"
        )


def claim_schedule_receipt(receipt_path: Path, schedule_id: str) -> None:
    """Atomically claim the one-shot schedule before its first A/A timing."""
    receipt_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        descriptor = os.open(
            receipt_path,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL,
            0o600,
        )
    except FileExistsError as error:
        raise RuntimeError(
            f"schedule receipt already exists; refusing replay: {receipt_path}"
        ) from error

    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as receipt:
            json.dump(
                {
                    "schedule_id": schedule_id,
                    "status": "running",
                    "started_unix": time.time(),
                },
                receipt,
                indent=2,
                sort_keys=True,
            )
            receipt.write("\n")
            receipt.flush()
            os.fsync(receipt.fileno())
    except BaseException:
        receipt_path.unlink(missing_ok=True)
        raise


def close_schedule_receipt(
    receipt_path: Path,
    schedule_id: str,
    *,
    exit_code: int,
    outcome: str,
) -> None:
    """Atomically persist a terminal outcome for the consumed schedule."""
    receipt = {
        "schedule_id": schedule_id,
        "status": "closed",
        "exit_code": exit_code,
        "outcome": outcome,
        "finished_unix": time.time(),
    }
    temporary_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=receipt_path.parent,
            prefix=".ch038-receipt-",
            suffix=".tmp",
            delete=False,
        ) as temporary:
            temporary_path = Path(temporary.name)
            json.dump(receipt, temporary, indent=2, sort_keys=True)
            temporary.write("\n")
            temporary.flush()
            os.fsync(temporary.fileno())
        os.replace(temporary_path, receipt_path)
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)


def build_pair_schedule(pair_count: int) -> list[tuple[int, str, str]]:
    """Return alternating AB/BA samples for every preregistered workload."""
    if pair_count < 1:
        raise ValueError("pair_count must be positive")
    schedule: list[tuple[int, str, str]] = []
    for pair in range(1, pair_count + 1):
        arms = ("baseline", "candidate") if pair % 2 else ("candidate", "baseline")
        for case in WORKLOADS:
            for variant in arms:
                schedule.append((pair, case, variant))
    return schedule


def build_runner_command() -> list[str]:
    """Build the fixed one-CPU Go benchmark invocation."""
    return [
        "go",
        "test",
        "-run",
        "^$",
        "-bench",
        f"^{BENCHMARK_NAME}$",
        "-benchmem",
        f"-benchtime={BENCHTIME}",
        "-count=1",
        "-cpu=1",
        "./hat/hatSql",
    ]


def build_warmup_command() -> list[str]:
    """Build and start the focused test binary without a timed benchmark."""
    return [
        "go",
        "test",
        "-run",
        "^$",
        "-bench",
        "^$",
        "-count=1",
        "-cpu=1",
        "./hat/hatSql",
    ]


def parse_benchmark_output(
    output: str, benchmark_name: str = BENCHMARK_NAME
) -> tuple[float, int, int]:
    """Extract ns/op, B/op and allocs/op from one Go benchmark line."""
    pattern = re.compile(
        rf"^{re.escape(benchmark_name)}(?:-\d+)?\s+\d+\s+"
        rf"((?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?)\s+ns/op\s+"
        rf"(\d+)\s+B/op\s+(\d+)\s+allocs/op\s*$"
    )
    for line in output.splitlines():
        match = pattern.match(line.strip())
        if match:
            return float(match.group(1)), int(match.group(2)), int(match.group(3))
    observed_lines = [
        line.strip()
        for line in output.splitlines()
        if benchmark_name in line or "ns/op" in line
    ]
    if not observed_lines:
        observed_lines = [
            line.strip() for line in output.splitlines() if line.strip()
        ][-3:]
    observed = " | ".join(observed_lines[:3])[:500]
    raise ValueError(
        f"missing complete benchmark result for {benchmark_name}; observed={observed!r}"
    )


def _index_measurements(
    measurements: list[Measurement], pair_count: int
) -> dict[tuple[int, str, str], Measurement] | None:
    expected = {
        (pair, case, variant)
        for pair in range(1, pair_count + 1)
        for case in WORKLOADS
        for variant in ("baseline", "candidate")
    }
    actual = [(item.pair, item.case, item.variant) for item in measurements]
    if len(actual) != len(set(actual)) or set(actual) != expected:
        return None
    if any(item.ns_per_op <= 0 for item in measurements):
        return None
    return {(item.pair, item.case, item.variant): item for item in measurements}


def _summarize(
    measurements: list[Measurement], pair_count: int
) -> dict[str, dict[str, float | int]]:
    indexed = _index_measurements(measurements, pair_count)
    if indexed is None:
        return {}

    summaries: dict[str, dict[str, float | int]] = {}
    for case in WORKLOADS:
        baseline = [indexed[(pair, case, "baseline")] for pair in range(1, pair_count + 1)]
        candidate = [indexed[(pair, case, "candidate")] for pair in range(1, pair_count + 1)]
        ratios = [right.ns_per_op / left.ns_per_op for left, right in zip(baseline, candidate)]
        median_baseline_ns = statistics.median(item.ns_per_op for item in baseline)
        median_candidate_ns = statistics.median(item.ns_per_op for item in candidate)
        summaries[case] = {
            "median_ns_ratio": round(median_candidate_ns / median_baseline_ns, 6),
            "median_paired_ns_ratio": round(statistics.median(ratios), 6),
            "pairs_within_10pct": sum(0.9 <= ratio <= 1.1 for ratio in ratios),
            "median_baseline_ns_per_op": median_baseline_ns,
            "median_candidate_ns_per_op": median_candidate_ns,
            "median_baseline_bytes_per_op": statistics.median(item.bytes_per_op for item in baseline),
            "median_candidate_bytes_per_op": statistics.median(item.bytes_per_op for item in candidate),
            "median_baseline_allocs_per_op": statistics.median(item.allocs_per_op for item in baseline),
            "median_candidate_allocs_per_op": statistics.median(item.allocs_per_op for item in candidate),
        }
    return summaries


def evaluate_aa_calibration(
    measurements: list[Measurement], pair_count: int = PAIR_COUNT
) -> tuple[bool, dict[str, dict[str, float | int]]]:
    """Apply the registered A/A ratio, pair-stability and resource gates."""
    summaries = _summarize(measurements, pair_count)
    if len(summaries) != len(WORKLOADS):
        return False, summaries

    accepted = True
    required_pairs = math.ceil(pair_count * 0.8)
    for summary in summaries.values():
        ratio = float(summary["median_ns_ratio"])
        accepted = accepted and 0.95 <= ratio <= 1.05
        accepted = accepted and int(summary["pairs_within_10pct"]) >= required_pairs
        accepted = accepted and (
            summary["median_baseline_bytes_per_op"]
            == summary["median_candidate_bytes_per_op"]
        )
        accepted = accepted and (
            summary["median_baseline_allocs_per_op"]
            == summary["median_candidate_allocs_per_op"]
        )
    return accepted, summaries


def evaluate_candidate(
    measurements: list[Measurement], pair_count: int = PAIR_COUNT
) -> tuple[bool, dict[str, dict[str, float | int]]]:
    """Apply exact resource and latency limits after the parity test passes."""
    summaries = _summarize(measurements, pair_count)
    if len(summaries) != len(WORKLOADS):
        return False, summaries

    accepted = True
    for case, summary in summaries.items():
        operation = case.rsplit("/", 1)[1]
        ratio = float(summary["median_ns_ratio"])
        accepted = accepted and ratio <= 1.03
        accepted = accepted and (
            summary["median_candidate_bytes_per_op"]
            <= summary["median_baseline_bytes_per_op"]
        )
        accepted = accepted and (
            summary["median_candidate_allocs_per_op"]
            <= summary["median_baseline_allocs_per_op"]
        )
        if operation in {"BITMAP_AND", "BITMAP_XOR"}:
            accepted = accepted and (
                summary["median_candidate_allocs_per_op"]
                <= summary["median_baseline_allocs_per_op"] - 1
            )
    return accepted, summaries


def archive_primary(repo: Path, destination: Path) -> None:
    destination.mkdir(parents=True)
    archive_path = destination.parent / f"{destination.name}.tar"
    with archive_path.open("wb") as archive_file:
        subprocess.run(["git", "archive", "HEAD"], cwd=repo, stdout=archive_file, check=True)
    try:
        with tarfile.open(archive_path, "r:") as archive:
            archive.extractall(destination, filter="data")
    finally:
        archive_path.unlink(missing_ok=True)


def overlay_files(repo: Path, destination: Path, relative_paths: tuple[str, ...]) -> None:
    for relative_path in relative_paths:
        source = repo / relative_path
        if not source.is_file():
            raise FileNotFoundError(f"required source is missing: {relative_path}")
        target = destination / relative_path
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, target)


def _go_environment(private_temp: Path) -> dict[str, str]:
    environment = os.environ.copy()
    environment["GOMAXPROCS"] = "1"
    environment["GOCACHE"] = str(private_temp / "gocache")
    environment["GOTMPDIR"] = str(private_temp)
    environment["TMPDIR"] = str(private_temp)
    environment["GOWORK"] = "off"
    return environment


def _run_go_command(
    workspace: Path,
    command: list[str],
    private_temp: Path,
    label: str,
    *,
    environment_updates: dict[str, str] | None = None,
    pinned_cpu: int | None = None,
) -> tuple[subprocess.CompletedProcess[str], float]:
    environment = _go_environment(private_temp)
    if environment_updates:
        environment.update(environment_updates)
    started = time.monotonic()
    result = subprocess.run(
        command,
        cwd=workspace,
        env=environment,
        capture_output=True,
        check=False,
        text=True,
        preexec_fn=(
            (lambda: os.sched_setaffinity(0, {pinned_cpu}))
            if pinned_cpu is not None
            else None
        ),
    )
    elapsed = time.monotonic() - started
    if result.returncode:
        print(result.stdout, end="")
        print(result.stderr, end="")
        raise RuntimeError(f"{label} failed exit={result.returncode} wall_seconds={elapsed:.3f}")
    return result, elapsed


def require_parity_passes(output: str, name: str) -> None:
    test = "TestCH038BitmapSetOpsBenchmarkParity"
    required = {test, test + "/uint32-container-boundaries"}
    required.update(test + "/" + case for case in WORKLOADS)
    passed = set(re.findall(r"^[ \t]*--- PASS: (\S+) ", output, re.MULTILINE))
    missing = required - passed
    if missing:
        raise RuntimeError(f"{name} missing parity passes: {', '.join(sorted(missing))}")


def verify_parity(workspaces: dict[str, Path], private_temp: Path) -> None:
    command = [
        "go",
        "test",
        "-v",
        "-run",
        "^TestCH038BitmapSetOpsBenchmarkParity$",
        "-count=1",
        "./hat/hatSql",
    ]
    for name, workspace in workspaces.items():
        result, elapsed = _run_go_command(
            workspace, command, private_temp, f"parity workspace={name}"
        )
        require_parity_passes(result.stdout, name)
        print(f"parity workspace={name} result=pass wall_seconds={elapsed:.3f}", flush=True)
        if result.stdout.strip():
            print(result.stdout, end="")


def warm_workspaces(workspaces: dict[str, Path], private_temp: Path) -> None:
    command = build_warmup_command()
    for name, workspace in workspaces.items():
        _, elapsed = _run_go_command(workspace, command, private_temp, f"warmup workspace={name}")
        print(f"warmup workspace={name} wall_seconds={elapsed:.3f}", flush=True)


def inspect_current_host() -> tuple[object, tuple[str, ...]]:
    loadavg = Path("/proc/loadavg").read_text(encoding="utf-8")
    cpus = int(subprocess.run(["nproc"], check=True, capture_output=True, text=True).stdout)
    return inspect_host_gate(loadavg, cpus)


def pin_to_least_busy_cpu() -> tuple[int | None, str]:
    if not hasattr(os, "sched_getaffinity") or not hasattr(os, "sched_setaffinity"):
        return None, "affinity-unavailable"
    allowed = sorted(os.sched_getaffinity(0))
    if not allowed:
        return None, "no-allowed-cpus"
    before = read_proc_stat_cpu_times()
    time.sleep(0.25)
    after = read_proc_stat_cpu_times()
    cpu, method = select_least_busy_cpu(allowed, before, after)
    return cpu, method


def run_benchmark(
    workspace: Path,
    case: str,
    variant: str,
    private_temp: Path,
    pair: int,
    pinned_cpu: int | None,
    *,
    benchmark_arm: str | None = None,
) -> Measurement:
    shape, operation = case.split("/", 1)
    arm = benchmark_arm or variant
    result, elapsed = _run_go_command(
        workspace,
        build_runner_command(),
        private_temp,
        f"benchmark pair={pair} case={case} variant={variant}",
        environment_updates={
            "HATRIE_CH038_SHAPE": shape,
            "HATRIE_CH038_OPERATION": operation,
            "HATRIE_CH038_ARM": arm,
        },
        pinned_cpu=pinned_cpu,
    )
    output = "\n".join(part for part in (result.stdout, result.stderr) if part)
    ns_per_op, bytes_per_op, allocs_per_op = parse_benchmark_output(output)
    print(
        f"sample pair={pair:02d} case={case} variant={variant} "
        f"ns_op={ns_per_op:g} bytes_op={bytes_per_op} allocs_op={allocs_per_op} "
        f"wall_seconds={elapsed:.3f}",
        flush=True,
    )
    return Measurement(pair, case, variant, ns_per_op, bytes_per_op, allocs_per_op)


def _report_host_gate(phase: str) -> bool:
    sample, failures = inspect_current_host()
    status = "defer" if failures else "pass"
    print(
        f"host_gate={status} phase={phase} load={sample.load_text} "
        f"runnable={sample.runnable} cpus={sample.cpus} limit=8/8 "
        f"failed={','.join(failures) if failures else 'none'}",
        flush=True,
    )
    return not failures


def _run_registered_schedule(
    *,
    baseline_workspace: Path,
    candidate_workspace: Path,
    private_temp: Path,
    pinned_cpu: int | None,
) -> int:
    aa_measurements: list[Measurement] = []
    for pair, case, variant in build_pair_schedule(PAIR_COUNT):
        aa_measurements.append(
            run_benchmark(
                baseline_workspace,
                case,
                variant,
                private_temp,
                pair,
                pinned_cpu,
                benchmark_arm="baseline",
            )
        )

    aa_passed, aa_summaries = evaluate_aa_calibration(aa_measurements)
    print(f"aa_summary={json.dumps(aa_summaries, sort_keys=True)}")
    print(f"aa_calibration={'pass' if aa_passed else 'fail'}", flush=True)
    if not aa_passed:
        print("candidate_timing=skipped reason=aa_calibration_failed")
        return 1
    if not _report_host_gate("post-aa-before-candidate"):
        print("candidate_timing=skipped reason=host_gate_failed")
        return 2

    candidate_measurements: list[Measurement] = []
    for pair, case, variant in build_pair_schedule(PAIR_COUNT):
        workspace = baseline_workspace if variant == "baseline" else candidate_workspace
        candidate_measurements.append(
            run_benchmark(
                workspace,
                case,
                variant,
                private_temp,
                pair,
                pinned_cpu,
            )
        )

    accepted, summaries = evaluate_candidate(candidate_measurements)
    print(f"candidate_summary={json.dumps(summaries, sort_keys=True)}")
    print(f"candidate_gate={'pass' if accepted else 'fail'}", flush=True)
    return 0 if accepted else 1


def streaming_source(repo: Path, original: bytes) -> bytes:
    """Rebuild the reviewed CP4212 source without applying a stash to master."""
    if hashlib.sha256(original).hexdigest() != PRIMARY_SHA:
        raise RuntimeError("review changed CH-038 baseline before schedule 002")
    if hashlib.sha256((repo / FIXTURE_FILES[0]).read_bytes()).hexdigest() != FIXTURE_SHA:
        raise RuntimeError("review changed CH-038 fixture before schedule 002")
    start = original.index(b"func sqlCombineBitmaps(")
    end = original.index(b"func sqlBitmapMember(", start)
    fragment = (repo / STREAMING_FRAGMENT).read_bytes()
    prefix = original[:start].replace(b'\t"math"\n', b'\t"math"\n\t"math/bits"\n')
    candidate = prefix + fragment + b"\n" + original[end:]
    if hashlib.sha256(candidate).hexdigest() != CANDIDATE_SHA:
        raise RuntimeError("CH-038 candidate differs from CP4212")
    return candidate


def write_parity_overlay(repo: Path, scratch: Path) -> None:
    original = repo / CANDIDATE_SOURCE_FILES[0]
    replacement = scratch / original.name
    replacement.write_bytes(streaming_source(repo, original.read_bytes()))
    (scratch / "overlay.json").write_text(json.dumps({"Replace": {str(original): str(replacement)}}))


def run_workflow(
    repo: Path,
    private_temp: Path,
    schedule_id: str = "002",
    receipt_path: Path | None = None,
) -> int:
    validate_schedule_id(schedule_id)
    if receipt_path is None:
        receipt_path = repo / SCHEDULE_002_RECEIPT
    ensure_schedule_available(receipt_path)

    if not _report_host_gate("prewarm"):
        print("benchmark=skipped reason=host_gate_failed_before_warmup")
        return 2

    baseline_workspace = private_temp / "baseline"
    candidate_workspace = private_temp / "candidate"
    archive_primary(repo, baseline_workspace)
    archive_primary(repo, candidate_workspace)
    for workspace in (baseline_workspace, candidate_workspace):
        overlay_files(repo, workspace, FIXTURE_FILES)
    source = CANDIDATE_SOURCE_FILES[0]
    original = (baseline_workspace / source).read_bytes()
    if (repo / source).read_bytes() != original:
        raise RuntimeError("local bitmap edits differ from archived primary")
    (candidate_workspace / source).write_bytes(streaming_source(repo, original))
    if all(
        (baseline_workspace / path).read_bytes() == (candidate_workspace / path).read_bytes()
        for path in CANDIDATE_SOURCE_FILES
    ):
        raise RuntimeError("identical bitmap sources, check the CP4212 overlay before timing")

    workspaces = {"baseline": baseline_workspace, "candidate": candidate_workspace}
    verify_parity(workspaces, private_temp)
    warm_workspaces(workspaces, private_temp)

    pinned_cpu, pin_method = pin_to_least_busy_cpu()
    print(f"cpu_pin={pinned_cpu if pinned_cpu is not None else 'none'} method={pin_method}")
    if not _report_host_gate("post-warmup-before-aa"):
        print("aa_calibration=skipped reason=host_gate_failed")
        return 2
    claim_schedule_receipt(receipt_path, schedule_id)
    try:
        result_code = _run_registered_schedule(
            baseline_workspace=baseline_workspace,
            candidate_workspace=candidate_workspace,
            private_temp=private_temp,
            pinned_cpu=pinned_cpu,
        )
    except KeyboardInterrupt:
        close_schedule_receipt(
            receipt_path, schedule_id, exit_code=130, outcome="interrupted"
        )
        raise
    except Exception:
        close_schedule_receipt(
            receipt_path, schedule_id, exit_code=2, outcome="runner_error"
        )
        raise

    outcome = {
        0: "candidate_passed",
        1: "control_or_candidate_gate_failed",
        2: "post-control-host-gate_deferred",
    }.get(result_code, "runner_failed")
    close_schedule_receipt(
        receipt_path,
        schedule_id,
        exit_code=result_code,
        outcome=outcome,
    )
    print(f"schedule_receipt={receipt_path} status=closed outcome={outcome}")
    return result_code


def main(argv: list[str] | None = None) -> int:
    repo = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--schedule", required=True)
    arguments = parser.parse_args(argv)
    try:
        schedule_id = validate_schedule_id(arguments.schedule)
        receipt_path = repo / SCHEDULE_002_RECEIPT
        ensure_schedule_available(receipt_path)
    except (RuntimeError, ValueError) as error:
        print(f"benchmark_error={error}")
        return 2

    scratch_path: Path | None = None
    result_code = 0
    try:
        with tempfile.TemporaryDirectory(prefix="hatrie-ch038-bitmap-", dir="/tmp") as scratch:
            scratch_path = Path(scratch)
            try:
                result_code = run_workflow(
                    repo,
                    scratch_path,
                    schedule_id=schedule_id,
                    receipt_path=receipt_path,
                )
            except (OSError, RuntimeError, subprocess.CalledProcessError, ValueError) as error:
                print(f"benchmark_error={error}")
                result_code = 2
    except KeyboardInterrupt:
        result_code = 130

    if scratch_path is not None:
        if scratch_path.exists():
            print(f"scratch_removed=false path={scratch_path}")
            return 3
        print(f"scratch_removed=true path={scratch_path}")
    return result_code


if __name__ == "__main__":
    raise SystemExit(main())
