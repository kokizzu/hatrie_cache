#!/usr/bin/env python3
"""Preflight and run the preregistered CH-030 v6 resource-envelope schedule."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

from t_u50_benchmark_gate import HostSample, inspect_host_gate


ROW_COUNTS = (10_000,)
PRESENCE_PERCENTAGES = (10, 75)
PATH_COUNTS = (2, 8, 32)
BLOCK_COUNT = 8
ARM_DURATION = "1s"
RESOURCE_SAMPLES = 8
RESOURCE_QUERIES = 4
BLOCK_ORDERS = (("A", "B", "B", "A"), ("B", "A", "A", "B"))
EVIDENCE_DIR = "recovery-artifacts/ch030-dynamic-map-exists-20261218-v6"
RECEIPT_PATH = f"{EVIDENCE_DIR}/aa-schedule-v6.json"
TEST_RUN = r"^TestCH030DynamicMapExistsUnchangedSourceAAV6$"
RUN_ENV = "HATRIE_CH030_DYNAMIC_MAP_EXISTS_AA_V6"


def block_order(index: int) -> tuple[str, str, str, str]:
    """Return the preregistered alternating ABBA/BAAB arm order."""
    if not 0 <= index < BLOCK_COUNT:
        raise ValueError(f"block index must be in [0, {BLOCK_COUNT}), got {index}")
    return BLOCK_ORDERS[index % len(BLOCK_ORDERS)]


def build_runner_command(repo: Path) -> list[str]:
    """Build the isolated, one-CPU Go test command used for the v6 schedule."""
    return [
        sys.executable,
        str(repo / "scripts/optimization_go_test_runner.py"),
        "--mode",
        "test",
        "--package",
        "./hat/hatSql",
        "--run",
        TEST_RUN,
        "--cpu",
        "1",
        "--gomaxprocs",
        "1",
        "--pin-one-cpu",
        "--verbose",
        "--evidence",
        EVIDENCE_DIR,
    ]


def inspect_current_host() -> tuple[HostSample, tuple[str, ...]]:
    """Read a fresh load and logical CPU sample through the shared 8/8 parser."""
    loadavg_text = Path("/proc/loadavg").read_text(encoding="utf-8")
    cpu_result = subprocess.run(["nproc"], capture_output=True, check=True, text=True)
    logical_cpus = int(cpu_result.stdout.strip())
    return inspect_host_gate(loadavg_text, logical_cpus)


def write_schedule_receipt(repo: Path, *, started_at: str | None = None) -> Path:
    """Create the durable v6 one-shot receipt without replacing prior evidence."""
    receipt = repo / RECEIPT_PATH
    receipt.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "schedule": "FTS-011-v6",
        "started_at": started_at
        or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "rows": list(ROW_COUNTS),
        "presence_percentages": list(PRESENCE_PERCENTAGES),
        "path_counts": list(PATH_COUNTS),
        "blocks_per_cell": BLOCK_COUNT,
        "arm_duration": ARM_DURATION,
        "resource_samples": RESOURCE_SAMPLES,
        "resource_queries": RESOURCE_QUERIES,
        "resource_summary": "upper-median-nearest-rank-p80-and-maximum",
        "control_resource_gate": "exact-upper-median-and-p80-per-arm",
        "candidate_resource_gate": "median-p80-and-maximum-bytes-and-allocations-no-worse",
        "block_orders": [list(block_order(index)) for index in range(BLOCK_COUNT)],
        "resource_method": "eight-fixed-work-samples-of-four-queries-gc-disabled-per-sample",
        "timing_method": "separate-ordinary-gc-abba-baab-blocks",
    }
    descriptor = os.open(receipt, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as output:
        json.dump(payload, output, sort_keys=True, indent=2)
        output.write("\n")
        output.flush()
        os.fsync(output.fileno())
    return receipt


def run_schedule(
    repo: Path,
    *,
    inspect_host=None,
    runner=None,
    started_at: str | None = None,
) -> int:
    """Gate, consume the one-shot receipt, and invoke the isolated runner."""
    receipt = repo / RECEIPT_PATH
    if receipt.exists():
        print(
            f"schedule=closed receipt_exists={RECEIPT_PATH}; runner_not_invoked",
            file=sys.stderr,
        )
        return 2

    host_inspector = inspect_host or inspect_current_host
    run_process = runner or subprocess.run
    try:
        sample, failures = host_inspector()
    except (OSError, subprocess.CalledProcessError, ValueError) as error:
        print(f"host_gate=error reason={error}; runner_not_invoked", file=sys.stderr)
        return 1

    if failures:
        print(
            f"host_gate=defer load={sample.load_text} runnable={sample.runnable} "
            f"cpus={sample.cpus} limit=8/8 on 32 CPUs "
            f"failed={','.join(failures)}; runner_not_invoked",
            flush=True,
        )
        return 0

    print(
        f"host_gate=pass load={sample.load_text} runnable={sample.runnable} "
        f"cpus={sample.cpus} limit=8/8",
        flush=True,
    )
    environment = os.environ.copy()
    environment[RUN_ENV] = "1"
    command = build_runner_command(repo)
    try:
        write_schedule_receipt(repo, started_at=started_at)
    except FileExistsError:
        print(
            f"schedule=closed receipt_exists={RECEIPT_PATH}; runner_not_invoked",
            file=sys.stderr,
        )
        return 2
    return run_process(command, cwd=repo, env=environment, check=False).returncode


def main() -> int:
    return run_schedule(Path(__file__).resolve().parents[1])


if __name__ == "__main__":
    raise SystemExit(main())
