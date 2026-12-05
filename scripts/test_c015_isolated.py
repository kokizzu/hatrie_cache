#!/usr/bin/env python3
"""Run a Go test target with owned scratch, durable output, and cleanup receipt."""

from __future__ import annotations

import os
import re
import subprocess
import tempfile
import time
from pathlib import Path


def main() -> int:
    test_package = os.environ.get("GO_TEST_PACKAGE", "./hat/hatPredicate")
    test_run = os.environ.get("GO_TEST_RUN", "")
    test_mode = os.environ.get("GO_TEST_MODE", "test")
    verbose = os.environ.get("GO_TEST_VERBOSE", "").strip().lower() in {"1", "true", "yes"}
    test_count = os.environ.get("GO_TEST_COUNT", "1")
    benchmark = os.environ.get("GO_TEST_BENCH", "")
    benchmark_time = os.environ.get("GO_TEST_BENCHTIME", "")
    test_target = os.environ.get("GO_TEST_TARGET", "make test-c015")
    test_label = os.environ.get("GO_TEST_LABEL", "C015 target test")
    scratch_prefix = os.environ.get("GO_TEST_SCRATCH_PREFIX", "hatrie-go-test-values.")
    if test_mode not in {"test", "race", "bench"}:
        raise SystemExit(f"unsupported GO_TEST_MODE: {test_mode}")
    if not test_count.isdigit() or int(test_count) < 1:
        raise SystemExit(f"invalid GO_TEST_COUNT: {test_count}")
    benchmark_time_pattern = r"(?:[0-9]+x|[0-9]+(?:\.[0-9]+)?(?:ns|us|µs|ms|s|m|h))"
    if test_mode == "bench" and (not benchmark or not re.fullmatch(benchmark_time_pattern, benchmark_time)):
        raise SystemExit("bench mode requires GO_TEST_BENCH and GO_TEST_BENCHTIME=<count>x or a Go duration")
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", scratch_prefix):
        raise SystemExit(f"invalid GO_TEST_SCRATCH_PREFIX: {scratch_prefix}")
    evidence = Path(os.environ.get("GO_TEST_EVIDENCE_DIR", "recovery-artifacts/makefile-split-c015-20261204"))
    evidence.mkdir(parents=True, exist_ok=True)
    log_path = evidence / f"go-test-{time.time_ns()}.log"
    command = ["go", "test", f"-count={test_count}"]
    if test_mode == "race":
        command.insert(2, "-race")
    if test_mode == "bench":
        command.extend(["-run", test_run or "^$", "-bench", benchmark, "-benchmem", "-benchtime", benchmark_time])
    elif test_run:
        command.extend(["-run", test_run])
    if verbose:
        command.append("-v")
    command.append(test_package)
    scratch_path: Path | None = None
    exit_code = 1
    status_total: int | None = None
    status_exit = 1
    try:
        with tempfile.TemporaryDirectory(prefix=scratch_prefix, dir="/tmp") as scratch:
            scratch_path = Path(scratch)
            go_tmp = scratch_path / "gotmp"
            go_cache = scratch_path / "gocache"
            temp = scratch_path / "tmp"
            go_tmp.mkdir()
            go_cache.mkdir()
            temp.mkdir()
            env = os.environ.copy()
            env.update({"GOTMPDIR": str(go_tmp), "GOCACHE": str(go_cache), "TMPDIR": str(temp)})
            with log_path.open("w", encoding="utf-8") as output:
                output.write(f"command: {' '.join(command)}\n")
                output.flush()
                result = subprocess.run(
                    command,
                    env=env,
                    stdout=output,
                    stderr=subprocess.STDOUT,
                    check=False,
                )
                exit_code = result.returncode
    finally:
        scratch_removed = scratch_path is None or not scratch_path.exists()
        status_env = os.environ.copy()
        status_env.pop("MAKEFLAGS", None)
        status_env.pop("MAKELEVEL", None)
        status = subprocess.run(
            ["make", "optimization-tmp-current-status"],
            env=status_env,
            capture_output=True,
            text=True,
            check=False,
        )
        status_exit = status.returncode
        match = re.search(r'"total"\s*:\s*(\d+)', status.stdout)
        if match:
            status_total = int(match.group(1))
        with log_path.open("a", encoding="utf-8") as output:
            output.write(status.stdout)
            output.write(status.stderr)
            output.write(
                f"exit_code: {exit_code}\nscratch_removed: {str(scratch_removed).lower()}\n"
                f"tmp_status_exit: {status_exit}\ntmp_status_total: {status_total}\n"
            )
        cleanup_doc = Path("TMP_TEST_CLEANUP_20261010.md")
        title = f"## {test_label} cleanup — {log_path.stem}"
        run_kind = "Go benchmark" if test_mode == "bench" else "Go package test"
        receipt = (
            f"\n{title}\n\n"
            f"- Test target: `{test_target}`; isolated {run_kind} `{test_package}` with mode `{test_mode}`.\n"
            f"- Result: exit code `{exit_code}`; runner scratch removed: `{str(scratch_removed).lower()}`.\n"
            f"- Durable output: `{log_path}`.\n"
            f"- Immediate `make optimization-tmp-current-status`: exit `{status_exit}`, total `{status_total}`.\n"
        )
        current = cleanup_doc.read_text(encoding="utf-8")
        if title not in current:
            with cleanup_doc.open("a", encoding="utf-8") as output:
                output.write(receipt)
    print(f"log: {log_path}")
    print(f"test_target: {test_target}")
    print(f"exit_code: {exit_code}")
    print(f"scratch_removed: {str(scratch_removed).lower()}")
    print(f"tmp_status_total: {status_total}")
    if not scratch_removed or status_exit != 0 or status_total != 0:
        return 2
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
