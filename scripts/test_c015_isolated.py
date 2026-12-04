#!/usr/bin/env python3
"""Run the C015 predicate package with owned Go scratch and durable output."""

from __future__ import annotations

import os
import re
import subprocess
import tempfile
import time
from pathlib import Path


def main() -> int:
    evidence = Path("recovery-artifacts/makefile-split-c015-20261204")
    evidence.mkdir(parents=True, exist_ok=True)
    log_path = evidence / f"test-c015-{time.time_ns()}.log"
    scratch_path: Path | None = None
    exit_code = 1
    status_total: int | None = None
    status_exit = 1
    try:
        with tempfile.TemporaryDirectory(prefix="hatrie-go-test-values.", dir="/tmp") as scratch:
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
                output.write("command: go test ./hat/hatPredicate\n")
                output.flush()
                result = subprocess.run(
                    ["go", "test", "./hat/hatPredicate"],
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
        title = f"## C015 target test cleanup — {log_path.stem}"
        receipt = (
            f"\n{title}\n\n"
            "- Test target: `make test-c015`; isolated Go package test `./hat/hatPredicate`.\n"
            f"- Result: exit code `{exit_code}`; runner scratch removed: `{str(scratch_removed).lower()}`.\n"
            f"- Durable output: `{log_path}`.\n"
            f"- Immediate `make optimization-tmp-current-status`: exit `{status_exit}`, total `{status_total}`.\n"
        )
        current = cleanup_doc.read_text(encoding="utf-8")
        if title not in current:
            with cleanup_doc.open("a", encoding="utf-8") as output:
                output.write(receipt)
    print(f"log: {log_path}")
    print(f"exit_code: {exit_code}")
    print(f"scratch_removed: {str(scratch_removed).lower()}")
    print(f"tmp_status_total: {status_total}")
    if not scratch_removed or status_exit != 0 or status_total != 0:
        return 2
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
