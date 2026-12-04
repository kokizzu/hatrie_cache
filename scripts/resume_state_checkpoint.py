#!/usr/bin/env python3
"""Read-only checkpoint for safely resuming the optimization task."""

from __future__ import annotations

import subprocess
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def run_git(*args: str) -> str:
    result = subprocess.run(
        ["git", *args], cwd=ROOT, text=True, stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT, check=False,
    )
    return result.stdout.strip() or f"(exit {result.returncode}, no output)"


def show_tail(path: Path, lines: int) -> None:
    print(f"\n## {path.relative_to(ROOT)}")
    if not path.is_file():
        print("MISSING")
        return
    content = path.read_text(errors="replace").splitlines()
    print(f"bytes={path.stat().st_size} lines={len(content)}")
    for line in content[-lines:]:
        print(line)


def main() -> int:
    print("## Git state")
    for label, value in (
        ("branch", run_git("branch", "--show-current")),
        ("status", run_git("status", "--short", "--branch")),
        ("remotes", run_git("remote", "-v")),
        ("origin default ref", run_git("symbolic-ref", "refs/remotes/origin/HEAD")),
        ("origin/master", run_git("rev-parse", "--verify", "origin/master^{commit}")),
        ("local master", run_git("rev-parse", "--verify", "master^{commit}")),
    ):
        print(f"{label}: {value}")

    print("\n## Resume helper state")
    for name in (
        "scripts/go-test-isolated.sh",
        "scripts/optimization_expected_red.py",
        "scripts/optimization_tmp_status.py",
        "scripts/branch_review_restore_wire_values_test.py",
        "make/optimization.mk",
    ):
        path = ROOT / name
        print(f"{name}: {'present' if path.exists() else 'missing'}")
        if path.is_file() and name.endswith("go-test-isolated.sh"):
            print(f"  bytes={path.stat().st_size}")

    show_tail(ROOT / "GOAL_PROGRESS.md", 70)
    show_tail(ROOT / "TMP_TEST_CLEANUP_20261010.md", 24)
    show_tail(ROOT / "BENCHMARK.md", 55)

    makefile = ROOT / "Makefile"
    if makefile.is_file():
        print(f"\nMakefile size: {makefile.stat().st_size} bytes")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
