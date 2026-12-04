#!/usr/bin/env python3
"""Safely stage, review, commit, and publish the validated Values replay."""

from __future__ import annotations

import difflib
import subprocess
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
REMOTE_URL = "git@github.com:kokizzu/hatrie_cache.git"
EXPECTED_UPSTREAM = "origin/master"
PATHS = (
    "BENCHMARK.md",
    "GOAL_PROGRESS.md",
    "Makefile",
    "TMP_TEST_CLEANUP_20261010.md",
    "hat/hatCommand/wire.go",
    "hat/hatCommand/wire_values_test.go",
    "make/optimization.mk",
    "make/resume-state.mk",
    "recovery-artifacts/cmd-proto-values-reuse-upstream-20261204/baseline-benchmark.log",
    "recovery-artifacts/cmd-proto-values-reuse-upstream-20261204/baseline-parity.log",
    "recovery-artifacts/cmd-proto-values-reuse-upstream-20261204/candidate-benchmark.log",
    "recovery-artifacts/cmd-proto-values-reuse-upstream-20261204/candidate-contract.log",
    "recovery-artifacts/cmd-proto-values-reuse-upstream-20261204/candidate-package.log",
    "recovery-artifacts/cmd-proto-values-reuse-upstream-20261204/candidate-race.log",
    "recovery-artifacts/cmd-proto-values-reuse-upstream-20261204/candidate-vet.log",
    "recovery-artifacts/cmd-proto-values-reuse-upstream-20261204/expected-red.log",
    "scripts/branch_review_restore_wire_values_test.py",
    "scripts/go-test-isolated.sh",
    "scripts/optimization_expected_red.py",
    "scripts/optimization_fixture_syntax.py",
    "scripts/optimization_harness_syntax.py",
    "scripts/optimization_summarize_values_benchmarks.py",
    "scripts/optimization_publish_values.py",
    "scripts/optimization_normalize_benchmark_logs.py",
    "scripts/optimization_test_run.py",
    "scripts/optimization_tmp_status.py",
    "scripts/optimization_wire_values_review.py",
    "scripts/resume_state_checkpoint.py",
)


def git(*args: str, check: bool = True) -> str:
    result = subprocess.run(
        ["git", *args], cwd=ROOT, text=True, stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT, check=False,
    )
    if check and result.returncode:
        raise SystemExit(result.stdout)
    return result.stdout.strip()


def verify_primary() -> None:
    branch = git("branch", "--show-current")
    remote_url = git("remote", "get-url", "origin")
    default_ref = git("symbolic-ref", "refs/remotes/origin/HEAD")
    upstream = git("rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{u}")
    if (branch, remote_url, default_ref, upstream) != (
        "master", REMOTE_URL, "refs/remotes/origin/master", EXPECTED_UPSTREAM,
    ):
        raise SystemExit(
            f"primary verification failed: branch={branch}, remote={remote_url}, "
            f"default={default_ref}, upstream={upstream}"
        )
    print(f"verified {branch} -> {remote_url} ({upstream})")


def staged_paths() -> set[str]:
    output = git("diff", "--cached", "--name-only")
    return set(output.splitlines()) if output else set()


def stage_primary_include_only() -> None:
    """Stage the new include while leaving prior branch-review Make edits intact."""
    base_result = subprocess.run(
        ["git", "show", "HEAD:Makefile"], cwd=ROOT, text=True,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False,
    )
    if base_result.returncode:
        raise SystemExit(base_result.stdout)
    base = base_result.stdout
    include = "include make/resume-state.mk\n"
    if include in base:
        raise SystemExit("the upstream Makefile already includes make/resume-state.mk")
    desired = base + ("" if base.endswith("\n") else "\n") + include
    patch = "".join(difflib.unified_diff(
        base.splitlines(keepends=True), desired.splitlines(keepends=True),
        fromfile="a/Makefile", tofile="b/Makefile", n=3,
    ))
    applied = subprocess.run(
        ["git", "apply", "--cached"], cwd=ROOT, input=patch, text=True,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False,
    )
    if applied.returncode:
        raise SystemExit(applied.stdout)


def run(mode: str) -> int:
    verify_primary()
    if mode == "plan":
        print("explicit paths to stage:")
        for relative in PATHS:
            path = ROOT / relative
            print(f"  {'present' if path.exists() else 'MISSING'} {relative}")
        print("current staged paths:")
        print(git("diff", "--cached", "--name-only") or "  (none)")
        print("working tree:")
        print(git("status", "--short", "--branch"))
        return 0

    if mode == "stage":
        existing = staged_paths()
        if not existing.issubset(set(PATHS)):
            raise SystemExit(f"refusing to mix with pre-staged paths: {sorted(existing)}")
        missing = [relative for relative in PATHS if not (ROOT / relative).is_file()]
        if missing:
            raise SystemExit(f"cannot stage; expected paths missing: {missing}")
        if "Makefile" in existing:
            git("reset", "--", "Makefile")
        git("add", "--", *(relative for relative in PATHS if relative != "Makefile"))
        stage_primary_include_only()
        current = staged_paths()
        if current != set(PATHS):
            raise SystemExit(f"staged path mismatch: {sorted(current ^ set(PATHS))}")
        print(git("diff", "--cached", "--stat"))
        print(f"staged {len(current)} explicit paths")
        return 0

    if mode == "review":
        if staged_paths() != set(PATHS):
            raise SystemExit("staged path set does not match the reviewed Values replay")
        check = subprocess.run(
            ["git", "diff", "--cached", "--check"], cwd=ROOT, text=True,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False,
        )
        if check.returncode:
            print(check.stdout, end="")
            return check.returncode
        print("## Staged summary")
        print(git("diff", "--cached", "--stat"))
        print("## Source, fixture, and Makefile diff")
        print(git("diff", "--cached", "--", "Makefile", "hat/hatCommand/wire.go", "hat/hatCommand/wire_values_test.go", "make/optimization.mk", "make/resume-state.mk", "BENCHMARK.md"))
        print("## Current progress checkpoint (staged GOAL_PROGRESS.md tail)")
        print("\n".join(git("show", ":GOAL_PROGRESS.md").splitlines()[-60:]))
        print("## Cleanup receipts (staged TMP_TEST_CLEANUP_20261010.md tail)")
        print("\n".join(git("show", ":TMP_TEST_CLEANUP_20261010.md").splitlines()[-45:]))
        return 0

    if mode == "commit":
        if staged_paths() != set(PATHS):
            raise SystemExit("staged path set does not match the reviewed Values replay")
        check = subprocess.run(
            ["git", "diff", "--cached", "--check"], cwd=ROOT, text=True,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False,
        )
        if check.returncode:
            print(check.stdout, end="")
            return check.returncode
        result = subprocess.run(
            ["git", "commit", "-m", "perf(command): reuse bounded pooled request Values"],
            cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            check=False,
        )
        print(result.stdout, end="")
        return result.returncode

    if mode == "push":
        upstream = git("rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{u}")
        if upstream != EXPECTED_UPSTREAM:
            raise SystemExit(f"refusing to push to unexpected upstream: {upstream}")
        result = subprocess.run(
            ["git", "push"], cwd=ROOT, text=True,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False,
        )
        print(result.stdout, end="")
        return result.returncode

    raise SystemExit(f"unsupported mode: {mode}")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: optimization_publish_values.py plan|stage|review|commit|push")
    raise SystemExit(run(sys.argv[1]))
