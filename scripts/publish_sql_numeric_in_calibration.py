#!/usr/bin/env python3
"""Publish only the reviewed SQL numeric-IN calibration evidence."""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
REMOTE_URL = "git@github.com:kokizzu/hatrie_cache.git"
PRIMARY = "master"
STAGE_PATHS = (
    "BENCHMARK.md",
    "GOAL_PROGRESS.md",
    "TMP_TEST_CLEANUP_20261010.md",
    "hat/hatSql/ch048_numeric_in_smallset_test.go",
    "hat/hatSchema/tt024_text_index_append_test.go",
    "make/wire-buffer-pool.mk",
    "hat/hatSchema/tt024_text_index_cursor_test.go",
    "recovery-artifacts/tt024-text-index-append-20261205/benchmark-20261204T180243.120096Z.log",
    "recovery-artifacts/tt024-text-index-append-20261205/test-20261204T175258.846634Z.log",
    "recovery-artifacts/tt024-text-index-cursor-20261205/test-20261204T182124.294323Z.log",
    "recovery-artifacts/tt024-text-index-cursor-20261205/benchmark-20261204T182417.738291Z.log",
    "recovery-artifacts/wire-sql-columnar-numeric-in-20261205/test-20261204T171122.256528Z.log",
    "recovery-artifacts/wire-sql-columnar-numeric-in-20261205/benchmark-20261204T171441.647965Z.log",
    "recovery-artifacts/wire-sql-columnar-numeric-in-20261205/benchmark-20261204T172015.089727Z.log",
    "scripts/optimization_fixture_syntax.py",
    "scripts/optimization_go_test_runner.py",
    "scripts/optimization_test_inventory.py",
    "scripts/optimization_tmp_status.py",
    "scripts/publish_sql_numeric_in_calibration.py",
)


def git(*args: str, check: bool = True) -> str:
    result = subprocess.run(
        ["git", *args],
        cwd=ROOT,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        check=False,
    )
    if check and result.returncode:
        raise RuntimeError(f"git {' '.join(args)} failed ({result.returncode}):\n{result.stdout}")
    return result.stdout.strip()


def verify_primary(require_remote_tip: bool) -> tuple[str, str]:
    root = Path(git("rev-parse", "--show-toplevel")).resolve()
    if root != ROOT:
        raise RuntimeError(f"unexpected repository root: {root}")
    branch = git("branch", "--show-current")
    if branch != PRIMARY:
        raise RuntimeError(f"publication requires {PRIMARY}, currently on {branch!r}")
    remote_url = git("config", "--get", "remote.origin.url")
    if remote_url != REMOTE_URL:
        raise RuntimeError(f"unexpected origin URL: {remote_url}")
    default_ref = git("symbolic-ref", "refs/remotes/origin/HEAD")
    if default_ref != "refs/remotes/origin/master":
        raise RuntimeError(f"unexpected origin default ref: {default_ref}")
    upstream = git("rev-parse", "--abbrev-ref", "master@{upstream}")
    if upstream != "origin/master":
        raise RuntimeError(f"unexpected master upstream: {upstream}")
    head = git("rev-parse", "HEAD")
    remote_tip = git("rev-parse", "refs/remotes/origin/master")
    if require_remote_tip and head != remote_tip:
        raise RuntimeError(f"local master {head} differs from origin/master {remote_tip}")
    return head, remote_tip


def staged_paths() -> set[str]:
    output = git("diff", "--cached", "--name-only", "-z")
    return {path for path in output.split("\x00") if path}


def changed_allowlist_paths() -> set[str]:
    output = git("diff", "HEAD", "--name-only", "-z")
    changed = {path for path in output.split("\x00") if path}
    return changed & set(STAGE_PATHS)


def print_status() -> None:
    head, remote_tip = verify_primary(require_remote_tip=False)
    print(f"verified {PRIMARY} -> {REMOTE_URL} (default refs/remotes/origin/master)")
    print(f"HEAD={head}")
    print(f"origin/master={remote_tip}")
    print("staged paths:")
    paths = sorted(staged_paths())
    print("\n".join(paths) if paths else "(none)")
    print("worktree status:")
    print(git("status", "--short"))


def stage() -> None:
    verify_primary(require_remote_tip=True)
    current = staged_paths()
    unexpected = current - set(STAGE_PATHS)
    if unexpected:
        raise RuntimeError(f"refusing to stage over unrelated paths: {sorted(unexpected)}")
    for path in STAGE_PATHS:
        if not (ROOT / path).is_file():
            raise RuntimeError(f"expected publication file missing: {path}")
    git("add", "--", *STAGE_PATHS)
    paths = staged_paths()
    expected = changed_allowlist_paths()
    if not expected or paths != expected:
        raise RuntimeError(f"staged paths differ from changed allowlist: expected {sorted(expected)}, got {sorted(paths)}")
    git("diff", "--cached", "--check")
    print("staged exact allowlist:")
    print("\n".join(sorted(paths)))
    print(git("diff", "--cached", "--stat"))


def review() -> None:
    verify_primary(require_remote_tip=True)
    paths = staged_paths()
    expected = changed_allowlist_paths()
    if not expected or paths != expected:
        raise RuntimeError(f"staged paths differ from changed allowlist: expected {sorted(expected)}, got {sorted(paths)}")
    git("diff", "--cached", "--check")
    print("staged changes (logs are summarized by path and diff stat):")
    textual = [path for path in sorted(paths) if not path.startswith("recovery-artifacts/")]
    print(git("diff", "--cached", "--", *textual))
    print("durable benchmark evidence:")
    print(
        git(
            "diff",
            "--cached",
            "--stat",
            "--",
            *sorted(path for path in paths if path.startswith("recovery-artifacts/")),
        )
    )


def commit() -> None:
    verify_primary(require_remote_tip=True)
    paths = staged_paths()
    expected = changed_allowlist_paths()
    if not expected or paths != expected:
        raise RuntimeError(f"staged paths differ from changed allowlist: expected {sorted(expected)}, got {sorted(paths)}")
    git("diff", "--cached", "--check")
    git("commit", "-m", "docs(schema): close TT-024 cursor after unstable control")
    print(f"committed {git('rev-parse', 'HEAD')}")


def push() -> None:
    head, remote_tip = verify_primary(require_remote_tip=False)
    if head == remote_tip:
        raise RuntimeError("nothing to push")
    if git("rev-list", "--count", f"{remote_tip}..{head}") != "1":
        raise RuntimeError("refusing to push: local master is not exactly one commit ahead")
    git("merge-base", "--is-ancestor", remote_tip, head)
    git("push", "origin", PRIMARY)
    updated = git("rev-parse", "refs/remotes/origin/master")
    if updated != head:
        raise RuntimeError(f"post-push tracking ref {updated} does not match HEAD {head}")
    print(f"pushed {head} to origin/{PRIMARY}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("status", "stage", "review", "commit", "push"))
    action = parser.parse_args().action
    try:
        {
            "status": print_status,
            "stage": stage,
            "review": review,
            "commit": commit,
            "push": push,
        }[action]()
    except RuntimeError as error:
        print(error, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
