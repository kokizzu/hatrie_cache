#!/usr/bin/env python3
"""Publish only the reviewed MZ-028 small-batch implementation checkpoint."""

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
    "hat/hatSql/mz028_batched_merge_test.go",
    "hat/hatSql/typed_table_aggregate_dictionary.go",
    "make/optimization.mk",
    "recovery-artifacts/mz028-small-batch-20261205/test-20261204T183902.325064Z.log",
    "recovery-artifacts/mz028-small-batch-20261205/benchmark-20261204T184112.158923Z.log",
    "recovery-artifacts/mz028-small-batch-20261205/test-20261204T185541.732089Z.log",
    "recovery-artifacts/mz028-small-batch-20261205/benchmark-20261204T185657.556446Z.log",
    "recovery-artifacts/mz028-small-batch-20261205/benchmark-20261204T190404.031172Z.log",
    "recovery-artifacts/mz028-small-batch-20261205/test-20261204T191024.911721Z.log",
    "recovery-artifacts/mz028-small-batch-20261205/test-20261204T191847.878783Z.log",
    "recovery-artifacts/mz028-small-batch-20261205/benchmark-20261204T192045.460648Z.log",
    "recovery-artifacts/mz028-small-batch-20261205/benchmark-20261204T192816.344603Z.log",
    "recovery-artifacts/mz028-small-batch-20261205/test-20261204T193553.168964Z.log",
    "recovery-artifacts/mz028-small-batch-20261205/test-20261204T194019.819822Z.log",
    "scripts/publish_mz028_small_batch.py",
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
    tracked = git("diff", "HEAD", "--name-only", "-z")
    untracked = git("ls-files", "--others", "--exclude-standard", "-z")
    changed = {path for path in tracked.split("\x00") if path}
    changed.update(path for path in untracked.split("\x00") if path)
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
    # Keep runner output byte-for-byte intact; its CPU label includes trailing
    # spaces. Check whitespace in the reviewed source and Markdown paths.
    textual = [path for path in sorted(paths) if not path.startswith("recovery-artifacts/")]
    git("diff", "--cached", "--check", "--", *textual)
    print("staged exact allowlist:")
    print("\n".join(sorted(paths)))
    print(git("diff", "--cached", "--stat"))


def review() -> None:
    verify_primary(require_remote_tip=True)
    paths = staged_paths()
    expected = changed_allowlist_paths()
    if not expected or paths != expected:
        raise RuntimeError(f"staged paths differ from changed allowlist: expected {sorted(expected)}, got {sorted(paths)}")
    textual = [path for path in sorted(paths) if not path.startswith("recovery-artifacts/")]
    git("diff", "--cached", "--check", "--", *textual)
    print("staged documentation, test, and publisher changes:")
    print(git("diff", "--cached", "--", *textual))
    print("durable benchmark evidence:")
    print(git("diff", "--cached", "--stat", "--", *sorted(path for path in paths if path.startswith("recovery-artifacts/"))))


def commit() -> None:
    verify_primary(require_remote_tip=True)
    paths = staged_paths()
    expected = changed_allowlist_paths()
    if not expected or paths != expected:
        raise RuntimeError(f"staged paths differ from changed allowlist: expected {sorted(expected)}, got {sorted(paths)}")
    textual = [path for path in sorted(paths) if not path.startswith("recovery-artifacts/")]
    git("diff", "--cached", "--check", "--", *textual)
    git("commit", "-m", "perf(sql): optimize small group-order batches")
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
