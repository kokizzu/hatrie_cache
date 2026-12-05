#!/usr/bin/env python3
"""Publish only the reviewed CH-045 map-validation calibration checkpoint."""

from __future__ import annotations

import hashlib
from pathlib import Path
import subprocess
import sys


ROOT = Path(__file__).resolve().parent.parent
REMOTE_URL = "git@github.com:kokizzu/hatrie_cache.git"
PATHS = sorted(
    [
        "BENCHMARK.md",
        "GOAL_PROGRESS.md",
        "TMP_TEST_CLEANUP_20261010.md",
        "hat/hatSql/ch030_map_subcolumn_test.go",
        "hat/hatSql/ch030_map_subcolumn_benchmark_test.go",
        "make/optimization-publication.mk",
        "recovery-artifacts/ch045-map-validation-dedupe-20261205/test-harness-failure-permission.log",
        "recovery-artifacts/ch045-map-validation-dedupe-20261205/test-20261205T130739442343374.log",
        "recovery-artifacts/ch045-map-validation-dedupe-20261205/benchmark-20261205T131320391684959.log",
        "scripts/benchmark-ch045-map-subcolumns-nested.sh",
        "scripts/publish_ch045_map_validation.py",
        "scripts/test-ch045-map-subcolumns.sh",
    ]
)
RAW_LOGS = {
    path for path in PATHS if path.startswith("recovery-artifacts/") and path.endswith(".log")
}
MESSAGE = "test(sql): record CH-045 map validation calibration"


def git(*args: str, input_data: bytes | None = None, check: bool = True) -> subprocess.CompletedProcess[bytes]:
    result = subprocess.run(
        ["git", *args],
        cwd=ROOT,
        input=input_data,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    if check and result.returncode:
        details = (result.stdout + result.stderr).decode("utf-8", errors="replace").strip()
        raise SystemExit(details or f"git {' '.join(args)} failed")
    return result


def output(*args: str) -> str:
    return git(*args).stdout.decode("utf-8", errors="replace").strip()


def verify_primary(allow_ahead: bool = False) -> None:
    branch = output("branch", "--show-current")
    url = output("remote", "get-url", "origin")
    upstream = output("rev-parse", "--symbolic-full-name", "@{u}")
    default_ref = output("symbolic-ref", "refs/remotes/origin/HEAD")
    head = output("rev-parse", "HEAD")
    remote_head = output("rev-parse", "origin/master")
    if (branch, url, upstream, default_ref) != (
        "master",
        REMOTE_URL,
        "refs/remotes/origin/master",
        "refs/remotes/origin/master",
    ):
        raise SystemExit(f"refusing publication from {branch=} {url=} {upstream=} {default_ref=}")
    if head != remote_head:
        ancestry = git("merge-base", "--is-ancestor", "origin/master", "HEAD", check=False)
        if not allow_ahead or ancestry.returncode:
            raise SystemExit("local master differs from verified origin/master; reconcile before publication")
    print(f"verified master -> {url} (origin/master; default origin/master)")


def staged_paths() -> set[str]:
    raw = git("diff", "--cached", "--name-only", "-z").stdout
    return {item.decode() for item in raw.split(b"\0") if item}


def changed_allowlist_paths() -> set[str]:
    tracked = output("diff", "HEAD", "--name-only", "--", *PATHS).splitlines()
    untracked = output("ls-files", "--others", "--exclude-standard", "--", *PATHS).splitlines()
    return set(tracked) | set(untracked)


def verify_staged() -> set[str]:
    actual = staged_paths()
    expected = changed_allowlist_paths()
    unstaged = output("diff", "--name-only", "--", *PATHS).splitlines()
    if unstaged:
        raise SystemExit(f"allowlisted paths still have unstaged changes: {unstaged!r}")
    if not expected or actual != expected:
        raise SystemExit(f"staged paths differ from this checkpoint: expected={sorted(expected)!r}, got={sorted(actual)!r}")
    source_paths = [path for path in actual if path not in RAW_LOGS]
    whitespace = git("diff", "--cached", "--check", "--", *source_paths, check=False)
    if whitespace.returncode:
        details = (whitespace.stdout + whitespace.stderr).decode("utf-8", errors="replace")
        raise SystemExit("staged source/document whitespace check failed:\n" + details)
    return actual


def review() -> None:
    verify_primary()
    actual = verify_staged()
    print("staged paths:")
    print("\n".join(sorted(actual)))
    print("staged diff stat:")
    print(output("diff", "--cached", "--stat"))
    source_paths = [path for path in sorted(actual) if path not in RAW_LOGS]
    print("staged source and documentation diff:")
    print(git("diff", "--cached", "--no-ext-diff", "--", *source_paths).stdout.decode("utf-8", errors="replace"))
    print("raw log evidence:")
    for path in sorted(RAW_LOGS & actual):
        content = (ROOT / path).read_bytes()
        print(f"{path}: bytes={len(content)} sha256={hashlib.sha256(content).hexdigest()}")
    print("staged checkpoint review passed")


def stage() -> None:
    verify_primary()
    existing = staged_paths()
    outside = existing - set(PATHS)
    if outside:
        raise SystemExit(f"refusing to mix with staged paths outside this checkpoint: {sorted(outside)!r}")
    missing = [path for path in PATHS if not (ROOT / path).is_file()]
    if missing:
        raise SystemExit(f"allowlisted checkpoint paths are missing: {missing!r}")
    expected = changed_allowlist_paths()
    if not expected:
        raise SystemExit("no changed CH-045 checkpoint paths are available to stage")
    git("add", "--", *sorted(expected))
    try:
        actual = verify_staged()
    except BaseException:
        git("reset", "--", *sorted(expected), check=False)
        raise
    print(f"staged {len(actual)} explicit CH-045 paths")
    print(output("diff", "--cached", "--stat"))


def commit() -> None:
    review()
    result = git("commit", "-m", MESSAGE)
    if result.stdout:
        print(result.stdout.decode("utf-8", errors="replace"), end="")
    if result.stderr:
        print(result.stderr.decode("utf-8", errors="replace"), end="", file=sys.stderr)


def remote_master_hash() -> str:
    result = git("ls-remote", "origin", "refs/heads/master", check=False)
    if result.returncode:
        raise SystemExit((result.stderr or result.stdout).decode("utf-8", errors="replace").strip())
    matches = [line.split()[0] for line in result.stdout.decode().splitlines() if line.split()[1:] == ["refs/heads/master"]]
    if len(matches) != 1:
        raise SystemExit(f"expected one origin/master hash, received {matches!r}")
    return matches[0]


def push() -> None:
    verify_primary(allow_ahead=True)
    if staged_paths():
        raise SystemExit("staged changes remain after commit; review before pushing")
    git("push", "origin", "master")
    local = output("rev-parse", "HEAD")
    remote = remote_master_hash()
    if local != remote:
        raise SystemExit(f"push verification failed: local={local} remote={remote}")
    print(f"published={local} origin/master={remote}")


def main() -> None:
    actions = {"review": review, "stage": stage, "commit": commit, "push": push}
    if len(sys.argv) != 2 or sys.argv[1] not in actions:
        raise SystemExit(f"usage: {Path(sys.argv[0]).name} {{{'|'.join(actions)}}}")
    actions[sys.argv[1]]()


if __name__ == "__main__":
    main()
