#!/usr/bin/env python3
"""Stage, review, commit, and push the exact C015 Makefile split checkpoint."""

from __future__ import annotations

import difflib
import hashlib
import json
import subprocess
import sys
from pathlib import Path


REMOTE_URL = "git@github.com:kokizzu/hatrie_cache.git"
BRANCH = "master"
UPSTREAM = "origin/master"
MESSAGE = "build(make): extract C015 workflow into include"
PLAN = Path("recovery-artifacts/makefile-split-c015-20261204/plan.json")
PATHS = [
    "GOAL_PROGRESS.md",
    "TMP_TEST_CLEANUP_20261010.md",
    "make/c015-simd.mk",
    "make/maintenance.mk",
    "make/optimization-inspect.mk",
    "make/resume-state.mk",
    "recovery-artifacts/makefile-split-c015-20261204/plan.json",
    "recovery-artifacts/makefile-split-c015-20261204/test-c015-1796380735894673026.log",
    "recovery-artifacts/makefile-split-c015-20261204/test-c015-1796380757197989593.log",
    "recovery-artifacts/makefile-split-c015-20261204/test-c015-1796380894489941880.log",
    "recovery-artifacts/makefile-split-c015-20261204/test-c015-1796380929219900030.log",
    "scripts/makefile_section_inventory.py",
    "scripts/optimization_source_report.py",
    "scripts/publish_makefile_split.py",
    "scripts/split_makefile_section.py",
    "scripts/test-c015.sh",
    "scripts/test_c015_isolated.py",
    "Makefile",
]
EXPECTED = set(PATHS)
PROGRESS_PATHS = [
    "GOAL_PROGRESS.md",
    "make/maintenance.mk",
    "scripts/optimization_source_report.py",
    "scripts/publish_makefile_split.py",
]
PROGRESS_EXPECTED = set(PROGRESS_PATHS)


def git(*args: str, check: bool = True, input_data: bytes | None = None) -> subprocess.CompletedProcess[bytes]:
    result = subprocess.run(["git", *args], input=input_data, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)
    if check and result.returncode:
        raise SystemExit(result.stderr.decode("utf-8", errors="replace").strip() or f"git {' '.join(args)} failed")
    return result


def require_primary(allow_ahead: bool = False) -> None:
    branch = git("branch", "--show-current").stdout.decode().strip()
    url = git("remote", "get-url", "origin").stdout.decode().strip()
    upstream = git("rev-parse", "--symbolic-full-name", "@{u}").stdout.decode().strip()
    head = git("rev-parse", "HEAD").stdout.decode().strip()
    remote_head = git("rev-parse", UPSTREAM).stdout.decode().strip()
    default_ref = git("symbolic-ref", "refs/remotes/origin/HEAD").stdout.decode().strip()
    expected_upstream = f"refs/remotes/{UPSTREAM}"
    if (branch, url, upstream, default_ref) != (BRANCH, REMOTE_URL, expected_upstream, expected_upstream):
        raise SystemExit(f"refusing publication from {branch=} {url=} {upstream=} {default_ref=}")
    if head != remote_head:
        if not allow_ahead:
            raise SystemExit("local master and verified origin/master differ; reconcile before publishing")
        ancestry = git("merge-base", "--is-ancestor", UPSTREAM, "HEAD", check=False)
        if ancestry.returncode:
            raise SystemExit("verified origin/master is not an ancestor of local master; reconcile safely before pushing")
    print(f"verified {branch} -> {url} ({upstream}; default {default_ref})")


def staged_paths() -> set[str]:
    raw = git("diff", "--cached", "--name-only", "-z").stdout
    return {item.decode() for item in raw.split(b"\0") if item}


def desired_makefile() -> tuple[bytes, bytes]:
    plan = json.loads(PLAN.read_text(encoding="utf-8"))
    head = git("show", "HEAD:Makefile").stdout
    lines = head.splitlines(keepends=True)
    heading = b"# c015-simd-targets"
    positions = [i for i, line in enumerate(lines) if line.rstrip(b"\r\n") == heading]
    if len(positions) != 1:
        raise SystemExit(f"expected one C015 section in HEAD Makefile, found {len(positions)}")
    start = positions[0]

    def boundary(index: int) -> bool:
        line = lines[index]
        return (
            line.startswith(b"# ")
            and len(line) <= 122
            and (index == 0 or not lines[index - 1].strip())
            and (index + 1 == len(lines) or not lines[index + 1].startswith(b"#"))
        )

    end = next((i for i in range(start + 1, len(lines)) if boundary(i)), len(lines))
    section = b"".join(lines[start:end])
    if hashlib.sha256(section).hexdigest() != plan["section_sha256"]:
        raise SystemExit("C015 section in HEAD differs from the reviewed split plan")
    if b"include make/c015-simd.mk\n" in head:
        raise SystemExit("HEAD already includes the C015 module")
    module = section
    separator = b""
    while module.endswith(b"\n\n"):
        module = module[:-1]
        separator += b"\n"
    desired = b"".join(lines[:start]) + b"include make/c015-simd.mk\n" + separator + b"".join(lines[end:])
    return head, desired


def makefile_patch(old: bytes, new: bytes) -> bytes:
    old_lines = old.decode("utf-8").splitlines(keepends=True)
    new_lines = new.decode("utf-8").splitlines(keepends=True)
    patch = difflib.unified_diff(old_lines, new_lines, fromfile="a/Makefile", tofile="b/Makefile", n=3)
    return "".join(patch).encode("utf-8")


def stage() -> None:
    require_primary()
    existing = staged_paths()
    if existing:
        if existing != EXPECTED:
            raise SystemExit("index contains paths outside this publisher's exact prior staging set")
        git("reset", "--", *PATHS)
        if staged_paths():
            raise SystemExit("could not clear this publisher's previous staging set")
    for path in PATHS:
        if path != "Makefile" and not Path(path).exists():
            raise SystemExit(f"expected reviewed path is missing: {path}")
    _, desired = desired_makefile()
    try:
        git("add", "--", *[path for path in PATHS if path != "Makefile"])
        patch = makefile_patch(git("show", "HEAD:Makefile").stdout, desired)
        git("apply", "--cached", input_data=patch)
        current = git("show", ":Makefile").stdout
        if current != desired:
            raise SystemExit("staged Makefile does not match the exact C015-only transformation")
        actual = staged_paths()
        if actual != EXPECTED:
            raise SystemExit(f"staged paths differ from the reviewed allowlist: {sorted(actual ^ EXPECTED)}")
    except BaseException:
        git("reset", "--", *PATHS, check=False)
        raise
    print(f"staged {len(actual)} explicit paths; Makefile contains only the reviewed C015 section replacement")


def stage_progress() -> None:
    require_primary()
    if staged_paths():
        raise SystemExit("index is not clean; preserve existing staged work before publishing progress")
    changed = set(git("diff", "--name-only").stdout.decode("utf-8", errors="replace").splitlines())
    selected = changed & PROGRESS_EXPECTED
    if not selected:
        raise SystemExit("no changed progress paths are available to stage")
    for path in selected:
        if not Path(path).exists():
            raise SystemExit(f"expected progress path is missing: {path}")
    git("add", "--", *sorted(selected))
    actual = staged_paths()
    if actual != selected:
        git("reset", "--", *sorted(selected), check=False)
        raise SystemExit(f"staged progress paths differ from the reviewed changes: {sorted(actual ^ selected)}")
    whitespace = git("diff", "--cached", "--check", check=False)
    if whitespace.returncode:
        details = (whitespace.stdout + whitespace.stderr).decode("utf-8", errors="replace")
        git("reset", "--", *PROGRESS_PATHS, check=False)
        raise SystemExit("staged progress whitespace check failed:\n" + details)
    print(f"staged {len(actual)} explicit progress paths")


def review_progress() -> None:
    require_primary()
    actual = staged_paths()
    if not actual or not actual.issubset(PROGRESS_EXPECTED):
        raise SystemExit(f"staged progress paths fall outside the allowlist: {sorted(actual - PROGRESS_EXPECTED)}")
    whitespace = git("diff", "--cached", "--check", check=False)
    if whitespace.returncode:
        details = (whitespace.stdout + whitespace.stderr).decode("utf-8", errors="replace")
        raise SystemExit("staged progress whitespace check failed:\n" + details)
    print(git("diff", "--cached", "--stat").stdout.decode())
    print(git("diff", "--cached", "--", *PROGRESS_PATHS).stdout.decode("utf-8", errors="replace"))
    print("staged progress diff check passed")


def commit_progress() -> None:
    review_progress()
    result = git("commit", "-m", "docs(progress): record published C015 split")
    if result.stdout:
        print(result.stdout.decode("utf-8", errors="replace"), end="")
    if result.stderr:
        print(result.stderr.decode("utf-8", errors="replace"), end="", file=sys.stderr)


def check() -> None:
    require_primary()
    if staged_paths():
        raise SystemExit("index is not clean; inspect staged work before the split publication")
    plan = json.loads(PLAN.read_text(encoding="utf-8"))
    module = Path(str(plan["destination"]))
    if hashlib.sha256(module.read_bytes()).hexdigest() != plan["module_sha256"]:
        raise SystemExit("extracted C015 module does not match its plan")
    for path in PATHS:
        if path != "Makefile" and not Path(path).exists():
            raise SystemExit(f"expected reviewed path is missing: {path}")
    _, desired = desired_makefile()
    if b"include make/c015-simd.mk\n" not in desired:
        raise SystemExit("planned Makefile is missing the C015 include")
    print(f"ready to stage {len(PATHS)} explicit paths on {BRANCH}; unrelated working-tree diagnostics are excluded")


def review() -> None:
    require_primary()
    actual = staged_paths()
    if actual != EXPECTED:
        raise SystemExit(f"staged paths differ from the reviewed allowlist: {sorted(actual ^ EXPECTED)}")
    whitespace = git("diff", "--cached", "--check", check=False)
    if whitespace.returncode:
        details = (whitespace.stdout + whitespace.stderr).decode("utf-8", errors="replace")
        raise SystemExit("staged whitespace check failed:\n" + details)
    _, desired = desired_makefile()
    if git("show", ":Makefile").stdout != desired:
        raise SystemExit("staged Makefile includes changes outside the reviewed C015 extraction")
    print(git("diff", "--cached", "--stat").stdout.decode())
    diff = git("diff", "--cached", "--unified=3", "--", "Makefile").stdout.decode("utf-8", errors="replace").splitlines()
    print("Makefile diff head:")
    for line in diff[:14]:
        print(line)
    print("Makefile diff tail:")
    for line in diff[-8:]:
        print(line)
    print("staged diff check passed; unrelated working-tree diagnostics are excluded")


def commit() -> None:
    review()
    git("commit", "-m", MESSAGE)


def push() -> None:
    require_primary(allow_ahead=True)
    result = git("push")
    if result.stdout:
        print(result.stdout.decode("utf-8", errors="replace"), end="")
    if result.stderr:
        print(result.stderr.decode("utf-8", errors="replace"), end="", file=sys.stderr)


def push_progress() -> None:
    require_primary(allow_ahead=True)
    result = git("push")
    if result.stdout:
        print(result.stdout.decode("utf-8", errors="replace"), end="")
    if result.stderr:
        print(result.stderr.decode("utf-8", errors="replace"), end="", file=sys.stderr)


def status() -> None:
    require_primary()
    commit = git("rev-parse", "HEAD").stdout.decode().strip()
    subject = git("log", "-1", "--format=%s").stdout.decode().strip()
    print(f"verified pushed primary tip: {commit} ({subject})")


def main() -> int:
    actions = {"check", "stage", "review", "commit", "push", "status", "progress-stage", "progress-review", "progress-commit", "progress-push"}
    if len(sys.argv) != 2 or sys.argv[1] not in actions:
        raise SystemExit(f"usage: publish_makefile_split.py {{{'|'.join(sorted(actions))}}}")
    action = sys.argv[1]
    if action == "check":
        check()
    elif action == "stage":
        stage()
    elif action == "review":
        review()
    elif action == "commit":
        commit()
    elif action == "push":
        push()
    elif action == "progress-stage":
        stage_progress()
    elif action == "progress-review":
        review_progress()
    elif action == "progress-commit":
        commit_progress()
    elif action == "progress-push":
        push_progress()
    else:
        status()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
