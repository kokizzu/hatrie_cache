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
TT048_MESSAGE = "build(make): extract TT-048 queue workflow into include"
TT048_PROGRESS_MESSAGE = "docs(progress): record published TT-048 split"
TT048_PLAN = Path("recovery-artifacts/makefile-split-tt048-20261204/plan.json")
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
PROGRESS_MESSAGE = "docs(progress): record optimization checkpoint"
TT048_PATHS = [
    "GOAL_PROGRESS.md",
    "TMP_TEST_CLEANUP_20261010.md",
    "make/maintenance.mk",
    "make/tt048-priority-visibility-queue.mk",
    "recovery-artifacts/makefile-split-c015-20261204/go-test-1796383605495483762.log",
    "recovery-artifacts/makefile-split-tt048-20261204/go-test-1796383134696454559.log",
    "recovery-artifacts/makefile-split-tt048-20261204/go-test-1796383438978102653.log",
    "recovery-artifacts/makefile-split-tt048-20261204/plan.json",
    "scripts/publish_makefile_split.py",
    "scripts/split_makefile_section.py",
    "scripts/test-race-tt048-c296.sh",
    "scripts/test_c015_isolated.py",
    "Makefile",
]
TT048_EXPECTED = set(TT048_PATHS)
PGWIRE_PLAN = Path("recovery-artifacts/makefile-split-pgwire-20261205/plan-bounded.json")
PGWIRE_MESSAGE = "build(make): extract PGWire targets into include"
PGWIRE_PROGRESS_MESSAGE = "build(make): record PGWire split checkpoint"
PGWIRE_LOGS = [
    "recovery-artifacts/makefile-split-pgwire-20261205/baseline.log",
    "recovery-artifacts/makefile-split-pgwire-20261205/after.log",
]
PGWIRE_PATHS = [
    "GOAL_PROGRESS.md",
    "TMP_TEST_CLEANUP_20261010.md",
    "Makefile",
    "make/modularization-maintenance.mk",
    "make/pgwire-feature-targets.mk",
    "recovery-artifacts/makefile-split-pgwire-20261205/plan.json",
    "recovery-artifacts/makefile-split-pgwire-20261205/plan-bounded.json",
    *PGWIRE_LOGS,
    "scripts/publish_makefile_split.py",
]
PGWIRE_EXPECTED = set(PGWIRE_PATHS)
PGWIRE_PROGRESS_PATHS = [
    "GOAL_PROGRESS.md",
    "make/modularization-maintenance.mk",
    "scripts/publish_makefile_split.py",
]
PGWIRE_PROGRESS_EXPECTED = set(PGWIRE_PROGRESS_PATHS)
PGWIRE_HEADING = b"# pgwire-feature-targets"
PGWIRE_START_ANCHOR = (
    b".PHONY: format-pgwire-buffer-reuse test-pgwire-buffer-reuse test-pgwire-package "
    b"benchmark-pgwire-buffer-baseline benchmark-pgwire-buffer-reuse race-pgwire-buffer-reuse"
)
PGWIRE_END_HEADING = b"# default-value-suppression-feature"
PGWIRE_INCLUDE_LINE = "include make/pgwire-feature-targets.mk"
CODEC_HEADING = b"# default-value-suppression-feature"
CODEC_END_ANCHOR = b"test-topk-c222:"
CODEC_INCLUDE_LINE = "include make/codec-feature-targets.mk"
CODEC_SECTION_SHA256 = "73a6614c169e5af6f67d7e18a418ef5239e68a654003436e61675eeb9402110e"
CODEC_MODULE_SHA256 = "ceb221cd0ade7f1cbd00023e3451f0223866ea2692cddb0f02a4a85903f4f53a"
CODEC_PATHS = [
    "Makefile",
    "make/codec-feature-targets.mk",
    "make/modularization-maintenance.mk",
    "scripts/audit_makefile_sections.py",
    "scripts/publish_makefile_split.py",
    "scripts/split_makefile_section.py",
]
CODEC_EXPECTED = set(CODEC_PATHS)
CODEC_MESSAGE = "build(make): extract codec targets into include"
SAFE_CLEANUP_PLAN = Path("recovery-artifacts/makefile-split-safe-test-cleanup-20261205/plan.json")
SAFE_CLEANUP_PUBLISHED_PLAN = Path("recovery-artifacts/makefile-split-safe-cleanup-primary-20261205/plan.json")
SAFE_CLEANUP_INCLUDE = "include make/safe-test-temporary-cleanup.mk"
SAFE_CLEANUP_PATHS = [
    "GOAL_PROGRESS.md",
    "Makefile",
    "make/modularization-maintenance.mk",
    "make/safe-test-temporary-cleanup.mk",
    str(SAFE_CLEANUP_PUBLISHED_PLAN),
    "scripts/publish_makefile_split.py",
]
SAFE_CLEANUP_EXPECTED = set(SAFE_CLEANUP_PATHS)
SAFE_CLEANUP_MESSAGE = "build(make): extract temporary cleanup targets"
CH037_LOGS = [
    "recovery-artifacts/ch037-nested-map-array-join-20261205/test-20261204T212354.396999116Z.log",
    "recovery-artifacts/ch037-nested-map-array-join-20261205/benchmark-20261204T212614.357041373Z.log",
    "recovery-artifacts/ch037-nested-map-array-join-20261205/pinned-aa-20261205T111246.913186Z.log",
    "recovery-artifacts/ch037-nested-map-array-join-20261205/test-20261205T114856.324687469Z.log",
    "recovery-artifacts/ch037-nested-map-array-join-20261205/test-20261205T115102.399899024Z.log",
    "recovery-artifacts/ch037-array-join-direct-slice-20261205/paired-aa-20261205T120311.863936135Z.log",
    "recovery-artifacts/ch037-array-join-direct-slice-view-20261205/paired-aa-20261205T120921.332752873Z.log",
]
CH037_PATHS = [
    "BENCHMARK.md",
    "GOAL_PROGRESS.md",
    "TMP_TEST_CLEANUP_20261010.md",
    "hat/hatSql/ch037_nested_array_join_test.go",
    "make/modularization-maintenance.mk",
    "scripts/publish_makefile_split.py",
    *CH037_LOGS,
]
CH037_EXPECTED = set(CH037_PATHS)
CH037_MESSAGE = "test(sql): record CH-037 calibration and cleanup evidence"
WIRE_BUFFER_LOGS = [
    "recovery-artifacts/wire-buffer-pool-20261204/go-test-1796385719924035679.log",
    "recovery-artifacts/wire-buffer-pool-20261204/go-test-1796385740314528920.log",
    "recovery-artifacts/wire-buffer-pool-20261204/go-test-1796385836748367572.log",
    "recovery-artifacts/wire-buffer-pool-20261204/go-test-1796386358393929618.log",
    "recovery-artifacts/wire-buffer-pool-20261204/go-test-1796386388290381545.log",
    "recovery-artifacts/wire-buffer-pool-20261204/go-test-1796398842411439965.log",
    "recovery-artifacts/wire-buffer-pool-20261204/go-test-1796398901142781406.log",
    "recovery-artifacts/wire-buffer-pool-20261204/go-test-1796399010947739861.log",
    "recovery-artifacts/wire-buffer-pool-20261204/go-test-1796399218607001224.log",
    "recovery-artifacts/wire-buffer-pool-20261204/go-test-1796399272019085120.log",
    "recovery-artifacts/wire-buffer-pool-20261204/go-test-1796399969495180108.log",
]
WIRE_BUFFER_PATHS = [
    "BENCHMARK.md",
    "GOAL_PROGRESS.md",
    "TMP_TEST_CLEANUP_20261010.md",
    "hat/hatCommand/wire.go",
    "hat/hatCommand/wire_buffer_pool_test.go",
    "make/wire-buffer-pool.mk",
    "scripts/optimization_benchmark_report.py",
    "scripts/optimization_symbol_report.py",
    "scripts/publish_makefile_split.py",
    "scripts/test_c015_isolated.py",
    *WIRE_BUFFER_LOGS,
]
WIRE_BUFFER_EXPECTED = {*WIRE_BUFFER_PATHS, "make/maintenance.mk"}
WIRE_BUFFER_MESSAGE = "perf(command): skip tiny pool for oversized wire buffers"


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


def desired_tt048_makefile() -> tuple[bytes, bytes]:
    plan = json.loads(TT048_PLAN.read_text(encoding="utf-8"))
    head = git("show", "HEAD:Makefile").stdout
    lines = head.splitlines(keepends=True)
    heading = b"# TT-048 priority visibility queue targets"
    positions = [i for i, line in enumerate(lines) if line.rstrip(b"\r\n") == heading]
    if len(positions) != 1:
        raise SystemExit(f"expected one TT-048 section in HEAD Makefile, found {len(positions)}")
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
        raise SystemExit("TT-048 section in HEAD differs from the reviewed split plan")
    include_line = str(plan["include_line"]).encode("utf-8") + b"\n"
    if include_line in head:
        raise SystemExit("HEAD already includes the TT-048 module")
    module = section
    separator = b""
    while module.endswith(b"\n\n"):
        module = module[:-1]
        separator += b"\n"
    desired = b"".join(lines[:start]) + include_line + separator + b"".join(lines[end:])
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
    result = git("commit", "-m", PROGRESS_MESSAGE)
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


def tt048_check() -> None:
    require_primary()
    if staged_paths():
        raise SystemExit("index is not clean; inspect staged work before TT-048 publication")
    plan = json.loads(TT048_PLAN.read_text(encoding="utf-8"))
    module = Path(str(plan["destination"]))
    if hashlib.sha256(module.read_bytes()).hexdigest() != plan["module_sha256"]:
        raise SystemExit("extracted TT-048 module does not match its plan")
    for path in TT048_PATHS:
        if path != "Makefile" and not Path(path).exists():
            raise SystemExit(f"expected reviewed path is missing: {path}")
    _, desired = desired_tt048_makefile()
    include_line = str(plan["include_line"]).encode("utf-8") + b"\n"
    if include_line not in desired:
        raise SystemExit("planned Makefile is missing the TT-048 include")
    print(f"ready to stage {len(TT048_PATHS)} explicit paths on {BRANCH}; unrelated working-tree diagnostics are excluded")


def tt048_stage() -> None:
    require_primary()
    existing = staged_paths()
    if existing:
        if existing != TT048_EXPECTED:
            raise SystemExit("index contains paths outside this publisher's exact TT-048 staging set")
        git("reset", "--", *TT048_PATHS)
        if staged_paths():
            raise SystemExit("could not clear this publisher's previous TT-048 staging set")
    for path in TT048_PATHS:
        if path != "Makefile" and not Path(path).exists():
            raise SystemExit(f"expected reviewed path is missing: {path}")
    _, desired = desired_tt048_makefile()
    try:
        git("add", "--", *[path for path in TT048_PATHS if path != "Makefile"])
        patch = makefile_patch(git("show", "HEAD:Makefile").stdout, desired)
        git("apply", "--cached", input_data=patch)
        if git("show", ":Makefile").stdout != desired:
            raise SystemExit("staged Makefile does not match the exact TT-048-only transformation")
        actual = staged_paths()
        if actual != TT048_EXPECTED:
            raise SystemExit(f"staged paths differ from the reviewed TT-048 allowlist: {sorted(actual ^ TT048_EXPECTED)}")
    except BaseException:
        git("reset", "--", *TT048_PATHS, check=False)
        raise
    print(f"staged {len(actual)} explicit paths; Makefile contains only the reviewed TT-048 section replacement")


def tt048_review() -> None:
    require_primary()
    actual = staged_paths()
    if actual != TT048_EXPECTED:
        raise SystemExit(f"staged paths differ from the reviewed TT-048 allowlist: {sorted(actual ^ TT048_EXPECTED)}")
    whitespace = git("diff", "--cached", "--check", check=False)
    if whitespace.returncode:
        details = (whitespace.stdout + whitespace.stderr).decode("utf-8", errors="replace")
        raise SystemExit("staged whitespace check failed:\n" + details)
    _, desired = desired_tt048_makefile()
    if git("show", ":Makefile").stdout != desired:
        raise SystemExit("staged Makefile includes changes outside the reviewed TT-048 extraction")
    print(git("diff", "--cached", "--stat").stdout.decode())
    diff = git("diff", "--cached", "--unified=3", "--", "Makefile").stdout.decode("utf-8", errors="replace").splitlines()
    print("Makefile diff head:")
    for line in diff[:14]:
        print(line)
    print("Makefile diff tail:")
    for line in diff[-8:]:
        print(line)
    review_paths = [
        path
        for path in TT048_PATHS
        if path not in {
            "Makefile",
            "make/tt048-priority-visibility-queue.mk",
            "recovery-artifacts/makefile-split-tt048-20261204/go-test-1796383134696454559.log",
            "recovery-artifacts/makefile-split-tt048-20261204/go-test-1796383438978102653.log",
        }
    ]
    details = git("diff", "--cached", "--unified=2", "--", *review_paths).stdout.decode("utf-8", errors="replace")
    print("reviewable staged diff:")
    print(details)
    print("staged TT-048 diff check passed; unrelated working-tree diagnostics are excluded")


def tt048_commit() -> None:
    tt048_review()
    git("commit", "-m", TT048_MESSAGE)


def tt048_push() -> None:
    require_primary(allow_ahead=True)
    result = git("push")
    if result.stdout:
        print(result.stdout.decode("utf-8", errors="replace"), end="")
    if result.stderr:
        print(result.stderr.decode("utf-8", errors="replace"), end="", file=sys.stderr)


def tt048_progress_commit() -> None:
    review_progress()
    result = git("commit", "-m", TT048_PROGRESS_MESSAGE)
    if result.stdout:
        print(result.stdout.decode("utf-8", errors="replace"), end="")
    if result.stderr:
        print(result.stderr.decode("utf-8", errors="replace"), end="", file=sys.stderr)


def pgwire_section_from_head(head: bytes) -> tuple[list[bytes], int, int, bytes, bytes, bytes]:
    lines = head.splitlines(keepends=True)
    if any(line.rstrip(b"\r\n") == PGWIRE_HEADING for line in lines):
        raise SystemExit("verified HEAD unexpectedly contains the unextracted PGWire section heading")
    anchors = [i for i, line in enumerate(lines) if line.rstrip(b"\r\n") == PGWIRE_START_ANCHOR]
    if len(anchors) != 1:
        raise SystemExit(f"expected one PGWire target start anchor in HEAD, found {len(anchors)}")
    lines.insert(anchors[0], PGWIRE_HEADING + b"\n")
    end_markers = [i for i, line in enumerate(lines) if line.rstrip(b"\r\n") == PGWIRE_END_HEADING]
    if len(end_markers) != 1:
        raise SystemExit(f"expected one PGWire end heading in HEAD, found {len(end_markers)}")
    if end_markers[0] > 0 and lines[end_markers[0] - 1].strip():
        lines.insert(end_markers[0], b"\n")

    starts = [i for i, line in enumerate(lines) if line.rstrip(b"\r\n") == PGWIRE_HEADING]
    if len(starts) != 1:
        raise SystemExit(f"expected one PGWire section heading, found {len(starts)}")
    start = starts[0]

    def is_heading(index: int) -> bool:
        line = lines[index]
        if not line.startswith(b"# ") or len(line) > 122:
            return False
        if index > 0 and lines[index - 1].strip():
            return False
        if index + 1 < len(lines) and lines[index + 1].startswith(b"#"):
            return False
        return True

    end = next((i for i in range(start + 1, len(lines)) if is_heading(i)), len(lines))
    if end >= len(lines) or lines[end].rstrip(b"\r\n") != PGWIRE_END_HEADING:
        raise SystemExit("PGWire split boundary no longer ends before default-value-suppression targets")
    section = b"".join(lines[start:end])
    module = section
    separator = b""
    while module.endswith(b"\n\n"):
        module = module[:-1]
        separator += b"\n"
    return lines, start, end, section, module, separator


def desired_pgwire_makefile() -> tuple[bytes, bytes, bytes, dict[str, object]]:
    if not PGWIRE_PLAN.exists():
        raise SystemExit(f"PGWire split plan is missing: {PGWIRE_PLAN}")
    plan = json.loads(PGWIRE_PLAN.read_text(encoding="utf-8"))
    if plan.get("status") not in {"applied", "applied-normalized"}:
        raise SystemExit(f"PGWire split plan is not applied: {plan.get('status')!r}")
    if plan.get("destination") != "make/pgwire-feature-targets.mk":
        raise SystemExit("PGWire plan destination differs from the reviewed module path")
    if plan.get("include_line") != PGWIRE_INCLUDE_LINE:
        raise SystemExit("PGWire plan include line differs from the reviewed include")
    head = git("show", "HEAD:Makefile").stdout
    lines, start, end, section, expected_module, separator = pgwire_section_from_head(head)
    if hashlib.sha256(section).hexdigest() != plan.get("section_sha256"):
        raise SystemExit("PGWire target section in verified HEAD differs from the reviewed plan")
    if hashlib.sha256(expected_module).hexdigest() != plan.get("module_sha256"):
        raise SystemExit("PGWire module bytes differ from the reviewed plan")
    module_path = Path(str(plan["destination"]))
    module = module_path.read_bytes()
    if module != expected_module:
        raise SystemExit("working PGWire module differs from the exact verified-HEAD extraction")
    include_line = (PGWIRE_INCLUDE_LINE + "\n").encode("utf-8")
    if include_line in head:
        raise SystemExit("verified HEAD already includes the PGWire module")
    desired = b"".join(lines[:start]) + include_line + separator + b"".join(lines[end:])

    current = Path("Makefile").read_bytes().splitlines(keepends=True)
    positions = [i for i, line in enumerate(current) if line == include_line]
    if len(positions) != 1:
        raise SystemExit(f"expected one working Makefile PGWire include, found {len(positions)}")
    index = positions[0]
    suffix = index + 1
    separator_count = int(plan.get("separator_newlines", 0))
    for _ in range(separator_count):
        if suffix >= len(current) or current[suffix] != b"\n":
            raise SystemExit("working Makefile no longer preserves the planned PGWire separator")
        suffix += 1
    reconstructed = b"".join(current[:index]) + module + b"\n" * separator_count + b"".join(current[suffix:])
    if hashlib.sha256(reconstructed).hexdigest() != plan.get("source_sha256"):
        raise SystemExit("working Makefile contains changes beyond the verified PGWire extraction")
    return head, desired, module, plan


def pgwire_check() -> None:
    require_primary()
    if staged_paths():
        raise SystemExit("index is not clean; preserve staged work before PGWire publication")
    for path in PGWIRE_PATHS:
        if path != "Makefile" and not Path(path).exists():
            raise SystemExit(f"reviewed PGWire publication path is missing: {path}")
    head, desired, _, _ = desired_pgwire_makefile()
    if head == desired:
        raise SystemExit("PGWire Makefile transformation would not change verified HEAD")
    print(f"ready to stage {len(PGWIRE_PATHS)} explicit PGWire paths on {BRANCH}; unrelated worktree paths stay unstaged")


def pgwire_stage() -> None:
    pgwire_check()
    head, desired, _, _ = desired_pgwire_makefile()
    try:
        git("add", "--", *[path for path in PGWIRE_PATHS if path != "Makefile"])
        patch = makefile_patch(head, desired)
        git("apply", "--cached", input_data=patch)
        if git("show", ":Makefile").stdout != desired:
            raise SystemExit("staged Makefile does not match the exact PGWire-only transformation")
        actual = staged_paths()
        if actual != PGWIRE_EXPECTED:
            raise SystemExit(f"staged paths differ from the PGWire allowlist: {sorted(actual ^ PGWIRE_EXPECTED)}")
    except BaseException:
        git("reset", "--", *PGWIRE_PATHS, check=False)
        raise
    print(f"staged {len(actual)} explicit PGWire paths; unrelated working-tree files remain unstaged")


def pgwire_review() -> None:
    require_primary()
    actual = staged_paths()
    if actual != PGWIRE_EXPECTED:
        raise SystemExit(f"staged paths differ from the PGWire allowlist: {sorted(actual ^ PGWIRE_EXPECTED)}")
    whitespace = git("diff", "--cached", "--check", check=False)
    if whitespace.returncode:
        details = (whitespace.stdout + whitespace.stderr).decode("utf-8", errors="replace")
        raise SystemExit("staged PGWire whitespace check failed:\n" + details)
    head, desired, _, _ = desired_pgwire_makefile()
    if git("show", ":Makefile").stdout != desired:
        raise SystemExit("staged Makefile includes changes outside the reviewed PGWire extraction")
    print(git("diff", "--cached", "--stat").stdout.decode())
    review_paths = [path for path in PGWIRE_PATHS if path not in {"Makefile", *PGWIRE_LOGS}]
    print(git("diff", "--cached", "--unified=2", "--", *review_paths).stdout.decode("utf-8", errors="replace"))
    diff = git("diff", "--cached", "--unified=3", "--", "Makefile").stdout.decode("utf-8", errors="replace").splitlines()
    print("staged Makefile extraction:")
    print("\n".join(diff[:12]))
    print("\n".join(diff[-8:]))
    print("durable test log additions:")
    print(git("diff", "--cached", "--numstat", "--", *PGWIRE_LOGS).stdout.decode("utf-8", errors="replace"))
    print("PGWire staged path set, source module, and exact Makefile transformation passed review")


def pgwire_commit() -> None:
    pgwire_review()
    result = git("commit", "-m", PGWIRE_MESSAGE)
    if result.stdout:
        print(result.stdout.decode("utf-8", errors="replace"), end="")
    if result.stderr:
        print(result.stderr.decode("utf-8", errors="replace"), end="", file=sys.stderr)


def pgwire_push() -> None:
    require_primary(allow_ahead=True)
    if staged_paths():
        raise SystemExit("staged changes remain after PGWire commit; review before pushing")
    result = git("push")
    if result.stdout:
        print(result.stdout.decode("utf-8", errors="replace"), end="")
    if result.stderr:
        print(result.stderr.decode("utf-8", errors="replace"), end="", file=sys.stderr)
    local = git("rev-parse", "HEAD").stdout.decode().strip()
    remote_rows = git("ls-remote", "origin", "refs/heads/master").stdout.decode().splitlines()
    remote_hashes = [row.split()[0] for row in remote_rows if len(row.split()) == 2 and row.split()[1] == "refs/heads/master"]
    if remote_hashes != [local]:
        raise SystemExit(f"PGWire push verification failed: local={local}, remote={remote_hashes!r}")
    print(f"published={local} origin/master={local}")


def pgwire_progress_stage() -> None:
    require_primary()
    if staged_paths():
        raise SystemExit("index is not clean; preserve staged work before PGWire progress publication")
    changed = set(git("diff", "--name-only").stdout.decode("utf-8", errors="replace").splitlines())
    if not PGWIRE_PROGRESS_EXPECTED.issubset(changed):
        raise SystemExit("PGWire progress commit requires the checkpoint, publisher, and target registration changes")
    git("add", "--", *PGWIRE_PROGRESS_PATHS)
    actual = staged_paths()
    if actual != PGWIRE_PROGRESS_EXPECTED:
        git("reset", "--", *PGWIRE_PROGRESS_PATHS, check=False)
        raise SystemExit(f"staged PGWire progress paths differ from the exact allowlist: {sorted(actual ^ PGWIRE_PROGRESS_EXPECTED)}")
    whitespace = git("diff", "--cached", "--check", check=False)
    if whitespace.returncode:
        details = (whitespace.stdout + whitespace.stderr).decode("utf-8", errors="replace")
        git("reset", "--", *PGWIRE_PROGRESS_PATHS, check=False)
        raise SystemExit("staged PGWire progress whitespace check failed:\n" + details)
    print(f"staged {len(actual)} explicit PGWire progress paths")


def pgwire_progress_review() -> None:
    require_primary()
    actual = staged_paths()
    if actual != PGWIRE_PROGRESS_EXPECTED:
        raise SystemExit(f"staged PGWire progress paths differ from the exact allowlist: {sorted(actual ^ PGWIRE_PROGRESS_EXPECTED)}")
    whitespace = git("diff", "--cached", "--check", check=False)
    if whitespace.returncode:
        details = (whitespace.stdout + whitespace.stderr).decode("utf-8", errors="replace")
        raise SystemExit("staged PGWire progress whitespace check failed:\n" + details)
    print(git("diff", "--cached", "--stat").stdout.decode())
    print(git("diff", "--cached", "--", *PGWIRE_PROGRESS_PATHS).stdout.decode("utf-8", errors="replace"))
    print("staged PGWire progress diff passed")


def pgwire_progress_commit() -> None:
    pgwire_progress_review()
    result = git("commit", "-m", PGWIRE_PROGRESS_MESSAGE)
    if result.stdout:
        print(result.stdout.decode("utf-8", errors="replace"), end="")
    if result.stderr:
        print(result.stderr.decode("utf-8", errors="replace"), end="", file=sys.stderr)


def pgwire_progress_push() -> None:
    require_primary(allow_ahead=True)
    if staged_paths():
        raise SystemExit("staged changes remain after PGWire progress commit; review before pushing")
    result = git("push")
    if result.stdout:
        print(result.stdout.decode("utf-8", errors="replace"), end="")
    if result.stderr:
        print(result.stderr.decode("utf-8", errors="replace"), end="", file=sys.stderr)
    local = git("rev-parse", "HEAD").stdout.decode().strip()
    remote_rows = git("ls-remote", "origin", "refs/heads/master").stdout.decode().splitlines()
    remote_hashes = [row.split()[0] for row in remote_rows if len(row.split()) == 2 and row.split()[1] == "refs/heads/master"]
    if remote_hashes != [local]:
        raise SystemExit(f"PGWire progress push verification failed: local={local}, remote={remote_hashes!r}")
    print(f"published={local} origin/master={local}")


def desired_codec_makefile() -> tuple[bytes, bytes]:
    head = git("show", "HEAD:Makefile").stdout
    lines = head.splitlines(keepends=True)
    starts = [i for i, line in enumerate(lines) if line.rstrip(b"\r\n") == CODEC_HEADING]
    ends = [i for i, line in enumerate(lines) if line.rstrip(b"\r\n") == CODEC_END_ANCHOR]
    if len(starts) != 1 or len(ends) != 1 or ends[0] <= starts[0]:
        raise SystemExit("verified HEAD does not contain one ordered codec section and end anchor")
    start, end = starts[0], ends[0]
    section = b"".join(lines[start:end])
    if hashlib.sha256(section).hexdigest() != CODEC_SECTION_SHA256:
        raise SystemExit("codec section in verified HEAD differs from the reviewed split section")
    module = Path("make/codec-feature-targets.mk").read_bytes()
    if hashlib.sha256(module).hexdigest() != CODEC_MODULE_SHA256:
        raise SystemExit("codec module differs from the reviewed split section")
    include_line = (CODEC_INCLUDE_LINE + "\n").encode()
    if include_line in head:
        raise SystemExit("verified HEAD already includes the codec module")
    normalized = section
    separator = b""
    while normalized.endswith(b"\n\n"):
        normalized = normalized[:-1]
        separator += b"\n"
    if normalized != module:
        raise SystemExit("codec module does not match the normalized HEAD section")
    desired = b"".join(lines[:start]) + include_line + separator + b"".join(lines[end:])
    return head, desired


def codec_check() -> None:
    require_primary()
    if staged_paths():
        raise SystemExit("index is not clean; preserve staged work before codec split publication")
    for path in CODEC_PATHS:
        if path != "Makefile" and not Path(path).exists():
            raise SystemExit(f"reviewed codec publication path is missing: {path}")
    head, desired = desired_codec_makefile()
    if head == desired:
        raise SystemExit("codec Makefile transformation would not change verified HEAD")
    print(f"ready to stage {len(CODEC_PATHS)} explicit codec split paths on {BRANCH}; other work remains unstaged")


def codec_stage() -> None:
    codec_check()
    head, desired = desired_codec_makefile()
    try:
        git("add", "--", *[path for path in CODEC_PATHS if path != "Makefile"])
        git("apply", "--cached", input_data=makefile_patch(head, desired))
        if git("show", ":Makefile").stdout != desired:
            raise SystemExit("staged Makefile does not match the exact codec-only transformation")
        actual = staged_paths()
        if actual != CODEC_EXPECTED:
            raise SystemExit(f"staged paths differ from codec allowlist: {sorted(actual ^ CODEC_EXPECTED)}")
    except BaseException:
        git("reset", "--", *CODEC_PATHS, check=False)
        raise
    print(f"staged {len(actual)} explicit codec split paths; unrelated worktree paths remain unstaged")


def codec_review() -> None:
    require_primary()
    actual = staged_paths()
    if actual != CODEC_EXPECTED:
        raise SystemExit(f"staged paths differ from codec allowlist: {sorted(actual ^ CODEC_EXPECTED)}")
    whitespace = git("diff", "--cached", "--check", check=False)
    if whitespace.returncode:
        details = (whitespace.stdout + whitespace.stderr).decode("utf-8", errors="replace")
        raise SystemExit("staged codec split whitespace check failed:\n" + details)
    head, desired = desired_codec_makefile()
    if git("show", ":Makefile").stdout != desired:
        raise SystemExit("staged Makefile contains changes outside the reviewed codec extraction")
    print(git("diff", "--cached", "--stat").stdout.decode())
    review_paths = [path for path in CODEC_PATHS if path != "Makefile"]
    print(git("diff", "--cached", "--unified=2", "--", *review_paths).stdout.decode("utf-8", errors="replace"))
    diff = git("diff", "--cached", "--unified=3", "--", "Makefile").stdout.decode("utf-8", errors="replace").splitlines()
    print("staged Makefile codec extraction:")
    print("\n".join(diff[:12]))
    print("\n".join(diff[-8:]))
    print("codec split staged path set and exact Makefile transformation passed review")


def codec_commit() -> None:
    codec_review()
    result = git("commit", "-m", CODEC_MESSAGE)
    if result.stdout:
        print(result.stdout.decode("utf-8", errors="replace"), end="")
    if result.stderr:
        print(result.stderr.decode("utf-8", errors="replace"), end="", file=sys.stderr)


def codec_push() -> None:
    require_primary(allow_ahead=True)
    if staged_paths():
        raise SystemExit("staged changes remain after codec split commit; review before pushing")
    result = git("push")
    if result.stdout:
        print(result.stdout.decode("utf-8", errors="replace"), end="")
    if result.stderr:
        print(result.stderr.decode("utf-8", errors="replace"), end="", file=sys.stderr)
    local = git("rev-parse", "HEAD").stdout.decode().strip()
    remote_rows = git("ls-remote", "origin", "refs/heads/master").stdout.decode().splitlines()
    remote_hashes = [row.split()[0] for row in remote_rows if len(row.split()) == 2 and row.split()[1] == "refs/heads/master"]
    if remote_hashes != [local]:
        raise SystemExit(f"codec split push verification failed: local={local}, remote={remote_hashes!r}")
    print(f"published={local} origin/master={local}")


def safe_cleanup_components() -> tuple[bytes, bytes, bytes, bytes]:
    plan = json.loads(SAFE_CLEANUP_PLAN.read_text(encoding="utf-8"))
    if plan.get("status") not in {"applied", "applied-normalized"}:
        raise SystemExit(f"safe-cleanup split plan is not applied: {plan.get('status')!r}")
    if plan.get("destination") != "make/safe-test-temporary-cleanup.mk":
        raise SystemExit("safe-cleanup split plan destination changed")
    if plan.get("include_line") != SAFE_CLEANUP_INCLUDE:
        raise SystemExit("safe-cleanup split plan include changed")

    head = git("show", "HEAD:Makefile").stdout
    lines = head.splitlines(keepends=True)
    start = int(plan["start_line"]) - 1
    end = start + int(plan["section_line_count"])
    if start < 0 or end > len(lines):
        raise SystemExit("safe-cleanup split span is outside verified HEAD Makefile")
    section = b"".join(lines[start:end])
    if not lines[start].startswith(b"# BEGIN safe test temporary cleanup"):
        raise SystemExit("safe-cleanup split start no longer identifies the reviewed heading")

    worktree_module = Path(str(plan["destination"])).read_bytes()
    if hashlib.sha256(worktree_module).hexdigest() != plan.get("module_sha256"):
        raise SystemExit("safe-cleanup module differs from the reviewed split plan")

    module = section
    separator = b""
    while module.endswith(b"\n\n"):
        module = module[:-1]
        separator += b"\n"

    include_line = (SAFE_CLEANUP_INCLUDE + "\n").encode("utf-8")
    if include_line in head:
        raise SystemExit("verified HEAD already includes the safe-cleanup module")
    desired = b"".join(lines[:start]) + include_line + separator + b"".join(lines[end:])
    current = Path("Makefile").read_bytes()
    if current.count(include_line) != 1:
        raise SystemExit("working Makefile does not contain exactly one safe-cleanup include")
    published_plan = dict(plan)
    published_plan.update(
        {
            "status": "applied",
            "source_sha256": hashlib.sha256(head).hexdigest(),
            "source_line_count": len(lines),
            "start_line": start + 1,
            "end_line": end,
            "section_sha256": hashlib.sha256(section).hexdigest(),
            "section_line_count": end - start,
            "module_sha256": hashlib.sha256(module).hexdigest(),
            "module_line_count": len(module.splitlines()),
            "separator_newlines": len(separator),
        }
    )
    plan_bytes = (json.dumps(published_plan, indent=2) + "\n").encode("utf-8")
    return head, desired, module, plan_bytes


def safe_cleanup_check() -> None:
    require_primary()
    if staged_paths():
        raise SystemExit("index is not clean; preserve staged work before safe-cleanup publication")
    for path in ("make/modularization-maintenance.mk", "make/safe-test-temporary-cleanup.mk", "scripts/publish_makefile_split.py", str(SAFE_CLEANUP_PLAN)):
        if not Path(path).exists():
            raise SystemExit(f"reviewed safe-cleanup path is missing: {path}")
    head, desired, module, plan_bytes = safe_cleanup_components()
    if head == desired:
        raise SystemExit("safe-cleanup Makefile transformation would not change verified HEAD")
    if SAFE_CLEANUP_PUBLISHED_PLAN.exists() and SAFE_CLEANUP_PUBLISHED_PLAN.read_bytes() != plan_bytes:
        raise SystemExit("existing primary safe-cleanup plan differs from the reviewed HEAD extraction")
    print(f"ready to stage {len(SAFE_CLEANUP_PATHS)} explicit safe-cleanup paths on {BRANCH}; unrelated worktree paths stay unstaged")


def safe_cleanup_stage() -> None:
    safe_cleanup_check()
    head, desired, module, plan_bytes = safe_cleanup_components()
    try:
        if not SAFE_CLEANUP_PUBLISHED_PLAN.exists():
            SAFE_CLEANUP_PUBLISHED_PLAN.parent.mkdir(parents=True, exist_ok=True)
            SAFE_CLEANUP_PUBLISHED_PLAN.write_bytes(plan_bytes)
        git("add", "--", *[path for path in SAFE_CLEANUP_PATHS if path not in {"Makefile", "make/safe-test-temporary-cleanup.mk"}])
        module_hash = git("hash-object", "-w", "--stdin", input_data=module).stdout.decode().strip()
        git("update-index", "--add", "--cacheinfo", f"100644,{module_hash},make/safe-test-temporary-cleanup.mk")
        git("apply", "--cached", input_data=makefile_patch(head, desired))
        if git("show", ":Makefile").stdout != desired:
            raise SystemExit("staged Makefile does not match the exact safe-cleanup extraction")
        if git("show", ":make/safe-test-temporary-cleanup.mk").stdout != module:
            raise SystemExit("staged safe-cleanup module differs from verified HEAD extraction")
        if git("show", f":{SAFE_CLEANUP_PUBLISHED_PLAN}").stdout != plan_bytes:
            raise SystemExit("staged safe-cleanup plan differs from verified HEAD extraction")
        actual = staged_paths()
        if actual != SAFE_CLEANUP_EXPECTED:
            raise SystemExit(f"staged paths differ from safe-cleanup allowlist: {sorted(actual ^ SAFE_CLEANUP_EXPECTED)}")
    except BaseException:
        git("reset", "--", *SAFE_CLEANUP_PATHS, check=False)
        raise
    print(f"staged {len(actual)} explicit safe-cleanup paths; unrelated worktree files remain unstaged")


def safe_cleanup_review() -> None:
    require_primary()
    actual = staged_paths()
    if actual != SAFE_CLEANUP_EXPECTED:
        raise SystemExit(f"staged paths differ from safe-cleanup allowlist: {sorted(actual ^ SAFE_CLEANUP_EXPECTED)}")
    whitespace = git("diff", "--cached", "--check", check=False)
    if whitespace.returncode:
        details = (whitespace.stdout + whitespace.stderr).decode("utf-8", errors="replace")
        raise SystemExit("staged safe-cleanup diff check failed:\n" + details)
    _, desired, module, plan_bytes = safe_cleanup_components()
    if git("show", ":Makefile").stdout != desired:
        raise SystemExit("staged Makefile contains changes outside the reviewed safe-cleanup extraction")
    if git("show", ":make/safe-test-temporary-cleanup.mk").stdout != module:
        raise SystemExit("staged safe-cleanup module differs from verified HEAD extraction")
    if git("show", f":{SAFE_CLEANUP_PUBLISHED_PLAN}").stdout != plan_bytes:
        raise SystemExit("staged safe-cleanup plan differs from verified HEAD extraction")
    print(git("diff", "--cached", "--stat").stdout.decode("utf-8", errors="replace"))
    diff = git("diff", "--cached", "--unified=2", "--", "Makefile").stdout.decode("utf-8", errors="replace").splitlines()
    print("staged Makefile diff head:")
    print("\n".join(diff[:12]))
    print("staged Makefile diff tail:")
    print("\n".join(diff[-8:]))
    review_paths = [path for path in SAFE_CLEANUP_PATHS if path not in {"Makefile", "make/safe-test-temporary-cleanup.mk"}]
    print(git("diff", "--cached", "--unified=2", "--", *review_paths).stdout.decode("utf-8", errors="replace"))
    print("staged safe-cleanup module matches the verified HEAD extraction")
    print("safe-cleanup staged paths and exact Makefile extraction passed review")


def safe_cleanup_commit() -> None:
    safe_cleanup_review()
    git("commit", "-m", SAFE_CLEANUP_MESSAGE)


def safe_cleanup_push() -> None:
    require_primary(allow_ahead=True)
    if staged_paths():
        raise SystemExit("staged changes remain after safe-cleanup commit")
    result = git("push")
    if result.stdout:
        print(result.stdout.decode("utf-8", errors="replace"), end="")
    if result.stderr:
        print(result.stderr.decode("utf-8", errors="replace"), end="", file=sys.stderr)
    local = git("rev-parse", "HEAD").stdout.decode().strip()
    remote_rows = git("ls-remote", "origin", "refs/heads/master").stdout.decode().splitlines()
    remote_hashes = [row.split()[0] for row in remote_rows if len(row.split()) == 2 and row.split()[1] == "refs/heads/master"]
    if remote_hashes != [local]:
        raise SystemExit(f"safe-cleanup split push verification failed: local={local}, remote={remote_hashes!r}")
    print(f"published={local} origin/master={local}")


def ch037_check() -> None:
    require_primary()
    if staged_paths():
        raise SystemExit("index is not clean; preserve staged work before CH-037 evidence publication")
    for path in CH037_PATHS:
        if not Path(path).exists():
            raise SystemExit(f"reviewed CH-037 publication path is missing: {path}")
    changed = set(git("diff", "--name-only").stdout.decode("utf-8", errors="replace").splitlines())
    untracked = set(git("ls-files", "--others", "--exclude-standard", "--", *CH037_LOGS).stdout.decode("utf-8", errors="replace").splitlines())
    selected = (changed | untracked) & CH037_EXPECTED
    if selected != CH037_EXPECTED:
        raise SystemExit(f"CH-037 publication paths differ from reviewed set: {sorted(CH037_EXPECTED ^ selected)}")
    print(f"ready to stage {len(CH037_PATHS)} explicit CH-037 checkpoint and evidence paths on {BRANCH}")


def ch037_stage() -> None:
    ch037_check()
    git("add", "--", *CH037_PATHS)
    actual = staged_paths()
    if actual != CH037_EXPECTED:
        git("reset", "--", *CH037_PATHS, check=False)
        raise SystemExit(f"staged CH-037 paths differ from allowlist: {sorted(actual ^ CH037_EXPECTED)}")
    review_paths = [path for path in CH037_PATHS if path not in CH037_LOGS]
    whitespace = git("diff", "--cached", "--check", "--", *review_paths, check=False)
    if whitespace.returncode:
        details = (whitespace.stdout + whitespace.stderr).decode("utf-8", errors="replace")
        git("reset", "--", *CH037_PATHS, check=False)
        raise SystemExit("staged CH-037 whitespace check failed:\n" + details)
    print(f"staged exactly {len(actual)} CH-037 checkpoint and evidence paths")


def ch037_review() -> None:
    require_primary()
    actual = staged_paths()
    if actual != CH037_EXPECTED:
        raise SystemExit(f"staged CH-037 paths differ from allowlist: {sorted(actual ^ CH037_EXPECTED)}")
    review_paths = [path for path in CH037_PATHS if path not in CH037_LOGS]
    whitespace = git("diff", "--cached", "--check", "--", *review_paths, check=False)
    if whitespace.returncode:
        details = (whitespace.stdout + whitespace.stderr).decode("utf-8", errors="replace")
        raise SystemExit("staged CH-037 whitespace check failed:\n" + details)
    print(git("diff", "--cached", "--stat").stdout.decode("utf-8", errors="replace"))
    print(git("diff", "--cached", "--unified=2", "--", *review_paths).stdout.decode("utf-8", errors="replace"))
    print("durable CH-037 log additions:")
    print(git("diff", "--cached", "--numstat", "--", *CH037_LOGS).stdout.decode("utf-8", errors="replace"))
    print("CH-037 staged paths, cleanup records, parity fixture, and evidence passed review")


def ch037_commit() -> None:
    ch037_review()
    result = git("commit", "-m", CH037_MESSAGE)
    if result.stdout:
        print(result.stdout.decode("utf-8", errors="replace"), end="")
    if result.stderr:
        print(result.stderr.decode("utf-8", errors="replace"), end="", file=sys.stderr)


def ch037_push() -> None:
    require_primary(allow_ahead=True)
    if staged_paths():
        raise SystemExit("staged changes remain after CH-037 evidence commit; review before pushing")
    result = git("push")
    if result.stdout:
        print(result.stdout.decode("utf-8", errors="replace"), end="")
    if result.stderr:
        print(result.stderr.decode("utf-8", errors="replace"), end="", file=sys.stderr)
    local = git("rev-parse", "HEAD").stdout.decode().strip()
    remote_rows = git("ls-remote", "origin", "refs/heads/master").stdout.decode().splitlines()
    remote_hashes = [row.split()[0] for row in remote_rows if len(row.split()) == 2 and row.split()[1] == "refs/heads/master"]
    if remote_hashes != [local]:
        raise SystemExit(f"CH-037 evidence push verification failed: local={local}, remote={remote_hashes!r}")
    print(f"published={local} origin/master={local}")


def status() -> None:
    require_primary()
    commit = git("rev-parse", "HEAD").stdout.decode().strip()
    subject = git("log", "-1", "--format=%s").stdout.decode().strip()
    print(f"verified pushed primary tip: {commit} ({subject})")
    worktree = git("status", "--short").stdout.decode().strip()
    staged = git("diff", "--cached", "--stat").stdout.decode().strip()
    unstaged = git("diff", "--stat").stdout.decode().strip()
    print("worktree status: clean" if not worktree else f"worktree status:\n{worktree}")
    print("staged diff: none" if not staged else f"staged diff:\n{staged}")
    print("unstaged diff: none" if not unstaged else f"unstaged diff:\n{unstaged}")
    build_diff = git("diff", "--", "Makefile", "make/maintenance.mk").stdout.decode()
    if build_diff:
        print("build-file diff:\n" + build_diff, end="")


def wire_buffer_maintenance_contents() -> tuple[bytes, bytes]:
    head = git("show", "HEAD:make/maintenance.mk").stdout
    current = Path("make/maintenance.mk").read_bytes()
    include = b"include make/wire-buffer-pool.mk\n"
    if current.count(include) != 1:
        raise SystemExit("working maintenance file must contain exactly one wire-buffer module include")
    anchor = (
        b"optimization-goal-progress-review:\n"
        b"\tpython3 scripts/optimization_source_report.py --source GOAL_PROGRESS.md --history GOAL_PROGRESS.md --source-term CP2832 --term CP2832\n"
    )
    if head.count(anchor) != 1 or include in head:
        raise SystemExit("verified HEAD does not have the expected progress-review anchor for the module include")
    return head, head.replace(anchor, anchor + b"\n" + include, 1)


REQUEST_RELEASE_LOGS = (
    "recovery-artifacts/makefile-split-c015-20261204/go-test-1796401754759577238.log",
    "recovery-artifacts/makefile-split-c015-20261204/go-test-1796401897808695520.log",
    "recovery-artifacts/wire-request-release-20261205/go-test-1796401917485281055.log",
    "recovery-artifacts/wire-request-release-20261205/go-test-1796402059565382346.log",
    "recovery-artifacts/wire-request-release-20261205/go-test-1796402254029835729.log",
    "recovery-artifacts/wire-request-release-20261205/go-test-1796402361130639913.log",
    "recovery-artifacts/wire-request-release-20261205/go-test-1796402590969837135.log",
)
REQUEST_RELEASE_PATHS = (
    "BENCHMARK.md",
    "GOAL_PROGRESS.md",
    "TMP_TEST_CLEANUP_20261010.md",
    "hat/hatCommand/wire_request_release_test.go",
    "make/wire-buffer-pool.mk",
    "scripts/optimization_benchmark_log_report.py",
    "scripts/publish_makefile_split.py",
    *REQUEST_RELEASE_LOGS,
)
REQUEST_RELEASE_EXPECTED = set(REQUEST_RELEASE_PATHS)
REQUEST_RELEASE_MESSAGE = "test(command): preserve package routing receipts"


def request_release_check() -> None:
    require_primary()
    if staged_paths():
        raise SystemExit("index is not clean; preserve staged work before request-release publication")
    print(f"{len(REQUEST_RELEASE_PATHS)} explicit request-release paths ready on verified primary")


def request_release_stage() -> None:
    request_release_check()
    git("add", "--", *REQUEST_RELEASE_PATHS)
    actual = staged_paths()
    if not actual or not actual.issubset(REQUEST_RELEASE_EXPECTED):
        git("reset", "--", *REQUEST_RELEASE_PATHS, check=False)
        raise SystemExit("staged paths differ from the explicit request-release allowlist")
    print(f"staged {len(actual)} explicit request-release paths")


def request_release_restage() -> None:
    require_primary()
    if staged_paths() != REQUEST_RELEASE_EXPECTED:
        raise SystemExit("only the complete request-release path allowlist may be restaged")
    git("add", "--", *REQUEST_RELEASE_PATHS)
    if staged_paths() != REQUEST_RELEASE_EXPECTED:
        raise SystemExit("restaging changed the explicit request-release path set")
    print("restaged only the reviewed request-release allowlist")


def request_release_review() -> None:
    require_primary()
    actual = staged_paths()
    if not actual or not actual.issubset(REQUEST_RELEASE_EXPECTED):
        raise SystemExit("staged paths are empty or outside the explicit request-release allowlist")
    whitespace = git("diff", "--cached", "--check", check=False)
    if whitespace.returncode:
        details = (whitespace.stdout + whitespace.stderr).decode("utf-8", errors="replace")
        raise SystemExit("staged whitespace check failed:\n" + details)
    review_paths = [path for path in REQUEST_RELEASE_PATHS if path not in REQUEST_RELEASE_LOGS]
    print(git("diff", "--cached", "--stat").stdout.decode("utf-8", errors="replace"))
    print(git("diff", "--cached", "--unified=2", "--", *review_paths).stdout.decode("utf-8", errors="replace"))
    print("benchmark evidence paths staged:")
    print(git("diff", "--cached", "--numstat", "--", *REQUEST_RELEASE_LOGS).stdout.decode("utf-8", errors="replace"))
    print("request-release code, evidence, and checkpoint passed staged review")


def request_release_commit() -> None:
    request_release_review()
    git("commit", "-m", REQUEST_RELEASE_MESSAGE)


def request_release_push() -> None:
    require_primary(allow_ahead=True)
    if staged_paths():
        raise SystemExit("staged changes remain after request-release commit")
    result = git("push")
    if result.stdout:
        print(result.stdout.decode("utf-8", errors="replace"), end="")
    if result.stderr:
        print(result.stderr.decode("utf-8", errors="replace"), end="", file=sys.stderr)


def wire_buffer_check() -> None:
    require_primary()
    if staged_paths():
        raise SystemExit("index is not clean; preserve existing staged work before wire-buffer publication")
    for path in WIRE_BUFFER_PATHS:
        if not Path(path).exists():
            raise SystemExit(f"reviewed wire-buffer path is missing: {path}")
    head_maintenance, desired_maintenance = wire_buffer_maintenance_contents()
    if head_maintenance == desired_maintenance:
        raise SystemExit("wire-buffer maintenance include would not change verified HEAD")
    print(f"ready to stage {len(WIRE_BUFFER_EXPECTED)} explicit paths on {BRANCH}; unrelated worktree paths stay unstaged")


def wire_buffer_stage() -> None:
    wire_buffer_check()
    _, desired_maintenance = wire_buffer_maintenance_contents()
    try:
        git("add", "--", *WIRE_BUFFER_PATHS)
        head_maintenance = git("show", "HEAD:make/maintenance.mk").stdout
        patch = difflib.unified_diff(
            head_maintenance.decode("utf-8").splitlines(keepends=True),
            desired_maintenance.decode("utf-8").splitlines(keepends=True),
            fromfile="a/make/maintenance.mk",
            tofile="b/make/maintenance.mk",
            n=3,
        )
        git("apply", "--cached", input_data="".join(patch).encode("utf-8"))
        actual = staged_paths()
        if actual != WIRE_BUFFER_EXPECTED:
            raise SystemExit(f"staged paths differ from the wire-buffer allowlist: {sorted(actual ^ WIRE_BUFFER_EXPECTED)}")
        if git("show", ":make/maintenance.mk").stdout != desired_maintenance:
            raise SystemExit("staged maintenance file is not the exact wire-buffer module include")
    except BaseException:
        git("reset", "--", *WIRE_BUFFER_PATHS, "make/maintenance.mk", check=False)
        raise
    print(f"staged {len(actual)} explicit wire-buffer paths; unrelated working-tree files remain unstaged")


def wire_buffer_restage() -> None:
    require_primary()
    if staged_paths() != WIRE_BUFFER_EXPECTED:
        raise SystemExit("only the complete wire-buffer path allowlist may be restaged")
    git("add", "--", *WIRE_BUFFER_PATHS)
    if staged_paths() != WIRE_BUFFER_EXPECTED:
        raise SystemExit("restaging changed the explicit wire-buffer path set")
    print("restaged only the reviewed wire-buffer allowlist")


def wire_buffer_review() -> None:
    require_primary()
    actual = staged_paths()
    if actual != WIRE_BUFFER_EXPECTED:
        raise SystemExit(f"staged paths differ from the wire-buffer allowlist: {sorted(actual ^ WIRE_BUFFER_EXPECTED)}")
    whitespace = git("diff", "--cached", "--check", check=False)
    if whitespace.returncode:
        details = (whitespace.stdout + whitespace.stderr).decode("utf-8", errors="replace")
        raise SystemExit("staged whitespace check failed:\n" + details)
    _, desired_maintenance = wire_buffer_maintenance_contents()
    if git("show", ":make/maintenance.mk").stdout != desired_maintenance:
        raise SystemExit("staged maintenance file includes changes outside the wire-buffer module include")
    print(git("diff", "--cached", "--stat").stdout.decode())
    review_paths = [path for path in WIRE_BUFFER_PATHS if path not in WIRE_BUFFER_LOGS]
    review_paths.append("make/maintenance.mk")
    print(git("diff", "--cached", "--unified=2", "--", *review_paths).stdout.decode("utf-8", errors="replace"))
    print("benchmark log paths staged:")
    print(git("diff", "--cached", "--numstat", "--", *WIRE_BUFFER_LOGS).stdout.decode("utf-8", errors="replace"))
    print("staged source and documentation diff passed; benchmark samples are recorded in BENCHMARK.md")


def wire_buffer_commit() -> None:
    wire_buffer_review()
    git("commit", "-m", WIRE_BUFFER_MESSAGE)


def wire_buffer_push() -> None:
    require_primary(allow_ahead=True)
    if staged_paths():
        raise SystemExit("staged changes remain after commit; review before pushing")
    result = git("push")
    if result.stdout:
        print(result.stdout.decode("utf-8", errors="replace"), end="")
    if result.stderr:
        print(result.stderr.decode("utf-8", errors="replace"), end="", file=sys.stderr)


def main() -> int:
    actions = {"check", "stage", "review", "commit", "push", "status", "progress-stage", "progress-review", "progress-commit", "progress-push", "tt048-check", "tt048-stage", "tt048-review", "tt048-commit", "tt048-push", "tt048-progress-commit", "pgwire-check", "pgwire-stage", "pgwire-review", "pgwire-commit", "pgwire-push", "pgwire-progress-stage", "pgwire-progress-review", "pgwire-progress-commit", "pgwire-progress-push", "codec-check", "codec-stage", "codec-review", "codec-commit", "codec-push", "safe-cleanup-check", "safe-cleanup-stage", "safe-cleanup-review", "safe-cleanup-commit", "safe-cleanup-push", "ch037-check", "ch037-stage", "ch037-review", "ch037-commit", "ch037-push", "wire-buffer-check", "wire-buffer-stage", "wire-buffer-restage", "wire-buffer-review", "wire-buffer-commit", "wire-buffer-push", "request-release-check", "request-release-stage", "request-release-restage", "request-release-review", "request-release-commit", "request-release-push"}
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
    elif action == "tt048-check":
        tt048_check()
    elif action == "tt048-stage":
        tt048_stage()
    elif action == "tt048-review":
        tt048_review()
    elif action == "tt048-commit":
        tt048_commit()
    elif action == "tt048-push":
        tt048_push()
    elif action == "tt048-progress-commit":
        tt048_progress_commit()
    elif action == "pgwire-check":
        pgwire_check()
    elif action == "pgwire-stage":
        pgwire_stage()
    elif action == "pgwire-review":
        pgwire_review()
    elif action == "pgwire-commit":
        pgwire_commit()
    elif action == "pgwire-push":
        pgwire_push()
    elif action == "pgwire-progress-commit":
        pgwire_progress_commit()
    elif action == "pgwire-progress-stage":
        pgwire_progress_stage()
    elif action == "pgwire-progress-review":
        pgwire_progress_review()
    elif action == "pgwire-progress-push":
        pgwire_progress_push()
    elif action == "codec-check":
        codec_check()
    elif action == "codec-stage":
        codec_stage()
    elif action == "codec-review":
        codec_review()
    elif action == "codec-commit":
        codec_commit()
    elif action == "codec-push":
        codec_push()
    elif action == "safe-cleanup-check":
        safe_cleanup_check()
    elif action == "safe-cleanup-stage":
        safe_cleanup_stage()
    elif action == "safe-cleanup-review":
        safe_cleanup_review()
    elif action == "safe-cleanup-commit":
        safe_cleanup_commit()
    elif action == "safe-cleanup-push":
        safe_cleanup_push()
    elif action == "ch037-check":
        ch037_check()
    elif action == "ch037-stage":
        ch037_stage()
    elif action == "ch037-review":
        ch037_review()
    elif action == "ch037-commit":
        ch037_commit()
    elif action == "ch037-push":
        ch037_push()
    elif action == "wire-buffer-check":
        wire_buffer_check()
    elif action == "wire-buffer-stage":
        wire_buffer_stage()
    elif action == "wire-buffer-restage":
        wire_buffer_restage()
    elif action == "wire-buffer-review":
        wire_buffer_review()
    elif action == "wire-buffer-commit":
        wire_buffer_commit()
    elif action == "wire-buffer-push":
        wire_buffer_push()
    elif action == "request-release-check":
        request_release_check()
    elif action == "request-release-stage":
        request_release_stage()
    elif action == "request-release-restage":
        request_release_restage()
    elif action == "request-release-review":
        request_release_review()
    elif action == "request-release-commit":
        request_release_commit()
    elif action == "request-release-push":
        request_release_push()
    else:
        status()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
