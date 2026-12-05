#!/usr/bin/env python3
"""Stage the reviewed MZ025 checkpoint paths and reject unrelated content."""

import argparse
import re
import subprocess


PATHS = [
    "BENCHMARK.md",
    "GOAL_PROGRESS.md",
    "TMP_TEST_CLEANUP_20261010.md",
    "hat/hatSql/typed_table_arrangements_test.go",
    "hat/hatSql/typed_table_arrangements_benchmark_test.go",
    "make/optimization-candidate-review.mk",
    "scripts/optimization_checkpoint_view.py",
    "scripts/optimization_candidate_diff.py",
    "scripts/optimization_stage_mz025_active_count.py",
    "recovery-artifacts/mz025-active-count-20261205/test-20261205T141938.155177Z.log",
    "recovery-artifacts/mz025-active-count-20261205/benchmark-20261205T142122.633545Z.log",
]
PROGRESS_PATHS = ["GOAL_PROGRESS.md"]

SECRET_MARKERS = re.compile(
    r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----|"
    r"\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})\b|"
    r"\bAKIA[0-9A-Z]{16}\b|"
    r"(?i:\b(?:password|passwd|secret|access[_-]?token)\s*[:=]\s*\S+)"
)
FORBIDDEN_SUFFIXES = (".db", ".sqlite", ".sqlite3", ".db-wal", ".db-shm")


def run(*args: str, capture: bool = True) -> str:
    result = subprocess.run(
        ["git", *args],
        check=False,
        text=True,
        stdout=subprocess.PIPE if capture else None,
        stderr=subprocess.PIPE,
    )
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or f"git {' '.join(args)} failed")
    return result.stdout or ""


def validate_paths(paths: list[str], label: str) -> None:
    if sorted(paths) != sorted(PATHS):
        raise RuntimeError(f"{label} path set differs from the reviewed allowlist: {paths!r}")
    forbidden = [
        path
        for path in paths
        if path.lower().endswith(FORBIDDEN_SUFFIXES)
        or path.rsplit("/", 1)[-1].lower() in {".env", ".env.local", "credentials.json"}
    ]
    if forbidden:
        raise RuntimeError(f"sensitive/local database paths are included: {forbidden!r}")


def verify_patch(patch: str) -> None:
    for number, line in enumerate(patch.splitlines(), 1):
        if line.startswith("+") and not line.startswith("+++") and SECRET_MARKERS.search(line[1:]):
            raise RuntimeError(f"possible secret marker in reviewed diff near added line {number}")


def verify_staged_checkpoint() -> None:
    staged = sorted(run("diff", "--cached", "--name-only").splitlines())
    validate_paths(staged, "staged")
    worktree_changes = run("diff", "--name-only", "--", *PATHS).splitlines()
    if worktree_changes:
        raise RuntimeError(f"checkpoint has unstaged edits after staging: {worktree_changes!r}")
    patch = run("diff", "--cached", "--", *PATHS)
    verify_patch(patch)
    run(
        "diff",
        "--cached",
        "--check",
        "--",
        ".",
        ":!recovery-artifacts/mz025-active-count-20261205/*.log",
    )


def verify_primary_preflight(require_synchronized: bool = True) -> str:
    if run("branch", "--show-current").strip() != "master":
        raise RuntimeError("current branch is not the verified primary branch master")
    upstream = run("rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{u}").strip()
    if upstream != "origin/master":
        raise RuntimeError("master is not tracking the verified origin/master branch")
    remote_url = run("remote", "get-url", "origin").strip()
    allowed_urls = {
        "git@github.com:kokizzu/hatrie_cache.git",
        "https://github.com/kokizzu/hatrie_cache.git",
        "ssh://git@github.com/kokizzu/hatrie_cache.git",
    }
    if remote_url not in allowed_urls:
        raise RuntimeError("origin does not identify github.com/kokizzu/hatrie_cache")
    default = run("symbolic-ref", "refs/remotes/origin/HEAD").strip()
    if default != "refs/remotes/origin/master":
        raise RuntimeError("origin's verified default branch is not master")
    run("fetch", "origin", "master:refs/remotes/origin/master")
    remote_head = run("rev-parse", "refs/remotes/origin/master").strip()
    if require_synchronized:
        counts = run("rev-list", "--left-right", "--count", f"HEAD...{remote_head}").split()
        if counts != ["0", "0"]:
            raise RuntimeError(f"local master is not synchronized before commit: {counts!r}")
    return remote_head


def commit_checkpoint() -> None:
    verify_staged_checkpoint()
    verify_primary_preflight()
    run(
        "commit",
        "-m",
        "test(perf): record MZ025 Active-count calibration",
        "-m",
        "Record parity and the unstable unchanged-source baseline; close the candidate before production changes.",
        capture=False,
    )
    print("commit=" + run("rev-parse", "HEAD").strip())


def push_checkpoint() -> None:
    changed = run("status", "--porcelain", "--", *PATHS).splitlines()
    if changed:
        raise RuntimeError(f"checkpoint paths are not clean after commit: {changed!r}")
    remote_head = verify_primary_preflight(require_synchronized=False)
    counts = run("rev-list", "--left-right", "--count", f"{remote_head}...HEAD").split()
    if counts != ["0", "1"]:
        raise RuntimeError(f"expected exactly one unpublished checkpoint commit: {counts!r}")
    unpublished = run("diff", "--name-only", f"{remote_head}..HEAD").splitlines()
    validate_paths(sorted(unpublished), "unpublished commit")
    verify_patch(run("diff", f"{remote_head}..HEAD", "--", *PATHS))
    run("push", "origin", "master", capture=False)
    run("fetch", "origin", "master:refs/remotes/origin/master")
    fetched = run("rev-parse", "refs/remotes/origin/master").strip()
    if fetched != run("rev-parse", "HEAD").strip():
        raise RuntimeError("post-push local HEAD and fetched primary branch differ")
    print("published=" + fetched)


def stage_progress_update() -> None:
    existing = sorted(run("diff", "--cached", "--name-only").splitlines())
    if existing:
        raise RuntimeError(f"index must be clean before the publication note: {existing!r}")
    run("add", "--", *PROGRESS_PATHS, capture=False)
    staged = sorted(run("diff", "--cached", "--name-only").splitlines())
    if staged != PROGRESS_PATHS:
        raise RuntimeError(f"publication note staged unexpected paths: {staged!r}")
    verify_patch(run("diff", "--cached", "--", *PROGRESS_PATHS))
    run("diff", "--cached", "--check")
    print("staged_paths=" + ",".join(staged))
    print("secret_database_scan=passed (path and added-line scan; no values printed)")
    print("diff_check=passed")


def commit_progress_update() -> None:
    staged = sorted(run("diff", "--cached", "--name-only").splitlines())
    if staged != PROGRESS_PATHS:
        raise RuntimeError(f"expected only the progress note staged: {staged!r}")
    if run("diff", "--name-only", "--", *PROGRESS_PATHS).splitlines():
        raise RuntimeError("progress note has unstaged edits")
    verify_patch(run("diff", "--cached", "--", *PROGRESS_PATHS))
    run("diff", "--cached", "--check")
    verify_primary_preflight()
    run(
        "commit",
        "-m",
        "docs(progress): record MZ025 checkpoint publication",
        capture=False,
    )
    print("commit=" + run("rev-parse", "HEAD").strip())


def push_progress_update() -> None:
    if run("status", "--porcelain", "--", *PROGRESS_PATHS).splitlines():
        raise RuntimeError("progress note is not clean after commit")
    remote_head = verify_primary_preflight(require_synchronized=False)
    counts = run("rev-list", "--left-right", "--count", f"{remote_head}...HEAD").split()
    if counts != ["0", "1"]:
        raise RuntimeError(f"expected exactly one unpublished progress commit: {counts!r}")
    unpublished = sorted(run("diff", "--name-only", f"{remote_head}..HEAD").splitlines())
    if unpublished != PROGRESS_PATHS:
        raise RuntimeError(f"unpublished progress commit has unexpected paths: {unpublished!r}")
    verify_patch(run("diff", f"{remote_head}..HEAD", "--", *PROGRESS_PATHS))
    run("push", "origin", "master", capture=False)
    run("fetch", "origin", "master:refs/remotes/origin/master")
    fetched = run("rev-parse", "refs/remotes/origin/master").strip()
    if fetched != run("rev-parse", "HEAD").strip():
        raise RuntimeError("post-push local HEAD and fetched primary branch differ")
    print("published=" + fetched)


def stage_checkpoint() -> None:
    already_staged = sorted(run("diff", "--cached", "--name-only").splitlines())
    if already_staged and already_staged != sorted(PATHS):
        raise RuntimeError(f"index contains paths outside this checkpoint: {already_staged!r}")
    run("add", "--", *PATHS, capture=False)
    staged = sorted(run("diff", "--cached", "--name-only").splitlines())
    validate_paths(staged, "staged")
    patch = run("diff", "--cached", "--", *PATHS)
    verify_patch(patch)
    run(
        "diff",
        "--cached",
        "--check",
        "--",
        ".",
        ":!recovery-artifacts/mz025-active-count-20261205/*.log",
    )
    print("staged_paths=" + ",".join(staged))
    print("secret_database_scan=passed (path and added-line scan; no values printed)")
    print("diff_check=passed")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "mode",
        nargs="?",
        choices=("stage", "commit", "push", "stage-progress", "commit-progress", "push-progress"),
        default="stage",
    )
    mode = parser.parse_args().mode
    if mode == "stage":
        stage_checkpoint()
    elif mode == "commit":
        commit_checkpoint()
    elif mode == "push":
        push_checkpoint()
    elif mode == "stage-progress":
        stage_progress_update()
    elif mode == "commit-progress":
        commit_progress_update()
    else:
        push_progress_update()
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except RuntimeError as error:
        print(f"error: {error}")
        raise SystemExit(1)
