#!/usr/bin/env python3
"""Review, stage, and publish the current optimization checkpoint."""

from pathlib import Path
import subprocess
import sys


ROOT = Path(__file__).resolve().parent.parent
PATHS = [
    "BENCHMARK.md",
    "GOAL_PROGRESS.md",
    "TMP_TEST_CLEANUP_20261010.md",
    "hat/hatSql/ch048_between_predicate_test.go",
    "hat/hatSql/mu013_cardinality_estimates.go",
    "hat/hatSql/mu013_cardinality_estimates_internal_test.go",
    "hat/hatCommand/wire_accept_test.go",
    "hat/hatCommand/wire_response_test.go",
    "hat/hatSql/columnar_bool_predicate_test.go",
    "hat/hatSql/columnar_bool_predicate_benchmark_test.go",
    "make/optimization-inspect.mk",
    "make/optimization-candidate-review.mk",
    "make/optimization-publication.mk",
    "make/modularization-maintenance.mk",
    "make/resume-state.mk",
    "scripts/optimization_wire_response_aa_report.py",
    "scripts/optimization_failed_attempt_summary.py",
    "scripts/optimization_publication.py",
]
MESSAGE = "docs(progress): record failed-attempt helper publication"
REMOTE_URL = "git@github.com:kokizzu/hatrie_cache.git"


def run_git(*args: str, capture: bool = False) -> str:
    result = subprocess.run(
        ["git", *args],
        cwd=ROOT,
        check=True,
        text=True,
        stdout=subprocess.PIPE if capture else None,
        stderr=subprocess.STDOUT if capture else None,
    )
    return result.stdout.strip() if capture else ""


def verify_primary() -> None:
    branch = run_git("branch", "--show-current", capture=True)
    remote_url = run_git("remote", "get-url", "origin", capture=True)
    default_ref = run_git("symbolic-ref", "refs/remotes/origin/HEAD", capture=True)
    if branch != "master" or remote_url != REMOTE_URL or default_ref != "refs/remotes/origin/master":
        raise SystemExit(
            f"refusing publication: branch={branch!r}, origin={remote_url!r}, default={default_ref!r}"
        )


def expected_staged_paths() -> list[str]:
    tracked = run_git("diff", "HEAD", "--name-only", "--", *PATHS, capture=True).splitlines()
    untracked = run_git("ls-files", "--others", "--exclude-standard", "--", *PATHS, capture=True).splitlines()
    return sorted(set(tracked + untracked))


def verify_staged() -> None:
    staged = run_git("diff", "--cached", "--name-only", capture=True).splitlines()
    expected = expected_staged_paths()
    unstaged = run_git("diff", "--name-only", "--", *PATHS, capture=True).splitlines()
    if unstaged:
        raise SystemExit(f"allowlisted paths have unstaged changes: {unstaged!r}")
    if sorted(staged) != expected:
        raise SystemExit(f"staged paths differ; expected={expected!r}, got={sorted(staged)!r}")
    run_git("diff", "--cached", "--check")


def remote_master_hash() -> str:
    result = subprocess.run(
        ["git", "ls-remote", "origin", "refs/heads/master"],
        cwd=ROOT,
        check=False,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if result.returncode != 0:
        raise SystemExit(f"git ls-remote failed: {result.stderr.strip()}")
    matches = []
    for line in result.stdout.splitlines():
        fields = line.split()
        if len(fields) == 2 and fields[1] == "refs/heads/master":
            matches.append(fields[0])
    if len(matches) != 1:
        raise SystemExit(f"expected one origin/master ref, got {result.stdout!r}")
    return matches[0]


def review() -> None:
    verify_primary()
    print(f"primary=master origin={REMOTE_URL}")
    print("staged before review:")
    print(run_git("diff", "--cached", "--name-only", capture=True) or "(none)")
    print("tracked allowlist diff:")
    tracked = [path for path in PATHS if subprocess.run(["git", "ls-files", "--error-unmatch", path], cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0]
    if tracked:
        print(run_git("diff", "--no-ext-diff", "--", *tracked, capture=True))
    for path in PATHS:
        if path not in tracked:
            print(f"\n===== new file: {path} =====")
            print((ROOT / path).read_text(encoding="utf-8"), end="")
    failed_attempt_register()


def failed_attempt_register() -> None:
    benchmark_lines = (ROOT / "BENCHMARK.md").read_text(encoding="utf-8").splitlines()
    register_start = next(
        (index for index, line in enumerate(benchmark_lines) if line.strip().lower() == "## failed optimization attempt register"),
        None,
    )
    if register_start is not None:
        register_end = next(
            (index for index in range(register_start + 1, len(benchmark_lines)) if benchmark_lines[index].startswith("## ")),
            min(len(benchmark_lines), register_start + 80),
        )
        print("\n===== BENCHMARK.md failed-attempt register ending =====")
        print("\n".join(benchmark_lines[max(register_start, register_end - 32):register_end]))


def stage() -> None:
    verify_primary()
    existing = [path for path in PATHS if (ROOT / path).exists()]
    if existing != PATHS:
        raise SystemExit(f"allowlisted paths missing or reordered: {existing!r}")
    staged = run_git("diff", "--cached", "--name-only", capture=True).splitlines()
    if staged and sorted(staged) != expected_staged_paths():
        raise SystemExit(f"refusing to mix with pre-staged paths: {sorted(staged)!r}")
    run_git("add", "--", *PATHS)
    verify_staged()
    print("staged paths:")
    print(run_git("diff", "--cached", "--name-only", capture=True))
    print("staged diff stat:")
    print(run_git("diff", "--cached", "--stat", capture=True))


def verify() -> None:
    verify_primary()
    verify_staged()
    print("staged diff:")
    print(run_git("diff", "--cached", "--no-ext-diff", capture=True))


def commit() -> None:
    verify_primary()
    verify_staged()
    run_git("commit", "-m", MESSAGE)
    print(f"committed={run_git('rev-parse', 'HEAD', capture=True)}")


def push() -> None:
    verify_primary()
    branch = run_git("branch", "--show-current", capture=True)
    upstream = run_git("rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{u}", capture=True)
    if branch != "master" or upstream != "origin/master":
        raise SystemExit(f"refusing push: branch={branch!r}, upstream={upstream!r}")
    run_git("push", "origin", "master")
    local = run_git("rev-parse", "HEAD", capture=True)
    remote = remote_master_hash()
    if local != remote:
        raise SystemExit(f"push verification failed: local={local}, remote={remote}")
    print(f"published={local} origin/master={remote}")


def register() -> None:
    failed_attempt_register()


def main() -> None:
    actions = {"review": review, "register": register, "stage": stage, "verify": verify, "commit": commit, "push": push}
    if len(sys.argv) != 2 or sys.argv[1] not in actions:
        raise SystemExit(f"usage: {Path(sys.argv[0]).name} {{{','.join(actions)}}}")
    actions[sys.argv[1]]()


if __name__ == "__main__":
    main()
