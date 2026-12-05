#!/usr/bin/env python3
"""Publish one reviewed goal-progress checkpoint on the verified primary."""

from __future__ import annotations

import sys

import publish_makefile_split as publication


EXPECTED = {
    "GOAL_PROGRESS.md",
    "make/modularization-maintenance.mk",
    "scripts/publish_goal_progress.py",
}
MESSAGE = "docs(progress): record wire optimization review"


def stage() -> None:
    publication.require_primary()
    if publication.staged_paths():
        raise SystemExit("index is not clean; preserve staged work before publishing progress")

    changed = set(
        publication.git("diff", "--name-only").stdout.decode("utf-8", errors="replace").splitlines()
    )
    untracked = set(
        publication.git(
            "ls-files", "--others", "--exclude-standard", "--", "scripts/publish_goal_progress.py"
        ).stdout.decode("utf-8", errors="replace").splitlines()
    )
    selected = (changed | untracked) & EXPECTED
    if selected != EXPECTED:
        raise SystemExit(f"checkpoint files differ from the reviewed set: {sorted(EXPECTED ^ selected)}")

    publication.git("add", "--", *sorted(EXPECTED))
    actual = publication.staged_paths()
    if actual != EXPECTED:
        raise SystemExit(f"staged paths differ from the checkpoint allowlist: {sorted(actual ^ EXPECTED)}")
    whitespace = publication.git("diff", "--cached", "--check", check=False)
    if whitespace.returncode:
        details = (whitespace.stdout + whitespace.stderr).decode("utf-8", errors="replace")
        raise SystemExit("staged checkpoint whitespace check failed:\n" + details)
    print(f"staged exactly {len(actual)} checkpoint paths")


def review() -> None:
    publication.require_primary()
    actual = publication.staged_paths()
    if actual != EXPECTED:
        raise SystemExit(f"staged paths differ from the checkpoint allowlist: {sorted(actual ^ EXPECTED)}")
    whitespace = publication.git("diff", "--cached", "--check", check=False)
    if whitespace.returncode:
        details = (whitespace.stdout + whitespace.stderr).decode("utf-8", errors="replace")
        raise SystemExit("staged checkpoint whitespace check failed:\n" + details)
    print(publication.git("diff", "--cached", "--stat").stdout.decode("utf-8", errors="replace"))
    print(publication.git("diff", "--cached", "--", *sorted(EXPECTED)).stdout.decode("utf-8", errors="replace"))
    print("staged checkpoint diff check passed")


def commit() -> None:
    review()
    result = publication.git("commit", "-m", MESSAGE)
    if result.stdout:
        print(result.stdout.decode("utf-8", errors="replace"), end="")
    if result.stderr:
        print(result.stderr.decode("utf-8", errors="replace"), end="", file=sys.stderr)


def push() -> None:
    publication.require_primary(allow_ahead=True)
    if publication.staged_paths():
        raise SystemExit("staged changes remain after commit; review before pushing")
    result = publication.git("push")
    if result.stdout:
        print(result.stdout.decode("utf-8", errors="replace"), end="")
    if result.stderr:
        print(result.stderr.decode("utf-8", errors="replace"), end="", file=sys.stderr)


def main() -> int:
    actions = {"stage": stage, "review": review, "commit": commit, "push": push}
    if len(sys.argv) != 2 or sys.argv[1] not in actions:
        raise SystemExit("usage: publish_goal_progress.py {stage|review|commit|push}")
    actions[sys.argv[1]]()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
