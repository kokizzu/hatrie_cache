#!/usr/bin/env python3
"""Print bounded excerpts from the canonical optimization checkpoint files."""

import argparse
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def emit(path: Path, start: int, end: int) -> None:
    lines = path.read_text(encoding="utf-8").splitlines()
    print(f"--- {path.relative_to(ROOT)}:{start}-{min(end, len(lines))} ---")
    for number, line in enumerate(lines[start - 1 : end], start):
        print(f"{number}: {line}")


def emit_match_context(path: Path, needle: str, before: int, after: int) -> None:
    lines = path.read_text(encoding="utf-8").splitlines()
    matches = [i for i, line in enumerate(lines) if needle in line]
    if not matches:
        print(f"--- {path.relative_to(ROOT)}: no match for {needle!r} ---")
        return
    emitted: set[int] = set()
    for match in matches:
        start = max(0, match - before)
        end = min(len(lines), match + after + 1)
        if any(i in emitted for i in range(start, end)):
            continue
        print(f"--- {path.relative_to(ROOT)}:{start + 1}-{end} ---")
        for i in range(start, end):
            print(f"{i + 1}: {lines[i]}")
            emitted.add(i)


def search_history(needle: str) -> None:
    if not needle.strip():
        raise SystemExit("--search requires a non-empty term")
    for relative in ("BENCHMARK.md", "GOAL_PROGRESS.md", "OPTIMIZATION_RECOVERY.md"):
        path = ROOT / relative
        if not path.is_file():
            continue
        lines = path.read_text(encoding="utf-8").splitlines()
        matches = [i for i, line in enumerate(lines) if needle.casefold() in line.casefold()]
        print(f"--- {relative}: {len(matches)} matches for {needle!r} ---")
        emitted: set[int] = set()
        for match in matches[:20]:
            start = max(0, match - 4)
            end = min(len(lines), match + 5)
            if any(i in emitted for i in range(start, end)):
                continue
            print(f"context {start + 1}-{end}")
            for i in range(start, end):
                print(f"{i + 1}: {lines[i]}")
                emitted.add(i)
        if len(matches) > 20:
            print(f"... {len(matches) - 20} later matches omitted")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--search")
    args = parser.parse_args()
    if args.search is not None:
        search_history(args.search)
        return
    emit(ROOT / "GOAL_PROGRESS.md", 1, 100)
    emit_match_context(
        ROOT / "BENCHMARK.md",
        "CANDIDATE-MZ025-ACTIVE-DEFINITION-COUNT-001",
        before=12,
        after=35,
    )
    emit(ROOT / "TMP_TEST_CLEANUP_20261010.md", 1, 60)


if __name__ == "__main__":
    main()
