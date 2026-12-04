#!/usr/bin/env python3
"""Search source and benchmark history for one optimization symbol or term."""

from __future__ import annotations

import argparse
from pathlib import Path


SKIP_DIRS = {".git", ".cache", "node_modules", "recovery-artifacts", "recovery_artifacts", "vendor"}
TEXT_SUFFIXES = {".go", ".md", ".mk", ".py", ".sh"}


def files_under(root: Path):
    if root.is_file():
        yield root
        return
    for path in sorted(root.rglob("*")):
        if any(part in SKIP_DIRS for part in path.parts):
            continue
        if path.is_file() and path.suffix in TEXT_SUFFIXES:
            yield path


def report(root: Path, term: str, label: str) -> None:
    count = 0
    print(f"{label}: {root} term={term!r}")
    for path in files_under(root):
        try:
            lines = path.read_text(encoding="utf-8").splitlines()
        except (OSError, UnicodeError):
            continue
        for number, line in enumerate(lines, 1):
            if term in line:
                count += 1
                start = max(0, number - 4)
                end = min(len(lines), number + 3)
                print(f"{path}:{number}:")
                for index in range(start, end):
                    content = lines[index]
                    if len(content) > 500:
                        content = content[:497] + "..."
                    marker = ">" if index == number - 1 else " "
                    print(f" {marker} {index + 1}: {content}")
    print(f"matches: {count}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, default=Path("hat"))
    parser.add_argument("--history", type=Path, default=Path("BENCHMARK.md"))
    parser.add_argument("--term", required=True)
    args = parser.parse_args()
    if not args.term:
        raise SystemExit("--term must not be empty")
    report(args.root, args.term, "SOURCE MATCHES")
    if args.history.exists():
        report(args.history, args.term, "HISTORY MATCHES")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
