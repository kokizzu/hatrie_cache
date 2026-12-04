#!/usr/bin/env python3
"""List focused Go test coverage for a candidate within one package tree."""

from __future__ import annotations

import argparse
from pathlib import Path


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--term", action="append", default=[])
    parser.add_argument("--max-files", type=int, default=20)
    args = parser.parse_args()

    terms = [term.casefold() for term in args.term if term]
    if not terms:
        parser.error("at least one --term is required")

    matched_files = 0
    for path in sorted(args.root.rglob("*_test.go")):
        lines = path.read_text(encoding="utf-8").splitlines()
        hits = [
            (index + 1, line.strip())
            for index, line in enumerate(lines)
            if any(term in line.casefold() for term in terms)
        ]
        if not hits:
            continue
        matched_files += 1
        print(f"{path}: {len(hits)} matching lines")
        for line_number, line in hits[:8]:
            print(f"  {line_number}: {line}")
        if matched_files >= args.max_files:
            print(f"Stopped after {args.max_files} matching files.")
            return 0

    if matched_files == 0:
        print(f"No Go test files under {args.root} matched: {', '.join(terms)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
