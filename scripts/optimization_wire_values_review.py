#!/usr/bin/env python3
"""Show the current wire path beside the previously accepted narrow diff."""

from __future__ import annotations

import subprocess
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "hat/hatCommand/wire.go"
COMMIT = "8f14a5cae1a9eef91117655e4cda70ba0ecc229a"
NEEDLES = (
    "fillCacheCommandRequestProto",
    "releaseCommandRequestProto",
)


def main() -> int:
    lines = SOURCE.read_text().splitlines()
    print("## Current wire.go sections")
    printed: set[tuple[int, int]] = set()
    for index, line in enumerate(lines):
        if any(name in line and "func " in line for name in NEEDLES):
            start, end = max(0, index - 2), min(len(lines), index + 42)
            span = (start, end)
            if span in printed:
                continue
            printed.add(span)
            print(f"--- lines {start + 1}-{end} ---")
            for number in range(start, end):
                print(f"{number + 1}: {lines[number]}")

    result = subprocess.run(
        ["git", "show", "--format=fuller", "--find-renames", COMMIT, "--", "hat/hatCommand/wire.go"],
        cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        check=False,
    )
    print("\n## Accepted historical wire.go change")
    print(result.stdout, end="")
    return result.returncode


if __name__ == "__main__":
    raise SystemExit(main())
