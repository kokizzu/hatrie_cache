#!/usr/bin/env python3
"""Report large Makefile sections that can be split without reordering rules."""

from __future__ import annotations

import re
from pathlib import Path


MAKEFILE = Path("Makefile")
TARGET = re.compile(r"^[A-Za-z0-9_.%/-]+(?:\s+[A-Za-z0-9_.%/-]+)*\s*::?\s*(?:[^=].*)?$")


def is_heading(lines: list[str], index: int) -> bool:
    line = lines[index]
    if not line.startswith("# ") or line.startswith("#\t"):
        return False
    title = line[2:].strip()
    if not title or len(title) > 120 or title.startswith(("===", "---", "***")):
        return False
    if index > 0 and lines[index - 1].strip():
        return False
    if index + 1 < len(lines) and lines[index + 1].startswith("#"):
        return False
    return True


def main() -> int:
    lines = MAKEFILE.read_text(encoding="utf-8").splitlines()
    headings = [(i, lines[i][2:].strip()) for i in range(len(lines)) if is_heading(lines, i)]
    print(f"Makefile: {len(lines)} lines; {len(headings)} standalone comment headings")
    print("Ordered heading regions:")
    boundaries = [(0, "preamble"), *headings, (len(lines), "EOF")]
    for (start, title), (end, _) in zip(boundaries, boundaries[1:]):
        size = end - start
        targets = sum(1 for line in lines[start:end] if TARGET.match(line))
        print(f"{start + 1:6}-{end:6}  {size:5} lines  {targets:4} targets  {title}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
