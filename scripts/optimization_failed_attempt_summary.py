#!/usr/bin/env python3
"""Summarize recent optimization closures and their retry restrictions."""

from __future__ import annotations

from pathlib import Path


def main() -> int:
    lines = Path("BENCHMARK.md").read_text(encoding="utf-8", errors="replace").splitlines()
    marker = "## Failed optimization attempt register"
    try:
        start = lines.index(marker) + 1
    except ValueError:
        raise SystemExit(f"missing section: {marker}")
    headings = [i for i in range(start, len(lines)) if lines[i].startswith("### ")]
    print(f"failed-attempt entries: {len(headings)}")
    recent = headings[-20:]
    if len(headings) > len(recent):
        print(f"{len(headings) - len(recent)} older entries omitted")
    for slot, heading_index in enumerate(recent):
        end = recent[slot + 1] if slot + 1 < len(recent) else len(lines)
        print(lines[heading_index])
        selected = 0
        for line in lines[heading_index + 1 : end]:
            if line.startswith(("- Affected code:", "- Candidate:", "- Decision:", "- Result:", "- Retry condition:", "- Reason:")):
                compact = line if len(line) <= 320 else line[:317] + "..."
                print(f"  {compact}")
                selected += 1
            if selected >= 3:
                break
        if selected == 0:
            first = next((line for line in lines[heading_index + 1 : end] if line.strip()), "  (no summary bullet)")
            print(f"  {first[:320]}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
