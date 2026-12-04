#!/usr/bin/env python3
"""Print bounded source and failed-attempt context for optimization review."""

from __future__ import annotations

import argparse
from pathlib import Path


def numbered(lines: list[str], start: int = 1) -> str:
    return "\n".join(f"{index:6}: {line}" for index, line in enumerate(lines, start))


def windows(lines: list[str], needles: list[str], context: int, limit: int) -> list[tuple[int, int]]:
    matches: set[int] = set()
    for needle in needles:
        matches.update(i for i, line in enumerate(lines) if needle.casefold() in line.casefold())
    selected: list[tuple[int, int]] = []
    for match in sorted(matches)[-limit * max(1, len(needles)) :]:
        start = max(0, match - context)
        end = min(len(lines), match + context + 1)
        if selected and start <= selected[-1][1]:
            selected[-1] = (selected[-1][0], max(selected[-1][1], end))
        else:
            selected.append((start, end))
    return selected


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", required=True, type=Path)
    parser.add_argument("--history", required=True, type=Path)
    parser.add_argument("--tail", type=int, default=0)
    parser.add_argument("--source-term", action="append", default=[])
    parser.add_argument("--term", action="append", default=[])
    args = parser.parse_args()

    source = args.source.read_text(encoding="utf-8").splitlines()
    history = args.history.read_text(encoding="utf-8").splitlines()

    print(f"SOURCE {args.source} ({len(source)} lines)")
    if args.tail:
        start = max(0, len(source) - args.tail)
        print(numbered(source[start:], start + 1))
    elif args.source_term:
        for start, end in windows(source, args.source_term, context=18, limit=3):
            print(f"--- {args.source}:{start + 1}-{end} ---")
            print(numbered(source[start:end], start + 1))
    else:
        print(numbered(source[:600]))
        if len(source) > 600:
            print(f"... source capped; {len(source) - 600} trailing lines omitted")

    register = next(
        (i for i, line in enumerate(history) if "failed optimization attempt register" in line.casefold()),
        None,
    )
    if register is None:
        print("FAILED-ATTEMPT REGISTER heading not found")
    else:
        start = max(0, register - 2)
        end = min(len(history), register + 41)
        print(f"\nFAILED-ATTEMPT REGISTER {args.history}:{start + 1}-{end}")
        print(numbered(history[start:end], start + 1))

    terms = args.term or ["wire.go", "CommandRequest", "Values"]
    print(f"\nHISTORY MATCHES {args.history}; terms={terms}")
    for start, end in windows(history, terms, context=4, limit=3):
        print(f"--- {args.history}:{start + 1}-{end} ---")
        print(numbered(history[start:end], start + 1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
