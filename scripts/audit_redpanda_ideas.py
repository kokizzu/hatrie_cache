#!/usr/bin/env python3
"""Validate the Redpanda-inspired source idea crosswalk."""

from __future__ import annotations

import re
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
DOCUMENT = ROOT / "REDPANDA_IDEAS.md"
ROW_PREFIX = re.compile(r"^\|\s*RPD-")
IDENTIFIER = re.compile(r"^RPD-\d{3}$")
LINK = re.compile(r"\]\(([^)]+)\)")


def validate_rows(markdown: str, minimum: int = 0) -> tuple[list[str], list[str]]:
    identifiers: list[str] = []
    errors: list[str] = []

    for line_number, line in enumerate(markdown.splitlines(), 1):
        if not ROW_PREFIX.match(line):
            continue
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if len(cells) != 4:
            errors.append(f"line {line_number}: expected four table cells")
            continue
        identifier = cells[0]
        if not IDENTIFIER.fullmatch(identifier):
            errors.append(f"line {line_number}: malformed identifier {identifier!r}")
            continue
        if any(not cell for cell in cells[1:]):
            errors.append(f"line {line_number}: all non-ID cells must be populated")
        identifiers.append(identifier)

    if len(identifiers) < minimum:
        errors.append(f"expected at least {minimum} idea rows, found {len(identifiers)}")
    if len(set(identifiers)) != len(identifiers):
        errors.append("idea identifiers must be unique")
    expected = [f"RPD-{number:03d}" for number in range(1, len(identifiers) + 1)]
    if identifiers != expected:
        errors.append("idea identifiers must be sequential and ordered from RPD-001")
    return identifiers, errors


def validate_document(markdown: str, document: Path) -> list[str]:
    identifiers, errors = validate_rows(markdown, minimum=32)
    if not identifiers:
        errors.append("no Redpanda idea rows found")

    normalized = " ".join(markdown.casefold().split())
    declared_count = re.search(r"\b(\d+) rows total\b", normalized)
    if declared_count is None:
        errors.append("declared row count is missing")
    elif int(declared_count.group(1)) != len(identifiers):
        errors.append(
            f"declared row count {declared_count.group(1)} does not match "
            f"{len(identifiers)} idea rows"
        )
    required_phrases = (
        "first pass recorded 23 rows",
        "second pass adds five patterns",
        "third pass adds three patterns",
        "fourth pass adds one pattern",
        "global count is maintained in [the ledger](catalog_adoption.md)",
    )
    for phrase in required_phrases:
        if phrase not in normalized:
            errors.append(f"required scope phrase missing: {phrase}")

    for host in ("docs.redpanda.com", "www.redpanda.com"):
        if host not in normalized:
            errors.append(f"official source host missing: {host}")

    for target in LINK.findall(markdown):
        if target.startswith(("https://", "mailto:")):
            continue
        relative_path = target.split("#", 1)[0]
        if not relative_path:
            continue
        resolved = (document.parent / relative_path).resolve()
        if not resolved.is_file():
            errors.append(f"local Markdown link does not resolve: {target}")
    return errors


def run_self_test() -> int:
    rows = "\n".join(
        f"| RPD-{number:03d} | Redpanda | pattern {number} | screened |"
        for number in range(1, 33)
    )
    identifiers, errors = validate_rows(rows, minimum=32)
    assert len(identifiers) == 32 and not errors

    duplicate = rows + "\n| RPD-032 | Redpanda | duplicate | screened |"
    _, errors = validate_rows(duplicate, minimum=32)
    assert any("unique" in error for error in errors)

    gap = "\n".join(
        f"| RPD-{number:03d} | Redpanda | pattern {number} | screened |"
        for number in range(1, 33)
        if number != 12
    )
    _, errors = validate_rows(gap, minimum=1)
    assert any("sequential" in error for error in errors)

    malformed = "| RPD-001 | missing cells |"
    _, errors = validate_rows(malformed, minimum=1)
    assert any("four table cells" in error for error in errors)

    document = (
        "First pass recorded 23 rows; second pass adds five patterns; "
        "third pass adds three patterns; fourth pass adds one pattern, "
        "for 32 rows total. "
        "The global count is maintained in [the ledger](CATALOG_ADOPTION.md). "
        "https://docs.redpanda.com "
        "https://www.redpanda.com\n"
        + rows
        + "\n[benchmark](BENCHMARK.md)"
    )
    errors = validate_document(document, ROOT / "REDPANDA_IDEAS.md")
    assert not errors, errors

    mismatched_count = document.replace("32 rows total", "33 rows total")
    errors = validate_document(mismatched_count, ROOT / "REDPANDA_IDEAS.md")
    assert any("declared row count 33 does not match 32 idea rows" in error for error in errors)

    invalid_link = document.replace("BENCHMARK.md", "missing-redpanda-audit-target.md")
    errors = validate_document(invalid_link, ROOT / "REDPANDA_IDEAS.md")
    assert any("does not resolve" in error for error in errors)

    missing_host = document.replace("https://www.redpanda.com", "https://example.com")
    errors = validate_document(missing_host, ROOT / "REDPANDA_IDEAS.md")
    assert any("official source host missing" in error for error in errors)

    stale = document.replace("count is maintained in [the ledger](CATALOG_ADOPTION.md)",
                             "cross-catalog eligible count remains unknown")
    errors = validate_document(stale, DOCUMENT)
    assert any("scope phrase missing" in error for error in errors)

    print("Redpanda idea audit self-test: 9 cases passed")
    return 0


def main() -> int:
    if sys.argv[1:] == ["--self-test"]:
        return run_self_test()
    if sys.argv[1:]:
        print("usage: audit_redpanda_ideas.py [--self-test]", file=sys.stderr)
        return 2

    try:
        markdown = DOCUMENT.read_text(encoding="utf-8")
    except OSError as error:
        print(f"cannot read {DOCUMENT}: {error}", file=sys.stderr)
        return 2

    errors = validate_document(markdown, DOCUMENT)
    if errors:
        for error in errors:
            print(f"error: {error}", file=sys.stderr)
        return 1

    identifiers, _ = validate_rows(markdown)
    print(f"Redpanda idea audit: {len(identifiers)} rows, IDs sequential, local links resolved")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
