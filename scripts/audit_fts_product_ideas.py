#!/usr/bin/env python3
"""Validate the supplementary FTS product idea crosswalk."""

from __future__ import annotations

import re
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
DOCUMENT = ROOT / "FTS_PRODUCT_IDEAS.md"
ROW_PREFIX = re.compile(r"^\|\s*FTS-")
IDENTIFIER = re.compile(r"^FTS-\d{3}$")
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
    expected = [f"FTS-{number:03d}" for number in range(1, len(identifiers) + 1)]
    if identifiers != expected:
        errors.append("idea identifiers must be sequential and ordered from FTS-001")
    return identifiers, errors


def validate_document(markdown: str, document: Path) -> list[str]:
    identifiers, errors = validate_rows(markdown, minimum=20)
    if not identifiers:
        errors.append("no FTS idea rows found")
    normalized_markdown = " ".join(markdown.casefold().split())

    required_phrases = (
        "supplementary seed",
        "not added to the core 644 row total",
        "no unique eligible count",
        "Tantivy",
        "Lucene",
        "Elastic",
        "Typesense",
        "Meilisearch",
    )
    for phrase in required_phrases:
        if phrase.casefold() not in normalized_markdown:
            errors.append(f"required scope/source phrase missing: {phrase}")

    external_hosts = (
        "docs.rs",
        "lucene.apache.org",
        "elastic.co",
        "typesense.org",
        "meilisearch.com",
    )
    for host in external_hosts:
        if host.casefold() not in normalized_markdown:
            errors.append(f"external source host missing: {host}")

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
    valid = "| FTS-001 | Tantivy | sample pattern | screened |"
    rows, errors = validate_rows(valid, minimum=1)
    assert rows == ["FTS-001"] and not errors

    duplicate = valid + "\n" + valid
    _, errors = validate_rows(duplicate, minimum=1)
    assert any("unique" in error for error in errors)

    gap = valid + "\n| FTS-003 | Tantivy | sample pattern | screened |"
    _, errors = validate_rows(gap, minimum=1)
    assert any("sequential" in error for error in errors)

    malformed = "| FTS-001 | missing cells |"
    _, errors = validate_rows(malformed, minimum=1)
    assert any("four table cells" in error for error in errors)

    print("FTS idea audit self-test: 4 cases passed")
    return 0


def main() -> int:
    if sys.argv[1:] == ["--self-test"]:
        return run_self_test()
    if sys.argv[1:]:
        print("usage: audit_fts_product_ideas.py [--self-test]", file=sys.stderr)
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
    print(f"FTS product idea audit: {len(identifiers)} rows, IDs sequential, local links resolved")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
