#!/usr/bin/env python3
"""Check exact Product Idea Gaps coverage in the primary crosswalk."""

from __future__ import annotations

import re
import sys
from collections import Counter
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "PRODUCT_IDEA_GAPS.md"
CROSSWALK = ROOT / "INSPIRATION_CROSSWALK.md"
FAMILIES = {
    "ClickHouse": "CH-U",
    "Materialize": "M-U",
    "Tarantool": "T-U",
}
EXACT_ID = re.compile(r"^(CH-U|M-U|T-U)\d{2}$")
ID_OR_RANGE = re.compile(
    r"(?<![A-Za-z0-9])(?P<prefix>CH-U|M-U|T-U)(?P<first>\d{2})`?"
    r"(?:\s*(?:–|—|-|through|to)\s*`?"
    r"(?:(?P<end_prefix>CH-U|M-U|T-U))?(?P<last>\d{2})`?)?"
    r"(?!\d)",
    re.IGNORECASE,
)
SECTION = re.compile(r"^##\s+(ClickHouse|Materialize|Tarantool) cross-catalog links\b")


def table_cells(line: str) -> list[str]:
    if not line.startswith("|"):
        return []
    return [cell.strip() for cell in line.strip().strip("|").split("|")]


def parse_source_ids(markdown: str) -> tuple[dict[str, list[str]], list[str]]:
    ids = {prefix: [] for prefix in FAMILIES.values()}
    errors: list[str] = []
    for line_number, line in enumerate(markdown.splitlines(), 1):
        cells = table_cells(line)
        if not cells:
            continue
        identifier = cells[0].strip(" `")
        if not EXACT_ID.fullmatch(identifier):
            continue
        prefix = identifier[:-2]
        if prefix not in ids:
            errors.append(f"source line {line_number}: unsupported Product Idea Gaps ID {identifier}")
            continue
        ids[prefix].append(identifier)

    for prefix, identifiers in ids.items():
        duplicates = sorted(identifier for identifier, count in Counter(identifiers).items() if count > 1)
        if duplicates:
            errors.append(f"Product Idea Gaps source repeats {prefix} IDs: {', '.join(duplicates)}")
        if not identifiers:
            errors.append(f"Product Idea Gaps source has no {prefix} rows")
    return ids, errors


def expand_ids(cell: str) -> tuple[list[str], list[str]]:
    identifiers: list[str] = []
    errors: list[str] = []
    for match in ID_OR_RANGE.finditer(cell):
        prefix = match.group("prefix").upper()
        first = int(match.group("first"))
        last_text = match.group("last")
        if last_text is None:
            identifiers.append(f"{prefix}{first:02d}")
            continue
        end_prefix = (match.group("end_prefix") or prefix).upper()
        last = int(last_text)
        if end_prefix != prefix:
            errors.append(f"crosswalk range changes ID family: {prefix}{first:02d} to {end_prefix}{last:02d}")
            continue
        if last < first:
            errors.append(f"crosswalk range is reversed: {prefix}{first:02d} to {prefix}{last:02d}")
            continue
        identifiers.extend(f"{prefix}{number:02d}" for number in range(first, last + 1))
    return identifiers, errors


def parse_crosswalk_ids(markdown: str) -> tuple[dict[str, list[str]], list[str]]:
    ids = {prefix: [] for prefix in FAMILIES.values()}
    errors: list[str] = []
    active_family: str | None = None

    for line_number, line in enumerate(markdown.splitlines(), 1):
        if line.startswith("## "):
            section = SECTION.match(line)
            active_family = FAMILIES[section.group(1)] if section else None
            continue
        if active_family is None:
            continue
        cells = table_cells(line)
        if len(cells) < 2:
            continue
        identifiers, range_errors = expand_ids(cells[0])
        errors.extend(f"crosswalk line {line_number}: {error}" for error in range_errors)
        for identifier in identifiers:
            if not identifier.startswith(active_family):
                errors.append(
                    f"crosswalk line {line_number}: {identifier} appears in the wrong source section"
                )
                continue
            ids[active_family].append(identifier)
    return ids, errors


def validate_crosswalk(source_markdown: str, crosswalk_markdown: str) -> tuple[dict[str, tuple[int, int]], list[str]]:
    expected, errors = parse_source_ids(source_markdown)
    mapped, mapping_errors = parse_crosswalk_ids(crosswalk_markdown)
    errors.extend(mapping_errors)
    summary: dict[str, tuple[int, int]] = {}

    for family, prefix in FAMILIES.items():
        expected_ids = set(expected[prefix])
        mapped_counts = Counter(mapped[prefix])
        mapped_ids = set(mapped_counts)
        summary[family] = (len(expected_ids), len(mapped_ids & expected_ids))
        duplicates = sorted(identifier for identifier, count in mapped_counts.items() if count > 1)
        missing = sorted(expected_ids - mapped_ids)
        unknown = sorted(mapped_ids - expected_ids)
        if duplicates:
            errors.append(f"{family} crosswalk repeats Product Idea Gaps IDs: {', '.join(duplicates)}")
        if missing:
            errors.append(f"{family} crosswalk is missing Product Idea Gaps IDs: {', '.join(missing)}")
        if unknown:
            errors.append(f"{family} crosswalk contains unknown Product Idea Gaps IDs: {', '.join(unknown)}")
    return summary, errors


def run_self_test() -> int:
    source = """| CH-U01 | first | gap | gate |
| CH-U02 | second | gap | gate |
| CH-U03 | third | gap | gate |
| M-U01 | first | gap | gate |
| T-U01 | first | gap | gate |
"""
    crosswalk = """## ClickHouse cross-catalog links — first pass

| Product Idea Gaps row | Related rows | Crosswalk note |
| --- | --- | --- |
| `CH-U01`–`CH-U03` | CH-001 | grouped range |

## Materialize cross-catalog links — first pass

| Product Idea Gaps row | Related rows | Crosswalk note |
| --- | --- | --- |
| `M-U01` | MZ-001 | one row |

## Tarantool cross-catalog links — first pass

| Product Idea Gaps row | Related rows | Crosswalk note |
| --- | --- | --- |
| `T-U01` | TR-01 | one row |
"""
    summary, errors = validate_crosswalk(source, crosswalk)
    assert summary == {"ClickHouse": (3, 3), "Materialize": (1, 1), "Tarantool": (1, 1)}
    assert not errors, errors

    duplicate = crosswalk.replace(
        "| `M-U01` | MZ-001 | one row |",
        "| `M-U01` | MZ-001 | one row |\n| `M-U01` | MZ-001 | duplicate |",
    )
    _, errors = validate_crosswalk(source, duplicate)
    assert any("repeats Product Idea Gaps IDs: M-U01" in error for error in errors), errors

    missing = crosswalk.replace("| `T-U01` | TR-01 | one row |\n", "")
    _, errors = validate_crosswalk(source, missing)
    assert any("missing Product Idea Gaps IDs: T-U01" in error for error in errors), errors

    unknown = crosswalk.replace("| `T-U01` | TR-01 | one row |", "| `T-U99` | TR-99 | unknown |")
    _, errors = validate_crosswalk(source, unknown)
    assert any("unknown Product Idea Gaps IDs: T-U99" in error for error in errors), errors
    assert any("missing Product Idea Gaps IDs: T-U01" in error for error in errors), errors

    duplicate_source = source + "| CH-U02 | second | duplicate | gate |\n"
    _, errors = validate_crosswalk(duplicate_source, crosswalk)
    assert any("source repeats CH-U IDs: CH-U02" in error for error in errors), errors

    print("Product Idea Gaps crosswalk audit self-test: 5 cases passed")
    return 0


def main() -> int:
    if sys.argv[1:] == ["--self-test"]:
        return run_self_test()
    if sys.argv[1:]:
        print("usage: audit_product_idea_crosswalk.py [--self-test]", file=sys.stderr)
        return 2

    try:
        source_text = SOURCE.read_text(encoding="utf-8")
        crosswalk_text = CROSSWALK.read_text(encoding="utf-8")
    except OSError as error:
        print(f"cannot read catalog crosswalk input: {error}", file=sys.stderr)
        return 2

    summary, errors = validate_crosswalk(source_text, crosswalk_text)
    for family, (expected, mapped) in summary.items():
        print(f"{family} Product Idea Gaps crosswalk: {mapped}/{expected} unique rows")
    if errors:
        for error in errors:
            print(f"error: {error}", file=sys.stderr)
        return 1
    print("Product Idea Gaps crosswalk audit: exact coverage, no duplicates")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
