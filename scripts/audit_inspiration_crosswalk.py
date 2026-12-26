#!/usr/bin/env python3
"""Report source-row coverage in the Product Idea Gaps crosswalk."""

from __future__ import annotations

import re
import sys
from collections import Counter
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
ENGINE_ID = re.compile(r"^(?:CH|MZ|TT)-\d{3}[a-z]?$", re.IGNORECASE)
BACKLOG_ID = re.compile(r"^(?:CH|MZ|TR)-\d{2}[a-z]?$", re.IGNORECASE)
ROUND2_ROW = re.compile(r"^[-*]\s+\[[ x-]\]\s+([CMT]\d{3}[a-z]?)\b", re.IGNORECASE)
REFERENCE_IDS = {
    "Engine Ideas": r"(?:CH|MZ|TT)-\d{3}[a-z]?",
    "Inspiration Backlog": r"(?:CH|MZ|TR)-\d{2}[a-z]?",
    "Inspiration Round 2": r"[CMT]\d{3}[a-z]?",
}
REFERENCE_LABEL = re.compile(r"^\s*(Engine|Backlog|Round\s+2)\b\s*:?\s*(.*)$", re.IGNORECASE)
SECTION = re.compile(r"^##\s+(ClickHouse|Materialize|Tarantool) cross-catalog links\b")


def table_cells(line: str) -> list[str]:
    if not line.startswith("|"):
        return []
    return [cell.strip() for cell in line.strip().strip("|").split("|")]


def normalized_identifier(value: str) -> tuple[str, int, str, int]:
    if "-" in value:
        prefix, number_and_suffix = value.split("-", 1)
        match = re.fullmatch(r"(\d+)([a-z]?)", number_and_suffix, re.IGNORECASE)
        if match is None:
            raise ValueError(f"malformed catalog identifier: {value}")
        digits, suffix = match.groups()
        return prefix.upper() + "-", int(digits), suffix.lower(), len(digits)
    match = re.fullmatch(r"([CMT])(\d{3})([a-z]?)", value, re.IGNORECASE)
    if match is None:
        raise ValueError(f"malformed catalog identifier: {value}")
    prefix, digits, suffix = match.groups()
    return prefix.upper(), int(digits), suffix.lower(), len(digits)


def expand_referenced_ids(text: str, catalog: str) -> tuple[list[str], list[str]]:
    identifiers: list[str] = []
    errors: list[str] = []
    token_pattern = REFERENCE_IDS[catalog]
    id_or_range = re.compile(
        rf"(?<![A-Za-z0-9])(?P<first>{token_pattern})`?"
        rf"(?:\s*(?:–|—|-|through|to)\s*`?(?P<last>{token_pattern})`?)?"
        r"(?![A-Za-z0-9])",
        re.IGNORECASE,
    )
    for match in id_or_range.finditer(text):
        first, last = match.group("first"), match.group("last")
        if last is None:
            identifiers.append(first.upper() if first[-1].isdigit() else first[:-1].upper() + first[-1].lower())
            continue
        first_prefix, first_number, first_suffix, width = normalized_identifier(first)
        last_prefix, last_number, last_suffix, last_width = normalized_identifier(last)
        if first_prefix != last_prefix or width != last_width:
            errors.append(f"crosswalk range changes catalog ID family or width: {first} to {last}")
            continue
        if first_suffix or last_suffix:
            if first_number != last_number or not first_suffix or not last_suffix or last_suffix < first_suffix:
                errors.append(f"unsupported lettered crosswalk range: {first} to {last}")
                continue
            identifiers.extend(
                f"{first_prefix}{first_number:0{width}d}{chr(code)}"
                for code in range(ord(first_suffix), ord(last_suffix) + 1)
            )
            continue
        if last_number < first_number:
            errors.append(f"crosswalk range is reversed: {first} to {last}")
            continue
        identifiers.extend(
            f"{first_prefix}{number:0{width}d}"
            for number in range(first_number, last_number + 1)
        )
    return identifiers, errors


def source_table_ids(markdown: str, pattern: re.Pattern[str]) -> tuple[list[str], list[str]]:
    identifiers: list[str] = []
    for line in markdown.splitlines():
        cells = table_cells(line)
        if not cells:
            continue
        identifier = cells[0].strip(" `")
        if pattern.fullmatch(identifier):
            identifier = identifier.upper() if identifier[-1].isdigit() else identifier[:-1].upper() + identifier[-1].lower()
            identifiers.append(identifier)
    duplicates = sorted(identifier for identifier, count in Counter(identifiers).items() if count > 1)
    errors = [f"source repeats IDs: {', '.join(duplicates)}"] if duplicates else []
    return identifiers, errors


def source_round2_ids(markdown: str) -> tuple[list[str], list[str]]:
    identifiers = [match.group(1) for line in markdown.splitlines() if (match := ROUND2_ROW.match(line))]
    identifiers = [identifier.upper() if identifier[-1].isdigit() else identifier[:-1].upper() + identifier[-1].lower() for identifier in identifiers]
    duplicates = sorted(identifier for identifier, count in Counter(identifiers).items() if count > 1)
    errors = [f"source repeats IDs: {', '.join(duplicates)}"] if duplicates else []
    return identifiers, errors


def crosswalk_reference_columns(headers: list[str]) -> list[tuple[int, str]]:
    direct_columns: list[tuple[int, str]] = []
    direct_labels = (
        ("related engine ideas", "Engine Ideas"),
        ("related backlog", "Inspiration Backlog"),
        ("related round 2", "Inspiration Round 2"),
    )
    for index, header in enumerate(headers):
        normalized = " ".join(header.casefold().split())
        for label, catalog in direct_labels:
            if normalized.startswith(label):
                direct_columns.append((index, catalog))
                break
    if direct_columns:
        return direct_columns
    for index, header in enumerate(headers):
        normalized = " ".join(header.casefold().split())
        if normalized.startswith("related rows in other catalogs"):
            return [(index, "labeled")]
    return []


def audit_crosswalk_sources(
    engine_ideas: str,
    backlog: str,
    round2: str,
    crosswalk: str,
) -> tuple[dict[str, tuple[int, int]], dict[str, list[str]], list[str]]:
    engine, engine_errors = source_table_ids(engine_ideas, ENGINE_ID)
    backlog_rows, backlog_errors = source_table_ids(backlog, BACKLOG_ID)
    round2_rows, round2_errors = source_round2_ids(round2)
    catalogs = {
        "Engine Ideas": set(engine),
        "Inspiration Backlog": set(backlog_rows),
        "Inspiration Round 2": set(round2_rows),
    }
    errors = [
        *(f"Engine Ideas {error}" for error in engine_errors),
        *(f"Inspiration Backlog {error}" for error in backlog_errors),
        *(f"Inspiration Round 2 {error}" for error in round2_errors),
    ]
    linked = {name: set() for name in catalogs}
    # Markdown renderers silently discard evidence after the last header cell.
    owner_width = 0
    for number, line in enumerate(crosswalk.splitlines(), 1):
        cells = table_cells(line)
        if not cells:
            owner_width = 0
        elif cells[0] in ("Inspiration Backlog row", "Backlog"):
            owner_width = len(cells)
        elif owner_width and len(cells) != owner_width:
            errors.append(f"Backlog crosswalk line {number}: {len(cells)} cells, expected {owner_width}")

    active = False
    reference_columns: list[tuple[int, str]] = []
    for line_number, line in enumerate(crosswalk.splitlines(), 1):
        if line.startswith("## "):
            active = SECTION.match(line) is not None
            reference_columns = []
            continue
        if not active:
            continue
        cells = table_cells(line)
        if len(cells) < 2:
            continue
        header_columns = crosswalk_reference_columns(cells)
        if header_columns:
            reference_columns = header_columns
            continue
        if not reference_columns or not re.match(r"^`?(?:CH|M|T)-U\d+\b", cells[0]):
            continue
        for column_index, column_catalog in reference_columns:
            if column_index >= len(cells):
                errors.append(f"crosswalk line {line_number}: missing reference column {column_index + 1}")
                continue
            if column_catalog == "labeled":
                labeled_segments: list[tuple[str, str]] = []
                for segment in re.split(r";|\.\s+(?=(?:Engine|Backlog|Round\s+2)\b)", cells[column_index], flags=re.I):
                    label = REFERENCE_LABEL.match(segment)
                    if label is None:
                        # A bare hyphenated ID carries its catalog in its width.
                        # Unprefixed T072-style locators can refer to legacy work.
                        first = re.match(r"\s*`?([A-Za-z]+-\d+[a-zA-Z]?)\b", segment)
                        if first:
                            identifier = first.group(1)
                            if ENGINE_ID.fullmatch(identifier):
                                labeled_segments.append((segment, "Engine Ideas"))
                            elif BACKLOG_ID.fullmatch(identifier):
                                labeled_segments.append((segment, "Inspiration Backlog"))
                        continue
                    label_name = label.group(1).casefold().replace(" ", "")
                    catalog = {
                        "engine": "Engine Ideas",
                        "backlog": "Inspiration Backlog",
                        "round2": "Inspiration Round 2",
                    }[label_name]
                    labeled_segments.append((label.group(2), catalog))
            else:
                labeled_segments = [(cells[column_index], column_catalog)]
            for reference_text, catalog in labeled_segments:
                identifiers, range_errors = expand_referenced_ids(reference_text, catalog)
                errors.extend(f"crosswalk line {line_number}: {error}" for error in range_errors)
                for identifier in identifiers:
                    if identifier in catalogs[catalog]:
                        linked[catalog].add(identifier)
                    else:
                        errors.append(f"crosswalk line {line_number}: unknown {catalog} ID {identifier}")

    summary: dict[str, tuple[int, int]] = {}
    missing: dict[str, list[str]] = {}
    for name, source_ids in catalogs.items():
        summary[name] = (len(source_ids), len(linked[name]))
        missing[name] = sorted(source_ids - linked[name])
    return summary, missing, errors


def missing_owners(crosswalk: str, gaps: list[str], name: str, pattern: re.Pattern[str]) -> list[str]:
    """Check explicit owner records, never infer adoption from adjacent mentions."""
    owners: set[str] = set()
    section = ""
    prefix = f"### {name} owner detail: "
    for line in crosswalk.splitlines():
        if line.startswith("#"):
            section = ""
            if line.startswith(prefix):
                section = line.removeprefix(prefix).split(" ", 1)[0]
            continue
        cells = table_cells(line)
        if cells and cells[0] and any(cells[1:]):
            identifier = cells[0].split()[0].strip("`")
            if pattern.fullmatch(identifier):
                owners.add(identifier)
        elif section and line.strip() and not cells:
            owners.add(section)
    return sorted(set(gaps) - owners)


def missing_engine_owners(crosswalk: str, gaps: list[str]) -> list[str]:
    return missing_owners(crosswalk, gaps, "Engine", ENGINE_ID)


def missing_backlog_owners(crosswalk: str, gaps: list[str]) -> list[str]:
    return missing_owners(crosswalk, gaps, "Backlog", BACKLOG_ID)


def coverage_note() -> str:
    return (
        "Counts above are Product Idea Gaps crosswalk references only; "
        "source-to-source mappings and implementation status are not assessed by these counts."
    )


def run_self_test() -> int:
    engine = """| CH-001 | first | current gap | low |
| CH-002 | second | current gap | low |
| MZ-001 | third | current gap | low |
| TT-024 | fourth | current gap | low |
"""
    backlog = """| CH-01 | first | value | risk | state |
| CH-02 | second | value | risk | state |
| TR-19a | lettered | value | risk | state |
"""
    round2 = """- [x] C201 first
- [ ] C202 second
- [x] C223a third
- [x] C223b fourth
- [x] C223c fifth
- [x] C223d sixth
- [x] M201 seventh
- [x] T201 eighth
"""
    crosswalk = """## ClickHouse cross-catalog links — fixture
| Product Idea Gaps row | Related rows in other catalogs | Crosswalk note |
| --- | --- | --- |
| `CH-U01` | Engine `CH-001`–`CH-002`; Backlog `CH-01`–`CH-02`; Round 2 `C201`–`C202`, `C223a`–`C223d` | note |
## Materialize cross-catalog links — fixture
| Product Idea Gaps row | Related rows in other catalogs | Crosswalk note |
| --- | --- | --- |
| `M-U01` | Engine `MZ-001`; Round 2 `M201` | note |
## Tarantool cross-catalog links — fixture
| Product Idea Gaps row | Related rows in other catalogs | Crosswalk note |
| --- | --- | --- |
| `T-U01` | Engine `TT-024`; Backlog `TR-19a`; Round 2 `T201` | note |
"""
    summary, missing, errors = audit_crosswalk_sources(engine, backlog, round2, crosswalk)
    assert summary == {
        "Engine Ideas": (4, 4),
        "Inspiration Backlog": (3, 3),
        "Inspiration Round 2": (8, 8),
    }
    assert not any(missing.values()) and not errors, (missing, errors)

    wide_crosswalk = """## Materialize cross-catalog links — fixture
| Product Idea Gaps row | Related Engine Ideas rows | Related Backlog rows | Related Round 2 rows | Crosswalk note |
| `M-U01` | `MZ-001` | `TR-19a` | `M201` | Prose-only IDs: Engine `TT-999`, Backlog `TR-99`, and Round 2 `C999`. |
"""
    wide_summary, wide_missing, wide_errors = audit_crosswalk_sources(engine, backlog, round2, wide_crosswalk)
    assert wide_summary == {
        "Engine Ideas": (4, 1),
        "Inspiration Backlog": (3, 1),
        "Inspiration Round 2": (8, 1),
    }
    assert "MZ-001" not in wide_missing["Engine Ideas"]
    assert "TR-19a" not in wide_missing["Inspiration Backlog"]
    assert "M201" not in wide_missing["Inspiration Round 2"]
    assert not wide_errors, wide_errors

    bare = """## Tarantool cross-catalog links — fixture
| Product Idea Gaps row | Related rows in other catalogs | Crosswalk note |
| `T-U32` | `TR-19a` context; `CH-01`–`CH-02`; `TT-024` adjacent; `T072` legacy | Engine `CH-001` |
| `T-U35` | `TR-19a` repeated; Round 2 `C201` | Backlog `TR-99` |
"""
    counts, _, errors = audit_crosswalk_sources(engine, backlog, round2, bare)
    assert not errors and list(counts.values()) == [(4, 1), (3, 3), (8, 1)], (counts, errors)
    inline = bare.splitlines()[:2] + [
        "| `T-U28` | `TT-024` adjacent. Backlog `CH-01` related | none |",
        "",
        "| Other | Details | Evidence |",
        "| Other | `CH-02` | note |",
    ]
    _, missing, errors = audit_crosswalk_sources(engine, backlog, round2, "\n".join(inline))
    assert not errors and missing["Inspiration Backlog"] == ["CH-02", "TR-19a"], missing

    partial = crosswalk.replace("Engine `TT-024`", "Engine `TT-999`, legacy T056")
    summary, missing, errors = audit_crosswalk_sources(engine, backlog, round2, partial)
    assert "TT-024" in missing["Engine Ideas"]
    assert any("TT-999" in error for error in errors)
    assert not any("T056" in error for error in errors), errors
    assert summary["Engine Ideas"] == (4, 3)

    duplicate = round2 + "- [ ] C223b duplicate source ID\n"
    _, _, errors = audit_crosswalk_sources(engine, backlog, duplicate, crosswalk)
    assert any("source repeats IDs: C223b" in error for error in errors), errors

    assert coverage_note() == (
        "Counts above are Product Idea Gaps crosswalk references only; "
        "source-to-source mappings and implementation status are not assessed by these counts."
    )

    owner_table = """| Inspiration Backlog row | Engine Ideas | Round 2 | Owner |
| --- | --- | --- | --- |
| `TR-19a` variant | none | none | implemented |
"""
    _, _, errors = audit_crosswalk_sources(engine, backlog, round2, owner_table)
    assert not errors, errors
    broken = owner_table.replace("implemented", "overlap | implemented")
    _, _, errors = audit_crosswalk_sources(engine, backlog, round2, broken)
    assert any("5 cells" in error for error in errors), errors
    owners = """| `CH-014` cache | adopted |
| `CH-014` cache | reviewed again |
### Engine owner detail: MZ-038 sorted order
Evidence for the arrangement.

| `T245` queue | Engine `TT-048` |
| `CH-014b` | |
"""
    gaps = ["CH-014", "CH-014b", "MZ-038", "TT-048"]
    assert missing_engine_owners(owners, gaps) == ["CH-014b", "TT-048"]
    assert not missing_engine_owners(owners + "| `CH-014b` | queue |\n", ["CH-014b"])
    assert missing_engine_owners("### Engine owner detail: MZ-038 sorted order\n", ["MZ-038"]) == ["MZ-038"]
    assert missing_backlog_owners(owner_table, ["TR-19", "TR-19a"]) == ["TR-19"]
    print("Inspiration crosswalk audit self-test: 12 cases passed")
    return 0


def main() -> int:
    if sys.argv[1:] == ["--self-test"]:
        return run_self_test()
    if sys.argv[1:]:
        print("usage: audit_inspiration_crosswalk.py [--self-test]", file=sys.stderr)
        return 2
    try:
        engine = (ROOT / "ENGINE_IDEAS.md").read_text(encoding="utf-8")
        backlog = (ROOT / "INSPIRATION_BACKLOG.md").read_text(encoding="utf-8")
        round2 = (ROOT / "INSPIRATION_ROUND2.md").read_text(encoding="utf-8")
        crosswalk = (ROOT / "INSPIRATION_CROSSWALK.md").read_text(encoding="utf-8")
    except OSError as error:
        print(f"cannot read inspiration crosswalk input: {error}", file=sys.stderr)
        return 2
    summary, missing, errors = audit_crosswalk_sources(engine, backlog, round2, crosswalk)
    for name, (total, linked) in summary.items():
        print(f"{name}: {linked}/{total} rows referenced by Product Idea Gaps crosswalk")
        if missing[name]:
            print(f"  unreferenced: {', '.join(missing[name])}")
    for catalog, name, check in (
        ("Engine Ideas", "Engine", missing_engine_owners),
        ("Inspiration Backlog", "Backlog", missing_backlog_owners),
    ):
        gaps = missing[catalog]
        absent = check(crosswalk, gaps)
        print(f"Explicit owner records for unlinked {name} IDs: {len(gaps) - len(absent)}/{len(gaps)}")
        if absent:
            errors.append(f"missing {name} owner records: {', '.join(absent)}")
    for error in errors:
        print(f"error: {error}", file=sys.stderr)
    if errors:
        return 1
    print(coverage_note())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
