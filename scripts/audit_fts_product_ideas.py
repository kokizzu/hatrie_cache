#!/usr/bin/env python3
"""Validate the supplementary FTS product idea crosswalk."""

from __future__ import annotations

import re
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
DOCUMENT = ROOT / "FTS_PRODUCT_IDEAS.md"
CROSSWALK_DOCUMENT = ROOT / "INSPIRATION_CROSSWALK.md"
BENCHMARK_DOCUMENT = ROOT / "BENCHMARK.md"
ROW_PREFIX = re.compile(r"^\|\s*FTS-")
IDENTIFIER = re.compile(r"^FTS-\d{3}$")
LINK = re.compile(r"\]\(([^)]+)\)")
CROSSWALK_SECTION = re.compile(
    r"^## FTS primary-catalog deduplication \(FTS-001 through FTS-(\d{3})\)$",
    re.IGNORECASE | re.MULTILINE,
)
CROSSWALK_ROW_PREFIX = re.compile(r"^\|\s*FTS-")
CROSSWALK_IDENTIFIER = re.compile(r"^FTS-\d{3}$")
PRIMARY_CATALOGS = (
    "Product Idea Gaps",
    "Engine Ideas",
    "Inspiration Backlog",
    "Inspiration Round 2",
    "Redpanda Ideas",
)
CROSSWALK_HEADER = (
    "FTS row",
    *PRIMARY_CATALOGS,
    "Current owner, caller, tests, benchmark, and failed attempts",
    "Dedup disposition",
)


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
        "not added to the core 662 row total",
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

    errors.extend(validate_local_links(markdown, document))
    return errors


def validate_local_links(markdown: str, document: Path) -> list[str]:
    errors: list[str] = []
    benchmark_text: str | None = None
    for target in LINK.findall(markdown):
        if target.startswith(("https://", "mailto:")):
            continue
        relative_path, separator, fragment = target.partition("#")
        if not relative_path:
            continue
        resolved = (document.parent / relative_path).resolve()
        if not resolved.is_file():
            errors.append(f"local Markdown link does not resolve: {target}")
            continue
        if separator and resolved == BENCHMARK_DOCUMENT.resolve():
            if benchmark_text is None:
                try:
                    benchmark_text = BENCHMARK_DOCUMENT.read_text(encoding="utf-8")
                except OSError as error:
                    errors.append(f"cannot read {BENCHMARK_DOCUMENT}: {error}")
                    continue
            if f'<a id="{fragment}"></a>' not in benchmark_text:
                errors.append(f"local benchmark anchor does not resolve: {target}")

    return errors


def validate_catalog_crosswalk(markdown: str) -> tuple[list[str], list[str]]:
    errors: list[str] = []
    identifiers: list[str] = []

    section_match = CROSSWALK_SECTION.search(markdown)
    if section_match is None:
        return identifiers, ["missing FTS primary-catalog deduplication section"]
    expected_count = int(section_match.group(1))
    if not 5 <= expected_count <= 999:
        errors.append("FTS crosswalk range must end between FTS-005 and FTS-999")
        expected_count = min(max(expected_count, 1), 999)

    section_end = re.search(r"^##\s", markdown[section_match.end() :], re.MULTILINE)
    section = markdown[section_match.start() :]
    if section_end is not None:
        section = section[: section_match.end() - section_match.start() + section_end.start()]

    for catalog in PRIMARY_CATALOGS:
        if catalog.casefold() not in section.casefold():
            errors.append(f"primary catalog missing from FTS crosswalk: {catalog}")

    header_found = False
    for line_number, line in enumerate(section.splitlines(), 1):
        if line.startswith("| FTS row |"):
            header_found = True
            header_cells = tuple(cell.strip() for cell in line.strip().strip("|").split("|"))
            if header_cells != CROSSWALK_HEADER:
                errors.append(f"FTS crosswalk line {line_number}: unexpected table column order")
            continue
        if not CROSSWALK_ROW_PREFIX.match(line):
            continue
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if len(cells) != 8:
            errors.append(f"FTS crosswalk line {line_number}: expected eight table cells")
            continue
        identifier = cells[0]
        if not CROSSWALK_IDENTIFIER.fullmatch(identifier):
            errors.append(f"FTS crosswalk line {line_number}: malformed identifier {identifier!r}")
            continue
        if any(not cell for cell in cells[1:]):
            errors.append(f"FTS crosswalk line {line_number}: all non-ID cells must be populated")
        identifiers.append(identifier)

    if not header_found:
        errors.append("FTS crosswalk table header is missing")

    expected = [f"FTS-{number:03d}" for number in range(1, expected_count + 1)]
    if len(set(identifiers)) != len(identifiers):
        errors.append("FTS crosswalk identifiers must be unique")
    if identifiers != expected:
        errors.append(f"FTS crosswalk identifiers must cover FTS-001 through FTS-{expected_count:03d} in order")

    errors.extend(validate_local_links(section, CROSSWALK_DOCUMENT))
    return identifiers, errors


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

    valid_crosswalk = """## FTS primary-catalog deduplication (FTS-001 through FTS-005)

| FTS row | Product Idea Gaps | Engine Ideas | Inspiration Backlog | Inspiration Round 2 | Redpanda Ideas | Current owner, caller, tests, benchmark, and failed attempts | Dedup disposition |
| --- | --- | --- | --- | --- | --- | --- | --- |
| FTS-001 | CH-U48; CH-U13 separate | none | CH-25/26 | C222/M216 | none | ranked owner and [gate](BENCHMARK.md#chu48-ranked-full-text) | nested optimization |
| FTS-002 | CH-U48 same index | none | CH-25; TR-30/31 | M218 | none | postings owner and tests | already implemented |
| FTS-003 | CH-U17 | CH-048 | CH-38; TR-26 | none | none | bitmap owner and test | no measured path |
| FTS-004 | CH-U18; T-U55 | CH-002/003 | CH-23; TR-25 | T218 | none | no FTS range API | no direct owner |
| FTS-005 | CH-U48 | TT-022 | TR-58 | T221 | none | bitmap owner and gate | existing lower-bound |
"""
    crosswalk_ids, errors = validate_catalog_crosswalk(valid_crosswalk)
    assert crosswalk_ids == [f"FTS-{number:03d}" for number in range(1, 6)] and not errors

    twenty_nine_row_crosswalk = valid_crosswalk.replace(
        "FTS-001 through FTS-005",
        "FTS-001 through FTS-029",
    ) + """| FTS-006 | CH-U48 | none | CH-25 | none | none | owner | disposition |
| FTS-007 | CH-U13 | none | CH-26 | none | none | owner | disposition |
| FTS-008 | CH-U13 | TT-024 | CH-25/26 | none | none | owner | disposition |
| FTS-009 | CH-U13 | none | CH-051 | none | none | owner | disposition |
| FTS-010 | CH-U13 | TT-024 | CH-25 | none | none | owner | disposition |
| FTS-011 | CH-U17 | CH-048 | CH-06/TR-26 | T221 | none | owner | disposition |
| FTS-012 | CH-U15 | CH-048 | TR-19a | T217 | none | owner | disposition |
| FTS-013 | CH-U15 | CH-048 | none | C216 | RPD-025 | owner | disposition |
| FTS-014 | T-U54 | CH-002 | CH-06 | T218 | none | owner | disposition |
| FTS-015 | T-U23 | CH-045 | TR-53 | T222 | none | owner | disposition |
| FTS-016 | CH-U18 | TT-024 | TR-58 | T218 | none | owner | disposition |
| FTS-017 | CH-U09 | TT-024 | CH-25/26 | C216 | RPD-017 | owner | disposition |
| FTS-018 | CH-U16 | MZ-026 | CH-38 | C216 | none | owner | disposition |
| FTS-019 | CH-U13/48 | TT-024 | CH-25/26 | none | none | owner | disposition |
| FTS-020 | CH-U13 | TT-024 | CH-26 | none | none | owner | disposition |
| FTS-021 | CH-U13/48 | TT-024 | CH-25/26; TR-58 | T218 | none | prefix owner and failed A/A anchors | existing SQL path; no unchanged retry |
| FTS-022 | CH-U18 | TT-024; MZ-038 | CH-25/26; TR-25 | T218 | RPD-019 | source-order tests and benchmark | no measured physical sort |
| FTS-023 | CH-U13/48 | TT-024 | CH-25/26 | none | RPD-017 | single-field tests | semantic change excluded |
| FTS-024 | none | CH-033/035 | CH-20; CH-35 enum | M225/M226 | RPD-030 | [CH-035](BENCHMARK.md#ch-035-remote-shard-pruning) | reuse safe shard pruner |
| FTS-025 | none | CH-020/033 | CH-20 | T202 | RPD-030 | [selector](BENCHMARK.md#read-replica-selection-fast-path) | partial region overlap only |
| FTS-026 | CH-U13/48 | TT-024 | CH-25/26; TR-58 | T218 | none | [prefix baseline](BENCHMARK.md#tt-024-sql-text-token-prefix-lookup) and closed shortcut | preserve explicit mode |
| FTS-027 | CH-U13/48 | TT-024 | CH-25/26 | none | none | token-boundary tests | no separator change |
| FTS-028 | CH-U13/48 | TT-024 | CH-25/26 | none | none | one-field opt-in tests | no global setting |
| FTS-029 | CH-U13; CH-U21/22 adjacent | TT-024; TT-030 DDL | CH-09; CH-25/26; TR-57 | C201/C202 | RPD-001 | [build](BENCHMARK.md#tt-024-text-index-persistence); [C201](BENCHMARK.md#c201-rejected-adaptive-asynchronous-batch-flush) | no FTS batch API |
"""
    twenty_nine_crosswalk_ids, errors = validate_catalog_crosswalk(twenty_nine_row_crosswalk)
    assert twenty_nine_crosswalk_ids == [f"FTS-{number:03d}" for number in range(1, 30)] and not errors

    thirty_row_crosswalk = twenty_nine_row_crosswalk.replace(
        "FTS-001 through FTS-029",
        "FTS-001 through FTS-030",
    ) + "| FTS-030 | CH-U09 adjacent | CH-013 | CH-25 adjacent | C207 | none | owner and evidence | deduplicated |\n"
    thirty_crosswalk_ids, errors = validate_catalog_crosswalk(thirty_row_crosswalk)
    assert thirty_crosswalk_ids == [f"FTS-{number:03d}" for number in range(1, 31)] and not errors

    thirty_one_row_crosswalk = thirty_row_crosswalk.replace(
        "FTS-001 through FTS-030",
        "FTS-001 through FTS-031",
    ) + "| FTS-031 | none | no query AST | CH-25 | none | none | postings token dedup | existing overlap |\n"
    thirty_one_crosswalk_ids, errors = validate_catalog_crosswalk(thirty_one_row_crosswalk)
    assert thirty_one_crosswalk_ids == [f"FTS-{number:03d}" for number in range(1, 32)] and not errors

    thirty_eight_row_crosswalk = thirty_one_row_crosswalk.replace(
        "FTS-001 through FTS-031",
        "FTS-001 through FTS-038",
    )
    for number in range(32, 39):
        thirty_eight_row_crosswalk += (
            f"| FTS-{number:03d} | none | none | none | none | none | source screen | no direct owner |\n"
        )
    thirty_eight_crosswalk_ids, errors = validate_catalog_crosswalk(thirty_eight_row_crosswalk)
    assert thirty_eight_crosswalk_ids == [f"FTS-{number:03d}" for number in range(1, 39)] and not errors

    fifty_five_row_crosswalk = thirty_eight_row_crosswalk.replace(
        "FTS-001 through FTS-038",
        "FTS-001 through FTS-055",
    )
    for number in range(39, 56):
        fifty_five_row_crosswalk += (
            f"| FTS-{number:03d} | none | none | none | none | none | source screen | no direct owner |\n"
        )
    fifty_five_crosswalk_ids, errors = validate_catalog_crosswalk(fifty_five_row_crosswalk)
    assert fifty_five_crosswalk_ids == [f"FTS-{number:03d}" for number in range(1, 56)] and not errors

    fifty_six_row_crosswalk = fifty_five_row_crosswalk.replace(
        "FTS-001 through FTS-055",
        "FTS-001 through FTS-056",
    ) + "| FTS-056 | CH-U16 adjacent | CH-046/048 adjacent | CH-51 | C216 | none | block-local owner absent | conditional |\n"
    fifty_six_crosswalk_ids, errors = validate_catalog_crosswalk(fifty_six_row_crosswalk)
    assert fifty_six_crosswalk_ids == [f"FTS-{number:03d}" for number in range(1, 57)] and not errors

    fifty_seven_row_crosswalk = fifty_six_row_crosswalk.replace(
        "FTS-001 through FTS-056",
        "FTS-001 through FTS-057",
    ) + "| FTS-057 | CH-U48 adjacent | CH-048 adjacent | CH-25/26 adjacent | T218 adjacent | none | segment tie-breaker owner absent | excluded |\n"
    fifty_seven_crosswalk_ids, errors = validate_catalog_crosswalk(fifty_seven_row_crosswalk)
    assert fifty_seven_crosswalk_ids == [f"FTS-{number:03d}" for number in range(1, 58)] and not errors

    missing_crosswalk_row = valid_crosswalk.replace(
        "| FTS-003 | CH-U17 | CH-048 | CH-38; TR-26 | none | none | bitmap owner and test | no measured path |\n",
        "",
    )
    _, errors = validate_catalog_crosswalk(missing_crosswalk_row)
    assert any("cover FTS-001 through FTS-005" in error for error in errors)

    duplicate_crosswalk_row = valid_crosswalk + "| FTS-005 | duplicate | duplicate | duplicate | duplicate | duplicate | duplicate | duplicate |\n"
    _, errors = validate_catalog_crosswalk(duplicate_crosswalk_row)
    assert any("unique" in error for error in errors)

    missing_benchmark_anchor = valid_crosswalk.replace(
        "BENCHMARK.md#chu48-ranked-full-text",
        "BENCHMARK.md#missing-anchor",
        1,
    )
    _, errors = validate_catalog_crosswalk(missing_benchmark_anchor)
    assert any("benchmark anchor does not resolve" in error for error in errors)

    missing_catalog = valid_crosswalk.replace("| Product Idea Gaps |", "| Source ideas |", 1)
    _, errors = validate_catalog_crosswalk(missing_catalog)
    assert any("Product Idea Gaps" in error for error in errors)

    malformed_crosswalk_row = valid_crosswalk + "| FTS-006 | too few cells |\n"
    _, errors = validate_catalog_crosswalk(malformed_crosswalk_row)
    assert any("eight table cells" in error for error in errors)

    primary_scope = (
        "Supplementary seed, not added to the core 662 row total. "
        "No unique eligible count. Tantivy Lucene Elastic Typesense Meilisearch. "
        "docs.rs lucene.apache.org elastic.co typesense.org meilisearch.com\n"
        + "\n".join(
            f"| FTS-{number:03d} | source | pattern | screened |"
            for number in range(1, 21)
        )
    )
    errors = validate_document(primary_scope, ROOT / "FTS_PRODUCT_IDEAS.md")
    assert not errors, errors

    print("FTS idea audit self-test: 15 cases passed")
    return 0


def main() -> int:
    if sys.argv[1:] == ["--self-test"]:
        return run_self_test()
    if sys.argv[1:] == ["--crosswalk-only"]:
        try:
            crosswalk = CROSSWALK_DOCUMENT.read_text(encoding="utf-8")
        except OSError as error:
            print(f"cannot read {CROSSWALK_DOCUMENT}: {error}", file=sys.stderr)
            return 2
        identifiers, errors = validate_catalog_crosswalk(crosswalk)
        if errors:
            for error in errors:
                print(f"error: {error}", file=sys.stderr)
            return 1
        print(f"FTS primary-catalog crosswalk audit: {len(identifiers)} rows mapped")
        return 0
    if sys.argv[1:]:
        print("usage: audit_fts_product_ideas.py [--self-test|--crosswalk-only]", file=sys.stderr)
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
