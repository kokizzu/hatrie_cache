#!/usr/bin/env python3
"""Plan and apply the CP4810 FTS source-inventory documentation update."""

from __future__ import annotations

import argparse
import difflib
import os
import re
import stat
import tempfile
from dataclasses import dataclass
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
OLD_CP4810 = """- [ ] Select the next distinct open Redpanda or leading FTS/Tantivy source
  mechanism from current source listings. Screen transferability, local owner
  and caller, performance evidence, and failed-attempt history before adding
  a source row or proposing implementation; keep closed calibrations
  unchanged."""
PENDING_CP4810 = """- [ ] CP4810 source row prepared: Lucene PR #17191 adds FTS-228 as a held
  internal Roaring container candidate. Hatrie's public snapshot and visitor
  views expose only arrays and bitsets; the PR has no comparative benchmark
  figures, and no matched Hatrie run-container workload exists. No production
  code or candidate timing ran. Baseline Roaring transition/range tests and
  the 227-row catalog gates passed, with zero owned temporary files. Keep the
  item open until the source commit is published and verified."""


FTS_228_ROW = """| FTS-228 | Open Lucene PR [#17191](https://github.com/apache/lucene/pull/17191) adds `RunDocIdSet` per 65,536-document block to store clustered document IDs as range endpoints, alongside sparse short arrays and dense bitsets. It also adds bulk `DocIdStream` construction and a specialized `NotDocIdSet`-to-`FixedBitSet` path. The PR claims lower memory and faster build/output for clustered data but gives no comparative benchmark figures. | Hatrie `RoaringBitmap` is a current shared owner used by `TokenPostingsIndex`, `BitmapIndex`, and SQL bitmaps. Its 16-bit containers use sorted `[]uint16` arrays through 4,096 values and 1,024-word bitsets above that, shrinking at 2,048. Public `RoaringBitmapSnapshot` and `VisitContainers` expose only `array` and `bits` representations. Existing Roaring/bitmap benchmarks do not isolate clustered multi-run containers. | Hold an internal run-container candidate only if test-first parity preserves Add/Remove, duplicate, clone/restore, snapshot, and visitor semantics without adding hot-path materialization. Require stable same-source clustered, fragmented, and random controls before candidate timing. No FTS-228 Hatrie attempt or timing exists. Distinguish FTS-101's array/bitset thresholds and FTS-103's single continuous range. Map the PR's bulk builder to FTS-104/108 and complement-to-bitset path to FTS-105/109; keep their prior dispositions and failed schedules unchanged. |"""
CROSSWALK_228_ROW = """| FTS-228 | No exact Product Idea row; CH-U17 is query-side membership encoding, not clustered posting storage. | TT-022 is the typed Roaring bitmap-index owner, not a run-container layout. | TR-58 optimizes sorted array membership and mutation, not container encoding. | T221 is the same opt-in BITSET membership index, not run storage. | RPD-205/207/208 optimize packed delta bits, not Roaring membership sets. | Open Lucene PR #17191 adds a per-65,536-document-block run representation, plus bulk DocIdStream construction and specialized complement-to-bitset materialization. Its description gives no comparative performance numbers. Hatrie uses `RoaringBitmap` in token postings, `BitmapIndex`, and SQL bitmaps; its public snapshot and visitor contracts expose array/bitset payloads only. Existing tests cover array/bitset transitions and range insertion; current benchmarks do not isolate clustered multiple runs. FTS-101/103/104/105/108 are related but distinct; the PR bulk builder maps to FTS-104/108, and complement materialization to FTS-105/109. No FTS-228 attempt or candidate timing exists. | Hold only a private container candidate after exact behavior/view parity and stable same-source clustered, fragmented, and random controls; no implementation timing yet. |"""
BENCHMARK_SECTION = """## CP4810 source screen: Lucene PR #17191 RoaringDocIdSet run containers — 2026-12-29

Open [Lucene PR #17191](https://github.com/apache/lucene/pull/17191) adds a
`RunDocIdSet` representation for each 65,536-document block. It stores
clustered document IDs as range endpoints, alongside sorted-short arrays and
fixed bitsets. The same PR adds bulk construction from `DocIdStream` and a
specialized `NotDocIdSet.intoBitSet` path. The source description claims lower
memory use and faster build/output for clustered data, but reports no
comparative benchmark numbers. These claims are not Hatrie measurements.

Hatrie has a direct current owner in `hat/hatDataStructure/roaring.go`:
`RoaringBitmap` uses sorted `[]uint16` containers through 4,096 values and
1,024-word dense bitsets above that, shrinking back at 2,048. Token postings,
`BitmapIndex`, and SQL bitmaps use this representation. The public
`RoaringBitmapSnapshot` kind and `VisitContainers` callback expose only array
and bitset payloads. A third exposed representation would change those
contracts; a private run container would need to preserve their exact views
without introducing per-visit materialization on hot paths.

`TestRoaringBitmapFixedBitmapBackingPreservesTransitions` and
`TestFTS104DenseRange` cover existing array/bitset transitions and range
insertion. `BenchmarkRoaringBitmapFixedBitmapBacking`,
`BenchmarkRoaringBitmapContainerRetained50k`, `BenchmarkTR026BitmapBuild`,
and `BenchmarkCH025TokenPostings` do not isolate clustered multi-run
containers. The focused baseline tests passed, but no Hatrie run-container
candidate or benchmark ran.

Keep the run representation held for test-first exact Add/Remove, duplicate,
Clone, snapshot/restore, and visitor parity; then require stable same-source
clustered, fragmented, and random controls before candidate timing. The PR's
bulk builder maps to FTS-104/108, and complement materialization is adjacent
to FTS-105/109. FTS-101's array/bitset thresholds and FTS-103's single
continuous range remain separate. Preserve the FTS-103 snapshot constraint
and FTS-108 failed append calibrations. No FTS-228-specific Hatrie attempt or
candidate timing exists.
"""


@dataclass(frozen=True)
class Edit:
    path: str
    operation: str
    anchor: str
    replacement: str
    old: str = ""
    end_marker: str = ""


def apply_edit(text: str, edit: Edit) -> str:
    if edit.operation == "replace":
        if edit.anchor not in text:
            if edit.replacement in text:
                return text
            raise ValueError(f"missing replacement anchor in {edit.path}: {edit.anchor!r}")
        if text.count(edit.anchor) != 1:
            raise ValueError(f"replacement anchor is not unique in {edit.path}: {edit.anchor!r}")
        return text.replace(edit.anchor, edit.replacement, 1)

    if edit.operation in {"insert-after", "insert-before"}:
        if edit.replacement.rstrip("\n") in text:
            return text
        lines = text.splitlines(keepends=True)
        matches = [idx for idx, line in enumerate(lines) if line.startswith(edit.anchor)]
        if len(matches) != 1:
            raise ValueError(f"line anchor is not unique in {edit.path}: {edit.anchor!r}")
        index = matches[0] + (1 if edit.operation == "insert-after" else 0)
        if index and not lines[index - 1].endswith("\n"):
            lines[index - 1] += "\n"
        lines.insert(index, edit.replacement.rstrip("\n") + "\n")
        return "".join(lines)

    if edit.operation == "line-replace":
        lines = text.splitlines(keepends=True)
        matches = [idx for idx, line in enumerate(lines) if line.startswith(edit.anchor)]
        if len(matches) != 1:
            raise ValueError(f"line anchor is not unique in {edit.path}: {edit.anchor!r}")
        index = matches[0]
        if edit.old not in lines[index]:
            if edit.replacement in lines[index]:
                return text
            raise ValueError(f"line text missing in {edit.path}: {edit.old!r}")
        if lines[index].count(edit.old) != 1:
            raise ValueError(f"line text is not unique in {edit.path}: {edit.old!r}")
        lines[index] = lines[index].replace(edit.old, edit.replacement, 1)
        return "".join(lines)

    if edit.operation == "section-replace":
        start = text.find(edit.anchor)
        if start < 0:
            if edit.replacement in text:
                return text
            raise ValueError(f"section start missing in {edit.path}: {edit.anchor!r}")
        if text.count(edit.anchor) != 1:
            raise ValueError(f"section start is not unique in {edit.path}: {edit.anchor!r}")
        end = text.find(edit.end_marker, start)
        if end < 0:
            raise ValueError(f"section end missing in {edit.path}: {edit.end_marker!r}")
        return text[:start] + edit.replacement.rstrip() + "\n\n" + text[end:]

    if edit.operation == "append":
        if edit.anchor in text:
            return text
        return text.rstrip() + "\n\n" + edit.replacement.rstrip() + "\n"

    raise ValueError(f"unknown edit operation {edit.operation!r}")


def adoption_snapshot(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,060 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 211/211, and supplementary FTS 228/228. It found zero unmapped
IDs, 1,339 source-to-mechanism edges, and 1,065 distinct mechanisms:
586 represented, 245 excluded, 234 held, zero unresolved, and zero
eligible. CP4810 adds FTS-228 for Lucene's clustered Roaring run containers.
Hatrie's current `RoaringBitmap` owner is relevant, but its public snapshot
and visitor APIs expose only array and bitset views, and no matched local
benchmark exists. Keep the mechanism held pending private-representation
parity and stable same-source controls. The ledger-derived eligible count
remains zero. Held rows still require their recorded evidence, controls,
or caller conditions.
See CP4810 in `GOAL_PROGRESS.md`. A complete ID map does not convert a
held mechanism into an eligible optimization."""


def source_edits(snapshot_at: str) -> list[Edit]:
    fts_map_row = "| FTS-228 | " + FTS_228_ROW.split("| FTS-228 | ", 1)[1]
    crosswalk_row = "| FTS-228 | " + CROSSWALK_228_ROW.split("| FTS-228 | ", 1)[1]
    return [
        Edit("FTS_PRODUCT_IDEAS.md", "replace", "Supplementary seed map with 220 patterns reconciled on 2026-12-29.", "Supplementary seed map with 228 patterns reconciled on 2026-12-29."),
        Edit("FTS_PRODUCT_IDEAS.md", "insert-after", "| FTS-227 |", fts_map_row),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "| 227 |", "| 228 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "CP4809 screens PR #3352 under FTS-227.", "CP4809 screens PR #3352 under FTS-227; CP4810 screens Lucene PR #17191 run containers under FTS-228."),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [FTS product map]", "maps 227/227", "maps 228/228"),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "Adding 227 supplementary FTS IDs gives 1059 audited IDs.", "Adding 228 supplementary FTS IDs gives 1060 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "## FTS primary-catalog deduplication (FTS-001 through FTS-227)", "## FTS primary-catalog deduplication (FTS-001 through FTS-228)"),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "| FTS-227 |", crosswalk_row),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| boolean-intersection-scorer-retention | FTS-227 |", "| roaring-run-container | FTS-228 | held | CP4810 | Lucene's per-block RunDocIdSet may fit Hatrie's internal RoaringBitmap owner, but public snapshot/visitor views expose array and bitset payloads only. Hold for exact Add/Remove/clone/restore/view parity and stable clustered, fragmented, and random controls; no local candidate timing exists. |"),
        Edit("BENCHMARK.md", "append", "## CP4810 source screen:", BENCHMARK_SECTION),
        Edit("GOAL_PROGRESS.md", "replace", OLD_CP4810, PENDING_CP4810),
        Edit("TMP_TEST_CLEANUP_20261010.md", "insert-before", "## CP4808 source-inventory validation —", """## CP4810 source-inventory validation — 2026-12-29

- Baseline catalog validators passed before source-document edits: FTS self-test 15, FTS map/crosswalk 227/227, inspiration self-test 12, adoption tests 8, 1,059 IDs, zero unmapped, 1,338 edges, and 1,064 mechanisms (586 represented, 245 excluded, 233 held, zero unresolved, zero eligible). The immediate owned-temp audit returned total 0, `remaining: []`.
- Baseline `make -s -f /home/kyz/.local/opt/agent-tools/Makefile test PKG=./hat/hatDataStructure RUN='^(TestRoaringBitmapFixedBitmapBackingPreservesTransitions|TestFTS104DenseRange)$'` passed; the runner reported 11 tests in 0.73 s. Its immediate owned-temp audit returned total 0, `remaining: []`.
- Post-edit catalog validation pending.
- Lucene PR #17191 is source-only evidence and reports no comparative benchmark figures. No Hatrie run-container code or candidate timing ran; the candidate remains held pending public-view parity and stable matched controls."""),
    ]


def read_text(path: Path) -> str:
    return path.read_bytes().decode("utf-8")


def atomic_write(path: Path, content: bytes, mode: int) -> None:
    fd, temp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    temp_path = Path(temp_name)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(temp_path, mode)
        os.replace(temp_path, path)
        dir_fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    finally:
        if temp_path.exists():
            temp_path.unlink()


def planned_files(snapshot_at: str) -> list[tuple[Path, bytes, bytes, int]]:
    grouped: dict[str, list[Edit]] = {}
    for edit in source_edits(snapshot_at):
        grouped.setdefault(edit.path, []).append(edit)
    result: list[tuple[Path, bytes, bytes, int]] = []
    for relative, edits in grouped.items():
        path = ROOT / relative
        original = path.read_bytes()
        content = original.decode("utf-8")
        for edit in edits:
            content = apply_edit(content, edit)
        if content.encode("utf-8") != original:
            result.append((path, original, content.encode("utf-8"), stat.S_IMODE(path.stat().st_mode)))
    return result


def plan(snapshot_at: str, apply: bool) -> None:
    files = planned_files(snapshot_at)
    if not files:
        print("FTS source update is already applied")
        return
    if not apply:
        for path, before, after, _ in files:
            print(f"--- {path.relative_to(ROOT)} ({len(before)} -> {len(after)} bytes)")
            diff = difflib.unified_diff(
                before.decode("utf-8").splitlines(keepends=True),
                after.decode("utf-8").splitlines(keepends=True),
                fromfile=f"a/{path.relative_to(ROOT)}",
                tofile=f"b/{path.relative_to(ROOT)}",
            )
            for line in diff:
                line = line.rstrip("\n")
                if len(line) > 240:
                    line = f"{line[:237]}... [truncated; {len(line)} chars]"
                print(line)
        return
    completed: list[tuple[Path, bytes, int]] = []
    try:
        for path, before, after, mode in files:
            atomic_write(path, after, mode)
            completed.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(completed):
            atomic_write(path, before, mode)
        raise
    print(f"Applied CP4810 source inventory update to {len(files)} files")


def verify_source_update(snapshot_at: str) -> None:
    pending = planned_files(snapshot_at)
    if pending:
        paths = ", ".join(str(path.relative_to(ROOT)) for path, *_ in pending)
        raise ValueError(f"CP4810 source update is incomplete: {paths}")
    print("CP4810 source inventory update: verified")


def receipt(source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")

    done = (
        f"- [x] {completed_at} ({elapsed}) CP4810 screened Lucene PR #17191's run-container proposal and added FTS-228 as held. Hatrie's current RoaringBitmap owner is relevant, but public snapshot/visitor contracts expose only arrays and bitsets and no matched local benchmark exists. Baseline Roaring transition/range tests passed. The first post-edit adoption gate caught a stale prose total; it was corrected and the full catalog gates passed at 228/228 FTS rows, 1,060 IDs, zero unmapped, 1,339 edges, 1,065 mechanisms (586 represented, 245 excluded, 234 held), and zero eligible. Owned-temp audits were zero. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = ROOT / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4810, done))
    next_item = """## CP4811 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Select the next distinct open Redpanda or leading FTS/Tantivy mechanism; check current source status, local owner/caller, overlap, performance evidence, and failed-attempt history before proposing implementation."""
    if "## CP4811 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = ROOT / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    old = "- Post-edit catalog validation pending."
    new = "- The first post-edit combined catalog command failed in `test_catalog_adoption.AdoptionTests.test_inventory_summary_tracks_all_sources`: the FTS row was updated but the prose total still read 227 IDs/1,059 audited IDs. No code or candidate timing ran; the exact summary line was added to the updater. The rerun passed: FTS self-test 15, FTS map/crosswalk 228/228, inspiration self-test 12, adoption tests 8, 1,060 IDs, zero unmapped, 1,339 edges, and 1,065 mechanisms (586 represented, 245 excluded, 234 held, zero unresolved, zero eligible). `git diff --check` passed. Immediate owned-temp audit returned total 0, `remaining: []`."
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "replace", old, new))

    changed = [(goal_path, goal_text), (cleanup_path, cleanup_text)]
    originals = [(path, path.read_bytes(), stat.S_IMODE(path.stat().st_mode)) for path, _ in changed]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for (path, content), (_, before, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append((path, before, mode))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4810 publication receipt and final validation")


def self_test() -> None:
    sample = "before\n| FTS-227 | old row\nafter\n"
    edit = Edit("fixture.md", "insert-after", "| FTS-227 |", "| FTS-228 | new row |")
    changed = apply_edit(sample, edit)
    if changed != "before\n| FTS-227 | old row\n| FTS-228 | new row |\nafter\n":
        raise AssertionError("insert-after self-test failed")
    if apply_edit(changed, edit) != changed:
        raise AssertionError("idempotent insert self-test failed")
    replace_edit = Edit("fixture.md", "replace", "old row", "new row")
    replaced = apply_edit(sample, replace_edit)
    if "old row" in replaced or apply_edit(replaced, replace_edit) != replaced:
        raise AssertionError("replace self-test failed")
    with tempfile.TemporaryDirectory(prefix="hatrie-fts-source-update-test-") as scratch:
        path = Path(scratch) / "fixture.md"
        atomic_write(path, changed.encode("utf-8"), 0o600)
        if read_text(path) != changed or stat.S_IMODE(path.stat().st_mode) != 0o600:
            raise AssertionError("atomic-write self-test failed")
    print("FTS source update helper self-test: passed")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", nargs="?", choices=("plan", "apply", "verify", "receipt"))
    parser.add_argument("--snapshot-at", default="")
    parser.add_argument("--source-commit", default="")
    parser.add_argument("--completed-at", default="")
    parser.add_argument("--elapsed", default="")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    if args.self_test:
        self_test()
        return 0
    if args.stage == "receipt":
        receipt(args.source_commit, args.completed_at, args.elapsed)
        return 0
    if not args.snapshot_at or not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", args.snapshot_at):
        parser.error("--snapshot-at must be 2026-12-29 HH:MM in Asia/Singapore")
    if args.stage == "plan":
        plan(args.snapshot_at, False)
    elif args.stage == "apply":
        plan(args.snapshot_at, True)
    elif args.stage == "verify":
        verify_source_update(args.snapshot_at)
    else:
        parser.error("a stage is required")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
