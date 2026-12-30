#!/usr/bin/env python3
"""Plan, apply, verify, and receipt a reviewed Redpanda source screen."""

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


@dataclass(frozen=True)
class Edit:
    path: str
    operation: str
    anchor: str
    replacement: str
    old: str = ""
    end_marker: str = ""


OLD_CP4832 = """## CP4832 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
PENDING_CP4832 = """## CP4832 — Redpanda PR #31672 ENA IRQ queue-index screen

- [ ] Screened open, non-draft Redpanda PR #31672 and added excluded RPD-213 for ENA IRQ queue-index parsing in `rpk tune net`. It changes the queue regex to accept both `-TxRx-N` and `-Tx-Rx-N`, fixing parsed queue order for ENA names with reversed IRQ numbers. The PR reports one focused upstream test command and diff check passing, but no comparative performance result. Hatrie has no `rpk` host tuner, `ethtool` control, IRQ/RPS discovery, or caller that owns NIC queue ordering. RPD-212 is adjacent in the same host-tuning area but fixes generated-script side effects, a different code path. No exact Hatrie attempt or candidate timing exists. Exclude the host-configuration correctness fix from behavior-preserving Hatrie optimization work; no Hatrie code or behavior changed. Catalog validation and publication are pending."""
RPD_213_ROW = """| RPD-213 | Open, non-draft Redpanda PR [#31672](https://github.com/redpanda-data/redpanda/pull/31672), updated 2026-09-27 22:37 UTC, fixes ENA fast-path IRQ names such as `ens5-Tx-Rx-1`: the existing detection accepted them, but queue extraction accepted only `-TxRx-N` and returned `MaxInt`. It changes the extraction pattern to `-Tx-?Rx-(\\d+)` and adds a reversed-IRQ-order regression proving parsed queue indexes 0 and 1. The author reports `go test ./pkg/tuners/network -count=1` and `git diff --check` passing; no comparative performance measurement is supplied. | Hatrie has no `rpk` host tuner, `ethtool` interface, IRQ/RPS discovery, or NIC queue-ordering owner. `HTTPReplicator` and peer transports issue application network requests but do not inspect or configure host interrupt queues. No non-test caller for host IRQ selection exists. | Exclude as a host-tuning correctness fix outside Hatrie's behavior-preserving optimization scope. RPD-212 is adjacent but changes generated-script side effects, not IRQ-name parsing. No exact Hatrie implementation attempt or candidate timing exists. |"""
ADOPTION_RPD_213 = """| ena-irq-queue-index-parsing | RPD-213 | excluded | CP4832 | Redpanda #31672 accepts ENA `-Tx-Rx-N` names when parsing IRQ queue indexes. Hatrie has no host IRQ/RPS tuner or caller; RPD-212's generated-script side-effect fix is adjacent but distinct. No Hatrie performance result or exact attempt exists. |"""
BENCHMARK_CP4832 = """## CP4832 source screen: Redpanda PR #31672 ENA IRQ queue parsing — 2026-12-29

Open, non-draft [Redpanda PR #31672](https://github.com/redpanda-data/redpanda/pull/31672)
accepts ENA interrupt names in the `-Tx-Rx-N` form when extracting a queue
index. The previous expression recognized only `-TxRx-N`, so matching ENA
IRQs fell through to `MaxInt` and could be ordered after the intended queues.
The PR adds a regression case whose IRQ numbers are reversed from queue
indexes. Its description reports `go test ./pkg/tuners/network -count=1` and
`git diff --check` passing; no comparative performance result is reported.

Hatrie has no `rpk` host tuner, `ethtool` API, IRQ/RPS discovery, or NIC queue
ordering caller. `HTTPReplicator` and peer transports make application network
requests without inspecting host interrupt topology. RPD-212 is nearby in the
same Redpanda tuning subsystem, but it prevents live NIC mutation while
rendering `--output-script`; IRQ-name parsing is a separate correctness path.
No RPD-213-specific Hatrie attempt or candidate timing exists.

Exclude this host-configuration fix from Hatrie's behavior-preserving
optimization scope. No Hatrie code, contract, test, or benchmark changed.
"""
CP4832_CLEANUP_PENDING = """## CP4832 source-inventory validation — 2026-12-29

- Baseline `make -s test-redpanda-ideas-audit` passed 9 cases and `make -s verify-redpanda-ideas` passed at 212 rows. Immediate owned-temp audits returned total 0; no `/tmp/hatrie-rpd-source-*` directory remained.
- The first updater-helper check stopped at a Python syntax error in the plan diff printer (missing closing parenthesis); no catalog document was applied. The scratch audit returned total 0, and the corrected helper's passing self-test is recorded below.
- The next self-test failed because its receipt assertion used lowercase `source commit` while the receipt writes `Source commit`; the temporary fixture was removed. The assertion was corrected and its rerun must pass before applying the catalog update.
- The first source-plan run found that the reusable edit helper lacked the `append` operation used for `BENCHMARK.md`; no document was written and the owned-temp audit remained empty. The helper was extended to handle append idempotently; rerun the plan before apply.
- The next source-plan run stopped before writing because append handling incorrectly required an existing unique anchor for a new benchmark section. No document was written and the owned-temp audit remained empty; append is now idempotent by section content and the helper self-test covers it.
- The following plan preview stopped before writing because `insert-before` was used for the cleanup receipt but was not implemented. The helper now supports it with a focused self-test; the owned-temp audit was empty.
- Review of the first complete preview caught a crosswalk insertion that repeated the existing CP4822 paragraph. The insertion was narrowed to the new CP4832 paragraph before any apply; a helper assertion now guards against repeating CP4822.
- The first duplicate-guard self-test was overbroad and rejected a legitimate CP4822 reference in the inventory summary. It is narrowed to the inserted paragraph; the failed check wrote no project documents and its temp audit was empty.
- Post-apply verification found that the Redpanda summary replacement contains its old text as a prefix, so the helper would append the suffix again on a later plan. The six-file apply itself wrote one correct suffix; no second apply occurred. The replace helper now checks the full replacement first, with a regression assertion for repeat application.
- Follow-up preview showed the cleanup edit would insert a second CP4832 block because its first apply already landed. The edit now replaces the existing CP4832 section in place; no second apply occurred.
- The Redpanda map validator rejected the applied map because its first `rows total` declaration still said 212. The CP4822 count remains a historical checkpoint, and CP4832 will provide the current 213-row declaration; no code or behavior is affected.
- Verification after the count fix found the main summary edit still anchored to the old 212-row wording. The current summary is correct; the updater anchor has now been aligned to that exact current text and verification is pending.
- Catalog-adoption tests then found that the global source-total sentence had not been incremented for RPD-213. The source-ID audit expects 833 gross rows, 834 IDs with CH-014b, and 1,073 audited IDs with FTS; these will be updated in the crosswalk summary.
- The first global-total update plan used an anchor that ignored the existing Markdown line break, so it stopped before writing. The anchor now matches the exact two-line text; its owned-temp audit was empty.
- Redpanda PR #31672 is open and non-draft, updated 2026-09-27 22:37 UTC. Its author reports the focused network-tuner unit test and diff check passing; the patch adds no comparative performance data.
- Hatrie has no host IRQ/RPS tuner or NIC queue-ordering caller. RPD-212 is a distinct generated-script side-effect fix in the same upstream subsystem. No local candidate test or timing was run.
- Catalog validation and publication are pending. Existing ignored local helpers, recovery evidence, and generated Svelte paths remain preserved under their verified ignore rules; no unrelated dirty path is included."""


def adoption_snapshot(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,073 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 213/213, and supplementary FTS 239/239. It found zero unmapped
IDs, 1,352 source-to-mechanism edges, and 1,078 distinct mechanisms:
588 represented, 255 excluded, 235 held, zero unresolved, and zero
eligible. CP4832 adds excluded RPD-213 for ENA IRQ queue-index parsing in
Redpanda's `rpk tune net`. The source fixes an ENA name-recognition bug but
reports no comparative performance result. Hatrie has no host IRQ/RPS tuner
or NIC queue-ordering owner. RPD-212 concerns side effects while generating
a host script and remains a distinct adjacent issue. The ledger-derived
eligible count remains zero. See CP4832 in `GOAL_PROGRESS.md`. A complete ID
map does not make a source mechanism behavior-preserving or eligible."""


def apply_edit(text: str, edit: Edit) -> str:
    if edit.operation == "replace":
        if edit.replacement in text:
            return text
        if edit.anchor not in text:
            raise ValueError(f"missing anchor in {edit.path}: {edit.anchor!r}")
        if text.count(edit.anchor) != 1:
            raise ValueError(f"anchor is not unique in {edit.path}: {edit.anchor!r}")
        return text.replace(edit.anchor, edit.replacement, 1)
    if edit.operation == "append":
        if edit.replacement.rstrip("\n") in text:
            return text
        return text.rstrip("\n") + "\n\n" + edit.replacement.rstrip("\n") + "\n"
    lines = text.splitlines(keepends=True)
    matches = [idx for idx, line in enumerate(lines) if line.startswith(edit.anchor)]
    if edit.operation in {"insert-before", "insert-after"}:
        if edit.replacement.rstrip("\n") in text:
            return text
        if len(matches) != 1:
            raise ValueError(f"line anchor is not unique in {edit.path}: {edit.anchor!r}")
        index = matches[0] + (1 if edit.operation == "insert-after" else 0)
        lines.insert(index, edit.replacement.rstrip("\n") + "\n")
        return "".join(lines)
    if edit.operation == "line-replace":
        if len(matches) != 1:
            raise ValueError(f"line anchor is not unique in {edit.path}: {edit.anchor!r}")
        line = lines[matches[0]]
        old_count = line.count(edit.old)
        if edit.replacement in line and (
            old_count == 0 or (old_count == 1 and edit.old in edit.replacement)
        ):
            return text
        if old_count != 1:
            raise ValueError(f"line text is not unique in {edit.path}: {edit.old!r}")
        lines[matches[0]] = line.replace(edit.old, edit.replacement, 1)
        return "".join(lines)
    if edit.operation == "section-upsert":
        if edit.replacement.rstrip("\n") in text:
            return text
        if matches:
            return apply_edit(
                text,
                Edit(edit.path, "section-replace", edit.anchor, edit.replacement, end_marker=edit.end_marker),
            )
        end = [idx for idx, line in enumerate(lines) if line.startswith(edit.end_marker)]
        if len(end) != 1:
            raise ValueError(f"section insertion anchor is not unique in {edit.path}: {edit.end_marker!r}")
        return "".join(lines[: end[0]]) + edit.replacement.rstrip("\n") + "\n\n" + "".join(lines[end[0] :])
    if edit.operation == "section-replace":
        if edit.replacement.rstrip("\n") in text:
            return text
        end = [idx for idx, line in enumerate(lines) if line.startswith(edit.end_marker)]
        if len(matches) != 1 or len(end) != 1 or end[0] <= matches[0]:
            raise ValueError(f"section anchors are invalid in {edit.path}")
        return "".join(lines[: matches[0]]) + edit.replacement.rstrip("\n") + "\n\n" + "".join(lines[end[0] :])
    raise ValueError(f"unsupported operation: {edit.operation}")


def source_edits_cp4853(snapshot_at: str, include_progress: bool = True) -> list[Edit]:
    rpd002_old = "Size a bounded in-flight window for high-latency object-store work using measured latency and throughput. " + RPD_002_CP4853_SOURCE
    crosswalk_old = """- `RPD-002`'s prefetch portion is the same owner and evidence as RPD-024, so it
  is not counted as a second generic read-window candidate. Its upload/backup
  owners are now identified, but there is no non-test in-repo caller, remote-
  latency benchmark, or queue-depth profile. `ObjectStoreTarget.Backup` sorts
  all paths, uploads sequentially, and writes its manifest only after payloads
  succeed. `UploadRemotePartMultipart` persists each successful part in order.
  Parallelizing either path could change partial remote side effects, error
  order, persistence order, or resume boundaries. Park this residual under the
  current no-contract/no-behavior-change scope; do not retry a concurrency
  window unchanged. Reopen only with a named caller and workload evidence for a
  behavior-preserving optimization."""
    crosswalk_summary_old = "CP4852 adds represented FTS-253 for Tantivy PR #3077's whole-column aggregate metadata path, already present in Hatrie's SQL executor; `verify-fts-catalog-crosswalk` maps 253/253 across the four core catalogs and Redpanda."
    crosswalk_summary_new = "CP4852 adds represented FTS-253 for Tantivy PR #3077's whole-column aggregate metadata path, already present in Hatrie's SQL executor; CP4853 refreshes existing RPD-002 with Redpanda PR #31615's bounded Iceberg I/O evidence and adds no ID; `verify-fts-catalog-crosswalk` maps 253/253 across the four core catalogs and Redpanda."
    redpanda_crosswalk_old = "CP4832 screens ENA IRQ queue-index parsing under RPD-213."
    redpanda_crosswalk_new = redpanda_crosswalk_old + " CP4853 refreshes RPD-002 with Redpanda PR #31615's bounded Iceberg I/O evidence; no ID is added."
    redpanda_summary_old = "CP4832 adds RPD-213 for ENA IRQ queue-index parsing, bringing\nthe inventory to 213 rows total; it is a host-tuning correctness fix without a\nmatching Hatrie owner or comparative performance result."
    redpanda_summary_new = redpanda_summary_old + " CP4853 refreshes RPD-002 with PR #31615's Iceberg I/O evidence; no source ID is added."
    edits = [
        Edit("REDPANDA_IDEAS.md", "line-replace", "| RPD-002 |", RPD_002_CP4853_SOURCE, old=rpd002_old),
        Edit("REDPANDA_IDEAS.md", "replace", redpanda_summary_old, redpanda_summary_new),
        Edit("INSPIRATION_CROSSWALK.md", "replace", crosswalk_old, RPD_002_CP4853_CROSSWALK),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [Redpanda Ideas]", redpanda_crosswalk_new, old=redpanda_crosswalk_old),
        Edit("INSPIRATION_CROSSWALK.md", "replace", crosswalk_summary_old, crosswalk_summary_new),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4853(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "line-replace", "| remote-prefetch-window |", "CP4853 | One explicit bounded Prefetch path; #31615's eight-way manifest downloads map to this existing read owner. Raising defaults changes loader traffic.", old="CP3116/CP4853 | One explicit bounded Prefetch path; #31615's eight-way manifest downloads map to this existing read owner. Raising defaults changes loader traffic."),
        Edit("CATALOG_ADOPTION.md", "line-replace", "| parallel-backup-objects |", "CP4853 | #31615's parallel partition-writer finish/uploads repeat the held backup residual; Hatrie has no non-test upload caller or remote-latency baseline, and fanout could change error order or leave extra objects before manifest publication.", old="CP3116/CP4853 | #31615's parallel partition-writer finish/uploads repeat the held backup residual; Hatrie has no non-test upload caller or remote-latency baseline, and fanout could change error order or leave extra objects before manifest publication."),
        Edit("BENCHMARK.md", "append", "## CP4853 source screen:", BENCHMARK_CP4853),
    ]
    if include_progress:
        edits.extend(
            [
                Edit("GOAL_PROGRESS.md", "replace", OLD_CP4853, PENDING_CP4853),
                Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4853 source-inventory validation — 2026-12-30", CP4853_CLEANUP_PENDING, end_marker="## CP4852 source-inventory validation — 2026-12-30"),
            ]
        )
    return edits


def source_edits_cp4856(snapshot_at: str, include_progress: bool = True) -> list[Edit]:
    summary_old = (
        "CP4832 adds RPD-213 for ENA IRQ queue-index parsing, bringing\n"
        "the inventory to 213 rows at that checkpoint; it is a host-tuning correctness fix without a\n"
        "matching Hatrie owner or comparative performance result. CP4853 refreshes RPD-002 "
        "with PR #31615's Iceberg I/O evidence; no source ID is added."
    )
    summary_new = summary_old + " CP4856 adds RPD-214 for PR #30236's streamed segment-index materialization, bringing the inventory to 214 rows total; Hatrie's existing snapshot reader already streams and bounds records."
    redpanda_crosswalk_old = "CP4853 refreshes RPD-002 with Redpanda PR #31615's bounded Iceberg I/O evidence; no ID is added."
    redpanda_crosswalk_new = redpanda_crosswalk_old + " CP4856 screens PR #30236 under represented RPD-214; its streamed read maps to existing TT-007 snapshot restore, adding one ID but no mechanism."
    old_totals = (
        "The primary gross total is 833 rows. Including CH-014b gives 834 IDs.\n"
        "Adding 255 supplementary FTS IDs gives 1089 audited IDs."
    )
    new_totals = (
        "The primary gross total is 834 rows. Including CH-014b gives 835 IDs.\n"
        "Adding 255 supplementary FTS IDs gives 1090 audited IDs."
    )
    cp4856_crosswalk = """CP4856 screens merged Redpanda PR #30236, which replaced a bulk segment-index read with `make_file_input_stream` and `read_iobuf_exactly()` to avoid contiguous allocation failure on large or damaged index files. Hatrie's `LoadSnapshotWithMetadata` path already reads through `scanSnapshotIntoRestoreStage` and `scanSnapshotFileReader`, using a buffered reader and bounded per-record decode. `JoinCommandJournalSnapshot` is the current journal-join caller. Map the broad streaming materialization mechanism to represented TT-007; RPD-120's unreadable-index rebuild is a different error-recovery behavior. The PR reports no comparative timing. The closed raw-byte JSON serialization A/A has a different owner and is not retried or reused as evidence."""
    edits = [
        Edit("REDPANDA_IDEAS.md", "line-replace", "the inventory to 213 rows", "the inventory to 213 rows at that checkpoint;", old="the inventory to 213 rows total;"),
        Edit("REDPANDA_IDEAS.md", "replace", summary_old, summary_new),
        Edit("REDPANDA_IDEAS.md", "insert-after", "| RPD-213 |", RPD_214_ROW),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [Redpanda Ideas]", "| 214 |", old="| 213 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [Redpanda Ideas]", redpanda_crosswalk_new, old=redpanda_crosswalk_old),
        Edit("INSPIRATION_CROSSWALK.md", "replace", old_totals, new_totals),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "measurement; RPD-213 is excluded without a local attempt or candidate timing.", cp4856_crosswalk),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot_cp4856(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "line-replace", "| snapshot-wal-join |", ADOPTION_RPD_214, old="| snapshot-wal-join | TT-007 | represented | CP4254 | JoinCommandJournalSnapshot validates the snapshot before replay. |"),
        Edit("BENCHMARK.md", "append", "## CP4856 source screen:", BENCHMARK_CP4856),
    ]
    if include_progress:
        edits.extend(
            [
                Edit("GOAL_PROGRESS.md", "replace", OLD_CP4856, PENDING_CP4856),
                Edit("TMP_TEST_CLEANUP_20261010.md", "section-upsert", "## CP4856 source-inventory validation — 2026-12-30", CP4856_CLEANUP_PENDING, end_marker="## CP4855 source-inventory validation — 2026-12-30"),
            ]
        )
    return edits


def source_edits(snapshot_at: str, include_progress: bool = True, screen: str = "cp4832") -> list[Edit]:
    if screen == "cp4853":
        return source_edits_cp4853(snapshot_at, include_progress)
    if screen == "cp4856":
        return source_edits_cp4856(snapshot_at, include_progress)
    if screen != "cp4832":
        raise ValueError(f"unknown Redpanda source screen {screen!r}")
    summary_old = "CP4822 screens rpk --output-script NIC channel mutation under RPD-212."
    summary_new = summary_old + " CP4832 screens ENA IRQ queue-index parsing under RPD-213."
    section_new = (
        "CP4832 screens Redpanda PR #31672's ENA `-Tx-Rx-N` queue-index parsing. It is\n"
        "a separate correctness bug from RPD-212's generated-script side effect. Hatrie\n"
        "has no host IRQ/RPS tuning owner or caller, and the source reports no performance\n"
        "measurement; RPD-213 is excluded without a local attempt or candidate timing."
    )
    exclusion_old = "`RPD-209`, `RPD-212`."
    exclusion_new = "`RPD-209`, `RPD-212`, `RPD-213`."
    redpanda_old = (
        "CP4822 adds RPD-212 for safe `rpk --output-script` NIC tuning, bringing the\n"
        "inventory to 212 rows at that checkpoint. The source is a host-tuning correctness fix, not\n"
        "a Hatrie performance candidate."
    )
    redpanda_new = (
        redpanda_old + " CP4832 adds RPD-213 for ENA IRQ queue-index parsing, bringing\n"
        "the inventory to 213 rows total; it is a host-tuning correctness fix without a\n"
        "matching Hatrie owner or comparative performance result."
    )
    edits = [
        Edit("REDPANDA_IDEAS.md", "replace", redpanda_old, redpanda_new),
        Edit("REDPANDA_IDEAS.md", "insert-after", "| RPD-212 |", RPD_213_ROW),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [Redpanda Ideas]", "| 213 |", old="| 212 |"),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "| [Redpanda Ideas]", summary_new, old=summary_old),
        Edit("INSPIRATION_CROSSWALK.md", "replace", "The primary gross total is 832 rows. Including CH-014b gives 833 IDs.\nAdding 239 supplementary FTS IDs gives 1072 audited IDs.", "The primary gross total is 833 rows. Including CH-014b gives 834 IDs.\nAdding 239 supplementary FTS IDs gives 1073 audited IDs."),
        Edit("INSPIRATION_CROSSWALK.md", "insert-after", "CP4171, so that mapping was not repeated and no duplicate ID was added.", section_new),
        Edit("INSPIRATION_CROSSWALK.md", "line-replace", "- Excluded from the current contract or default behavior:", exclusion_new, old=exclusion_old),
        Edit("CATALOG_ADOPTION.md", "section-replace", "## Current audit snapshot — ", adoption_snapshot(snapshot_at), end_marker="| Mechanism | Source IDs | State | Evidence | Disposition |"),
        Edit("CATALOG_ADOPTION.md", "insert-after", "| host-tuner-script-isolation |", ADOPTION_RPD_213),
        Edit("BENCHMARK.md", "append", "## CP4832 source screen:", BENCHMARK_CP4832),
    ]
    if include_progress:
        edits.extend(
            [
                Edit("GOAL_PROGRESS.md", "replace", OLD_CP4832, PENDING_CP4832),
                Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4832 source-inventory validation — 2026-12-29", CP4832_CLEANUP_PENDING, end_marker="## CP4831 source-inventory validation — 2026-12-29"),
            ]
        )
    return edits


def read_text(path: Path) -> str:
    return path.read_bytes().decode("utf-8")


def atomic_write(path: Path, content: bytes, mode: int) -> None:
    fd, temp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    temp_path = Path(temp_name)
    try:
        os.fchmod(fd, mode)
        with os.fdopen(fd, "wb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp_path, path)
    except Exception:
        try:
            os.close(fd)
        except OSError:
            pass
        temp_path.unlink(missing_ok=True)
        raise


def planned_files(root: Path, snapshot_at: str, include_progress: bool = True, screen: str = "cp4832") -> list[tuple[Path, bytes, bytes, int]]:
    grouped: dict[str, list[Edit]] = {}
    for edit in source_edits(snapshot_at, include_progress, screen):
        grouped.setdefault(edit.path, []).append(edit)
    result = []
    for relative, edits in grouped.items():
        path = root / relative
        original = path.read_bytes()
        changed = original.decode("utf-8")
        for edit in edits:
            changed = apply_edit(changed, edit)
        updated = changed.encode("utf-8")
        if updated != original:
            result.append((path, original, updated, stat.S_IMODE(path.stat().st_mode)))
    return result


def has_receipt(root: Path, screen: str = "cp4832") -> bool:
    goal_text = read_text(root / "GOAL_PROGRESS.md")
    if screen == "cp4853":
        return "## CP4853 — Redpanda PR #31615 bounded Iceberg I/O screen" in goal_text and "- [x] 2026-12-30" in goal_text
    if screen == "cp4856":
        return "## CP4856 — Redpanda PR #30236 streamed segment-index screen" in goal_text and "- [x] 2026-12-30" in goal_text
    return "## CP4832 — Redpanda PR #31672 ENA IRQ queue-index screen" in goal_text and "- [x] 2026-12-29" in goal_text


def format_diff(path: Path, old: bytes, new: bytes, root: Path) -> str:
    relative = str(path.relative_to(root))
    return "".join(
        difflib.unified_diff(
            old.decode().splitlines(True),
            new.decode().splitlines(True),
            fromfile="a/" + relative,
            tofile="b/" + relative,
        )
    )


def run_stage(stage: str, snapshot_at: str, root: Path = ROOT, screen: str = "cp4832") -> None:
    include_progress = not (stage == "verify" and has_receipt(root, screen))
    changes = planned_files(root, snapshot_at, include_progress, screen)
    if stage == "verify":
        if changes:
            raise SystemExit(f"RPD source update is not verified: {len(changes)} file(s) differ")
        print(f"{screen.upper()} Redpanda source inventory update: verified")
        return
    if stage == "plan":
        for path, old, new, _ in changes:
            print(f"--- {path.relative_to(root)} ({len(old)} -> {len(new)} bytes)")
            print(format_diff(path, old, new, root), end="")
        print(f"{screen.upper()} plan: {len(changes)} file(s) would change")
        return
    if stage != "apply":
        raise ValueError(f"unknown stage {stage}")
    originals = [(path, path.read_bytes(), mode) for path, _, _, mode in changes]
    written: list[tuple[Path, bytes, int]] = []
    try:
        for path, _, updated, mode in changes:
            atomic_write(path, updated, mode)
            written.append(next(item for item in originals if item[0] == path))
    except Exception:
        for path, content, mode in reversed(written):
            atomic_write(path, content, mode)
        raise
    print(f"Applied {screen.upper()} source inventory update to {len(changes)} files")


def record_receipt(root: Path, source_commit: str, completed_at: str, elapsed: str, screen: str = "cp4832") -> None:
    if screen == "cp4853":
        record_receipt_cp4853(root, source_commit, completed_at, elapsed)
        return
    if screen == "cp4856":
        record_receipt_cp4856(root, source_commit, completed_at, elapsed)
        return
    if screen != "cp4832":
        raise ValueError(f"unknown Redpanda source screen {screen!r}")
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-29 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")
    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4832 — Redpanda PR #31672 ENA IRQ queue-index screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open, non-draft Redpanda PR #31672 and added excluded RPD-213 for ENA IRQ queue-index parsing in `rpk tune net`. It accepts `-Tx-Rx-N` as well as `-TxRx-N`, fixing queue ordering for ENA names; upstream reports the focused network-tuner test and diff check passing, with no comparative performance data. Hatrie has no host IRQ/RPS tuner, `ethtool` control, or NIC queue-ordering owner. RPD-212 is a different generated-script side-effect fix in the same host-tuning area. No exact Hatrie attempt or candidate timing exists. The catalog has 1,073 unique IDs, zero unmapped, 1,352 edges, and 1,078 mechanisms (588 represented, 255 excluded, 235 held), zero unresolved, and zero eligible. No Hatrie code or behavior changed. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = root / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        if PENDING_CP4832 in goal_text:
            goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4832, done))
        else:
            goal_text = apply_edit(
                goal_text,
                Edit(
                    "GOAL_PROGRESS.md",
                    "section-replace",
                    "## CP4832 — Redpanda PR #31672 ENA IRQ queue-index screen",
                    done,
                    end_marker="## CP4833 — next distinct Redpanda or FTS/Tantivy source screen",
                ),
            )
    next_item = """## CP4833 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4833 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = root / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = f"""## CP4832 source-inventory validation — 2026-12-29

- The baseline Redpanda audit self-test passed 9 cases and the map validator passed at 212 rows. Updater bring-up found and corrected a syntax error in its plan printer, a receipt assertion capitalization mismatch, missing append support, an append implementation that incorrectly required a pre-existing heading, and missing `insert-before` support. Each failed run stopped before catalog edits; owned-temp audits stayed empty. Preview review also caught and removed a duplicate CP4822 paragraph before apply. A first duplicate-guard assertion was overbroad and falsely rejected a legitimate summary reference; it was narrowed before apply. Post-apply verification found a non-idempotent replace whose new text contains the old text as a prefix; the helper now recognizes the already-applied full replacement and no second apply was performed. Follow-up preview found that the cleanup note would be duplicated; its edit was changed to replace the CP4832 section in place. A code review fixed the diff formatter before it ran. The updater self-test covers receipt, diff formatting, idempotent replace and row insertion, append, insertion before an anchor, section replacement, and duplicate protection.
- The CP4832 updater self-test, Redpanda map, adoption ledger, inspiration crosswalk, and benchmark Markdown checks passed; immediate owned-temp audits returned total 0 and no `hatrie-rpd-source-*` directories remained.
- The first updater verify after the receipt treated the finished progress and cleanup sections as pending and stopped before writing. Verification now excludes only those receipt-mutated checkpoint sections after a completed receipt and still checks every catalog file; a self-test covers this state.
- Refreshing the receipt timestamp then found the recorder could not replace an already-complete CP4832 block. It now updates the existing section through its CP4833 boundary; repeated receipt recording is covered by the self-test.
- The first receipt-aware self-test found the progress edit was still present in the catalog-only edit list. It was removed from that list so completed-receipt verification can leave both checkpoint sections untouched.
- The first Redpanda map validation rejected the stale 212-row declaration. The document now distinguishes that CP4822 historical checkpoint from CP4832's current 213-row total.
- A verification pass after that count update exposed the updater's stale summary anchor. The current text is aligned to the final count wording, and the updater now uses that canonical text for idempotent verification.
- Catalog-adoption tests initially rejected stale gross source totals. The crosswalk summary now distinguishes 833 gross rows, 834 IDs with CH-014b, and 1,073 total IDs with supplementary FTS.
- The first global-total preview stopped on the Markdown line break; no files were changed by that attempt. The update uses an exact two-line anchor now.
- PR #31672's source reports a unit test for reversed ENA IRQ order and `git diff --check`; no comparative timing is supplied. Hatrie has no host IRQ/RPS or NIC queue-ordering owner. RPD-212 is an adjacent generated-script issue, not a duplicate. No Hatrie implementation, test, or candidate timing ran.
- Tracked and nonignored paths were clean at preflight; existing ignored local recovery helpers/evidence and generated Svelte paths remain preserved. Source commit {source_commit} is verified on `origin/master` with zero ahead/behind; CP4832 is complete and CP4833 remains open."""
    cleanup_text = apply_edit(cleanup_text, Edit("TMP_TEST_CLEANUP_20261010.md", "section-replace", "## CP4832 source-inventory validation — 2026-12-29", cleanup_done, end_marker="## CP4831 source-inventory validation — 2026-12-29"))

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
    print("Recorded CP4832 publication receipt and final validation")

OLD_CP4853 = """## CP4853 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
PENDING_CP4853 = """## CP4853 — Redpanda PR #31615 bounded Iceberg I/O screen

- [ ] Screened open, non-draft Redpanda PR #31615 at head `194c148d4687933c9e82b2a765342c78857b5610` and refreshed existing RPD-002 rather than adding a duplicate ID. It bounds Iceberg manifest downloads (8), partitioned Parquet writer finish/uploads (10), and manifest-bin merges (8); results are gathered before later serial metadata processing or restored to bin order. The PR supplies no comparative timings. Hatrie's bounded `RemotePartCache.Prefetch` already owns the download-side pattern under RPD-002/RPD-024. Hatrie has no Iceberg manifest or Parquet writer; `ObjectStoreTarget.Backup` and `UploadRemotePartMultipart` have no non-test callers and preserve sequential side-effect/resume order. Existing prefetch timing is latency-dependent (1.49x slower at zero loader latency, 1.99x faster with 100-us latency); it is not an Iceberg or upload-fanout result. Keep the upload residual held and do not time a candidate without an in-scope caller. Final catalog validation and publication are pending."""

RPD_002_CP4853_SOURCE = (
    "Size a bounded in-flight window for high-latency object-store work using measured latency and throughput. "
    "Open, non-draft Redpanda PR [#31615](https://github.com/redpanda-data/redpanda/pull/31615), "
    "at head `194c148d4687933c9e82b2a765342c78857b5610` and updated 2026-08-19 UTC, "
    "bounds Iceberg manifest downloads at 8, partitioned Parquet writer finish/uploads at 10, "
    "and independent manifest-bin merges at 8. It collects downloaded manifests before serial "
    "metadata processing and restores parallel merge results to bin order. The PR says the "
    "parallel S3 operations should hide latency but supplies no comparative benchmark."
)

RPD_002_CP4853_CROSSWALK = """- `RPD-002`'s prefetch portion is the same owner and evidence as RPD-024, so it
  is not counted as a second generic read-window candidate. CP4853 checked open,
  non-draft Redpanda PR #31615 at head `194c148d4687933c9e82b2a765342c78857b5610`.
  It bounds Iceberg manifest downloads at 8, partitioned Parquet writer
  finish/uploads at 10, and manifest-bin merges at 8; downloaded manifests are
  processed serially and merge results are restored to bin order. The PR says
  parallel S3 operations should hide latency but publishes no comparative
  timings. Its manifest-download portion matches the existing RPD-024
  `RemotePartCache.Prefetch` owner. The writer fanout overlaps the held
  `parallel-backup-objects` residual, where Hatrie has no non-test upload caller
  or remote-latency baseline and parallel effects could change error order and
  leave extra objects. The manifest-bin merge has no Hatrie Iceberg manifest
  owner. Existing prefetch measurements (1.49x slower with a zero-latency
  loader, 1.99x faster with modeled 100-us latency) are read-path results, not
  upload or manifest-merge evidence. No new source ID or implementation
  candidate is added; keep the upload residual held."""

BENCHMARK_CP4853 = """## CP4853 source screen: Redpanda PR #31615 bounded Iceberg I/O fanout — 2026-12-30

Open, non-draft [Redpanda PR #31615](https://github.com/redpanda-data/redpanda/pull/31615)
was checked at head `194c148d4687933c9e82b2a765342c78857b5610` (updated
2026-08-19 UTC). It bounds concurrent Iceberg manifest downloads at 8,
partitioned Parquet writer finish/uploads at 10, and independent manifest-bin
merges at 8. Downloaded manifests are then processed serially; parallel bin
results are collected by bin index. The PR release note says parallel S3 work
should hide latency but reports no comparative benchmark.

Hatrie's `RemotePartCache.Prefetch` already provides caller-bounded remote
reads and an optional cache-wide cap, mapped to RPD-002/RPD-024. Existing
read-path measurements are latency-dependent: 1.49x slower with a zero-latency
loader and 1.99x faster with modeled 100-us latency. They do not measure
manifest downloads or upload/merge fanout. The upload owners are
`ObjectStoreTarget.Backup` and `UploadRemotePartMultipart`; neither has an
in-repository non-test caller. Backup uploads sorted paths sequentially and
publishes its manifest after payload success; multipart upload persists each
completed part in order. Unbounded or out-of-order parallel completion could
change partial remote side effects, error selection, persisted progress, or
resume boundaries. Hatrie has no Iceberg manifest-bin or Parquet writer owner.
The separate T042 parallel journal-replay variants were 1.06x and 1.52x slower
with 2.26x and 2.20x bytes; they are unrelated CPU/replay results, not evidence
for or against this I/O path.

Refresh RPD-002 with PR #31615 and add no new source ID: its bounded manifest
read maps to the existing prefetch owner, its writer upload repeats the held
backup residual, and its Iceberg manifest merge has no local counterpart. No
Hatrie candidate test, timing, implementation, contract, or behavior changed.
"""

CP4853_CLEANUP_PENDING = """## CP4853 source-inventory validation — 2026-12-30

- Resume preflight confirmed only local `master`, synced with `origin/master`; no staged, modified, or nonignored untracked paths were present. Existing ignored recovery helpers/evidence and generated Svelte output remain preserved.
- Baseline Redpanda updater self-test, 213-row map audit, 9-case Redpanda self-test, 12-case inspiration crosswalk self-test, 8 adoption tests, catalog reconciliation, and benchmark Markdown validation passed. Each immediate owned-temp audit returned total 0 and `remaining: []`; global inventory was 1,087 IDs, zero unmapped, 1,366 edges, 1,092 mechanisms (589 represented, 265 excluded, 238 held), zero unresolved, and zero eligible.
- Test-first CP4853 updater self-test failed as expected with `NameError: source_edits_cp4853 not defined`, before any catalog edit. The immediate owned-temp audit returned total 0 and `remaining: []`.
- A subsequent helper self-test exposed that adding CP4853 had displaced CP4832's checkpoint write/rollback block; no fixture checkpoint was recorded. The block was restored inside its receipt function, debug prints were removed, and CP4832's repeated-receipt case now passes. The next self-test exposed the legacy generic CP4853 pending heading in the fixture; the receipt now replaces that heading and also supports repeated completion updates. Both failed runs used temporary fixtures only; immediate owned-temp audits returned total 0 and `remaining: []`.
- A retry of the cleanup-note update inserted a second CP4853 section; the duplicate was found by heading count and the stale copy removed. The updater now replaces the single owned section by explicit start/end anchors and has a self-test for that edit path.
- The first post-apply `verify-catalog-adoption` rejected `CP3116/CP4853` because ledger evidence accepts one checkpoint identifier per row. The follow-up apply left the cells unchanged because line-replace mistook the CP4853 suffix inside `CP3116/CP4853` for an already-applied replacement. That check now prioritizes an exact old-text match; its regression and the updater self-test pass. The single-checkpoint correction was applied, and the full audit passed with zero unmapped and zero eligible.
- A subsequent preview showed an idempotence bug would duplicate CP4853's RPD-002 source sentence after the earlier partial apply. The plan was reviewed before apply, so no duplicate was written; the updater now recognizes the already-applied source row. Final source verification passed.
- Final diff review found the Redpanda Ideas row in `INSPIRATION_CROSSWALK.md` lacked CP4853. It now points to refreshed RPD-002 evidence without adding an ID; the FTS crosswalk passed at 253/253, the 12-case crosswalk self-test passed, and the full 1,087-ID catalog audit passed with zero unmapped and zero eligible.
- Redpanda PR #31615 is open, non-draft, at head `194c148d4687933c9e82b2a765342c78857b5610`, updated 2026-08-19 UTC. It parallelizes bounded Iceberg manifest downloads (8), partitioned Parquet writer finish/uploads (10), and manifest-bin merges (8), but supplies no comparative timings. Hatrie's `RemotePartCache.Prefetch` already owns bounded remote reads; Hatrie has no Iceberg manifest or Parquet writer. `ObjectStoreTarget.Backup` and `UploadRemotePartMultipart` have no non-test callers and preserve sequential effects/progress. Existing prefetch timings are latency-dependent and are not candidate evidence; T042 replay regressions are a separate CPU path.
- Refresh existing RPD-002 and its crosswalk/adoption evidence; add no new ID because the read pattern is represented by RPD-024 and the upload residual is already held. No Hatrie code or behavior changed; no candidate timing ran.
- Final CP4853 updater verification passed. `verify-redpanda-ideas` passed at 213 rows; Redpanda self-test passed 9 cases; inspiration crosswalk self-test passed 12 cases; catalog-adoption tests passed 8; `verify-fts-catalog-crosswalk` passed at 253/253; `verify-catalog-adoption` passed at 1,087 IDs, zero unmapped, 1,366 edges, 1,092 mechanisms (589 represented, 265 excluded, 238 held), zero unresolved, and zero eligible; and benchmark Markdown validation passed. Immediate owned-temp audits after each run returned total 0 and `remaining: []`. No Hatrie code, candidate timing, contract, or behavior changed. Source commit publication and the completion receipt remain pending."""


OLD_CP4856 = """## CP4856 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
PENDING_CP4856 = """## CP4856 — Redpanda PR #30236 streamed segment-index screen

- [ ] Screened merged Redpanda PR #30236 and added RPD-214 as represented by the existing TT-007 snapshot-restore mechanism. The source replaced a bulk segment-index read with `make_file_input_stream` and `read_iobuf_exactly()`, closing the stream and checking short reads before decoding; its stated goal is avoiding contiguous allocation failure on large or damaged index files. Hatrie's `LoadSnapshotWithMetadata` streams through `loadSnapshotStagedWithProgress`, `scanSnapshotIntoRestoreStage`, and `scanSnapshotFileReader`; the binary parser uses a buffered reader and bounded per-record buffers. `JoinCommandJournalSnapshot` is the current journal-join caller. RPD-120's derived-index rebuild behavior is adjacent but distinct. The PR reports no comparative timing. The closed snapshot raw-byte JSON serialization A/A (23.04%/33.80% arm spreads, 34.20% paired spread) is a different owner and must not be retried or used as evidence for this file-read mechanism. No RPD-214-specific attempt or Hatrie timing exists. No Hatrie code or behavior changed. Catalog validation passed; source publication and receipt are pending."""
RPD_214_ROW = """| RPD-214 | Merged Redpanda PR [#30236](https://github.com/redpanda-data/redpanda/pull/30236), merged 2026-04-23 at commit `2a5ffceadaccd58f3adcc406a63add1507242200`, replaces a bulk DMA segment-index read with `make_file_input_stream` and `read_iobuf_exactly()`, closes the stream, checks short reads, and then decodes. The stated reason is avoiding contiguous allocation failure on large or damaged `.index` files. No comparative timing is reported. | Hatrie's `HatTrie.LoadSnapshotWithMetadata` reaches `loadSnapshotStagedWithProgress`, `scanSnapshotIntoRestoreStage`, and `scanSnapshotFileReader`; `snapshot_binary.go` uses a buffered reader and bounded reusable record buffers. `JoinCommandJournalSnapshot` is the current journal-join caller. | Represent under existing TT-007 `snapshot-wal-join`: the broad whole-file streaming and bounded-record mechanism already exists. RPD-120 concerns rebuilding an unreadable derived index, a distinct recovery behavior. The closed raw-byte JSON serialization A/A is a separate writer owner and is not evidence for this file-reader path. No RPD-214-specific Hatrie attempt or timing exists. |"""
ADOPTION_RPD_214 = """| snapshot-wal-join | TT-007 RPD-214 | represented | CP4856 | `JoinCommandJournalSnapshot` validates the snapshot before replay. `LoadSnapshotWithMetadata` streams input through a buffered reader and bounded record decoder; PR #30236's broad input-stream mechanism is already present. The existing TT-007 disposition is refreshed here. |"""
BENCHMARK_CP4856 = """## CP4856 source screen: Redpanda PR #30236 streamed segment-index materialization — 2026-12-30

Merged [Redpanda PR #30236](https://github.com/redpanda-data/redpanda/pull/30236)
replaced the segment index's bulk DMA read with `make_file_input_stream` and
`read_iobuf_exactly()`. It closes the input stream, rejects a short read, then
decodes the bytes. The stated motivation is to avoid contiguous allocation
failure on a large or damaged `.index` file. The PR/release note provides no
comparative timing or allocation measurements.

Hatrie already follows this broad streaming mechanism for snapshot restore:
`LoadSnapshotWithMetadata` calls `loadSnapshotStagedWithProgress`, which
passes an `io.Reader` into `scanSnapshotIntoRestoreStage` and
`scanSnapshotFileReader`. The binary parser uses `bufio.Reader` and bounded
reusable per-record buffers; the staged loader validates before adopting the
restored state. `JoinCommandJournalSnapshot` is the current journal-join
caller. Map RPD-214 to represented TT-007, with no new mechanism or Hatrie
timing. RPD-120's unreadable derived-index rebuild is a different recovery
behavior.

The saved `SNAPSHOT-RAW-BYTES-JSON-STREAM-001` attempt concerns snapshot
serialization of captured in-memory byte values, not whole-file restore. Its
unchanged-source controls failed at 23.04%/33.80% arm spreads and 34.20%
paired spread before candidate timing, and its unchanged schedule is closed.
Do not retry it or reuse it as evidence for RPD-214. No RPD-214-specific
attempt, local matched benchmark, implementation, contract change, or behavior
change exists.
"""
CP4856_CLEANUP_PENDING = """## CP4856 source-inventory validation — 2026-12-30

- Resume preflight fetched the verified `origin/master`: `HEAD == FETCH_HEAD == origin/master` at `a9f23947138d9dfe00806077dcf67219dceba41c`, zero ahead/behind, only local `master`. No staged, modified, or non-ignored untracked paths were found. The existing 27 ignored roots remain classified and preserved; no unknown path was added or removed.
- Before updater edits, the Redpanda updater self-test, 213-row source audit, 9-case Redpanda self-test, 15-case FTS self-test, FTS crosswalk, 8-case adoption test, full adoption audit, benchmark Markdown, and inspiration validator passed. The owned temporary-file status returned total 0.
- The first CP4856 updater self-test failed its RPD-214 insertion assertion because the source row's prose repeats the identifier. No catalog files were applied; the immediate owned-temp audit returned total 0. The assertion now counts the exact `| RPD-214 |` row marker, and the rerun passed.
- Post-apply `verify-redpanda-ideas` selected the historical 213-row `rows total` phrase before the new current total. The historical wording now says “at that checkpoint,” leaving 214 as the only current `rows total` declaration. `verify-catalog-adoption` also rejected the combined checkpoint cell `CP4254/CP4856`; it now uses the single current evidence checkpoint `CP4856`. Immediate owned-temp audits after both failures returned total 0.
- Repeated source plans stopped before writing because the partially applied ledger row no longer matched its original anchor. The row was reconciled to a single CP4856 checkpoint; later previews found and corrected differences in its explanatory suffix and wording. The final preview changed only this cleanup section; plan and source verification passed without duplicates. Immediate temp audits after all plan failures returned total 0.
- Post-fix source verification exposed a non-idempotent count-normalization anchor: it matched the old wording, which disappeared after the first apply. The anchor now uses the stable line prefix, and a focused repeated-application assertion covers both states. The failed verify wrote no files; its immediate temp audit returned total 0. The updater self-test and final source verification passed after the correction.
- The receipt self-test then failed in its temporary fixture because the cleanup placeholder sentence had changed while the receipt replacement still matched the old sentence. No project files changed; the immediate temp audit returned total 0. The receipt now replaces the final-validation-passed placeholder; its fixture rerun passed twice with repeated receipt updates.
- Source review confirmed merged PR #30236's streamed segment-index materialization and short-read check, with no comparative benchmark. Hatrie's current snapshot restore already streams the file through a buffered reader and bounded per-record decode; `JoinCommandJournalSnapshot` calls it. RPD-120 is a distinct index-recovery behavior. The November raw-byte JSON serialization candidate failed unchanged-source control stability at 23.04%/33.80% arm spreads and 34.20% paired spread before candidate timing; it is a different owner and remains closed. No RPD-214-specific attempt or matched local timing exists.
- Catalog update is applied; the updater self-test and verify passed, Redpanda validation passed at 214 rows, FTS validation/crosswalk passed at 255 rows, and the full adoption audit passed at 1,090 IDs, zero unmapped, 1,369 edges, 1,094 mechanisms (589 represented, 266 excluded, 239 held), zero unresolved, and zero eligible. Benchmark Markdown and inspiration validation passed. Immediate owned-temp audits after every run returned total 0 and `remaining: []`. No Hatrie source, test, contract, or behavior changed. Source publication and receipt are pending."""


def adoption_snapshot_cp4856(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,090 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 214/214, and supplementary FTS 255/255. It found zero unmapped
IDs, 1,369 source-to-mechanism edges, and 1,094 distinct mechanisms:
589 represented, 266 excluded, 239 held, zero unresolved, and zero
eligible. CP4856 adds RPD-214 for Redpanda PR #30236 and maps its streamed
segment-index materialization to existing represented TT-007 snapshot
restore. Hatrie already streams snapshot files through a buffered reader
with bounded record decoding. No mechanism or eligible candidate is added;
the global eligible count remains zero. See CP4856 in `GOAL_PROGRESS.md`."""


def adoption_snapshot_cp4853(snapshot_at: str) -> str:
    return f"""## Current audit snapshot — {snapshot_at} SGT

`make -s verify-catalog-adoption` reconciled 1,087 unique IDs across
Product 153/153, Engine 151/151, Backlog 163/163, Round 2 154/154,
Redpanda 213/213, and supplementary FTS 253/253. It found zero unmapped
IDs, 1,366 source-to-mechanism edges, and 1,092 distinct mechanisms:
589 represented, 265 excluded, 238 held, zero unresolved, and zero
eligible. CP4853 refreshes RPD-002 with Redpanda PR #31615: its bounded
manifest downloads map to the existing RPD-024 prefetch owner, its
writer-upload fanout remains held under the existing backup-ordering guard,
and its Iceberg manifest-bin merge has no Hatrie owner. The PR supplies no
comparative timings. No ID or mechanism was added, and the global eligible
count remains zero. See CP4853 in `GOAL_PROGRESS.md`."""


def record_receipt_cp4853(root: Path, source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-30 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-30 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")
    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4853 — Redpanda PR #31615 bounded Iceberg I/O screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened open, non-draft Redpanda PR #31615 at head `194c148d4687933c9e82b2a765342c78857b5610`; it bounds Iceberg manifest downloads at 8, partitioned Parquet writer finish/uploads at 10, and manifest-bin merges at 8. It restores serial manifest processing and bin result order but provides no comparative timing. Refreshed existing RPD-002 and added no source ID: the bounded read maps to the existing RPD-024 `RemotePartCache.Prefetch` owner, the writer-upload path repeats the held backup residual, and Hatrie has no Iceberg manifest/Parquet writer owner. Existing prefetch timing is latency-dependent (1.49x slower with a zero-latency loader, 1.99x faster with modeled 100-us latency); these are not upload/merge results. No non-test caller or candidate timing exists for Hatrie's backup upload owners; preserve sequential side effects and resume order. T042 replay regressions are a different CPU path. Catalog validation passed at 1,087 IDs, zero unmapped, 1,366 edges, 1,092 mechanisms (589 represented, 265 excluded, 238 held), zero unresolved, and zero eligible. No Hatrie code or behavior changed. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = root / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if done not in goal_text:
        if PENDING_CP4853 in goal_text:
            goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4853, done))
        elif OLD_CP4853 in goal_text:
            goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", OLD_CP4853, done))
        else:
            goal_text = apply_edit(
                goal_text,
                Edit(
                    "GOAL_PROGRESS.md",
                    "section-replace",
                    "## CP4853 — Redpanda PR #31615 bounded Iceberg I/O screen",
                    done,
                    end_marker="## CP4854 — next distinct Redpanda or FTS/Tantivy source screen",
                ),
            )
    next_item = """## CP4854 — next distinct Redpanda or FTS/Tantivy source screen

- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation."""
    if "## CP4854 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        goal_text = goal_text.rstrip() + "\n\n" + next_item + "\n"

    cleanup_path = root / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = CP4853_CLEANUP_PENDING.replace(
        "- Final CP4853 updater verification passed. `verify-redpanda-ideas` passed at 213 rows; Redpanda self-test passed 9 cases; inspiration crosswalk self-test passed 12 cases; catalog-adoption tests passed 8; `verify-fts-catalog-crosswalk` passed at 253/253; `verify-catalog-adoption` passed at 1,087 IDs, zero unmapped, 1,366 edges, 1,092 mechanisms (589 represented, 265 excluded, 238 held), zero unresolved, and zero eligible; and benchmark Markdown validation passed. Immediate owned-temp audits after each run returned total 0 and `remaining: []`. No Hatrie code, candidate timing, contract, or behavior changed. Source commit publication and the completion receipt remain pending.",
        f"- Final Redpanda/source/crosswalk/adoption and benchmark Markdown validation passed at 213 Redpanda rows, 253 FTS rows, 1,087 IDs, zero unmapped, 1,366 edges, 1,092 mechanisms (589 represented, 265 excluded, 238 held), zero unresolved, and zero eligible. Immediate owned-temp audits returned total 0 and `remaining: []`; no `hatrie-rpd-source-*` path remained. No Hatrie code or candidate timing ran. Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4853 is complete and CP4854 remains open.",
    )
    cleanup_text = apply_edit(
        cleanup_text,
        Edit(
            "TMP_TEST_CLEANUP_20261010.md",
            "section-replace",
            "## CP4853 source-inventory validation — 2026-12-30",
            cleanup_done,
            end_marker="## CP4852 source-inventory validation — 2026-12-30",
        ),
    )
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
    print("Recorded CP4853 publication receipt and final validation")


def record_receipt_cp4856(root: Path, source_commit: str, completed_at: str, elapsed: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{7,40}", source_commit):
        raise ValueError("source commit must be a hexadecimal Git SHA")
    if not re.fullmatch(r"2026-12-30 [0-2][0-9]:[0-5][0-9]", completed_at):
        raise ValueError("completion time must be 2026-12-30 HH:MM in Asia/Singapore")
    if not re.fullmatch(r"(?:[0-9]+:)?[0-5][0-9]", elapsed):
        raise ValueError("elapsed time must use H:MM or MM format")
    elapsed_display = elapsed if ":" in elapsed else f"0:{elapsed}"
    done = (
        "## CP4856 — Redpanda PR #30236 streamed segment-index screen\n\n"
        f"- [x] {completed_at} ({elapsed_display}) Screened merged Redpanda PR #30236 and added RPD-214 as represented by existing TT-007 snapshot restore. The PR replaces a bulk segment-index read with `make_file_input_stream` and `read_iobuf_exactly()`, closes the stream, rejects short reads, then decodes; it reports no comparative timing. Hatrie's `LoadSnapshotWithMetadata` already streams through a buffered reader with bounded per-record decode, and `JoinCommandJournalSnapshot` is the current caller. RPD-120's derived-index recovery is distinct. The closed raw-byte JSON serialization A/A is a different owner (23.04%/33.80% arm spreads, 34.20% paired) and was not rerun or reused. No RPD-214-specific Hatrie attempt or matched timing exists. Validation passed at 1,090 IDs, zero unmapped, 1,369 edges, 1,094 mechanisms (589 represented, 266 excluded, 239 held), zero unresolved, and zero eligible. No Hatrie code or behavior changed. Source commit {source_commit} is verified on origin/master with zero ahead/behind."
    )
    goal_path = root / "GOAL_PROGRESS.md"
    goal_text = read_text(goal_path)
    if "## CP4857 — next distinct Redpanda or FTS/Tantivy source screen" not in goal_text:
        if PENDING_CP4856 in goal_text:
            goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", PENDING_CP4856, done))
        elif OLD_CP4856 in goal_text:
            goal_text = apply_edit(goal_text, Edit("GOAL_PROGRESS.md", "replace", OLD_CP4856, done))
        else:
            raise ValueError("CP4856 checkpoint is missing before receipt")
        goal_text = goal_text.rstrip() + "\n\n" + "## CP4857 — next distinct Redpanda or FTS/Tantivy source screen\n\n- [ ] Screen the next unreviewed source mechanism; record source status, Hatrie owner/caller, overlap, prior attempts, and performance evidence before considering implementation.\n"
    else:
        goal_text = apply_edit(
            goal_text,
            Edit(
                "GOAL_PROGRESS.md",
                "section-replace",
                "## CP4856 — Redpanda PR #30236 streamed segment-index screen",
                done,
                end_marker="## CP4857 — next distinct Redpanda or FTS/Tantivy source screen",
            ),
        )

    cleanup_path = root / "TMP_TEST_CLEANUP_20261010.md"
    cleanup_text = read_text(cleanup_path)
    cleanup_done = CP4856_CLEANUP_PENDING.replace(
        "- Catalog update is applied; the updater self-test and verify passed, Redpanda validation passed at 214 rows, FTS validation/crosswalk passed at 255 rows, and the full adoption audit passed at 1,090 IDs, zero unmapped, 1,369 edges, 1,094 mechanisms (589 represented, 266 excluded, 239 held), zero unresolved, and zero eligible. Benchmark Markdown and inspiration validation passed. Immediate owned-temp audits after every run returned total 0 and `remaining: []`. No Hatrie source, test, contract, or behavior changed. Source publication and receipt are pending.",
        f"- Final Redpanda/source/crosswalk/adoption and benchmark Markdown validation passed at 214 Redpanda rows, 255 FTS rows, 1,090 IDs, zero unmapped, 1,369 edges, 1,094 mechanisms (589 represented, 266 excluded, 239 held), zero unresolved, and zero eligible. Immediate owned-temp audits returned total 0 and `remaining: []`. No Hatrie source, test, contract, or behavior changed; no local candidate timing ran. Source commit {source_commit} is verified on origin/master with zero ahead/behind; CP4856 is complete and CP4857 remains open.",
    )
    cleanup_text = apply_edit(
        cleanup_text,
        Edit(
            "TMP_TEST_CLEANUP_20261010.md",
            "section-replace",
            "## CP4856 source-inventory validation — 2026-12-30",
            cleanup_done,
            end_marker="## CP4855 source-inventory validation — 2026-12-30",
        ),
    )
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
    print("Recorded CP4856 publication receipt and final validation")


def self_test() -> None:
    edits = source_edits("2026-12-29 20:45")
    cp4853_edits = source_edits_cp4853("2026-12-30 06:10")
    cp4856_edits = source_edits_cp4856("2026-12-30 08:25")
    if not any(edit.path == "REDPANDA_IDEAS.md" and "PR #30236" in edit.replacement and "RPD-214" in edit.replacement for edit in cp4856_edits):
        raise AssertionError("CP4856 RPD-214 source row self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and "1090 audited IDs" in edit.replacement for edit in cp4856_edits):
        raise AssertionError("CP4856 global source-total self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "1,090 unique IDs" in edit.replacement and "1,369 source-to-mechanism edges" in edit.replacement and "eligible count remains zero" in edit.replacement for edit in cp4856_edits):
        raise AssertionError("CP4856 adoption-count self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and edit.old.startswith("| snapshot-wal-join | TT-007 |") and "RPD-214" in edit.replacement for edit in cp4856_edits):
        raise AssertionError("CP4856 represented ledger mapping self-test failed")
    if not any(edit.path == "BENCHMARK.md" and "PR #30236" in edit.replacement and "23.04%/33.80%" in edit.replacement for edit in cp4856_edits):
        raise AssertionError("CP4856 source/failure evidence self-test failed")
    if not any(edit.path == "TMP_TEST_CLEANUP_20261010.md" and edit.operation == "section-upsert" and "CP4856 source-inventory validation" in edit.replacement for edit in cp4856_edits):
        raise AssertionError("CP4856 cleanup-plan self-test failed")
    cleanup_upsert = next(edit for edit in cp4856_edits if edit.path == "TMP_TEST_CLEANUP_20261010.md")
    cleanup_existing = "## CP4856 source-inventory validation — 2026-12-30\nold\n\n## CP4855 source-inventory validation — 2026-12-30\nprior\n"
    cleanup_replaced = apply_edit(cleanup_existing, cleanup_upsert)
    cleanup_inserted = apply_edit("## CP4855 source-inventory validation — 2026-12-30\nprior\n", cleanup_upsert)
    if cleanup_replaced.count("## CP4856 source-inventory validation") != 1 or cleanup_inserted.count("## CP4856 source-inventory validation") != 1 or apply_edit(cleanup_replaced, cleanup_upsert) != cleanup_replaced:
        raise AssertionError("CP4856 cleanup section upsert self-test failed")
    count_edit = next(edit for edit in cp4856_edits if edit.path == "REDPANDA_IDEAS.md" and edit.operation == "line-replace")
    count_line = "the inventory to 213 rows total; it is historical\n"
    count_fixed = apply_edit(count_line, count_edit)
    if count_fixed != "the inventory to 213 rows at that checkpoint; it is historical\n" or apply_edit(count_fixed, count_edit) != count_fixed:
        raise AssertionError("CP4856 historical-count normalization idempotence self-test failed")
    rpd214_edit = next(edit for edit in cp4856_edits if edit.path == "REDPANDA_IDEAS.md" and edit.operation == "insert-after")
    rpd214_preview = apply_edit("| RPD-213 | prior row\n", rpd214_edit)
    if rpd214_preview.count("| RPD-214 |") != 1 or apply_edit(rpd214_preview, rpd214_edit) != rpd214_preview:
        raise AssertionError("CP4856 RPD-214 insertion idempotence self-test failed")
    if not any(edit.path == "REDPANDA_IDEAS.md" and "#31615" in edit.replacement and "RPD-002" in edit.replacement for edit in cp4853_edits):
        raise AssertionError("CP4853 existing RPD-002 screen self-test failed")
    rpd002_edit = next(edit for edit in cp4853_edits if edit.path == "REDPANDA_IDEAS.md" and edit.anchor == "| RPD-002 |")
    row_prefix, row_suffix = "| RPD-002 | ", " | local owner | held residual |\n"
    normalized = apply_edit(row_prefix + rpd002_edit.old + row_suffix, rpd002_edit)
    already_applied = row_prefix + RPD_002_CP4853_SOURCE + row_suffix
    if normalized != already_applied or apply_edit(already_applied, rpd002_edit) != already_applied:
        raise AssertionError("CP4853 RPD-002 source edit is not idempotent")
    if any("RPD-214" in edit.replacement for edit in cp4853_edits):
        raise AssertionError("CP4853 must not duplicate the existing RPD-002 mechanism")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "replace" and "manifest-bin merge has no Hatrie Iceberg manifest" in edit.replacement for edit in cp4853_edits):
        raise AssertionError("CP4853 crosswalk disposition self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.anchor == "| [Redpanda Ideas]" and "CP4853 refreshes RPD-002" in edit.replacement for edit in cp4853_edits):
        raise AssertionError("CP4853 Redpanda catalog crosswalk self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "1,087 unique IDs" in edit.replacement and "global eligible" in edit.replacement and "remains zero" in edit.replacement for edit in cp4853_edits):
        raise AssertionError("CP4853 unchanged catalog-count self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and edit.old.startswith("CP3116/CP4853 |") and edit.replacement.startswith("CP4853 |") for edit in cp4853_edits):
        raise AssertionError("CP4853 ledger checkpoint self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "PR #31615" in edit.replacement and "no comparative benchmark" in edit.replacement for edit in cp4853_edits):
        raise AssertionError("CP4853 benchmark evidence self-test failed")
    if not any(edit.path == "TMP_TEST_CLEANUP_20261010.md" and edit.operation == "section-replace" and "CP4853 source-inventory validation" in edit.replacement for edit in cp4853_edits):
        raise AssertionError("CP4853 cleanup-plan self-test failed")
    if not any(edit.path == "REDPANDA_IDEAS.md" and "RPD-213" in edit.replacement for edit in edits):
        raise AssertionError("CP4832 Redpanda row self-test failed")
    if not any(edit.path == "REDPANDA_IDEAS.md" and "inventory to 212 rows at that checkpoint." in edit.replacement and "inventory to 213 rows total;" in edit.replacement for edit in edits):
        raise AssertionError("CP4832 historical Redpanda count self-test failed")
    replacement = Edit("fixture.md", "replace", "old text", "old text plus new text")
    replaced = apply_edit("old text\n", replacement)
    if replaced != "old text plus new text\n" or apply_edit(replaced, replacement) != replaced:
        raise AssertionError("CP4832 idempotent replacement self-test failed")
    row_edit = Edit("fixture.md", "line-replace", "| row |", "CP4853 | detail", old="CP3116/CP4853 | detail")
    row = apply_edit("| row | CP3116/CP4853 | detail\n", row_edit)
    if row != "| row | CP4853 | detail\n" or apply_edit(row, row_edit) != row:
        raise AssertionError("line replacement with contained replacement self-test failed")
    summary_edit = Edit("fixture.md", "line-replace", "| row |", "old text plus new text", old="old text")
    summary = "| row | old text plus new text\n"
    if apply_edit(summary, summary_edit) != summary:
        raise AssertionError("line replacement with expanded replacement self-test failed")
    if not any(edit.path == "CATALOG_ADOPTION.md" and "1,073 unique IDs" in edit.replacement and "255 excluded" in edit.replacement for edit in edits):
        raise AssertionError("CP4832 adoption-count self-test failed")
    if not any(edit.path == "INSPIRATION_CROSSWALK.md" and "1073 audited IDs" in edit.replacement for edit in edits):
        raise AssertionError("CP4832 global source-total self-test failed")
    if not any(edit.path == "BENCHMARK.md" and edit.operation == "append" and "ENA IRQ queue parsing" in edit.replacement for edit in edits):
        raise AssertionError("CP4832 benchmark evidence self-test failed")
    if any(edit.path == "INSPIRATION_CROSSWALK.md" and edit.operation == "insert-after" and "CP4822 screens" in edit.replacement for edit in edits):
        raise AssertionError("CP4832 crosswalk update must not duplicate CP4822")
    if not any(edit.path == "TMP_TEST_CLEANUP_20261010.md" and edit.operation == "section-replace" for edit in edits):
        raise AssertionError("CP4832 cleanup note must replace its existing section")
    diff = format_diff(Path("fixture.md"), b"before\n", b"after\n", Path("."))
    if "--- a/fixture.md" not in diff or "+++ b/fixture.md" not in diff or "-before" not in diff or "+after" not in diff:
        raise AssertionError("CP4832 plan diff self-test failed")
    appended = apply_edit("existing\n", Edit("fixture.md", "append", "", "## New section\n"))
    if "## New section" not in appended or apply_edit(appended, Edit("fixture.md", "append", "", "## New section\n")) != appended:
        raise AssertionError("CP4832 idempotent append self-test failed")
    sample = "first\n| RPD-212 | prior row\nlast\n"
    edit = Edit("fixture.md", "insert-after", "| RPD-212 |", RPD_213_ROW)
    changed = apply_edit(sample, edit)
    if changed.count("RPD-213") != 1 or apply_edit(changed, edit) != changed:
        raise AssertionError("CP4832 idempotent row insertion self-test failed")
    before = apply_edit("old\nanchor\n", Edit("fixture.md", "insert-before", "anchor", "new"))
    if before != "old\nnew\nanchor\n":
        raise AssertionError("CP4832 insert-before self-test failed")
    with tempfile.TemporaryDirectory(prefix="hatrie-rpd-source-receipt-test-") as scratch:
        root = Path(scratch)
        (root / "GOAL_PROGRESS.md").write_text(PENDING_CP4832 + "\n", encoding="utf-8")
        (root / "TMP_TEST_CLEANUP_20261010.md").write_text(
            CP4832_CLEANUP_PENDING + "\n\n## CP4831 source-inventory validation — 2026-12-29\nolder receipt\n",
            encoding="utf-8",
        )
        record_receipt(root, "abcdef1234567890", "2026-12-29 20:45", "0:10")
        record_receipt(root, "abcdef1234567890", "2026-12-29 20:46", "0:11")
        goal = read_text(root / "GOAL_PROGRESS.md")
        cleanup = read_text(root / "TMP_TEST_CLEANUP_20261010.md")
        if "CP4833 — next distinct Redpanda" not in goal or "2026-12-29 20:46 (0:11)" not in goal or "Source commit abcdef1234567890" not in cleanup:
            raise AssertionError("CP4832 receipt self-test failed")
        if not has_receipt(root) or any(edit.path in {"GOAL_PROGRESS.md", "TMP_TEST_CLEANUP_20261010.md"} for edit in source_edits("2026-12-29 20:45", include_progress=False)):
            raise AssertionError("CP4832 receipt-aware verification self-test failed")
    with tempfile.TemporaryDirectory(prefix="hatrie-rpd-source-cp4853-test-") as scratch:
        root = Path(scratch)
        (root / "GOAL_PROGRESS.md").write_text(OLD_CP4853 + "\n", encoding="utf-8")
        (root / "TMP_TEST_CLEANUP_20261010.md").write_text(
            "## CP4852 source-inventory validation — 2026-12-30\nprevious checkpoint\n\n## CP4847 source-inventory validation — 2026-12-30\nolder checkpoint\n",
            encoding="utf-8",
        )
        receipt_text = CP4853_CLEANUP_PENDING + "\n\n## CP4852 source-inventory validation — 2026-12-30\nprevious checkpoint\n"
        (root / "TMP_TEST_CLEANUP_20261010.md").write_text(receipt_text, encoding="utf-8")
        record_receipt(root, "abcdef1234567890", "2026-12-30 06:10", "0:12", screen="cp4853")
        record_receipt(root, "abcdef1234567890", "2026-12-30 06:11", "0:13", screen="cp4853")
        goal = read_text(root / "GOAL_PROGRESS.md")
        cleanup = read_text(root / "TMP_TEST_CLEANUP_20261010.md")
        if "CP4854 — next distinct Redpanda" not in goal or "2026-12-30 06:11 (0:13)" not in goal or "CP4853 is complete" not in cleanup:
            raise AssertionError("CP4853 publication receipt self-test failed")
        if not has_receipt(root, "cp4853") or any(edit.path in {"GOAL_PROGRESS.md", "TMP_TEST_CLEANUP_20261010.md"} for edit in source_edits_cp4853("2026-12-30 06:10", include_progress=False)):
            raise AssertionError("CP4853 receipt-aware verification self-test failed")
    with tempfile.TemporaryDirectory(prefix="hatrie-rpd-source-cp4856-test-") as scratch:
        root = Path(scratch)
        (root / "GOAL_PROGRESS.md").write_text(PENDING_CP4856 + "\n", encoding="utf-8")
        (root / "TMP_TEST_CLEANUP_20261010.md").write_text(
            CP4856_CLEANUP_PENDING + "\n\n## CP4855 source-inventory validation — 2026-12-30\nprevious checkpoint\n",
            encoding="utf-8",
        )
        record_receipt(root, "abcdef1234567890", "2026-12-30 08:30", "0:12", screen="cp4856")
        record_receipt(root, "abcdef1234567890", "2026-12-30 08:31", "0:13", screen="cp4856")
        goal = read_text(root / "GOAL_PROGRESS.md")
        cleanup = read_text(root / "TMP_TEST_CLEANUP_20261010.md")
        if "CP4857 — next distinct Redpanda" not in goal or "2026-12-30 08:31 (0:13)" not in goal or "CP4856 is complete" not in cleanup:
            raise AssertionError("CP4856 publication receipt self-test failed")
        if not has_receipt(root, "cp4856") or any(edit.path in {"GOAL_PROGRESS.md", "TMP_TEST_CLEANUP_20261010.md"} for edit in source_edits_cp4856("2026-12-30 08:25", include_progress=False)):
            raise AssertionError("CP4856 receipt-aware verification self-test failed")
    print("Redpanda source update helper self-test: passed")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", nargs="?", choices=("plan", "apply", "verify", "receipt"))
    parser.add_argument("--screen", choices=("cp4832", "cp4853", "cp4856"), default="cp4856")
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
        record_receipt(ROOT, args.source_commit, args.completed_at, args.elapsed, screen=args.screen)
        return 0
    expected_day = "2026-12-29" if args.screen == "cp4832" else "2026-12-30"
    if not re.fullmatch(re.escape(expected_day) + r" [0-2][0-9]:[0-5][0-9]", args.snapshot_at):
        parser.error(f"--snapshot-at must be {expected_day} HH:MM in Asia/Singapore")
    if args.stage not in {"plan", "apply", "verify"}:
        parser.error("a stage is required")
    run_stage(args.stage, args.snapshot_at, screen=args.screen)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
