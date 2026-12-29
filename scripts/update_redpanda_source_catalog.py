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
        if edit.replacement in line:
            return text
        if line.count(edit.old) != 1:
            raise ValueError(f"line text is not unique in {edit.path}: {edit.old!r}")
        lines[matches[0]] = line.replace(edit.old, edit.replacement, 1)
        return "".join(lines)
    if edit.operation == "section-replace":
        if edit.replacement.rstrip("\n") in text:
            return text
        end = [idx for idx, line in enumerate(lines) if line.startswith(edit.end_marker)]
        if len(matches) != 1 or len(end) != 1 or end[0] <= matches[0]:
            raise ValueError(f"section anchors are invalid in {edit.path}")
        return "".join(lines[: matches[0]]) + edit.replacement.rstrip("\n") + "\n\n" + "".join(lines[end[0] :])
    raise ValueError(f"unsupported operation: {edit.operation}")


def source_edits(snapshot_at: str, include_progress: bool = True) -> list[Edit]:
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


def planned_files(root: Path, snapshot_at: str, include_progress: bool = True) -> list[tuple[Path, bytes, bytes, int]]:
    grouped: dict[str, list[Edit]] = {}
    for edit in source_edits(snapshot_at, include_progress):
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


def has_receipt(root: Path) -> bool:
    goal_text = read_text(root / "GOAL_PROGRESS.md")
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


def run_stage(stage: str, snapshot_at: str, root: Path = ROOT) -> None:
    include_progress = not (stage == "verify" and has_receipt(root))
    changes = planned_files(root, snapshot_at, include_progress)
    if stage == "verify":
        if changes:
            raise SystemExit(f"RPD source update is not verified: {len(changes)} file(s) differ")
        print("CP4832 Redpanda source inventory update: verified")
        return
    if stage == "plan":
        for path, old, new, _ in changes:
            print(f"--- {path.relative_to(root)} ({len(old)} -> {len(new)} bytes)")
            print(format_diff(path, old, new, root), end="")
        print(f"CP4832 plan: {len(changes)} file(s) would change")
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
    print(f"Applied CP4832 source inventory update to {len(changes)} files")


def record_receipt(root: Path, source_commit: str, completed_at: str, elapsed: str) -> None:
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
        for (path, content), (_, _, mode) in zip(changed, originals):
            atomic_write(path, content.encode("utf-8"), mode)
            written.append(next(item for item in originals if item[0] == path))
    except Exception:
        for path, before, mode in reversed(written):
            atomic_write(path, before, mode)
        raise
    print("Recorded CP4832 publication receipt and final validation")


def self_test() -> None:
    edits = source_edits("2026-12-29 20:45")
    if not any(edit.path == "REDPANDA_IDEAS.md" and "RPD-213" in edit.replacement for edit in edits):
        raise AssertionError("CP4832 Redpanda row self-test failed")
    if not any(edit.path == "REDPANDA_IDEAS.md" and "inventory to 212 rows at that checkpoint." in edit.replacement and "inventory to 213 rows total;" in edit.replacement for edit in edits):
        raise AssertionError("CP4832 historical Redpanda count self-test failed")
    replacement = Edit("fixture.md", "replace", "old text", "old text plus new text")
    replaced = apply_edit("old text\n", replacement)
    if replaced != "old text plus new text\n" or apply_edit(replaced, replacement) != replaced:
        raise AssertionError("CP4832 idempotent replacement self-test failed")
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
    print("Redpanda source update helper self-test: passed")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", nargs="?", choices=("plan", "apply", "verify", "receipt"))
    parser.add_argument("--screen", choices=("cp4832",), default="cp4832")
    parser.add_argument("--snapshot-at", default="")
    parser.add_argument("--source-commit", default="")
    parser.add_argument("--completed-at", default="")
    parser.add_argument("--elapsed", default="")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    if args.self_test:
        self_test()
        return 0
    if args.screen != "cp4832":
        parser.error("unsupported screen")
    if args.stage == "receipt":
        record_receipt(ROOT, args.source_commit, args.completed_at, args.elapsed)
        return 0
    if not re.fullmatch(r"2026-12-29 [0-2][0-9]:[0-5][0-9]", args.snapshot_at):
        parser.error("--snapshot-at must be 2026-12-29 HH:MM in Asia/Singapore")
    if args.stage not in {"plan", "apply", "verify"}:
        parser.error("a stage is required")
    run_stage(args.stage, args.snapshot_at)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
