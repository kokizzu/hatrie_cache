"""Reconcile reviewed mechanisms against the exact source IDs, including variants."""

import re
from collections import Counter
from dataclasses import dataclass

import audit_fts_product_ideas as fts
import audit_inspiration_crosswalk as core
import audit_product_idea_crosswalk as product
import audit_redpanda_ideas as redpanda


def read(name):
    return (core.ROOT / name).read_text(encoding="utf-8")


def inventories():
    groups, errors = product.parse_source_ids(read("PRODUCT_IDEA_GAPS.md"))
    inputs = {
        "Product": (sum(groups.values(), []), errors),
        "Engine": core.source_table_ids(read("ENGINE_IDEAS.md"), core.ENGINE_ID),
        "Backlog": core.source_table_ids(read("INSPIRATION_BACKLOG.md"), core.BACKLOG_ID),
        "Round 2": core.source_round2_ids(read("INSPIRATION_ROUND2.md")),
        "Redpanda": redpanda.validate_rows(read("REDPANDA_IDEAS.md")),
        "FTS": fts.validate_rows(read("FTS_PRODUCT_IDEAS.md")),
    }
    floors = {"Product": 153, "Engine": 151, "Backlog": 163, "Round 2": 154, "Redpanda": 59, "FTS": 80}
    catalogs = {}
    seen = set()
    for name, (ids, errors) in inputs.items():
        if errors:
            raise ValueError(f"{name}: {errors}")
        if len(ids) < floors[name] or len(set(ids)) != len(ids) or seen.intersection(ids):
            raise ValueError(f"{name}: missing or duplicate source IDs")
        catalogs[name] = set(ids)
        seen.update(ids)
    return catalogs


def verify_summary(catalogs, document):
    primary = sum(len(ids) for name, ids in catalogs.items() if name != "FTS")
    numbered = primary - int("CH-014b" in catalogs["Engine"])
    supplementary = len(catalogs["FTS"])
    expected = (f"The primary gross total is {numbered} rows. Including CH-014b gives {primary} IDs. "
                f"Adding {supplementary} supplementary FTS IDs gives {primary + supplementary} audited IDs.")
    summary = document.split("## Source inventory", 1)[-1].split("\n##", 1)[0]
    if expected not in " ".join(summary.split()):
        raise ValueError(f"stale source inventory in INSPIRATION_CROSSWALK.md, expected {expected}")


@dataclass
class Audit:
    missing: set[str]
    states: Counter
    edges: int

    @property
    def eligible(self):
        if self.missing or self.states["unresolved"]:
            return None
        return self.states["eligible"]


def reconcile(sources, ledger, checkpoints):
    owners = set()
    mapped = set()
    states = Counter()
    edges = 0
    for number, line in enumerate(ledger.splitlines(), 1):
        line = line.strip()
        if not line.startswith("|") or line in {
            "| Mechanism | Source IDs | State | Evidence | Disposition |",
            "| --- | --- | --- | --- | --- |",
        }:
            continue
        cells = core.table_cells(line)
        if not line.endswith("|") or len(cells) != 5 or not all(cells):
            raise ValueError(f"malformed ledger row {number}")
        owner, refs, state, checkpoint, _ = cells
        if not re.fullmatch(r"[a-z][a-z0-9-]*", owner) or owner in owners:
            raise ValueError(f"invalid or duplicate mechanism {owner}")
        ids = refs.split()
        if len(ids) != len(set(ids)) or not set(ids) <= sources:
            raise ValueError(f"{owner}: duplicate or unknown source in {refs}")
        if state not in {"represented", "held", "excluded", "eligible", "unresolved"}:
            raise ValueError(f"{owner}: unknown state {state}")
        if checkpoint not in checkpoints:
            raise ValueError(f"{owner}: unknown checkpoint {checkpoint}")
        owners.add(owner)
        mapped.update(ids)
        states[state] += 1
        edges += len(ids)
    return Audit(sources - mapped, states, edges)


def main():
    catalogs = inventories()
    verify_summary(catalogs, read("INSPIRATION_CROSSWALK.md"))
    sources = set.union(*catalogs.values())
    checkpoints = set(re.findall(r"^## (CP\d+)\b", read("GOAL_PROGRESS.md"), re.MULTILINE))
    audit = reconcile(sources, read("CATALOG_ADOPTION.md"), checkpoints)
    for name, ids in catalogs.items():
        remaining = sorted(ids & audit.missing)
        print(f"{name}: {len(ids) - len(remaining)}/{len(ids)} mapped, next {', '.join(remaining[:5]) or '-'}")
    print(f"{len(sources)} IDs, {len(audit.missing)} unmapped, {audit.edges} edges, "
          f"{sum(audit.states.values())} mechanisms {dict(audit.states)}")
    print("Global eligible:", "unknown" if audit.eligible is None else audit.eligible)


if __name__ == "__main__":
    main()
