"""SQL 76 paired measurements. Keep the CPU-4 protocol separate from pinned CPU-1 plans."""

from dataclasses import replace
from pathlib import Path
from statistics import mean, median, stdev

from sql_secondary_controls import require_fts205
from sql_subquery_scope import SPEC, gate


CELLS = tuple(f"{name}_{n}_{w}" for n in (1, 2, 16, 256, 1024)
              for name in ("direct", "literal", "field", "add", "correlated", "null", "empty")
              for w in (0, 4))
TARGETS = {f"{name}_{n}_{w}" for name in ("field", "add") for n in (256, 1024) for w in (0, 4)}
PLAN = replace(SPEC, benchmark="BenchmarkSQLScalarProjection", cells=CELLS, duration="1s",
               candidate="combined", receipt=Path("recovery-artifacts/sql76-combined-001/controls.jsonl"),
               quiet_core=False, wait_after_build=False, pairs=10)


def arguments(cell):
    if cell not in PLAN.cells:
        raise ValueError("unexpected SQL projection cell")
    return ["-test.run=^$", f"-test.bench={gate.selector(PLAN, cell)}", "-test.cpu=4",
            "-test.benchmem", f"-test.benchtime={PLAN.benchtime(cell)}", "-test.count=1"]


def parse(output, cell):
    # Go appends the non-default GOMAXPROCS to the final subbenchmark name.
    if cell not in PLAN.cells:
        raise ValueError("unexpected SQL projection cell")
    return gate.parse(output, cell + "-4", PLAN)


def validate(pairs, cell=None):
    if len(pairs) != PLAN.pairs or (cell is not None and cell not in PLAN.cells):
        raise ValueError("invalid pair count or cell")
    left, right = zip(*pairs, strict=True)
    a, b = [row[0] for row in left], [row[0] for row in right]
    ratios = [y / x for x, y in zip(a, b)]
    if cell is None:
        if any(stdev(series) / mean(series) > 0.05 for series in (a, b)):
            raise ValueError("control CV above 5%")
        if any(not 0.95 <= ratio <= 1.05 for ratio in ratios):
            raise ValueError("control deviation above 5%")
        if any(x[1:] != y[1:] for x, y in pairs):
            raise ValueError("control allocation mismatch")
        return
    limit = 0.90 if cell in TARGETS else 1.0
    if max(median(b) / median(a), median(ratios)) > limit:
        raise ValueError("median slowdown or insufficient gain")
    if any(y[i] > x[i] for x, y in pairs for i in (1, 2)):
        raise ValueError("allocation growth")


def schedule(measure, record):
    prerequisite = require_fts205()
    if prerequisite["status"] not in ("finished", "rejected"):
        raise RuntimeError("incomplete FTS-205 run")
    for phase in ("controls", "comparison"):
        for cell in PLAN.cells:
            pairs = []
            for number in range(1, PLAN.pairs + 1):
                values = {}
                for arm in ("AB" if number % 2 else "BA"):
                    binary = PLAN.candidate if phase == "comparison" and arm == "B" else PLAN.baseline
                    before = gate.check_host()
                    values[arm] = measure(binary, cell)
                    record(dict(phase=phase, cell=cell, pair=number, arm=arm, binary=binary,
                                host=before, sample=values[arm]))
                gate.check_host()
                pairs.append((values["A"], values["B"]))
            try:
                validate(pairs, cell if phase == "comparison" else None)
            except ValueError as error:
                raise ValueError(f"{phase}/{cell}: {error}") from error
