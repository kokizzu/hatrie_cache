"""SQL 76 paired measurements. Keep the CPU-4 protocol separate from pinned CPU-1 plans."""

import argparse
from dataclasses import replace
import hashlib
import json
import os
from pathlib import Path
from statistics import mean, median, stdev
import subprocess
import tempfile
import time

import sql_single_field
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


class Rejection(ValueError):
    """A complete set of pairs missed an acceptance condition."""


def prerequisite_status():
    prerequisite = require_fts205()
    if prerequisite["status"] not in ("finished", "rejected"):
        raise RuntimeError("incomplete FTS-205 run")
    return prerequisite


def schedule(measure, record):
    prerequisite_status()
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
                raise Rejection(f"{phase}/{cell}: {error}") from error


def binaries(tmp, env):
    commands = {}
    sizes = {}
    for arm in (PLAN.baseline, PLAN.candidate):
        binary = sql_single_field.build(tmp, env, arm, False, add=True)
        sql_single_field.parity(binary, env)
        listing = subprocess.check_output([binary, f"-test.list=^{PLAN.benchmark}$"],
                                          cwd=tmp, env=env, text=True)
        if listing.splitlines().count(PLAN.benchmark) != 1:
            raise ValueError("missing projection benchmark")
        sizes[arm] = sql_single_field.frames(binary, env)
        commands[arm] = binary
    if any(sizes[PLAN.candidate][key] > size for key, size in sizes[PLAN.baseline].items()):
        raise ValueError("frame growth")
    return commands


def launch(*, parity_only=False):
    path = PLAN.receipt
    if not parity_only:
        prerequisite = prerequisite_status()
        if path.exists():
            raise FileExistsError(path)
        head = gate.primary()
        gate.check_host()
    with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-", dir="/tmp") as directory:
        tmp = Path(directory)
        try:
            env = dict(os.environ, TMPDIR=directory, GOTMPDIR=directory, GOFLAGS="", GOWORK="off",
                       GOMAXPROCS="4", GOGC="100")
            for key in ("SQL76_TIMER_ISOLATION", "SQL76_SCREEN", "SQL_SCOPE_HEAP"):
                env.pop(key, None)
            commands = binaries(tmp, env)
            hashes = {}
            for arm, binary in commands.items():
                with binary.open("rb") as stream:
                    hashes[arm] = hashlib.file_digest(stream, "sha256").hexdigest()
            if len(set(hashes.values())) != 2:
                raise ValueError("expected distinct projection builds")
            if parity_only:
                return
            if gate.primary() != head:
                raise RuntimeError("source changed during build")
            initial = gate.check_host()
            version = subprocess.check_output(["go", "version"], text=True).strip()
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("x", encoding="utf-8") as stream:
                def record(fields):
                    print(json.dumps(dict(time=time.time(), **fields)), file=stream, flush=True)
                    os.fsync(stream.fileno())

                def measure(arm, cell):
                    output = subprocess.check_output([commands[arm], *arguments(cell)], cwd=tmp, env=env, text=True)
                    return parse(output, cell)

                record(dict(head=head, go=version, sha256=hashes, initial=initial, fts205=prerequisite,
                            benchmark=PLAN.benchmark, cells=PLAN.cells, pairs=PLAN.pairs, cpu=4, duration=PLAN.duration))
                try:
                    schedule(measure, record)
                except Rejection as error:
                    record(dict(status="rejected", reason=str(error)))
                    raise
                except BaseException as error:
                    record(dict(status="incomplete", reason=type(error).__name__))
                    raise
                record(dict(status="finished"))
        finally:
            print("cleanup_preview", directory, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--parity", action="store_true")
    mode.add_argument("--paired", action="store_true")
    args = parser.parse_args()
    try:
        launch(parity_only=args.parity)
    except (RuntimeError, ValueError, FileExistsError) as error:
        raise SystemExit(str(error)) from None
