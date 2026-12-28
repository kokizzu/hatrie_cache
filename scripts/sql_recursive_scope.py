"""Check recursive CTE working-table ownership and allocation costs."""

import argparse
import os
import re
import subprocess
import tempfile
import time
from dataclasses import replace
from pathlib import Path

from bloom_restore_frames import TRIGRAM_PACKAGE, frame_size
import fts073_controls as gate
from sql_row50_probe_screen import replace_once
from sql_subquery_scope import sample_queries


CASES = ("plain", "wide", "deep")
SEED_CASES = ("plain", "wide", "search", "cycle", "both")
SPEC = gate.Protocol(
    "BenchmarkSQLRecursiveScope",
    tuple(f"{name}_{n}_{w}" for n in (1, 256) for name in CASES for w in (0, 4)),
    Path("recovery-artifacts/sql-recursive-001/controls.jsonl"), "Test",
    ("SQLRecursiveScopeOwnership", "SQLRecursiveScopeSemantics", "SQLRecursiveScopeQueries"),
    test_pattern="^TestSQLRecursiveScope", parity_prefix="SQLRecursiveScopeQueries/",
    candidate="transfer", quiet_core=True, core_intervals=12, wait_after_build=True)
SEED = replace(
    SPEC, benchmark="BenchmarkSQLRecursiveSeed", candidate="seed",
    receipt=Path("recovery-artifacts/sql-seed-001/controls.jsonl"),
    cells=tuple(f"{name}_{n}_{w}" for n in (1, 256) for name in SEED_CASES for w in (0, 4)),
    parity_prefix="SQLRecursiveScopeSeedQueries/",
    required=SPEC.required + tuple(SPEC.parity_prefix + cell for cell in SPEC.cells) +
    ("SQLRecursiveScopeSeedIsolation", "SQLRecursiveScopeSeedQueries"))
MAPPED_CASES = SEED_CASES + tuple("borrowed" + name for name in SEED_CASES[1:])
MAPPED = replace(
    SEED, benchmark="BenchmarkSQLRecursiveMapped", candidate="mapped",
    receipt=Path("recovery-artifacts/sql-mapped-001/controls.jsonl"),
    cells=tuple(f"{name}_{n}_{w}" for n in (1, 256) for name in MAPPED_CASES for w in (0, 4)),
    parity_prefix="SQLRecursiveScopeMappedQueries/",
    required=SEED.required + ("SQLRecursiveScopeMappedOwnership", "SQLRecursiveScopeMappedQueries") +
    tuple(f"SQLRecursiveScopeMappedConcurrent/{declaration}/reader{reader}"
          for declaration in ("walk(n)", "walk") for reader in range(8)))


def layout_for(spec):
    if spec == MAPPED:
        return mapped_overlay
    if spec == SEED:
        return seed_overlay
    if spec == SPEC:
        return transfer_overlay
    raise ValueError("unexpected recursive scope plan")


def timing(spec=SPEC):
    from sql_secondary_controls import require_fts205
    layout = layout_for(spec)
    require_fts205()
    return gate.paired_binaries(spec, layout)


def verify_pair(commands, env, *, spec):
    layout_for(spec)
    compare(resources(commands[spec.baseline], env, spec.baseline, spec=spec),
            resources(commands[spec.candidate], env, spec.candidate, spec=spec))


def transfer_overlay(tmp):
    source = Path("hat/hatSql/query.go").resolve()
    original = source.read_text()
    # Both initial and subsequent batches must already be private.
    for line in ("frontier := cloneSQLRows(seedRows)", "frontier = cloneSQLRows(frontierNext)"):
        if original.count(line) != 1:
            raise ValueError("review recursive scope ownership")
    trial = replace_once(original, "ctes[cte.name] = cloneSQLRows(frontier)", "ctes[cte.name] = frontier")
    return gate.write_position_overlay(tmp, source, trial)


def seed_overlay(tmp):
    source = Path("hat/hatSql/query.go").resolve()
    original = source.read_text()
    # Mutually exclusive with transfer_overlay. The working table must
    # still clone the first batch before exposing it to the recursive term.
    refresh = "\t\tfrontier = cloneSQLRows(total)\n"
    if original.count(refresh) != 2 or original.count("ctes[cte.name] = cloneSQLRows(frontier)") != 1:
        raise ValueError("review recursive seed isolation")
    trial = replace_once(original, "\tfrontier := cloneSQLRows(seedRows)\n", "")
    loop = "\tfor len(frontier) > 0 {"
    trial = replace_once(trial.replace(refresh, ""), loop, "\tfrontier := total\n" + loop)
    return gate.write_position_overlay(tmp, source, trial)


def mapped_overlay(tmp):
    source = Path("hat/hatSql/query.go").resolve()
    original = source.read_text()
    # A declared column list creates a private slice and one map per row.
    # Keep the independent frontier and the clone of unprojected seed rows.
    for line in ("seedRows, err := sqlCTEOutputRows(cte, seed)", "frontier := cloneSQLRows(seedRows)",
                 "ctes[cte.name] = cloneSQLRows(frontier)", "mapped := make(SQLRow, len(cte.columns))"):
        if original.count(line) != 1:
            raise ValueError("review mapped seed ownership")
    trial = replace_once(original, "total := cloneSQLRows(seedRows)", """total := seedRows
    if len(cte.columns) == 0 {
        total = cloneSQLRows(seedRows)
    }""")
    return gate.write_position_overlay(tmp, source, trial)


def resources(binary, env, arm, *, spec):
    frames = {}
    for name in ("executeSQLRecursiveCTE", "executeSQLQueryWithMetricsOuter"):
        symbol = "^" + re.escape(TRIGRAM_PACKAGE + name) + "$"
        asm = subprocess.check_output(["go", "tool", "objdump", "-s", symbol, binary], env=env, text=True)
        frames[name] = frame_size(asm, name, package=TRIGRAM_PACKAGE)
    print(arm, frames, flush=True)
    child = dict(env, SQL_SCOPE_HEAP="1", GOMAXPROCS="1", GOMEMLIMIT="off", GOGC="100")
    if spec == MAPPED:
        return frames, sample_queries(binary, child, arm, "TestSQLRecursiveScopeMappedQueries", MAPPED_CASES)
    if spec == SEED:
        return frames, sample_queries(binary, child, arm, "TestSQLRecursiveScopeSeedQueries", SEED_CASES)
    return frames, sample_queries(binary, child, arm, "TestSQLRecursiveScopeQueries", CASES)


def compare(primary, trial):
    frames, costs = primary
    changed, new = trial
    if any(changed[key] > size for key, size in frames.items()):
        raise ValueError("recursive frame grew")
    for key, before in costs.items():
        after = new[key]
        print("query", *key, *before, *after, flush=True)
        if key[0] == "plain" or key[0].startswith("borrowed"):
            if before != after:
                raise ValueError(f"control costs changed {key}")
        elif not all(b < a for a, b in zip(before, after, strict=True)):
            raise ValueError(f"recursive savings missing {key}")


def build_checked(tmp, arm, flags, pattern):
    env = dict(os.environ, TMPDIR=tmp, GOTMPDIR=tmp, GOFLAGS="", GOWORK="off")
    env.pop("SQL_SCOPE_HEAP", None)
    env.pop("SQL76_SCREEN", None)
    binary = Path(tmp) / (arm + ".test")
    started = time.monotonic()
    try:
        subprocess.run(["go", "test", "-mod=readonly", "-c", *flags, "-o", binary, "./hat/hatSql"],
                       env=env, check=True)
    finally:
        print(arm, "build", round(time.monotonic() - started, 2), flush=True)
    output = subprocess.run([binary, "-test.v", "-test.cpu=4", "-test.run=" + pattern],
                            cwd=tmp, env=env, text=True, stdout=subprocess.PIPE)
    if output.returncode:
        print(output.stdout)
        output.check_returncode()
    return binary, env, output.stdout


def check(tmp, arm, flags, measure=False, *, spec):
    binary, env, output = build_checked(tmp, arm, flags, SPEC.test_pattern)
    required = tuple(dict.fromkeys((*spec.required, "SQLRecursiveScopeMappedOwnership")))
    gate.verify_checks(output, replace(spec, required=required))
    print(arm, "recursive scope parity passed", flush=True)
    if measure:
        return resources(binary, env, arm, spec=spec)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--compare", action="store_true")
    layouts = parser.add_mutually_exclusive_group()
    layouts.add_argument("--mapped", action="store_true")
    layouts.add_argument("--seed", action="store_true")
    modes.add_argument("--pair-check", action="store_true")
    modes.add_argument("--paired", action="store_true")
    args = parser.parse_args()
    if args.compare and (args.seed or args.mapped):
        parser.error("choose one recursive layout")
    plan = MAPPED if args.mapped else SEED if args.seed else SPEC
    if args.pair_check:
        trial = layout_for(plan)
        raise SystemExit(0 if gate.paired_binaries(plan, trial, parity_only=True) else 1)
    if args.paired:
        try:
            raise SystemExit(0 if timing(plan) else 1)
        except (RuntimeError, FileExistsError, ValueError) as error:
            raise SystemExit(str(error)) from None
    with tempfile.TemporaryDirectory(prefix="sql-recursive-scope-", dir="/tmp") as tmp:
        try:
            measure = args.compare or plan != SPEC
            primary = check(tmp, "primary", [], measure, spec=plan)
            if measure:
                overlay = layout_for(plan)(tmp)
                compare(primary, check(tmp, plan.candidate, [overlay], True, spec=plan))
                check(tmp, "primary-race", ["-race"], spec=plan)
                check(tmp, plan.candidate + "-race", ["-race", overlay], spec=plan)
        finally:
            print("cleanup_preview=" + tmp, flush=True)
