"""Check VALUES and CTE scope sharing separately in isolated builds."""

import argparse
import os
import re
import subprocess
import tempfile
import time
from dataclasses import replace
from pathlib import Path

import fts073_controls as gate
from bloom_restore_frames import TRIGRAM_PACKAGE, frame_size
from fts073_controls import write_position_overlay
from sql_row50_probe_screen import replace_once


SPEC = gate.Protocol(
    "BenchmarkSQLScope",
    tuple(f"{name}_{rows}_{workers}" for name in ("plain", "field", "correlated", "lookup", "exists")
          for rows in (1, 256) for workers in (0, 4)),
    Path("recovery-artifacts/sql-scope-001/controls.jsonl"), "Test",
    ("SQLCorrelatedScope", "SQLCorrelatedScopeQueries", "SQLCorrelatedProjectionMatrix",
     "SQLCorrelatedScopeWriters", "SQLCorrelatedScopeWriters/local", "SQLCorrelatedScopeWriters/derived",
     "SQLCorrelatedScopeWriters/join", "SQLCorrelatedScopeWriters/union",
     "SQLCorrelatedStaticProjection", "SQLCorrelatedProjectionControls", "SQLCorrelatedProjectionCTEScope",
     "SQLCorrelatedExistsNotExistsAndScalarSubqueries", "SQLCorrelatedScalarValuesPreserveMatchMissRepeatedAndNullKeys",
     "SQLCorrelatedScalarValuesIgnoresUnrequestedDuplicateKey", "SQLCorrelatedScalarValuesPreservesDuplicateMatchError",
     "SQLCorrelatedScalarValuesPreservesFallbackShapes"),
    test_pattern="^TestSQLCorrelated", parity_prefix="SQLCorrelatedScopeQueries/", candidate="borrow",
    quiet_core=True, core_intervals=12, wait_after_build=True)


CTE = replace(SPEC, candidate="cte", receipt=Path("recovery-artifacts/sql-scope-cte-001/controls.jsonl"))
LATERAL_CASES = ("empty", "values", "lookup", "shadow")
LATERAL = replace(
    SPEC, benchmark="BenchmarkSQLLateralScope", candidate="lateral",
    receipt=Path("recovery-artifacts/sql-lateral-001/controls.jsonl"),
    cells=tuple(f"{name}_{n}_{w}" for name in LATERAL_CASES for n in (1, 256) for w in (0, 4)),
    test_pattern="^TestSQL(Correlated|Lateral)", parity_prefix="SQLLateralScopeQueries/",
    required=SPEC.required + tuple(SPEC.parity_prefix + cell for cell in SPEC.cells) +
    ("SQLLateralJoinEvaluatesDerivedSourceForEachOuterRow", "SQLLateralScopeQueries", "SQLLateralScopeWriters",
     "SQLLateralScopeWriters/local", "SQLLateralScopeWriters/derived",
     "SQLLateralScopeWriters/join", "SQLLateralScopeWriters/union"))


def timing(spec=SPEC):
    from sql_secondary_controls import require_fts205
    trial = trial_overlay(spec)
    require_fts205()
    return gate.paired_binaries(spec, trial)


def trial_overlay(spec):
    if spec == LATERAL:
        return lateral_overlay
    if spec == CTE:
        return cte_overlay
    if spec == SPEC:
        return overlay
    raise ValueError("unexpected SQL scope plan")


def overlay(tmp):
    return scope_overlay(tmp, "VALUES")


def cte_overlay(tmp):
    return scope_overlay(tmp, "CTE")


def scope_overlay(tmp, kind):
    source = Path("hat/hatSql/subquery.go").resolve()
    original = """ctes := make(map[string][]SQLRow, len(row.environment.ctes))
\tfor name, rows := range row.environment.ctes {
\t\tctes[name] = rows
\t}"""
    trial = """ctes := row.environment.ctes
    // Only VALUES leaves without scope writers may read the parent map.
    if q := expr.query; q.from == nil || q.from.kind != "VALUES" ||
        len(q.ctes) != 0 || len(q.joins) != 0 || len(q.unions) != 0 {
        ctes = make(map[string][]SQLRow, len(row.environment.ctes))
        for name, rows := range row.environment.ctes {
            ctes[name] = rows
        }
    }"""
    if kind == "CTE":
        trial = trial.replace("VALUES", "CTE")
    elif kind != "VALUES":
        raise ValueError("unsupported scope source")
    return write_position_overlay(tmp, source, replace_once(source.read_text(), original, trial))


def lateral_overlay(tmp):
    source = Path("hat/hatSql/subquery.go").resolve()
    original = """clonedCTEs := make(map[string][]SQLRow, len(ctes))
\tfor name, rows := range ctes {
\t\tclonedCTEs[name] = rows
\t}"""
    trial = """clonedCTEs := ctes
    if q := source.query; q.from == nil || (q.from.kind != "VALUES" && q.from.kind != "CTE") ||
        len(q.ctes) != 0 || len(q.joins) != 0 || len(q.unions) != 0 {
        clonedCTEs = make(map[string][]SQLRow, len(ctes))
        for name, rows := range ctes {
            clonedCTEs[name] = rows
        }
    }"""
    return write_position_overlay(tmp, source, replace_once(source.read_text(), original, trial))


def query_costs(binary, env, arm, *, lateral=False):
    child = dict(env, SQL_SCOPE_HEAP="1", GOMAXPROCS="1", GOMEMLIMIT="off", GOGC="100")
    test = "TestSQLLateralScopeQueries" if lateral else "TestSQLCorrelatedScopeQueries"
    names = LATERAL_CASES if lateral else ("plain", "field", "correlated", "lookup", "exists")
    return sample_queries(binary, child, arm, test, names)


def sample_queries(binary, child, arm, test, names):
    expected = {(name, n, workers) for name in names
                for n in (1, 256) for workers in (0, 4)}
    costs = {}
    for repeat in range(2):
        out = subprocess.check_output([binary, "-test.v", "-test.cpu=1", f"-test.run=^{test}$"],
                                      cwd=binary.parent, env=child, text=True)
        rows = re.findall(r"scope-query (\w+) (\d+) (\d+) (.+)$", out, re.M)
        if len(rows) != len(expected) or out.count(f"--- PASS: {test} ") != 1:
            raise ValueError("missing whole-query checks")
        seen = set()
        for name, n, workers, samples in rows:
            key = name, int(n), int(workers)
            seen.add(key)
            pairs = re.findall(r"\[(\d+) (\d+)\]", samples)
            if len(pairs) != 5 or len(set(pairs)) != 1:
                raise ValueError(f"unstable {arm} {key} {samples}")
            cost = tuple(map(int, pairs[0]))
            if cost != costs.setdefault(key, cost):
                raise ValueError(f"changed {arm} {key} {costs[key]} to {cost}")
        if seen != expected:
            raise ValueError("unexpected whole-query cases")
        print(arm, "whole-query sample group", repeat, "passed", flush=True)
    return costs


def check(tmp, arm, race, queries=False, *, lateral=False, sites=False):
    env = dict(os.environ, TMPDIR=tmp, GOTMPDIR=tmp, GOFLAGS="", GOWORK="off")
    env.pop("SQL76_SCREEN", None)
    env.pop("SQL_SCOPE_HEAP", None)
    binary = Path(tmp) / f"{arm}-{race}.test"
    flags = ["-race"] if race else []
    if arm == "borrow":
        flags.append(overlay(tmp))
    elif arm == "cte":
        flags.append(cte_overlay(tmp))
    elif arm == "lateral" and lateral:
        flags.append(lateral_overlay(tmp))
    elif arm != "primary":
        raise ValueError("unknown scope arm")
    start = time.monotonic()
    try:
        subprocess.run(["go", "test", "-mod=readonly", "-c", *flags, "-o", binary, "./hat/hatSql"],
                       env=env, check=True)
    finally:
        print(arm, "race", race, "build", round(time.monotonic()-start, 2), flush=True)
    plan = LATERAL if lateral else SPEC
    out = subprocess.check_output([binary, "-test.v", "-test.cpu=4", "-test.run=" + plan.test_pattern],
                                  env=env, cwd=tmp, text=True)
    gate.verify_checks(out, plan)
    print(arm, "passed", len(plan.cells), "queries and", len(plan.required), "checks", flush=True)
    if sites:
        env.update(SQL76_SCREEN="sites", GOMAXPROCS="1", GODEBUG="memprofilerate=1", GOGC="off")
        lines = Path("hat/hatSql/query.go").read_text().splitlines()
        for key, call in (("SQL76_SERIAL", "projectGroup(group)"), ("SQL76_WORKER", "projectGroup(groups[index])")):
            line, = [i for i, src in enumerate(lines, 1) if src.strip().endswith(call)]
            env[key] = str(line)
        start = time.monotonic()
        try:
            subprocess.run([binary, "-test.v", "-test.cpu=1", "-test.run=^TestSQLCorrelatedProjectionMatrix$"],
                           cwd=tmp, env=env, check=True)
        finally:
            print("projection profile seconds", round(time.monotonic()-start, 2), flush=True)
        return
    if race:
        return
    return resources(binary, env, arm, out, queries, lateral=lateral)


def resources(binary, env, arm, out, queries, *, lateral=False):
    frames = {}
    symbols = ["executeSQLQueryWithMetricsOuter", "executeSQLExpressionSubquery"]
    if lateral:
        symbols.append("executeSQLLateralSource")
    for name in symbols:
        symbol = "^" + re.escape(TRIGRAM_PACKAGE + name) + "$"
        asm = subprocess.check_output(["go", "tool", "objdump", "-s", symbol, binary], env=env, text=True)
        frames[name] = frame_size(asm, name, package=TRIGRAM_PACKAGE)
    rows = re.findall(r"scope size=(\d+) shadow=(\w+) workers=(\d+) allocs=(\d+)", out)
    costs = {(size, shadow, workers): int(n) for size, shadow, workers, n in rows}
    if set(costs) != {(s, h, w) for s in ("0", "1", "64") for h in ("false", "true") for w in ("0", "4")}:
        raise ValueError("missing allocation samples")
    print(arm, frames, costs, flush=True)
    return frames, costs, query_costs(binary, env, arm, lateral=lateral) if queries else {}


def compare(primary, borrowed, spec=SPEC, *, lateral=False):
    frames, costs, whole = primary
    trial, new, changed = borrowed
    if any(trial[k] > v for k, v in frames.items()):
        raise ValueError("frame growth")
    for key, old in costs.items():
        if spec == CTE or lateral:
            if new[key] != old:
                raise ValueError(f"VALUES worker changed {key}")
        elif new[key] > old or (key[1] == "false" and new[key] == old):
            raise ValueError(f"missed allocation target {key}")
    for key, before in whole.items():
        after = changed[key]
        print("query", *key, *before, *after, flush=True)
        target = key[0] == "lookup" if spec == CTE else key[0] in ("field", "correlated", "exists")
        if lateral:
            target = key[0] in ("empty", "values", "lookup")
        if not target:
            if before != after:
                raise ValueError(f"fallback changed {key}")
        elif not all(b < a for a, b in zip(before, after, strict=True)):
            raise ValueError(f"missing whole-query savings {key}")


def verify_pair(commands, env, *, spec=SPEC):
    if spec not in (SPEC, CTE, LATERAL):
        raise ValueError("unexpected SQL scope plan")
    lateral = spec == LATERAL
    def inspect(arm):
        binary = commands[arm]
        out = subprocess.check_output([binary, "-test.v", "-test.cpu=4", "-test.run=^TestSQLCorrelatedScope$"],
                                      cwd=binary.parent, env=env, text=True)
        return resources(binary, env, arm, out, True, lateral=lateral)

    compare(inspect(spec.baseline), inspect(spec.candidate), spec, lateral=lateral)


def screen(tmp, queries):
    compare(check(tmp, "primary", False, queries), check(tmp, "borrow", False, queries))
    for arm in ("primary", "borrow"):
        check(tmp, arm, True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    variants = parser.add_mutually_exclusive_group()
    variants.add_argument("--cte", action="store_true")
    variants.add_argument("--lateral", action="store_true")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--queries", action="store_true")
    modes.add_argument("--projection-sites", action="store_true")
    modes.add_argument("--pair-check", action="store_true")
    modes.add_argument("--paired", action="store_true")
    args = parser.parse_args()
    if args.projection_sites and (args.cte or args.lateral):
        parser.error("--projection-sites requires primary")
    plan = LATERAL if args.lateral else CTE if args.cte else SPEC
    if args.pair_check:
        trial = trial_overlay(plan)
        raise SystemExit(0 if gate.paired_binaries(plan, trial, parity_only=True) else 1)
    if args.paired:
        try:
            raise SystemExit(0 if timing(plan) else 1)
        except (RuntimeError, FileExistsError, ValueError) as error:
            raise SystemExit(str(error)) from None
    with tempfile.TemporaryDirectory(prefix="sql-expression-scope-", dir="/tmp") as directory:
        try:
            if args.projection_sites:
                check(directory, "primary", False, sites=True)
            elif args.lateral:
                primary = check(directory, "primary", False, True, lateral=True)
                trial = check(directory, "lateral", False, True, lateral=True)
                compare(primary, trial, lateral=True)
                for arm in ("primary", "lateral"):
                    check(directory, arm, True, lateral=True)
            elif args.cte:
                if not args.queries:
                    parser.error("--cte requires a whole-query mode")
                # Reuse the paired resource checks before the race build.
                if not gate.paired_binaries(CTE, cte_overlay, parity_only=True):
                    raise SystemExit(1)
                check(directory, "cte", True)
            else:
                screen(directory, args.queries)
        finally:
            print("cleanup_preview=" + directory, flush=True)
