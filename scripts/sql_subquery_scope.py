"""Check VALUES scope sharing without changing the installed executor."""

import argparse
import os
import re
import subprocess
import tempfile
import time
from pathlib import Path

from bloom_restore_frames import TRIGRAM_PACKAGE, frame_size
from fts073_controls import write_position_overlay
from sql_row50_probe_screen import replace_once


def overlay(tmp):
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
    return write_position_overlay(tmp, source, replace_once(source.read_text(), original, trial))


def query_costs(binary, env, arm):
    child = dict(env, SQL_SCOPE_HEAP="1", GOMAXPROCS="1", GOMEMLIMIT="off", GOGC="100")
    expected = {(name, n, workers) for name in ("plain", "field", "correlated", "lookup", "exists")
                for n in (1, 256) for workers in (0, 4)}
    costs = {}
    for repeat in range(2):
        out = subprocess.check_output([binary, "-test.v", "-test.cpu=1", "-test.run=^TestSQLCorrelatedScopeQueries$"],
                                      cwd=binary.parent, env=child, text=True)
        rows = re.findall(r"scope-query (\w+) (\d+) (\d+) (.+)$", out, re.M)
        if len(rows) != len(expected) or out.count("--- PASS: TestSQLCorrelatedScopeQueries ") != 1:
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


def check(tmp, arm, race, queries=False):
    env = dict(os.environ, TMPDIR=tmp, GOTMPDIR=tmp, GOFLAGS="", GOWORK="off")
    env.pop("SQL76_SCREEN", None)
    env.pop("SQL_SCOPE_HEAP", None)
    binary = Path(tmp) / f"{arm}-{race}.test"
    flags = ["-race"] if race else []
    if arm == "borrow":
        flags.append(overlay(tmp))
    start = time.monotonic()
    try:
        subprocess.run(["go", "test", "-mod=readonly", "-c", *flags, "-o", binary, "./hat/hatSql"],
                       env=env, check=True)
    finally:
        print(arm, "race", race, "build", round(time.monotonic()-start, 2), flush=True)
    out = subprocess.check_output([binary, "-test.v", "-test.cpu=4", "-test.run=^TestSQLCorrelated"],
                                  env=env, cwd=tmp, text=True)
    passed = re.findall(r"^--- PASS: (TestSQLCorrelated\w+) ", out, re.M)
    required = {"TestSQLCorrelatedScope", "TestSQLCorrelatedProjectionMatrix", "TestSQLCorrelatedScopeQueries"}
    if len(set(passed)) < 11 or not required <= set(passed):
        raise ValueError("missing SQL scope tests")
    print(arm, "passed", len(passed), flush=True)
    if race:
        return
    frames = {}
    for name in ("executeSQLQueryWithMetricsOuter", "executeSQLExpressionSubquery"):
        symbol = "^" + re.escape(TRIGRAM_PACKAGE + name) + "$"
        asm = subprocess.check_output(["go", "tool", "objdump", "-s", symbol, binary], env=env, text=True)
        frames[name] = frame_size(asm, name, package=TRIGRAM_PACKAGE)
    rows = re.findall(r"scope size=(\d+) shadow=(\w+) workers=(\d+) allocs=(\d+)", out)
    costs = {(size, shadow, workers): int(n) for size, shadow, workers, n in rows}
    if set(costs) != {(s, h, w) for s in ("0", "1", "64") for h in ("false", "true") for w in ("0", "4")}:
        raise ValueError("missing allocation samples")
    print(arm, frames, costs, flush=True)
    return frames, costs, query_costs(binary, env, arm) if queries else {}


def screen(tmp, queries):
    frames, costs, whole = check(tmp, "primary", False, queries)
    trial, new, changed = check(tmp, "borrow", False, queries)
    if any(trial[k] > v for k, v in frames.items()):
        raise ValueError("frame growth")
    for key, old in costs.items():
        if new[key] > old or (key[1] == "false" and new[key] == old):
            raise ValueError(f"missed allocation target {key}")
    for key, before in whole.items():
        after = changed[key]
        print("query", *key, *before, *after, flush=True)
        if key[0] in ("plain", "lookup"):
            if before != after:
                raise ValueError(f"fallback changed {key}")
        elif not all(b < a for a, b in zip(before, after, strict=True)):
            raise ValueError(f"missing whole-query savings {key}")
    for arm in ("primary", "borrow"):
        check(tmp, arm, True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--queries", action="store_true")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="sql-expression-scope-", dir="/tmp") as directory:
        try:
            screen(directory, args.queries)
        finally:
            print("cleanup_preview=" + directory, flush=True)
