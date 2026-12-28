"""Check recursive CTE working-table ownership and allocation costs."""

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
from sql_subquery_scope import sample_queries


CASES = ("plain", "wide", "deep")


def transfer_overlay(tmp):
    source = Path("hat/hatSql/query.go").resolve()
    original = source.read_text()
    # Both initial and subsequent batches must already be private.
    for line in ("frontier := cloneSQLRows(seedRows)", "frontier = cloneSQLRows(frontierNext)"):
        if original.count(line) != 1:
            raise ValueError("review recursive scope ownership")
    trial = replace_once(original, "ctes[cte.name] = cloneSQLRows(frontier)", "ctes[cte.name] = frontier")
    return write_position_overlay(tmp, source, trial)


def resources(binary, env, arm):
    frames = {}
    for name in ("executeSQLRecursiveCTE", "executeSQLQueryWithMetricsOuter"):
        symbol = "^" + re.escape(TRIGRAM_PACKAGE + name) + "$"
        asm = subprocess.check_output(["go", "tool", "objdump", "-s", symbol, binary], env=env, text=True)
        frames[name] = frame_size(asm, name, package=TRIGRAM_PACKAGE)
    print(arm, frames, flush=True)
    child = dict(env, SQL_SCOPE_HEAP="1", GOMAXPROCS="1", GOMEMLIMIT="off", GOGC="100")
    return frames, sample_queries(binary, child, arm, "TestSQLRecursiveScopeQueries", CASES)


def compare(primary, trial):
    frames, costs = primary
    changed, new = trial
    if any(changed[key] > size for key, size in frames.items()):
        raise ValueError("recursive frame grew")
    for key, before in costs.items():
        after = new[key]
        print("query", *key, *before, *after, flush=True)
        if key[0] == "plain":
            if before != after:
                raise ValueError(f"nonrecursive costs changed {key}")
        elif not all(b < a for a, b in zip(before, after, strict=True)):
            raise ValueError(f"recursive savings missing {key}")


def check(tmp, arm, flags, measure=False):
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
    output = subprocess.run([binary, "-test.v", "-test.cpu=4", "-test.run=^TestSQLRecursiveScope"],
                            cwd=tmp, env=env, text=True, stdout=subprocess.PIPE)
    if output.returncode:
        print(output.stdout)
        output.check_returncode()
    names = ["Ownership", "Semantics", "Queries"]
    names.extend(f"Queries/{case}_{n}_{w}" for case in CASES for n in (1, 256) for w in (0, 4))
    for name in names:
        if f"--- PASS: TestSQLRecursiveScope{name} " not in output.stdout:
            raise RuntimeError(f"missing recursive scope test {name}")
    print(arm, "recursive scope parity passed", flush=True)
    if measure:
        return resources(binary, env, arm)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--compare", action="store_true")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="sql-recursive-scope-", dir="/tmp") as tmp:
        try:
            primary = check(tmp, "primary", [], args.compare)
            if args.compare:
                overlay = transfer_overlay(tmp)
                compare(primary, check(tmp, "transfer", [overlay], True))
                check(tmp, "primary-race", ["-race"])
                check(tmp, "transfer-race", ["-race", overlay])
        finally:
            print("cleanup_preview=" + tmp, flush=True)
