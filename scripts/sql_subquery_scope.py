"""Check VALUES scope sharing without changing the installed executor."""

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


def check(tmp, arm, race):
    env = dict(os.environ, TMPDIR=tmp, GOTMPDIR=tmp, GOFLAGS="", GOWORK="off")
    env.pop("SQL76_SCREEN", None)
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
    if len(set(passed)) < 10 or not {"TestSQLCorrelatedScope", "TestSQLCorrelatedProjectionMatrix"} <= set(passed):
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
    return frames, costs


def screen(tmp):
    frames, costs = check(tmp, "primary", False)
    trial, new = check(tmp, "borrow", False)
    if any(trial[k] > v for k, v in frames.items()):
        raise ValueError("frame growth")
    for key, old in costs.items():
        if new[key] > old or (key[1] == "false" and new[key] == old):
            raise ValueError(f"missed allocation target {key}")
    for arm in ("primary", "borrow"):
        check(tmp, arm, True)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="sql-expression-scope-", dir="/tmp") as directory:
        try:
            screen(directory)
        finally:
            print("cleanup_preview=" + directory, flush=True)
