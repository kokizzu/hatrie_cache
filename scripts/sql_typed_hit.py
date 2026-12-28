"""Compare one and two copies on typed source cache hits."""

import re
import subprocess
import tempfile
from pathlib import Path

from bloom_restore_frames import TRIGRAM_PACKAGE, frame_size
from fts073_controls import write_position_overlay
from sql_recursive_scope import build_checked
from sql_subquery_scope import sample_queries


CASES = ("cold", "plain", "hit")


def overlay(tmp):
    source = Path("hat/hatSql/query.go").resolve()
    original = source.read_text()
    call = "validated, err := validateSQLSourceFieldTypes(source, cloneSQLRows(rows))"
    if original.count(call) != 2:
        raise ValueError("review CACHE and FINAL hit sites")
    # Typed validation already allocates a new slice and copies each row.
    trial = original.replace(call, """if len(source.fieldTypes) == 0 {
                    rows = cloneSQLRows(rows)
                }
                validated, err := validateSQLSourceFieldTypes(source, rows)""")
    return write_position_overlay(tmp, source, trial)


def resources(binary, env, arm):
    name = "resolveSQLSourceWithPartitionPredicates"
    symbol = "^" + re.escape(TRIGRAM_PACKAGE + name) + "$"
    asm = subprocess.check_output(["go", "tool", "objdump", "-s", symbol, binary], env=env, text=True)
    frame = frame_size(asm, name, package=TRIGRAM_PACKAGE)
    print(arm, "resolver frame", frame, flush=True)
    child = dict(env, SQL_SCOPE_HEAP="1", GOMAXPROCS="1", GOMEMLIMIT="off", GOGC="100")
    return frame, sample_queries(binary, child, arm, "TestSQLTypedHitQueries", CASES)


def check(tmp, arm, flags, race=False):
    binary, env, output = build_checked(tmp, arm, flags, "^TestSQLTypedHit")
    names = ["Ownership", "ResolutionCount", "Queries"]
    names.extend(f"Queries/{case}_{n}_{w}" for case in CASES for n in (1, 256) for w in (0, 4))
    for name in names:
        if f"--- PASS: TestSQLTypedHit{name} " not in output:
            raise ValueError(f"missing typed source check {name}")
    print(arm, "passed", len(names), "checks", flush=True)
    if not race:
        return resources(binary, env, arm)


def compare(primary, trial):
    frame, costs = primary
    changed, new = trial
    if changed > frame:
        raise ValueError("resolver frame grew")
    for key, before in costs.items():
        after = new[key]
        print("query", *key, *before, *after, flush=True)
        if key[0] != "hit":
            if before != after:
                raise ValueError(f"control changed {key}")
        elif not all(b < a for a, b in zip(before, after, strict=True)):
            raise ValueError(f"missing typed savings {key}")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="sql-typed-hit-", dir="/tmp") as tmp:
        try:
            primary = check(tmp, "primary", [])
            flag = overlay(tmp)
            compare(primary, check(tmp, "single", [flag]))
            check(tmp, "primary-race", ["-race"], race=True)
            check(tmp, "single-race", ["-race", flag], race=True)
        finally:
            print("cleanup_preview=" + tmp, flush=True)
