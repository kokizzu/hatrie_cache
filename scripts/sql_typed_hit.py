"""Compare one and two copies on typed source cache hits."""

import argparse
import re
import subprocess
import tempfile
from pathlib import Path

from bloom_restore_frames import TRIGRAM_PACKAGE, frame_size
import fts073_controls as gate
from sql_recursive_scope import build_checked
from sql_subquery_scope import sample_queries


CASES = ("cold", "plain", "hit")
SPEC = gate.Protocol(
    "BenchmarkSQLTypedHit",
    tuple(f"{name}_{n}_{w}" for n in (1, 256) for name in CASES for w in (0, 4)),
    Path("recovery-artifacts/sql-typed-hit-001/controls.jsonl"), "Test",
    ("SQLTypedHitOwnership", "SQLTypedHitResolutionCount", "SQLTypedHitQueries",
     "SQLTypedHitRowCopy", "SQLTypedHitFinal", "SQLTypedHitFinal/native",
     "SQLTypedHitFinal/fallback", "SQLTypedHitFinal/nativeError", "SQLTypedHitFinal/fallbackError"),
    test_pattern="^TestSQLTypedHit", parity_prefix="SQLTypedHitQueries/",
    candidate="single", quiet_core=True, core_intervals=12, wait_after_build=True)


def timing():
    from sql_secondary_controls import require_fts205
    require_fts205()
    return gate.paired_binaries(SPEC, overlay)


def verify_pair(commands, env, *, spec):
    if spec != SPEC:
        raise ValueError("unexpected typed hit plan")
    compare(resources(commands[spec.baseline], env, spec.baseline),
            resources(commands[spec.candidate], env, spec.candidate))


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
    return gate.write_position_overlay(tmp, source, trial)


def resolver_frame(binary, env, arm):
    name = "resolveSQLSourceWithPartitionPredicates"
    symbol = "^" + re.escape(TRIGRAM_PACKAGE + name) + "$"
    asm = subprocess.check_output(["go", "tool", "objdump", "-s", symbol, binary], env=env, text=True)
    frame = frame_size(asm, name, package=TRIGRAM_PACKAGE)
    print(arm, "resolver frame", frame, flush=True)
    return frame


def resources(binary, env, arm):
    frame = resolver_frame(binary, env, arm)
    child = dict(env, SQL_SCOPE_HEAP="1", GOMAXPROCS="1", GOMEMLIMIT="off", GOGC="100")
    return frame, sample_queries(binary, child, arm, "TestSQLTypedHitQueries", CASES)


def check(tmp, arm, flags, race=False):
    binary, env, output = build_checked(tmp, arm, flags, SPEC.test_pattern)
    gate.verify_checks(output, SPEC)
    print(arm, "passed", len(SPEC.cells) + len(SPEC.required), "checks", flush=True)
    if not race:
        return resources(binary, env, arm)


def grid_costs(output):
    rows = re.findall(r"\bgrid (\w+) (\d+) (\d+) (\d+) (\d+) (\d+) (\d+)$", output, re.M)
    costs = {}
    expected = [(cell, str(batch)) for cell in SPEC.cells for batch in range(5)]
    if [(cell, batch) for cell, batch, *_ in rows] != expected:
        raise ValueError("incomplete or reordered allocation grid")
    for cell, _, size, count, assertions, switches, tiny in rows:
        name, n, workers = cell.split("_")
        key = name, int(n), int(workers)
        residual = (int(size) - 48 * int(assertions) - 64 * int(switches),
                    int(count) - int(assertions) - int(switches))
        if any(x <= 0 or x % 16 for x in residual):
            raise ValueError(f"unexpected batch total {cell}")
        cost = (*[x // 16 for x in residual], int(tiny))
        if costs.setdefault(key, cost) != cost:
            raise ValueError(f"unstable allocation cost {cell}")
    return {key: cost[:2] for key, cost in costs.items()}


def grid(tmp):
    primary = profile(tmp, "primary", [], full=True)
    if profile(tmp, "control", [], full=True) != primary:
        raise ValueError("identical-source controls disagree")
    compare(primary, profile(tmp, "single", [overlay(tmp)], full=True))


def profile(tmp, arm, flags, *, full=False):
    binary, env, output = build_checked(tmp, arm, flags, SPEC.test_pattern)
    gate.verify_checks(output, SPEC)
    child = dict(env, SQL_TYPED_PROFILE="1", GOMAXPROCS="1", GOMEMLIMIT="off", GOGC="100")
    if full:
        child["SQL_TYPED_PROFILE"] = "grid"
    name = "TestSQLCompiledHitSites"
    result = subprocess.run([binary, "-test.v", "-test.memprofilerate=1", "-test.run=^" + name + "$"],
                            cwd=tmp, env=child, text=True, stdout=subprocess.PIPE, timeout=120)
    print(arm, result.stdout, flush=True)
    result.check_returncode()
    if "--- PASS: " + name + " (" not in result.stdout:
        raise ValueError("missing compiled hit profile")
    if full:
        return resolver_frame(binary, env, arm), grid_costs(result.stdout)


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
    parser = argparse.ArgumentParser()
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--row-check", action="store_true")
    modes.add_argument("--profile", action="store_true")
    modes.add_argument("--grid", action="store_true")
    modes.add_argument("--race-only", action="store_true")
    modes.add_argument("--pair-check", action="store_true")
    modes.add_argument("--paired", action="store_true")
    args = parser.parse_args()
    if args.pair_check:
        raise SystemExit(0 if gate.paired_binaries(SPEC, overlay, parity_only=True) else 1)
    if args.paired:
        try:
            raise SystemExit(0 if timing() else 1)
        except (RuntimeError, FileExistsError, ValueError) as error:
            raise SystemExit(str(error)) from None
    with tempfile.TemporaryDirectory(prefix="sql-typed-hit-", dir="/tmp") as tmp:
        try:
            if args.grid:
                grid(tmp)
                raise SystemExit(0)
            if args.profile:
                profile(tmp, "primary", [])
                profile(tmp, "single", [overlay(tmp)])
                raise SystemExit(0)
            if args.row_check:
                _, _, out = build_checked(tmp, "primary", [], SPEC.test_pattern)
                gate.verify_checks(out, SPEC)
                print(out, flush=True)
                raise SystemExit(0)
            if not args.race_only:
                primary = check(tmp, "primary", [])
                flag = overlay(tmp)
                compare(primary, check(tmp, "single", [flag]))
            else:
                flag = overlay(tmp)
            check(tmp, "primary-race", ["-race"], race=True)
            check(tmp, "single-race", ["-race", flag], race=True)
        finally:
            print("cleanup_preview=" + tmp, flush=True)
