"""Check parallel SQL projection without changing the production checkout."""

import argparse
import re
import subprocess
import tempfile
from dataclasses import replace
from pathlib import Path

from bloom_restore_frames import TRIGRAM_PACKAGE, frame_size
import fts073_controls as gate
from sql_recursive_scope import build_checked
from sql_row50_probe_screen import replace_once
from sql_typed_hit import SPEC as TYPED, profile_binary


SPEC = replace(
    TYPED, benchmark="BenchmarkSQLParallelProjection", candidate="compact",
    receipt=Path("recovery-artifacts/sql-projection-001/controls.jsonl"),
    cells=TYPED.cells + tuple(f"{name}_256_{w}" for name in ("keep", "half", "drop") for w in (0, 4)),
    test_pattern="^TestSQL(ParallelProjection$|TypedHit)", parity_prefix="SQLParallelProjection/",
    required=TYPED.required + tuple(TYPED.parity_prefix + cell for cell in TYPED.cells) +
    tuple("SQLParallelProjection/" + name for name in ("all", "none", "gaps", "ordered", "distinct", "window")))


def timing():
    from sql_secondary_controls import require_fts205
    require_fts205()
    return gate.paired_binaries(SPEC, overlay)


def verify_pair(commands, env, *, spec):
    if spec != SPEC:
        raise ValueError("unexpected projection plan")
    binary = commands[spec.baseline]
    primary = resources(binary, env, spec.baseline)
    if measure(binary.parent, "control", []) != primary:
        raise ValueError("unchanged projection controls disagree")
    compare(primary, resources(commands[spec.candidate], env, spec.candidate))


def overlay(tmp):
    source = Path("hat/hatSql/query.go").resolve()
    text = source.read_text()
    start = "out := make([]sqlQueryOutput, 0, len(groups))"
    alloc = "projected := make([]sqlQueryOutput, len(groups))"
    join = "groupWait.Wait()"
    emit = "out = append(out, projected[index])"
    if not text.index(start) < text.index(alloc) < text.index(join) < text.index(emit):
        raise ValueError("review parallel projection order")
    # Each worker owns a distinct slot. After Wait the write index can
    # never exceed the read index. Drop duplicates left by compaction.
    trial = replace_once(text, alloc, "projected := out[:len(groups)]")
    end = emit + "\n\t\t\t}\n\t\t}"
    trial = replace_once(trial, end, end + "\n\t\tclear(projected[len(out):])")
    return gate.write_position_overlay(tmp, source, trial)


def build(tmp, arm, flags):
    binary, env, output = build_checked(tmp, arm, flags, SPEC.test_pattern)
    gate.verify_checks(output, SPEC)
    print(arm, "parallel projection parity passed", flush=True)
    return binary, env


def grouped(tmp, arm, flags):
    binary, env = build(tmp, arm, flags)
    lines = Path("hat/hatSql/query.go").read_text().splitlines()
    child = dict(env, GOMAXPROCS="1", GOMEMLIMIT="off", GOGC="100", SQL_PROJECTION_ARM=arm)
    for key, code in (("OUTPUT", "out := make([]sqlQueryOutput, 0, len(groups))"),
                      ("SCRATCH", "projected := make([]sqlQueryOutput, len(groups))")):
        number, = [i for i, line in enumerate(lines, 1) if line.strip() == code]
        child["SQL_PROJECTION_" + key] = str(number)
    name = "TestSQLGroupedProjectionSites"
    result = subprocess.run([binary, "-test.v", "-test.memprofilerate=1", "-test.run=^" + name + "$"],
                            cwd=tmp, env=child, text=True, stdout=subprocess.PIPE, timeout=120)
    print(arm, result.stdout, flush=True)
    result.check_returncode()
    rows = re.findall(r"projection (\w+) (\d+) sites=(\d+)/(\d+) raw=(\d+)/(\d+)$", result.stdout, re.M)
    expected = [(cell, str(i)) for cell in SPEC.cells[len(TYPED.cells):] for i in range(5)]
    if ("--- PASS: " + name + " (" not in result.stdout or
            [(cell, batch) for cell, batch, *_ in rows] != expected):
        raise ValueError("missing grouped allocation checks")
    return [(int(out), int(scratch)) for _, _, out, scratch, _, _ in rows]


def measure(tmp, arm, flags):
    binary, env = build(tmp, arm, flags)
    return resources(binary, env, arm)


def resources(binary, env, arm):
    name = "executeSQLQueryWithMetricsOuter"
    symbol = "^" + re.escape(TRIGRAM_PACKAGE + name) + "$"
    asm = subprocess.check_output(["go", "tool", "objdump", "-s", symbol, binary], env=env, text=True)
    frame = frame_size(asm, name, package=TRIGRAM_PACKAGE)
    print(arm, "executor frame", frame, flush=True)
    resolver, costs = profile_binary(binary, env, arm, full=True)
    return (frame, resolver), costs


def compare(primary, trial):
    frames, costs = primary
    changed, new = trial
    if any(b > a for a, b in zip(frames, changed, strict=True)):
        raise ValueError("projection frame grew")
    for key, before in costs.items():
        after = new[key]
        print("query", *key, *before, *after, flush=True)
        if key[1:] == (256, 4):
            if not all(b < a for a, b in zip(before, after, strict=True)):
                raise ValueError(f"missing projection savings {key}")
        elif before != after:
            raise ValueError(f"control changed {key}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--compare", action="store_true")
    modes.add_argument("--groups", action="store_true")
    modes.add_argument("--pair-check", action="store_true")
    modes.add_argument("--paired", action="store_true")
    modes.add_argument("--race-only", action="store_true")
    args = parser.parse_args()
    if args.pair_check:
        raise SystemExit(0 if gate.paired_binaries(SPEC, overlay, parity_only=True) else 1)
    if args.paired:
        try:
            raise SystemExit(0 if timing() else 1)
        except (RuntimeError, FileExistsError, ValueError) as error:
            raise SystemExit(str(error)) from None
    with tempfile.TemporaryDirectory(prefix="sql-projection-", dir="/tmp") as tmp:
        try:
            if args.groups:
                primary = grouped(tmp, "primary", [])
                if grouped(tmp, "control", []) != primary:
                    raise ValueError("unchanged grouped allocation sites disagree")
                trial = grouped(tmp, "compact", [overlay(tmp)])
                if any((out, 0) != after for (out, _), after in zip(primary, trial, strict=True)):
                    raise ValueError("grouped output allocation changed")
                raise SystemExit(0)
            if args.compare:
                primary = measure(tmp, "primary", [])
                if measure(tmp, "control", []) != primary:
                    raise ValueError("unchanged projection controls disagree")
                flag = overlay(tmp)
                compare(primary, measure(tmp, "compact", [flag]))
            elif args.race_only:
                flag = overlay(tmp)
            if args.compare or args.race_only:
                build(tmp, "primary-race", ["-race"])
                build(tmp, "compact-race", ["-race", flag])
            else:
                build(tmp, "primary", [])
        finally:
            print("cleanup_preview=" + tmp, flush=True)
