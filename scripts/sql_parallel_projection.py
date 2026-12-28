"""Check parallel SQL projection without changing the production checkout."""

import argparse
import re
import subprocess
import tempfile
from pathlib import Path

from bloom_restore_frames import TRIGRAM_PACKAGE, frame_size
import fts073_controls as gate
from sql_recursive_scope import build_checked
from sql_row50_probe_screen import replace_once
from sql_typed_hit import SPEC as TYPED, profile_binary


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
    binary, env, output = build_checked(tmp, arm, flags, "^TestSQL(ParallelProjection$|TypedHit)")
    gate.verify_checks(output, TYPED)
    for name in ("all", "none", "gaps", "ordered", "distinct", "window"):
        if "--- PASS: TestSQLParallelProjection/" + name + " " not in output:
            raise ValueError("missing projection check " + name)
    print(arm, "parallel projection parity passed", flush=True)
    return binary, env


def measure(tmp, arm, flags):
    binary, env = build(tmp, arm, flags)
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
    parser.add_argument("--compare", action="store_true")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="sql-projection-", dir="/tmp") as tmp:
        try:
            if args.compare:
                primary = measure(tmp, "primary", [])
                if measure(tmp, "control", []) != primary:
                    raise ValueError("unchanged projection controls disagree")
                flag = overlay(tmp)
                compare(primary, measure(tmp, "compact", [flag]))
                build(tmp, "primary-race", ["-race"])
                build(tmp, "compact-race", ["-race", flag])
            else:
                build(tmp, "primary", [])
        finally:
            print("cleanup_preview=" + tmp, flush=True)
