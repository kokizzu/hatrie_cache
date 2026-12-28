"""Check the public Parquet writer on plain strings and formatting fallbacks."""

import argparse
import base64
import re
import subprocess
from pathlib import Path

import fts073_controls as gate
from bloom_restore_frames import TRIGRAM_PACKAGE, frame_size
from sql_row50_probe_screen import replace_once


SPEC = gate.Protocol(
    "BenchmarkParquetText", ("empty", "one", "mixed", "numbers", "partial", "full", "tail", "transfer", "nulls"),
    Path("recovery-artifacts/parquet-text-001/controls.jsonl"), "Test",
    ("ParquetText", "ParquetTextErrors", "ExternalTablesWriteArrowAndParquet"),
    test_pattern="^Test(ParquetText(Errors)?|ExternalTablesWriteArrowAndParquet)$",
    parity_prefix="ParquetText/", candidate="direct", quiet_core=True, core_intervals=12, wait_after_build=True)


def overlay(tmp):
    source = Path("hat/hatSql/external.go").resolve()
    original = "value = parquet.ValueOf(fmt.Sprint(source)).Level(0, 1, columnIndexes[name])"
    trial = replace_once(source.read_text(), original, """text, ok := source.(string)
                    if !ok {
                        text = fmt.Sprint(source)
                    }
                    value = parquet.ValueOf(text).Level(0, 1, columnIndexes[name])""")
    return gate.write_position_overlay(tmp, source, trial)


def timing():
    from sql_secondary_controls import require_fts205
    require_fts205()
    return gate.paired_binaries(SPEC, overlay)


def verify_pair(commands, env):
    """Check the exact executables that will be timed, before warmup."""
    inspect(commands, env)


def inspect(commands=None, settings=None):
    wire_only = commands is not None
    frames, streams, costs = {}, {}, {}

    def check(arm, binary, env):
        name = "(*ExternalTables).WriteParquet"
        selector = "^" + re.escape(TRIGRAM_PACKAGE + name) + "$"
        asm = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], env=env, text=True)
        frames[arm] = frame_size(asm, name, package=TRIGRAM_PACKAGE)
        print(arm, "frame", frames[arm], flush=True)
        for cell in SPEC.cells:
            child = dict(env, GOMAXPROCS="1", GOGC="100", GOMEMLIMIT="off", HATRIE_PARQUET_TEXT=cell,
                         HATRIE_PARQUET_WIRE_ONLY="1" if wire_only else "0")
            output = subprocess.check_output([binary, "-test.v", "-test.run=^TestParquetTextCost$"],
                                             cwd=binary.parent, env=child, text=True)
            if output.count("--- PASS: TestParquetTextCost ") != 1:
                raise ValueError(f"{cell}: missing Parquet check")
            payload, = re.findall(r"parquet-wire (\S+)$", output, re.M)
            data = base64.b64decode(payload, validate=True)
            if not data or data != streams.setdefault(cell, data):
                raise ValueError(f"{cell}: Parquet bytes differ")
            if wire_only:
                print(arm, cell, len(data), flush=True)
                continue
            rows = gate.cost_samples(output, cell, "parquet", "TestParquetTextCost")
            if len(set(rows)) != 1:
                raise ValueError(f"unstable {arm} {cell}: {rows}")
            costs[arm, cell] = rows[0]
            print(arm, cell, len(data), *rows[0], flush=True)

    if wire_only:
        for arm in (SPEC.baseline, SPEC.candidate):
            check(arm, commands[arm], settings)
    else:
        gate.paired_binaries(SPEC, overlay, parity_only=True, inspect_binary=check)
    if frames[SPEC.candidate] > frames[SPEC.baseline]:
        raise RuntimeError("WriteParquet frame growth")
    if wire_only:
        return
    for cell in SPEC.cells:
        old, new = costs[SPEC.baseline, cell], costs[SPEC.candidate, cell]
        if new[0] > old[0] or new[1] > old[1] or (cell in ("full", "transfer") and new[1] == old[1]):
            raise RuntimeError(f"{cell}: missed allocation budget")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("primary", "inspect", "race", "wire", "paired"))
    mode = parser.parse_args().mode
    if mode == "paired":
        try:
            raise SystemExit(0 if timing() else 1)
        except (RuntimeError, FileExistsError, ValueError) as error:
            raise SystemExit(str(error)) from None
    elif mode == "wire":
        raise SystemExit(0 if gate.paired_binaries(SPEC, overlay, parity_only=True) else 1)
    elif mode == "inspect":
        inspect()
    elif mode == "race":
        raise SystemExit(0 if gate.paired_binaries(SPEC, overlay, parity_only=True, race=True) else 1)
    else:
        raise SystemExit(0 if gate.run(SPEC, parity_only=True) else 1)
