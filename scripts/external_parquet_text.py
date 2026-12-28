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
    parity_prefix="ParquetText/", candidate="direct")


def overlay(tmp):
    source = Path("hat/hatSql/external.go").resolve()
    original = "value = parquet.ValueOf(fmt.Sprint(source)).Level(0, 1, columnIndexes[name])"
    trial = replace_once(source.read_text(), original, """text, ok := source.(string)
                    if !ok {
                        text = fmt.Sprint(source)
                    }
                    value = parquet.ValueOf(text).Level(0, 1, columnIndexes[name])""")
    return gate.write_position_overlay(tmp, source, trial)


def inspect():
    frames, streams, costs = {}, {}, {}

    def check(arm, binary, env):
        name = "(*ExternalTables).WriteParquet"
        selector = "^" + re.escape(TRIGRAM_PACKAGE + name) + "$"
        asm = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], env=env, text=True)
        frames[arm] = frame_size(asm, name, package=TRIGRAM_PACKAGE)
        print(arm, "frame", frames[arm], flush=True)
        for cell in SPEC.cells:
            settings = dict(env, GOMAXPROCS="1", GOGC="100", GOMEMLIMIT="off", HATRIE_PARQUET_TEXT=cell)
            output = subprocess.check_output([binary, "-test.v", "-test.run=^TestParquetTextCost$"],
                                             cwd=binary.parent, env=settings, text=True)
            payload, = re.findall(r"parquet-wire (\S+)$", output, re.M)
            data = base64.b64decode(payload, validate=True)
            if not data or data != streams.setdefault(cell, data):
                raise ValueError(f"{cell}: Parquet bytes differ")
            rows = gate.cost_samples(output, cell, "parquet", "TestParquetTextCost")
            if len(set(rows)) != 1:
                raise ValueError(f"unstable {arm} {cell}: {rows}")
            costs[arm, cell] = rows[0]
            print(arm, cell, len(data), *rows[0], flush=True)

    gate.paired_binaries(SPEC, overlay, parity_only=True, inspect_binary=check)
    if frames[SPEC.candidate] > frames[SPEC.baseline]:
        raise RuntimeError("WriteParquet frame growth")
    for cell in SPEC.cells:
        old, new = costs[SPEC.baseline, cell], costs[SPEC.candidate, cell]
        if new[0] > old[0] or new[1] > old[1] or (cell in ("full", "transfer") and new[1] == old[1]):
            raise RuntimeError(f"{cell}: missed allocation budget")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("primary", "inspect", "race"))
    mode = parser.parse_args().mode
    if mode == "inspect":
        inspect()
    elif mode == "race":
        raise SystemExit(0 if gate.paired_binaries(SPEC, overlay, parity_only=True, race=True) else 1)
    else:
        raise SystemExit(0 if gate.run(SPEC, parity_only=True) else 1)
