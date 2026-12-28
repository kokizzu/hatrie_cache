"""Evaluate bounded Arrow record builder reservation on the public export path."""

import argparse
import base64
import re
import subprocess
from pathlib import Path

import fts073_controls as gate
from bloom_restore_frames import TRIGRAM_PACKAGE, frame_size
from sql_row50_probe_screen import replace_once


SPEC = gate.Protocol(
    "BenchmarkArrowReserve", ("empty", "one", "small", "above", "below64", "exact64",
                              "above64", "exact128", "partial", "full", "tail", "transfer", "nulls"),
    Path("recovery-artifacts/arrow-reserve-001/controls.jsonl"), "Test",
    ("ArrowReserve", "ArrowReserveErrors", "ExternalTablesImportExportArrow", "ExternalTablesWriteArrowAndParquet"),
    test_pattern="^Test(ArrowReserve|ExternalTablesImportExportArrow|ExternalTablesWriteArrowAndParquet)",
    parity_prefix="ArrowReserve/", candidate="reserve", quiet_core=True, core_intervals=12, wait_after_build=True)


def overlay(tmp):
    source = Path("hat/hatSql/external.go").resolve()
    anchor = "builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)"
    trial = replace_once(source.read_text(), anchor, anchor + """
        // v18.4.1 rounds strictly up. Match incremental growth and
        // leave all short batches, including empty records, alone.
        if end-start == externalExportBatchRows {
            builder.Reserve(externalExportBatchRows - 1)
        }""")
    return gate.write_position_overlay(tmp, source, trial)


def timing():
    from sql_secondary_controls import require_fts205
    require_fts205()
    return gate.paired_binaries(SPEC, overlay)


def verify_pair(commands, env):
    """Compare IPC and stack on the same executables selected for timing."""
    inspect(True, commands, env)


def inspect(wire_only, commands=None, settings=None):
    frames, streams, costs = {}, {}, {}

    def check(arm, binary, env):
        name = "(*ExternalTables).WriteArrow"
        selector = "^" + re.escape(TRIGRAM_PACKAGE + name) + "$"
        asm = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], env=env, text=True)
        frames[arm] = frame_size(asm, name, package=TRIGRAM_PACKAGE)
        print(arm, "frame", frames[arm], flush=True)
        for cell in SPEC.cells:
            settings = dict(env, GOMAXPROCS="1", GOGC="100", GOMEMLIMIT="off", HATRIE_ARROW_BATCH_COST=cell,
                            HATRIE_ARROW_WIRE_ONLY="1" if wire_only else "0")
            result = subprocess.run([binary, "-test.v", "-test.run=^TestArrowBatchCost$"],
                                    cwd=binary.parent, env=settings, text=True, stdout=subprocess.PIPE)
            if result.returncode:
                raise RuntimeError(result.stdout[-400:])
            if result.stdout.count("--- PASS: TestArrowBatchCost ") != 1:
                raise ValueError(f"{cell}: missing Arrow check")
            payload, = re.findall(r"arrow-ipc (\S+)$", result.stdout, re.M)
            data = base64.b64decode(payload, validate=True)
            reference = streams.setdefault(cell, data)
            if not data or reference != data:
                first = next((i for i, (a, b) in enumerate(zip(reference, data)) if a != b),
                             min(len(reference), len(data)))
                raise ValueError(f"{cell}: IPC mismatch sizes {len(reference)}/{len(data)} at {first}, "
                                 f"{reference[first:first+8].hex()}/{data[first:first+8].hex()}")
            if wire_only:
                print(arm, cell, len(data), flush=True)
                continue
            rows = gate.cost_samples(result.stdout, cell, "arrow", "TestArrowBatchCost")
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
        raise RuntimeError("WriteArrow frame growth")
    if wire_only:
        return
    for cell in SPEC.cells:
        old, new = costs[SPEC.baseline, cell], costs[SPEC.candidate, cell]
        if new[0] > old[0] or new[1] > old[1] or (cell in ("full", "tail", "transfer", "nulls") and new[0] == old[0]):
            raise RuntimeError(f"{cell}: missed allocation budget")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("primary", "inspect", "wire", "race", "paired"))
    mode = parser.parse_args().mode
    if mode == "paired":
        try:
            raise SystemExit(0 if timing() else 1)
        except (RuntimeError, FileExistsError, ValueError) as error:
            raise SystemExit(str(error)) from None
    if mode == "wire":
        raise SystemExit(0 if gate.paired_binaries(SPEC, overlay, parity_only=True) else 1)
    if mode == "inspect":
        inspect(False)
        raise SystemExit(0)
    if mode == "race":
        raise SystemExit(0 if gate.paired_binaries(SPEC, overlay, parity_only=True, race=True) else 1)
    raise SystemExit(0 if gate.run(SPEC, parity_only=True) else 1)
