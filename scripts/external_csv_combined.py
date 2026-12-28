"""Isolate immutable snapshot and reusable record together at ExportCSV."""

import argparse
import os
import re
import subprocess
from pathlib import Path

import fts073_controls as gate
from bloom_restore_frames import TRIGRAM_PACKAGE, frame_size
from sql_row50_probe_screen import replace_once


SPEC = gate.Protocol(
    "BenchmarkCombinedCSV", gate.CSV_EXPORT.cells,
    Path("recovery-artifacts/csv-combined-001/controls.jsonl"), "Test",
    ("CombinedCSV", "CombinedCSVFlush", "SnapshotCSVPrimary", "SnapshotCSVConcurrent",
     "ExternalTablesImportExportAndScanCSVAndJSON"),
    test_pattern="^Test(CombinedCSV|SnapshotCSVPrimary|SnapshotCSVConcurrent|ExternalTablesImportExportAndScanCSVAndJSON)",
    parity_prefix="CombinedCSV/", candidate="combined")


def overlay(tmp):
    source = Path("hat/hatSql/external.go").resolve()
    text = source.read_text()
    fixture = source.with_name("external_csv_export_test.go").read_text()
    start = fixture.index("func reuseCSVRecord(")
    record = fixture[start:fixture.index("\n}", start) + 2]
    signature = "func (tables *ExternalTables) ExportCSV(name string) ([]byte, error) {"
    record = replace_once(record, record.splitlines()[0], signature)
    record = replace_once(record, "tables.Get(name)", "tables.exportTable(name)")
    start = text.index(signature)
    original = text[start:text.index("\n}", start) + 2]
    return gate.write_position_overlay(tmp, source, replace_once(text, original, record))


EXPORT = TRIGRAM_PACKAGE + "(*ExternalTables).ExportCSV"


def callees(arm):
    lookup = {"primary": "Get", "combined": "exportTable"}[arm]
    return (TRIGRAM_PACKAGE + "(*ExternalTables)." + lookup, "fmt.Sprint", "encoding/csv.(*Writer).Write")


def frame_costs(assembly, arm):
    caller = frame_size(assembly, EXPORT, package="")
    paths = [caller]
    for name in callees(arm):
        frame_size(assembly, EXPORT, name, package="")
        paths.append(caller + frame_size(assembly, name, package=""))
    return tuple(paths)


def check_frames(primary, trial):
    for name, old, new in zip(("export", "lookup", "format", "write"), primary, trial, strict=True):
        if new > old:
            raise RuntimeError(f"CSV {name} frame growth: {old} -> {new}")


def frames():
    costs = {}

    def inspect(arm, binary, env):
        selector = "^(" + "|".join(map(re.escape, (EXPORT, *callees(arm)))) + ")$"
        assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary],
                                           env=env, text=True)
        costs[arm] = frame_costs(assembly, arm)
        print(arm, "export lookup format write", *costs[arm], flush=True)

    gate.paired_binaries(SPEC, overlay, parity_only=True, inspect_binary=inspect)
    check_frames(costs[SPEC.baseline], costs[SPEC.candidate])


def heap():
    costs = {}

    def inspect(arm, binary, env):
        modes = ("primary", "reuse", "snapshot") if arm == SPEC.baseline else (arm,)
        for mode in modes:
            for cell in SPEC.cells:
                key = f"{cell}/{mode}"
                settings = dict(env, GOMAXPROCS="1", GOGC="off", GOMEMLIMIT="off",
                                HATRIE_CSV_COMBINATION_COST=key)
                result = subprocess.run([binary, "-test.v", "-test.run=^TestCSVCombinationCost$"],
                                        cwd=binary.parent, env=settings, text=True,
                                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                if result.returncode:
                    raise RuntimeError(result.stdout[-1000:])
                rows = gate.cost_samples(result.stdout, key, "csv", "TestCSVCombinationCost")
                if len(set(rows)) != 1:
                    raise ValueError(f"unstable {key}: {rows}")
                costs[cell, mode] = rows[0]
                print(key, *rows[0], flush=True)

    gate.paired_binaries(SPEC, overlay, parity_only=True, inspect_binary=inspect)
    for cell in SPEC.cells:
        for mode in ("primary", "reuse", "snapshot"):
            for trial, other in zip(costs[cell, "combined"], costs[cell, mode], strict=True):
                if trial > other or (cell not in ("header", "one") and trial == other):
                    raise RuntimeError(f"{cell} missed budget against {mode}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("primary", "heap", "race", "frames"))
    mode = parser.parse_args().mode
    if mode == "frames":
        frames()
        raise SystemExit(0)
    if mode == "heap":
        heap()
        raise SystemExit(0)
    if mode == "race":
        raise SystemExit(0 if gate.paired_binaries(SPEC, overlay, parity_only=True, race=True) else 1)
    raise SystemExit(0 if gate.run(SPEC, parity_only=True) else 1)
