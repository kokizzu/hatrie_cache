"""Check external table schema lookup against the unmodified registration path."""

import argparse
import os
import re
import subprocess
import tempfile
import time
from dataclasses import replace
from pathlib import Path

import fts073_controls as gate
from bloom_restore_frames import TRIGRAM_PACKAGE, frame_size
from sql_row50_probe_screen import overlay_files, replace_once


SPEC = gate.Protocol(
    "BenchmarkRegisterLookup", ("empty", "small", "eight", "nine", "dense", "wide", "sparse"),
    Path("recovery-artifacts/register-lookup-001/controls.jsonl"), "Test",
    ("RegisterLookup", "ExternalTablesRegisterCopiesCallerRows",
     "ExternalTablesImportCSVReaderStreamsAndEnforcesLimits",
     "ExternalTablesImportJSONEachRowReaderIsAtomicAndBounded",
     "ExternalTablesImportExportAndScanCSVAndJSON", "ExternalTablesImportJSONConcurrentSnapshots"),
    test_pattern="^Test(RegisterLookup|ExternalTables)", parity_prefix="RegisterLookup/", candidate="lookup")

TIMING = replace(SPEC, cells=tuple(f"{name}/{mode}" for name in SPEC.cells for mode in ("copied", "owned")),
                 quiet_core=True, core_intervals=12, wait_after_build=True)


def timing():
    from sql_secondary_controls import require_fts205
    require_fts205()
    return gate.paired_binaries(TIMING, overlay)


def lookup_source(text):
    start = text.index("func externalTableColumns(")
    end = text.index("\n}", start)
    normalizer = text[start:end]
    # Leave other callers of the normalizer alone in the experiment.
    helper = replace_once(normalizer, "externalTableColumns(columns []string) ([]string, error) {",
                          """registrationColumns(table *ExternalTable, name string) error {
    columns := table.Columns""")
    helper = helper.replace("return nil, fmt.Errorf", "return fmt.Errorf")
    start = text.index("columns, err := externalTableColumns(table.Columns)")
    end = text.index("table.Columns = columns", start) + len("table.Columns = columns")
    validate = text[text.index("for rowIndex, row := range table.Rows", start):end]
    validate = replace_once(validate, "if !externalTableHasColumn(columns, column) {",
                            "if _, ok := seen[column]; !ok {")
    validate = replace_once(validate, "table.Columns = columns", "table.Columns = result")
    helper = replace_once(helper, "return result, nil", validate + "\n    return nil")
    text = replace_once(text, text[start:end], """if err := registrationColumns(&table, name); err != nil {
        return err
    }""")
    text = replace_once(text, "if cloneRows {", """return tables.publishRegistration(name, table, cloneRows)
}

func (tables *ExternalTables) publishRegistration(name string, table ExternalTable, cloneRows bool) error {
    if cloneRows {""")
    return text + "\n" + helper + "\n}\n"


def overlay(tmp):
    source = Path("hat/hatSql/external.go").resolve()
    return gate.write_position_overlay(tmp, source, lookup_source(source.read_text()))


def count_work():
    # Only run the serial fixture with instrumentation. A lookup is not
    # equivalent in cost to a string comparison.
    source = Path("hat/hatSql/external.go").resolve()
    fixture = source.with_name("external_register_lookup_test.go")
    for arm in ("primary", "lookup"):
        text = source.read_text()
        if arm == "lookup":
            text = lookup_source(text)
            anchor = "if _, ok := seen[column]; !ok {"
        else:
            anchor = "if column == name {"
        text = replace_once(text, anchor, "registerProbes++\n" + anchor)
        text += "\nvar registerProbes int\n"
        tests = replace_once(fixture.read_text(), 'table.Columns[0] = " column_000 "',
                             'table.Columns[0] = " column_000 "\nregisterProbes = 0')
        check = """expected := 0
        for _, row := range want.Rows {
            for columnIndex, column := range want.Columns {
                if _, ok := row[column]; ok {
                    expected += columnIndex + 1
                }
            }
        }"""
        if arm == "lookup":
            check = "expected := 0; for _, row := range want.Rows { expected += len(row) }"
        check += """
        if registerProbes != expected { t.Fatalf("probes %d, want %d", registerProbes, expected) }
        t.Logf("probes %s clone=%t count=%d", c.name, clone, registerProbes)
        """
        tests = replace_once(tests, 'table.Columns[0] = "changed"', check + 'table.Columns[0] = "changed"')
        with tempfile.TemporaryDirectory(prefix="register-lookup-001-work-", dir="/tmp") as tmp:
            started = time.monotonic()
            try:
                flag = overlay_files(Path(tmp), {source: text, fixture: tests})
                env = dict(os.environ, TMPDIR=tmp, GOTMPDIR=tmp, GOFLAGS="", GOWORK="off")
                env["GOCACHE"] = gate.build_cache(SPEC, tmp + "/cache")
                output = subprocess.check_output(
                    ["go", "test", "-mod=readonly", flag, "-count=1", "-v", "-run", "^TestRegisterLookup$",
                     SPEC.package], text=True, env=env)
                for cell in SPEC.cells:
                    for clone in ("true", "false"):
                        key = f"probes {cell} clone={clone} count="
                        if output.count(key) != 1:
                            raise RuntimeError("missing " + key)
                        print(arm, key + output.split(key)[1].splitlines()[0])
            finally:
                print(f"{arm} elapsed={time.monotonic()-started:.2f}s cleanup_preview={tmp}")
        if Path(tmp).exists():
            raise RuntimeError("scratch remains")


def fixed_cost(output, cell):
    rows = gate.cost_samples(output, cell, "register", "TestRegisterCosts")
    if len(set(rows)) != 1:
        raise ValueError(f"unstable registration costs {cell}: {rows}")
    return rows[0]


def check_cost(cell, baseline, candidate):
    if any(new > old for old, new in zip(baseline, candidate, strict=True)):
        raise RuntimeError(f"{cell} heap growth {baseline} -> {candidate}")


def heap():
    costs = {}

    def inspect(arm, binary, env):
        for name in SPEC.cells:
            for ownership in ("copied", "owned"):
                cell = f"{name}/{ownership}"
                settings = dict(env, GOMAXPROCS="1", GOGC="off", GOMEMLIMIT="off",
                                HATRIE_REGISTER_COST=cell)
                output = subprocess.check_output(
                    [binary, "-test.v", "-test.run=^TestRegisterCosts$"],
                    cwd=binary.parent, env=settings, text=True)
                cost = fixed_cost(output, cell)
                costs[arm, cell] = cost
                print(arm, cell, *cost, flush=True)

    gate.paired_binaries(SPEC, overlay, parity_only=True, inspect_binary=inspect)
    for name in SPEC.cells:
        for ownership in ("copied", "owned"):
            cell = f"{name}/{ownership}"
            check_cost(cell, costs[SPEC.baseline, cell], costs[SPEC.candidate, cell])


def compare(race):
    totals = {}
    callers = {}

    def inspect(arm, binary, env):
        caller = "(*ExternalTables).registerExternalTable"
        helper = "externalTableColumns" if arm == "primary" else "registrationColumns"
        publish = "(*ExternalTables).publishRegistration"
        selector = "^(" + "|".join(re.escape(TRIGRAM_PACKAGE + n) for n in (caller, helper, publish)) + ")$"
        asm = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], env=env, text=True)
        outer = frame_size(asm, caller, helper, package=TRIGRAM_PACKAGE)
        inner = frame_size(asm, helper, package=TRIGRAM_PACKAGE)
        totals[arm] = outer + inner
        callers[arm] = outer
        if arm == "lookup":
            frame_size(asm, caller, publish, package=TRIGRAM_PACKAGE)
            callers[arm] += frame_size(asm, publish, package=TRIGRAM_PACKAGE)
        print(f"{arm} registration={outer} validation={inner} combined={totals[arm]} "
              f"publication={callers[arm]}", flush=True)

    gate.paired_binaries(TIMING, overlay, parity_only=True, race=race,
                         inspect_binary=None if race else inspect)
    if not race and any(cost["lookup"] > cost["primary"] for cost in (callers, totals)):
        raise RuntimeError("registration frame growth")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("primary", "frames", "race", "work", "heap", "paired"))
    mode = parser.parse_args().mode
    if mode == "paired":
        try:
            raise SystemExit(0 if timing() else 1)
        except (RuntimeError, FileExistsError, ValueError) as error:
            raise SystemExit(str(error)) from None
    if mode == "heap":
        heap()
        raise SystemExit(0)
    if mode == "work":
        count_work()
        raise SystemExit(0)
    if mode == "primary":
        raise SystemExit(0 if gate.run(SPEC, parity_only=True) else 1)
    compare(mode == "race")
