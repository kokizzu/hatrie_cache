"""Check the public Parquet writer on plain strings and formatting fallbacks."""

import argparse
import base64
import re
import subprocess
from dataclasses import replace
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


BLOCK = replace(SPEC, benchmark="BenchmarkParquetBlock", candidate="block",
                cells=("below", "block", "above", "single", "eight", "nine", *SPEC.cells),
                receipt=Path("recovery-artifacts/parquet-block-001/controls.jsonl"))


COMBINED = replace(BLOCK, benchmark="BenchmarkParquetCombined", candidate="combined",
                   cells=("crossing", *BLOCK.cells),
                   receipt=Path("recovery-artifacts/parquet-combined-001/controls.jsonl"))


FORWARD = replace(COMBINED, candidate="forward",
                  required=(*COMBINED.required, "ParquetTextFormatting"),
                  test_pattern=COMBINED.test_pattern.replace("(Errors)?", "(Errors|Formatting)?"),
                  receipt=Path("recovery-artifacts/parquet-forward-001/controls.jsonl"))


FORWARD_BLOCKS = replace(FORWARD, candidate="forwardBlocks",
                         receipt=Path("recovery-artifacts/parquet-forward-blocks-001/controls.jsonl"))


ORDINAL = replace(FORWARD, candidate="ordinal",
                  receipt=Path("recovery-artifacts/parquet-ordinal-001/controls.jsonl"))


def ordinal_overlay(tmp, arm="ordinal"):
    if arm != "ordinal":
        raise ValueError("unexpected ordinal arm")
    source = Path("hat/hatSql/external.go").resolve()
    # externalParquetColumns rejects duplicate names and preserves schema order.
    trial = replace_once(source.read_text(), """\tcolumnIndexes := make(map[string]int, len(columns))
\tfor index, column := range columns {
\t\tcolumnIndexes[column] = index
\t}
""", "")
    trial = replace_once(trial, "columnIndexes[name]", "column")
    return gate.write_position_overlay(tmp, source, trial)


def overlay(tmp):
    source = Path("hat/hatSql/external.go").resolve()
    return gate.write_position_overlay(tmp, source, direct_text(source.read_text()))


def direct_text(text):
    original = "value = parquet.ValueOf(fmt.Sprint(source)).Level(0, 1, columnIndexes[name])"
    return replace_once(text, original, """text, ok := source.(string)
                    if !ok {
                        text = fmt.Sprint(source)
                    }
                    value = parquet.ValueOf(text).Level(0, 1, columnIndexes[name])""")


def timing(spec=SPEC):
    from sql_secondary_controls import require_fts205, require_passing_trial
    if spec not in (SPEC, BLOCK, COMBINED, FORWARD, FORWARD_BLOCKS, ORDINAL):
        raise ValueError("unexpected Parquet timing plan")
    require_fts205()
    if spec == ORDINAL:
        return gate.paired_binaries(spec, ordinal_overlay)
    if spec == FORWARD:
        return gate.paired_binaries(spec, forward_overlay)
    if spec in (COMBINED, FORWARD_BLOCKS):
        require_passing_trial(FORWARD if spec == FORWARD_BLOCKS else SPEC)
        require_passing_trial(BLOCK)
        return gate.paired_binaries(spec, combined_overlay)
    return gate.paired_binaries(spec, block_overlay if spec == BLOCK else overlay)


def verify_pair(commands, env, *, spec=SPEC):
    """Check the exact executables that will be timed, before warmup."""
    inspect(commands, env, spec=spec)


def block_overlay(tmp):
    source = Path("hat/hatSql/external.go").resolve()
    return gate.write_position_overlay(tmp, source, block_rows(source.read_text()))


def block_rows(text):
    original = """rows := make([]parquet.Row, 0, end-start)
\t\tfor _, row := range table.Rows[start:end] {
\t\t\tparquetRow := make(parquet.Row, len(columns))"""
    trial = replace_once(text, original, """rows := make([]parquet.Row, end-start)
        const blockRows = 2048
        if len(columns) <= 8 {
            for first := 0; first+blockRows <= len(rows); first += blockRows {
                values := make(parquet.Row, blockRows*len(columns))
                for i := range blockRows {
                    rows[first+i] = values[:len(columns):len(columns)]
                    values = values[len(columns):]
                }
            }
        }
        for i, row := range table.Rows[start:end] {
            parquetRow := rows[i]
            if parquetRow == nil {
                parquetRow = make(parquet.Row, len(columns))
            }""")
    return replace_once(trial, "rows = append(rows, parquetRow)", "rows[i] = parquetRow")


def forward_overlay(tmp, arm="forward"):
    if arm == "direct":
        return overlay(tmp)
    if arm != "forward":
        raise ValueError("unknown Parquet forwarding layout")
    source = Path("hat/hatSql/external.go").resolve()
    return gate.write_position_overlay(tmp, source, forward_text(source.read_text()))


def forward_text(text):
    original = "value = parquet.ValueOf(fmt.Sprint(source)).Level(0, 1, columnIndexes[name])"
    return replace_once(text, original, """if _, plain := source.(string); !plain {
                        source = fmt.Sprint(source)
                    }
                    value = parquet.ValueOf(source).Level(0, 1, columnIndexes[name])""")


def forward_budget(costs, cell):
    strict = cell in ("crossing", "full", "transfer")
    for arm in ("primary", "direct"):
        for new, old in zip(costs["forward", cell], costs[arm, cell], strict=True):
            if new > old or (strict and new == old):
                return False
    return True


def combined_overlay(tmp, arm="combined"):
    if arm == "forward":
        return forward_overlay(tmp)
    if arm == "direct":
        return overlay(tmp)
    if arm == "block":
        return block_overlay(tmp)
    if arm not in ("combined", "forwardBlocks"):
        raise ValueError("unknown Parquet layout")
    source = Path("hat/hatSql/external.go").resolve()
    transform = forward_text if arm == "forwardBlocks" else direct_text
    return gate.write_position_overlay(tmp, source, transform(block_rows(source.read_text())))


def combined_budget(costs, cell, spec=COMBINED):
    string_arm = "forward" if spec == FORWARD_BLOCKS else "direct"
    base, direct, block, new = (costs[arm, cell] for arm in ("primary", string_arm, "block", spec.candidate))
    if any(new[i] > ref[i] for ref in (base, direct, block) for i in (0, 1)):
        return False
    if cell in ("full", "transfer", "crossing") and max(direct[1], block[1]) >= base[1]:
        return False
    return base[1] - new[1] >= (base[1] - direct[1]) + (base[1] - block[1])


def inspect(commands=None, settings=None, *, spec=SPEC, wire_only=False):
    wire_only = wire_only or commands is not None
    frames, streams, costs = {}, {}, {}

    def check(arm, binary, env):
        name = "(*ExternalTables).WriteParquet"
        selector = "^" + re.escape(TRIGRAM_PACKAGE + name) + "$"
        asm = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], env=env, text=True)
        frames[arm] = frame_size(asm, name, package=TRIGRAM_PACKAGE)
        print(arm, "frame", frames[arm], flush=True)
        for cell in spec.cells:
            child = dict(env, GOMAXPROCS="1", GOGC="100", GOMEMLIMIT="off", HATRIE_PARQUET_TEXT=cell,
                         HATRIE_PARQUET_BLOCK_COST="0" if spec == SPEC else "1",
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

    if commands is not None:
        for arm in (spec.baseline, spec.candidate):
            check(arm, commands[arm], settings)
    else:
        trial = {SPEC: overlay, BLOCK: block_overlay, COMBINED: combined_overlay,
                 FORWARD: forward_overlay, FORWARD_BLOCKS: combined_overlay, ORDINAL: ordinal_overlay}[spec]
        gate.paired_binaries(spec, trial, parity_only=True, inspect_binary=check)
    if spec == FORWARD and commands is None and set(frames) != {"primary", "direct", "forward"}:
        raise RuntimeError("missing Parquet forwarding reference")
    if spec in (COMBINED, FORWARD_BLOCKS) and commands is None:
        string_arm = "forward" if spec == FORWARD_BLOCKS else "direct"
        if set(frames) != {"primary", string_arm, "block", spec.candidate}:
            raise RuntimeError("missing Parquet reference build")
    if max(frames.values()) > frames[spec.baseline]:
        raise RuntimeError("WriteParquet frame growth")
    if wire_only:
        return
    targets = (("block", "above", "single", "eight", "partial", "full", "tail", "transfer", "nulls")
               if spec == BLOCK else ("full", "transfer"))
    for cell in spec.cells:
        if spec == FORWARD:
            if not forward_budget(costs, cell):
                raise RuntimeError(f"{cell}: missed forwarding allocation budget")
            continue
        if spec in (COMBINED, FORWARD_BLOCKS):
            if not combined_budget(costs, cell, spec):
                raise RuntimeError(f"{cell}: missed combined allocation budget")
            continue
        old, new = costs[spec.baseline, cell], costs[spec.candidate, cell]
        if spec == ORDINAL:
            if any(b > a or (cell == "nine" and b == a) for a, b in zip(old, new, strict=True)):
                raise RuntimeError(f"{cell}: missed ordinal allocation budget")
            continue
        if new[0] > old[0] or new[1] > old[1] or (cell in targets and new[1] == old[1]):
            raise RuntimeError(f"{cell}: missed allocation budget")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("primary", "inspect", "race", "wire", "paired",
                                         "block-primary", "block-wire", "block-inspect", "block-race", "block-paired",
                                         "combined-primary", "combined-wire", "combined-inspect", "combined-race",
                                         "combined-pair-wire", "combined-paired",
                                         "forward-primary", "forward-wire", "forward-inspect", "forward-race",
                                         "forward-pair-wire", "forward-paired",
                                         "forward-blocks-wire", "forward-blocks-inspect",
                                         "ordinal-wire", "ordinal-inspect", "ordinal-race", "ordinal-paired",
                                         "forward-blocks-race", "forward-blocks-paired"))
    mode = parser.parse_args().mode
    if mode == "ordinal-race":
        ok = gate.paired_binaries(ORDINAL, ordinal_overlay, parity_only=True, race=True)
        raise SystemExit(0 if ok else 1)
    if mode in ("ordinal-wire", "ordinal-inspect"):
        inspect(spec=ORDINAL, wire_only=mode == "ordinal-wire")
        raise SystemExit(0)
    if mode == "forward-blocks-race":
        ok = gate.paired_binaries(FORWARD_BLOCKS, combined_overlay, parity_only=True, race=True)
        raise SystemExit(0 if ok else 1)
    if mode in ("forward-blocks-wire", "forward-blocks-inspect"):
        inspect(spec=FORWARD_BLOCKS, wire_only=mode == "forward-blocks-wire")
        raise SystemExit(0)
    if mode == "forward-pair-wire":
        raise SystemExit(0 if gate.paired_binaries(FORWARD, forward_overlay, parity_only=True) else 1)
    if mode == "forward-race":
        raise SystemExit(0 if gate.paired_binaries(FORWARD, forward_overlay, parity_only=True, race=True) else 1)
    if mode in ("forward-wire", "forward-inspect"):
        inspect(spec=FORWARD, wire_only=mode == "forward-wire")
        raise SystemExit(0)
    if mode == "forward-primary":
        raise SystemExit(0 if gate.run(FORWARD, parity_only=True) else 1)
    if mode == "combined-pair-wire":
        raise SystemExit(0 if gate.paired_binaries(COMBINED, combined_overlay, parity_only=True) else 1)
    if mode == "combined-race":
        raise SystemExit(0 if gate.paired_binaries(COMBINED, combined_overlay, parity_only=True, race=True) else 1)
    if mode in ("combined-wire", "combined-inspect"):
        inspect(spec=COMBINED, wire_only=mode == "combined-wire")
        raise SystemExit(0)
    if mode == "combined-primary":
        raise SystemExit(0 if gate.run(COMBINED, parity_only=True) else 1)
    if mode == "block-primary":
        raise SystemExit(0 if gate.run(BLOCK, parity_only=True) else 1)
    if mode == "block-race":
        raise SystemExit(0 if gate.paired_binaries(BLOCK, block_overlay, parity_only=True, race=True) else 1)
    if mode == "block-wire":
        raise SystemExit(0 if gate.paired_binaries(BLOCK, block_overlay, parity_only=True) else 1)
    if mode == "block-inspect":
        inspect(spec=BLOCK)
        raise SystemExit(0)
    plans = {"paired": SPEC, "block-paired": BLOCK, "combined-paired": COMBINED,
             "forward-paired": FORWARD, "forward-blocks-paired": FORWARD_BLOCKS, "ordinal-paired": ORDINAL}
    if mode in plans:
        try:
            raise SystemExit(0 if timing(plans[mode]) else 1)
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
