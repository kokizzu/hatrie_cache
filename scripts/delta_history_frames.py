"""Measure amd64 stack frames on isolated SQL parity binaries."""

import argparse
import os
import re
import subprocess
from dataclasses import replace
from functools import partial
from pathlib import Path

from bloom_restore_frames import frame_size
from fts073_controls import FTS207FLOOR, suppressed_floor_overlay
from fts073_controls import RPD204COMPACT, compact_stores_overlay, check_suppression_cases, compact_width_source
from fts073_controls import (ZERO_WIDTH, RPD203, RPD204, RPD204INLINE, RPD205, compact_width_overlay, inline_packing_overlay,
                             RPD207, residual_packing_overlay,
                             RPD207BOOL, bool_packing_overlay,
                             RPD147HEADER, direct_count_overlay,
                             RPD207CARRY, carry_packing_overlay,
                             RPD208WIDE, wide_decode_overlay,
                             RPD208, residual_decode_overlay,
                             FTS209, suppressed_overlay,
                             RPD147TERMINAL, terminal_overlay,
                             FTS167WIDTH, width_count_overlay,
                             FTS207BOUND, suppressed_bound_overlay,
                             FTS207COUNT, suppressed_count_overlay,
                             RPD147SIZE, suppressed_size_overlay,
                             RPD197PLAN, compact_plan_overlay,
                             aligned_packing_overlay, aligned_decode_overlay, RPD205SHIFT, shift_decode_overlay)
from fts073_controls import (FTS031, FTS194, FTS194COUNT, FTS195, RPD202, RPD202D, delta_decode_overlay,
                             counted_compaction_overlay, delta_history_overlay, membership_overlay, minimum_width_overlay,
                             RPD159WIDTH, row_width_overlay,
                             RPD159, buffered_row_overlay,
                             FTS031FILL, FTS195LEFT, fill_membership_overlay, paired_binaries,
                             FTS031STREAM, query_stream_overlay, remaining_width_overlay, token_compaction_overlay,
                             FTS031SIZED, sized_query_overlay)


PACKAGE = "hatrie_cache/hat/hatSql."
CODEC = "hatrie_cache/hat/hatCodec."
NUMERIC = {
    "rpd204compact": (RPD204COMPACT, compact_stores_overlay,
                      ("EncodeCompactUint64",), "compactUint64EncodeBitPackedValues"),
    "fts207floor": (FTS207FLOOR, suppressed_floor_overlay, ("SelectCompactUint64Encoding", "EncodeCompactUint64"), None),
    "rpd197plan": (RPD197PLAN, compact_plan_overlay, ("EncodeCompactUint64",), "compactUint64Plan"),
    "fts167width": (FTS167WIDTH, width_count_overlay, ("SelectCompactUint64Encoding", "EncodeCompactUint64"), None),
    "fts207bound": (FTS207BOUND, suppressed_bound_overlay, ("SelectCompactUint64Encoding", "EncodeCompactUint64"), None),
    "fts207count": (FTS207COUNT, suppressed_count_overlay,
                    ("compactUint64DefaultPayloadSize", "SelectCompactUint64Encoding", "EncodeCompactUint64"), None),
    "rpd147size": (RPD147SIZE, suppressed_size_overlay,
                   ("compactUint64DefaultPayloadSize", "SelectCompactUint64Encoding", "EncodeCompactUint64"), None),
    "fts209": (FTS209, suppressed_overlay, ("decodeCompactUint64DefaultSuppressed", "DecodeCompactUint64"), None),
    "rpd147terminal": (RPD147TERMINAL, terminal_overlay, ("decodeCompactUint64DefaultSuppressed", "DecodeCompactUint64"), None),
    "rpd208wide": (RPD208WIDE, wide_decode_overlay, ("DecodeBitPackedUint64", "DecodeCompactUint64"), None),
    "rpd208": (RPD208, residual_decode_overlay, ("DecodeBitPackedUint64", "DecodeCompactUint64"), None),
    "rpd207": (RPD207, residual_packing_overlay, ("EncodeBitPackedUint64",), None),
    "rpd207bool": (RPD207BOOL, bool_packing_overlay, ("EncodeBoolBitmap",), None),
    "rpd147header": (RPD147HEADER, direct_count_overlay, ("EncodeBitPackedUint64",), None),
    "rpd207carry": (RPD207CARRY, carry_packing_overlay, ("EncodeBitPackedUint64",), None),
    "fts204": (*ZERO_WIDTH["fts204"], ("DecodeBitPackedUint64", "DecodeCompactUint64"), None),
    "rpd206": (*ZERO_WIDTH["rpd206"], ("EncodeBitPackedUint64",), None),
    "rpd203": (RPD203, compact_width_overlay, ("SelectCompactUint64Encoding", "EncodeCompactUint64"), None),
    "rpd204": (RPD204, aligned_packing_overlay, ("EncodeBitPackedUint64",), "compactUint64EncodeBitPackedValues"),
    "rpd204inline": (RPD204INLINE, inline_packing_overlay, ("EncodeBitPackedUint64",), None),
    "rpd205": (RPD205, aligned_decode_overlay, ("DecodeBitPackedUint64", "DecodeCompactUint64"), None),
    "rpd205shift": (RPD205SHIFT, shift_decode_overlay, ("DecodeBitPackedUint64", "DecodeCompactUint64"), None),
    "rpd205advance": (
        replace(RPD205, candidate="advance", receipt=Path("recovery-artifacts/rpd205advance-001/controls.jsonl")),
        partial(aligned_decode_overlay, advance=True), ("DecodeBitPackedUint64", "DecodeCompactUint64"), None),
}

ROWBINARY = (RPD159, buffered_row_overlay, "readSQLRowBinaryStreamRow", "readSQLRowBinaryStreamValue")
ROW_WIDTH = (RPD159WIDTH, row_width_overlay, *ROWBINARY[2:])

TEXT = {
    "fts031": (FTS031, membership_overlay, "textContains", "TextTokens"),
    "fts031fill": (FTS031FILL, fill_membership_overlay, "textContains", "TextTokens"),
    "fts031stream": (FTS031STREAM, query_stream_overlay, "textContains", "scanSQLTerms"),
    "fts031sized": (FTS031SIZED, sized_query_overlay, "textContains", "scanSQLTerms"),
    "fts194": (FTS194, token_compaction_overlay, "textContains", "TextTokens"),
    "fts194count": (FTS194COUNT, counted_compaction_overlay, "textContains", "TextTokens"),
    "fts195": (FTS195, minimum_width_overlay, "textContainsProximity", "TextTokenPositions"),
    "fts195left": (FTS195LEFT, remaining_width_overlay, "textContainsProximity", "TextTokenPositions"),
}


def query_frames(assembly, root, helper):
    return (frame_size(assembly, root, helper, package=PACKAGE),
            frame_size(assembly, helper, package=PACKAGE))


def compare_query(spec, overlay, root, helper):
    def inspect(arm, binary, env):
        called = "TextTokens" if spec in (FTS031STREAM, FTS031SIZED) and arm == "primary" else helper
        selector = "^" + re.escape(PACKAGE) + "(" + root + "|" + called + "|fillSQLTextTerms|TextTokens)$"
        assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary],
                                           env=env, text=True)
        caller, callee = query_frames(assembly, root, called)
        print(f"{arm} {root}={caller} {called}={callee} combined={caller+callee}", flush=True)
        if spec == FTS031STREAM and arm == spec.candidate:
            caller, fallback = query_frames(assembly, root, "TextTokens")
            print(f"{arm} fallback TextTokens={fallback} combined={caller+fallback}", flush=True)
        if spec == FTS031FILL and arm == spec.candidate:
            caller, scan = query_frames(assembly, root, "fillSQLTextTerms")
            print(f"{arm} {root}={caller} fillSQLTextTerms={scan} combined={caller+scan}", flush=True)

    paired_binaries(spec, overlay, parity_only=True, inspect_binary=inspect)


def codec_helper_size(assembly, helper):
    try:
        return frame_size(assembly, helper, package=CODEC)
    except ValueError:
        # Go 1.26 amd64 can save BP without reserving additional stack.
        sections = [s for s in re.split(r"^TEXT ", assembly, flags=re.M)[1:]
                    if s.startswith(CODEC + helper + "(SB) ")]
        if len(sections) != 1:
            raise
        body = sections[0]
        if (not re.search(r"PUSHQ BP\s+[^\n]*MOVQ SP, BP", body)
                or not re.search(r"POPQ BP\s+[^\n]*\bRET\b", body)
                or len(re.findall(r"\bPUSH\w*", body)) != 1
                or re.search(r", SP\b|\bPOP\w* (?!BP\b)", body)):
            raise
        return 8


def codec_frames(assembly, roots, helper=None):
    sizes = tuple(codec_helper_size(assembly, root) if root == "compactUint64DefaultPayloadSize" and not helper
                  else frame_size(assembly, root, helper, package=CODEC) for root in roots)
    if helper:
        sizes += (codec_helper_size(assembly, helper),)
    return sizes


COMPACT_PROFILES = {
    FTS207BOUND.benchmark: "bound",
    FTS207FLOOR.benchmark: "floor",
    RPD204COMPACT.benchmark: "compact",
    RPD203.benchmark: "width",
}


def compact_bytes(spec, output, baseline=None):
    rows = re.findall(r"compact-heap (\w+) wire=(\d+) bytes=(\d+)$", output, re.M)
    cases = [cell for cell in spec.cells if cell.startswith("encode")]
    if spec == RPD204COMPACT:
        cases = ["encode" + cell for cell in spec.cells]
    if not cases or sorted(name for name, _, _ in rows) != sorted(cases):
        raise ValueError("missing or duplicate HCS1 heap results")
    sizes = {name: (int(wire), int(size)) for name, wire, size in rows}
    if any(not 0 < wire <= size for wire, size in sizes.values()):
        raise ValueError("invalid HCS1 allocation size")
    if baseline is not None and sizes != baseline:
        raise ValueError("HCS1 wire or heap size changed")
    return sizes


def inspect_codec(spec, overlay, roots, added_helper):
    profiles = {}
    profile = COMPACT_PROFILES.get(spec.benchmark)
    if profile:
        check_suppression_cases(compact_width_source())

    def inspect(arm, binary, env):
        helper = added_helper if arm == spec.candidate or spec == RPD204COMPACT else None
        if spec == RPD197PLAN and arm == spec.baseline:
            helper = "SelectCompactUint64Encoding"
        names = roots + ((helper,) if helper else ())
        if overlay is suppressed_floor_overlay:
            names += ("compactUint64DefaultBelow" if arm == spec.candidate else "compactUint64DefaultPayloadSize",)
        selector = "^" + re.escape(CODEC) + "(" + "|".join(names) + ")$"
        assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary],
                                           env=env, text=True)
        sizes = codec_frames(assembly, roots, helper)
        if overlay is suppressed_floor_overlay:
            sizes += (codec_helper_size(assembly, names[-1]),)
        print(arm, dict(zip(names, sizes, strict=True)), flush=True)
        if profile:
            settings = dict(env, GODEBUG="memprofilerate=1", GOMAXPROCS="1", HCS1_PROFILE=profile)
            output = subprocess.run([binary, "-test.run=^TestCompactHeap$", "-test.v"],
                                    cwd=binary.parent, env=settings, stdout=subprocess.PIPE, text=True)
            if output.returncode:
                raise RuntimeError(output.stdout)
            baseline = None if arm == spec.baseline else profiles[spec.baseline]
            profiles[arm] = compact_bytes(spec, output.stdout, baseline)
            print(arm, "wire/heap bytes", profiles[arm], flush=True)

    paired_binaries(spec, overlay, parity_only=True, inspect_binary=inspect)


def compare(spec, overlay, name):
    selector = "^" + re.escape(PACKAGE + name) + "$"
    frames = {}

    def inspect(arm, binary, env):
        assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary],
                                           env=env, text=True)
        frames[arm] = frame_size(assembly, name, package=PACKAGE)
        print(f"{arm} {name}={frames[arm]}", flush=True)

    paired_binaries(spec, overlay, parity_only=True, inspect_binary=inspect)
    change = frames[spec.candidate] - frames["primary"]
    print(f"{name} change={change:+d} decision={'hold' if change > 0 else 'pass'}", flush=True)


if __name__ == "__main__":
    os.umask(0o077)
    print(subprocess.check_output(["go", "version"], text=True).strip(), flush=True)
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--rowwidth", action="store_true")
    group.add_argument("--rowbinary", action="store_true")
    group.add_argument("--text", choices=TEXT)
    group.add_argument("--codec", choices=NUMERIC)
    args = parser.parse_args()
    if args.rowwidth:
        compare_query(*ROW_WIDTH)
    elif args.rowbinary:
        compare_query(*ROWBINARY)
    elif args.codec:
        inspect_codec(*NUMERIC[args.codec])
    elif args.text:
        compare_query(*TEXT[args.text])
    else:
        compare(RPD202, delta_history_overlay, "encodeSQLRowBinaryDelta")
        compare(RPD202D, delta_decode_overlay, "DecodeSQLRowBinaryDelta")
