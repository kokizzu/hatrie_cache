"""Measure amd64 stack frames on isolated SQL parity binaries."""

import argparse
import os
import re
import subprocess

from bloom_restore_frames import frame_size
from fts073_controls import (FTS031, FTS194, FTS194COUNT, FTS195, RPD202, RPD202D, delta_decode_overlay,
                             counted_compaction_overlay, delta_history_overlay, membership_overlay, minimum_width_overlay,
                             FTS031FILL, FTS195LEFT, fill_membership_overlay, paired_binaries,
                             FTS031STREAM, query_stream_overlay, remaining_width_overlay, token_compaction_overlay,
                             FTS031SIZED, sized_query_overlay)


PACKAGE = "hatrie_cache/hat/hatSql."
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
    parser.add_argument("--text", choices=TEXT)
    args = parser.parse_args()
    if args.text:
        compare_query(*TEXT[args.text])
    else:
        compare(RPD202, delta_history_overlay, "encodeSQLRowBinaryDelta")
        compare(RPD202D, delta_decode_overlay, "DecodeSQLRowBinaryDelta")
