"""Compare a private sort buffer with CH-U13's current phrase upsert."""

import hashlib
import os
from pathlib import Path
import re
import subprocess

from bloom_restore_frames import PACKAGE, frame_size
from fts073_controls import FTS149, Protocol, paired_binaries, write_position_overlay


SPEC = Protocol(
    "BenchmarkCHU13Scratch", ("eight", "nine", "sixteen", "seventeen", "unchanged", "long", "base", "ranked"),
    Path("recovery-artifacts/chu13scratch-001/controls.jsonl"), "Test",
    FTS149.required + ("FTS198PhraseOrder", "CHU13ScratchCorpus"),
    package=FTS149.package, parity_prefix="CHU13Scratch/", candidate="scratch",
    test_pattern="^Test(CHU13Scratch|CHU13PhrasePostingsIndex|CH025TokenPostingsIndex|CHU48RankedTokenPostingsIndex|FTS149|FTS198)")


def overlay(tmp):
    source = Path("hat/hatDataStructure/ch025_token_postings_index.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("chu13_scratch_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "324ba0eef678dedbf6ce1976e1c32e9086f652a1d2b8855a1aac3d72e00ca462"
            or hashlib.sha256(fixture).hexdigest() != "273a9bdfea6b99d3f555e9d83ada0ac640c2a3f2c2c55bf46472b45d2dce39a4"):
        raise RuntimeError("review phrase scratch inputs against CP4402")
    old = "tokens = tokenPostingsUniqueTokens(append([]string(nil), orderedTokens...))"
    new = """var scratch [16]string
		var work []string
		if len(orderedTokens) <= len(scratch) {
			work = scratch[:0]
		}
		tokens = tokenPostingsUniqueTokens(append(work, orderedTokens...))"""
    if raw.count(old.encode()) != 1:
        raise RuntimeError("missing phrase-only copy")
    return write_position_overlay(tmp, source, raw.decode().replace(old, new))


def main():
    os.umask(0o077)
    frames = {}
    symbol = "(*TokenPostingsIndex).Upsert"

    def inspect(arm, binary, env):
        selector = "^" + re.escape(PACKAGE + symbol) + "$"
        assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], env=env, text=True)
        frames[arm] = frame_size(assembly, symbol)
        print(f"{arm} Upsert frame={frames[arm]}", flush=True)

    paired_binaries(SPEC, overlay, parity_only=True, inspect_binary=inspect)
    print("frame decision:", "reject" if frames["scratch"] > frames["primary"] else "pass")


if __name__ == "__main__":
    main()
