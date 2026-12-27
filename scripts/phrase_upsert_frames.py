"""Compare a private sort buffer with CH-U13's current phrase upsert."""

import argparse
from dataclasses import replace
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


PACKED = replace(SPEC, candidate="packed", pairs=8, duration="200ms", wait_after_build=True,
                 receipt=Path("recovery-artifacts/chu13packed-001/controls.jsonl"),
                 required=SPEC.required + ("CHU13PackedBoundaries",),
                 test_pattern=SPEC.test_pattern.replace("CHU13Scratch", "CHU13Scratch|CHU13Packed"))


def inputs():
    source = Path("hat/hatDataStructure/ch025_token_postings_index.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("chu13_scratch_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "324ba0eef678dedbf6ce1976e1c32e9086f652a1d2b8855a1aac3d72e00ca462"
            or hashlib.sha256(fixture).hexdigest() != "273a9bdfea6b99d3f555e9d83ada0ac640c2a3f2c2c55bf46472b45d2dce39a4"):
        raise RuntimeError("review phrase scratch inputs against CP4402")
    return source, raw


def packed_overlay(tmp):
    source, raw = inputs()
    fixture = source.with_name("chu13_packed_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "30502bec0068f8473f23523cb72cd3c83b6d38968c21f8091c0bbc0cc4e856d1":
        raise RuntimeError("review packed token boundaries against CP4403")
    old = ("orderedTokens = tokenPostingsOrderedTokens(text)\n"
           "\t\ttokens = tokenPostingsUniqueTokens(append([]string(nil), orderedTokens...))")
    if raw.count(old.encode()) != 1:
        raise RuntimeError("missing phrase-only tokenizer")
    text = raw.decode().replace(old, "orderedTokens, tokens = tokenPostingsPhraseTokens(text)")
    return write_position_overlay(tmp, source, text + """
func tokenPostingsPhraseTokens(text string) ([]string, []string) {
	split := func(r rune) bool { return !isTokenPostingsRune(r) }
	n := 0
	for range strings.FieldsFuncSeq(text, split) {
		n++
	}
	if n > int(^uint(0)>>1)/2 {
		ordered := tokenPostingsOrderedTokens(text)
		return ordered, tokenPostingsUniqueTokens(append([]string(nil), ordered...))
	}
	both := make([]string, 2*n)
	ordered, work := both[:0:n], both[n:]
	for word := range strings.FieldsFuncSeq(text, split) {
		ordered = append(ordered, strings.ToLower(word))
	}
	copy(work, ordered)
	return ordered, tokenPostingsUniqueTokens(work)
}
""")


def overlay(tmp):
    source, raw = inputs()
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
    parser = argparse.ArgumentParser()
    parser.add_argument("--packed", choices=("frames", "race", "paired"))
    args = parser.parse_args()
    spec, build = (PACKED, packed_overlay) if args.packed else (SPEC, overlay)
    if args.packed in ("race", "paired"):
        race = args.packed == "race"
        ok = paired_binaries(spec, build, parity_only=race, race=race)
        raise SystemExit(0 if ok else 1)
    frames = {}
    symbol = "(*TokenPostingsIndex).Upsert"

    def inspect(arm, binary, env):
        selector = "^" + re.escape(PACKAGE + symbol) + "$"
        assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], env=env, text=True)
        frames[arm] = frame_size(assembly, symbol)
        print(f"{arm} Upsert frame={frames[arm]}", flush=True)

    paired_binaries(spec, build, parity_only=True, inspect_binary=inspect)
    print("frame decision:", "reject" if frames[spec.candidate] > frames["primary"] else "pass")


if __name__ == "__main__":
    main()
