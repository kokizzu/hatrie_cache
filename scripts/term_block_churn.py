"""FTS-197 retained heap check on the phrase parity binaries. No timing."""

import argparse
from dataclasses import replace
import hashlib
import os
from pathlib import Path
import re
from statistics import median
import subprocess

from bloom_restore_frames import PACKAGE, frame_size
from fts073_controls import paired_binaries, write_position_overlay
from phrase_upsert_frames import SPEC, inputs


CASES = ("released", "first", "last")
CHURN = replace(SPEC, candidate="block", receipt=Path("recovery-artifacts/fts197-001/controls.jsonl"),
                required=SPEC.required + tuple("FTS197Churn/" + case for case in CASES),
                test_pattern=SPEC.test_pattern.replace("FTS198", "FTS198|FTS197"))


def term_inputs():
    source, raw = inputs()
    fixture = source.with_name("fts197_churn_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "97388b6c682b7080659e3c54201955b24dee616c3fb7d7bae691e98fb29407b5":
        raise RuntimeError("review FTS-197 churn inputs")
    start, marker, rest = raw.decode().partition("func (index *TokenPostingsIndex) resolveTermIDsLocked(tokens []string) []uint32 {")
    body, end, tail = rest.partition("func (index *TokenPostingsIndex) lookupTermIDsLocked")
    if not marker or not end or body.count("strings.Clone(token)") != 2:
        raise RuntimeError("unexpected term ownership path")
    return source, start + marker, body, end + tail


def overlay(tmp):
    source, start, body, tail = term_inputs()
    # Tokens are unique here. Copy only misses, including singletons, off the source document.
    setup = """
    total := 0
    for _, token := range tokens {
        if _, exists := index.termIDs[token]; !exists {
            total += len(token)
        }
    }
    var block strings.Builder
    block.Grow(total)
    for _, token := range tokens {
        if _, exists := index.termIDs[token]; !exists {
            block.WriteString(token)
        }
    }
    remaining := block.String()
    take := func(token string) string {
        stored := remaining[:len(token)]
        remaining = remaining[len(token):]
        return stored
    }
"""
    body = body.replace("strings.Clone(token)", "take(token)")
    return write_position_overlay(tmp, source, start + setup + body + tail)


def pair_overlay(tmp):
    source, start, body, tail = term_inputs()
    fixture = source.with_name("fts197_pairs_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "1e667a54ee86b6651d5e7733384788431015ba039d697491d4ede3f04625da3a":
        raise RuntimeError("review FTS-197 pair inputs")
    # Upsert supplies distinct terms under the write lock. A paired successor
    # cannot become a hit before the next iteration.
    copy = """
        stored := pending
        pending = ""
        if stored == "" {
            if tokenIndex+1 < len(tokens) && len(token) < 16 {
                next := tokens[tokenIndex+1]
                if len(next) <= 16-len(token) {
                    if _, exists := index.termIDs[next]; !exists {
                        pair := token + next
                        stored, pending = pair[:len(token)], pair[len(token):]
                    }
                }
            }
            if stored == "" {
                stored = strings.Clone(token)
            }
        }
        var termID uint32"""
    body = body.replace("strings.Clone(token)", "stored").replace("var termID uint32", copy)
    return write_position_overlay(tmp, source, start + "\n    var pending string" + body + tail)


def inspect_frame(arm, binary, env):
    symbol = "(*TokenPostingsIndex).resolveTermIDsLocked"
    selector = "^" + re.escape(PACKAGE + symbol) + "$"
    assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], env=env, text=True)
    print(f"{arm} {symbol} frame={frame_size(assembly, symbol)}", flush=True)


def inspect(arm, binary, env):
    for run in range(3):
        output = subprocess.check_output([binary, "-test.run=" + pattern, "-test.cpu=1", "-test.v"],
                                         cwd=binary.parent, env=env, text=True)
        if run == 0 and pairs:
            for case in allocation_cases:
                value, = re.findall(rf"FTS197 {case} allocs=(\d+)", output)
                print(f"{arm} {case} allocs={value}")
        for case in cases:
            value, = re.findall(rf"FTS197 {case} retained=(-?\d+)", output)
            print(f"{arm} run={run+1} {case} retained={value}", flush=True)
            samples[arm, case].append(int(value))


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--pairs", action="store_true")
    mode.add_argument("--pair-frames", action="store_true")
    args = parser.parse_args()
    pairs = args.pairs or args.pair_frames
    spec, pattern, cases = CHURN, "^TestFTS197Churn$", CASES
    if pairs:
        allocation_cases = ("short", "sixteen", "seventeen", "mixed", "single")
        cases += ("a", "z")
        pattern = "^TestFTS197(Churn|Pairs|ShortSurvivors)$"
        spec = replace(CHURN, candidate="pairs", receipt=Path("recovery-artifacts/fts197-002/controls.jsonl"),
                       required=CHURN.required + tuple("FTS197Pairs/" + c for c in allocation_cases)
                       + ("FTS197ShortSurvivors/a", "FTS197ShortSurvivors/z"))
    if args.pair_frames:
        paired_binaries(spec, pair_overlay, parity_only=True, inspect_binary=inspect_frame)
        raise SystemExit(0)
    arms = ("primary", spec.candidate)
    samples = {(arm, case): [] for arm in arms for case in cases}
    paired_binaries(spec, pair_overlay if pairs else overlay, parity_only=True, inspect_binary=inspect)
    for case in cases:
        a, b = (median(samples[arm, case]) for arm in arms)
        print(f"{case} primary={a} {spec.candidate}={b} change={b-a}")
