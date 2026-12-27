"""FTS-197 retained heap check on the phrase parity binaries. No timing."""

from dataclasses import replace
import hashlib
import os
from pathlib import Path
import re
from statistics import median
import subprocess

from fts073_controls import paired_binaries, write_position_overlay
from phrase_upsert_frames import SPEC, inputs


CASES = ("released", "first", "last")
CHURN = replace(SPEC, candidate="block", receipt=Path("recovery-artifacts/fts197-001/controls.jsonl"),
                required=SPEC.required + tuple("FTS197Churn/" + case for case in CASES),
                test_pattern=SPEC.test_pattern.replace("FTS198", "FTS198|FTS197"))


def overlay(tmp):
    source, raw = inputs()
    fixture = source.with_name("fts197_churn_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "97388b6c682b7080659e3c54201955b24dee616c3fb7d7bae691e98fb29407b5":
        raise RuntimeError("review FTS-197 churn inputs")
    start, marker, rest = raw.decode().partition("func (index *TokenPostingsIndex) resolveTermIDsLocked(tokens []string) []uint32 {")
    body, end, tail = rest.partition("func (index *TokenPostingsIndex) lookupTermIDsLocked")
    if not marker or not end or body.count("strings.Clone(token)") != 2:
        raise RuntimeError("unexpected term ownership path")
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
    return write_position_overlay(tmp, source, start + marker + setup + body + end + tail)


def inspect(arm, binary, env):
    for run in range(3):
        output = subprocess.check_output([binary, "-test.run=^TestFTS197Churn$", "-test.cpu=1", "-test.v"],
                                         cwd=binary.parent, env=env, text=True)
        for case in CASES:
            value, = re.findall(rf"FTS197 {case} retained=(-?\d+)", output)
            print(f"{arm} run={run+1} {case} retained={value}", flush=True)
            samples[arm, case].append(int(value))


if __name__ == "__main__":
    os.umask(0o077)
    samples = {(arm, case): [] for arm in ("primary", "block") for case in CASES}
    paired_binaries(CHURN, overlay, parity_only=True, inspect_binary=inspect)
    for case in CASES:
        a, b = (median(samples[arm, case]) for arm in ("primary", "block"))
        print(f"{case} primary={a} block={b} change={b-a}")
