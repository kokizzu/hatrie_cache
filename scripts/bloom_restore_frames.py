"""Measure amd64 frames in isolated data structure parity binaries."""

import argparse
import os
import re
import subprocess

from fts073_controls import FTS205, RPD197, bloom_restore_overlay, paired_binaries, ranked_incremental_overlay


PACKAGE = "hatrie_cache/hat/hatDataStructure."
RANKED = "(*TokenPostingsIndex).MatchRankedInto"
ROOT = "NewBloomFilterFromSnapshot"
HELPER = {"primary": "ValidateBloomFilterSnapshot", "reuse": "decodeBloomSnapshot"}


def symbol_body(assembly, name, package):
    sections = re.split(r"^TEXT ", assembly, flags=re.M)[1:]
    matches = [s for s in sections if s.startswith(package + name + "(SB) ")]
    if len(matches) != 1:
        raise ValueError(f"expected one {name} symbol")
    return matches[0]


def frame_size(assembly, name, callee=None, *, package=PACKAGE):
    section = symbol_body(assembly, name, package)
    if callee and "CALL " + package + callee + "(SB)" not in section:
        raise ValueError(f"missing direct call to {callee}")
    # Only accept the ordinary amd64 frame setup. Include the saved BP.
    match = re.search(r"PUSHQ BP\s+[^\n]*MOVQ SP, BP\s+[^\n]*(?:SUBQ \$|ADDQ \$-)(0x[0-9a-f]+), SP", section)
    if not match:
        raise ValueError(f"unrecognized amd64 prologue for {name}")
    return 8 + int(match[1], 16)


def ranked_frames(assembly):
    callback = RANKED + ".func2"
    section = symbol_body(assembly, callback, PACKAGE)
    if section.count("CALL container/heap.Fix(SB)") != 1:
        raise ValueError("expected the ranked replacement callback")
    return (frame_size(assembly, RANKED), frame_size(assembly, callback),
            section.count("CALL runtime.convTnoptr(SB)"), section.count("CALL container/heap.Push(SB)"))


def inspect_ranked(arm, binary, env):
    selector = "^" + re.escape(PACKAGE + RANKED) + r"(\.func2)?$"
    assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], env=env, text=True)
    root, callback, boxes, pushes = ranked_frames(assembly)
    print(f"{arm} MatchRankedInto={root} callback={callback} convTnoptr={boxes} Push={pushes}", flush=True)


def measure(assembly, arm):
    helper = HELPER[arm]
    return frame_size(assembly, ROOT, helper), frame_size(assembly, helper)


def fits(primary, reuse):
    return all(b <= a for a, b in zip(primary, reuse, strict=True))


def main():
    os.umask(0o077)
    frames = {}

    def inspect(arm, binary, env):
        selector = "^" + re.escape(PACKAGE) + "(" + ROOT + "|" + HELPER[arm] + ")$"
        assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary],
                                           env=env, text=True)
        frames[arm] = measure(assembly, arm)
        root, helper = frames[arm]
        print(f"{arm} {ROOT}={root} {HELPER[arm]}={helper} combined={root + helper}", flush=True)

    print(subprocess.check_output(["go", "version"], text=True).strip())
    parser = argparse.ArgumentParser()
    parser.add_argument("--ranked", action="store_true")
    if parser.parse_args().ranked:
        paired_binaries(FTS205, ranked_incremental_overlay, parity_only=True, inspect_binary=inspect_ranked)
        return
    paired_binaries(RPD197, bloom_restore_overlay, parity_only=True, inspect_binary=inspect)
    print("frame decision:", "pass" if fits(frames["primary"], frames["reuse"]) else "reject")


if __name__ == "__main__":
    main()
