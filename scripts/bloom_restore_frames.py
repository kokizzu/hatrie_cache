"""Measure the direct restore and validation frames on the RPD-197 parity binaries."""

import os
import re
import subprocess

from fts073_controls import RPD197, bloom_restore_overlay, paired_binaries


PACKAGE = "hatrie_cache/hat/hatDataStructure."
ROOT = "NewBloomFilterFromSnapshot"
HELPER = {"primary": "ValidateBloomFilterSnapshot", "reuse": "decodeBloomSnapshot"}


def frame_size(assembly, name, callee=None, *, package=PACKAGE):
    sections = re.split(r"^TEXT ", assembly, flags=re.M)[1:]
    matches = [s for s in sections if s.startswith(package + name + "(SB) ")]
    if len(matches) != 1:
        raise ValueError(f"expected one {name} symbol")
    section = matches[0]
    if callee and "CALL " + package + callee + "(SB)" not in section:
        raise ValueError(f"missing direct call to {callee}")
    # Only accept the ordinary amd64 frame setup. Include the saved BP.
    match = re.search(r"PUSHQ BP\s+[^\n]*MOVQ SP, BP\s+[^\n]*(?:SUBQ \$|ADDQ \$-)(0x[0-9a-f]+), SP", section)
    if not match:
        raise ValueError(f"unrecognized amd64 prologue for {name}")
    return 8 + int(match[1], 16)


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
    paired_binaries(RPD197, bloom_restore_overlay, parity_only=True, inspect_binary=inspect)
    print("frame decision:", "pass" if fits(frames["primary"], frames["reuse"]) else "reject")


if __name__ == "__main__":
    main()
