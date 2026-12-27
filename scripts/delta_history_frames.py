"""Measure direct amd64 stack frames independently on the two RPD-202 overlays."""

import os
import re
import subprocess

from bloom_restore_frames import frame_size
from fts073_controls import RPD202, RPD202D, delta_decode_overlay, delta_history_overlay, paired_binaries


def compare(spec, overlay, name):
    package = "hatrie_cache/hat/hatSql."
    selector = "^" + re.escape(package + name) + "$"
    frames = {}

    def inspect(arm, binary, env):
        assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary],
                                           env=env, text=True)
        frames[arm] = frame_size(assembly, name, package=package)
        print(f"{arm} {name}={frames[arm]}", flush=True)

    paired_binaries(spec, overlay, parity_only=True, inspect_binary=inspect)
    change = frames[spec.candidate] - frames["primary"]
    print(f"{name} change={change:+d} decision={'hold' if change > 0 else 'pass'}", flush=True)


if __name__ == "__main__":
    os.umask(0o077)
    print(subprocess.check_output(["go", "version"], text=True).strip(), flush=True)
    compare(RPD202, delta_history_overlay, "encodeSQLRowBinaryDelta")
    compare(RPD202D, delta_decode_overlay, "DecodeSQLRowBinaryDelta")
