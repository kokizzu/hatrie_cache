"""Screen the single-row encoder without changing the CP4434 timing arms."""

import argparse
import hashlib
import os
import re
import subprocess
from dataclasses import replace
from pathlib import Path

from delta_history_frames import PACKAGE, frame_size
from fts073_controls import (RPD202, delta_history_inputs, delta_width_samples, fixed_delta,
                             paired_binaries, write_position_overlay)


SINGLE = replace(fixed_delta(RPD202, Path("recovery-artifacts/rpd202single-001/controls.jsonl")),
                 candidate="single",
                 required=RPD202.required + ("RPD202SingleWire", "RPD202SingleWidths", "RPD202Width"),
                 test_pattern=RPD202.test_pattern.replace("History|Wire", "History|Wire|Single|Width"))


def single_overlay(tmp):
    source, (encoder, decoder) = delta_history_inputs()
    for file, digest in (
        ("rpd202_single_test.go", "80b8c0075edf7ed65f0e8d24f29376f2da9d3c41a529fa49f7457cd4695d2c70"),
        ("rpd202_width_test.go", "bb8f8f7d6b43cfcc7690ad89c812e370aedfe2545c8a4998677de8357eacc551"),
    ):
        if hashlib.sha256(source.with_name(file).read_bytes()).hexdigest() != digest:
            raise RuntimeError(f"review {file}")
    start = encoder.index("\tprevious :=")
    end = encoder.index("\tfor rowIndex,", start)
    encoder = encoder[:start] + """	var previous, previousDelta []uint64
	if len(rows) > 1 {
		previous = make([]uint64, len(columns))
		if doubleDelta {
			previousDelta = make([]uint64, len(columns))
		}
	}
""" + encoder[end:]
    start = encoder.index("\t\t\t\tdelta := current")
    end = encoder.index("\t\t\t\tcontinue", start)
    encoder = encoder[:start] + """				encodedDelta := current
				if previous != nil {
					delta := current - previous[columnIndex]
					previous[columnIndex] = current
					encodedDelta = delta
					if doubleDelta {
						encodedDelta -= previousDelta[columnIndex]
						previousDelta[columnIndex] = delta
					}
				}
				encoded = appendSQLRowBinaryDeltaUvarint(encoded, sqlRowBinaryDeltaZigZag(encodedDelta))
""" + encoder[end:]
    return write_position_overlay(tmp, source, encoder + "func DecodeSQLRowBinaryDelta(" + decoder)


def screen():
    frames, samples = {}, {}

    def inspect(arm, binary, env):
        name = "encodeSQLRowBinaryDelta"
        selector = "^" + re.escape(PACKAGE + name) + "$"
        assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], env=env, text=True)
        frames[arm] = frame_size(assembly, name, package=PACKAGE)
        print(arm, "frame", frames[arm], flush=True)
        output = subprocess.check_output([binary, "-test.v", "-test.cpu=1", "-test.run=^TestRPD202SingleWidths$"],
                                         cwd=binary.parent, env=dict(env, GOMAXPROCS="1", RPD202_SINGLE_BYTES="1"),
                                         text=True)
        samples[arm] = delta_width_samples(output)

    paired_binaries(SINGLE, single_overlay, parity_only=True, inspect_binary=inspect)
    passed = frames["single"] <= min(472, frames["primary"])
    for name, (size, count) in samples["primary"].items():
        other, allocations = samples["single"][name]
        wide = name in ("w128", "w128Double")
        ok = size-other >= (32*2176 if wide else 0) and count-allocations >= (32*3 if wide else 0)
        print("width32", name, size, other, count, allocations, ok)
        passed &= ok
    return passed


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("screen", "race", "paired"))
    args = parser.parse_args()
    if args.mode == "screen":
        ok = screen()
    elif args.mode == "race":
        ok = paired_binaries(SINGLE, single_overlay, parity_only=True, race=True)
    else:
        ok = paired_binaries(SINGLE, single_overlay)
    raise SystemExit(0 if ok else 1)
