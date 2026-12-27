"""Screen single-row codecs independently of the CP4434 timing arms."""

import argparse
import hashlib
import os
import re
import subprocess
from dataclasses import replace
from pathlib import Path

from delta_history_frames import PACKAGE, frame_size
from fts073_controls import (RPD202, RPD202D, delta_history_inputs, delta_width_samples, fixed_delta,
                             paired_binaries, write_position_overlay)


SINGLE = replace(fixed_delta(RPD202, Path("recovery-artifacts/rpd202single-001/controls.jsonl")),
                 candidate="single",
                 required=RPD202.required + ("RPD202SingleWire", "RPD202SingleWidths", "RPD202Width"),
                 test_pattern=RPD202.test_pattern.replace("History|Wire", "History|Wire|Single|Width"))
SHORT = replace(fixed_delta(RPD202D, Path("recovery-artifacts/rpd202short-001/controls.jsonl")),
                candidate="short",
                required=RPD202D.required + ("RPD202ShortWire", "RPD202ShortWidths", "RPD202Width"),
                test_pattern=RPD202D.test_pattern.replace("RPD202Decode", "RPD202(Decode|Short|Width)"))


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


def short_overlay(tmp):
    source, (encoder, decoder) = delta_history_inputs()
    for file, digest in (
        ("rpd202_short_decode_test.go", "0ddf150dd368c71fdb8571f414d6e4fdde7394ad057dade1c9bf952088c2c362"),
        ("rpd202_decode_test.go", "4fd5be4d8d0f42258885959899b047eeab2f898d82621255055eecaa1c8b47c2"),
        ("rpd202_width_test.go", "bb8f8f7d6b43cfcc7690ad89c812e370aedfe2545c8a4998677de8357eacc551"),
    ):
        if hashlib.sha256(source.with_name(file).read_bytes()).hexdigest() != digest:
            raise RuntimeError(f"review {file}")
    start = decoder.index("\tprevious :=")
    end = decoder.index("\tfor rowIndex :=", start)
    decoder = decoder[:start] + """	var previous, previousDelta []uint64
	if rowCount > 1 {
		previous = make([]uint64, len(columns))
		if doubleDelta {
			previousDelta = make([]uint64, len(columns))
		}
	}
""" + decoder[end:]
    start = decoder.index("\t\t\t\tif doubleDelta && seen")
    end = decoder.index("\t\t\t\tvalue, valueErr :=", start)
    decoder = decoder[:start] + """				current := valueDelta
				if previous != nil {
					if doubleDelta {
						valueDelta += previousDelta[columnIndex]
						previousDelta[columnIndex] = valueDelta
					}
					current = previous[columnIndex] + valueDelta
					previous[columnIndex] = current
				}
""" + decoder[end:]
    start = decoder.index("\t\t\t\tpreviousDelta[columnIndex] = valueDelta\n\t\t\t\tprevious[columnIndex]")
    end = decoder.index("\t\t\t\tcontinue", start)
    decoder = decoder[:start] + decoder[end:]
    return write_position_overlay(tmp, source, encoder + "func DecodeSQLRowBinaryDelta(" + decoder)


def screen(spec, overlay):
    frames, samples = {}, {}
    decode = spec == SHORT
    test = "TestRPD202ShortWidths" if decode else "TestRPD202SingleWidths"

    def inspect(arm, binary, env):
        name = "DecodeSQLRowBinaryDelta" if decode else "encodeSQLRowBinaryDelta"
        selector = "^" + re.escape(PACKAGE + name) + "$"
        assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], env=env, text=True)
        frames[arm] = frame_size(assembly, name, package=PACKAGE)
        print(arm, "frame", frames[arm], flush=True)
        output = subprocess.check_output([binary, "-test.v", "-test.cpu=1", f"-test.run=^{test}$"],
                                         cwd=binary.parent, env=dict(env, GOMAXPROCS="1", RPD202_SINGLE_BYTES="1"),
                                         text=True)
        samples[arm] = delta_width_samples(output)

    paired_binaries(spec, overlay, parity_only=True, inspect_binary=inspect)
    passed = frames[spec.candidate] <= min(504 if decode else 472, frames["primary"])
    for name, (size, count) in samples["primary"].items():
        other, allocations = samples[spec.candidate][name]
        wide = name in ("w128", "w128Double")
        ok = size-other >= (32*2176 if wide else 0) and count-allocations >= (32*3 if wide else 0)
        print("width32", name, size, other, count, allocations, ok)
        passed &= ok
    return passed


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument("--decode", action="store_true")
    parser.add_argument("mode", choices=("screen", "race", "paired"))
    args = parser.parse_args()
    spec, overlay = (SHORT, short_overlay) if args.decode else (SINGLE, single_overlay)
    if args.mode == "screen":
        ok = screen(spec, overlay)
    elif args.mode == "race":
        ok = paired_binaries(spec, overlay, parity_only=True, race=True)
    else:
        ok = paired_binaries(spec, overlay)
    raise SystemExit(0 if ok else 1)
