"""Attribute Pebble spool heap variation and gate fixed-path comparisons."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time

from fts073_controls import capture_header_overlay, spool_sample


def parse(output):
    totals = spool_sample(output)
    sites = tuple(json.loads(line.split("RPD167-sites ", 1)[1])
                  for line in output.splitlines() if "RPD167-sites " in line)
    if len(sites) != 3 or totals[3:] != (262144, 0, 0):
        raise ValueError("missing phase or unexpected writer retention")
    for phase, total in zip(sites, totals[:3]):
        if (not isinstance(phase, dict)
                or any(type(n) is not int or n <= 0 for n in phase.values())
                or sum(phase.values()) != total):
            raise ValueError("inconsistent constructor profile")
    return sites


def stable(samples):
    return len(samples) == 16 and all(item == samples[0] for item in samples)


def fixed_passes(samples, reference):
    if not stable(samples) or samples[0] != reference or reference[2]:
        return False
    for phase in reference[:2]:
        filenames = [(site, n) for site, n in phase.items()
                     if "runtime.concatstring3:" in site and ">os.CreateTemp:" in site]
        if len(filenames) != 1 or not filenames[0][0].endswith("@96") or filenames[0][1] != 384:
            return False
    return True


def build(tmp, env, arm, *flags):
    binary = Path(tmp) / (arm + ".test")
    start = time.monotonic()
    subprocess.run(["go", "test", "-mod=readonly", *flags, "-c", "-o", binary, "./hat/hatCache"],
                   check=True, env=env)
    print(arm, f"build={time.monotonic() - start:.2f}s", flush=True)
    return binary


def observe(tmp, env, binaries, reference=None):
    samples = []
    start = time.monotonic()
    for index, binary in enumerate(binaries):
        result = subprocess.run([binary, "-test.v", "-test.cpu=4",
                                 "-test.run=^TestPebbleSpoolHeap$", "-test.timeout=90s"],
                                cwd=tmp, env=env, stdout=subprocess.PIPE, text=True)
        if result.returncode:
            print(result.stdout)
            result.check_returncode()
        sample = parse(result.stdout)
        samples.append(sample)
        print(index + 1, binary.stem, *(sum(phase.values()) for phase in sample), flush=True)
        if reference is None:
            reference = sample
        for stage, base, current in zip(("capture", "ingest", "release"), reference, sample):
            for site in sorted(base.keys() | current.keys()):
                delta = current.get(site, 0) - base.get(site, 0)
                if delta:
                    print(stage, delta, site)
    print(f"observations={time.monotonic() - start:.2f}s stable={stable(samples)}", flush=True)
    return samples


def run(tmp, fixed):
    env = dict(os.environ, TMPDIR=tmp, GOTMPDIR=tmp, GOFLAGS="", GOWORK="off")
    primary = build(tmp, env, "primary")
    settings = dict(env, RPD149_HEAP="concurrent", RPD167_PROFILE="fixed" if fixed else "sites",
                    GOMAXPROCS="4", GODEBUG="memprofilerate=1")
    controls = observe(tmp, settings, [primary] * 16)
    if not fixed:
        return stable(controls)
    if not fixed_passes(controls, controls[0]):
        raise SystemExit("fixed controls failed, skipping overlay")
    header = build(tmp, env, "header", capture_header_overlay(tmp))
    pairs = observe(tmp, settings, [primary, header, header, primary] * 4, controls[0])
    return fixed_passes(pairs, controls[0])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--fixed", action="store_true")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="rpd167-aa-", dir="/tmp") as root:
        try:
            passed = run(root, args.fixed)
        finally:
            print("cleanup_preview", root, flush=True)
    if Path(root).exists():
        raise RuntimeError("temporary directory retained")
    if not passed:
        raise SystemExit("constructor profile gate failed")
