"""Attribute Pebble spool heap variation using one unchanged binary."""

import json
import os
from pathlib import Path
import subprocess
import tempfile
import time

from fts073_controls import spool_sample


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


def run(tmp):
    binary = Path(tmp) / "primary.test"
    env = dict(os.environ, TMPDIR=tmp, GOTMPDIR=tmp, GOFLAGS="", GOWORK="off")
    start = time.monotonic()
    subprocess.run(["go", "test", "-mod=readonly", "-c", "-o", binary, "./hat/hatCache"],
                   check=True, env=env)
    print(f"build={time.monotonic() - start:.2f}s", flush=True)
    env.update(RPD149_HEAP="concurrent", RPD167_PROFILE="sites",
               GOMAXPROCS="4", GODEBUG="memprofilerate=1")
    samples = []
    start = time.monotonic()
    for index in range(16):
        result = subprocess.run([binary, "-test.v", "-test.cpu=4",
                                 "-test.run=^TestPebbleSpoolHeap$", "-test.timeout=90s"],
                                cwd=tmp, env=env, stdout=subprocess.PIPE, text=True)
        if result.returncode:
            print(result.stdout)
            result.check_returncode()
        sample = parse(result.stdout)
        samples.append(sample)
        print(index + 1, *(sum(phase.values()) for phase in sample), flush=True)
        for stage, base, current in zip(("capture", "ingest", "release"), samples[0], sample):
            for site in sorted(base.keys() | current.keys()):
                delta = current.get(site, 0) - base.get(site, 0)
                if delta:
                    print(stage, delta, site)
    print(f"controls={time.monotonic() - start:.2f}s stable={stable(samples)}")
    return stable(samples)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="rpd167-aa-", dir="/tmp") as root:
        try:
            passed = run(root)
        finally:
            print("cleanup_preview", root, flush=True)
    if Path(root).exists():
        raise RuntimeError("temporary directory retained")
    if not passed:
        raise SystemExit("unchanged constructor profiles differ")
