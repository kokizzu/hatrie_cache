"""Compare CP3841 snapshot reads without applying the CP4212 recovery stash."""

import argparse
import hashlib
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time

from fts073_controls import check_host, primary, write_position_overlay

SOURCE = Path("hat/hatSql/typed_table_mvcc.go").resolve()
FIXTURE = SOURCE.with_name("typed_table_mvcc_benchmark_test.go")
BENCHMARKS = ("PlainWrite", "MVCCWrite", "PlainRows", "MVCCSnapshotRows")
TESTS = ("SnapshotReadAllocations", "SnapshotsRetainHistoricalRows", "SnapshotOutputsAreIndependent",
         "IsDisabledByDefault", "SnapshotReadsWhileTableAdvances")


def reconstruct(source):
    if hashlib.sha256(source).hexdigest() != "5901ba8d0b5e02bd1f989bb1f001c59ae8ac51b118f1acd65e9f37deb88ae1bb":
        raise ValueError("review changed MVCC baseline")
    candidate = source.replace(b"return cloneTypedTableValues(version.values), true",
                               b"// Published version nodes and their value slices are immutable. Callers\n"
                               b"\t// materialize outputs without mutating the retained values.\n"
                               b"\treturn version.values, true")
    if hashlib.sha256(candidate).hexdigest() != "9bd152f4803758e93b921744d80a91545e4d312095dde2d602e126bed1f46aa0":
        raise ValueError("MVCC overlay differs from CP4212")
    return candidate


def check_tests(output):
    for name in TESTS:
        if not re.search(r"^--- PASS: TestTypedTableMVCC" + name + " ", output, re.M):
            raise ValueError("missing MVCC test " + name)
    match = re.search(r"snapshot rows allocs=(\d+)", output)
    if not match:
        raise ValueError("missing allocation evidence")
    return int(match[1])


def check_benchmarks(output):
    observed = []
    for line in output.splitlines():
        if line.startswith("Benchmark"):
            match = re.fullmatch(r"BenchmarkTypedTable(\w+)(?:-\d+)?\s+1000\s+[\d.]+ ns/op"
                                 r"\s+\d+ B/op\s+\d+ allocs/op\s*", line)
            if not match:
                raise ValueError("unexpected MVCC benchmark output")
            observed.append(match[1])
    if sorted(observed) != sorted(BENCHMARKS * 5):
        raise ValueError("require five samples of all four CP3841 workloads")


def run(mode):
    timing = mode == "benchmark"
    if timing:
        print(check_host(), primary(), flush=True)
    candidate = reconstruct(SOURCE.read_bytes())
    if hashlib.sha256(FIXTURE.read_bytes()).hexdigest() != "803596509f351a9a9e06ab19ef3cda5ffb564274505b2b34b60d4876998b6151":
        raise ValueError("review changed CP3841 workload")
    with tempfile.TemporaryDirectory(prefix="hatrie-mvcc-", dir="/tmp") as scratch:
        try:
            tmp = Path(scratch)
            env = dict(os.environ, TMPDIR=scratch, GOTMPDIR=scratch)
            cache = Path(subprocess.check_output(["go", "env", "GOCACHE"], text=True).strip())
            if not cache.is_dir() or not os.access(cache, os.W_OK):
                env["GOCACHE"] = str(tmp / "cache")
            overlay = write_position_overlay(tmp, SOURCE, candidate.decode())
            for arm, flags in (("primary", []), ("candidate", [overlay])):
                start = time.monotonic()
                binary = str(tmp / arm)
                if mode == "race":
                    flags.append("-race")
                subprocess.run(["go", "test", "-c", *flags, "-o", binary, "./hat/hatSql"], env=env, check=True)
                print(f"{arm} build={time.monotonic() - start:.2f}s", flush=True)
                args = ["-test.v", "-test.run=^TestTypedTableMVCC", "-test.count=1"]
                if timing:
                    print(check_host(), primary(), flush=True)
                    args = ["-test.run=^$", "-test.bench=^BenchmarkTypedTable(" + "|".join(BENCHMARKS) + ")$",
                            "-test.benchmem", "-test.benchtime=1000x", "-test.count=5"]
                result = subprocess.run([binary, *args], env=env, cwd=SOURCE.parent, text=True,
                                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                print(result.stdout, flush=True)
                result.check_returncode()
                if timing:
                    check_benchmarks(result.stdout)
                    print(check_host(), flush=True)
                else:
                    print(f"{arm} allocations={check_tests(result.stdout)}", flush=True)
        finally:
            print(f"cleanup_preview={scratch}", flush=True)
    if tmp.exists():
        raise RuntimeError("MVCC scratch retained")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("parity", "race", "benchmark"))
    try:
        run(parser.parse_args().mode)
    except (ValueError, RuntimeError) as exc:
        raise SystemExit(str(exc)) from exc
