"""Measure same-binary timing stability before comparing restore implementations."""
import argparse
import os
from pathlib import Path
import re
from statistics import median
import subprocess
import tempfile
import time

from optimization_go_test_runner import read_proc_stat_cpu_times, select_least_busy_cpu


DECODES = "string counter bytes small map queue top-k radix sample xor".split()
LOADS = [f"{db}/p{parts}/stale{stale}" for db in ("leveldb", "pebble")
         for parts in (0, 8) for stale in (0, 1, 1024, 1025)]


def summarize(name, pairs):
    a, b = zip(*pairs)
    ratios = [y / x for x, y in pairs]
    spreads = [(max(arm) - min(arm)) / median(arm) for arm in (a, b)]
    passed = (len(pairs) == 6 and max(spreads) <= .05
              and min(ratios) >= .95 and max(ratios) <= 1.05
              and .98 <= median(ratios) <= 1.02)
    print(name, *(f"{v:.4f}" for v in (*spreads, min(ratios), median(ratios), max(ratios))),
          "pass" if passed else "miss", flush=True)
    return passed


def measure(run, benchmark, duration, cases):
    samples = {key: [] for key in cases}
    for order in ("AB", "BA") * 3:
        arms = {}
        for arm in order:
            output = run("-test.run=^$", "-test.bench=^" + benchmark + "$",
                         "-test.benchtime=" + duration)
            rows = re.findall(r"^" + benchmark + r"/(\S+)\s+(\d+)\s+([\d.]+) ns/op",
                              output, re.M)
            if (len(rows) != len(cases) or {key for key, _, _ in rows} != set(cases)
                    or any(int(n) < 1 or (duration == "32x" and n != "32")
                           or float(ns) <= 0 for _, n, ns in rows)):
                raise SystemExit(output)
            arms[arm] = {key: float(ns) for key, _, ns in rows}
        for key in cases:
            samples[key].append((arms["A"][key], arms["B"][key]))
    return [key for key in cases if not summarize(key, samples[key])]


def process_controls(run):
    from restore_stale_page import SHARED_TESTS

    required = ["DenseStringDecode", "DenseDecodeCounterBounds",
                "ReplicationValueBinaryRoundTripOmitsKeyAndStats"]
    required += ["DenseReplicationDecode/" + key for key in DECODES]
    required += [suite + "/" + key for suite in ("RestoreStaleStore", "RestoreMixedStore") for key in LOADS]
    parity = run("-test.v", "-test.run=" + SHARED_TESTS + "|^TestRestore(Stale|Mixed)Store$")
    if (parity.count("--- PASS: TestDenseDecodeLengths/") != 8 or
            any("--- PASS: Test" + name + " (" not in parity for name in required)):
        raise SystemExit(parity)
    print("parity passed", flush=True)
    expected = {path + "/" + name: 65536 if name in ("string", "bytes", "counter") else 4096
                for path in ("storage", "replication") for name in DECODES}
    expected.update({suite + "/" + key: 8 for suite in ("strings", "mixed") for key in LOADS})
    samples = {(key, clock): [] for key in expected for clock in ("cpu", "wall")}
    for order in ("ABBA", "BAAB") * 3:
        start = time.monotonic()
        totals = {case: [0, 0] for case in samples}
        for arm in order:
            output = run("-test.v", "-test.run=^TestRestoreProcessClocks$")
            rows = re.findall(r"clock (\S+) (\d+) (\d+) (\d+)", output)
            if (len(rows) != len(expected) or {key: int(n) for key, n, _, _ in rows} != expected
                    or "--- PASS: TestRestoreProcessClocks (" not in output):
                raise SystemExit(output)
            for key, _, cpu, wall in rows:
                if min(int(cpu), int(wall)) <= 0:
                    raise SystemExit("invalid timing for " + key)
                totals[key, "cpu"][arm == "B"] += int(cpu)
                totals[key, "wall"][arm == "B"] += int(wall)
        for case, pair in totals.items():
            samples[case].append(pair)
        print(order, round(time.monotonic() - start, 2), "seconds", flush=True)
    missed = {key for (key, clock), pairs in samples.items()
              if not summarize(key + "/" + clock, pairs)}
    if missed:
        raise SystemExit(f"unstable process controls: {len(missed)} of {len(expected)}")


def controls(root, process=False):
    binary = root / "primary.test"
    print("Disposable fixture", root, binary, flush=True)
    env = dict(os.environ, TMPDIR=str(root), GOTMPDIR=str(root))
    start = time.monotonic()
    subprocess.run(["go", "test", "-c", "-o", binary, "./hat/hatCache"], env=env, check=True)
    if process:
        env["HATRIE_RESTORE_CLOCKS"] = "1"
        print("build", round(time.monotonic() - start, 2), flush=True)
    else:
        before = read_proc_stat_cpu_times()
        time.sleep(.25)
        cpu, method = select_least_busy_cpu(os.sched_getaffinity(0), before, read_proc_stat_cpu_times())
        os.sched_setaffinity(0, {cpu})
        print("cpu", cpu, method, "build and pin", round(time.monotonic() - start, 2), flush=True)
    env.update(GOMAXPROCS="1", GOGC="100", GOMEMLIMIT="off")

    def run(*flags):
        if not process and os.sched_getaffinity(0) != {cpu}:
            raise SystemExit("lost affinity")
        result = subprocess.run([binary, *flags], env=env, text=True,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        if result.returncode or list(root.iterdir()) != [binary]:
            raise SystemExit(result.stdout)
        return result.stdout

    if process:
        return process_controls(run)
    parity = run("-test.v", "-test.run=^Test(DenseStringDecode|RestoreStaleStore)$")
    for name in ["DenseStringDecode", *("RestoreStaleStore/" + key for key in LOADS)]:
        if "--- PASS: Test" + name + " (" not in parity:
            raise SystemExit(parity)
    print("parity passed", flush=True)
    misses = []
    for benchmark, duration, cases in (("BenchmarkDenseDecode", "250ms", DECODES),
                                       ("BenchmarkRestoreStaleStore", "32x", LOADS)):
        start = time.monotonic()
        misses.extend(measure(run, benchmark, duration, cases))
        print(benchmark, round(time.monotonic() - start, 2), "seconds", flush=True)
    if misses:
        raise SystemExit(f"unstable controls: {len(misses)} of 26")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--process", action="store_true")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-", dir="/tmp") as directory:
        controls(Path(directory), args.process)
