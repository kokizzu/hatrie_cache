"""Measure same-binary timing stability before comparing restore implementations."""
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


def controls(root):
    binary = root / "primary.test"
    print("Disposable fixture", root, binary, flush=True)
    env = dict(os.environ, TMPDIR=str(root), GOTMPDIR=str(root))
    start = time.monotonic()
    subprocess.run(["go", "test", "-c", "-o", binary, "./hat/hatCache"], env=env, check=True)
    before = read_proc_stat_cpu_times()
    time.sleep(.25)
    cpu, method = select_least_busy_cpu(os.sched_getaffinity(0), before, read_proc_stat_cpu_times())
    os.sched_setaffinity(0, {cpu})
    env.update(GOMAXPROCS="1", GOGC="100", GOMEMLIMIT="off")
    print("cpu", cpu, method, "build and pin", round(time.monotonic() - start, 2), flush=True)

    def run(*flags):
        if os.sched_getaffinity(0) != {cpu}:
            raise SystemExit("lost affinity")
        result = subprocess.run([binary, *flags], env=env, text=True,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        if result.returncode or list(root.iterdir()) != [binary]:
            raise SystemExit(result.stdout)
        return result.stdout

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
    with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-", dir="/tmp") as directory:
        controls(Path(directory))
