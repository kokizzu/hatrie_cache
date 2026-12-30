"""Compare fresh cache processes without running CPU benchmarks."""

from itertools import product
import os
from statistics import median
import subprocess
import time


def observe(command, shape, phase, arm):
    binary = "./borrowed.test" if arm == "C" else "./primary.test"
    env = dict(os.environ, GOMAXPROCS="1", GOGC="100", HATRIE_QUANTILE_COMMAND=command,
               HATRIE_QUANTILE_SHAPE=shape, HATRIE_QUANTILE_PHASE=phase)
    result = subprocess.run([binary, "-test.v", "-test.run=^TestQuantileCacheMemory$"],
                            text=True, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    rows = [line.split("quantile-memory ", 1)[1] for line in result.stdout.splitlines()
            if "quantile-memory " in line]
    if result.returncode or len(rows) != 1 or "--- PASS: TestQuantileCacheMemory " not in result.stdout:
        raise RuntimeError(result.stdout)
    allocated, after, retained, gc, value = rows[0].split(maxsplit=4)
    return (int(allocated), int(after), int(retained), int(gc)), value


def main():
    start = time.monotonic()
    holds = []
    for command, shape, phase in product(("INFOQ", "GET"), ("compressed", "wide"), ("cold", "warm")):
        cell = f"{command}/{shape}/{phase}"
        refs, candidate = [], []
        expected = None
        for arm in "RBCBCRCRB":
            metrics, value = observe(command, shape, phase, arm)
            if expected is None:
                expected = value
            if value != expected:
                raise ValueError(f"{cell} response changed in {arm}")
            (candidate if arm == "C" else refs).append(metrics)
        for name, left, right in zip(("allocated", "after", "retained", "gc"), zip(*refs), zip(*candidate), strict=True):
            if min(right) > max(left):
                holds.append((cell, name))
            print(cell, name, median(left), median(right), left, right, flush=True)
    print("elapsed", round(time.monotonic() - start, 2), "holds", holds)
    if holds:
        raise SystemExit("quantile memory gate failed")


if __name__ == "__main__":
    main()
