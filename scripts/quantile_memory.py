"""Compare fresh cache processes without running CPU benchmarks."""

from itertools import product
import json
import os
from statistics import median
import subprocess
import sys
import time


def live_bytes(sample):
    heap, objects = sample["heap"], sample["objects"]
    allocated, freed = sample["total"], sample["total"] - heap
    if sample["mallocs"] - sample["frees"] != objects:
        raise ValueError("inconsistent live object count")
    result = {}
    previous = 0
    if sample["classes"][:1] != [[0, 0, 0]]:
        raise ValueError("missing zero class")
    for size, mallocs, frees in sample["classes"][1:]:
        if size <= previous or not 0 <= frees <= mallocs:
            raise ValueError("invalid size class")
        previous = size
        result[size] = size * (mallocs - frees)
        objects -= mallocs - frees
        allocated -= size * mallocs
        freed -= size * frees
    other = allocated - freed
    if (min(objects, allocated, freed) < 0 or other < objects * (previous + 1)
            or (objects == 0 and other != 0) or sum(result.values()) + other != heap):
        raise ValueError("inconsistent unclassified heap")
    result["other"] = other
    return result


def class_changes(before, retained):
    left, right = live_bytes(before), live_bytes(retained)
    if left.keys() != right.keys():
        raise ValueError("size classes changed")
    return {size: right[size] - value for size, value in left.items()}


def observe(command, shape, phase, arm, classes):
    binary = "./borrowed.test" if arm == "C" else "./primary.test"
    env = dict(os.environ, GOMAXPROCS="1", GOGC="100", HATRIE_QUANTILE_COMMAND=command,
               HATRIE_QUANTILE_SHAPE=shape, HATRIE_QUANTILE_PHASE=phase,
               HATRIE_QUANTILE_CLASSES="1" if classes else "0")
    result = subprocess.run([binary, "-test.v", "-test.run=^TestQuantileCacheMemory$"],
                            text=True, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    rows = [line.split("quantile-memory ", 1)[1] for line in result.stdout.splitlines()
            if "quantile-memory " in line]
    if result.returncode or len(rows) != 1 or "--- PASS: TestQuantileCacheMemory " not in result.stdout:
        raise RuntimeError(result.stdout)
    allocated, after, retained, gc, value = rows[0].split(maxsplit=4)
    if classes:
        row, = [line.split("quantile-classes ", 1)[1] for line in result.stdout.splitlines()
                if "quantile-classes " in line]
        before, final = json.loads(row)
        if final["heap"] != int(retained):
            raise ValueError("retained heap mismatch")
        changes = class_changes(before, final)
        return dict(before=before["heap"], retained=final["heap"], delta=sum(changes.values()),
                    classified=sum(changes.values()) - changes["other"], **{str(k): v for k, v in changes.items()}), value
    return (int(allocated), int(after), int(retained), int(gc)), value


def main():
    classes = sys.argv[1:] == ["--classes"]
    if not classes and sys.argv[1:]:
        raise SystemExit("expected --classes or no arguments")
    start = time.monotonic()
    holds = []
    for command, shape, phase in product(("INFOQ", "GET"), ("compressed", "wide"), ("cold", "warm")):
        cell = f"{command}/{shape}/{phase}"
        refs, candidate = [], []
        expected = None
        for arm in "RBCBCRCRB":
            metrics, value = observe(command, shape, phase, arm, classes)
            if expected is None:
                expected = value
            if value != expected:
                raise ValueError(f"{cell} response changed in {arm}")
            (candidate if arm == "C" else refs).append(metrics)
        if classes:
            for key in refs[0]:
                left = [row[key] for row in refs]
                right = [row[key] for row in candidate]
                if not key.isdigit() or median(left) != median(right):
                    print(cell, key, min(left), median(left), max(left), min(right), median(right), max(right))
            continue
        for name, left, right in zip(("allocated", "after", "retained", "gc"), zip(*refs), zip(*candidate), strict=True):
            if min(right) > max(left):
                holds.append((cell, name))
            print(cell, name, median(left), median(right), left, right, flush=True)
    elapsed = round(time.monotonic() - start, 2)
    if classes:
        print("elapsed", elapsed, "diagnostic")
        return
    print("elapsed", elapsed, "holds", holds)
    if holds:
        raise SystemExit("quantile memory gate failed")


if __name__ == "__main__":
    main()
