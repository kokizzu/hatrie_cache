"""One-shot unchanged-source controls for FTS073-EMPTY-DICTIONARY-001."""

import hashlib
import json
import math
import os
from pathlib import Path
import re
from statistics import median
import subprocess
import tempfile
import time

from ch038_bitmap_setops_paired_benchmark import pin_to_least_busy_cpu
from t_u50_benchmark_gate import inspect_host_gate


CELLS = ("first", "last", "absent", "legacy", "nonempty", "stream-last")
BENCH = "BenchmarkFTS073DictionaryEmpty"
RECEIPT = Path("recovery-artifacts/fts073-001/receipt.jsonl")


def host(text, cpus):
    sample, failures = inspect_host_gate(text, cpus)
    if failures or max(sample.load1, sample.load5, sample.load15) >= 8:
        raise RuntimeError(f"host gate closed: {sample}")
    return vars(sample)


def check_host():
    return host(Path("/proc/loadavg").read_text(), os.cpu_count())


def parse(output, cell):
    lines = [line for line in output.splitlines() if line.startswith("Benchmark")]
    pattern = (rf"{BENCH}/{re.escape(cell)}\s+[1-9]\d*\s+([\d.]+) ns/op"
               r"\s+(\d+) B/op\s+(\d+) allocs/op\s*")
    match = re.fullmatch(pattern, lines[0]) if len(lines) == 1 else None
    if not match:
        raise ValueError(f"unexpected benchmark output for {cell}")
    ns = float(match[1])
    if not math.isfinite(ns) or ns <= 0:
        raise ValueError("invalid duration")
    return ns, int(match[2]), int(match[3])


def stable(pairs):
    if len(pairs) != 10:
        return False
    left, right = zip(*pairs)
    a = [row[0] for row in left]
    b = [row[0] for row in right]
    ratios = [y / x for x, y in zip(a, b)]
    return (all(max(series) / min(series) <= 1.05 for series in (a, b, ratios))
            and 0.95 <= median(ratios) <= 1.05
            and all(median(row[i] for row in left) == median(row[i] for row in right)
                    for i in (1, 2)))


def schedule(path, measure, check, metadata):
    if path.exists():
        raise FileExistsError(path)
    for cell in CELLS:
        measure(cell)
    warm = check()
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8") as log:
        def record(**fields):
            print(json.dumps(dict(time=time.time(), **fields)), file=log, flush=True)
            os.fsync(log.fileno())

        record(metadata=metadata, postwarm=warm)
        results = {}
        try:
            for cell in CELLS:
                pairs = []
                for pair in range(1, 11):
                    values = {}
                    for arm in ("AB" if pair % 2 else "BA"):
                        values[arm] = measure(cell)
                        record(cell=cell, pair=pair, arm=arm, measurement=values[arm])
                    record(cell=cell, pair=pair, host=check())
                    pairs.append((values["A"], values["B"]))
                results[cell] = stable(pairs)
        except BaseException as error:
            record(status="incomplete", reason=str(error))
            raise
        record(status="finished", stable=results)
        print(json.dumps(results))
        return all(results.values())


def primary():
    def git(*args):
        return subprocess.check_output(["git", *args], text=True).strip()

    head = git("rev-parse", "HEAD")
    if (git("branch", "--show-current") != "master" or head != git("rev-parse", "origin/master")
            or git("status", "--porcelain")):
        raise RuntimeError("requires a clean synchronized master")
    return head


def run():
    if RECEIPT.exists():
        raise FileExistsError(RECEIPT)
    initial = check_host()
    head = primary()
    with tempfile.TemporaryDirectory(prefix="fts073-aa-", dir="/tmp") as tmp:
        binary = Path(tmp) / "sql.test"
        env = dict(os.environ, TMPDIR=tmp, GOTMPDIR=tmp, GOCACHE=tmp + "/cache",
                   GOWORK="off", GOFLAGS="")
        try:
            subprocess.run(["go", "test", "-mod=readonly", "-c", "-o", binary, "./hat/hatSql"],
                           check=True, env=env)
            if primary() != head:
                raise RuntimeError("source changed during build")
            cpu, method = pin_to_least_busy_cpu()
            if cpu is None:
                raise RuntimeError("no CPU available for pinning")
            env["GOMAXPROCS"] = "1"
            command = ["taskset", "-c", str(cpu), binary]
            checks = subprocess.check_output(
                command + ["-test.run=^TestFTS073Dictionary", "-test.v"],
                cwd=tmp, env=env, text=True)
            verify_checks(checks)
            with binary.open("rb") as stream:
                digest = hashlib.file_digest(stream, "sha256").hexdigest()

            def measure(cell):
                args = ["-test.run=^$", f"-test.bench=^{BENCH}$/^{cell}$",
                        "-test.cpu=1", "-test.benchmem", "-test.benchtime=500ms", "-test.count=1"]
                output = subprocess.check_output(command + args, cwd=tmp, env=env, text=True)
                return parse(output, cell)

            return schedule(RECEIPT, measure, check_host, dict(
                head=head, cpu=cpu, method=method, initial=initial, sha256=digest,
                go=subprocess.check_output(["go", "version"], text=True).strip()))
        finally:
            print(f"cleanup_preview={tmp}")


def verify_checks(output):
    required = ["EmptyEquality", "MalformedOffsets", "Workloads"]
    required.extend("Workloads/" + cell for cell in CELLS)
    for name in required:
        if f"--- PASS: TestFTS073Dictionary{name} " not in output:
            raise RuntimeError(f"missing parity check: {name}")


if __name__ == "__main__":
    os.umask(0o077)
    try:
        raise SystemExit(0 if run() else 1)
    except (RuntimeError, FileExistsError) as error:
        raise SystemExit(str(error))
