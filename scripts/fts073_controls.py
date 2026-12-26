"""One-shot unchanged-source SQL controls for FTS-073 and TR-31."""

import argparse
from dataclasses import dataclass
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


@dataclass(frozen=True)
class Protocol:
    benchmark: str
    cells: tuple[str, ...]
    receipt: Path
    test: str
    required: tuple[str, ...]


FTS073 = Protocol("BenchmarkFTS073DictionaryEmpty",
                  ("first", "last", "absent", "legacy", "nonempty", "stream-last"),
                  Path("recovery-artifacts/fts073-001/receipt.jsonl"),
                  "TestFTS073Dictionary", ("EmptyEquality", "MalformedOffsets", "Workloads"))
TR31 = Protocol("BenchmarkTR31ScalarKey",
                ("integer", "string", "retry", "reversed", "adaptive", "single"),
                Path("recovery-artifacts/tr31-scalar-001/receipt.jsonl"),
                "TestTR31AdaptiveKey", ("ProbeOrder", "ParameterError", "Workloads", "AllocationControl"))


def host(text, cpus):
    sample, failures = inspect_host_gate(text, cpus)
    if failures or max(sample.load1, sample.load5, sample.load15) >= 8:
        raise RuntimeError(f"host gate closed: {sample}")
    return vars(sample)


def check_host():
    return host(Path("/proc/loadavg").read_text(), os.cpu_count())


def parse(output, cell, spec=FTS073):
    lines = [line for line in output.splitlines() if line.startswith("Benchmark")]
    pattern = (rf"{spec.benchmark}/{re.escape(cell)}\s+[1-9]\d*\s+([\d.]+) ns/op"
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


def schedule(path, measure, check, metadata, spec=FTS073):
    if path.exists():
        raise FileExistsError(path)
    for cell in spec.cells:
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
            for cell in spec.cells:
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


def run(spec=FTS073):
    if spec.receipt.exists():
        raise FileExistsError(spec.receipt)
    initial = check_host()
    head = primary()
    with tempfile.TemporaryDirectory(prefix=spec.receipt.parent.name + "-aa-", dir="/tmp") as tmp:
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
                command + [f"-test.run=^{spec.test}", "-test.v"],
                cwd=tmp, env=dict(env, HATRIE_TR31_ALLOC_CONTROL="1") if spec == TR31 else env,
                text=True)
            verify_checks(checks, spec)
            with binary.open("rb") as stream:
                digest = hashlib.file_digest(stream, "sha256").hexdigest()

            def measure(cell):
                args = ["-test.run=^$", f"-test.bench=^{spec.benchmark}$/^{cell}$",
                        "-test.cpu=1", "-test.benchmem", "-test.benchtime=500ms", "-test.count=1"]
                output = subprocess.check_output(command + args, cwd=tmp, env=env, text=True)
                return parse(output, cell, spec)

            return schedule(spec.receipt, measure, check_host, dict(
                benchmark=spec.benchmark,
                head=head, cpu=cpu, method=method, initial=initial, sha256=digest,
                go=subprocess.check_output(["go", "version"], text=True).strip()), spec)
        finally:
            print(f"cleanup_preview={tmp}")


def verify_checks(output, spec=FTS073):
    required = list(spec.required)
    required.extend("Workloads/" + cell for cell in spec.cells)
    for name in required:
        if f"--- PASS: {spec.test}{name} " not in output:
            raise RuntimeError(f"missing parity check: {name}")


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument("--tr31", action="store_true")
    args = parser.parse_args()
    try:
        raise SystemExit(0 if run(TR31 if args.tr31 else FTS073) else 1)
    except (RuntimeError, FileExistsError) as error:
        raise SystemExit(str(error))
