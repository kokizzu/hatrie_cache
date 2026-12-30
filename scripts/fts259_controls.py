"""Run CP4903 only on the parity-checked primary and two-head binaries."""

from functools import partial
import hashlib
import os
from pathlib import Path
import subprocess
import sys

import fts073_controls as gate
from sql_secondary_controls import require_fts205


PLAN = gate.FTS259


def ready(head):
    prerequisite = require_fts205()
    if prerequisite["status"] not in ("finished", "rejected"):
        raise RuntimeError("incomplete FTS-205")
    if gate.primary() != head:
        raise RuntimeError("source changed during build")
    for receipt in (PLAN.receipt, PLAN.receipt.with_name("comparison.jsonl")):
        if receipt.exists():
            raise FileExistsError(receipt)
    return dict(head=head, fts205=prerequisite, initial=gate.check_host())


def measure(commands, cpu, tmp, name):
    binary, cell = gate.audit_arm(name, commands)
    if cell not in PLAN.cells:
        raise ValueError("unexpected workload")
    args = ["taskset", "-c", str(cpu), binary, "-test.run=^$",
            f"-test.bench={gate.selector(PLAN, cell)}", "-test.cpu=1", "-test.benchmem",
            f"-test.benchtime={PLAN.duration}", "-test.count=1"]
    env = dict(os.environ, GOMAXPROCS="1", GOGC="100")
    output = subprocess.check_output(args, cwd=tmp, env=env, text=True)
    return gate.parse(output, cell, PLAN)


def run(head, tmp):
    metadata = ready(head)
    commands = {arm: tmp / (arm + ".test") for arm in (PLAN.baseline, PLAN.candidate)}
    for arm, binary in commands.items():
        with binary.open("rb") as stream:
            metadata[arm + "_sha256"] = hashlib.file_digest(stream, "sha256").hexdigest()
    if metadata["primary_sha256"] == metadata["pair_sha256"]:
        raise ValueError("identical binaries")
    metadata.update(benchmark=PLAN.benchmark, cells=PLAN.cells, pairs=PLAN.pairs,
                    go=subprocess.check_output(["go", "version"], text=True).strip(),
                    postbuild=gate.postbuild_ready_samples())
    cpu, method = gate.screened_cpu(PLAN, metadata)
    if cpu is None:
        raise RuntimeError("no CPU available")
    metadata.update(cpu=cpu, method=method, prewarm=ready(head)["initial"])
    check = gate.sibling_monitor(metadata["siblings"], gate.check_host)
    return gate.json_schedule(PLAN.receipt, partial(measure, commands, cpu, tmp), check, metadata, PLAN)


if __name__ == "__main__":
    try:
        if len(sys.argv) == 2:
            ready(sys.argv[1])
        elif len(sys.argv) != 3 or not run(sys.argv[1], Path(sys.argv[2])):
            raise SystemExit(1)
    except (RuntimeError, ValueError, FileExistsError) as error:
        raise SystemExit(str(error)) from None
