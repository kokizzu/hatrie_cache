"""Run SQL package correctness checks with their required CPU settings."""

import os
import subprocess
import tempfile
import time


PINNED = (
    "TestCH030DynamicMapExistsAAHostCPULimitUsesRunnerValue",
    "TestCH037NestedMapArrayJoinPairedAAV3HostCPUCount",
)


def run(label, env, *args):
    start = time.monotonic()
    try:
        subprocess.run(["go", "test", "-count=1", *args, "./hat/hatSql"],
                       env=env, check=True)
    finally:
        print(f"{label} elapsed={time.monotonic() - start:.2f}s", flush=True)


def main():
    cpus = os.sched_getaffinity(0)
    if len(cpus) < 2:
        raise SystemExit("parallel SQL decoding requires at least two available CPUs")
    pattern = "^(" + "|".join(PINNED) + ")$"
    with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-") as scratch:
        print(f"task_scratch={scratch}", flush=True)
        env = dict(os.environ, TMPDIR=scratch, GOTMPDIR=scratch)
        env.pop("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT", None)
        run("parallel", env, "-skip", pattern)
        # Pin only the test executable so both stages reuse Go's build cache.
        env["HATRIE_OPTIMIZATION_HOST_CPU_LIMIT"] = str(len(cpus))
        env["GOMAXPROCS"] = "1"
        run("pinned", env, "-exec", f"taskset -c {min(cpus)}",
            "-cpu=1", "-run", pattern, "-v")


if __name__ == "__main__":
    main()
