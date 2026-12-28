"""Observe serialized protobuf response buffer capacity without timing requests."""

import argparse
import os
from pathlib import Path
import re
import subprocess
import tempfile


def retention(binary, env):
    for run in range(1, 4):
        for size in ("near", "oversized"):
            for state in ("idle", "active"):
                mode = f"{size}-{state}"
                settings = dict(env, GOMAXPROCS="1", GOGC="off", GODEBUG="memprofilerate=1",
                                RPD016_PROFILE=mode)
                result = subprocess.run([binary, "-test.v", "-test.run=^TestRPD016Retention$"],
                                        env=settings, cwd=binary.parent, text=True, stdout=subprocess.PIPE)
                if result.returncode:
                    print(result.stdout)
                    result.check_returncode()
                rows = re.findall(rf"mode={mode} allocated=(\d+) live=(\d+)", result.stdout)
                if len(rows) != 1:
                    raise ValueError("missing or duplicated wire profile")
                print(run, mode, *rows[0])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--retention", action="store_true")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="hatrie-wire-capacity-", dir="/tmp") as tmp:
        try:
            binary = Path(tmp) / "command.test"
            env = dict(os.environ, TMPDIR=tmp, GOTMPDIR=tmp, GOWORK="off", GOFLAGS="")
            subprocess.run(["go", "test", "-mod=readonly", "-c", "-o", binary, "./hat/hatCommand"],
                           env=env, check=True)
            if args.retention:
                return retention(binary, env)
            for gc in ("100", "off"):
                for run in range(1, 4):
                    result = subprocess.run([binary, "-test.v", "-test.run=^TestRPD016ResponseCapacity$"],
                                            env=dict(env, GOMAXPROCS="1", GOGC=gc), cwd=tmp,
                                            text=True, stdout=subprocess.PIPE)
                    if result.returncode:
                        print(result.stdout)
                        result.check_returncode()
                    rows = re.findall(r"step=(\d+) value=(\d+) wire=(\d+) capacity=(\d+)", result.stdout)
                    if [int(row[0]) for row in rows] != list(range(8)):
                        raise ValueError("missing or reordered response samples")
                    for step, value, wire, capacity in rows:
                        print(gc, run, step, value, wire, capacity)
        finally:
            print("cleanup_preview=" + tmp)


if __name__ == "__main__":
    main()
