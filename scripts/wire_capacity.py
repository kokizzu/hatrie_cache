"""Observe serialized protobuf response buffer capacity without timing requests."""

import os
from pathlib import Path
import re
import subprocess
import tempfile


def main():
    with tempfile.TemporaryDirectory(prefix="hatrie-wire-capacity-", dir="/tmp") as tmp:
        try:
            binary = Path(tmp) / "command.test"
            env = dict(os.environ, TMPDIR=tmp, GOTMPDIR=tmp, GOWORK="off", GOFLAGS="")
            subprocess.run(["go", "test", "-mod=readonly", "-c", "-o", binary, "./hat/hatCommand"],
                           env=env, check=True)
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
