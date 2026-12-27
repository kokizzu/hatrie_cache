"""Compare unindexed public prefix scans with the CP4443 prototype."""
import argparse
import hashlib
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time

from fts073_controls import token_inputs, write_position_overlay


def overlay(tmp):
    source, text = token_inputs()
    raw = source.with_name("prefix_stream_test.go").read_bytes()
    if hashlib.sha256(raw).hexdigest() != "ce27ac220daa76a48b4a6810e391c04b3f3cf6a22661f4e7a9ce39429c505de5":
        raise RuntimeError("review prefix prototype")
    body = raw.decode().split("func streamSQLPrefix(", 1)[1].split("func TestSQLPrefixStreamParity", 1)[0]
    head, marker, _ = text.partition("func textContainsPrefix(")
    if not marker:
        raise RuntimeError("missing prefix matcher")
    return write_position_overlay(tmp, source, head + marker + body)


def sample(tmp, arm, flags):
    start = time.monotonic()
    cmd = ["go", "test", *flags, "-count=1", "-cpu=1", "-v", "-run", "^TestSQLText.*Prefix", "./hat/hatCache"]
    result = subprocess.run(cmd, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            env=dict(os.environ, TMPDIR=tmp, SQL_PREFIX_BYTES="1", GOMAXPROCS="1"))
    print(arm, "seconds", round(time.monotonic() - start, 2), flush=True)
    if result.returncode:
        print(result.stdout)
        result.check_returncode()
    rows = re.findall(r"prefix32 (\w+) (\d+) (\d+)$", result.stdout, re.MULTILINE)
    if [name for name, _, _ in rows] != "early late miss repeat mixed duplicate invalid empty short".split():
        raise RuntimeError("missing or duplicate scan samples")
    return {name: (int(size), int(count)) for name, size, count in rows}


def profile_primary():
    """Inspect unchanged empty-prefix scans only. Never launch a candidate."""
    totals, profiles = [], []
    with tempfile.TemporaryDirectory(prefix="hatrie-prefix-scan-") as tmp:
        binary = Path(tmp) / "primary.test"
        env = dict(os.environ, TMPDIR=tmp, GOMAXPROCS="1", SQL_PREFIX_BYTES="1", SQL_PREFIX_PROFILE="1")
        start = time.monotonic()
        subprocess.run(["go", "test", "-c", "-o", binary, "./hat/hatCache"], check=True, env=env)
        print("build seconds", round(time.monotonic() - start, 2), flush=True)
        env["GODEBUG"] = "memprofilerate=1"
        for i in range(8):
            output = subprocess.check_output(
                [binary, "-test.v", "-test.cpu=1", "-test.run=^TestSQLTextPrefixStreamScan$/^empty$"],
                cwd=tmp, env=env, text=True)
            rows = re.findall(r"prefix32 empty (\d+) (\d+)$", output, re.MULTILINE)
            if len(rows) != 1:
                raise RuntimeError("expected one empty-prefix batch")
            totals.append(tuple(map(int, rows[0])))
            stacks = {}
            for size, count, path in re.findall(r"scanstack (\d+) (\d+) (.+)$", output, re.MULTILINE):
                a, b = stacks.get(path, (0, 0))
                stacks[path] = a + int(size), b + int(count)
            if not stacks:
                raise RuntimeError("no measured allocation stacks")
            profiles.append(stacks)
            print(i + 1, *totals[-1], len(stacks), *map(sum, zip(*stacks.values())))
    if Path(tmp).exists():
        raise RuntimeError("profile scratch remains")
    varying = 0
    for path in sorted(set().union(*profiles)):
        samples = [p.get(path, (0, 0)) for p in profiles]
        if len(set(samples)) > 1:
            varying += 1
            print(path, samples)
    print("distinct totals", len(set(totals)), "varying stacks", varying)
    if len(set(totals)) != 1 or varying:
        raise SystemExit("unstable primary allocation controls")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--profile-primary", action="store_true")
    if parser.parse_args().profile_primary:
        return profile_primary()
    with tempfile.TemporaryDirectory(prefix="hatrie-prefix-scan-") as tmp:
        flag = overlay(tmp)
        primary = sample(tmp, "primary", [])
        stream = sample(tmp, "stream", [flag])
    if Path(tmp).exists():
        raise RuntimeError("scan scratch remains")
    failed = []
    for name, (size, count) in primary.items():
        other_size, other_count = stream[name]
        print(name, size, count, other_size, other_count)
        if other_size > size or other_count > count:
            failed.append(name)
    if failed:
        raise SystemExit(f"resource increases: {failed}")


if __name__ == "__main__":
    main()
