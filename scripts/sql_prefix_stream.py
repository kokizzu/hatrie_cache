"""Compare unindexed public prefix scans with the CP4443 prototype."""
import argparse
import hashlib
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time

from fts073_controls import PREFIX_SCAN as SCAN, paired_binaries, token_inputs, write_position_overlay

CASES = "early late miss repeat mixed duplicate invalid empty short".split()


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
    return parse_samples(result.stdout)


def parse_samples(output):
    rows = re.findall(r"prefix32 (\w+) (\d+) (\d+)$", output, re.MULTILINE)
    if [name for name, _, _ in rows] != CASES:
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


def stack_delta(current, previous):
    delta = {}
    for path in current.keys() | previous.keys():
        size, count = current.get(path, (0, 0))
        old_size, old_count = previous.get(path, (0, 0))
        if size < old_size or count < old_count:
            raise ValueError("allocation profile lost a stack or counter")
        if size != old_size or count != old_count:
            delta[path] = size - old_size, count - old_count
    return delta


def stack_series():
    with tempfile.TemporaryDirectory(prefix="hatrie-prefix-scan-") as tmp:
        binary = Path(tmp) / "primary.test"
        env = dict(os.environ, TMPDIR=tmp, GOMAXPROCS="1", SQL_PREFIX_BYTES="1",
                   SQL_PREFIX_WARM="1", SQL_PREFIX_PROFILE="series")
        start = time.monotonic()
        subprocess.run(["go", "test", "-c", "-o", binary, "./hat/hatCache"], check=True, env=env)
        print("build seconds", round(time.monotonic() - start, 2), flush=True)
        env["GODEBUG"] = "memprofilerate=1"
        for case in ("repeat", "mixed"):
            start = time.monotonic()
            output = subprocess.check_output(
                [binary, "-test.v", "-test.cpu=1", f"-test.run=^TestSQLTextPrefixStreamScan$/^{case}$"],
                cwd=tmp, env=env, text=True)
            batches = output.split(f"prefix32 {case} ")[1:]
            if len(batches) != 8 or output.count("prefix warmup complete") != 1:
                raise ValueError("incomplete series")
            previous, profiles = {}, []
            for i, batch in enumerate(batches, 1):
                classes = re.findall(r"size24 (\d+)$", batch, re.MULTILINE)
                current = {}
                for size, count, path in re.findall(r"scanstack (\d+) (\d+) (.+)$", batch, re.MULTILINE):
                    a, b = current.get(path, (0, 0))
                    current[path] = a + int(size), b + int(count)
                delta = stack_delta(current, previous)
                if not delta or len(classes) != 1:
                    raise ValueError("missing batch stacks or 24-byte class")
                previous = current
                profiles.append(delta)
                print(case, i, batch.splitlines()[0], classes[0], *map(sum, zip(*delta.values())))
            for path in sorted(set().union(*profiles)):
                samples = [p.get(path, (0, 0)) for p in profiles]
                if len(set(samples)) > 1:
                    print(path, samples)
            print(case, "seconds", round(time.monotonic() - start, 2), flush=True)


def qualify(run):
    controls = [run("primary", i) for i in range(8)]
    baseline = controls[0]
    unstable = [name for name in CASES if any(row[name] != baseline[name] for row in controls)]
    if unstable:
        raise ValueError(f"unstable primary: {unstable}")
    candidates = [run("stream", i) for i in range(8)]
    failed = [name for name in CASES if any(
        row[name][j] > baseline[name][j] for row in candidates for j in (0, 1))]
    if failed:
        raise ValueError(f"resource increase: {failed}")


def case_profiles(output):
    parse_samples(output)
    previous, cases = {}, {}
    for name, batch in zip(CASES, output.split("prefix32 ")[1:], strict=True):
        current = {}
        for size, count, path in re.findall(r"scanstack (\d+) (\d+) (.+)$", batch, re.MULTILINE):
            a, b = current.get(path, (0, 0))
            current[path] = a + int(size), b + int(count)
        cases[name] = stack_delta(current, previous)
        if not cases[name]:
            raise ValueError(f"missing allocation stacks for {name}")
        previous = current
    return cases


def counters(raw, stacks, name):
    return (*raw[name], *map(sum, zip(*stacks[name].values())))


def qualify_profiles(run):
    controls = [run("primary", i) for i in range(8)]
    baseline = controls[0][1]
    unstable = [name for name in CASES if any(p[name] != baseline[name] for _, p in controls)]
    if unstable:
        raise ValueError(f"unstable primary stacks: {unstable}")
    failed = set()
    for i, control in enumerate(controls):
        candidate = run("stream", i)
        for name in CASES:
            before = counters(*control, name)
            after = counters(*candidate, name)
            if any(b > a for a, b in zip(before, after, strict=True)):
                failed.add(name)
    if failed:
        raise ValueError(f"resource increase: {sorted(failed)}")


def isolated_samples(output):
    markers = ("prefix timer stopped", "prefix warmup complete", "prefix timer restored")
    if any(output.count(marker) != 1 for marker in markers):
        raise RuntimeError("missing or duplicate prefix preparation")
    start, ready, end = map(output.index, markers)
    if not start < ready < output.find("prefix32 ") <= output.rfind("prefix32 ") < end:
        raise RuntimeError("unexpected prefix preparation order")
    return parse_samples(output)


def warm(profile=False, isolate=False):
    with tempfile.TemporaryDirectory(prefix="hatrie-prefix-scan-") as tmp:
        print(f"cleanup_preview={tmp}", flush=True)
        env = dict(os.environ, TMPDIR=tmp, SQL_PREFIX_BYTES="1", SQL_PREFIX_WARM="1",
                   SQL_PREFIX_ISOLATE="1" if isolate else "0",
                   SQL_PREFIX_PROFILE="1" if profile else "0", GOMAXPROCS="1")

        def run(arm, index):
            binary = Path(tmp) / (arm + ".test")
            start = time.monotonic()
            if index == 0:
                flags = [] if arm == "primary" else [overlay(tmp)]
                subprocess.run(["go", "test", "-c", *flags, "-o", binary, "./hat/hatCache"],
                               check=True, env=env)
                print(arm, "build", round(time.monotonic() - start, 2), flush=True)
                start = time.monotonic()
            runtime = dict(env, GODEBUG="memprofilerate=1") if profile else env
            result = subprocess.run([binary, "-test.v", "-test.cpu=1", "-test.run=^TestSQLText.*Prefix"],
                                    cwd=tmp, env=runtime, text=True, stdout=subprocess.PIPE)
            if result.returncode or result.stdout.count("prefix warmup complete") != 1:
                raise RuntimeError(result.stdout)
            rows = isolated_samples(result.stdout) if isolate else parse_samples(result.stdout)
            if profile:
                stacks = case_profiles(result.stdout)
                print(arm, index + 1, round(time.monotonic() - start, 2),
                      *(counters(rows, stacks, name) for name in CASES), flush=True)
                return rows, stacks
            print(arm, index + 1, round(time.monotonic() - start, 2), *rows.values(), flush=True)
            return rows

        if profile:
            qualify_profiles(run)
        else:
            qualify(run)


def main():
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--scan", choices=("parity", "race", "paired"))
    group.add_argument("--profile-primary", action="store_true")
    group.add_argument("--warm", action="store_true")
    group.add_argument("--stack-series", action="store_true")
    group.add_argument("--warm-profile", action="store_true")
    group.add_argument("--isolated", action="store_true")
    args = parser.parse_args()
    if args.scan:
        os.umask(0o077)
        ok = paired_binaries(SCAN, overlay, args.scan != "paired", args.scan == "race")
        raise SystemExit(0 if ok else 1)
    if args.isolated:
        return warm(isolate=True)
    if args.warm_profile:
        return warm(profile=True)
    if args.stack_series:
        return stack_series()
    if args.warm:
        return warm()
    if args.profile_primary:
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
