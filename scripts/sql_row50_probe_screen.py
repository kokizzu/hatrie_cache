"""Check SQL AND membership counts separately from uninstrumented amd64 frames."""

import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time

from bloom_restore_frames import frame_size


def replace_once(text, old, new):
    if text.count(old) != 1:
        raise ValueError("review SQL probe site: " + old)
    return text.replace(old, new)


def instrument(tmp):
    package = Path("hat/hatCache").resolve()
    owner = package / "sql_query.go"
    fixture = package / "sql_secondary_index_probe_order_test.go"
    # Count after short-circuiting the base skip. Only the serial sensitivity
    # test runs in this binary. Never use this build for frames or timing.
    primary = replace_once(owner.read_text(), "postings[index].Contains(ordinal)",
                           "func() bool { row50A++; return postings[index].Contains(ordinal) }()")
    primary += "\nvar row50A, row50B int\n"
    tests = replace_once(fixture.read_text(), "probes[index].Contains(ordinal)",
                         "func() bool { row50B++; return probes[index].Contains(ordinal) }()")
    anchor = 'if !reflect.DeepEqual(sqlSecondaryBitmapOrdinals("AND", postings), want)'
    tests = replace_once(tests, anchor, "row50A, row50B = 0, 0\n" + anchor)
    tests = replace_once(tests, 't.Logf("modeled probes %d/%d", current, ordered)', '''
        if row50A != current || row50B != ordered {
            t.Fatalf("actual probes %d/%d, modeled %d/%d", row50A, row50B, current, ordered)
        }
        t.Logf("actual probes %d/%d", row50A, row50B)''')
    mapping = {}
    for path, text in ((owner, primary), (fixture, tests)):
        target = tmp / path.name
        target.write_text(text)
        mapping[str(path)] = str(target)
    overlay = tmp / "overlay.json"
    overlay.write_text(json.dumps({"Replace": mapping}))
    return "-overlay=" + str(overlay)


def screen(tmp):
    env = dict(os.environ, TMPDIR=str(tmp), GOTMPDIR=str(tmp), GOFLAGS="", GOWORK="off")
    binary = tmp / "probe.test"
    build = ["go", "test", "-mod=readonly", "-c", "-o", binary]
    package = "./hat/hatCache"
    print(subprocess.check_output(["go", "version"], text=True, env=env).strip())
    start = time.monotonic()
    subprocess.run([*build, package], env=env, check=True)
    print(f"ordinary build {time.monotonic()-start:.2f}s", flush=True)
    prefix = "hatrie_cache/hat/hatCache."
    for name in ("sqlSecondaryBitmapOrdinals", "sqlSecondaryBitmapOrdinalsProbeOrderCandidateTestOnly"):
        assembly = subprocess.check_output(["go", "tool", "objdump", "-s", "^" + re.escape(prefix + name) + "$",
                                            binary], env=env, text=True)
        print(name, frame_size(assembly, name, package=prefix), flush=True)
    start = time.monotonic()
    subprocess.run([*build, instrument(tmp), package], env=env, check=True)
    print(f"instrumented build {time.monotonic()-start:.2f}s", flush=True)
    test = "TestSQLSecondaryBitmapProbeOrderSensitivity"
    result = subprocess.run([binary, "-test.v", "-test.run=^" + test + "$"], cwd=tmp, env=env,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    print(result.stdout, end="")
    result.check_returncode()
    for width in (3, 4, 8, 16):
        for reject in (1, width - 1):
            if result.stdout.count(f"--- PASS: {test}/width{width}/reject{reject} (") != 1:
                raise ValueError("missing probe workload")
    if result.stdout.count("actual probes ") != 8:
        raise ValueError("incomplete probe counters")


if __name__ == "__main__":
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="sql-row50-probes-", dir="/tmp") as folder:
        try:
            screen(Path(folder))
        finally:
            print("cleanup_preview=" + folder, flush=True)
    if Path(folder).exists():
        raise RuntimeError("probe scratch remains")
