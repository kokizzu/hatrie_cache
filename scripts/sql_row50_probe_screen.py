"""Check SQL AND membership counts separately from uninstrumented amd64 frames."""

import argparse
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
    return overlay_files(tmp, {owner: primary, fixture: tests})


def overlay_files(tmp, files):
    mapping = {}
    for path, text in files.items():
        target = tmp / path.name
        target.write_text(text)
        mapping[str(path)] = str(target)
    overlay = tmp / "overlay.json"
    overlay.write_text(json.dumps({"Replace": mapping}))
    return "-overlay=" + str(overlay)


def rejection_hint(text):
    loop = "for _, ordinal := range candidates {"
    text = replace_once(text, loop, """hint := -1
		for _, ordinal := range candidates {
			if hint >= 0 {
				if !postings[hint].Contains(ordinal) {
					continue
				}
				// One unsuccessful prediction permanently restores the
				// original order, costing at most one extra membership test.
				hint = -2
			}""")
    reject = "if index != base && !postings[index].Contains(ordinal) {"
    return replace_once(text, reject, reject + """
					if hint == -1 && len(postings) <= 16 && (index > 1 || index == 1 && base != 0) {
						hint = index
					}""")


def count_hint(text, tests):
    # The counter build runs only serial direct-helper tests.
    for index in ("index", "hint"):
        call = f"postings[{index}].Contains(ordinal)"
        text = replace_once(text, call, "func() bool { row50Calls++; return " + call + " }()")
    text += "\nvar row50Calls int\n"
    for anchor in ('if !reflect.DeepEqual(sqlSecondaryBitmapOrdinals("AND", postings), want)',
                   'got := sqlSecondaryBitmapOrdinals("AND", order)'):
        tests = replace_once(tests, anchor, "row50Calls = 0\n" + anchor)
    tests = replace_once(tests, 't.Logf("modeled probes %d/%d", current, ordered)', '''
        expected := current
        if reject == width-1 {
            expected -= 252*(width-2)
        }
        if row50Calls != expected {
            t.Fatalf("hint calls %d, want %d", row50Calls, expected)
        }
        t.Logf("hint probes %d/%d", current, row50Calls)''')
    anchor = 'got := sqlSecondaryBitmapOrdinals("AND", order)'
    tests = replace_once(tests, anchor, anchor + '''
        if offset == 0 {
            expected := map[string]int{"alternate":17, "phase":11, "resume":23, "all":24}[tc.name]
            current := row50ProbeWork(order, false)
            if row50Calls != expected || row50Calls > current+1 {
                t.Fatalf("hint calls %d, want %d", row50Calls, expected)
            }
            t.Logf("hint probes %d/%d", current, row50Calls)
        }''')
    return text, tests


def universal_postings(text):
    call = "ordinals := sqlSecondaryBitmapOrdinals(operation, postings)"
    # All indexes have refreshed against this snapshot before compaction.
    # Only the private header slice changes. Preserve one seed if all match.
    return replace_once(text, call, """if operation == "AND" {
		n := 0
		for i := range postings {
			if postings[i].Count() != uint64(len(snapshot.rows)) {
				if n != i {
					postings[n] = postings[i]
				}
				n++
			}
		}
		postings = postings[:max(1, n)]
	}
	""" + call)


def count_universal(text, tests):
    call = "postings[index].Contains(ordinal)"
    text = replace_once(text, call, "func() bool { row50Calls++; return " + call + " }()")
    text += "\nvar row50Calls int\n"
    tests = replace_once(tests, "rows := resolve()", """
            row50Calls = 0
            rows := resolve()
            t.Logf("coverage %s probes=%d", tc.name, row50Calls)""")
    return text, tests


def screen_trial(tmp, build, binary, env, prefix, universal, race):
    package = Path("hat/hatCache").resolve()
    owner = package / "sql_query.go"
    fixture = package / "sql_secondary_index_probe_order_test.go"
    name = "(*HatTrie).ResolveSQLSecondaryIndexedSource" if universal else "sqlSecondaryBitmapOrdinals"
    selector = "^" + re.escape(prefix + name) + "$"
    direct = ["TestSQLSecondaryBitmapProbeOrderSensitivity", "TestSQLSecondaryBitmapProbeSwitch"]
    cases = direct + ["TestSQLSecondaryBitmapProbeOrderCandidateParity",
                      "TestSQLBitmapSecondaryIndexIntersectionAndUnion",
                      "TestSQLBitmapSecondaryIndexThreeAndFourPredicateIntersections"]
    coverage = "TestSQLSecondaryBitmapUniversal"
    if universal:
        cases.append(coverage)
    allocations = {}

    def check(names):
        pattern = "^(" + "|".join(names) + ")$"
        result = subprocess.run([binary, "-test.v", "-test.run=" + pattern], cwd=tmp, env=env,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        if result.returncode:
            print(result.stdout)
            result.check_returncode()
        for test in names:
            if result.stdout.count("--- PASS: " + test + " (") != 1:
                raise ValueError("missing " + test)
        return result.stdout

    def inspect(label):
        output = check(cases)
        if universal:
            allocations[label] = metrics(output, "allocs")
            print(label, allocations[label], flush=True)
        assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], env=env, text=True)
        size = frame_size(assembly, name, package=prefix)
        print(label, "parity passed, frame", size, flush=True)
        return size

    def compile_trial(label, files):
        start = time.monotonic()
        subprocess.run([*build, overlay_files(tmp, files), "./hat/hatCache"], env=env, check=True)
        print(f"{label} build {time.monotonic()-start:.2f}s", flush=True)

    expected = {"full": (256, 0), "early": (256, 0), "late": (256, 0), "mixed": (192, 64),
                "partial": (64, 64), "repeat": (384, 128), "empty": (0, 0), "union": (0, 0)}

    def metrics(output, metric):
        rows = re.findall(r"coverage (\w+) " + metric + r"=(\d+)", output)
        data = {cell: int(value) for cell, value in rows}
        if len(rows) != len(expected) or data.keys() != expected.keys():
            raise ValueError("incomplete coverage " + metric)
        return data

    if race:
        check(cases)
        print("primary race parity passed", flush=True)
        compile_trial("universal race", {owner: universal_postings(owner.read_text())})
        check(cases)
        print("universal race parity passed", flush=True)
        return
    baseline = inspect("primary")
    if universal:
        original = owner.read_text()
        trial = universal_postings(original)
        compile_trial("universal", {owner: trial})
        candidate = inspect("universal")
        for arm, source in enumerate((original, trial)):
            counted, tests = count_universal(source, fixture.read_text())
            compile_trial(f"counter {arm}", {owner: counted, fixture: tests})
            probes = metrics(check([coverage]), "probes")
            print("probes", arm, probes, flush=True)
            if any(probes[key] != pair[arm] for key, pair in expected.items()):
                raise ValueError("unexpected membership counts")
        growth = any(allocations["universal"][k] > allocations["primary"][k] for k in expected)
        print("resource decision:", "reject" if candidate > baseline or growth else "pass")
        return
    trial = rejection_hint(owner.read_text())
    compile_trial("hint", {owner: trial})
    candidate = inspect("hint")
    counted, tests = count_hint(trial, fixture.read_text())
    compile_trial("counter", {owner: counted, fixture: tests})
    output = check(direct)
    for line in output.splitlines():
        if "hint probes " in line or line.startswith("=== RUN"):
            print(line)
    if output.count("hint probes ") != 12:
        raise ValueError("incomplete hint counts")
    print("frame decision:", "reject" if candidate > baseline else "pass")


def screen(tmp, hint=False, universal=False, race=False):
    env = dict(os.environ, TMPDIR=str(tmp), GOTMPDIR=str(tmp), GOFLAGS="", GOWORK="off")
    binary = tmp / "probe.test"
    build = ["go", "test", "-mod=readonly", "-c", "-o", binary]
    if race:
        build.append("-race")
    package = "./hat/hatCache"
    print(subprocess.check_output(["go", "version"], text=True, env=env).strip())
    start = time.monotonic()
    subprocess.run([*build, package], env=env, check=True)
    print(f"primary build {time.monotonic()-start:.2f}s", flush=True)
    prefix = "hatrie_cache/hat/hatCache."
    if hint or universal or race:
        return screen_trial(tmp, build, binary, env, prefix, universal or race, race)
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
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--hint", action="store_true")
    group.add_argument("--universal", action="store_true")
    group.add_argument("--universal-race", action="store_true")
    args = parser.parse_args()
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="sql-row50-probes-", dir="/tmp") as folder:
        try:
            screen(Path(folder), args.hint, args.universal, args.universal_race)
        finally:
            print("cleanup_preview=" + folder, flush=True)
    if Path(folder).exists():
        raise RuntimeError("probe scratch remains")
