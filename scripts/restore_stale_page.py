"""Profile persistent loads and compare isolated restore candidates."""
import argparse
import json
import os
from pathlib import Path
import re
from statistics import median
import subprocess
import tempfile
import time


def run(root, overlay, *flags, source_name="snapshot.go", extra_sources=()):
    command = ["go", "test"]
    if overlay:
        command.append("-overlay=" + str(overlay))
    start = time.monotonic()
    result = subprocess.run(
        [*command, *flags, "./hat/hatCache"], text=True,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        env=dict(os.environ, TMPDIR=str(root), GOTMPDIR=str(root), GOMAXPROCS="1"),
    )
    print("overlay" if overlay else "primary", flags[0], result.returncode,
          f"{time.monotonic() - start:.2f}s", flush=True)
    expected = {source_name, "overlay.json", *extra_sources}
    if {p.name for p in root.iterdir()} != expected:
        raise SystemExit("unexpected Go test residue")
    if result.returncode:
        raise SystemExit(result.stdout)
    return result.stdout


def compare(root, overlay):
    for build in (None, overlay):
        result = run(root, build, "-run=Test(DeleteKeysNotIn|LoadSnapshot|SnapshotRoundTrip|SortedStalePage|LevelDBStoreLoad|LocalPartition.*Restore)", "-count=1", "-v")
        if "--- PASS: TestSortedStalePageParity" not in result:
            raise SystemExit("missing parity test")
    samples = {}
    for build in (None, overlay):
        output = run(root, build, "-run=^$", "-bench=^BenchmarkSortedStalePage$",
                     "-benchmem", "-benchtime=50x", "-count=5")
        for case in ("0", "1", "1024"):
            pairs = re.findall(rf"^BenchmarkSortedStalePage/stale{case}(?:-\d+)?\s+50\s+.*?\s+(\d+) B/op\s+(\d+) allocs/op", output, re.M)
            if len(pairs) != 5:
                raise SystemExit(output)
            samples[build, case] = tuple(median(map(int, col)) for col in zip(*pairs))
    for case in ("0", "1", "1024"):
        base, trial = samples[None, case], samples[overlay, case]
        print(case, "stale, median (B/op, allocs/op)", base, trial)
        if any(b > a for a, b in zip(base, trial)) or (case == "0" and trial[1] >= base[1]):
            raise SystemExit("allocation gate failed")


def compare_store(root, overlay, string_decode=False, mixed=False, baseline=None, both=False, extra_sources=()):
    suites = ["RestoreMixedStore" if mixed else "RestoreStaleStore"]
    if both:
        suites = ["RestoreStaleStore", "RestoreMixedStore"]
    required = ("TestRestoreStaleStore", "TestSortedStalePageParity",
                "TestLoadLevelDBRollsBackExistingKeysAfterApplyFailure",
                "TestLocalPartitionPersistentRestoreRollsBackAllPartitionsOnError")
    source_name = "leveldb_storage_format.go" if string_decode else "snapshot.go"
    tests = "SortedStalePageParity|LoadLevelDB|LocalPartitionPersistentRestore|LevelDBStoreHotLoadRejectsCorrupt|RestoreStaleStore"
    if string_decode:
        tests += "|DenseStringDecode|LevelDBBinary"
        required += ("TestDenseStringDecode",)
    if mixed or both:
        tests += "|RestoreMixedStore"
    cases = [f"{suite}/{db}/p{parts}/stale{stale}" for suite in suites for db in ("leveldb", "pebble")
             for parts in (0, 8) for stale in (0, 1, 1024, 1025)]
    builds = [(baseline.parent if baseline else root, baseline), (root, overlay)]
    for directory, build in builds:
        result = run(directory, build, f"-run=Test({tests})", "-count=1", "-v",
                     source_name=source_name, extra_sources=extra_sources)
        for name in [*required, *("Test" + case for case in cases)]:
            if f"--- PASS: {name} (" not in result:
                raise SystemExit(f"missing parity test {name}")
    samples = {}
    for directory, build in builds:
        output = run(directory, build, "-run=^$", f"-bench=^Benchmark({'|'.join(suites)})$",
                     "-benchmem", "-benchtime=5x", "-count=5", source_name=source_name, extra_sources=extra_sources)
        for case in cases:
            pairs = re.findall(rf"^Benchmark{case}(?:-\d+)?\s+5\s+.*?\s+(\d+) B/op\s+(\d+) allocs/op", output, re.M)
            if len(pairs) != 5:
                raise SystemExit(output)
            samples[build, case] = tuple(median(map(int, col)) for col in zip(*pairs))
    failed = []
    for case in cases:
        base, trial = samples[baseline, case], samples[overlay, case]
        print(case if both else case.split("/", 1)[1], "median (B/op, allocs/op)", base, trial)
        if string_decode:
            if any(b >= a for a, b in zip(base, trial)):
                failed.append(case)
        elif any(b > a for a, b in zip(base, trial)) or (case.endswith("/stale0") and trial[0] >= base[0]):
            failed.append(case)
    if failed:
        raise SystemExit("allocation gate failed for " + ", ".join(failed))


def profile_store():
    with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-", dir="/tmp") as directory:
        root = Path(directory)
        binary = root / "restore.test"
        print("Disposable profile fixture", root, binary, flush=True)
        env = dict(os.environ, TMPDIR=directory, GOTMPDIR=directory)
        subprocess.run(["go", "test", "-c", "-o", str(binary), "./hat/hatCache"],
                       env=env, check=True)
        env.update(GOMAXPROCS="1", GODEBUG="memprofilerate=1")
        for backend in ("leveldb", "pebble"):
            for parts in (0, 8):
                case = f"{backend}/p{parts}"
                result = subprocess.run(
                    [str(binary), "-test.v", "-test.run=^TestDenseRestoreProfile$"],
                    env=dict(env, RESTORE_PROFILE=case), text=True,
                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                print(result.stdout, flush=True)
                if result.returncode or f"restore-profile {case} " not in result.stdout:
                    raise SystemExit(f"incomplete profile for {case}")
                if list(root.iterdir()) != [binary]:
                    raise SystemExit("unexpected profile residue")


def string_decode_trial(named_result=False):
    source = Path("hat/hatCache/leveldb_storage_format.go").resolve()
    original = source.read_text()
    old = """\tentry := snapshotEntry{
\t\tKey:  key,
\t\tType: entryType,
\t}
\tif err := reader.readSnapshotEntryValue(&entry); err != nil {
\t\treturn snapshotEntry{}, err
\t}"""
    new = """\tvar entry snapshotEntry
\tif entryType == "string" {
\t\tvalue, err := reader.readString()
\t\tif err != nil {
\t\t\treturn snapshotEntry{}, err
\t\t}
\t\tentry = snapshotEntry{Key: key, Type: entryType, String: value}
\t} else {
\t\tother := snapshotEntry{Key: key, Type: entryType}
\t\tif err := reader.readSnapshotEntryValue(&other); err != nil {
\t\t\treturn snapshotEntry{}, err
\t\t}
\t\tentry = other
\t}"""
    if named_result:
        signature = "func unmarshalLevelDBEntryBinary(data []byte) "
        unnamed = signature + "(snapshotEntry, error)"
        if original.count(unnamed) != 1:
            raise SystemExit("review changed binary decoder signature")
        original = original.replace(unnamed, signature + "(entry snapshotEntry, err error)")
        new = new.removeprefix("\tvar entry snapshotEntry\n").replace(
            "entry = snapshotEntry{Key: key, Type: entryType, String: value}",
            "entry.Key = key\n\t\tentry.Type = entryType\n\t\tentry.String = value")
    if original.count(old) != 1:
        raise SystemExit("review changed binary entry dispatch")
    return source, original.replace(old, new)


def scalar_trial(primary=False):
    source, named = string_decode_trial(named_result=True)
    # Reuse the production scalar cases, including the signed range check.
    reader = named.index("func (reader *levelDBBinaryReader) readSnapshotEntryValue(")
    cases = named[named.index('\tcase "counter":', reader):named.index("\tdefault:", reader)]
    if cases.count("\tcase ") != 3 or cases.count("return ") != 4:
        raise SystemExit("review changed scalar cases")
    cases = cases.replace("return ", "return snapshotEntry{}, ")
    decoder = named.index("func unmarshalLevelDBEntryBinary(")
    start = named.index('\tif entryType == "string" {', decoder)
    end = named.index("\t\tother := snapshotEntry", start)
    switch = "\tentry.Key = key\n\tentry.Type = entryType\n\tswitch entryType {\n"
    scalar = named[:start] + switch + cases + "\tdefault:\n" + named[end:]
    with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-", dir="/tmp") as directory:
        builds = {}
        for label, contents in (("named", named), ("scalar", scalar)):
            if primary and label == "named":
                continue
            root = Path(directory) / label
            root.mkdir()
            trial = root / source.name
            overlay = root / "overlay.json"
            print("Disposable fixture", root, trial, overlay, flush=True)
            trial.write_text(contents)
            overlay.write_text(json.dumps({"Replace": {str(source): str(trial)}}))
            builds[label] = overlay
        baseline, overlay = builds.get("named"), builds["scalar"]
        decoder_resources(overlay.parent, overlay, baseline, scalar=True)
        compare_store(overlay.parent, overlay, string_decode=True, mixed=True, baseline=baseline, both=primary)


def caller_fallback(contents, storage):
    call = "if err := reader.readSnapshotEntryValue(&entry); err != nil {\n\t\treturn snapshotEntry{}, err\n\t}"
    replacement = """payload, err := reader.readSnapshotEntryValue(&entry)
	if err != nil {
		return snapshotEntry{}, err
	}
	if payload != nil {
		other := snapshotEntry{Key: key, Type: entryType}
		if err := unmarshalSnapshotEntryValueJSON(payload, &other); err != nil {
			return snapshotEntry{}, err
		}
		entry = other
	}"""
    if contents.count(call) != 1:
        raise SystemExit("review changed decoder caller")
    contents = contents.replace(call, replacement)
    if not storage:
        return contents
    start = contents.index("func (reader *levelDBBinaryReader) readSnapshotEntryValue(")
    end = contents.index("\n}", start)
    body = contents[start:contents.index("\tdefault:", start)]
    if body.count("return ") != 4 or body.count(") error {") != 1:
        raise SystemExit("review changed scalar dispatch")
    body = body.replace(") error {", ") ([]byte, error) {").replace("return ", "return nil, ")
    body += "\tdefault:\n\t\treturn reader.readBytes()\n\t}\n\treturn nil, nil"
    return contents[:start] + body + contents[end:]


def separate_readers(contents, storage):
    call = """entry.Key = key
	entry.Type = entryType
	if err := reader.readSnapshotEntryValue(&entry); err != nil {
		return snapshotEntry{}, err
	}"""
    replacement = """switch entryType {
	case "counter", "string", "bytes":
		entry.Key = key
		entry.Type = entryType
		if err := reader.readSnapshotEntryValue(&entry); err != nil {
			return snapshotEntry{}, err
		}
	default:
		other := snapshotEntry{Key: key, Type: entryType}
		if err := reader.readStructuredEntry(&other); err != nil {
			return snapshotEntry{}, err
		}
		entry = other
	}"""
    if contents.count(call) != 1:
        raise SystemExit("review changed decoder caller")
    contents = contents.replace(call, replacement)
    if not storage:
        return contents
    start = contents.index("func (reader *levelDBBinaryReader) readSnapshotEntryValue(")
    branch = contents.index("\tdefault:", start)
    end = contents.index("\n}", branch)
    scalar = contents[start:branch]
    if re.findall(r'\tcase "([^"]+)":', scalar) != ["counter", "string", "bytes"]:
        raise SystemExit("review changed scalar cases")
    fallback = contents[branch:end].split("\n\t}\n\treturn nil")
    if len(fallback) != 2 or fallback[1]:
        raise SystemExit("review changed structured branch")
    body = fallback[0].removeprefix("\tdefault:").replace("\n\t\t", "\n\t")
    helper = "func (reader *levelDBBinaryReader) readStructuredEntry(entry *snapshotEntry) error {"
    return contents[:branch] + "\t}\n\treturn nil\n}\n\n" + helper + body + contents[end:]


def shared_trial(split=False, separate=False, race=False):
    with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-", dir="/tmp") as directory:
        root = Path(directory)
        overlay = root / "overlay.json"
        print("Disposable fixture", root, overlay, flush=True)
        replacements = {}
        for name, signature, init in (
            ("leveldb_storage_format.go", "unmarshalLevelDBEntryBinary(data []byte)",
             "entry := snapshotEntry{\n\t\tKey:  key,\n\t\tType: entryType,\n\t}"),
            ("replication_value_binary.go", "unmarshalReplicationValueBinary(key string, data []byte)",
             "entry := snapshotEntry{Key: key, Type: entryType}"),
        ):
            source = Path("hat/hatCache", name).resolve()
            contents = source.read_text()
            changes = [(signature + " (snapshotEntry, error)", signature + " (entry snapshotEntry, err error)"),
                       (init + "\n\tif err := reader.readSnapshotEntryValue",
                        "entry.Key = key\n\tentry.Type = entryType\n\tif err := reader.readSnapshotEntryValue")]
            if not split and name == "leveldb_storage_format.go":
                changes.append(("return unmarshalSnapshotEntryValueJSON(payload, entry)",
                                "other := *entry\n\t\terr = unmarshalSnapshotEntryValueJSON(payload, &other)"
                                "\n\t\t*entry = other\n\t\treturn err"))
            for old, new in changes:
                if contents.count(old) != 1:
                    raise SystemExit("review changed shared dispatch in " + name)
                contents = contents.replace(old, new)
            if split:
                transform = separate_readers if separate else caller_fallback
                contents = transform(contents, name == "leveldb_storage_format.go")
            trial = root / name
            print("Disposable source", trial, flush=True)
            trial.write_text(contents)
            replacements[str(source)] = str(trial)
        overlay.write_text(json.dumps({"Replace": replacements}))
        if race:
            race_decoders(root, overlay)
            return
        decoder_resources(root, overlay, scalar=True, shared=True, split=split, separate=separate)
        if split:
            compare_store(root, overlay, string_decode=True, both=True, extra_sources=("replication_value_binary.go",))


def decoder_resources(root, overlay, baseline=None, scalar=False, shared=False, split=False, separate=False):
    from bloom_restore_frames import CALL_PACKAGE, frame_size

    symbols = ["unmarshalLevelDBEntryBinary"]
    expected = {"leveldb_storage_format.go", "overlay.json"}
    tests = "^TestDenseStringDecode(Resources)?$"
    cases = {"string", "counter", "bytes", "small", "map", "queue", "top-k", "radix", "sample", "xor"}
    if shared:
        symbols.extend(["unmarshalReplicationValueBinary", "(*levelDBBinaryReader).readSnapshotEntryValue"])
        expected.add("replication_value_binary.go")
        tests = "^TestDense(StringDecode(Resources)?|ReplicationResources)$"
        cases |= {"replication/" + key for key in cases}
    if split:
        symbols.append("unmarshalSnapshotEntryValueJSON")
    fallback = "(*levelDBBinaryReader).readStructuredEntry"
    selected = symbols + ([fallback] if separate else [])
    selector = "^(" + "|".join(re.escape(CALL_PACKAGE + symbol) for symbol in selected) + ")$"
    frames, costs = [], []
    for arm, build in (("named" if baseline else "primary", baseline), ("trial", overlay)):
        directory = build.parent if build else root
        env = dict(os.environ, TMPDIR=str(directory), GOTMPDIR=str(directory))
        binary = directory / (arm + ".test")
        print("Disposable binary", binary, flush=True)
        start = time.monotonic()
        command = ["go", "test", "-c", "-o", str(binary)]
        if build:
            command.append("-overlay=" + str(build))
        subprocess.run([*command, "./hat/hatCache"], env=env, check=True)
        if shared:
            check_shared(subprocess.run(
                [binary, "-test.v", "-test.run=" + SHARED_TESTS], env=dict(env, GOMAXPROCS="1"),
                text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT))
        elif scalar:
            parity = subprocess.run(
                [binary, "-test.v", "-test.run=^TestDense(StringDecode|DecodeLengths|DecodeCounterBounds)$"],
                env=dict(env, GOMAXPROCS="1"), text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            if (parity.returncode or parity.stdout.count("--- PASS: TestDenseDecodeLengths/") != 8
                    or "--- PASS: TestDenseDecodeCounterBounds (" not in parity.stdout
                    or "--- PASS: TestDenseStringDecode (" not in parity.stdout):
                raise SystemExit(parity.stdout)
        assembly = subprocess.check_output(
            ["go", "tool", "objdump", "-s", selector, binary], env=env, text=True)
        frames.append([frame_size(assembly, symbol, package=CALL_PACKAGE) for symbol in symbols])
        if split:
            storage, replica, reader, structured = frames[-1]
            fallback_size = reader if not build else 0
            if separate:
                if build:
                    fallback_size = frame_size(assembly, fallback, symbols[3], package=CALL_PACKAGE)
                frames[-1].append(fallback_size)
            for caller in symbols[:2]:
                frame_size(assembly, caller, symbols[2], package=CALL_PACKAGE)
                if separate and build:
                    frame_size(assembly, caller, fallback, package=CALL_PACKAGE)
                else:
                    frame_size(assembly, caller if build else symbols[2], symbols[3], package=CALL_PACKAGE)
            for caller in (storage, replica):
                frames[-1].extend([caller + reader, caller + structured + fallback_size])
        result = subprocess.run(
            [str(binary), "-test.v", "-test.run=" + tests],
            env=dict(env, GOMAXPROCS="1", GOGC="off", GOMEMLIMIT="off", HATRIE_DECODE_RESOURCES="1"),
            text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        print(arm, "frame", frames[-1], f"{time.monotonic() - start:.2f}s", flush=True)
        rows = re.findall(r"decode-cost (\S+) (\d+) (\d+)", result.stdout)
        if (result.returncode or len(rows) != len(cases) or {row[0] for row in rows} != cases
                or "--- PASS: TestDenseStringDecode (" not in result.stdout):
            raise SystemExit(result.stdout)
        costs.append({key: (int(size), int(count)) for key, size, count in rows})
        binary.unlink()
        if {p.name for p in directory.iterdir()} != expected:
            raise SystemExit("unexpected decoder fixture residue")
    labels = selected + (["storage scalar", "storage structured", "replica scalar", "replica structured"]
                        if split else [])
    failed = [name for name, base, trial in zip(labels, *frames, strict=True) if trial > base]
    improve = {"bytes", "counter"} if scalar else set()
    if not baseline:
        improve.add("string")
    for key in sorted(cases):
        base, trial = (arm[key] for arm in costs)
        print(key, base, trial)
        if any(b > a or (key.removeprefix("replication/") in improve and b == a) for a, b in zip(base, trial)):
            failed.append(key)
    if failed:
        raise SystemExit("decoder resource gate failed: " + ", ".join(failed))


SHARED_TESTS = "^Test(Dense(StringDecode|ReplicationDecode|DecodeLengths|DecodeCounterBounds)|ReplicationValueBinaryRoundTripOmitsKeyAndStats)$"


def check_shared(result):
    if (result.returncode or result.stdout.count("--- PASS: TestDenseReplicationDecode/") != 10
            or result.stdout.count("--- PASS: TestDenseDecodeLengths/") != 8
            or "--- PASS: TestDenseDecodeCounterBounds (" not in result.stdout
            or "--- PASS: TestDenseStringDecode (" not in result.stdout
            or "--- PASS: TestReplicationValueBinaryRoundTripOmitsKeyAndStats (" not in result.stdout):
        raise SystemExit(result.stdout or "missing shared decoder checks")


def race_decoders(root, overlay):
    rollback = ["LoadLevelDBRollsBackExistingKeysAfterApplyFailure",
                "LocalPartitionPersistentRestoreRollsBackAllPartitionsOnError"]
    suites = ["RestoreStaleStore", "RestoreMixedStore"]
    selector = SHARED_TESTS + "|^Test(" + "|".join(["ConcurrentDenseDecoders", *rollback, *suites]) + ")$"
    required = rollback + [f"{suite}/{db}/p{parts}/stale{stale}" for suite in suites
                           for db in ("leveldb", "pebble") for parts in (0, 8)
                           for stale in (0, 1, 1024, 1025)]
    for build in (None, overlay):
        command = ["go", "test", "-race", "-count=1", "-v", "-run=" + selector]
        if build:
            command.append("-overlay=" + str(build))
        start = time.monotonic()
        result = subprocess.run([*command, "./hat/hatCache"], text=True, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, env=dict(os.environ, TMPDIR=str(root),
                                GOTMPDIR=str(root), GOMAXPROCS="4", GORACE="halt_on_error=1"))
        print("separate" if build else "primary", result.returncode,
              f"{time.monotonic() - start:.2f}s", flush=True)
        check_shared(result)
        if (result.stdout.count("--- PASS: TestConcurrentDenseDecoders/") != 10
                or any("--- PASS: Test" + name + " (" not in result.stdout for name in required)):
            raise SystemExit(result.stdout)
        if {p.name for p in root.iterdir()} != {"leveldb_storage_format.go", "replication_value_binary.go",
                                               "overlay.json"}:
            raise SystemExit("unexpected race fixture residue")


def storage_runner(mode):
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    runner = ["python3", "-B", "scripts/fts259_controls.py", mode, head]
    if subprocess.run(runner).returncode:
        raise SystemExit(f"{mode} CPU prerequisite failed before build")
    return runner


def fixed_size_trial(text, body, xor=False):
    anchor = "operation, err := validateSnapshotEntry(entry)"
    if body.count(anchor) != 1:
        raise ValueError("unexpected fixed entry validation")
    before, after = body.split(anchor)
    check, tail = after.split("\n\treturn levelDBLoadEntry{", 1)
    if "if err != nil" not in check or "levelDBShouldHotLoad(operation, now, policy)" not in tail:
        raise ValueError("unexpected fixed entry load decision")
    fast = """
	if policy.HotValuesOnly && policy.MaxValueBytes > 0 {
		var encoded string
		switch entry.Type {
		case "bloom_filter":
			encoded = entry.BloomFilter.Bits
		case "count_min_sketch":
			encoded = entry.CountMinSketch.Counters
		case "hyperloglog":
			encoded = entry.HyperLogLog.Registers
		case "cuckoo_filter":
			encoded = entry.CuckooFilter.Fingerprints
		default:
			goto generalSize
		}
		if size, ok := base64DecodedSize(encoded); ok {
			return levelDBLoadEntry{operation: operation, entry: entry, reference: size > policy.MaxValueBytes}, true, nil
		}
	}
generalSize:"""
    if xor:
        fast = """
	if policy.HotValuesOnly && policy.MaxValueBytes > 0 && entry.Type == "xor_filter" && entry.XorFilter.Built {
		size := int64(entry.XorFilter.BlockLength) * 3
		return levelDBLoadEntry{operation: operation, entry: entry, reference: size > policy.MaxValueBytes}, true, nil
	}"""
    return text.replace(body, before + anchor + check + fast + "\n\treturn levelDBLoadEntry{" + tail, 1)


def xor_restore_trial(source):
    """Defer the decoder to construction, keeping standalone validation intact."""
    text = source.read_text()
    signature = "func validateXorFilterSnapshot(snapshot xorFilterSnapshot) error {"
    decode = "if _, err := base64.StdEncoding.DecodeString(snapshot.Fingerprints); err != nil {"
    check = "if err := validateXorFilterSnapshot(snapshot); err != nil {"
    copy = "data.fingerprints = make([]uint8, len(raw))\n\t\tcopy(data.fingerprints, raw)"
    raw = "raw, err := base64.StdEncoding.DecodeString(snapshot.Fingerprints)"
    anchors = (signature, decode, check, raw, copy)
    if any(text.count(s) != 1 for s in anchors) or list(map(text.index, anchors)) != sorted(map(text.index, anchors)):
        raise ValueError("unexpected XOR restoration path")
    text = text.replace(signature, signature + """
	return checkXorSnapshot(&snapshot, true)
}

func checkXorSnapshot(snapshot *xorFilterSnapshot, validateBytes bool) error {""")
    text = text.replace(decode, "if !validateBytes { return nil }\n\t\t" + decode)
    text = text.replace(check, "if err := checkXorSnapshot(&snapshot, false); err != nil {")
    return text.replace(copy, """data.fingerprints = raw
		if cap(raw) != len(raw) || raw == nil {
			data.fingerprints = make([]uint8, len(raw))
			copy(data.fingerprints, raw)
		}""")


def snapshot_heap(binary, arm, env, cwd, costs, family):
    start = time.monotonic()
    test = {"CUCKOO": "TestCuckooSnapshotWire", "XOR": "TestXorSnapshotWriterOwnership",
            "BINARY": "TestSnapshotValueBinaryBytesOwnership", "FIXED": "TestFixedBinaryDecodeOwnership"}[family]
    isolated = dict(env, GOMAXPROCS="1", GOGC="off")
    isolated[f"HATRIE_{family}_HEAP"] = "isolated"
    result = subprocess.run([binary, "-test.v", f"-test.run=^{test}$"], cwd=cwd, env=isolated,
                            text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    rows = re.findall(rf"{family.lower()}-heap (\w+) batches=6 calls=10 allocs=(\d+) bytes=(\d+)", result.stdout)
    batches = {name: (int(n), int(size)) for name, n, size in rows}
    if (result.returncode or f"{family} timer restored" not in result.stdout
            or len(rows) != len(costs) or batches.keys() != costs.keys()
            or any(batches[name][0] != 10 * n for name, n in costs.items())):
        raise SystemExit(f"invalid {family} heap controls\n" + result.stdout)
    print(arm, "allocations and bytes per ten snapshots", batches, f"{time.monotonic()-start:.2f}s", flush=True)
    return batches


def snapshot_writer_frames(binary, arm, env, family):
    from bloom_restore_frames import BASE64_ENCODE, CALL_PACKAGE, SNAPSHOT_CALLER, frame_size

    encoder = BASE64_ENCODE + "ToString" if arm == "primary" else CALL_PACKAGE + "encodeCountMinOwned"
    if family == "binary-value":
        path = (CALL_PACKAGE + "unmarshalSnapshotValueBinary", CALL_PACKAGE + "readSnapshotValueBinary",
                encoder, BASE64_ENCODE)
    else:
        path = (SNAPSHOT_CALLER, CALL_PACKAGE + family + "FilterData.Snapshot", encoder, BASE64_ENCODE)
    selector = "^(" + "|".join(map(re.escape, path[:-1])) + ")$"
    assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], env=env, text=True)
    sizes = tuple(frame_size(assembly, name, callee, package="")
                  for name, callee in zip(path[:-1], path[1:], strict=True))
    print(arm, "snapshot frames", sizes, "through caller of Encode", sum(sizes) + 16, flush=True)
    return sizes


def binary_value_bytes(safety=False, cpu=False, fixed=False):
    from fts259_controls import gate, storage_inputs

    if cpu:
        runner = storage_runner("--fixed-binary" if fixed else "--binary-owned")
    source = Path("hat/hatCache/snapshot_value_binary.go").resolve()
    extra = source.with_name("snapshot_owned_trial.go")
    helper = source.parent / "testdata" / "rpd215_owned.go"
    text = source.read_text()
    call = "return base64.StdEncoding.EncodeToString(value), nil"
    if text.count(call) != 1 or extra.exists():
        raise ValueError("unexpected binary value decoder or helper collision")
    if fixed:
        for argument, count in (("bits", 1), ("counters", 1), ("registers", 1), ("fingerprints", 2)):
            encoder = f"base64.StdEncoding.EncodeToString({argument})"
            if text.count(encoder) != count:
                raise ValueError("unexpected fixed payload encoder: " + argument)
            text = text.replace(encoder, f"encodeCountMinOwned({argument})")
    else:
        text = text.replace(call, "return encodeCountMinOwned(value), nil")
    tests = ("SnapshotValueBinaryBytesInputs", "SnapshotValueBinaryBytesOwnership", "SnapshotValueBinaryBytesRetention",
             "LevelDBBinaryCollectionEncodesBytesAsBase64String",
             "SnapshotValueBinaryRejectsImpossibleCollectionCountsBeforeAllocation",
             "LevelDBBinaryMapSliceSetUseBinaryValuePayloads", "CommandJournalBinaryPreservesDynamicValues")
    if fixed:
        tests += ("FixedBinaryDecodeInputs", "FixedBinaryDecodeOwnership", "FixedBinaryDecodeRetention",
                  "LevelDBBinaryXorFilterEncodesStagedValues")
        tests += tuple(f"LevelDBBinary{kind}{suffix}" for kind in
                       ("BloomFilter", "CountMinSketch", "HyperLogLog", "CuckooFilter", "XorFilter")
                       for suffix in ("UsesBinaryValuePayload", "StillReadsLegacyJSONPayload"))
    fixed_batches = []
    targets = ("bf", "cms", "hll", "cf", "built", "large")
    controls = ("empty", "staged", "control")
    sizes = (0, 1, 2, 3, 24, 25, 127, 128, 65536)
    expected = [(v, n) for n in sizes for v in (1, 2)]
    frames, batches = [], []
    with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-", dir="/tmp") as directory:
        print("Disposable fixture", directory, flush=True)
        root = Path(directory)
        env = dict(os.environ, TMPDIR=directory, GOTMPDIR=directory, GOMAXPROCS="1")
        trial = root / source.name
        trial.write_text(text)
        overlay = root / "overlay.json"
        overlay.write_text(json.dumps({"Replace": {str(source): str(trial), str(extra): str(helper)}}))
        for arm in ("primary", "trial"):
            start = time.monotonic()
            binary = root / (arm + ".test")
            flags = [] if arm == "primary" else ["-overlay=" + str(overlay)]
            if safety:
                subprocess.run(["go", "vet", *flags, "./hat/hatCache"], env=env, check=True)
                print(arm, "vet", f"{time.monotonic()-start:.2f}s", flush=True)
                flags.append("-race")
                start = time.monotonic()
            subprocess.run(["go", "test", "-c", "-o", str(binary), *flags, "./hat/hatCache"], env=env, check=True)
            built = time.monotonic()
            result = subprocess.run([binary, "-test.v", "-test.run=^Test(" + "|".join(tests) + ")$"],
                                    cwd=source.parent, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                    env=dict(env, GOMAXPROCS="4", GORACE="halt_on_error=1") if safety else env)
            rows = re.findall(r"binary-byte-cost (\d+) (\d+) (\d+)", result.stdout)
            if (result.returncode or any("--- PASS: Test" + name + " (" not in result.stdout for name in tests)
                    or [(int(v), int(n)) for v, n, _ in rows] != expected):
                raise SystemExit("incomplete binary byte coverage\n" + result.stdout)
            manifest = re.findall(r"hot-binary-owned-input (.+)", result.stdout)
            if [row.split()[:2] for row in manifest] != [[f"v{v}_{n}", "7"] for v, n in expected]:
                raise ValueError("unexpected binary byte input order or call count")
            (root / f"{arm}.binary-owned.inputs").write_text("\n".join(manifest) + "\n")
            if fixed:
                fixed_manifest = re.findall(r"hot-fixed-binary-input (.+)", result.stdout)
                if [row.split()[:2] for row in fixed_manifest] != [[key, "7"] for key in targets + controls]:
                    raise ValueError("unexpected fixed binary input order or call count")
                (root / f"{arm}.fixed-binary.inputs").write_text("\n".join(fixed_manifest) + "\n")
                for key in targets + controls:
                    prefix = f"--- PASS: TestFixedBinaryDecodeRetention/{key}/concurrent/reader"
                    if result.stdout.count(prefix) != 4:
                        raise ValueError(f"missing concurrent readers for {key}")
                print(arm, "288 fixed entries retained, 576 malformed records and 16 malformed payloads rejected",
                      flush=True)
                samples = re.findall(r"fixed-binary-cost (\w+) (\d+)", result.stdout)
                if tuple(name for name, _ in samples) != targets + controls:
                    raise ValueError("missing fixed binary decoder cases")
                if not safety:
                    counts = {name: int(n) for name, n in samples}
                    fixed_batches.append(snapshot_heap(binary, arm, env, source.parent, counts, "FIXED"))
            for version in (1, 2):
                prefix = f"--- PASS: TestSnapshotValueBinaryBytesRetention/v{version}/concurrent/reader"
                if result.stdout.count(prefix) != 4:
                    raise ValueError(f"missing concurrent readers for v{version}")
            if safety:
                print(arm, "128 retained outputs and 384 malformed inputs passed under race",
                      f"build {built-start:.2f}s checks {time.monotonic()-built:.2f}s", flush=True)
                continue
            counts = {f"v{v}_{n}": int(count) for v, n, count in rows}
            batches.append(snapshot_heap(binary, arm, env, source.parent, counts, "BINARY"))
            frames.append(snapshot_writer_frames(binary, arm, env, "binary-value"))
            print(arm, f"build {built-start:.2f}s checks {time.monotonic()-built:.2f}s", flush=True)
        print("Binary byte inputs", storage_inputs(root, gate.BINARY_OWNED), flush=True)
        if fixed:
            print("Fixed binary inputs", storage_inputs(root, gate.FIXED_BINARY), flush=True)
        if safety:
            return
        if any(b > a for a, b in zip(*frames)):
            raise SystemExit("reject binary snapshot stack growth")
        primary, trial = batches
        if fixed:
            old, new = fixed_batches
            if (primary != trial or any(new[k][0] > old[k][0] - 10 or new[k][1] >= old[k][1] for k in targets)
                    or any(new[k] != old[k] for k in controls)):
                raise SystemExit("reject fixed binary decoder heap tradeoff")
        else:
            for v, n in expected:
                name = f"v{v}_{n}"
                a, size = primary[name]
                b, trial_size = trial[name]
                if b > a or trial_size > size or (n >= 25 and (b > a - 10 or trial_size >= size)):
                    raise SystemExit(f"reject binary snapshot heap tradeoff at {name}")
        if cpu:
            subprocess.run([*runner, directory], env=env, check=True)


def cuckoo_restore_trial(source):
    text = source.read_text()
    signature = "func validateCuckooFilterSnapshot(snapshot cuckooFilterSnapshot) error {"
    duplicate = ("\tif err := validateCuckooFilterSnapshot(snapshot); err != nil {\n"
                 "\t\treturn cuckooFilterData{}, err\n\t}\n"
                 "\traw, err := base64.StdEncoding.DecodeString(snapshot.Fingerprints)")
    if text.count(signature) != 1 or text.count(duplicate) != 1:
        raise ValueError("unexpected Cuckoo restore path")
    prefix, rest = text.split(signature)
    body, suffix = rest.split("\n}", 1)
    if not body.endswith("\n\treturn nil") or body.count("DecodeString(") != 1:
        raise ValueError("unexpected Cuckoo validator")
    helper = ("\n\treturn decodeCuckooSnapshot(&snapshot, nil)\n}\n\n"
              "func decodeCuckooSnapshot(snapshot *cuckooFilterSnapshot, dst *[]byte) error {")
    occupied = "\toccupied, err := cuckooFilterRawOccupied("
    if body.count(occupied) != 1:
        raise ValueError("unexpected occupancy check")
    # Only the constructor supplies a private destination. It discards it on error.
    checks = body.replace(occupied, "\tif dst != nil {\n\t\t*dst = raw\n\t}\n" + occupied)
    return (prefix + signature + helper + checks + "\n}"
            + suffix.replace(duplicate, "\tvar raw []byte\n\terr := decodeCuckooSnapshot(&snapshot, &raw)"))


def hot_bytes(safety=False, cpu=False, fixed=False, xor=False, restore=False, cuckoo=False, owned=False, xor_owned=False):
    """Compare one sizing change at a time after byte or structured validation."""
    from bloom_restore_frames import CALL_PACKAGE, frame_size

    if cpu:
        mode = "--hot-xor" if xor else "--hot-fixed" if fixed else "--hot-bytes"
        if xor_owned:
            mode = "--xor-owned"
        elif owned:
            mode = "--cuckoo-owned"
        elif cuckoo:
            mode = "--cuckoo-restore"
        elif restore:
            mode = "--xor-restore"
        runner = storage_runner(mode)
    source = Path("hat/hatCache/leveldb_store.go").resolve()
    text = source.read_text()
    symbol = "prepareLevelDBLoadEntry"
    body = text.split("func " + symbol + "(", 1)[1].split("\n}", 1)[0]
    old = "reference: policy.HotValuesOnly && !levelDBShouldHotLoad(operation, now, policy),"
    if (text.count(old) != 2 or body.count(old) != 2
            or not body.index("levelDBEntryExceedsMaxValueBytes") < body.index("prepareSnapshotBytesOperation") < body.index(old)):
        raise ValueError("unexpected byte load policy")
    new = old.replace("policy.HotValuesOnly &&", "policy.HotValuesOnly && operation.bytes != nil &&")
    tests = ("LevelDBPreparedBytePolicy", "StreamedHotByteLoad", "HotByteInputs",
             "LevelDBStoreHotLoadRejectsCorruptColdBytesWithoutMutation",
             "LevelDBStoreHotLoadKeepsLargeBytesColdWithoutMaterializing",
             "LoadLevelDBRollsBackExistingKeysAfterApplyFailure",
             "LocalPartitionPersistentRestoreRollsBackAllPartitionsOnError",
             "RestoreBackupBundlePointInTimeRejectsSequenceBeforeSnapshot")
    if not safety:
        tests += ("LevelDBPreparedByteCosts",)
    if fixed:
        tests += ("HotFixedSizing", "PopulatedHotFixedLoad", "PopulatedHotFixedCosts", "HotFixedInputs",
                  "FixedStructuredBinaryRecordsAcceptBase64Newlines",
                  "FixedStructuredStorageRejectsMalformedBase64")
    if xor:
        tests += ("HotXorSizing", "HotXorLoad", "HotXorInputs", "SnapshotOperationValueSizeSupportsXorFilter",
                  "LevelDBBinaryXorFilterUsesBinaryValuePayload", "LevelDBBinaryXorFilterEncodesStagedValues",
                  "LevelDBBinaryXorFilterStillReadsLegacyJSONPayload")
    restore_costs, restore_frames = [], []
    snapshot_batches = []
    if xor_owned:
        source = source.with_name("xor_filter.go")
        tests += ("XorSnapshotInputs", "XorSnapshotWriterOwnership", "XorSnapshotRetention",
                  "XorFilterSnapshotRoundTrip", "XorRestoreInputs")
    if owned:
        source = source.with_name("cuckoo_filter.go")
        tests += ("CuckooSnapshotInputs", "CuckooSnapshotWire", "CuckooSnapshotRetention", "CuckooBinaryWriterParity",
                  "CommandJournalReplaysCuckooFilterMutations",
                  "LevelDBBinaryCuckooFilterUsesBinaryValuePayload", "LevelDBBinaryCuckooFilterStillReadsLegacyJSONPayload")
    if cuckoo:
        source = source.with_name("cuckoo_filter.go")
        tests += ("CuckooRestoreInputs", "CuckooFilterRestoreOwnership", "CuckooFilterRestoreErrorPrecedence",
                  "CuckooFilterConcurrentRestore", "CuckooFilterSnapshotValidationRejectsCorruptPayload",
                  "CuckooFilterSnapshotValidationRejectsInconsistentEmptyState")
    if restore:
        source = source.with_name("xor_filter.go")
        tests += ("XorRestoreInputs", "XorFilterRestoreOwnership", "XorFilterRestoreErrorPrecedence", "XorFilterSnapshotRoundTrip",
                  "XorFilterSnapshotValidationRejectsInvalidStagedKey", "XorFilterSnapshotValidationRejectsInvalidBuiltShape")
    fixed_costs, xor_costs = [], []
    pattern = "^Test(" + "|".join(tests) + ")$"
    frames, costs = [], []
    with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-", dir="/tmp") as directory:
        print("Disposable fixture", directory, flush=True)
        root = Path(directory)
        env = dict(os.environ, TMPDIR=directory, GOTMPDIR=directory)
        trial = root / source.name
        replacements = {str(source): str(trial)}
        if owned or xor_owned:
            original = source.read_text()
            argument = "filter.fingerprints" if xor_owned else "raw"
            call = f"base64.StdEncoding.EncodeToString({argument})"
            if original.count(call) != 1:
                raise ValueError("unexpected snapshot encoder")
            trial.write_text(original.replace(call, f"encodeCountMinOwned({argument})"))
            # The helper reads the input and owns only its new Base64 output.
            helper = source.parent / "testdata" / "rpd215_owned.go"
            extra = source.with_name("snapshot_owned_trial.go")
            if extra.exists():
                raise ValueError("trial helper would shadow an existing file")
            replacements[str(extra)] = str(helper)
        elif cuckoo:
            trial.write_text(cuckoo_restore_trial(source))
            caller = source.with_name("snapshot.go")
            original = caller.read_text()
            call = "if err := validateCuckooFilterSnapshot(*entry.CuckooFilter)"
            if original.count(call) != 1:
                raise ValueError("unexpected Cuckoo validation caller")
            changed = root / caller.name
            changed.write_text(original.replace(call, "if err := decodeCuckooSnapshot(entry.CuckooFilter, nil)"))
            replacements[str(caller)] = str(changed)
        elif restore:
            trial.write_text(xor_restore_trial(source))
            # Pass the existing pointer through the metadata check. Inlining
            # the value wrapper here grew validateSnapshotEntryFields by 16 B.
            caller = source.with_name("snapshot.go")
            original = caller.read_text()
            call = "validateXorFilterSnapshot(*entry.XorFilter)"
            if original.count(call) != 1:
                raise ValueError("unexpected XOR validation caller")
            changed = root / caller.name
            changed.write_text(original.replace(call, "checkXorSnapshot(entry.XorFilter, true)"))
            replacements[str(caller)] = str(changed)
        else:
            trial.write_text(fixed_size_trial(text, body, xor) if fixed else text.replace(old, new, 1))
        overlay = root / "overlay.json"
        overlay.write_text(json.dumps({"Replace": replacements}))
        for arm in ("primary", "trial"):
            start = time.monotonic()
            binary = root / (arm + ".test")
            flags = [] if arm == "primary" else ["-overlay=" + str(overlay)]
            if safety:
                subprocess.run(["go", "vet", *flags, "./hat/hatCache"], env=env, check=True)
                print(arm, "vet", f"{time.monotonic()-start:.2f}s", flush=True)
                flags.append("-race")
                start = time.monotonic()
            subprocess.run(["go", "test", "-c", "-o", str(binary), *flags, "./hat/hatCache"], env=env, check=True)
            built = time.monotonic()
            result = subprocess.run([binary, "-test.v", "-test.run=" + pattern], cwd=source.parent,
                                    env=dict(env, GOMAXPROCS="4" if safety else "1", GORACE="halt_on_error=1"), text=True,
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            if (result.returncode or result.stdout.count("--- PASS: TestLevelDBPreparedBytePolicy/") != 9
                    or result.stdout.count("--- PASS: TestStreamedHotByteLoad/") != 24
                    or result.stdout.count("--- PASS: TestHotByteInputs/") != 48
                    or any("--- PASS: Test" + name + " (" not in result.stdout for name in tests)):
                raise SystemExit("missing hot load parity\n" + result.stdout)
            inputs = re.findall(r"hot-byte-input (.+)", result.stdout)
            if len(inputs) != 48 or len({row.split()[0] for row in inputs}) != 48:
                raise ValueError("incomplete hot byte manifest")
            (root / (arm + ".inputs")).write_text("\n".join(inputs) + "\n")
            print(arm, len(inputs), "hot byte workloads verified", flush=True)
            if fixed:
                for kind in (("fixed", "xor") if xor else ("fixed",)):
                    manifest = re.findall(rf"hot-{kind}-input (.+)", result.stdout)
                    if (result.stdout.count(f"--- PASS: TestHot{kind.title()}Inputs/") != 60
                            or len(manifest) != 60 or len({row.split()[0] for row in manifest}) != 60):
                        raise ValueError(f"incomplete {kind} hot load manifest")
                    (root / f"{arm}.{kind}.inputs").write_text("\n".join(manifest) + "\n")
                    print(arm, len(manifest), kind, "hot workloads verified", flush=True)
                samples = re.findall(r"fixed-size-cost (\w+) (\w+) (\d+)", result.stdout)
                expected = {(kind, shape) for kind in ("bloom_filter", "count_min_sketch", "hyperloglog", "cuckoo_filter")
                            for shape in ("zero", "omitted", "populated")}
                if (result.stdout.count("--- PASS: TestHotFixedSizing/") != 28
                        or result.stdout.count("--- PASS: TestPopulatedHotFixedLoad/") != 96
                        or len(samples) != len(expected)
                        or {(kind, shape) for kind, shape, _ in samples} != expected):
                    raise ValueError("missing fixed sizing coverage")
                fixed_costs.append([int(n) for _, _, n in sorted(samples)])
                print(arm, "fixed allocations", sorted(samples), flush=True)
            if xor:
                rows = re.findall(r"xor-size-cost (\w+) (\d+)", result.stdout)
                counts = {name: int(n) for name, n in rows}
                if (result.stdout.count("--- PASS: TestHotXorSizing/") != 10 or len(rows) != 4
                        or result.stdout.count("--- PASS: TestHotXorLoad/") != 88
                        or set(counts) != {"built", "empty", "aligned", "staged"}):
                    raise ValueError("missing XOR sizing coverage")
                xor_costs.append(counts)
                print(arm, "XOR allocations", counts, flush=True)
            if restore or xor_owned:
                restore_rows = re.findall(r"hot-restore-input (.+)", result.stdout)
                xor_rows = (root / f"{arm}.xor.inputs").read_text().splitlines()
                stores = [row for row in xor_rows if row.startswith(("leveldb/", "pebble/"))]
                if (result.stdout.count("--- PASS: TestXorRestoreInputs/") != 61
                        or len(restore_rows) != 61 or len({row.split()[0] for row in restore_rows}) != 61
                        or len(stores) != 40 or restore_rows[21:] != stores):
                    raise ValueError("unexpected XOR restore workloads or public store inputs")
                (root / f"{arm}.restore.inputs").write_text("\n".join(restore_rows) + "\n")
                print(arm, len(restore_rows), "XOR restore workloads verified", flush=True)
            if restore:
                rows = re.findall(r"xor-restore-cost (\w+) (\d+)", result.stdout)
                counts = {name: int(n) for name, n in rows}
                if (result.stdout.count("--- PASS: TestXorFilterRestoreOwnership/") != 6 or len(rows) != 6
                        or result.stdout.count("--- PASS: TestXorFilterRestoreErrorPrecedence/") != 10
                        or set(counts) != {"built", "large", "aligned", "short", "empty", "staged"}):
                    raise ValueError("missing XOR restore coverage")
                restore_costs.append(counts)
                print(arm, "restore allocations", counts, flush=True)
            if cuckoo:
                manifest = re.findall(r"hot-cuckoo-input (.+)", result.stdout)
                if (result.stdout.count("--- PASS: TestCuckooRestoreInputs/") != 50
                        or len(manifest) != 50 or len({row.split()[0] for row in manifest}) != 50):
                    raise ValueError("incomplete Cuckoo restore manifest")
                (root / f"{arm}.cuckoo.inputs").write_text("\n".join(manifest) + "\n")
                for case, expected_count in (("RestoreOwnership", 11), ("RestoreErrorPrecedence", 9),
                                             ("ConcurrentRestore", 4)):
                    if result.stdout.count("--- PASS: TestCuckooFilter" + case + "/") != expected_count:
                        raise ValueError("incomplete Cuckoo coverage: " + case)
                print(arm, "11 ownership, 9 error, 4 concurrent Cuckoo cases passed", flush=True)
            if xor_owned:
                manifest = re.findall(r"hot-xor-owned-input (.+)", result.stdout)
                names = ["empty", "built", "boundary", "large", "staged"]
                if [row.split()[:2] for row in manifest] != [[name, "7"] for name in names]:
                    raise ValueError("unexpected XOR snapshot input order or call count")
                (root / f"{arm}.xor-owned.inputs").write_text("\n".join(manifest) + "\n")
                if result.stdout.count("--- PASS: TestXorSnapshotWriterOwnership/") != 5:
                    raise ValueError("missing XOR writer ownership cases")
                for phase in ("build", "replace"):
                    prefix = f"--- PASS: TestXorSnapshotRetention/{phase}/"
                    if result.stdout.count(prefix + "reader") != 4 or result.stdout.count(prefix + "writer") != 1:
                        raise ValueError("missing XOR retention coverage: " + phase)
                print(arm, "5 XOR ownership cases and 128 retained snapshots passed", flush=True)
            if owned:
                manifest = re.findall(r"hot-cuckoo-owned-input (.+)", result.stdout)
                names = ["omitted", "zero", "tiny", "padded", "dense", "sparse", "large"]
                if [row.split()[0] for row in manifest] != names:
                    raise ValueError("unexpected Cuckoo snapshot input order")
                (root / f"{arm}.owned.inputs").write_text("\n".join(manifest) + "\n")
                for case, expected_count in (("SnapshotWire/", 7), ("BinaryWriterParity/", 8),
                                             ("SnapshotRetention/concurrent/reader", 4),
                                             ("SnapshotRetention/concurrent/writer", 1)):
                    if result.stdout.count("--- PASS: TestCuckoo" + case) != expected_count:
                        raise ValueError("incomplete Cuckoo snapshot coverage: " + case)
                print(arm, "7 wire, 8 binary and 4 reader/1 writer checks passed", flush=True)
            if safety:
                print(arm, "24 public cases passed under race",
                      f"build {built-start:.2f}s checks {time.monotonic()-built:.2f}s", flush=True)
                continue
            rows = re.findall(r"hot-byte-cost (\d+) (\d+) (\d+)", result.stdout)
            if [(int(n), int(limit)) for n, limit, _ in rows] != [
                    (n, limit) for n in (31, 65536, 65537, 262144) for limit in (1024, n)]:
                raise ValueError("unexpected allocation cases")
            costs.append([int(count) for _, _, count in rows])
            assembly = subprocess.check_output(
                ["go", "tool", "objdump", "-s", "^" + re.escape(CALL_PACKAGE + symbol) + "$", binary],
                env=env, text=True)
            frames.append(frame_size(assembly, symbol, package=CALL_PACKAGE))
            if owned:
                samples = re.findall(r"cuckoo-wire-cost (\w+) (\d+)", result.stdout)
                counts = {name: int(n) for name, n in samples}
                if len(samples) != 7 or set(counts) != {"omitted", "tiny", "zero", "padded", "dense", "sparse", "large"}:
                    raise ValueError("missing Cuckoo snapshot coverage")
                restore_costs.append(counts)
                print(arm, "snapshot allocations", counts, flush=True)
                restore_frames.append(snapshot_writer_frames(binary, arm, env, "cuckoo"))
                snapshot_batches.append(snapshot_heap(binary, arm, env, source.parent, counts, "CUCKOO"))
            if xor_owned:
                samples = re.findall(r"xor-wire-cost (\w+) (\d+)", result.stdout)
                counts = {name: int(n) for name, n in samples}
                if len(samples) != 5 or set(counts) != {"empty", "built", "boundary", "large", "staged"}:
                    raise ValueError("missing XOR snapshot coverage")
                restore_costs.append(counts)
                print(arm, "XOR snapshot allocations", counts, flush=True)
                restore_frames.append(snapshot_writer_frames(binary, arm, env, "xor"))
                snapshot_batches.append(snapshot_heap(binary, arm, env, source.parent, counts, "XOR"))
            if cuckoo:
                samples = re.findall(r"cuckoo-restore-cost (\w+) (\d+)", result.stdout)
                counts = {name: int(n) for name, n in samples}
                if len(samples) != 5 or set(counts) != {"omitted", "zero", "populated", "large", "short"}:
                    raise ValueError("missing Cuckoo restore coverage")
                restore_costs.append(counts)
                print(arm, "Cuckoo allocations", counts, flush=True)
            if restore or cuckoo:
                kind = "Cuckoo" if cuckoo else "Xor"
                validator = "validate" + kind + "FilterSnapshot"
                if arm == "trial":
                    validator = "decodeCuckooSnapshot" if cuckoo else "checkXorSnapshot"
                constructor = "new" + kind + "FilterDataFromSnapshot"
                calls = {constructor: validator, validator: None, "validateSnapshotEntryFields": validator,
                         "(*HatTrie).applySnapshotOperationAtLocked": constructor}
                assembly = subprocess.check_output(
                    ["go", "tool", "objdump", "-s",
                     "^" + re.escape(CALL_PACKAGE) + "(" + "|".join(map(re.escape, calls)) + ")$", binary],
                    env=env, text=True)
                restore_frames.append([frame_size(assembly, name, callee, package=CALL_PACKAGE)
                                       for name, callee in calls.items()])
                print(arm, kind, "frames", dict(zip(calls, restore_frames[-1])), flush=True)
            print(arm, "frame", frames[-1], "allocations", costs[-1],
                  f"build {built-start:.2f}s checks {time.monotonic()-built:.2f}s", flush=True)
        from fts259_controls import gate, storage_inputs
        print("Hot byte inputs", storage_inputs(root, gate.HOTBYTE_LOAD), flush=True)
        if xor_owned:
            print("XOR snapshot inputs", storage_inputs(root, gate.XOR_OWNED), flush=True)
        if owned:
            print("Cuckoo snapshot inputs", storage_inputs(root, gate.CUCKOO_OWNED), flush=True)
        if cuckoo:
            print("Cuckoo restore inputs", storage_inputs(root, gate.CUCKOORESTORE), flush=True)
        if fixed:
            print("Fixed hot inputs", storage_inputs(root, gate.HOTFIXED_LOAD), flush=True)
        if xor:
            print("XOR hot inputs", storage_inputs(root, gate.HOTXOR_LOAD), flush=True)
        if restore or xor_owned:
            print("XOR restore inputs", storage_inputs(root, gate.XORRESTORE), flush=True)
        if safety:
            return
        if xor_owned:
            primary, trial_counts = restore_costs
            old, new = restore_frames
            baseline_heap, trial_heap = snapshot_batches
            for name, (n, size) in baseline_heap.items():
                trial_n, trial_size = trial_heap[name]
                if (trial_n > n or trial_size > size
                        or (name in ("built", "boundary", "large")
                            and (trial_n > n - 10 or trial_size >= size))):
                    raise SystemExit(f"reject XOR heap tradeoff for {name}")
            if (frames[1] > frames[0] or costs[0] != costs[1] or fixed_costs[0] != fixed_costs[1]
                    or xor_costs[0] != xor_costs[1] or any(b > a for a, b in zip(old[:2], new[:2]))
                    or sum(new) > sum(old) or any(trial_counts[k] != primary[k] for k in ("empty", "staged"))
                    or any(trial_counts[k] >= primary[k] for k in ("built", "boundary", "large"))):
                raise SystemExit("reject XOR snapshot resource tradeoff")
        elif owned:
            primary, trial_counts = restore_costs
            old, new = restore_frames
            baseline_heap, trial_heap = snapshot_batches
            for name, (n, size) in baseline_heap.items():
                trial_n, trial_size = trial_heap[name]
                if (trial_n > n or trial_size > size
                        or (name in ("padded", "dense", "sparse", "large")
                            and (trial_n > n - 10 or trial_size >= size))):
                    raise SystemExit(f"reject Cuckoo heap tradeoff for {name}")
            if (frames[1] > frames[0] or costs[0] != costs[1] or fixed_costs[0] != fixed_costs[1]
                    or any(b > a for a, b in zip(old[:2], new[:2])) or sum(new) > sum(old)
                    or any(trial_counts[k] > primary[k] for k in primary)
                    or any(trial_counts[k] >= primary[k] for k in ("dense", "sparse", "large"))):
                raise SystemExit("reject Cuckoo snapshot resource tradeoff")
        elif cuckoo:
            primary, trial_counts = restore_costs
            if (frames[1] > frames[0] or costs[0] != costs[1] or fixed_costs[0] != fixed_costs[1]
                    or any(b > a for a, b in zip(*restore_frames))
                    or trial_counts["omitted"] != primary["omitted"]
                    or any(trial_counts[k] >= primary[k] for k in ("zero", "populated", "large", "short"))):
                raise SystemExit("reject Cuckoo restore resource tradeoff")
        elif restore:
            primary, trial_counts = restore_costs
            if (frames[1] > frames[0] or costs[0] != costs[1] or fixed_costs[0] != fixed_costs[1]
                    or xor_costs[0] != xor_costs[1] or any(b > a for a, b in zip(*restore_frames))
                    or any(trial_counts[k] != primary[k] for k in ("empty", "staged"))
                    or any(trial_counts[k] >= primary[k] for k in ("built", "large", "aligned", "short"))):
                raise SystemExit("reject XOR restore resource tradeoff")
        elif xor:
            primary, trial_counts = xor_costs
            if (frames[1] > frames[0] or costs[0] != costs[1] or fixed_costs[0] != fixed_costs[1]
                    or primary["staged"] != trial_counts["staged"]
                    or any(trial_counts[k] >= primary[k] for k in ("built", "empty", "aligned"))):
                raise SystemExit("reject XOR sizing resource tradeoff")
        elif fixed:
            if (frames[1] > frames[0] or costs[0] != costs[1]
                    or any(b >= a for a, b in zip(*fixed_costs))):
                raise SystemExit("reject fixed sizing resource tradeoff")
        elif frames[1] > frames[0] or any(b >= a if i in (5, 7) else b > a
                                          for i, (a, b) in enumerate(zip(*costs))):
            raise SystemExit("reject hot byte resource tradeoff")
        if cpu:
            subprocess.run([*runner, directory], env=env, check=True)


def base64_safety(arm, flags, tests, env):
    tests = tuple(name for name in tests if name != "SnapshotBase64Allocations") + (
        "LevelDBStoreDefaultFormatWritesBinaryAndLoadsLegacyJSON",
        "LevelDBStoreHotLoadKeepsLargeBytesColdWithoutMaterializing",
        "LevelDBStoreHotLoadRejectsCorruptColdBytesWithoutMutation",
        "LevelDBStoreSaveStreamsOnDiskBytesWithMetadata",
        "LevelDBBinaryRawBytesMaterializeAtJSONBoundary",
        "LoadLevelDBRollsBackExistingKeysAfterApplyFailure",
        "SnapshotRoundTripRestoresLargeBytesToDisk",
        "SaveSnapshotStreamsOnDiskBytesWithMetadata",
        "PrepareSnapshotBytesOperationStreamsLargePayload",
        "CreateBackupBundleIncludesManifestSnapshotAndJournalCheckpoint",
    )
    pattern = "^Test(" + "|".join(tests) + ")$"
    for stage in ("race", "vet"):
        args = ["test", "-race", "-count=1", "-v", "-run=" + pattern] if stage == "race" else ["vet"]
        start = time.monotonic()
        result = subprocess.run(["go", *args, *flags, "./hat/hatCache"], text=True,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                env=dict(env, GOMAXPROCS="4", GORACE="halt_on_error=1"))
        print(arm, stage, result.returncode, f"{time.monotonic()-start:.2f}s", flush=True)
        if result.returncode:
            raise SystemExit(result.stdout)
        if stage == "race":
            required = (*tests, "RestoreBackupBundlePointInTimeRejectsSequenceBeforeSnapshot/invalid_snapshot_bytes_take_precedence")
            if any("--- PASS: Test" + name + " (" not in result.stdout for name in required):
                raise SystemExit("missing race coverage\n" + result.stdout)
            print(arm, len(tests), "top-level tests and backup precedence passed", flush=True)


def base64_validation(safety=False, cpu=False):
    from bloom_restore_frames import CALL_PACKAGE, frame_size

    if cpu:
        runner = storage_runner("--base64")

    source = Path("hat/hatCache/leveldb_store.go").resolve()
    text = source.read_text()
    old = "var buf [32 * 1024]byte"
    if text.count(old) != 1 or old not in text.split("func validateBase64String(", 1)[1].split("\n}", 1)[0]:
        raise ValueError("unexpected Base64 validation buffer")
    tests = ("SnapshotBase64Validation", "SnapshotBase64Metadata", "SnapshotBase64Allocations",
             "SnapshotBase64ChunkBoundary", "SnapshotBase64Inputs",
             "RestoreBackupBundlePointInTimeRejectsSequenceBeforeSnapshot",
             "ValidatedBase64DecodedSize", "SnapshotOperationValueSizeRejectsInvalidBytesBase64",
             "LoadSnapshotRejectsInvalidBytesWithoutMutation", "LoadSnapshotRejectsDuplicateActiveKeysWithoutMutation",
             "PullCommandJournalSnapshotKeepsPreviousFileWhenDownloadIsInvalid")
    pattern = "^Test(" + "|".join(tests) + ")$"
    frames = []
    with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-", dir="/tmp") as directory:
        print("Disposable fixture", directory, flush=True)
        root = Path(directory)
        env = dict(os.environ, TMPDIR=directory, GOTMPDIR=directory)
        for arm in ("primary", "trial"):
            start = time.monotonic()
            binary = root / (arm + ".test")
            flags = []
            if arm == "trial":
                trial = root / source.name
                trial.write_text(text.replace(old, "var buf [768]byte"))
                overlay = root / "overlay.json"
                overlay.write_text(json.dumps({"Replace": {str(source): str(trial)}}))
                flags.append("-overlay=" + str(overlay))
            if safety:
                base64_safety(arm, flags, tests, env)
                continue
            subprocess.run(["go", "test", "-c", "-o", str(binary), *flags, "./hat/hatCache"], env=env, check=True)
            built = time.monotonic()
            result = subprocess.run([binary, "-test.v", "-test.run=" + pattern],
                                    env=dict(env, GOMAXPROCS="1"), cwd=source.parent,
                                    text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            if result.returncode or any("--- PASS: Test" + name + " (" not in result.stdout for name in tests):
                raise SystemExit(result.stdout)
            rows = re.findall(r"base64-input (.+)", result.stdout)
            if len(rows) != 18 or result.stdout.count("--- PASS: TestSnapshotBase64Inputs/") != 9:
                raise ValueError("incomplete Base64 workload coverage")
            (root / (arm + ".inputs")).write_text("\n".join(rows) + "\n")
            print(arm, len(rows), "Base64 workloads verified", flush=True)
            costs = re.findall(r"bytes=(\d+) allocs=(\d+)", result.stdout)
            if [int(n) for n, _ in costs] != [0, 4, 1024, 1028, 65536]:
                raise ValueError("missing allocation sample")
            if arm == "primary":
                baseline = costs
            elif costs != baseline:
                raise ValueError(f"allocation mismatch {baseline} vs {costs}")
            symbol = "validateBase64String"
            assembly = subprocess.check_output(
                ["go", "tool", "objdump", "-s", "^" + re.escape(CALL_PACKAGE + symbol) + "$", binary],
                env=env, text=True)
            frames.append(frame_size(assembly, symbol, package=CALL_PACKAGE))
            print(arm, "frame", frames[-1], "allocations", costs,
                  f"build {built-start:.2f}s checks {time.monotonic()-built:.2f}s", flush=True)
        if not safety:
            from fts259_controls import gate, storage_inputs
            print("Base64 inputs", storage_inputs(root, gate.BASE64_BUFFER), flush=True)
            if frames[1] >= frames[0]:
                raise ValueError("no frame reduction")
        if cpu:
            subprocess.run([*runner, directory], env=env, check=True)


def main():
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--binary-value-bytes", action="store_true")
    mode.add_argument("--fixed-binary-decode", action="store_true")
    mode.add_argument("--fixed-binary-decode-safety", action="store_true")
    mode.add_argument("--fixed-binary-decode-cpu", action="store_true")
    mode.add_argument("--binary-value-bytes-safety", action="store_true")
    mode.add_argument("--binary-value-bytes-cpu", action="store_true")
    mode.add_argument("--hot-bytes", action="store_true")
    mode.add_argument("--hot-fixed", action="store_true")
    mode.add_argument("--hot-xor", action="store_true")
    mode.add_argument("--xor-restore", action="store_true")
    mode.add_argument("--cuckoo-restore", action="store_true")
    mode.add_argument("--cuckoo-owned", action="store_true")
    mode.add_argument("--xor-owned", action="store_true")
    mode.add_argument("--xor-owned-safety", action="store_true")
    mode.add_argument("--xor-owned-cpu", action="store_true")
    mode.add_argument("--cuckoo-owned-safety", action="store_true")
    mode.add_argument("--cuckoo-owned-cpu", action="store_true")
    mode.add_argument("--cuckoo-restore-safety", action="store_true")
    mode.add_argument("--cuckoo-restore-cpu", action="store_true")
    mode.add_argument("--xor-restore-safety", action="store_true")
    mode.add_argument("--xor-restore-cpu", action="store_true")
    mode.add_argument("--hot-xor-safety", action="store_true")
    mode.add_argument("--hot-xor-cpu", action="store_true")
    mode.add_argument("--hot-fixed-safety", action="store_true")
    mode.add_argument("--hot-fixed-cpu", action="store_true")
    mode.add_argument("--hot-bytes-safety", action="store_true")
    mode.add_argument("--hot-bytes-cpu", action="store_true")
    mode.add_argument("--base64-validation", action="store_true")
    mode.add_argument("--base64-safety", action="store_true")
    mode.add_argument("--base64-cpu", action="store_true")
    mode.add_argument("--store", action="store_true")
    mode.add_argument("--profile", action="store_true")
    mode.add_argument("--string-decode", action="store_true")
    mode.add_argument("--decode-resources", action="store_true")
    mode.add_argument("--decode-lengths", action="store_true")
    mode.add_argument("--scalar", action="store_true")
    mode.add_argument("--scalar-primary", action="store_true")
    mode.add_argument("--shared-baseline", action="store_true")
    mode.add_argument("--shared", action="store_true")
    mode.add_argument("--caller-fallback", action="store_true")
    mode.add_argument("--separate-readers", action="store_true")
    mode.add_argument("--race-readers", action="store_true")
    parser.add_argument("--named-result", action="store_true")
    parser.add_argument("--mixed", action="store_true")
    args = parser.parse_args()
    if args.mixed and not (args.string_decode and args.named_result):
        parser.error("--mixed requires --string-decode --named-result")
    if args.named_result and not (args.string_decode or args.decode_resources):
        parser.error("--named-result requires a decoder check")
    if args.fixed_binary_decode or args.fixed_binary_decode_safety or args.fixed_binary_decode_cpu:
        binary_value_bytes(fixed=True, safety=args.fixed_binary_decode_safety, cpu=args.fixed_binary_decode_cpu)
        return
    if args.binary_value_bytes or args.binary_value_bytes_safety or args.binary_value_bytes_cpu:
        binary_value_bytes(safety=args.binary_value_bytes_safety, cpu=args.binary_value_bytes_cpu)
        return
    if args.xor_owned or args.xor_owned_safety or args.xor_owned_cpu:
        hot_bytes(fixed=True, xor=True, xor_owned=True, safety=args.xor_owned_safety, cpu=args.xor_owned_cpu)
        return
    if args.cuckoo_owned or args.cuckoo_owned_safety or args.cuckoo_owned_cpu:
        hot_bytes(fixed=True, owned=True, safety=args.cuckoo_owned_safety, cpu=args.cuckoo_owned_cpu)
        return
    if args.cuckoo_restore or args.cuckoo_restore_safety or args.cuckoo_restore_cpu:
        hot_bytes(fixed=True, cuckoo=True, safety=args.cuckoo_restore_safety, cpu=args.cuckoo_restore_cpu)
        return
    if args.xor_restore or args.xor_restore_safety or args.xor_restore_cpu:
        hot_bytes(fixed=True, xor=True, restore=True, safety=args.xor_restore_safety, cpu=args.xor_restore_cpu)
        return
    if args.hot_xor or args.hot_xor_safety or args.hot_xor_cpu:
        hot_bytes(fixed=True, safety=args.hot_xor_safety, xor=True, cpu=args.hot_xor_cpu)
        return
    if args.hot_fixed or args.hot_fixed_safety or args.hot_fixed_cpu:
        hot_bytes(fixed=True, safety=args.hot_fixed_safety, cpu=args.hot_fixed_cpu)
        return
    if args.hot_bytes or args.hot_bytes_safety or args.hot_bytes_cpu:
        hot_bytes(safety=args.hot_bytes_safety, cpu=args.hot_bytes_cpu)
        return
    if args.base64_validation or args.base64_safety or args.base64_cpu:
        base64_validation(safety=args.base64_safety, cpu=args.base64_cpu)
        return
    if args.race_readers:
        shared_trial(split=True, separate=True, race=True)
        return
    if args.shared or args.caller_fallback or args.separate_readers:
        shared_trial(split=args.caller_fallback or args.separate_readers, separate=args.separate_readers)
        return
    if args.shared_baseline:
        with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-", dir="/tmp") as directory:
            print("Disposable fixture", directory, flush=True)
            check_shared(subprocess.run(
                ["go", "test", "-v", "-count=1", "-run=" + SHARED_TESTS, "./hat/hatCache"],
                env=dict(os.environ, TMPDIR=directory, GOTMPDIR=directory),
                text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT))
        return
    if args.scalar or args.scalar_primary:
        scalar_trial(primary=args.scalar_primary)
        return
    if args.profile:
        profile_store()
        return
    if args.string_decode or args.decode_resources or args.decode_lengths:
        source, contents = string_decode_trial(args.named_result or args.decode_lengths)
        with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-", dir="/tmp") as directory:
            root = Path(directory)
            trial = root / source.name
            overlay = root / "overlay.json"
            print("Disposable fixture", root, trial, overlay, flush=True)
            trial.write_text(contents)
            overlay.write_text(json.dumps({"Replace": {str(source): str(trial)}}))
            if args.decode_lengths:
                for build in (None, overlay):
                    result = run(root, build, "-run=^TestDenseDecode(Lengths|CounterBounds)$", "-count=1",
                                 "-v", source_name=source.name)
                    if (result.count("--- PASS: TestDenseDecodeLengths/") != 8 or
                            "--- PASS: TestDenseDecodeCounterBounds (" not in result):
                        raise SystemExit(result)
            elif args.decode_resources:
                decoder_resources(root, overlay)
            else:
                compare_store(root, overlay, string_decode=True, mixed=args.mixed)
        return
    source = Path("hat/hatCache/snapshot.go").resolve()
    original = source.read_text()
    start = original.index("func (ht *HatTrie) staleKeysNotInSortedPageLocked(")
    end = original.index("\n}", start)
    body = original[start:end]
    reserve = "make([]Entry, 0, limit)"
    append = "page.entries = append(page.entries, entry)"
    if body.count(reserve) != 1 or body.count(append) != 1:
        raise SystemExit("review changed page allocation before running")
    body = body.replace(reserve, "[]Entry{}").replace(
        append, "if cap(page.entries) == 0 {\n\t\t\tpage.entries = " + reserve +
        "\n\t\t}\n\t\t" + append)
    with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-", dir="/tmp") as directory:
        root = Path(directory)
        trial = root / "snapshot.go"
        overlay = root / "overlay.json"
        print("Disposable fixture", root, trial, overlay, flush=True)
        trial.write_text(original[:start] + body + original[end:])
        overlay.write_text(json.dumps({"Replace": {str(source): str(trial)}}))
        if args.store:
            compare_store(root, overlay)
        else:
            compare(root, overlay)


if __name__ == "__main__":
    main()
