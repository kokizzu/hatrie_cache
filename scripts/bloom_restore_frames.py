"""Measure amd64 frames in isolated data structure parity binaries."""

import argparse
import os
import re
import subprocess
from dataclasses import replace

from fts073_controls import (FTS205, FTS205BOTH, FTS205ONCE, FTS206, RPD197, bloom_restore_overlay, paired_binaries,
                             FTS147SPARSE, SPARSE_GROWTH, ranked_sparse_seed_overlay,
                             TR023G, functional_lookup_overlay,
                             SUB001, subscription_overlay,
                             CALL_VARIANTS, CALL_DIRECT, call_overlay, call_direct_overlay,
                             JRN001, JRN002, JRN003, journal_scan_overlay, journal_payload_overlay, journal_size_overlay,
                             JRN004, journal_physical_overlay, journal_plain_overlay,
                             FTS081, FTS081BYTE, parser_parity, cost_samples,
                             FTS082, FTS082FOUR, trigram_overlay, trigram_four_overlay, compare_costs, no_heap_growth,
                             RPD102, compact_prefix_overlay,
                             RPD101, tail_reservation_overlay,
                             RPD101_SNAPSHOT, tail_snapshot_overlay,
                             FTS109, dense_union_overlay, FTS109DISJOINT, disjoint_union_overlay,
                             FTS109UNARY, unary_union_overlay,
                             FTS109MIXED, mixed_union_overlay,
                             FTS110MULTI, FTS110_CASES, FTS110_MULTI_CASES, multi_count_overlay,
                             FTS111, FTS111_CASES, FTS111_MISSES, bitmap_membership_overlay,
                             RPD159WIDTH, row_width_overlay,
                             RPD159, buffered_row_overlay,
                             FTS207, covering_posting_overlay, FTS207FUSED, fused_cover_overlay,
                             FTS150BYTE, ranked_byte_overlay,
                             FTS205GROW, ranked_grow_overlay,
                             FTS205MAP, ranked_narrow_heap_overlay,
                             FTS150DELAY, ranked_delay_overlay, ranked_cap_overlay,
                             check_delay_fixture, ranked_insertion_source, write_position_overlay, type_ranked_insertion,
                             FTS150MAP, ranked_map_overlay,
                             FTS150LINKS, ranked_links_overlay,
                             FTS150, ranked_positions_overlay,
                             FTS147GROUP, FTS147GROUPPLAN, GROUP_CASES, ranked_group_overlay,
                             FTS147CURSOR, FTS147PLAN, CURSOR_CASES, ranked_cursor_overlay,
                             FTS147RANK, ranked_words_overlay,
                             FTS148RANGES, RANGE_SHAPES, ranked_ranges_overlay,
                             FTS112COVER, ranked_borrow_overlay, FTS147SEED, ranked_seed_overlay,
                             FTS147FIND, ranked_find_overlay,
                             FTS147BLOCKS, ranked_blocks_overlay,
                             FTS112SCORE, ranked_single_score_overlay,
                             FTS207RANK, ranked_coverage_overlay,
                             FTS031RANK, ranked_frequency_overlay,
                             FTS112, ranked_posting_overlay,
                             FTS113, ranked_heap_overlay,
                             FTS208, universal_required_overlay,
                             FTS002IDS, required_ids_overlay,
                             FTS208REFS, pruned_refs_overlay,
                             ranked_capacity_overlay, ranked_combined_overlay, ranked_incremental_overlay,
                             FTS206SINGLE, ranked_single_capacity_overlay,
                             FTS206GROW, ranked_empty_growth_overlay,
                             FTS206INIT, ranked_init_overlay,
                             FTS205INIT, ranked_typed_init_overlay, FTS205INITMAP, ranked_typed_init_map_overlay,
                             FTS201, ranked_drain_overlay, ranked_drain_source, initialize_ranked_capacity,
                             FTS194SUFFIX, ranked_suffix_overlay,
                             FTS205INITSUFFIX, ranked_init_suffix_overlay,
                             FTS205SUFFIX, ranked_typed_suffix_overlay,
                             ranked_once_overlay, FTS205FIRST, ranked_first_overlay, FTS205REPAIR, ranked_repair_overlay)


PACKAGE = "hatrie_cache/hat/hatDataStructure."
RANKED = "(*TokenPostingsIndex).MatchRankedInto"
ROOT = "NewBloomFilterFromSnapshot"
HELPER = {"primary": "ValidateBloomFilterSnapshot", "reuse": "decodeBloomSnapshot"}


def symbol_body(assembly, name, package):
    sections = re.split(r"^TEXT ", assembly, flags=re.M)[1:]
    matches = [s for s in sections if s.startswith(package + name + "(SB) ")]
    if len(matches) != 1:
        raise ValueError(f"expected one {name} symbol")
    return matches[0]


def frame_size(assembly, name, callee=None, *, package=PACKAGE):
    section = symbol_body(assembly, name, package)
    if callee and "CALL " + package + callee + "(SB)" not in section:
        raise ValueError(f"missing direct call to {callee}")
    # Only accept the ordinary amd64 frame setup. Include the saved BP.
    match = re.search(r"PUSHQ BP\s+[^\n]*MOVQ SP, BP\s+[^\n]*(?:SUBQ \$|ADDQ \$-)(0x[0-9a-f]+), SP", section)
    if not match:
        raise ValueError(f"unrecognized amd64 prologue for {name}")
    return 8 + int(match[1], 16)


TRIGRAM_PACKAGE = "hatrie_cache/hat/hatSql."
TRIGRAM_ROOT = "sqlColumnarStringNGramMaterialize"


PARSER_PATHS = {"primary": ("fts081Original", "sqlEditDistance"),
                "bounded": ("fts081Nearest", "fts081Distance")}


CALL_PACKAGE = "hatrie_cache/hat/hatCache."
CALL_PATH = ("compileSQLNamedCall", "fts087Suggest", "nearestSQLName", "sqlEditDistance")


def journal_path(shared):
    scan = "scanCommandJournalEntriesBuffered" if shared else "scanCommandJournalEntriesWithEncryption"
    return ("scanCommandJournalSetWithEncryption", scan, "readCommandJournalEntryBuffered",
            "readCommandJournalBinaryEntry", "readCommandJournalRecordSize")


def journal_frames(assembly, shared):
    path = journal_path(shared)
    return tuple(frame_size(assembly, caller, callee, package=CALL_PACKAGE)
                 for caller, callee in zip(path, (*path[1:], None), strict=True))


def compare_journal_frames(physical=False, plain=False):
    def inspect(arm, binary, env):
        shared = arm == JRN002.candidate
        selector = "^(" + "|".join(re.escape(CALL_PACKAGE + name) for name in journal_path(shared)) + ")$"
        assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], env=env, text=True)
        sizes = journal_frames(assembly, shared)
        print(f"{arm} frames={sizes} combined={sum(sizes)}", flush=True)
        if plain:
            pkg = "hatrie_cache/hat/hatJournal."
            name = "(*journalReader).PhysicalBytes"
            selector = "^" + re.escape(pkg + name) + "$"
            code = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], env=env, text=True)
            print(arm, "reader frame", frame_size(code, name, package=pkg), flush=True)
            print(code, flush=True)
        if physical:
            body = symbol_body(assembly, journal_path(False)[1], CALL_PACKAGE)
            print(arm, "type assertion call sites", body.count("CALL runtime.typeAssert(SB)"), flush=True)

    if plain:
        return paired_binaries(replace(JRN004, candidate="plain"), journal_plain_overlay,
                               parity_only=True, inspect_binary=inspect)
    if physical:
        return paired_binaries(JRN004, journal_physical_overlay, parity_only=True, inspect_binary=inspect)

    for spec, overlay in ((JRN001, journal_scan_overlay), (JRN002, journal_payload_overlay),
                          (JRN003, journal_size_overlay)):
        paired_binaries(spec, overlay, parity_only=True, inspect_binary=inspect)


def call_frames(assembly, *, dedicated=False):
    root, wrapper, nearest, distance = CALL_PATH
    if dedicated:
        return (frame_size(assembly, root, wrapper, package=CALL_PACKAGE), 0,
                frame_size(assembly, wrapper, distance, package=CALL_PACKAGE),
                frame_size(assembly, distance, package=CALL_PACKAGE))
    wrapped = "CALL " + CALL_PACKAGE + wrapper + "(SB)" in symbol_body(assembly, root, CALL_PACKAGE)
    return (frame_size(assembly, root, wrapper if wrapped else nearest, package=CALL_PACKAGE),
            frame_size(assembly, wrapper, nearest, package=CALL_PACKAGE) if wrapped else 0,
            frame_size(assembly, nearest, distance, package=CALL_PACKAGE),
            frame_size(assembly, distance, package=CALL_PACKAGE))


COMMAND_DISTANCE_PATH = ("compileSQLNamedCall", "(*sqlParser).expected", "nearestSQLName", "sqlEditDistance")


def command_distance_frames(assembly):
    _, _, nearest, distance = COMMAND_DISTANCE_PATH
    return tuple(frame_size(assembly, name, callee, package=CALL_PACKAGE)
                 for name, callee in zip(COMMAND_DISTANCE_PATH, (nearest, nearest, distance, None), strict=True))


SPARSE_SNAPSHOT_PATH = ("SparseBitset.Snapshot", "sparseBitsetContainer.snapshot")


def sparse_snapshot_frames(assembly, path=SPARSE_SNAPSHOT_PATH):
    root, leaf = path
    return frame_size(assembly, root, leaf), frame_size(assembly, leaf)


SPARSE_SPLIT_PATH = (SPARSE_SNAPSHOT_PATH[0], "(*sparseBitsetContainer).snapshotArray",
                     "(*sparseBitsetContainer).snapshotBitmap")


ROARING_SNAPSHOT_PATH = ("RoaringBitmap.Snapshot", "roaringBitmapContainer.snapshot")
ROARING_SPLIT_PATH = (ROARING_SNAPSHOT_PATH[0], "(*roaringBitmapContainer).snapshotArray",
                      "(*roaringBitmapContainer).snapshotBitmap")


def sparse_split_frames(assembly, path=SPARSE_SPLIT_PATH):
    root, array, bitmap = path
    frame_size(assembly, root, bitmap)
    return frame_size(assembly, root, array), frame_size(assembly, array), frame_size(assembly, bitmap)


def check_sparse_split(primary, split, limit=8456):
    if primary != (240, limit):
        raise ValueError(f"primary snapshot frames changed: {primary}")
    root, array, bitmap = split
    if root > 240 or max(array, bitmap) > limit or root + array >= sum(primary) or root + bitmap > sum(primary):
        raise ValueError(f"snapshot split missed frame limits: {split}")


def compare_sparse_split(binaries, *, roaring=False):
    sizes = []
    paths = (ROARING_SNAPSHOT_PATH, ROARING_SPLIT_PATH) if roaring else (SPARSE_SNAPSHOT_PATH, SPARSE_SPLIT_PATH)
    for binary, path, measure in zip(binaries, paths, (sparse_snapshot_frames, sparse_split_frames), strict=True):
        selector = "^(" + "|".join(re.escape(PACKAGE + name) for name in path) + ")$"
        asm = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], text=True)
        sizes.append(measure(asm, path))
        print(binary, "frames", *sizes[-1], flush=True)
    check_sparse_split(*sizes, limit=8448 if roaring else 8456)


def compare_path_frames(binaries, package, path, measure_path):
    selector = "^(" + "|".join(re.escape(package + name) for name in path) + ")$"
    results = []
    for binary in binaries:
        assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], text=True)
        sizes = measure_path(assembly)
        print(binary, "frames", *sizes, flush=True)
        results.append(sizes)
    for name, old, new in zip(path, *results, strict=True):
        if new > old:
            raise ValueError(f"frame growth in {name}: {old} to {new}")


def compare_call_costs(dedicated=False):
    totals = {}

    def inspect(arm, binary, env):
        selector = "^(" + "|".join(re.escape(CALL_PACKAGE + name) for name in CALL_PATH) + ")$"
        assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], env=env, text=True)
        sizes = call_frames(assembly, dedicated=dedicated and arm != spec.baseline)
        totals[arm] = sum(sizes)
        print(f"{arm} frames={sizes} combined={totals[arm]}", flush=True)

    spec = (CALL_DIRECT if dedicated else CALL_VARIANTS)["prepared"]
    overlay = call_direct_overlay if dedicated else call_overlay
    compare_costs(spec, overlay, "FTS087_COST", "call", "TestFTS087Costs",
                  no_heap_growth, inspect_binary=inspect)
    failed = [arm for arm in CALL_VARIANTS if totals[arm] > totals[spec.baseline]]
    if failed:
        raise RuntimeError(f"CALL suggestion frames grew: {failed}")


def parser_frames(assembly, arm):
    caller, helper = PARSER_PATHS[arm]
    return (frame_size(assembly, caller, helper, package=TRIGRAM_PACKAGE),
            frame_size(assembly, helper, package=TRIGRAM_PACKAGE))


def inspect_parser(binary, env):
    symbols = [TRIGRAM_PACKAGE + name for path in PARSER_PATHS.values() for name in path]
    selector = "^(" + "|".join(map(re.escape, symbols)) + ")$"
    assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], env=env, text=True)
    sizes, samples = {}, {}
    for arm in PARSER_PATHS:
        caller, helper = parser_frames(assembly, arm)
        sizes[arm] = caller + helper
        print(f"{arm} caller={caller} distance={helper} combined={sizes[arm]}", flush=True)
        for cell in FTS081.cells:
            name = f"{cell}/{arm}"
            settings = dict(env, FTS081_COST=name, GOMAXPROCS="1", GOGC="off", GOMEMLIMIT="off")
            output = subprocess.check_output([binary, "-test.v", "-test.run=^TestFTS081Costs$"],
                                             cwd=binary.parent, env=settings, text=True)
            rows = cost_samples(output, name, "parser", "TestFTS081Costs")
            samples[arm, cell] = rows
            print(arm, cell, *(f"{size}/{count}" for size, count in rows), flush=True)
    for cell in FTS081.cells:
        left, right = samples["primary", cell], samples["bounded", cell]
        if not no_heap_growth(cell, left, right) or (cell == "explicit" and not no_heap_growth(cell, right, left)):
            raise RuntimeError(f"FTS-081 parser heap mismatch on {cell}")
    if sizes["bounded"] > sizes["primary"]:
        raise RuntimeError("FTS-081 combined parser frames grew")


def trigram_frame(assembly):
    return frame_size(assembly, TRIGRAM_ROOT, package=TRIGRAM_PACKAGE)


def compare_trigram_costs(spec=FTS082, overlay=trigram_overlay):
    sizes = {}

    def inspect(arm, binary, env):
        selector = "^" + re.escape(TRIGRAM_PACKAGE + TRIGRAM_ROOT) + "$"
        assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], env=env, text=True)
        sizes[arm] = trigram_frame(assembly)
        print(f"{arm} {TRIGRAM_ROOT}={sizes[arm]}", flush=True)

    compare_costs(spec, overlay, "FTS082_COST", "trigram", "TestFTS082Costs",
                  no_heap_growth, inspect_binary=inspect)
    if sizes[spec.candidate] > sizes[spec.baseline]:
        raise RuntimeError("FTS-082 materializer frame grew, review before timing")


def query_bytes(output, cell, kind):
    lines = [line for line in output.splitlines() if f"{kind}-memory " in line]
    allow_zero = kind in ("bitmap", "membership") or (kind == "miss" and cell in ("appendempty", "visitempty"))
    if kind == "functional":
        allow_zero = cell.removeprefix("wide-") not in ("fresh", "short")
    amount = r"0|[1-9]\d*" if allow_zero else r"[1-9]\d*"
    pattern = rf".*{re.escape(kind)}-memory {re.escape(cell)} calls=8 allocated=({amount}) live=0"
    match = re.fullmatch(pattern, lines[0]) if output.count(f"{kind}-memory ") == 1 else None
    if not match:
        raise ValueError(f"missing, duplicate, invalid or retained {kind} bytes for {cell}: {lines}")
    return int(match[1])


def union_totals(output):
    rows = [line for line in output.splitlines() if "audit otherKey " in line]
    pattern = r".*audit otherKey calls=5 mallocs=([1-9]\d*) bytes=([1-9]\d*) gc=(\d+)"
    match = re.fullmatch(pattern, rows[0]) if len(rows) == 1 else None
    if not match:
        raise ValueError("missing, duplicate or malformed union allocation batch")
    return tuple(map(int, match.groups()))


def audit_union_batches(arm, binary, env):
    for mode, pattern in (("suite", FTS109MIXED.test_pattern), ("alone", "^TestFTS109Mixed$/^otherKey$"),
                          ("inherited", FTS109MIXED.test_pattern)):
        for gc in ("100", "off"):
            settings = dict(env, GOGC=gc, FTS109_AUDIT="raw")
            if mode != "inherited":
                settings["GOMAXPROCS"] = "1"
            for i in range(3):
                output = subprocess.check_output(
                    [binary, "-test.v", "-test.cpu=1", "-test.run=" + pattern],
                    cwd=binary.parent, env=settings, text=True, stderr=subprocess.STDOUT)
                mallocs, size, cycles = union_totals(output)
                print(arm, mode, gc, i, "mallocs", mallocs, "bytes", size, "gc", cycles, flush=True)


def dense_allocs(output, cell, kind="dense"):
    label = kind + "-allocs "
    lines = [line for line in output.splitlines() if label in line]
    pattern = rf".*{re.escape(label)}{re.escape(cell)} calls=32 allocs=([1-9]\d*)"
    match = re.fullmatch(pattern, lines[0]) if output.count(label) == 1 else None
    if not match:
        raise ValueError(f"invalid allocation sample for {cell}: {lines}")
    return int(match[1])


def ranked_split_sample(output, split):
    lines = [line for line in output.splitlines() if "split=" in line]
    pattern = (rf".*split={split} calls=8 gc={int(split != 0)} bytes=(\d+) mallocs=(\d+) "
               r"class16=(\d+) profiled=(\d+) objects16=(\d+) live=0")
    match = re.fullmatch(pattern, lines[0]) if len(lines) == 1 else None
    if not match:
        raise ValueError(f"incomplete ranked split {split}: {lines}")
    size, count, small, profiled, objects = map(int, match.groups())
    if not (0 < objects <= small <= count and objects * 16 <= profiled <= size):
        raise ValueError(f"inconsistent ranked split {split}")
    return size, count, small, profiled, objects


def check_ranked_splits(samples):
    primary = samples.get("primary", [])
    if len(primary) != 8 or samples.get(FTS147RANK.candidate) != primary:
        raise RuntimeError("missing or unequal matched GC splits")


def check_cursor_splits(samples):
    primary = samples.get("primary", [])
    trial = samples.get(FTS147CURSOR.candidate, [])
    if len(primary) != 8 or len(trial) != 8:
        raise RuntimeError("incomplete ranked cursor splits")
    for i, (a, b) in enumerate(zip(primary, trial)):
        if b[3] >= a[3] or any(y > x for x, y in zip(a, b)):
            raise RuntimeError(f"ranked cursor resource gate failed at split {i}")


def audit_ranked_splits(arm, binary, env):
    samples = []
    for split in range(8):
        settings = dict(env, GOGC="off", GOMAXPROCS="1", GODEBUG="memprofilerate=1", RANKED_GC_SPLIT=str(split))
        result = subprocess.run([binary, "-test.v", "-test.cpu=1", "-test.run=^TestRankedAllocationSplit$"],
                                cwd=binary.parent, env=settings, text=True, stdout=subprocess.PIPE)
        if result.returncode:
            raise RuntimeError(result.stdout[-1500:])
        sample = ranked_split_sample(result.stdout, split)
        samples.append(sample)
        print(arm, split, sample, flush=True)
        for line in result.stdout.splitlines():
            if "sites16=" in line:
                print(arm, split, line.strip(), flush=True)
    return samples


def ranked_union_bytes(output, total):
    """Partition a ranked profile by the innermost roaring.go frame."""
    sites = {}
    for line in output.splitlines():
        if "union-site " not in line:
            continue
        match = re.fullmatch(r".*union-site (\S*) objects=\d+ bytes=(\d+)", line)
        if not match or match[1] in sites:
            raise ValueError("invalid or duplicate ranked allocation site")
        sites[match[1]] = int(match[2])
    if not sites or sum(sites.values()) != total:
        raise ValueError("incomplete ranked allocation profile")
    other = sites.pop("", 0)
    growth = sum(size for name, size in sites.items() if name.endswith(".(*roaringBitmapContainer).add"))
    return growth, total - growth - other, other


def compare_query_memory(spec, overlay, kind, *, inspect_binary=None):
    samples = {}
    allocations = {}
    cells = spec.cells + RANGE_SHAPES if spec == FTS148RANGES else spec.cells
    if kind == "functional":
        cells = cells + tuple("wide-" + cell for cell in cells)

    def inspect(arm, binary, env):
        if inspect_binary is not None:
            inspect_binary(arm, binary, env)
        if spec == FTS109MIXED:
            audit_union_batches(arm, binary, env)
        settings = dict(env, GODEBUG="memprofilerate=1", GOMAXPROCS="1")
        settings[kind.upper() + "_PROFILE"] = "query"
        for cell in cells:
            try:
                output = subprocess.check_output(
                    [binary, "-test.v", "-test.cpu=1", f"-test.run=^Test{kind.title()}QueryMemory$/^{cell}$"],
                    cwd=binary.parent, env=settings, text=True, stderr=subprocess.STDOUT)
            except subprocess.CalledProcessError as error:
                raise RuntimeError(f"{arm} {cell} profile failed: {(error.output or '')[-2000:]}") from error
            size = query_bytes(output, cell, kind)
            if kind == "positions":
                print(arm, cell, "array/other-roaring/non-roaring", *ranked_union_bytes(output, size), flush=True)
            if kind in ("dense", "unary"):
                allocations[arm, cell] = dense_allocs(output, cell, kind)
                print(arm, cell, "allocs", allocations[arm, cell], flush=True)
            if kind == "union" and cell == "otherKey":
                for line in output.splitlines():
                    if "isolated otherKey" in line or "union-site " in line:
                        print(arm, line.strip(), flush=True)
            samples[arm, cell] = size
            print(arm, cell, "allocated", size, flush=True)

    paired_binaries(spec, overlay, parity_only=True, inspect_binary=inspect)
    worse = [cell for cell in cells if samples[spec.candidate, cell] > samples["primary", cell]]
    if kind in ("dense", "unary"):
        worse.extend(cell + " allocs" for cell in spec.cells
                     if allocations[spec.candidate, cell] > allocations["primary", cell])
    if worse:
        raise RuntimeError(f"{kind} allocation growth: {worse}")
    return samples


def subscription_sample(output, cell):
    rows = [line for line in output.splitlines() if "subscription-memory " in line]
    pattern = rf".*subscription-memory {re.escape(cell)} calls=8 allocated=(\d+) live=([1-9]\d*)"
    match = re.fullmatch(pattern, rows[0]) if len(rows) == 1 else None
    if not match or (int(match[1]) == 0) != (cell == "unrelated"):
        raise ValueError(f"invalid subscription profile for {cell}: {rows}")
    return int(match[1]), int(match[2])


def compare_subscription_storage():
    spec = replace(SUB001, required=SUB001.required + ("SUB001RetainedOwnership",))
    sizes = {}
    samples = {}

    def inspect(arm, binary, env):
        publish = "publishAt" if arm == "primary" else "publishOwnedAt"
        names = ("(*QuerySubscriptions).notifyChangedAt", "(*QuerySubscription)." + publish)
        selector = "hatSql.*(notifyChangedAt|" + publish + ")$"
        assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary],
                                           env=env, text=True)
        sizes[arm] = tuple(frame_size(assembly, name, package=TRIGRAM_PACKAGE) for name in names)
        print(arm, "notify/publish frames", *sizes[arm], flush=True)
        settings = dict(env, GODEBUG="memprofilerate=1", GOMAXPROCS="1", SUB001_MEMORY="1")
        for cell in spec.cells:
            result = subprocess.run(
                [binary, "-test.v", "-test.cpu=1", f"-test.run=^TestSUB001CloneMemory$/^{cell}$"],
                cwd=binary.parent, env=settings, text=True, stdout=subprocess.PIPE)
            if result.returncode:
                raise RuntimeError(result.stdout[-1500:])
            samples[arm, cell] = subscription_sample(result.stdout, cell)
            print(arm, cell, "allocated/live", *samples[arm, cell], flush=True)

    paired_binaries(spec, subscription_overlay, parity_only=True, inspect_binary=inspect)
    for cell in spec.cells:
        before, held = samples[spec.baseline, cell]
        after, live = samples[spec.candidate, cell]
        changed = cell not in ("unchanged", "unrelated")
        if live != held or (after >= before if changed else after != before):
            raise RuntimeError(f"unexpected subscription ownership costs for {cell}")
    if any(b > a for a, b in zip(sizes[spec.baseline], sizes[spec.candidate])):
        raise RuntimeError("subscription frame growth")


def functional_frames(assembly):
    pattern = (r"^TEXT " + re.escape(PACKAGE) +
               r"(\(\*FunctionalIndex\[go\.shape\..+\]\)\.LookupInto)\(SB\) ")
    names = re.findall(pattern, assembly, re.M)
    if not any("id uint64" in s for s in names) or not any("payload [160]uint8" in s for s in names):
        raise ValueError(f"missing compact or wide lookup: {names}")
    return {name: frame_size(assembly, name) for name in names}


def check_functional_cutoff(assembly, indexed):
    for width in (127, 128, 129):
        name = f"(*FunctionalIndex[go.shape.[{width}]uint8,go.shape.uint8]).LookupInto"
        body = symbol_body(assembly, name, PACKAGE)
        # All shapes retain singleton append. The indexed multi-hit
        # path removes two leading appends and the loop append.
        calls = body.count("CALL runtime.growslice(SB)")
        expected = 1 if indexed and width > 128 else 4
        if calls != expected:
            raise ValueError(f"{width} bytes: {calls} growslice sites, expected {expected}")


def compare_functional_storage(indexed=False, race=False):
    sizes = {}

    def inspect(arm, binary, env):
        assembly = subprocess.check_output(
            ["go", "tool", "objdump", "-s", r"FunctionalIndex.*\.LookupInto$", binary],
            env=env, text=True)
        sizes[arm] = functional_frames(assembly)
        check_functional_cutoff(assembly, arm == "indexed")
        for name, size in sorted(sizes[arm].items()):
            print(arm, name, size, flush=True)

    cutoff = tuple(f"TR023GCutoff/{width}" for width in (127, 128, 129))
    spec = replace(TR023G, required=TR023G.required + ("TR023GWideDestination",) + cutoff)
    if indexed:
        spec = replace(spec, candidate="indexed")

    def overlay(tmp):
        return functional_lookup_overlay(tmp, indexed=indexed)

    if race:
        return paired_binaries(spec, overlay, parity_only=True, race=True)
    compare_query_memory(spec, overlay, "functional", inspect_binary=inspect)
    base, trial = sizes[spec.baseline], sizes[spec.candidate]
    if base.keys() != trial.keys() or any(trial[name] > base[name] for name in base):
        raise RuntimeError("functional lookup shape mismatch or frame growth")


def compare_delay_components():
    check_delay_fixture(ranked_insertion_source())
    baseline = None
    for name, overlay in (("cap", ranked_cap_overlay), ("narrow", ranked_map_overlay),
                          ("capNarrow", lambda tmp: ranked_cap_overlay(tmp, narrow=True))):
        spec = replace(FTS150DELAY, candidate=name)
        samples = compare_query_memory(spec, overlay, "delay", inspect_binary=inspect_ranked)
        current = [samples[spec.baseline, cell] for cell in spec.cells]
        if baseline is not None and baseline != current:
            raise RuntimeError(f"primary allocation drift in {name}")
        baseline = current


UNION_ROOT = "(*BitmapIndex[go.shape.int]).Union"
UNION_COPY = "(*BitmapIndex[go.shape.int]).copyDisjointRanges"


def union_frames(assembly, trial, helper=UNION_COPY):
    root = frame_size(assembly, UNION_ROOT, "visitRoaringBitmapRows")
    section = symbol_body(assembly, UNION_ROOT, PACKAGE)
    if section.count("CALL " + PACKAGE + helper + "(SB)") != int(trial):
        raise ValueError("unexpected union helper call count")
    return root, frame_size(assembly, helper) if trial else 0


def union_replay_frames(assembly):
    scan = "RoaringBitmap.VisitContainers"
    return frame_size(assembly, "visitRoaringBitmapRows", scan), frame_size(assembly, scan)


def compare_union_frames(spec, overlay, symbol):
    sizes = {}

    def inspect(arm, binary, env):
        names = UNION_ROOT, symbol, "visitRoaringBitmapRows", "RoaringBitmap.VisitContainers"
        if spec == FTS109UNARY:
            names += ("CloneRoaringBitmap",)
        selector = "^(" + "|".join(re.escape(PACKAGE + name) for name in names) + ")$"
        assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], env=env, text=True)
        root, helper = union_frames(assembly, arm == spec.candidate, symbol)
        if spec == FTS109UNARY and arm == spec.candidate:
            if "CALL " + PACKAGE + "CloneRoaringBitmap(SB)" in symbol_body(assembly, symbol, PACKAGE):
                nested = frame_size(assembly, "CloneRoaringBitmap")
                print(f"{arm} cloneUnary={helper} CloneRoaringBitmap={nested}", flush=True)
                helper += nested
        visit, scan = union_replay_frames(assembly)
        sizes[arm] = root, visit, scan, helper
        print(f"{arm} Union={root} helper={helper} visit={visit} scan={scan}", flush=True)

    paired_binaries(spec, overlay, parity_only=True, inspect_binary=inspect)
    base = sizes["primary"]
    trial = sizes[spec.candidate]
    if any(t > b for t, b in zip(trial[:3], base[:3])) or trial[3] > sum(base[1:3]):
        raise RuntimeError("union static frame budget exceeded")


def boolean_frames(assembly, name):
    return frame_size(assembly, name, "visitTokenPostingRows"), frame_size(assembly, name + ".func1")


def compare_boolean(spec, overlay, name):
    sizes = {}

    def inspect(arm, binary, env):
        selector = "^" + re.escape(PACKAGE + name) + r"(\.func1)?$"
        assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], env=env, text=True)
        sizes[arm] = boolean_frames(assembly, name)
        root, callback = sizes[arm]
        print(f"{arm} {name}={root} callback={callback}", flush=True)

    paired_binaries(spec, overlay, parity_only=True, inspect_binary=inspect)
    print("frame decision:", "pass" if fits(sizes["primary"], sizes[spec.candidate]) else "reject")


def single_score_frame(assembly):
    name = "rankedSingleScore"
    body = symbol_body(assembly, name, PACKAGE)
    # Go spills register arguments into caller slots without reserving a frame.
    body = re.sub(r"\bMOVQ (?:AX, 0x8|SI, 0x28)\(SP\)", "", body)
    if re.search(r"\bRET\b", body) and not re.search(r"\b(?:CALL|PUSHQ|POPQ|ENTER|LEAVE|SP)\b", body):
        return 0
    return frame_size(assembly, name)


def ranked_frames(assembly, *, typed_repair=False, words=False, narrow=False):
    callback = RANKED + (".func1" if words else ".func2")
    section = symbol_body(assembly, callback, PACKAGE)
    score = "tokenPostingsBM25ScoreNarrow" if narrow else "tokenPostingsBM25Score"
    if (typed_repair or words) and section.count("CALL " + PACKAGE + score + "(SB)") != 1:
        raise ValueError("expected the ranked scoring callback")
    if section.count("CALL container/heap.Fix(SB)") != (0 if typed_repair else 1):
        raise ValueError("expected the ranked replacement callback")
    return (frame_size(assembly, RANKED), frame_size(assembly, callback),
            section.count("CALL runtime.convTnoptr(SB)"), section.count("CALL container/heap.Push(SB)"))


INIT_HEAP = "(*rankedTokenPostingsHeap).initCapacity"


def init_frames(assembly):
    frame_size(assembly, RANKED, INIT_HEAP)
    if "CALL container/heap.Init(SB)" not in symbol_body(assembly, INIT_HEAP, PACKAGE):
        raise ValueError("missing heap initialization")
    return frame_size(assembly, INIT_HEAP), frame_size(assembly, "Init", package="container/heap.")


def inspect_ranked(arm, binary, env):
    selector = "^" + re.escape(PACKAGE + RANKED) + r"(\.func2)?$"
    words = arm in (FTS147RANK.candidate, FTS147CURSOR.candidate, FTS147GROUP.candidate)
    if words:
        helper = "(*TokenPostingsIndex).visitRankedWords"
        selector = "^" + re.escape(PACKAGE + RANKED) + r"(\.func1)?$|^" + re.escape(PACKAGE + helper) + "$"
    typed_init = arm in (FTS205INIT.candidate, FTS205INITMAP.candidate, FTS205INITSUFFIX.candidate, "reservedDrain")
    drain = "rankedTokenPostingsHeap.drainRanked"
    draining = arm in (FTS201.candidate, "typedDrain", "reservedDrain", "spareDrain")
    if draining:
        selector += "|^" + re.escape(PACKAGE + drain) + "$"
    seed = "(*TokenPostingsIndex).seedRanked"
    seeded = arm in (FTS147SEED.candidate, FTS147FIND.candidate, FTS147BLOCKS.candidate, "sparseSeed")
    if seeded:
        selector += "|^" + re.escape(PACKAGE + seed) + "$"
    if typed_init or arm == FTS206INIT.candidate:
        selector += "|^" + re.escape(PACKAGE + INIT_HEAP) + r"$|^container/heap\.Init$"
    assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], env=env, text=True)
    root, callback, boxes, pushes = ranked_frames(
        assembly, typed_repair=arm in (FTS205REPAIR.candidate, "hole", "spareDrain"),
        words=words, narrow=arm == "spareDrain")
    if words:
        frame_size(assembly, RANKED, helper)
        print(f"{arm} traversal={frame_size(assembly, helper)}", flush=True)
    print(f"{arm} MatchRankedInto={root} callback={callback} convTnoptr={boxes} Push={pushes}", flush=True)
    if arm in ("typedDrain", "spareDrain") and (boxes or pushes):
        raise RuntimeError("typed drain still boxes or pushes through heap.Push")
    if draining:
        frame_size(assembly, RANKED, drain)
        body = symbol_body(assembly, drain, PACKAGE)
        # The only spill is to the caller's argument slot above saved BP and PC.
        ops = [line.split(None, 3)[-1].strip() for line in body.splitlines()[1:]
               if re.search(r"\b(?:SP|BP|CALL|RET|PUSH\w*|POP\w*|ENTER|LEAVE)\b", line)]
        if ops[:5] == ["PUSHQ BP", "MOVQ SP, BP", "MOVQ AX, 0x10(SP)", "POPQ BP", "RET"] and all(
                op == "CALL runtime.panicBounds(SB)" for op in ops[5:]):
            size = 8
        else:
            size = frame_size(assembly, drain)
        print(f"{arm} drain={size}", flush=True)
        if size > callback:
            raise RuntimeError("ranked drain exceeds callback frame")
    if seeded:
        frame_size(assembly, RANKED, seed)
        setup = frame_size(assembly, seed)
        print(f"{arm} setup={setup}", flush=True)
        if setup > callback:
            raise RuntimeError("ranked seed setup exceeds callback frame")
    if typed_init and (boxes or pushes):
        raise RuntimeError("typed initializer still boxes or pushes through heap.Push")
    if typed_init or arm == FTS206INIT.candidate:
        helper, init = init_frames(assembly)
        print(f"{arm} helper={helper} heap.Init={init}", flush=True)
        if helper + init > callback:
            raise RuntimeError("initializer exceeds callback frame")
    return root, callback


def measure(assembly, arm):
    helper = HELPER[arm]
    return frame_size(assembly, ROOT, helper), frame_size(assembly, helper)


def fits(primary, reuse):
    return all(b <= a for a, b in zip(primary, reuse, strict=True))


TAIL_PACKAGE = "hatrie_cache/hat/hatCache."
TAIL_SYMBOLS = ("marshalCommandJournalTailBinary", "writeCommandJournalRequestDirectBinaryFields",
                "rpd101Capacity", "commandJournalRequestBinarySize")


def direct_paths(root, edges, sizes):
    """Accumulate nested frame reservations, never adding sibling calls."""
    paths = {}

    def visit(node, path, total):
        if node in path or node not in sizes or node not in edges:
            raise ValueError(f"cyclic or missing frame {node}")
        total += sizes[node] + (8 if path else 0)
        path = (*path, node)
        paths[path] = total
        for child in edges[node]:
            visit(child, path, total)

    visit(root, (), 0)
    return paths


def sizing_edges(body, permitted, duff=()):
    edges = set()
    for target in re.findall(r"\bCALL\s+(\S+)", body):
        if target in ("runtime.panicBounds(SB)", "runtime.morestack_noctxt.abi0(SB)"):
            continue
        if target.startswith("0x") and any(int(target, 16) in span for span in duff):
            continue  # Frameless copy/zero routine, inside a verified symbol.
        symbol = target.removesuffix("(SB)").removeprefix(TAIL_PACKAGE)
        if symbol not in permitted or target != TAIL_PACKAGE + symbol + "(SB)":
            raise ValueError(f"unaccounted sizing call {target}")
        edges.add(symbol)
    return tuple(sorted(edges))


def compare_tail_paths():
    root, writer, helper, size = TAIL_SYMBOLS
    entry = "writePreparedCommandJournalEntryDirectBinaryPayload"
    grow, alloc = "runtime.growslice", "runtime.mallocgc"
    local = (*TAIL_SYMBOLS, entry, "writeCommandJournalDirectBinaryDynamicField",
             "writeCommandJournalOptionalInt64Binary", "commandJournalOptionalInt64BinarySize",
             "prepareCommandJournalDirectBinaryDynamicField", "newBinaryFieldWriter",
             "commandJournalBinaryStringSize", "commandJournalBinaryBytesSize",
             "addCommandJournalBinaryPayloadSize", "binaryUvarintSize", "binaryVarintSize",
             *("(*binaryFieldWriter)." + method for method in
               ("writeBool", "writeString", "writeBytes", "writeUvarint", "writeVarint")))
    names = [TAIL_PACKAGE + name for name in local] + [grow, alloc, "runtime.makeslice"]
    results = {}

    def inspect(arm, binary, env):
        selector = "^(" + "|".join(map(re.escape, names)) + ")$"
        assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary],
                                           env=env, text=True)
        tail_frames(assembly, arm)
        symbols = subprocess.check_output(["go", "tool", "nm", "-size", binary], env=env, text=True)
        duff = [range(int(addr, 16), int(addr, 16) + int(length)) for addr, length in
                re.findall(r"(?m)^\s*([0-9a-f]+)\s+(\d+)\s+T\s+runtime\.duff(?:copy|zero)(?:\.abi0)?$", symbols)]
        edges, sizes = {}, {}
        for symbol in re.findall(r"^TEXT (\S+)\(SB\) ", assembly, re.MULTILINE):
            name = symbol.removeprefix(TAIL_PACKAGE)
            body = symbol_body(assembly, symbol, "")
            calls = sorted(set(re.findall(r"\bCALL (\S+)\(SB\)", body)))
            sizes[name] = frame_size(assembly, symbol, package="")
            edges[name] = tuple(c.removeprefix(TAIL_PACKAGE) for c in calls if c in names) if name != alloc else ()
            if arm != "primary" and name in (helper, size):
                edges[name] = sizing_edges(body, {size} if name == helper else set(), duff)
        for caller in (root, entry):
            paths = direct_paths(caller, edges, sizes)
            if (caller, writer) not in paths:
                raise ValueError(f"missing writer from {caller}")
            growth = {p: n for p, n in paths.items() if p[1:2] == (writer,) and p[-2:] == (grow, alloc)}
            if not growth:
                raise ValueError(f"missing writer growth from {caller}")
            sizing = {p: n for p, n in paths.items() if p[1:2] == (helper,)}
            if caller == root and arm != "primary" and (root, helper, size) not in sizing:
                raise ValueError("missing reservation size path")
            for label, group in (("growth", growth), ("sizing", sizing), ("maximum", paths)):
                if group:
                    path = max(group, key=group.get)
                    print(arm, label, group[path], *(f"{n}={sizes[n]}" for n in path), flush=True)
            results[arm, caller] = paths

    paired_binaries(RPD101_SNAPSHOT, tail_snapshot_overlay, parity_only=True, inspect_binary=inspect)
    for caller in (root, entry):
        baseline = results["primary", caller]
        trial = results[RPD101_SNAPSHOT.candidate, caller]
        common = {p for p in trial if p[1:2] != (helper,)}
        if common != set(baseline) or any(trial[p] > baseline[p] for p in common):
            raise RuntimeError(f"changed or larger shared paths under {caller}")
        if max(trial.values()) > max(baseline.values()):
            raise RuntimeError(f"larger bounded peak under {caller}")


def tail_frames(assembly, arm):
    root, writer, helper, size = TAIL_SYMBOLS
    shared = (frame_size(assembly, root, writer, package=TAIL_PACKAGE),
              frame_size(assembly, writer, package=TAIL_PACKAGE))
    if arm == "primary":
        return (*shared, 0, 0)
    frame_size(assembly, root, helper, package=TAIL_PACKAGE)
    return (*shared, frame_size(assembly, helper, size, package=TAIL_PACKAGE),
            frame_size(assembly, size, package=TAIL_PACKAGE))


def tail_sample(output, cell):
    rows = re.findall(r"tail-memory (\w+) (\d+) (\d+) (\d+) (\d+)$", output, re.MULTILINE)
    if (output.count("--- PASS: TestRPD101Memory ") != 1 or len(rows) != 1
            or rows[0][0] != cell or rows[0][-1] != "0"):
        raise ValueError(f"incomplete tail profile for {cell}")
    wire, allocated, held = map(int, rows[0][1:4])
    if not 0 < wire <= held <= allocated:
        raise ValueError(f"inconsistent tail bytes for {cell}")
    return wire, allocated, held


def compare_tail_memory(spec=RPD101, overlay=tail_reservation_overlay):
    shared, entries, samples = {}, {}, {}
    entry = "writePreparedCommandJournalEntryDirectBinaryPayload"

    def inspect(arm, binary, env):
        selector = "^" + re.escape(TAIL_PACKAGE) + "(" + "|".join((*TAIL_SYMBOLS, entry)) + ")$"
        assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary],
                                           env=env, text=True)
        root, writer, helper, size = tail_frames(assembly, arm)
        shared[arm] = root + writer + 8
        if spec == RPD101_SNAPSHOT:
            entries[arm] = frame_size(assembly, entry, TAIL_SYMBOLS[1], package=TAIL_PACKAGE) + writer + 8
            print(arm, "entry writer path", entries[arm], flush=True)
        print(arm, "frames", root, writer, helper, size, "writer path", shared[arm],
              "sizing path", root + helper + size + 16 if helper else "-", flush=True)
        for cell in spec.cells:
            settings = dict(env, GOMAXPROCS="1", GODEBUG="memprofilerate=1", RPD101_PROFILE=cell)
            result = subprocess.run([binary, "-test.v", "-test.run=^TestRPD101Memory$"],
                                    cwd=binary.parent, env=settings, text=True,
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            if result.returncode:
                raise RuntimeError(f"{arm} {cell} profile failed: {result.stdout[-1000:]}")
            samples[arm, cell] = tail_sample(result.stdout, cell)
            print(arm, cell, *samples[arm, cell], flush=True)

    paired_binaries(spec, overlay, parity_only=True, inspect_binary=inspect)
    trial = spec.candidate
    for cell in spec.cells:
        wire, allocated, held = samples["primary", cell]
        length, total, live = samples[trial, cell]
        if length != wire or total > allocated or live > held:
            raise RuntimeError(f"tail size mismatch or heap growth on {cell}")
    if shared[trial] > shared["primary"]:
        raise RuntimeError("tail writer stack growth")
    if entries and entries[trial] > entries["primary"]:
        raise RuntimeError("entry writer stack growth")


COUNT_MIN_PATH = ("(*HatTrie).snapshotEntryForStoreLockedWithStats", "CountMinSketch.Snapshot")

SNAPSHOT_CALLER = CALL_PACKAGE + COUNT_MIN_PATH[0]
SNAPSHOT_WRITERS = {
    "hll": (CALL_PACKAGE + "hyperLogLogData.Snapshot", PACKAGE + "HyperLogLog.Snapshot", r"(?:hyperloglog|hll_owned)"),
    "bloom": (CALL_PACKAGE + "bloomFilterData.Snapshot", PACKAGE + "BloomFilter.Snapshot", r"(?:bloom_filter|bloom_owned)"),
}
BASE64_ENCODE = "encoding/base64.(*Encoding).Encode"


def snapshot_frames(assembly, arm, family):
    wrapper, writer, source = SNAPSHOT_WRITERS[family]
    path = [SNAPSHOT_CALLER]
    for target in (wrapper, writer):
        if "CALL " + target + "(SB)" in symbol_body(assembly, path[-1], ""):
            path.append(target)
    encoder = BASE64_ENCODE + ("ToString" if arm == "primary" else "")
    body = symbol_body(assembly, path[-1], "")
    if path[-1] != writer and not re.search(
            source + r"\.go:\d+[^\n]*CALL " + re.escape(encoder + "(SB)"), body):
        raise ValueError(f"missing inlined {family} encoder call")
    if arm == "primary":
        path.append(encoder)
    return tuple(frame_size(assembly, name, target, package="")
                 for name, target in zip(path, [*path[1:], BASE64_ENCODE], strict=True))


def inspect_snapshot(primary, owned, family):
    wrapper, writer, _ = SNAPSHOT_WRITERS[family]
    symbols = (SNAPSHOT_CALLER, wrapper, writer, BASE64_ENCODE + "ToString")
    selector = "^(" + "|".join(map(re.escape, symbols)) + ")$"
    paths = []
    for arm, binary in (("primary", primary), ("owned", owned)):
        assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], text=True)
        frames = snapshot_frames(assembly, arm, family)
        total = sum(frames) + 8 * (len(frames) - 1)
        print(arm, "frames", frames, "through caller of Encode", total)
        paths.append((frames[0], total))
    if any(new > old for old, new in zip(*paths, strict=True)):
        raise ValueError(f"{family} snapshot frame growth")


COUNT_MIN_RESTORE = ("newCountMinSketchDataFromSnapshot", "validateCountMinSketchSnapshot",
                     "validateCountMinSketchCounterTotals")


def count_min_restore_frames(assembly):
    constructor, validator, rows = COUNT_MIN_RESTORE
    return (frame_size(assembly, constructor, validator, package=CALL_PACKAGE),
            frame_size(assembly, validator, rows, package=CALL_PACKAGE),
            frame_size(assembly, rows, package=CALL_PACKAGE))


def count_min_encoder_path(owned):
    helper = CALL_PACKAGE + "encodeCountMinOwned" if owned else BASE64_ENCODE + "ToString"
    return SNAPSHOT_CALLER, CALL_PACKAGE + COUNT_MIN_PATH[1], helper, BASE64_ENCODE


def count_min_encoder_frames(assembly, owned):
    path = count_min_encoder_path(owned)
    return tuple(frame_size(assembly, name, callee, package="")
                 for name, callee in zip(path[:-1], path[1:], strict=True))


def check_count_min_encoder(primary, trial):
    check_count_min_frames(primary[:2], trial[:2])
    # Both paths have two intervening return addresses.
    if sum(trial) > sum(primary):
        raise ValueError("Count-Min encoder path growth")


def inspect_count_min_encoder(binary, owned):
    selector = "^(" + "|".join(map(re.escape, count_min_encoder_path(owned)[:-1])) + ")$"
    assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], text=True)
    sizes = count_min_encoder_frames(assembly, owned)
    print(binary, "frames", sizes, "through caller of Encode", sum(sizes) + 16)
    return sizes


def count_min_frames(assembly):
    caller, writer = COUNT_MIN_PATH
    return (frame_size(assembly, caller, writer, package=CALL_PACKAGE),
            frame_size(assembly, writer, package=CALL_PACKAGE))


def inspect_count_min(binary):
    selector = "^(" + "|".join(re.escape(CALL_PACKAGE + name) for name in COUNT_MIN_PATH) + ")$"
    assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], text=True)
    caller, writer = count_min_frames(assembly)
    print(binary, "caller", caller, "writer", writer, "through writer", caller + writer + 8)
    return caller, writer


def check_count_min_frames(primary, trial):
    for name, old, new in zip(COUNT_MIN_PATH, primary, trial, strict=True):
        if new > old:
            raise ValueError(f"frame growth in {name}: {old} to {new}")


def compact_path(arm):
    decoder = {"primary": "decodeCommandJournalTailCompactBinaryData", "prefix": "rpd102Prefix"}[arm]
    return ("decodeCommandJournalTailBinaryPullResponse", decoder, "readCompactCommandJournalSetRequest")


def compact_frames(assembly, arm):
    path = compact_path(arm)
    return tuple(frame_size(assembly, caller, callee, package="hatrie_cache/hat/hatCache.")
                 for caller, callee in zip(path, (*path[1:], None), strict=True))


def inspect_compact(arm, binary, env):
    selector = r"^hatrie_cache/hat/hatCache\.(" + "|".join(compact_path(arm)) + ")$"
    assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary],
                                       env=env, text=True)
    pull, decoder, request = compact_frames(assembly, arm)
    print(arm, "frames", pull, decoder, request, "through decoder", pull + decoder + 8,
          "through request", pull + decoder + request + 16, flush=True)


def ranked_typed_drain_overlay(tmp):
    source, text = ranked_drain_source()
    return write_position_overlay(tmp, source, type_ranked_insertion(text))


def ranked_reserved_drain_overlay(tmp):
    source, text = ranked_drain_source()
    return write_position_overlay(tmp, source, initialize_ranked_capacity(type_ranked_insertion(text), bounded=True))


def ranked_hole_repair(text):
    # Follow heap.down's comparison order, moving each child only once.
    repair = """			i := 0
			for i < len(top)/2 {
				child := 2*i + 1
				if right := child + 1; right < len(top) && top.Less(right, child) {
					child = right
				}
				if !rankedTokenPostingsBetter(candidate, top[child]) {
					break
				}
				top[i] = top[child]
				i = child
			}
			top[i] = candidate"""
    old = "\t\t\ttop[0] = candidate\n\t\t\theap.Fix(&top, 0)"
    if text.count(old) != 1:
        raise ValueError("review ranked hole replacement")
    return text.replace(old, repair)


def ranked_hole_overlay(tmp):
    source = ranked_insertion_source()
    return write_position_overlay(tmp, source, ranked_hole_repair(type_ranked_insertion(source.read_text())))


def inspect_sparse_capacity(arm, binary, env):
    output = subprocess.check_output([binary, "-test.v", "-test.cpu=1", "-test.run=^TestSparseCapacity$"],
                                     cwd=binary.parent, env=env, text=True)
    rows = [line.strip() for line in output.splitlines() if "capacity " in line]
    if len(rows) != 5 or "--- PASS: TestSparseCapacity " not in output:
        raise ValueError("incomplete capacity audit")
    for n, row in zip((32, 512, 2049, 4096), rows[:4]):
        bound = min(n + n // 2, 4097)
        if not re.search(rf"capacity n={n} grown=\d+ bound={bound} reserved=\d+$", row):
            raise ValueError("invalid capacity checkpoint")
    result = re.search(r"capacity checked=4065 worst=(\d+) margin=(-?\d+) ties=(\d+) regressions=(\d+)$", rows[-1])
    if not result:
        raise ValueError("invalid capacity summary")
    worst, margin, ties, regressions = map(int, result.groups())
    if (not 32 <= worst <= 4096 or ties + regressions > 4065 or (margin < 0) != bool(regressions)
            or (margin == 0) != bool(ties and not regressions)):
        raise ValueError("inconsistent capacity summary")
    for row in rows:
        print(arm, row, flush=True)
    if regressions:
        raise RuntimeError("confirm capacity regression with isolated queries")


def ranked_pair_bound_overlay(tmp):
    return ranked_seed_overlay(tmp, sparse=True, pair_bound=True)


def ranked_spare_source():
    source, text = ranked_drain_source(narrow=True)
    text = ranked_hole_repair(type_ranked_insertion(text))
    # Append in one step, as the original output path does. Keep dst
    # available if filtering makes the final result smaller than planned.
    setup = """out := dst
	if k1 <= math.MaxUint32 {
		n := int(min(uint64(limit), candidates.Count()))
		if cap(dst)-len(dst) < n {
			out = append(dst, make([]TokenPostingsRankedRow, n)...)
		}
		top = out[len(dst):len(dst):len(dst)+n]
	}"""
    text = text.replace("top.drainRanked()", """top.drainRanked()
		if len(top) == cap(top) {
			return out[:len(dst)+len(top)], nil
		}""")
    text = text.replace('\t"container/heap"\n', '').replace("heap.Init(&top)", setup)
    return source, text


def ranked_spare_overlay(tmp):
    return write_position_overlay(tmp, *ranked_spare_source())


def ranked_borrow_spare_overlay(tmp):
    source, text = ranked_spare_source()
    if source != ranked_insertion_source():
        raise ValueError("inconsistent ranked input")
    return ranked_borrow_overlay(tmp, prepared=text)


def ranked_winner_overlay(tmp):
    source = ranked_insertion_source()
    text = source.read_text()
    repair = "\t\t\theap.Fix(&top, 0)"
    copy = "\tresults := make([]TokenPostingsRankedRow, top.Len())"
    if text.count(repair) != 1 or text.count(copy) != 1:
        raise ValueError("review ranked replacement and output")
    text = text.replace(repair, "\t\t\tif limit > 1 {\n\t" + repair + "\n\t\t\t}")
    text = text.replace(copy, """	if limit == 1 {
		return append(dst, top...), nil
	}
""" + copy)
    return write_position_overlay(tmp, source, text)


def main():
    os.umask(0o077)
    frames = {}

    def inspect(arm, binary, env):
        selector = "^" + re.escape(PACKAGE) + "(" + ROOT + "|" + HELPER[arm] + ")$"
        assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary],
                                           env=env, text=True)
        frames[arm] = measure(assembly, arm)
        root, helper = frames[arm]
        print(f"{arm} {ROOT}={root} {HELPER[arm]}={helper} combined={root + helper}", flush=True)

    print(subprocess.check_output(["go", "version"], text=True).strip())
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--ranked", action="store_true")
    ranked = {"fts205": (FTS205, ranked_incremental_overlay), "fts206": (FTS206, ranked_capacity_overlay),
              "fts206single": (FTS206SINGLE, ranked_single_capacity_overlay),
              "fts206grow": (FTS206GROW, ranked_empty_growth_overlay),
              "fts206init": (FTS206INIT, ranked_init_overlay),
              "fts205init": (FTS205INIT, ranked_typed_init_overlay),
              "fts205initmap": (FTS205INITMAP, ranked_typed_init_map_overlay),
              "fts201": (FTS201, ranked_drain_overlay),
              "fts205drain": (replace(FTS201, candidate="typedDrain"), ranked_typed_drain_overlay),
              "fts206drain": (replace(FTS201, candidate="reservedDrain"), ranked_reserved_drain_overlay),
              "fts206spare": (replace(FTS201, candidate="spareDrain",
                                      required=tuple(dict.fromkeys(FTS201.required + FTS205MAP.required)),
                                      test_pattern=FTS201.test_pattern.replace("FTS205|", "FTS150|FTS148Concurrent|FTS205|")),
                              ranked_spare_overlay),
              "fts194suffix": (FTS194SUFFIX, ranked_suffix_overlay),
              "fts205initsuffix": (FTS205INITSUFFIX, ranked_init_suffix_overlay),
              "fts205suffix": (FTS205SUFFIX, ranked_typed_suffix_overlay),
              "fts150byte": (FTS150BYTE, ranked_byte_overlay),
              "fts150delay": (FTS150DELAY, ranked_delay_overlay),
              "fts150map": (FTS150MAP, ranked_map_overlay),
              "fts150links": (FTS150LINKS, ranked_links_overlay),
              "fts150": (FTS150, ranked_positions_overlay),
              "fts147group": (FTS147GROUP, ranked_group_overlay),
              "fts147cursor": (FTS147CURSOR, ranked_cursor_overlay),
              "fts147rank": (FTS147RANK, ranked_words_overlay),
              "fts147seed": (FTS147SEED, ranked_seed_overlay),
              "fts147find": (FTS147FIND, ranked_find_overlay),
              "fts147blocks": (FTS147BLOCKS, ranked_blocks_overlay),
              "fts148ranges": (FTS148RANGES, ranked_ranges_overlay),
              "fts112cover": (FTS112COVER, ranked_borrow_overlay),
              "fts112score": (FTS112SCORE, ranked_single_score_overlay),
              "fts207rank": (FTS207RANK, ranked_coverage_overlay),
              "fts031rank": (FTS031RANK, ranked_frequency_overlay),
              "fts112": (FTS112, ranked_posting_overlay),
              "fts113": (FTS113, ranked_heap_overlay),
              "fts205grow": (FTS205GROW, ranked_grow_overlay),
              "fts205map": (FTS205MAP, ranked_narrow_heap_overlay),
              "fts205repair": (FTS205REPAIR, ranked_repair_overlay),
              "fts205hole": (replace(FTS205, candidate="hole"), ranked_hole_overlay),
              "fts205winner": (replace(FTS205, candidate="winner"), ranked_winner_overlay),
              "fts205first": (FTS205FIRST, ranked_first_overlay),
              "fts205both": (FTS205BOTH, ranked_combined_overlay), "fts205once": (FTS205ONCE, ranked_once_overlay)}
    intersection = "(*TokenPostingsIndex).MatchAllInto"
    union = "(*TokenPostingsIndex).MatchAnyInto"
    boolean = {"fts002ids": (FTS002IDS, required_ids_overlay, intersection),
               "fts208refs": (FTS208REFS, pruned_refs_overlay, intersection),
               "fts208": (FTS208, universal_required_overlay, intersection),
               "fts207": (FTS207, covering_posting_overlay, union),
               "fts207fused": (FTS207FUSED, fused_cover_overlay, union)}
    destinations = ("fts113", "fts201", "fts205", "fts205drain", "fts206drain", "fts206spare",
                    "fts206init", "fts194suffix", "fts205initsuffix")
    group.add_argument("--spare-drain-race", action="store_true")
    group.add_argument("--sparse-seed", choices=("positions", "race", "growth", "parity", "paired", "pair"))
    group.add_argument("--pair-bound", choices=("positions", "race", "growth", "pair", "capacity"))
    group.add_argument("--borrow-spare", choices=("reuse", "short", "ranked", "positions", "single", "race"))
    group.add_argument("--reserved-drain-race", action="store_true")
    group.add_argument("--typed-drain-race", action="store_true")
    group.add_argument("--group-extra", choices=(FTS147GROUP.candidate, FTS147CURSOR.candidate))
    group.add_argument("--cursor-extra", action="store_true")
    group.add_argument("--seed-extra", action="store_true")
    group.add_argument("--cursor-splits", action="store_true")
    group.add_argument("--delay-components", action="store_true")
    group.add_argument("--ranked-splits", action="store_true")
    group.add_argument("--winner-race", action="store_true")
    group.add_argument("--hole-race", action="store_true")
    group.add_argument("--reuse", choices=destinations)
    group.add_argument("--short", choices=destinations)
    group.add_argument("--memory", choices=(*ranked, *boolean, "rpd159", "rpd159width", "fts109", "fts109mixed", "fts109disjoint", "fts109unary", "fts110multi", "fts111"))
    group.add_argument("--frames", choices=(*ranked, *boolean, "fts109", "fts109disjoint", "fts109unary"))
    group.add_argument("--combined-frames", action="store_true")
    group.add_argument("--compact-frames", action="store_true")
    group.add_argument("--hll-frames", nargs=2, metavar=("PRIMARY", "OWNED"))
    group.add_argument("--bloom-writer-frames", nargs=2, metavar=("PRIMARY", "OWNED"))
    group.add_argument("--count-min-owned", nargs=2, metavar=("PRIMARY", "OWNED"))
    group.add_argument("--count-min-rows", nargs=2, metavar=("PRIMARY", "PAIRS"))
    group.add_argument("--count-min-frames", nargs=2, metavar=("PRIMARY", "BOUNDED"))
    group.add_argument("--command-distance-frames", nargs=2, metavar=("PRIMARY", "PREFIX"))
    group.add_argument("--sparse-snapshot-frames", nargs=2, metavar=("PRIMARY", "REUSE"))
    group.add_argument("--sparse-split-frames", nargs=2, metavar=("PRIMARY", "SPLIT"))
    group.add_argument("--roaring-split-frames", nargs=2, metavar=("PRIMARY", "SPLIT"))
    group.add_argument("--check-count-min-frames", nargs=2, metavar=("PRIMARY", "TRIAL"))
    group.add_argument("--tail-memory", action="store_true")
    group.add_argument("--tail-snapshot", action="store_true")
    group.add_argument("--call-direct", action="store_true")
    group.add_argument("--call-costs", action="store_true")
    group.add_argument("--journal-physical", action="store_true")
    group.add_argument("--journal-plain", action="store_true")
    group.add_argument("--journal-frames", action="store_true")
    group.add_argument("--parser-byte-costs", action="store_true")
    group.add_argument("--parser-costs", action="store_true")
    group.add_argument("--trigram-four", action="store_true")
    group.add_argument("--trigram-costs", action="store_true")
    group.add_argument("--tail-paths", action="store_true")
    group.add_argument("--functional-storage", action="store_true")
    group.add_argument("--subscription-storage", action="store_true")
    group.add_argument("--functional-indexed", choices=("storage", "race"))
    args = parser.parse_args()
    if args.sparse_seed or args.pair_bound:
        kind = args.sparse_seed or args.pair_bound
        overlay = ranked_pair_bound_overlay if args.pair_bound else ranked_sparse_seed_overlay
        spec = FTS147SPARSE
        if args.pair_bound:
            spec = replace(spec, required=(*spec.required, "FTS150SparsePair"))
        if kind == "capacity":
            paired_binaries(spec, overlay, parity_only=True, inspect_binary=inspect_sparse_capacity)
            return
        if kind in ("paired", "race", "parity"):
            if not paired_binaries(spec, overlay, parity_only=kind != "paired", race=kind == "race"):
                raise SystemExit(1)
            return
        spec = replace(spec, cells=FTS150MAP.cells, parity_prefix=FTS150MAP.parity_prefix)

        def inspect_sparse(arm, binary, env):
            frames[arm] = inspect_ranked(arm, binary, env)
            if arm != "primary" and not fits(frames["primary"], frames[arm]):
                raise RuntimeError("sparse seed frame growth")

        if kind == "growth":
            spec = replace(spec, parity_prefix="FTS150SparseGrowth/", cells=SPARSE_GROWTH)
        if kind == "pair":
            spec = replace(spec, parity_prefix="FTS150SparsePair/",
                           cells=("small", "oneOver", "shared", "partial", "remote", "middle", "big", "denseTail"))
        compare_query_memory(spec, overlay, kind, inspect_binary=inspect_sparse)
        return
    if args.borrow_spare:
        base, _ = ranked["fts206spare"]
        spec = replace(base, required=tuple(dict.fromkeys(base.required + FTS112COVER.required)),
                       test_pattern=base.test_pattern.replace("FTS205|", "FTS207Rank|FTS205|"))
        if args.borrow_spare == "race":
            paired_binaries(spec, ranked_borrow_spare_overlay, parity_only=True, race=True)
            return
        if args.borrow_spare in ("positions", "single"):
            workload = FTS150MAP if args.borrow_spare == "positions" else FTS112COVER
            spec = replace(workload, candidate=base.candidate)

        def inspect_combined(arm, binary, env):
            frames[arm] = inspect_ranked(arm, binary, env)
            if arm != "primary" and not fits(frames["primary"], frames[arm]):
                raise RuntimeError("borrowed posting and spare output frame growth")

        compare_query_memory(spec, ranked_borrow_spare_overlay, args.borrow_spare, inspect_binary=inspect_combined)
        return
    if args.command_distance_frames:
        return compare_path_frames(args.command_distance_frames, CALL_PACKAGE, COMMAND_DISTANCE_PATH, command_distance_frames)
    if args.roaring_split_frames:
        return compare_sparse_split(args.roaring_split_frames, roaring=True)
    if args.sparse_split_frames:
        return compare_sparse_split(args.sparse_split_frames)
    if args.sparse_snapshot_frames:
        return compare_path_frames(args.sparse_snapshot_frames, PACKAGE, SPARSE_SNAPSHOT_PATH, sparse_snapshot_frames)
    if args.hll_frames:
        inspect_snapshot(*args.hll_frames, "hll")
        return
    if args.bloom_writer_frames:
        inspect_snapshot(*args.bloom_writer_frames, "bloom")
        return
    if args.count_min_rows:
        return compare_path_frames(args.count_min_rows, CALL_PACKAGE, COUNT_MIN_RESTORE, count_min_restore_frames)
    if args.count_min_owned:
        primary, owned = args.count_min_owned
        check_count_min_encoder(inspect_count_min_encoder(primary, False), inspect_count_min_encoder(owned, True))
        return
    if args.check_count_min_frames:
        check_count_min_frames(*(inspect_count_min(binary) for binary in args.check_count_min_frames))
        return
    if args.count_min_frames:
        for binary in args.count_min_frames:
            inspect_count_min(binary)
        return
    if args.subscription_storage:
        return compare_subscription_storage()
    if args.functional_indexed:
        return compare_functional_storage(indexed=True, race=args.functional_indexed == "race")
    if args.functional_storage:
        return compare_functional_storage()
    if args.call_direct:
        return compare_call_costs(dedicated=True)
    if args.journal_physical:
        return compare_journal_frames(physical=True)
    if args.journal_plain:
        return compare_journal_frames(plain=True)
    if args.journal_frames:
        return compare_journal_frames()
    if args.call_costs:
        return compare_call_costs()
    if args.parser_byte_costs:
        return parser_parity(inspect_parser, spec=FTS081BYTE)
    if args.parser_costs:
        return parser_parity(inspect_parser)
    if args.trigram_four:
        return compare_trigram_costs(FTS082FOUR, trigram_four_overlay)
    if args.trigram_costs:
        return compare_trigram_costs()
    if args.tail_paths:
        return compare_tail_paths()
    if args.tail_snapshot:
        return compare_tail_memory(RPD101_SNAPSHOT, tail_snapshot_overlay)
    if args.tail_memory:
        return compare_tail_memory()
    if args.compact_frames:
        return paired_binaries(RPD102, compact_prefix_overlay, parity_only=True, inspect_binary=inspect_compact)
    if args.group_extra:
        spec = replace(FTS147GROUPPLAN, cells=GROUP_CASES, candidate=args.group_extra)
        overlay = ranked_group_overlay if args.group_extra == FTS147GROUP.candidate else ranked_cursor_overlay
        compare_query_memory(spec, overlay, "group")
        return
    if args.seed_extra:
        for kind, cases in (("cursor", CURSOR_CASES), ("group", GROUP_CASES)):
            compare_query_memory(replace(FTS147SEED, cells=cases), ranked_seed_overlay, kind)
        return
    if args.cursor_extra:
        compare_query_memory(replace(FTS147PLAN, cells=CURSOR_CASES), ranked_cursor_overlay, "cursor")
        return
    if args.ranked_splits or args.cursor_splits:
        samples = {}

        def inspect_splits(arm, binary, env):
            samples[arm] = audit_ranked_splits(arm, binary, env)

        key = "fts147cursor" if args.cursor_splits else "fts147rank"
        paired_binaries(*ranked[key], parity_only=True, inspect_binary=inspect_splits)
        if args.cursor_splits:
            check_cursor_splits(samples)
        else:
            check_ranked_splits(samples)
        return
    if args.spare_drain_race:
        paired_binaries(*ranked["fts206spare"], parity_only=True, race=True)
        return
    if args.typed_drain_race or args.reserved_drain_race:
        key = "fts206drain" if args.reserved_drain_race else "fts205drain"
        paired_binaries(*ranked[key], parity_only=True, race=True)
        return
    if args.winner_race or args.hole_race:
        key = "fts205hole" if args.hole_race else "fts205winner"
        paired_binaries(*ranked[key], parity_only=True, race=True)
        return
    if args.delay_components:
        return compare_delay_components()
    if args.reuse or args.short:
        compare_query_memory(*ranked[args.reuse or args.short], "reuse" if args.reuse else "short")
        return
    if args.memory:
        if args.memory == "fts109unary":
            compare_query_memory(FTS109UNARY, unary_union_overlay, "unary")
        elif args.memory == "fts109":
            compare_query_memory(FTS109, dense_union_overlay, "dense")
        elif args.memory == "fts109disjoint":
            compare_query_memory(FTS109DISJOINT, disjoint_union_overlay, "disjoint")
        elif args.memory == "fts109mixed":
            compare_query_memory(FTS109MIXED, mixed_union_overlay, "union")
        elif args.memory == "fts111":
            spec = replace(FTS111, cells=FTS111_CASES + FTS111_MISSES)
            compare_query_memory(spec, bitmap_membership_overlay, "membership")
        elif args.memory == "fts110multi":
            spec = replace(FTS110MULTI, cells=FTS110_CASES + FTS110_MULTI_CASES)
            compare_query_memory(spec, multi_count_overlay, "bitmap")
        elif args.memory == "rpd159width":
            compare_query_memory(RPD159WIDTH, row_width_overlay, "rowbinary")
        elif args.memory == "rpd159":
            compare_query_memory(RPD159, buffered_row_overlay, "rowbinary")
        elif args.memory == "fts147find":
            for kind, cases in (("words", FTS147RANK.cells), ("cursor", CURSOR_CASES), ("group", GROUP_CASES)):
                compare_query_memory(replace(FTS147FIND, cells=cases), ranked_find_overlay, kind)
        elif args.memory == "fts147seed":
            compare_query_memory(replace(FTS147SEED, cells=FTS147RANK.cells), ranked_seed_overlay, "words")
        elif args.memory == "fts147group":
            compare_query_memory(replace(FTS147GROUP, cells=FTS147CURSOR.cells), ranked_group_overlay, "words")
            compare_query_memory(replace(FTS147GROUP, cells=CURSOR_CASES), ranked_group_overlay, "cursor")
        elif args.memory in boolean:
            spec, overlay, method = boolean[args.memory]
            if method == intersection:
                # Compare all three layouts without changing either individual timing schedule.
                compare_query_memory(replace(spec, cells=FTS208REFS.cells), overlay, "required")
            else:
                compare_query_memory(spec, overlay, "cover")
        else:
            kind = {"fts147rank": "words", "fts147cursor": "words", "fts148ranges": "ranges", "fts147blocks": "blocks",
                    "fts150delay": "delay",
                    "fts112score": "single",
                    "fts112": "single", "fts112cover": "single", "fts207rank": "single", "fts031rank": "single",
                    "fts150": "positions", "fts150links": "positions",
                    "fts150map": "positions", "fts150byte": "positions"}.get(args.memory, "ranked")
            compare_query_memory(*ranked[args.memory], kind)
            if args.memory in ("fts205map", "fts205grow", "fts205initmap", "fts206spare"):
                spec, overlay = ranked[args.memory]
                positions = replace(FTS150MAP, candidate=spec.candidate, receipt=spec.receipt)
                compare_query_memory(positions, overlay, "positions")
        return
    if args.frames == "fts109unary":
        compare_union_frames(FTS109UNARY, unary_union_overlay, "(*BitmapIndex[go.shape.int]).cloneUnary")
        return
    if args.frames == "fts109":
        compare_union_frames(FTS109, dense_union_overlay, "(*BitmapIndex[go.shape.int]).unionDensePair")
        return
    if args.frames == "fts109disjoint":
        compare_union_frames(FTS109DISJOINT, disjoint_union_overlay, UNION_COPY)
        return
    if args.frames in boolean:
        compare_boolean(*boolean[args.frames])
        return
    if args.ranked or args.combined_frames or args.frames:
        key = args.frames or ("fts205both" if args.combined_frames else "fts205")
        if key in ("fts205hole", "fts205winner", "fts201", "fts205drain", "fts206drain", "fts206spare", "fts206init", "fts205init", "fts205initmap", "fts205initsuffix", "fts112cover",
                   "fts150delay", "fts148ranges", "fts147rank", "fts147seed", "fts147find", "fts147blocks", "fts147cursor", "fts147group"):
            def inspect_frames(arm, binary, env):
                frames[arm] = inspect_ranked(arm, binary, env)

            paired_binaries(*ranked[key], parity_only=True, inspect_binary=inspect_frames)
            if not fits(frames["primary"], frames[ranked[key][0].candidate]):
                raise RuntimeError(f"{key} ranked frame growth")
        elif key == "fts112score":
            def inspect_score(arm, binary, env):
                root, callback = inspect_ranked(arm, binary, env)
                scoring = RANKED + ".func2"
                original = "tokenPostingsBM25Score"
                single = original if arm == "primary" else "rankedSingleScore"
                selector = "^(" + "|".join(re.escape(PACKAGE + name)
                                          for name in {scoring, original, single}) + ")$"
                assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary],
                                                   env=env, text=True)
                for name in {original, single}:
                    frame_size(assembly, scoring, name)
                calls = symbol_body(assembly, single, PACKAGE).count("CALL runtime.mapaccess")
                fallback = frame_size(assembly, original)
                frames[arm] = root, callback, fallback, fallback if arm == "primary" else single_score_frame(assembly)
                print(arm, "frames", frames[arm], "single map calls", calls, flush=True)
                if calls != int(arm == "primary"):
                    raise RuntimeError("unexpected single score map lookup")

            paired_binaries(*ranked[key], parity_only=True, inspect_binary=inspect_score)
            if not fits(frames["primary"], frames[FTS112SCORE.candidate]):
                raise RuntimeError("single score frame growth")
        elif key == "fts031rank":
            def inspect_frequency(arm, binary, env):
                inspect_ranked(arm, binary, env)
                helper = "tokenPostingsUniqueTokenFrequencies" if arm == "primary" else "rankedQueryFrequencies"
                selector = "^" + re.escape(PACKAGE) + "(" + re.escape(RANKED) + "|" + helper + ")$"
                assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary],
                                                   env=env, text=True)
                frames[arm] = frame_size(assembly, RANKED, helper), frame_size(assembly, helper)
                print(f"{arm} frequency frames={frames[arm]}", flush=True)

            paired_binaries(*ranked[key], parity_only=True, inspect_binary=inspect_frequency)
            if not fits(frames["primary"], frames[FTS031RANK.candidate]):
                raise RuntimeError("ranked frequency frame growth")
        else:
            paired_binaries(*ranked[key], parity_only=True, inspect_binary=inspect_ranked)
        return
    paired_binaries(RPD197, bloom_restore_overlay, parity_only=True, inspect_binary=inspect)
    print("frame decision:", "pass" if fits(frames["primary"], frames["reuse"]) else "reject")


if __name__ == "__main__":
    main()
