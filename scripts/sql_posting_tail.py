"""Compare independent SQL text and position index trials against primary."""
import argparse
from functools import partial
import hashlib
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time

from fts073_controls import (SQL_COMPOSITE, SQL_CONSUME, SQL_PARTS, SQL_POSITION, SQL_POSITION_ROW,
                             SQL_POSTING, SQL_ROW, SQL_UNION,
                             check_sql_growth_timing, paired_binaries, write_position_overlay)

PACKAGE = "hatrie_cache/hat/hatCache."
UNION = "(*HatTrie).resolveSQLTextProximityUnionSource"
REFRESH = "refreshSQLJSONTextIndexSourceRows"
POSITIONS = "ensureSQLJSONTextPositions"
GROWTH_RUNTIME = ("runtime.growslice", "runtime.mallocgc")


def posting_growth(assembly, callers):
    """Return only frames linked by direct calls through the posting allocator."""
    from bloom_restore_frames import frame_size
    path = [PACKAGE + name for name in callers] + list(GROWTH_RUNTIME)
    return tuple(frame_size(assembly, name, callee, package="")
                 for name, callee in zip(path, [*path[1:], None], strict=True))


def growth_bytes(frames):
    return sum(frames) + 8 * (len(frames) - 1)


def report_growth(arm, assembly, callers):
    growth = posting_growth(assembly, callers)
    print(arm, "posting growth", growth, "reserved", sum(growth),
          "including internal return addresses", growth_bytes(growth), flush=True)


def index_frames(assembly):
    from bloom_restore_frames import frame_size
    root = frame_size(assembly, UNION, REFRESH, package=PACKAGE)
    frame_size(assembly, UNION, POSITIONS, package=PACKAGE)
    return (root, frame_size(assembly, REFRESH, package=PACKAGE),
            frame_size(assembly, POSITIONS, package=PACKAGE))


def inspect_index(arm, binary, env):
    names = (PACKAGE + UNION, PACKAGE + REFRESH, PACKAGE + POSITIONS, *GROWTH_RUNTIME)
    selector = "^(" + "|".join(map(re.escape, names)) + ")$"
    assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary],
                                       env=env, text=True)
    root, refresh, positions = index_frames(assembly)
    report_growth(arm, assembly, (UNION,))
    print(f"{arm} union={root} refresh={refresh} positions={positions} "
          f"refresh_path={root+refresh} position_path={root+positions}", flush=True)


def row_frames(assembly, arm, *, positions=False):
    from bloom_restore_frames import frame_size
    caller = POSITIONS if positions else REFRESH
    if arm == "primary":
        helper = "hatrie_cache/hat/hatSql." + ("TextTokenPositions" if positions else "TextTokens")
    else:
        helper = PACKAGE + ("splitSQLPositionRow" if positions else "addSQLTextRow")
    return (frame_size(assembly, PACKAGE + caller, helper, package=""),
            frame_size(assembly, helper, package=""))


def inspect_row(arm, binary, env, *, positions=False):
    names = (PACKAGE + UNION, PACKAGE + REFRESH, PACKAGE + POSITIONS,
             PACKAGE + "splitSQLPositionRow", "hatrie_cache/hat/hatSql.TextTokenPositions",
             PACKAGE + "addSQLTextRow", "hatrie_cache/hat/hatSql.TextTokens", *GROWTH_RUNTIME)
    selector = "^(" + "|".join(map(re.escape, names)) + ")$"
    assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary],
                                       env=env, text=True)
    root, refresh, ensure = index_frames(assembly)
    caller, helper = row_frames(assembly, arm, positions=positions)
    path = (POSITIONS if positions else REFRESH,)
    if arm == SQL_ROW.candidate:
        path += ("addSQLTextRow",)
    report_growth(arm, assembly, path)
    print(f"{arm} union={root} refresh={refresh} positions={ensure} helper={helper} "
          f"ready={root+caller} cold={root+caller+helper}", flush=True)


def query_source(*, unicode_import=True):
    source = Path("hat/hatCache/sql_query.go").resolve()
    raw = source.read_bytes()
    if hashlib.sha256(raw).hexdigest() != "40ce9f4f54d7faf306527d14b12075e83b12ec7b5c721afbd0287520dddf9951":
        raise ValueError("review the changed SQL index source")
    text = raw.decode()
    if unicode_import:
        text = text.replace('\t"unsafe"', '\t"unicode"\n\t"unsafe"')
    return source, text


def composite_overlay(tmp):
    source, text = query_source(unicode_import=False)
    start = text.index("func refreshSQLJSONCompositeIndexSourceRows(")
    before = text.index("\tfor _, row := range rows {", start)
    after = text.index("\t\tfor fieldIndex, field := range index.fields {", before)
    loop = """	var values []interface{}
	if len(rows) != 0 {
		values = make([]interface{}, len(index.fields))
	}
	for _, row := range rows {
"""
    return write_position_overlay(tmp, source, text[:before] + loop + text[after:])


def parts_overlay(tmp):
    source, text = query_source(unicode_import=False)
    start = text.index("func refreshSQLJSONCompositeIndexSourceRows(")
    before = text.index("\tfor _, row := range rows {", start)
    at = text.index("\t\tif valueKey, ok := sqlJSONCompositeIndexValueKey(values);", before)
    end = text.index("\n\t}", at)
    reserve = """	var keys []string
	if len(rows) > 0 {
		keys = make([]string, len(index.fields))
	}
nextRow:
"""
    encode = r"""		for i, value := range values {
			key, ok := sqlIndexValueKey(value)
			if !ok {
				continue nextRow
			}
			keys[i] = key
		}
		valueKey := strings.Join(keys, "\x00")
		postings[valueKey] = append(postings[valueKey], row)"""
    begin = text.index("\tpostings := make(", start)
    finish = text.index("\tindex.sqlJSONIndexState =", end)
    body = text[begin:before] + reserve + text[before:at] + encode + text[end:finish]
    helper = "func buildSQLCompositePostings(fields []string, rows []SQLRow) map[string][]SQLRow {\n"
    helper += body.replace("index.fields", "fields") + "\treturn postings\n}\n\n"
    call = "\tpostings := buildSQLCompositePostings(index.fields, rows)\n"
    return write_position_overlay(tmp, source, text[:start] + helper + text[start:begin] + call + text[finish:])


def inspect_composite(arm, binary, env):
    from bloom_restore_frames import frame_size
    key = "sqlJSONCompositeIndexValueKey"
    refresh = "refreshSQLJSONCompositeIndexSourceRows"
    lookup = "(*HatTrie).ResolveSQLCompositeIndexedSource"
    builder = "buildSQLCompositePostings"
    names = [PACKAGE + name for name in (key, refresh, lookup, builder)]
    names.extend(GROWTH_RUNTIME)
    selector = "^(" + "|".join(map(re.escape, names)) + ")$"
    assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], env=env, text=True)
    size = frame_size(assembly, key, "sqlIndexValueKey", package=PACKAGE)
    fused = arm == "encodedBuilder"
    report_growth(arm, assembly, (refresh, builder) if fused else (refresh,))
    ready = frame_size(assembly, refresh, builder if fused else key, package=PACKAGE)
    extra = frame_size(assembly, builder, "sqlIndexValueKey", package=PACKAGE) if fused else size
    print(arm, "key", size, "ready", ready, "refresh path", ready + extra,
          "lookup path", size + frame_size(assembly, lookup, key, package=PACKAGE), flush=True)


def composite(mode, spec, build):
    if mode == "memory":
        return memory(build, "TestSQLCompositeScratchMemory",
                      tuple(cell for cell in spec.cells if cell != "reuse"))
    if mode == "paired":
        check_sql_growth_timing(spec)
        from sql_secondary_controls import require_fts205
        require_fts205()
        raise SystemExit(0 if paired_binaries(spec, build, parity_only=False) else 1)
    return paired_binaries(spec, build, parity_only=True, race=mode == "race",
                           inspect_binary=inspect_composite if mode == "frames" else None)


def row_overlay(tmp):
    source, text = query_source()
    start = text.index("\t\tfor _, token := range hatSql.TextTokens(text) {", text.index("func " + REFRESH))
    end = text.index("\n\t\t}", start) + len("\n\t\t}")
    text = text[:start] + "\t\taddSQLTextRow(tokens, text, rowIndex)" + text[end:]
    text += """
func addSQLTextRow(tokens map[string][]int, text string, row int) {
	for word := range strings.FieldsFuncSeq(strings.ToLower(text), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsNumber(r)
	}) {
		ids := tokens[word]
		if len(ids) == 0 || ids[len(ids)-1] != row {
			tokens[word] = append(ids, row)
		}
	}
}
"""
    return write_position_overlay(tmp, source, text)


def overlay(tmp):
    source, text = query_source()
    fixture = source.with_name("sql_text_posting_tail_test.go").read_text()
    loop = fixture.split("func sqlPostingTailTrial(", 1)[1].split("\n\treturn tokens\n", 1)[0]
    loop = loop[loop.index("\ttokens := make("):]
    if loop.count('row["body"]') != 1 or "strings.FieldsFuncSeq" not in loop:
        raise ValueError("review the posting-tail fixture")
    start = text.index("\ttokens := make(", text.index("func refreshSQLJSONTextIndexSourceRows("))
    end = text.index("\tindex.sqlJSONIndexState =", start)
    return write_position_overlay(tmp, source, text[:start] + loop.replace('row["body"]', 'row[field]') + "\n" + text[end:])


def phrase_source():
    source = Path("hat/hatCache/sql_text_phrase.go").resolve()
    raw = source.read_bytes()
    if hashlib.sha256(raw).hexdigest() != "b045e0b22ac0c9a987bd97bc6a712206371246678775c4388af6083ad2002546":
        raise ValueError("review changed phrase resolver")
    return source, raw.decode()


def consume_overlay(tmp):
    return union_overlay(tmp, consume=True)


def union_overlay(tmp, *, consume=False):
    source, text = phrase_source()
    text = text.replace('\t"sort"', '\t"math/bits"\n\t"sort"')
    text = text.replace("matched := make([]bool, len(index.rows))",
                        "matched := make([]uint64, (len(index.rows)+63)/64)")
    text = text.replace("matched[rowIndex] = true", "matched[rowIndex/64] |= 1 << (rowIndex%64)")
    start = text.index("\tfor rowIndex, rowMatched := range matched {")
    end = text.index("\treturn rows, true, nil", start)
    emit = """	for block, word := range matched {
		for word != 0 {
			rows = append(rows, index.rows[block*64+bits.TrailingZeros64(word)])
			word &= word - 1
		}
	}
"""
    if consume:
        emit = """	for block := range matched {
		for matched[block] != 0 {
			rows = append(rows, index.rows[block*64+bits.TrailingZeros64(matched[block])])
			matched[block] &= matched[block] - 1
		}
	}
"""
    return write_position_overlay(tmp, source, text[:start] + emit + text[end:])


def position_row_overlay(tmp):
    return position_overlay(tmp, separate=True)


def position_overlay(tmp, *, separate=False):
    source, text = phrase_source()
    text = text.replace('\t"sort"', '\t"sort"\n\t"strings"\n\t"unicode"')
    start = text.index("\t\tfor _, token := range hatSql.TextTokenPositions(text) {")
    end = text.index("\n\t\t}", start) + len("\n\t\t}")
    loop = """		var position uint32
		for token := range strings.FieldsFuncSeq(strings.ToLower(text), func(r rune) bool {
			return !unicode.IsLetter(r) && !unicode.IsNumber(r)
		}) {
			positions[token] = append(positions[token], sqlJSONTextPosition{row: uint32(rowIndex), position: position})
			position++
		}"""
    if separate:
        text += """
func splitSQLPositionRow(text string) []string {
	return strings.FieldsFunc(strings.ToLower(text), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsNumber(r)
	})
}
"""
        loop = """		for position, token := range splitSQLPositionRow(text) {
			positions[token] = append(positions[token], sqlJSONTextPosition{row: uint32(rowIndex), position: uint32(position)})
		}"""
    return write_position_overlay(tmp, source, text[:start] + loop + text[end:])


def race(build=overlay, required="TestSQLTextPostingTailRefresh"):
    with tempfile.TemporaryDirectory(prefix="sql-posting-tail-") as tmp:
        for arm, flags in (("primary", []), ("trial", [build(tmp)])):
            start = time.monotonic()
            try:
                result = subprocess.run(
                    ["go", "test", "-race", "-count=1", "-v", *flags, "-run",
                     "^TestSQL(Text|JSONText|JSONIndexConsistency)", "./hat/hatCache"],
                    env=dict(os.environ, TMPDIR=tmp, HATRIE_SQL_POSTING_TAIL="0"),
                    text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                print(result.stdout, flush=True)
                result.check_returncode()
                if f"--- PASS: {required} " not in result.stdout:
                    raise RuntimeError("missing refresh coverage")
            finally:
                print(arm, "seconds", round(time.monotonic() - start, 2), flush=True)


def parse_profile(output, test, shape):
    rows = re.findall(r"posting-memory (\w+) (\d+) (\d+) (\d+)$", output, re.MULTILINE)
    if (len(rows) != 1 or rows[0][0] != shape or rows[0][3] != "0"
            or output.count(f"--- PASS: {test} ") != 1):
        raise RuntimeError(f"{shape} invalid profile: {output}")
    return tuple(map(int, rows[0][1:3]))


def profile_sites(output, totals):
    sites = {}
    for line in output.splitlines():
        if "posting-site " not in line:
            continue
        key, allocated, held = line.split("posting-site ", 1)[1].split()
        if not 0 <= int(held) <= int(allocated):
            raise RuntimeError("invalid site bytes")
        a, h = sites.get(key, (0, 0))
        sites[key] = a + int(allocated), h + int(held)
    if not sites or tuple(map(sum, zip(*sites.values()))) != totals:
        raise RuntimeError("site totals differ from refresh profile")
    return sites


def profile_sample(binary, tmp, env, test, shape, profiles=None):
    result = subprocess.run(
        [binary, "-test.v", f"-test.run=^{test}$"], cwd=tmp,
        env=dict(env, SQL_POSTING_MEMORY=shape, GOMAXPROCS="1", GODEBUG="memprofilerate=1"),
        text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    if result.returncode:
        raise RuntimeError(result.stdout)
    totals = parse_profile(result.stdout, test, shape)
    if env.get("SQL_POSTING_CONTROL") == "1" and f"posting-controlled {shape}\n" not in result.stdout:
        raise RuntimeError("missing controlled refresh confirmation")
    if profiles is not None:
        profiles.append(profile_sites(result.stdout, totals))
    return totals


def retention_pairs(sample):
    rows = []
    held = []
    for order in ("AB", "BA") * 4:
        pair = {arm: sample() for arm in order}
        rows.append((order, pair["A"], pair["B"]))
        held.extend(value[1] for value in pair.values())
    return rows, max(held) - min(held)


def stable_profiles(rows, profiles):
    return (len(rows) == 8 and len(profiles) == 16
            and all(a == b == rows[0][1] for _, a, b in rows)
            and all(profile == profiles[0] for profile in profiles))


def calibrate_retention(attribute=False, controlled=False):
    with tempfile.TemporaryDirectory(prefix="sql-posting-tail-") as tmp:
        try:
            binary = Path(tmp) / "refresh.test"
            env = dict(os.environ, TMPDIR=tmp, GOTMPDIR=tmp, GOWORK="off", GOFLAGS="")
            start = time.monotonic()
            subprocess.run(["go", "test", "-mod=readonly", "-c", "-o", binary, "./hat/hatCache"],
                           check=True, env=env)
            digest = hashlib.sha256(binary.read_bytes()).hexdigest()
            print("build", round(time.monotonic() - start, 2), digest, flush=True)
            shapes = ["distinct"]
            env["SQL_POSTING_CONTROL"] = "1" if controlled else "0"
            if controlled:
                env.update(GOGC="off", GOMEMLIMIT="off")
                shapes.extend(("prefix", "reuse", "repeat", "mixed", "empty", "fold", "eight", "nine", "many"))
            env["SQL_POSTING_SITES"] = "1" if attribute or controlled else "0"
            for shape in shapes:
                started = time.monotonic()
                profiles = [] if attribute or controlled else None
                rows, spread = retention_pairs(partial(profile_sample, binary, tmp, env,
                                                        "TestSQLPostingTailMemory", shape, profiles))
                if hashlib.sha256(binary.read_bytes()).hexdigest() != digest:
                    raise RuntimeError("calibration binary changed")
                for order, a, b in rows:
                    print(order, *a, *b, b[1] - a[1])
                print("held range", spread, "stable", spread == 0)
                if profiles is None:
                    continue
                keys = sorted(set().union(*profiles))
                print("sites", len(keys), "in process order")
                for key in keys:
                    values = [profile.get(key, (0, 0)) for profile in profiles]
                    if len(set(values)) > 1:
                        print("varying", key, *(f"{a}/{h}" for a, h in values))
                if controlled:
                    stable = stable_profiles(rows, profiles)
                    print("control", shape, stable, round(time.monotonic() - started, 2), flush=True)
                    if not stable:
                        raise RuntimeError(f"unstable controlled profile: {shape}")
        finally:
            print("cleanup_preview", tmp, flush=True)


def memory(build=overlay, test="TestSQLPostingTailMemory",
           cases=("prefix", "repeat", "mixed", "empty", "distinct", "fold")):
    baseline = {}
    with tempfile.TemporaryDirectory(prefix="sql-posting-tail-") as tmp:
        binary = Path(tmp) / "refresh.test"
        env = dict(os.environ, TMPDIR=tmp)
        for arm in ("primary", "trial"):
            flags = [] if arm == "primary" else [build(tmp)]
            start = time.monotonic()
            subprocess.run(["go", "test", "-c", *flags, "-o", binary, "./hat/hatCache"],
                           check=True, env=env)
            print(arm, "build seconds", round(time.monotonic() - start, 2), flush=True)
            for shape in cases:
                sample = profile_sample(binary, tmp, env, test, shape)
                print(arm, shape, *sample, flush=True)
                if arm == "primary":
                    baseline[shape] = sample
                elif any(value > limit for value, limit in zip(sample, baseline[shape])):
                    raise RuntimeError(f"{shape} exceeded primary allocated or retained bytes")
            print(arm, "total seconds", round(time.monotonic() - start, 2), flush=True)


def main():
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--composite", choices=("frames", "memory", "race", "paired"))
    group.add_argument("--parts", choices=("frames", "memory", "race", "paired"))
    group.add_argument("--memory", action="store_true")
    group.add_argument("--calibrate-retention", action="store_true")
    group.add_argument("--attribute-retention", action="store_true")
    group.add_argument("--controlled-retention", action="store_true")
    plans = ("parity", "paired", "frames")
    group.add_argument("--position-row", choices=("memory", "race", *plans))
    group.add_argument("--row", choices=("memory", "race", *plans))
    group.add_argument("--union", choices=("memory", "race", *plans))
    group.add_argument("--consume", choices=("memory", "race", *plans))
    group.add_argument("--position", choices=("memory", "race", *plans))
    group.add_argument("--plan", choices=plans)
    args = parser.parse_args()
    if args.calibrate_retention or args.attribute_retention or args.controlled_retention:
        return calibrate_retention(args.attribute_retention, args.controlled_retention)
    if args.parts:
        return composite(args.parts, SQL_PARTS, parts_overlay)
    if args.composite:
        return composite(args.composite, SQL_COMPOSITE, composite_overlay)
    if args.position_row == "frames":
        return paired_binaries(SQL_POSITION_ROW, position_row_overlay, parity_only=True,
                               inspect_binary=partial(inspect_row, positions=True))
    if args.position_row == "race":
        return race(position_row_overlay, "TestSQLTextPositionStream")
    if args.position_row == "memory":
        return memory(position_row_overlay, "TestSQLPositionMemory")
    if args.row == "frames":
        return paired_binaries(SQL_ROW, row_overlay, parity_only=True, inspect_binary=inspect_row)
    if args.row == "race":
        return race(row_overlay)
    if args.row == "memory":
        return memory(row_overlay)
    mode = args.plan or args.position or args.union or args.row or args.position_row or args.consume
    if mode in plans:
        os.umask(0o077)
        if args.position_row:
            spec, build = SQL_POSITION_ROW, position_row_overlay
        elif args.row:
            spec, build = SQL_ROW, row_overlay
        elif args.consume:
            spec, build = SQL_CONSUME, consume_overlay
        elif args.union:
            spec, build = SQL_UNION, union_overlay
        elif args.position:
            spec, build = SQL_POSITION, position_overlay
        else:
            spec, build = SQL_POSTING, overlay
        if mode == "frames":
            return paired_binaries(spec, build, parity_only=True, inspect_binary=inspect_index)
        if mode == "paired":
            check_sql_growth_timing(spec)
            from sql_secondary_controls import require_fts205
            require_fts205()
        raise SystemExit(0 if paired_binaries(spec, build, parity_only=mode == "parity") else 1)
    union_build = consume_overlay if args.consume else union_overlay
    if (args.union or args.consume) == "memory":
        memory(union_build, "TestSQLPhraseUnionMemory", ("overlap", "sparse", "dense", "boundary", "miss"))
    elif (args.union or args.consume) == "race":
        race(union_build, "TestSQLTextPhraseUnionWords")
    elif args.position == "memory":
        memory(position_overlay, "TestSQLPositionMemory")
    elif args.position == "race":
        race(position_overlay, "TestSQLTextPositionStream")
    elif args.memory:
        memory()
    else:
        race()


if __name__ == "__main__":
    main()
