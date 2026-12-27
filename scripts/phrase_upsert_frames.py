"""Compare a private sort buffer with CH-U13's current phrase upsert."""

import argparse
from dataclasses import replace
import hashlib
import os
from pathlib import Path
import re
import subprocess

from bloom_restore_frames import PACKAGE, compare_query_memory, frame_size, symbol_body
from fts073_controls import FTS149, Protocol, paired_binaries, write_position_overlay


SPEC = Protocol(
    "BenchmarkCHU13Scratch", ("eight", "nine", "sixteen", "seventeen", "unchanged", "long", "base", "ranked"),
    Path("recovery-artifacts/chu13scratch-001/controls.jsonl"), "Test",
    FTS149.required + ("FTS198PhraseOrder", "CHU13ScratchCorpus"),
    package=FTS149.package, parity_prefix="CHU13Scratch/", candidate="scratch",
    test_pattern="^Test(CHU13Scratch|CHU13PhrasePostingsIndex|CH025TokenPostingsIndex|CHU48RankedTokenPostingsIndex|FTS149|FTS198)")


PACKED = replace(SPEC, candidate="packed", pairs=8, duration="200ms", wait_after_build=True,
                 receipt=Path("recovery-artifacts/chu13packed-001/controls.jsonl"),
                 required=SPEC.required + ("CHU13PackedBoundaries",),
                 test_pattern=SPEC.test_pattern.replace("CHU13Scratch", "CHU13Scratch|CHU13Packed"))


STAGED = replace(PACKED, candidate="staged",
                 receipt=Path("recovery-artifacts/chu13staged-001/controls.jsonl"))
TAIL = replace(PACKED, candidate="tail", quiet_core=True, core_intervals=12, duration="fixed",
               required=PACKED.required + ("CHU13Lifecycle",),
               test_pattern=PACKED.test_pattern.replace("CHU13Packed", "CHU13Packed|CHU13Lifecycle"),
               iterations=(131072, 131072, 131072, 131072, 524288, 16384, 524288, 524288),
               receipt=Path("recovery-artifacts/chu13tail-001/controls.jsonl"))


WIDTH = replace(TAIL, candidate="width", receipt=Path("recovery-artifacts/chu13width-001/controls.jsonl"),
                required=TAIL.required + ("CHU13Width", "CHU13Replay"),
                test_pattern=TAIL.test_pattern.replace("CHU13Scratch", "CHU13Scratch|CHU13Width|CHU13Replay"))


QUERY_CASES = ("pair", "fit", "spill", "sixteen", "seventeen", "long", "wide")
QUERY = replace(WIDTH, candidate="queryBound", receipt=Path("recovery-artifacts/chu13query-002/controls.jsonl"),
                benchmark="BenchmarkCHU13QueryPlan", duration="200ms", iterations=(),
                cells=tuple(api + c for api in ("append", "visit") for c in QUERY_CASES),
                parity_prefix="CHU13QueryPlan/",
                required=WIDTH.required + ("CHU13QueryBytes",) + tuple("CHU13QueryBytes/" + c for c in QUERY_CASES)
                + tuple("CHU13Scratch/" + c for c in WIDTH.cells),
                test_pattern=WIDTH.test_pattern.replace("CHU13Width", "CHU13Width|CHU13QueryBytes|CHU13QueryPlan"))


MISS_CASES = ("empty", "singleMiss", "eight", "nine", "first", "second", "last", "noPair", "one", "two", "long")
MISS = replace(WIDTH, candidate="firstID", receipt=Path("recovery-artifacts/chu13miss-002/controls.jsonl"),
               benchmark="BenchmarkCHU13MissPlan", iterations=(), duration="200ms",
               cells=tuple(api + c for api in ("append", "visit") for c in MISS_CASES),
               parity_prefix="CHU13MissPlan/",
               required=WIDTH.required + tuple("CHU13Miss/" + c for c in MISS_CASES)
               + tuple("CHU13Scratch/" + c for c in WIDTH.cells),
               test_pattern=WIDTH.test_pattern.replace("CHU13Width", "CHU13Width|CHU13Miss"))


READ_TOKENS = replace(MISS, candidate="readTokens", receipt=Path("recovery-artifacts/chu13tokens-001/controls.jsonl"),
                      required=MISS.required + ("CHU13ReadTokens",),
                      test_pattern=MISS.test_pattern.replace("CHU13Miss", "CHU13Miss|CHU13ReadTokens"))


EDGE_EXTRA = tuple(api + case for api in ("append", "visit", "fresh")
                   for case in ("cut63", "cut64", "cut65", "corpus", "normalized"))
EDGES = replace(READ_TOKENS, candidate="edges", receipt=Path("recovery-artifacts/chu13edges-001/controls.jsonl"),
                benchmark="BenchmarkCHU13EdgePlan", cells=(*MISS.cells, *EDGE_EXTRA), parity_prefix="CHU13EdgePlan/",
                required=READ_TOKENS.required + ("CHU13Edges", "CHU13ReadCorpus"),
                test_pattern=READ_TOKENS.test_pattern.replace("CHU13Miss", "CHU13Miss|CHU13Edge|CHU13ReadCorpus"))


RESULT = replace(EDGES, candidate="collect", receipt=Path("recovery-artifacts/chu13result-001/controls.jsonl"),
                 required=EDGES.required + ("CHU13ResultStorage",),
                 test_pattern=EDGES.test_pattern.replace("CHU13Edge", "CHU13Edge|CHU13ResultStorage"))


def result_overlay(tmp):
    source, raw = miss_inputs()
    check_edge_fixture(source)
    fixture = source.with_name("chu13_result_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "333be60d6fd8ca99bed19c2f0173a73f3abe9802ecd8e6110f8cd7c1135695fb":
        raise RuntimeError("review CP4580 result storage")
    old = """index.visitPhraseCandidatesLocked(candidate, termIDs, phraseBytes, func(row uint32) bool {
		dst = append(dst, row)"""
    new = """state := index.phrase
	visitTokenPostingRows(candidate, func(row uint32) bool {
		if sequence, ok := state.sequences[row]; ok && containsEncodedTokenPhrase(sequence, phraseBytes) {
			dst = append(dst, row)
		}"""
    text = raw.decode()
    if text.count(old) != 1:
        raise ValueError("review phrase collection")
    return write_position_overlay(tmp, source, text.replace(old, new))


def result_frames(assembly, arm):
    name = WIDTH_CALLERS[1]
    callback = frame_size(assembly, name + ".func1")
    if arm == "primary":
        visitor = frame_size(assembly, QUERY_VISITOR, "visitTokenPostingRows")
        wrapper = frame_size(assembly, QUERY_VISITOR + ".func1")
        return frame_size(assembly, name, QUERY_VISITOR), visitor + wrapper + callback
    return frame_size(assembly, name, "visitTokenPostingRows"), callback


def check_edge_fixture(source):
    fixture = source.with_name("chu13_edges_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "938f18e1537400640514cee4c35f06d5452ef1a593b9323c9e6381dca7976bb2":
        raise RuntimeError("review CP4579 boundary cases")


def edge_overlay(tmp):
    source, text = read_token_inputs()
    check_edge_fixture(source)
    text = text.replace('"strings"', '"strings"\n\t"math/bits"')
    text = text.replace("tokens := tokenPostingsOrderedTokens(query)", """var tokens []string
	if len(query) <= 64 {
		tokens = tokenPostingsEdges(query)
	} else {
		tokens = tokenPostingsOrderedTokens(query)
	}""")
    return write_position_overlay(tmp, source, text + """
func tokenPostingsEdges(text string) []string {
	var edges uint64
	inside := false
	for offset, r := range text {
		word := isTokenPostingsRune(r)
		if word != inside {
			edges |= uint64(1) << offset
			inside = word
		}
	}
	tokens := make([]string, (bits.OnesCount64(edges)+1)/2)
	for i := range tokens {
		start := bits.TrailingZeros64(edges)
		edges &= edges - 1
		// TrailingZeros64(0) is 64 for a final unterminated word.
		end := min(len(text), bits.TrailingZeros64(edges))
		edges &= edges - 1
		tokens[i] = strings.ToLower(text[start:end])
	}
	return tokens
}
""")


def edge_frames(assembly, caller):
    helpers = ("tokenPostingsOrderedTokens", "tokenPostingsEdges")
    for helper in helpers:
        size = frame_size(assembly, caller, helper)
    return size, max(frame_size(assembly, helper) for helper in helpers)


def read_token_inputs():
    source, raw = miss_inputs()
    fixture = source.with_name("chu13_read_tokens_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "43b2794e53fd18e606bd9949caf62bd3c42f3b10a24d18eb3e3315011bbcf318":
        raise RuntimeError("review CP4577 read token tests")
    text = raw.decode().replace('"encoding/binary"', '"encoding/binary"\n\t"strings"')
    if text.count("tokenPostingsOrderedTokens(query)") != 2:
        raise ValueError("missing phrase query tokenizers")
    return source, text


def read_tokens_overlay(tmp):
    source, text = read_token_inputs()
    text = text.replace("tokenPostingsOrderedTokens(query)", "tokenPostingsPhraseWords(query)")
    return write_position_overlay(tmp, source, text + phrase_words(False))


def miss_inputs():
    source = inputs()[0].with_name("ch_u13_phrase_postings_index.go")
    raw = source.read_bytes()
    fixture = source.with_name("chu13_miss_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "80207575a8f214114244efa56a2b70cbb6516d7eb2c29fc40b150b4e6d214816"
            or hashlib.sha256(fixture).hexdigest() != "e91851528b7feb379f1fd5bfac3b4131005c41d2ffc17662e4f398ed99fa3a6c"):
        raise RuntimeError("review CP4576 phrase misses")
    return source, raw


def miss_overlay(tmp):
    source, raw = miss_inputs()
    start = raw.decode().index("termIDs := make([]uint32, len(tokens))")
    end = raw.decode().index("return termIDs, true", start)
    text = raw.decode()[:start] + """if len(tokens) == 0 {
		return []uint32{}, true
	}
	first, ok := index.termIDs[tokens[0]]
	if !ok {
		return nil, false
	}
	termIDs := make([]uint32, len(tokens))
	termIDs[0] = first
	for i := 1; i < len(tokens); i++ {
		id, ok := index.termIDs[tokens[i]]
		if !ok {
			return nil, false
		}
		termIDs[i] = id
	}
	""" + raw.decode()[end:]
    return write_position_overlay(tmp, source, text)


def query_overlay(tmp):
    source = inputs()[0].with_name("ch_u13_phrase_postings_index.go")
    raw = source.read_bytes()
    fixture = source.with_name("chu13_query_bytes_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "80207575a8f214114244efa56a2b70cbb6516d7eb2c29fc40b150b4e6d214816"
            or hashlib.sha256(fixture).hexdigest() != "2627e2cc5a362a4005bdc4207cc0ec38a53159da63499a6226e7216c8f8b41d7"):
        raise RuntimeError("review CP4574 phrase query inputs")
    text = raw.decode()
    encode = """phraseBytes := make([]byte, 0, 16)
	// Eight IDs of at most two bytes each cannot spill this buffer.
	if len(termIDs) > 8 || len(index.terms) > 1<<14 {
		phraseBytes = make([]byte, 0, len(termIDs))
	}
	for _, id := range termIDs {
		phraseBytes = binary.AppendUvarint(phraseBytes, uint64(id))
	}"""
    for old, new in (
        ("phraseBytes := encodeTokenPhrase(termIDs)", encode),
        ("candidate, termIDs, phraseBytes, func", "candidate, phraseBytes, func"),
        ("return index.visitPhraseCandidatesLocked(candidate, termIDs, encodeTokenPhrase(termIDs), visit)",
         encode + "\n\treturn index.visitPhraseCandidatesLocked(candidate, phraseBytes, visit)"),
        ("candidate RoaringBitmap, termIDs []uint32, phraseBytes", "candidate RoaringBitmap, phraseBytes"),
    ):
        if text.count(old) != 1:
            raise ValueError("review phrase query encoder")
        text = text.replace(old, new)
    return write_position_overlay(tmp, source, text)


def width_overlay(tmp):
    source = inputs()[0].with_name("ch_u13_phrase_postings_index.go")
    raw = source.read_bytes()
    fixture = source.with_name("chu13_width_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "80207575a8f214114244efa56a2b70cbb6516d7eb2c29fc40b150b4e6d214816"
            or hashlib.sha256(fixture).hexdigest() != "e9c496c4e860a0f6cb3c7bb8d601ae8bddef9609ce610689a5d2543f126fb6eb"):
        raise RuntimeError("review CP4572 phrase widths")
    text = raw.decode().replace('"encoding/binary"', '"encoding/binary"\n\t"math/bits"')
    old = "encoded := make([]byte, 0, len(sequence))"
    if text.count(old) != 1:
        raise ValueError("missing phrase capacity")
    return write_position_overlay(tmp, source, text.replace(old, """size := len(sequence)
	if size <= int(^uint(0)>>1)/binary.MaxVarintLen32 {
		for _, id := range sequence {
			size += (bits.Len32(id|1) - 1) / 7
		}
	}
	encoded := make([]byte, 0, size)"""))


def inputs():
    source = Path("hat/hatDataStructure/ch025_token_postings_index.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("chu13_scratch_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "324ba0eef678dedbf6ce1976e1c32e9086f652a1d2b8855a1aac3d72e00ca462"
            or hashlib.sha256(fixture).hexdigest() != "273a9bdfea6b99d3f555e9d83ada0ac640c2a3f2c2c55bf46472b45d2dce39a4"):
        raise RuntimeError("review phrase scratch inputs against CP4402")
    return source, raw


def phrase_source(replacement="orderedTokens, tokens = tokenPostingsPhraseTokens(text)"):
    source, raw = inputs()
    fixture = source.with_name("chu13_packed_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "30502bec0068f8473f23523cb72cd3c83b6d38968c21f8091c0bbc0cc4e856d1":
        raise RuntimeError("review packed token boundaries against CP4403")
    old = ("orderedTokens = tokenPostingsOrderedTokens(text)\n"
           "\t\ttokens = tokenPostingsUniqueTokens(append([]string(nil), orderedTokens...))")
    if raw.count(old.encode()) != 1:
        raise RuntimeError("missing phrase-only tokenizer")
    text = raw.decode().replace(old, replacement)
    return source, text


def tail_overlay(tmp):
    source, text = phrase_source("""orderedTokens = tokenPostingsPhraseWords(text)
		tokens = tokenPostingsUniqueTokens(append(orderedTokens[len(orderedTokens):], orderedTokens...))""")
    fixture = source.with_name("chu13_lifecycle_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "6c3f6669ae029ed6e95b5441664a343d4697d1a4d0b4c91956f321b66b40d103":
        raise RuntimeError("review phrase lifecycle coverage against CP4435")
    return write_position_overlay(tmp, source, text + phrase_words(True))


def phrase_words(sort_space):
    reservation = """
	if n > int(^uint(0)>>1)/2 {
		return tokenPostingsOrderedTokens(text)
	}
	tokens := make([]string, n, 2*n)""" if sort_space else "\n\ttokens := make([]string, n)"
    return """
func tokenPostingsPhraseWords(text string) []string {
	n := 0
	inside := false
	for _, r := range text {
		word := isTokenPostingsRune(r)
		if word && !inside {
			n++
		}
		inside = word
	}""" + reservation + """
	start, i := -1, 0
	for offset, r := range text {
		if isTokenPostingsRune(r) {
			if start < 0 {
				start = offset
			}
		} else if start >= 0 {
			tokens[i] = strings.ToLower(text[start:offset])
			i++
			start = -1
		}
	}
	if start >= 0 {
		tokens[i] = strings.ToLower(text[start:])
	}
	return tokens
}
"""


def staged_overlay(tmp):
    source, text = phrase_source()
    return write_position_overlay(tmp, source, text + """
func tokenPostingsPhraseTokens(text string) ([]string, []string) {
	var first [8]string
	var ordered []string
	n := 0
	for word := range strings.FieldsFuncSeq(text, func(r rune) bool { return !isTokenPostingsRune(r) }) {
		word = strings.ToLower(word)
		if n < len(first) {
			first[n] = word
		} else {
			if n == len(first) {
				ordered = make([]string, n, 2*n)
				copy(ordered, first[:])
			}
			ordered = append(ordered, word)
		}
		n++
	}
	if n > len(first) {
		return ordered, tokenPostingsUniqueTokens(append([]string(nil), ordered...))
	}
	both := make([]string, 2*n)
	copy(both[:n], first[:n])
	copy(both[n:], first[:n])
	return both[:n:n], tokenPostingsUniqueTokens(both[n:])
}
""")


def packed_overlay(tmp):
    source, text = phrase_source()
    return write_position_overlay(tmp, source, text + """
func tokenPostingsPhraseTokens(text string) ([]string, []string) {
	split := func(r rune) bool { return !isTokenPostingsRune(r) }
	n := 0
	for range strings.FieldsFuncSeq(text, split) {
		n++
	}
	if n > int(^uint(0)>>1)/2 {
		ordered := tokenPostingsOrderedTokens(text)
		return ordered, tokenPostingsUniqueTokens(append([]string(nil), ordered...))
	}
	both := make([]string, 2*n)
	ordered, work := both[:0:n], both[n:]
	for word := range strings.FieldsFuncSeq(text, split) {
		ordered = append(ordered, strings.ToLower(word))
	}
	copy(work, ordered)
	return ordered, tokenPostingsUniqueTokens(work)
}
""")


def overlay(tmp):
    source, raw = inputs()
    old = "tokens = tokenPostingsUniqueTokens(append([]string(nil), orderedTokens...))"
    new = """var scratch [16]string
		var work []string
		if len(orderedTokens) <= len(scratch) {
			work = scratch[:0]
		}
		tokens = tokenPostingsUniqueTokens(append(work, orderedTokens...))"""
    if raw.count(old.encode()) != 1:
        raise RuntimeError("missing phrase-only copy")
    return write_position_overlay(tmp, source, raw.decode().replace(old, new))


UPSERT = "(*TokenPostingsIndex).Upsert"


def tokenizer(arm):
    if arm in ("primary", SPEC.candidate):
        return "tokenPostingsOrderedTokens"
    if arm in (PACKED.candidate, STAGED.candidate):
        return "tokenPostingsPhraseTokens"
    if arm == TAIL.candidate:
        return "tokenPostingsPhraseWords"
    raise ValueError(f"unknown phrase build: {arm}")


def phrase_frames(assembly, arm):
    helper = tokenizer(arm)
    return frame_size(assembly, UPSERT, helper), frame_size(assembly, helper)


WIDTH_CALLERS = (UPSERT, "(*TokenPostingsIndex).appendPhraseMatchesLocked",
                 "(*TokenPostingsIndex).visitPhraseMatchesLocked")
QUERY_VISITOR = "(*TokenPostingsIndex).visitPhraseCandidatesLocked"
READERS = ("(*TokenPostingsIndex).MatchPhraseInto", "(*TokenPostingsIndex).VisitPhrase")
LOOKUP = "(*TokenPostingsIndex).lookupPhraseTermIDsLocked"


def lookup_frames(assembly, caller, arm="primary"):
    section = symbol_body(assembly, caller, PACKAGE)
    if "CALL " + PACKAGE + LOOKUP + "(SB)" in section:
        return frame_size(assembly, caller), frame_size(assembly, LOOKUP)
    line = 125 if arm == "primary" else 126
    if not re.search(rf"ch_u13_phrase_postings_index\.go:{line}\s", section):
        raise ValueError(f"missing phrase lookup in {caller}")
    return frame_size(assembly, caller), 0


def query_frames(assembly, caller):
    return frame_size(assembly, caller, QUERY_VISITOR), frame_size(assembly, QUERY_VISITOR)


def width_frames(assembly, caller=UPSERT, arm="primary"):
    section = symbol_body(assembly, caller, PACKAGE)
    if "CALL " + PACKAGE + "encodeTokenPhrase(SB)" in section:
        return frame_size(assembly, caller), frame_size(assembly, "encodeTokenPhrase")
    # The pinned primary appends at line 275. The overlay adds seven lines.
    line = 275 if arm == "primary" else 282
    sites = set(re.findall(r"ch_u13_phrase_postings_index\.go:(\d+)\s", section))
    if str(line) not in sites:
        raise ValueError(f"no phrase encoder call or inline append in {caller}, sites={sorted(sites)}")
    return frame_size(assembly, caller), 0


def phrase_fits(primary, candidate):
    return candidate[0] <= primary[0] and sum(candidate) <= sum(primary)


def memory_sample(output, cell):
    lines = [line for line in output.splitlines() if "CHU13-memory " in line]
    match = re.fullmatch(rf".*CHU13-memory {re.escape(cell)} allocated=(\d+) held=(\d+) released=0",
                         lines[0]) if len(lines) == 1 else None
    if not match:
        raise ValueError("missing, duplicate or retained update sample")
    allocated, held = map(int, match.groups())
    if not allocated or held > allocated:
        raise ValueError("invalid update bytes")
    return allocated, held


def memory_fits(cell, primary, tail):
    if cell in ("base", "ranked"):
        return primary == tail
    return tail[0] <= primary[0] and tail[1] <= primary[1]


def compare_memory():
    samples = {}

    def inspect(arm, binary, env):
        settings = dict(env, GODEBUG="memprofilerate=1", GOMAXPROCS="1", CHU13_PROFILE="updates")
        for cell in TAIL.cells:
            output = subprocess.check_output(
                [binary, "-test.v", "-test.cpu=1", "-test.run=^TestCHU13Memory$/^" + cell + "$"],
                cwd=binary.parent, env=settings, text=True, stderr=subprocess.STDOUT)
            sample = memory_sample(output, cell)
            print(arm, cell, "allocated/held", *sample, flush=True)
            samples[arm, cell] = sample

    paired_binaries(TAIL, tail_overlay, parity_only=True, inspect_binary=inspect)
    failed = [cell for cell in TAIL.cells
              if not memory_fits(cell, samples["primary", cell], samples[TAIL.candidate, cell])]
    if failed:
        raise RuntimeError(f"update memory gate failed: {failed}")


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--packed", choices=("frames", "race", "paired"))
    group.add_argument("--staged", choices=("frames", "race"))
    group.add_argument("--width", choices=("frames",))
    group.add_argument("--miss", choices=("frames", "race", "memory", "paired"))
    group.add_argument("--read-tokens", choices=("frames", "race", "memory", "paired"))
    group.add_argument("--edges", choices=("frames", "race", "memory", "extra-memory", "paired"))
    group.add_argument("--result", choices=("frames", "race", "memory", "extra-memory", "paired"))
    group.add_argument("--query", choices=("frames", "race", "memory", "paired"))
    group.add_argument("--tail", choices=("frames", "race", "paired", "memory"))
    args = parser.parse_args()
    spec, build = (PACKED, packed_overlay) if args.packed else (SPEC, overlay)
    if args.staged:
        spec, build = STAGED, staged_overlay
    if args.tail:
        spec, build = TAIL, tail_overlay
    if args.width:
        spec, build = WIDTH, width_overlay
    if args.query:
        spec, build = QUERY, query_overlay
    if args.miss:
        spec, build = MISS, miss_overlay
    if args.read_tokens:
        spec, build = READ_TOKENS, read_tokens_overlay
    if args.edges:
        spec, build = EDGES, edge_overlay
    if args.result:
        spec, build = RESULT, result_overlay
    mode = args.result or args.edges or args.read_tokens or args.miss or args.query or args.width or args.tail or args.staged or args.packed
    if (args.edges or args.result) and mode in ("memory", "extra-memory"):
        extra = mode == "extra-memory"
        compare_query_memory(replace(spec, cells=EDGE_EXTRA if extra else MISS.cells), build, "edge" if extra else "miss")
        return
    if mode == "memory":
        if args.miss or args.read_tokens:
            compare_query_memory(spec, build, "miss")
            return
        if args.query:
            compare_query_memory(spec, build, "phrase")
            return
        compare_memory()
        return
    if mode == "paired":
        if spec in (TAIL, QUERY, MISS, READ_TOKENS, EDGES, RESULT):
            raise SystemExit(0 if paired_binaries(spec, build) else 1)
        raise SystemExit("packed timing closed by CP4424 and CP4430")
    if mode == "race":
        ok = paired_binaries(spec, build, parity_only=True, race=True)
        raise SystemExit(0 if ok else 1)
    frames = {}

    def inspect(arm, binary, env):
        if args.result:
            name = WIDTH_CALLERS[1]
            symbols = (name, name + ".func1", QUERY_VISITOR, QUERY_VISITOR + ".func1")
        elif args.edges:
            helper, callers = "tokenPostingsOrderedTokens", READERS
        elif args.read_tokens:
            helper, callers = ("tokenPostingsOrderedTokens" if arm == "primary" else "tokenPostingsPhraseWords"), READERS
        elif args.miss:
            helper, callers = LOOKUP, READERS
        elif args.query:
            helper, callers = QUERY_VISITOR, WIDTH_CALLERS[1:]
        elif args.width:
            helper, callers = "encodeTokenPhrase", WIDTH_CALLERS
        else:
            helper, callers = tokenizer(arm), (UPSERT,)
        if not args.result:
            symbols = (*callers, helper, "tokenPostingsEdges") if args.edges else (*callers, helper)
        selector = "^" + re.escape(PACKAGE) + "(" + "|".join(map(re.escape, symbols)) + ")$"
        assembly = subprocess.check_output(["go", "tool", "objdump", "-s", selector, binary], env=env, text=True)
        if args.result:
            frames[arm] = result_frames(assembly, arm)
            print(arm, "collector and callback frames", frames[arm], flush=True)
            return
        if args.width or args.query or args.miss or args.read_tokens or args.edges:
            if args.edges and arm != "primary":
                frames[arm] = {name: edge_frames(assembly, name) for name in callers}
                print(arm, "short helper", frame_size(assembly, "tokenPostingsEdges"), flush=True)
            elif args.read_tokens or args.edges:
                frames[arm] = {name: (frame_size(assembly, name, helper), frame_size(assembly, helper)) for name in callers}
            elif args.width:
                frames[arm] = {name: width_frames(assembly, name, arm) for name in callers}
            elif args.miss:
                frames[arm] = {name: lookup_frames(assembly, name, arm) for name in callers}
            else:
                frames[arm] = {name: query_frames(assembly, name) for name in callers}
            print(arm, frames[arm], flush=True)
            return
        caller, size = phrase_frames(assembly, arm)
        print(f"{arm} Upsert frame={caller}", flush=True)
        print(f"{arm} {helper} frame={size} combined={caller+size}", flush=True)
        frames[arm] = caller, size

    paired_binaries(spec, build, parity_only=True, inspect_binary=inspect)
    if args.width or args.query or args.miss or args.read_tokens or args.edges:
        fits = all(phrase_fits(pair, frames[spec.candidate][name]) for name, pair in frames["primary"].items())
        print("frame decision:", "pass" if fits else "reject")
        return
    print("frame decision:", "pass" if phrase_fits(frames["primary"], frames[spec.candidate]) else "reject")


if __name__ == "__main__":
    main()
