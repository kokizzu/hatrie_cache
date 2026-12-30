import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import bloom_restore_frames as frames
import fts073_controls as controls
import delta_history_frames as sql
import phrase_upsert_frames as phrase
import sql_posting_tail as posting


class RetentionTests(unittest.TestCase):
    def test_ranked_union_sites(self):
        rows = ("    profile.go:1: union-site pkg.(*roaringBitmapContainer).add objects=80 bytes=6400\n"
                "    profile.go:1: union-site pkg.insertRoaringContainer objects=8 bytes=512\n"
                "    profile.go:1: union-site  objects=32 bytes=1024\n")
        self.assertEqual(frames.ranked_union_bytes(rows, 7936), (6400, 512, 1024))
        self.assertEqual(frames.ranked_union_bytes(rows.splitlines()[-1], 1024), (0, 0, 1024))
        for bad in ("", rows + rows, rows.replace("6400", "6401"), rows.replace("80", "bad")):
            with self.assertRaises(ValueError):
                frames.ranked_union_bytes(bad, 7936)

    def test_controlled_profiles(self):
        base = {"x": (32, 16), "y": (32, 16)}
        rows, _ = posting.retention_pairs(lambda: (64, 32))
        self.assertTrue(posting.stable_profiles(rows, [base] * 16))
        for change in ({"x": (64, 32)}, {"x": (32, 32), "y": (32, 0)},
                       {"x": (48, 16), "y": (16, 16)}):
            self.assertFalse(posting.stable_profiles(rows, [base] * 15 + [change]))
        self.assertFalse(posting.stable_profiles(rows, [base] * 15))
        for sample in ((80, 32), (64, 48)):
            changed = rows[:-1] + [("BA", sample, (64, 32))]
            self.assertFalse(posting.stable_profiles(changed, [base] * 16))

    def test_profile_sites_reconcile(self):
        row = "posting-site append:1:2:16 32 16\n"
        output = row * 2 + "posting-site map:3:4:48 48 0\n"
        self.assertEqual(posting.profile_sites(output, (112, 32)),
                         {"append:1:2:16": (64, 32), "map:3:4:48": (48, 0)})
        for bad in ("", row, output + row, output.replace("32 16", "16 32")):
            with self.assertRaises(RuntimeError):
                posting.profile_sites(bad, (112, 32))

    def test_profile_requires_pass_and_release(self):
        good = "posting-memory distinct 100 32 0\n--- PASS: TestExample (0.01s)\n"
        self.assertEqual(posting.parse_profile(good, "TestExample", "distinct"), (100, 32))
        for bad in (good.replace("32 0", "32 1"), good * 2, good.replace("PASS", "SKIP"),
                    good.replace("distinct", "repeat"), good.replace("Example", "Other")):
            with self.assertRaises(RuntimeError):
                posting.parse_profile(bad, "TestExample", "distinct")

    def test_same_binary_pairs(self):
        for held, expected in (([32] * 16, 0), ([32, 48] * 8, 16), ([32] * 14 + [48] * 2, 16)):
            samples = iter((100, value) for value in held)
            rows, spread = posting.retention_pairs(lambda: next(samples))
            self.assertEqual(spread, expected)
            self.assertEqual([order for order, a, b in rows], ["AB", "BA"] * 4)
            self.assertEqual([b[1] - a[1] for order, a, b in rows],
                             [16, -16] * 4 if held[1] == 48 else [0] * 8)


class BloomFrameTests(unittest.TestCase):
    def test_subscription_clone_profile(self):
        sample = "subscription-memory large calls=8 allocated=4096 live=256"
        self.assertEqual(frames.subscription_sample(sample, "large"), (4096, 256))
        idle = sample.replace("large", "unrelated").replace("4096", "0")
        self.assertEqual(frames.subscription_sample(idle, "unrelated"), (0, 256))
        for bad in ("", sample + "\n" + sample, idle, sample.replace("4096", "0"),
                    sample.replace("calls=8", "calls=7"), sample.replace("256", "0")):
            with self.assertRaises(ValueError):
                frames.subscription_sample(bad, "large")

    def test_functional_cutoff_dispatch(self):
        def lookup(width, calls):
            return (f"TEXT {frames.PACKAGE}(*FunctionalIndex[go.shape.[{width}]uint8,go.shape.uint8]).LookupInto(SB) source.go\n"
                    + " CALL runtime.growslice(SB)\n" * calls)
        small = lookup(127, 4) + lookup(128, 4)
        frames.check_functional_cutoff(small + lookup(129, 1), True)
        frames.check_functional_cutoff(small + lookup(129, 4), False)
        for invalid in (small, small + lookup(129, 4), lookup(127, 4) + lookup(128, 1) + lookup(129, 1)):
            with self.assertRaises(ValueError):
                frames.check_functional_cutoff(invalid, True)

    def test_functional_indexed_overlay(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = frames.functional_lookup_overlay(tmp, indexed=True).removeprefix("-overlay=")
            files = json.loads(Path(config).read_text())["Replace"]
            source = Path("hat/hatDataStructure/functional_index.go").resolve()
            self.assertEqual(set(files), {str(source)})
            lookup = Path(files[str(source)]).read_text().split("// LookupIDs returns")[0]
            self.assertIn("dst = append(dst, index.entries[posting.first].value)", lookup)
            self.assertIn("dst = dst[:n]", lookup)
            self.assertIn("dst[1] = index.entries[posting.rest.first].value", lookup)
            self.assertIn("if unsafe.Sizeof(*new(T)) > 128 {", lookup)
            self.assertIn("for i := 2; i < len(dst); i++ {", lookup)
            self.assertIn("dst[i] = index.entries[posting.rest.rest[i-2]].value", lookup)
            self.assertEqual(lookup.count("dst = append("), 4)

    def test_functional_lookup_shapes(self):
        def symbol(shape):
            return ("TEXT " + frames.PACKAGE + "(*FunctionalIndex[go.shape." + shape +
                    ",go.shape.uint64]).LookupInto(SB) source.go\n"
                    " PUSHQ BP\n MOVQ SP, BP\n SUBQ $0x38, SP\n")
        sample = symbol("struct { id uint64 }") + symbol("struct { payload [160]uint8 }")
        self.assertEqual(list(frames.functional_frames(sample).values()), [64, 64])
        with self.assertRaises(ValueError):
            frames.functional_frames(symbol("uint64"))
        self.assertEqual(frames.query_bytes("functional-memory eight calls=8 allocated=0 live=0",
                                           "eight", "functional"), 0)
        with self.assertRaises(ValueError):
            frames.query_bytes("functional-memory fresh calls=8 allocated=0 live=0", "fresh", "functional")
        self.assertEqual(frames.query_bytes("functional-memory wide-eight calls=8 allocated=0 live=0",
                                           "wide-eight", "functional"), 0)
        with self.assertRaises(ValueError):
            frames.query_bytes("functional-memory wide-short calls=8 allocated=0 live=0",
                               "wide-short", "functional")

    def test_compact_heap_covers_encoder_only_and_width_trials(self):
        stores = sql.RPD204COMPACT
        rows = [f"compact-heap encode{cell} wire=1032 bytes=1152" for cell in stores.cells]
        with self.assertRaises(ValueError):
            sql.compact_bytes(stores, "")
        self.assertEqual(len(sql.compact_bytes(stores, "\n".join(rows))), 12)
        self.assertEqual(sql.COMPACT_PROFILES[stores.benchmark], "compact")
        for spec in (sql.RPD203, sql.RPD197PLAN, sql.RPD147SIZE, sql.FTS167WIDTH, sql.FTS207COUNT):
            self.assertEqual(sql.COMPACT_PROFILES[spec.benchmark], "width")
            self.assertEqual(spec.cells, sql.RPD203.cells)
        self.assertNotIn(sql.RPD204INLINE.benchmark, sql.COMPACT_PROFILES)

    def test_suppression_heap_requires_all_cases_and_equal_arms(self):
        spec = sql.FTS207BOUND
        rows = [f"compact-heap {c} wire=1032 bytes=1152" for c in spec.cells if c.startswith("encode")]
        expected = sql.compact_bytes(spec, "\n".join(rows))
        self.assertEqual(expected["encodetie"], (1032, 1152))
        for invalid in (rows[:-1], rows + rows[:1], [r.replace("1152", "1024") for r in rows],
                        [r.replace("1152", "1280") for r in rows]):
            with self.assertRaises(ValueError):
                sql.compact_bytes(spec, "\n".join(invalid), expected)

    def test_tail_snapshot_overlay(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = frames.tail_snapshot_overlay(tmp).removeprefix("-overlay=")
            files = json.loads(Path(config).read_text())["Replace"]
            root = Path("hat/hatCache").resolve()
            source = root / "journal_wire.go"
            helper = root / "rpd101_tail.go"
            codec = root / "journal_format.go"
            self.assertEqual(set(files), {str(source), str(helper), str(codec)})
            expected = codec.read_text().replace("Fields(writer, entry.Request,", "Fields(writer, &entry.Request,")
            signature = "writeCommandJournalRequestDirectBinaryFields(writer *binaryFieldWriter, request "
            expected = expected.replace(signature + "CacheCommandRequest", signature + "*CacheCommandRequest")
            self.assertEqual(Path(files[str(codec)]).read_text(), expected)
            call = "\tinitialCapacity = rpd101Capacity(&tail, initialCapacity)\n"
            body = Path(files[str(source)]).read_text()
            self.assertEqual(body.count(call), 1)
            expected = source.read_text().replace("for _, record := range tail.Entries {",
                                                  "for i := range tail.Entries {\n\t\trecord := tail.Entries[i]")
            self.assertEqual(body.replace(call, ""), expected.replace("Fields(&writer, record.Request,",
                                                                     "Fields(&writer, &record.Request,"))
            expected = (root / "testdata" / helper.name).read_text()
            self.assertEqual(Path(files[str(helper)]).read_text(),
                             expected.replace("tail CommandJournalTail", "tail *CommandJournalTail"))

    def test_tail_response_profile(self):
        sample = "tail-memory one 3103 3200 3200 0\n--- PASS: TestRPD101Memory (0.02s)\n"
        self.assertEqual(frames.tail_sample(sample, "one"), (3103, 3200, 3200))
        for bad in (sample * 2, sample.replace("one", "empty"), sample.replace("PASS", "SKIP"),
                    sample.replace(" 0\n", " 16\n"), sample.replace("3103", "3300"),
                    sample.replace("3200 3200", "3200 3216")):
            with self.assertRaises(ValueError):
                frames.tail_sample(bad, "one")

    def test_tail_sizing_boundaries(self):
        size = frames.TAIL_SYMBOLS[3]
        known = f"  d  CALL {frames.TAIL_PACKAGE}{size}(SB)\n  e  CALL runtime.panicBounds(SB)\n"
        self.assertEqual(frames.sizing_edges(known, {size}), (size,))
        self.assertEqual(frames.sizing_edges("CALL 0x1234", set(), [range(0x1200, 0x1300)]), ())
        for extra in ("AX", "other(SB)", "runtime.mallocgc(SB)", "0x1234"):
            with self.assertRaises(ValueError):
                frames.sizing_edges(known + "  f  CALL " + extra, {size})

    def test_tail_peak_paths(self):
        edges = {"root": ("write", "size"), "size": ("count",), "count": (),
                 "write": ("grow", "append"), "append": ("grow",), "grow": ("alloc",), "alloc": ()}
        sizes = dict(root=64, write=80, grow=104, alloc=40, size=160, count=56, append=32)
        paths = frames.direct_paths("root", edges, sizes)
        self.assertEqual(paths[("root", "size", "count")], 296)
        self.assertEqual(paths[("root", "write", "grow", "alloc")], 312)
        self.assertEqual(max(paths.values()), 352)
        for broken in ({"size": ("missing",)}, {"write": ("root",)}):
            with self.assertRaises(ValueError):
                frames.direct_paths("root", edges | broken, sizes)

    def test_tail_shared_writer(self):
        root = "marshalCommandJournalTailBinary"
        writer = "writeCommandJournalRequestDirectBinaryFields"
        pair = self.example(writer).replace(frames.PACKAGE, posting.PACKAGE).replace(frames.ROOT, root)
        self.assertEqual(frames.tail_frames(pair, "primary"), (144, 88, 0, 0))
        with self.assertRaises(ValueError):
            frames.tail_frames(pair, "reserved")
        with self.assertRaises(ValueError):
            frames.tail_frames(pair.replace("CALL ", "JMP "), "primary")

    def test_sparse_snapshot_frames(self):
        source = self.example("sparseBitsetContainer.snapshot").replace(frames.ROOT, "SparseBitset.Snapshot")
        self.assertEqual(frames.sparse_snapshot_frames(source), (144, 88))
        with self.assertRaisesRegex(ValueError, "missing direct call"):
            frames.sparse_snapshot_frames(source.replace("CALL ", "JMP "))

    def test_sparse_split_frames(self):
        root = "SparseBitset.Snapshot"
        array, bitmap = ("(*sparseBitsetContainer).snapshot" + suffix for suffix in ("Array", "Bitmap"))
        src = self.example(array).replace(frames.ROOT, root)
        src = src.replace("CALL ", f"CALL {frames.PACKAGE}{bitmap}(SB)\n  e  CALL ")
        src += "TEXT " + self.example(bitmap).split("TEXT ")[2]
        self.assertEqual(frames.sparse_split_frames(src), (144, 88, 88))
        for leaf in (array, bitmap):
            with self.assertRaisesRegex(ValueError, "missing direct call"):
                frames.sparse_split_frames(src.replace("CALL " + frames.PACKAGE + leaf, "JMP " + leaf))
        frames.check_sparse_split((240, 8456), (240, 248, 8456))
        for sizes in ((248, 248, 8432), (240, 8456, 8400), (224, 248, 8464)):
            with self.assertRaises(ValueError):
                frames.check_sparse_split((240, 8456), sizes)

    def test_roaring_split_frames(self):
        root, array, bitmap = frames.ROARING_SPLIT_PATH
        src = self.example(array).replace(frames.ROOT, root)
        src = src.replace("CALL ", f"CALL {frames.PACKAGE}{bitmap}(SB)\n  e  CALL ")
        src += "TEXT " + self.example(bitmap).split("TEXT ")[2]
        self.assertEqual(frames.sparse_split_frames(src, frames.ROARING_SPLIT_PATH), (144, 88, 88))
        for leaf in (array, bitmap):
            with self.assertRaisesRegex(ValueError, "missing direct call"):
                frames.sparse_split_frames(src.replace("CALL " + frames.PACKAGE + leaf, "JMP " + leaf),
                                           frames.ROARING_SPLIT_PATH)
        frames.check_sparse_split((240, 8448), (240, 216, 8448), limit=8448)
        for sizes in ((248, 216, 8400), (240, 8448, 8400), (216, 216, 8456)):
            with self.assertRaises(ValueError):
                frames.check_sparse_split((240, 8448), sizes, limit=8448)

    def test_command_distance_frames(self):
        nearest, distance = "nearestSQLName", "sqlEditDistance"
        source = self.example(distance).replace(frames.ROOT, nearest)
        for root in ("compileSQLNamedCall", "(*sqlParser).expected"):
            source += self.example(nearest).split("TEXT " + frames.PACKAGE + nearest)[0].replace(frames.ROOT, root)
        source = source.replace(frames.PACKAGE, frames.CALL_PACKAGE)
        self.assertEqual(frames.command_distance_frames(source), (144, 144, 144, 88))
        for name in (distance, nearest):
            with self.assertRaises(ValueError):
                frames.command_distance_frames(source.replace("CALL " + frames.CALL_PACKAGE + name, "JMP " + name, 1))

    def test_count_min_frame_limits(self):
        for trial in [(1352, 120), (1336, 104)]:
            frames.check_count_min_frames((1352, 120), trial)
        for trial in [(1352, 2008), (1368, 104), (1336, 136)]:
            with self.assertRaisesRegex(ValueError, "frame growth"):
                frames.check_count_min_frames((1352, 120), trial)

    def test_bloom_snapshot_encoder_path(self):
        encoder = frames.BASE64_ENCODE + "ToString"
        chain = self.example("BloomFilter.Snapshot").replace(frames.PACKAGE + frames.ROOT, frames.SNAPSHOT_CALLER)
        owned = chain + "  d  CALL " + frames.BASE64_ENCODE + "(SB)\n"
        baseline = chain + "  d  CALL " + encoder + "(SB)\n"
        baseline += self.example("Encode").replace(frames.PACKAGE + frames.ROOT, encoder).replace(
            frames.PACKAGE + "Encode", frames.BASE64_ENCODE)
        self.assertEqual(frames.snapshot_frames(baseline, "primary", "bloom"), (144, 88, 144))
        self.assertEqual(frames.snapshot_frames(owned, "owned", "bloom"), (144, 88))
        for bad in (owned.replace("BloomFilter", "HyperLogLog"), owned.replace("CALL ", "JMP "), owned + owned):
            with self.assertRaises(ValueError):
                frames.snapshot_frames(bad, "owned", "bloom")

    def test_hll_snapshot_direct_path(self):
        caller = "(*HatTrie).snapshotEntryForStoreLockedWithStats"
        writer = "HyperLogLog.Snapshot"
        chain = self.example(writer).replace(frames.PACKAGE + frames.ROOT, frames.CALL_PACKAGE + caller)
        chain += "  d  CALL encoding/base64.(*Encoding).Encode(SB)\n"
        self.assertEqual(frames.snapshot_frames(chain, "owned", "hll"), (144, 88))
        for bad in (chain.replace("CALL ", "JMP "), chain + chain, chain.replace(writer, "other")):
            with self.assertRaises(ValueError):
                frames.snapshot_frames(bad, "owned", "hll")

    def test_hll_inlined_writer_and_growth(self):
        encoder = frames.BASE64_ENCODE + "ToString"
        baseline = self.example("encoder").replace(frames.PACKAGE + frames.ROOT, frames.SNAPSHOT_CALLER)
        baseline = baseline.replace(frames.PACKAGE + "encoder", encoder).replace("d  CALL", "hyperloglog.go:280 CALL")
        baseline += "  d  CALL " + frames.BASE64_ENCODE + "(SB)\n"
        self.assertEqual(frames.snapshot_frames(baseline, "primary", "hll"), (144, 88))
        with self.assertRaises(ValueError):
            frames.snapshot_frames(baseline.replace("hyperloglog.go", "unrelated.go"), "primary", "hll")
        with patch.object(frames.subprocess, "check_output", return_value=""), \
                patch.object(frames, "snapshot_frames", side_effect=[(144, 88), (144, 96), (144, 88), (152, 40)]):
            for _ in range(2):
                with self.assertRaisesRegex(ValueError, "frame growth"):
                    frames.inspect_snapshot("primary", "owned", "hll")

    def test_count_min_restore_path(self):
        constructor, validator, rows = frames.COUNT_MIN_RESTORE
        package = frames.CALL_PACKAGE
        chain = self.example(validator).replace(frames.ROOT, constructor).replace(frames.PACKAGE, package)
        chain += (f"  d  CALL {package}{rows}(SB)\nTEXT {package}{rows}(SB) file.go\n"
                  "  a  PUSHQ BP\n  b  MOVQ SP, BP\n  c  SUBQ $0x10, SP\n")
        self.assertEqual(frames.count_min_restore_frames(chain), (144, 88, 24))
        for symbol in (validator, rows):
            with self.assertRaisesRegex(ValueError, "missing direct call"):
                frames.count_min_restore_frames(chain.replace("CALL " + package + symbol, "CALL other"))
        for size in ("0x88", "0x50", "0x10"):
            with patch.object(frames.subprocess, "check_output", side_effect=[chain, chain.replace(size, "0x98")]):
                with self.assertRaisesRegex(ValueError, "frame growth"):
                    frames.compare_path_frames(("primary", "pairs"), package, frames.COUNT_MIN_RESTORE,
                                               frames.count_min_restore_frames)

    def test_count_min_owned_path(self):
        caller, writer = frames.COUNT_MIN_PATH
        chain = self.example(writer).replace(frames.ROOT, caller).replace(frames.PACKAGE, frames.CALL_PACKAGE)
        for owned, helper in ((False, frames.BASE64_ENCODE + "ToString"),
                              (True, frames.CALL_PACKAGE + "encodeCountMinOwned")):
            path = chain + "  d  CALL " + helper + "(SB)\n"
            path += self.example("Encode").replace(frames.PACKAGE + frames.ROOT, helper).replace(
                frames.PACKAGE + "Encode", frames.BASE64_ENCODE)
            self.assertEqual(frames.count_min_encoder_frames(path, owned), (144, 88, 144))
            for bad in (path.replace("CALL " + helper, "JMP " + helper),
                        path.replace("CALL " + frames.BASE64_ENCODE + "(SB)", "CALL other(SB)")):
                with self.assertRaises(ValueError):
                    frames.count_min_encoder_frames(bad, owned)
        frames.check_count_min_encoder((144, 88, 144), (144, 80, 152))
        for trial in ((152, 80, 128), (136, 96, 144), (144, 88, 152)):
            with self.assertRaisesRegex(ValueError, "growth"):
                frames.check_count_min_encoder((144, 88, 144), trial)

    def test_count_min_snapshot_direct_call(self):
        caller = "(*HatTrie).snapshotEntryForStoreLockedWithStats"
        writer = "CountMinSketch.Snapshot"
        chain = self.example(writer).replace(frames.ROOT, caller).replace(frames.PACKAGE, frames.CALL_PACKAGE)
        self.assertEqual(frames.count_min_frames(chain), (144, 88))
        for bad in (chain.replace("CALL ", "JMP "), chain + chain, chain.replace(writer, "other")):
            with self.assertRaises(ValueError):
                frames.count_min_frames(bad)

    def test_compact_pull_direct_calls(self):
        for arm, decoder in (("primary", "decodeCommandJournalTailCompactBinaryData"),
                             ("prefix", "rpd102Prefix")):
            root = "decodeCommandJournalTailBinaryPullResponse"
            leaf = "readCompactCommandJournalSetRequest"
            first = self.example(decoder).split("  d  CALL")[0].replace(frames.ROOT, root)
            chain = first + f"  d  CALL {frames.PACKAGE}{decoder}(SB)\n"
            chain += self.example(leaf).replace(frames.ROOT, decoder)
            chain = chain.replace(frames.PACKAGE, posting.PACKAGE)
            self.assertEqual(frames.compact_frames(chain, arm), (144, 144, 88))
            for name in (decoder, leaf):
                with self.assertRaises(ValueError):
                    frames.compact_frames(chain.replace("CALL " + posting.PACKAGE + name, "CALL other"), arm)

    def test_consumed_union_word(self):
        with patch.object(posting, "write_position_overlay") as write:
            posting.consume_overlay(None)
        trial = write.call_args.args[2]
        self.assertIn("for block := range matched {", trial)
        self.assertIn("bits.TrailingZeros64(matched[block])", trial)
        self.assertIn("matched[block] &= matched[block] - 1", trial)
        self.assertNotIn("for block, word := range matched", trial)

    def test_sql_text_posting_growth(self):
        pkg = posting.PACKAGE
        pair = self.example("addSQLTextRow").replace(frames.PACKAGE, pkg)
        pair = pair.replace(pkg + frames.ROOT, pkg + posting.REFRESH)
        runtime = self.example("mallocgc").replace(frames.PACKAGE, "runtime.")
        runtime = runtime.replace("runtime." + frames.ROOT, "runtime.growslice")
        tail = "  d  CALL runtime.growslice(SB)\n" + runtime
        path = (posting.REFRESH, "addSQLTextRow")
        self.assertEqual(posting.posting_growth(pair + tail, path), (144, 88, 144, 88))
        self.assertEqual(posting.growth_bytes((144, 88, 144, 88)), 488)
        for caller in (posting.UNION, posting.REFRESH, posting.POSITIONS):
            direct = pair.split("  d  CALL")[0].replace(posting.REFRESH, caller) + tail
            self.assertEqual(posting.posting_growth(direct, (caller,)), (144, 144, 88))
            with self.assertRaises(ValueError):
                posting.posting_growth(direct, path)
        with self.assertRaises(ValueError):
            posting.posting_growth(pair + tail, (posting.REFRESH,))

    def test_composite_posting_growth_path(self):
        pkg = posting.PACKAGE
        refresh = pkg + "refreshSQLJSONCompositeIndexSourceRows"
        builder = pkg + "buildSQLCompositePostings"
        pair = self.example("buildSQLCompositePostings").replace(frames.PACKAGE, pkg)
        pair = pair.replace(pkg + frames.ROOT, refresh)
        runtime = self.example("mallocgc").replace(frames.PACKAGE, "runtime.")
        runtime = runtime.replace("runtime." + frames.ROOT, "runtime.growslice")
        tail = "  d  CALL runtime.growslice(SB)\n" + runtime
        direct = pair.split("  d  CALL")[0] + tail
        path = (refresh.removeprefix(pkg), builder.removeprefix(pkg))
        self.assertEqual(posting.posting_growth(direct, path[:1]), (144, 144, 88))
        self.assertEqual(posting.posting_growth(pair + tail, path), (144, 88, 144, 88))
        for bad in (pair.replace(builder, "other") + tail, pair + tail.replace("CALL", "JMP"),
                    pair + tail + runtime, pair + tail.replace("CALL runtime.mallocgc", "CALL other")):
            with self.assertRaises(ValueError):
                posting.posting_growth(bad, path)

    def test_composite_encoded_scratch(self):
        with patch.object(posting, "write_position_overlay") as write:
            posting.parts_overlay(None)
        text = write.call_args.args[2]
        self.assertIn("postings := buildSQLCompositePostings(index.fields, rows)", text)
        body = text.split("func buildSQLCompositePostings(")[1]
        self.assertIn("return postings", body)
        self.assertLess(body.index("make([]string,"), body.index("for _, row := range rows"))
        self.assertLess(body.index("values[fieldIndex] = row[field]"), body.index("sqlIndexValueKey(value)"))
        self.assertIn("continue nextRow", body)
        self.assertIn(r'strings.Join(keys, "\x00")', body)

    def test_sql_position_row_helper(self):
        data = self.example("splitSQLPositionRow").replace(frames.PACKAGE, posting.PACKAGE)
        data = data.replace(frames.ROOT, posting.POSITIONS)
        self.assertEqual(posting.row_frames(data, "splitPositionRow", positions=True), (144, 88))
        with self.assertRaises(ValueError):
            posting.row_frames(data, "splitPositionRow")
        with patch.object(posting, "write_position_overlay") as write:
            posting.position_row_overlay(None)
        text = write.call_args.args[2]
        self.assertIn("for position, token := range splitSQLPositionRow(text)", text)
        self.assertEqual(text.count("func splitSQLPositionRow("), 1)
        self.assertIn("return strings.FieldsFunc(", text.split("func splitSQLPositionRow(")[1])

    def test_sql_rebuild_calls_row_helper(self):
        data = self.example("addSQLTextRow").replace(frames.PACKAGE, posting.PACKAGE)
        data = data.replace(frames.ROOT, posting.REFRESH)
        self.assertEqual(posting.row_frames(data, "rowHelper"), (144, 88))
        with self.assertRaises(ValueError):
            posting.row_frames(data.replace("CALL ", "JMP "), "rowHelper")
        with self.assertRaises(ValueError):
            posting.row_frames(data, "primary")
        with patch.object(posting, "write_position_overlay") as write:
            posting.row_overlay(None)
        text = write.call_args.args[2]
        self.assertIn("addSQLTextRow(tokens, text, rowIndex)", text)
        self.assertEqual(text.count("func addSQLTextRow("), 1)

    def test_sql_growing_frames_cannot_be_timed(self):
        for spec in (posting.SQL_POSTING, posting.SQL_POSITION, posting.SQL_UNION):
            with (self.subTest(spec=spec.candidate),
                  patch("fts073_controls.check_host", side_effect=AssertionError("reached host gate")),
                  self.assertRaisesRegex(RuntimeError, "CP4589")):
                frames.paired_binaries(spec, self.fail)

    def test_sql_phrase_frame_paths(self):
        root = "(*HatTrie).resolveSQLTextProximityUnionSource"
        refresh, positions = "refreshSQLJSONTextIndexSourceRows", "ensureSQLJSONTextPositions"
        pkg = "hatrie_cache/hat/hatCache."
        data = self.example(refresh).replace(frames.PACKAGE, pkg).replace(frames.ROOT, root)
        body, helper = data.split("TEXT " + pkg + refresh)
        call = f"  e  CALL {pkg}{positions}(SB)\n"
        both = body + call + "TEXT " + pkg + refresh + helper + "TEXT " + pkg + positions + helper
        self.assertEqual(posting.index_frames(both), (144, 88, 88))
        for bad in (both.replace(call, ""), both.replace(pkg, frames.PACKAGE), both + both):
            with self.assertRaises(ValueError):
                posting.index_frames(bad)

    def test_unary_union_checks(self):
        with patch("sys.argv", ["frames", "--memory", "fts109unary"]), patch.object(frames, "compare_query_memory") as run:
            frames.main()
        run.assert_called_once_with(frames.FTS109UNARY, frames.unary_union_overlay, "unary")
        with patch("sys.argv", ["frames", "--frames", "fts109unary"]), patch.object(frames, "compare_union_frames") as run:
            frames.main()
        run.assert_called_once_with(frames.FTS109UNARY, frames.unary_union_overlay, "(*BitmapIndex[go.shape.int]).cloneUnary")

    def test_dense_fallback_allocation_growth(self):
        spec = frames.replace(frames.FTS109, cells=("overlap", "single"))

        def inspect(*args, **kwargs):
            for arm in ("primary", spec.candidate):
                kwargs["inspect_binary"](arm, Path(arm + ".test"), {})

        def sample(cell, size, count):
            return (f"dense-memory {cell} calls=8 allocated={size} live=0\n"
                    f"dense-allocs {cell} calls=32 allocs={count}")

        results = [sample("overlap", 800, 10), sample("single", 400, 5),
                   sample("overlap", 80, 1), sample("single", 400, 6)]
        with patch.object(frames, "paired_binaries", side_effect=inspect), \
                patch.object(frames.subprocess, "check_output", side_effect=results):
            with self.assertRaisesRegex(RuntimeError, "single allocs"):
                frames.compare_query_memory(spec, frames.dense_union_overlay, "dense")

    def test_dense_union_memory(self):
        with patch("sys.argv", ["frames", "--memory", "fts109"]), patch.object(frames, "compare_query_memory") as run:
            frames.main()
        run.assert_called_once_with(frames.FTS109, frames.dense_union_overlay, "dense")
        line = "dense-allocs overlap calls=32 allocs=2"
        self.assertEqual(frames.dense_allocs(line, "overlap"), 2)
        for bad in ("", line + "\n" + line, line.replace("32", "31"),
                    line.replace("overlap", "missing"), line.replace("=2", "=0")):
            with self.assertRaises(ValueError):
                frames.dense_allocs(bad, "overlap")

    def test_dense_union_frames(self):
        with patch("sys.argv", ["frames", "--frames", "fts109"]), patch.object(frames, "compare_union_frames") as run:
            frames.main()
        dense = "(*BitmapIndex[go.shape.int]).unionDensePair"
        run.assert_called_once_with(frames.FTS109, frames.dense_union_overlay, dense)
        assembly = self.example(dense).replace(frames.ROOT, frames.UNION_ROOT)
        assembly = assembly.replace("  d  CALL", "  c2  CALL " + frames.PACKAGE + "visitRoaringBitmapRows(SB)\n  d  CALL")
        self.assertEqual(frames.union_frames(assembly, True, dense), (144, 88))
        with self.assertRaises(ValueError):
            frames.union_frames(assembly, True, frames.UNION_COPY)

    def test_union_replay_frames(self):
        visit = "visitRoaringBitmapRows"
        scan = "RoaringBitmap.VisitContainers"
        assembly = self.example(scan).replace(frames.ROOT, visit)
        self.assertEqual(frames.union_replay_frames(assembly), (144, 88))
        for bad in (assembly * 2, assembly.replace("CALL", "JMP"), assembly.replace(scan, "wrong")):
            with self.assertRaises(ValueError):
                frames.union_replay_frames(bad)

    def test_union_frames(self):
        root = "(*BitmapIndex[go.shape.int]).Union"
        helper = "(*BitmapIndex[go.shape.int]).copyDisjointRanges"
        assembly = self.example(helper).replace(frames.ROOT, root)
        assembly = assembly.replace("  d  CALL", "  c2  CALL " + frames.PACKAGE + "visitRoaringBitmapRows(SB)\n  d  CALL")
        self.assertEqual(frames.union_frames(assembly, True), (144, 88))
        base = assembly.split("  d  CALL")[0]
        self.assertEqual(frames.union_frames(base, False), (144, 0))
        for bad in (base, assembly * 2, assembly.replace("shape.int", "shape.string"),
                    assembly.replace("visitRoaringBitmapRows", "wrong"), assembly.replace("  d  CALL", "  d  JMP")):
            with self.assertRaises(ValueError):
                frames.union_frames(bad, True)
        with self.assertRaises(ValueError):
            frames.union_frames(assembly, False)

    def test_union_allocation_audit(self):
        line = "audit otherKey calls=5 mallocs=90 bytes=220880 gc=0"
        self.assertEqual(frames.union_totals(line), (90, 220880, 0))
        for bad in ("", line + "\n" + line, line.replace("calls=5", "calls=4"),
                    line.replace("otherKey", "subset"), line.replace("90", "0")):
            with self.assertRaises(ValueError):
                frames.union_totals(bad)

    def test_disjoint_union_memory(self):
        with patch("sys.argv", ["frames", "--memory", "fts109disjoint"]), patch.object(frames, "compare_query_memory") as run:
            frames.main()
        run.assert_called_once_with(frames.FTS109DISJOINT, frames.disjoint_union_overlay, "disjoint")

    def test_mixed_union_memory(self):
        with patch("sys.argv", ["frames", "--memory", "fts109mixed"]), patch.object(frames, "compare_query_memory") as run:
            frames.main()
        run.assert_called_once_with(frames.FTS109MIXED, frames.mixed_union_overlay, "union")

    def test_membership_memory(self):
        with patch("sys.argv", ["frames", "--memory", "fts111"]), patch.object(frames, "compare_query_memory") as run:
            frames.main()
        spec, overlay, kind = run.call_args.args
        self.assertEqual(spec.cells, frames.FTS111.cells[:12] + frames.FTS111.cells[16:])
        self.assertEqual(len(spec.cells), 21)
        self.assertIs(overlay, frames.bitmap_membership_overlay)
        self.assertEqual(kind, "membership")
        line = "membership-memory denseMissOR calls=8 allocated=0 live=0"
        self.assertEqual(frames.query_bytes(line, "denseMissOR", kind), 0)
        for bad in (line.replace("live=0", "live=8"), line.replace("membership", "bitmap"), line * 2):
            with self.assertRaises(ValueError):
                frames.query_bytes(bad, "denseMissOR", kind)

    def test_bitmap_memory(self):
        with patch("sys.argv", ["frames", "--memory", "fts110multi"]), patch.object(frames, "compare_query_memory") as run:
            frames.main()
        spec, overlay, kind = run.call_args.args
        self.assertEqual(spec.cells, frames.FTS110MULTI.cells[:24] + frames.FTS110MULTI.cells[32:])
        self.assertEqual(len(spec.cells), 39)
        self.assertIs(overlay, frames.multi_count_overlay)
        self.assertEqual(kind, "bitmap")

    def test_bitmap_zero_bytes(self):
        line = "bitmap-memory aliasXOR calls=8 allocated=0 live=0"
        self.assertEqual(frames.query_bytes(line, "aliasXOR", "bitmap"), 0)
        for bad in (line * 2, line.replace("live=0", "live=8"), line.replace("calls=8", "calls=7")):
            with self.assertRaises(ValueError):
                frames.query_bytes(bad, "aliasXOR", "bitmap")
        with self.assertRaises(ValueError):
            frames.query_bytes(line.replace("bitmap", "ranked"), "aliasXOR", "ranked")

    def test_boolean_frames(self):
        name = "(*TokenPostingsIndex).MatchAllInto"
        assembly = self.example(name + ".func1").replace(frames.ROOT, name).replace(
            "CALL " + frames.PACKAGE + name + ".func1", "CALL " + frames.PACKAGE + "visitTokenPostingRows")
        self.assertEqual(frames.boolean_frames(assembly, name), (144, 88))
        for bad in (assembly.replace(".func1", ".func2"), assembly.replace("CALL ", "JMP "),
                    assembly.replace(name, name + "Other"), assembly + assembly):
            with self.assertRaises(ValueError):
                frames.boolean_frames(bad, name)

    def test_boolean_frame_dispatch(self):
        for key, spec, overlay in (("fts002ids", frames.FTS002IDS, frames.required_ids_overlay),
                                   ("fts208refs", frames.FTS208REFS, frames.pruned_refs_overlay),
                                   ("fts208", frames.FTS208, frames.universal_required_overlay),
                                   ("fts207", frames.FTS207, frames.covering_posting_overlay),
                                   ("fts207fused", frames.FTS207FUSED, frames.fused_cover_overlay)):
            with patch("sys.argv", ["frames", "--frames", key]), patch.object(frames, "compare_boolean") as run:
                frames.main()
                method = "MatchAnyInto" if key.startswith("fts207") else "MatchAllInto"
                run.assert_called_once_with(spec, overlay, "(*TokenPostingsIndex)." + method)

    def test_profile_failure_context(self):
        def inspect(*args, **kwargs):
            kwargs["inspect_binary"]("primary", Path("primary.test"), {})

        failure = frames.subprocess.CalledProcessError(1, ["test"], output="residual bytes=16")
        with patch.object(frames, "paired_binaries", side_effect=inspect), \
                patch.object(frames.subprocess, "check_output", side_effect=failure):
            with self.assertRaisesRegex(RuntimeError, "primary fixed.*residual bytes=16"):
                frames.compare_query_memory(frames.RPD159WIDTH, frames.row_width_overlay, "rowbinary")

    def test_rowbinary_width(self):
        spec, overlay, root, helper = sql.ROW_WIDTH
        self.assertEqual((root, helper), sql.ROWBINARY[2:])
        with patch("sys.argv", ["frames", "--memory", "rpd159width"]), patch.object(frames, "compare_query_memory") as run:
            frames.main()
            run.assert_called_once_with(spec, overlay, "rowbinary")
        with tempfile.TemporaryDirectory() as tmp:
            overlay(tmp)
            trial = (Path(tmp) / "row_binary_stream.go").read_text()
            self.assertIn("fixed := make([]byte, size, capacity)", trial)
            self.assertIn("if size >= 16 {", trial)
            self.assertNotIn("consumeBufferedValue", trial)

    def test_stream_frames(self):
        spec, overlay, root, helper = sql.ROWBINARY
        self.assertEqual((spec, overlay), (frames.RPD159, frames.buffered_row_overlay))
        self.assertEqual((root, helper), ("readSQLRowBinaryStreamRow", "readSQLRowBinaryStreamValue"))
        self.assertIn("RPD159Cursor", spec.required)

    def test_rowbinary_memory(self):
        with patch("sys.argv", ["frames", "--memory", "rpd159"]), patch.object(frames, "compare_query_memory") as run:
            frames.main()
            run.assert_called_once_with(frames.RPD159, frames.buffered_row_overlay, "rowbinary")
        with self.assertRaises(ValueError):
            frames.query_bytes("rowbinary-memory mixed calls=8 allocated=2048 live=16", "mixed", "rowbinary")

    def test_positions_byte(self):
        with patch("sys.argv", ["frames", "--memory", "fts150byte"]), patch.object(frames, "compare_query_memory") as run:
            frames.main()
            run.assert_called_once_with(frames.FTS150BYTE, frames.ranked_byte_overlay, "positions")
        self.assertIn("FTS150Byte", frames.FTS150BYTE.required)
        self.assertEqual(frames.FTS150BYTE.cells, frames.FTS150LINKS.cells)
        with tempfile.TemporaryDirectory() as tmp:
            frames.ranked_byte_overlay(tmp)
            trial = (Path(tmp) / "chu48_ranked_token_postings_index.go").read_text()
            self.assertIn("terms[queryIndex].termID == termID", trial)
            self.assertNotIn("head, next", trial)

    def test_positions_map_only(self):
        with patch("sys.argv", ["frames", "--memory", "fts150map"]), patch.object(frames, "compare_query_memory") as run:
            frames.main()
            run.assert_called_once_with(frames.FTS150MAP, frames.ranked_map_overlay, "positions")
        with tempfile.TemporaryDirectory() as tmp:
            frames.ranked_map_overlay(tmp)
            trial = (Path(tmp) / "chu48_ranked_token_postings_index.go").read_text()
            self.assertNotIn("head, next", trial)
            self.assertIn("queryPositions := make(map[uint32]uint32", trial)

    def test_ranked_links(self):
        with patch("sys.argv", ["frames", "--memory", "fts150links"]), patch.object(frames, "compare_query_memory") as run:
            frames.main()
            run.assert_called_once_with(frames.FTS150LINKS, frames.ranked_links_overlay, "positions")
        self.assertIn("FTS150Links", frames.FTS150LINKS.required)
        self.assertEqual(frames.FTS150LINKS.cells, (*frames.FTS150.cells, "spread", "collision"))
        self.assertNotEqual(frames.FTS150LINKS.receipt, frames.FTS150.receipt)

    def test_positions_dispatch(self):
        with patch("sys.argv", ["frames", "--memory", "fts150"]), patch.object(frames, "compare_query_memory") as run:
            frames.main()
            run.assert_called_once_with(frames.FTS150, frames.ranked_positions_overlay, "positions")
        with patch("sys.argv", ["frames", "--frames", "fts150"]), patch.object(frames, "paired_binaries") as run:
            frames.main()
            run.assert_called_once_with(frames.FTS150, frames.ranked_positions_overlay, parity_only=True,
                                        inspect_binary=frames.inspect_ranked)
        with self.assertRaises(ValueError):
            frames.query_bytes("single-memory repeated calls=8 allocated=1024 live=0", "repeated", "positions")

    def test_single_posting_dispatch(self):
        with patch("sys.argv", ["frames", "--memory", "fts112"]), patch.object(frames, "compare_query_memory") as run:
            frames.main()
            run.assert_called_once_with(frames.FTS112, frames.ranked_posting_overlay, "single")
        with patch("sys.argv", ["frames", "--frames", "fts112"]), patch.object(frames, "paired_binaries") as run:
            frames.main()
            run.assert_called_once_with(frames.FTS112, frames.ranked_posting_overlay, parity_only=True,
                                        inspect_binary=frames.inspect_ranked)
        with self.assertRaises(ValueError):
            frames.query_bytes("ranked-memory repeated calls=8 allocated=1024 live=0", "repeated", "single")

    def test_bulk_heap_dispatch(self):
        with patch("sys.argv", ["frames", "--memory", "fts113"]), patch.object(frames, "compare_query_memory") as run:
            frames.main()
            run.assert_called_once_with(frames.FTS113, frames.ranked_heap_overlay, "ranked")
        with patch("sys.argv", ["frames", "--frames", "fts113"]), patch.object(frames, "paired_binaries") as run:
            frames.main()
            run.assert_called_once_with(frames.FTS113, frames.ranked_heap_overlay, parity_only=True,
                                        inspect_binary=frames.inspect_ranked)

    def test_required_memory_dispatch(self):
        for key, spec, overlay in (("fts002ids", frames.FTS002IDS, frames.required_ids_overlay),
                                   ("fts208", frames.FTS208, frames.universal_required_overlay),
                                   ("fts208refs", frames.FTS208REFS, frames.pruned_refs_overlay)):
            with patch("sys.argv", ["frames", "--memory", key]), patch.object(frames, "compare_query_memory") as run:
                frames.main()
                measured, fn, kind = run.call_args.args
                self.assertEqual((fn, kind), (overlay, "required"))
                self.assertEqual(measured.cells, (*frames.FTS208.cells, "mixedCoverage"))
                self.assertEqual(measured.candidate, spec.candidate)

    def test_cover_bytes(self):
        line = "cover-memory overlap calls=8 allocated=3072 live=0"
        self.assertEqual(frames.query_bytes(line, "overlap", "cover"), 3072)
        for bad in ("", line * 2, line.replace("overlap", "pair"), line.replace("cover", "ranked"),
                    line.replace("live=0", "live=1"), line.replace("calls=8", "calls=7")):
            with self.assertRaises(ValueError):
                frames.query_bytes(bad, "overlap", "cover")

    def test_ranked_bytes(self):
        line = "    sample.go:10: ranked-memory large calls=8 allocated=1234 live=0\n"
        self.assertEqual(frames.query_bytes(line, "large", "ranked"), 1234)
        for bad in ("", line * 2, line.replace("large", "all"), line.replace("live=0", "live=1"),
                    line.replace("1234", "0"), line.replace("calls=8", "calls=7")):
            with self.assertRaises(ValueError):
                frames.query_bytes(bad, "large", "ranked")

    def test_ranked_short_dispatch(self):
        for key, overlay in (("fts205", frames.ranked_incremental_overlay),
                             ("fts206init", frames.ranked_init_overlay),
                             ("fts194suffix", frames.ranked_suffix_overlay),
                             ("fts205initsuffix", frames.ranked_init_suffix_overlay)):
            with patch("sys.argv", ["frames", "--short", key]), patch.object(frames, "compare_query_memory") as run:
                frames.main()
                run.assert_called_once_with(getattr(frames, key.upper()), overlay, "short")

    def test_ranked_reuse_dispatch(self):
        for key in ("fts205", "fts206init", "fts194suffix", "fts205initsuffix"):
            with patch("sys.argv", ["frames", "--reuse", key]), patch.object(frames, "compare_query_memory") as run:
                frames.main()
                run.assert_called_once()
                self.assertEqual(run.call_args.args[0], getattr(frames, key.upper()))
                self.assertEqual(run.call_args.args[2], "reuse")
        with self.assertRaises(ValueError):
            frames.query_bytes("reuse-memory all calls=8 allocated=16 live=1", "all", "reuse")

    def test_ranked_init_frames(self):
        helper = "(*rankedTokenPostingsHeap).initCapacity"
        source = self.example(helper).replace(frames.ROOT, frames.RANKED)
        source += "  g  CALL container/heap.Init(SB)\n"
        source += "TEXT container/heap.Init(SB) heap.go\n  a  PUSHQ BP\n  b  MOVQ SP, BP\n  c  SUBQ $0x50, SP\n"
        self.assertEqual(frames.init_frames(source), (88, 88))
        for bad in (source * 2, source.replace("CALL container", "JMP container"),
                    source.replace("initCapacity", "wrong")):
            with self.assertRaises(ValueError):
                frames.init_frames(bad)

    def test_ranked_group_extra_memory(self):
        for arm, overlay in (("rankGroup", frames.ranked_group_overlay), ("rankCursor", frames.ranked_cursor_overlay)):
            with patch("sys.argv", ["frames", "--group-extra", arm]), patch.object(frames, "compare_query_memory") as run:
                frames.main()
            run.assert_called_once()
            self.assertEqual(run.call_args.args[0].cells, ("distinctPair", "seven", "sevenLate"))
            self.assertEqual(run.call_args.args[0].candidate, arm)
            self.assertEqual(run.call_args.args[1:], (overlay, "group"))

    def test_ranked_group_memory(self):
        with patch("sys.argv", ["frames", "--memory", "fts147group"]), patch.object(frames, "compare_query_memory") as run:
            frames.main()
        self.assertEqual([call.args[2] for call in run.call_args_list], ["words", "cursor"])
        self.assertEqual(tuple(cell for call in run.call_args_list for cell in call.args[0].cells),
                         frames.FTS147PLAN.cells)
        for call in run.call_args_list:
            self.assertEqual(call.args[0].candidate, "rankGroup")
            self.assertIs(call.args[1], frames.ranked_group_overlay)

    def test_ranked_cursor_splits(self):
        primary = [(96, 6, 4, 96, 4)] * 8
        trial = [(64, 4, 3, 64, 3)] * 8
        frames.check_cursor_splits({"primary": primary, "rankCursor": trial})
        for bad in (trial[:-1], primary, [*trial[:-1], (64, 7, 3, 64, 3)]):
            with self.assertRaises(RuntimeError):
                frames.check_cursor_splits({"primary": primary, "rankCursor": bad})

    def test_split_comparison(self):
        baseline = [(48, 4, 3, 48, 3)] * 8
        frames.check_ranked_splits({"primary": baseline, "rankWords": baseline.copy()})
        for trial in (baseline[:-1], [*baseline[:-1], (64, 4, 4, 64, 4)]):
            with self.assertRaises(RuntimeError):
                frames.check_ranked_splits({"primary": baseline, "rankWords": trial})

    def test_ranked_gc_split(self):
        line = "split=3 calls=8 gc=1 bytes=48 mallocs=4 class16=3 profiled=48 objects16=3 live=0"
        self.assertEqual(frames.ranked_split_sample(line, 3), (48, 4, 3, 48, 3))
        for bad in ("", line + "\n" + line, line.replace("gc=1", "gc=0"), line.replace("live=0", "live=1"),
                    line.replace("split=3", "split=2"), line.replace("objects16=3", "objects16=4")):
            with self.assertRaises(ValueError):
                frames.ranked_split_sample(bad, 3)
        with patch("sys.argv", ["frames", "--ranked-splits"]), patch.object(frames, "paired_binaries") as run, \
                patch.object(frames, "check_ranked_splits") as check:
            frames.main()
            run.assert_called_once()
            self.assertEqual(run.call_args.args, (frames.FTS147RANK, frames.ranked_words_overlay))
            self.assertTrue(run.call_args.kwargs["parity_only"])
            check.assert_called_once_with({})

    def test_ranked_word_callback(self):
        source = self.example(frames.RANKED + ".func1").replace(frames.ROOT, frames.RANKED)
        fix = "  f  CALL container/heap.Fix(SB)\n"
        score = f"  g  CALL {frames.PACKAGE}tokenPostingsBM25Score(SB)\n"
        self.assertEqual(frames.ranked_frames(source + score + fix, words=True), (144, 88, 0, 0))
        with self.assertRaises(ValueError):
            frames.ranked_frames(source + fix, words=True)

    def test_sparse_schedule(self):
        spec = controls.FTS147SPARSE
        self.assertEqual(spec.cells, tuple(
            "below fit over double skew odd middleFit middleOver largeFit largeOver lastSparse promote capped denseFirst "
            "overlap paddingFit paddingOver highKeys replaced deleted wide repeated boundary above large tiny single "
            "missing spread collision".split()))
        self.assertEqual((spec.pairs, spec.duration, spec.core_intervals), (8, "200ms", 12))
        self.assertTrue(spec.quiet_core and spec.wait_after_build)
        self.assertEqual(str(spec.receipt), "recovery-artifacts/fts147sparse-001/controls.jsonl")
        with patch("sys.argv", ["frames", "--sparse-seed", "paired"]), \
                patch("sql_secondary_controls.require_fts205", side_effect=RuntimeError("missing FTS-205")), \
                patch.object(controls, "check_host") as host:
            with self.assertRaisesRegex(RuntimeError, "missing FTS-205"):
                frames.main()
            host.assert_not_called()
        with patch("sql_secondary_controls.require_fts205", return_value={"status": "incomplete"}), \
                patch.object(controls, "check_host", side_effect=AssertionError("unexpected host check")):
            with self.assertRaisesRegex(RuntimeError, "incomplete FTS-205"):
                controls.paired_binaries(spec, frames.ranked_sparse_seed_overlay)
        for changed in (frames.replace(spec, cells=spec.cells[:-1]), frames.replace(spec, pairs=7)):
            with self.assertRaisesRegex(ValueError, "CP5025"):
                controls.paired_binaries(changed, frames.ranked_sparse_seed_overlay)

    def test_sparse_resource_and_time_limits(self):
        spec = controls.FTS147SPARSE
        def passes(cell, ns, size, allocations=10):
            return controls.stable([((100, 100, 10), (ns, size, allocations))] * 8, cell, spec)
        for cell in spec.cells:
            target = cell in ("middleFit", "largeFit", "capped", "spread", "collision")
            saves = target or cell in ("fit", "overlap", "paddingFit", "highKeys", "replaced", "deleted")
            ns, size = (90 if target else 100), (99 if saves else 100)
            self.assertTrue(passes(cell, ns, size), cell)
            self.assertFalse(passes(cell, ns + 1, size), cell)
            self.assertFalse(passes(cell, ns, size + 1), cell)
            self.assertFalse(passes(cell, ns, size, 11), cell)
        self.assertFalse(passes(None, 106, 100))
        self.assertFalse(passes(None, 100, 99))

    def test_sparse_control_failure_stops_before_candidate(self):
        spec = controls.FTS147SPARSE
        calls = []
        def measure(name):
            calls.append(name)
            return (106 if len(calls) == len(spec.cells) + 2 else 100, 100, 10)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "controls.jsonl"
            self.assertFalse(controls.json_schedule(path, measure, dict, {}, spec))
            self.assertTrue(all(name.endswith("/primary") for name in calls))
            self.assertFalse(path.with_name("comparison.jsonl").exists())
            last = json.loads(path.read_text().splitlines()[-1])
            self.assertEqual(last["status"], "rejected")
            self.assertEqual(last["unmeasured"], list(spec.cells[1:]))

    def test_sparse_comparison_rejects_last_regression(self):
        spec = controls.FTS147SPARSE
        calls = []

        def measure(name):
            calls.append(name)
            cell, arm = name.split("/")
            if arm == "primary":
                return (100, 100, 10)
            self.assertEqual(arm, "sparseSeed")
            return (91 if cell == "collision" else 90, 90, 10)

        with tempfile.TemporaryDirectory() as tmp, patch.object(controls.os, "fsync"):
            path = Path(tmp) / "controls.jsonl"
            self.assertFalse(controls.json_schedule(path, measure, dict, {}, spec))
            count = len(spec.cells) * (1 + 2 * spec.pairs)
            self.assertTrue(all(name.endswith("/primary") for name in calls[:count]))
            start = count + 2 * len(spec.cells)
            self.assertEqual(calls[start:start + 4], ["below/primary", "below/sparseSeed",
                                                      "below/sparseSeed", "below/primary"])
            rows = path.with_name("comparison.jsonl").read_text().splitlines()
            last = json.loads(rows[-1])
            self.assertEqual(last["status"], "rejected")
            self.assertEqual(last["unmeasured"], [])
            self.assertEqual([k for k, passed in last["stable"].items() if not passed], ["collision"])
            self.assertEqual(sum("measurement" in json.loads(row) for row in rows), 480)

    def test_pair_schedule(self):
        spec = controls.FTS147BOUND
        self.assertEqual(spec.cells[:8], ("small", "oneOver", "shared", "partial", "remote", "middle", "big", "denseTail"))
        self.assertEqual(spec.cells[8:], controls.FTS147SPARSE.cells)
        self.assertEqual(len(set(spec.cells)), 38)
        self.assertEqual(str(spec.receipt), "recovery-artifacts/fts147bound-001/controls.jsonl")
        with patch("sys.argv", ["frames", "--pair-bound", "paired"]), \
                patch("sql_secondary_controls.require_fts205", return_value={"status": "incomplete"}):
            with self.assertRaisesRegex(RuntimeError, "incomplete FTS-205"):
                frames.main()
        with self.assertRaisesRegex(ValueError, "CP5031"):
            controls.paired_binaries(spec, frames.ranked_sparse_seed_overlay)
        for cell in spec.cells:
            target = cell in ("middle", "big", *controls.SPARSE_TARGETS)
            saving = cell in ("small", "shared", "partial", "remote", "middle", "big", *controls.SPARSE_SAVINGS)
            ns, size = (90 if target else 100), (99 if saving else 100)
            pairs = [((100, 100, 10), (ns, size, 10))] * 8
            self.assertTrue(controls.stable(pairs, cell, spec), cell)
            self.assertFalse(controls.stable([((100, 100, 10), (ns+1, size, 10))]*8, cell, spec), cell)
            for bad in ((ns, size+1, 10), (ns, size, 11)):
                self.assertFalse(controls.stable(pairs[:-1] + [((100, 100, 10), bad)], cell, spec), cell)

    def test_sparse_capacity_audit(self):
        with patch("sys.argv", ["frames", "--pair-bound", "capacity"]), patch.object(frames, "paired_binaries") as run:
            frames.main()
        self.assertTrue(run.call_args.kwargs["parity_only"])
        inspect = run.call_args.kwargs["inspect_binary"]
        rows = ["capacity n=32 grown=120 bound=48 reserved=96", "capacity n=512 grown=2040 bound=768 reserved=1536",
                "capacity n=2049 grown=16760 bound=3073 reserved=6528", "capacity n=4096 grown=24952 bound=4097 reserved=9472",
                "capacity checked=4065 worst=32 margin=24 ties=0 regressions=0", "--- PASS: TestSparseCapacity (0.00s)"]
        valid = "\n".join(rows)
        for bad in ("PASS\n", valid.replace("n=512 ", "n=32 "), valid.replace("4065", "4064"),
                    valid.replace("margin=24", "margin=-1")):
            with patch.object(frames.subprocess, "check_output", return_value=bad):
                with self.assertRaisesRegex(ValueError, "capacity"):
                    inspect("primary", Path("primary.test"), {})
        with patch.object(frames.subprocess, "check_output",
                          return_value=valid.replace("margin=24", "margin=-1").replace("regressions=0", "regressions=1")):
            with self.assertRaisesRegex(RuntimeError, "capacity regression"):
                inspect("primary", Path("primary.test"), {})

    def test_sparse_pair_bounds_only_fallback(self):
        source = frames.ranked_insertion_source()
        with tempfile.TemporaryDirectory() as tmp:
            frames.ranked_pair_bound_overlay(tmp)
            text = (Path(tmp) / source.name).read_text()
        start = text.index("if bound > n+n/2 && len(terms) == 2 {")
        count = text.index("extra := index.postings[terms[1].termID].Count()", start)
        guard = text.index("if extra <= uint64(n/2) {", count)
        limit = text.index("bound = n + int(extra)", guard)
        self.assertLess(limit, text.index("if bound < n || bound > n+n/2 {"))
        with patch("sys.argv", ["frames", "--pair-bound", "pair"]), patch.object(frames, "compare_query_memory") as run:
            frames.main()
        self.assertIs(run.call_args.args[1], frames.ranked_pair_bound_overlay)
        self.assertEqual(run.call_args.args[0].parity_prefix, "FTS150SparsePair/")

    def test_sparse_pair_baseline(self):
        with patch("sys.argv", ["frames", "--sparse-seed", "pair"]), patch.object(frames, "compare_query_memory") as run:
            frames.main()
        spec, overlay, kind = run.call_args.args
        self.assertIs(overlay, frames.ranked_sparse_seed_overlay)
        self.assertEqual((kind, spec.parity_prefix), ("pair", "FTS150SparsePair/"))
        self.assertEqual(spec.cells, ("small", "oneOver", "shared", "partial", "remote", "middle", "big", "denseTail"))
        self.assertEqual(len(controls.FTS147SPARSE.cells), 30)

    def test_sparse_growth_requires_disjoint_parity(self):
        with patch("sys.argv", ["frames", "--sparse-seed", "growth"]), patch.object(frames, "compare_query_memory") as run:
            frames.main()
        spec, overlay, kind = run.call_args.args
        self.assertEqual(kind, "growth")
        self.assertIs(overlay, frames.ranked_sparse_seed_overlay)
        self.assertEqual(spec.parity_prefix, "FTS150SparseGrowth/")
        self.assertEqual(len(set(spec.cells)), 20)
        self.assertEqual(spec.cells[14:], ("overlap", "paddingFit", "paddingOver", "highKeys", "replaced", "deleted"))
        self.assertIn("promote", spec.cells)
        self.assertIn("over", spec.cells)
        self.assertRegex("TestFTS150SparseGrowth", spec.test_pattern)

    def test_sparse_seed_preserves_scoring_and_copies_values(self):
        source = frames.ranked_insertion_source()
        with tempfile.TemporaryDirectory() as tmp:
            frames.ranked_sparse_seed_overlay(tmp)
            text = (Path(tmp) / source.name).read_text()
        loop = "for _, term := range index.seedRanked(&candidates, terms) {"
        self.assertIn("copy(values, cs[0].values)", text)
        bound = text.index("bound := min(len(index.rows), roaringBitmapArrayMaxSize+1)")
        guard = text.index("if bound < n || bound > n+n/2 {\n\t\treturn terms", bound)
        allocation = text.index("values := make([]uint16, n, bound)", guard)
        self.assertLess(allocation, text.index("copy(values, cs[0].values)"))
        original = source.read_text()
        start = original.index("for _, term := range terms {", original.index("candidates := NewRoaringBitmap()"))
        self.assertTrue(text.startswith(original[:start] + loop + original[original.index("\n", start):]))

    def test_borrow_spare_changes_only_union(self):
        source = frames.ranked_insertion_source()
        with tempfile.TemporaryDirectory() as tmp:
            def trial(overlay):
                overlay(tmp)
                return (Path(tmp) / source.name).read_text()

            spare = trial(frames.ranked_spare_overlay)
            borrowed = trial(frames.ranked_borrow_overlay)
            combined = trial(frames.ranked_borrow_spare_overlay)
        def union(text):
            start = text.index("candidates := NewRoaringBitmap()")
            return text[start:text.index("top := rankedTokenPostingsHeap{}", start)]

        self.assertEqual(union(spare), union(source.read_text()))
        self.assertNotEqual(union(spare), union(borrowed))
        self.assertEqual(combined, spare.replace(union(spare), union(borrowed)))

    def test_spare_drain_requires_room_for_every_hit(self):
        with tempfile.TemporaryDirectory() as tmp:
            frames.ranked_spare_overlay(tmp)
            text = (Path(tmp) / frames.ranked_insertion_source().name).read_text()
        self.assertNotIn('"container/heap"', text)
        self.assertNotIn("heap.Fix(", text)
        self.assertIn("top.Less(right, child)", text)
        self.assertIn("n := int(min(uint64(limit), candidates.Count()))", text)
        self.assertIn("if cap(dst)-len(dst) < n {", text)
        self.assertIn("top = out[len(dst):len(dst):len(dst)+n]", text)
        self.assertIn("score := tokenPostingsBM25ScoreNarrow(", text)
        self.assertIn("make(map[uint32]uint32,", text)
        self.assertIn("out = append(dst, make([]TokenPostingsRankedRow, n)...)", text)
        self.assertIn("if len(top) == cap(top) {", text)
        self.assertIn("return append(dst, top...), nil", text)
        self.assertEqual(text.count("if k1 <= math.MaxUint32 {"), 2)

    def test_spare_drain_requires_map_and_custom_order_checks(self):
        with patch("sys.argv", ["frames", "--spare-drain-race"]), patch.object(frames, "paired_binaries") as run:
            frames.main()
        spec, overlay = run.call_args.args
        self.assertIs(overlay, frames.ranked_spare_overlay)
        self.assertEqual(run.call_args.kwargs, dict(parity_only=True, race=True))
        self.assertEqual(set(spec.required), set(frames.FTS201.required + frames.FTS205MAP.required))
        self.assertRegex("TestFTS150Positions", spec.test_pattern)
        self.assertRegex("TestFTS201QueueOrder", spec.test_pattern)

    def test_reserved_drain_preserves_both_k1_guards(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / frames.ranked_insertion_source().name
            frames.ranked_typed_drain_overlay(tmp)
            expected = frames.initialize_ranked_capacity(path.read_text(), bounded=True)
            frames.ranked_reserved_drain_overlay(tmp)
            self.assertEqual(path.read_text(), expected)
            self.assertEqual(expected.count("if k1 <= math.MaxUint32 {"), 2)
        with patch("sys.argv", ["frames", "--reserved-drain-race"]), patch.object(frames, "paired_binaries") as run:
            frames.main()
            run.assert_called_once_with(frames.replace(frames.FTS201, candidate="reservedDrain"),
                                        frames.ranked_reserved_drain_overlay, parity_only=True, race=True)

    def test_typed_drain_is_exact_component_composition(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / frames.ranked_insertion_source().name
            frames.ranked_drain_overlay(tmp)
            expected = frames.type_ranked_insertion(path.read_text())
            frames.ranked_typed_drain_overlay(tmp)
            self.assertEqual(path.read_text(), expected)
        with patch("sys.argv", ["frames", "--typed-drain-race"]), patch.object(frames, "paired_binaries") as run:
            frames.main()
            run.assert_called_once_with(frames.replace(frames.FTS201, candidate="typedDrain"),
                                        frames.ranked_typed_drain_overlay, parity_only=True, race=True)

    def test_hole_race_dispatch(self):
        with patch("sys.argv", ["frames", "--hole-race"]), patch.object(frames, "paired_binaries") as run:
            frames.main()
            run.assert_called_once_with(frames.replace(frames.FTS205, candidate="hole"),
                                        frames.ranked_hole_overlay, parity_only=True, race=True)

    def test_ranked_hole_replacement(self):
        with tempfile.TemporaryDirectory() as tmp:
            frames.ranked_hole_overlay(tmp)
            source = frames.ranked_insertion_source()
            text = (Path(tmp) / source.name).read_text()
        self.assertIn("heap.Init(&top)", text)
        self.assertNotIn("heap.Fix(", text)
        self.assertNotIn("heap.Push(", text)
        self.assertNotIn("candidates.Count()", text)
        self.assertIn("top.Less(right, child)", text)
        self.assertIn("!rankedTokenPostingsBetter(candidate, top[child])", text)
        self.assertIn("top[i] = top[child]", text)
        self.assertEqual(text.count("top[i] = candidate"), 2)
        self.assertTrue(text.endswith(source.read_text().split("heap.Fix(&top, 0)")[1]))

    def test_ranked_typed_repair_frame(self):
        callback = frames.RANKED + ".func2"
        source = self.example(callback).replace(frames.ROOT, frames.RANKED)
        score = f"  f  CALL {frames.PACKAGE}tokenPostingsBM25Score(SB)\n"
        self.assertEqual(frames.ranked_frames(source + score, typed_repair=True), (144, 88, 0, 0))
        for bad in (source, source + score * 2, source + score + "  g  CALL container/heap.Fix(SB)\n"):
            with self.assertRaises(ValueError):
                frames.ranked_frames(bad, typed_repair=True)

    def test_ranked_callback_calls_are_local(self):
        root = "(*TokenPostingsIndex).MatchRankedInto"
        source = self.example(root + ".func2").replace(frames.ROOT, root)
        push = "  e  CALL runtime.convTnoptr(SB)\n  f  CALL container/heap.Push(SB)\n"
        fix = "  g  CALL container/heap.Fix(SB)\n"
        self.assertEqual(frames.ranked_frames(source + push + fix), (144, 88, 1, 1))
        extra = "TEXT other.method(SB) file.go\n" + push + fix
        self.assertEqual(frames.ranked_frames(source + fix + extra), (144, 88, 0, 0))
        for bad in (source + extra, source + fix + fix, (source + fix) * 2):
            with self.assertRaises(ValueError):
                frames.ranked_frames(bad)

    def test_zero_width_overlays(self):
        original = Path("hat/hatCodec/bitpacked_numeric.go").read_text()
        for key, root, anchor, result in (
                ("fts204", "DecodeBitPackedUint64", "values := make([]uint64, int(count))", "values"),
                ("rpd206", "EncodeBitPackedUint64", "encoded[countBytes] = byte(width)", "encoded")):
            with self.subTest(key=key), tempfile.TemporaryDirectory() as tmp:
                _, overlay, roots, helper = sql.NUMERIC[key]
                self.assertIn(root, roots)
                self.assertIsNone(helper)
                overlay(tmp)
                trial = (Path(tmp) / "bitpacked_numeric.go").read_text()
                guard = "\n\tif width == 0 {\n\t\treturn " + result + ", nil\n\t}"
                self.assertEqual(trial, original.replace(anchor, anchor + guard))

    def test_compact_plan_overlay(self):
        spec, overlay, roots, helper = sql.NUMERIC["rpd197plan"]
        self.assertEqual((roots, helper), (("EncodeCompactUint64",), "compactUint64Plan"))
        self.assertIn("RPD197Plan", spec.required)
        with tempfile.TemporaryDirectory() as tmp:
            overlay(tmp)
            trial = (Path(tmp) / "default_value_suppression.go").read_text()
        original = Path("hat/hatCodec/default_value_suppression.go").read_text()
        marker = "if payloadSize >"
        self.assertEqual(trial.split(marker)[1], original.split(marker)[1])
        self.assertEqual(trial.count("compactUint64DefaultPayloadSize(values)"), 1)
        self.assertEqual(trial.count("compactUint64BitPackedPayloadSize(values)"), 1)

    def test_width_count_frame(self):
        spec, overlay, roots, helper = sql.NUMERIC["fts167width"]
        self.assertEqual((roots, helper), sql.NUMERIC["rpd203"][2:])
        self.assertIn("FTS167Width", spec.required)
        with tempfile.TemporaryDirectory() as tmp:
            overlay(tmp)
            trial = (Path(tmp) / "default_value_suppression.go").read_text()
        original = Path("hat/hatCodec/default_value_suppression.go").read_text()
        self.assertIn("if zeros >= minCompactDefaultValues {", trial)
        self.assertIn("packedBytes := 1 +", trial)
        self.assertTrue(trial.endswith(original[original.index("// EncodeCompactUint64 "):]))

    def test_suppressed_count_frame(self):
        spec, overlay, roots, helper = sql.NUMERIC["fts207count"]
        self.assertEqual((roots, helper), sql.NUMERIC["rpd147size"][2:])
        self.assertIn("FTS207Count", spec.required)
        with tempfile.TemporaryDirectory() as tmp:
            overlay(tmp)
            trial = (Path(tmp) / "default_value_suppression.go").read_text()
        original = Path("hat/hatCodec/default_value_suppression.go").read_text()
        self.assertEqual(trial.split("var scratch")[-1], original.split("var scratch")[-1])
        self.assertIn("if defaultCount == minCompactDefaultValues {", trial)

    def test_suppressed_size_frame(self):
        spec, overlay, roots, helper = sql.NUMERIC["rpd147size"]
        self.assertEqual(roots, ("compactUint64DefaultPayloadSize", "SelectCompactUint64Encoding", "EncodeCompactUint64"))
        self.assertIsNone(helper)
        self.assertIn("RPD147Sizes", spec.required)
        with tempfile.TemporaryDirectory() as tmp:
            overlay(tmp)
            trial = (Path(tmp) / "default_value_suppression.go").read_text()
        original = Path("hat/hatCodec/default_value_suppression.go").read_text()
        self.assertEqual(trial.replace("(bits.Len64(value) + 6) / 7", "binary.PutUvarint(scratch[:], value)"), original)

    def test_terminal_decoder_frame(self):
        spec, overlay, roots, helper = sql.NUMERIC["rpd147terminal"]
        self.assertEqual((roots, helper), sql.NUMERIC["fts209"][2:])
        self.assertIn("RPD147Terminal", spec.required)
        with tempfile.TemporaryDirectory() as tmp:
            overlay(tmp)
            trial = (Path(tmp) / "default_value_suppression.go").read_text()
        source = Path("hat/hatCodec/default_value_suppression.go").read_text()
        original = trial.replace("value>>uint(7*(width-1)) == 0",
                                 "value == 0 || binary.PutUvarint(scratch[:], value) != width")
        anchor = "for index := uint64(0); index < count; index++ {"
        self.assertEqual(original.replace(anchor, "var scratch [binary.MaxVarintLen64]byte\n\t" + anchor), source)

    def test_suppressed_decoder_frame(self):
        spec, overlay, roots, helper = sql.NUMERIC["fts209"]
        self.assertEqual((roots, helper), (("decodeCompactUint64DefaultSuppressed", "DecodeCompactUint64"), None))
        self.assertIn("FTS209Masks", spec.required)
        original = Path("hat/hatCodec/default_value_suppression.go").read_text()
        with tempfile.TemporaryDirectory() as tmp:
            overlay(tmp)
            trial = (Path(tmp) / "default_value_suppression.go").read_text()
        start = original.index("for index := uint64(0);", original.index("func decodeCompactUint64DefaultSuppressed("))
        end = original.index("value, width := binary.Uvarint", start)
        self.assertTrue(trial.startswith(original[:start]))
        self.assertTrue(trial.endswith(original[end:]))
        self.assertIn("bits.TrailingZeros8(mask)", trial)

    def test_wide_decoder_frame(self):
        spec, overlay, roots, helper = sql.NUMERIC["rpd208wide"]
        self.assertEqual((roots, helper), (("DecodeBitPackedUint64", "DecodeCompactUint64"), None))
        self.assertIn("RPD208WideEdges", spec.required)
        original = Path("hat/hatCodec/bitpacked_numeric.go").read_text()
        with tempfile.TemporaryDirectory() as tmp:
            overlay(tmp)
            trial = (Path(tmp) / "bitpacked_numeric.go").read_text()
        prefix, suffix = original.split("\tfor index := range values {")
        self.assertEqual(trial.count("last = uint64(payload[at])"), 1)
        self.assertIn("tail = last >> (8 - available)", trial)
        self.assertTrue(trial.startswith(prefix))
        self.assertTrue(trial.endswith("\tfor index := range values {" + suffix))

    def test_residual_decoder_frame(self):
        spec, overlay, roots, helper = sql.NUMERIC["rpd208"]
        self.assertEqual((roots, helper), (("DecodeBitPackedUint64", "DecodeCompactUint64"), None))
        self.assertIn("RPD208Tails", spec.required)
        original = Path("hat/hatCodec/bitpacked_numeric.go").read_text()
        with tempfile.TemporaryDirectory() as tmp:
            overlay(tmp)
            trial = (Path(tmp) / "bitpacked_numeric.go").read_text()
        prefix, suffix = original.split("\tfor index := range values {")
        self.assertIn("word := uint64(payload[offset+width-1])", trial)
        self.assertIn("word = word<<8 | uint64(payload[offset+i])", trial)
        self.assertTrue(trial.startswith(prefix))
        self.assertTrue(trial.endswith(suffix))

    def test_direct_count_frame(self):
        spec, overlay, roots, helper = sql.NUMERIC["rpd147header"]
        self.assertEqual((roots, helper), (("EncodeBitPackedUint64",), None))
        self.assertIn("RPD207CarryEdges", spec.required)
        original = Path("hat/hatCodec/bitpacked_numeric.go").read_text()
        expected = original.replace(
            "var scratch [binary.MaxVarintLen64]byte\n\tcountBytes := binary.PutUvarint(scratch[:], count)",
            "countBytes := (bits.Len64(count) + 6) / 7", 1).replace(
            "copy(encoded, scratch[:countBytes])", "binary.PutUvarint(encoded, count)", 1)
        with tempfile.TemporaryDirectory() as tmp:
            overlay(tmp)
            self.assertEqual((Path(tmp) / "bitpacked_numeric.go").read_text(), expected)

    def test_carry_encoder_frame(self):
        spec, overlay, roots, helper = sql.NUMERIC["rpd207carry"]
        self.assertEqual((roots, helper), (("EncodeBitPackedUint64",), None))
        self.assertIn("RPD207CarryEdges", spec.required)
        original = Path("hat/hatCodec/bitpacked_numeric.go").read_text()
        with tempfile.TemporaryDirectory() as tmp:
            overlay(tmp)
            trial = (Path(tmp) / "bitpacked_numeric.go").read_text()
        start = trial.index("\tif width > 8 && width < 64")
        end = trial.index("\tfor index, value := range values {", start)
        self.assertNotIn("var scratch [binary.MaxVarintLen64]byte", trial[:start])
        self.assertIn("binary.PutUvarint(encoded, count)", trial[:start])
        self.assertTrue(original.endswith(trial[end:]))
        self.assertIn("binary.LittleEndian.PutUint64", trial[start:end])
        self.assertIn("PutUint64(encoded[offset:], word)", trial[start:end])
        self.assertEqual(spec.receipt.parent.name, "rpd207carry-004")

    def test_bool_packing_frame(self):
        spec, overlay, roots, helper = sql.NUMERIC["rpd207bool"]
        self.assertEqual((roots, helper), (("EncodeBoolBitmap",), None))
        self.assertIn("BoolBitmapGroupEdges", spec.required)
        self.assertEqual(spec.cells, ("fifth", "mixed", "dense", "zero", "byte", "tail", "empty"))
        original = Path("hat/hatCodec/bool_bitmap.go").read_text()
        with tempfile.TemporaryDirectory() as tmp:
            overlay(tmp)
            trial = (Path(tmp) / "bool_bitmap.go").read_text()
        marker = "\t\tend := start + 8"
        prefix, suffix = original.split(marker)
        self.assertTrue(trial.startswith(prefix))
        self.assertTrue(trial.endswith(marker + suffix))
        self.assertIn("if len(values)-start >= 8", trial)
        self.assertEqual(trial.count("if block["), 8)

    def test_residual_encoder_frame(self):
        spec, overlay, roots, helper = sql.NUMERIC["rpd207"]
        self.assertEqual((roots, helper), (("EncodeBitPackedUint64",), None))
        self.assertIn("RPD207Tails", spec.required)
        original = Path("hat/hatCodec/bitpacked_numeric.go").read_text()
        with tempfile.TemporaryDirectory() as tmp:
            overlay(tmp)
            trial = (Path(tmp) / "bitpacked_numeric.go").read_text()
        start = trial.index("\tif width > 0 && width < 8 {")
        end = trial.index("\tfor index, value := range values {", start)
        self.assertEqual(trial[:start] + trial[end:], original)
        self.assertIn("w := uint(width) & 7", trial[start:end])
        self.assertIn("word := lo | hi<<(4*w)", trial[start:end])
        self.assertIn("values = values[8:]", trial[start:end])
        self.assertIn("payload = payload[width:]", trial[start:end])

    def test_suppression_upper_bound_is_selector_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            sql.suppressed_floor_overlay(tmp)
            trial = (Path(tmp) / "default_value_suppression.go").read_text()
        self.assertIn("return compactUint64DefaultBelow(values, int(^uint(0)>>1))", trial)
        self.assertIn("union |= value", trial)
        self.assertIn("perValue := (bits.Len64(union) + 6) / 7", trial)
        self.assertIn("int(total)+nonzero+max(0, perValue-1) >= limit", trial)
        self.assertIn("perValue <= 1 || (limit != int(^uint(0)>>1) && upper < limit)", trial)

    def test_compact_stores_only_extend_the_writer(self):
        original = Path("hat/hatCodec/default_value_suppression.go").read_text()
        with tempfile.TemporaryDirectory() as tmp:
            sql.NUMERIC["rpd204compact"][1](tmp)
            trial = (Path(tmp) / "default_value_suppression.go").read_text()
        start = trial.index("\tcase 24:", trial.index("func compactUint64EncodeBitPackedValues("))
        end = trial.index("\tdefault:", start)
        self.assertEqual(trial[:start] + trial[end:], original)
        for width in (24, 40, 48, 56):
            self.assertIn(f"case {width}:", trial[start:end])

    def test_numeric_alternatives(self):
        original = Path("hat/hatCodec/bitpacked_numeric.go").read_text()
        for name in ("rpd204inline", "rpd205advance", "rpd205shift"):
            with self.subTest(name=name), tempfile.TemporaryDirectory() as tmp:
                base, _, roots, _ = sql.NUMERIC[name[:6]]
                spec, overlay, symbols, helper = sql.NUMERIC[name]
                self.assertEqual((symbols, helper), (roots, None))
                self.assertNotEqual(spec.receipt, base.receipt)
                extra = ("bits24", "bits40", "bits48", "bits56") if name == "rpd204inline" else ()
                if name == "rpd205shift":
                    extra = tuple(prefix + str(n) for n in (24, 40, 48, 56) for prefix in ("bits", "compactbits"))
                self.assertEqual((spec.cells, spec.required), (base.cells + extra, base.required))
                overlay(tmp)
                trial = (Path(tmp) / "bitpacked_numeric.go").read_text()
                self.assertNotIn("compactUint64EncodeBitPackedValues", trial)
                for cell in extra:
                    self.assertIn(f"case {cell.split('bits')[-1]}:", trial)
                start = trial.index("\tswitch width {")
                end = trial.index("\n\t}\n", start) + 4
                self.assertEqual(trial[:start] + trial[end:], original)
                for size in range(2, 9) if name == "rpd205shift" else (2, 4, 8):
                    if name == "rpd204inline":
                        self.assertIn(f"PutUint{size*8}(payload[i*{size}:]", trial)
                    elif name == "rpd205shift":
                        self.assertNotIn("binary.LittleEndian", trial[start:end])
                        for offset in range(size):
                            self.assertIn(f"uint64(payload[i*{size}+{offset}]) << {8*offset}", trial)
                    else:
                        self.assertIn(f"Uint{size*8}(payload)", trial)
                        self.assertIn(f"payload = payload[{size}:]", trial)

    def test_codec_saved_bp_only(self):
        helper = "compactUint64EncodeBitPackedValues"
        source = self.example(helper).replace(frames.PACKAGE, sql.CODEC)
        leaf = source.replace("SUBQ $0x50, SP", "MOVQ AX, 0x10(SP)\n  d  POPQ BP\n  e  RET")
        self.assertEqual(sql.codec_frames(leaf, (frames.ROOT,), helper), (144, 8))
        sizing = "compactUint64DefaultPayloadSize"
        self.assertEqual(sql.codec_frames(leaf.replace(helper, sizing), (sizing, frames.ROOT)), (8, 144))
        for bad in (leaf.replace("POPQ BP", "POPQ AX"), leaf.replace("POPQ BP", "LEAQ -8(SP), SP\n  d  POPQ BP"),
                    leaf.replace("POPQ BP", "PUSHQ AX\n  d  POPQ BP"), leaf + leaf):
            with self.assertRaises(ValueError):
                sql.codec_frames(bad, (frames.ROOT,), helper)

    def test_codec_direct_frames(self):
        root = "EncodeBitPackedUint64"
        helper = "compactUint64EncodeBitPackedValues"
        source = self.example(helper).replace(frames.ROOT, root).replace(frames.PACKAGE, sql.CODEC)
        self.assertEqual(sql.codec_frames(source, (root,), helper), (144, 88))
        self.assertEqual(sql.codec_frames(source, (root, helper)), (144, 88))
        for bad in (source.replace("CALL ", "JMP "), source.replace(sql.CODEC, frames.PACKAGE),
                    source.replace("TEXT " + sql.CODEC + helper, "TEXT other." + helper)):
            with self.assertRaises(ValueError):
                sql.codec_frames(bad, (root,), helper)

    def test_query_stream_isolated(self):
        spec, overlay, root, helper = sql.TEXT["fts031stream"]
        self.assertEqual((root, helper), ("textContains", "scanSQLTerms"))
        self.assertEqual(spec.cells, sql.FTS031.cells)
        self.assertEqual(spec.required, sql.FTS031.required + ("FTS031WideQuery",))
        self.assertNotIn(spec.receipt, (sql.FTS031.receipt, sql.FTS031FILL.receipt))
        self.assertIsNot(overlay, sql.fill_membership_overlay)

    def test_counted_compaction_isolated(self):
        spec, overlay, root, helper = sql.TEXT["fts194count"]
        self.assertEqual((root, helper), ("textContains", "TextTokens"))
        self.assertEqual(spec.cells, sql.FTS194.cells)
        self.assertEqual(spec.required, sql.FTS194.required)
        self.assertNotEqual(spec.receipt, sql.FTS194.receipt)
        self.assertIsNot(overlay, sql.token_compaction_overlay)

    def test_sql_query_frames_require_a_direct_call(self):
        for root, helper in (("textContains", "TextTokens"),
                             ("textContainsProximity", "TextTokenPositions")):
            source = self.example(helper).replace(frames.ROOT, root).replace(frames.PACKAGE, sql.PACKAGE)
            self.assertEqual(sql.query_frames(source, root, helper), (144, 88))
            for bad in (source.replace("CALL ", "JMP "), source.replace(sql.PACKAGE, frames.PACKAGE),
                        source.replace("TEXT " + sql.PACKAGE + helper, "TEXT other." + helper)):
                with self.assertRaises(ValueError):
                    sql.query_frames(bad, root, helper)

    def test_sql_frame_requires_exact_package_and_symbol(self):
        package = "hatrie_cache/hat/hatSql."
        for name in ("encodeSQLRowBinaryDelta", "DecodeSQLRowBinaryDelta"):
            other = self.example().replace(frames.ROOT, name)
            data = other.replace(frames.PACKAGE, package).replace("0x88", "0x98")
            self.assertEqual(frames.frame_size(other + data, name, package=package), 160)
            for bad in (other, data + data, data.replace(name, name + "Helper")):
                with self.assertRaises(ValueError):
                    frames.frame_size(bad, name, package=package)

    def test_phrase_storage_isolation(self):
        self.assertNotEqual(phrase.PACKED.receipt, phrase.SPEC.receipt)
        self.assertEqual(phrase.PACKED.cells, phrase.SPEC.cells)
        self.assertIn("CHU13PackedBoundaries", phrase.PACKED.required)
        self.assertIn("CHU13Packed", phrase.PACKED.test_pattern)

    def test_single_pass_phrase_storage(self):
        self.assertEqual(phrase.STAGED.cells, phrase.PACKED.cells)
        self.assertEqual(phrase.STAGED.required, phrase.PACKED.required)
        self.assertNotIn(phrase.STAGED.receipt, (phrase.SPEC.receipt, phrase.PACKED.receipt))
        self.assertEqual(phrase.STAGED.candidate, "staged")

    def test_phrase_tail_storage(self):
        self.assertEqual(phrase.TAIL.cells, phrase.PACKED.cells)
        self.assertEqual(phrase.TAIL.required, phrase.PACKED.required + ("CHU13Lifecycle",))
        self.assertRegex("TestCHU13Lifecycle", phrase.TAIL.test_pattern)
        self.assertNotIn(phrase.TAIL.receipt, (phrase.PACKED.receipt, phrase.STAGED.receipt))
        self.assertEqual(phrase.tokenizer(phrase.TAIL.candidate), "tokenPostingsPhraseWords")
        with patch.object(phrase, "write_position_overlay") as write:
            phrase.tail_overlay(None)
        source = write.call_args.args[2]
        helper = source.split("func tokenPostingsPhraseWords(", 1)[1]
        self.assertIn("make([]string, n, 2*n)", helper)
        self.assertNotIn("append(", helper)
        self.assertIn("append(orderedTokens[len(orderedTokens):], orderedTokens...)", source)

    def test_phrase_memory(self):
        line = "CHU13-memory nine allocated=64000 held=200 released=0"
        self.assertEqual(phrase.memory_sample(line, "nine"), (64000, 200))
        for bad in ("", line + "\n" + line, line.replace("nine", "eight"),
                    line.replace("64000", "100"), line.replace("released=0", "released=64")):
            with self.assertRaises(ValueError):
                phrase.memory_sample(bad, "nine")
        self.assertTrue(phrase.memory_fits("eight", (64000, 200), (64000, 200)))
        self.assertFalse(phrase.memory_fits("nine", (64000, 200), (64001, 200)))
        self.assertFalse(phrase.memory_fits("nine", (64000, 200), (60000, 201)))
        self.assertFalse(phrase.memory_fits("base", (64000, 200), (60000, 200)))

    def test_phrase_result_memory(self):
        for mode, cells, kind in (("memory", phrase.MISS.cells, "miss"), ("extra-memory", phrase.EDGE_EXTRA, "edge")):
            with (patch("sys.argv", ["frames", "--result", mode]),
                  patch.object(phrase.os, "umask"), patch.object(phrase, "compare_query_memory") as run):
                phrase.main()
            spec, overlay, label = run.call_args.args
            self.assertEqual((spec.cells, overlay, label), (cells, phrase.result_overlay, kind))

    def test_phrase_result_frames(self):
        self.assertIn("CHU13ResultStorage", phrase.RESULT.required)
        self.assertNotEqual(phrase.RESULT.receipt, phrase.EDGES.receipt)
        name = phrase.WIDTH_CALLERS[1]
        asm = self.example(name + ".func1").replace(frames.ROOT, name).replace(
            "CALL " + frames.PACKAGE + name + ".func1", "CALL " + frames.PACKAGE + "visitTokenPostingRows")
        self.assertEqual(phrase.result_frames(asm, phrase.RESULT.candidate), (144, 88))
        with self.assertRaises(ValueError):
            phrase.result_frames(asm, "primary")

    def test_edge_profiles(self):
        with (patch("sys.argv", ["frames", "--edges", "extra-memory"]),
              patch.object(phrase.os, "umask"), patch.object(phrase, "compare_query_memory") as run):
            phrase.main()
        spec, overlay, kind = run.call_args.args
        self.assertEqual((overlay, kind), (phrase.edge_overlay, "edge"))
        self.assertEqual(spec.cells, tuple(api + case for api in ("append", "visit", "fresh")
                                           for case in ("cut63", "cut64", "cut65", "corpus", "normalized")))
        self.assertEqual(spec.parity_prefix, "CHU13EdgePlan/")

    def test_phrase_edge_frames(self):
        spec = phrase.EDGES
        self.assertIn("CHU13ReadCorpus", spec.required)
        self.assertIn("CHU13Edges", spec.required)
        self.assertNotEqual(spec.receipt, phrase.READ_TOKENS.receipt)
        caller = phrase.READERS[0]
        asm = self.example("tokenPostingsOrderedTokens").replace(frames.ROOT, caller)
        with self.assertRaises(ValueError):
            phrase.edge_frames(asm, caller)
        both = asm.replace("  d  CALL", "  d  CALL " + frames.PACKAGE + "tokenPostingsEdges(SB)\n  d  CALL")
        both += both[both.index("TEXT ", 1):].replace("tokenPostingsOrderedTokens", "tokenPostingsEdges")
        self.assertEqual(phrase.edge_frames(both, caller), (144, 88))

    def test_phrase_read_tokens(self):
        spec = phrase.READ_TOKENS
        self.assertEqual(spec.cells, phrase.MISS.cells)
        self.assertIn("CHU13ReadTokens", spec.required)
        self.assertNotEqual(spec.receipt, phrase.MISS.receipt)
        with (patch("sys.argv", ["frames", "--read-tokens", "memory"]),
              patch.object(phrase.os, "umask"), patch.object(phrase, "compare_query_memory") as run):
            phrase.main()
        run.assert_called_once_with(spec, phrase.read_tokens_overlay, "miss")
        self.assertEqual(frames.query_bytes("miss-memory appendempty calls=8 allocated=0 live=0", "appendempty", "miss"), 0)
        with self.assertRaises(ValueError):
            frames.query_bytes("miss-memory appendfirst calls=8 allocated=0 live=0", "appendfirst", "miss")
        with patch.object(phrase, "write_position_overlay") as write:
            phrase.read_tokens_overlay(None)
        source = write.call_args.args[2]
        self.assertEqual(source.count("tokenPostingsPhraseWords(query)"), 2)
        self.assertNotIn("make([]string, n, 2*n)", source)
        self.assertIn("termIDs := make([]uint32, len(tokens))", source)

    def test_phrase_miss_profiles(self):
        with (patch("sys.argv", ["phrase_upsert_frames.py", "--miss", "memory"]),
              patch.object(phrase.os, "umask"), patch.object(phrase, "compare_query_memory") as run):
            phrase.main()
        run.assert_called_once_with(phrase.MISS, phrase.miss_overlay, "miss")
        self.assertEqual(len(set(phrase.MISS.cells)), 22)
        for name in phrase.MISS_CASES:
            self.assertIn("CHU13Miss/" + name, phrase.MISS.required)
            for api in ("append", "visit"):
                self.assertIn(api + name, phrase.MISS.cells)
        self.assertEqual(phrase.MISS.parity_prefix, "CHU13MissPlan/")

    def test_phrase_miss_frames(self):
        asm = self.example(phrase.LOOKUP).replace(frames.ROOT, phrase.READERS[0])
        self.assertEqual(phrase.lookup_frames(asm, phrase.READERS[0]), (144, 88))
        inline = asm.replace("CALL ", "ch_u13_phrase_postings_index.go:125\t")
        self.assertEqual(phrase.lookup_frames(inline, phrase.READERS[0]), (144, 0))
        self.assertEqual(phrase.lookup_frames(inline.replace(":125", ":126"), phrase.READERS[0],
                                              phrase.MISS.candidate), (144, 0))
        with self.assertRaises(ValueError):
            phrase.lookup_frames(inline, phrase.READERS[0], phrase.MISS.candidate)
        with self.assertRaises(ValueError):
            phrase.lookup_frames(inline.replace(":125", ":130"), phrase.READERS[0])
        self.assertIn("CHU13Miss/first", phrase.MISS.required)

    def test_phrase_query_profiles(self):
        with (patch("sys.argv", ["phrase_upsert_frames.py", "--query", "memory"]),
              patch.object(phrase.os, "umask"), patch.object(phrase, "compare_query_memory") as run):
            phrase.main()
        spec, overlay, kind = run.call_args.args
        self.assertEqual((overlay, kind), (phrase.query_overlay, "phrase"))
        cells = spec.cells
        self.assertEqual(len(set(cells)), 14)
        self.assertIn("visitwide", cells)
        for cell in cells:
            self.assertIn("CHU13QueryBytes/" + cell.removeprefix("append").removeprefix("visit"), spec.required)

    def test_phrase_query_frames(self):
        asm = self.example(phrase.QUERY_VISITOR).replace(frames.ROOT, phrase.WIDTH_CALLERS[1])
        self.assertEqual(phrase.query_frames(asm, phrase.WIDTH_CALLERS[1]), (144, 88))
        with self.assertRaises(ValueError):
            phrase.query_frames(asm.replace("CALL ", "JMP "), phrase.WIDTH_CALLERS[1])
        self.assertIn("CHU13QueryBytes", phrase.QUERY.required)

    def test_phrase_width_frames(self):
        asm = self.example("encodeTokenPhrase").replace(frames.ROOT, phrase.UPSERT)
        self.assertEqual(phrase.width_frames(asm), (144, 88))
        inline = asm.replace("CALL ", "ch_u13_phrase_postings_index.go:275\t")
        self.assertEqual(phrase.width_frames(inline), (144, 0))
        with self.assertRaises(ValueError):
            phrase.width_frames(inline.replace(":275", ":265"))
        with self.assertRaises(ValueError):
            phrase.width_frames(asm.replace("CALL ", "JMP "))
        self.assertIn("CHU13Replay", phrase.WIDTH.required)
        self.assertIn("CHU13Width", phrase.WIDTH.required)

    def test_phrase_frame_decision(self):
        self.assertFalse(phrase.phrase_fits((376, 136), (376, 320)))
        self.assertFalse(phrase.phrase_fits((376, 136), (400, 88)))
        self.assertTrue(phrase.phrase_fits((376, 136), (368, 144)))
        self.assertFalse(phrase.phrase_fits((376, 0), (632, 0)))

    def test_phrase_direct_tokenizer(self):
        for arm, helper in (("primary", "tokenPostingsOrderedTokens"),
                            ("scratch", "tokenPostingsOrderedTokens"),
                            ("packed", "tokenPostingsPhraseTokens"),
                            ("staged", "tokenPostingsPhraseTokens")):
            self.assertEqual(phrase.tokenizer(arm), helper)
            asm = self.example(helper).replace(frames.ROOT, "(*TokenPostingsIndex).Upsert")
            self.assertEqual(phrase.phrase_frames(asm, arm), (144, 88))
            for bad in (asm.replace("CALL ", "JMP "), asm.replace(helper, "other"), asm + asm):
                with self.assertRaises(ValueError):
                    phrase.phrase_frames(bad, arm)

    def test_packed_timing_closed_before_build(self):
        with (patch("sys.argv", ["phrase_upsert_frames.py", "--packed", "paired"]),
              patch.object(phrase.os, "umask"), patch.object(phrase, "paired_binaries") as build):
            with self.assertRaisesRegex(SystemExit, "CP4424"):
                phrase.main()
            build.assert_not_called()

    def test_phrase_upsert_frame(self):
        symbol = "(*TokenPostingsIndex).Upsert"
        data = self.example().replace(frames.ROOT, symbol)
        self.assertEqual(frames.frame_size(data, symbol), 144)
        negative_add = data.replace("SUBQ $0x88", "ADDQ $-0x80")
        self.assertEqual(frames.frame_size(negative_add, symbol), 136)
        for bad in (data + data, data.replace("SUBQ $0x88", "ADDQ $0x88"), ""):
            with self.assertRaises(ValueError):
                frames.frame_size(bad, symbol)

    def example(self, helper="ValidateBloomFilterSnapshot"):
        return ("TEXT hatrie_cache/hat/hatDataStructure.NewBloomFilterFromSnapshot(SB) file.go\n"
                "  a  PUSHQ BP\n  b  MOVQ SP, BP\n  c  SUBQ $0x88, SP\n"
                f"  d  CALL hatrie_cache/hat/hatDataStructure.{helper}(SB)\n"
                f"TEXT hatrie_cache/hat/hatDataStructure.{helper}(SB) file.go\n"
                "  a  PUSHQ BP\n  b  MOVQ SP, BP\n  c  SUBQ $0x50, SP\n")

    def test_inspection_cannot_start_timing_or_instrumented_builds(self):
        for flags in ({}, {"parity_only": True, "race": True}, {"parity_only": True, "heap": True}):
            with self.assertRaisesRegex(ValueError, "ordinary parity"):
                frames.paired_binaries(frames.RPD197, frames.bloom_restore_overlay,
                                       inspect_binary=self.fail, **flags)

    def test_primary_and_overlay(self):
        self.assertEqual(frames.measure(self.example(), "primary"), (144, 88))
        reuse = self.example("decodeBloomSnapshot")
        self.assertEqual(frames.measure(reuse, "reuse"), (144, 88))
        with self.assertRaises(ValueError):
            frames.measure(reuse, "primary")

    def test_reject_ambiguous_or_missing_prologue_and_call(self):
        source = self.example()
        for bad in (source + source, source.replace("CALL ", "JMP "),
                    source.replace("SUBQ $0x88", "ADDQ $0x88"), ""):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                frames.measure(bad, "primary")

    def test_frame_tradeoffs(self):
        self.assertTrue(frames.fits((144, 88), (144, 88)))
        self.assertTrue(frames.fits((144, 88), (128, 72)))
        self.assertFalse(frames.fits((144, 88), (160, 72)))
        self.assertFalse(frames.fits((144, 88), (128, 104)))
