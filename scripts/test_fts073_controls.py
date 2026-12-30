import json
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock, patch

import fts073_controls as gate
import bloom_restore_frames as frames
import sql_prefix_stream as prefix
import sql_posting_tail
import sql_secondary_controls
import delta_single
import phrase_upsert_frames as phrase


class Controls(unittest.TestCase):
    def test_sql_posting_tail_prerequisite(self):
        with (patch("sys.argv", ["plan", "--plan", "paired"]),
              patch.object(sql_posting_tail.os, "umask"),
              patch.object(sql_secondary_controls, "require_fts205", side_effect=RuntimeError("pending")),
              patch.object(sql_posting_tail, "paired_binaries") as run,
              self.assertRaisesRegex(RuntimeError, "pending")):
            sql_posting_tail.main()
        run.assert_not_called()

    def test_sql_posting_tail_plan(self):
        self.check_sql_plan(gate.SQL_POSTING)

    def test_sql_row_helper_plan(self):
        spec = gate.SQL_ROW
        self.assertEqual(spec.receipt.parent.name, "sql-row-002")
        self.assertEqual(spec.candidate, "rowHelper")
        self.check_sql_plan(spec)
        with (patch("sys.argv", ["plan", "--row", "paired"]),
              patch.object(sql_posting_tail.os, "umask"),
              patch.object(sql_secondary_controls, "require_fts205", side_effect=AssertionError("reached queue")),
              self.assertRaisesRegex(RuntimeError, "CP4600")):
            sql_posting_tail.main()
        with (patch.object(gate, "check_host", side_effect=AssertionError("reached host gate")),
              self.assertRaisesRegex(RuntimeError, "CP4600")):
            gate.paired_binaries(spec, self.fail)

    def test_sql_position_plan(self):
        spec = gate.SQL_POSITION
        self.assertEqual(spec.receipt.parent.name, "sql-position-001")
        self.assertEqual(spec.benchmark, "BenchmarkSQLPosition")
        self.assertEqual(spec.candidate, "positionStream")
        self.check_sql_plan(spec)
        with (patch("sys.argv", ["plan", "--position", "paired"]),
              patch.object(sql_posting_tail.os, "umask"),
              patch.object(sql_secondary_controls, "require_fts205") as prerequisite,
              patch.object(sql_posting_tail, "paired_binaries", return_value=True) as run,
              self.assertRaises(SystemExit) as done):
            sql_posting_tail.main()
        self.assertEqual(done.exception.code, 0)
        prerequisite.assert_called_once_with()
        run.assert_called_once_with(spec, sql_posting_tail.position_overlay, parity_only=False)

    def test_sql_position_row_plan(self):
        spec = gate.SQL_POSITION_ROW
        self.assertEqual(spec.receipt.parent.name, "sql-position-row-003")
        self.assertEqual(spec.candidate, "splitPositionRow")
        self.check_sql_plan(spec)
        with (patch("sys.argv", ["plan", "--position-row", "paired"]),
              patch.object(sql_posting_tail.os, "umask"),
              patch.object(sql_secondary_controls, "require_fts205") as prerequisite,
              patch.object(sql_posting_tail, "paired_binaries", return_value=True) as run,
              self.assertRaises(SystemExit) as done):
            sql_posting_tail.main()
        self.assertEqual(done.exception.code, 0)
        prerequisite.assert_called_once_with()
        run.assert_called_once_with(spec, sql_posting_tail.position_row_overlay, parity_only=False)

    def test_sql_parts_plan(self):
        spec = gate.SQL_PARTS
        self.assertEqual(spec.receipt.parent.name, "sql-parts-002")
        self.assertIn("SQLCompositePairSnapshot", spec.required)
        self.assertEqual(spec.candidate, "encodedBuilder")
        self.assertEqual(spec.benchmark, "BenchmarkSQLCompositeScratch")
        self.check_sql_plan(spec, ("triple", "wide", "pair", "invalid", "empty", "reuse", "mixed"))
        with (patch("sys.argv", ["plan", "--parts", "paired"]),
              patch.object(sql_posting_tail.os, "umask"),
              patch.object(sql_secondary_controls, "require_fts205", side_effect=AssertionError("reached queue")),
              self.assertRaisesRegex(RuntimeError, "CP4599")):
            sql_posting_tail.main()
        with (patch.object(gate, "check_host", side_effect=AssertionError("reached host gate")),
              self.assertRaisesRegex(RuntimeError, "CP4599")):
            gate.paired_binaries(spec, self.fail)

    def test_sql_composite_plan(self):
        spec = gate.SQL_COMPOSITE
        self.assertEqual(spec.receipt.parent.name, "sql-composite-scratch-002")
        self.assertIn("SQLCompositePostingIdentity", spec.required)
        self.assertEqual(spec.candidate, "refreshScratch")
        self.assertEqual(spec.benchmark, "BenchmarkSQLCompositeScratch")
        self.check_sql_plan(spec, ("triple", "wide", "pair", "invalid", "empty", "reuse", "mixed"))
        with (patch("sys.argv", ["plan", "--composite", "paired"]),
              patch.object(sql_posting_tail.os, "umask"),
              patch.object(sql_secondary_controls, "require_fts205") as prerequisite,
              patch.object(sql_posting_tail, "paired_binaries", return_value=True) as run,
              self.assertRaises(SystemExit) as done):
            sql_posting_tail.main()
        self.assertEqual(done.exception.code, 0)
        prerequisite.assert_called_once_with()
        run.assert_called_once_with(spec, sql_posting_tail.composite_overlay, parity_only=False)

    def test_sql_consume_plan(self):
        spec = gate.SQL_CONSUME
        self.assertEqual(spec.receipt.parent.name, "sql-union-002")
        self.assertEqual(spec.candidate, "consumeWords")
        self.assertEqual(spec.benchmark, gate.SQL_UNION.benchmark)
        self.check_sql_plan(spec, gate.SQL_UNION.cells)
        with (patch("sys.argv", ["plan", "--consume", "paired"]),
              patch.object(sql_posting_tail.os, "umask"),
              patch.object(sql_secondary_controls, "require_fts205") as prerequisite,
              patch.object(sql_posting_tail, "paired_binaries", return_value=True) as run,
              self.assertRaises(SystemExit) as done):
            sql_posting_tail.main()
        self.assertEqual(done.exception.code, 0)
        prerequisite.assert_called_once_with()
        run.assert_called_once_with(spec, sql_posting_tail.consume_overlay, parity_only=False)

    def test_sql_union_plan(self):
        spec = gate.SQL_UNION
        self.assertEqual(spec.receipt.parent.name, "sql-union-001")
        self.assertEqual(spec.benchmark, "BenchmarkSQLPhraseUnion")
        self.assertEqual(spec.candidate, "unionWords")
        self.check_sql_plan(spec, ("overlap", "sparse", "dense", "boundary", "miss",
                                   "rows1", "rows63", "rows64", "rows65"))
        with (patch("sys.argv", ["plan", "--union", "paired"]),
              patch.object(sql_posting_tail.os, "umask"),
              patch.object(sql_secondary_controls, "require_fts205") as prerequisite,
              patch.object(sql_posting_tail, "paired_binaries", return_value=True) as run,
              self.assertRaises(SystemExit) as done):
            sql_posting_tail.main()
        self.assertEqual(done.exception.code, 0)
        prerequisite.assert_called_once_with()
        run.assert_called_once_with(spec, sql_posting_tail.union_overlay, parity_only=False)

    def check_sql_plan(self, spec, cells=("prefix", "repeat", "mixed", "empty", "distinct", "fold", "reuse")):
        self.assertEqual(spec.cells, cells)
        first = cells[0]
        self.assertEqual((spec.duration, spec.pairs, spec.core_intervals), ("200ms", 8, 12))
        self.assertTrue(spec.quiet_core and spec.wait_after_build)
        line = f"{spec.benchmark}/{first} 100 100 ns/op 80.2 cpu-ns/op 32 B/op 1 allocs/op"
        self.assertEqual(gate.parse(line, first, spec), (100, 80.2, 32, 1))
        for bad in ("", "0 cpu-ns/op", "nan cpu-ns/op"):
            with self.assertRaises(ValueError):
                gate.parse(line.replace("80.2 cpu-ns/op", bad), first, spec)
        base = (100, 100, 32, 1)
        for cell in spec.cells:
            limit = 90 if cell in cells[:2] else 105
            good = (limit, limit, 32, 1)
            self.assertTrue(gate.stable([(base, good)]*8, cell, spec))
            for i in range(4):
                bad = list(good)
                bad[i] += 1
                self.assertFalse(gate.stable([(base, bad)]*8, cell, spec))
        with tempfile.TemporaryDirectory() as tmp:
            sample = Mock(side_effect=[base]*len(spec.cells) + [base, (100, 94, 32, 1)])
            path = Path(tmp) / "controls.jsonl"
            self.assertFalse(gate.json_schedule(path, sample, dict, {}, spec))
            self.assertEqual(sample.call_count, len(spec.cells)+2)
            self.assertFalse(path.with_name("comparison.jsonl").exists())
        with tempfile.TemporaryDirectory() as tmp:
            calls = []

            def measure(name):
                calls.append(name)
                return base if name.endswith("/primary") else (90, 90, 32, 1)

            path = Path(tmp) / "controls.jsonl"
            self.assertTrue(gate.json_schedule(path, measure, dict, {}, spec))
            count = len(spec.cells) * (1 + 2 * spec.pairs)
            self.assertTrue(all(name.endswith("/primary") for name in calls[:count]))
            self.assertEqual(calls[count:count+2], [first + "/primary", first + "/" + spec.candidate])
            self.assertEqual(len(calls), count + len(spec.cells) * (2 + 2 * spec.pairs))

    def test_result_schedule(self):
        spec = phrase.RESULT
        self.assertEqual(spec.receipt.parent.name, "chu13result-001")
        self.assertEqual(spec.cells, phrase.EDGES.cells)
        self.check_position_gate(spec, phrase.result_overlay,
                                 ("appendcorpus", "appendnormalized", "freshcorpus", "freshnormalized"), count=37)
        with (patch("sys.argv", ["frames", "--result", "paired"]),
              patch.object(phrase.os, "umask"), patch.object(phrase, "paired_binaries", return_value=True) as run,
              self.assertRaises(SystemExit) as done):
            phrase.main()
        self.assertEqual(done.exception.code, 0)
        run.assert_called_once_with(spec, phrase.result_overlay)

    def test_edge_schedule(self):
        spec = phrase.EDGES
        self.assertEqual(spec.benchmark, "BenchmarkCHU13EdgePlan")
        self.assertEqual(spec.cells, phrase.MISS.cells + phrase.EDGE_EXTRA)
        self.assertEqual(spec.receipt.parent.name, "chu13edges-001")
        targets = ("appendnine", "visitnine") + tuple(api + c for api in ("append", "visit", "fresh")
                                                     for c in ("cut63", "cut64"))
        self.check_position_gate(spec, phrase.edge_overlay, targets, count=37)
        with (patch("sys.argv", ["frames", "--edges", "paired"]),
              patch.object(phrase.os, "umask"), patch.object(phrase, "paired_binaries", return_value=True) as run,
              self.assertRaises(SystemExit) as done):
            phrase.main()
        self.assertEqual(done.exception.code, 0)
        run.assert_called_once_with(spec, phrase.edge_overlay)

    def test_phrase_read_token_schedule(self):
        spec = phrase.READ_TOKENS
        targets = tuple(api + c for api in ("append", "visit") for c in ("nine", "first", "second", "last", "long"))
        self.assertEqual(spec.receipt.parent.name, "chu13tokens-001")
        self.check_position_gate(spec, phrase.read_tokens_overlay, targets, count=22)
        with (patch("sys.argv", ["frames", "--read-tokens", "paired"]),
              patch.object(phrase.os, "umask"), patch.object(phrase, "paired_binaries", return_value=True) as run,
              self.assertRaises(SystemExit) as done):
            phrase.main()
        self.assertEqual(done.exception.code, 0)
        run.assert_called_once_with(spec, phrase.read_tokens_overlay)

    def test_phrase_miss_schedule(self):
        spec = phrase.MISS
        self.assertEqual(spec.benchmark, "BenchmarkCHU13MissPlan")
        self.assertEqual((spec.candidate, spec.receipt.parent.name, spec.iterations),
                         ("firstID", "chu13miss-002", ()))
        self.check_position_gate(spec, phrase.miss_overlay,
                                 ("appendnine", "appendfirst", "visitnine", "visitfirst"), count=22)
        with patch.object(gate, "check_host", side_effect=AssertionError("unexpected host check")):
            for stale in (replace(spec, candidate="deferIDs"), replace(spec, benchmark=phrase.WIDTH.benchmark)):
                with self.assertRaisesRegex(RuntimeError, "CP4575"):
                    gate.paired_binaries(stale, phrase.miss_overlay)
        with (patch("sys.argv", ["phrase_upsert_frames.py", "--miss", "paired"]),
              patch.object(phrase.os, "umask"), patch.object(phrase, "paired_binaries", return_value=True) as run,
              self.assertRaises(SystemExit) as done):
            phrase.main()
        self.assertEqual(done.exception.code, 0)
        run.assert_called_once_with(spec, phrase.miss_overlay)

    def test_phrase_query_schedule(self):
        spec = phrase.QUERY
        self.assertEqual(spec.benchmark, "BenchmarkCHU13QueryPlan")
        self.assertEqual(spec.cells, tuple(api + c for api in ("append", "visit")
                                           for c in ("pair", "fit", "spill", "sixteen", "seventeen", "long", "wide")))
        self.assertEqual(spec.receipt.parent.name, "chu13query-002")
        self.assertEqual(spec.iterations, ())
        self.assertEqual(spec.parity_prefix, "CHU13QueryPlan/")
        self.assertTrue(set("CHU13Scratch/" + c for c in phrase.WIDTH.cells).issubset(spec.required))
        self.check_position_gate(spec, phrase.query_overlay,
                                 ("appendpair", "appendfit", "visitpair", "visitfit"), count=14)
        with (patch.object(gate, "check_host", side_effect=AssertionError("unexpected host check")),
              self.assertRaisesRegex(RuntimeError, "CP4573")):
            gate.paired_binaries(replace(spec, candidate="queryBytes"), phrase.query_overlay)
        with (patch("sys.argv", ["phrase_upsert_frames.py", "--query", "paired"]),
              patch.object(phrase.os, "umask"), patch.object(phrase, "paired_binaries", return_value=True) as run,
              self.assertRaises(SystemExit) as done):
            phrase.main()
        self.assertEqual(done.exception.code, 0)
        run.assert_called_once_with(spec, phrase.query_overlay)

    def test_prefix_scan_schedule(self):
        spec = prefix.SCAN
        self.assertEqual(spec.cells, tuple(prefix.CASES))
        self.assertEqual((spec.pairs, spec.duration), (8, "500ms"))
        self.assertEqual(spec.receipt, Path("recovery-artifacts/sql-prefix-scan-001/controls.jsonl"))
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
            self.check_pair(spec, prefix.overlay)
            select.assert_called_once_with(12)
            monitor.assert_called_once_with((20,), unittest.mock.ANY)
        for cell in spec.cells:
            limit = 90 if cell in ("early", "late", "miss", "repeat", "mixed") else 105
            for value in ((limit, 96, 3), (limit+1, 96, 3), (limit, 97, 3), (limit, 96, 4)):
                self.assertEqual(gate.stable([((100, 96, 3), value)]*8, cell, spec),
                                 value == (limit, 96, 3), cell)
        self.check_last_resource_mismatch(spec, 153)

    def test_contains_warm_batches(self):
        self.check_warm_batches(gate.CONTAINS_BATCHES)

    def test_regex_warm_batches(self):
        batches = gate.REGEX_BATCHES
        self.assertEqual(len(batches), 16)
        self.assertEqual(batches["literal_unicode"], 256)
        self.assertEqual(batches["suffix_unicode"], 256)
        self.check_warm_batches(batches)

    def check_warm_batches(self, batches):
        lines = [f"{cell} pair={pair} paused={str(pause).lower()} queries={count} bytes=6400 allocs=128 cycles={int(not pause)}"
                 for cell, count in batches.items() for pair in range(1, 9)
                 for pause in (pair % 2 == 0, pair % 2 != 0)]
        good = "\n".join(lines)
        gate.check_warm_batches([good, good], batches)
        for bad in (good.replace("6400", "6401", 1), good.replace("128", "129"),
                    "\n".join(lines[:-1]), good.replace("cycles=0", "cycles=1"),
                    "\n".join(reversed(lines)), good.replace("queries=", "queries=1", 1)):
            self.assertRaises(ValueError, gate.check_warm_batches, [good, bad], batches)

    def test_regex_collection_schedule(self):
        lines = [f"{cell} pair={pair} arm={arm} queries=256 bytes=6400 allocs=128 cycles=8"
                 for cell in gate.REGEX_BATCHES for pair in range(1, 9)
                 for arm in ("AB" if pair % 2 else "BA")]
        good = "\n".join(lines)
        gate.check_regex_collections([good, good])
        for bad in (good.replace("cycles=8", "cycles=9", 1), good.replace("cycles=8", "cycles=7"),
                    good.replace("bytes=6400", "bytes=6401", 1), good.replace("allocs=128", "allocs=129"),
                    good.replace("arm=B", "arm=A", 1), good.replace("queries=256", "queries=255"),
                    "\n".join(lines[:-1]), good + "\n" + lines[-1]):
            self.assertRaises(ValueError, gate.check_regex_collections, [good, bad])
        self.assertRaises(ValueError, gate.check_regex_collections, [good])

    def test_packed_phrase_gate(self):
        spec = phrase.PACKED
        for cell in spec.cells:
            saved = 0 if cell in ("base", "ranked") else 2
            for ns, size, count, ok in ((105, 96, 12-saved, True), (106, 96, 12-saved, False),
                                        (100, 97, 12-saved, False), (100, 96, 13-saved, False)):
                pairs = [((100, 96, 12), (ns, size, count))] * 8
                self.assertEqual(gate.stable(pairs, cell, spec), ok, cell)
        self.check_pair(spec, phrase.packed_overlay)
        self.check_last_resource_mismatch(spec, 136)

    def test_tail_phrase_gate(self):
        spec = phrase.TAIL
        self.assertEqual(spec, replace(phrase.PACKED, candidate="tail", quiet_core=True, core_intervals=12,
                                       required=phrase.PACKED.required + ("CHU13Lifecycle",),
                                       test_pattern=phrase.PACKED.test_pattern.replace("CHU13Packed", "CHU13Packed|CHU13Lifecycle"),
                                       iterations=(131072, 131072, 131072, 131072, 524288, 16384, 524288, 524288),
                                       duration="fixed", receipt=Path("recovery-artifacts/chu13tail-001/controls.jsonl")))
        with (patch("sys.argv", ["phrase_upsert_frames.py", "--tail", "paired"]),
              patch.object(phrase.os, "umask"), patch.object(phrase, "paired_binaries") as build):
            with self.assertRaises(SystemExit) as result:
                phrase.main()
            self.assertEqual(result.exception.code, 0)
            build.assert_called_once_with(spec, phrase.tail_overlay)
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {})):
            self.check_pair(spec, phrase.tail_overlay)
            select.assert_called_once_with(12)
        self.check_last_resource_mismatch(spec, 136)

    def test_subscription_fixed_work(self):
        with patch.object(gate, "paired_binaries") as build:
            with self.assertRaisesRegex(RuntimeError, "CP4374"):
                gate.subscription_run("paired")
            build.assert_not_called()
            gate.subscription_run("paired-002")
            spec, overlay = build.call_args.args
        self.assertEqual(spec, replace(gate.SUB001, quiet_core=True, core_intervals=12,
                                       duration="fixed", iterations=(1024, 1024, 131072, 16384,
                                                                     16384, 16384, 16384, 2097152),
                                       receipt=Path("recovery-artifacts/sub001-002/controls.jsonl")))
        self.assertIs(overlay, gate.subscription_overlay)
        for cell, count in zip(spec.cells, spec.iterations, strict=True):
            for n in (count - 1, count + 1):
                with self.assertRaises(ValueError):
                    gate.parse(f"{spec.benchmark}/{cell} {n} 100 ns/op 64 B/op 2 allocs/op", cell, spec)
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {})):
            self.check_pair(spec, overlay)
            select.assert_called_once_with(12)

    def test_contains_fixed_schedule(self):
        spec = self.check_fixed_search(gate.FTS135, gate.contains_overlay, "fts135-002",
                                       (2048, 256, 256, 256, 2048, 2048, 256, 8192))
        self.assertEqual(spec.cells, ("early", "late", "absent", "eight", "nine", "single32", "single256", "unicode"))
        self.assertIn("FTS135Preparation", spec.required)
        self.assertEqual(spec.pairs, 8)

    def test_dense_window_schedule(self):
        spec = self.check_fixed_search(gate.FTS147, gate.posting_window_overlay, "fts147-002",
                                       (4096, 4096, 4096, 4096, 65536, 4096, 4096, 1048576))
        self.assertIn("FTS147Capacity", spec.required)

    def test_token_class_schedule(self):
        spec = self.check_fixed_search(gate.FTS151, gate.token_classes_overlay, "fts151-002",
                                       (524288, 524288, 524288, 8388608, 524288, 131072, 131072, 262144))
        for name in ("FTS159Boundaries", "CHU13PhrasePostingsIndexMatchesContiguousNormalizedTokens",
                     "CHU48RankedTokenPostingsIndexScoreOrder"):
            self.assertIn(name, spec.required)
            self.assertRegex("Test" + name, spec.test_pattern)
        self.assertEqual(gate.FTS159.required.count("FTS159Boundaries"), 1)

    def check_fixed_search(self, base, overlay, directory, counts):
        with patch.object(gate, "paired_binaries") as build:
            with self.assertRaisesRegex(RuntimeError, "001 closed"):
                gate.search_run(base, overlay, "paired")
            build.assert_not_called()
            gate.search_run(base, overlay, "paired-002")
            spec = build.call_args.args[0]
            build.assert_called_once_with(spec, overlay)
        self.assertEqual(spec.receipt.parent.name, directory)
        self.assertEqual(spec.iterations, counts)
        for cell, count in zip(spec.cells, spec.iterations, strict=True):
            with self.assertRaises(ValueError):
                gate.parse(f"{spec.benchmark}/{cell} {count-1} 100 ns/op 64 B/op 2 allocs/op", cell, spec)
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
            self.check_pair(spec, overlay)
            select.assert_called_once_with(12)
            monitor.assert_called_once_with((20,), unittest.mock.ANY)
        self.check_last_resource_mismatch(spec, 136)
        return spec

    def test_search_schedule_002(self):
        for base, overlay in ((gate.FTS114, gate.required_posting_overlay),
                              (gate.FTS148, gate.ranked_sparse_overlay),
                              (gate.FTS149, gate.phrase_pair_overlay),
                              (gate.FTS159, gate.single_token_overlay)):
            with self.subTest(benchmark=base.benchmark):
                spec = replace(base, duration="500ms", quiet_core=True, core_intervals=12,
                               receipt=Path(str(base.receipt).replace("-001/", "-002/")))
                self.assertNotEqual(base.receipt, spec.receipt)
                with patch.object(gate, "paired_binaries") as build:
                    with self.assertRaisesRegex(RuntimeError, "001 closed"):
                        gate.search_run(base, overlay, "paired")
                    build.assert_not_called()
                    gate.search_run(base, overlay, "paired-002")
                    build.assert_called_once_with(spec, overlay)
                with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
                      patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
                    self.check_pair(spec, overlay)
                    select.assert_called_once_with(12)
                    monitor.assert_called_once_with((20,), unittest.mock.ANY)

    def test_ranked_preflight(self):
        with (tempfile.TemporaryDirectory() as tmp,
              patch.object(gate, "FTS205", replace(gate.FTS205, receipt=Path(tmp) / "controls.jsonl")),
              patch.object(gate, "check_host", return_value={"runnable": 5}) as host,
              patch.object(gate, "select_quiet_core", return_value=(4, (20,), {"peak": 0.04})) as select,
              patch.object(gate, "paired_binaries", side_effect=AssertionError("unexpected build"))):
            info = gate.ranked_preflight()
            select.assert_called_once_with(12)
            self.assertEqual((info["cpu"], info["siblings"], info["selection"]["peak"]), (4, (20,), 0.04))
            self.assertEqual(list(Path(tmp).iterdir()), [])
            select.side_effect = RuntimeError("no physical core")
            with self.assertRaisesRegex(RuntimeError, "no physical core"):
                gate.ranked_preflight()
            host.side_effect = RuntimeError("host busy")
            with self.assertRaisesRegex(RuntimeError, "host busy"):
                gate.ranked_preflight()
            self.assertEqual(select.call_count, 2)
            for path in (gate.FTS205.receipt, gate.FTS205.receipt.with_name("comparison.jsonl")):
                with patch.object(Path, "exists", lambda p: p == path):
                    with self.assertRaises(FileExistsError):
                        gate.ranked_preflight()

    def test_search_core_late_activity(self):
        samples = [{0: (100*i, 100*i), 1: (100*i, 100*i)} for i in range(13)]
        samples[-1][1] = (1200, 1194)
        with (patch.object(gate.os, "sched_getaffinity", return_value={0}),
              patch.object(Path, "read_text", return_value="3"),
              patch.object(gate.time, "sleep") as wait,
              patch.object(gate, "check_host") as host,
              patch.object(gate, "read_proc_stat_cpu_times", side_effect=samples)):
            with self.assertRaisesRegex(RuntimeError, "no physical core"):
                gate.select_quiet_core(12)
            self.assertEqual(host.call_count, 12)
            self.assertEqual(wait.call_args_list, [unittest.mock.call(0.5)] * 12)

    def test_bloom_schedule_002(self):
        spec = replace(gate.RPD197, duration="1s", quiet_core=True,
                       receipt=Path("recovery-artifacts/rpd197-002/controls.jsonl"))
        with patch.object(gate, "paired_binaries") as build:
            with self.assertRaisesRegex(RuntimeError, "CP4350"):
                gate.bloom_run("paired")
            build.assert_not_called()
            gate.bloom_run("paired-002")
            build.assert_called_once_with(spec, gate.bloom_restore_overlay)
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
            self.check_pair(spec, gate.bloom_restore_overlay)
            select.assert_called_once()
            monitor.assert_called_once()

    def test_core_selection_includes_disallowed_sibling(self):
        # CPU 0 itself is idle but its sibling 16 is busy in interval two.
        topology = {0: (0, 16), 1: (1, 17)}
        samples = [{cpu: (i * 100, i * 100 - (12 if cpu == 16 and i >= 2 else 0))
                    for cpu in (0, 1, 16, 17)} for i in range(4)]
        cpu, siblings, _ = gate.rank_cores(topology, samples)
        self.assertEqual((cpu, siblings), (1, (17,)))
        del samples[2][17]
        with self.assertRaises(RuntimeError):
            gate.rank_cores(topology, samples)
        with self.assertRaises(RuntimeError):
            gate.rank_cores(topology, samples[:2])

    def test_physical_core_mask_and_host_gates(self):
        samples = [{0: (i * 100, i * 95), 32: (i * 100, i * 100)} for i in range(4)]
        with (patch.object(gate.os, "sched_getaffinity", return_value={0}),
              patch.object(Path, "read_text", return_value="00000001,00000001\n"),
              patch.object(gate.time, "sleep") as wait,
              patch.object(gate, "check_host") as host,
              patch.object(gate, "read_proc_stat_cpu_times", side_effect=samples)):
            cpu, siblings, stats = gate.select_quiet_core()
            self.assertEqual((cpu, siblings, stats["peak"]), (0, (32,), 0.05))
            self.assertAlmostEqual(stats["mean"], 0.025)
            self.assertEqual(host.call_count, 3)
            self.assertEqual(wait.call_count, 3)
        with patch.object(gate, "read_proc_stat_cpu_times", return_value={}):
            with self.assertRaisesRegex(ValueError, "missing CPU"):
                gate.sibling_monitor((32,), lambda: {})()

    def test_sibling_interval_gate(self):
        with patch.object(gate, "read_proc_stat_cpu_times",
                          side_effect=[{3: (0, 0)}, {3: (100, 95)}, {3: (200, 189)}]):
            check = gate.sibling_monitor((3,), lambda: {"runnable": 4})
            sample = check()
            self.assertEqual(sample["runnable"], 4)
            self.assertEqual(sample["sibling_busy"], 0.05)
            with self.assertRaisesRegex(RuntimeError, "sibling"):
                check()
        with self.assertRaisesRegex(RuntimeError, "host"):
            gate.sibling_monitor((), Mock(side_effect=RuntimeError("host")))()

    def test_capture_schedule_002(self):
        spec = replace(gate.RPD167, duration="500ms",
                       receipt=Path("recovery-artifacts/rpd167-002/controls.jsonl"))
        with patch.object(gate, "paired_binaries") as build:
            gate.capture_header_run("paired-002")
            build.assert_called_once_with(spec, gate.capture_header_overlay)
        self.check_pair(spec, gate.capture_header_overlay)
        with patch.object(gate, "check_host", side_effect=RuntimeError("host gate closed")), \
                patch.object(gate.subprocess, "run") as compile_go, \
                patch.object(gate.tempfile, "TemporaryDirectory") as scratch, \
                patch.object(Path, "exists", return_value=False):
            with self.assertRaisesRegex(RuntimeError, "host gate closed"):
                gate.capture_header_run("paired-002")
            scratch.assert_not_called()
            compile_go.assert_not_called()

    def test_closed_capture_timing(self):
        with patch.object(gate, "paired_binaries") as build:
            with self.assertRaisesRegex(RuntimeError, "CP4327"):
                gate.capture_header_run("paired")
            build.assert_not_called()
            gate.capture_header_run("heap")
            build.assert_called_once_with(gate.RPD167, gate.capture_header_overlay, True, False, heap=True)

    def test_closed_spool_timing(self):
        with patch.object(gate, "paired_binaries") as build:
            with self.assertRaisesRegex(RuntimeError, "CP4317"):
                gate.spool_run("paired")
            build.assert_not_called()
            gate.spool_run("heap")
            build.assert_called_once_with(gate.RPD149, gate.spool_overlay, True, False, heap=True)

    def test_spool_profile(self):
        line = "RPD149-heap capture=263000 ingest=600 released=0 buffers=262144,0,0\n"
        passed = "--- PASS: TestPebbleSpoolHeap (1.00s)\n"
        self.assertEqual(gate.spool_sample(line + passed), (263000, 600, 0, 262144, 0, 0))
        for invalid in (line, passed, line + line + passed, line.replace("262144", "0") + passed,
                        line.replace("600", "0") + passed, line.replace("262144,0", "262144,262144") + passed):
            with self.assertRaises(ValueError):
                gate.spool_sample(invalid)

    def test_spool_order(self):
        calls = []

        def run(args, env, **kwargs):
            self.assertEqual(env["RPD149_HEAP"], "concurrent")
            self.assertEqual(env["GODEBUG"], "memprofilerate=1")
            calls.append(args[0])
            extra = 262144 if len(calls) == 15 else 0
            line = f"RPD149-heap capture=263000 ingest={600+extra} released=0 buffers=262144,{extra},0\n"
            return Mock(returncode=0, stdout=line + "--- PASS: TestPebbleSpoolHeap (1.00s)\n")

        with patch.object(gate.subprocess, "run", run), patch("builtins.print"):
            self.assertFalse(gate.spool_heap({"primary": "a", "window": "b"}, ".", {}))
        self.assertEqual(calls, list("abba" * 4))

    def test_closed_compact_timing(self):
        with patch.object(gate, "paired_binaries") as build:
            with self.assertRaisesRegex(RuntimeError, "CP4311"):
                gate.compact_run("paired")
            build.assert_not_called()
            gate.compact_run("heap")
            build.assert_called_once_with(gate.RPD132, gate.compact_reader_overlay, True, False, heap=True)

    def test_compact_heap_order(self):
        calls = []

        def run(args, env, **kwargs):
            mode = env["RPD132_HEAP"]
            calls.append((mode, args[0]))
            self.assertEqual(env["GODEBUG"], "memprofilerate=1")
            held = 12288 if mode == "cold" else 98304
            extra = 16 if len(calls) == 31 else 0
            line = f"RPD132-heap {mode} startup=144 held={held} released={extra}\n"
            return Mock(returncode=0, stdout=line + "--- PASS: TestCompactReadRetainedHeap (0.01s)\n")

        with patch.object(gate.subprocess, "run", run), patch("builtins.print"):
            self.assertFalse(gate.compact_heap({"primary": "a", "weak": "b"}, ".", {}))
        self.assertEqual(calls, [(mode, arm) for mode in ("cold", "concurrent") for arm in "abba"*4])

    def test_compact_heap(self):
        line = "    fixture.go:13: RPD132-heap cold startup=144 held=12288 released=0\n"
        passed = "--- PASS: TestCompactReadRetainedHeap (0.01s)\n"
        self.assertEqual(gate.compact_heap_sample(line + passed, "cold"), (144, 12288, 0))
        for invalid in (line, passed, line + line + passed, line.replace("cold", "concurrent") + passed,
                        line.replace("12288", "0") + passed, line.replace("144", "0") + passed):
            with self.assertRaises(ValueError):
                gate.compact_heap_sample(invalid, "cold")
        base = (144, 12288, 0)
        for sample in (base, (160, 12288, 0), (144, 12289, 0), (144, 12288, 1)):
            self.assertEqual(gate.compact_heap_passes([(base, base)] * 7 + [(base, sample)]), sample == base)
        self.assertFalse(gate.compact_heap_passes([(base, base)] * 7))

    def test_strict_schedule_stops_after_first_failed_workload(self):
        for spec in (gate.FTS109, gate.FTS110, gate.FTS111, gate.FTS112, gate.FTS113,
                     gate.FTS114, gate.FTS208, gate.FTS147, gate.FTS148, gate.FTS149, gate.FTS150, gate.FTS151, gate.FTS159, gate.FTS160, gate.FTS173, gate.FTS179, gate.RPD186, gate.RPD197, gate.FTS122, gate.FTS123, gate.FTS142, gate.FTS127, gate.FTS128, gate.FTS143, gate.FTS129, gate.FTS153, gate.FTS133, gate.FTS134, gate.FTS146, gate.FTS135, gate.RPD159, gate.RPD101, gate.RPD102, gate.RPD132, gate.RPD149, gate.RPD150, gate.RPD167, gate.SUB001,
                     gate.TR023G, gate.FTS194, gate.FTS195, gate.RPD202, gate.RPD202D, gate.JRN001, gate.JRN002, gate.JRN003):
            for comparison in (False, True):
                with self.subTest(name=spec.benchmark, comparison=comparison), \
                        tempfile.TemporaryDirectory() as tmp, patch.object(gate.os, "fsync"):
                    path = Path(tmp) / "controls.jsonl"
                    calls = []

                    def measure(name):
                        calls.append(name)
                        cell, arm = name.split("/")
                        if not comparison:
                            return (100, 97 if len(calls) == len(spec.cells) + 32 else 96, 3)
                        if arm == "primary":
                            if spec in (gate.RPD202, gate.RPD202D):
                                return 100, 1248, 5
                            return 100, 96, 3
                        return (106 if cell == spec.cells[1] else 90, 96, 3)

                    self.assertFalse(gate.json_schedule(path, measure, dict, {}, spec))
                    output = path.with_name("comparison.jsonl")
                    self.assertEqual(output.exists(), comparison)
                    # Warm all cases, then complete eight pairs on each of two cases.
                    # A comparison also requires a full successful control phase.
                    expected = len(spec.cells) + 32
                    if comparison:
                        expected += 18 * len(spec.cells)
                    self.assertEqual(len(calls), expected)
                    rows = (output if comparison else path).read_text().splitlines()
                    receipt = json.loads(rows[-1])
                    self.assertEqual(receipt["status"], "rejected")
                    self.assertEqual(receipt["stable"], {spec.cells[0]: True, spec.cells[1]: False})
                    self.assertEqual(receipt["unmeasured"], list(spec.cells[2:]))
                    with self.assertRaises(FileExistsError):
                        gate.json_schedule(path, measure, dict, {}, spec)
                    self.assertEqual(len(calls), expected)

    def test_journal_plain_overlay(self):
        with tempfile.TemporaryDirectory() as tmp:
            flag = gate.journal_plain_overlay(tmp)
            overlay = json.loads(Path(flag.split("=", 1)[1]).read_text())["Replace"]
            source = Path("hat/hatJournal/reader.go").resolve()
            self.assertEqual(list(overlay), [str(source)])
            code = Path(overlay[str(source)]).read_text()
            guard = "\tif _, plain := reader.source.(*os.File); plain {\n\t\treturn -1\n\t}\n"
            self.assertIn(guard + "\tif physical, ok := reader.source.", code)
            self.assertEqual(code.replace(guard, "", 1), source.read_text())

    def test_journal_physical_overlay(self):
        with tempfile.TemporaryDirectory() as tmp:
            flag = gate.journal_physical_overlay(tmp)
            overlay = json.loads(Path(flag.split("=", 1)[1]).read_text())["Replace"]
            source = Path("hat/hatCache/journal.go").resolve()
            self.assertEqual(list(overlay), [str(source)])
            code = Path(overlay[str(source)]).read_text()
            start = code.index("func scanCommandJournalEntriesWithEncryption(")
            scan = code[start:code.index("\n}", start)]
            self.assertEqual(scan.count("file.(interface{ PhysicalBytes() int64 })"), 1)
            self.assertLess(scan.index("physical, hasPhysical :="), scan.index("for {"))
            self.assertEqual(scan.count("if hasPhysical {"), 2)
            self.assertEqual(scan.count("physical.PhysicalBytes()"), 2)

    def test_journal_site_profile(self):
        data = ("journal-total many 128 320\n"
                "journal-site 64 open:7 > scan:2\n"
                "journal-site 128 open:7 > scan:2\n"
                "journal-site 96 decode:8\n"
                "--- PASS: TestJournalAllocationSites (0.01s)\n")
        self.assertEqual(gate.journal_sites(data, "many"),
                         (320, {"open:7 > scan:2": 192, "decode:8": 96}))
        for bad in ("", data * 2, data.replace("320", "64"), data.replace("many", "late"),
                    data.replace("128 320", "1 320"), data.replace("PASS", "FAIL")):
            with self.assertRaises(ValueError):
                gate.journal_sites(bad, "many")

    def test_journal_batch_control(self):
        rows = [(64000, 1280)] * 10
        self.assertTrue(gate.journal_batch_match("many", rows, [(64063, 1343)] * 10))
        for changed in ((64064, 1280), (63999, 1280), (64000, 1344), (64000, 1279)):
            self.assertFalse(gate.journal_batch_match("many", rows, rows[:-1] + [changed]))
        self.assertFalse(gate.journal_batch_match("many", rows[:-1], rows[:-1]))
        with tempfile.TemporaryDirectory() as tmp:
            flag = gate.journal_control_overlay(tmp)
            self.assertTrue(flag.startswith("-overlay="))
            self.assertEqual(json.loads(Path(flag.split("=", 1)[1]).read_text()), {"Replace": {}})

    def test_journal_cost_thresholds(self):
        for spec, minimum in ((gate.JRN001, (512, 1)), (gate.JRN003, (512, 64))):
            check = gate.journal_resources(spec)
            for cell in spec.cells:
                delta = minimum if cell in ("many", "late") else (0, 0)
                before = [(2048, 100)] * 10
                size, count = 2048 - delta[0], 100 - delta[1]
                after = [(size, count)] * 10
                self.assertTrue(check(cell, before, after))
                for bad in ((size + 1, count), (size, count + 1)):
                    self.assertFalse(check(cell, before, after[:-1] + [bad]))
        with self.assertRaises(ValueError):
            gate.journal_resources(gate.JRN002)

    def test_journal_physical_retired(self):
        with (patch.object(gate, "check_host", side_effect=AssertionError("unexpected timing")),
              self.assertRaisesRegex(RuntimeError, "CP4625 closed")):
            gate.paired_binaries(gate.JRN004, gate.journal_physical_overlay)

    def test_journal_payload_retired(self):
        with (patch.object(gate, "check_host", side_effect=AssertionError("unexpected timing")),
              self.assertRaisesRegex(RuntimeError, "CP4621 closed")):
            gate.paired_binaries(gate.JRN002, gate.journal_payload_overlay)

    def test_journal_payload(self):
        spec = gate.JRN002
        self.assertEqual(spec.cells, gate.JRN001.cells)
        self.assertIn("JRN002RetainedEntries", spec.required)
        with patch.object(gate, "check_journal_timing"):
            self.check_pair(spec, gate.journal_payload_overlay)
        self.check_journal_savings(spec, 1088, 34)

    def test_journal_size(self):
        spec = gate.JRN003
        self.assertEqual(spec.cells, gate.JRN001.cells)
        self.assertIn("JRN003Size", spec.required)
        self.check_pair(spec, gate.journal_size_overlay)
        self.check_journal_savings(spec, 576, 66)

    def check_journal_savings(self, spec, baseline_bytes, baseline_allocs):
        for cell in spec.cells:
            base = (100, baseline_bytes, baseline_allocs)
            size, allocs = (64, 2) if cell in ("many", "late") else base[1:]
            good = (105, size, allocs)
            self.assertTrue(gate.stable([(base, good)] * 8, cell, spec))
            self.assertFalse(gate.stable([(base, (106, size, allocs))] * 8, cell, spec))
            for bad in ((105, size+1, allocs), (105, size, allocs+1)):
                self.assertFalse(gate.stable([(base, good)] * 7 + [(base, bad)], cell, spec))

    def test_journal_scan(self):
        spec = gate.JRN001
        self.assertEqual((len(set(spec.cells)), spec.pairs, spec.duration), (8, 8, "200ms"))
        self.check_pair(spec, gate.journal_scan_overlay)
        for cell in spec.cells:
            base = (100, 576, 3)
            size, allocs = (64, 2) if cell in ("many", "late") else (576, 3)
            good = (105, size, allocs)
            self.assertTrue(gate.stable([(base, good)] * 8, cell, spec))
            for bad in ((106, size, allocs), (105, size+1, allocs), (105, size, allocs+1)):
                self.assertFalse(gate.stable([(base, bad)] * 8, cell, spec))

    def test_subscription_transfer(self):
        spec = gate.SUB001
        self.assertEqual((len(set(spec.cells)), spec.pairs, spec.duration), (8, 8, "200ms"))
        self.check_pair(spec, gate.subscription_overlay)
        for cell in spec.cells:
            limit = 90 if cell in ("large", "fanout") else 105
            for value, passed in (((limit, 96, 3), True), ((limit+1, 96, 3), False),
                                  ((limit, 97, 3), False), ((limit, 96, 4), False)):
                self.assertEqual(gate.stable([((100, 96, 3), value)]*8, cell, spec), passed, cell)
        self.check_last_resource_mismatch(spec, 136)

    def test_position_exhaustion(self):
        self.check_position_gate(gate.FTS122, gate.position_overlay, ("exhausted", "third"))

    def test_compact_reader_reuse(self):
        self.check_position_gate(gate.RPD132, gate.compact_reader_overlay, ("small", "batch", "noise"))

    def test_capture_header(self):
        for cell in ("small", "batch", "medium"):
            self.assertIn("RPD150FallbackSave/" + cell, gate.RPD167.required)
        self.check_position_gate(gate.RPD167, gate.capture_header_overlay, ("small", "batch", "medium"))
        self.assertNotIn(gate.RPD167.receipt, (gate.RPD149.receipt, gate.RPD150.receipt))

    def test_bloom_restore(self):
        self.check_position_gate(gate.RPD197, gate.bloom_restore_overlay, ("partial", "medium", "large"))
        self.assertIn("RPD197Errors", gate.RPD197.required)

    def test_batch_observation(self):
        self.check_position_gate(gate.RPD186, gate.batch_observation_overlay, ("kilo", "tail", "mixed"))
        self.assertIn("RPD186Concurrent", gate.RPD186.required)
        self.assertIn("MetricsBatchBucketParity", gate.RPD186.required)

    def test_radius_build_settling(self):
        busy = "9.32 7.49 7.11 5/100"
        ready = "6.5 7 7 5/100"
        with (patch.object(gate.os, "cpu_count", return_value=32),
              patch.object(gate.time, "sleep") as sleep,
              patch.object(gate.Path, "read_text") as read):
            read.side_effect = [busy, ready, "7 7 7 9/100", ready, ready]
            samples = gate.postbuild_ready_samples()
            self.assertEqual([s["runnable"] for s in samples], [5, 5, 9, 5, 5])
            self.assertEqual(sleep.call_count, 4)
            sleep.assert_called_with(10)
            sleep.reset_mock()
            read.side_effect = [busy] * 6 + [ready]
            with self.assertRaisesRegex(RuntimeError, "settle"):
                gate.postbuild_ready_samples()
            self.assertEqual(sleep.call_count, 6)
            sleep.reset_mock()
            read.side_effect = ["invalid"]
            with self.assertRaises(ValueError):
                gate.postbuild_ready_samples()
            read.side_effect = ["8 7 7 5/100", ready, ready]
            self.assertEqual(len(gate.postbuild_ready_samples()), 3)
            self.assertEqual(sleep.call_count, 2)
            read.side_effect = [ready]
            with patch.object(gate.os, "cpu_count", return_value=16):
                with self.assertRaisesRegex(RuntimeError, "host gate closed"):
                    gate.postbuild_ready_samples()
            self.assertEqual(sleep.call_count, 2)

    def test_prepared_radius(self):
        self.check_position_gate(gate.FTS179, gate.radius_overlay, ("dense", "mixed", "dateline"))
        self.assertIn("FTS179Thresholds", gate.FTS179.required)

    def test_register_validation(self):
        self.check_position_gate(gate.FTS173, gate.register_validation_overlay, ("dense", "sparse", "large"))
        self.assertIn("FTS173Ranks", gate.FTS173.required)

    def test_time_series_endpoints(self):
        self.check_position_gate(gate.FTS160, gate.bucket_endpoint_overlay, ("empty", "sparse", "partial"))
        self.assertIn("FTS160Edges", gate.FTS160.required)

    def test_single_token_rejection(self):
        self.check_position_gate(gate.FTS159, gate.single_token_overlay, ("pair", "long", "broken"))
        self.assertIn("FTS159Boundaries", gate.FTS159.required)
        self.assertIn("CH025TokenPostingsIndexConcurrentMixedOperations", gate.FTS159.required)

    def test_token_classes(self):
        self.check_position_gate(gate.FTS151, gate.token_classes_overlay, ("numeric", "identifiers", "punctuation"))
        self.assertIn("FTS151Runes", gate.FTS151.required)
        self.assertIn("CH025TokenPostingsIndexConcurrentMixedOperations", gate.FTS151.required)

    def test_ranked_byte(self):
        self.check_position_gate(gate.FTS150BYTE, gate.ranked_byte_overlay, ("wide", "repeated", "boundary"), count=10)
        self.assertEqual(gate.FTS150BYTE.receipt, Path("recovery-artifacts/fts150byte-001/controls.jsonl"))

    def test_ranked_cap_schedule(self):
        spec = gate.FTS150CAP
        self.assertEqual(spec.cells, gate.FTS150DELAY.cells)
        self.assertEqual(spec.receipt.parent.name, "fts150cap-001")
        self.check_position_gate(spec, gate.ranked_cap_overlay, ("absent128", "last128", "first128"), count=15)

    def test_ranked_component_drift(self):
        samples = [{("primary", cell): 100 for cell in gate.FTS150DELAY.cells} for _ in range(2)]
        samples[1]["primary", "lastPair"] += 1
        with patch.object(frames, "compare_query_memory", side_effect=samples), self.assertRaisesRegex(RuntimeError, "drift"):
            frames.compare_delay_components()

    def test_ranked_cap_components(self):
        source = gate.ranked_insertion_source()
        for narrow in (False, True):
            with tempfile.TemporaryDirectory() as tmp:
                gate.ranked_cap_overlay(tmp, narrow=narrow)
                trial = (Path(tmp) / source.name).read_text()
            original = gate.ranked_narrow_source()[1] if narrow else source.read_text()
            bound = "min(len(index.termIDs), len(queryTokens))"
            self.assertEqual(trial.count(bound), 2)
            self.assertEqual(trial.replace(bound, "len(queryTokens)"), original)

    def test_ranked_delay(self):
        spec = gate.FTS150DELAY
        self.assertEqual(spec.cells[:10], gate.FTS150MAP.cells)
        self.check_position_gate(spec, gate.ranked_delay_overlay,
                                 ("absent128", "last128", "lastPair", "first128", "lateRepeat"), count=15)
        with tempfile.TemporaryDirectory() as tmp:
            gate.ranked_delay_overlay(tmp)
            trial = (Path(tmp) / gate.ranked_insertion_source().name).read_text()
        self.assertLess(trial.index("make([]tokenPostingsRankTerm"),
                        trial.index("for tokenIndex, token := range queryTokens"))
        self.assertIn("queryFrequencies = queryFrequencies[1:]", trial)
        self.assertIn("min(len(index.termIDs), len(queryTokens))", trial)
        self.assertIn("queryPositions := make(map[uint32]uint32, size)", trial)
        self.assertIn("score := tokenPostingsBM25ScoreNarrow(", trial)

    def test_ranked_links(self):
        for spec, overlay in ((gate.FTS150LINKS, gate.ranked_links_overlay), (gate.FTS150MAP, gate.ranked_map_overlay)):
            self.assertEqual(spec.cells, (*gate.FTS150.cells, "spread", "collision"))
            self.check_position_gate(spec, overlay, ("wide", "repeated", "boundary"), count=10)
        self.assertIn("FTS150Links", gate.FTS150LINKS.required)
        self.assertEqual(gate.FTS150MAP.cells, gate.FTS150LINKS.cells)

    def test_ranked_positions(self):
        self.check_position_gate(gate.FTS150, gate.ranked_positions_overlay, ("wide", "repeated", "boundary"),
                                 retired="CP4503")
        self.assertIn("FTS150LastSlot", gate.FTS150.required)
        self.assertIn("FTS148Concurrent", gate.FTS150.required)

    def test_phrase_pair_updates(self):
        self.check_position_gate(gate.FTS149, gate.phrase_pair_overlay, ("run", "alternating", "dense"))
        self.assertIn("FTS149Concurrent", gate.FTS149.required)
        self.assertIn("FTS149Lifecycle", gate.FTS149.required)

    def test_ranked_blocks_plan(self):
        spec = gate.FTS147BLOCKS
        self.assertEqual(spec.cells, ("overlap", "insert", "retained", "mixed", "single", "oneBlock"))
        self.assertEqual(spec.receipt.parent.name, "fts147blocks-001")
        self.assertIn("FTS147SeedAfterSparse", spec.required)
        with tempfile.TemporaryDirectory() as tmp:
            gate.ranked_blocks_overlay(tmp)
            trial = (Path(tmp) / gate.ranked_insertion_source().name).read_text()
        self.assertLess(trial.index("c.cardinality <= roaringBitmapArrayMaxSize"),
                        trial.index("out.containers = make("))
        self.assertIn("words := *c.bits", trial)
        self.check_position_gate(spec, gate.ranked_blocks_overlay, ("overlap", "insert"), count=6)

    def test_ranked_find_plan(self):
        spec = gate.FTS147FIND
        self.assertEqual(spec.cells, gate.FTS147SEED.cells)
        self.assertEqual(spec.receipt.parent.name, "fts147find-001")
        self.assertIn("FTS147SeedAfterSparse", spec.required)
        with tempfile.TemporaryDirectory() as tmp:
            gate.ranked_find_overlay(tmp)
            trial = (Path(tmp) / gate.ranked_insertion_source().name).read_text()
        self.assertIn("range terms[:i]", trial)
        self.assertIn("return terms[i+1:]", trial)
        self.check_position_gate(spec, gate.ranked_find_overlay,
                                 tuple(c for c in spec.cells if c not in ("single", "sparse")), count=14)

    def test_ranked_seed_plan(self):
        spec = gate.FTS147SEED
        self.assertEqual(spec.cells, gate.FTS147GROUPPLAN.cells)
        self.assertEqual(spec.receipt.parent.name, "fts147seed-001")
        self.assertIn("FTS147SeedOwnership", spec.required)
        with tempfile.TemporaryDirectory() as tmp:
            gate.ranked_seed_overlay(tmp)
            trial = (Path(tmp) / gate.ranked_insertion_source().name).read_text()
        self.assertIn("range index.seedRanked(&candidates, terms)", trial)
        self.assertIn("words := *cs[0].bits", trial)
        self.assertIn("//go:noinline\nfunc (index *TokenPostingsIndex) seedRanked", trial)
        self.check_position_gate(spec, gate.ranked_seed_overlay,
                                 ("three", "overlap", "eight", "pair", "mixed", "multi",
                                  "sparseFirst", "sparseLast", "twoSparse"), count=14)

    def test_ranked_group_plan(self):
        spec = gate.FTS147GROUPPLAN
        self.assertEqual(spec.cells, (*gate.FTS147PLAN.cells, "distinctPair", "seven", "sevenLate"))
        self.assertNotEqual(spec.benchmark, gate.FTS147PLAN.benchmark)
        self.assertEqual(spec.receipt.parent.name, "fts147group-001")
        self.assertEqual(spec.required, gate.FTS147GROUP.required)
        self.check_position_gate(spec, gate.ranked_group_overlay,
                                 ("three", "overlap", "eight", "pair", "mixed", "sparseFirst", "sparseLast",
                                  "twoSparse", "distinctPair", "seven", "sevenLate"), count=14)
        passes = [f"--- PASS: Test{name} (0s)" for name in spec.required]
        passes.extend(f"--- PASS: TestFTS147GroupPlan/{cell} (0s)" for cell in spec.cells)
        gate.verify_checks("\n".join(passes), spec)
        for line in passes:
            with self.assertRaisesRegex(RuntimeError, "missing parity"):
                gate.verify_checks("\n".join(item for item in passes if item != line), spec)

    def test_ranked_group(self):
        spec = gate.FTS147GROUP
        self.assertEqual(spec.cells, gate.FTS147PLAN.cells)
        self.assertNotEqual(spec.receipt, gate.FTS147PLAN.receipt)
        self.assertIn("FTS147Group", spec.required)
        with tempfile.TemporaryDirectory() as tmp:
            gate.ranked_group_overlay(tmp)
            trial = (Path(tmp) / gate.ranked_insertion_source().name).read_text()
        self.assertIn("var offsets [8]uint16", trial)
        self.assertIn("if dense == 0", trial)
        with patch.object(gate, "check_host", side_effect=AssertionError("unexpected timing")):
            with self.assertRaisesRegex(RuntimeError, "CP4570"):
                gate.paired_binaries(spec, gate.ranked_group_overlay)

    def test_ranked_cursor_plan(self):
        spec = gate.FTS147PLAN
        self.assertEqual(spec.cells, (*gate.FTS147.cells, "sparseFirst", "sparseLast", "twoSparse"))
        self.assertEqual(spec.required, gate.FTS147CURSOR.required)
        self.assertNotEqual(spec.benchmark, gate.FTS147RANK.benchmark)
        self.assertEqual(spec.receipt.parent.name, "fts147cursor-001")
        self.check_position_gate(spec, gate.ranked_cursor_overlay,
                                 ("three", "overlap", "eight", "pair", "mixed", "sparseFirst", "sparseLast"),
                                 count=11, retired="CP4571")
        passes = [f"--- PASS: Test{name} (0s)" for name in spec.required]
        passes.extend(f"--- PASS: TestFTS147CursorPlan/{cell} (0s)" for cell in spec.cells)
        gate.verify_checks("\n".join(passes), spec)
        for line in passes:
            with self.assertRaisesRegex(RuntimeError, "missing parity"):
                gate.verify_checks("\n".join(item for item in passes if item != line), spec)

    def test_ranked_sparse_cursor(self):
        spec = gate.FTS147CURSOR
        self.assertIn("FTS147CursorConcurrent", spec.required)
        self.assertEqual(spec.cells, gate.FTS147RANK.cells)
        with tempfile.TemporaryDirectory() as tmp:
            gate.ranked_cursor_overlay(tmp)
            trial = (Path(tmp) / gate.ranked_insertion_source().name).read_text()
        self.assertIn("sparse[0] >> 6", trial)
        self.assertIn("word |= posting[i]", trial)
        with patch.object(gate, "check_host", side_effect=AssertionError("unexpected timing")):
            with self.assertRaisesRegex(RuntimeError, "CP4568"):
                gate.paired_binaries(spec, gate.ranked_cursor_overlay)

    def test_ranked_words(self):
        spec = gate.FTS147RANK
        self.assertEqual(spec.cells, gate.FTS147.cells)
        self.assertIn("FTS147RankTransitions", spec.required)
        with tempfile.TemporaryDirectory() as tmp:
            gate.ranked_words_overlay(tmp)
            trial = (Path(tmp) / gate.ranked_insertion_source().name).read_text()
        self.assertIn("word |= posting[i]", trial)
        self.assertEqual(trial.count("score := tokenPostingsBM25Score("), 1)
        with patch.object(gate, "check_host", side_effect=AssertionError("unexpected timing")):
            with self.assertRaisesRegex(RuntimeError, "CP4566 closed ranked word timing"):
                gate.paired_binaries(spec, gate.ranked_words_overlay)

    def test_ranked_range_schedule(self):
        spec = gate.FTS148PLAN
        self.assertEqual(spec.cells, (*gate.FTS148.cells, "tiny", "mixed", "many"))
        self.assertEqual(spec.receipt.parent.name, "fts148ranges-001")
        self.assertNotEqual(spec.benchmark, gate.FTS148.benchmark)
        self.assertEqual(spec.required, gate.FTS148RANGES.required)
        self.assertEqual(spec.parity_prefix, "FTS148Plan/")
        self.check_position_gate(spec, gate.ranked_ranges_overlay,
                                 ("separate", "tiny", "mixed", "many"), count=11)
        passes = [f"--- PASS: Test{name} (0s)" for name in spec.required]
        passes.extend(f"--- PASS: TestFTS148Plan/{cell} (0s)" for cell in spec.cells)
        gate.verify_checks("\n".join(passes), spec)
        for i in range(11):
            with self.assertRaisesRegex(RuntimeError, "missing parity"):
                gate.verify_checks("\n".join(passes[:-(i+1)] + passes[len(passes)-i:]), spec)

    def test_ranked_disjoint_ranges(self):
        spec = gate.FTS148RANGES
        self.assertIn("FTS148Ranges", spec.required)
        self.assertEqual(spec.cells, gate.FTS148.cells)
        with tempfile.TemporaryDirectory() as tmp:
            gate.ranked_ranges_overlay(tmp)
            trial = (Path(tmp) / gate.ranked_insertion_source().name).read_text()
        self.assertIn("left[len(left)-1].key >= right[0].key", trial)
        self.assertIn("make([]roaringBitmapContainer, len(left)+len(right))", trial)
        with patch.object(gate, "check_host", side_effect=AssertionError("unexpected timing")):
            with self.assertRaisesRegex(RuntimeError, "CP4564"):
                gate.paired_binaries(spec, gate.ranked_ranges_overlay)

    def test_sparse_ranked_merge(self):
        self.check_position_gate(gate.FTS148, gate.ranked_sparse_overlay, ("interleaved", "overlap", "separate"))
        self.assertIn("FTS148Concurrent", gate.FTS148.required)
        self.assertIn("FTS148Lifecycle", gate.FTS148.required)

    def test_dense_posting_windows(self):
        self.check_position_gate(gate.FTS147, gate.posting_window_overlay, ("three", "overlap", "eight"))
        self.assertIn("FTS147Lifecycle", gate.FTS147.required)

    def test_suffix_regex(self):
        self.check_position_gate(gate.FTS146, gate.suffix_regex_overlay, ("late", "absent", "repeated"))
        self.assertNotEqual(gate.FTS146.receipt, gate.FTS134.receipt)
        self.assertIn("FTS146SuffixParity", gate.FTS146.required)

    def test_merge_save_schedule(self):
        spec = gate.MERGE_SAVE
        self.assertEqual(spec.cells, ("retained", "mixed", "full"))
        self.assertEqual(spec.iterations, (8, 8, 8))
        self.assertNotEqual(spec.receipt, gate.RPD150.receipt)
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
            self.check_pair(spec, gate.merge_overlay)
            select.assert_called_once_with(12)
            monitor.assert_called_once_with((20,), unittest.mock.ANY)
        self.check_last_resource_mismatch(spec, 51)
        for cell in spec.cells:
            limit = 105 if cell == "retained" else 90
            for ns, size, count, ok in ((limit, 96, 3, True), (limit+1, 96, 3, False),
                                        (limit, 97, 3, False), (limit, 96, 4, False)):
                self.assertEqual(gate.stable([((100, 96, 3), (ns, size, count))]*8, cell, spec), ok)

    def test_merge_resource_gate(self):
        def profile(total, count):
            return "".join(f"merge4 {size} {total if size > 65536 else 100} {count}\n"
                           for size in (0, 65535, 65536, 65537, 131072, 1048576))

        def replay(spec, overlay, *, parity_only, race, inspect_binary):
            self.assertTrue(parity_only)
            self.assertNotEqual(spec.receipt, gate.RPD150.receipt)
            self.assertIs(overlay, gate.merge_overlay)
            if race:
                self.assertIsNone(inspect_binary)
            else:
                for arm in ("primary", "bounded"):
                    inspect_binary(arm, Path(arm), {})
            return True

        with patch.object(gate, "paired_binaries", side_effect=replay):
            gate.merge_check(True)
            for sample, error in ((profile(99, 10), None), (profile(100, 10), RuntimeError),
                                  (profile(99, 11), RuntimeError), ("", ValueError)):
                with patch.object(gate.subprocess, "check_output", side_effect=[profile(100, 10), sample]):
                    if error:
                        self.assertRaises(error, gate.merge_check, False)
                    else:
                        gate.merge_check(False)

    def test_spool_metadata(self):
        self.check_position_gate(gate.RPD150, gate.metadata_overlay, ("small", "batch", "medium"))
        self.assertNotEqual(gate.RPD149.receipt, gate.RPD150.receipt)
        self.assertIn("RPD150KeyOwnership", gate.RPD150.required)
        self.assertIn("RPD150PartialReplay", gate.RPD150.required)
        for shape in ("ascending", "descending", "crossing"):
            self.assertIn("RPD150VariableKeys/" + shape, gate.RPD150.required)
        for cell in ("small", "batch", "medium"):
            self.assertIn("RPD150FallbackSave/" + cell, gate.RPD150.required)

    def test_replay_key_schedule(self):
        self.assertNotEqual(gate.KEY_PRIMARY.receipt, gate.KEY_EXACT.receipt)
        for spec, baseline in ((gate.KEY_PRIMARY, "primary"), (gate.KEY_EXACT, "metadata")):
            self.assertEqual(spec.baseline, baseline)
            self.assertEqual(spec.cells, ("ascending", "descending", "crossing"))
            self.assertEqual(spec.iterations, (2048,) * 3)
            self.assertEqual(spec.pairs, 8)
            with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
                  patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
                self.check_pair(spec, gate.spare_metadata_overlay)
                select.assert_called_once_with(12)
                monitor.assert_called_once_with((20,), unittest.mock.ANY)
            for saved, count, expected in ((30000, 200, True), (29999, 200, False), (30000, 199, False)):
                pairs = [((100, 70000, 800), (90, 70000-saved, 800-count))] * 8
                self.assertEqual(gate.stable(pairs, "ascending", spec), expected)

    def test_replay_key_profile(self):
        line = "RPD150-profile ascending allocated=90000 held=36000 released=0"
        self.assertEqual(gate.replay_key_sample(line, "ascending"), (90000, 36000, 0))
        for invalid in ("", line + "\n" + line, line.replace("ascending", "descending"),
                        line.replace("90000", "35000"), line.replace("36000", "0"),
                        line.replace("released=0", "released=128")):
            with self.assertRaises(ValueError):
                gate.replay_key_sample(invalid, "ascending")

    def test_replay_spare_capacity(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "pebble_generation.go"
            gate.metadata_overlay(tmp)
            exact = source.read_text()
            gate.spare_metadata_overlay(tmp)
            spare = source.read_text()
        self.assertNotIn("slices.Grow", exact)
        self.assertIn("if size > 256 {", spare)
        self.assertIn("if size < 16 {", spare)
        self.assertIn("slices.Grow([]byte(nil), int(size))", spare)
        self.assertIn("grown[:0:min(cap(grown), 256)]", spare)
        self.assertIn("keyBytes = (*scratch)[:size]", spare)
        self.assertEqual(gate.RPD150SPARE.required, gate.RPD150.required)
        self.assertNotEqual(gate.RPD150SPARE.receipt, gate.RPD150.receipt)

    def test_pebble_spool(self):
        self.check_position_gate(gate.RPD149, gate.spool_overlay, ("small", "batch", "medium"))

    def test_rowbinary_import_coverage(self):
        prefix = "TestExecuteSQLRowBinaryInsert"
        names = ["TestMonitoringSQLRowBinaryImport", prefix + "BufferedBoundaries"]
        names.extend(prefix + "BufferedBoundaries/" + str(i) for i in range(12))
        names.extend(prefix + "ConvertsEveryScalarType/" + str(i) for i in range(17))
        names.append("TestMonitoringSQLRowBinaryImportFailsClosedForObjectGrant")
        names.extend("TestOther" + str(i) for i in range(12))
        lines = ["--- PASS: " + name + " (0.01s)" for name in names]
        required = {names[0], names[1], "TestMonitoringSQLRowBinaryImportFailsClosedForObjectGrant"}
        self.assertEqual(gate.import_passes("\n".join(lines), required), set(names))
        for bad in (lines[:-1], lines[1:] + [lines[-1]], lines[1:] + ["--- PASS: Other (0.00s)"],
                    lines + ["--- SKIP: TestExtra (0.00s)"], lines[:2] + lines[3:] + ["--- PASS: TestOther99 (0.00s)"],
                    lines[:31] + lines[32:] + ["--- PASS: TestOther99 (0.00s)"]):
            with self.assertRaises(RuntimeError):
                gate.import_passes("\n".join(bad), required)

    def test_delta_widths(self):
        lines = [f"width32 w{width}{suffix} {value} 96"
                 for width in (4, 5, 32, 33, 128) for suffix in ("", "Double")
                 for value in (9, 2, 5, 4, 3)]
        self.assertEqual(gate.delta_width_samples("\n".join(lines))["w4"], (4, 96))
        for bad in (lines[:-1], lines + lines[:1], lines[1:] + lines[:1]):
            self.assertRaises(ValueError, gate.delta_width_samples, "\n".join(bad))
        for name, size, count in (("w4", 0, 0), ("w128", 1152, 2), ("w128Double", 128, 1)):
            self.assertTrue(gate.delta_width_ok(name, size*32, count*32))
            self.assertFalse(gate.delta_width_ok(name, size*32-1, count*32))
            self.assertFalse(gate.delta_width_ok(name, size*32, count*32-1))

    def test_fixed_delta_history(self):
        for decode, base, overlay, name in (
                (False, gate.RPD202, gate.delta_history_overlay, "rpd202"),
                (True, gate.RPD202D, gate.delta_decode_overlay, "rpd202d")):
            with patch.object(gate, "paired_binaries") as build:
                with self.assertRaisesRegex(RuntimeError, "001 closed"):
                    gate.delta_run("paired", decode=decode)
                build.assert_not_called()
                for mode in ("parity", "race"):
                    gate.delta_run(mode, decode=decode)
                    build.assert_called_with(base, overlay, True, mode == "race")
                gate.delta_run("paired-002", decode=decode)
                spec = replace(base, quiet_core=True, core_intervals=12, duration="fixed",
                               iterations=(65536, 65536, 2097152, 2097152, 8192, 8192, 2048, 2048),
                               receipt=Path(f"recovery-artifacts/{name}-002/controls.jsonl"))
                build.assert_called_with(spec, overlay)
            for cell, count in zip(spec.cells, spec.iterations, strict=True):
                with self.assertRaises(ValueError):
                    gate.parse(f"{spec.benchmark}/{cell} {count-1} 100 ns/op 64 B/op 2 allocs/op", cell, spec)
            with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
                  patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
                self.check_pair(spec, overlay)
                select.assert_called_once_with(12)
                monitor.assert_called_once_with((20,), unittest.mock.ANY)

    def test_delta_single_schedule(self):
        self.check_single_schedule(delta_single.SINGLE, delta_single.single_overlay, "rpd202single-001")

    def test_delta_short_schedule(self):
        self.check_single_schedule(delta_single.SHORT, delta_single.short_overlay, "rpd202short-001")

    def check_single_schedule(self, spec, overlay, receipt):
        for cell in ("wide", "wideDouble"):
            for size, count, ns, ok in ((2175, 3, 100, False), (2176, 2, 100, False),
                                        (2176, 3, 105, True), (2176, 3, 106, False)):
                pairs = [((100, 3000, 8), (ns, 3000-size, 8-count))]*8
                self.assertEqual(gate.stable(pairs, cell, spec), ok)
        self.assertEqual(spec.receipt.parent.name, receipt)
        self.assertEqual(spec.iterations, (65536, 65536, 2097152, 2097152, 8192, 8192, 2048, 2048))
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
            self.check_pair(spec, overlay)
            select.assert_called_once_with(12)
            monitor.assert_called_once_with((20,), unittest.mock.ANY)
        self.check_last_resource_mismatch(spec, 136)

    def test_delta_encoder_history(self):
        self.check_delta_history(gate.RPD202, gate.delta_history_overlay)

    def test_delta_decoder_history(self):
        self.assertNotEqual(gate.RPD202D.receipt, gate.RPD202.receipt)
        self.check_delta_history(gate.RPD202D, gate.delta_decode_overlay)

    def check_delta_history(self, spec, overlay):
        self.check_pair(spec, overlay)
        self.assertEqual((spec.pairs, spec.duration), (8, "200ms"))
        for cell in spec.cells:
            minimum = {"wide": (1152, 2), "wideDouble": (128, 1)}.get(cell, (0, 0))
            size, count = 2048 - minimum[0], 6 - minimum[1]
            for ns, b, n, expected in ((105, size, count, True), (106, size, count, False),
                                       (100, size + 1, count, False), (100, size, count + 1, False)):
                pairs = [((100, 2048, 6), (ns, b, n))] * 8
                self.assertEqual(gate.stable(pairs, cell, spec), expected, cell)
        self.check_last_resource_mismatch(spec, 136)

    def test_rowbinary_width(self):
        self.check_position_gate(gate.RPD159WIDTH, gate.row_width_overlay, ("fixed", "mixed"))
        self.assertIn("RPD159Width", gate.RPD159WIDTH.required)
        self.assertIn("RPD159Direct", gate.RPD159WIDTH.required)
        self.assertIn("RPD159Cursor", gate.RPD159WIDTH.required)
        self.assertNotEqual(gate.RPD159WIDTH.receipt, gate.RPD159.receipt)

    def test_buffered_rowbinary(self):
        self.check_position_gate(gate.RPD159, gate.buffered_row_overlay, ("fixed", "strings", "mixed"),
                                 retired="CP4508")

    def test_functional_posting_lookup(self):
        self.check_position_gate(gate.TR023G, gate.functional_lookup_overlay, ("eight",), retired="CP4423")
        self.assertIn("TR023GLifecycle", gate.TR023G.required)

    def test_functional_fixed_controls(self):
        spec = gate.TR023G_FIXED
        self.assertEqual(spec.receipt, Path("recovery-artifacts/tr023g-002/controls.jsonl"))
        self.assertEqual(dict(zip(spec.cells, spec.iterations, strict=True)), {
            "eight": 8388608, "one": 16777216, "two": 16777216, "three": 16777216,
            "large": 524288, "miss": 33554432, "fresh": 2097152, "short": 2097152})
        self.assertTrue(spec.wait_after_build)
        self.assertIn("TR023GCutoff/129", spec.required)
        self.check_position_gate(spec, gate.functional_lookup_overlay, ("eight",), duration="fixed")
        for cell in spec.cells:
            with self.subTest(cell=cell), self.assertRaises(ValueError):
                gate.parse(f"{spec.benchmark}/{cell} 1 90 ns/op 0 B/op 0 allocs/op", cell, spec)

    def test_functional_closed_without_receipt(self):
        with (patch.object(Path, "exists", return_value=False),
              patch.object(gate, "check_host", side_effect=AssertionError("unexpected setup"))):
            fixed = gate.TR023G_FIXED
            for plan, overlay in (
                    (gate.TR023G, gate.functional_lookup_overlay),
                    (replace(fixed, receipt=gate.TR023G.receipt), gate.functional_lookup_overlay),
                    (replace(fixed, quiet_core=False), gate.functional_lookup_overlay),
                    (replace(fixed, iterations=()), gate.functional_lookup_overlay),
                    (fixed, lambda tmp: gate.functional_lookup_overlay(tmp, indexed=True))):
                with self.assertRaisesRegex(RuntimeError, "CP4423"):
                    gate.paired_binaries(plan, overlay)

    def test_token_memory(self):
        sample = "FTS194-memory short 1024 512 0\n"
        self.assertEqual(gate.token_memory_sample(sample, "short"), (1024, 512))
        for wrong in ("", sample * 2, sample.replace("short", "one"),
                      sample.replace("512", "2048"), sample.replace(" 0", " 1")):
            with self.assertRaises(ValueError):
                gate.token_memory_sample(wrong, "short")
        self.assertTrue(gate.token_memory_fits((100, 32), (80, 32)))
        self.assertFalse(gate.token_memory_fits((100, 32), (80, 40)))
        self.assertFalse(gate.token_memory_fits((100, 32), (101, 16)))

    def test_token_compaction(self):
        self.check_position_gate(gate.FTS194, gate.token_compaction_overlay, ("one", "short"))
        self.check_position_gate(gate.FTS194COUNT, gate.counted_compaction_overlay, ("one", "short"))
        with patch.object(gate, "paired_binaries") as build:
            with self.assertRaisesRegex(RuntimeError, "CP4410"):
                gate.compaction_run("paired", counted=False)
            build.assert_not_called()
            with self.assertRaisesRegex(RuntimeError, "CP4418"):
                gate.compaction_run("paired", counted=True)
            with self.assertRaisesRegex(RuntimeError, "CP4410"):
                gate.compaction_run("paired-002", counted=False)
            build.assert_not_called()
            gate.compaction_run("paired-002", counted=True)
            spec, overlay = build.call_args.args
        self.assertEqual(spec, replace(gate.FTS194COUNT, quiet_core=True, core_intervals=12,
                                       duration="fixed", wait_after_build=True, core_windows=3,
                                       iterations=(4194304, 1048576, 32768, 16384, 1048576, 4194304, 1024, 4096),
                                       receipt=Path("recovery-artifacts/fts194count-002/controls.jsonl")))
        self.assertIs(overlay, gate.counted_compaction_overlay)
        for cell, count in zip(spec.cells, spec.iterations, strict=True):
            with self.assertRaises(ValueError):
                gate.parse(f"{spec.benchmark}/{cell} {count+1} 100 ns/op 32 B/op 2 allocs/op", cell, spec)
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {})):
            self.check_pair(spec, overlay)
            select.assert_called_once_with(12, windows=3)
        self.assertNotEqual(gate.FTS194.receipt, gate.FTS135.receipt)
        self.assertIn("FTS194Ownership", gate.FTS194.required)

    def test_counted_core_readiness(self):
        ready = "1 2 3 8/90 1"
        busy = "1 2 3 9/90 1"
        for readings, error in [([ready]*12, None), ([ready]*11+[busy]+[ready]*12, None),
                                ([busy]*3, "3 windows"), (["8 2 3 9/90 1"], "host gate")]:
            with (self.subTest(readings=readings),
                  patch.object(gate.os, "sched_getaffinity", return_value={0}),
                  patch.object(gate.os, "cpu_count", return_value=32),
                  patch.object(Path, "read_text", side_effect=["3", *readings]),
                  patch.object(gate.time, "sleep") as wait,
                  patch.object(gate, "read_proc_stat_cpu_times", side_effect=range(40)),
                  patch.object(gate, "rank_cores", return_value=(0, (1,), {})) as rank):
                if error:
                    with self.assertRaisesRegex(RuntimeError, error):
                        gate.select_quiet_core(12, windows=3)
                    rank.assert_not_called()
                else:
                    _, _, usage = gate.select_quiet_core(12, windows=3)
                    offset = len(readings) - 12
                    rank.assert_called_once_with({0: (0, 1)}, list(range(offset, offset+13)), 12)
                    self.assertEqual(usage["runnable_stops"], [[12, 9]] if offset else [])
                self.assertEqual(wait.call_count, len(readings))

    def test_stream_resource_rows(self):
        rows = [f"FTS031-bytes {cell} 4096 128" for cell in gate.STREAM_CASES]
        self.assertEqual(len(gate.stream_samples("\n".join(rows))), 25)
        for bad in (rows[:-1], rows + rows[:1], [*rows[:-1], "FTS031-bytes extra 0 0"]):
            with self.assertRaises(ValueError):
                gate.stream_samples("\n".join(bad))

    def test_long_query_membership(self):
        spec = gate.FTS031LONG
        self.assertNotEqual(spec.receipt, gate.FTS031SIZED.receipt)
        self.assertEqual(spec.iterations, (32, 32, 16, 16, 128, 128, 256, 256))
        for cell in spec.cells:
            limit = 90 if cell in ("reversed", "missingLast") else 105
            for value, expected in (((limit, 96, 3), True), ((limit+1, 96, 3), False),
                                    ((limit, 97, 3), False), ((limit, 96, 4), False)):
                self.assertEqual(gate.stable([((100, 96, 3), value)]*8, cell, spec), expected)
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {})):
            self.check_pair(spec, gate.long_query_overlay)
            select.assert_called_once_with(12)

    def test_sized_query_membership(self):
        spec = gate.FTS031SIZED
        self.assertIn("FTS031SizedQuery", spec.required)
        self.assertNotEqual(spec.receipt, gate.FTS031STREAM.receipt)
        rows = [f"FTS031-bytes {cell} 4096 128" for cell in gate.SIZED_CASES]
        self.assertEqual(len(gate.stream_samples("\n".join(rows), gate.SIZED_CASES)), 36)
        with self.assertRaises(ValueError):
            gate.stream_samples("\n".join(rows[:-1]), gate.SIZED_CASES)
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {})):
            self.check_pair(spec, gate.sized_query_overlay)
            select.assert_called_once_with(12)

    def test_stream_query_membership(self):
        spec = gate.FTS031STREAM
        self.assertEqual(spec.iterations, (1024,) * 8)
        self.assertIn("FTS031WideQuery", spec.required)
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {})):
            self.check_pair(spec, gate.query_stream_overlay)
            select.assert_called_once_with(12)
        with tempfile.TemporaryDirectory() as tmp:
            gate.query_stream_overlay(tmp)
            text = (Path(tmp) / "text.go").read_text()
            self.assertIn("if len(query) <= 32", text)
            self.assertIn("delete(terms, token)", text)
            self.assertEqual(text.count("valueTokens := make(map[string]struct{})"), 1)

    def test_direct_value_membership(self):
        with patch.object(gate, "paired_binaries") as build:
            with self.assertRaisesRegex(RuntimeError, "CP4416"):
                gate.membership_run("paired", fill=False)
            build.assert_not_called()
            with self.assertRaisesRegex(RuntimeError, "CP4417"):
                gate.membership_run("paired", fill=True)
            build.assert_not_called()
            gate.membership_run("race", fill=True)
            build.assert_called_once_with(gate.FTS031FILL, gate.fill_membership_overlay, True, True)
        self.assertEqual(gate.FTS031FILL.required, gate.FTS031.required)
        self.assertNotEqual(gate.FTS031FILL.receipt, gate.FTS031.receipt)
        self.check_position_gate(gate.FTS031FILL, gate.fill_membership_overlay, ("late", "absent", "repeated"))
        self.assertNotEqual(gate.FTS031.receipt, gate.FTS135.receipt)
        self.assertIn("FTS135Membership", gate.FTS031.required)
        self.assertIn("FTS194Ownership", gate.FTS031.required)
        self.assertIn("FTS031SeparatorInput", gate.FTS031.required)
        self.check_position_gate(gate.FTS031, gate.membership_overlay, ("late", "absent", "repeated"))

    def test_sql_fixed_projection_controls(self):
        for base, run, flag, overlay, count, name in (
            (gate.FTS031FILL, gate.membership_run, "fill", gate.fill_membership_overlay, 1024, "fts031fill"),
            (gate.FTS195LEFT, gate.width_run, "remaining", gate.remaining_width_overlay, 256, "fts195left"),
        ):
            with patch.object(gate, "paired_binaries") as build:
                with self.assertRaises(RuntimeError):
                    run("paired-002", **{flag: False})
                build.assert_not_called()
                run("paired-002", **{flag: True})
                spec = replace(base, quiet_core=True, core_intervals=12, wait_after_build=True,
                               duration="fixed", iterations=(count,) * 8,
                               receipt=Path(f"recovery-artifacts/{name}-002/controls.jsonl"))
                build.assert_called_once_with(spec, overlay)
            with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
                  patch.object(gate, "sibling_monitor", return_value=lambda: {})):
                self.check_pair(spec, overlay)
                select.assert_called_once_with(12)
            for cell in spec.cells:
                with self.assertRaises(ValueError):
                    gate.parse(f"{spec.benchmark}/{cell} {count-1} 100 ns/op 32 B/op 2 allocs/op", cell, spec)

    def test_contains_terms(self):
        self.check_position_gate(gate.FTS135, gate.contains_overlay, ("early", "late", "absent", "eight"))

    def test_sql_literal_matching(self):
        self.check_position_gate(gate.FTS134, gate.literal_regex_overlay, ("hit", "miss", "unicode"))

    def test_sql_captures(self):
        self.check_position_gate(gate.FTS133, gate.capture_overlay, ("whole", "zero", "last"))

    def test_sql_like_interior(self):
        self.check_position_gate(gate.FTS153, gate.interior_overlay, ("middle", "leading", "several"))
        self.assertIn("FTS129Anchors", gate.FTS153.required)
        self.assertIn("FTS153Interior", gate.FTS153.required)

    def test_sql_like_anchors(self):
        self.check_position_gate(gate.FTS129, gate.anchor_overlay, ("suffix", "bookends"))

    def test_minimum_phrase_width(self):
        self.check_position_gate(gate.FTS195, gate.minimum_width_overlay, ("shortfall", "equalMiss", "gapMiss"))
        self.assertIn("FTS195LastStart", gate.FTS195.required)
        self.assertNotEqual(gate.FTS195.receipt, gate.FTS143.receipt)

    def test_remaining_phrase_width(self):
        spec = gate.FTS195LEFT
        with patch.object(gate, "paired_binaries") as build:
            with self.assertRaisesRegex(RuntimeError, "CP4411"):
                gate.width_run("paired", remaining=False)
            build.assert_not_called()
            with self.assertRaisesRegex(RuntimeError, "CP4420"):
                gate.width_run("paired", remaining=True)
            build.assert_not_called()
            gate.width_run("race", remaining=True)
            build.assert_called_once_with(spec, gate.remaining_width_overlay, True, True)
        self.assertEqual(spec.cells, gate.FTS195.cells)
        self.assertEqual(spec.required, gate.FTS195.required)
        self.assertNotEqual(spec.receipt, gate.FTS195.receipt)
        self.check_position_gate(spec, gate.remaining_width_overlay, ("shortfall", "equalMiss", "gapMiss"))
        with tempfile.TemporaryDirectory() as tmp:
            gate.remaining_width_overlay(tmp)
            source = (Path(tmp) / "text_phrase.go").read_text()
            self.assertIn("if len(valueTokens)-start < len(queryTokens) {", source)
            self.assertNotIn("valueTokens[:starts]", source)

    def test_sql_phrase_prefix_table(self):
        self.check_position_gate(gate.FTS143, gate.phrase_overlay, ("early", "late", "absent"))

    def test_sql_term_ordinals(self):
        self.check_position_gate(gate.FTS128, gate.ordinal_overlay, ("triple", "absent", "bounded"))

    def test_sql_pair_stream(self):
        self.check_position_gate(gate.FTS127, gate.stream_pair_overlay, ("early", "late", "miss"))

    def test_position_repeats(self):
        self.check_position_gate(gate.FTS142, gate.repeat_overlay, ("shortfall", "broken", "late"))

    def test_position_alignment(self):
        self.check_position_gate(gate.FTS123, gate.alignment_overlay, ("late", "third", "pastEnd"))

    def test_terminal_decoding(self):
        spec = gate.RPD147TERMINAL
        self.assertEqual(spec.cells, (*gate.FTS209.cells, "short", "mixed", "long"))
        self.assertEqual(spec.benchmark, "BenchmarkRPD147Decode")
        self.assertIn("RPD147Terminal", spec.required)
        self.assertEqual(spec.receipt, Path("recovery-artifacts/rpd147terminal-002/controls.jsonl"))
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
            self.check_position_gate(spec, gate.terminal_overlay, ("half", "dense", "mixed", "long"), "500ms", count=11)
            select.assert_called_once_with(12)
            monitor.assert_called_once_with((20,), unittest.mock.ANY)

    def test_suppressed_decoding(self):
        spec = gate.FTS209
        self.assertIn("FTS209Masks", spec.required)
        self.assertEqual(spec.receipt, Path("recovery-artifacts/fts209-001/controls.jsonl"))
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
            self.check_position_gate(spec, gate.suppressed_overlay, ("sparse", "tail", "scattered"), "500ms")
            select.assert_called_once_with(12)
            monitor.assert_called_once_with((20,), unittest.mock.ANY)

    def test_wide_decoding(self):
        spec = gate.RPD208WIDE
        self.assertEqual(spec.cells, gate.RPD207CARRY.cells)
        self.assertIn("RPD205Boundaries", spec.required)
        self.assertIn("RPD208WideEdges", spec.required)
        self.assertEqual(spec.candidate, "byteCarry")
        self.assertEqual(spec.receipt, Path("recovery-artifacts/rpd208wide-005/controls.jsonl"))
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
            self.check_position_gate(spec, gate.wide_decode_overlay, spec.cells[:5], "500ms", count=12)
            select.assert_called_once_with(12)
            monitor.assert_called_once_with((20,), unittest.mock.ANY)

    def test_residual_decoding(self):
        spec = gate.RPD208
        self.assertEqual(spec.cells, gate.RPD207.cells)
        self.assertIn("RPD205Boundaries", spec.required)
        self.assertIn("RPD208Tails", spec.required)
        self.assertEqual(spec.candidate, "reverseBytes")
        self.assertEqual(spec.receipt, Path("recovery-artifacts/rpd208-005/controls.jsonl"))
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
            self.check_position_gate(spec, gate.residual_decode_overlay, spec.cells[:7], "500ms")
            select.assert_called_once_with(12)
            monitor.assert_called_once_with((20,), unittest.mock.ANY)

    def test_direct_count(self):
        spec = gate.RPD147HEADER
        self.assertEqual(spec.cells, gate.RPD207CARRY.cells)
        self.assertEqual(spec.required, gate.RPD207CARRY.required)
        self.assertEqual(spec.receipt.parent.name, "rpd147header-001")
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
            self.check_position_gate(spec, gate.direct_count_overlay, ("short",), "500ms", count=12)
            select.assert_called_once_with(12)
            monitor.assert_called_once_with((20,), unittest.mock.ANY)

    def test_carry_packing(self):
        spec = gate.RPD207CARRY
        self.assertIn("RPD207CarryEdges", spec.required)
        self.assertEqual(spec.receipt.parent.name, "rpd207carry-004")
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
            self.check_position_gate(spec, gate.carry_packing_overlay,
                                     ("nine", "seventeen", "thirtyThree", "sixtyThree", "sparse41"), "500ms", count=12)
            select.assert_called_once_with(12)
            monitor.assert_called_once_with((20,), unittest.mock.ANY)

    def test_bool_allocations(self):
        spec = gate.RPD207BOOL
        self.assertEqual(gate.STRICT_TARGETS[spec.benchmark], ("fifth", "mixed"))
        good = "".join(f"bool {cell} allocs=1\n" for cell in spec.cells)
        gate.verify_bool_allocations(good)
        for bad in ("", good + good, good.replace("fifth", "mixed"), good.replace("=1", "=2")):
            with self.assertRaises(ValueError):
                gate.verify_bool_allocations(bad)

    def test_residual_packing(self):
        spec = gate.RPD207
        self.assertIn("RPD207Tails", spec.required)
        self.assertEqual(spec.candidate, "balanced")
        self.assertEqual(spec.receipt, Path("recovery-artifacts/rpd207-003/controls.jsonl"))
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
            self.check_position_gate(spec, gate.residual_packing_overlay,
                                     ("one", "two", "three", "four", "five", "six", "seven"), "500ms")
            select.assert_called_once_with(12)
            monitor.assert_called_once_with((20,), unittest.mock.ANY)

    def test_zero_width_protocols(self):
        for name, targets in (("fts204", ("zero1024", "compactzero1024", "zero4096", "compactzero4096")),
                              ("rpd206", ("zero",))):
            with (self.subTest(name=name),
                  patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
                  patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
                spec, overlay = gate.ZERO_WIDTH[name]
                self.assertEqual(spec.receipt, Path(f"recovery-artifacts/{name}-001/controls.jsonl"))
                self.assertIn("FTS204ZeroWire", spec.required)
                if name == "rpd206":
                    self.assertEqual(spec.cells, gate.RPD204.cells)
                else:
                    self.assertIn("RPD205Boundaries", spec.required)
                self.check_position_gate(spec, overlay, targets, "500ms")
                select.assert_called_once_with(12)
                monitor.assert_called_once_with((20,), unittest.mock.ANY)

    def test_shift_decode(self):
        spec = gate.RPD205SHIFT
        extra = tuple(prefix + str(width) for width in (24, 40, 48, 56) for prefix in ("bits", "compactbits"))
        self.assertEqual(spec, replace(gate.RPD205, candidate="shift",
                                      cells=gate.RPD205.cells + extra,
                                      receipt=Path("recovery-artifacts/rpd205shift-002/controls.jsonl")))
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
            self.check_position_gate(spec, gate.shift_decode_overlay, spec.cells[:6] + extra, "500ms", count=16)
            select.assert_called_once_with(12)
            monitor.assert_called_once_with((20,), unittest.mock.ANY)

    def test_aligned_decode(self):
        spec = gate.RPD205
        self.assertEqual(spec.cells, ("byte", "compactbyte", "word", "compactword", "dword", "full", "seven", "sparse41"))
        self.assertEqual(spec.receipt, Path("recovery-artifacts/rpd205-001/controls.jsonl"))
        self.assertIn("RPD205Boundaries", spec.required)
        self.check_position_gate(spec, gate.aligned_decode_overlay, spec.cells[:6], "500ms", retired="CP4473")

    def test_compact_plan(self):
        spec = gate.RPD197PLAN
        self.assertEqual(spec.cells, gate.RPD203.cells)
        self.assertIn("RPD197Plan", spec.required)
        self.assertEqual(spec.receipt, Path("recovery-artifacts/rpd197plan-001/controls.jsonl"))
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
            self.check_position_gate(spec, gate.compact_plan_overlay,
                                     ("encodebyte", "encodeword", "encodesparse41"), "500ms")
            select.assert_called_once_with(12)
            monitor.assert_called_once_with((20,), unittest.mock.ANY)

    def test_width_count(self):
        spec = gate.FTS167WIDTH
        self.assertIn("FTS167Width", spec.required)
        self.assertIn("RPD197Plan", spec.required)
        self.assertEqual(spec.receipt.parent.name, "fts167width-003")
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
            self.check_position_gate(spec, gate.width_count_overlay,
                                     ("selectbyte", "selectword", "selectfull"), "500ms")
            select.assert_called_once_with(12)
            monitor.assert_called_once_with((20,), unittest.mock.ANY)

    def test_suppressed_floor(self):
        spec = gate.FTS207FLOOR
        self.assertIn("FTS207Floor", spec.required)
        self.assertIn("FTS207FloorWide", spec.required)
        self.assertIn("FTS207FloorVarints", spec.required)
        self.assertIn("FTS207Allocations/floor/extra", spec.required)
        self.assertEqual(spec.receipt.parent.name, "fts207floor-004")
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
            self.check_position_gate(spec, gate.suppressed_floor_overlay,
                                     ("selecttwo", "selectfour", "selectseven", "selectsparse41", "selectbelow",
                                      "selectwinner", "encodewinner", "selectdouble", "selectextra"),
                                     "500ms", count=24)
            select.assert_called_once_with(12)
            monitor.assert_called_once_with((20,), unittest.mock.ANY)

    def test_suppressed_bound(self):
        spec = gate.FTS207BOUND
        self.assertIn("FTS207BoundEdges", spec.required)
        self.assertIn("FTS207Allocations/bound/tie", spec.required)
        self.assertEqual(spec.receipt.parent.name, "fts207bound-001")
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
            self.check_position_gate(spec, gate.suppressed_bound_overlay,
                                     ("selectzero", "selectone", "selecttie"), "500ms", count=10)
            select.assert_called_once_with(12)
            monitor.assert_called_once_with((20,), unittest.mock.ANY)

    def test_suppressed_count(self):
        self.check_sparse_gate(gate.FTS207COUNT, gate.suppressed_count_overlay, "FTS207Count", "fts207count")

    def test_suppressed_size(self):
        self.check_sparse_gate(gate.RPD147SIZE, gate.suppressed_size_overlay, "RPD147Sizes", "rpd147size")

    def check_sparse_gate(self, spec, overlay, required, name):
        self.assertEqual(spec.cells, gate.RPD203.cells)
        self.assertIn(required, spec.required)
        self.assertEqual(spec.receipt, Path(f"recovery-artifacts/{name}-001/controls.jsonl"))
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
            self.check_position_gate(spec, overlay, spec.cells[-2:], "500ms")
            select.assert_called_once_with(12)
            monitor.assert_called_once_with((20,), unittest.mock.ANY)

    def test_compact_width(self):
        spec = gate.RPD203
        self.assertEqual(spec.cells, ("selectbyte", "encodebyte", "selectword", "encodeword",
                                      "selectfull", "encodefull", "selectsparse41", "encodesparse41"))
        self.assertEqual(spec.receipt, Path("recovery-artifacts/rpd203-001/controls.jsonl"))
        self.assertIn("RPD203Boundaries", spec.required)
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
            self.check_position_gate(spec, gate.compact_width_overlay, spec.cells[:4], "500ms")
            select.assert_called_once_with(12)
            monitor.assert_called_once_with((20,), unittest.mock.ANY)

    def test_compact_numeric_packing(self):
        spec = gate.RPD204COMPACT
        self.assertEqual(spec.cells, gate.RPD204INLINE.cells)
        self.assertEqual(spec.receipt.parent.name, "rpd204compact-001")
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
            self.check_position_gate(spec, gate.compact_stores_overlay,
                                     ("bits24", "bits40", "bits48", "bits56"), "500ms", count=12)
            select.assert_called_once_with(12)
            monitor.assert_called_once_with((20,), unittest.mock.ANY)

    def test_inline_numeric_packing(self):
        spec = gate.RPD204INLINE
        extra = ("bits24", "bits40", "bits48", "bits56")
        self.assertEqual(spec, replace(gate.RPD204, candidate="inline",
                                      cells=gate.RPD204.cells + extra,
                                      receipt=Path("recovery-artifacts/rpd204inline-002/controls.jsonl")))
        with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
              patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
            self.check_position_gate(spec, gate.inline_packing_overlay, spec.cells[:4] + extra, "500ms", count=12)
            select.assert_called_once_with(12)
            monitor.assert_called_once_with((20,), unittest.mock.ANY)

    def test_aligned_numeric_packing(self):
        spec = gate.RPD204
        self.assertEqual(spec.cells, ("byte", "word", "dword", "full", "zero", "one", "seven", "sparse41"))
        self.assertEqual(spec.receipt, Path("recovery-artifacts/rpd204-001/controls.jsonl"))
        self.assertIn("BitPackedUint64RejectsCorruptionAndTrailingBytes", spec.required)
        self.assertIn("RPD204Widths", spec.required)
        self.check_position_gate(spec, gate.aligned_packing_overlay, spec.cells[:4], "500ms", retired="CP4473")

    pending_search = (gate.FTS109UNARY, gate.FTS109DISJOINT, gate.FTS110MULTI, gate.FTS110CONTAINERS, gate.FTS205, gate.FTS206INIT, gate.FTS194SUFFIX, gate.FTS207, gate.FTS207RANK, gate.FTS031RANK,
                      gate.FTS208, gate.FTS002IDS, gate.FTS208REFS, gate.FTS148PLAN, gate.FTS147GROUPPLAN, gate.FTS147SEED, gate.FTS147FIND,
                      gate.FTS147BLOCKS, gate.FTS201, gate.TR023G_FIXED, phrase.QUERY, phrase.MISS, phrase.READ_TOKENS, phrase.EDGES, phrase.RESULT)

    def check_position_gate(self, spec, overlay, targets, duration="200ms", count=8, retired=None):
        self.assertEqual((len(set(spec.cells)), spec.pairs, spec.duration), (count, 8, duration))
        if retired:
            with (patch.object(gate, "select_quiet_core", side_effect=AssertionError("unexpected core selection")),
                  self.assertRaisesRegex(RuntimeError, retired)):
                self.check_pair(spec, overlay)
        elif spec in self.pending_search:
            sample = Mock(return_value={"sibling_busy": 0.0})
            with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
                  patch.object(gate, "sibling_monitor", return_value=sample) as monitor):
                self.check_pair(spec, overlay)
            select.assert_called_once_with(12)
            monitor.assert_called_once()
            self.assertEqual(monitor.call_args.args[0], (20,))
            self.assertEqual(sample.call_count, 2 * (1 + spec.pairs * len(spec.cells)))
        else:
            self.check_pair(spec, overlay)
        for cell in spec.cells:
            limit = 90 if cell in targets else 105
            for value, passed in (((limit, 96, 3), True), ((limit+1, 96, 3), False),
                                  ((limit, 97, 3), False), ((limit, 96, 4), False)):
                self.assertEqual(gate.stable([((100, 96, 3), value)]*8, cell, spec), passed, cell)
        self.check_last_resource_mismatch(spec, count * (2 * spec.pairs + 1))

    def test_required_posting_miss(self):
        spec = gate.FTS114
        self.assertEqual((len(set(spec.cells)), spec.pairs, spec.duration), (8, 8, "200ms"))
        self.check_pair(spec, gate.required_posting_overlay)
        for cell in spec.cells:
            limit = 90 if cell in ("first", "middle") else 105
            for value, passed in (((limit, 96, 3), True), ((limit+1, 96, 3), False),
                                  ((limit, 97, 3), False), ((limit, 96, 4), False)):
                self.assertEqual(gate.stable([((100, 96, 3), value)]*8, cell, spec), passed, cell)
        self.check_last_resource_mismatch(spec, 136)

    def test_pending_search_core_policy(self):
        for spec in (gate.FTS205, gate.FTS206INIT, gate.FTS194SUFFIX, gate.FTS207, gate.FTS208):
            with self.subTest(spec=spec.candidate):
                self.assertTrue(spec.wait_after_build)
                self.assertTrue(spec.quiet_core)
                self.assertEqual((spec.core_intervals, spec.core_windows), (12, 1))
                expected = 9 if spec == gate.FTS208 else 8
                self.assertEqual((spec.duration, spec.pairs, len(spec.cells)), ("200ms", 8, expected))
        for original in (gate.FTS113, gate.FTS147, gate.FTS114):
            self.assertFalse(original.quiet_core)

    def test_pruned_refs(self):
        spec = gate.FTS208REFS
        self.assertEqual(spec.cells, (*gate.FTS208.cells, "mixedCoverage"))
        self.assertEqual(spec.receipt.parent.name, "fts208refs-001")
        self.assertEqual(spec.required, gate.FTS002IDS.required)
        self.check_position_gate(spec, gate.pruned_refs_overlay,
                                 ("all", "onePartial", "pair", "partialOnly", "mixedCoverage"), count=10)
        with tempfile.TemporaryDirectory() as tmp:
            overlay = gate.pruned_refs_overlay(tmp).removeprefix("-overlay=")
            path, = json.loads(Path(overlay).read_text())["Replace"].values()
            source = Path(path).read_text()
            self.assertIn("make([]*RoaringBitmap, 0, max(0, partial-1))", source)
            self.assertIn("others = append(others, &index.postings[termID])", source)

    def test_required_posting_pointers(self):
        spec = gate.FTS002IDS
        self.assertIn("FTS002SeedPositions", spec.required)
        self.assertEqual(spec.receipt.parent.name, "fts002ids-002")
        self.assertNotEqual(spec.receipt, gate.FTS208.receipt)
        self.assertEqual(spec.cells, gate.FTS208.cells)
        self.check_position_gate(spec, gate.required_ids_overlay, ("partialOnly",), count=9)
        with tempfile.TemporaryDirectory() as tmp:
            overlay = gate.required_ids_overlay(tmp).removeprefix("-overlay=")
            path, = json.loads(Path(overlay).read_text())["Replace"].values()
            source = Path(path).read_text()
            self.assertNotIn("others := make([]RoaringBitmap", source)
            self.assertIn("others := make([]*RoaringBitmap, 0, len(termIDs)-1)", source)
            self.assertIn("others = append(others, &index.postings[termID])", source)
            self.assertIn("if !posting.Contains(row)", source)

    def test_universal_required(self):
        spec = gate.FTS208
        self.assertIn("FTS208Transitions", spec.required)
        self.assertIn("FTS208Counts", spec.required)
        self.assertEqual(spec.receipt.parent.name, "fts208-004")
        self.assertEqual(spec.cells[-1], "partialOnly")
        self.check_position_gate(spec, gate.universal_required_overlay, ("all", "onePartial", "pair"), count=9)
        with tempfile.TemporaryDirectory() as tmp:
            overlay = gate.universal_required_overlay(tmp).removeprefix("-overlay=")
            path, = json.loads(Path(overlay).read_text())["Replace"].values()
            source = Path(path).read_text()
            method = source.split(" MatchAllInto(dst ", 1)[1].split("\n}", 1)[0]
            self.assertIn("lookupTermIDsLocked", method)
            self.assertIn("make([]RoaringBitmap, 0, max(0, partial-1))", method)
            self.assertIn("index.termRefRows[termID]", method)
            self.assertNotIn("appendTokenPostingRows", method)

    def test_fused_cover(self):
        spec = gate.FTS207FUSED
        self.assertIn("FTS207Wide", spec.required)
        self.assertEqual(spec.cells, gate.FTS207.cells)
        self.assertNotEqual(spec.receipt, gate.FTS207.receipt)
        with tempfile.TemporaryDirectory() as tmp:
            overlay = gate.fused_cover_overlay(tmp).removeprefix("-overlay=")
            path, = json.loads(Path(overlay).read_text())["Replace"].values()
            source = Path(path).read_text()
            self.assertEqual(source.count("termIDs := index.lookupTermIDsLocked(tokens)"), 1)
            self.assertIn("index.termRefRows[termID] == uint64(len(index.rows))", source)

    def test_covering_posting(self):
        spec = gate.FTS207
        self.assertIn("FTS207Coverage", spec.required)
        self.assertEqual(spec.receipt, Path("recovery-artifacts/fts207-001/controls.jsonl"))
        self.check_position_gate(spec, gate.covering_posting_overlay, ("overlap",))

    def test_ranked_typed_repair(self):
        spec = gate.FTS205REPAIR
        self.assertEqual(spec, replace(gate.FTS205, candidate="repair",
                                      receipt=Path("recovery-artifacts/fts205repair-001/controls.jsonl")))
        self.check_position_gate(spec, gate.ranked_repair_overlay, ("large", "all"), retired="CP4487")
        with tempfile.TemporaryDirectory() as tmp:
            gate.ranked_repair_overlay(tmp)
            trial = (Path(tmp) / gate.ranked_insertion_source().name).read_text()
        self.assertNotIn("container/heap", trial)
        self.assertNotIn("&top", trial)
        self.assertIn("top.Less(right, child)", trial)
        self.assertIn("top.Less(child, i)", trial)
        self.assertIn("min(uint64(limit), candidates.Count())", trial)

    def test_ranked_first_hit(self):
        spec = gate.FTS205FIRST
        self.assertEqual(spec, replace(gate.FTS205, candidate="first",
                                      receipt=Path("recovery-artifacts/fts205first-001/controls.jsonl")))
        self.check_position_gate(spec, gate.ranked_first_overlay, ("large", "all"), retired="CP4486")
        with tempfile.TemporaryDirectory() as tmp:
            gate.ranked_first_overlay(tmp)
            trial = (Path(tmp) / gate.ranked_insertion_source().name).read_text()
        self.assertLess(trial.index("if score <= 0"), trial.index("if i == 0 && k1 == DefaultTokenPostingsRankK1"))
        self.assertIn("min(uint64(limit), candidates.Count())", trial)
        self.assertNotIn("heap.Push(&top, candidate)", trial)

    def test_ranked_single_initialization(self):
        spec = gate.FTS205ONCE
        self.assertEqual(spec, replace(gate.FTS205, candidate="once",
                                      receipt=Path("recovery-artifacts/fts205once-001/controls.jsonl")))
        self.check_position_gate(spec, gate.ranked_once_overlay, ("large", "all"), retired="CP4486")
        source = gate.ranked_insertion_source()
        with tempfile.TemporaryDirectory() as tmp:
            gate.ranked_once_overlay(tmp)
            trial = (Path(tmp) / source.name).read_text()
        self.assertNotIn("top := rankedTokenPostingsHeap{}", trial)
        self.assertEqual(trial.count("make(rankedTokenPostingsHeap,"), 1)
        self.assertIn("if k1 == DefaultTokenPostingsRankK1", trial)
        self.assertIn("min(uint64(limit), candidates.Count())", trial)
        self.assertNotIn("heap.Push(&top, candidate)", trial)
        self.assertIn("heap.Fix(&top, 0)", trial)

    def test_bounded_ranked_drain(self):
        spec = gate.FTS201
        self.assertEqual(spec.receipt.parent.name, "fts201-002")
        self.check_position_gate(spec, gate.ranked_drain_overlay, ("large", "all"))
        self.assertIn("FTS201QueueOrder", spec.required)
        self.assertRegex("TestFTS201QueueOrder", spec.test_pattern)
        source = gate.ranked_insertion_source()
        with tempfile.TemporaryDirectory() as tmp:
            gate.ranked_drain_overlay(tmp)
            trial = (Path(tmp) / source.name).read_text()
        marker = "\tresults := make([]TokenPostingsRankedRow, top.Len())"
        before, after = source.read_text().split(marker)
        self.assertTrue(trial.startswith(before + "\tif k1 <= math.MaxUint32 {"))
        self.assertIn(marker + after, trial)
        self.assertIn("top.drainRanked()", trial)

    def test_typed_ranked_suffix(self):
        spec = gate.FTS194SUFFIX
        self.assertEqual(spec.receipt.parent.name, "fts194suffix-002")
        self.check_position_gate(spec, gate.ranked_suffix_overlay, ("large", "all"))
        self.assertEqual(spec.required, (*gate.FTS205.required, "FTS194SuffixOrder", "FTS201QueueOrder"))
        self.assertRegex("TestFTS201QueueOrder", spec.test_pattern)
        self.assertRegex("TestFTS194SuffixOrder", spec.test_pattern)
        source = gate.ranked_insertion_source()
        with tempfile.TemporaryDirectory() as tmp:
            gate.ranked_suffix_overlay(tmp)
            trial = (Path(tmp) / source.name).read_text()
        before, after = source.read_text().split("\tresults := make([]TokenPostingsRankedRow, top.Len())")
        self.assertTrue(trial.startswith(before.replace('"sort"', '"slices"\n\t"sort"')))
        self.assertTrue(trial.endswith("\tresults := make([]TokenPostingsRankedRow, top.Len())" + after))
        self.assertIn("if k1 <= math.MaxUint32 {", trial)
        self.assertIn("slices.SortFunc(dst[start:]", trial)

    def test_ranked_insertion_and_suffix(self):
        spec = gate.FTS205SUFFIX
        self.assertEqual(spec, replace(gate.SUFFIX_BASE, candidate="typedSuffix",
                                      receipt=Path("recovery-artifacts/fts205suffix-001/controls.jsonl")))
        source, suffix = gate.ranked_suffix_source()
        self.assertIn("if k1 == DefaultTokenPostingsRankK1 {", suffix)
        with tempfile.TemporaryDirectory() as tmp:
            gate.ranked_typed_suffix_overlay(tmp)
            combined = (Path(tmp) / source.name).read_text()
        self.assertEqual(combined, gate.type_ranked_insertion(suffix))
        self.assertIn("heap.Fix(&top, 0)", combined)
        self.assertNotIn("heap.Push(&top, candidate)", combined)
        with patch.object(gate, "check_host", side_effect=AssertionError("unexpected timing setup")):
            with self.assertRaisesRegex(RuntimeError, "CP4540"):
                gate.paired_binaries(spec, gate.ranked_typed_suffix_overlay)

    def test_ranked_destination(self):
        for spec in (gate.FTS205, gate.FTS206, gate.FTS150MAP, gate.FTS205MAP):
            for name in ("FTS194Destination", "FTS194LocalBuffer"):
                with self.subTest(layout=spec.candidate, check=name):
                    self.assertEqual(spec.required.count(name), 1)
                    self.assertRegex("Test" + name, spec.test_pattern)

    def test_ranked_narrow_heap(self):
        spec = gate.FTS205MAP
        self.assertEqual(spec.cells, gate.FTS205.cells)
        self.assertTrue(set(gate.FTS205.required + gate.FTS150MAP.required) <= set(spec.required))
        for cell in gate.FTS150MAP.cells:
            self.assertIn(gate.FTS150MAP.parity_prefix + cell, spec.required)
        def read(build):
            with tempfile.TemporaryDirectory() as tmp:
                build(tmp)
                return (Path(tmp) / gate.ranked_insertion_source().name).read_text()
        narrow = read(gate.ranked_map_overlay)
        self.assertEqual(read(gate.ranked_narrow_heap_overlay),
                         gate.type_ranked_insertion(gate.reserve_ranked_capacity(narrow)))
        plain = gate.FTS205GROW
        self.assertEqual(plain, replace(spec, candidate="grow",
                                       receipt=Path("recovery-artifacts/fts205grow-001/controls.jsonl")))
        self.assertEqual(read(gate.ranked_grow_overlay), gate.type_ranked_insertion(narrow))

    def test_ranked_combination(self):
        spec = gate.FTS205BOTH
        self.assertEqual(spec, replace(gate.FTS205, candidate="both",
                                      receipt=Path("recovery-artifacts/fts205both-001/controls.jsonl")))
        self.check_position_gate(spec, gate.ranked_combined_overlay, ("large", "all"), retired="CP4485")
        source = gate.ranked_insertion_source()
        def read_overlay(build):
            with tempfile.TemporaryDirectory() as tmp:
                build(tmp)
                return (Path(tmp) / source.name).read_text()
        original = source.read_text()
        typed = read_overlay(gate.ranked_incremental_overlay)
        reserved = read_overlay(gate.ranked_capacity_overlay)
        # Only the initial push changes below the traversal boundary.
        boundary = "\tvisitTokenPostingRows(candidates,"
        self.assertEqual(typed.split(boundary)[0], original.split(boundary)[0])
        self.assertEqual(reserved.split(boundary)[1], original.split(boundary)[1])
        self.assertEqual(read_overlay(gate.ranked_combined_overlay),
                         reserved.split(boundary)[0] + boundary + typed.split(boundary)[1])

    def test_ranked_init_suffix(self):
        spec = gate.FTS205INITSUFFIX
        self.assertEqual(spec.required, gate.FTS205SUFFIX.required)
        with tempfile.TemporaryDirectory() as tmp:
            gate.ranked_init_suffix_overlay(tmp)
            source, suffix = gate.ranked_suffix_source()
            trial = (Path(tmp) / source.name).read_text()
        self.assertEqual(trial, gate.type_ranked_insertion(gate.initialize_ranked_capacity(suffix)))
        with patch.object(gate, "check_host", side_effect=AssertionError("unexpected timing")):
            with self.assertRaisesRegex(RuntimeError, "CP4561"):
                gate.paired_binaries(spec, gate.ranked_init_suffix_overlay)

    def test_ranked_initializer_combinations(self):
        def read(build):
            with tempfile.TemporaryDirectory() as tmp:
                build(tmp)
                return (Path(tmp) / gate.ranked_insertion_source().name).read_text()

        base = gate.ranked_insertion_source().read_text()
        initialized = gate.initialize_ranked_capacity(base)
        self.assertIn("if k1 == DefaultTokenPostingsRankK1 {", initialized)
        for spec, build, original in (
            (gate.FTS205INIT, gate.ranked_typed_init_overlay, base),
            (gate.FTS205INITMAP, gate.ranked_typed_init_map_overlay, read(gate.ranked_map_overlay)),
        ):
            with self.subTest(layout=spec.candidate):
                expected = original.replace("heap.Init(&top)", "top.initCapacity(k1, limit, candidates.Count())")
                self.assertEqual(read(build), gate.type_ranked_insertion(expected + initialized[initialized.index("\n//go:noinline"):]))
                with patch.object(gate, "check_host", side_effect=AssertionError("unexpected timing")):
                    with self.assertRaisesRegex(RuntimeError, "CP4560"):
                        gate.paired_binaries(spec, build)
        self.assertEqual(gate.FTS205INITMAP.required, gate.FTS205MAP.required)
        self.assertEqual(gate.FTS205INIT.required, gate.FTS205.required)

    def test_ranked_heap_initializer(self):
        spec = gate.FTS206INIT
        self.check_position_gate(spec, gate.ranked_init_overlay, ("large", "all"))
        self.assertEqual(spec, replace(
            gate.FTS205, candidate="initCapacity",
            required=(*gate.FTS205.required, "FTS201QueueOrder"),
            test_pattern=gate.FTS205.test_pattern.replace("FTS205|", "FTS201QueueOrder|FTS205|"),
            receipt=Path("recovery-artifacts/fts206init-002/controls.jsonl")))
        source = gate.ranked_insertion_source()
        with tempfile.TemporaryDirectory() as tmp:
            gate.ranked_init_overlay(tmp)
            trial = (Path(tmp) / source.name).read_text()
        original = source.read_text()
        self.assertTrue(trial.startswith(original.replace("heap.Init(&top)",
                                                         "top.initCapacity(k1, limit, candidates.Count())")))
        self.assertEqual(trial, gate.initialize_ranked_capacity(original).replace(
            "if k1 == DefaultTokenPostingsRankK1 {", "if k1 <= math.MaxUint32 {"))
        self.assertIn("make(rankedTokenPostingsHeap, 0, min(uint64(limit), count))", trial)
        self.assertIn("heap.Init(top)", trial)
        self.assertIn("//go:noinline\nfunc (top *rankedTokenPostingsHeap) initCapacity", trial)

    def test_ranked_empty_heap_growth(self):
        spec = gate.FTS206GROW
        self.assertEqual(spec, replace(gate.FTS205, candidate="growEmpty",
                                      receipt=Path("recovery-artifacts/fts206grow-001/controls.jsonl")))
        source = gate.ranked_insertion_source()
        with tempfile.TemporaryDirectory() as tmp:
            gate.ranked_empty_growth_overlay(tmp)
            trial = (Path(tmp) / source.name).read_text()
        anchor = "heap.Init(&top)"
        before, after = source.read_text().split(anchor)
        self.assertTrue(trial.startswith(before.replace('"sort"', '"slices"\n\t"sort"') + anchor))
        self.assertTrue(trial.endswith(after))
        self.assertIn("if k1 == DefaultTokenPostingsRankK1 {", trial)
        self.assertIn("top = slices.Grow(top, int(min(uint64(limit), candidates.Count())))", trial)

    def test_ranked_single_term_reservation(self):
        spec = gate.FTS206SINGLE
        self.assertEqual(spec, replace(gate.FTS205, candidate="singleReserve",
                                      receipt=Path("recovery-artifacts/fts206single-001/controls.jsonl")))
        with tempfile.TemporaryDirectory() as tmp:
            gate.ranked_single_capacity_overlay(tmp)
            source = gate.ranked_insertion_source()
            trial = (Path(tmp) / source.name).read_text()
        original = source.read_text()
        self.assertIn("if len(terms) == 1 && k1 == DefaultTokenPostingsRankK1", trial)
        count = "min(uint64(limit), index.termRefRows[terms[0].termID])"
        self.assertLess(trial.index(count), trial.index("candidates := NewRoaringBitmap()"))
        self.assertTrue(trial.endswith(original[original.index("heap.Init(&top)"):]))

    def test_ranked_capacity(self):
        spec = gate.FTS206
        self.assertEqual(spec, replace(gate.FTS205, candidate="reserve",
                                      receipt=Path("recovery-artifacts/fts206-001/controls.jsonl")))
        self.check_position_gate(spec, gate.ranked_capacity_overlay, ("large", "all"), retired="CP4523")
        with tempfile.TemporaryDirectory() as tmp:
            gate.ranked_capacity_overlay(tmp)
            trial = (Path(tmp) / "chu48_ranked_token_postings_index.go").read_text()
            self.assertIn("min(uint64(limit), candidates.Count())", trial)
            self.assertIn("if k1 == DefaultTokenPostingsRankK1", trial)
            self.assertIn("heap.Push(&top, candidate)", trial)

    @staticmethod
    def ranked_allocations(arm):
        counts = {"primary": (4140, 8241, 89, 136, 28, 44, 136, 2),
                  "typed": (44, 47, 24, 36, 27, 34, 36, 2)}
        return "".join(f"\n    fts113_heap_test.go:66: FTS113 {cell} allocs={count}"
                       for cell, count in zip(gate.FTS205.cells, counts[arm], strict=True))

    def test_ranked_insertion_rejects_changed_corpus(self):
        read = Path.read_bytes

        def changed(path):
            data = read(path)
            if path.name == "fts112_ranked_test.go":
                self.assertEqual(data.count(b"i < 8192"), 1)
                return data.replace(b"i < 8192", b"i < 8191")
            return data

        with tempfile.TemporaryDirectory() as tmp, patch.object(Path, "read_bytes", changed):
            with self.assertRaisesRegex(ValueError, "ranked corpus"):
                gate.ranked_incremental_overlay(tmp)
            self.assertEqual(list(Path(tmp).iterdir()), [])

    def test_ranked_allocation_evidence(self):
        primary, typed = map(self.ranked_allocations, ("primary", "typed"))
        gate.verify_ranked_allocations(primary, typed + "\nFTS113 improving K1=0 allocs=17")
        gate.verify_ranked_allocations(primary.replace("4140", "4141"), typed.replace("44", "45"))
        for bad in (typed.rsplit("\n", 1)[0], typed + typed, typed.replace("47", "48"),
                    typed.replace("miss allocs=2", "miss allocs=3"), typed.replace("44", "44.5"), primary):
            with self.assertRaises(ValueError):
                gate.verify_ranked_allocations(primary, bad)
        with self.assertRaises(ValueError):
            gate.verify_ranked_allocations(primary + primary, typed)

    def test_ranked_missing_savings_stop_before_warmup(self):
        with (patch.object(self, "ranked_allocations", return_value=self.ranked_allocations("primary")),
              patch.object(gate, "select_quiet_core", side_effect=AssertionError("early core selection")),
              self.assertRaisesRegex(ValueError, "FTS-205 large")):
            self.check_pair(gate.FTS205, gate.ranked_incremental_overlay)

    def test_ranked_incremental_insertion(self):
        spec = gate.FTS205
        self.assertEqual(spec, replace(gate.RANKED_BASE, candidate="typed",
                                      required=gate.RANKED_BASE.required + gate.RANKED_DESTINATION,
                                      test_pattern=gate.RANKED_BASE.test_pattern.replace("FTS205|", "FTS205|FTS194Destination|FTS194LocalBuffer|"),
                                      quiet_core=True, core_intervals=12, wait_after_build=True,
                                      receipt=Path("recovery-artifacts/fts205-001/controls.jsonl")))
        self.check_position_gate(spec, gate.ranked_incremental_overlay, ("large", "all"))

    def test_ranked_heap_initialization(self):
        spec = gate.FTS113
        self.assertEqual(spec.receipt, Path("recovery-artifacts/fts113-002/controls.jsonl"))
        self.assertIn("FTS201QueueOrder", spec.required)
        self.assertRegex("TestFTS201QueueOrder", spec.test_pattern)
        with tempfile.TemporaryDirectory() as tmp:
            gate.ranked_heap_overlay(tmp)
            trial = (Path(tmp) / gate.bounded_ranked_source().name).read_text()
        self.assertIn("if k1 <= math.MaxUint32 {", trial)
        self.assertIn("if len(top) == limit {\n\t\t\t\t\theap.Init(&top)", trial)
        self.assertIn("return true\n\t\t\t}\n\t\t\tfor i > 0 {", trial)
        self.assertNotIn("heap.Push(&top, candidate)", trial)
        self.assertEqual(spec.required.count("FTS205InsertionOrder"), 1)
        self.assertRegex("TestFTS205InsertionOrder", spec.test_pattern)
        self.assertEqual((len(set(spec.cells)), spec.pairs, spec.duration), (8, 8, "200ms"))
        self.check_pair(spec, gate.ranked_heap_overlay)
        for cell in spec.cells:
            limit = 90 if cell in ("large", "all") else 105
            for value, passed in (((limit, 96, 3), True), ((limit+1, 96, 3), False),
                                  ((limit, 97, 3), False), ((limit, 96, 4), False)):
                self.assertEqual(gate.stable([((100, 96, 3), value)]*8, cell, spec), passed, cell)
        self.check_last_resource_mismatch(spec, 136)

    def test_ranked_unit_frequencies(self):
        spec = gate.FTS031RANK
        self.assertEqual(spec.cells, gate.FTS207RANK.cells)
        self.assertIn("FTS031RankFrequencies", spec.required)
        self.assertEqual(spec.receipt.parent.name, "fts031rank-001")
        self.check_position_gate(spec, gate.ranked_frequency_overlay, ("miss",), count=10)
        with tempfile.TemporaryDirectory() as tmp:
            gate.ranked_frequency_overlay(tmp)
            source = gate.ranked_insertion_source()
            trial = (Path(tmp) / source.name).read_text()
        original = source.read_text()
        self.assertTrue(trial.endswith(original[original.index("func tokenPostingsUniqueTokenFrequencies"):]))
        self.assertIn("if queryFrequencies != nil", trial)

    def test_single_score_leaf(self):
        header = "TEXT " + frames.PACKAGE + "rankedSingleScore(SB) test.go\n"
        self.assertEqual(frames.single_score_frame(header + "MOVQ AX, BX\nRET\n"), 0)
        self.assertEqual(frames.single_score_frame(header + "MOVQ AX, 0x8(SP)\nRET\n"), 0)
        for body in ("", "CALL helper(SB)\nRET", "PUSHQ BP\nRET", "SUBQ $0x10, SP\nRET"):
            with self.assertRaises(ValueError):
                frames.single_score_frame(header + body)

    def test_single_score(self):
        self.check_position_gate(gate.FTS112SCORE, gate.ranked_single_score_overlay,
                                 ("dense", "repeated", "partial"))
        with tempfile.TemporaryDirectory() as tmp:
            gate.ranked_single_score_overlay(tmp)
            source = gate.ranked_insertion_source()
            trial = (Path(tmp) / source.name).read_text()
        old = source.read_text()
        scorer = "func tokenPostingsBM25Score("
        self.assertIn(old[old.index(scorer):], trial)
        self.assertIn("if len(terms) == 1 {", trial)
        self.assertIn("score = tokenPostingsBM25Score(index.rows[row]", trial)
        self.assertIn("score = rankedSingleScore(index.rows[row]", trial)
        helper = trial[trial.index("func rankedSingleScore("):]
        self.assertIn("termID != term.termID", helper)
        self.assertNotIn("queryPositions", helper)
        self.assertEqual(trial.count("candidates.Add(row)"), 1)
        self.assertEqual(trial.count("heap.Push(&top, candidate)"), 1)

    def test_ranked_borrow(self):
        spec = gate.FTS112COVER
        self.assertEqual(spec.cells, gate.FTS207RANK.cells)
        self.assertTrue(set(gate.FTS112.required + gate.FTS207RANK.required) <= set(spec.required))
        with tempfile.TemporaryDirectory() as tmp:
            gate.ranked_borrow_overlay(tmp)
            trial = (Path(tmp) / gate.ranked_coverage_source().name).read_text()
        self.assertIn("if len(terms) == 1 || index.termRefRows[term.termID] == uint64(len(index.rows))", trial)
        self.assertEqual(trial.count("candidates.Add(row)"), 1)
        with patch.object(gate, "check_host", side_effect=AssertionError("unexpected timing")):
            with self.assertRaisesRegex(RuntimeError, "CP4563"):
                gate.paired_binaries(spec, gate.ranked_borrow_overlay)

    def test_ranked_coverage(self):
        spec = gate.FTS207RANK
        self.assertEqual(spec.cells, (*gate.FTS112.cells, "lateCover", "uncovered"))
        self.assertIn("FTS207RankCoverage", spec.required)
        self.assertIn("FTS207RankConcurrent", spec.required)
        self.assertEqual(spec.receipt.parent.name, "fts207rank-001")
        self.check_position_gate(spec, gate.ranked_coverage_overlay, ("multi", "lateCover"), count=10)
        with tempfile.TemporaryDirectory() as tmp:
            gate.ranked_coverage_overlay(tmp)
            source = gate.ranked_insertion_source()
            trial = (Path(tmp) / source.name).read_text()
        original = source.read_text()
        self.assertTrue(trial.startswith(original.split("candidates := NewRoaringBitmap()")[0]))
        self.assertTrue(trial.endswith(original[original.index("top := rankedTokenPostingsHeap{}"):]))
        self.assertIn("len(terms) > 1", trial)

    def test_ranked_single_posting(self):
        spec = gate.FTS112
        self.assertEqual((len(set(spec.cells)), spec.pairs, spec.duration), (8, 8, "200ms"))
        self.check_pair(spec, gate.ranked_posting_overlay)
        for cell in spec.cells:
            limit = 90 if cell in ("dense", "repeated", "partial") else 105
            for value, passed in (((limit, 96, 3), True), ((limit+1, 96, 3), False),
                                  ((limit, 97, 3), False), ((limit, 96, 4), False)):
                self.assertEqual(gate.stable([((100, 96, 3), value)]*8, cell, spec), passed, cell)
        self.check_last_resource_mismatch(spec, 136)

    def test_journal_compact_prefix(self):
        spec = gate.RPD102
        self.assertEqual((len(set(spec.cells)), spec.pairs, spec.duration), (11, 8, "200ms"))
        for plan in (spec, replace(spec, receipt=Path("renamed/controls.jsonl"))):
            with (patch.object(gate, "check_host", side_effect=AssertionError("reached host gate")),
                  self.assertRaisesRegex(RuntimeError, "CP4606")):
                gate.paired_binaries(plan, gate.compact_prefix_overlay)
        for cell in spec.cells:
            early = cell in ("second", "eighth", "ninth")
            size, allocs = (64, 2) if early else (480064, 3)
            base = (100, 480064, 3)
            good = (105, size, allocs)
            self.assertTrue(gate.stable([(base, good)] * 8, cell, spec))
            for bad in ((106, size, allocs), (105, size+1, allocs), (105, size, allocs+1)):
                self.assertFalse(gate.stable([(base, bad)] * 8, cell, spec))
                if bad[0] == 105:
                    self.assertFalse(gate.stable([(base, good)] * 7 + [(base, bad)], cell, spec))
        self.check_last_resource_mismatch(spec, 187)

    def test_journal_entry_protocol(self):
        spec = gate.RPD101_ENTRY
        self.assertEqual(spec.receipt.parent.name, "rpd101-entry-004")
        self.assertEqual((len(set(spec.cells)), spec.pairs, spec.duration), (6, 8, "200ms"))
        self.check_pair(spec, gate.tail_snapshot_overlay)
        self.check_last_resource_mismatch(spec, 102)
        for cell in spec.cells:
            base = (100, 64, 2)
            self.assertTrue(gate.stable([(base, (105, 64, 2))] * 8, cell, spec))
            for bad in ((106, 64, 2), (105, 65, 2), (105, 64, 3)):
                self.assertFalse(gate.stable([(base, bad)] * 8, cell, spec))

    def test_journal_entry_counters(self):
        text = "entry-cost scalarReuse 0 0\n--- PASS: TestRPD101Entry/scalarReuse (0.01s)\n"
        self.assertEqual(gate.entry_cost(text, "scalarReuse"), (0, 0))
        for bad in (text * 2, text.replace("PASS", "SKIP"), text.replace(" 0 0", " -1 0"),
                    text.replace("scalarReuse", "structuredReuse")):
            with self.assertRaises(ValueError):
                gate.entry_cost(bad, "scalarReuse")

    def test_journal_tail_snapshot(self):
        spec = gate.RPD101_SNAPSHOT
        self.assertEqual(spec.receipt.parent.name, "rpd101-004")
        self.assertEqual(spec.cells, gate.RPD101.cells)
        self.assertIn("RPD101RecordSnapshot", spec.required)
        self.check_pair(spec, gate.tail_snapshot_overlay)
        for name in ("tailPointer", "tailIndexed"):
            with (patch.object(gate, "check_host", side_effect=AssertionError("reached host gate")),
                  self.assertRaisesRegex(RuntimeError, "CP4608")):
                gate.paired_binaries(replace(spec, candidate=name), self.fail)

    def test_journal_tail_reservation(self):
        spec = gate.RPD101
        self.assertEqual((len(set(spec.cells)), spec.pairs, spec.duration), (11, 8, "200ms"))
        for plan in (spec, replace(spec, receipt=Path("renamed/controls.jsonl"))):
            with (patch.object(gate, "check_host", side_effect=AssertionError("reached host gate")),
                  self.assertRaisesRegex(RuntimeError, "CP4607")):
                gate.paired_binaries(plan, gate.tail_reservation_overlay)
        a = (100, 96, 3)
        for cell in spec.cells:
            limit = 90 if cell in ("large", "varint127", "varint128", "late", "optional") else 105
            for value, passed in (((limit, 96, 3), True), ((limit+1, 96, 3), False),
                                  ((limit, 97, 3), False), ((limit, 96, 4), False)):
                self.assertEqual(gate.stable([(a, value)]*8, cell, spec), passed, cell)
        self.check_last_resource_mismatch(spec, 187)

    def test_sql_bitmap_membership(self):
        spec = gate.FTS111
        self.assertEqual(spec.receipt.parent.name, "fts111-004")
        self.assertIn("FTS111CopiedOperands", spec.required)
        self.assertEqual(spec.cells[-9:], tuple(shape + op for shape in ("denseMiss", "mixedMiss", "sparseMiss")
                                                for op in ("AND", "OR", "XOR")))
        self.assertEqual((len(set(spec.cells)), spec.pairs, spec.duration), (25, 8, "200ms"))
        self.check_pair(spec, gate.bitmap_membership_overlay)
        a = (100, 96, 3)
        for cell in spec.cells:
            limit = 90 if cell.startswith(("dense", "mixed")) else 105
            for value, passed in (((limit, 96, 3), True), ((limit+1, 96, 3), False),
                                  ((limit, 97, 3), False), ((limit, 96, 4), False)):
                self.assertEqual(gate.stable([(a, value)]*8, cell, spec), passed, cell)
        self.check_last_resource_mismatch(spec, 425)

    def test_sql_multi_count(self):
        spec = gate.FTS110MULTI
        self.assertNotEqual(spec.receipt, gate.FTS110CONTAINERS.receipt)
        extra = tuple(shape + op for shape in ("four", "late", "alias", "mixed", "fallback")
                      for op in ("AND", "OR", "XOR"))
        self.assertEqual(spec.cells, gate.FTS110.cells + extra)
        self.assertEqual(spec.receipt.parent.name, "fts110multi-003")
        self.assertIn("FTS110Multi", spec.required)
        self.check_position_gate(spec, gate.multi_count_overlay, gate.FTS110_CASES[:21] + extra[:12], count=47)

    def test_sql_container_count(self):
        spec = gate.FTS110CONTAINERS
        self.assertNotEqual(spec.receipt, gate.FTS110.receipt)
        self.assertEqual(spec.cells, gate.FTS110.cells)
        self.assertIn("FTS110Containers", spec.required)
        targets = tuple(c for c in spec.cells if c.startswith(
            ("overlap", "same", "disjoint", "maximum", "differentHigh", "sparse")))
        self.check_position_gate(spec, gate.container_count_overlay, targets, count=32)

    def test_sql_count_shape_before_payload(self):
        for spec, build, schedule in (
                (gate.FTS110, gate.bitmap_count_overlay, "fts110-002"),
                (gate.FTS110CONTAINERS, gate.container_count_overlay, "fts110containers-002"),
                (gate.FTS110MULTI, gate.multi_count_overlay, "fts110multi-003")):
            with self.subTest(schedule=schedule), tempfile.TemporaryDirectory() as tmp:
                config = Path(build(tmp).removeprefix("-overlay="))
                target = Path("hat/hatSql/fts110_count.go").resolve()
                source = Path(json.loads(config.read_text())["Replace"][str(target)]).read_text()
                body = source.split("func fts110Count(", 1)[1].split("func fts110Consistent(", 1)[0]
                self.assertLess(body.index("left.bitmap.ContainerCount()"), body.index("fts110Consistent(left)"))
                self.assertIn("if eligible && fts110Consistent(left) && fts110Consistent(right) {", body)
                self.assertEqual(body.count("sqlCombineBitmaps("), 1)
                self.assertEqual(spec.receipt.parent.name, schedule)

    def test_sql_bitmap_count(self):
        spec = gate.FTS110
        self.assertEqual((len(set(spec.cells)), spec.pairs, spec.duration), (32, 8, "200ms"))
        self.check_pair(spec, gate.bitmap_count_overlay)
        a = (100, 96, 3)
        for cell in spec.cells:
            limit = 90 if cell.startswith(("overlap", "same", "disjoint", "maximum")) else 105
            for value, passed in (((limit, 96, 3), True), ((limit+1, 96, 3), False),
                                  ((limit, 97, 3), False), ((limit, 96, 4), False)):
                self.assertEqual(gate.stable([(a, value)]*8, cell, spec), passed, cell)
        self.check_last_resource_mismatch(spec, 544)

    def check_last_resource_mismatch(self, spec, last):
        with tempfile.TemporaryDirectory() as tmp, patch.object(gate.os, "fsync"):
            path = Path(tmp) / "controls.jsonl"
            calls = []

            def measure(name):
                calls.append(name)
                return (100, 97 if len(calls) == last else 96, 3)

            self.assertFalse(gate.json_schedule(path, measure, dict, {}, spec))
            self.assertEqual(len(calls), last)
            self.assertTrue(all(name.endswith("/primary") for name in calls))
            self.assertFalse(path.with_name("comparison.jsonl").exists())

    def test_dense_union_individual_controls(self):
        a = (100, 96, 3)
        for outlier in ((106, 96, 3), (102, 97, 3), (102, 96, 4)):
            pairs = [(a, (102, 96, 3))] * 7 + [(a, outlier)]
            self.assertFalse(gate.stable(pairs, spec=gate.FTS109))

    def test_unary_union_contract(self):
        spec = gate.FTS109UNARY
        self.assertEqual(spec.cells, ("dense", "sparse", "multi", "maxRow", "retained", "lateRetained", "tiny", "pair"))
        self.check_position_gate(spec, gate.unary_union_overlay, spec.cells[:4])

    def test_disjoint_union_contract(self):
        spec = gate.FTS109DISJOINT
        self.assertNotEqual(spec.receipt, gate.FTS109MIXED.receipt)
        self.assertEqual(spec.cells, ("splitMixed", "splitDense", "splitSparse", "splitMulti",
                                      "splitMax", "retained", "sharedKey", "touching"))
        self.check_position_gate(spec, gate.disjoint_union_overlay, spec.cells[:5])

    def test_mixed_union_contract(self):
        spec = gate.FTS109MIXED
        self.assertNotEqual(spec.receipt, gate.FTS109.receipt)
        self.assertEqual(spec.cells, ("subset", "reverse", "boundary", "maxRow",
                                      "retained", "otherKey", "twoDense", "crossing"))
        self.check_position_gate(spec, gate.mixed_union_overlay, spec.cells[:4], retired="CP4548")

    def test_dense_union_contract(self):
        spec = gate.FTS109
        self.assertEqual((len(spec.cells), spec.pairs, spec.duration), (12, 8, "200ms"))
        self.check_pair(spec, gate.dense_union_overlay)
        for cell in spec.cells:
            limit = 90 if cell in ("overlap", "disjoint", "maxRow", "sameRows") else 105
            for ns, size, count, passed in ((limit, 96, 3, True), (limit+1, 96, 3, False),
                                             (limit, 97, 3, False), (limit, 96, 4, False)):
                pair = ((100, 96, 3), (ns, size, count))
                self.assertEqual(gate.stable([pair]*8, cell, spec), passed)
                self.assertFalse(gate.stable([pair]*7, cell, spec))
        with tempfile.TemporaryDirectory() as tmp, patch.object(gate.os, "fsync"):
            path = Path(tmp) / "controls.jsonl"
            calls = []

            def measure(name):
                calls.append(name)
                return (106 if len(calls) == 204 else 100, 96, 3)

            self.assertFalse(gate.json_schedule(path, measure, dict, {}, spec))
            self.assertEqual(len(calls), 204)
            self.assertTrue(all(name.endswith("/primary") for name in calls))
            self.assertFalse(path.with_name("comparison.jsonl").exists())

    def test_sql_scope_cte_timing(self):
        import sql_subquery_scope as scope

        plan = scope.CTE
        self.assertEqual(plan.receipt, Path("recovery-artifacts/sql-scope-cte-001/controls.jsonl"))
        self.assertEqual(plan.cells, scope.SPEC.cells)
        self.check_writer_limits(scope, ("lookup_256_0", "lookup_256_4"), plan)
        self.check_writer_order(plan, "cte", 420, 220)
        self.check_writer_rejection(scope, "cte", plan)
        with (patch.object(sql_secondary_controls, "require_fts205") as first,
              patch.object(gate, "paired_binaries") as run):
            scope.timing(plan)
            first.assert_called_once_with()
            run.assert_called_once_with(plan, scope.cte_overlay)

    def test_sql_scope_cte_costs(self):
        import sql_subquery_scope as scope

        field = ("field", 256, 0)
        lookup = ("lookup", 256, 0)
        base = {field: (100, 10), lookup: (100, 10)}
        for other, target, valid in (((100, 10), (90, 9), True), ((99, 9), (90, 9), False),
                                     ((100, 10), (100, 9), False), ((100, 10), (90, 10), False)):
            args = (({}, {}, base), ({}, {}, {field: other, lookup: target}), scope.CTE)
            if valid:
                scope.compare(*args)
            else:
                with self.assertRaises(ValueError):
                    scope.compare(*args)

    def test_typed_hit_timing(self):
        import sql_typed_hit as hit

        plan = hit.SPEC
        self.assertEqual(plan.receipt, Path("recovery-artifacts/sql-typed-hit-001/controls.jsonl"))
        self.assertEqual(plan.benchmark, "BenchmarkSQLTypedHit")
        self.assertEqual(plan.cells, tuple(f"{name}_{n}_{w}" for n in (1, 256)
                                          for name in ("cold", "plain", "hit") for w in (0, 4)))
        self.assertEqual(plan.required, ("SQLTypedHitOwnership", "SQLTypedHitResolutionCount", "SQLTypedHitQueries",
                                         "SQLTypedHitRowCopy", "SQLTypedHitFinal", "SQLTypedHitFinal/native",
                                         "SQLTypedHitFinal/fallback", "SQLTypedHitFinal/nativeError",
                                         "SQLTypedHitFinal/fallbackError"))
        names = list(plan.required) + [plan.parity_prefix + cell for cell in plan.cells]
        for omitted in plan.required[3:]:
            checks = "\n".join(f"--- PASS: Test{name} (0s)" for name in names if name != omitted)
            with self.assertRaisesRegex(RuntimeError, omitted):
                gate.verify_checks(checks, plan)
        self.check_writer_limits(hit, ("hit_256_0", "hit_256_4"))
        self.check_writer_order(plan, "single", 252, 132)
        with patch.dict(gate.os.environ, SQL_SCOPE_HEAP="1", SQL76_SCREEN="heap"):
            self.check_writer_rejection(hit, "single", plan)
        with (patch.object(sql_secondary_controls, "require_fts205") as first,
              patch.object(gate, "paired_binaries") as run):
            hit.timing()
            first.assert_called_once_with()
            run.assert_called_once_with(plan, hit.overlay)

    def test_aggregate_argument_fields_timing(self):
        import sql_group_field as group

        plan = group.ARGUMENT_FIELDS
        self.assertEqual(plan.receipt, Path("recovery-artifacts/sql-argument-fields-001/controls.jsonl"))
        self.assertEqual(plan.benchmark, "BenchmarkSQLAggregateArgumentFields")
        native = tuple("NativeArgumentQueries/" + k for k in group.NATIVE_QUERIES.cells)
        streaming = tuple("GlobalArgumentQueries/" + k for k in group.GLOBAL_QUERIES.cells)
        self.assertEqual(plan.cells, native + streaming)
        self.assertEqual(len(plan.cells), 33)
        self.assertEqual(plan.required, group.NATIVE_QUERIES.required + group.GLOBAL_QUERIES.required)
        targets = tuple("GlobalArgumentQueries/" + case + "_" + str(rows)
                        for rows in (1, 256) for case in ("count", "sum", "mixed"))
        self.assertEqual(gate.SQL_AGGREGATE_ARGUMENT_FIELD_TARGETS, frozenset(targets))
        self.check_writer_limits(group, targets, plan)
        self.check_writer_order(plan, "field", 693, 363)
        with patch.dict(gate.os.environ, SQL_GROUP_QUERY_PROFILE="1"):
            self.check_writer_rejection(group, "field", plan)
        with (patch.object(sql_secondary_controls, "require_fts205") as first,
              patch.object(gate, "paired_binaries") as run):
            group.timing(plan)
            first.assert_called_once_with()
            run.assert_called_once_with(plan, group.aggregate_arguments_overlay)

    def test_aggregate_argument_fields_preflight(self):
        import sql_group_field as group

        plan = group.ARGUMENT_FIELDS
        frames = (2120, 1192, 664)
        base = {k: (64000, 200, 8) for k in plan.cells}
        trial = {}
        counts = {"GlobalArgumentQueries": {"count": 1, "sum": 1, "mixed": 5}}
        for key in plan.cells:
            path, label = key.split("/")
            case, n = label.rsplit("_", 1)
            saved = 16 * int(n) * counts.get(path, {}).get(case, 0)
            trial[key] = (64000 - 112 * saved, 200 - saved, 8)
        group.check_aggregate_arguments((frames, base), (frames, trial))
        for key, cost in trial.items():
            for i in range(3):
                changed = list(cost)
                changed[i] += 1
                with self.assertRaisesRegex(ValueError, key):
                    group.check_aggregate_arguments((frames, base), (frames, {**trial, key: tuple(changed)}))
        with self.assertRaisesRegex(ValueError, "frame grew"):
            group.check_aggregate_arguments((frames, base), ((2128, 1192, 664), trial))
        with (patch.object(group, "aggregate_profile", return_value=(frames, base)),
              patch.object(group, "aggregate_costs", return_value=(frames, {})),
              self.assertRaisesRegex(ValueError, "controls disagree")):
            group.verify_pair({"primary": Path("primary.test")}, {}, spec=plan)

    def test_native_argument_timing(self):
        import sql_group_field as group

        plan = group.NATIVE_PAIR
        self.assertEqual(plan.receipt, Path("recovery-artifacts/sql-native-arguments-001/controls.jsonl"))
        self.assertEqual(plan.benchmark, "BenchmarkSQLNativeArguments")
        cases = ("star", "count", "mixed", "predicate", "conditional", "multiple")
        planner = tuple("NativeArgumentPlan/" + k for k in cases + ("filtered", "fallback"))
        queries = tuple(f"NativeArgumentQueries/{k}_{n}" for n in (0, 1, 256) for k in cases)
        self.assertEqual(plan.cells, planner + queries)
        self.assertEqual(plan.required, group.NATIVE_QUERIES.required)
        targets = planner[1:6] + planner[7:] + queries[1:6] + queries[7:12]
        self.check_writer_limits(group, targets, plan)
        self.check_writer_order(plan, "borrow", 546, 286)
        with patch.dict(gate.os.environ, SQL_GROUP_QUERY_PROFILE="1"):
            self.check_writer_rejection(group, "borrow", plan)
        with (patch.object(sql_secondary_controls, "require_fts205") as first,
              patch.object(gate, "paired_binaries") as run):
            group.timing(plan)
            first.assert_called_once_with()
            run.assert_called_once_with(plan, group.native_arguments_overlay)

    def test_native_argument_preflight(self):
        import sql_group_field as group

        plan = group.NATIVE_PAIR
        frames = (1144, 1144, 1192)
        base = {k: (64000, 200, 8) for k in plan.cells}
        trial = {}
        for key in plan.cells:
            case = key.split("/")[1].split("_")[0]
            saved = {"star": 0, "filtered": 0, "mixed": 80, "multiple": 128, "conditional": 32}.get(case, 16)
            trial[key] = (64000 - 320 * saved, 200 - saved, 8)
        group.check_native_arguments((frames, base), (frames, trial))
        for key, cost in trial.items():
            for i in range(3):
                changed = list(cost)
                changed[i] += 1
                with self.assertRaisesRegex(ValueError, key):
                    group.check_native_arguments((frames, base), (frames, {**trial, key: tuple(changed)}))
        with self.assertRaisesRegex(ValueError, "frame grew"):
            group.check_native_arguments((frames, base), ((1152, 1144, 1192), trial))
        with (patch.object(group, "aggregate_profile", return_value=(frames, base)),
              patch.object(group, "aggregate_costs", return_value=(frames, {})),
              self.assertRaisesRegex(ValueError, "controls disagree")):
            group.verify_pair({"primary": Path("primary.test")}, {}, spec=plan)

    def test_aggregate_filter_timing(self):
        import sql_group_field as group

        plan = group.FILTER_FIELDS
        self.assertEqual(plan.receipt, Path("recovery-artifacts/sql-filter-fields-001/controls.jsonl"))
        self.assertEqual(plan.benchmark, "BenchmarkSQLAggregateFilterFields")
        self.assertEqual(len(set(plan.cells)), 33)
        self.assertEqual(len(set(plan.required)), 17)
        targets = tuple("NativeArgumentQueries/" + k + "_256" for k in ("predicate", "conditional", "multiple"))
        self.assertTrue(set(targets) <= set(plan.cells))
        self.check_writer_limits(group, targets, plan)
        self.check_writer_order(plan, "field", 693, 363)
        with patch.dict(gate.os.environ, SQL_GROUP_QUERY_PROFILE="1"):
            self.check_writer_rejection(group, "field", plan)
        with (patch.object(sql_secondary_controls, "require_fts205") as first,
              patch.object(gate, "paired_binaries") as run):
            group.timing(plan)
            first.assert_called_once_with()
            run.assert_called_once_with(plan, group.filter_fields_overlay)

    def test_aggregate_filter_preflight(self):
        import sql_group_field as group

        plan = group.FILTER_FIELDS
        frames = (2120, 1192, 664)
        base = {k: (2000000, 20000, 8) for k in plan.cells}
        trial = {}
        for key in plan.cells:
            saved = 0
            if key.startswith(("NativeArgumentQueries/predicate_", "NativeArgumentQueries/conditional_",
                               "NativeArgumentQueries/multiple_")):
                saved = int(key.split("_")[-1]) * (64 if "/multiple" in key else 16)
            trial[key] = (2000000 - 112 * saved, 20000 - saved, 8)
        group.check_filter_fields((frames, base), (frames, trial))
        for key, cost in trial.items():
            for i in range(3):
                changed = list(cost)
                changed[i] += 1
                with self.assertRaisesRegex(ValueError, key):
                    group.check_filter_fields((frames, base), (frames, {**trial, key: tuple(changed)}))
        with self.assertRaisesRegex(ValueError, "frame grew"):
            group.check_filter_fields((frames, base), ((2128, 1192, 664), trial))
        with (patch.object(group, "aggregate_profile", return_value=(frames, base)),
              patch.object(group, "aggregate_costs", return_value=(frames, {})),
              self.assertRaisesRegex(ValueError, "controls disagree")):
            group.verify_pair({"primary": Path("primary.test")}, {}, spec=plan)

    def test_global_argument_timing(self):
        import sql_group_field as group

        plan = group.GLOBAL_PAIR
        self.assertEqual(plan.receipt, Path("recovery-artifacts/sql-global-arguments-001/controls.jsonl"))
        cases = ("star", "count", "sum", "mixed", "expression")
        planner = tuple("GlobalArgumentPlan/" + k for k in cases + ("fallback",))
        queries = tuple(f"GlobalArgumentQueries/{k}_{n}" for n in (0, 1, 256) for k in cases)
        self.assertEqual(plan.cells, planner + queries)
        self.assertEqual(plan.required, group.GLOBAL_QUERIES.required)
        targets = planner[1:] + queries[1:5] + queries[6:10]
        self.check_writer_limits(group, targets, plan)
        self.check_writer_order(plan, "borrow", 441, 231)
        with patch.dict(gate.os.environ, SQL_GROUP_QUERY_PROFILE="1"):
            self.check_writer_rejection(group, "borrow", plan)
        with (patch.object(sql_secondary_controls, "require_fts205") as first,
              patch.object(gate, "paired_binaries") as run):
            group.timing(plan)
            first.assert_called_once_with()
            run.assert_called_once_with(plan, group.global_arguments_overlay)

    def test_global_argument_preflight(self):
        import sql_group_field as group

        plan = group.GLOBAL_PAIR
        frames = (512, 1024, 256)
        base = {k: (32000, 100, 8) for k in plan.cells}
        trial = {}
        for key in plan.cells:
            saved = 0 if "/star" in key else 80 if "/mixed" in key else 16
            trial[key] = (32000 - 320 * saved, 100 - saved, 8)
        group.check_global_arguments((frames, base), (frames, trial))
        for key, cost in trial.items():
            for i in range(3):
                changed = list(cost)
                changed[i] += 1
                with self.assertRaisesRegex(ValueError, key):
                    group.check_global_arguments((frames, base), (frames, {**trial, key: tuple(changed)}))
        with self.assertRaisesRegex(ValueError, "frame grew"):
            group.check_global_arguments((frames, base), ((512, 1024, 264), trial))
        with (patch.object(group, "aggregate_profile", return_value=(frames, base)),
              patch.object(group, "aggregate_costs", return_value=(frames, {})),
              self.assertRaisesRegex(ValueError, "controls disagree")):
            group.verify_pair({"primary": Path("primary.test")}, {}, spec=plan)

    def test_projection_names_timing(self):
        import sql_group_field as group

        plan = group.NAMES_PAIR
        self.assertEqual(plan.receipt, Path("recovery-artifacts/sql-projection-names-001/controls.jsonl"))
        targets = tuple("ProjectionNameCosts/" + key for key in ("implicit", "mixed", "literal", "late", "early", "filtered"))
        self.assertEqual(plan.cells, group.STATE_PAIR.cells + targets)
        self.assertEqual(len(set(plan.cells)), 30)
        self.assertEqual(set(plan.required), set(group.PROJECTION_NAMES.required) | set(group.NAME_CALLERS))
        self.check_writer_limits(group, targets, plan)
        self.check_writer_order(plan, "names", 630, 330)
        with patch.dict(gate.os.environ, SQL_GROUP_QUERY_PROFILE="1"):
            self.check_writer_rejection(group, "names", plan)
        with (patch.object(sql_secondary_controls, "require_fts205") as first,
              patch.object(gate, "paired_binaries") as run):
            group.timing(plan)
            first.assert_called_once_with()
            run.assert_called_once_with(plan, group.projection_names_overlay)

    def test_projection_names_preflight(self):
        import sql_group_field as group

        plan = group.NAMES_PAIR
        frames = (888, 1536, 1344, 392, 1056, 648, 1456)
        base = {k: (10000, 500, 32) for k in plan.cells}
        trial = {}
        for key in plan.cells:
            case = key.split("/")[1]
            size = 96 if case.startswith("multi_") or case in ("mixed", "late") else 32
            saved = {"early": (128, 5, 32), "literal": (40, 2, 8)}.get(case, (size, 1, 0))
            trial[key] = (10000 - 16 * saved[0], 500 - 16 * saved[1], 32 - saved[2])
        group.check_projection_names((frames, base), (frames, trial))
        for key, cost in trial.items():
            for i in range(3):
                changed = list(cost)
                changed[i] += 1
                with self.assertRaisesRegex(ValueError, key):
                    group.check_projection_names((frames, base), (frames, {**trial, key: tuple(changed)}))
        with self.assertRaisesRegex(ValueError, "frame grew"):
            group.check_projection_names((frames, base), (frames[:-1] + (1464,), trial))
        with (patch.object(group, "aggregate_profile", return_value=(frames, base)),
              patch.object(group, "aggregate_costs", return_value=(frames, {})),
              self.assertRaisesRegex(ValueError, "controls disagree")):
            group.verify_pair({"primary": Path("primary.test")}, {}, spec=plan)

    def test_ordered_decimal_timing(self):
        import sql_group_field as group

        plan = group.DECIMAL_PAIR
        self.assertEqual(plan.receipt, Path("recovery-artifacts/sql-ordered-decimal-001/controls.jsonl"))
        self.assertEqual(plan.cells, group.INT_KEY.cells + tuple(
            f"OrderedKeyRange/{path}_{kind}_{n}" for n in (4, 128)
            for kind in ("wide", "negative", "minus", "text", "unsigned") for path in ("fields", "stream")))
        self.assertEqual(len(set(plan.cells)), 44)
        targets = [k for k in group.INT_KEY.cells if k.endswith("_128")]
        targets.extend(k for k in plan.cells if any(x in k for x in ("_wide_", "_negative_", "_minus_")))
        self.assertEqual(len(targets), 18)
        self.check_writer_limits(group, targets, plan)
        self.check_writer_order(plan, "decimal", 924, 484)
        with patch.dict(gate.os.environ, SQL_GROUP_QUERY_PROFILE="1", SQL_ORDERED_KEY_KIND="wide"):
            self.check_writer_rejection(group, "decimal", plan)
        with (patch.object(sql_secondary_controls, "require_fts205") as first,
              patch.object(gate, "paired_binaries") as run):
            group.timing(plan)
            first.assert_called_once_with()
            run.assert_called_once_with(plan, group.int_key_overlay)

    def test_ordered_decimal_preflight(self):
        import sql_group_field as group

        plan = group.DECIMAL_PAIR
        base = {key: (10000, 5000, 20) for key in plan.cells}
        trial = {}
        for key in plan.cells:
            size, count = group.decimal_savings(key)
            trial[key] = (10000 - size, 5000 - count, 20)
        self.assertEqual(trial["OrderedAggregateStream/star_128"], (3872, 2116, 20))
        self.assertEqual(trial["OrderedKeyRange/fields_negative_128"], (9632, 4996, 20))
        self.assertEqual(trial["OrderedKeyRange/stream_text_4"], (10000, 5000, 20))
        frames = (888, 1536, 392, 1056)
        group.check_decimal((frames, base), (frames, trial))
        for key, (size, count, tiny) in trial.items():
            with self.assertRaisesRegex(ValueError, key):
                group.check_decimal((frames, base), (frames, {**trial, key: (size + 1, count, tiny)}))
        with (patch.object(group, "aggregate_profile", return_value=(frames, base)),
              patch.object(group, "aggregate_costs", return_value=(frames, {})),
              self.assertRaisesRegex(ValueError, "controls disagree")):
            group.verify_pair({"primary": Path("primary.test")}, {}, spec=plan)

    def test_ordered_key_range_accounting(self):
        import sql_group_field as group

        def read(spec, lines):
            with patch.object(group.subprocess, "run", return_value=Mock(stdout="\n".join(lines))):
                return group.profile(Path("primary.test"), {}, "primary", replace(spec, cells=("probe",)))

        normal = [f"grid probe {i} 1000 20 0 0 3" for i in range(5)]
        special = ["key" + line + " 0" for line in normal]
        special[3] = "keygrid probe 3 1080 21 0 0 3 1"
        for spec, rows in ((group.KEY_RANGE, special), (group.INT_KEY, normal)):
            self.assertEqual(read(spec, rows), {"probe": (1000, 20, 3)})
        with self.assertRaisesRegex(ValueError, "missing query batches"):
            read(group.INT_KEY, special)
        with self.assertRaisesRegex(ValueError, "missing query batches"):
            read(group.KEY_RANGE, normal)
        for changed in ("1081 21", "1080 22"):
            with self.assertRaisesRegex(ValueError, "unstable query"):
                read(group.KEY_RANGE, [line.replace("1080 21", changed) for line in special])

    def test_ordered_aggregate_isolation_required(self):
        import sql_group_field as group

        for plan in (group.STREAM, group.AGGREGATE_PAIR, group.STATE_PAIR):
            self.assertRegex("TestSQLAggregateIsolation", plan.test_pattern)
            for worker in range(1, 5):
                self.assertIn(f"SQLAggregateIsolation/{worker}", plan.required)

    def test_ordered_state_timing(self):
        import sql_group_field as group

        plan = group.STATE_PAIR
        self.assertEqual(plan.receipt, Path("recovery-artifacts/sql-ordered-state-001/controls.jsonl"))
        self.assertEqual(plan.parity_prefix, "SQL")
        self.assertEqual(plan.cells, tuple(
            f"{prefix}{path}/{key}_{n}"
            for prefix, counts in (("AggregateSmall", (0, 1)), ("OrderedAggregate", (4, 128)))
            for path in ("Fields", "Stream") for n in counts for key in ("star", "sum", "multi")))
        self.check_writer_limits(group, [k for k in plan.cells if k.endswith("_128")], plan)
        self.check_writer_order(plan, "reuse", 504, 264)
        with patch.dict(gate.os.environ, SQL_GROUP_QUERY_PROFILE="1"):
            self.check_writer_rejection(group, "reuse", plan)
        with (patch.object(sql_secondary_controls, "require_fts205") as first,
              patch.object(gate, "paired_binaries") as run):
            group.timing(plan)
            first.assert_called_once_with()
            run.assert_called_once_with(plan, group.state_overlay)

    def test_ordered_state_profiles(self):
        import sql_group_field as group

        frames = (888, 1536, 392, 1056)
        base = {k: (9000000, 40000, 10) for k in group.STATE_PAIR.cells}
        trial = {}
        for key in base:
            saved = 16 * max(0, int(key.rsplit("_", 1)[1]) - 1)
            width = 2304 if "/multi_" in key else 768
            trial[key] = (9000000 - width * saved, 40000 - saved, 10)
        group.check_state((frames, base), (frames, trial))
        for key, cost in trial.items():
            for i in range(3):
                changed = list(cost)
                changed[i] += 1
                with self.assertRaisesRegex(ValueError, key):
                    group.check_state((frames, base), (frames, {**trial, key: tuple(changed)}))
        with self.assertRaisesRegex(ValueError, "frame grew"):
            group.check_state((frames, base), ((888, 1544, 392, 1056), trial))
        with (patch.object(group, "aggregate_profile", return_value=(frames, base)) as profile,
              patch.object(group, "aggregate_costs", return_value=(frames, {})),
              self.assertRaisesRegex(ValueError, "controls disagree")):
            group.verify_pair({"primary": Path("primary.test")}, {}, spec=group.STATE_PAIR)
        profile.assert_called_once()

    def test_aggregate_timing(self):
        import sql_group_field as group

        plan = group.AGGREGATE_PAIR
        self.assertEqual(plan.receipt, Path("recovery-artifacts/sql-ordered-aggregate-001/controls.jsonl"))
        self.assertEqual(plan.cells, tuple(f"{path}/{key}_{n}" for path in ("Fields", "Stream")
                                          for n in (4, 128) for key in ("star", "sum", "multi")))
        self.assertEqual(plan.parity_prefix, "SQLOrderedAggregate")
        self.check_writer_limits(group, [k for k in plan.cells if "/star_" not in k], plan)
        self.check_writer_order(plan, "direct", 252, 132)
        with patch.dict(gate.os.environ, SQL_GROUP_QUERY_PROFILE="1"):
            self.check_writer_rejection(group, "direct", plan)
        with (patch.object(sql_secondary_controls, "require_fts205") as first,
              patch.object(gate, "paired_binaries") as run):
            group.timing(plan)
            first.assert_called_once_with()
            run.assert_called_once_with(plan, group.aggregate_overlay)

    def test_aggregate_pair_profiles(self):
        import sql_group_field as group

        frames = (888, 1536, 392, 1056)
        base = {k: (3000000, 25000, 10) for k in group.AGGREGATE_PAIR.cells}
        trial = {}
        for k in base:
            saved = 0 if "/star_" in k else 4096 if "/sum_" in k else 20480
            trial[k] = (3000000 - 112 * saved, 25000 - saved, 10)
        group.check_aggregate((frames, base), (frames, trial))
        for i in range(4):
            larger = list(frames)
            larger[i] += 8
            with self.assertRaisesRegex(ValueError, "frame grew"):
                group.check_aggregate((frames, base), (larger, trial))
        for k, cost in trial.items():
            for i in range(3):
                changed = list(cost)
                changed[i] += 1
                with self.assertRaisesRegex(ValueError, k):
                    group.check_aggregate((frames, base), (frames, {**trial, k: tuple(changed)}))
        with (patch.object(group, "aggregate_profile", return_value=(frames, base)) as profile,
              patch.object(group, "aggregate_costs", return_value=(frames, {})),
              self.assertRaisesRegex(ValueError, "controls disagree")):
            group.verify_pair({"primary": Path("primary.test")}, {}, spec=group.AGGREGATE_PAIR)
        profile.assert_called_once()

    def test_ordered_group_field_timing(self):
        import sql_group_field as group

        plan = group.ORDERED
        self.assertEqual(plan.receipt, Path("recovery-artifacts/sql-ordered-group-field-001/controls.jsonl"))
        self.assertEqual(plan.cells, tuple(f"{path}_{n}_{w}" for n in (4, 256)
                                          for path in ("indexed", "fallback") for w in (0, 4)))
        self.check_writer_limits(group, [k for k in plan.cells if k.startswith("indexed_")], plan)
        self.check_writer_order(plan, "direct", 168, 88)
        with patch.dict(gate.os.environ, SQL_GROUP_QUERY_PROFILE="1"):
            self.check_writer_rejection(group, "direct", plan)
        with (patch.object(sql_secondary_controls, "require_fts205") as first,
              patch.object(gate, "paired_binaries") as run):
            group.timing(plan)
            first.assert_called_once_with()
            run.assert_called_once_with(plan, group.ordered_overlay)

    def test_ordered_group_field_costs(self):
        import sql_group_field as group

        base = {key: (600000, 9000, 10) for key in group.ORDERED.cells}
        trial = {key: cost if key.startswith("fallback_") else (141248, 4904, 10)
                 for key, cost in base.items()}
        group.check_ordered((1176, base), (1176, trial))
        with self.assertRaisesRegex(ValueError, "frame grew"):
            group.check_ordered((1176, base), (1184, trial))
        for key, cost in trial.items():
            for i in range(3):
                changed = list(cost)
                changed[i] += 1
                with self.assertRaisesRegex(ValueError, key):
                    group.check_ordered((1176, base), (1176, {**trial, key: tuple(changed)}))
        with (patch.object(group, "ordered_profile", return_value=(1176, base)) as profile,
              patch.object(group, "ordered_costs", return_value=(1176, {})),
              self.assertRaisesRegex(ValueError, "controls disagree")):
            group.verify_pair({"primary": Path("primary.test")}, {}, spec=group.ORDERED)
        profile.assert_called_once()

    def test_group_field_timing(self):
        import sql_group_field as group

        plan = group.SPEC
        self.assertEqual(plan.receipt, Path("recovery-artifacts/sql-group-field-001/controls.jsonl"))
        self.assertEqual(plan.benchmark, "BenchmarkSQLGroupField")
        self.assertEqual(plan.cells, tuple(f"{key}_{n}_{w}" for n in (4, 256)
                                          for key in ("field", "mixed", "expr") for w in (0, 4)))
        self.assertEqual(plan.parity_prefix, "SQLGroupFieldQueries/")
        self.assertIn("SQLGroupFieldParity", plan.required)
        self.check_writer_limits(group, [k for k in plan.cells if not k.startswith("expr_")])
        self.check_writer_order(plan, "direct", 252, 132)
        with patch.dict(gate.os.environ, SQL_GROUP_QUERY_PROFILE="1"):
            self.check_writer_rejection(group, "direct")
        with (patch.object(sql_secondary_controls, "require_fts205") as first,
              patch.object(gate, "paired_binaries") as run):
            group.timing()
            first.assert_called_once_with()
            run.assert_called_once_with(plan, group.overlay)

    def test_group_field_heap_gate(self):
        import sql_group_field as group

        base = {key: (600000, 9000, 10) for key in group.SPEC.cells}
        trial = {key: cost if key.startswith("expr_") else (141248, 4904, 10)
                 for key, cost in base.items()}
        group.check_savings(base, trial)
        for key, cost in trial.items():
            for i in range(3):
                changed = list(cost)
                changed[i] += 1
                with self.assertRaisesRegex(ValueError, key):
                    group.check_savings(base, {**trial, key: tuple(changed)})
        with (patch.object(group, "profile", return_value=base) as profile,
              patch.object(group, "queries", return_value={}),
              self.assertRaisesRegex(ValueError, "unchanged queries disagree")):
            group.verify_pair({"primary": Path("primary.test")}, {}, spec=group.SPEC)
        profile.assert_called_once()

    def test_parallel_projection_timing(self):
        import sql_parallel_projection as projection

        plan = projection.SPEC
        self.assertEqual(plan.receipt, Path("recovery-artifacts/sql-projection-001/controls.jsonl"))
        self.assertEqual(plan.benchmark, "BenchmarkSQLParallelProjection")
        grouped = tuple(f"{name}_256_{w}" for name in ("keep", "half", "drop") for w in (0, 4))
        self.assertEqual(plan.cells, projection.TYPED.cells + grouped)
        self.assertEqual(plan.parity_prefix, "SQLParallelProjection/")
        targets = tuple(name for name in plan.cells if name.endswith("_256_4"))
        self.check_writer_limits(projection, targets)
        self.check_writer_order(plan, "compact", 378, 198)
        with patch.dict(gate.os.environ, SQL_SCOPE_HEAP="1", SQL76_SCREEN="heap"):
            self.check_writer_rejection(projection, "compact")
        with (patch.object(sql_secondary_controls, "require_fts205") as first,
              patch.object(gate, "paired_binaries") as run):
            projection.timing()
            first.assert_called_once_with()
            run.assert_called_once_with(plan, projection.overlay)

    def test_parallel_projection_controls(self):
        import sql_parallel_projection as projection

        frames = (13448, 1112)
        baseline = {(name, n, w): (100, 10) for name in ("cold", "plain", "hit")
                    for n in (1, 256) for w in (0, 4)}
        trial = {key: (90, 9) if key[1:] == (256, 4) else cost for key, cost in baseline.items()}
        projection.compare((frames, baseline), (frames, trial))
        for key in baseline:
            with self.assertRaises(ValueError):
                bad = (90, 10) if key[1:] == (256, 4) else (90, 9)
                projection.compare((frames, baseline), (frames, {**trial, key: bad}))
        for changed in ((13456, 1112), (13448, 1120)):
            with self.assertRaisesRegex(ValueError, "frame grew"):
                projection.compare((frames, baseline), (changed, trial))
        source = Path("hat/hatSql/query.go").read_text()
        with (patch.object(Path, "read_text", return_value=source.replace("groupWait.Wait()", "")),
              patch.object(gate, "write_position_overlay") as write, self.assertRaises(ValueError)):
            projection.overlay(None)
        write.assert_not_called()

    def test_typed_hit_grid(self):
        import sql_typed_hit as hit

        rows = [f"grid {cell} {batch} 1712 162 1 1 8" for cell in hit.SPEC.cells for batch in range(5)]
        costs = hit.grid_costs("\n".join(rows))
        self.assertEqual(len(costs), 12)
        self.assertEqual(costs["hit", 256, 4], (100, 10))
        for bad in (rows[:-1], rows + rows[:1], rows[1:] + ["grid hit_256_4 5 1712 162 1 1 8"],
                    rows[:-1] + ["grid hit_256_4 4 1712 162 1 0 8"],
                    rows[:-1] + ["grid hit_256_4 4 1712 162 1 1 7"],
                    [row.replace("1712", "1713") for row in rows]):
            with self.assertRaises(ValueError):
                hit.grid_costs("\n".join(bad))
        with patch.object(hit, "profile", side_effect=[costs, {}]), patch.object(hit, "overlay") as trial:
            with self.assertRaises(ValueError):
                hit.grid("tmp")
            trial.assert_not_called()

    def test_typed_hit_paired_grid(self):
        import sql_typed_hit as hit

        commands = {"primary": Path("pair/primary.test"), "single": Path("pair/single.test")}
        env = {"GOGC": "100"}
        key = ("hit", 256, 0)
        primary = (1112, {key: (100, 10)})
        trial = (1112, {key: (90, 9)})
        with (patch.object(hit, "profile_binary", side_effect=[primary, trial]) as run,
              patch.object(hit, "profile", return_value=primary) as control):
            hit.verify_pair(commands, env, spec=hit.SPEC)
            self.assertEqual([c.args for c in run.call_args_list],
                             [(commands[arm], env, arm) for arm in ("primary", "single")])
            self.assertEqual([c.kwargs for c in run.call_args_list], [{"full": True}] * 2)
            control.assert_called_once_with(Path("pair"), "control", [], full=True)
        with (patch.object(hit, "profile_binary", return_value=primary) as run,
              patch.object(hit, "profile", return_value=trial)):
            with self.assertRaisesRegex(ValueError, "controls disagree"):
                hit.verify_pair(commands, env, spec=hit.SPEC)
            self.assertEqual(run.call_count, 1)
        with (patch.object(hit, "profile_binary", return_value=primary),
              patch.object(hit, "profile", return_value=primary)):
            with self.assertRaisesRegex(ValueError, "missing typed savings"):
                hit.verify_pair(commands, env, spec=hit.SPEC)

    def test_typed_hit_resources(self):
        import sql_typed_hit as hit

        costs = {(name, 256, 4): (100, 10) for name in ("cold", "plain", "hit")}
        trial = {**costs, ("hit", 256, 4): (90, 9)}
        hit.compare((1112, costs), (1112, trial))
        with self.assertRaises(ValueError):
            hit.compare((1112, costs), (1120, trial))
        for key in costs:
            for cost in ((90, 10), (100, 9), (101, 11)):
                with self.assertRaises(ValueError):
                    hit.compare((1112, costs), (1112, {**trial, key: cost}))

    def test_recursive_seed_timing(self):
        import sql_recursive_scope as scope

        plan = scope.SEED
        self.assertEqual(plan.receipt, Path("recovery-artifacts/sql-seed-001/controls.jsonl"))
        self.assertEqual(plan.benchmark, "BenchmarkSQLRecursiveSeed")
        self.assertEqual(plan.cells, tuple(f"{name}_{n}_{w}" for n in (1, 256)
                                          for name in ("plain", "wide", "search", "cycle", "both") for w in (0, 4)))
        self.assertIn("SQLRecursiveScopeSeedIsolation", plan.required)
        self.assertTrue(set(scope.SPEC.required).issubset(plan.required))
        targets = tuple(f"{name}_256_{w}" for name in ("wide", "search", "cycle", "both") for w in (0, 4))
        self.check_writer_limits(scope, targets, plan)
        self.check_writer_order(plan, "seed", 420, 220)
        with patch.dict(gate.os.environ, SQL_SCOPE_HEAP="1", SQL76_SCREEN="heap"):
            self.check_writer_rejection(scope, "seed", plan)
        with (patch.object(sql_secondary_controls, "require_fts205") as first,
              patch.object(gate, "paired_binaries") as run):
            scope.timing(plan)
            first.assert_called_once_with()
            run.assert_called_once_with(plan, scope.seed_overlay)
            with self.assertRaises(ValueError):
                scope.timing(replace(plan, candidate="transfer"))
            run.assert_called_once()

    def test_recursive_seed_requires_working_table_copy(self):
        import sql_recursive_scope as scope

        source = Path("hat/hatSql/query.go").read_text()
        without_copy = source.replace("ctes[cte.name] = cloneSQLRows(frontier)", "ctes[cte.name] = frontier")
        with (patch.object(Path, "read_text", return_value=without_copy),
              patch.object(gate, "write_position_overlay") as write,
              self.assertRaisesRegex(ValueError, "seed isolation")):
            scope.seed_overlay(None)
        write.assert_not_called()

    def test_recursive_mapped_timing(self):
        import sql_recursive_scope as scope

        plan = scope.MAPPED
        self.assertEqual(plan.receipt, Path("recovery-artifacts/sql-mapped-001/controls.jsonl"))
        self.assertEqual(plan.benchmark, "BenchmarkSQLRecursiveMapped")
        names = ("wide", "search", "cycle", "both")
        cases = ("plain", *names, *("borrowed" + name for name in names))
        self.assertEqual(plan.cells, tuple(f"{name}_{n}_{w}" for n in (1, 256) for name in cases for w in (0, 4)))
        self.assertIn("SQLRecursiveScopeMappedOwnership", plan.required)
        for declaration in ("walk(n)", "walk"):
            for reader in range(8):
                self.assertIn(f"SQLRecursiveScopeMappedConcurrent/{declaration}/reader{reader}", plan.required)
        self.assertTrue(set(scope.SEED.required).issubset(plan.required))
        self.check_writer_limits(scope, tuple(f"{name}_256_{w}" for name in names for w in (0, 4)), plan)
        self.check_writer_order(plan, "mapped", 756, 396)
        with patch.dict(gate.os.environ, SQL_SCOPE_HEAP="1", SQL76_SCREEN="heap"):
            self.check_writer_rejection(scope, "mapped", plan)
        with (patch.object(sql_secondary_controls, "require_fts205") as first,
              patch.object(gate, "paired_binaries") as run):
            scope.timing(plan)
            first.assert_called_once_with()
            run.assert_called_once_with(plan, scope.mapped_overlay)
            with self.assertRaises(ValueError):
                scope.timing(replace(plan, candidate="seed"))
            run.assert_called_once()
        for name in cases[5:]:
            key = name, 256, 0
            with self.assertRaises(ValueError):
                scope.compare(({}, {key: (100, 10)}), ({}, {key: (90, 9)}))

    def test_recursive_mapped_requires_private_rows(self):
        import sql_recursive_scope as scope

        source = Path("hat/hatSql/query.go").read_text()
        for required in ("seedRows, err := sqlCTEOutputRows(cte, seed)", "frontier := cloneSQLRows(seedRows)",
                         "ctes[cte.name] = cloneSQLRows(frontier)", "mapped := make(SQLRow, len(cte.columns))"):
            with (patch.object(Path, "read_text", return_value=source.replace(required, "")),
                  patch.object(gate, "write_position_overlay") as write,
                  self.assertRaisesRegex(ValueError, "mapped seed ownership")):
                scope.mapped_overlay(None)
            write.assert_not_called()

    def test_recursive_scope_timing(self):
        import sql_recursive_scope as scope

        plan = scope.SPEC
        self.assertEqual(plan.receipt, Path("recovery-artifacts/sql-recursive-001/controls.jsonl"))
        self.assertEqual(plan.benchmark, "BenchmarkSQLRecursiveScope")
        self.assertEqual(plan.cells, tuple(f"{name}_{n}_{w}" for n in (1, 256)
                                          for name in ("plain", "wide", "deep") for w in (0, 4)))
        self.assertEqual(plan.required, ("SQLRecursiveScopeOwnership", "SQLRecursiveScopeSemantics",
                                         "SQLRecursiveScopeQueries"))
        self.check_writer_limits(scope, ("wide_256_0", "wide_256_4", "deep_256_0", "deep_256_4"))
        self.check_writer_order(plan, "transfer", 252, 132)
        with patch.dict(gate.os.environ, SQL_SCOPE_HEAP="1", SQL76_SCREEN="heap"):
            self.check_writer_rejection(scope, "transfer", plan)
        with (patch.object(sql_secondary_controls, "require_fts205") as first,
              patch.object(gate, "paired_binaries") as run):
            scope.timing()
            first.assert_called_once_with()
            run.assert_called_once_with(plan, scope.transfer_overlay)

    def test_lateral_scope_timing(self):
        import sql_subquery_scope as scope

        plan = scope.LATERAL
        self.assertEqual(plan.receipt, Path("recovery-artifacts/sql-lateral-001/controls.jsonl"))
        self.assertEqual(plan.benchmark, "BenchmarkSQLLateralScope")
        self.assertEqual(plan.cells, tuple(f"{name}_{rows}_{workers}"
                                          for name in ("empty", "values", "lookup", "shadow")
                                          for rows in (1, 256) for workers in (0, 4)))
        self.assertTrue(set(scope.SPEC.required).issubset(plan.required))
        for case in ("local", "derived", "join", "union"):
            self.assertIn("SQLLateralScopeWriters/" + case, plan.required)
        self.check_writer_limits(scope, ("values_256_0", "values_256_4", "lookup_256_0", "lookup_256_4"), plan)
        self.check_writer_order(plan, "lateral", 336, 176)
        with patch.dict(gate.os.environ, SQL_SCOPE_HEAP="1", SQL76_SCREEN="heap"):
            self.check_writer_rejection(scope, "lateral", plan)
        with (patch.object(sql_secondary_controls, "require_fts205") as first,
              patch.object(gate, "paired_binaries") as run):
            scope.timing(plan)
            first.assert_called_once_with()
            run.assert_called_once_with(plan, scope.lateral_overlay)

    def test_lateral_scope_costs(self):
        import sql_subquery_scope as scope

        base = {(name, 256, 4): (100, 10) for name in ("empty", "values", "lookup", "shadow")}
        trial = {k: (100, 10) if k[0] == "shadow" else (90, 9) for k in base}
        primary = ({"lateral": 608}, {"worker": 17}, base)
        scope.compare(primary, (primary[0], primary[1], trial), lateral=True)
        for key in base:
            for cost in ((90, 10), (100, 9)):
                with self.assertRaises(ValueError):
                    scope.compare(primary, (primary[0], primary[1], {**trial, key: cost}), lateral=True)
        for frame, worker in ((616, 17), (608, 16), (608, 18)):
            with self.assertRaises(ValueError):
                scope.compare(primary, ({"lateral": frame}, {"worker": worker}, trial), lateral=True)

    def test_sql_scope_timing(self):
        import sql_subquery_scope as scope

        plan = scope.SPEC
        self.assertEqual(plan.receipt, Path("recovery-artifacts/sql-scope-001/controls.jsonl"))
        self.assertEqual(plan.cells, tuple(f"{case}_{rows}_{workers}"
                                          for case in ("plain", "field", "correlated", "lookup", "exists")
                                          for rows in (1, 256) for workers in (0, 4)))
        self.check_writer_limits(scope, ("correlated_256_0", "correlated_256_4", "exists_256_0", "exists_256_4"))
        self.check_writer_order(plan, "borrow", 420, 220)
        with patch.dict(gate.os.environ, SQL_SCOPE_HEAP="1", SQL76_SCREEN="heap"):
            self.check_writer_rejection(scope, "borrow")
        with (patch.object(sql_secondary_controls, "require_fts205") as first,
              patch.object(gate, "paired_binaries") as run):
            scope.timing()
            first.assert_called_once_with()
            run.assert_called_once_with(plan, scope.overlay)

    def test_arrow_timing_limits(self):
        import external_arrow_reserve as arrow

        self.check_writer_limits(arrow, ("full", "tail", "transfer", "nulls"))
        spec = arrow.SPEC
        self.assertEqual(spec.cells, ("empty", "one", "small", "above", "below64", "exact64",
                                     "above64", "exact128", "partial", "full", "tail", "transfer", "nulls"))
        self.assertEqual(spec.receipt, Path("recovery-artifacts/arrow-reserve-001/controls.jsonl"))

    def test_parquet_timing_limits(self):
        import external_parquet_text as parquet

        self.assertEqual(parquet.SPEC.cells, ("empty", "one", "mixed", "numbers", "partial",
                                              "full", "tail", "transfer", "nulls"))
        self.assertEqual(parquet.SPEC.receipt, Path("recovery-artifacts/parquet-text-001/controls.jsonl"))
        self.check_writer_limits(parquet, ("partial", "full", "tail", "transfer"))

    def test_parquet_ordinal(self):
        import external_parquet_text as parquet

        plan = parquet.ORDINAL
        self.assertEqual(plan.receipt, Path("recovery-artifacts/parquet-ordinal-001/controls.jsonl"))
        self.assertEqual(plan.cells, parquet.FORWARD.cells)
        self.check_writer_limits(parquet, ("eight", "nine", "full", "transfer"), plan)
        self.check_writer_order(plan, "ordinal", 336, 176)
        self.check_writer_rejection(parquet, "ordinal", plan)
        with (patch.object(sql_secondary_controls, "require_fts205") as first,
              patch.object(gate, "paired_binaries") as run):
            parquet.timing(plan)
            first.assert_called_once_with()
            run.assert_called_once_with(plan, parquet.ordinal_overlay)

    def test_parquet_forward_blocks_budget(self):
        import external_parquet_text as parquet

        for cell in ("crossing", "full", "transfer"):
            costs = {("primary", cell): (1000, 100), ("forward", cell): (700, 60), ("block", cell): (1000, 80)}
            for new, valid in (((700, 40), True), ((701, 40), False), ((700, 41), False)):
                costs["forwardBlocks", cell] = new
                self.assertEqual(parquet.combined_budget(costs, cell, parquet.FORWARD_BLOCKS), valid)

    def test_parquet_forward_blocks_guards(self):
        import external_parquet_text as parquet

        plan = parquet.FORWARD_BLOCKS
        self.assertEqual(plan.receipt, Path("recovery-artifacts/parquet-forward-blocks-001/controls.jsonl"))
        self.assertEqual(plan.cells, parquet.FORWARD.cells)
        self.check_writer_limits(parquet, ("crossing", "partial", "full", "tail", "transfer", "nulls"), plan)
        self.check_writer_order(plan, "forwardBlocks", 336, 176)
        self.check_writer_rejection(parquet, "forwardBlocks", plan)

    def test_parquet_forward_blocks_dependencies(self):
        import external_parquet_text as parquet

        with (patch.object(sql_secondary_controls, "require_fts205") as first,
              patch.object(sql_secondary_controls, "require_passing_trial") as require,
              patch.object(gate, "paired_binaries") as run):
            for outcomes in ([RuntimeError("missing forward")], [None, RuntimeError("missing block")]):
                require.side_effect = outcomes
                with self.assertRaises(RuntimeError):
                    parquet.timing(parquet.FORWARD_BLOCKS)
                run.assert_not_called()
            require.reset_mock(side_effect=True)
            parquet.timing(parquet.FORWARD_BLOCKS)
            self.assertEqual(first.call_count, 3)
            self.assertEqual([c.args[0] for c in require.call_args_list], [parquet.FORWARD, parquet.BLOCK])
            run.assert_called_once_with(parquet.FORWARD_BLOCKS, parquet.combined_overlay)

    def test_parquet_forward_budget(self):
        import external_parquet_text as parquet

        for cell in parquet.FORWARD.cells:
            strict = cell in ("crossing", "full", "transfer")
            for new, expected in (((89, 8), True), ((90, 8), not strict), ((89, 9), not strict),
                                  ((91, 8), False), ((89, 10), False)):
                costs = {("primary", cell): (100, 10), ("direct", cell): (90, 9), ("forward", cell): new}
                self.assertEqual(parquet.forward_budget(costs, cell), expected, cell)

    def test_parquet_forward_limits(self):
        import external_parquet_text as parquet

        self.assertEqual(parquet.FORWARD.cells, parquet.COMBINED.cells)
        self.assertEqual(parquet.FORWARD.receipt, Path("recovery-artifacts/parquet-forward-001/controls.jsonl"))
        self.check_writer_limits(parquet, ("crossing", "partial", "full", "tail", "transfer"), parquet.FORWARD)
        self.assertFalse(gate.stable([((100, 10, 1), (90, 10, 1))] * 10, "full",
                                     replace(parquet.FORWARD, candidate="unknown")))

    def test_parquet_forward_selection(self):
        import external_parquet_text as parquet

        with (patch.object(sql_secondary_controls, "require_fts205") as first,
              patch.object(sql_secondary_controls, "require_passing_trial") as dependency,
              patch.object(gate, "paired_binaries") as run):
            for other in (parquet.SPEC, parquet.BLOCK, parquet.COMBINED):
                with self.assertRaises(ValueError):
                    parquet.timing(replace(parquet.FORWARD, receipt=other.receipt))
            parquet.timing(parquet.FORWARD)
            first.assert_called_once_with()
            dependency.assert_not_called()
            run.assert_called_once_with(parquet.FORWARD, parquet.forward_overlay)

    def test_parquet_forward_order(self):
        import external_parquet_text as parquet

        self.check_writer_order(parquet.FORWARD, "forward", 336, 176)
        self.check_writer_rejection(parquet, "forward", parquet.FORWARD)

    def test_parquet_forward_pair(self):
        import external_parquet_text as parquet

        calls = []

        def sample(args, **kwargs):
            if args[0] == "go":
                return ""
            calls.append((args[0].name, kwargs["env"]["HATRIE_PARQUET_TEXT"]))
            return "parquet-wire YQ==\n--- PASS: TestParquetTextCost (0s)\n"

        commands = {arm: Path(arm) for arm in ("primary", "forward")}
        with (patch.object(parquet.subprocess, "check_output", side_effect=sample),
              patch.object(parquet, "frame_size", return_value=904)):
            parquet.verify_pair(commands, {}, spec=parquet.FORWARD)
        self.assertEqual(calls, [(arm, cell) for arm in commands for cell in parquet.FORWARD.cells])

    def test_parquet_combined_budget(self):
        import external_parquet_text as parquet

        for cell in ("full", "transfer", "crossing"):
            for combined, passes in (((900, 70), True), ((901, 70), False), ((900, 71), False)):
                costs = {("primary", cell): (1000, 100), ("direct", cell): (900, 90),
                         ("block", cell): (1000, 80), ("combined", cell): combined}
                self.assertEqual(parquet.combined_budget(costs, cell), passes)
            costs["combined", cell] = costs["block", cell]
            costs["direct", cell] = costs["primary", cell]
            self.assertFalse(parquet.combined_budget(costs, cell))

    def test_parquet_combined_limits(self):
        import external_parquet_text as parquet

        self.assertEqual(parquet.COMBINED.cells, ("crossing", *parquet.BLOCK.cells))
        self.assertEqual(parquet.COMBINED.receipt, Path("recovery-artifacts/parquet-combined-001/controls.jsonl"))
        self.check_writer_limits(parquet, ("crossing", "partial", "full", "tail", "transfer", "nulls"),
                                 parquet.COMBINED)

    def test_parquet_combined_order(self):
        import external_parquet_text as parquet

        self.check_writer_order(parquet.COMBINED, "combined", 336, 176)

    def test_parquet_combined_rejection(self):
        import external_parquet_text as parquet

        self.check_writer_rejection(parquet, "combined", parquet.COMBINED)

    def test_parquet_combined_dependencies(self):
        import external_parquet_text as parquet

        with (tempfile.TemporaryDirectory(prefix="fts073-test-") as tmp,
              patch.object(sql_secondary_controls, "require_fts205") as first,
              patch.object(gate, "paired_binaries") as run,
              patch.object(parquet, "SPEC", replace(parquet.SPEC, receipt=Path(tmp) / "direct/controls.jsonl")),
              patch.object(parquet, "BLOCK", replace(parquet.BLOCK, receipt=Path(tmp) / "block/controls.jsonl"))):
            ready = gate.host("1 2 3 4/100 1", 32)
            for plan in (parquet.SPEC, parquet.BLOCK):
                with self.assertRaises(RuntimeError):
                    parquet.timing(parquet.COMBINED)
                run.assert_not_called()
                metadata = dict(head="1"*40, benchmark=plan.benchmark, initial=ready, prewarm=ready,
                                postbuild=[ready]*2, cpu=3, siblings=[19], method="physical-core-peak",
                                core_intervals=plan.core_intervals, duration=plan.duration,
                                selection=dict(peak=0.05, mean=0.01), primary_sha256="a"*64,
                                **{plan.candidate + "_sha256": "b"*64})
                self.assertTrue(gate.json_schedule(
                    plan.receipt, lambda name: (85 if name.endswith("/" + plan.candidate) else 100, 48, 3),
                    lambda: dict(ready, sibling_busy=0.01), metadata, plan))
            self.assertEqual(first.call_count, 2)
            parquet.timing(parquet.COMBINED)
            run.assert_called_once_with(parquet.COMBINED, parquet.combined_overlay)
            run.reset_mock()
            for plan in (parquet.SPEC, parquet.BLOCK):
                for path in (plan.receipt, plan.receipt.with_name("comparison.jsonl")):
                    original = path.read_text()
                    for old, new in (("a"*64, "d"*64), ('"finished"', '"incomplete"'),
                                     ('"sibling_busy": 0.01', '"sibling_busy": 1'),
                                     ('[100, 48, 3]', '[120, 48, 3]')):
                        with self.subTest(path=path, change=old):
                            self.assertIn(old, original)
                            path.write_text(original.replace(old, new, 1))
                            with self.assertRaises((ValueError, RuntimeError)):
                                parquet.timing(parquet.COMBINED)
                            run.assert_not_called()
                            path.write_text(original)

    def test_parquet_block_limits(self):
        import external_parquet_text as parquet

        self.assertEqual(parquet.BLOCK.cells, ("below", "block", "above", "single", "eight", "nine",
                                               *parquet.SPEC.cells))
        self.assertEqual(parquet.BLOCK.receipt, Path("recovery-artifacts/parquet-block-001/controls.jsonl"))
        self.check_writer_limits(parquet, ("partial", "full", "tail", "transfer", "nulls"), parquet.BLOCK)

    def test_parquet_block_selection(self):
        import external_parquet_text as parquet

        with (patch.object(sql_secondary_controls, "require_fts205") as required,
              patch.object(gate, "paired_binaries") as run):
            parquet.timing(parquet.BLOCK)
            required.assert_called_once_with()
            run.assert_called_once_with(parquet.BLOCK, parquet.block_overlay)
            run.reset_mock()
            with self.assertRaises(ValueError):
                parquet.timing(replace(parquet.BLOCK, receipt=parquet.SPEC.receipt))
            run.assert_not_called()

    def check_writer_limits(self, writer, targets, plan=None):
        spec = plan or writer.SPEC
        self.assertEqual(spec.pairs, 10)
        self.assertEqual(spec.duration, "500ms")
        self.assertEqual(spec.core_intervals, 12)
        self.assertTrue(spec.quiet_core and spec.wait_after_build)
        for cell in spec.cells:
            limit = 90 if cell in targets else 103
            for ns, size, count, good in ((limit, 100, 10, True), (limit + 1, 100, 10, False),
                                          (limit, 101, 10, False), (limit, 100, 11, False)):
                pairs = [((100, 100, 10), (ns, size, count))] * 10
                self.assertEqual(gate.stable(pairs, cell, spec), good, cell)
        with (patch.object(sql_secondary_controls, "require_fts205", side_effect=RuntimeError("pending")),
              patch.object(gate, "paired_binaries") as run, self.assertRaisesRegex(RuntimeError, "pending")):
            if plan is None:
                writer.timing()
            else:
                writer.timing(plan)
        run.assert_not_called()

    def test_arrow_rejected_wire_prevents_warmup(self):
        import external_arrow_reserve as arrow

        self.check_writer_rejection(arrow, "reserve")

    def test_parquet_rejected_wire_prevents_warmup(self):
        import external_parquet_text as parquet

        self.check_writer_rejection(parquet, "direct")

    def test_parquet_block_wire_prevents_warmup(self):
        import external_parquet_text as parquet

        with patch.dict(gate.os.environ, HATRIE_PARQUET_BLOCK_COST="1", HATRIE_PARQUET_TEXT="nine",
                        HATRIE_PARQUET_WIRE_ONLY="1", GOGC="off"):
            self.check_writer_rejection(parquet, "block", parquet.BLOCK)

    def check_writer_rejection(self, writer, candidate, plan=None):
        def build(args, **kwargs):
            Path(args[args.index("-o") + 1]).write_bytes(b"fixture")

        with (tempfile.TemporaryDirectory(prefix="fts073-test-") as tmp,
              patch.object(gate, "check_host", return_value={}),
              patch.object(gate, "primary", return_value="fixture"),
              patch.object(gate, "build_cache", return_value=tmp),
              patch.object(gate.subprocess, "run", side_effect=build),
              patch.object(gate.subprocess, "check_output") as output,
              patch.object(writer, "verify_pair", side_effect=ValueError("IPC mismatch")) as verify,
              patch.object(gate, "postbuild_ready_samples", side_effect=AssertionError("early warmup"))):
            spec = replace(plan or writer.SPEC, receipt=Path(tmp) / "controls.jsonl")
            names = list(spec.required) + [spec.parity_prefix + cell for cell in spec.cells]
            checks = "\n".join(f"--- PASS: Test{name} (0s)" for name in names)
            output.side_effect = ["go fixture", checks, spec.benchmark, checks, spec.benchmark]
            with self.assertRaisesRegex(ValueError, "IPC mismatch"):
                gate.paired_binaries(spec, lambda tmp, arm=None: "-overlay=fixture")
            verify.assert_called_once()
            commands, env = verify.call_args.args
            if spec.benchmark in gate.SQL_GROUP_BENCHMARKS:
                self.assertNotIn("SQL_GROUP_QUERY_PROFILE", env)
                self.assertNotIn("SQL_ORDERED_KEY_KIND", env)
            if spec.benchmark in ("BenchmarkSQLScope", "BenchmarkSQLLateralScope",
                                   "BenchmarkSQLRecursiveScope", "BenchmarkSQLRecursiveSeed",
                                   "BenchmarkSQLRecursiveMapped", "BenchmarkSQLTypedHit", "BenchmarkSQLParallelProjection"):
                self.assertNotIn("SQL_SCOPE_HEAP", env)
                self.assertNotIn("SQL76_SCREEN", env)
            if plan is not None:
                self.assertEqual(verify.call_args.kwargs["spec"], spec)
                for key in ("HATRIE_PARQUET_BLOCK_COST", "HATRIE_PARQUET_TEXT", "HATRIE_PARQUET_WIRE_ONLY"):
                    self.assertNotIn(key, env)
            self.assertEqual(set(commands), {"primary", candidate})
            self.assertEqual(env["GOGC"], "100")
            self.assertFalse(spec.receipt.exists())

    def test_arrow_timing_order(self):
        import external_arrow_reserve as arrow

        self.check_writer_order(arrow.SPEC, "reserve", 273, 143)

    def test_parquet_timing_order(self):
        import external_parquet_text as parquet

        self.check_writer_order(parquet.SPEC, "direct", 189, 99)

    def test_parquet_block_order(self):
        import external_parquet_text as parquet

        self.check_writer_order(parquet.BLOCK, "block", 315, 165)

    def check_writer_order(self, spec, candidate, controls, comparisons):
        for unstable in (True, False):
            arms = []

            def sample(name):
                arm, cell = gate.audit_arm(name, {"primary": "primary", candidate: candidate})
                arms.append(arm)
                self.assertIn(cell, spec.cells)
                if unstable and len(arms) == controls:
                    return 100, 101, 10
                return (90, 95, 9) if arm == candidate else (100, 100, 10)

            with tempfile.TemporaryDirectory(prefix="fts073-test-") as tmp:
                path = Path(tmp) / "controls.jsonl"
                self.assertEqual(gate.json_schedule(path, sample, dict, {}, spec), not unstable)
                self.assertEqual(arms[:controls], ["primary"] * controls)
                self.assertEqual(arms.count(candidate), 0 if unstable else comparisons)
                self.assertEqual(path.with_name("comparison.jsonl").exists(), not unstable)
                with self.assertRaises(FileExistsError):
                    gate.json_schedule(path, sample, dict, {}, spec)

    def test_parquet_wire_mismatch_before_timing(self):
        import external_parquet_text as parquet

        def sample(args, **kwargs):
            if args[0] == "go":
                return ""
            env = kwargs["env"]
            self.assertEqual(env["HATRIE_PARQUET_WIRE_ONLY"], "1")
            changed = env["HATRIE_PARQUET_TEXT"] == "tail" and args[0].name == "direct"
            payload = "Yg==" if changed else "YQ=="
            return f"parquet-wire {payload}\n--- PASS: TestParquetTextCost (0s)\n"

        commands = {arm: Path(arm) for arm in ("primary", "direct")}
        with (patch.object(parquet.subprocess, "check_output", side_effect=sample),
              patch.object(parquet, "frame_size", return_value=904),
              self.assertRaisesRegex(ValueError, "tail: Parquet bytes differ")):
            parquet.verify_pair(commands, {})

    def test_arrow_wire_mismatch_before_timing(self):
        import external_arrow_reserve as arrow

        def sample(args, **kwargs):
            key = kwargs["env"]["HATRIE_ARROW_BATCH_COST"]
            payload = "Yg==" if key == "exact64" and args[0].name == "reserve" else "YQ=="
            return Mock(returncode=0, stdout=f"arrow-ipc {payload}\n--- PASS: TestArrowBatchCost (0s)\n")

        commands = {arm: Path(arm) for arm in ("primary", "reserve")}
        with (patch.object(arrow.subprocess, "run", side_effect=sample),
              patch.object(arrow.subprocess, "check_output", return_value=""),
              patch.object(arrow, "frame_size", return_value=632),
              self.assertRaisesRegex(ValueError, "exact64: IPC mismatch")):
            arrow.verify_pair(commands, {})

    def test_registration_timing(self):
        import external_register_lookup as lookup

        spec = lookup.TIMING
        cases = ("empty", "small", "eight", "nine", "dense", "wide", "sparse")
        self.assertEqual(spec.cells, tuple(f"{case}/{owner}" for case in cases for owner in ("copied", "owned")))
        self.assertEqual(spec.receipt, Path("recovery-artifacts/register-lookup-001/controls.jsonl"))
        self.assertEqual(spec.pairs, 10)
        names = list(spec.required) + ["RegisterLookup/" + cell for cell in spec.cells]
        output = "\n".join(f"--- PASS: Test{name} (0s)" for name in names)
        gate.verify_checks(output, spec)
        for cell in spec.cells:
            with self.assertRaises(RuntimeError):
                gate.verify_checks(output.replace(f"PASS: TestRegisterLookup/{cell} ", "SKIP "), spec)
            limit = 90 if cell.startswith(("dense/", "wide/")) else 103
            for time, size, count, ok in ((limit, 100, 10, True), (limit + 1, 100, 10, False),
                                          (limit, 101, 10, False), (limit, 100, 11, False)):
                pairs = [((100, 100, 10), (time, size, count))] * 10
                self.assertEqual(gate.stable(pairs, cell, spec), ok, cell)
        with (patch.object(sql_secondary_controls, "require_fts205", side_effect=RuntimeError("pending")),
              patch.object(gate, "paired_binaries") as run, self.assertRaisesRegex(RuntimeError, "pending")):
            lookup.timing()
        run.assert_not_called()

    def test_registration_schedule(self):
        import external_register_lookup as lookup

        spec = lookup.TIMING
        for unstable in (True, False):
            calls = []

            def sample(name):
                arm, cell = gate.audit_arm(name, {"primary": "primary", "lookup": "lookup"})
                calls.append(arm)
                self.assertIn(cell, spec.cells)
                self.assertEqual(gate.selector(spec, cell), "^BenchmarkRegisterLookup$/^" + cell.replace("/", "$/^") + "$")
                if unstable and len(calls) == 294:
                    return 110, 100, 10
                return (90, 100, 10) if arm == "lookup" else (100, 100, 10)

            with tempfile.TemporaryDirectory(prefix="fts073-test-") as tmp:
                path = Path(tmp) / "controls.jsonl"
                self.assertEqual(gate.json_schedule(path, sample, dict, {}, spec), not unstable)
                self.assertEqual(calls[:294], ["primary"] * 294)
                self.assertEqual(calls.count("lookup"), 0 if unstable else 154)
                self.assertEqual(path.with_name("comparison.jsonl").exists(), not unstable)
                with self.assertRaises(FileExistsError):
                    gate.json_schedule(path, sample, dict, {}, spec)

    def test_register_heap_controls(self):
        import external_register_lookup as lookup

        cell = "wide/copied"
        rows = [f"register-cost {cell} {i} 8192 32" for i in range(10)]
        passed = "--- PASS: TestRegisterCosts (0.01s)"
        output = "\n".join(rows + [passed])
        self.assertEqual(lookup.fixed_cost(output, cell), (8192, 32))
        for invalid in (output.replace("copied", "owned"), output.replace("PASS", "SKIP"),
                        output.replace("9 8192", "9 8193"), output.replace("9 8192 32", "9 8192 33")):
            with self.assertRaises(ValueError):
                lookup.fixed_cost(invalid, cell)
        lookup.check_cost(cell, (8192, 32), (8192, 32))
        lookup.check_cost(cell, (8192, 32), (8191, 31))
        for more in ((8193, 31), (8191, 33)):
            with self.assertRaises(RuntimeError):
                lookup.check_cost(cell, (8192, 32), more)

    def test_dense_range_costs(self):
        rows = [f"range-cost dense {i} 8192 2" for i in range(10)]
        passed = "--- PASS: TestFTS104Costs (0.01s)"
        output = "\n".join(rows + [passed])
        self.assertEqual(gate.cost_samples(output, "dense", "range", "TestFTS104Costs"), [(8192, 2)]*10)
        for bad in ("full", "dense2"):
            with self.assertRaises(ValueError):
                gate.cost_samples(output, bad, "range", "TestFTS104Costs")
        with self.assertRaises(ValueError):
            gate.cost_samples(output, "dense", "range", "TestRPD066Costs")
        self.assertTrue(gate.range_resources("dense", [(8193, 16)]*10, [(8192, 2)]*10))
        self.assertFalse(gate.range_resources("dense", [(8192, 16)]*10, [(8192, 2)]*10))
        self.assertFalse(gate.range_resources("early", [(8192, 16)]*10, [(8193, 16)]*10))

    def test_dense_range_contract(self):
        spec = gate.FTS104
        self.check_pair(spec, gate.dense_range_overlay)
        self.assertEqual(len(spec.cells), 12)
        for cell in spec.cells:
            dense = cell in ("promotion", "dense", "full", "unaligned")
            limit = 90 if dense else 105
            allocs = 2 if dense else 16
            size = 16383 if dense else 16384
            for ns, heap, count, want in ((limit, size, allocs, True),
                                          (limit+1, size, allocs, False),
                                          (limit, size+1, allocs, False),
                                          (limit, size, allocs+1, False)):
                self.assertEqual(gate.stable([((100, 16384, 16), (ns, heap, count))]*10,
                                             cell, spec), want, cell)

    def test_segment_costs(self):
        output = "\n".join([f"segment-cost -1 {i} 160 3" for i in range(10)]
                           + ["--- PASS: TestSegmentCosts (0.01s)"])
        self.assertEqual(gate.cost_samples(output, "-1", "segment", "TestSegmentCosts"), [(160, 3)]*10)
        with self.assertRaises(ValueError):
            gate.cost_samples(output, "1", "segment", "TestSegmentCosts")
        self.assertTrue(gate.segment_resources("1", [(204, 4)]*10, [(160, 3)]*10))
        self.assertFalse(gate.segment_resources("1", [(203, 4)]*10, [(160, 3)]*10))
        self.assertFalse(gate.segment_resources("-1", [(160, 3)]*10, [(160, 4)]*10))

    def test_segment_list_contract(self):
        self.check_pair(gate.SEGMENTS, gate.segment_overlay)
        for cell in gate.SEGMENTS.cells:
            count = max(0, int(cell))
            saving = (48 * count * 9 + 9) // 10
            allocs = 3 - int(count > 0)
            for ns, saved, total, want in ((105, saving, allocs, True),
                                           (106, saving, allocs, False),
                                           (105, saving - 1, allocs, False),
                                           (105, saving, allocs + 1, False)):
                pairs = [((100, 20000, 3), (ns, 20000 - saved, total))] * 10
                self.assertEqual(gate.stable(pairs, cell, gate.SEGMENTS), want, cell)

    def test_call_direct(self):
        for arm, spec in gate.CALL_DIRECT.items():
            self.assertEqual(spec.receipt.parent.name, f"call-{arm}-002")
            self.assertEqual(spec.cells, gate.CALL_VARIANTS[arm].cells)
            gate.check_call_timing(spec, gate.call_direct_overlay)
            with self.assertRaises(RuntimeError):
                gate.check_call_timing(spec, gate.call_overlay)
            with tempfile.TemporaryDirectory() as tmp:
                config = gate.call_direct_overlay(tmp, arm)
                files = json.loads(Path(config.removeprefix("-overlay=")).read_text())["Replace"]
                helper = next(Path(v).read_text() for k, v in files.items() if k.endswith("fts087_fields.go"))
                self.assertNotIn("nearestSQLName(", helper)
                self.assertIn("sqlEditDistance(", helper)
                self.assertEqual("fts087Prepare = true" in helper, arm != "bound")
                self.assertEqual("fts088Bound = true" in helper, arm != "prepared")

    def test_combined_csv_frames(self):
        import external_csv_combined as csv

        root = "hatrie_cache/hat/hatSql.(*ExternalTables)."
        for arm, getter in (("primary", "Get"), ("combined", "exportTable")):
            targets = (root + getter, "fmt.Sprint", "encoding/csv.(*Writer).Write")
            prologue = "PUSHQ BP\n MOVQ SP, BP\n SUBQ $0x40, SP\n"
            assembly = f"TEXT {root}ExportCSV(SB) external.go\n" + prologue
            assembly += "".join(f"CALL {name}(SB)\n" for name in targets)
            assembly += "".join(f"TEXT {name}(SB) source.go\n" + prologue for name in targets)
            costs = csv.frame_costs(assembly, arm)
            self.assertEqual(costs, (72, 144, 144, 144))
            csv.check_frames(costs, costs)
            for i in range(len(costs)):
                trial = list(costs)
                trial[i] += 8
                with self.assertRaises(RuntimeError):
                    csv.check_frames(costs, trial)
            for target in targets:
                with self.assertRaises(ValueError):
                    csv.frame_costs(assembly.replace(f"CALL {target}", "CALL other"), arm)
            with self.assertRaises(ValueError):
                csv.frame_costs(assembly + assembly, arm)

    def test_journal_frames(self):
        for shared in (False, True):
            scan = "scanCommandJournalEntriesBuffered" if shared else "scanCommandJournalEntriesWithEncryption"
            path = ("scanCommandJournalSetWithEncryption", scan, "readCommandJournalEntryBuffered",
                    "readCommandJournalBinaryEntry", "readCommandJournalRecordSize")
            assembly = "".join(
                f"TEXT hatrie_cache/hat/hatCache.{name}(SB) journal.go\n"
                "PUSHQ BP\n MOVQ SP, BP\n SUBQ $0x40, SP\n"
                f"CALL hatrie_cache/hat/hatCache.{callee}(SB)\n"
                for name, callee in zip(path, (*path[1:], "other"), strict=True))
            self.assertEqual(frames.journal_frames(assembly, shared), (72,) * 5)
            with self.assertRaises(ValueError):
                frames.journal_frames(assembly.replace("CALL ", "JMP ", 1), shared)
            with self.assertRaises(ValueError):
                frames.journal_frames(assembly, not shared)

    def test_call_frames(self):
        def section(name, callee):
            return (f"TEXT hatrie_cache/hat/hatCache.{name}(SB) sql.go\n"
                    "PUSHQ BP\n MOVQ SP, BP\n SUBQ $0x40, SP\n"
                    f"CALL hatrie_cache/hat/hatCache.{callee}(SB)\n")
        tail = section("nearestSQLName", "sqlEditDistance") + section("sqlEditDistance", "other")
        direct = section("compileSQLNamedCall", "nearestSQLName") + tail
        wrapped = section("compileSQLNamedCall", "fts087Suggest") + section("fts087Suggest", "nearestSQLName") + tail
        self.assertEqual(frames.call_frames(direct), (72, 0, 72, 72))
        self.assertEqual(frames.call_frames(wrapped), (72, 72, 72, 72))
        dedicated = direct.replace("nearestSQLName", "fts087Suggest")
        self.assertEqual(frames.call_frames(dedicated, dedicated=True), (72, 0, 72, 72))
        with self.assertRaises(ValueError):
            frames.call_frames(wrapped, dedicated=True)
        with self.assertRaises(ValueError):
            frames.call_frames(section("compileSQLNamedCall", "fts087Suggest") + tail)

    def test_call_variant_contracts(self):
        targets = {"prepared": {"first", "mixed"}, "bound": {"outside", "long"},
                   "combined": {"first", "mixed", "outside", "long"}}
        self.assertEqual(set(gate.CALL_VARIANTS), set(targets))
        for arm, spec in gate.CALL_VARIANTS.items():
            self.assertEqual(spec.candidate, arm)
            self.assertEqual(spec.receipt, Path(f"recovery-artifacts/call-{arm}-001/controls.jsonl"))
            self.assertEqual(spec.duration, "1s")
            self.assertEqual(spec.cells, ("first", "short", "mixed", "tie", "transpose", "deleteReplace",
                                          "threeEdits", "boundary", "outside", "long", "valid"))
            checks = ["--- PASS: TestFTS087Concurrent (0s)"]
            checks.extend(f"--- PASS: TestFTS087Call/{cell} (0s)" for cell in spec.cells)
            gate.verify_checks("\n".join(checks), spec)
            for check in checks:
                with self.assertRaises(RuntimeError):
                    gate.verify_checks("\n".join(checks).replace(check, ""), spec)
            for cell in spec.cells:
                limit = 90 if cell in targets[arm] else 105
                for ns, size, count, want in ((limit, 64, 4, True), (limit+1, 64, 4, False),
                                              (limit, 65, 4, False), (limit, 64, 5, False)):
                    self.assertEqual(gate.stable([((100, 64, 4), (ns, size, count))]*10,
                                                 cell, spec), want, (arm, cell))

    def test_call_overlay_switches(self):
        for arm in ("prepared", "bound", "combined"):
            with tempfile.TemporaryDirectory() as tmp:
                flag = gate.call_overlay(tmp, arm)
                files = json.loads(Path(flag.removeprefix("-overlay=")).read_text())["Replace"]
                sources = {Path(k).name: Path(v).read_text() for k, v in files.items()}
                self.assertEqual(set(sources), {"sql.go", "fts087_fields.go"})
                self.assertEqual(sources["sql.go"].count("fts087Suggest(argument.name.text)"), 1)
                helper = sources["fts087_fields.go"]
                self.assertEqual("fts087Prepare = true" in helper, arm != "bound")
                self.assertEqual("fts088Bound = true" in helper, arm != "prepared")

    def test_call_unstable_controls_stop_all_variants(self):
        for spec in gate.CALL_VARIANTS.values():
            with tempfile.TemporaryDirectory() as tmp, patch.object(gate.os, "fsync"):
                calls = []
                def sample(name):
                    calls.append(name)
                    return (106 if len(calls) == 231 else 100, 64, 3)
                path = Path(tmp) / "controls.jsonl"
                self.assertFalse(gate.json_schedule(path, sample, dict, {}, spec))
                self.assertEqual(len(calls), 231)
                self.assertTrue(all(name.endswith("/primary") for name in calls))
                self.assertFalse(path.with_name("comparison.jsonl").exists())

    def test_replay_cost_samples(self):
        rows = [f"replay-cost one {i} {128+i} 5" for i in range(10)]
        passed = "--- PASS: TestRPD066Costs (0.01s)"
        def parse(lines):
            return gate.cost_samples("\n".join(lines), "one", "replay", "TestRPD066Costs")
        self.assertEqual(parse(rows + [passed]), [(128+i, 5) for i in range(10)])
        for invalid in (rows, rows[:-1] + [passed], rows + [rows[0], passed],
                        [rows[1], *rows[1:], passed], [rows[0].replace("one", "limit"), *rows[1:], passed]):
            with self.assertRaises(ValueError):
                parse(invalid)
        self.assertTrue(gate.replay_resources("missingSpace", [(2100000, 5)]*10, [(84000, 5)]*10))
        self.assertFalse(gate.replay_resources("missingSpace", [(2100000, 5)]*10, [(84001, 5)]*10))
        self.assertFalse(gate.replay_resources("one", [(84, 5)]*10, [(84, 6)]*10))

    def test_replay_gate(self):
        spec = gate.RPD066
        self.assertEqual(spec.cells, ("missingPrefix", "missingSpace", "atTail", "one", "limit",
                                      "exact", "after", "full", "mixed"))
        self.assertEqual(spec.duration, "1s")
        self.assertEqual(spec.package, "./hat/hatCache")
        lines = ["--- PASS: TestRPD066FilteredReplay (0s)", "--- PASS: TestRPD066LiveAfterMiss (0s)"]
        lines.extend(f"--- PASS: TestRPD066Public/{cell} (0s)" for cell in spec.cells)
        gate.verify_checks("\n".join(lines), spec)
        for line in lines:
            with self.assertRaises(RuntimeError):
                gate.verify_checks("\n".join(lines).replace(line, ""), spec)
        for cell in spec.cells:
            saving = {"missingPrefix": 201600, "missingSpace": 2016000, "atTail": 201600}.get(cell, 0)
            def passes(ns=105, extra=0, allocs=30):
                return gate.stable([((100, 3000000, 30), (ns, 3000000-saving+extra, allocs))] * 10,
                                   cell, spec)
            self.assertTrue(passes())
            self.assertFalse(passes(ns=106))
            self.assertFalse(passes(extra=1))
            self.assertFalse(passes(allocs=31))

    def test_replay_control_barrier(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(gate.os, "fsync"):
            path = Path(tmp) / "controls.jsonl"
            calls = []
            def unstable(name):
                calls.append(name)
                return (106 if len(calls) == 189 else 100, 4096, 3)
            self.assertFalse(gate.json_schedule(path, unstable, dict, {}, gate.RPD066))
            self.assertEqual(len(calls), 189)
            self.assertTrue(all(name.endswith("/primary") for name in calls))
            self.assertFalse(path.with_name("comparison.jsonl").exists())

    def test_trigram_frame(self):
        header = "TEXT hatrie_cache/hat/hatSql.sqlColumnarStringNGramMaterialize(SB) query.go\n"
        body = "PUSHQ BP\n MOVQ SP, BP\n SUBQ $0x100, SP\n"
        self.assertEqual(frames.trigram_frame(header + body), 264)
        for invalid in (header, body, header + body + header + body, header.replace("hatSql", "other") + body):
            with self.assertRaises(ValueError):
                frames.trigram_frame(invalid)

    def test_four_probe_layout(self):
        spec = gate.FTS082FOUR
        self.assertEqual(spec.cells, gate.FTS082.cells)
        self.assertEqual(spec.candidate, "packedFour")
        self.assertEqual(spec.receipt, Path("recovery-artifacts/fts082-002/controls.jsonl"))
        with tempfile.TemporaryDirectory() as tmp:
            config = gate.trigram_four_overlay(tmp)
            paths = json.loads(Path(config.removeprefix("-overlay=")).read_text())["Replace"]
            helper = next(Path(v) for k, v in paths.items() if k.endswith("/fts082_reuse.go"))
            self.assertIn("type fts082Probes [4]uint32", helper.read_text())
        for cell in spec.cells:
            limit = 90 if cell == "events" else 105
            self.assertTrue(gate.stable([((100, 64, 2), (limit, 64, 2))]*10, cell, spec))
            self.assertFalse(gate.stable([((100, 64, 2), (limit+1, 64, 2))]*10, cell, spec))

    def test_fts082_retired_layout(self):
        with patch.object(gate, "check_host", side_effect=AssertionError("unexpected timing")):
            with self.assertRaisesRegex(RuntimeError, "CP4615 closed"):
                gate.paired_binaries(gate.FTS082, gate.trigram_overlay)

    def test_fts082_public_contract(self):
        spec = gate.FTS082
        self.assertEqual(spec.cells, ("firstMiss", "saturated", "utf8", "long", "partial",
                                      "absent", "limit", "single", "events"))
        self.assertEqual(spec.duration, "1s")
        self.assertEqual(spec.receipt, Path("recovery-artifacts/fts082-001/controls.jsonl"))
        lines = [f"--- PASS: TestFTS082Public/{cell} (0s)" for cell in (*spec.cells, "offset", "unicodeCI")]
        gate.verify_checks("\n".join(lines), spec)
        for line in lines:
            with self.assertRaises(RuntimeError):
                gate.verify_checks("\n".join(lines).replace(line, ""), spec)
        for cell in spec.cells:
            limit = 90 if cell == "events" else 105
            for ns, size, count, expected in ((limit, 96, 3, True), (limit + 1, 96, 3, False),
                                              (limit, 97, 3, False), (limit, 96, 4, False)):
                self.assertEqual(gate.stable([((100, 96, 3), (ns, size, count))] * 10,
                                             cell, spec), expected)

    def test_fts082_last_control_blocks_reuse(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(gate.os, "fsync"):
            path = Path(tmp) / "controls.jsonl"
            calls = []
            def measure(name):
                calls.append(name)
                return (106 if len(calls) == 189 else 100, 96, 3)
            self.assertFalse(gate.json_schedule(path, measure, dict, {}, gate.FTS082))
            self.assertEqual(len(calls), 189)
            self.assertTrue(all(name.endswith("/primary") for name in calls))
            self.assertFalse(path.with_name("comparison.jsonl").exists())

    def test_audit_end_to_end_synthetic(self):
        self.check_pair(gate.RPD061, gate.audit_overlay)

    def test_call_retired_schedules(self):
        for spec in gate.CALL_VARIANTS.values():
            with (self.subTest(arm=spec.candidate),
                  patch.object(gate, "check_host", side_effect=AssertionError("unexpected timing")),
                  self.assertRaisesRegex(RuntimeError, "CP4619 closed")):
                gate.paired_binaries(spec, gate.call_overlay)

    def test_call_end_to_end_synthetic(self):
        # Keep exercising the scheduler with mocked builds and measurements.
        for spec in gate.CALL_VARIANTS.values():
            with self.subTest(candidate=spec.candidate), patch.object(gate, "check_call_timing"):
                self.check_pair(spec, gate.call_overlay)

    cached_pairs = (gate.JRN001, gate.JRN002, gate.JRN003, *gate.CALL_VARIANTS.values(), phrase.EDGES, phrase.MISS, phrase.QUERY, gate.RPD061, gate.SEGMENTS, gate.FTS104, gate.FTS109UNARY, gate.FTS109DISJOINT, gate.FTS109MIXED, gate.FTS110, gate.FTS111, phrase.PACKED, gate.RPD149, gate.RPD150, gate.RPD159, gate.RPD167, gate.MERGE_SAVE,
                    gate.FTS114, gate.FTS208, gate.FTS147, gate.FTS147PLAN, gate.FTS147GROUPPLAN, gate.FTS148, gate.FTS148PLAN, gate.FTS149, gate.FTS151, gate.FTS159,
                    gate.FTS150DELAY, gate.FTS147SEED, gate.FTS147FIND, gate.FTS147BLOCKS,
                    gate.FTS112, gate.FTS113, gate.FTS150, gate.FTS122, gate.FTS123, gate.FTS142,
                    gate.RPD101_SNAPSHOT, gate.RPD101_ENTRY, gate.FTS127, gate.FTS128, gate.FTS129, gate.FTS133,
                    gate.FTS031, gate.FTS031LONG, gate.FTS134, gate.FTS135, gate.FTS143, gate.FTS146,
                    gate.FTS153, gate.FTS160, gate.FTS173, gate.FTS179, gate.TR023G, gate.FTS194, gate.FTS195,
                    gate.RPD202, gate.RPD202D, gate.RPD203, gate.RPD197PLAN, gate.RPD147SIZE, gate.FTS207COUNT, gate.FTS207BOUND, gate.FTS207FLOOR, gate.FTS167WIDTH, gate.RPD204, gate.RPD204INLINE, gate.RPD204COMPACT, gate.RPD205, gate.RPD205SHIFT, gate.FTS204, gate.RPD206, gate.RPD207, gate.RPD207BOOL, gate.RPD207CARRY, gate.RPD147HEADER, gate.RPD208, gate.RPD208WIDE, gate.FTS209, gate.RPD147TERMINAL, gate.SUB001, prefix.SCAN)

    def test_build_cache_fallback(self):
        protocols = self.cached_pairs + (gate.BITMAP, gate.TR31)
        with tempfile.TemporaryDirectory() as tmp:
            for path in ("", "off", "relative", tmp + "/missing", tmp):
                with (self.subTest(path=path),
                      patch.object(gate.subprocess, "check_output", return_value=path),
                      patch.object(gate.os, "access", return_value=False)):
                    for protocol in protocols:
                        self.assertEqual(gate.build_cache(protocol, "private"), "private")
            with patch.object(gate.subprocess, "check_output", side_effect=OSError):
                for protocol in protocols:
                    self.assertEqual(gate.build_cache(protocol, "private"), "private")

    def check_pair(self, protocol, overlay):
        runs = []
        built = []
        reuse_cache = protocol.benchmark in {item.benchmark for item in self.cached_pairs} | {"BenchmarkRPD150VariableKeys"}
        with tempfile.TemporaryDirectory() as tmp:
            spec = replace(protocol, receipt=Path(tmp) / "controls.jsonl")

            def build(args, **kwargs):
                binary = args[args.index("-o") + 1]
                env = kwargs["env"]
                self.assertEqual(env["TMPDIR"], str(binary.parent))
                self.assertEqual(env["GOTMPDIR"], env["TMPDIR"])
                expected = tmp if reuse_cache else env["TMPDIR"] + "/cache"
                self.assertEqual(env["GOCACHE"], expected)
                self.assertNotIn("-p=2", args)
                self.assertEqual(kwargs["env"].get("GOMAXPROCS"), gate.os.environ.get("GOMAXPROCS"))
                self.assertEqual(any(str(arg).startswith("-overlay=") for arg in args),
                                 binary.stem != "primary")
                built.append(binary.stem)
                binary.write_text(binary.stem)

            def output(args, **kwargs):
                if args == ["go", "env", "GOCACHE"]:
                    self.assertTrue(reuse_cache)
                    return tmp
                if args == ["go", "version"]:
                    return "test"
                if protocol == prefix.SCAN:
                    self.assertEqual(kwargs["env"]["SQL_PREFIX_PAIRED"], "1")
                    self.assertEqual(kwargs["env"]["SQL_PREFIX_BYTES"], "0")
                    self.assertEqual(kwargs["env"]["GOGC"], "100")
                if args[1] == "-test.v":
                    if protocol.benchmark == gate.FTS135.benchmark and protocol.iterations:
                        self.assertEqual(kwargs["env"]["HATRIE_FTS135_002"], "1")
                    self.assertEqual(kwargs["env"]["GOCACHE"], kwargs["cwd"] + "/cache")
                    self.assertIn("-test.cpu=1", args)
                    self.assertEqual(kwargs["env"].get("GOMAXPROCS"), gate.os.environ.get("GOMAXPROCS"))
                    names = list(spec.required) + [spec.parity_prefix + cell for cell in spec.cells]
                    checks = "\n".join(f"--- PASS: {spec.test}{name} (0s)" for name in names)
                    if spec.benchmark == gate.RPD207BOOL.benchmark:
                        checks += "".join(f"\nbool {cell} allocs=1" for cell in spec.cells)
                    if protocol == gate.FTS205:
                        checks += self.ranked_allocations(args[0].stem)
                    return checks
                if args[1].startswith("-test.list="):
                    return spec.benchmark
                self.assertEqual(args[:3], ["taskset", "-c", "4"])
                if protocol in (gate.RPD203, gate.RPD197PLAN, gate.RPD147SIZE, gate.FTS207COUNT, gate.FTS207BOUND, gate.FTS207FLOOR, gate.FTS167WIDTH, gate.RPD204, gate.RPD204INLINE, gate.RPD204COMPACT, gate.RPD205, gate.RPD205SHIFT, gate.FTS204, gate.RPD206, gate.RPD207, gate.RPD207BOOL, gate.RPD207CARRY, gate.RPD147HEADER, gate.RPD208, gate.RPD208WIDE, gate.FTS209, gate.RPD147TERMINAL):
                    self.assertEqual(kwargs["env"]["GOGC"], "100")
                if protocol.benchmark == gate.FTS135.benchmark and protocol.iterations:
                    self.assertEqual(kwargs["env"]["HATRIE_FTS135_002"], "1")
                    self.assertEqual(kwargs["env"]["GOGC"], "100")
                self.assertEqual(kwargs["env"]["GOMAXPROCS"], "1")
                self.assertIn("-test.cpu=1", args)
                cell, = [c for c in spec.cells if "-test.bench=" + gate.selector(spec, c) in args]
                count = spec.iterations[spec.cells.index(cell)] if spec.iterations else None
                self.assertIn("-test.benchtime=" + (f"{count}x" if count else spec.duration), args)
                runs.append((args[3].stem, cell))
                ns = 90 if args[3].stem == spec.candidate else 100
                if protocol.benchmark == gate.KEY_PRIMARY.benchmark and args[3].stem == spec.baseline:
                    return f"{spec.benchmark}/{cell} {count} {ns} ns/op 40000 B/op 210 allocs/op"
                if protocol == phrase.TAIL and args[3].stem == "primary":
                    return f"{spec.benchmark}/{cell} {count} {ns} ns/op 64 B/op 4 allocs/op"
                if protocol in (delta_single.SINGLE, delta_single.SHORT) and args[3].stem == "primary":
                    return f"{spec.benchmark}/{cell} {count} {ns} ns/op 2240 B/op 5 allocs/op"
                if protocol.benchmark in (gate.RPD202.benchmark, gate.RPD202D.benchmark) and args[3].stem == "primary":
                    return f"{spec.benchmark}/{cell} {count or 1000} {ns} ns/op 1216 B/op 4 allocs/op"
                if count:
                    return f"{spec.benchmark}/{cell} {count} {ns} ns/op 64 B/op 2 allocs/op"
                if protocol == phrase.PACKED and args[3].stem == "primary":
                    return f"{spec.benchmark}/{cell} 1000 {ns} ns/op 64 B/op 4 allocs/op"
                if protocol == gate.JRN003 and args[3].stem == "primary":
                    return f"{spec.benchmark}/{cell} 1000 {ns} ns/op 576 B/op 66 allocs/op"
                if protocol == gate.JRN002 and args[3].stem == "primary":
                    return f"{spec.benchmark}/{cell} 1000 {ns} ns/op 1088 B/op 34 allocs/op"
                if protocol == gate.JRN001 and args[3].stem == "primary":
                    return f"{spec.benchmark}/{cell} 1000 {ns} ns/op 576 B/op 3 allocs/op"
                if protocol == gate.RPD102 and args[3].stem == "primary":
                    return f"{spec.benchmark}/{cell} 1000 {ns} ns/op 480064 B/op 3 allocs/op"
                if protocol == gate.FTS104 and args[3].stem == "primary":
                    return f"{spec.benchmark}/{cell} 1000 {ns} ns/op 16384 B/op 16 allocs/op"
                if protocol == gate.SEGMENTS and args[3].stem == "primary":
                    size = 64 + max(0, int(cell)) * 48
                    return f"{spec.benchmark}/{cell} 1000 {ns} ns/op {size} B/op 3 allocs/op"
                return f"{spec.benchmark}/{cell} 1000 {ns} ns/op 64 B/op 2 allocs/op"

            def run():
                if protocol == gate.RPD061:
                    with patch.object(gate, "RPD061", spec):
                        return gate.audit_run()
                return gate.paired_binaries(spec, overlay)

            with (patch.object(gate, "primary", return_value="head") as primary,
                  patch.object(gate, "postbuild_ready_samples", return_value=[{}, {}]) as settle,
                  patch.object(gate, "check_host", return_value={}), patch.object(gate.os, "fsync"),
                  patch.object(gate, "pin_to_least_busy_cpu", return_value=(4, "test")),
                  patch.object(gate.subprocess, "run", side_effect=build),
                  patch.object(gate.subprocess, "check_output", side_effect=output)):
                needs_settle = protocol.benchmark == gate.RPD167.benchmark or protocol in self.pending_search or protocol in (
                    gate.FTS179, gate.FTS195LEFT, gate.RPD202, gate.RPD202D, gate.RPD203, gate.RPD197PLAN, gate.RPD147SIZE, gate.FTS207COUNT, gate.FTS207BOUND, gate.FTS207FLOOR, gate.FTS167WIDTH, gate.RPD204INLINE, gate.RPD204COMPACT, gate.RPD205SHIFT, gate.FTS204, gate.RPD206, gate.RPD207, gate.RPD207BOOL, gate.RPD207CARRY, gate.RPD147HEADER, gate.RPD208, gate.RPD208WIDE, gate.FTS209, gate.RPD147TERMINAL,
                    gate.KEY_PRIMARY, gate.KEY_EXACT, prefix.SCAN,
                    gate.RPD150, gate.MERGE_SAVE, phrase.PACKED, phrase.TAIL) or (
                    protocol.benchmark in (gate.FTS031.benchmark, gate.FTS031LONG.benchmark, gate.FTS194.benchmark, gate.FTS195.benchmark,
                                           gate.RPD202.benchmark, gate.RPD202D.benchmark, gate.FTS147.benchmark,
                                           gate.FTS135.benchmark, gate.FTS151.benchmark)
                    and bool(protocol.iterations))
                if needs_settle:
                    settle.side_effect = RuntimeError("host did not settle")
                    with self.assertRaisesRegex(RuntimeError, "did not settle"):
                        run()
                    self.assertFalse(spec.receipt.exists())
                    self.assertEqual(runs, [])
                    settle.side_effect = None
                    primary.side_effect = ["head", "head", "changed"]
                    with self.assertRaisesRegex(RuntimeError, "source changed before .*warmup"):
                        run()
                    self.assertFalse(spec.receipt.exists())
                    self.assertEqual(runs, [])
                    primary.side_effect = None
                    primary.reset_mock()
                    settle.reset_mock()
                    built.clear()
                self.assertTrue(run())
                with self.assertRaises(FileExistsError):
                    run()
            self.assertEqual(built, [spec.baseline, spec.candidate])
            metadata = json.loads(spec.receipt.read_text().splitlines()[0])["metadata"]
            if protocol in (gate.KEY_PRIMARY, gate.KEY_EXACT):
                self.assertEqual(metadata["baseline"], spec.baseline)
            if needs_settle:
                settle.assert_called_once()
                self.assertEqual(metadata["postbuild"], [{}, {}])
                self.assertGreaterEqual(primary.call_count, 3)
            else:
                settle.assert_not_called()
                self.assertNotIn("postbuild", metadata)
            if reuse_cache:
                self.assertEqual(metadata["build_cache"], "configured")
            else:
                self.assertNotIn("build_cache", metadata)
            for arm in built:
                self.assertGreaterEqual(metadata[arm + "_compile_seconds"], 0)
            pairs = 8 if protocol.benchmark in ("BenchmarkCHU13EdgePlan", "BenchmarkCHU13MissPlan", "BenchmarkCHU13QueryPlan", "BenchmarkFTS147GroupPlan", "BenchmarkFTS147CursorPlan", "BenchmarkFTS148Plan", "BenchmarkFTS031Membership", "BenchmarkFTSBigQuery", "BenchmarkCHU13Scratch", "BenchmarkFTS109Public", "BenchmarkFTS110Count",
                                                "BenchmarkFTS109Unary", "BenchmarkFTS109Disjoint", "BenchmarkFTS109Mixed", "BenchmarkFTS111Membership", "BenchmarkRPD101Tail", "BenchmarkRPD101Entry", "BenchmarkRPD132Read", "BenchmarkRPD149Spool", "BenchmarkRPD167Capture",
                                                "BenchmarkRPD102Pull", "BenchmarkRPD202History", "BenchmarkRPD202Decode", "BenchmarkFTS112Ranked",
                                                "BenchmarkFTS113Heap", "BenchmarkFTS114Required", "BenchmarkFTS208Required", "BenchmarkFTS147Window", "BenchmarkFTS148Sparse", "BenchmarkFTS149Pairs", "BenchmarkFTS150Positions", "BenchmarkFTS151Classes", "BenchmarkFTS159Single", "BenchmarkFTS160Boundaries", "BenchmarkFTS173Merge", "BenchmarkFTS179Radius", "BenchmarkRPD186Batch", "BenchmarkRPD197Restore", "BenchmarkFTS122Lookup", "BenchmarkFTS142Lookup",
                                                "BenchmarkFTS123Alignment", "BenchmarkFTS127SQL", "BenchmarkFTS128SQL", "BenchmarkFTS143SQL", "BenchmarkFTS129SQL", "BenchmarkFTS153SQL", "BenchmarkFTS133SQL", "BenchmarkFTS134SQL", "BenchmarkFTS146SQL", "BenchmarkFTS135SQL", "BenchmarkRPD159Stream",
                                                "BenchmarkTR023GLookup", "BenchmarkFTS194Tokens", "BenchmarkFTS195SQL", "BenchmarkSUB001Transfer", "BenchmarkJRN001Scan",
                                                "BenchmarkJRN002Payload", "BenchmarkJRN003Size", "BenchmarkRPD150VariableKeys",
                                                "BenchmarkFTS150Delay", "BenchmarkFTS147Blocks", "BenchmarkFTS207Floor",
                                                "BenchmarkRPD150MergeFallback", "BenchmarkFTS207Bound", "BenchmarkRPD203Width", "BenchmarkRPD204Packing", "BenchmarkRPD204Compact", "BenchmarkRPD207Packing", "BenchmarkRPD207Bool", "BenchmarkRPD207Carry", "BenchmarkRPD208Decode", "BenchmarkRPD208Wide", "BenchmarkFTS209Decode",
                                                "BenchmarkRPD205Decode", "BenchmarkRPD147Decode", "BenchmarkFTS204Decode", "BenchmarkSQLPrefixScan") else 10
            self.assertEqual(len(runs), (4*pairs + 3) * len(spec.cells))
            controls = (2*pairs + 1) * len(spec.cells)
            self.assertTrue(all(arm == spec.baseline for arm, _ in runs[:controls]))
            measured = runs[controls + 2 * len(spec.cells):]
            for cell in spec.cells:
                self.assertEqual([arm for arm, name in measured if name == cell],
                                 [spec.baseline, spec.candidate, spec.candidate, spec.baseline] * (pairs // 2))

    def test_audit_binary_selection(self):
        for arm in ("primary", "encoder"):
            command, cell = gate.audit_arm("escaped/" + arm, {"primary": "A", "encoder": "B"})
            self.assertEqual(command, "A" if arm == "primary" else "B")
            self.assertEqual(cell, "escaped")
        with self.assertRaises(KeyError):
            gate.audit_arm("plain/unknown", {"primary": "A"})

    def test_audit_costs(self):
        rows = [f"audit-cost writerless {i} 0 0" for i in range(10)]
        output = "\n".join(rows + ["--- PASS: TestRPD061Costs (0.01s)"])
        self.assertEqual(gate.cost_samples(output, "writerless", "audit", "TestRPD061Costs"), [(0, 0)]*10)
        for cell in gate.RPD061.cells:
            self.assertTrue(gate.no_heap_growth(cell, [(64, 2)]*10, [(64, 2)]*10))
            self.assertFalse(gate.no_heap_growth(cell, [(64, 2)]*10, [(65, 1)]*10))
            self.assertFalse(gate.no_heap_growth(cell, [(64, 2)]*10, [(32, 3)]*10))

    def test_audit_writer_contract(self):
        spec = gate.RPD061
        self.assertEqual(spec.cells, ("plain", "escaped", "details", "large", "redacted", "sink", "writerless"))
        self.assertEqual(spec.duration, "1s")
        self.assertEqual(spec.package, "./hat/hatAudit")
        self.assertEqual(spec.receipt, Path("recovery-artifacts/rpd061-001/controls.jsonl"))
        checks = ["Delivery"] + ["Writer/" + cell for cell in spec.cells]
        output = "\n".join(f"--- PASS: TestRPD061{name} (0s)" for name in checks)
        gate.verify_checks(output, spec)
        for name in checks:
            with self.assertRaises(RuntimeError):
                gate.verify_checks(output.replace(name + " ", "missing "), spec)
        for cell in spec.cells:
            limit = 90 if cell in ("plain", "escaped") else 105
            for ns, size, count, expected in ((limit, 64, 2, True), (limit+1, 64, 2, False),
                                              (limit, 65, 2, False), (limit, 64, 3, False)):
                self.assertEqual(gate.stable([((100, 64, 2), (ns, size, count))] * 10,
                                             cell, spec), expected)

    def test_audit_last_control_blocks_encoder(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "controls.jsonl"
            calls = []
            def measure(cell):
                calls.append(cell)
                return (106 if len(calls) == 147 else 100, 64, 2)
            self.assertFalse(gate.json_schedule(path, measure, lambda: "ok", {}, gate.RPD061))
            self.assertEqual(len(calls), 147)
            self.assertTrue(all(name.endswith("/primary") for name in calls))
            self.assertFalse(path.with_name("comparison.jsonl").exists())

    def test_parser_frames(self):
        def section(name, callee=""):
            return (f"TEXT hatrie_cache/hat/hatSql.{name}(SB) query.go\n"
                    "PUSHQ BP\n MOVQ SP, BP\n SUBQ $0x40, SP\n"
                    f"CALL hatrie_cache/hat/hatSql.{callee}(SB)\n")
        body = section("fts081Original", "sqlEditDistance") + section("sqlEditDistance")
        self.assertEqual(frames.parser_frames(body, "primary"), (72, 72))
        with self.assertRaises(ValueError):
            frames.parser_frames(body, "bounded")
        with self.assertRaises(ValueError):
            frames.parser_frames(body.replace("CALL ", "JMP "), "primary")

    def test_parser_byte_rows(self):
        spec = gate.FTS081BYTE
        self.assertEqual(spec.receipt.parent.name, "fts081-002")
        self.assertEqual(spec.cells, gate.FTS081.cells)
        self.assertIn("Long", spec.required)
        with tempfile.TemporaryDirectory() as tmp:
            config = gate.parser_overlay(tmp, spec)
            files = json.loads(Path(config.removeprefix("-overlay=")).read_text())["Replace"]
            path = next(v for k, v in files.items() if k.endswith("/fts081_suggestion_test.go"))
            source = Path(path).read_text()
            self.assertIn("[7]byte", source)
            self.assertNotIn("[7]int", source)
        for cell in spec.cells:
            limit = 90 if cell in ("long", "short") else 105
            self.assertTrue(gate.stable([((100, 64, 2), (limit, 64, 2))]*10, cell, spec))
            self.assertFalse(gate.stable([((100, 64, 2), (limit+1, 64, 2))]*10, cell, spec))

    def test_parser_retired_integer_rows(self):
        with patch.object(gate, "check_host", side_effect=AssertionError("unexpected timing")):
            with self.assertRaisesRegex(RuntimeError, "CP4617 closed"):
                gate.run(gate.FTS081)

    def test_fts081_parser_contract(self):
        spec = gate.FTS081
        self.assertEqual(spec.cells, ("long", "short", "transposed", "missing", "explicit"))
        self.assertEqual(spec.duration, "1s")
        self.assertEqual(gate.FTS073.duration, "500ms")
        self.assertEqual(gate.selector(spec, "short/bounded"), "^BenchmarkFTS081Parser$/^short$/^bounded$")
        checks = ["Suggestions", "Aliases", "Parity", "Allocations"]
        checks.extend("Parser/" + case for case in spec.cells)
        output = "\n".join(f"--- PASS: TestFTS081{name} (0s)" for name in checks)
        gate.verify_checks(output, spec)
        for name in checks:
            with self.assertRaises(RuntimeError):
                gate.verify_checks(output.replace(f"PASS: TestFTS081{name} ", f"SKIP: TestFTS081{name} "), spec)

    def test_fts081_parser_limits(self):
        for cell in gate.FTS081.cells:
            def passes(ns, size=200, allocations=8):
                pairs = [((100, 200, 8), (ns, size, allocations))] * 10
                return gate.stable(pairs, cell, gate.FTS081)
            limit = 90 if cell in ("short", "long") else 105
            self.assertTrue(passes(limit))
            self.assertFalse(passes(limit + 1))
            self.assertFalse(passes(limit, size=201))
            self.assertFalse(passes(limit, allocations=9))

    def test_fts081_last_control_prevents_timing(self):
        with tempfile.TemporaryDirectory(prefix="fts073-test-") as tmp:
            path = Path(tmp) / "controls.jsonl"
            calls = []
            def measure(name):
                calls.append(name)
                return (110 if len(calls) == 105 else 100, 128, 4)
            self.assertFalse(gate.json_schedule(path, measure, lambda: "ok", {}, gate.FTS081))
            self.assertEqual(len(calls), 105)
            self.assertTrue(all(name.endswith("/primary") for name in calls))
            self.assertFalse(path.with_name("comparison.jsonl").exists())
            with self.assertRaises(FileExistsError):
                gate.json_schedule(path, measure, lambda: "ok", {}, gate.FTS081)

    def test_json_export_checks(self):
        spec = gate.JSON_EXPORT
        self.assertEqual(spec.receipt, Path("recovery-artifacts/json-export-001/controls.jsonl"))
        self.assertEqual(spec.allocation_env, "HATRIE_JSON_EXPORT_ALLOC")
        self.assertEqual(spec.cells, ("json/empty", "json/one", "json/scalar", "json/nested",
                                      "ndjson/empty", "ndjson/one", "ndjson/scalar", "ndjson/nested"))
        cell = "ndjson/nested/snapshot"
        self.assertEqual(gate.selector(spec, cell), "^BenchmarkJSONExport$/^ndjson$/^nested$/^snapshot$")
        line = "BenchmarkJSONExport/ndjson/nested/snapshot  100  100000 ns/op  32000 B/op  1161 allocs/op"
        self.assertEqual(gate.parse(line, cell, spec), (100000, 32000, 1161))
        names = [f"JSONExport{kind}/{fmt}" for fmt in ("json", "ndjson")
                 for kind in ("Contract", "ConcurrentReplacement")]
        names.extend("JSONExportWorkloads/" + path for path in spec.cells)
        checks = "\n".join(f"--- PASS: Test{name} (0s)" for name in names)
        gate.verify_checks(checks, spec)
        for name in names:
            with self.assertRaises(RuntimeError):
                gate.verify_checks(checks.replace(f"PASS: Test{name} ", f"SKIP: Test{name} "), spec)

    def test_json_export_limits(self):
        def passes(cell, ns, count, size=100):
            return gate.stable([((100, 100, 500), (ns, size, count))] * 10, cell, gate.JSON_EXPORT)
        for cell in gate.JSON_EXPORT.cells:
            limit, count = (103, 500) if cell.endswith(("/one", "/empty")) else (90, 244)
            self.assertTrue(passes(cell, limit, count))
            self.assertFalse(passes(cell, limit + 1, count))
            self.assertFalse(passes(cell, limit, count + 1))
            self.assertFalse(passes(cell, limit, count, 101))

    def test_json_export_last_control_before_snapshot(self):
        self.check_control_order(gate.JSON_EXPORT, "ndjson/nested", "snapshot")

    def test_ch031_checks(self):
        spec = gate.CH031_PATH
        self.assertEqual(spec.cells, ("one", "text", "decoded", "nested"))
        self.assertEqual(spec.receipt, Path("recovery-artifacts/ch031-path-001/controls.jsonl"))
        self.assertEqual(gate.selector(spec, "nested/once"), "^BenchmarkCH031MaterializePath$/^nested$/^once$")
        line = "BenchmarkCH031MaterializePath/decoded/once  200  110000 ns/op  131072 B/op  7 allocs/op"
        self.assertEqual(gate.parse(line, "decoded/once", spec), (110000, 131072, 7))
        names = ["CH031AutomaticJSONSubcolumnPromotesAfterThresholdAndTracksGeneration",
                 "CH031AutomaticJSONSubcolumnEvictsAndInvalidatesBoundedEntries",
                 "CH031TypedJSONSubcolumnSQLPath", "CH031TypedJSONSubcolumnFallsBackWhenUnavailable"]
        names.extend("CH031MaterializePathAllocations/" + cell for cell in spec.cells)
        names.extend("CH031MaterializePathParity/" + cell for cell in
                     (*spec.cells, "empty", "invalid", "badPathFirst", "decodeFirst", "nullMissing",
                      "root", "object", "escaped", "array"))
        checks = "\n".join(f"--- PASS: Test{name} (0s)" for name in names)
        gate.verify_checks(checks, spec)
        for name in names:
            with self.assertRaises(RuntimeError):
                gate.verify_checks(checks.replace(f"PASS: Test{name} ", f"SKIP: Test{name} "), spec)

    def test_ch031_limits(self):
        def passes(cell, ns, size=100, count=7):
            return gate.stable([((100, 100, 4102), (ns, size, count))] * 10, cell, gate.CH031_PATH)
        for cell in ("one", "text", "decoded", "nested"):
            limit, count = (103, 4102) if cell == "one" else (90, 7)
            self.assertTrue(passes(cell, limit, count=count))
            self.assertFalse(passes(cell, limit + 1))
            self.assertFalse(passes(cell, limit, size=101))
            self.assertFalse(passes(cell, limit, count=count + 1))
        pairs = ([((100, 100, 4102), (90, 90, 7))] * 4
                 + [((100, 100, 4102), (91, 90, 7))] * 2
                 + [((102, 100, 4102), (91, 90, 7))] * 4)
        self.assertFalse(gate.stable(pairs, "text", gate.CH031_PATH))

    def test_json_import_required_checks(self):
        spec = gate.JSON_IMPORT
        self.assertEqual(spec.cells, ("json16", "json8192", "ndjson16", "ndjson8192", "mixed"))
        self.assertEqual(spec.receipt, Path("recovery-artifacts/json-import-002/controls.jsonl"))
        self.assertEqual(spec.test_pattern, "^Test(JSONImport|ExternalTablesImportJSON|ExternalTablesRegisterCopiesCallerRows)")
        self.assertEqual(gate.selector(spec, "json16/owned"), "^BenchmarkJSONImportRecovery$/^json16$/^owned$")
        line = "BenchmarkJSONImportRecovery/ndjson8192/owned  10  12000000 ns/op  5400000 B/op  150000 allocs/op"
        self.assertEqual(gate.parse(line, "ndjson8192/owned", spec), (12000000, 5400000, 150000))
        names = ["JSONImportStreamNullRows", "ExternalTablesRegisterCopiesCallerRows"]
        names.extend("JSONImportWorkloads/" + cell for cell in spec.cells)
        for check in ("OwnedRegistrationAllocationBudget", "PreservesLegacySemantics",
                      "FailureAtomicityAndValidationOrder", "InputAndGetOwnership", "ConcurrentSnapshots"):
            for fmt in ("json", "ndjson"):
                names.append(f"ExternalTablesImportJSON{check}/{fmt}")
        output = "\n".join(f"--- PASS: Test{name} (0s)" for name in names)
        gate.verify_checks(output, spec)
        for name in names:
            with self.assertRaises(RuntimeError):
                gate.verify_checks(output.replace(f"PASS: Test{name} ", f"SKIP: Test{name} "), spec)

    def test_json_import_limits(self):
        def passes(cell, ns, size, count):
            return gate.stable([((100, 100, 10), (ns, size, count))] * 10, cell, gate.JSON_IMPORT)
        for cell in ("json16", "ndjson16", "mixed", "json8192", "ndjson8192"):
            limit, size, count = (100, 99, 9) if cell.endswith("8192") else (102, 100, 10)
            self.assertTrue(passes(cell, limit, size, count))
            self.assertFalse(passes(cell, limit + 1, size, count))
            self.assertFalse(passes(cell, limit, size + 1, count))
            self.assertFalse(passes(cell, limit, size, count + 1))
        pairs = ([((100, 100, 10), (100, 90, 9))] * 4
                 + [((100, 100, 10), (101, 90, 9))] * 2
                 + [((102, 100, 10), (102, 90, 9))] * 4)
        self.assertFalse(gate.stable(pairs, "json8192", gate.JSON_IMPORT))

    def test_json_import_mixed_control_before_owned(self):
        self.check_control_order(gate.JSON_IMPORT, "mixed", "owned")

    def test_ch031_nested_control_before_once(self):
        self.check_control_order(gate.CH031_PATH, "nested", "once")

    def check_control_order(self, spec, last, candidate):
        controls = len(spec.cells) * 21
        for unstable in (True, False):
            with tempfile.TemporaryDirectory(prefix="fts073-test-") as tmp:
                path = Path(tmp) / "controls.jsonl"
                calls = []

                def sample(cell):
                    calls.append(cell)
                    if unstable and len(calls) == controls:
                        return 110, 100, 4102
                    return (90, 90, 7) if cell.endswith("/" + candidate) else (100, 100, 4102)

                self.assertEqual(gate.json_schedule(path, sample, dict, {}, spec), not unstable)
                self.assertEqual(path.with_name("comparison.jsonl").exists(), not unstable)
                for cell in spec.cells:
                    self.assertEqual(calls[:controls].count(cell + "/primary"), 21)
                    self.assertEqual(calls.count(cell + "/" + candidate), 0 if unstable else 11)
                if not unstable:
                    self.assertEqual(calls[-4:], [last + "/" + arm for arm in
                                                  ("primary", candidate, candidate, "primary")])
                with self.assertRaises(FileExistsError):
                    gate.json_schedule(path, sample, dict, {}, spec)

    def test_csv_import_required_checks(self):
        spec = gate.CSV_IMPORT
        self.assertEqual(spec.cells, ("16/primary", "8192/primary", "8192/reader"))
        self.assertEqual(spec.receipt, Path("recovery-artifacts/csv-import-001/controls.jsonl"))
        self.assertEqual(spec.test_pattern, "^Test(CSVImportRecovery|ExternalTablesRegisterCopiesCallerRows)")
        self.assertEqual(gate.selector(spec, "8192/reader"), "^BenchmarkCSVImportRecovery$/^8192$/^reader$")
        line = "BenchmarkCSVImportRecovery/8192/recovered  10  4500000 ns/op  3567816 B/op  49188 allocs/op"
        self.assertEqual(gate.parse(line, "8192/recovered", spec), (4500000, 3567816, 49188))
        names = ["CSVImportRecoveryParity", "CSVImportRecoveryContract", "CSVImportRecoveryBudget",
                 "ExternalTablesRegisterCopiesCallerRows"]
        names.extend("CSVImportRecoveryParity/" + case for case in
                     ("empty", "header", "trim", "duplicate", "parseFirst", "nameLast", "badName",
                      "lateWidth", "blank", "escaped", "16", "8192"))
        checks = "\n".join(f"--- PASS: Test{name} (0s)" for name in names)
        gate.verify_checks(checks, spec)
        for name in names:
            with self.assertRaises(RuntimeError):
                gate.verify_checks(checks.replace(f"PASS: Test{name} ", f"SKIP: Test{name} "), spec)

    def test_csv_import_limits(self):
        def passes(cell, ns, size, allocations):
            return gate.stable([((100, 100, 10), (ns, size, allocations))] * 10,
                               cell, gate.CSV_IMPORT)
        for cell in ("16/primary", "8192/primary", "8192/reader"):
            limit = 105 if cell.endswith("/reader") else 100
            size = 99 if cell == "8192/primary" else limit
            count = 9 if cell == "8192/primary" else 10
            self.assertTrue(passes(cell, limit, size, count))
            self.assertFalse(passes(cell, limit + 1, size, count))
            self.assertFalse(passes(cell, limit, size + 1, count))
            if cell.endswith("/primary"):
                self.assertFalse(passes(cell, limit, size, count + 1))
        # Paired median is 1.0, but the ratio of medians is 1.01.
        pairs = ([((100, 100, 10), (100, 100, 10))] * 4
                 + [((100, 100, 10), (101, 100, 10))] * 2
                 + [((102, 100, 10), (102, 100, 10))] * 4)
        self.assertFalse(gate.stable(pairs, "16/primary", gate.CSV_IMPORT))

    def test_csv_import_reader_control_before_recovery(self):
        spec = gate.CSV_IMPORT
        for unstable in (True, False):
            with tempfile.TemporaryDirectory(prefix="fts073-test-") as tmp:
                path = Path(tmp) / "controls.jsonl"
                calls = []

                def sample(cell):
                    calls.append(cell)
                    if unstable and len(calls) == 63:
                        return 110, 100, 10
                    return (90, 90, 9) if cell.endswith("/recovered") else (100, 100, 10)

                self.assertEqual(gate.json_schedule(path, sample, dict, {}, spec), not unstable)
                for cell in spec.cells:
                    self.assertEqual(calls[:63].count(cell), 21)
                self.assertEqual(path.with_name("comparison.jsonl").exists(), not unstable)
                if unstable:
                    self.assertEqual(len(calls), 63)
                else:
                    self.assertEqual(calls.count("16/recovered"), 11)
                    self.assertEqual(calls.count("8192/recovered"), 22)
                    self.assertEqual(calls[-4:], ["8192/reader", "8192/recovered",
                                                  "8192/recovered", "8192/reader"])
                with self.assertRaises(FileExistsError):
                    gate.json_schedule(path, sample, dict, {}, spec)

    def test_csv_snapshot_checks(self):
        spec = gate.CSV_SNAPSHOT
        self.assertEqual(spec.receipt, Path("recovery-artifacts/csv-snapshot-001/controls.jsonl"))
        self.assertEqual(spec.cells, ("header", "one", "text", "mixed", "sparse"))
        self.assertEqual(gate.selector(spec, "mixed/snapshot"), "^BenchmarkSnapshotCSV$/^mixed$/^snapshot$")
        names = ["SnapshotCSVPrimary", "SnapshotCSVCandidate", "SnapshotCSVConcurrent",
                 "SnapshotCSVAllocations", "ExternalTablesImportExportAndScanCSVAndJSON"]
        names.extend(arm + "/" + cell for arm in ("SnapshotCSVPrimary", "SnapshotCSVCandidate")
                     for cell in spec.cells)
        output = "\n".join(f"--- PASS: Test{name} (0s)" for name in names)
        gate.verify_checks(output, spec)
        for name in names:
            with self.assertRaises(RuntimeError):
                gate.verify_checks(output.replace(f"PASS: Test{name} ", f"SKIP: Test{name} "), spec)
        with (patch.object(sql_secondary_controls, "require_fts205", side_effect=RuntimeError("pending")),
              patch.object(gate, "check_host", side_effect=AssertionError("premature setup")),
              self.assertRaisesRegex(RuntimeError, "pending")):
            gate.run(spec)

    def test_csv_snapshot_runtime_isolation(self):
        spec = gate.CSV_SNAPSHOT

        def build(args, **kwargs):
            Path(args[args.index("-o") + 1]).write_bytes(b"fixture")

        def schedule(path, measure, check, metadata, plan):
            self.assertEqual(measure("text/snapshot"), (90, 100, 244))
            return True

        with (tempfile.TemporaryDirectory(prefix="fts073-test-") as tmp,
              patch.dict(gate.os.environ, {"GOGC": "off", spec.allocation_env: "1"}),
              patch.object(sql_secondary_controls, "require_fts205"),
              patch.object(gate, "check_host", return_value={}),
              patch.object(gate, "primary", return_value="fixture"),
              patch.object(gate, "pin_to_least_busy_cpu", return_value=(0, "fixture")),
              patch.object(gate, "json_schedule", side_effect=schedule),
              patch.object(gate.subprocess, "run", side_effect=build),
              patch.object(gate.subprocess, "check_output") as output):
            spec = replace(spec, receipt=Path(tmp) / "controls.jsonl")
            spec.receipt.with_name("comparison.jsonl").touch()
            with self.assertRaises(FileExistsError):
                gate.run(spec)
            output.assert_not_called()
            spec = replace(spec, receipt=Path(tmp) / "fresh" / "controls.jsonl")
            names = list(spec.required) + [spec.parity_prefix + cell for cell in spec.cells]
            output.side_effect = [tmp, "\n".join(f"--- PASS: Test{name} (0s)" for name in names),
                                  "go fixture", "BenchmarkSnapshotCSV/text/snapshot 10 90 ns/op 100 B/op 244 allocs/op"]
            self.assertTrue(gate.run(spec))
            checks = output.call_args_list[1].kwargs["env"]
            timing = output.call_args_list[-1].kwargs["env"]
            self.assertEqual(checks["GOGC"], "off")
            self.assertEqual(checks[spec.allocation_env], "1")
            self.assertNotIn("GOGC", timing)
            self.assertNotIn(spec.allocation_env, timing)

    def test_csv_snapshot_limits(self):
        spec = gate.CSV_SNAPSHOT
        for cell in spec.cells:
            small = cell in ("header", "one")
            ns, count = (103, 500) if small else (90, 244)

            def passes(time, size, allocations):
                return gate.stable([((100, 100, 500), (time, size, allocations))] * 10, cell, spec)

            self.assertTrue(passes(ns, 100, count))
            self.assertFalse(passes(ns + 1, 100, count))
            self.assertFalse(passes(ns, 101, count))
            self.assertFalse(passes(ns, 100, count + 1))

    def test_csv_snapshot_control_order(self):
        for unstable in (True, False):
            with tempfile.TemporaryDirectory(prefix="fts073-test-") as tmp:
                path = Path(tmp) / "controls.jsonl"
                calls = []

                def sample(cell):
                    calls.append(cell)
                    if unstable and len(calls) == 105:
                        return 110, 100, 500
                    return (90, 100, 244) if cell.endswith("/snapshot") else (100, 100, 500)

                spec = gate.CSV_SNAPSHOT
                self.assertEqual(gate.json_schedule(path, sample, dict, {}, spec), not unstable)
                self.assertTrue(all(c.endswith("/primary") for c in calls[:105]))
                self.assertEqual(len(calls), 105 if unstable else 215)
                self.assertEqual(path.with_name("comparison.jsonl").exists(), not unstable)
                with self.assertRaises(FileExistsError):
                    gate.json_schedule(path, sample, dict, {}, spec)

    def test_csv_export_checks(self):
        spec = gate.CSV_EXPORT
        self.assertEqual(spec.package, "./hat/hatSql")
        self.assertEqual(spec.cells, ("header", "one", "text", "mixed", "sparse"))
        self.assertEqual(spec.receipt, Path("recovery-artifacts/csv-export-001/controls.jsonl"))
        self.assertEqual(spec.allocation_env, "HATRIE_CSV_EXPORT_ALLOC")
        self.assertEqual(spec.test_pattern, "^Test(CSVExport|ExternalTablesImportExportAndScanCSVAndJSON)")
        self.assertEqual(gate.selector(spec, "mixed/reuse"), "^BenchmarkCSVExport$/^mixed$/^reuse$")
        line = "BenchmarkCSVExport/mixed/reuse  50  840 ns/op  300 B/op  1021 allocs/op"
        self.assertEqual(gate.parse(line, "mixed/reuse", spec), (840, 300, 1021))
        names = ["CSVExportSnapshot", "CSVExportReuse", "CSVExportAllocations",
                 "ExternalTablesImportExportAndScanCSVAndJSON"]
        names.extend("CSVExportReuse/" + cell for cell in spec.cells)
        output = "\n".join(f"--- PASS: Test{name} (0s)" for name in names)
        gate.verify_checks(output, spec)
        for name in names:
            with self.assertRaises(RuntimeError):
                gate.verify_checks(output.replace(f"PASS: Test{name} ", f"SKIP: Test{name} "), spec)

    def test_csv_export_limits(self):
        def passes(cell, ns, size=100, allocations=80):
            return gate.stable([((100, 100, 100), (ns, size, allocations))] * 10,
                               cell, gate.CSV_EXPORT)
        for cell in ("text", "mixed", "sparse", "header", "one"):
            limit = 90 if cell in ("text", "mixed") else 103
            count = 100 if cell in ("header", "one") else 80
            self.assertTrue(passes(cell, limit, allocations=count))
            self.assertFalse(passes(cell, limit + 1))
            self.assertFalse(passes(cell, limit, size=101))
            self.assertFalse(passes(cell, limit, allocations=count + 1))

    def test_csv_export_control_order(self):
        spec = gate.CSV_EXPORT
        for unstable in (True, False):
            with tempfile.TemporaryDirectory(prefix="fts073-test-") as tmp:
                path = Path(tmp) / "controls.jsonl"
                calls = []

                def sample(cell):
                    calls.append(cell)
                    if unstable and len(calls) == 105:
                        return 110, 100, 100
                    return (90, 100, 80) if cell.endswith("/reuse") else (100, 100, 100)

                self.assertEqual(gate.json_schedule(path, sample, dict, {}, spec), not unstable)
                self.assertTrue(all(c.endswith("/primary") for c in calls[:105]))
                self.assertEqual(path.with_name("comparison.jsonl").exists(), not unstable)
                if unstable:
                    self.assertEqual(len(calls), 105)
                else:
                    for cell in spec.cells:
                        self.assertEqual(calls.count(cell + "/reuse"), 11)
                    self.assertEqual(calls[-4:], ["sparse/primary", "sparse/reuse",
                                                  "sparse/reuse", "sparse/primary"])
                with self.assertRaises(FileExistsError):
                    gate.json_schedule(path, sample, dict, {}, spec)

    def test_receipt_change_preserves_workload_limits(self):
        for base, cell, ns, allocs, expected in (
                (gate.IP_JSON, "v4mixed", 91, 1, False),
                (gate.IP_JSON, "v6max", 90, 2, False),
                (gate.ENTRIES, "full", 91, 2, False),
                (gate.CSV_EXPORT, "text", 91, 2, False),
                (gate.CSV_EXPORT, "header", 100, 3, True),
                (gate.BITMAP, "empty", 100, 3, True)):
            with self.subTest(cell=cell):
                pairs = [((100, 64, 3), (ns, 64, allocs))] * 10
                changed = replace(base, receipt=Path("alternate/controls.jsonl"))
                self.assertEqual(gate.stable(pairs, cell, base), expected)
                self.assertEqual(gate.stable(pairs, cell, changed), expected)

    def test_screened_single_binary(self):
        for key, base in (("entries-json-002", gate.ENTRIES), ("ip-json-002", gate.IP_JSON),
                          ("bitmap-json-003", gate.BITMAP), ("tr31-scalar-002", gate.TR31)):
            with self.subTest(key=key):
                spec = gate.SCREENED[key]
                self.assertEqual(spec, replace(base, duration="1s", quiet_core=True, core_intervals=12,
                                              receipt=Path("recovery-artifacts") / key / base.receipt.name))
                good = ((100, 64, 3), (100, 64, 3))
                self.assertTrue(gate.stable([good]*10, spec=spec))
                for bad in ((100, 65, 3), (100, 64, 4)):
                    self.assertFalse(gate.stable([good]*9 + [(good[0], bad)], spec=spec))
                with (patch.object(gate, "select_quiet_core", return_value=(4, (20,), {})) as select,
                      patch.object(gate, "sibling_monitor", return_value=lambda: {}) as monitor):
                    self.check_compile_only_cache(spec, spec.cells[0], "json_schedule" if spec.candidate else "schedule")
                    select.assert_called_once_with(12)
                    monitor.assert_called_once_with((20,), unittest.mock.ANY)

    def test_retired_frames_stop_before_setup(self):
        for spec, overlay, checkpoint in ((gate.FTS150, gate.ranked_positions_overlay, "CP4503"),
                                          (gate.RPD204, gate.aligned_packing_overlay, "CP4473"),
                                          (gate.RPD205, gate.aligned_decode_overlay, "CP4473"),
                                          (gate.FTS206, gate.ranked_capacity_overlay, "CP4523"),
                                          (gate.FTS205FIRST, gate.ranked_first_overlay, "CP4486"),
                                          (gate.FTS205ONCE, gate.ranked_once_overlay, "CP4486"),
                                          (gate.FTS205REPAIR, gate.ranked_repair_overlay, "CP4487"),
                                          (gate.FTS206SINGLE, gate.ranked_single_capacity_overlay, "CP4527"),
                                          (gate.FTS206GROW, gate.ranked_empty_growth_overlay, "CP4538"),
                                          (gate.FTS205BOTH, gate.ranked_combined_overlay, "CP4485"),
                                          (gate.RPD159, gate.buffered_row_overlay, "CP4508")):
            for path in (spec.receipt, Path("renamed/controls.jsonl")):
                with (self.subTest(checkpoint=checkpoint, path=path),
                      patch.object(Path, "exists", return_value=False),
                      patch.object(gate, "check_host", side_effect=RuntimeError("unexpected host check")) as host,
                      patch.object(gate.subprocess, "run") as build):
                    with self.assertRaisesRegex(RuntimeError, checkpoint):
                        gate.paired_binaries(replace(spec, receipt=path), overlay)
                    host.assert_not_called()
                    build.assert_not_called()

    def test_retired_frames_keep_untimed_inspection(self):
        for spec, overlay in ((gate.FTS150, gate.ranked_positions_overlay),
                              (gate.RPD204, gate.aligned_packing_overlay),
                              (gate.RPD205, gate.aligned_decode_overlay),
                              (gate.FTS206, gate.ranked_capacity_overlay),
                              (gate.FTS205FIRST, gate.ranked_first_overlay),
                              (gate.FTS205ONCE, gate.ranked_once_overlay),
                              (gate.FTS205REPAIR, gate.ranked_repair_overlay),
                              (gate.FTS206SINGLE, gate.ranked_single_capacity_overlay),
                              (gate.FTS206GROW, gate.ranked_empty_growth_overlay),
                              (gate.FTS205BOTH, gate.ranked_combined_overlay),
                              (gate.RPD159, gate.buffered_row_overlay)):
            with (self.subTest(layout=spec.candidate),
                  patch.object(gate, "check_host", side_effect=AssertionError("timing setup")),
                  patch.object(gate.tempfile, "TemporaryDirectory", side_effect=RuntimeError("parity setup"))):
                with self.assertRaisesRegex(RuntimeError, "parity setup"):
                    gate.paired_binaries(spec, overlay, parity_only=True, inspect_binary=self.fail)

    def test_closed_schedules_without_local_receipts(self):
        with (patch.object(Path, "exists", return_value=False),
              patch.object(gate, "check_host", side_effect=AssertionError("unexpected setup")) as check,
              patch.object(gate.subprocess, "run") as build):
            for spec, checkpoint in ((gate.ENTRIES, "CP4380"), (gate.IP_JSON, "CP4381"),
                                     (gate.BITMAP, "CP4383"), (gate.TR31, "CP4387")):
                with self.subTest(checkpoint=checkpoint), self.assertRaisesRegex(RuntimeError, checkpoint):
                    gate.run(spec)
            check.assert_not_called()
            build.assert_not_called()

    def test_entries_run_stops_on_skipped_allocations(self):
        # Exercise run() without building a binary or claiming a receipt.
        spec = gate.ENTRIES
        lines = ["--- PASS: Test" + name + " (0s)" for name in spec.required
                 if name != "EntriesJSONAllocations"]
        lines.extend("--- PASS: TestEntriesJSONWire/" + cell + " (0s)" for cell in spec.cells)
        lines.append("--- SKIP: TestEntriesJSONAllocations (0s)")
        with (tempfile.TemporaryDirectory(prefix="fts073-test-") as tmp,
              patch.object(gate, "check_host", return_value={}),
              patch.object(gate, "primary", return_value="fixture"),
              patch.object(gate, "pin_to_least_busy_cpu", return_value=(0, "fixture")),
              patch.object(gate.subprocess, "run") as build,
              patch.object(gate.subprocess, "check_output", side_effect=[tmp, "\n".join(lines)]) as checks):
            with self.assertRaisesRegex(RuntimeError, "EntriesJSONAllocations"):
                gate.run(replace(spec, receipt=Path(tmp) / "controls.jsonl"))
            self.assertFalse(Path(checks.call_args.kwargs["cwd"]).exists())
        self.assertEqual(build.call_args.args[0][-1], "./hat/hatMonitoring")
        self.assertEqual(checks.call_count, 2)
        self.assertEqual(checks.call_args_list[0].args[0], ["go", "env", "GOCACHE"])
        self.assertIn("-test.run=^Test(ClientFetchesHealthAndEntries|EntriesJSON)", checks.call_args.args[0])
        self.assertEqual(checks.call_args.kwargs["env"]["HATRIE_ENTRIES_JSON_ALLOC"], "1")

    def test_entries_checks(self):
        spec = gate.ENTRIES
        self.assertEqual(spec.package, "./hat/hatMonitoring")
        self.assertEqual(spec.allocation_env, "HATRIE_ENTRIES_JSON_ALLOC")
        self.assertEqual(spec.cells, ("nil", "empty", "emptyAfter", "emptyNext",
                                      "bothEmpty", "escaped", "full"))
        self.assertEqual(gate.selector(spec, "full/direct"), "^BenchmarkEntriesJSON$/^full$/^direct$")
        line = "BenchmarkEntriesJSON/full/direct  50  840 ns/op  300 B/op  3 allocs/op"
        self.assertEqual(gate.parse(line, "full/direct", spec), (840, 300, 3))
        names = ["EntriesJSONWire", "EntriesJSONEscapes", "EntriesJSONAllocations",
                 "ClientFetchesHealthAndEntries"]
        names.extend("EntriesJSONWire/" + cell for cell in spec.cells)
        lines = [f"--- PASS: Test{name} (0.01s)" for name in names]
        gate.verify_checks("\n".join(lines), spec)
        for omitted in lines:
            with self.assertRaises(RuntimeError):
                gate.verify_checks("\n".join(line for line in lines if line != omitted), spec)

    def test_entries_limits(self):
        def passes(cell, ns, size=100, allocs=3):
            return gate.stable([((100, 100, 6), (ns, size, allocs))] * 10, cell, gate.ENTRIES)
        self.assertTrue(passes("full", 90))
        self.assertFalse(passes("full", 91))
        self.assertTrue(passes("empty", 103))
        self.assertFalse(passes("escaped", 104))
        self.assertFalse(passes("nil", 90, size=101))
        self.assertFalse(passes("empty", 90, allocs=6))

    def test_screened_entries_limits(self):
        spec = gate.SCREENED["entries-json-002"]
        primary = (100, 100, 6)
        for cell in spec.cells:
            with self.subTest(cell=cell):
                limit = 90 if cell == "full" else 103
                pairs = [(primary, (limit, 100, 5))] * 10
                self.assertTrue(gate.stable(pairs, cell, spec))
                self.assertFalse(gate.stable(pairs[:-1], cell, spec))
                for bad in ((limit + 1, 100, 5), (limit, 101, 5), (limit, 100, 6)):
                    self.assertFalse(gate.stable([(primary, bad)] * 10, cell, spec))
                # Each arm stays within 5%, but the paired ratios do not.
                crossed = [((104, 100, 6), (limit - 4, 100, 5))]
                self.assertFalse(gate.stable(pairs[:-1] + crossed, cell, spec))

    def test_screened_entries_schedule(self):
        spec = gate.SCREENED["entries-json-002"]
        for fail_at in ("empty/primary", "escaped/direct", None):
            with self.subTest(fail_at=fail_at), tempfile.TemporaryDirectory(prefix="fts073-test-") as tmp:
                path = Path(tmp) / "controls.jsonl"
                calls = []
                check = Mock(return_value={})

                def sample(name):
                    calls.append(name)
                    if name == fail_at and calls.count(name) == 2:
                        return 100, 101, 6
                    return (90, 100, 5) if name.endswith("/direct") else (100, 100, 6)

                self.assertEqual(gate.json_schedule(path, sample, check, {}, spec), fail_at is None)
                expected = []
                checks = 0
                for phase, log in (("controls", path), ("comparison", path.with_name("comparison.jsonl"))):
                    if phase == "comparison" and fail_at == "empty/primary":
                        self.assertFalse(log.exists())
                        break
                    arms = ("primary",) if phase == "controls" else ("primary", "direct")
                    expected.extend(f"{cell}/{arm}" for cell in spec.cells for arm in arms)
                    checks += 1
                    failed = False
                    for i, cell in enumerate(spec.cells):
                        a, b = f"{cell}/primary", f"{cell}/{arms[-1]}"
                        expected.extend([a, b, b, a] * 5)
                        checks += 10
                        if b == fail_at:
                            failed = True
                            break
                    rows = [json.loads(line) for line in log.read_text().splitlines()]
                    self.assertEqual(rows[0]["metadata"]["phase"], phase)
                    self.assertEqual(rows[-1]["status"], "rejected" if failed else "finished")
                    self.assertEqual(rows[-1].get("unmeasured", []), list(spec.cells[i+1:]))
                self.assertEqual(calls, expected)
                self.assertEqual(check.call_count, checks)

    def test_entries_require_all_controls(self):
        for unstable in (True, False):
            with tempfile.TemporaryDirectory(prefix="fts073-test-") as tmp:
                path = Path(tmp) / "controls.jsonl"
                calls = []

                def sample(name):
                    calls.append(name)
                    if name.endswith("/direct"):
                        return (85, 50, 3)
                    return (115 if unstable and len(calls) == 147 else 100, 100, 6)

                self.assertEqual(gate.json_schedule(path, sample, lambda: "ok", {}, gate.ENTRIES),
                                 not unstable)
                self.assertTrue(all(c.endswith("/primary") for c in calls[:147]))
                self.assertEqual(path.with_name("comparison.jsonl").exists(), not unstable)
                if unstable:
                    self.assertEqual(len(calls), 147)
                else:
                    for cell in gate.ENTRIES.cells:
                        self.assertEqual(calls.count(cell + "/direct"), 11)
                    self.assertEqual(calls[-4:], ["full/primary", "full/direct", "full/direct", "full/primary"])
                with self.assertRaises(FileExistsError):
                    gate.json_schedule(path, sample, lambda: "ok", {}, gate.ENTRIES)

    def test_ip_json_checks_and_selector(self):
        spec = gate.IP_JSON
        self.assertNotEqual(spec.receipt.parent, gate.BITMAP.receipt.parent)
        self.assertEqual(spec.cells, ("v4zero", "v4mixed", "v4max", "v6zero",
                                      "v6loop", "v6tie", "v6max", "v6mapped"))
        self.assertEqual(gate.selector(spec, "v6tie/append"),
                         "^BenchmarkSQLIPJSON$/^v6tie$/^append$")
        line = "BenchmarkSQLIPJSON/v6tie/append  123  42.6 ns/op  24 B/op  1 allocs/op"
        self.assertEqual(gate.parse(line, "v6tie/append", spec), (42.6, 24, 1))
        with self.assertRaises(ValueError):
            gate.parse(line, "v6tie/primary", spec)
        names = ["IPJSONParity", "IPJSONAllocations", "IPTypesParseFormatAndOrder",
                 "RowBinaryIPRoundTrip", "RowBinaryIPBitmapAndStats", "RowBinaryIPStreamRoundTrip"]
        names.extend("IPJSONParity/" + cell for cell in spec.cells)
        lines = [f"--- PASS: TestSQL{name} (0.01s)" for name in names]
        gate.verify_checks("\n".join(lines), spec)
        for omitted in lines:
            with self.assertRaises(RuntimeError):
                gate.verify_checks("\n".join(line for line in lines if line != omitted), spec)

    def test_ip_json_limits(self):
        def passes(cell, ns, size=24, allocs=1):
            return gate.stable([((100, 24, 3), (ns, size, allocs))] * 10, cell, gate.IP_JSON)
        for cell in ("v4mixed", "v6tie"):
            self.assertTrue(passes(cell, 90))
            self.assertFalse(passes(cell, 91))
        self.assertTrue(passes("v4zero", 103))
        self.assertFalse(passes("v4zero", 104))
        self.assertFalse(passes("v6mapped", 90, size=25))
        self.assertFalse(passes("v6max", 90, allocs=2))

    def test_ip_json_controls_before_append(self):
        for unstable in (True, False):
            with tempfile.TemporaryDirectory(prefix="fts073-test-") as tmp:
                calls = []

                def sample(name):
                    calls.append(name)
                    if name.endswith("/append"):
                        return (90, 16, 1)
                    return (120 if unstable and len(calls) == 168 else 100, 24, 2)

                path = Path(tmp) / "controls.jsonl"
                self.assertEqual(gate.json_schedule(path, sample, lambda: "ok", {}, gate.IP_JSON),
                                 not unstable)
                self.assertTrue(all(c.endswith("/primary") for c in calls[:168]))
                self.assertEqual(path.with_name("comparison.jsonl").exists(), not unstable)
                if unstable:
                    self.assertEqual(len(calls), 168)
                else:
                    for cell in gate.IP_JSON.cells:
                        self.assertEqual(calls.count(cell + "/append"), 11)
                    self.assertEqual(calls[-4:], ["v6mapped/primary", "v6mapped/append",
                                                  "v6mapped/append", "v6mapped/primary"])
                with self.assertRaises(FileExistsError):
                    gate.json_schedule(path, sample, lambda: "ok", {}, gate.IP_JSON)

    def test_bitmap_cache_is_compile_only(self):
        self.check_compile_only_cache(gate.BITMAP, "dense/primary", "json_schedule")

    def test_tr31_cache_is_compile_only(self):
        self.check_compile_only_cache(gate.TR31, "integer", "schedule")

    def check_compile_only_cache(self, protocol, cell, scheduler):
        with tempfile.TemporaryDirectory() as tmp:
            spec = replace(protocol, receipt=Path(tmp) / "controls.jsonl")

            def build(args, **kwargs):
                self.assertEqual(kwargs["env"]["GOCACHE"], tmp)
                args[args.index("-o") + 1].write_bytes(b"fixture")

            def output(args, **kwargs):
                if args == ["go", "env", "GOCACHE"]:
                    return tmp
                if args == ["go", "version"]:
                    return "fixture"
                env = kwargs["env"]
                self.assertEqual(env["GOCACHE"], kwargs["cwd"] + "/cache")
                self.assertEqual(env["GOMAXPROCS"], "1")
                if "-test.v" in args:
                    self.assertEqual(env[spec.allocation_env], "1")
                    names = list(spec.required) + [spec.parity_prefix + cell for cell in spec.cells]
                    return "\n".join(f"--- PASS: {spec.test}{name} (0s)" for name in names)
                self.assertIn("-test.benchtime=" + spec.duration, args)
                return f"{spec.benchmark}/{cell} 42 123 ns/op 70 B/op 3 allocs/op"

            def schedule(path, measure, check, metadata, protocol):
                if spec.quiet_core:
                    self.assertEqual(metadata["core_intervals"], 12)
                    self.assertEqual(metadata["duration"], "1s")
                    self.assertEqual(metadata["siblings"], (20,))
                self.assertEqual(metadata["build_cache"], "configured")
                self.assertGreaterEqual(metadata["compile_seconds"], 0)
                self.assertEqual(measure(cell), (123, 70, 3))
                return True

            with (patch.object(gate, "primary", return_value="head"),
                  patch.object(gate, "check_host", return_value={}),
                  patch.object(gate, "pin_to_least_busy_cpu", return_value=(4, "test")),
                  patch.object(gate.subprocess, "run", side_effect=build),
                  patch.object(gate.subprocess, "check_output", side_effect=output),
                  patch.object(gate, scheduler, side_effect=schedule) as timing):
                self.assertTrue(gate.run(spec))
                timing.assert_called_once()
                timing.reset_mock()
                with patch.object(gate, "primary", side_effect=AssertionError("timing setup")):
                    self.assertTrue(gate.run(spec, parity_only=True))
                timing.assert_not_called()
                self.assertFalse(spec.receipt.exists())

    def test_bitmap_thresholds(self):
        def passes(cell, ns=95, size=40, allocs=1):
            return gate.stable([((100, 40, 3), (ns, size, allocs))] * 10, cell)
        self.assertTrue(passes("dense"))
        self.assertFalse(passes("dense", 96))
        self.assertFalse(passes("mixed", 96))
        self.assertTrue(passes("single", 103))
        self.assertFalse(passes("single", 104))
        self.assertFalse(passes("sparse", size=41))
        self.assertFalse(passes("single", allocs=3))
        self.assertTrue(passes("empty", allocs=3))
        self.assertFalse(passes("empty", allocs=4))

    def test_bitmap_selection_and_parity(self):
        spec = gate.BITMAP
        self.assertEqual(gate.selector(spec, "dense/visitor"),
                         "^BenchmarkSQLBitmapJSON$/^dense$/^visitor$")
        line = "BenchmarkSQLBitmapJSON/dense/visitor  42  123 ns/op  70 B/op  1 allocs/op"
        self.assertEqual(gate.parse(line, "dense/visitor", spec), (123, 70, 1))
        with self.assertRaises(ValueError):
            gate.parse(line, "dense/primary", spec)
        names = ["AggregateAndSetFunctions", "JSONParity", "JSONAllocations"]
        names.extend("JSONParity/" + cell for cell in spec.cells)
        lines = [f"--- PASS: TestSQLBitmap{name} (0.01s)" for name in names]
        gate.verify_checks("\n".join(lines), spec)
        for omitted in lines:
            with self.assertRaises(RuntimeError):
                gate.verify_checks("\n".join(line for line in lines if line != omitted), spec)

    def test_bitmap_requires_all_controls_before_visitor(self):
        for unstable in (True, False):
            with tempfile.TemporaryDirectory(prefix="fts073-test-") as tmp:
                calls = []
                def sample(name):
                    calls.append(name)
                    if name.endswith("/visitor"):
                        return (90, 10, 1)
                    return (120 if unstable and len(calls) == 126 else 100, 20, 3)

                path = Path(tmp) / "receipt.jsonl"
                self.assertEqual(gate.json_schedule(path, sample, lambda: "ok", {}, gate.BITMAP), not unstable)
                self.assertTrue(all(c.endswith("/primary") for c in calls[:126]))
                if unstable:
                    self.assertEqual(len(calls), 126)
                else:
                    self.assertEqual(calls.count("mixed/visitor"), 11)
                    self.assertEqual(calls[-4:], ["mixed/primary", "mixed/visitor",
                                                  "mixed/visitor", "mixed/primary"])
                with self.assertRaises(FileExistsError):
                    gate.json_schedule(path, sample, lambda: "ok", {}, gate.BITMAP)

    def test_tr31_protocol_isolation(self):
        spec = gate.TR31
        self.assertNotEqual(spec.receipt, gate.FTS073.receipt)
        self.assertEqual(spec.cells, ("integer", "string", "retry", "reversed", "adaptive", "single"))
        output = "BenchmarkTR31ScalarKey/string  52  123.5 ns/op  600 B/op  8 allocs/op"
        self.assertEqual(gate.parse(output, "string", spec), (123.5, 600, 8))
        with self.assertRaises(ValueError):
            gate.parse(output, "string")
        names = ["ProbeOrder", "ParameterError", "Workloads", "AllocationControl"]
        names.extend("Workloads/" + cell for cell in spec.cells)
        lines = [f"--- PASS: TestTR31AdaptiveKey{name} (0.01s)" for name in names]
        gate.verify_checks("\n".join(lines), spec)
        for omitted in lines:
            with self.assertRaises(RuntimeError):
                gate.verify_checks("\n".join(line for line in lines if line != omitted), spec)
        with tempfile.TemporaryDirectory(prefix="fts073-test-") as tmp:
            sample = Mock(return_value=(100, 1, 1))
            self.assertTrue(gate.schedule(Path(tmp) / "test", sample, lambda: "ok", {}, spec))
            self.assertEqual([call.args[0] for call in sample.call_args_list],
                             list(spec.cells) + [cell for cell in spec.cells for _ in range(20)])

    def test_missing_parity_prevents_timing(self):
        names = ["EmptyEquality", "MalformedOffsets", "Workloads"]
        names.extend("Workloads/" + cell for cell in gate.FTS073.cells)
        output = [f"--- PASS: TestFTS073Dictionary{name} (0.01s)" for name in names]
        gate.verify_checks("\n".join(output))
        for missing in output:
            with self.assertRaises(RuntimeError):
                gate.verify_checks("\n".join(line for line in output if line != missing))

    def test_host_boundary(self):
        gate.host("7.99 7 7 8/50", 32)
        for sample, cpus in [("8 0 0 1/50", 32), ("0 8 0 1/50", 32),
                             ("0 0 8 1/50", 32), ("1 1 1 9/50", 32),
                             ("1 1 1 1/50", 16)]:
            with self.assertRaises(RuntimeError):
                gate.host(sample, cpus)

    def test_exact_output(self):
        line = "BenchmarkFTS073DictionaryEmpty/last  52  123.5 ns/op  600 B/op  8 allocs/op"
        self.assertEqual(gate.parse(line, "last"), (123.5, 600, 8))
        for bad in [line + "\n" + line, line.replace("/last", "/stream-last"),
                    line.replace("123.5", "0"), line.replace("123.5", "NaN")]:
            with self.assertRaises(ValueError):
                gate.parse(bad, "last")

    def test_spreads_ratios_and_memory(self):
        a = (100, 20, 2)
        b = (104, 20, 2)
        self.assertTrue(gate.stable([(a, b)] * 10))
        for pairs in [[(a, a)] * 9, [(a, b), (b, a)] * 5,
                      [(a, a)] * 9 + [((106, 20, 2), (106, 20, 2))],
                      [(a, (100, 21, 2))] * 10, [(a, (100, 20, 3))] * 10,
                      [(a, (94, 20, 2))] * 10]:
            self.assertFalse(gate.stable(pairs))

    def test_schedule_and_replay(self):
        with tempfile.TemporaryDirectory(prefix="fts073-test-") as tmp:
            path = Path(tmp) / "receipt"
            sample = Mock(return_value=(100, 1, 1))
            check = Mock(return_value="ok")
            self.assertTrue(gate.schedule(path, sample, check, {}))
            self.assertEqual(sample.call_count, 126)
            self.assertEqual(check.call_count, 61)
            rows = [json.loads(line) for line in path.read_text().splitlines()]
            measured = [r for r in rows if "arm" in r]
            self.assertEqual([r["cell"] for r in measured],
                             [c for c in gate.FTS073.cells for _ in range(20)])
            self.assertEqual("".join(r["arm"] for r in measured), "ABBA" * 30)
            with self.assertRaises(FileExistsError):
                gate.schedule(path, sample, check, {})
            self.assertEqual(sample.call_count, 126)

    def test_preclaim_and_partial_failure(self):
        with tempfile.TemporaryDirectory(prefix="fts073-test-") as tmp:
            path = Path(tmp) / "receipt"
            sample = Mock(return_value=(100, 1, 1))
            with self.assertRaises(RuntimeError):
                gate.schedule(path, sample, Mock(side_effect=RuntimeError), {})
            self.assertFalse(path.exists())
            with self.assertRaises(RuntimeError):
                gate.schedule(path, sample, Mock(side_effect=["ok", RuntimeError]), {})
            self.assertEqual(path.read_text().count('"arm"'), 2)
            with self.assertRaises(FileExistsError):
                gate.schedule(path, sample, Mock(), {})
