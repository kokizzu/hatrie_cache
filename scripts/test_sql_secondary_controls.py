import json
from dataclasses import replace
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

import sql_secondary_controls as control


class RankedDependency(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="sql-ranked-dependency-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.path = self.root / "controls.jsonl"
        self.comparison = self.root / "comparison.jsonl"
        self.spec = replace(control.gate.FTS205, receipt=self.path)
        self.ready = control.gate.host("7.99 1 2 8/100 1", 32)
        self.metadata = dict(head="1"*40, benchmark=self.spec.benchmark,
                             initial=self.ready, postbuild=[self.ready]*2, prewarm=self.ready,
                             cpu=3, siblings=[19], method="physical-core-peak",
                             core_intervals=self.spec.core_intervals, duration=self.spec.duration,
                             selection=dict(peak=0.05, mean=0.01),
                             primary_sha256="a"*64, typed_sha256="b"*64)
        self.enterContext(patch.object(control.gate, "FTS205", self.spec))

    def tearDown(self):
        print("cleanup_preview=" + str(self.root))
        self.doCleanups()
        self.assertFalse(self.root.exists())

    @staticmethod
    def quiet():
        return dict(load1=7.99, load5=0, load15=1.25, runnable=8, cpus=32, sibling_busy=0.05)

    def schedule(self, measure, check=None):
        if check is None:
            check = self.quiet
        return control.gate.json_schedule(self.path, measure, check, self.metadata, self.spec)

    def sparse_trial(self, measure):
        self.path = self.root / control.gate.FTS147SPARSE.receipt
        self.comparison = self.path.with_name("comparison.jsonl")
        self.spec = replace(control.gate.FTS147SPARSE, receipt=self.path)
        self.enterContext(patch.object(control.gate, "FTS147SPARSE", self.spec))
        self.metadata.update(benchmark=self.spec.benchmark, sparseSeed_sha256="c"*64)
        with patch.object(control.gate.os, "fsync"):
            return self.schedule(measure)

    def sparse_report(self):
        return subprocess.run(
            [sys.executable, "-B", str(Path(control.__file__).resolve()), "fts147sparse-report"],
            cwd=self.root, text=True, capture_output=True)

    def pair_report(self, fail=None):
        self.path = self.root / control.gate.FTS147BOUND.receipt
        self.spec = replace(control.gate.FTS147BOUND, receipt=self.path)
        self.enterContext(patch.object(control.gate, "FTS147BOUND", self.spec))
        self.metadata.update(benchmark=self.spec.benchmark, pairBound_sha256="d"*64)

        def measure(name):
            cell, arm = name.split("/")
            if arm == "primary":
                return (100, 48, 3)
            self.assertEqual(arm, "pairBound")
            if cell == fail:
                return (91, 16, 1) if cell == "big" else (99, 48, 1)
            return (85, 16, 1)

        with patch.object(control.gate.os, "fsync"):
            self.assertEqual(self.schedule(measure), fail is None)
        result = subprocess.run(
            [sys.executable, "-B", str(Path(control.__file__).resolve()), "fts147bound-report"],
            cwd=self.root, text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse((self.root / control.gate.FTS147SPARSE.receipt).exists())
        return result.stdout

    def test_pair_bound_report(self):
        output = self.pair_report()
        self.assertEqual(output.count("| 100 | 100 | 1.0000 |"), 38)
        self.assertEqual(output.count("| -32 | -2 | −15.0% ███ |"), 38)

    def test_pair_bound_time_rejection(self):
        output = self.pair_report("big")
        self.assertIn("median paired ratio above 90%", output)
        self.assertIn("Unmeasured (31) — denseTail, below", output)

    def test_pair_bound_byte_rejection(self):
        output = self.pair_report("shared")
        self.assertIn("B/op did not decrease on pair 1", output)
        self.assertIn("Unmeasured (35) — partial, remote", output)

    def test_sparse_complete_and_invalid_evidence(self):
        self.assertTrue(self.sparse_trial(lambda key: (85, 16, 1) if key.endswith("/sparseSeed") else (100, 48, 3)))
        before = self.comparison.read_text()
        result = self.sparse_report()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("1"*40, result.stdout)
        self.assertEqual(result.stdout.count("| -32 | -2 | −15.0% ███ |"), 30)
        self.assertEqual(result.stdout.count("| 100 | 100 | 1.0000 |"), 30)
        self.assertEqual(self.comparison.read_text(), before)
        for invalid in (before.replace("1"*40, "2"*40), before.replace("c"*64, "d"*64),
                        before.replace("c"*64, "a"*64), before.replace("[85, 16, 1]", "[85, 49, 1]", 1),
                        "\n".join(before.splitlines()[:7] + before.splitlines()[8:])):
            self.comparison.write_text(invalid)
            result = self.sparse_report()
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout, "")
            self.assertNotIn("Traceback", result.stderr)

    def test_sparse_rejected_comparison(self):
        def measure(key):
            return (100, 48, 3) if key.endswith("/primary") else (99, 48, 2)
        self.assertFalse(self.sparse_trial(measure))
        result = self.sparse_report()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Rejected `fit` due to B/op did not decrease on pair 1", result.stdout)
        self.assertIn("Unmeasured (28) — over, double", result.stdout)
        self.assertEqual(result.stdout.count("| over |"), 1)

    def test_sparse_rejected_controls(self):
        samples = iter([100]*31 + [110] + [100]*14)
        self.assertFalse(self.sparse_trial(lambda key: (next(samples), 48, 3)))
        result = self.sparse_report()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Unmeasured (29) — fit, over", result.stdout)
        self.assertIn("control ratio outside 95–105% on pair 1", result.stdout)
        self.assertFalse(self.comparison.exists())

    def test_sparse_report_time_thresholds(self):
        for cell, ns, limit in (("middleFit", 91, "90%"), ("below", 101, "100%")):
            pairs = [((100, 48, 3), (ns, 16, 1))] * 8
            reason = control.ranked_rejection("comparison", cell, pairs, [100]*8, [ns]*8,
                                              [ns/100]*8, sparse=True)
            self.assertIn("median time above " + limit, reason)
            self.assertIn("median paired ratio above " + limit, reason)

    def test_report_entry_point(self):
        # Use the live relative receipt layout only inside the fixture.
        path = self.root / "recovery-artifacts/fts205-001/controls.jsonl"
        spec = replace(self.spec, receipt=path)
        def measure(key):
            return (85, 16, 1) if key.endswith("/typed") else (100, 48, 3)

        self.assertTrue(control.gate.json_schedule(path, measure, self.quiet, self.metadata, spec))
        output = subprocess.check_output(
            [sys.executable, "-B", str(Path(control.__file__).resolve()), "fts205-report"],
            cwd=self.root, text=True)
        self.assertEqual(output.count("| -32 | -2 | −15.0% ███ |"), len(spec.cells))
        rows = path.read_text().splitlines()
        rows[3] = json.dumps(dict(json.loads(rows[3]), host={}))
        stop = json.dumps(dict(status="incomplete", reason="interrupted"))
        path.write_text("\n".join([*rows[:4], stop]))
        failed = subprocess.run(
            [sys.executable, "-B", str(Path(control.__file__).resolve()), "fts205-report"],
            cwd=self.root, text=True, capture_output=True)
        self.assertNotEqual(failed.returncode, 0)
        self.assertIn("invalid FTS-205 load1", failed.stderr)
        self.assertEqual(failed.stdout, "")

    def test_same_binary_cannot_qualify_as_typed_insertion(self):
        self.metadata["typed_sha256"] = self.metadata["primary_sha256"]
        self.assertTrue(self.schedule(lambda key: (85 if key.endswith("/typed") else 100, 32, 1)))
        with self.assertRaisesRegex(ValueError, "identical binaries"):
            control.ranked_report()

    def test_report_uses_verified_pairs_only(self):
        self.assertTrue(self.schedule(lambda key: (85 if key.endswith("/typed") else 100, 32, 1)))
        before = [path.read_bytes() for path in (self.path, self.comparison)]
        report = control.ranked_report()
        self.assertIn("FTS-205 comparison (finished)", report)
        self.assertEqual(report.count("| large |"), 2)
        self.assertEqual(report.count("−15.0% ███"), len(self.spec.cells))
        self.assertIn("| large | 100 | 85 | 0.8500 |", report)
        self.assertEqual(before, [path.read_bytes() for path in (self.path, self.comparison)])
        self.comparison.write_text(self.comparison.read_text().replace("[85, 32, 1]", "[125, 32, 1]"))
        with self.assertRaises(ValueError):
            control.ranked_report()

    def test_report_explains_negative_control_delta_hidden_by_maximum(self):
        # BA on pair two. The smaller B sample is invisible in the max delta columns.
        samples = [(100, 32, 2)] * (len(self.spec.cells) + 2 * self.spec.pairs)
        samples[len(self.spec.cells) + 2] = (100, 16, 1)
        self.assertFalse(self.schedule(Mock(side_effect=samples)))
        report = control.ranked_report()
        self.assertIn("| 0 | 0 | +0.0%", report)
        self.assertIn("Rejected `large`", report)
        self.assertIn("B/op mismatch on pair 2", report)
        self.assertIn("allocs/op mismatch on pair 2", report)
        self.assertNotIn("comparison (", report)

    def test_report_explains_rounding_and_comparison_growth(self):
        def measure(key):
            return (90.0001, 33, 2) if key.endswith("/typed") else (100, 32, 1)

        self.assertFalse(self.schedule(measure))
        report = control.ranked_report()
        self.assertIn("0.9000", report)
        self.assertIn("median time above 90%", report)
        self.assertIn("median paired ratio above 90%", report)
        self.assertIn("B/op growth on pair 1", report)
        self.assertIn("allocs/op growth on pair 1", report)
        self.assertEqual(report.count("Rejected `"), 1)

    def test_report_stops_at_failed_control(self):
        samples = [(100, 32, 1)] * len(self.spec.cells) + [(100, 32, 1), (110, 32, 1)] * self.spec.pairs
        self.assertFalse(self.schedule(Mock(side_effect=samples)))
        report = control.ranked_report()
        self.assertIn("FTS-205 controls (rejected)", report)
        # Alternating AB/BA puts each arm first four times. Equal arm
        # medians conceal the 110/100 and 100/110 ratio spread.
        self.assertIn("| large | 105 | 105 | 1.0045 | 10.00% / 10.00% / 21.00% |", report)
        for label in ("A spread", "B spread", "paired ratio spread"):
            self.assertIn(label + " above 5%", report)
        self.assertIn("control ratio outside 95–105% on pair 1", report)
        self.assertNotIn("| all |", report)
        self.assertNotIn("FTS-205 comparison", report)

    def test_warmup_failure_is_terminal_but_not_a_win(self):
        def measure(key):
            if key.endswith("/typed"):
                raise RuntimeError("comparison warmup failed")
            return (100, 32, 1)

        with self.assertRaisesRegex(RuntimeError, "warmup failed"):
            self.schedule(measure)
        result = json.loads(self.comparison.read_text().splitlines()[-1])
        self.assertEqual(result["status"], "incomplete")
        self.assertEqual(result["stage"], "warmup")
        self.assertNotIn("stable", result)
        control.require_fts205()
        report = control.ranked_report()
        self.assertIn("FTS-205 comparison (incomplete)", report)
        self.assertEqual(report.count("| large |"), 1)
        with self.assertRaises(FileExistsError):
            self.schedule(self.fail)

    def test_postwarm_host_failure_is_terminal(self):
        count = 0

        def check():
            nonlocal count
            count += 1
            if count == 2 + self.spec.pairs * len(self.spec.cells):
                raise RuntimeError("sibling busy")
            return self.quiet()

        with self.assertRaisesRegex(RuntimeError, "sibling busy"):
            self.schedule(lambda key: (100, 32, 1), check)
        self.assertEqual(control.require_fts205()["status"], "incomplete")

    def test_interrupted_pair_preserves_existing_records(self):
        trials = 0

        def measure(key):
            nonlocal trials
            if key.endswith("/typed"):
                trials += 1
                if trials == len(self.spec.cells) + 1:
                    with self.assertRaisesRegex(RuntimeError, "in progress"):
                        control.require_fts205()
                    raise RuntimeError("stopped during pair")
            return (100, 32, 1)

        with self.assertRaisesRegex(RuntimeError, "during pair"):
            self.schedule(measure)
        records = [json.loads(line) for line in self.comparison.read_text().splitlines()]
        self.assertEqual(len(records), 3)
        self.assertEqual(records[1]["arm"], "A")
        self.assertEqual(records[2]["reason"], "stopped during pair")
        self.assertEqual(control.require_fts205()["status"], "incomplete")

    def test_interrupted_receipts_require_a_valid_prefix(self):
        self.assertTrue(self.schedule(lambda key: (85 if key.endswith("/typed") else 100, 32, 1)))
        complete = self.comparison.read_text().splitlines()
        controls = self.path.read_text().splitlines()
        folder = self.root / "interrupted"
        folder.mkdir()
        spec = replace(self.spec, receipt=folder / self.path.name)
        self.enterContext(patch.object(control.gate, "FTS205", spec))
        second = 1 + 3 * spec.pairs
        stop = json.dumps(dict(status="incomplete", reason="interrupted"))
        for path, lines in ((folder / self.path.name, controls), (folder / self.comparison.name, complete)):
            # Stop before either arm, before its host check, or after a full cell.
            for end in (1, 2, 3, 4, 5, 6, 7, second, second + 1, len(lines) - 1):
                path.write_text("\n".join([*lines[:end], stop]))
                self.assertEqual(control.require_fts205()["status"], "incomplete")
                self.assertIn("Interrupted phase. No validated summary.", control.ranked_report())
            for index, bad in (
                    (0, {"postwarm": {}}), (1, {"pair": True}), (1, {"measurement": [-1, 0, 0]}),
                    (2, {"arm": "A"}), (3, {"host": {}}), (4, {"arm": "A"}),
                    (5, {"cell": "all"}), (6, {"pair": 3}), (second, {"cell": "large"})):
                with self.subTest(path=path.name, index=index, bad=bad):
                    changed = json.dumps({**json.loads(lines[index]), **bad})
                    path.write_text("\n".join([*lines[:index], changed, stop]))
                    with self.assertRaises(ValueError):
                        control.require_fts205()
            for bad in (dict(stage="warmup"), dict(reason=None), dict(stable={})):
                with self.subTest(path=path.name, bad=bad):
                    changed = json.dumps({**json.loads(stop), **bad})
                    path.write_text("\n".join([*lines[:2], changed]))
                    with self.assertRaises(ValueError):
                        control.ranked_report()
            bad = [*lines[:second], lines[second], stop]
            bad[1] = json.dumps(dict(json.loads(bad[1]), measurement=[1000, 32, 1]))
            path.write_text("\n".join(bad))
            with self.assertRaisesRegex(ValueError, "continued after a failed case"):
                control.require_fts205()
            path.write_text("\n".join([*lines[:-1], lines[1], stop]))
            with self.assertRaisesRegex(ValueError, "record count"):
                control.require_fts205()
            path.write_text("\n".join(lines))

    def test_running_or_mismatched_comparison_stays_blocked(self):
        def measure(key):
            if key.endswith("/typed") and not self.comparison.exists():
                with self.assertRaises(FileNotFoundError):
                    control.require_fts205()
            return (85 if key.endswith("/typed") else 100, 32, 1)

        self.assertTrue(self.schedule(measure))
        control.require_fts205()
        lines = self.comparison.read_text().splitlines()
        header = json.loads(lines[0])
        for field, value in (("head", "2"*40), ("typed_sha256", "c"*64),
                             ("primary_sha256", "d"*64), ("phase", "controls")):
            changed = dict(header, metadata={**header["metadata"], field: value})
            self.comparison.write_text("\n".join([json.dumps(changed), *lines[1:]]) + "\n")
            with self.subTest(field=field), self.assertRaises(ValueError):
                control.require_fts205()

    def test_peak_boundary_from_runner(self):
        samples = [{cpu: (i * 20, i * 19) for cpu in (3, 19)}
                   for i in range(self.spec.core_intervals + 1)]
        cpu, siblings, selection = control.gate.rank_cores({3: (3, 19)}, samples, self.spec.core_intervals)
        self.metadata.update(cpu=cpu, siblings=siblings, selection=selection)
        self.assertTrue(self.schedule(lambda key: (85 if key.endswith("/typed") else 100, 32, 1)))
        self.assertEqual(control.require_fts205()["status"], "finished")

    def test_same_core_and_workload_required(self):
        self.assertTrue(self.schedule(lambda key: (85 if key.endswith("/typed") else 100, 32, 1)))
        self.assertEqual(control.require_fts205()["status"], "finished")
        for path in (self.path, self.comparison):
            original = path.read_text()
            lines = original.splitlines()
            header = json.loads(lines[0])
            for field, value in (("cpu", 4), ("siblings", [20]), ("duration", "1s"),
                                 ("selection", dict(peak=0.04, mean=0.01))):
                with self.subTest(path=path.name, field=field):
                    changed = dict(header, metadata={**header["metadata"], field: value})
                    path.write_text("\n".join([json.dumps(changed), *lines[1:]]) + "\n")
                    with self.assertRaises(ValueError):
                        control.require_fts205()
            path.write_text(original)

    def test_rejected_controls_require_valid_selection(self):
        samples = [(100, 32, 1)] * len(self.spec.cells) + [(100, 32, 1), (110, 32, 1)] * self.spec.pairs
        self.assertFalse(self.schedule(Mock(side_effect=samples)))
        lines = self.path.read_text().splitlines()
        header = json.loads(lines[0])
        for field, value in (("cpu", True), ("cpu", -1), ("siblings", [3]), ("siblings", [19, 19]),
                             ("method", "logical"), ("core_intervals", 3), ("duration", "1s"),
                             ("selection", {}), ("selection", dict(peak=0.051, mean=0.01)),
                             ("selection", dict(peak=0.01, mean=0.02)),
                             ("selection", dict(peak=0.01, mean=float("nan")))):
            with self.subTest(field=field, value=value):
                changed = dict(header, metadata={**header["metadata"], field: value})
                self.path.write_text("\n".join([json.dumps(changed), *lines[1:]]) + "\n")
                with self.assertRaises(ValueError):
                    control.require_fts205()

    def test_rejected_controls_need_no_comparison(self):
        samples = [(100, 32, 1)] * len(self.spec.cells) + [(100, 32, 1), (110, 32, 1)] * self.spec.pairs
        self.assertFalse(self.schedule(Mock(side_effect=samples)))
        self.assertFalse(self.comparison.exists())
        control.require_fts205()

    def test_terminal_summary_requires_matching_pairs(self):
        self.assertTrue(self.schedule(lambda key: (85 if key.endswith("/typed") else 100, 32, 1)))
        for path in (self.path, self.comparison):
            original = path.read_text()
            rows = original.splitlines()
            changed = json.loads(rows[2])
            changed["measurement"][0] = 300
            for case, body in (
                    ("summary only", []),
                    ("missing host", rows[1:3] + rows[4:-1]),
                    ("wrong host pair", [*rows[1:3], rows[6], *rows[4:-1]]),
                    ("zero time", [json.dumps(dict(json.loads(rows[1]), measurement=[0, 32, 1])),
                                   *rows[2:-1]]),
                    ("reversed arms", [rows[2], rows[1], *rows[3:-1]]),
                    ("unstable", [rows[1], json.dumps(changed), *rows[3:-1]]),
                    ("duplicate", [rows[1], *rows[1:-1]])):
                with self.subTest(phase=path.name, case=case):
                    path.write_text("\n".join([rows[0], *body, rows[-1]]) + "\n")
                    with self.assertRaises(ValueError):
                        control.require_fts205()
            path.write_text(original)
        self.assertEqual(control.require_fts205()["status"], "finished")

    def test_setup_screen_matches_runner(self):
        ready = self.ready
        high = dict(ready, load5=8)
        busy = dict(ready, runnable=9)
        # The first consecutive ready pair can arrive on checks six and seven.
        self.metadata["postbuild"] = [busy, ready, high, ready, busy, ready, ready]
        self.assertTrue(self.schedule(lambda key: (85 if key.endswith("/typed") else 100, 32, 1)))
        self.assertEqual(control.require_fts205()["status"], "finished")
        for path in (self.path, self.comparison):
            original = path.read_text()
            rows = original.splitlines()
            header = json.loads(rows[0])
            for field, value in (
                    ("initial", None), ("initial", high), ("prewarm", busy),
                    ("postbuild", None), ("postbuild", [ready]), ("postbuild", [busy]*6 + [ready]*2),
                    ("postbuild", [ready, high]), ("postbuild", [busy, ready]),
                    ("postbuild", [ready]*3), ("postbuild", [dict(busy, cpus=31), ready, ready]),
                    ("postbuild", [dict(busy, load1=float("nan")), ready, ready]),
                    ("postbuild", [ready]*2)):
                with self.subTest(phase=path.name, field=field, value=value):
                    meta = dict(header["metadata"])
                    if value is None:
                        del meta[field]
                    else:
                        meta[field] = value
                    rows[0] = json.dumps(dict(header, metadata=meta))
                    path.write_text("\n".join(rows) + "\n")
                    with self.assertRaises(ValueError):
                        control.ranked_report()
            path.write_text(original)

    def test_matching_setup_does_not_excuse_failed_settling(self):
        self.metadata["postbuild"] = [self.ready, dict(self.ready, load15=8), self.ready]
        self.assertTrue(self.schedule(lambda key: (85 if key.endswith("/typed") else 100, 32, 1)))
        with self.assertRaisesRegex(ValueError, "settling sequence"):
            control.require_fts205()

    def test_host_evidence_required_in_both_phases(self):
        self.assertTrue(self.schedule(lambda key: (85 if key.endswith("/typed") else 100, 32, 1)))
        self.assertEqual(control.require_fts205()["status"], "finished")
        invalid = [{}, None, {k: v for k, v in self.quiet().items() if k != "sibling_busy"}]
        for key, value in (("load1", 8), ("load5", -1), ("load15", float("nan")),
                           ("load1", True), ("load5", "0"), ("runnable", 9), ("runnable", False),
                           ("cpus", 31), ("sibling_busy", 0.051), ("sibling_busy", -0.01),
                           ("sibling_busy", float("nan")), ("sibling_busy", False)):
            invalid.append({**self.quiet(), key: value})
        for path in (self.path, self.comparison):
            original = path.read_text()
            for index, field in ((0, "postwarm"), (3, "host"), (-2, "host")):
                records = original.splitlines()
                row = json.loads(records[index])
                for sample in invalid:
                    with self.subTest(phase=path.name, row=index, sample=sample):
                        records[index] = json.dumps({**row, field: sample})
                        path.write_text("\n".join(records) + "\n")
                        with self.assertRaises(ValueError):
                            control.require_fts205()
            path.write_text(original)

    def test_measured_comparison_rejection_unblocks_queue(self):
        self.assertFalse(self.schedule(lambda key: (100.5, 32, 1)))
        self.assertEqual(control.require_fts205()["status"], "rejected")
        report = control.ranked_report()
        self.assertIn("FTS-205 comparison (rejected)", report)
        self.assertEqual(report.count("| all |"), 1)
        records = self.comparison.read_text().splitlines()
        records[-2] = json.dumps(dict(json.loads(records[-2]), host={}))
        self.comparison.write_text("\n".join(records) + "\n")
        with self.assertRaisesRegex(ValueError, "FTS-205 load1"):
            control.require_fts205()

    def test_rejected_controls_require_measured_failure(self):
        samples = [(100, 32, 1)] * len(self.spec.cells) + [(100, 32, 1), (110, 32, 1)] * self.spec.pairs
        self.assertFalse(self.schedule(Mock(side_effect=samples)))
        self.path.write_text(self.path.read_text().replace("[110, 32, 1]", "[100, 32, 1]"))
        with self.assertRaises(ValueError):
            control.require_fts205()

    def test_no_header_is_not_a_terminal_receipt(self):
        self.path.write_text('{"status":"rejected"}\n')
        with self.assertRaises(ValueError):
            control.require_fts205()


class SecondaryControls(unittest.TestCase):
    def test_single_posting_only_changes_union(self):
        original = Path("hat/hatCache/sql_query.go").read_text()
        trial = control.single_posting(original)
        prefix, suffix = original.split("merged := hatDataStructure.NewRoaringBitmap()")
        self.assertTrue(trial.startswith(prefix))
        self.assertTrue(trial.endswith("merged := hatDataStructure.NewRoaringBitmap()" + suffix))
        self.assertIn("return postings[only].Values()", trial)

    def test_union_after_all_lookups(self):
        original = Path("hat/hatCache/sql_query.go").read_text()
        trial = control.covering_union(original)
        anchor = "ordinals := sqlSecondaryBitmapOrdinals(operation, postings)"
        first, _ = original.split(anchor)
        self.assertTrue(trial.startswith(first))
        self.assertTrue(trial.endswith(original[original.index("return hatSql.CloneRows(rows), true, nil", len(first)):]))
        self.assertIn(anchor, trial)
        self.assertIn("if rows == nil {", trial)
        self.assertIn('operation == "OR"', trial)
        self.assertIn("len(indexes[0].rows) > 0", trial)
        self.assertIn("rows = indexes[0].rows", trial)
        self.assertNotIn("hatSql.CloneRows(indexes[0].rows)", trial)
        self.assertIn("postings[i].Count() == uint64(len(indexes[0].rows))", trial)

    def run_trial(self, change=None):
        self.calls = []
        self.events = []

        def measure(arm, cell):
            self.calls.append((arm, cell))
            cpu = 900 if arm == "universal" and cell == "early" else 1000
            row = (cpu, 2000, 5120, 512)
            return change(len(self.calls), arm, cell, row) if change else row

        control.schedule(measure, lambda: {}, self.events.append)

    def test_design(self):
        self.run_trial()
        cells = "full early late mixed partial repeat empty union alternate phase resume all".split()
        self.assertEqual(list(control.UNIVERSAL.cells), cells)
        self.assertEqual(len(self.calls), 1152)
        self.assertTrue(all(arm == "primary" for arm, _ in self.calls[:576]))
        self.assertEqual([cell for _, cell in self.calls[:576]], [c for c in cells for _ in range(48)])
        self.assertEqual(self.calls[576:], [
            ("primary" if a == "A" else "universal", c)
            for c in cells for a in "ABBABAAB" * 6])
        self.assertEqual(sum("host" in event for event in self.events), 576)

    def test_control_mismatch_blocks_trial(self):
        for col, value in enumerate((1051, 1899, 5121, 513)):
            def change(n, arm, cell, row):
                return row[:col] + (value,) + row[col+1:] if n == 2 else row
            with self.subTest(col=col), self.assertRaises(ValueError):
                self.run_trial(change)
            self.assertEqual(len(self.calls), 2)

    def test_spread_in_either_clock_or_ratio(self):
        for pair in (((1040, 2000), (960, 2000)), ((1000, 2080), (1000, 1920)),
                     ((1000, 2000), (1030, 2000))):
            def change(n, arm, cell, row):
                if n <= 2:
                    return pair[n-1] + row[2:]
                if n == 3:
                    return (970, 2000) + row[2:]
                return row
            with self.assertRaises(ValueError):
                self.run_trial(change)
            self.assertLessEqual(len(self.calls), 4)

    def test_no_win_or_any_regression_fails(self):
        for col, value in enumerate((901, 2101, 5121, 513)):
            def change(n, arm, cell, row):
                if arm == "universal" and cell == "early":
                    return row[:col] + (value,) + row[col+1:]
                return row
            with self.subTest(col=col), self.assertRaises(ValueError):
                self.run_trial(change)

    def test_host_stop(self):
        measure = Mock(return_value=(1000, 2000, 5120, 512))
        with self.assertRaisesRegex(RuntimeError, "busy"):
            control.schedule(measure, Mock(side_effect=RuntimeError("busy")), Mock())
        self.assertEqual(measure.call_count, 2)

    def test_comparison_warmup_waits_for_every_control(self):
        calls = []
        warm = []

        def measure(arm, cell):
            calls.append(arm)
            if len(calls) == 576:
                return (100, 100, 101, 1)
            return (100, 100, 100, 1)

        with self.assertRaisesRegex(ValueError, "resource"):
            control.schedule(measure, lambda: {}, lambda event: None, warm.append)
        self.assertEqual(calls, ["primary"] * 576)
        self.assertEqual(warm, [])

    def test_pair_gate_and_one_shot_receipt(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            receipt = root / "trial" / "attempt.jsonl"
            with (patch.dict(control.PLANS, {"": replace(control.UNIVERSAL, receipt=receipt)}),
                  patch.object(control, "require_fts205", side_effect=[RuntimeError("first"),
                               FileNotFoundError(), {"head": "head", "status": "rejected"}]),
                  patch.object(control.gate, "primary", return_value="head"),
                  patch.object(control.gate, "check_host", side_effect=RuntimeError("busy")),
                  patch.object(control, "run") as run):
                with self.assertRaisesRegex(RuntimeError, "first"):
                    control.main("paired")
                self.assertFalse(receipt.exists())
                with self.assertRaises(FileNotFoundError):
                    control.main("paired")
                with self.assertRaisesRegex(RuntimeError, "busy"):
                    control.main("paired")
                records = receipt.read_text().splitlines()
                self.assertEqual(json.loads(records[-1])["status"], "retired")
                with self.assertRaises(FileExistsError):
                    control.main("paired")
                run.assert_not_called()

    def test_ratio_spread_only(self):
        def change(n, arm, cell, row):
            cpu = {1: 980, 2: 1020, 3: 980, 4: 1020}.get(n, 1000)
            return (cpu, *row[1:])
        with self.assertRaisesRegex(ValueError, "unstable clock"):
            self.run_trial(change)
        self.assertEqual(len(self.calls), 4)

    def test_pinned_driver_with_synthetic_samples(self):
        self.check_driver("paired", "universal", "TestSQLSecondaryBatch", "ROW50", "late", 576)
        self.check_driver("union-paired", "union", "TestSQLSecondaryUnionBatch", "ROW51", "last", 432)
        self.check_driver("single-paired", "single", "TestSQLSecondarySingleBatch", "SINGLE51", "middle", 432)

    def check_driver(self, mode, trial, test, marker, target, count):
        warmups, samples = [], []

        def output(cmd, tmp, env, required):
            self.assertEqual(cmd[:3], ["taskset", "-c", "7"])
            self.assertEqual(env["GOMAXPROCS"], "1")
            if env[control.MODE] == "verify":
                self.assertEqual(cmd[-1], f"-test.run=^{test}$")
                if trial == "single":
                    expected = "left middle right lateSecond equal empty full mixed partial".split()
                    self.assertEqual(required, [test + "/" + cell for cell in expected])
                warmups.append((cmd[3], len(samples)))
                return ""
            self.assertEqual(env[control.MODE], "measure")
            cell = required[-1].split("/")[1]
            self.assertEqual(cmd[-1], f"-test.run=^{test}$/^{cell}$")
            if len(samples) < count:
                self.assertEqual(cmd[3], "base")
            samples.append(cmd[3])
            cpu = 90 if cell == target and cmd[3] == "trial" else 100
            return f"{marker} {cell} 512 {cpu} 100 512 512\n"

        with (patch.object(control, "builds", return_value={"primary": "base", trial: "trial"}) as builds,
              patch.object(control, "checked_output", side_effect=output),
              patch.object(control.gate, "primary", return_value="head"),
              patch.object(control.gate, "postbuild_ready_samples", return_value=[]),
              patch.object(control.gate, "select_quiet_core", return_value=(7, (23,), {})) as select,
              patch.object(control.gate, "sibling_monitor", return_value=lambda: {}) as monitor,
              patch.object(control.gate, "check_host", return_value={})):
            wins = control.run(Path("unused"), mode, lambda event: None, "head")
        self.assertEqual(wins, [target])
        self.assertEqual([c.kwargs["plan"].candidate for c in builds.call_args_list], [trial, trial])
        self.assertEqual([call.args[2] for call in builds.call_args_list], [True, False])
        self.assertEqual(warmups, [("base", 0), ("base", count), ("trial", count)])
        self.assertEqual(len(samples), count*2)
        self.assertEqual(samples.count("trial"), count//2)
        select.assert_called_once_with(12)
        self.assertEqual(monitor.call_args.args[0], (23,))

    def test_union_isolation(self):
        for name, plan in (("union", control.UNION), ("single", control.SINGLE)):
            receipt = Path(f"recovery-artifacts/sql-secondary-{name}-001/attempt.jsonl")
            self.assertEqual(plan.receipt, receipt)
            with patch.object(Path, "exists", return_value=True), self.assertRaises(FileExistsError) as err:
                control.main(name + "-paired")
            self.assertEqual(err.exception.args, (receipt,))
            with self.assertRaises(ValueError):
                control.parse("ROW50 full 512 100 100 512 512", "full", plan=plan)
            self.check_late_failure(plan)
        with self.assertRaises(ValueError):
            control.parse("ROW51 full 512 100 100 512 512", "full", plan=control.SINGLE)
        self.assertEqual(control.SINGLE.targets, ("left", "middle"))

    def check_late_failure(self, plan):
        calls = []

        def measure(arm, cell):
            calls.append(arm)
            return (106 if len(calls) == 432 else 100, 100, 512, 512)

        with self.assertRaisesRegex(ValueError, "partial control ratio"):
            control.schedule(measure, dict, Mock(), plan=plan)
        self.assertEqual(calls, ["primary"]*432)
        with self.assertRaisesRegex(ValueError, "neither target"):
            control.schedule(lambda arm, cell: (100, 100, 512, 512), dict, Mock(), plan=plan)

    def test_reject_missing_duplicate_or_malformed_samples(self):
        line = "ROW50 full 512 120 130 1024 512\n"
        self.assertEqual(control.parse(line, "full"), (120, 130, 1024, 512))
        for data in ("", line*2, line.replace("full", "early"), line.replace("512", "511"),
                     line.replace("120", "0"), line + "--- SKIP: TestSQLSecondaryBatch\n"):
            with self.assertRaises(ValueError):
                control.parse(data, "full")
