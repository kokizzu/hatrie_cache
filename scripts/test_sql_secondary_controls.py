import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import sql_secondary_controls as control


class SecondaryControls(unittest.TestCase):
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
        self.assertEqual(list(control.CELLS), cells)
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
            first = root / "controls.jsonl"
            with (patch.object(control, "RECEIPT", receipt),
                  patch.object(control.gate, "FTS205", Mock(receipt=first)),
                  patch.object(control.gate, "primary", return_value="head"),
                  patch.object(control.gate, "check_host", side_effect=RuntimeError("busy")),
                  patch.object(control, "run") as run):
                with self.assertRaisesRegex(RuntimeError, "first"):
                    control.main("paired")
                self.assertFalse(receipt.exists())
                first.write_text('{"status":"finished","stable":{"large":true}}\n')
                with self.assertRaises(FileNotFoundError):
                    control.main("paired")
                (root / "comparison.jsonl").write_text('{"status":"rejected"}\n')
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
        warmups, samples = [], []

        def output(cmd, tmp, env, required):
            self.assertEqual(cmd[:3], ["taskset", "-c", "7"])
            self.assertEqual(env["GOMAXPROCS"], "1")
            if env[control.MODE] == "verify":
                warmups.append((cmd[3], len(samples)))
                return ""
            self.assertEqual(env[control.MODE], "measure")
            cell = required[-1].split("/")[1]
            self.assertEqual(cmd[-1], f"-test.run=^TestSQLSecondaryBatch$/^{cell}$")
            samples.append(cmd[3])
            cpu = 85 if cell == "late" and cmd[3] == "trial" else 100
            return f"ROW50 {cell} 512 {cpu} 100 512 512\n"

        with (patch.object(control, "builds", return_value={"primary": "base", "universal": "trial"}) as builds,
              patch.object(control, "checked_output", side_effect=output),
              patch.object(control.gate, "primary", return_value="head"),
              patch.object(control.gate, "postbuild_ready_samples", return_value=[]),
              patch.object(control.gate, "select_quiet_core", return_value=(7, (23,), {})) as select,
              patch.object(control.gate, "sibling_monitor", return_value=lambda: {}) as monitor,
              patch.object(control.gate, "check_host", return_value={})):
            wins = control.run(Path("unused"), "paired", lambda event: None, "head")
        self.assertEqual(wins, ["late"])
        self.assertEqual([call.args[2] for call in builds.call_args_list], [True, False])
        self.assertEqual(warmups, [("base", 0), ("base", 576), ("trial", 576)])
        self.assertEqual(samples.count("trial"), 288)
        select.assert_called_once_with(12)
        self.assertEqual(monitor.call_args.args[0], (23,))

    def test_reject_missing_duplicate_or_malformed_samples(self):
        line = "ROW50 full 512 120 130 1024 512\n"
        self.assertEqual(control.parse(line, "full"), (120, 130, 1024, 512))
        for data in ("", line*2, line.replace("full", "early"), line.replace("512", "511"),
                     line.replace("120", "0"), line + "--- SKIP: TestSQLSecondaryBatch\n"):
            with self.assertRaises(ValueError):
                control.parse(data, "full")
