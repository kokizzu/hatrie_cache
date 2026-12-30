"""Exercise CP4691 with synthetic measurements only."""
from dataclasses import replace
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import sql_projection_pairs as pair
import sql_single_field


BASE = (100., 400, 5)
WIN = (90., 300, 4)


class ProjectionPairs(unittest.TestCase):
    def test_entry_prerequisites(self):
        with (patch.object(pair, "require_fts205", side_effect=RuntimeError("missing")),
              patch.object(pair, "binaries") as build, self.assertRaisesRegex(RuntimeError, "missing")):
            pair.launch()
        build.assert_not_called()

    def test_receipts(self):
        for outcome in ("finished", "incomplete", "rejected"):
            with self.subTest(outcome=outcome), tempfile.TemporaryDirectory(prefix="hatrie-sql-in-", dir="/tmp") as root:
                path = Path(root) / "results" / "controls.jsonl"
                scratch = []

                def build(tmp, env):
                    scratch.append(tmp)
                    commands = {}
                    for arm in ("primary", "combined"):
                        commands[arm] = tmp / arm
                        commands[arm].write_text(arm)
                    return commands

                def exercise(measure, record):
                    record({"sample": measure("primary", "direct_1_0")})
                    if outcome == "incomplete":
                        raise RuntimeError("host changed")
                    if outcome == "rejected":
                        raise pair.Rejection("control failed")

                def output(cmd, **kwargs):
                    if cmd == ["go", "version"]:
                        return "go version synthetic"
                    self.assertEqual(cmd, [scratch[0] / "primary", *pair.arguments("direct_1_0")])
                    self.assertEqual(kwargs["cwd"], scratch[0])
                    return "BenchmarkSQLScalarProjection/direct_1_0-4 10 100 ns/op 400 B/op 5 allocs/op\n"

                with (patch.object(pair, "PLAN", replace(pair.PLAN, receipt=path)),
                      patch.object(pair, "require_fts205", return_value={"status": "finished"}),
                      patch.object(pair.gate, "primary", return_value="head"),
                      patch.object(pair.gate, "check_host", return_value={}),
                      patch.object(pair, "binaries", side_effect=build),
                      patch.object(pair, "schedule", side_effect=exercise),
                      patch.object(pair.subprocess, "check_output", side_effect=output)):
                    if outcome == "finished":
                        pair.launch()
                    else:
                        with self.assertRaises((RuntimeError, pair.Rejection)):
                            pair.launch()
                    self.assertFalse(scratch[0].exists())
                    rows = [json.loads(line) for line in path.read_text().splitlines()]
                    self.assertEqual(rows[0]["head"], "head")
                    self.assertEqual(rows[1]["sample"], list(BASE))
                    self.assertEqual(rows[-1]["status"], outcome)
                    with self.assertRaises(FileExistsError):
                        pair.launch()
                    self.assertEqual(len(scratch), 1)
                print("cleanup_preview", root)

    def test_cells(self):
        expected = {f"{name}_{n}_{w}" for name in "direct literal field add correlated null empty".split()
                    for n in (1, 2, 16, 256, 1024) for w in (0, 4)}
        self.assertEqual(len(pair.PLAN.cells), 70)
        self.assertEqual(set(pair.PLAN.cells), expected)
        for cell in expected:
            args = pair.arguments(cell)
            self.assertIn(f"-test.bench=^BenchmarkSQLScalarProjection$/^{cell}$", args)
            for arg in ("-test.run=^$", "-test.cpu=4", "-test.benchtime=1s", "-test.benchmem", "-test.count=1"):
                self.assertIn(arg, args)
        with self.assertRaises(ValueError):
            pair.arguments("field_256_.*")

    def test_sample(self):
        name = "field_256_0"
        row = "BenchmarkSQLScalarProjection/field_256_0-4 10 100 ns/op 400 B/op 5 allocs/op\n"
        self.assertEqual(pair.parse(row, name), BASE)
        for bad in ("", row + row, row.replace("-4", ""), row.replace("-4", "-1"),
                    row.replace("256", "16"), row.replace("100 ns", "0 ns"), row.replace("100 ns", "NaN ns")):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                pair.parse(bad, name)

    def test_heap_matrix_matches_schedule(self):
        rows = ["sql76 " + cell.replace("_", " ") + " 100 5" for cell in pair.PLAN.cells]
        for lines in (rows, rows[:-1], rows + rows[:1]):
            with patch.object(sql_single_field, "run", return_value="\n".join(lines)):
                if lines == rows:
                    cells = sql_single_field.sample(Path("synthetic"), {}, "heap")
                    self.assertEqual(len(cells), 70)
                else:
                    with self.assertRaises(ValueError):
                        sql_single_field.sample(Path("synthetic"), {}, "heap")

    def test_controls(self):
        pair.validate([(BASE, (105., 400, 5))] * 10)
        for bad in ([(BASE, BASE)] * 9, [(BASE, BASE)] * 11,
                    [(BASE, BASE)] * 9 + [(BASE, (106., 400, 5))],
                    [(BASE, BASE)] * 9 + [(BASE, (94., 400, 5))],
                    [(BASE, (100., 401, 5))] * 10, [(BASE, (100., 400, 4))] * 10,
                    [(BASE, BASE)] * 5 + [((120., 400, 5), (120., 400, 5))] * 5):
            with self.assertRaises(ValueError):
                pair.validate(bad)

    def test_comparison(self):
        for cell in pair.PLAN.cells:
            target = cell.startswith(("field_", "add_")) and cell.split("_")[1] in ("256", "1024")
            pair.validate([(BASE, WIN if target else BASE)] * 10, cell)
            if target:
                with self.assertRaises(ValueError):
                    pair.validate([(BASE, (90.1, 300, 4))] * 10, cell)
        for bad in ((100.1, 400, 5), (99., 401, 5), (99., 400, 6)):
            with self.assertRaises(ValueError):
                pair.validate([(BASE, bad)] * 10, "direct_1_0")
        with self.assertRaises(ValueError):
            pair.validate([(BASE, WIN)] * 10, "unknown")

    def test_host(self):
        pair.gate.host("7.99 7.99 7.99 8/200 1", 32)
        for text in ("8 0 0 1/200 1", "0 8 0 1/200 1", "0 0 8 1/200 1", "0 0 0 9/200 1"):
            with self.assertRaises(RuntimeError):
                pair.gate.host(text, 32)

    def test_order_and_barrier(self):
        calls = []

        def measure(arm, cell):
            calls.append((arm, cell))
            return BASE if arm == "primary" else WIN

        record = Mock()
        with patch.object(pair, "require_fts205", return_value={"status": "finished"}), patch.object(pair.gate, "check_host"):
            pair.schedule(measure, record)
        self.assertEqual(len(calls), 2800)
        self.assertTrue(all(arm == "primary" for arm, _ in calls[:1400]))
        for i, cell in enumerate(pair.PLAN.cells):
            offset = 1400 + i * 20
            self.assertEqual(calls[offset:offset+20],
                             [(arm, cell) for arm in ("primary", "combined", "combined", "primary") * 5])
        self.assertEqual(record.call_count, 2800)
        for i, cell in enumerate(pair.PLAN.cells):
            block = record.call_args_list[i*20:i*20+20]
            self.assertEqual([call.args[0]["arm"] for call in block], list("ABBA"*5))
            self.assertEqual({call.args[0]["cell"] for call in block}, {cell})

    def test_stop_before_comparison(self):
        measure = Mock(return_value=BASE)
        with patch.object(pair, "require_fts205", side_effect=RuntimeError), self.assertRaises(RuntimeError):
            pair.schedule(measure, Mock())
        measure.assert_not_called()
        with patch.object(pair, "require_fts205", return_value={"status": "incomplete"}), self.assertRaises(RuntimeError):
            pair.schedule(measure, Mock())
        measure.assert_not_called()
        with (patch.object(pair, "require_fts205", return_value={"status": "finished"}),
              patch.object(pair.gate, "check_host", side_effect=RuntimeError), self.assertRaises(RuntimeError)):
            pair.schedule(measure, Mock())
        measure.assert_not_called()
        measure.side_effect = [BASE] * 1399 + [(106., 400, 5)]
        with (patch.object(pair, "require_fts205", return_value={"status": "finished"}),
              patch.object(pair.gate, "check_host"), self.assertRaises(ValueError)):
            pair.schedule(measure, Mock())
        self.assertEqual(measure.call_count, 1400)
