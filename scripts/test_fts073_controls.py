import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

import fts073_controls as gate


class Controls(unittest.TestCase):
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
