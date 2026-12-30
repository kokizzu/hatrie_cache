import json
from dataclasses import replace
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import fts073_controls as gate


class KeysetControls(unittest.TestCase):
    def test_launch(self):
        import fts259_controls as runner
        with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-") as directory:
            print("cleanup_preview", directory)
            tmp = Path(directory)
            for arm in ("primary", "pair"):
                (tmp / (arm + ".test")).write_text(arm)
            spec = replace(gate.FTS259, receipt=tmp / "controls.jsonl")

            def screen(plan, metadata):
                metadata.update(siblings=[4])
                return 3, "physical-core-peak"

            def sample(commands, cpu, cwd, name):
                self.assertEqual((cpu, cwd), (3, tmp))
                if name.startswith("parts2/") and name.endswith("/pair"):
                    return (90, 400, 40)
                return (100, 500, 50)

            with patch.object(runner, "PLAN", spec), patch.object(gate, "FTS259", spec), \
                    patch.object(runner, "require_fts205", return_value={"status": "finished"}), \
                    patch.object(gate, "primary", return_value="head"), \
                    patch.object(gate, "check_host", return_value={}), \
                    patch.object(gate, "postbuild_ready_samples", return_value=[{}, {}]), \
                    patch.object(gate, "screened_cpu", side_effect=screen), \
                    patch.object(gate, "sibling_monitor", return_value=dict) as monitor, \
                    patch.object(runner.subprocess, "check_output", return_value="go version"), \
                    patch.object(gate.os, "fsync"), patch.object(runner, "measure", side_effect=sample):
                self.assertTrue(runner.run("head", tmp))
                monitor.assert_called_once_with([4], gate.check_host)
                with self.assertRaises(FileExistsError):
                    runner.run("head", tmp)
            for phase in ("controls", "comparison"):
                rows = (tmp / (phase + ".jsonl")).read_text().splitlines()
                metadata = json.loads(rows[0])["metadata"]
                self.assertEqual((metadata["phase"], metadata["cpu"]), (phase, 3))
                self.assertNotEqual(metadata["primary_sha256"], metadata["pair_sha256"])
                self.assertEqual(json.loads(rows[-1])["status"], "finished")
        self.assertFalse(tmp.exists())

    def test_prerequisites(self):
        import fts259_controls as runner
        with patch.object(runner, "require_fts205") as prerequisite, \
                patch.object(gate, "primary", return_value="head"), \
                patch.object(gate, "check_host", side_effect=RuntimeError("busy")) as host:
            prerequisite.return_value = {"status": "incomplete"}
            with self.assertRaisesRegex(RuntimeError, "FTS-205"):
                runner.ready("head")
            prerequisite.return_value = {"status": "rejected"}
            with self.assertRaisesRegex(RuntimeError, "source"):
                runner.ready("changed")
            host.assert_not_called()
            with patch.object(Path, "exists", return_value=False):
                with self.assertRaisesRegex(RuntimeError, "busy"):
                    runner.ready("head")

    def test_measure(self):
        import fts259_controls as runner
        name = "parts2/tiedtrue/page2"
        output = f"BenchmarkFTS259Pages/{name} 10000 100 ns/op 490 B/op 49 allocs/op\nPASS\n"
        with patch.object(runner.subprocess, "check_output", return_value=output) as run:
            sample = runner.measure({"pair": "pair.test"}, 3, Path("/tmp"), name + "/pair")
            self.assertEqual(sample, (100, 490, 49))
            self.assertEqual(run.call_args.args[0], [
                "taskset", "-c", "3", "pair.test", "-test.run=^$",
                "-test.bench=^BenchmarkFTS259Pages$/^parts2$/^tiedtrue$/^page2$",
                "-test.cpu=1", "-test.benchmem", "-test.benchtime=1s", "-test.count=1"])
            with self.assertRaises(ValueError):
                runner.measure({"pair": "pair.test"}, 3, Path("/tmp"), "parts2/tiedtrue/page1/pair")

    def test_limits(self):
        spec = gate.FTS259
        self.assertEqual((len(set(spec.cells)), spec.duration, spec.pairs), (12, "1s", 10))
        a = (100, 500, 50)
        for cell in spec.cells:
            def passes(b):
                return gate.stable([(a, b)] * 10, cell, spec)

            if cell.startswith("parts2/"):
                self.assertTrue(passes((95, 499, 49)))
                self.assertFalse(passes((96, 499, 49)))
                self.assertFalse(passes((94, 500, 49)))
                self.assertFalse(passes((94, 499, 50)))
            else:
                self.assertTrue(passes(a))
                self.assertFalse(passes((101, 499, 49)))
                self.assertFalse(passes((99, 501, 50)))
                self.assertFalse(passes((99, 500, 51)))
        for bad in [(106, 500, 50), (94, 500, 50), (100, 501, 50), (100, 500, 51)]:
            self.assertFalse(gate.stable([(a, bad)] * 10, None, spec))
        self.assertFalse(gate.stable([(a, a)] * 9 + [((106, 500, 50), (106, 500, 50))], None, spec))
        # Each arm stays within 5%, but the ratios span more than 5%.
        b = (104, 500, 50)
        self.assertFalse(gate.stable([(a, b), (b, a)] * 5, None, spec))
        # Distinguish the median of ratios from the ratio of medians.
        for times in ([(100, 96)] * 4 + [(102, 97)] * 2 + [(102, 95)] * 4,
                      [(100, 95)] * 4 + [(100, 96)] * 2 + [(102, 96)] * 4):
            pairs = [((x, 500, 50), (y, 499, 49)) for x, y in times]
            self.assertFalse(gate.stable(pairs, "parts2/tiedtrue/page1", spec))

    def test_schedule(self):
        for reject in (True, False):
            with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-") as tmp:
                print("cleanup_preview", tmp)
                path = Path(tmp) / "controls.jsonl"
                calls = []

                def measure(name):
                    calls.append(name)
                    if reject and len(calls) == 252:
                        return (120, 500, 50)
                    if name.startswith("parts2/") and name.endswith("/pair"):
                        return (95, 490, 49)
                    return (100, 500, 50)

                with patch.object(gate.os, "fsync"):
                    passed = gate.json_schedule(path, measure, dict, {}, gate.FTS259)
                self.assertEqual(passed, not reject)
                self.assertEqual(len(calls), 252 if reject else 516)
                self.assertTrue(all(name.endswith("/primary") for name in calls[:252]))
                self.assertEqual(path.with_name("comparison.jsonl").exists(), not reject)
                records = [json.loads(line) for line in path.read_text().splitlines()]
                self.assertEqual([r["arm"] for r in records if "arm" in r], list("ABBA" * 60))
                self.assertEqual(records[-1]["status"], "rejected" if reject else "finished")
                with self.assertRaises(FileExistsError):
                    gate.json_schedule(path, measure, dict, {}, gate.FTS259)
            self.assertFalse(Path(tmp).exists())
