import hashlib
import json
import re
from dataclasses import replace
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import fts073_controls as gate


class SparseControls(unittest.TestCase):
    protocol = "SPARSE_SPLIT"
    benchmark = "BenchmarkSparseBitsetSnapshot"

    def test_selection_and_limits(self):
        import fts259_controls as runner
        spec = getattr(gate, self.protocol)
        self.assertEqual(spec.benchmark, self.benchmark)
        self.assertEqual((len(set(spec.cells)), spec.pairs, spec.duration, spec.core_intervals),
                         (13, 8, "200ms", 12))
        with patch.object(runner, "PLAN", spec), patch.object(runner.subprocess, "check_output") as run:
            for cell in spec.cells:
                run.return_value = f"{self.benchmark}/{cell} 100 10 ns/op 0 B/op 0 allocs/op\n"
                runner.measure({"split": "split.test"}, 3, Path("/tmp"), cell + "/split")
                self.assertIn("-test.benchtime=200ms", run.call_args.args[0])
                self.assertIn("-test.bench=" + gate.selector(spec, cell), run.call_args.args[0])
            with self.assertRaises(ValueError):
                runner.measure({"split": "split.test"}, 3, Path("/tmp"), "unknown/split")
        a = (100, 68, 2)
        self.assertTrue(gate.stable([(a, a)] * 8, "singleton", spec))
        for b in ((101, 68, 2), (100, 69, 2), (100, 68, 3)):
            self.assertFalse(gate.stable([(a, b)] * 8, "singleton", spec))
        self.assertFalse(gate.stable([(a, a)] * 7 + [(a, (106, 68, 2))], None, spec))

    def test_snapshot_schedule(self):
        import fts259_controls as runner
        with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-") as directory:
            print("cleanup_preview", directory)
            tmp = Path(directory)
            spec = replace(getattr(gate, self.protocol), receipt=tmp / "controls.jsonl")
            suffix = {"HOTFIXED_LOAD": ".fixed.inputs", "HOTXOR_LOAD": ".xor.inputs",
                      "XORRESTORE": ".restore.inputs", "CUCKOORESTORE": ".cuckoo.inputs",
                      "CUCKOO_OWNED": ".owned.inputs", "XOR_OWNED": ".xor-owned.inputs",
                      "BINARY_OWNED": ".binary-owned.inputs", "FIXED_BINARY": ".fixed-binary.inputs"}.get(self.protocol, ".inputs")
            for arm in ("primary", spec.candidate):
                (tmp / (arm + ".test")).write_text(arm)
                (tmp / (arm + suffix)).write_text("".join(f"{cell} 7 deadbeef\n" for cell in spec.cells))
            calls = []

            def screen(plan, metadata):
                metadata.update(siblings=[4])
                return 3, "physical-core-peak"

            def sample(commands, cpu, cwd, name):
                calls.append(name)
                if self.protocol in ("XORRESTORE", "CUCKOORESTORE", "CUCKOO_OWNED", "XOR_OWNED",
                                     "BINARY_OWNED", "FIXED_BINARY"):
                    saving = self.savings.get(name.removesuffix("/trial"), 0)
                    return (95, 34, 3 - saving) if saving else (100, 68, 3)
                if self.protocol in ("HOTFIXED_LOAD", "HOTXOR_LOAD"):
                    if name.endswith("/trial") and self.is_target(name.removesuffix("/trial")):
                        return (95, 34, 1)
                    return (100, 68, 4)
                if name in ("prepare/json/65537/exact/trial", "prepare/json/262144/exact/trial"):
                    return (95, 34, 1)
                if self.protocol == "HOTBYTE_LOAD":
                    return (100, 68, 4)
                if name == "ordinary/pairs":
                    return (95, 68, 2)
                if name.endswith(("/owned", "/borrowed", "/view")):
                    return (100, 34, 1)
                return (100, 68, 2)

            with patch.object(runner, "PLAN", spec), patch.object(gate, self.protocol, spec), \
                    patch.object(runner, "require_fts205") as prerequisite, \
                    patch.object(gate, "primary", return_value="head"), \
                    patch.object(gate, "check_host", return_value={}), \
                    patch.object(gate, "postbuild_ready_samples", return_value=[{}, {}]), \
                    patch.object(gate, "screened_cpu", side_effect=screen), \
                    patch.object(gate, "sibling_monitor", return_value=dict), \
                    patch.object(runner.subprocess, "check_output", return_value="go version"), \
                    patch.object(gate.os, "fsync"), patch.object(runner, "measure", side_effect=sample):
                prerequisite.return_value = {"status": "incomplete"}
                with self.assertRaisesRegex(RuntimeError, "FTS-205"):
                    runner.run("head", tmp)
                self.assertFalse(calls)
                self.assertFalse(spec.receipt.exists())
                prerequisite.return_value = {"status": "finished"}
                with patch.object(gate, "check_host", side_effect=RuntimeError("busy")):
                    with self.assertRaisesRegex(RuntimeError, "busy"):
                        runner.run("head", tmp)
                if self.protocol != "SPARSE_SPLIT":
                    with self.assertRaisesRegex(ValueError, "inputs differ"):
                        runner.run("head", tmp)
                    primary = (tmp / ("primary" + suffix)).read_bytes()
                    digest = hashlib.sha256(primary).hexdigest()
                    key = self.protocol.split("_")[0] + "_INPUTS_SHA256"
                    self.enterContext(patch.object(runner, key, digest))
                    with patch.object(Path, "read_bytes", side_effect=[primary, b"bad"]):
                        with self.assertRaisesRegex(ValueError, "inputs differ"):
                            runner.run("head", tmp)
                with patch.object(runner, "PLAN", replace(spec, cells=spec.cells[::-1])), \
                        patch.object(gate, self.protocol, replace(spec, cells=spec.cells[::-1])):
                    with self.assertRaisesRegex(ValueError, "inputs differ"):
                        runner.run("head", tmp)
                self.assertFalse(calls)
                self.assertTrue(runner.run("head", tmp))
                n = len(spec.cells)
                self.assertEqual(len(calls), 35 * n)
                self.assertTrue(all(name.endswith("/primary") for name in calls[:17 * n]))
                self.assertEqual(sum(name.endswith("/" + spec.candidate) for name in calls), 9 * n)
                for receipt in (spec.receipt, spec.receipt.with_name("comparison.jsonl")):
                    records = [json.loads(line) for line in receipt.read_text().splitlines()]
                    self.assertEqual([r["arm"] for r in records if "arm" in r], list("ABBA" * (4 * n)))
                    self.assertEqual(records[-1]["status"], "finished")
                with self.assertRaises(FileExistsError):
                    runner.run("head", tmp)
        self.assertFalse(tmp.exists())


class RoaringControls(SparseControls):
    protocol = "ROARING_SPLIT"
    benchmark = "BenchmarkRoaringBitmapSnapshot"

    def test_unstable_control_stops_before_candidate(self):
        spec = getattr(gate, self.protocol)
        last = 17 * len(spec.cells)
        self.assertNotEqual(spec.receipt.parent, gate.SPARSE_SPLIT.receipt.parent)
        with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-") as directory:
            print("cleanup_preview", directory)
            path = Path(directory) / "controls.jsonl"
            calls = []

            def sample(name):
                calls.append(name)
                return (110 if len(calls) == last else 100, 68, 2)

            with patch.object(gate.os, "fsync"):
                self.assertFalse(gate.json_schedule(path, sample, dict, {}, spec))
            self.assertEqual(len(calls), last)
            self.assertTrue(all(name.endswith("/primary") for name in calls))
            self.assertFalse(path.with_name("comparison.jsonl").exists())
        self.assertFalse(path.parent.exists())


class HLLControls(RoaringControls):
    protocol = "HLL_OWNED"
    benchmark = "BenchmarkHyperLogLogSnapshot"
    targets = ("p14/populated", "p20/populated")
    count = 51

    def test_either_cpu_median_can_reject(self):
        # In each sequence just one median test sees a slowdown.
        for times in ([(99, 99)] + [(100, 101)] * 4 + [(101, 99)] * 3,
                      [(99, 99)] + [(100, 101)] * 3 + [(101, 101)] * 4):
            pairs = [((x, 68, 2), (y, 34, 1)) for x, y in times]
            self.assertFalse(gate.stable(pairs, self.targets[0], getattr(gate, self.protocol)))

    def test_selection_and_limits(self):
        import fts259_controls as runner
        spec = getattr(gate, self.protocol)
        self.assertEqual((len(set(spec.cells)), spec.pairs, spec.duration, spec.core_intervals),
                         (self.count, 8, "200ms", 12))
        self.assertTrue(set(self.targets).issubset(spec.cells))
        self.assertNotEqual(spec.receipt.parent, gate.ROARING_SPLIT.receipt.parent)
        with patch.object(runner, "PLAN", spec), patch.object(runner.subprocess, "check_output") as run:
            for cell in spec.cells:
                run.return_value = f"{self.benchmark}/{cell} 100 10 ns/op 0 B/op 0 allocs/op\n"
                runner.measure({spec.candidate: spec.candidate + ".test"}, 3, Path("/tmp"), cell + "/" + spec.candidate)
                path = "$/^".join(map(re.escape, cell.split("/")))
                self.assertIn(f"-test.bench=^{self.benchmark}$/^{path}$", run.call_args.args[0])
                strict = cell in self.targets
                a = (100, 68, 2)
                self.assertTrue(gate.stable([(a, (100, 34, 1))] * 8, cell, spec))
                for b in ((100, 68, 1), (100, 34, 2), a):
                    self.assertEqual(gate.stable([(a, b)] * 8, cell, spec), not strict)
                for b in ((101, 34, 1), (100, 69, 1), (100, 34, 3)):
                    self.assertFalse(gate.stable([(a, b)] * 8, cell, spec))

    def test_control_limits(self):
        spec = getattr(gate, self.protocol)
        a = (100, 68, 2)
        b = (104, 68, 2)
        self.assertTrue(gate.stable([(a, b)] * 8, None, spec))
        self.assertFalse(gate.stable([(a, b), (b, a)] * 4, None, spec))
        for other in ((106, 68, 2), (94, 68, 2), (100, 69, 2), (100, 68, 1)):
            self.assertFalse(gate.stable([(a, other)] * 8, None, spec))


class HotFixedControls(RoaringControls):
    protocol = "HOTFIXED_LOAD"
    benchmark = "BenchmarkPopulatedHotFixed"
    target_count = 16

    def is_target(self, cell):
        return cell.startswith("prepare/") and "/string/" not in cell

    def test_selection_and_limits(self):
        import fts259_controls as runner
        spec = gate.HOTFIXED_LOAD
        self.assertEqual(runner.HOTFIXED_INPUTS_SHA256, "8f0e5267e670c61385b9f35294cb4342dfed9cc419272a8655d6aecf13272b10")
        self.assertEqual((spec.package, spec.candidate, spec.test), ("./hat/hatCache", "trial", "TestHotFixedInputs"))
        self.assertEqual(spec.receipt, Path("recovery-artifacts/hot-fixed-001/controls.jsonl"))
        self.check_limits(spec)

    def check_limits(self, spec):
        import fts259_controls as runner
        self.assertEqual((spec.pairs, spec.duration, spec.core_intervals, spec.quiet_core), (8, "200ms", 12, True))
        self.assertEqual(len(set(spec.cells)), 60)
        a = (100, 68, 4)
        targets = 0
        with patch.object(runner, "PLAN", spec), patch.object(runner.subprocess, "check_output") as run:
            for cell in spec.cells:
                run.return_value = f"{self.benchmark}/{cell} 100 10 ns/op 0 B/op 0 allocs/op\n"
                runner.measure({"trial": "trial.test"}, 3, Path("/tmp"), cell + "/trial")
                self.assertIn(f"-test.bench=^{self.benchmark}$/^{cell.replace('/', '$/^')}$", run.call_args.args[0])
                target = self.is_target(cell)
                targets += target
                self.assertTrue(gate.stable([(a, (95, 34, 1))] * 8, cell, spec))
                for b in (a, (96, 34, 1), (95, 68, 1), (95, 34, 2)):
                    self.assertEqual(gate.stable([(a, b)] * 8, cell, spec), not target)
                for b in ((101, 34, 1), (95, 69, 1), (95, 34, 5)):
                    self.assertFalse(gate.stable([(a, b)] * 8, cell, spec))
        self.assertEqual(targets, self.target_count)


class HotXorControls(HotFixedControls):
    protocol = "HOTXOR_LOAD"
    benchmark = "BenchmarkHotXor"
    target_count = 10

    def is_target(self, cell):
        path, _, kind, limit = cell.split("/")
        return path == "prepare" and (kind in ("built", "large") or (kind, limit) == ("empty", "one"))

    def test_selection_and_limits(self):
        import fts259_controls as runner
        spec = gate.HOTXOR_LOAD
        self.assertEqual(runner.HOTXOR_INPUTS_SHA256, "84c3a501b72b44c234affbb0adb832f5fa00fcb175b816a4b9a42c5b334c51ea")
        self.assertEqual((spec.package, spec.candidate, spec.test), ("./hat/hatCache", "trial", "TestHotXorInputs"))
        self.assertEqual(spec.receipt, Path("recovery-artifacts/hot-xor-001/controls.jsonl"))
        self.check_limits(spec)


class XorRestoreControls(RoaringControls):
    protocol = "XORRESTORE"
    savings = {"restore/built": 2, "restore/large": 2, "restore/aligned": 1, "restore/short": 1}

    def test_selection_and_limits(self):
        import fts259_controls as runner
        spec = gate.XORRESTORE
        self.assertEqual(runner.XORRESTORE_INPUTS_SHA256, "947e2f08bc5512b69149949c083cbab85ab8b43f35fdd671c6d92d476881e0bc")
        self.assertEqual((spec.package, spec.candidate, spec.test), ("./hat/hatCache", "trial", "TestXorRestoreInputs"))
        self.assertEqual(spec.receipt, Path("recovery-artifacts/xor-restore-001/controls.jsonl"))
        self.assertEqual((spec.pairs, spec.duration, spec.core_intervals, spec.quiet_core), (8, "200ms", 12, True))
        self.assertEqual(len(set(spec.cells)), 61)
        self.assertTrue(self.savings.keys() <= set(spec.cells))
        self.assertEqual(spec.cells[21:], tuple(c for c in gate.HOTXOR_LOAD.cells if not c.startswith("prepare/")))
        self.check_restore_limits(runner, spec, "BenchmarkXorRestore")

    def check_restore_limits(self, runner, spec, benchmark):
        a = (100, 68, 3)
        with patch.object(runner, "PLAN", spec), patch.object(runner.subprocess, "check_output") as run:
            for cell in spec.cells:
                run.return_value = f"{benchmark}/{cell} 100 10 ns/op 0 B/op 0 allocs/op\n"
                runner.measure({"trial": "trial.test"}, 3, Path("/tmp"), cell + "/trial")
                self.assertIn(f"-test.bench=^{benchmark}$/^{cell.replace('/', '$/^')}$", run.call_args.args[0])
                saving = self.savings.get(cell, 0)
                best = (95, 34, 3 - saving) if saving else a
                self.assertTrue(gate.stable([(a, best)] * 8, cell, spec))
                for bad in ((96 if saving else 101, 34, 1), (best[0], 68 if saving else 69, 1),
                            (best[0], 34, 4 - saving)):
                    self.assertFalse(gate.stable([(a, bad)] * 8, cell, spec))
                missed = (best[0], 34, 4 - saving)
                self.assertFalse(gate.stable([(a, best)] * 7 + [(a, missed)], cell, spec))


class CuckooRestoreControls(XorRestoreControls):
    protocol = "CUCKOORESTORE"
    savings = {"restore/populated": 1, "restore/large": 1, "restore/zero": 1, "restore/short": 1}

    def test_selection_and_limits(self):
        import fts259_controls as runner
        spec = gate.CUCKOORESTORE
        self.assertEqual(runner.CUCKOORESTORE_INPUTS_SHA256, "0169cc36b2de57839f7bd16c38d09ce807ef32eb1224b7a87b012656674ff350")
        self.assertEqual((spec.package, spec.candidate, spec.test), ("./hat/hatCache", "trial", "TestCuckooRestoreInputs"))
        self.assertEqual(spec.receipt, Path("recovery-artifacts/cuckoo-restore-001/controls.jsonl"))
        self.assertEqual((spec.pairs, spec.duration, spec.core_intervals, spec.quiet_core), (8, "200ms", 12, True))
        self.assertEqual(len(set(spec.cells)), 50)
        self.assertTrue(self.savings.keys() <= set(spec.cells))
        self.assertEqual(spec.cells[18:], tuple(c.replace("/built/", "/populated/") for c in gate.XORRESTORE.cells[21:]
                                                if "/staged/" not in c))
        self.check_restore_limits(runner, spec, "BenchmarkCuckooRestore")


class FixedBinaryControls(XorRestoreControls):
    protocol = "FIXED_BINARY"
    savings = dict.fromkeys(("bf", "cms", "hll", "cf", "built", "large"), 1)

    def test_selection_and_limits(self):
        import fts259_controls as runner
        spec = gate.FIXED_BINARY
        self.assertEqual(runner.FIXED_INPUTS_SHA256, "8318ddac7f529f3c7574165a98fbca761ce6bd78b226a466c7d5d5f484b9c57d")
        self.assertEqual((spec.package, spec.candidate, spec.test),
                         ("./hat/hatCache", "trial", "TestFixedBinaryDecodeInputs"))
        self.assertEqual(spec.receipt, Path("recovery-artifacts/fixed-binary-001/controls.jsonl"))
        self.assertEqual((spec.pairs, spec.duration, spec.core_intervals, spec.quiet_core), (8, "200ms", 12, True))
        self.assertEqual(spec.cells, ("bf", "cms", "hll", "cf", "built", "large", "empty", "staged", "control"))
        self.check_restore_limits(runner, spec, "BenchmarkFixedBinaryDecode")


class BinaryByteControls(XorRestoreControls):
    protocol = "BINARY_OWNED"
    savings = {f"v{v}_{n}": 1 for v in (1, 2) for n in (25, 127, 128, 65536)}

    def test_selection_and_limits(self):
        import fts259_controls as runner
        spec = gate.BINARY_OWNED
        self.assertEqual(runner.BINARY_INPUTS_SHA256, "36f01b5b002f3973eda837a0f862f39765b7ebbeb1ef93669039de76cae997e9")
        self.assertEqual((spec.package, spec.candidate, spec.test),
                         ("./hat/hatCache", "trial", "TestSnapshotValueBinaryBytesInputs"))
        self.assertEqual(spec.receipt, Path("recovery-artifacts/binary-owned-001/controls.jsonl"))
        self.assertEqual((spec.pairs, spec.duration, spec.core_intervals, spec.quiet_core), (8, "200ms", 12, True))
        self.assertEqual(spec.cells, tuple(f"v{v}_{n}" for n in (0, 1, 2, 3, 24, 25, 127, 128, 65536) for v in (1, 2)))
        self.check_restore_limits(runner, spec, "BenchmarkSnapshotValueBinaryBytes")


class XorSnapshotControls(XorRestoreControls):
    protocol = "XOR_OWNED"
    savings = {"built": 1, "boundary": 1, "large": 1}

    def test_selection_and_limits(self):
        import fts259_controls as runner
        spec = gate.XOR_OWNED
        self.assertEqual(runner.XOR_INPUTS_SHA256, "7d6ff424df4e0299574a45a0633d1c4540c34efd617f3e42b60bb136423f9912")
        self.assertEqual((spec.package, spec.candidate, spec.test), ("./hat/hatCache", "trial", "TestXorSnapshotInputs"))
        self.assertEqual(spec.receipt, Path("recovery-artifacts/xor-owned-001/controls.jsonl"))
        self.assertEqual((spec.pairs, spec.duration, spec.core_intervals, spec.quiet_core), (8, "200ms", 12, True))
        self.assertEqual(spec.cells, ("empty", "built", "boundary", "large", "staged"))
        self.check_restore_limits(runner, spec, "BenchmarkXorSnapshot")


class CuckooSnapshotControls(XorRestoreControls):
    protocol = "CUCKOO_OWNED"
    savings = {"padded": 1, "dense": 1, "sparse": 1, "large": 1}

    def test_selection_and_limits(self):
        import fts259_controls as runner
        spec = gate.CUCKOO_OWNED
        self.assertEqual(runner.CUCKOO_INPUTS_SHA256, "2975434e4fd15692a5fe8bd74e9223edcc6db94447bce7692a292ee91d33552c")
        self.assertEqual((spec.package, spec.candidate, spec.test), ("./hat/hatCache", "trial", "TestCuckooSnapshotInputs"))
        self.assertEqual(spec.receipt, Path("recovery-artifacts/cuckoo-owned-001/controls.jsonl"))
        self.assertEqual((spec.pairs, spec.duration, spec.core_intervals, spec.quiet_core), (8, "200ms", 12, True))
        self.assertEqual(spec.cells, ("omitted", "zero", "tiny", "padded", "dense", "sparse", "large"))
        self.check_restore_limits(runner, spec, "BenchmarkCuckooSnapshot")


class HotByteControls(RoaringControls):
    protocol = "HOTBYTE_LOAD"
    benchmark = "BenchmarkStreamedHotBytes"

    def test_selection_and_limits(self):
        import fts259_controls as runner
        spec = gate.HOTBYTE_LOAD
        self.assertEqual(runner.HOTBYTE_INPUTS_SHA256, "29eec0b16a4bdaa2ef46e41977f3e8cb77818dac278b012e87e1640526e8f518")
        self.assertEqual((spec.package, spec.candidate, spec.test), ("./hat/hatCache", "trial", "TestHotByteInputs"))
        self.assertEqual(spec.receipt, Path("recovery-artifacts/hot-bytes-001/controls.jsonl"))
        self.assertEqual((spec.pairs, spec.duration, spec.core_intervals, spec.quiet_core), (8, "200ms", 12, True))
        self.assertEqual(len(set(spec.cells)), 48)
        targets = {"prepare/json/65537/exact", "prepare/json/262144/exact"}
        self.assertTrue(targets.issubset(spec.cells))
        a = (100, 68, 4)
        with patch.object(runner, "PLAN", spec), patch.object(runner.subprocess, "check_output") as run:
            for cell in spec.cells:
                run.return_value = f"{self.benchmark}/{cell} 100 10 ns/op 0 B/op 0 allocs/op\n"
                runner.measure({"trial": "trial.test"}, 3, Path("/tmp"), cell + "/trial")
                self.assertIn(f"-test.bench=^{self.benchmark}$/^{cell.replace('/', '$/^')}$", run.call_args.args[0])
                self.assertTrue(gate.stable([(a, (95, 34, 1))] * 8, cell, spec))
                self.assertEqual(gate.stable([(a, a)] * 8, cell, spec), cell not in targets)
                for b in ((101, 34, 1), (95, 69, 1), (95, 34, 5)):
                    self.assertFalse(gate.stable([(a, b)] * 8, cell, spec))
        for target in targets:
            for b in ((96, 34, 1), (95, 68, 1), (95, 34, 2)):
                self.assertFalse(gate.stable([(a, b)] * 8, target, spec))


class Base64Controls(RoaringControls):
    protocol = "BASE64_BUFFER"
    benchmark = "BenchmarkSnapshotBase64"

    def test_selection_and_limits(self):
        import fts259_controls as runner
        spec = gate.BASE64_BUFFER
        cases = ("empty", "small", "padded", "boundary", "cross", "newline", "large", "corrupt", "truncated")
        self.assertEqual(spec.cells, tuple(f"{op}/{case}" for case in cases for op in ("validate", "metadata")))
        self.assertEqual(runner.BASE64_INPUTS_SHA256, "d34fcd12279cb1418e24e202ba4b49c20a9135ceb304688d92cedf2fad4d4b17")
        self.assertEqual((spec.package, spec.candidate, spec.test), ("./hat/hatCache", "trial", "TestSnapshotBase64Inputs"))
        self.assertEqual(spec.receipt, Path("recovery-artifacts/snapshot-base64-001/controls.jsonl"))
        self.assertEqual((spec.pairs, spec.duration, spec.core_intervals, spec.quiet_core), (8, "200ms", 12, True))
        a = (100, 68, 2)
        with patch.object(runner, "PLAN", spec), patch.object(runner.subprocess, "check_output") as run:
            for cell in spec.cells:
                op, case = cell.split("/")
                run.return_value = f"{self.benchmark}/{cell} 100 10 ns/op 0 B/op 0 allocs/op\n"
                runner.measure({"trial": "trial.test"}, 3, Path("/tmp"), cell + "/trial")
                self.assertIn(f"-test.bench=^{self.benchmark}$/^{op}$/^{case}$", run.call_args.args[0])
                self.assertTrue(gate.stable([(a, a)] * 8, cell, spec))
                for b in ((101, 68, 2), (99, 69, 2), (99, 68, 3), (99, 67, 1)):
                    self.assertFalse(gate.stable([(a, b)] * 8, cell, spec))
        for times in ([(99, 99)] + [(100, 101)] * 4 + [(101, 99)] * 3,
                      [(99, 99)] + [(100, 101)] * 3 + [(101, 101)] * 4):
            pairs = [((x, 68, 2), (y, 68, 2)) for x, y in times]
            self.assertFalse(gate.stable(pairs, "metadata/large", spec))


class CountMinRestoreControls(RoaringControls):
    protocol = "CMSROW_PAIRS"
    benchmark = "BenchmarkCountMinRowRestore"

    def test_selection_and_limits(self):
        import fts259_controls as runner
        spec = gate.CMSROW_PAIRS
        self.assertEqual(runner.CMSROW_INPUTS_SHA256, "713b7b80aaa8525d6d670fd05f26507cd3b22d691e0b6150c0c291b363fc9bda")
        self.assertEqual(spec.cells, ("1x1", "2x1", "3x1", "191x1", "192x1", "193x1", "2048x4", "8193x4",
                                      "16777216x1", "4x1", "1024x1", "262144x1", "2097152x1", "zero", "ordinary"))
        self.assertEqual((spec.package, spec.candidate), ("./hat/hatCache", "pairs"))
        self.assertEqual(spec.receipt, Path("recovery-artifacts/cms-row-001/controls.jsonl"))
        self.assertEqual((spec.pairs, spec.duration, spec.core_intervals), (8, "200ms", 12))
        a = (100, 68, 2)
        with patch.object(runner, "PLAN", spec), patch.object(runner.subprocess, "check_output") as run:
            for cell in spec.cells:
                run.return_value = f"{self.benchmark}/{cell} 100 10 ns/op 0 B/op 0 allocs/op\n"
                runner.measure({"pairs": "pairs.test"}, 3, Path("/tmp"), cell + "/pairs")
                self.assertIn(f"-test.bench=^{self.benchmark}$/^{cell}$", run.call_args.args[0])
                self.assertTrue(gate.stable([(a, (95, 68, 2))] * 8, cell, spec))
                self.assertEqual(gate.stable([(a, a)] * 8, cell, spec), cell != "ordinary")
                for b in ((101, 68, 2), (95, 69, 2), (95, 68, 3), (95, 67, 1)):
                    self.assertFalse(gate.stable([(a, b)] * 8, cell, spec))
        self.assertFalse(gate.stable([(a, (96, 68, 2))] * 8, "ordinary", spec))
        self.assertFalse(gate.stable([(a, (106, 68, 2))] * 8, None, spec))


class HLLPayloadControls(HLLControls):
    protocol = "HLLPAYLOAD_VIEW"
    benchmark = "BenchmarkHyperLogLogPayloadDecode"
    targets = tuple(f"p{p}/{state}" for p in range(4, 21)
                    for state in ("lazy", "allocated-zero", "populated")) + ("p14/keys20000",)
    count = 52

    def test_manifest_contract(self):
        import fts259_controls as runner
        spec = gate.HLLPAYLOAD_VIEW
        self.assertEqual(runner.HLLPAYLOAD_INPUTS_SHA256, "a4f5d5a12cfac2e2b568e4d5c0be10c35c778f48abeb23da4f597c9ab04a02f5")
        self.assertEqual((spec.package, spec.candidate), ("./hat/hatDataStructure", "view"))
        self.assertEqual(spec.cells, self.targets)
        self.assertEqual(spec.receipt, Path("recovery-artifacts/hll-payload-001/controls.jsonl"))


class TDigestControls(HLLControls):
    protocol = "TDIGEST_VIEW"
    benchmark = "BenchmarkTDigestPayloadDecode"
    targets = ("0", "1", "4096", "16384")
    count = 4

    def test_manifest_contract(self):
        import fts259_controls as runner
        spec = gate.TDIGEST_VIEW
        self.assertEqual(runner.TDIGEST_INPUTS_SHA256, "2c4d9e7bd83f7bde4a311462b3d200c2ec9cc25bff0de6c1a244a3a3a83fa65c")
        self.assertEqual((spec.package, spec.candidate), ("./hat/hatDataStructure", "view"))
        self.assertEqual(spec.cells, self.targets)
        self.assertEqual(spec.receipt, Path("recovery-artifacts/tdigest-payload-001/controls.jsonl"))


class QuantileControls(HLLControls):
    protocol = "QUANTILE_BORROWED"
    benchmark = "BenchmarkQuantileSketchSize"
    targets = ("compressed", "wide")
    count = 8

    def test_manifest_contract(self):
        import fts259_controls as runner
        self.assertEqual(runner.QUANTILE_INPUTS_SHA256, "af3c8df1419f704f176b545af00aa3a7a539fe85834706f13ce31112fbf08386")
        spec = gate.QUANTILE_BORROWED
        self.assertEqual((spec.package, spec.candidate), ("./hat/hatDataStructure", "borrowed"))
        self.assertEqual(spec.receipt, Path("recovery-artifacts/quantile-size-001/controls.jsonl"))
        self.assertEqual(spec.cells, ("zero", "empty", "restored-empty", "one", "spare", "extremes", "compressed", "wide"))


class BloomControls(HLLControls):
    protocol = "BLOOM_OWNED"
    benchmark = "BenchmarkBloomFilterSnapshot"
    targets = ("large", "large-tail")
    count = 13

    def test_manifest_contract(self):
        import fts259_controls as runner
        self.assertEqual(runner.BLOOM_INPUTS_SHA256, "0f4c72e64979d5ff73218c695cdbdd316310b041bb0542934cc4b60cd9222cc9")
        self.assertNotEqual(gate.BLOOM_OWNED.receipt.parent, gate.HLL_OWNED.receipt.parent)
        self.assertEqual(gate.BLOOM_OWNED.cells, (
            "lazy-max", "allocated-zero", "one-word", "partial", "two-words", "three-words", "four-words",
            "five-words", "before-block", "block", "after-block", "large", "large-tail"))


class CountMinControls(HLLControls):
    protocol = "CMS_OWNED"
    benchmark = "BenchmarkCountMinSketchSnapshot"
    targets = ("2048x4", "8193x4")
    count = 9

    def test_manifest_contract(self):
        import fts259_controls as runner
        self.assertEqual(runner.CMS_INPUTS_SHA256, "bc5258e4c6d8d95eebd750592da65a7bf339192a4d8822ebf961d06d35015cc0")
        spec = gate.CMS_OWNED
        self.assertEqual(spec.package, "./hat/hatCache")
        self.assertEqual(spec.receipt, Path("recovery-artifacts/cms-owned-001/controls.jsonl"))
        self.assertEqual(spec.cells, ("1x1", "2x1", "3x1", "191x1", "192x1", "193x1",
                                      "2048x4", "8193x4", "16777216x1"))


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
