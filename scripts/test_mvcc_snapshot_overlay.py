import hashlib
import unittest
from unittest.mock import patch

import mvcc_snapshot_overlay as runner


class SnapshotOverlayTests(unittest.TestCase):
    def test_cp4212_source(self):
        source = runner.SOURCE.read_bytes()
        candidate = runner.reconstruct(source)
        self.assertEqual(hashlib.sha256(candidate).hexdigest(),
                         "9bd152f4803758e93b921744d80a91545e4d312095dde2d602e126bed1f46aa0")
        with self.assertRaisesRegex(ValueError, "baseline"):
            runner.reconstruct(source + b" ")

    def test_busy_host_before_setup(self):
        with patch.object(runner, "check_host", side_effect=RuntimeError("busy")), \
                patch.object(runner.tempfile, "TemporaryDirectory") as tmp:
            with self.assertRaisesRegex(RuntimeError, "busy"):
                runner.run("benchmark")
            tmp.assert_not_called()

    def test_missing_case_fails(self):
        with self.assertRaisesRegex(ValueError, "missing"):
            runner.check_tests("PASS")

    def test_exact_sample_count(self):
        output = "".join(f"BenchmarkTypedTable{name}-32 1000 280000 ns/op 400000 B/op 3700 allocs/op\n"
                         for name in runner.BENCHMARKS for _ in range(5))
        runner.check_benchmarks(output)
        for altered in (output.split("\n", 1)[1], output + output, output.replace(" 1000 ", " 10 ")):
            with self.assertRaises(ValueError):
                runner.check_benchmarks(altered)
