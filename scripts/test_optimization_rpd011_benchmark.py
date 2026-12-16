import json
import tempfile
import unittest
from pathlib import Path

from optimization_rpd011_benchmark import (
    build_runner_command,
    evaluate_host_gate,
    main,
    parse_samples,
    resolve_schedule,
    summarize_cell,
    write_json_atomic,
)


class ScheduleTests(unittest.TestCase):
    def test_schedule_002_uses_long_samples_and_durable_evidence(self):
        schedule = resolve_schedule("002")

        self.assertEqual(schedule.benchtime, "1s")
        self.assertEqual(schedule.samples_per_group, 8)
        self.assertEqual(schedule.total_samples, 16)
        self.assertEqual(
            str(schedule.evidence_directory),
            "recovery-artifacts/rpd011-remote-part-cache-aa-20261217",
        )
        self.assertEqual(schedule.receipt_name, "aa-schedule-002.json")

    def test_schedule_001_is_closed(self):
        with self.assertRaisesRegex(ValueError, "schedule 001 is closed"):
            resolve_schedule("001")

    def test_default_entrypoint_refuses_closed_schedule_001(self):
        from contextlib import redirect_stdout
        from io import StringIO

        output = StringIO()
        with redirect_stdout(output):
            self.assertEqual(main([]), 2)
        self.assertIn("schedule_closed", output.getvalue())

    def test_runner_command_uses_schedule_and_durable_evidence(self):
        schedule = resolve_schedule("002")
        command = build_runner_command(
            Path("/repo/scripts/optimization_go_test_runner.py"),
            schedule,
        )

        self.assertEqual(command[command.index("--benchtime") + 1], "1s")
        self.assertEqual(command[command.index("--count") + 1], "16")
        self.assertEqual(
            command[command.index("--evidence") + 1],
            "recovery-artifacts/rpd011-remote-part-cache-aa-20261217",
        )
        self.assertNotIn("/tmp/hatrie-rpd011-bench.test/evidence", command)

    def test_schedule_receipt_is_no_replace_and_leaves_no_temp_file(self):
        with tempfile.TemporaryDirectory(prefix="hatrie-rpd011-harness-test.") as scratch:
            receipt = Path(scratch) / "aa-schedule-002.json"
            write_json_atomic(receipt, {"status": "started"})

            self.assertEqual(json.loads(receipt.read_text()), {"status": "started"})
            with self.assertRaises(FileExistsError):
                write_json_atomic(receipt, {"status": "retry"})

            write_json_atomic(receipt, {"status": "complete"}, replace=True)
            self.assertEqual(json.loads(receipt.read_text()), {"status": "complete"})
            self.assertEqual([path.name for path in Path(scratch).iterdir()], [receipt.name])


class HostGateTests(unittest.TestCase):
    def test_accepts_registered_32_cpu_gate(self):
        result = evaluate_host_gate("7.91 7.42 7.00 8/100 55", 32, 32)
        self.assertTrue(result["eligible"])

    def test_rejects_each_load_average_above_limit(self):
        for loadavg in (
            "8.01 7.00 7.00 1/100 55",
            "7.00 8.01 7.00 1/100 55",
            "7.00 7.00 8.01 1/100 55",
        ):
            with self.subTest(loadavg=loadavg):
                self.assertFalse(evaluate_host_gate(loadavg, 32, 32)["eligible"])

    def test_rejects_excess_runnable_tasks_and_wrong_cpu_count(self):
        self.assertFalse(evaluate_host_gate("1 1 1 9/100 55", 32, 32)["eligible"])
        self.assertFalse(evaluate_host_gate("1 1 1 1/100 55", 32, 31)["eligible"])


class SampleParsingTests(unittest.TestCase):
    def test_parses_go_benchmark_subtest_rows(self):
        output = """\
BenchmarkRemotePartCacheRPD011MultiVictimEviction/victims=16-1 1000 2048.5 ns/op 131200 B/op 4 allocs/op
BenchmarkRemotePartCacheRPD011MultiVictimEviction/victims=64-1 100 12000 ns/op 524400 B/op 4 allocs/op
"""
        parsed = parse_samples(output)
        self.assertEqual(parsed[16][0]["ns_per_op"], 2048.5)
        self.assertEqual(parsed[16][0]["bytes_per_op"], 131200.0)
        self.assertEqual(parsed[64][0]["allocs_per_op"], 4.0)
        self.assertEqual(parsed[1], [])

    def test_stable_pair_of_eight_sample_groups_passes(self):
        values = [100.0, 101.0, 102.0, 103.0, 104.0, 101.0, 102.0, 103.0]
        values += [101.0, 102.0, 103.0, 104.0, 105.0, 102.0, 103.0, 104.0]
        samples = [
            {"ns_per_op": value, "bytes_per_op": 16.0, "allocs_per_op": 2.0}
            for value in values
        ]
        self.assertTrue(summarize_cell(samples)["stable"])

    def test_unstable_spread_and_resource_difference_fail(self):
        values = [100.0, 101.0, 102.0, 103.0, 104.0, 105.0, 106.0, 107.0]
        values += [100.0, 101.0, 102.0, 103.0, 104.0, 105.0, 106.0, 107.0]
        samples = [
            {"ns_per_op": value, "bytes_per_op": 16.0, "allocs_per_op": 2.0}
            for value in values
        ]
        samples[-1]["bytes_per_op"] = 24.0
        result = summarize_cell(samples)
        self.assertFalse(result["stable"])
        self.assertGreater(len(result["issues"]), 1)


if __name__ == "__main__":
    unittest.main()
