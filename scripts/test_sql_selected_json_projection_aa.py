from __future__ import annotations

import unittest
from pathlib import Path
from unittest.mock import patch

import sql_selected_json_projection_aa as schedule


WORKLOADS = (
    "selected_batch",
    "all_fields_batch",
    "selected_query",
    "all_fields_query",
)


def benchmark_output(
    *,
    first_ns: int = 1_000,
    second_ns: int = 1_020,
    unstable_first: bool = False,
    resource_change: bool = False,
    missing_last_sample: bool = False,
) -> str:
    lines = []
    for workload_index, workload in enumerate(WORKLOADS):
        for sample_index in range(10):
            if missing_last_sample and workload_index == 3 and sample_index == 9:
                continue
            ns_op = first_ns if sample_index < 5 else second_ns
            if unstable_first and sample_index == 0:
                ns_op *= 2
            bytes_op = 64 + int(resource_change and sample_index == 9)
            lines.append(
                f"BenchmarkSQLSelectedJSONProjection/{workload}"
                f"\t200\t{ns_op} ns/op\t{bytes_op} B/op\t2 allocs/op"
            )
    return "\n".join(lines)


class HostGateTests(unittest.TestCase):
    def test_reads_load1_and_runnable_count(self) -> None:
        self.assertEqual(schedule.parse_loadavg("5.78 7.00 8.00 8/100 1"), (5.78, 8))
        self.assertTrue(schedule.host_gate_eligible((8.0, 8)))
        self.assertFalse(schedule.host_gate_eligible((8.01, 1)))
        self.assertFalse(schedule.host_gate_eligible((1.0, 9)))
        self.assertFalse(schedule.host_gate_eligible((1.0, 1), allowed_cpu_count=31))

    def test_rejects_malformed_loadavg(self) -> None:
        with self.assertRaises(ValueError):
            schedule.parse_loadavg("not-loadavg")


class SampleEvaluationTests(unittest.TestCase):
    def test_accepts_two_stable_five_sample_windows(self) -> None:
        samples = schedule.parse_benchmark_output(benchmark_output())
        result = schedule.evaluate_samples(samples)
        self.assertTrue(result["stable"], result["failures"])
        self.assertEqual(tuple(result["workloads"]), WORKLOADS)
        for workload in result["workloads"].values():
            self.assertEqual(workload["sample_count"], 10)
            self.assertLessEqual(workload["first_window_spread"], 0.05)
            self.assertLessEqual(workload["second_window_spread"], 0.05)
            self.assertLessEqual(workload["window_median_spread"], 0.05)

    def test_rejects_unstable_window(self) -> None:
        samples = schedule.parse_benchmark_output(benchmark_output(unstable_first=True))
        result = schedule.evaluate_samples(samples)
        self.assertFalse(result["stable"])
        self.assertTrue(any("first window" in reason for reason in result["failures"]))

    def test_rejects_between_window_drift(self) -> None:
        samples = schedule.parse_benchmark_output(benchmark_output(second_ns=1_100))
        result = schedule.evaluate_samples(samples)
        self.assertFalse(result["stable"])
        self.assertTrue(any("window median" in reason for reason in result["failures"]))

    def test_rejects_resource_changes(self) -> None:
        samples = schedule.parse_benchmark_output(benchmark_output(resource_change=True))
        result = schedule.evaluate_samples(samples)
        self.assertFalse(result["stable"])
        self.assertTrue(any("resource" in reason for reason in result["failures"]))

    def test_rejects_incomplete_workload_samples(self) -> None:
        with self.assertRaises(ValueError):
            schedule.parse_benchmark_output(benchmark_output(missing_last_sample=True))


class CommandTests(unittest.TestCase):
    def test_builds_the_registered_pinned_runner_command(self) -> None:
        command = schedule.build_runner_command(Path("/repo"))
        self.assertEqual(command[command.index("--mode") + 1], "benchmark")
        self.assertEqual(command[command.index("--package") + 1], "./hat/hatCache")
        self.assertEqual(command[command.index("--bench") + 1], "^BenchmarkSQLSelectedJSONProjection$")
        self.assertEqual(command[command.index("--benchtime") + 1], "2s")
        self.assertEqual(command[command.index("--count") + 1], "10")
        self.assertEqual(command[command.index("--cpu") + 1], "1")
        self.assertEqual(command[command.index("--gomaxprocs") + 1], "1")
        self.assertIn("--pin-one-cpu", command)
        self.assertIn("--verbose", command)

    def test_rejects_overrides_from_the_closed_schedule(self) -> None:
        with patch.dict("os.environ", {"SQL_JSON_BENCH_COUNT": "5"}):
            errors = schedule.fixed_schedule_override_errors()
        self.assertEqual(len(errors), 1)
        self.assertIn("conflicts with preregistered value '10'", errors[0])


if __name__ == "__main__":
    unittest.main()
