#!/usr/bin/env python3
"""Test parsing and acceptance gates for the SQL time-partition A/A harness."""

from __future__ import annotations

import unittest
from pathlib import Path

from sql_time_partition_pruning_benchmark import (
    BENCHMARK_NAME,
    BENCHTIME,
    CASE_NAMES,
    ROUND_COUNT,
    _benchmark_command,
    evaluate_control,
    parse_benchmark_output,
)


def benchmark_output(ns_per_op: float = 100.0) -> str:
    lines = []
    for case in CASE_NAMES:
        for round_number in range(ROUND_COUNT):
            arms = ("A", "B") if round_number % 2 == 0 else ("B", "A")
            for arm in arms:
                lines.append(
                    f"{BENCHMARK_NAME}/{case}/r{round_number:02d}/{arm}-1 "
                    f"2000000 {ns_per_op:.2f} ns/op 64 B/op 2 allocs/op"
                )
    return "\n".join(lines) + "\n"


class SQLTimePartitionPruningBenchmarkTests(unittest.TestCase):
    def test_schedule_matches_preregistered_cases_and_rounds(self) -> None:
        self.assertEqual(
            CASE_NAMES,
            (
                "8-selective",
                "16384-first",
                "16384-middle",
                "16384-last",
                "16384-empty",
                "16384-full",
            ),
        )
        self.assertEqual(ROUND_COUNT, 6)
        self.assertEqual(BENCHTIME, "200ms")

    def test_parses_complete_alternating_control_and_passes_exact_resources(self) -> None:
        samples = parse_benchmark_output(benchmark_output())
        result = evaluate_control(samples)

        self.assertEqual(len(samples), len(CASE_NAMES) * ROUND_COUNT * 2)
        self.assertTrue(result.passed, result.failures)
        self.assertEqual(result.failures, ())
        self.assertTrue(all(case.resource_bytes == 64 for case in result.cases))
        self.assertTrue(all(case.resource_allocs == 2 for case in result.cases))

    def test_command_uses_isolated_pinned_single_cpu_runner(self) -> None:
        command = _benchmark_command(Path("/repo"))

        self.assertIn("/repo/scripts/optimization_go_test_runner.py", command)
        for expected in (
            "--mode",
            "benchmark",
            "./hat/hatCache",
            "--pin-one-cpu",
            "--gomaxprocs",
            "1",
            "--benchtime",
            "200ms",
            "--count",
            "1",
        ):
            with self.subTest(expected=expected):
                self.assertIn(expected, command)

    def test_accepts_exact_five_percent_spread(self) -> None:
        lines = []
        for case in CASE_NAMES:
            for round_number in range(ROUND_COUNT):
                value = 105.0 if round_number == 0 else 100.0
                for arm in (("A", "B") if round_number % 2 == 0 else ("B", "A")):
                    lines.append(
                        f"{BENCHMARK_NAME}/{case}/r{round_number:02d}/{arm}-1 "
                        f"2000000 {value:.2f} ns/op 64 B/op 2 allocs/op"
                    )

        result = evaluate_control(parse_benchmark_output("\n".join(lines)))

        self.assertTrue(result.passed, result.failures)

    def test_parser_rejects_duplicate_cells(self) -> None:
        line = f"{BENCHMARK_NAME}/8-selective/r00/A-1 2000000 100.00 ns/op 64 B/op 2 allocs/op\n"
        with self.assertRaisesRegex(ValueError, "duplicate benchmark cell"):
            parse_benchmark_output(line + line)

    def test_rejects_missing_cells(self) -> None:
        output = benchmark_output()
        output = output.replace(
            f"{BENCHMARK_NAME}/8-selective/r00/A-1 2000000 100.00 ns/op 64 B/op 2 allocs/op\n",
            "",
            1,
        )
        samples = parse_benchmark_output(output)
        result = evaluate_control(samples)

        self.assertFalse(result.passed)
        self.assertTrue(any("missing cells" in failure for failure in result.failures))

    def test_rejects_spread_over_five_percent_and_resource_mismatch(self) -> None:
        output = benchmark_output()
        output = output.replace(
            f"{BENCHMARK_NAME}/8-selective/r00/A-1 2000000 100.00 ns/op 64 B/op 2 allocs/op",
            f"{BENCHMARK_NAME}/8-selective/r00/A-1 2000000 106.00 ns/op 80 B/op 3 allocs/op",
            1,
        )
        result = evaluate_control(parse_benchmark_output(output))

        self.assertFalse(result.passed)
        self.assertTrue(any("spread" in failure for failure in result.failures))
        self.assertTrue(any("resource" in failure for failure in result.failures))


if __name__ == "__main__":
    unittest.main(verbosity=2)
