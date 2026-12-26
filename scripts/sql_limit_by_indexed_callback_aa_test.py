#!/usr/bin/env python3
"""Focused checks for the indexed LIMIT BY benchmark schedule parser."""

from __future__ import annotations

import unittest
from unittest import mock

import sql_limit_by_indexed_callback_aa as runner

from sql_limit_by_indexed_callback_aa import (
    compile_command,
    compile_environment,
    parse_benchmark_samples,
    relative_median_drift,
    sample_spreads,
)


def output(label: str, values: tuple[tuple[int, int, int], ...]) -> str:
    lines = []
    for index, (ns, heap, allocations) in enumerate(values):
        lines.append(
            f"BenchmarkSQLLimitByIndexedCallback/{label}\t{40 + index}\t"
            f"{ns} ns/op\t{heap} B/op\t{allocations} allocs/op"
        )
    return "\n".join(lines)


class IndexedCallbackBenchmarkParserTest(unittest.TestCase):
    def test_v3_closed_before_process_check_or_compile(self) -> None:
        with (
            mock.patch.object(runner, "active_sql_test_processes", return_value=[]) as processes,
            mock.patch.object(runner, "existing_evidence", return_value=False),
            mock.patch.object(runner, "run_schedule", return_value=0) as schedule,
        ):
            self.assertEqual(runner.main(), 3)
            processes.assert_not_called()
            schedule.assert_not_called()

    def test_parity_requires_all_three_passes_and_success(self) -> None:
        lines = [f"--- PASS: {name} (0.00s)" for name in runner.PARITY_TESTS]
        with mock.patch.object(runner.subprocess, "run") as run:
            for status, output_lines, expected in (
                (0, lines, True), (1, lines, False),
                (0, lines[1:] + ["--- SKIP: " + runner.PARITY_TESTS[0]], False),
            ):
                run.return_value = mock.Mock(returncode=status, stdout="\n".join(output_lines), stderr="")
                self.assertEqual(runner.verify_parity(runner.ROOT / "hatSql.test", {}), expected)

    def test_missing_streaming_tests_stop_before_controls(self) -> None:
        with (
            mock.patch.object(runner, "gate", return_value=True),
            mock.patch.object(runner.subprocess, "run", return_value=mock.Mock(
                returncode=0, stdout="PASS\n", stderr=""
            )),
            mock.patch.object(runner, "run_arm", return_value=None) as arm,
        ):
            self.assertEqual(runner.run_schedule(), 1)
            arm.assert_not_called()

    def test_compile_uses_bounded_parallelism(self) -> None:
        scratch = "/tmp/hatrie-sql-limit-by-runner-test"
        command = compile_command(scratch + "/hatSql.test")
        environment = compile_environment(scratch)
        self.assertEqual(command[:3], ["go", "test", "-p=2"])
        self.assertEqual(environment["GOMAXPROCS"], "2")
        self.assertEqual(environment["GOCACHE"], scratch + "/gocache")

    def test_accepts_go_label_without_cpu_suffix(self) -> None:
        values = ((100, 1000, 10),) * 5
        samples = parse_benchmark_samples(output("control", values), "control")
        self.assertEqual(samples, [(100.0, 1000.0, 10.0)] * 5)

    def test_accepts_optional_cpu_suffix_and_rejects_neighbor_labels(self) -> None:
        values = ((110, 1200, 12),) * 5
        samples = parse_benchmark_samples(output("candidate-1", values), "candidate")
        self.assertEqual(samples, [(110.0, 1200.0, 12.0)] * 5)
        with self.assertRaisesRegex(ValueError, "got 0 control samples"):
            parse_benchmark_samples(output("control-extra", values), "control")

    def test_reports_spread_for_time_heap_and_allocations(self) -> None:
        samples = [
            (100.0, 1000.0, 10.0),
            (102.0, 1040.0, 11.0),
            (101.0, 1020.0, 10.0),
            (100.0, 1000.0, 10.0),
            (101.0, 1010.0, 10.0),
        ]
        spreads = sample_spreads(samples)
        self.assertAlmostEqual(spreads[0], 0.02)
        self.assertAlmostEqual(spreads[1], 0.04)
        self.assertAlmostEqual(spreads[2], 0.10)

    def test_aa_drift_checks_all_three_medians(self) -> None:
        first = (100.0, 1000.0, 10.0)
        repeat = (104.0, 1020.0, 11.0)
        self.assertAlmostEqual(relative_median_drift(first, repeat), 0.10)


if __name__ == "__main__":
    unittest.main(verbosity=2)
