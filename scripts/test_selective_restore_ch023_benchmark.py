#!/usr/bin/env python3
"""Tests for the CH-023 selective-restore benchmark wrapper."""

from __future__ import annotations

import unittest
from pathlib import Path

from selective_restore_ch023_benchmark import (
    BENCHMARK,
    BENCHTIME,
    EVIDENCE_DIR,
    SAMPLE_COUNT,
    build_runner_command,
    inspect_sample,
)


class SelectiveRestoreCH023BenchmarkTests(unittest.TestCase):
    def test_gate_accepts_exact_limit_and_defers_above_limit(self) -> None:
        _, failures = inspect_sample("8 8 8 8/32 100", 32)
        self.assertEqual(failures, ())

        _, failures = inspect_sample("8.01 8 8 8/32 100", 32)
        self.assertIn("load1", failures)

    def test_runner_command_uses_isolated_pinned_benchmark(self) -> None:
        command = build_runner_command(Path("/repo"))
        self.assertIn("/repo/scripts/optimization_go_test_runner.py", command)
        self.assertEqual(command[command.index("--package") + 1], "./hat/hatCache")
        self.assertEqual(command[command.index("--bench") + 1], BENCHMARK)
        self.assertEqual(command[command.index("--benchtime") + 1], BENCHTIME)
        self.assertEqual(command[command.index("--count") + 1], str(SAMPLE_COUNT))
        self.assertIn("--pin-one-cpu", command)
        self.assertEqual(command[command.index("--evidence") + 1], EVIDENCE_DIR)


if __name__ == "__main__":
    unittest.main()
