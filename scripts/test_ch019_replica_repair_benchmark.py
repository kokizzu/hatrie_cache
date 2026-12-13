"""Tests the CH-019 host-gated benchmark wrapper without running Go."""

from pathlib import Path
import sys
import unittest
from unittest.mock import Mock

from ch019_replica_repair_benchmark import (
    BENCHMARK,
    BENCHTIME,
    EVIDENCE_DIR,
    SAMPLE_COUNT,
    build_runner_command,
    run_benchmark_if_eligible,
)


class CH019ReplicaRepairBenchmarkTests(unittest.TestCase):
    def test_registered_benchmark_command_uses_cleanup_runner(self) -> None:
        command = build_runner_command(Path("/repo"))

        self.assertEqual(command[0], sys.executable)
        self.assertIn("/repo/scripts/optimization_go_test_runner.py", command[1])
        self.assertEqual(command[command.index("--mode") + 1], "benchmark")
        self.assertEqual(command[command.index("--package") + 1], "./hat/hatReplication")
        self.assertEqual(command[command.index("--bench") + 1], BENCHMARK)
        self.assertEqual(command[command.index("--benchtime") + 1], BENCHTIME)
        self.assertEqual(command[command.index("--count") + 1], str(SAMPLE_COUNT))
        self.assertEqual(command[command.index("--evidence") + 1], EVIDENCE_DIR)

    def test_failed_host_gate_never_invokes_runner(self) -> None:
        runner = Mock()

        result = run_benchmark_if_eligible(
            Path("/repo"),
            "8.01 1 1 1/32 0",
            32,
            runner=runner,
        )

        self.assertEqual(result, 0)
        runner.assert_not_called()

    def test_passing_host_gate_invokes_isolated_runner_once(self) -> None:
        runner = Mock(return_value=Mock(returncode=0))

        result = run_benchmark_if_eligible(
            Path("/repo"),
            "1 2 3 4/32 0",
            32,
            runner=runner,
        )

        self.assertEqual(result, 0)
        runner.assert_called_once()
        self.assertEqual(runner.call_args.kwargs["cwd"], Path("/repo"))
        self.assertFalse(runner.call_args.kwargs["check"])


if __name__ == "__main__":
    unittest.main()
