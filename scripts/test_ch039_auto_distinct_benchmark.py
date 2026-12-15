"""Test the CH-039 benchmark gate and isolated runner settings."""

from pathlib import Path
import sys
import unittest
from unittest import mock

from ch039_auto_distinct_benchmark import (
    BENCHTIME,
    BENCHMARK,
    COUNT,
    EVIDENCE_DIR,
    build_runner_command,
    run_benchmark,
)
from t_u50_benchmark_gate import HostSample


class CH039AutoDistinctBenchmarkTests(unittest.TestCase):
    def test_runner_matches_the_registered_five_sample_benchmark(self) -> None:
        root = Path("/repo")
        command = build_runner_command(root)

        self.assertEqual(command[0], sys.executable)
        self.assertIn(str(root / "scripts/optimization_go_test_runner.py"), command)
        self.assertEqual(command[command.index("--mode") + 1], "benchmark")
        self.assertEqual(command[command.index("--package") + 1], "./hat/hatSql")
        self.assertEqual(command[command.index("--bench") + 1], BENCHMARK)
        self.assertEqual(command[command.index("--benchtime") + 1], BENCHTIME)
        self.assertEqual(command[command.index("--count") + 1], str(COUNT))
        self.assertEqual(command[command.index("--evidence") + 1], EVIDENCE_DIR)
        self.assertNotIn("--pin-one-cpu", command)

    def test_ineligible_host_skips_the_runner(self) -> None:
        sample = HostSample(8.1, 5.0, 4.0, 1, 32)
        with mock.patch("ch039_auto_distinct_benchmark.subprocess.run") as run:
            self.assertEqual(run_benchmark(Path("/repo"), sample, ("load1",)), 0)
        run.assert_not_called()

    def test_eligible_host_runs_the_isolated_benchmark(self) -> None:
        sample = HostSample(5.0, 5.0, 5.0, 2, 32)
        with mock.patch(
            "ch039_auto_distinct_benchmark.subprocess.run",
            return_value=mock.Mock(returncode=7),
        ) as run:
            result = run_benchmark(Path("/repo"), sample, ())

        self.assertEqual(result, 7)
        run.assert_called_once_with(
            build_runner_command(Path("/repo")), cwd=Path("/repo"), check=False
        )


if __name__ == "__main__":
    unittest.main()
