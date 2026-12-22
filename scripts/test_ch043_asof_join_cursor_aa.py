from __future__ import annotations

import contextlib
import io
import unittest
from unittest import mock

from t_u50_benchmark_gate import HostSample

import ch043_asof_join_cursor_aa as aa


class CH043AsOfJoinCursorAATests(unittest.TestCase):
    def test_defers_without_invoking_runner_when_host_gate_fails(self) -> None:
        sample = HostSample(12.42, 10.43, 9.46, 9, 32)
        output = io.StringIO()
        with (
            mock.patch.object(
                aa,
                "inspect_current_host",
                return_value=(sample, ("load1", "load5", "load15", "runnable")),
            ),
            mock.patch.object(aa.subprocess, "run") as runner,
            contextlib.redirect_stdout(output),
        ):
            self.assertEqual(aa.main(), 0)
        runner.assert_not_called()
        self.assertIn("host_gate=defer", output.getvalue())
        self.assertIn("runner_not_invoked", output.getvalue())

    def test_passed_host_gate_invokes_isolated_paired_runner(self) -> None:
        sample = HostSample(1.0, 2.0, 3.0, 2, 32)
        with (
            mock.patch.object(aa, "inspect_current_host", return_value=(sample, ())),
            mock.patch.object(
                aa.subprocess, "run", return_value=mock.Mock(returncode=0)
            ) as runner,
            contextlib.redirect_stdout(io.StringIO()),
        ):
            self.assertEqual(aa.main(), 0)

        command, kwargs = runner.call_args.args[0], runner.call_args.kwargs
        self.assertIn("scripts/optimization_go_test_runner.py", command[1])
        self.assertEqual(command[command.index("--mode") + 1], "benchmark")
        benchmark_pattern = command[command.index("--bench") + 1]
        self.assertIn("BenchmarkSQLAsofJoin", benchmark_pattern)
        self.assertIn("--pin-one-cpu", command)
        self.assertEqual(command[command.index("--count") + 1], "7")
        self.assertEqual(command[command.index("--gomaxprocs") + 1], "1")
        self.assertEqual(
            kwargs["cwd"], aa.Path(__file__).resolve().parents[1]
        )

    def test_runner_command_has_all_matched_shapes(self) -> None:
        command = aa.build_runner_command(aa.Path("/repo"))
        self.assertEqual(command[command.index("--package") + 1], "./hat/hatSql")
        self.assertEqual(command[command.index("--count") + 1], "7")
        self.assertEqual(command[command.index("--benchtime") + 1], "250ms")
        self.assertEqual(
            command[command.index("--evidence") + 1], aa.BENCHMARK_EVIDENCE
        )
        benchmark_pattern = command[command.index("--bench") + 1]
        self.assertIn("CursorInterleaved", benchmark_pattern)
        self.assertIn("BinarySearchMonotonic", benchmark_pattern)
        self.assertIn("CursorMonotonic", benchmark_pattern)


if __name__ == "__main__":
    unittest.main()
