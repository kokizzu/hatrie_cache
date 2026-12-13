from __future__ import annotations

import contextlib
import io
import unittest
from unittest import mock

from t_u50_benchmark_gate import HostSample

import ch037_nested_map_array_join_paired_aa as aa


class CH037NestedMapArrayJoinPairedAATests(unittest.TestCase):
    def test_defers_without_invoking_runner_when_host_gate_fails(self) -> None:
        sample = HostSample(17.44, 11.71, 9.49, 20, 32)
        output = io.StringIO()
        with (
            mock.patch.object(aa, "inspect_current_host", return_value=(sample, ("load1", "load5", "load15", "runnable"))),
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
            mock.patch.object(aa.subprocess, "run", return_value=mock.Mock(returncode=0)) as runner,
            contextlib.redirect_stdout(io.StringIO()),
        ):
            self.assertEqual(aa.main(), 0)

        args, kwargs = runner.call_args
        command = args[0]
        self.assertIn("scripts/optimization_go_test_runner.py", command[1])
        self.assertIn("^TestCH037NestedMapArrayJoinPairedAA$", command)
        self.assertIn("--cpu", command)
        self.assertIn("1", command[command.index("--cpu") + 1])
        self.assertIn("--gomaxprocs", command)
        self.assertIn("--evidence", command)
        self.assertIn("ch037-nested-map-array-join-paired-aa-20261214", command[-1])
        self.assertEqual(kwargs["cwd"], aa.Path(__file__).resolve().parents[1])
        self.assertEqual(kwargs["env"]["HATRIE_CH037_NESTED_MAP_ARRAY_JOIN_PAIRED_AA"], "1")

    def test_runner_command_uses_the_registered_paired_test(self) -> None:
        command = aa.build_runner_command(aa.Path("/repo"))
        self.assertIn("--mode", command)
        self.assertIn("test", command)
        self.assertIn("--run", command)
        self.assertIn("^TestCH037NestedMapArrayJoinPairedAA$", command)
        self.assertIn("--gomaxprocs", command)
        self.assertIn("--evidence", command)


if __name__ == "__main__":
    unittest.main()
