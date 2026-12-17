from __future__ import annotations

import contextlib
import io
import unittest
from pathlib import Path
from unittest import mock

from t_u50_benchmark_gate import HostSample

import ch037_nested_map_array_join_paired_aa_v3 as aa


class CH037NestedMapArrayJoinPairedAAV3Tests(unittest.TestCase):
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

    def test_passed_host_gate_invokes_pinned_fixed_resource_runner(self) -> None:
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
        self.assertIn("^TestCH037NestedMapArrayJoinPairedAAV3$", command)
        self.assertIn("--pin-one-cpu", command)
        self.assertIn("--cpu", command)
        self.assertEqual(command[command.index("--cpu") + 1], "1")
        self.assertIn("--gomaxprocs", command)
        self.assertEqual(command[command.index("--gomaxprocs") + 1], "1")
        self.assertIn("--evidence", command)
        self.assertEqual(command[-1], "recovery-artifacts/ch037-nested-map-array-join-paired-aa-v3-20261217")
        self.assertEqual(kwargs["cwd"], Path(__file__).resolve().parents[1])
        self.assertEqual(kwargs["env"]["HATRIE_CH037_NESTED_MAP_ARRAY_JOIN_PAIRED_AA_V3"], "1")

    def test_runner_command_uses_the_registered_v3_test(self) -> None:
        command = aa.build_runner_command(Path("/repo"))
        self.assertIn("--mode", command)
        self.assertIn("test", command)
        self.assertIn("--run", command)
        self.assertIn("^TestCH037NestedMapArrayJoinPairedAAV3$", command)
        self.assertIn("--pin-one-cpu", command)
        self.assertIn("--gomaxprocs", command)


if __name__ == "__main__":
    unittest.main()
