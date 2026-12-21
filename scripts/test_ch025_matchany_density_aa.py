from __future__ import annotations

import contextlib
import io
import os
import subprocess
import unittest
from pathlib import Path
from unittest import mock

import benchmark_ch025_matchany_density_aa as ch025


class CH025MatchAnyDensityAAControllerTests(unittest.TestCase):
    def test_registered_schedule_and_evidence(self) -> None:
        self.assertEqual(ch025.BLOCK_COUNT, 12)
        self.assertEqual(ch025.ARM_CPU_WINDOW_NS, 250_000_000)
        self.assertEqual(
            ch025.EVIDENCE_DIR,
            "recovery-artifacts/ch025-matchany-density-20261222",
        )

    def test_runner_command_is_isolated_and_pinned(self) -> None:
        command = ch025.build_runner_command(Path("/repo"))
        self.assertIn("scripts/optimization_go_test_runner.py", command[1])
        self.assertEqual(command[command.index("--mode") + 1], "test")
        self.assertEqual(command[command.index("--package") + 1], "./hat/hatDataStructure")
        self.assertEqual(
            command[command.index("--run") + 1],
            "^TestCH025MatchAnyDensityAACalibration$",
        )
        self.assertEqual(command[command.index("--cpu") + 1], "1")
        self.assertEqual(command[command.index("--gomaxprocs") + 1], "1")
        self.assertIn("--pin-one-cpu", command)
        self.assertEqual(command[command.index("--evidence") + 1], ch025.EVIDENCE_DIR)

    def test_host_gate_accepts_inclusive_eight_and_requires_32_cpus(self) -> None:
        sample, failures = ch025.inspect_host_gate("8 8 8 8/32 100", 32)
        self.assertEqual(sample.runnable, 8)
        self.assertEqual(failures, ())

        _, failures = ch025.inspect_host_gate("1 9 1 8/32 100", 32)
        self.assertEqual(failures, ("load5",))

        _, failures = ch025.inspect_host_gate("1 1 1 1/32 100", 31)
        self.assertEqual(failures, ("cpus",))

    def test_outer_gate_deferral_does_not_start_runner_or_audit(self) -> None:
        sample = ch025.HostSample(1.0, 9.0, 1.0, 2, 32)
        output = io.StringIO()
        with (
            mock.patch.object(ch025, "inspect_current_host", return_value=(sample, ("load5",))),
            mock.patch.object(ch025.subprocess, "run") as runner,
            mock.patch.object(ch025, "audit_owned_tmp") as audit,
            contextlib.redirect_stdout(output),
        ):
            status, result = ch025.run_control(Path("/repo"))
        self.assertIsNone(status)
        self.assertEqual(result, "")
        runner.assert_not_called()
        audit.assert_not_called()
        self.assertIn("runner_not_invoked", output.getvalue())

    def test_control_pass_requires_runner_receipt_and_clean_temp_audit(self) -> None:
        sample = ch025.HostSample(1.0, 2.0, 3.0, 2, 32)
        result = subprocess.CompletedProcess([], 0, ch025.CONTROL_PASS_MARKER + "\n", "")
        output = io.StringIO()
        with (
            mock.patch.object(ch025, "inspect_current_host", return_value=(sample, ())),
            mock.patch.object(ch025.subprocess, "run", return_value=result) as runner,
            mock.patch.object(ch025, "audit_owned_tmp", return_value=True) as audit,
            contextlib.redirect_stdout(output),
        ):
            status, stdout = ch025.run_control(Path("/repo"))
        self.assertEqual(status, 0)
        runner.assert_called_once()
        audit.assert_called_once()
        self.assertIn(ch025.CONTROL_PASS_MARKER, stdout)
        environment = runner.call_args.kwargs["env"]
        self.assertEqual(environment[ch025.PHASE_ENV], "control")
        self.assertEqual(environment.get(ch025.HOST_CPUS_ENV), "32")
        self.assertNotEqual(environment, os.environ)

    def test_inner_gate_deferral_is_not_reported_as_a_control_pass(self) -> None:
        sample = ch025.HostSample(1.0, 2.0, 3.0, 2, 32)
        result = subprocess.CompletedProcess([], 0, ch025.CONTROL_DEFER_MARKER + "\n", "")
        with (
            mock.patch.object(ch025, "inspect_current_host", return_value=(sample, ())),
            mock.patch.object(ch025.subprocess, "run", return_value=result),
            mock.patch.object(ch025, "audit_owned_tmp", return_value=True),
        ):
            status, stdout = ch025.run_control(Path("/repo"))
        self.assertIsNone(status)
        self.assertIn(ch025.CONTROL_DEFER_MARKER, stdout)

    def test_missing_receipt_or_failed_audit_rejects_control(self) -> None:
        sample = ch025.HostSample(1.0, 2.0, 3.0, 2, 32)
        result = subprocess.CompletedProcess([], 0, "runner returned no receipt\n", "")
        with (
            mock.patch.object(ch025, "inspect_current_host", return_value=(sample, ())),
            mock.patch.object(ch025.subprocess, "run", return_value=result),
            mock.patch.object(ch025, "audit_owned_tmp", return_value=True),
        ):
            status, _ = ch025.run_control(Path("/repo"))
        self.assertEqual(status, 2)

        result = subprocess.CompletedProcess([], 0, ch025.CONTROL_PASS_MARKER + "\n", "")
        with (
            mock.patch.object(ch025, "inspect_current_host", return_value=(sample, ())),
            mock.patch.object(ch025.subprocess, "run", return_value=result),
            mock.patch.object(ch025, "audit_owned_tmp", return_value=False),
        ):
            status, _ = ch025.run_control(Path("/repo"))
        self.assertEqual(status, 2)


if __name__ == "__main__":
    unittest.main()
