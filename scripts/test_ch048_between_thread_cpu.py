from __future__ import annotations

import contextlib
import io
import os
import subprocess
import unittest
from pathlib import Path
from unittest import mock

import benchmark_ch048_thread_cpu as ch048


class CH048ThreadCPUControllerTests(unittest.TestCase):
    def test_schedule_002_closed_before_host_or_runner(self) -> None:
        with mock.patch.object(ch048, "run_phase", return_value=(None, "")) as phase:
            self.assertEqual(ch048.main(), 3)
            phase.assert_not_called()

    def test_registered_workload_and_phase_constants(self) -> None:
        self.assertEqual(ch048.PAIR_COUNT, 8)
        self.assertEqual(ch048.QUERY_COUNTS, {256: 4096, 4096: 256})
        self.assertEqual(ch048.PHASE_ENV, "HATRIE_CH048_DYNAMIC_BETWEEN_THREAD_CPU_PHASE")
        self.assertEqual(
            ch048.EVIDENCE_DIR,
            "recovery-artifacts/ch048-dynamic-numeric-between-thread-cpu-20261221",
        )

    def test_runner_command_is_isolated_pinned_and_selects_calibration(self) -> None:
        command = ch048.build_runner_command(Path("/repo"), "full")
        self.assertIn("scripts/optimization_go_test_runner.py", command[1])
        self.assertEqual(command[command.index("--mode") + 1], "test")
        self.assertEqual(command[command.index("--package") + 1], "./hat/hatSql")
        self.assertEqual(
            command[command.index("--run") + 1],
            "^TestCH048DynamicBetweenThreadCPUCalibration$",
        )
        self.assertEqual(command[command.index("--cpu") + 1], "1")
        self.assertEqual(command[command.index("--gomaxprocs") + 1], "1")
        self.assertIn("--pin-one-cpu", command)
        self.assertEqual(command[command.index("--evidence") + 1], ch048.EVIDENCE_DIR)

    def test_host_gate_accepts_inclusive_8_8_and_reports_each_failure(self) -> None:
        sample, failures = ch048.inspect_host_gate("8 8 8 8/32 100", 32)
        self.assertEqual(sample.runnable, 8)
        self.assertEqual(failures, ())

        _, failures = ch048.inspect_host_gate("1 9 1 9/32 100", 32)
        self.assertEqual(failures, ("load5", "runnable"))

    def test_outer_host_gate_deferral_does_not_start_runner_or_audit(self) -> None:
        sample = ch048.HostSample(8.1, 1.0, 1.0, 1, 32)
        output = io.StringIO()
        with (
            mock.patch.object(ch048, "inspect_current_host", return_value=(sample, ("load1",))),
            mock.patch.object(ch048.subprocess, "run") as runner,
            mock.patch.object(ch048, "audit_owned_tmp") as audit,
            contextlib.redirect_stdout(output),
        ):
            status, stdout = ch048.run_phase(Path("/repo"), "full")
        self.assertIsNone(status)
        self.assertEqual(stdout, "")
        runner.assert_not_called()
        audit.assert_not_called()
        self.assertIn("runner_not_invoked", output.getvalue())

    def test_single_runner_requires_control_and_candidate_receipts(self) -> None:
        sample = ch048.HostSample(1.0, 2.0, 3.0, 2, 32)
        result = subprocess.CompletedProcess(
            [], 0, "CH048_THREAD_CPU_CONTROL=PASS\nCH048_THREAD_CPU_CANDIDATE=PASS\n", ""
        )
        output = io.StringIO()
        with (
            mock.patch.object(ch048, "inspect_current_host", return_value=(sample, ())),
            mock.patch.object(ch048.subprocess, "run", return_value=result) as runner,
            mock.patch.object(ch048, "audit_owned_tmp", return_value=True) as audit,
            contextlib.redirect_stdout(output),
        ):
            status = ch048.evaluate_calibration()
        self.assertEqual(status, 0)
        self.assertEqual(runner.call_count, 1)
        self.assertEqual(audit.call_count, 1)
        self.assertIn("CH048_THREAD_CPU_CANDIDATE=PASS", output.getvalue())
        environment = runner.call_args.kwargs["env"]
        self.assertEqual(environment[ch048.PHASE_ENV], "full")
        self.assertNotEqual(environment, os.environ)

    def test_failed_control_process_cannot_report_candidate_pass(self) -> None:
        sample = ch048.HostSample(1.0, 2.0, 3.0, 2, 32)
        failed_control = subprocess.CompletedProcess([], 1, "control rejected\n", "")
        output = io.StringIO()
        with (
            mock.patch.object(ch048, "inspect_current_host", return_value=(sample, ())),
            mock.patch.object(ch048.subprocess, "run", return_value=failed_control) as runner,
            mock.patch.object(ch048, "audit_owned_tmp", return_value=True) as audit,
            contextlib.redirect_stdout(output),
        ):
            status = ch048.evaluate_calibration()
        self.assertEqual(status, 1)
        runner.assert_called_once()
        audit.assert_called_once()
        self.assertNotIn("candidate", output.getvalue())

    def test_inner_control_deferral_stops_before_candidate(self) -> None:
        sample = ch048.HostSample(1.0, 2.0, 3.0, 2, 32)
        deferred_control = subprocess.CompletedProcess([], 0, "CH048_THREAD_CPU_CONTROL=DEFER\n", "")
        output = io.StringIO()
        with (
            mock.patch.object(ch048, "inspect_current_host", return_value=(sample, ())),
            mock.patch.object(ch048.subprocess, "run", return_value=deferred_control) as runner,
            mock.patch.object(ch048, "audit_owned_tmp", return_value=True) as audit,
            contextlib.redirect_stdout(output),
        ):
            status = ch048.evaluate_calibration()
        self.assertEqual(status, 0)
        runner.assert_called_once()
        audit.assert_called_once()
        self.assertIn("control_result=deferred", output.getvalue())

    def test_inner_candidate_deferral_follows_stable_control(self) -> None:
        sample = ch048.HostSample(1.0, 2.0, 3.0, 2, 32)
        result = subprocess.CompletedProcess(
            [], 0, "CH048_THREAD_CPU_CONTROL=PASS\nCH048_THREAD_CPU_CANDIDATE=DEFER\n", ""
        )
        output = io.StringIO()
        with (
            mock.patch.object(ch048, "inspect_current_host", return_value=(sample, ())),
            mock.patch.object(ch048.subprocess, "run", return_value=result) as runner,
            mock.patch.object(ch048, "audit_owned_tmp", return_value=True) as audit,
            contextlib.redirect_stdout(output),
        ):
            status = ch048.evaluate_calibration()
        self.assertEqual(status, 0)
        runner.assert_called_once()
        audit.assert_called_once()
        self.assertIn("candidate_result=deferred", output.getvalue())

    def test_owned_temp_audit_failure_rejects_phase(self) -> None:
        sample = ch048.HostSample(1.0, 2.0, 3.0, 2, 32)
        result = subprocess.CompletedProcess([], 0, "CH048_THREAD_CPU_CONTROL=PASS\n", "")
        with (
            mock.patch.object(ch048, "inspect_current_host", return_value=(sample, ())),
            mock.patch.object(ch048.subprocess, "run", return_value=result),
            mock.patch.object(ch048, "audit_owned_tmp", return_value=False),
        ):
            status, _ = ch048.run_phase(Path("/repo"), "full")
        self.assertEqual(status, 2)


if __name__ == "__main__":
    unittest.main()
