from __future__ import annotations

import contextlib
import io
import unittest
from pathlib import Path
from unittest import mock

from t_u50_benchmark_gate import HostSample

import tt024_text_index_update_delta_aa as aa


class TT024TextIndexUpdateDeltaAATests(unittest.TestCase):
    def test_schedule_matches_preregistration(self) -> None:
        self.assertEqual(aa.PAIR_COUNT, 8)
        self.assertEqual(aa.UPDATE_COUNT, 524_288)
        self.assertEqual(aa.HOST_LOAD_LIMIT, 8.0)
        self.assertEqual(aa.HOST_RUNNABLE_LIMIT, 8)
        self.assertEqual(aa.HOST_CPU_COUNT, 32)
        self.assertEqual(
            aa.EVIDENCE_DIR,
            "recovery-artifacts/tt024-text-index-update-delta-aa-20261214",
        )

    def test_runner_command_uses_pinned_focused_go_test(self) -> None:
        command = aa.build_runner_command(Path("/repo"), "full")

        self.assertIn("scripts/optimization_go_test_runner.py", command[1])
        self.assertEqual(command[command.index("--mode") + 1], "test")
        self.assertEqual(command[command.index("--package") + 1], "./hat/hatSchema")
        self.assertEqual(
            command[command.index("--run") + 1],
            "^TestTT024TextIndexUpdateDeltaCalibration$",
        )
        self.assertEqual(command[command.index("--cpu") + 1], "1")
        self.assertEqual(command[command.index("--gomaxprocs") + 1], "1")
        self.assertIn("--pin-one-cpu", command)
        self.assertEqual(
            command[command.index("--evidence") + 1], aa.EVIDENCE_DIR
        )

    def test_gate_checks_all_loads_runnable_count_and_cpu_count(self) -> None:
        sample, failures = aa.inspect_host_gate("8 8 8 8/32 100", 32)
        self.assertEqual(sample.runnable, 8)
        self.assertEqual(failures, ())

        _, failures = aa.inspect_host_gate("8.1 1 1 1/32 100", 32)
        self.assertEqual(failures, ("load1",))
        _, failures = aa.inspect_host_gate("1 8.1 1 1/32 100", 32)
        self.assertEqual(failures, ("load5",))
        _, failures = aa.inspect_host_gate("1 1 8.1 1/32 100", 32)
        self.assertEqual(failures, ("load15",))
        _, failures = aa.inspect_host_gate("1 1 1 9/32 100", 32)
        self.assertEqual(failures, ("runnable",))
        _, failures = aa.inspect_host_gate("1 1 1 1/32 100", 16)
        self.assertEqual(failures, ("cpus",))

    def test_failed_control_host_gate_does_not_start_runner(self) -> None:
        sample = HostSample(8.1, 1.0, 1.0, 1, 32)
        output = io.StringIO()
        with (
            mock.patch.object(aa, "inspect_current_host", return_value=(sample, ("load1",))),
            mock.patch.object(aa.subprocess, "run") as runner,
            contextlib.redirect_stdout(output),
        ):
            self.assertEqual(aa.main(), 0)
        self.assertEqual(runner.call_count, 0)
        self.assertIn("host_gate=defer", output.getvalue())
        self.assertIn("runner_not_invoked", output.getvalue())

    def test_full_run_requires_candidate_pass_or_defer_receipt(self) -> None:
        sample = HostSample(1.0, 2.0, 3.0, 2, 32)
        output = io.StringIO()
        with (
            mock.patch.object(aa, "inspect_current_host", return_value=(sample, ())),
            mock.patch.object(
                aa.subprocess,
                "run",
                return_value=mock.Mock(
                    returncode=0,
                    stdout=f"{aa.CONTROL_PASS_MARKER}\n",
                    stderr="",
                ),
            ) as runner,
            mock.patch.object(aa, "audit_owned_tmp", return_value=True) as audit,
            contextlib.redirect_stdout(output),
        ):
            self.assertEqual(aa.main(), 2)
        self.assertEqual(runner.call_count, 1)
        self.assertEqual(audit.call_count, 1)
        self.assertIn("calibration=error", output.getvalue())

    def test_full_run_requires_stable_control_before_candidate_receipt(self) -> None:
        sample = HostSample(1.0, 2.0, 3.0, 2, 32)
        output = io.StringIO()
        with (
            mock.patch.object(
                aa,
                "inspect_current_host",
                return_value=(sample, ()),
            ) as inspect_host,
            mock.patch.object(
                aa.subprocess,
                "run",
                return_value=mock.Mock(
                    returncode=0,
                    stdout=f"{aa.CONTROL_PASS_MARKER}\n{aa.CANDIDATE_PASS_MARKER}\n",
                    stderr="",
                ),
            ) as runner,
            mock.patch.object(aa, "audit_owned_tmp", return_value=True) as audit,
            contextlib.redirect_stdout(output),
        ):
            self.assertEqual(aa.main(), 0)

        self.assertEqual(runner.call_count, 1)
        self.assertEqual(audit.call_count, 1)
        self.assertEqual(inspect_host.call_count, 1)
        environment = runner.call_args.kwargs["env"]
        self.assertEqual(
            environment["HATRIE_TT024_TEXT_INDEX_UPDATE_DELTA_PHASE"], "full"
        )

    def test_internal_candidate_gate_deferral_is_not_a_candidate_result(self) -> None:
        sample = HostSample(1.0, 2.0, 3.0, 2, 32)
        output = io.StringIO()
        with (
            mock.patch.object(aa, "inspect_current_host", return_value=(sample, ())),
            mock.patch.object(
                aa.subprocess,
                "run",
                return_value=mock.Mock(
                    returncode=0,
                    stdout=f"{aa.CONTROL_PASS_MARKER}\n{aa.CANDIDATE_DEFER_MARKER}\n",
                    stderr="",
                ),
            ) as runner,
            mock.patch.object(aa, "audit_owned_tmp", return_value=True) as audit,
            contextlib.redirect_stdout(output),
        ):
            self.assertEqual(aa.main(), 0)

        self.assertEqual(runner.call_count, 1)
        self.assertEqual(audit.call_count, 1)
        self.assertIn("candidate_result=deferred", output.getvalue())

    def test_thread_cpu_schedule_matches_preregistration(self) -> None:
        self.assertEqual(aa.THREAD_CPU_PAIR_COUNT, 8)
        self.assertEqual(aa.THREAD_CPU_UPDATE_COUNT, 131_072)
        self.assertEqual(
            aa.THREAD_CPU_TEST_RUN,
            "^TestTT024TextIndexUpdateDeltaThreadCPUCalibration$",
        )
        self.assertEqual(
            aa.THREAD_CPU_EVIDENCE_DIR,
            "recovery-artifacts/tt024-text-index-update-delta-thread-cpu-20261219",
        )

    def test_thread_cpu_runner_is_pinned_and_selects_new_calibration(self) -> None:
        command = aa.build_thread_cpu_runner_command(Path("/repo"), "full")

        self.assertIn("scripts/optimization_go_test_runner.py", command[1])
        self.assertEqual(command[command.index("--mode") + 1], "test")
        self.assertEqual(command[command.index("--package") + 1], "./hat/hatSchema")
        self.assertEqual(
            command[command.index("--run") + 1], aa.THREAD_CPU_TEST_RUN
        )
        self.assertEqual(command[command.index("--cpu") + 1], "1")
        self.assertEqual(command[command.index("--gomaxprocs") + 1], "1")
        self.assertIn("--pin-one-cpu", command)
        self.assertEqual(
            command[command.index("--evidence") + 1], aa.THREAD_CPU_EVIDENCE_DIR
        )

    def test_thread_cpu_cli_selects_thread_cpu_controller(self) -> None:
        with mock.patch.object(aa, "main_thread_cpu", return_value=0) as run:
            self.assertEqual(aa.main_cli(["--thread-cpu"]), 0)
        run.assert_called_once_with()

    def test_thread_cpu_outer_host_gate_defers_before_runner(self) -> None:
        sample = HostSample(8.1, 1.0, 1.0, 1, 32)
        output = io.StringIO()
        with (
            mock.patch.object(
                aa, "inspect_current_host", return_value=(sample, ("load1",))
            ),
            mock.patch.object(aa.subprocess, "run") as runner,
            contextlib.redirect_stdout(output),
        ):
            self.assertEqual(aa.main_thread_cpu(), 0)
        runner.assert_not_called()
        self.assertIn("thread_cpu_host_gate=defer", output.getvalue())
        self.assertIn("runner_not_invoked", output.getvalue())

    def test_thread_cpu_success_requires_both_receipts_and_audits(self) -> None:
        sample = HostSample(1.0, 2.0, 3.0, 2, 32)
        output = io.StringIO()
        run_output = (
            f"{aa.THREAD_CPU_CONTROL_PASS_MARKER}\n"
            f"{aa.THREAD_CPU_CANDIDATE_PASS_MARKER}\n"
        )
        with (
            mock.patch.object(
                aa, "inspect_current_host", return_value=(sample, ())
            ),
            mock.patch.object(
                aa.subprocess,
                "run",
                return_value=mock.Mock(returncode=0, stdout=run_output, stderr=""),
            ) as runner,
            mock.patch.object(aa, "audit_owned_tmp", return_value=True) as audit,
            contextlib.redirect_stdout(output),
        ):
            self.assertEqual(aa.main_thread_cpu(), 0)
        runner.assert_called_once()
        audit.assert_called_once_with(aa.Path(aa.__file__).resolve().parents[1])
        self.assertEqual(
            runner.call_args.kwargs["env"][aa.THREAD_CPU_PHASE_ENV], "full"
        )

    def test_thread_cpu_runner_must_pass_owned_temp_audit(self) -> None:
        sample = HostSample(1.0, 2.0, 3.0, 2, 32)
        output = io.StringIO()
        run_output = (
            f"{aa.THREAD_CPU_CONTROL_PASS_MARKER}\n"
            f"{aa.THREAD_CPU_CANDIDATE_PASS_MARKER}\n"
        )
        with (
            mock.patch.object(
                aa, "inspect_current_host", return_value=(sample, ())
            ),
            mock.patch.object(
                aa.subprocess,
                "run",
                return_value=mock.Mock(returncode=0, stdout=run_output, stderr=""),
            ) as runner,
            mock.patch.object(aa, "audit_owned_tmp", return_value=False) as audit,
            contextlib.redirect_stdout(output),
        ):
            self.assertEqual(aa.main_thread_cpu(), 2)
        runner.assert_called_once()
        audit.assert_called_once_with(aa.Path(aa.__file__).resolve().parents[1])


if __name__ == "__main__":
    unittest.main(verbosity=2)
