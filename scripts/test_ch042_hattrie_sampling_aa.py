"""Test the CH-042 real-cache measurement gate and isolated runner."""

from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
import os
import sys
import unittest
from unittest.mock import patch

from ch042_hattrie_sampling_aa import (
    EVIDENCE_DIR,
    PACKAGE,
    PHASE_ENV,
    TEST_RUN,
    build_runner_command,
    main,
)
from t_u50_benchmark_gate import HostSample


class CH042HatTrieSamplingAATests(unittest.TestCase):
    def test_registered_workload_settings(self) -> None:
        self.assertEqual(PACKAGE, "./hat/hatCache")
        self.assertEqual(TEST_RUN, r"^TestCH042HatTrieTableSampleMeasurement$")
        self.assertEqual(EVIDENCE_DIR, "recovery-artifacts/ch042-hattrie-sampling-20261214")
        self.assertEqual(PHASE_ENV, "HATRIE_CH042_HATTRIE_SAMPLE_PHASE")

    def test_runner_uses_isolated_one_cpu_test_path(self) -> None:
        command = build_runner_command(Path("/repo"))
        self.assertEqual(command[0], sys.executable)
        self.assertIn("/repo/scripts/optimization_go_test_runner.py", command[1])
        self.assertEqual(command[command.index("--mode") + 1], "test")
        self.assertEqual(command[command.index("--package") + 1], PACKAGE)
        self.assertEqual(command[command.index("--run") + 1], TEST_RUN)
        self.assertEqual(command[command.index("--cpu") + 1], "1")
        self.assertEqual(command[command.index("--gomaxprocs") + 1], "1")
        self.assertIn("--pin-one-cpu", command)

    def test_host_deferral_does_not_start_runner(self) -> None:
        sample = HostSample(9.0, 9.0, 9.0, 9, 32)
        output = StringIO()
        with patch(
            "ch042_hattrie_sampling_aa.inspect_current_host",
            return_value=(sample, ("load1", "load5", "load15", "runnable")),
        ), patch("ch042_hattrie_sampling_aa.subprocess.run") as run, redirect_stdout(output):
            result = main(["--phase", "control"])
        self.assertEqual(result, 0)
        self.assertIn("host_gate=defer phase=control", output.getvalue())
        self.assertIn("runner_not_invoked", output.getvalue())
        run.assert_not_called()

    def test_eligible_host_starts_isolated_control_runner(self) -> None:
        self._assert_eligible_phase_starts_runner("control")

    def test_eligible_host_starts_isolated_candidate_runner(self) -> None:
        self._assert_eligible_phase_starts_runner("candidate")

    def test_invalid_phase_is_rejected_before_host_probe(self) -> None:
        error = StringIO()
        with patch("ch042_hattrie_sampling_aa.inspect_current_host") as inspect, redirect_stderr(error):
            with self.assertRaises(SystemExit) as raised:
                main(["--phase", "other"])
        self.assertEqual(raised.exception.code, 2)
        self.assertIn("invalid choice", error.getvalue())
        inspect.assert_not_called()

    def _assert_eligible_phase_starts_runner(self, phase: str) -> None:
        sample = HostSample(1.0, 2.0, 3.0, 2, 32)
        output = StringIO()
        inherited = os.environ.copy()
        inherited.pop(PHASE_ENV, None)
        with patch(
            "ch042_hattrie_sampling_aa.inspect_current_host", return_value=(sample, ())
        ), patch(
            "ch042_hattrie_sampling_aa.subprocess.run",
            return_value=SimpleNamespace(returncode=0),
        ) as run, patch("ch042_hattrie_sampling_aa.os.environ", inherited), redirect_stdout(output):
            result = main(["--phase", phase])
        self.assertEqual(result, 0)
        self.assertIn(f"host_gate=pass phase={phase}", output.getvalue())
        self.assertEqual(run.call_args.args[0][0], sys.executable)
        self.assertEqual(run.call_args.kwargs["env"][PHASE_ENV], phase)
        self.assertNotIn(PHASE_ENV, inherited)


if __name__ == "__main__":
    unittest.main()
