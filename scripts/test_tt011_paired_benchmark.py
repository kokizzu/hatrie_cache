from __future__ import annotations

import unittest
from pathlib import Path
from unittest import mock

import tt011_restore_paired_benchmark as paired
from tt011_restore_paired_benchmark import (
    BENCHMARKS,
    BENCHTIME,
    Measurement,
    build_pair_schedule,
    build_runner_command,
    build_warmup_command,
    evaluate_aa_calibration,
    parse_benchmark_output,
    warm_workspaces,
)


class TT011PairedBenchmarkTests(unittest.TestCase):
    def test_retired_metadata_scan_stops_before_host_inspection(self) -> None:
        for mode in ("aa", "compare"):
            with (
                self.subTest(mode=mode),
                mock.patch("sys.argv", ["runner", "--mode", mode]),
                mock.patch.object(paired, "inspect_current_host", side_effect=OSError()) as host,
            ):
                self.assertEqual(paired.main(), 3)
                host.assert_not_called()

    def test_pair_schedule_alternates_arm_order_for_each_workload(self) -> None:
        schedule = build_pair_schedule(2)

        self.assertEqual(
            [
                (1, "default", "baseline"),
                (1, "default", "candidate"),
                (1, "point-in-time", "baseline"),
                (1, "point-in-time", "candidate"),
                (2, "default", "candidate"),
                (2, "default", "baseline"),
                (2, "point-in-time", "candidate"),
                (2, "point-in-time", "baseline"),
            ],
            schedule,
        )

    def test_runner_command_uses_long_single_sample_with_same_cpu_setting(self) -> None:
        command = build_runner_command(BENCHMARKS[0][1])

        self.assertEqual(command[0:2], ["go", "test"])
        self.assertIn("-run", command)
        self.assertEqual(command[command.index("-bench") + 1], BENCHMARKS[0][1])
        self.assertIn("-benchmem", command)
        self.assertIn(f"-benchtime={BENCHTIME}", command)
        self.assertIn("-count=1", command)
        self.assertIn("-cpu=1", command)

    def test_warmup_command_builds_test_binary_without_running_benchmarks(self) -> None:
        command = build_warmup_command()

        self.assertIn("-run", command)
        self.assertEqual(command[command.index("-run") + 1], "^$")
        self.assertIn("-bench", command)
        self.assertEqual(command[command.index("-bench") + 1], "^$")
        self.assertNotIn(f"-benchtime={BENCHTIME}", command)
        self.assertIn("-cpu=1", command)

    def test_warmup_compiles_both_workspaces_before_measurement(self) -> None:
        with mock.patch(
            "tt011_restore_paired_benchmark.subprocess.run",
            return_value=mock.Mock(returncode=0, stdout="", stderr=""),
        ) as run:
            warm_workspaces(
                {"baseline": Path("/baseline"), "candidate": Path("/candidate")},
                Path("/private"),
            )

        self.assertEqual(run.call_count, 2)
        self.assertEqual([call.kwargs["cwd"] for call in run.call_args_list], [Path("/baseline"), Path("/candidate")])

    def test_cpu_selection_does_not_pin_parent_before_final_host_gate(self) -> None:
        with (
            mock.patch.object(paired.os, "sched_getaffinity", return_value={3, 7}),
            mock.patch.object(paired, "read_proc_stat_cpu_times", side_effect=[{}, {}]),
            mock.patch.object(paired, "select_least_busy_cpu", return_value=(7, "sample")),
            mock.patch.object(paired.time, "sleep"),
            mock.patch.object(paired.os, "sched_setaffinity") as set_affinity,
        ):
            cpu, method = paired.pin_to_least_busy_cpu()

        self.assertEqual((7, "sample"), (cpu, method))
        set_affinity.assert_not_called()

    def test_benchmark_runner_pins_only_its_child_process(self) -> None:
        output = "BenchmarkTT011RestoreDefault-1  25  2050.5 ns/op  128 B/op  4 allocs/op\n"
        with (
            mock.patch.object(
                paired.subprocess,
                "run",
                return_value=mock.Mock(returncode=0, stdout=output, stderr=""),
            ) as run,
            mock.patch.object(paired.os, "sched_setaffinity") as set_affinity,
        ):
            measurement = paired.run_benchmark(
                Path("/workspace"),
                BENCHMARKS[0][1],
                Path("/private"),
                1,
                "default",
                "baseline",
                pinned_cpu=7,
            )
            run.call_args.kwargs["preexec_fn"]()
            set_affinity.assert_called_once_with(0, {7})

        self.assertEqual(2050.5, measurement.ns_per_op)

    def test_parser_reads_go_benchmark_measurement(self) -> None:
        self.assertEqual(
            (2050.5, 128, 4),
            parse_benchmark_output(
                "BenchmarkTT011RestoreDefault-1  25  2050.5 ns/op  128 B/op  4 allocs/op\n",
                "BenchmarkTT011RestoreDefault",
            ),
        )

    def test_identical_arms_pass_aa_calibration(self) -> None:
        measurements = self._measurements(candidate_scale=1.0)

        accepted, summaries = evaluate_aa_calibration(measurements, pair_count=10)

        self.assertTrue(accepted)
        self.assertEqual(1.0, summaries["default"]["median_ns_ratio"])
        self.assertEqual(10, summaries["default"]["pairs_within_10pct"])

    def test_aa_calibration_rejects_repeated_pair_drift(self) -> None:
        measurements = self._measurements(candidate_scale=1.0)
        measurements = [
            Measurement(
                measurement.pair,
                measurement.case,
                measurement.variant,
                measurement.ns_per_op * (1.3 if measurement.variant == "candidate" and measurement.pair <= 3 else 1.0),
                measurement.bytes_per_op,
                measurement.allocs_per_op,
            )
            for measurement in measurements
        ]

        accepted, summaries = evaluate_aa_calibration(measurements, pair_count=10)

        self.assertFalse(accepted)
        self.assertEqual(7, summaries["default"]["pairs_within_10pct"])

    @staticmethod
    def _measurements(candidate_scale: float) -> list[Measurement]:
        return [
            Measurement(pair, case, variant, 1000.0 * (candidate_scale if variant == "candidate" else 1.0), 128, 4)
            for pair in range(1, 11)
            for case, _ in BENCHMARKS
            for variant in ("baseline", "candidate")
        ]


if __name__ == "__main__":
    unittest.main()
