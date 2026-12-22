from __future__ import annotations

import subprocess
import unittest
from pathlib import Path
from unittest import mock

import ch038_bitmap_setops_paired_benchmark as paired
from ch038_bitmap_setops_paired_benchmark import (
    BENCHTIME,
    BENCHMARK_NAME,
    Measurement,
    WORKLOADS,
    build_pair_schedule,
    build_runner_command,
    build_warmup_command,
    evaluate_aa_calibration,
    evaluate_candidate,
    parse_benchmark_output,
)


class CH038PairedBenchmarkTests(unittest.TestCase):
    def test_schedule_alternates_arms_for_all_nine_workloads(self) -> None:
        schedule = build_pair_schedule(2)

        self.assertEqual(4 * len(WORKLOADS), len(schedule))
        self.assertEqual(len(WORKLOADS), 9)
        self.assertEqual(
            ["baseline", "candidate", "candidate", "baseline"],
            [item[2] for item in schedule[:2] + schedule[18:20]],
        )
        self.assertEqual(set(WORKLOADS), {item[1] for item in schedule})

    def test_runner_uses_registered_fixed_sample_settings(self) -> None:
        command = build_runner_command()

        self.assertEqual(command[0:2], ["go", "test"])
        self.assertEqual(command[command.index("-bench") + 1], f"^{BENCHMARK_NAME}$")
        self.assertIn("-benchmem", command)
        self.assertIn(f"-benchtime={BENCHTIME}", command)
        self.assertIn("-count=1", command)
        self.assertIn("-cpu=1", command)

    def test_warmup_does_not_run_timed_benchmarks(self) -> None:
        command = build_warmup_command()

        self.assertEqual(command[command.index("-run") + 1], "^$")
        self.assertEqual(command[command.index("-bench") + 1], "^$")
        self.assertIn("-cpu=1", command)

    def test_failed_pre_warm_host_gate_skips_archive_work(self) -> None:
        with (
            mock.patch.object(paired, "_report_host_gate", return_value=False),
            mock.patch.object(paired, "archive_primary") as archive,
        ):
            status = paired.run_workflow(Path("/repo"), Path("/scratch"))

        self.assertEqual(2, status)
        archive.assert_not_called()

    def test_parser_reads_one_complete_go_benchmark_result(self) -> None:
        output = f"{BENCHMARK_NAME}-1  23  925.5 ns/op  512 B/op  8 allocs/op\n"

        self.assertEqual((925.5, 512, 8), parse_benchmark_output(output))

    def test_parser_accepts_scientific_notation_for_large_ns_values(self) -> None:
        output = f"{BENCHMARK_NAME}-1  2  1.23e+06 ns/op  4096 B/op  8 allocs/op\n"

        self.assertEqual((1_230_000, 4096, 8), parse_benchmark_output(output))

    def test_parser_accepts_go_benchmark_without_cpu_suffix(self) -> None:
        output = f"{BENCHMARK_NAME} \t 3469\t153436 ns/op\t109608 B/op\t18 allocs/op\n"

        self.assertEqual((153_436, 109_608, 18), parse_benchmark_output(output))

    def test_parser_error_includes_a_bounded_observed_output_excerpt(self) -> None:
        output = "unrecognized benchmark result line" + "x" * 1000

        with self.assertRaisesRegex(
            ValueError, "unrecognized benchmark result line"
        ) as error:
            parse_benchmark_output(output)

        self.assertLess(len(str(error.exception)), 650)

    def test_run_benchmark_reads_go_result_from_stderr(self) -> None:
        output = f"{BENCHMARK_NAME}-1  2  1.23e+06 ns/op  4096 B/op  8 allocs/op\n"
        result = subprocess.CompletedProcess(
            args=["go", "test"], returncode=0, stdout="", stderr=output
        )
        with mock.patch.object(
            paired, "_run_go_command", return_value=(result, 0.001)
        ):
            measurement = paired.run_benchmark(
                Path("/repo"), WORKLOADS[0], "baseline", Path("/scratch"), 1, 3
            )

        self.assertEqual(1_230_000, measurement.ns_per_op)
        self.assertEqual(4096, measurement.bytes_per_op)
        self.assertEqual(8, measurement.allocs_per_op)

    def test_identical_source_arms_pass_aa_calibration(self) -> None:
        accepted, summaries = evaluate_aa_calibration(self._measurements())

        self.assertTrue(accepted)
        self.assertEqual(1.0, summaries[WORKLOADS[0]]["median_ns_ratio"])
        self.assertEqual(10, summaries[WORKLOADS[0]]["pairs_within_10pct"])

    def test_aa_rejects_drift_and_resource_mismatch(self) -> None:
        drift = self._measurements()
        drift = [
            Measurement(
                item.pair,
                item.case,
                item.variant,
                item.ns_per_op * (1.3 if item.variant == "candidate" and item.pair <= 3 else 1),
                item.bytes_per_op,
                item.allocs_per_op,
            )
            for item in drift
        ]
        accepted, _ = evaluate_aa_calibration(drift)
        self.assertFalse(accepted)

        resources = self._measurements()
        resources = [
            Measurement(
                item.pair,
                item.case,
                item.variant,
                1000,
                513 if item.variant == "candidate" and item.case == WORKLOADS[-1] else 512,
                4,
            )
            for item in resources
        ]
        accepted, _ = evaluate_aa_calibration(resources)
        self.assertFalse(accepted)

    def test_candidate_passes_only_with_registered_resource_and_latency_gates(self) -> None:
        accepted, summaries = evaluate_candidate(self._candidate_measurements())

        self.assertTrue(accepted)
        self.assertLessEqual(summaries[WORKLOADS[0]]["median_ns_ratio"], 1.03)
        self.assertLess(
            summaries[WORKLOADS[0]]["median_candidate_allocs_per_op"],
            summaries[WORKLOADS[0]]["median_baseline_allocs_per_op"],
        )

    def test_candidate_rejects_allocation_or_latency_regression(self) -> None:
        allocation_regression = self._candidate_measurements()
        allocation_regression = [
            Measurement(
                item.pair,
                item.case,
                item.variant,
                item.ns_per_op,
                item.bytes_per_op + (1 if item.variant == "candidate" else 0),
                item.allocs_per_op + (1 if item.variant == "candidate" else 0),
            )
            for item in allocation_regression
        ]
        accepted, _ = evaluate_candidate(allocation_regression)
        self.assertFalse(accepted)

        latency_regression = self._candidate_measurements(candidate_scale=1.04)
        accepted, _ = evaluate_candidate(latency_regression)
        self.assertFalse(accepted)

    @staticmethod
    def _measurements() -> list[Measurement]:
        return [
            Measurement(pair, case, variant, 1000, 512, 8)
            for pair in range(1, 11)
            for case in WORKLOADS
            for variant in ("baseline", "candidate")
        ]

    @staticmethod
    def _candidate_measurements(candidate_scale: float = 1.0) -> list[Measurement]:
        samples: list[Measurement] = []
        for pair in range(1, 11):
            for index, case in enumerate(WORKLOADS):
                for variant in ("baseline", "candidate"):
                    candidate = variant == "candidate"
                    allocation_saving = index < 3 or index >= 6
                    allocations = 8 - int(candidate and allocation_saving)
                    samples.append(
                        Measurement(
                            pair,
                            case,
                            variant,
                            1000 * (candidate_scale if candidate else 1),
                            512 - int(candidate and allocation_saving),
                            allocations,
                        )
                    )
        return samples


if __name__ == "__main__":
    unittest.main()
