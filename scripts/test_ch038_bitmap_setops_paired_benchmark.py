from __future__ import annotations

import hashlib
import json
import subprocess
import tempfile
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
    def test_clean_primary_prepares_exact_cp4212_candidate_before_go(self) -> None:
        repo = Path(__file__).resolve().parents[1]
        source = paired.CANDIDATE_SOURCE_FILES[0]
        with tempfile.TemporaryDirectory(prefix="hatrie-ch038-schedule-test-") as scratch:
            root = Path(scratch)

            def archive(repo, workspace):
                paired.overlay_files(repo, workspace, paired.CANDIDATE_SOURCE_FILES + paired.FIXTURE_FILES)

            with (
                mock.patch.object(paired, "_report_host_gate", return_value=True),
                mock.patch.object(paired, "archive_primary", side_effect=archive),
                mock.patch.object(paired, "verify_parity", side_effect=RuntimeError("reached parity")),
                mock.patch.object(paired, "claim_schedule_receipt") as claim,
            ):
                with self.assertRaisesRegex(RuntimeError, "reached parity"):
                    paired.run_workflow(repo, root, receipt_path=root / "receipt.json")
                claim.assert_not_called()
            self.assertEqual((root / "baseline" / source).read_bytes(), (repo / source).read_bytes())
            self.assertEqual(hashlib.sha256((root / "candidate" / source).read_bytes()).hexdigest(),
                             "cd8ab7e7899f3c8d6661b594fbbe6a82d39e6fdb298c5dd04c14138388b7c8a8")

    def test_cp4212_rejects_changed_inputs(self) -> None:
        repo = Path(__file__).resolve().parents[1]
        original = (repo / paired.CANDIDATE_SOURCE_FILES[0]).read_bytes()
        with tempfile.TemporaryDirectory(prefix="hatrie-ch038-schedule-test-") as scratch:
            root = Path(scratch)
            paired.overlay_files(repo, root, (*paired.FIXTURE_FILES, paired.STREAMING_FRAGMENT))
            with self.assertRaisesRegex(RuntimeError, "baseline"):
                paired.streaming_source(root, original + b" ")
            (root / paired.STREAMING_FRAGMENT).write_bytes(b"")
            with self.assertRaisesRegex(RuntimeError, "candidate differs"):
                paired.streaming_source(root, original)
            (root / paired.FIXTURE_FILES[0]).write_bytes(b"")
            with self.assertRaisesRegex(RuntimeError, "fixture"):
                paired.streaming_source(root, original)

    def test_identical_overlay_stops_before_go_or_receipt(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hatrie-ch038-schedule-test-") as scratch:
            root = Path(scratch)
            def archive(repo, workspace):
                for name in paired.CANDIDATE_SOURCE_FILES + paired.FIXTURE_FILES:
                    path = workspace / name
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text("same source")

            archive(root, root)
            with (
                mock.patch.object(paired, "streaming_source", side_effect=lambda repo, original: original),
                mock.patch.object(paired, "_report_host_gate", return_value=True),
                mock.patch.object(paired, "archive_primary", side_effect=archive),
                mock.patch.object(paired, "verify_parity", side_effect=AssertionError("started Go")),
                mock.patch.object(paired, "claim_schedule_receipt") as claim,
            ):
                with self.assertRaisesRegex(RuntimeError, "identical"):
                    paired.run_workflow(root, root)
                claim.assert_not_called()

    def test_parity_requires_all_workloads_and_boundary_passes(self) -> None:
        name = "TestCH038BitmapSetOpsBenchmarkParity"
        cases = [name, *(name + "/" + case for case in WORKLOADS), name + "/uint32-container-boundaries"]
        with mock.patch.object(paired, "_run_go_command") as run:
            for missing in [*cases, None]:
                output = "\n".join(f"    --- PASS: {case} (0.00s)" for case in cases if case != missing)
                run.return_value = subprocess.CompletedProcess([], 0, output, ""), 0.0
                with self.subTest(missing=missing):
                    if missing is None:
                        paired.verify_parity({"candidate": Path(".")}, Path("."))
                        self.assertIn("-v", run.call_args.args[1])
                    else:
                        with self.assertRaisesRegex(RuntimeError, "missing parity"):
                            paired.verify_parity({"candidate": Path(".")}, Path("."))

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

    def test_closed_schedule_001_is_refused(self) -> None:
        self.assertEqual("002", paired.validate_schedule_id("002"))
        with self.assertRaisesRegex(ValueError, "schedule 001 is closed"):
            paired.validate_schedule_id("001")

    def test_schedule_receipt_claim_is_one_shot_and_closes(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hatrie-ch038-schedule-test-") as scratch:
            receipt = Path(scratch) / "receipt.json"

            paired.ensure_schedule_available(receipt)
            paired.claim_schedule_receipt(receipt, "002")
            with self.assertRaisesRegex(RuntimeError, "already exists"):
                paired.ensure_schedule_available(receipt)

            paired.close_schedule_receipt(
                receipt, "002", exit_code=1, outcome="candidate_rejected"
            )

            with receipt.open(encoding="utf-8") as saved:
                recorded = json.load(saved)
            self.assertEqual("closed", recorded["status"])
            self.assertEqual("candidate_rejected", recorded["outcome"])
            self.assertEqual(1, recorded["exit_code"])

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
        self.assertLessEqual(summaries[WORKLOADS[1]]["median_ns_ratio"], 1.03)
        self.assertLess(
            summaries[WORKLOADS[1]]["median_candidate_allocs_per_op"],
            summaries[WORKLOADS[1]]["median_baseline_allocs_per_op"],
        )

    def test_selective_candidate_keeps_or_unchanged_and_saves_and_xor_allocations(self) -> None:
        measurements: list[Measurement] = []
        for pair in range(1, 11):
            for case in WORKLOADS:
                operation = case.rsplit("/", 1)[1]
                for variant in ("baseline", "candidate"):
                    streamed = variant == "candidate" and operation in {
                        "BITMAP_AND",
                        "BITMAP_XOR",
                    }
                    measurements.append(
                        Measurement(
                            pair,
                            case,
                            variant,
                            1000 if not streamed else 990,
                            512 if not streamed else 496,
                            8 if not streamed else 7,
                        )
                    )

        accepted, summaries = evaluate_candidate(measurements)

        self.assertTrue(accepted)
        for case in WORKLOADS:
            summary = summaries[case]
            if case.endswith("/BITMAP_OR"):
                self.assertEqual(
                    summary["median_baseline_allocs_per_op"],
                    summary["median_candidate_allocs_per_op"],
                )
            else:
                self.assertLess(
                    summary["median_candidate_allocs_per_op"],
                    summary["median_baseline_allocs_per_op"],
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
            for case in WORKLOADS:
                operation = case.rsplit("/", 1)[1]
                for variant in ("baseline", "candidate"):
                    candidate = variant == "candidate"
                    allocation_saving = operation in {"BITMAP_AND", "BITMAP_XOR"}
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
