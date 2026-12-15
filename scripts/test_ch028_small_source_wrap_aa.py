"""Test the preregistered CH-028 small-source A/A runner contract."""

import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from ch028_small_source_wrap_aa import (
    ARM_DURATION,
    EVIDENCE_DIR,
    HOST_GATE_MAX_WAIT_SECONDS,
    HOST_GATE_REQUIRED_SAMPLES,
    HOST_GATE_SAMPLE_INTERVAL_SECONDS,
    PAIR_COUNT,
    QUERY_CASES,
    ROW_COUNTS,
    SCHEDULE_ID,
    SUBWINDOW_COUNT,
    SUBWINDOW_DURATION,
    TEST_RUN,
    WORKER_COUNTS,
    HostSample,
    _run_round,
    build_runner_command,
    parse_round_result,
    validate_round_pair,
    validate_round_result,
    wait_for_sustained_host_gate,
)


class CH028SmallSourceWrapAATests(unittest.TestCase):
    def test_schedule_matches_preregistration(self) -> None:
        self.assertEqual(ROW_COUNTS, (8, 64, 1024, 4096))
        self.assertEqual(WORKER_COUNTS, (0, 2))
        self.assertEqual(QUERY_CASES, ("default-eight", "max-threads-eight"))
        self.assertEqual(PAIR_COUNT, 12)
        self.assertEqual(ARM_DURATION, "2s")
        self.assertEqual(SUBWINDOW_COUNT, 5)
        self.assertEqual(SUBWINDOW_DURATION, "400ms")
        self.assertEqual(SCHEDULE_ID, "PREREG-CH028-SMALL-SOURCE-WRAP-006")
        self.assertEqual(
            EVIDENCE_DIR,
            "recovery-artifacts/ch028-small-source-wrap-20261215-r006",
        )
        self.assertEqual(HOST_GATE_REQUIRED_SAMPLES, 3)
        self.assertEqual(HOST_GATE_SAMPLE_INTERVAL_SECONDS, 30)
        self.assertEqual(HOST_GATE_MAX_WAIT_SECONDS, 600)

    def test_runner_uses_the_isolated_pinned_one_cpu_test_path(self) -> None:
        root = Path("/repo")
        command = build_runner_command(root)

        self.assertEqual(command[0], sys.executable)
        self.assertIn(str(root / "scripts/optimization_go_test_runner.py"), command)
        self.assertEqual(command[command.index("--mode") + 1], "test")
        self.assertEqual(command[command.index("--package") + 1], "./hat/hatSql")
        self.assertEqual(command[command.index("--run") + 1], TEST_RUN)
        self.assertEqual(command[command.index("--cpu") + 1], "1")
        self.assertEqual(command[command.index("--gomaxprocs") + 1], "1")
        self.assertIn("--pin-one-cpu", command)
        self.assertEqual(
            command[command.index("--evidence") + 1], EVIDENCE_DIR
        )

    def test_round_result_parser_requires_the_go_result_marker(self) -> None:
        result = parse_round_result(
            'CH028_AA_RESULT_JSON={"round":1,"cells":[]}'
        )
        self.assertEqual(result, {"round": 1, "cells": []})
        with self.assertRaisesRegex(ValueError, "result marker"):
            parse_round_result("go test passed without timing results")

    def test_round_stability_gates_on_paired_spread_and_keeps_raw_arm_spreads(self) -> None:
        result = _round(1, 100.0)
        result["pair_count"] = 12
        cell = result["cells"][0]
        arm_times = [100, 140, 105, 130, 110, 135, 102, 138, 108, 125, 115, 132]
        cell["a_ns"] = arm_times
        cell["b_ns"] = list(arm_times)
        cell["a_subwindow_ns"] = [[value] * 5 for value in arm_times]
        cell["b_subwindow_ns"] = [[value] * 5 for value in arm_times]
        cell["a_bytes"] = [96] * 12
        cell["b_bytes"] = [96] * 12
        cell["a_allocs"] = [1] * 12
        cell["b_allocs"] = [1] * 12
        cell["checksums"] = [123] * 12
        cell["a_spread"] = 140 / 100 - 1
        cell["b_spread"] = 140 / 100 - 1
        cell["paired_spread"] = 0.0

        self.assertEqual(validate_round_result(result, 1), None)

    def test_round_stability_rejects_paired_ratio_spread_over_five_percent(self) -> None:
        result = _round(1, 100.0)
        result["pair_count"] = 12
        cell = result["cells"][0]
        cell["a_ns"] = [100] * 12
        cell["b_ns"] = [100] * 11 + [110]
        cell["a_subwindow_ns"] = [[100] * 5 for _ in range(12)]
        cell["b_subwindow_ns"] = [[100] * 5 for _ in range(11)] + [[110] * 5]
        cell["a_bytes"] = [96] * 12
        cell["b_bytes"] = [96] * 12
        cell["a_allocs"] = [1] * 12
        cell["b_allocs"] = [1] * 12
        cell["checksums"] = [123] * 12
        cell["a_spread"] = 0.0
        cell["b_spread"] = 0.1
        cell["paired_spread"] = 0.1

        with self.assertRaisesRegex(ValueError, "paired spread"):
            validate_round_result(result, 1)

    def test_round_requires_five_subwindows_and_checks_the_reported_median(self) -> None:
        result = _round(1, 100.0)
        cell = result["cells"][0]
        cell["a_subwindow_ns"] = [[100, 105, 110, 115, 120] for _ in range(PAIR_COUNT)]
        cell["b_subwindow_ns"] = [[100, 105, 110, 115, 120] for _ in range(PAIR_COUNT)]
        cell["a_ns"] = [110] * PAIR_COUNT
        cell["b_ns"] = [110] * PAIR_COUNT
        cell["a_spread"] = 0.0
        cell["b_spread"] = 0.0
        cell["paired_spread"] = 0.0
        self.assertEqual(validate_round_result(result, 1), None)

        cell["a_ns"] = [111] * PAIR_COUNT
        with self.assertRaisesRegex(ValueError, "subwindow median"):
            validate_round_result(result, 1)

        cell["a_ns"] = [110] * PAIR_COUNT
        cell["a_subwindow_ns"][0] = [100, 105, 110, 115]
        with self.assertRaisesRegex(ValueError, "five subwindow"):
            validate_round_result(result, 1)

    def test_runner_persists_failure_diagnostics_when_round_closes(self) -> None:
        sample = HostSample(3.0, 3.0, 3.0, 2, 32)
        failure_diagnostics = {
            "round": 1,
            "pair_count": PAIR_COUNT,
            "arm_duration": ARM_DURATION,
            "subwindow_count": SUBWINDOW_COUNT,
            "subwindow_duration": SUBWINDOW_DURATION,
            "failure": "A sample spread 0.2254 exceeds 5%",
            "cells": [
                {
                    "name": "wrap_rows_8_workers_0",
                    "a_ns": [100, 130, 110, 125, 105, 140],
                    "b_ns": [101, 102, 103, 104, 105, 106],
                    "a_subwindow_ns": [[100] * 5 for _ in range(PAIR_COUNT)],
                    "b_subwindow_ns": [[101] * 5 for _ in range(PAIR_COUNT)],
                    "a_bytes": [1200] * PAIR_COUNT,
                    "b_bytes": [1200] * PAIR_COUNT,
                    "a_allocs": [2] * PAIR_COUNT,
                    "b_allocs": [2] * PAIR_COUNT,
                    "checksums": [123] * PAIR_COUNT,
                }
            ],
        }
        runner_output = (
            "scratch_removed=True\n"
            "CH028_AA_FAILURE_JSON=" + json.dumps(failure_diagnostics) + "\n"
        )
        with TemporaryDirectory(prefix="ch028-aa-unit-") as temporary:
            repo = Path(temporary)
            with patch(
                "ch028_small_source_wrap_aa.wait_for_sustained_host_gate",
                return_value=(sample, [(sample, ())] * HOST_GATE_REQUIRED_SAMPLES, None),
            ), patch(
                "ch028_small_source_wrap_aa._run_runner",
                return_value=(1, runner_output, 0, '{"total":0}'),
            ), patch("builtins.print"):
                self.assertEqual(_run_round(repo, 1), 1)
            evidence = repo / EVIDENCE_DIR
            state = json.loads(
                (evidence / "aa-round-1-state.json").read_text(encoding="utf-8")
            )
            self.assertEqual(state["status"], "closed-runner-failure")
            self.assertEqual(state["failure_diagnostics"], failure_diagnostics)
            self.assertFalse((evidence / "aa-round-1-summary.json").exists())

    def test_cross_round_validation_accepts_stable_cells(self) -> None:
        first = _round(1, 100.0)
        second = _round(2, 101.0)
        self.assertEqual(validate_round_pair(first, second), ())

    def test_cross_round_validation_rejects_unstable_cells(self) -> None:
        first = _round(1, 100.0)
        second = _round(2, 110.0)
        with self.assertRaisesRegex(ValueError, "cross-round spread"):
            validate_round_pair(first, second)

    def test_cross_round_validation_rejects_resource_drift(self) -> None:
        first = _round(1, 100.0)
        second = _round(2, 101.0)
        second["cells"][0]["a_bytes"] = [104] * PAIR_COUNT
        second["cells"][0]["b_bytes"] = [104] * PAIR_COUNT
        with self.assertRaisesRegex(ValueError, "cross-round resource"):
            validate_round_pair(first, second)

    def test_round_validation_rejects_fractional_benchmark_resource_units(self) -> None:
        for key in ("a_bytes", "a_allocs"):
            with self.subTest(key=key):
                result = _round(1, 100.0)
                result_key = key.replace("a_", "b_", 1)
                result["cells"][0][key] = [96.5] * PAIR_COUNT
                result["cells"][0][result_key] = [96.5] * PAIR_COUNT
                with self.assertRaisesRegex(
                    ValueError, "integer benchmark resource units"
                ):
                    validate_round_result(result, 1)

    def test_cross_round_validation_rejects_checksum_drift(self) -> None:
        first = _round(1, 100.0)
        second = _round(2, 101.0)
        second["cells"][0]["checksums"] = [456] * PAIR_COUNT
        with self.assertRaisesRegex(ValueError, "cross-round resource or checksum"):
            validate_round_pair(first, second)

    def test_sustained_gate_resets_streak_after_an_ineligible_sample(self) -> None:
        eligible = HostSample(3.0, 3.0, 3.0, 2, 32)
        ineligible = HostSample(3.0, 3.0, 3.0, 9, 32)
        host_samples = iter(
            [
                (eligible, ()),
                (eligible, ()),
                (ineligible, ("runnable",)),
                (eligible, ()),
                (eligible, ()),
                (eligible, ()),
            ]
        )
        elapsed = [0.0]
        sleeps: list[float] = []

        def inspect_host() -> tuple[HostSample, tuple[str, ...]]:
            return next(host_samples)

        def sleep_for(seconds: float) -> None:
            sleeps.append(seconds)
            elapsed[0] += seconds

        sample, observations, reason = wait_for_sustained_host_gate(
            inspect_host,
            sleep_for,
            lambda: elapsed[0],
            max_wait_seconds=HOST_GATE_MAX_WAIT_SECONDS,
        )
        self.assertIs(sample, eligible)
        self.assertIsNone(reason)
        self.assertEqual(len(observations), 6)
        self.assertEqual(sleeps, [HOST_GATE_SAMPLE_INTERVAL_SECONDS] * 5)
        self.assertEqual(HOST_GATE_REQUIRED_SAMPLES, 3)

    def test_sustained_gate_timeout_returns_pending_without_eligible_sample(self) -> None:
        ineligible = HostSample(9.0, 9.0, 9.0, 9, 32)
        elapsed = [0.0]
        observations = 0

        def inspect_host() -> tuple[HostSample, tuple[str, ...]]:
            nonlocal observations
            observations += 1
            return ineligible, ("load1", "load5", "load15", "runnable")

        def sleep_for(seconds: float) -> None:
            elapsed[0] += seconds

        sample, samples, reason = wait_for_sustained_host_gate(
            inspect_host,
            sleep_for,
            lambda: elapsed[0],
            max_wait_seconds=60,
        )
        self.assertIsNone(sample)
        self.assertEqual(len(samples), observations)
        self.assertEqual(observations, 3)
        self.assertEqual(elapsed[0], 60)
        self.assertEqual(
            reason,
            "no sustained eligible 8/8 host window before timeout",
        )

    def test_gate_timeout_is_pending_then_resumes_without_repeating_closed_round(self) -> None:
        sample = HostSample(3.0, 3.0, 3.0, 2, 32)
        failed = HostSample(9.0, 9.0, 9.0, 9, 32)
        with TemporaryDirectory(prefix="ch028-aa-unit-") as temporary:
            temporary_path = Path(temporary)
            with patch(
                "ch028_small_source_wrap_aa.wait_for_sustained_host_gate",
                return_value=(None, [(failed, ("load1", "load5", "load15", "runnable"))], "timeout"),
            ), patch("ch028_small_source_wrap_aa._run_runner") as run_runner, patch(
                "builtins.print"
            ):
                self.assertEqual(_run_round(temporary_path, 1), 0)
                state_path = temporary_path / EVIDENCE_DIR / "aa-round-1-state.json"
                state = json.loads(state_path.read_text(encoding="utf-8"))
                self.assertEqual(state["status"], "pending-host-window")
                self.assertEqual(state["schedule"], SCHEDULE_ID)
                self.assertEqual(len(state["host_gate_attempts"]), 1)
                run_runner.assert_not_called()
            runner_output = "scratch_removed=True\nCH028_AA_RESULT_JSON=" + json.dumps(
                _round(1, 100.0)
            )
            with patch(
                "ch028_small_source_wrap_aa.wait_for_sustained_host_gate",
                return_value=(sample, [(sample, ())] * HOST_GATE_REQUIRED_SAMPLES, None),
            ), patch(
                "ch028_small_source_wrap_aa._run_runner",
                return_value=(0, runner_output, 0, '{"total":0}'),
            ) as run_runner, patch("builtins.print"):
                self.assertEqual(_run_round(temporary_path, 1), 0)
                state = json.loads(state_path.read_text(encoding="utf-8"))
                self.assertEqual(state["status"], "within-round-stable")
                self.assertNotIn("reason", state)
                self.assertEqual(len(state["host_gate_attempts"]), 2)
                self.assertEqual(
                    state["host_gate_attempts"][0]["status"],
                    "pending-host-window",
                )
                run_runner.assert_called_once()
            with patch(
                "ch028_small_source_wrap_aa.wait_for_sustained_host_gate"
            ) as gate, patch("ch028_small_source_wrap_aa._run_runner") as run_runner:
                self.assertEqual(_run_round(temporary_path, 1), 2)
                gate.assert_not_called()
                run_runner.assert_not_called()
            self.assertTrue(state_path.exists())
        self.assertFalse(temporary_path.exists())


def _round(number: int, ns: float) -> dict[str, object]:
    names = [
        f"wrap_rows_{rows}_workers_{workers}"
        for rows in ROW_COUNTS
        for workers in WORKER_COUNTS
    ] + list(QUERY_CASES)
    return {
        "round": number,
        "pair_count": PAIR_COUNT,
        "arm_duration": ARM_DURATION,
        "subwindow_count": SUBWINDOW_COUNT,
        "subwindow_duration": SUBWINDOW_DURATION,
        "cells": [
            {
                "name": name,
                "a_ns": [ns] * PAIR_COUNT,
                "b_ns": [ns] * PAIR_COUNT,
                "a_subwindow_ns": [[ns] * SUBWINDOW_COUNT for _ in range(PAIR_COUNT)],
                "b_subwindow_ns": [[ns] * SUBWINDOW_COUNT for _ in range(PAIR_COUNT)],
                "a_bytes": [96] * PAIR_COUNT,
                "b_bytes": [96] * PAIR_COUNT,
                "a_allocs": [1] * PAIR_COUNT,
                "b_allocs": [1] * PAIR_COUNT,
                "checksums": [123] * PAIR_COUNT,
                "a_spread": 0.0,
                "b_spread": 0.0,
                "paired_spread": 0.0,
            }
            for name in names
        ],
    }


if __name__ == "__main__":
    unittest.main()
