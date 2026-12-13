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
    PAIR_COUNT,
    QUERY_CASES,
    ROW_COUNTS,
    SCHEDULE_ID,
    TEST_RUN,
    WORKER_COUNTS,
    HostSample,
    _run_round,
    build_runner_command,
    parse_round_result,
    validate_round_pair,
)


class CH028SmallSourceWrapAATests(unittest.TestCase):
    def test_schedule_matches_preregistration(self) -> None:
        self.assertEqual(ROW_COUNTS, (8, 64, 1024, 4096))
        self.assertEqual(WORKER_COUNTS, (0, 2))
        self.assertEqual(QUERY_CASES, ("default-eight", "max-threads-eight"))
        self.assertEqual(PAIR_COUNT, 6)
        self.assertEqual(ARM_DURATION, "2s")
        self.assertEqual(SCHEDULE_ID, "PREREG-CH028-SMALL-SOURCE-WRAP-002")
        self.assertEqual(
            EVIDENCE_DIR,
            "recovery-artifacts/ch028-small-source-wrap-20261213-r002",
        )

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

    def test_cross_round_validation_rejects_checksum_drift(self) -> None:
        first = _round(1, 100.0)
        second = _round(2, 101.0)
        second["cells"][0]["checksums"] = [456] * PAIR_COUNT
        with self.assertRaisesRegex(ValueError, "cross-round resource or checksum"):
            validate_round_pair(first, second)

    def test_gate_failure_is_recorded_and_cannot_be_retried(self) -> None:
        sample = HostSample(9.0, 9.0, 9.0, 9, 32)
        with TemporaryDirectory(prefix="ch028-aa-unit-") as temporary:
            temporary_path = Path(temporary)
            with patch(
                "ch028_small_source_wrap_aa.inspect_current_host",
                return_value=(sample, ("load1", "load5", "load15", "runnable")),
            ) as inspect_host, patch("builtins.print"):
                self.assertEqual(_run_round(temporary_path, 1), 0)
                state_path = temporary_path / EVIDENCE_DIR / "aa-round-1-state.json"
                state = json.loads(state_path.read_text(encoding="utf-8"))
                self.assertEqual(state["status"], "closed-host-gate")
                self.assertEqual(state["schedule"], SCHEDULE_ID)
                self.assertEqual(_run_round(temporary_path, 1), 2)
                inspect_host.assert_called_once()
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
        "cells": [
            {
                "name": name,
                "a_ns": [ns] * PAIR_COUNT,
                "b_ns": [ns] * PAIR_COUNT,
                "a_bytes": [96] * PAIR_COUNT,
                "b_bytes": [96] * PAIR_COUNT,
                "a_allocs": [1] * PAIR_COUNT,
                "b_allocs": [1] * PAIR_COUNT,
                "checksums": [123] * PAIR_COUNT,
            }
            for name in names
        ],
    }


if __name__ == "__main__":
    unittest.main()
