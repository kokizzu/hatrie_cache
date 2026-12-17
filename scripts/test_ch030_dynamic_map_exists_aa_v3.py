"""Acceptance tests for the preregistered CH-030 v3 control wrapper."""

import json
import io
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

from t_u50_benchmark_gate import HostSample
import ch030_dynamic_map_exists_aa_v3 as v3
from ch030_dynamic_map_exists_aa_v3 import (
    ARM_DURATION,
    BLOCK_COUNT,
    EVIDENCE_DIR,
    PATH_COUNTS,
    PRESENCE_PERCENTAGES,
    RECEIPT_PATH,
    ROW_COUNTS,
    TEST_RUN,
    block_order,
    build_runner_command,
    run_schedule,
    write_schedule_receipt,
)


class CH030DynamicMapExistsAAV3Tests(unittest.TestCase):
    def test_schedule_matches_the_preregistration(self) -> None:
        self.assertEqual(ROW_COUNTS, (10_000,))
        self.assertEqual(PRESENCE_PERCENTAGES, (10, 75))
        self.assertEqual(PATH_COUNTS, (2, 8, 32))
        self.assertEqual(BLOCK_COUNT, 8)
        self.assertEqual(ARM_DURATION, "1s")
        self.assertEqual(EVIDENCE_DIR, "recovery-artifacts/ch030-dynamic-map-exists-20261217-v3")
        self.assertEqual(RECEIPT_PATH, f"{EVIDENCE_DIR}/aa-schedule-v3.json")

    def test_closed_v3_entrypoint_refuses_before_host_sampling(self) -> None:
        with (
            patch.object(v3, "run_schedule", side_effect=AssertionError("schedule rerun")) as run,
            patch("sys.stderr", new_callable=io.StringIO) as stderr,
        ):
            self.assertEqual(v3.main(), 2)

        run.assert_not_called()
        self.assertIn("closed", stderr.getvalue().lower())

    def test_block_order_balances_each_pair_and_alternates(self) -> None:
        abba = ("A", "B", "B", "A")
        baab = ("B", "A", "A", "B")
        self.assertEqual([block_order(index) for index in range(BLOCK_COUNT)], [abba, baab] * 4)

    def test_runner_uses_the_isolated_pinned_v3_test(self) -> None:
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
        self.assertEqual(command[command.index("--evidence") + 1], EVIDENCE_DIR)

    def test_receipt_is_durable_and_never_overwritten(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hatrie-ch030-v3-receipt-") as temp:
            repo = Path(temp)
            receipt = write_schedule_receipt(repo, started_at="2026-12-17T00:00:00Z")
            before = receipt.read_bytes()
            payload = json.loads(before)

            self.assertEqual(receipt, repo / RECEIPT_PATH)
            self.assertEqual(payload["schedule"], "FTS-011-v3")
            self.assertEqual(payload["started_at"], "2026-12-17T00:00:00Z")
            with self.assertRaises(FileExistsError):
                write_schedule_receipt(repo, started_at="2026-12-17T00:01:00Z")
            self.assertEqual(receipt.read_bytes(), before)

    def test_host_gate_deferral_does_not_create_receipt_or_run(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hatrie-ch030-v3-gate-") as temp:
            repo = Path(temp)
            runner = Mock()
            host = Mock(return_value=(HostSample(9, 1, 1, 1, 32), ("load1",)))

            self.assertEqual(
                run_schedule(repo, inspect_host=host, runner=runner),
                0,
            )

            host.assert_called_once_with()
            runner.assert_not_called()
            self.assertFalse((repo / RECEIPT_PATH).exists())

    def test_existing_receipt_refuses_before_host_gate_or_runner(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hatrie-ch030-v3-once-") as temp:
            repo = Path(temp)
            receipt = write_schedule_receipt(repo, started_at="2026-12-17T00:00:00Z")
            before = receipt.read_bytes()
            host = Mock(side_effect=AssertionError("host sampled"))
            runner = Mock()

            self.assertEqual(
                run_schedule(repo, inspect_host=host, runner=runner),
                2,
            )

            host.assert_not_called()
            runner.assert_not_called()
            self.assertEqual(receipt.read_bytes(), before)

    def test_passing_gate_writes_receipt_immediately_before_runner(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hatrie-ch030-v3-start-") as temp:
            repo = Path(temp)
            events = []
            host = Mock(
                side_effect=lambda: (
                    events.append("gate") or HostSample(1, 1, 1, 1, 32),
                    (),
                )
            )

            def runner(command, *, cwd, env, check):
                events.append(("runner", (repo / RECEIPT_PATH).exists()))
                return Mock(returncode=7)

            self.assertEqual(
                run_schedule(
                    repo,
                    inspect_host=host,
                    runner=runner,
                    started_at="2026-12-17T00:00:00Z",
                ),
                7,
            )

            self.assertEqual(events, ["gate", ("runner", True)])


if __name__ == "__main__":
    unittest.main()
