"""Acceptance tests for the preregistered CH-030 v4 one-shot wrapper."""

import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

from t_u50_benchmark_gate import HostSample
import ch030_dynamic_map_exists_aa_v4 as v4


class CH030DynamicMapExistsAAV4Tests(unittest.TestCase):
    def test_schedule_matches_the_preregistration(self) -> None:
        self.assertEqual(v4.ROW_COUNTS, (10_000,))
        self.assertEqual(v4.PRESENCE_PERCENTAGES, (10, 75))
        self.assertEqual(v4.PATH_COUNTS, (2, 8, 32))
        self.assertEqual(v4.BLOCK_COUNT, 8)
        self.assertEqual(v4.ARM_DURATION, "1s")
        self.assertEqual(
            v4.EVIDENCE_DIR,
            "recovery-artifacts/ch030-dynamic-map-exists-20261217-v4",
        )
        self.assertEqual(
            v4.RECEIPT_PATH,
            f"{v4.EVIDENCE_DIR}/aa-schedule-v4.json",
        )
        self.assertEqual(
            v4.TEST_RUN,
            r"^TestCH030DynamicMapExistsUnchangedSourceAAV4$",
        )

    def test_block_order_alternates_and_rejects_out_of_range(self) -> None:
        abba = ("A", "B", "B", "A")
        baab = ("B", "A", "A", "B")
        self.assertEqual(
            [v4.block_order(index) for index in range(v4.BLOCK_COUNT)],
            [abba, baab] * 4,
        )
        for index in (-1, v4.BLOCK_COUNT):
            with self.subTest(index=index), self.assertRaises(ValueError):
                v4.block_order(index)

    def test_runner_uses_the_isolated_pinned_v4_test(self) -> None:
        root = Path("/repo")
        command = v4.build_runner_command(root)

        self.assertEqual(command[0], sys.executable)
        self.assertIn(str(root / "scripts/optimization_go_test_runner.py"), command)
        self.assertEqual(command[command.index("--mode") + 1], "test")
        self.assertEqual(command[command.index("--package") + 1], "./hat/hatSql")
        self.assertEqual(command[command.index("--run") + 1], v4.TEST_RUN)
        self.assertEqual(command[command.index("--cpu") + 1], "1")
        self.assertEqual(command[command.index("--gomaxprocs") + 1], "1")
        self.assertIn("--pin-one-cpu", command)
        self.assertEqual(command[command.index("--evidence") + 1], v4.EVIDENCE_DIR)

    def test_runner_selection_exists_as_a_guarded_go_test(self) -> None:
        root = Path(__file__).resolve().parents[1]
        source = (root / "hat/hatSql/ch030_dynamic_map_exists_aa_test.go").read_text(
            encoding="utf-8"
        )

        self.assertTrue(
            "func TestCH030DynamicMapExistsUnchangedSourceAAV4(" in source,
            "runner selector has no matching v4 Go test",
        )
        self.assertTrue(
            '"HATRIE_CH030_DYNAMIC_MAP_EXISTS_AA_V4"' in source,
            "v4 Go test has no one-shot environment guard",
        )

    def test_go_schedule_has_a_focused_non_benchmark_test(self) -> None:
        root = Path(__file__).resolve().parents[1]
        source = (root / "hat/hatSql/ch030_dynamic_map_exists_aa_test.go").read_text(
            encoding="utf-8"
        )

        self.assertTrue(
            "func TestCH030DynamicMapExistsAAV4Schedule(" in source,
            "v4 schedule has no focused Go verification test",
        )

    def test_receipt_is_durable_and_never_overwritten(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-ch030-v4-receipt-") as temp:
            repo = Path(temp)
            receipt = v4.write_schedule_receipt(
                repo, started_at="2026-12-17T00:00:00Z"
            )
            before = receipt.read_bytes()
            payload = json.loads(before)

            self.assertEqual(receipt, repo / v4.RECEIPT_PATH)
            self.assertEqual(payload["schedule"], "FTS-011-v4")
            self.assertEqual(payload["started_at"], "2026-12-17T00:00:00Z")
            self.assertEqual(payload["rows"], [10_000])
            self.assertEqual(payload["presence_percentages"], [10, 75])
            self.assertEqual(payload["path_counts"], [2, 8, 32])
            self.assertEqual(payload["blocks_per_cell"], 8)
            self.assertEqual(payload["arm_duration"], "1s")
            with self.assertRaises(FileExistsError):
                v4.write_schedule_receipt(
                    repo, started_at="2026-12-17T00:01:00Z"
                )
            self.assertEqual(receipt.read_bytes(), before)

    def test_host_gate_deferral_does_not_create_receipt_or_run(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-ch030-v4-gate-") as temp:
            repo = Path(temp)
            runner = Mock()
            host = Mock(return_value=(HostSample(9, 1, 1, 1, 32), ("load1",)))

            self.assertEqual(
                v4.run_schedule(repo, inspect_host=host, runner=runner),
                0,
            )

            host.assert_called_once_with()
            runner.assert_not_called()
            self.assertFalse((repo / v4.RECEIPT_PATH).exists())

    def test_existing_receipt_refuses_before_host_gate_or_runner(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-ch030-v4-once-") as temp:
            repo = Path(temp)
            receipt = v4.write_schedule_receipt(
                repo, started_at="2026-12-17T00:00:00Z"
            )
            before = receipt.read_bytes()
            host = Mock(side_effect=AssertionError("host sampled"))
            runner = Mock()

            self.assertEqual(
                v4.run_schedule(repo, inspect_host=host, runner=runner),
                2,
            )

            host.assert_not_called()
            runner.assert_not_called()
            self.assertEqual(receipt.read_bytes(), before)

    def test_host_gate_error_does_not_create_receipt_or_run(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-ch030-v4-error-") as temp:
            repo = Path(temp)
            host = Mock(side_effect=OSError("fixture host unavailable"))
            runner = Mock()

            self.assertEqual(
                v4.run_schedule(repo, inspect_host=host, runner=runner),
                1,
            )

            host.assert_called_once_with()
            runner.assert_not_called()
            self.assertFalse((repo / v4.RECEIPT_PATH).exists())

    def test_passing_gate_writes_receipt_immediately_before_runner(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-ch030-v4-start-") as temp:
            repo = Path(temp)
            events = []
            host = Mock(
                side_effect=lambda: (
                    events.append("gate") or HostSample(1, 1, 1, 1, 32),
                    (),
                )
            )

            def runner(command, *, cwd, env, check):
                events.append(("runner", (repo / v4.RECEIPT_PATH).exists()))
                self.assertEqual(cwd, repo)
                self.assertEqual(env[v4.RUN_ENV], "1")
                self.assertFalse(check)
                return Mock(returncode=7)

            self.assertEqual(
                v4.run_schedule(
                    repo,
                    inspect_host=host,
                    runner=runner,
                    started_at="2026-12-17T00:00:00Z",
                ),
                7,
            )

            self.assertEqual(events, ["gate", ("runner", True)])

    def test_main_runs_the_v4_schedule(self) -> None:
        with patch.object(v4, "run_schedule", return_value=9) as run:
            self.assertEqual(v4.main(), 9)

        run.assert_called_once_with(Path(__file__).resolve().parents[1])


if __name__ == "__main__":
    unittest.main()
