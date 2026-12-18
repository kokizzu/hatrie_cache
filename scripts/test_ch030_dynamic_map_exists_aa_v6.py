"""Acceptance tests for the preregistered CH-030 v6 one-shot wrapper."""

import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

from t_u50_benchmark_gate import HostSample
import ch030_dynamic_map_exists_aa_v6 as v6


class CH030DynamicMapExistsAAV6Tests(unittest.TestCase):
    def test_schedule_matches_preregistration(self) -> None:
        self.assertEqual(v6.ROW_COUNTS, (10_000,))
        self.assertEqual(v6.PRESENCE_PERCENTAGES, (10, 75))
        self.assertEqual(v6.PATH_COUNTS, (2, 8, 32))
        self.assertEqual(v6.BLOCK_COUNT, 8)
        self.assertEqual(v6.ARM_DURATION, "1s")
        self.assertEqual(v6.RESOURCE_SAMPLES, 8)
        self.assertEqual(v6.RESOURCE_QUERIES, 4)
        self.assertEqual(v6.EVIDENCE_DIR, "recovery-artifacts/ch030-dynamic-map-exists-20261218-v6")
        self.assertEqual(v6.RECEIPT_PATH, f"{v6.EVIDENCE_DIR}/aa-schedule-v6.json")
        self.assertEqual(v6.TEST_RUN, r"^TestCH030DynamicMapExistsUnchangedSourceAAV6$")

    def test_block_order_alternates_and_rejects_out_of_range(self) -> None:
        abba = ("A", "B", "B", "A")
        baab = ("B", "A", "A", "B")
        self.assertEqual([v6.block_order(index) for index in range(v6.BLOCK_COUNT)], [abba, baab] * 4)
        for index in (-1, v6.BLOCK_COUNT):
            with self.subTest(index=index), self.assertRaises(ValueError):
                v6.block_order(index)

    def test_runner_uses_isolated_pinned_v6_test(self) -> None:
        root = Path("/repo")
        command = v6.build_runner_command(root)
        self.assertEqual(command[0], sys.executable)
        self.assertIn(str(root / "scripts/optimization_go_test_runner.py"), command)
        self.assertEqual(command[command.index("--mode") + 1], "test")
        self.assertEqual(command[command.index("--package") + 1], "./hat/hatSql")
        self.assertEqual(command[command.index("--run") + 1], v6.TEST_RUN)
        self.assertEqual(command[command.index("--cpu") + 1], "1")
        self.assertEqual(command[command.index("--gomaxprocs") + 1], "1")
        self.assertIn("--pin-one-cpu", command)
        self.assertEqual(command[command.index("--evidence") + 1], v6.EVIDENCE_DIR)

    def test_runner_selector_has_guarded_go_test(self) -> None:
        root = Path(__file__).resolve().parents[1]
        source = (root / "hat/hatSql/ch030_dynamic_map_exists_aa_v6_test.go").read_text(encoding="utf-8")
        self.assertIn("func TestCH030DynamicMapExistsUnchangedSourceAAV6(", source)
        self.assertIn('"HATRIE_CH030_DYNAMIC_MAP_EXISTS_AA_V6"', source)

    def test_receipt_is_durable_and_never_overwritten(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-ch030-v6-receipt-") as temp:
            repo = Path(temp)
            receipt = v6.write_schedule_receipt(repo, started_at="2026-12-18T00:00:00Z")
            before = receipt.read_bytes()
            payload = json.loads(before)
            self.assertEqual(receipt, repo / v6.RECEIPT_PATH)
            self.assertEqual(payload["schedule"], "FTS-011-v6")
            self.assertEqual(payload["started_at"], "2026-12-18T00:00:00Z")
            self.assertEqual(payload["rows"], [10_000])
            self.assertEqual(payload["presence_percentages"], [10, 75])
            self.assertEqual(payload["path_counts"], [2, 8, 32])
            self.assertEqual(payload["blocks_per_cell"], 8)
            self.assertEqual(payload["arm_duration"], "1s")
            self.assertEqual(payload["resource_samples"], 8)
            self.assertEqual(payload["resource_queries"], 4)
            with self.assertRaises(FileExistsError):
                v6.write_schedule_receipt(repo, started_at="2026-12-18T00:01:00Z")
            self.assertEqual(receipt.read_bytes(), before)

    def test_host_gate_deferral_does_not_create_receipt_or_run(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-ch030-v6-gate-") as temp:
            repo = Path(temp)
            runner = Mock()
            host = Mock(return_value=(HostSample(9, 1, 1, 1, 32), ("load1",)))
            self.assertEqual(v6.run_schedule(repo, inspect_host=host, runner=runner), 0)
            host.assert_called_once_with()
            runner.assert_not_called()
            self.assertFalse((repo / v6.RECEIPT_PATH).exists())

    def test_existing_receipt_refuses_before_host_gate_or_runner(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-ch030-v6-once-") as temp:
            repo = Path(temp)
            receipt = v6.write_schedule_receipt(repo, started_at="2026-12-18T00:00:00Z")
            before = receipt.read_bytes()
            host = Mock(side_effect=AssertionError("host sampled"))
            runner = Mock()
            self.assertEqual(v6.run_schedule(repo, inspect_host=host, runner=runner), 2)
            host.assert_not_called()
            runner.assert_not_called()
            self.assertEqual(receipt.read_bytes(), before)

    def test_host_gate_error_does_not_create_receipt_or_run(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-ch030-v6-error-") as temp:
            repo = Path(temp)
            host = Mock(side_effect=OSError("fixture host unavailable"))
            runner = Mock()
            self.assertEqual(v6.run_schedule(repo, inspect_host=host, runner=runner), 1)
            host.assert_called_once_with()
            runner.assert_not_called()
            self.assertFalse((repo / v6.RECEIPT_PATH).exists())

    def test_passing_gate_writes_receipt_before_runner(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-ch030-v6-start-") as temp:
            repo = Path(temp)
            events = []
            host = Mock(side_effect=lambda: (events.append("gate") or HostSample(1, 1, 1, 1, 32), ()))

            def runner(command, *, cwd, env, check):
                events.append(("runner", (repo / v6.RECEIPT_PATH).exists()))
                self.assertEqual(cwd, repo)
                self.assertEqual(env[v6.RUN_ENV], "1")
                self.assertFalse(check)
                return Mock(returncode=7)

            self.assertEqual(
                v6.run_schedule(repo, inspect_host=host, runner=runner, started_at="2026-12-18T00:00:00Z"),
                7,
            )
            self.assertEqual(events, ["gate", ("runner", True)])

    def test_main_runs_v6_schedule(self) -> None:
        with patch.object(v6, "run_schedule", return_value=9) as run:
            self.assertEqual(v6.main(), 9)
        run.assert_called_once_with(Path(__file__).resolve().parents[1])


if __name__ == "__main__":
    unittest.main()
