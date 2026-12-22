#!/usr/bin/env python3
"""Focused tests for the M052ae paired A/A controller."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from m052ae_left_paired_aa import (
    EVIDENCE_DIR,
    RECEIPT_PATH,
    SCHEDULE_ID,
    TEST_RUN,
    build_runner_command,
    is_candidate_process,
    inspect_m052ae_host_gate,
    read_receipt,
    receipt_blocks_retry,
    write_receipt,
)


class M052aeLeftPairedAAControllerTests(unittest.TestCase):
    def test_schedule_003_has_an_isolated_receipt_namespace(self) -> None:
        self.assertEqual(SCHEDULE_ID, "PREREG-M052AE-LEFT-PAIRED-AA-003")
        self.assertEqual(
            EVIDENCE_DIR,
            "recovery-artifacts/m052ae-left-paired-aa-20261223-s003",
        )
        self.assertEqual(
            RECEIPT_PATH,
            "recovery-artifacts/m052ae-left-paired-aa-20261223-s003/paired-aa-control-receipt.json",
        )

    def test_host_gate_uses_strict_load_limit_and_inclusive_runnable_limit(self) -> None:
        sample, failures = inspect_m052ae_host_gate("7.99 7.99 7.99 8/100 1", 32)
        self.assertEqual(failures, ())
        self.assertEqual(sample.runnable, 8)

        _, failures = inspect_m052ae_host_gate("8 1 1 1/100 1", 32)
        self.assertIn("load1", failures)
        _, failures = inspect_m052ae_host_gate("1 1 1 9/100 1", 32)
        self.assertIn("runnable", failures)
        _, failures = inspect_m052ae_host_gate("1 1 1 1/100 1", 16)
        self.assertIn("cpus", failures)

    def test_runner_is_one_pinned_go_test_process(self) -> None:
        command = build_runner_command(Path("/repo"))
        self.assertIn("/repo/scripts/optimization_go_test_runner.py", command)
        self.assertEqual(command[command.index("--package") + 1], "./hat/hatSql")
        self.assertEqual(command[command.index("--run") + 1], TEST_RUN)
        self.assertEqual(command[command.index("--cpu") + 1], "1")
        self.assertEqual(command[command.index("--gomaxprocs") + 1], "1")
        self.assertIn("--pin-one-cpu", command)
        self.assertIn("--verbose", command)
        self.assertIn(EVIDENCE_DIR, command)

    def test_competing_runner_requires_same_checkout(self) -> None:
        repo = Path("/repo")
        self.assertTrue(
            is_candidate_process(
                "python3 /repo/scripts/optimization_go_test_runner.py --mode test",
                Path("/repo"),
                repo,
            )
        )
        self.assertTrue(is_candidate_process("go test ./hat/hatSql", Path("/repo"), repo))
        self.assertFalse(
            is_candidate_process("go test ./other", Path("/other"), repo)
        )
        self.assertFalse(
            is_candidate_process("make test", Path("/repo"), repo)
        )

    def test_receipt_is_atomic_and_closes_the_schedule_after_measurement(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hatrie-m052ae-controller-test.") as scratch:
            repo = Path(scratch)
            receipt = {"schedule": "paired-aa-002", "status": "running"}
            write_receipt(repo, receipt)
            self.assertEqual(read_receipt(repo), receipt)
            self.assertEqual(list(repo.rglob(".m052ae-left-paired-aa-receipt-*.tmp")), [])
            self.assertTrue(receipt_blocks_retry(receipt))
            self.assertTrue(receipt_blocks_retry({"status": "closed"}))
            self.assertTrue(receipt_blocks_retry({"status": "passed"}))
            self.assertFalse(receipt_blocks_retry({"status": "deferred"}))
            self.assertFalse(receipt_blocks_retry({"status": "retryable_error"}))
            self.assertFalse(receipt_blocks_retry(None))


if __name__ == "__main__":
    unittest.main()
