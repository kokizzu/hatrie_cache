#!/usr/bin/env python3
"""Tests for the preregistered M052aa join-frame one-shot controller."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from m052aa_join_frame_aa import (
    EVIDENCE_DIR,
    TEST_RUN,
    build_runner_command,
    inspect_m052aa_host_gate,
    is_candidate_process,
    read_receipt,
    receipt_blocks_retry,
    write_receipt,
)


class M052AAJoinFrameAAControllerTests(unittest.TestCase):
    def test_host_gate_uses_strict_load_and_inclusive_runnable_limits(self) -> None:
        sample, failures = inspect_m052aa_host_gate("7.99 7.99 7.99 8/100 1", 32)
        self.assertEqual(failures, ())
        self.assertEqual(sample.runnable, 8)

        _, failures = inspect_m052aa_host_gate("8.00 1 1 1/100 1", 32)
        self.assertIn("load1", failures)
        _, failures = inspect_m052aa_host_gate("1 1 1 9/100 1", 32)
        self.assertIn("runnable", failures)
        _, failures = inspect_m052aa_host_gate("1 1 1 1/100 1", 16)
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

    def test_only_same_checkout_go_runners_block_start(self) -> None:
        repo = Path("/repo")
        self.assertTrue(
            is_candidate_process(
                "python3 /repo/scripts/optimization_go_test_runner.py --mode test",
                Path("/repo"),
                repo,
            )
        )
        self.assertTrue(is_candidate_process("go test ./hat/hatSql", Path("/repo"), repo))
        self.assertTrue(
            is_candidate_process(
                "go test ./hat/hatSql", Path("/repo/hat/hatSql"), repo
            )
        )
        self.assertFalse(is_candidate_process("go test ./hat/hatSql", Path("/other"), repo))
        self.assertFalse(is_candidate_process("make test", Path("/repo"), repo))

    def test_receipt_is_atomic_and_blocks_replay_after_schedule_start(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hatrie-m052aa-controller-test.") as scratch:
            repo = Path(scratch)
            receipt = {"schedule": "paired-aa-002", "status": "running"}
            write_receipt(repo, receipt)
            self.assertEqual(read_receipt(repo), receipt)
            self.assertEqual(list(repo.rglob(".m052aa-join-frame-receipt-*.tmp")), [])

        self.assertTrue(receipt_blocks_retry({"status": "running"}))
        self.assertTrue(receipt_blocks_retry({"status": "closed"}))
        self.assertTrue(receipt_blocks_retry({"status": "passed"}))
        self.assertFalse(receipt_blocks_retry({"status": "deferred"}))
        self.assertFalse(receipt_blocks_retry({"status": "retryable_error"}))
        self.assertFalse(receipt_blocks_retry(None))


if __name__ == "__main__":
    unittest.main()
