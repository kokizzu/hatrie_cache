#!/usr/bin/env python3
"""Exercise reviewed cleanup for Makefile split plans in /tmp."""

from __future__ import annotations

import os
import subprocess
import sys
import unittest
import uuid
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPTS))

from cleanup_makefile_split_plans import apply, plan  # noqa: E402


class SplitPlanCleanupTest(unittest.TestCase):
    def setUp(self) -> None:
        token = uuid.uuid4().hex
        self.target = Path(f"/tmp/hatrie-makefile-cleanup-test-{token}.plan.json")
        self.selection = Path(f"/tmp/hatrie-makefile-cleanup-test-{token}.plan")
        self.sentinel = Path(f"/tmp/hatrie-makefile-cleanup-sentinel-{token}.plan.json")
        self.legacy = Path(f"/tmp/hatrie-makefile-cleanup-legacy-{token}.plan.json")
        self.target.write_text('{"owned":"fixture"}\n', encoding="utf-8")
        self.sentinel.write_text('{"owned":"keep"}\n', encoding="utf-8")
        self.legacy.write_text(
            '{"operation":"extract-section-to-include","status":"applied",'
            '"source":"Makefile","destination":"make/fixture.mk"}\n',
            encoding="utf-8",
        )
        os.chmod(self.target, 0o600)
        os.chmod(self.sentinel, 0o600)
        os.chmod(self.legacy, 0o664)

    def tearDown(self) -> None:
        for path in (self.target, self.selection, self.sentinel, self.legacy):
            path.unlink(missing_ok=True)

    def test_secure_makes_owned_split_plan_private(self) -> None:
        result = subprocess.run(
            [
                sys.executable,
                str(SCRIPTS / "cleanup_makefile_split_plans.py"),
                "secure",
                "--paths",
                str(self.legacy),
            ],
            check=False,
            capture_output=True,
            text=True,
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.legacy.stat().st_mode & 0o777, 0o600)

    def test_apply_removes_only_reviewed_unchanged_plan(self) -> None:
        plan(self.selection, [self.target])
        self.assertTrue(self.target.exists())
        self.assertTrue(self.sentinel.exists())

        apply(self.selection)

        self.assertFalse(self.target.exists())
        self.assertFalse(self.selection.exists())
        self.assertTrue(self.sentinel.exists())

    def test_apply_refuses_changed_plan_without_removing_it(self) -> None:
        plan(self.selection, [self.target])
        self.target.write_text('{"owned":"changed"}\n', encoding="utf-8")

        with self.assertRaises(ValueError):
            apply(self.selection)

        self.assertTrue(self.target.exists())
        self.assertTrue(self.selection.exists())
        self.assertTrue(self.sentinel.exists())

    def test_plan_refuses_paths_outside_tmp(self) -> None:
        with self.assertRaises(ValueError):
            plan(self.selection, [Path("/etc/passwd")])

        self.assertFalse(self.selection.exists())
        self.assertTrue(self.target.exists())
        self.assertTrue(self.sentinel.exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)
