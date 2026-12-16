#!/usr/bin/env python3
"""Regression coverage for splitting a non-root Makefile module."""

from __future__ import annotations

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).with_name("split_makefile_section.py")


class SplitMakefileModuleTest(unittest.TestCase):
    def test_plan_accepts_source_and_apply_verify_infer_it_from_plan(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hatrie-split-module-") as directory:
            root = Path(directory)
            source = root / "parent.mk"
            module = root / "child.mk"
            plan = root / "plan.json"
            original = (
                b"# before\n"
                b"\n"
                b"# selected section\n"
                b".PHONY: fixture-target\n"
                b"fixture-target:\n"
                b"\t@echo fixture\n"
                b"\n"
                b"# next section\n"
                b"after-target:\n"
                b"\t@echo after\n"
            )
            source.write_bytes(original)

            base = [sys.executable, str(SCRIPT)]
            plan_args = [
                "--source",
                str(source),
                "--plan",
                str(plan),
            ]
            plan_result = subprocess.run(
                base
                + [
                    "plan",
                    *plan_args,
                    "--heading",
                    "# selected section",
                    "--end-anchor",
                    "# next section",
                    "--destination",
                    str(module),
                    "--include-line",
                    f"include {module}",
                    "--preview-target",
                    "fixture-target",
                ],
                cwd=root,
                check=False,
                capture_output=True,
                text=True,
            )
            self.assertEqual(plan_result.returncode, 0, plan_result.stderr)
            self.assertEqual(plan.stat().st_mode & 0o777, 0o600)

            wrong_source = root / "other.mk"
            mismatch = subprocess.run(
                base
                + [
                    "verify",
                    "--plan",
                    str(plan),
                    "--source",
                    str(wrong_source),
                ],
                cwd=root,
                check=False,
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(mismatch.returncode, 0)
            self.assertIn("does not match the plan source", mismatch.stderr)
            self.assertFalse(wrong_source.exists())

            for action in ("apply", "verify"):
                result = subprocess.run(
                    base + [action, "--plan", str(plan)],
                    cwd=root,
                    check=False,
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(result.returncode, 0, result.stderr)

            expected_module = (
                b"# selected section\n"
                + original.split(b"# next section")[0]
                .split(b"# selected section\n", 1)[1]
                .rstrip(b"\n")
                + b"\n"
            )
            self.assertEqual(module.read_bytes(), expected_module)
            self.assertIn(f"include {module}\n\n# next section\n".encode(), source.read_bytes())

    def test_omitted_source_keeps_root_makefile_default(self) -> None:
        with tempfile.TemporaryDirectory(prefix="hatrie-split-root-") as directory:
            root = Path(directory)
            source = root / "Makefile"
            module = root / "child.mk"
            plan = root / "plan.json"
            source.write_bytes(
                b"# before\n"
                b"\n"
                b"# selected section\n"
                b"fixture-target:\n"
                b"\t@echo fixture\n"
                b"\n"
                b"# next section\n"
                b"after-target:\n"
                b"\t@echo after\n"
            )
            base = [sys.executable, str(SCRIPT)]
            plan_result = subprocess.run(
                base
                + [
                    "plan",
                    "--plan",
                    str(plan),
                    "--heading",
                    "# selected section",
                    "--end-anchor",
                    "# next section",
                    "--destination",
                    str(module),
                    "--include-line",
                    f"include {module}",
                    "--preview-target",
                    "fixture-target",
                ],
                cwd=root,
                check=False,
                capture_output=True,
                text=True,
            )
            self.assertEqual(plan_result.returncode, 0, plan_result.stderr)

            for action in ("apply", "verify"):
                result = subprocess.run(
                    base + [action, "--plan", str(plan)],
                    cwd=root,
                    check=False,
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(result.returncode, 0, result.stderr)

            self.assertIn(f"include {module}\n\n# next section\n".encode(), source.read_bytes())


if __name__ == "__main__":
    unittest.main()
