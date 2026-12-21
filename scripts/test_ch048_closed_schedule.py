from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
from pathlib import Path


class CH048ClosedScheduleTests(unittest.TestCase):
    def test_closed_schedule_001_legacy_entry_point_refuses_to_run(self) -> None:
        repo = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory(prefix="hatrie-ch048-closed-mode-") as directory:
            stub_python = Path(directory) / "python3"
            stub_python.write_text("#!/bin/sh\nexit 91\n", encoding="utf-8")
            stub_python.chmod(0o700)
            environment = os.environ.copy()
            environment["CH048_BETWEEN_BENCH_MODE"] = "dynamic-aa"
            environment["PATH"] = f"{directory}:{environment['PATH']}"
            result = subprocess.run(
                ["bash", str(repo / "scripts/benchmark-ch048-between.sh")],
                cwd=repo,
                env=environment,
                capture_output=True,
                check=False,
                text=True,
            )

        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        self.assertIn("schedule 001 is closed", result.stderr)


if __name__ == "__main__":
    unittest.main()
