"""Test the registered CH-030 unchanged-source A/A schedule wrapper."""

from pathlib import Path
import sys
import unittest

from ch030_dynamic_map_exists_aa import (
    ARM_DURATION,
    EVIDENCE_DIR,
    PAIR_COUNT,
    PATH_COUNTS,
    PRESENCE_PERCENTAGES,
    ROW_COUNTS,
    TEST_RUN,
    build_runner_command,
)


class CH030DynamicMapExistsAATests(unittest.TestCase):
    def test_schedule_matches_preregistration(self) -> None:
        self.assertEqual(ROW_COUNTS, (1024, 10_000))
        self.assertEqual(PRESENCE_PERCENTAGES, (10, 75))
        self.assertEqual(PATH_COUNTS, (1, 2, 8, 32))
        self.assertEqual(PAIR_COUNT, 6)
        self.assertEqual(ARM_DURATION, "1s")
        self.assertEqual(
            EVIDENCE_DIR,
            "recovery-artifacts/ch030-dynamic-map-exists-20261213",
        )

    def test_runner_uses_the_isolated_one_cpu_test_path(self) -> None:
        root = Path("/repo")
        command = build_runner_command(root)

        self.assertEqual(command[0], sys.executable)
        self.assertIn(str(root / "scripts/optimization_go_test_runner.py"), command)
        self.assertEqual(command[command.index("--mode") + 1], "test")
        self.assertEqual(command[command.index("--package") + 1], "./hat/hatSql")
        self.assertEqual(command[command.index("--run") + 1], TEST_RUN)
        self.assertEqual(command[command.index("--cpu") + 1], "1")
        self.assertEqual(command[command.index("--gomaxprocs") + 1], "1")
        self.assertEqual(command[command.index("--evidence") + 1], EVIDENCE_DIR)


if __name__ == "__main__":
    unittest.main()
