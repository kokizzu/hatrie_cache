from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import cleanup_reviewed_recovery_artifacts as cleanup


class RecoveryArtifactCleanupTests(unittest.TestCase):
    def _fixture(self):
        temporary = tempfile.TemporaryDirectory(prefix="hatrie-recovery-cleanup-test-")
        temporary_root = Path(temporary.name)
        repository = temporary_root / "repo"
        recovery = repository / "recovery-artifacts"
        recovery.mkdir(parents=True)
        plan = temporary_root / "hatrie-recovery-cleanup-test.plan"
        return temporary, temporary_root, repository, recovery, plan

    def test_plan_apply_and_verify_remove_only_selected_file(self):
        temporary, temporary_root, repository, recovery, plan = self._fixture()
        try:
            selected = recovery / "selected.log"
            neighbor = recovery / "neighbor.log"
            selected.write_bytes(b"reviewed result\n")
            neighbor.write_bytes(b"keep\n")
            relative = Path("recovery-artifacts/selected.log")

            with patch.object(cleanup, "is_tracked", return_value=False):
                cleanup.plan(repository, [relative], plan)
                cleanup.apply(repository, plan)
                cleanup.verify(repository, [relative])

            self.assertFalse(selected.exists())
            self.assertEqual(neighbor.read_bytes(), b"keep\n")
            self.assertFalse(plan.exists())
        finally:
            temporary.cleanup()
        self.assertFalse(temporary_root.exists())

    def test_apply_refuses_changed_file_and_preserves_plan(self):
        temporary, temporary_root, repository, recovery, plan = self._fixture()
        try:
            selected = recovery / "selected.log"
            selected.write_bytes(b"before\n")
            relative = Path("recovery-artifacts/selected.log")

            with patch.object(cleanup, "is_tracked", return_value=False):
                cleanup.plan(repository, [relative], plan)
                selected.write_bytes(b"changed after preview\n")
                with self.assertRaisesRegex(ValueError, "changed since preview"):
                    cleanup.apply(repository, plan)

            self.assertEqual(selected.read_bytes(), b"changed after preview\n")
            self.assertTrue(plan.exists())
        finally:
            temporary.cleanup()
        self.assertFalse(temporary_root.exists())

    def test_plan_refuses_tracked_file(self):
        temporary, temporary_root, repository, recovery, plan = self._fixture()
        try:
            selected = recovery / "tracked.log"
            selected.write_bytes(b"keep\n")
            with patch.object(cleanup, "is_tracked", return_value=True):
                with self.assertRaisesRegex(ValueError, "tracked"):
                    cleanup.plan(repository, [Path("recovery-artifacts/tracked.log")], plan)
            self.assertTrue(selected.exists())
            self.assertFalse(plan.exists())
        finally:
            temporary.cleanup()
        self.assertFalse(temporary_root.exists())

    def test_plan_rejects_path_outside_recovery_artifacts(self):
        temporary, temporary_root, repository, recovery, plan = self._fixture()
        try:
            outside = repository / "outside.log"
            outside.write_bytes(b"keep\n")
            with self.assertRaisesRegex(ValueError, "recovery-artifacts"):
                cleanup.plan(repository, [Path("../outside.log")], plan)
            self.assertTrue(outside.exists())
            self.assertFalse(plan.exists())
        finally:
            temporary.cleanup()
        self.assertFalse(temporary_root.exists())

    def test_plan_rejects_symlink(self):
        temporary, temporary_root, repository, recovery, plan = self._fixture()
        try:
            real = recovery / "real.log"
            real.write_bytes(b"keep\n")
            selected = recovery / "linked.log"
            selected.symlink_to(real.name)
            with patch.object(cleanup, "is_tracked", return_value=False):
                with self.assertRaisesRegex(ValueError, "regular file"):
                    cleanup.plan(repository, [Path("recovery-artifacts/linked.log")], plan)
            self.assertTrue(real.exists())
            self.assertFalse(plan.exists())
        finally:
            temporary.cleanup()
        self.assertFalse(temporary_root.exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)
