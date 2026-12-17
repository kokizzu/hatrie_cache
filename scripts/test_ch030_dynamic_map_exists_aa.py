"""Test that the closed CH-030 v2 A/A entry point cannot be replayed."""

import io
import unittest
from unittest.mock import patch

import ch030_dynamic_map_exists_aa as v2


class CH030DynamicMapExistsAATests(unittest.TestCase):
    def test_closed_v2_refuses_before_host_sampling_or_runner(self) -> None:
        with (
            patch.object(v2, "inspect_current_host", side_effect=AssertionError("host sampled")) as host,
            patch.object(v2.subprocess, "run") as runner,
            patch("sys.stderr", new_callable=io.StringIO) as stderr,
        ):
            self.assertEqual(v2.main(), 2)

        host.assert_not_called()
        runner.assert_not_called()
        self.assertIn("closed", stderr.getvalue().lower())


if __name__ == "__main__":
    unittest.main()
