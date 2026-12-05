#!/usr/bin/env python3
"""Regression tests for publication status parsing."""

from types import SimpleNamespace
import unittest
from unittest.mock import patch

import optimization_publication


class RemoteMasterHashTest(unittest.TestCase):
    def test_ssh_warning_does_not_replace_remote_hash(self) -> None:
        expected = "30e6f0151d72b2d3522ff326a8c684c27f81a077"
        result = SimpleNamespace(
            returncode=0,
            stdout=f"{expected}\trefs/heads/master\n",
            stderr="X11 forwarding request failed on channel 0\n",
        )
        with patch.object(optimization_publication.subprocess, "run", return_value=result):
            self.assertEqual(optimization_publication.remote_master_hash(), expected)


if __name__ == "__main__":
    unittest.main()
