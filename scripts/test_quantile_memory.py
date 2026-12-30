import unittest
from unittest.mock import patch

import quantile_memory as memory


class ClassAccounting(unittest.TestCase):
    def test_original_gate_still_rejects_separated_retention_growth(self):
        def observe(command, shape, phase, arm, classes):
            self.assertFalse(classes)
            return (80, 100, 55 if arm == "C" else 50, 0), "same"

        with patch.object(memory.sys, "argv", ["quantile_memory.py"]), \
                patch.object(memory, "observe", side_effect=observe) as calls, patch("builtins.print"):
            with self.assertRaisesRegex(SystemExit, "memory gate failed"):
                memory.main()
            self.assertEqual(calls.call_count, 72)

    def setUp(self):
        self.sample = dict(heap=88, objects=4, mallocs=10, frees=6, total=128,
                           classes=[[0, 0, 0], [8, 4, 3], [16, 2, 1]])

    def test_remainder_and_tiny_counters(self):
        self.assertEqual(memory.live_bytes(self.sample), {8: 8, 16: 16, "other": 64})

    def test_all_classified(self):
        self.sample.update(heap=24, total=64, objects=2, mallocs=8)
        self.assertEqual(memory.live_bytes(self.sample)["other"], 0)

    def test_reject_inconsistent_accounting(self):
        for field, value in (("heap", 20), ("heap", 100), ("total", 60), ("objects", 3),
                             ("mallocs", 11), ("classes", [[0, 0, 0], [8, 1, 2]]),
                             ("classes", [[0, 0, 0], [8, 1, 0], [8, 1, 0]])):
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                memory.live_bytes(dict(self.sample, **{field: value}))

    def test_negative_change(self):
        later = dict(self.sample, heap=80, frees=7, objects=3,
                     classes=[[0, 0, 0], [8, 4, 4], [16, 2, 1]])
        self.assertEqual(memory.class_changes(self.sample, later), {8: -8, 16: 0, "other": 0})
