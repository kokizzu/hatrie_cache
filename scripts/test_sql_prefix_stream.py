import unittest

import sql_prefix_stream as scan


class PrefixControls(unittest.TestCase):
    def run_gate(self, drift=None, increase=None):
        self.calls = []

        def run(arm, index):
            self.calls.append(arm)
            row = dict.fromkeys(scan.CASES, (100, 10))
            if index == 7:
                row["empty"] = (drift if arm == "primary" else increase) or (100, 10)
            return row

        return scan.qualify(run)

    def test_no_overlay_on_control_drift(self):
        for delta in [(99, 10), (100, 11)]:
            with self.assertRaisesRegex(ValueError, "unstable.*empty"):
                self.run_gate(drift=delta)
            self.assertEqual(self.calls, ["primary"] * 8)

    def test_each_counter_matters(self):
        for delta in [(101, 9), (99, 11)]:
            with self.assertRaisesRegex(ValueError, "increase.*empty"):
                self.run_gate(increase=delta)

    def test_ties(self):
        self.run_gate()
        self.assertEqual(self.calls, ["primary"] * 8 + ["stream"] * 8)
