import unittest

import sql_prefix_stream as scan


class PrefixControls(unittest.TestCase):
    def test_isolated_samples_require_timer_lifecycle(self):
        start = "prefix timer stopped\nprefix warmup complete\n"
        rows = "".join(f"prefix32 {case} 96 4\n" for case in scan.CASES)
        end = "prefix timer restored\n"
        self.assertEqual(scan.isolated_samples(start + rows + end), dict.fromkeys(scan.CASES, (96, 4)))
        for bad in (rows + end, start + rows, start + rows + end * 2, start + end + rows,
                    rows + start + end, start + rows + rows + end, start + end):
            with self.assertRaises(RuntimeError):
                scan.isolated_samples(bad)

    def test_profile_cases(self):
        output = "".join(f"prefix32 {name} 120 5\nscanstack {96*i} {4*i} query\n"
                         for i, name in enumerate(scan.CASES, 1))
        self.assertEqual(scan.case_profiles(output), dict.fromkeys(scan.CASES, {"query": (96, 4)}))
        with self.assertRaisesRegex(RuntimeError, "missing or duplicate"):
            scan.case_profiles(output.split("prefix32 short")[0])
        with self.assertRaises(ValueError):
            scan.case_profiles(output.replace("scanstack 96 4 query", ""))

    def test_profile_gate(self):
        def runner(arm, i):
            self.calls.append(arm)
            stacks = dict.fromkeys(scan.CASES, {"query": (96, 4)})
            raw = dict.fromkeys(scan.CASES, (120, 5))
            if i == 7:
                if arm == "primary" and self.drift:
                    stacks["late"] = {"different": (96, 4)}
                if arm == "stream":
                    raw["short"] = (144, 6)
            return raw, stacks

        self.calls, self.drift = [], True
        with self.assertRaisesRegex(ValueError, "unstable.*late"):
            scan.qualify_profiles(runner)
        self.assertEqual(self.calls, ["primary"] * 8)
        self.calls, self.drift = [], False
        with self.assertRaisesRegex(ValueError, "increase.*short"):
            scan.qualify_profiles(runner)
        self.assertEqual(self.calls, ["primary"] * 8 + ["stream"] * 8)

    def test_stack_deltas(self):
        self.assertEqual(scan.stack_delta({"same": (24, 1), "new": (48, 2)}, {"same": (24, 1)}),
                         {"new": (48, 2)})
        for current in [{}, {"same": (16, 1)}, {"same": (24, 0)}]:
            with self.assertRaises(ValueError):
                scan.stack_delta(current, {"same": (24, 1)})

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
