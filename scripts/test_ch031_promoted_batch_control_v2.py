from __future__ import annotations

import unittest

from ch031_promoted_batch_control_v2 import ArmRecord, evaluate_candidate, evaluate_control, parse_arm_records


def records(phase: str, workload: int, first: list[float], second: list[float], *, bytes_op: int = 752, allocs_op: int = 4) -> list[ArmRecord]:
    result = []
    for pair, (left, right) in enumerate(zip(first, second), start=1):
        if phase == "control":
            left_side, right_side = "same_a", "same_b"
            left_time, right_time = left, right
        elif pair % 2:
            left_side, right_side = "baseline", "candidate"
            left_time, right_time = left, right
        else:
            left_side, right_side = "candidate", "baseline"
            left_time, right_time = right, left
        result.append(ArmRecord(workload, phase, pair, left_side, left_time, bytes_op, allocs_op))
        result.append(ArmRecord(workload, phase, pair, right_side, right_time, bytes_op, allocs_op))
    return result


class PromotedBatchControlV2Tests(unittest.TestCase):
    def test_parse_machine_records_and_ignore_go_noise(self) -> None:
        parsed = parse_arm_records(
            "=== RUN TestCH031PromotedBatchControlV2\n"
            "    ch031_promoted_batch_control_v2_test.go:72: "
            "CH031V2 arm workload=1 phase=control pair=1 side=same_a ns/op=100.5 B/op=752 allocs/op=4\n"
            "PASS\n"
        )
        self.assertEqual(
            parsed,
            [ArmRecord(1, "control", 1, "same_a", 100.5, 752, 4)],
        )

    def test_parse_rejects_malformed_machine_record(self) -> None:
        with self.assertRaisesRegex(ValueError, "malformed CH031V2 arm"):
            parse_arm_records("CH031V2 arm workload=1 phase=control pair=x side=same_a ns/op=100 B/op=752 allocs/op=4")

    def test_parse_rejects_zero_time(self) -> None:
        with self.assertRaisesRegex(ValueError, "invalid CH031V2 ns/op"):
            parse_arm_records("CH031V2 arm workload=1 phase=control pair=1 side=same_a ns/op=0 B/op=752 allocs/op=4")

    def test_same_source_control_passes_stable_equal_resources(self) -> None:
        result = evaluate_control(records("control", 1, [100, 101, 99, 100], [100, 99, 101, 100]), 1)
        self.assertTrue(result.ok, result.reasons)

    def test_same_source_control_rejects_incomplete_pairs(self) -> None:
        arms = records("control", 1, [100, 100, 100, 100], [100, 100, 100, 100])[:-1]
        result = evaluate_control(arms, 1)
        self.assertFalse(result.ok)
        self.assertIn("pair 4 is incomplete", result.reasons)

    def test_same_source_control_rejects_unstable_arms_and_ratios(self) -> None:
        result = evaluate_control(records("control", 1, [90, 100, 100, 110], [100, 110, 90, 100]), 1)
        self.assertFalse(result.ok)
        self.assertTrue(any("spread" in reason for reason in result.reasons))

    def test_same_source_control_compares_integer_resources(self) -> None:
        arms = records("control", 1, [100] * 4, [100] * 4)
        arms[-1] = ArmRecord(1, "control", 4, "same_b", 100, 753, 4)
        result = evaluate_control(arms, 1)
        self.assertFalse(result.ok)
        self.assertIn("resource mismatch", " ".join(result.reasons))

    def test_same_source_control_rejects_resource_drift_between_pairs(self) -> None:
        arms = records("control", 1, [100] * 4, [100] * 4)
        arms[-1] = ArmRecord(1, "control", 4, "same_b", 100, 752, 5)
        result = evaluate_control(arms, 1)
        self.assertFalse(result.ok)
        self.assertIn("resource mismatch across arms", " ".join(result.reasons))

    def test_candidate_requires_five_percent_four_path_gain(self) -> None:
        result = evaluate_candidate(records("candidate", 4, [100] * 4, [94] * 4), 4)
        self.assertTrue(result.ok, result.reasons)

    def test_candidate_rejects_insufficient_gain_and_small_path_regression(self) -> None:
        insufficient = evaluate_candidate(records("candidate", 4, [100] * 4, [97] * 4), 4)
        regressed = evaluate_candidate(records("candidate", 1, [100] * 4, [104] * 4), 1)
        self.assertFalse(insufficient.ok)
        self.assertFalse(regressed.ok)


if __name__ == "__main__":
    unittest.main()
