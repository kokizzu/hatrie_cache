from __future__ import annotations

import unittest

from summarize_sql6_packed_count_aa import WORKLOADS, parse_samples, summarize


def benchmark_log(*, unstable: bool = False, memory_drift: bool = False) -> str:
    lines: list[str] = []
    for workload_index, workload in enumerate(WORKLOADS):
        for pair in range(1, 9):
            base = 100 + pair % 3
            for arm in ("A", "B"):
                ns_per_op = base
                if unstable and workload_index == 0 and pair == 8 and arm == "A":
                    ns_per_op = 200
                allocs = 20
                if memory_drift and workload_index == 0 and pair == 8 and arm == "B":
                    allocs = 21
                lines.append(
                    "BenchmarkSQL6PackedCountCurrentPathAA/"
                    f"{workload}/pair_{pair:02d}/arm_{arm}\t1\t{ns_per_op}\tns/op\t5328 B/op\t{allocs} allocs/op"
                )
    return "\n".join(lines) + "\n"


class SQL6PackedCountAASummaryTests(unittest.TestCase):
    def test_parses_all_registered_pairs_and_arms(self) -> None:
        samples = parse_samples(benchmark_log())
        self.assertEqual(len(samples), 8)
        self.assertEqual(len(samples[WORKLOADS[0]]), 8)
        self.assertEqual(set(samples[WORKLOADS[0]][1]), {"A", "B"})

    def test_stable_current_path_arms_pass(self) -> None:
        result = summarize(benchmark_log())
        self.assertEqual(len(result), 8)
        self.assertTrue(all(not item.failures for item in result))

    def test_unstable_arm_and_pair_ratios_fail(self) -> None:
        result = summarize(benchmark_log(unstable=True))
        self.assertTrue(result[0].failures)
        self.assertGreater(result[0].spread_a, 5)
        self.assertGreater(result[0].spread_ratio, 5)

    def test_resource_drift_fails(self) -> None:
        result = summarize(benchmark_log(memory_drift=True))
        self.assertTrue(any("bytes/op" in failure for failure in result[0].failures))

    def test_missing_pair_is_harness_error(self) -> None:
        lines = benchmark_log().splitlines()
        with self.assertRaisesRegex(ValueError, "missing arm"):
            parse_samples("\n".join(lines[:-1]))

    def test_unanchored_or_malformed_sql6_record_is_harness_error(self) -> None:
        with self.assertRaisesRegex(ValueError, "unrecognized SQL6 benchmark record"):
            parse_samples("BenchmarkSQL6PackedCountCurrentPathAA/packed_4096_75pct_null/pair_01/arm_A 1 100 ns/op\n")


if __name__ == "__main__":
    unittest.main()
