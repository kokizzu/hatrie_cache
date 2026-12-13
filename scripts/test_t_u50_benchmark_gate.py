#!/usr/bin/env python3
"""Test the T-U50 benchmark host gate without launching a benchmark."""

import unittest

from t_u50_benchmark_gate import (
    BENCHMARK_EVIDENCE,
    BENCHTIME,
    SAMPLE_COUNT,
    inspect_host_gate,
)


class T_U50BenchmarkGateTests(unittest.TestCase):
    def test_preregistered_control_schedule_is_materially_longer(self) -> None:
        self.assertEqual(BENCHTIME, "3s")
        self.assertEqual(SAMPLE_COUNT, 5)
        self.assertEqual(
            BENCHMARK_EVIDENCE,
            "recovery-artifacts/t-u50-config-watch-cursor-aa-3s-20261213",
        )

    def test_thresholds_are_inclusive(self) -> None:
        sample, failures = inspect_host_gate("8 8 8 8/32 100", 32)

        self.assertEqual(sample.runnable, 8)
        self.assertEqual(sample.cpus, 32)
        self.assertEqual(failures, ())

    def test_rejects_each_exceeded_limit(self) -> None:
        _, failures = inspect_host_gate("8.1 8.2 8.3 9/40 100", 16)

        self.assertEqual(failures, ("load1", "load5", "load15", "runnable", "cpus"))

    def test_rejects_individual_load_and_runnable_overages(self) -> None:
        cases = (
            ("8.01 1 1 1/40 100", 32, ("load1",)),
            ("1 8.01 1 1/40 100", 32, ("load5",)),
            ("1 1 8.01 1/40 100", 32, ("load15",)),
            ("1 1 1 9/40 100", 32, ("runnable",)),
        )
        for loadavg, cpus, expected in cases:
            with self.subTest(loadavg=loadavg, cpus=cpus):
                _, failures = inspect_host_gate(loadavg, cpus)
                self.assertEqual(failures, expected)

    def test_rejects_malformed_samples(self) -> None:
        for loadavg in ("", "1 1 1", "nan 1 1 1/10 1", "1 1 1 2/x 1"):
            with self.subTest(loadavg=loadavg):
                with self.assertRaises(ValueError):
                    inspect_host_gate(loadavg, 32)


if __name__ == "__main__":
    unittest.main()
