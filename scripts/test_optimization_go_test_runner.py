from __future__ import annotations

import importlib.util
import unittest
from pathlib import Path


RUNNER_PATH = Path(__file__).with_name("optimization_go_test_runner.py")
RUNNER_SPEC = importlib.util.spec_from_file_location("optimization_go_test_runner", RUNNER_PATH)
assert RUNNER_SPEC is not None and RUNNER_SPEC.loader is not None
runner = importlib.util.module_from_spec(RUNNER_SPEC)
RUNNER_SPEC.loader.exec_module(runner)


class CPUSelectionTests(unittest.TestCase):
    def test_parses_per_cpu_counters_and_iowait(self) -> None:
        stats = runner.parse_proc_stat_cpu_times(
            "cpu 900 0 100 900 0 0 0 0\n"
            "cpu2 100 2 10 80 3 1 1 0 5 0\n"
            "cpu8 50 0 10 120 0 0 0 0\n"
            "intr 12345\n"
        )
        self.assertEqual(stats, {2: (197, 83), 8: (180, 120)})

    def test_parses_minimum_cpu_counters_without_iowait(self) -> None:
        self.assertEqual(runner.parse_proc_stat_cpu_times("cpu3 1 2 3 4\n"), {3: (10, 4)})

    def test_selects_least_busy_allowed_cpu(self) -> None:
        before = {2: (1000, 900), 8: (1000, 800), 11: (1000, 700)}
        after = {2: (1100, 950), 8: (1100, 890), 11: (1100, 760)}
        self.assertEqual(
            runner.select_least_busy_cpu([11, 2, 8], before, after),
            (8, "least-busy-sample"),
        )

    def test_ties_choose_lowest_allowed_cpu(self) -> None:
        before = {4: (100, 80), 9: (200, 160)}
        after = {4: (200, 160), 9: (300, 240)}
        self.assertEqual(
            runner.select_least_busy_cpu([9, 4], before, after),
            (4, "least-busy-sample"),
        )

    def test_invalid_sample_falls_back_to_lowest_allowed_cpu(self) -> None:
        self.assertEqual(
            runner.select_least_busy_cpu([9, 4], {}, {}),
            (4, "first-allowed-fallback"),
        )


class EvidencePathTests(unittest.TestCase):
    def test_reports_evidence_outside_temporary_checkout_as_absolute(self) -> None:
        repo = Path("/tmp/hatrie-temporary-checkout")
        evidence = Path("/home/kyz/go/src/hatrie_cache/recovery-artifacts/run.log")
        self.assertEqual(runner.format_evidence_path(evidence, repo), str(evidence))

    def test_reports_evidence_inside_checkout_relative(self) -> None:
        repo = Path("/tmp/hatrie-temporary-checkout")
        evidence = repo / "recovery-artifacts" / "run.log"
        self.assertEqual(
            runner.format_evidence_path(evidence, repo),
            "recovery-artifacts/run.log",
        )


class TargetWiringTests(unittest.TestCase):
    def test_sql_approx_aggregate_target_uses_isolated_cache_runner(self) -> None:
        repo = RUNNER_PATH.parents[1]
        make_targets = (repo / "make" / "sql-feature-workflow-targets.mk").read_text(
            encoding="utf-8"
        )
        target_lines = make_targets.splitlines()
        target_line = target_lines.index("test-sql-approx-aggregates:")
        self.assertEqual(
            target_lines[target_line + 1],
            "\tsh ./scripts/test-sql-approximate-aggregates.sh",
        )

        wrapper = (repo / "scripts" / "test-sql-approximate-aggregates.sh").read_text(
            encoding="utf-8"
        )
        self.assertIn("scripts/optimization_go_test_runner.py", wrapper)


if __name__ == "__main__":
    unittest.main()
