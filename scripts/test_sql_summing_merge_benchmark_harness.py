from __future__ import annotations

import unittest
from pathlib import Path


REPO = Path(__file__).resolve().parents[1]
BENCHMARK_SCRIPT = (REPO / "scripts/benchmark-sql-summing-merge.sh").read_text(
    encoding="utf-8"
)
MAKE_TARGETS = (REPO / "make/sql-merge-targets.mk").read_text(encoding="utf-8")


class SQLSummingMergeBenchmarkHarnessTests(unittest.TestCase):
    def test_defaults_match_the_registered_control(self) -> None:
        self.assertIn(
            'sql_summing_bench_time="${SQL_SUMMING_MERGE_BENCHTIME:-5s}"',
            BENCHMARK_SCRIPT,
        )
        self.assertIn(
            'sql_summing_bench_count="${SQL_SUMMING_MERGE_BENCH_COUNT:-5}"',
            BENCHMARK_SCRIPT,
        )

    def test_existing_make_target_still_uses_the_benchmark_script(self) -> None:
        self.assertIn(
            "benchmark-sql-summing-merge:\n"
            "\tSQL_SUMMING_MERGE_BENCHTIME='$(SQL_SUMMING_MERGE_BENCHTIME)' \\\n"
            "\tSQL_SUMMING_MERGE_BENCH_COUNT='$(SQL_SUMMING_MERGE_BENCH_COUNT)' \\\n"
            "\tbash ./scripts/benchmark-sql-summing-merge.sh",
            MAKE_TARGETS,
        )

    def test_fresh_resource_gate_precedes_the_pinned_runner(self) -> None:
        runner = 'scripts/optimization_go_test_runner.py'
        self.assertIn(runner, BENCHMARK_SCRIPT)
        self.assertLess(
            BENCHMARK_SCRIPT.index('read -r load1 _ _ runnable_field _ < /proc/loadavg'),
            BENCHMARK_SCRIPT.index(runner),
        )
        self.assertIn('10#$load_integer > 16 || 10#$runnable > 16', BENCHMARK_SCRIPT)

    def test_runner_uses_registered_workload_and_single_cpu_pinning(self) -> None:
        for required in (
            "--mode benchmark",
            "--package ./hat/hatSql",
            "--bench '^BenchmarkSQLSummingMergeColumnCapacity$'",
            '--benchtime "$sql_summing_bench_time"',
            '--count "$sql_summing_bench_count"',
            "--cpu 1",
            "--gomaxprocs 1",
            "--pin-one-cpu",
            "--evidence recovery-artifacts/sql-summing-merge-map-capacity-20261209",
        ):
            with self.subTest(required=required):
                self.assertIn(required, BENCHMARK_SCRIPT)

    def test_runner_exit_is_followed_by_owned_temp_audit(self) -> None:
        runner = 'scripts/optimization_go_test_runner.py'
        audit = 'make -s optimization-tmp-current-status'
        self.assertIn(audit, BENCHMARK_SCRIPT)
        self.assertLess(BENCHMARK_SCRIPT.index(runner), BENCHMARK_SCRIPT.index(audit))


if __name__ == "__main__":
    unittest.main(verbosity=2)
