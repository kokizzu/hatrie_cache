.PHONY: test-sql-replacing-merge
test-sql-replacing-merge:
	bash ./scripts/test-sql-replacing-merge.sh

.PHONY: test-race-sql-replacing-merge
test-race-sql-replacing-merge:
	bash ./scripts/test-race-sql-replacing-merge.sh

.PHONY: format-sql-replacing-merge
format-sql-replacing-merge:
	bash ./scripts/format-sql-replacing-merge.sh

.PHONY: benchmark-sql-replacing-merge
benchmark-sql-replacing-merge:
	bash ./scripts/benchmark-sql-replacing-merge.sh

.PHONY: deliver-sql-replacing-merge
deliver-sql-replacing-merge:
	bash ./scripts/deliver-sql-replacing-merge.sh preview

.PHONY: commit-sql-replacing-merge
commit-sql-replacing-merge:
	bash ./scripts/deliver-sql-replacing-merge.sh commit

.PHONY: push-sql-replacing-merge
push-sql-replacing-merge:
	bash ./scripts/deliver-sql-replacing-merge.sh push

.PHONY: test-sql-summing-merge
test-sql-summing-merge:
	bash ./scripts/test-sql-summing-merge.sh

.PHONY: test-race-sql-summing-merge
test-race-sql-summing-merge:
	bash ./scripts/test-race-sql-summing-merge.sh

.PHONY: format-sql-summing-merge
format-sql-summing-merge:
	bash ./scripts/format-sql-summing-merge.sh

.PHONY: benchmark-sql-summing-merge
benchmark-sql-summing-merge:
	SQL_SUMMING_MERGE_BENCHTIME='$(SQL_SUMMING_MERGE_BENCHTIME)' \
	SQL_SUMMING_MERGE_BENCH_COUNT='$(SQL_SUMMING_MERGE_BENCH_COUNT)' \
	bash ./scripts/benchmark-sql-summing-merge.sh

.PHONY: test-sql-summing-merge-benchmark-harness
test-sql-summing-merge-benchmark-harness:
	bash -n ./scripts/benchmark-sql-summing-merge.sh
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/test_sql_summing_merge_benchmark_harness.py

.PHONY: deliver-sql-summing-merge
deliver-sql-summing-merge:
	bash ./scripts/deliver-sql-summing-merge.sh preview

.PHONY: commit-sql-summing-merge
commit-sql-summing-merge:
	bash ./scripts/deliver-sql-summing-merge.sh commit

.PHONY: push-sql-summing-merge
push-sql-summing-merge:
	bash ./scripts/deliver-sql-summing-merge.sh push

.PHONY: test-sql-collapsing-merge
test-sql-collapsing-merge:
	bash ./scripts/test-sql-collapsing-merge.sh

.PHONY: test-race-sql-collapsing-merge
test-race-sql-collapsing-merge:
	bash ./scripts/test-race-sql-collapsing-merge.sh

.PHONY: format-sql-collapsing-merge
format-sql-collapsing-merge:
	bash ./scripts/format-sql-collapsing-merge.sh

.PHONY: benchmark-sql-collapsing-merge
benchmark-sql-collapsing-merge:
	bash ./scripts/benchmark-sql-collapsing-merge.sh

.PHONY: deliver-sql-collapsing-merge
deliver-sql-collapsing-merge:
	bash ./scripts/deliver-sql-collapsing-merge.sh preview

.PHONY: commit-sql-collapsing-merge
commit-sql-collapsing-merge:
	bash ./scripts/deliver-sql-collapsing-merge.sh commit

.PHONY: push-sql-collapsing-merge
push-sql-collapsing-merge:
	bash ./scripts/deliver-sql-collapsing-merge.sh push
