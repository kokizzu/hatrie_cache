audit-time-series-pruning-seams:
	sh ./scripts/audit-query-performance-goal.sh time-series-pruning-seams

test-sql-time-partition-pruning:
	sh ./scripts/test-sql-time-partition-pruning.sh

.PHONY: test-sql-time-partition-pruning-aa-harness
test-sql-time-partition-pruning-aa-harness:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/test_sql_time_partition_pruning_benchmark.py

.PHONY: benchmark-sql-time-partition-pruning-aa
benchmark-sql-time-partition-pruning-aa:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/sql_time_partition_pruning_benchmark.py

.PHONY: test-sql-range-partition-pruning
test-sql-range-partition-pruning:
	bash ./scripts/test-sql-range-partition-pruning.sh

.PHONY: benchmark-sql-range-partition-pruning
benchmark-sql-range-partition-pruning:
	bash ./scripts/benchmark-sql-range-partition-pruning.sh

.PHONY: format-sql-range-partition-pruning
format-sql-range-partition-pruning:
	bash ./scripts/format-sql-range-partition-pruning.sh

.PHONY: verify-sql-range-partition-pruning-docs
verify-sql-range-partition-pruning-docs:
	bash ./scripts/verify-sql-range-partition-pruning-docs.sh

.PHONY: test-race-sql-range-partition-pruning
test-race-sql-range-partition-pruning:
	bash ./scripts/test-race-sql-range-partition-pruning.sh

.PHONY: vet-sql-range-partition-pruning
vet-sql-range-partition-pruning:
	bash ./scripts/vet-sql-range-partition-pruning.sh

.PHONY: review-sql-range-partition-pruning
review-sql-range-partition-pruning:
	bash ./scripts/review-sql-range-partition-pruning.sh

.PHONY: commit-sql-range-partition-pruning
commit-sql-range-partition-pruning:
	bash ./scripts/commit-sql-range-partition-pruning.sh

.PHONY: push-sql-range-partition-pruning
push-sql-range-partition-pruning:
	bash ./scripts/push-sql-range-partition-pruning.sh


format-sql-time-partition-pruning:
	sh ./scripts/format-sql-time-partition-pruning.sh

review-sql-time-partition-pruning:
	sh ./scripts/review-sql-time-partition-pruning.sh

commit-sql-time-partition-pruning:
	sh ./scripts/commit-sql-time-partition-pruning.sh

audit-time-series-bucket-contract:
	sh ./scripts/audit-query-performance-goal.sh time-series-bucket-contract
