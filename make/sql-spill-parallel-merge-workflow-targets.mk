audit-sql-parallel-contention:
	sh ./scripts/audit-sql-parallel-contention.sh

inspect-sql-spill-budget:
	sh ./scripts/inspect-sql-spill-budget.sh

test-sql-spill-parallel-merge:
	sh ./scripts/test-sql-spill-parallel-merge.sh

benchmark-sql-spill-parallel-merge:
	sh ./scripts/benchmark-sql-spill-parallel-merge.sh

test-race-sql-spill-parallel-merge:
	sh ./scripts/test-race-sql-spill-parallel-merge.sh

format-sql-spill-parallel-merge:
	sh ./scripts/format-sql-spill-parallel-merge.sh

review-sql-spill-parallel-merge:
	sh ./scripts/review-sql-spill-parallel-merge.sh

commit-sql-spill-parallel-merge:
	sh ./scripts/commit-sql-spill-parallel-merge.sh

test-sql-spill-compression:
	sh ./scripts/test-sql-spill-compression.sh

test-sql-spill-bloom:
	sh ./scripts/test-sql-spill-bloom.sh

format-sql-spill-bloom:
	sh ./scripts/format-sql-spill-bloom.sh

review-sql-spill-bloom:
	sh ./scripts/review-sql-spill-bloom.sh

commit-sql-spill-bloom:
	sh ./scripts/commit-sql-spill-bloom.sh

format-sql-spill-compression:
	sh ./scripts/format-sql-spill-compression.sh

review-sql-spill-compression:
	sh ./scripts/review-sql-spill-compression.sh

commit-sql-spill-compression:
	sh ./scripts/commit-sql-spill-compression.sh
