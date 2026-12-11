# SQL improvement and analytics workflow targets
audit-sql-improvements-100:
	sh ./scripts/audit-sql-improvements-100.sh

verify-sql-improvements-100:
	sh ./scripts/verify-sql-improvements-100.sh

review-sql-improvements-100:
	sh ./scripts/review-sql-improvements-100.sh

commit-sql-improvements-100:
	sh ./scripts/commit-sql-improvements-100.sh

audit-analytics-goal:
	sh ./scripts/audit-analytics-goal.sh

inspect-temporal-analytics-goal:
	sh ./scripts/inspect-temporal-analytics-goal.sh

test-sql-geospatial:
	sh ./scripts/test-sql-geospatial.sh

test-sql-external-quality:
	sh ./scripts/test-sql-external-quality.sh

test-external-quality:
	sh ./scripts/test-external-quality.sh

format-external-quality:
	sh ./scripts/format-external-quality.sh

review-external-quality:
	sh ./scripts/review-external-quality.sh

commit-external-quality:
	sh ./scripts/commit-external-quality.sh

format-sql-geospatial:
	sh ./scripts/format-sql-geospatial.sh

review-sql-geospatial:
	sh ./scripts/review-sql-geospatial.sh

commit-sql-geospatial:
	sh ./scripts/commit-sql-geospatial.sh

test-sql-graph:
	sh ./scripts/test-sql-graph.sh

format-sql-graph:
	sh ./scripts/format-sql-graph.sh

review-sql-graph:
	sh ./scripts/review-sql-graph.sh

commit-sql-graph:
	sh ./scripts/commit-sql-graph.sh

test-sql-sequence:
	sh ./scripts/test-sql-sequence.sh

format-sql-sequence:
	sh ./scripts/format-sql-sequence.sh

review-sql-sequence:
	sh ./scripts/review-sql-sequence.sh

commit-sql-sequence:
	sh ./scripts/commit-sql-sequence.sh

test-sql-rollup:
	sh ./scripts/test-sql-rollup.sh

format-sql-rollup:
	sh ./scripts/format-sql-rollup.sh

review-sql-rollup:
	sh ./scripts/review-sql-rollup.sh

commit-sql-rollup:
	sh ./scripts/commit-sql-rollup.sh

test-sql-approximate-aggregates:
	sh ./scripts/test-sql-approximate-aggregates.sh

test-sql-interval-join:
	sh ./scripts/test-sql-interval-join.sh

format-sql-interval-join:
	sh ./scripts/format-sql-interval-join.sh

review-sql-interval-join:
	sh ./scripts/review-sql-interval-join.sh

commit-sql-interval-join:
	sh ./scripts/commit-sql-interval-join.sh

benchmark-sql-analytics-goal:
	sh ./scripts/benchmark-sql-analytics-goal.sh

format-sql-analytics-benchmarks:
	sh ./scripts/format-sql-analytics-benchmarks.sh

review-sql-analytics-benchmarks:
	sh ./scripts/review-sql-analytics-benchmarks.sh

commit-sql-analytics-benchmarks:
	sh ./scripts/commit-sql-analytics-benchmarks.sh

audit-sql-improvement-matrix:
	sh ./scripts/audit-sql-improvements.sh matrix

verify-sql-improvement-docs:
	sh ./scripts/verify-sql-improvement-docs.sh

review-sql-improvement-docs:
	sh ./scripts/review-sql-improvement-docs.sh

commit-sql-improvement-docs:
	sh ./scripts/commit-sql-improvement-docs.sh
