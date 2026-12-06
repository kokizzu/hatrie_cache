.PHONY: inspect-sql-materialized-order
inspect-sql-materialized-order:
	sh ./scripts/inspect-sql-materialized-order.sh

.PHONY: inspect-sql-index-rebuild
inspect-sql-index-rebuild:
	sh ./scripts/inspect-sql-index-rebuild.sh

.PHONY: inspect-covering-source-benchmark
inspect-covering-source-benchmark:
	sh ./scripts/inspect-covering-source-benchmark.sh

.PHONY: inspect-next-sql-performance-opportunities
inspect-next-sql-performance-opportunities:
	sh ./scripts/inspect-next-sql-performance-opportunities.sh

.PHONY: inspect-sql-secondary-index-source
inspect-sql-secondary-index-source:
	sh ./scripts/inspect-sql-secondary-index-source.sh

.PHONY: inspect-sql-secondary-index-implementation
inspect-sql-secondary-index-implementation:
	sh ./scripts/inspect-sql-secondary-index-implementation.sh

.PHONY: inspect-sql-typed-index-benchmark
inspect-sql-typed-index-benchmark:
	sh ./scripts/inspect-sql-typed-index-benchmark.sh

.PHONY: test-sql-secondary-index-source
test-sql-secondary-index-source:
	sh ./scripts/test-sql-secondary-index-source.sh

.PHONY: bench-sql-secondary-index-source
bench-sql-secondary-index-source:
	sh ./scripts/bench-sql-secondary-index-source.sh

.PHONY: bench-sql-index-freshness-identity
bench-sql-index-freshness-identity:
	sh ./scripts/bench-sql-index-freshness-identity.sh

.PHONY: inspect-sql-direct-string-source
inspect-sql-direct-string-source:
	sh ./scripts/inspect-sql-direct-string-source.sh

.PHONY: test-sql-index-value-key
test-sql-index-value-key:
	sh ./scripts/test-sql-index-value-key.sh

.PHONY: bench-sql-index-value-key
bench-sql-index-value-key:
	sh ./scripts/bench-sql-index-value-key.sh

.PHONY: deliver-sql-index-value-key
deliver-sql-index-value-key:
	sh ./scripts/deliver-sql-index-value-key.sh

.PHONY: format-sql-index-snapshots
format-sql-index-snapshots:
	sh ./scripts/format-sql-index-snapshots.sh

.PHONY: test-sql-index-snapshots
test-sql-index-snapshots:
	sh ./scripts/test-sql-index-snapshots.sh

bench-sql-index-generation:
	sh ./scripts/bench-sql-index-generation.sh

format-sql-index-generation:
	sh ./scripts/format-sql-index-generation.sh

inspect-sql-index-generation-docs:
	sh ./scripts/inspect-sql-index-generation-docs.sh

deliver-sql-index-generation:
	sh ./scripts/deliver-sql-index-generation.sh

deliver-sql-index-generation-docs:
	sh ./scripts/deliver-sql-index-generation-docs.sh

inspect-sql-index-admission:
	sh ./scripts/inspect-sql-index-admission.sh

test-sql-index-admission:
	sh ./scripts/test-sql-index-admission.sh

bench-sql-index-admission:
	sh ./scripts/bench-sql-index-admission.sh

format-sql-index-admission:
	sh ./scripts/format-sql-index-admission.sh

deliver-sql-index-admission:
	sh ./scripts/deliver-sql-index-admission.sh

inspect-sql-bytes-source:
	sh ./scripts/inspect-sql-bytes-source.sh

test-sql-bytes-source:
	sh ./scripts/test-sql-bytes-source.sh

bench-sql-bytes-source:
	sh ./scripts/bench-sql-bytes-source.sh

format-sql-bytes-source:
	sh ./scripts/format-sql-bytes-source.sh

deliver-sql-bytes-source:
	sh ./scripts/deliver-sql-bytes-source.sh

inspect-typed-composite-planner:
	sh ./scripts/inspect-typed-composite-planner.sh

test-sql-typed-composite:
	sh ./scripts/test-sql-typed-composite.sh

.PHONY: bench-sql-index-snapshots
bench-sql-index-snapshots:
	sh ./scripts/bench-sql-index-snapshots.sh

.PHONY: deliver-sql-index-snapshots
deliver-sql-index-snapshots:
	sh ./scripts/deliver-sql-index-snapshots.sh

.PHONY: format-sql-typed-index
format-sql-typed-index:
	sh ./scripts/format-sql-typed-index.sh

.PHONY: test-sql-typed-index
test-sql-typed-index:
	sh ./scripts/test-sql-typed-index.sh

.PHONY: bench-sql-typed-index
bench-sql-typed-index:
	sh ./scripts/bench-sql-typed-index.sh

.PHONY: deliver-sql-typed-index
deliver-sql-typed-index:
	sh ./scripts/deliver-sql-typed-index.sh

.PHONY: deliver-sql-typed-index-order
deliver-sql-typed-index-order:
	sh ./scripts/deliver-sql-typed-index-order.sh

.PHONY: deliver-sql-typed-index-stream
deliver-sql-typed-index-stream:
	sh ./scripts/deliver-sql-typed-index-stream.sh

.PHONY: deliver-sql-typed-index-maintenance
deliver-sql-typed-index-maintenance:
	sh ./scripts/deliver-sql-typed-index-maintenance.sh

.PHONY: deliver-sql-typed-index-stats
deliver-sql-typed-index-stats:
	sh ./scripts/deliver-sql-typed-index-stats.sh

.PHONY: deliver-sql-typed-index-range-estimate
deliver-sql-typed-index-range-estimate:
	sh ./scripts/deliver-sql-typed-index-range-estimate.sh

.PHONY: deliver-sql-typed-index-range-stats
deliver-sql-typed-index-range-stats:
	sh ./scripts/deliver-sql-typed-index-range-stats.sh

.PHONY: deliver-sql-typed-index-value-estimate
deliver-sql-typed-index-value-estimate:
	sh ./scripts/deliver-sql-typed-index-value-estimate.sh

.PHONY: deliver-index-proposal-status
deliver-index-proposal-status:
	sh ./scripts/deliver-index-proposal-status.sh

.PHONY: test-sql-direct-string-source
test-sql-direct-string-source:
	sh ./scripts/test-sql-direct-string-source.sh

.PHONY: bench-sql-columnar-string-source
bench-sql-columnar-string-source:
	sh ./scripts/bench-sql-columnar-string-source.sh

.PHONY: deliver-sql-columnar-string-source
deliver-sql-columnar-string-source:
	sh ./scripts/deliver-sql-columnar-string-source.sh

.PHONY: deliver-sql-index-freshness-benchmark
deliver-sql-index-freshness-benchmark:
	sh ./scripts/deliver-sql-index-freshness-benchmark.sh

.PHONY: deliver-sql-secondary-index-source
deliver-sql-secondary-index-source:
	sh ./scripts/deliver-sql-secondary-index-source.sh

.PHONY: deliver-sql-performance-audit
deliver-sql-performance-audit:
	sh ./scripts/deliver-sql-performance-audit.sh

.PHONY: deliver-sql-covering-source
deliver-sql-covering-source:
	sh ./scripts/deliver-sql-covering-source.sh

.PHONY: test-sql-index-source-snapshot
test-sql-index-source-snapshot:
	sh ./scripts/test-sql-index-source-snapshot.sh

.PHONY: deliver-sql-immutable-source
deliver-sql-immutable-source:
	sh ./scripts/deliver-sql-immutable-source.sh

.PHONY: test-sql-materialized-order
test-sql-materialized-order:
	sh ./scripts/test-sql-materialized-order.sh

.PHONY: benchmark-sql-materialized-topn
benchmark-sql-materialized-topn:
	sh ./scripts/benchmark-sql-materialized-topn.sh

.PHONY: format-sql-materialized-topn
format-sql-materialized-topn:
	sh ./scripts/format-sql-materialized-topn.sh

.PHONY: deliver-sql-materialized-topn
deliver-sql-materialized-topn:
	sh ./scripts/deliver-sql-materialized-topn.sh

.PHONY: deliver-sql-materialized-order
deliver-sql-materialized-order:
	sh ./scripts/deliver-sql-materialized-order.sh

.PHONY: format-sql-materialized-order
format-sql-materialized-order:
	sh ./scripts/format-sql-materialized-order.sh

.PHONY: inspect-sql-execution-budget
inspect-sql-execution-budget:
	sh ./scripts/inspect-sql-execution-budget.sh
.PHONY: bench-sql-typed-index-baseline
bench-sql-typed-index-baseline:
	sh ./scripts/bench-sql-typed-index-baseline.sh

.PHONY: deliver-sql-typed-index-baseline
deliver-sql-typed-index-baseline:
	sh ./scripts/deliver-sql-typed-index-baseline.sh
inspect-sql-typed-composite-benchmark:
	sh ./scripts/inspect-sql-typed-composite-benchmark.sh

benchmark-sql-typed-composite:
	sh ./scripts/benchmark-sql-typed-composite.sh

inspect-sql-typed-composite-docs:
	sh ./scripts/inspect-sql-typed-composite-docs.sh

format-sql-typed-composite:
	sh ./scripts/format-sql-typed-composite.sh

status-sql-typed-composite:
	sh ./scripts/status-sql-typed-composite.sh
