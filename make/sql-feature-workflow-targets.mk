# SQL feature audit, inspection, validation, and benchmark workflows.
audit-sql-capabilities:
	sh ./scripts/audit-sql-capabilities.sh

audit-sql-migrations:
	AUDIT_SQL_MODE=migrations sh ./scripts/audit-sql-capabilities.sh

audit-sql-types:
	AUDIT_SQL_MODE=types sh ./scripts/audit-sql-capabilities.sh

audit-sql-constraints:
	AUDIT_SQL_MODE=constraints sh ./scripts/audit-sql-capabilities.sh

audit-sql-quality:
	AUDIT_SQL_MODE=quality sh ./scripts/audit-sql-capabilities.sh

audit-hatcache-boundaries:
	sh ./scripts/audit-hatcache-boundaries.sh

audit-next-sql-improvements:
	sh ./scripts/audit-next-sql-improvements.sh

inspect-sql-engine:
	sh ./scripts/inspect-sql-engine.sh

show-hattrie-core:
	sh ./scripts/show-hattrie-core.sh

show-scalar-command-path:
	sh ./scripts/show-scalar-command-path.sh

show-sql-relational-extension-points:
	sh ./scripts/show-sql-relational-extension-points.sh

check-next-sql-feature-symbols:
	sh ./scripts/check-next-sql-feature-symbols.sh

show-sql-source-parser:
	sh ./scripts/show-sql-source-parser.sh

show-sql-source-execution:
	sh ./scripts/show-sql-source-execution.sh

test-sql-plan-guards:
	sh ./scripts/test-sql-plan-guards.sh

.PHONY: test-sql-limit-by race-sql-limit-by benchmark-sql-limit-by benchmark-sql-limit-by-callback benchmark-sql-limit-by-all benchmark-sql-limit-by-indexed-callback-aa test-sql-limit-by-indexed-callback-aa-runner
test-sql-limit-by:
	sh ./scripts/test-sql-limit-by.sh

race-sql-limit-by:
	LIMIT_BY_TEST_MODE=race sh ./scripts/test-sql-limit-by.sh

test-sql-hash-aggregate:
	sh ./scripts/test-sql-hash-aggregate.sh

test-sql-vectorized:
	sh ./scripts/test-sql-vectorized.sh

test-race-sql-vectorized:
	sh ./scripts/test-race-sql-vectorized.sh

vet-sql-vectorized:
	sh ./scripts/vet-sql-vectorized.sh

format-sql-vectorized:
	sh ./scripts/format-sql-vectorized.sh

benchmark-sql-vectorized:
	sh ./scripts/benchmark-sql-vectorized.sh

benchmark-sql-vectorized-long:
	BENCHTIME=1s sh ./scripts/benchmark-sql-vectorized.sh

stage-sql-vectorized:
	sh ./scripts/commit-sql-vectorized.sh stage

commit-sql-vectorized:
	sh ./scripts/commit-sql-vectorized.sh commit

push-sql-vectorized:
	sh ./scripts/commit-sql-vectorized.sh push

verify-inspiration:
	sh ./scripts/verify-inspiration.sh

test-sql-two-level:
	sh ./scripts/test-sql-two-level.sh

benchmark-sql-two-level:
	sh ./scripts/benchmark-sql-two-level.sh

format-sql-two-level:
	sh ./scripts/format-sql-two-level.sh

test-race-sql-two-level:
	sh ./scripts/test-race-sql-two-level.sh

vet-sql-two-level:
	sh ./scripts/vet-sql-two-level.sh

benchmark-sql-two-level-before:
	sh ./scripts/benchmark-sql-two-level-before.sh

benchmark-sql-two-level-long:
	BENCHTIME=3s sh ./scripts/benchmark-sql-two-level.sh

benchmark-sql-two-level-before-long:
	BENCHTIME=3s sh ./scripts/benchmark-sql-two-level-before.sh

stage-sql-two-level:
	sh ./scripts/commit-sql-two-level.sh stage

commit-sql-two-level:
	sh ./scripts/commit-sql-two-level.sh commit

push-sql-two-level:
	sh ./scripts/commit-sql-two-level.sh push




format-sql-hash-aggregate:
	sh ./scripts/format-sql-hash-aggregate.sh

benchmark-sql-hash-aggregate:
	sh ./scripts/benchmark-sql-hash-aggregate.sh

benchmark-sql-hash-aggregate-all:
	HASH_AGGREGATE_BENCH_MODE=all sh ./scripts/benchmark-sql-hash-aggregate.sh

.PHONY: verify-sql-hash-aggregate
verify-sql-hash-aggregate:
	sh ./scripts/verify-sql-hash-aggregate.sh

.PHONY: stage-sql-hash-aggregate
stage-sql-hash-aggregate:
	sh ./scripts/commit-sql-hash-aggregate.sh stage

.PHONY: commit-sql-hash-aggregate
commit-sql-hash-aggregate:
	sh ./scripts/commit-sql-hash-aggregate.sh commit

.PHONY: push-sql-hash-aggregate
push-sql-hash-aggregate:
	sh ./scripts/commit-sql-hash-aggregate.sh push

format-sql-limit-by:
	sh ./scripts/format-sql-limit-by.sh

benchmark-sql-limit-by:
	sh ./scripts/benchmark-sql-limit-by.sh

benchmark-sql-limit-by-callback:
	LIMIT_BY_BENCH_MODE=callback sh ./scripts/benchmark-sql-limit-by.sh

benchmark-sql-limit-by-all:
	LIMIT_BY_BENCH_MODE=all sh ./scripts/benchmark-sql-limit-by.sh

benchmark-sql-limit-by-indexed-callback-aa:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/sql_limit_by_indexed_callback_aa.py

test-sql-limit-by-indexed-callback-aa-runner:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/sql_limit_by_indexed_callback_aa_test.py

stage-sql-limit-by:
	sh ./scripts/commit-sql-limit-by.sh stage

commit-sql-limit-by:
	sh ./scripts/commit-sql-limit-by.sh commit

push-sql-limit-by:
	sh ./scripts/commit-sql-limit-by.sh push

test-sql-table-functions:
	sh ./scripts/test-sql-table-functions.sh

format-sql-table-functions:
	sh ./scripts/format-sql-table-functions.sh

verify-sql-table-function-feature:
	sh ./scripts/verify-sql-table-function-feature.sh

inspect-sql-table-function-feature:
	sh ./scripts/inspect-sql-table-function-feature.sh

commit-sql-table-function-feature:
	sh ./scripts/commit-sql-table-function-feature.sh

show-sql-source-model:
	sh ./scripts/show-sql-source-model.sh

show-sql-json-index-engine:
	sh ./scripts/show-sql-json-index-engine.sh

test-sql-json-paths:
	sh ./scripts/test-sql-json-paths.sh

format-sql-json-paths:
	sh ./scripts/format-sql-json-paths.sh

verify-sql-json-path-feature:
	sh ./scripts/verify-sql-json-path-feature.sh

inspect-sql-json-path-feature:
	sh ./scripts/inspect-sql-json-path-feature.sh

commit-sql-json-path-feature:
	sh ./scripts/commit-sql-json-path-feature.sh

show-sql-bitmap-index-engine:
	sh ./scripts/show-sql-bitmap-index-engine.sh

test-sql-bitmap-indexes:
	sh ./scripts/test-sql-bitmap-indexes.sh

test-sql-secondary-indexes:
	sh ./scripts/test-sql-secondary-indexes.sh

.PHONY: inspect-sql-secondary-probes
inspect-sql-secondary-probes:
	python3 -B scripts/sql_row50_probe_screen.py

.PHONY: inspect-sql-secondary-hint
inspect-sql-secondary-hint:
	python3 -B scripts/sql_row50_probe_screen.py --hint

.PHONY: inspect-sql-secondary-universal
inspect-sql-secondary-universal:
	python3 -B scripts/sql_row50_probe_screen.py --universal

.PHONY: test-sql-secondary-universal-race
test-sql-secondary-universal-race:
	python3 -B scripts/sql_row50_probe_screen.py --universal-race

.PHONY: test-sql-secondary-controls
test-sql-secondary-controls:
	python3 -B -m unittest discover -s scripts -p 'test_sql_secondary_controls.py'

.PHONY: sql-secondary-controls-verify sql-secondary-controls-race sql-secondary-controls-paired
.PHONY: sql-secondary-controls-union-verify sql-secondary-controls-union-race sql-secondary-controls-union-paired
.PHONY: sql-secondary-controls-single-verify sql-secondary-controls-single-race sql-secondary-controls-single-paired
sql-secondary-controls-single-verify sql-secondary-controls-single-race sql-secondary-controls-single-paired \
sql-secondary-controls-verify sql-secondary-controls-race sql-secondary-controls-paired \
sql-secondary-controls-union-verify sql-secondary-controls-union-race sql-secondary-controls-union-paired:
	python3 -B scripts/sql_secondary_controls.py $(subst sql-secondary-controls-,,$@)

format-sql-secondary-indexes:
	sh ./scripts/format-sql-secondary-indexes.sh

review-sql-secondary-indexes:
	sh ./scripts/review-sql-secondary-indexes.sh

commit-sql-secondary-indexes:
	sh ./scripts/commit-sql-secondary-indexes.sh

format-sql-bitmap-indexes:
	sh ./scripts/format-sql-bitmap-indexes.sh

verify-sql-bitmap-index-feature:
	sh ./scripts/verify-sql-bitmap-index-feature.sh

inspect-sql-bitmap-index-feature:
	sh ./scripts/inspect-sql-bitmap-index-feature.sh

commit-sql-bitmap-index-feature:
	sh ./scripts/commit-sql-bitmap-index-feature.sh

show-sql-approx-engine:
	sh ./scripts/show-sql-approx-engine.sh

test-sql-approx-aggregates:
	sh ./scripts/test-sql-approximate-aggregates.sh

format-sql-approx-aggregates:
	sh ./scripts/format-sql-approx-aggregates.sh

benchmark-sql-approx-aggregates:
	sh ./scripts/benchmark-sql-approx-aggregates.sh

.PHONY: test-ch039-auto-distinct-benchmark-wrapper
test-ch039-auto-distinct-benchmark-wrapper:
	PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover -s scripts -p 'test_ch039_auto_distinct_benchmark.py' -v

verify-sql-approx-feature:
	sh ./scripts/verify-sql-approx-feature.sh

inspect-sql-approx-feature:
	sh ./scripts/inspect-sql-approx-feature.sh

commit-sql-approx-feature:
	sh ./scripts/commit-sql-approx-feature.sh

push-sql-approx-feature:
	sh ./scripts/push-sql-approx-feature.sh

show-sql-telemetry-engine:
	sh ./scripts/show-sql-telemetry-engine.sh

test-sql-telemetry:
	sh ./scripts/test-sql-telemetry.sh

format-sql-telemetry:
	sh ./scripts/format-sql-telemetry.sh

verify-sql-telemetry:
	sh ./scripts/verify-sql-telemetry.sh

inspect-sql-telemetry:
	sh ./scripts/inspect-sql-telemetry.sh

commit-sql-telemetry:
	sh ./scripts/commit-sql-telemetry.sh

push-sql-telemetry:
	sh ./scripts/push-sql-telemetry.sh
