audit-execution-efficiency-goal:
	sh ./scripts/audit-execution-efficiency-goal.sh

inspect-execution-efficiency-goal:
	sh ./scripts/inspect-execution-efficiency-goal.sh

inspect-columnar-implementation:
	sh ./scripts/inspect-columnar-implementation.sh

inspect-sql-expression-model:
	sh ./scripts/inspect-sql-expression-model.sh

test-sql-columnar-scan:
	sh ./scripts/test-sql-columnar-scan.sh

benchmark-sql-columnar-scan:
	sh ./scripts/benchmark-sql-columnar-scan.sh

.PHONY: benchmark-sql-selected-json-projection
benchmark-sql-selected-json-projection:
	bash ./scripts/benchmark-sql-selected-json-projection.sh

.PHONY: test-sql-selected-json-projection-aa-harness
test-sql-selected-json-projection-aa-harness:
	bash -n ./scripts/benchmark-sql-selected-json-projection.sh
	PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover -s scripts -p 'test_sql_selected_json_projection_aa.py' -v

benchmark-sql-columnar-stream-materialization:
	sh ./scripts/benchmark-sql-columnar-stream-materialization.sh

format-sql-columnar-stream-materialization:
	sh ./scripts/format-sql-columnar-stream-materialization.sh

review-sql-columnar-stream-materialization:
	sh ./scripts/review-sql-columnar-stream-materialization.sh

commit-sql-columnar-stream-materialization:
	sh ./scripts/commit-sql-columnar-stream-materialization.sh

format-sql-columnar-numeric-filter:
	sh ./scripts/format-sql-columnar-numeric-filter.sh

review-sql-columnar-numeric-filter:
	sh ./scripts/review-sql-columnar-numeric-filter.sh

commit-sql-columnar-numeric-filter:
	sh ./scripts/commit-sql-columnar-numeric-filter.sh

format-sql-columnar-dictionary:
	sh ./scripts/format-sql-columnar-dictionary.sh

review-sql-columnar-dictionary:
	sh ./scripts/review-sql-columnar-dictionary.sh

commit-sql-columnar-dictionary:
	sh ./scripts/commit-sql-columnar-dictionary.sh

test-sql-cache-warming:
	sh ./scripts/test-sql-cache-warming.sh

format-sql-cache-warming:
	sh ./scripts/format-sql-cache-warming.sh

review-sql-cache-warming:
	sh ./scripts/review-sql-cache-warming.sh

commit-sql-cache-warming:
	sh ./scripts/commit-sql-cache-warming.sh

locate-columnar-builder:
	sh ./scripts/locate-columnar-builder.sh

inspect-columnar-builder:
	sh ./scripts/inspect-columnar-builder.sh

inspect-columnar-dispatch:
	sh ./scripts/inspect-columnar-dispatch.sh

inspect-sql-columnar-tests:
	sh ./scripts/inspect-sql-columnar-tests.sh

inspect-sql-stream-aggregates:
	sh ./scripts/inspect-sql-stream-aggregates.sh

format-sql-columnar-numeric-aggregate:
	sh ./scripts/format-sql-columnar-numeric-aggregate.sh

review-sql-columnar-numeric-aggregate:
	sh ./scripts/review-sql-columnar-numeric-aggregate.sh

commit-sql-columnar-numeric-aggregate:
	sh ./scripts/commit-sql-columnar-numeric-aggregate.sh

.PHONY: test-sql6-packed-dense-count-parity
test-sql6-packed-dense-count-parity:
	bash ./scripts/test-sql6-packed-dense-count-parity.sh

.PHONY: optimization-sql6-packed-count-fixture-syntax test-sql6-packed-count-benchmark-fixtures test-sql6-packed-count-aa-summary summarize-sql6-packed-count-aa
optimization-sql6-packed-count-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_fixture_syntax.py \
		--fixture hat/hatSql/sql6_packed_count_benchmark_test.go

test-sql6-packed-count-benchmark-fixtures: optimization-sql6-packed-count-fixture-syntax
	@PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestSQL6PackedCountBenchmarkWorkloads$$' \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/sql6-packed-dense-count-20261209; \
		status=$$?; \
		$(MAKE) -s optimization-tmp-current-status; \
		audit=$$?; \
		if [ $$status -ne 0 ]; then exit $$status; fi; \
		exit $$audit

SQL6_PACKED_COUNT_AA_LOG ?=
test-sql6-packed-count-aa-summary:
	@PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover -s scripts -p 'test_summarize_sql6_packed_count_aa.py' -v; \
		status=$$?; \
		$(MAKE) -s optimization-tmp-current-status; \
		audit=$$?; \
		if [ $$status -ne 0 ]; then exit $$status; fi; \
		exit $$audit

summarize-sql6-packed-count-aa:
	@test -n '$(SQL6_PACKED_COUNT_AA_LOG)' || { echo 'set SQL6_PACKED_COUNT_AA_LOG to a repository-relative A/A log' >&2; exit 2; }
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/summarize_sql6_packed_count_aa.py '$(SQL6_PACKED_COUNT_AA_LOG)'

audit-sql-storage-allocation:
	sh ./scripts/audit-sql-storage-allocation.sh

inspect-sql-adaptive-storage:
	sh ./scripts/inspect-sql-adaptive-storage.sh

inspect-sql-execution-arena:
	sh ./scripts/inspect-sql-execution-arena.sh

test-sql-execution-arena:
	sh ./scripts/test-sql-execution-arena.sh

benchmark-sql-execution-arena:
	sh ./scripts/benchmark-sql-execution-arena.sh

format-sql-execution-arena:
	sh ./scripts/format-sql-execution-arena.sh

review-sql-execution-arena:
	sh ./scripts/review-sql-execution-arena.sh

commit-sql-execution-arena:
	sh ./scripts/commit-sql-execution-arena.sh
