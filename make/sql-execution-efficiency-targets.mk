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

.PHONY: optimization-sql6-packed-count-fixture-syntax test-sql6-packed-count-benchmark-fixtures benchmark-sql6-packed-count-aa-smoke benchmark-sql6-packed-count-aa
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

benchmark-sql6-packed-count-aa-smoke: optimization-sql6-packed-count-fixture-syntax
	@PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_go_test_runner.py \
		--mode benchmark \
		--package ./hat/hatSql \
		--bench '^BenchmarkSQL6PackedCountCurrentPathAA$$/^packed_4096_75pct_null$$/^pair_01$$/^arm_A$$' \
		--benchtime 1x \
		--count 1 \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--evidence recovery-artifacts/sql6-packed-dense-count-20261209; \
		status=$$?; \
		$(MAKE) -s optimization-tmp-current-status; \
		audit=$$?; \
		if [ $$status -ne 0 ]; then exit $$status; fi; \
		exit $$audit

benchmark-sql6-packed-count-aa: optimization-sql6-packed-count-fixture-syntax
	@bash ./scripts/benchmark-sql6-packed-count-aa.sh; \
		status=$$?; \
		$(MAKE) -s optimization-tmp-current-status; \
		audit=$$?; \
		if [ $$status -ne 0 ]; then exit $$status; fi; \
		exit $$audit

audit-sql-storage-allocation:
	sh ./scripts/audit-sql-storage-allocation.sh

inspect-sql-adaptive-storage:
	sh ./scripts/inspect-sql-adaptive-storage.sh

inspect-sql-execution-arena:
	sh ./scripts/inspect-sql-execution-arena.sh
