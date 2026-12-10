.PHONY: optimization-wire-buffer-review optimization-wire-buffer-symbol-review
.PHONY: optimization-wire-buffer-publisher-review
.PHONY: format-wire-buffer-pool test-wire-buffer-pool test-command-wire-package
.PHONY: optimization-wire-accept-exact-fast-path-fixture-syntax test-wire-accept-exact-fast-path
.PHONY: optimization-wire-content-type-fast-path-fixture-syntax test-wire-content-type-fast-path
.PHONY: race-command-wire-package benchmark-wire-buffer-pool-large benchmark-wire-buffer-pool-small
.PHONY: report-wire-buffer-pool-benchmarks wire-buffer-pool-check wire-buffer-pool-stage wire-buffer-pool-review-staged
.PHONY: wire-buffer-pool-restage wire-buffer-pool-commit wire-buffer-pool-push

optimization-wire-buffer-review:
	python3 scripts/optimization_source_report.py \
		--source hat/hatCommand/wire.go \
		--history BENCHMARK.md \
		--source-term acquireCommandWireBuffer \
		--source-term releaseCommandWireBuffer \
		--source-term maxPooledCommandWireBufferCapacity \
		--term 'command wire buffer' \
		--term 'commandWireBuffer'

optimization-wire-buffer-symbol-review:
	python3 scripts/optimization_symbol_report.py --root hat --term AcquireWireBuffer --history BENCHMARK.md
	python3 scripts/optimization_symbol_report.py --root hat --term maxPooledCommandWireBufferCapacity --history BENCHMARK.md
	python3 scripts/optimization_symbol_report.py --root hat --term commandWireBufferPool --history BENCHMARK.md
	python3 scripts/optimization_symbol_report.py --root hat --term commandRequestBody --history BENCHMARK.md

optimization-wire-buffer-publisher-review:
	python3 scripts/optimization_source_report.py \
		--source scripts/publish_makefile_split.py \
		--history BENCHMARK.md \
		--source-term 'def git' \
		--source-term 'def staged_paths' \
		--source-term 'def require_primary' \
		--term 'makefile-split-publish'

format-wire-buffer-pool:
	gofmt -w hat/hatCommand/wire_buffer_pool_test.go

test-wire-buffer-pool:
	GO_TEST_PACKAGE=./hat/hatCommand \
	GO_TEST_RUN='TestAcquireCommandWireBufferPreservesCapacity' \
	GO_TEST_MODE=test \
	GO_TEST_TARGET='make test-wire-buffer-pool' \
	GO_TEST_LABEL='wire buffer capacity test' \
	GO_TEST_EVIDENCE_DIR='recovery-artifacts/wire-buffer-pool-20261204' \
	GO_TEST_SCRATCH_PREFIX='hatrie-go-test-wirebuffer.' \
	python3 scripts/test_c015_isolated.py

test-command-wire-package:
	GO_TEST_PACKAGE=./hat/hatCommand \
	GO_TEST_RUN='.' \
	GO_TEST_MODE=test \
	GO_TEST_TARGET='make test-command-wire-package' \
	GO_TEST_LABEL='command wire package tests' \
	GO_TEST_EVIDENCE_DIR='recovery-artifacts/wire-buffer-pool-20261204' \
	GO_TEST_SCRATCH_PREFIX='hatrie-go-test-wirepackage.' \
	python3 scripts/test_c015_isolated.py

optimization-wire-accept-exact-fast-path-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatCommand/wire_accept_test.go

test-wire-accept-exact-fast-path: optimization-wire-accept-exact-fast-path-fixture-syntax
	GO_TEST_PACKAGE=./hat/hatCommand \
	GO_TEST_RUN='^TestCommandWireFormatFromAcceptPreference$$' \
	GO_TEST_MODE=test \
	GO_TEST_TARGET='make test-wire-accept-exact-fast-path' \
	GO_TEST_LABEL='command wire exact Accept fast-path parity' \
	GO_TEST_EVIDENCE_DIR='recovery-artifacts/wire-accept-exact-fast-path-20261206' \
	GO_TEST_SCRATCH_PREFIX='hatrie-go-test-wireaccept-exact.' \
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_c015_isolated.py

optimization-wire-content-type-fast-path-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatCommand/wire_content_type_fast_path_test.go

test-wire-content-type-fast-path: optimization-wire-content-type-fast-path-fixture-syntax
	GO_TEST_PACKAGE=./hat/hatCommand \
	GO_TEST_RUN='^TestCommandWireFormatFromContentTypeExactFastPathParity$$' \
	GO_TEST_MODE=test \
	GO_TEST_TARGET='make test-wire-content-type-fast-path' \
	GO_TEST_LABEL='command wire content type fast-path parity' \
	GO_TEST_EVIDENCE_DIR='recovery-artifacts/wire-content-type-fast-path-20261210' \
	GO_TEST_SCRATCH_PREFIX='hatrie-go-test-wirecontenttype.' \
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_c015_isolated.py

test-command-request-pool-release:
	GO_TEST_PACKAGE=./hat/hatCache \
	GO_TEST_RUN='^TestReleaseCommandRequestProtoClearsPooledData$$' \
	GO_TEST_MODE=test \
	GO_TEST_TARGET='make test-command-request-pool-release' \
	GO_TEST_LABEL='command request pool release test' \
	GO_TEST_EVIDENCE_DIR='recovery-artifacts/wire-buffer-pool-20261204' \
	GO_TEST_SCRATCH_PREFIX='hatrie-go-test-request-release.' \
	python3 scripts/test_c015_isolated.py

race-command-wire-package:
	GO_TEST_PACKAGE=./hat/hatCommand \
	GO_TEST_RUN='.' \
	GO_TEST_MODE=race \
	GO_TEST_TARGET='make race-command-wire-package' \
	GO_TEST_LABEL='command wire package race tests' \
	GO_TEST_EVIDENCE_DIR='recovery-artifacts/wire-buffer-pool-20261204' \
	GO_TEST_SCRATCH_PREFIX='hatrie-go-race-wirepackage.' \
	python3 scripts/test_c015_isolated.py

WIRE_BUFFER_BENCH_ENV = \
	GO_TEST_PACKAGE=./hat/hatCommand \
	GO_TEST_MODE=bench \
	GO_TEST_COUNT=7 \
	GO_TEST_BENCHTIME=500ms \
	GO_TEST_EVIDENCE_DIR='recovery-artifacts/wire-buffer-pool-20261204' \
	GO_TEST_SCRATCH_PREFIX='hatrie-go-bench-wirebuffer.'

benchmark-wire-buffer-pool-large:
	$(WIRE_BUFFER_BENCH_ENV) \
	GO_TEST_TARGET='make benchmark-wire-buffer-pool-large' \
	GO_TEST_LABEL='wire buffer oversized benchmark' \
	GO_TEST_BENCH='^BenchmarkAcquireCommandWireBufferOversized' \
	python3 scripts/test_c015_isolated.py

benchmark-wire-buffer-pool-small:
	$(WIRE_BUFFER_BENCH_ENV) \
	GO_TEST_TARGET='make benchmark-wire-buffer-pool-small' \
	GO_TEST_LABEL='wire buffer small benchmark' \
	GO_TEST_BENCH='^BenchmarkAcquireCommandWireBufferSmall' \
	python3 scripts/test_c015_isolated.py

report-wire-buffer-pool-benchmarks:
	python3 scripts/optimization_benchmark_report.py --root recovery-artifacts/wire-buffer-pool-20261204

wire-buffer-pool-check:
	python3 scripts/publish_makefile_split.py wire-buffer-check

wire-buffer-pool-stage:
	python3 scripts/publish_makefile_split.py wire-buffer-stage

wire-buffer-pool-restage:
	python3 scripts/publish_makefile_split.py wire-buffer-restage

wire-buffer-pool-review-staged:
	python3 scripts/publish_makefile_split.py wire-buffer-review

wire-buffer-pool-commit:
	python3 scripts/publish_makefile_split.py wire-buffer-commit

wire-buffer-pool-release-review:
	python3 scripts/optimization_source_report.py \
		--source hat/hatCommand/wire.go \
		--history BENCHMARK.md \
		--source-term releaseCommandRequestProto \
		--source-term cacheCommandBatchToPooledProto \
		--term releaseCommandRequestProto \
		--term 'request proto release' \
		--term 'batch cleanup'

wire-buffer-pool-release-benchmark:
	GOMAXPROCS=1 \
	GO_TEST_MODE=bench \
		GO_TEST_COUNT=7 \
		GO_TEST_PACKAGE=./hat/hatCommand \
		GO_TEST_BENCH='^BenchmarkWireRequestReleaseChildCleanup$$' \
		GO_TEST_BENCHTIME=1s \
		GO_TEST_EVIDENCE_DIR=recovery-artifacts/wire-request-release-20261205 \
		GO_TEST_SCRATCH_PREFIX=hatrie-go-request-release. \
		GO_TEST_TARGET='make wire-buffer-pool-release-benchmark' \
		GO_TEST_LABEL='Command request proto release benchmark' \
		PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_c015_isolated.py

wire-buffer-pool-release-package-test:
	GO_TEST_MODE=test \
		GO_TEST_COUNT=1 \
		GO_TEST_PACKAGE=./hat/hatCommand \
		GO_TEST_EVIDENCE_DIR=recovery-artifacts/wire-request-release-20261205 \
		GO_TEST_SCRATCH_PREFIX=hatrie-go-request-release. \
		GO_TEST_TARGET='make wire-buffer-pool-release-package-test' \
		GO_TEST_LABEL='Command request proto release package test' \
		PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_c015_isolated.py

WIRE_RELEASE_EVIDENCE_DIR ?= recovery-artifacts/wire-request-release-20261205

wire-buffer-pool-release-report:
	python3 scripts/optimization_benchmark_log_report.py '$(WIRE_RELEASE_EVIDENCE_DIR)'

.PHONY: wire-sql-columnar-numeric-in-review
wire-sql-columnar-numeric-in-review:
	python3 scripts/optimization_source_report.py \
		--source hat/hatSql/columnar_numeric_in_predicate.go \
		--history BENCHMARK.md \
		--source-term newSQLColumnarNumericINPredicateKernel \
		--source-term sqlColumnarNumericINPredicateKernelForBatch \
		--source-term sort.Slice \
		--term sqlColumnarNumericINPredicateKernel \
		--term 'columnar numeric IN'

	python3 scripts/optimization_source_report.py \
		--source Makefile \
		--history BENCHMARK.md \
		--source-term test-ch048 \
		--source-term ch048-numeric-in \
		--term sqlColumnarNumericINPredicateKernel \
		--term 'columnar numeric IN'
	python3 scripts/optimization_source_report.py \
		--source hat/hatSql/ch048_numeric_in_test.go \
		--history BENCHMARK.md \
		--source-term TestCH048NumericINPredicateMatcher \
		--source-term TestCH048NumericINPredicateFloatAndNullable \
		--source-term TestCH048NumericINPredicateFallbackSemantics \
		--term sqlColumnarNumericINPredicateKernel \
		--term 'columnar numeric IN'
	python3 scripts/optimization_test_inventory.py \
		--root hat/hatSql \
		--term sqlColumnarNumericINPredicateKernel \
		--term NumericINPredicate \
		--term ColumnarNumericIN

.PHONY: wire-sql-columnar-numeric-in-test-target-review
wire-sql-columnar-numeric-in-test-target-review:
	python3 scripts/optimization_source_report.py \
		--source Makefile \
		--history BENCHMARK.md \
		--source-term test-ch048 \
		--source-term ch048-numeric-in \
		--source-term optimization_fixture_syntax.py \
		--source-term optimization-c068-mutation-fixture-syntax \
		--term sqlColumnarNumericINPredicateKernel
	python3 scripts/optimization_source_report.py \
		--source scripts/optimization_fixture_syntax.py \
		--history BENCHMARK.md \
		--source-term argparse \
		--source-term source \
		--source-term GoParser \
		--source-term fixture \
		--source-term subprocess \
		--source-term syntax
	python3 scripts/optimization_source_report.py \
		--source scripts/test-ch048-numeric-in-package.sh \
		--history BENCHMARK.md \
		--source-term GOCACHE \
		--source-term TMPDIR \
		--source-term trap \
		--term 'CH048 numeric IN'

.PHONY: wire-sql-columnar-numeric-in-fixture-syntax
wire-sql-columnar-numeric-in-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatSql/ch048_numeric_in_smallset_test.go

.PHONY: wire-sql-columnar-numeric-in-test wire-sql-columnar-numeric-in-benchmark
wire-sql-columnar-numeric-in-test:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run TestCH048NumericINSmallSetParity \
		--evidence recovery-artifacts/wire-sql-columnar-numeric-in-20261205

wire-sql-columnar-numeric-in-benchmark:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode benchmark \
		--package ./hat/hatSql \
		--bench BenchmarkCH048NumericINPredicateMatcher \
		--benchtime 200ms \
		--count 8 \
		--evidence recovery-artifacts/wire-sql-columnar-numeric-in-20261205

.PHONY: wire-sql-columnar-numeric-in-singlecpu-aa
wire-sql-columnar-numeric-in-singlecpu-aa:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode benchmark \
		--package ./hat/hatSql \
		--bench BenchmarkCH048NumericINPredicateMatcher \
		--benchtime 200ms \
		--count 8 \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/wire-sql-columnar-numeric-in-20261205

.PHONY: wire-sql-columnar-numeric-in-docs-review
wire-sql-columnar-numeric-in-docs-review:
	python3 scripts/optimization_source_report.py \
		--source GOAL_PROGRESS.md \
		--history BENCHMARK.md \
		--source-term 'CP2836' \
		--source-term '846 catalog rows remain open or unverified' \
		--term sqlColumnarNumericINPredicateKernel
	python3 scripts/optimization_source_report.py \
		--source TMP_TEST_CLEANUP_20261010.md \
		--history BENCHMARK.md \
		--source-term 'go-test-1796402590969837135' \
		--source-term 'scratch_removed=true' \
		--term sqlColumnarNumericINPredicateKernel

.PHONY: wire-sql-columnar-numeric-in-publish-status wire-sql-columnar-numeric-in-publish-stage wire-sql-columnar-numeric-in-publish-review wire-sql-columnar-numeric-in-publish-commit wire-sql-columnar-numeric-in-publish-push
wire-sql-columnar-numeric-in-publish-status:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_sql_numeric_in_calibration.py status

wire-sql-columnar-numeric-in-publish-stage:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_sql_numeric_in_calibration.py stage

wire-sql-columnar-numeric-in-publish-review:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_sql_numeric_in_calibration.py review

wire-sql-columnar-numeric-in-publish-commit:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_sql_numeric_in_calibration.py commit

wire-sql-columnar-numeric-in-publish-push:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_sql_numeric_in_calibration.py push

WIRE_OPTIMIZATION_REVIEW_SOURCE ?= hat/hatSchema/text_index.go
WIRE_OPTIMIZATION_REVIEW_TERMS ?= matchingRows postingForRow
.PHONY: wire-optimization-candidate-review
wire-optimization-candidate-review:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source '$(WIRE_OPTIMIZATION_REVIEW_SOURCE)' \
		--history BENCHMARK.md \
		$(foreach term,$(WIRE_OPTIMIZATION_REVIEW_TERMS),--source-term '$(term)' --term '$(term)')

.PHONY: wire-tt024-text-index-append-fixture-syntax wire-tt024-text-index-append-test wire-tt024-text-index-append-aa wire-tt024-text-index-cursor-fixture-syntax wire-tt024-text-index-cursor-test wire-tt024-text-index-cursor-aa
wire-tt024-text-index-append-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatSchema/tt024_text_index_append_test.go

wire-tt024-text-index-append-test:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSchema \
		--run '^TestTT024MaterializedTextIndexAddMaintainsOrderedPostings$$' \
		--evidence recovery-artifacts/tt024-text-index-append-20261205

wire-tt024-text-index-append-aa:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode benchmark \
		--package ./hat/hatSchema \
		--bench '^BenchmarkTT024TextIndexBuild$$' \
		--benchtime 200ms \
		--count 8 \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/tt024-text-index-append-20261205

wire-tt024-text-index-cursor-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatSchema/tt024_text_index_cursor_test.go

wire-tt024-text-index-cursor-test:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSchema \
		--run '^TestTT024MaterializedTextIndexMatchingRowsParity$$' \
		--evidence recovery-artifacts/tt024-text-index-cursor-20261205

wire-tt024-text-index-cursor-aa:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode benchmark \
		--package ./hat/hatSchema \
		--bench '^BenchmarkTT024PhraseIndexed$$' \
		--benchtime 200ms \
		--count 8 \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/tt024-text-index-cursor-20261205

wire-request-release-check:
	python3 scripts/publish_makefile_split.py request-release-check

wire-request-release-stage:
	python3 scripts/publish_makefile_split.py request-release-stage

wire-request-release-restage:
	python3 scripts/publish_makefile_split.py request-release-restage

wire-request-release-review:
	python3 scripts/publish_makefile_split.py request-release-review

wire-request-release-commit:
	python3 scripts/publish_makefile_split.py request-release-commit

wire-request-release-push:
	python3 scripts/publish_makefile_split.py request-release-push

wire-buffer-pool-push:
	python3 scripts/publish_makefile_split.py wire-buffer-push
