# wire buffer pool workflow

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

.PHONY: profile-wire-response-capacity profile-wire-response-retention
profile-wire-response-capacity:
	python3 -B scripts/wire_capacity.py

profile-wire-response-retention:
	python3 -B scripts/wire_capacity.py --retention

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
