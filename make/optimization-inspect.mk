.PHONY: optimization-inspect-command-wire

optimization-inspect-command-wire:
	python3 scripts/optimization_source_report.py \
		--source hat/hatCommand/wire.go \
		--history BENCHMARK.md \
		--source-term commandWireFormatFromAccept \
		--source-term parseCommandWireAccept \
		--term commandWireFormatFromAccept \
		--term parseCommandWireAccept
.PHONY: optimization-review-mz028-small-batch
optimization-review-mz028-small-batch:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source hat/hatSql/typed_table_aggregate_dictionary.go \
		--history BENCHMARK.md \
		--source-term compactOrderedGroups \
		--term compactOrderedGroups \
		--term 'MZ-028 small-batch'

.PHONY: optimization-review-current-checkpoint
optimization-review-current-checkpoint:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source GOAL_PROGRESS.md \
		--history BENCHMARK.md \
		--source-term CP2868 \
		--source-term CP2869 \
		--term 'MZ-028 candidate'
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source TMP_TEST_CLEANUP_20261010.md \
		--history BENCHMARK.md \
		--source-term 'MZ-028 small-batch current-source parity' \
		--term 'MZ-028'

.PHONY: optimization-review-hatcache-package-failures
optimization-review-hatcache-package-failures:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source recovery-artifacts/tt024-text-index-union-20261205/packages-20261205T024343.265265227Z.log \
		--history BENCHMARK.md \
		--source-term TestReleaseCommandRequestProtoClearsPooledData \
		--source-term TestHatTrieSQLJSONIndexValueEstimateUsesExactPostingCount \
		--source-term TestExecuteSQLQueryUsesOneSnapshotForRepeatedSources \
		--source-term TestHatTrieSQLJSONIndexStatsExposeSkewAndExplainEstimate \
		--term TestReleaseCommandRequestProtoClearsPooledData \
		--term TestHatTrieSQLJSONIndexValueEstimateUsesExactPostingCount \
		--term TestExecuteSQLQueryUsesOneSnapshotForRepeatedSources \
		--term TestHatTrieSQLJSONIndexStatsExposeSkewAndExplainEstimate

.PHONY: optimization-review-hatcache-failure-sources
optimization-review-hatcache-failure-sources:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source hat/hatCache/command_wire_test.go \
		--history BENCHMARK.md \
		--source-term TestReleaseCommandRequestProtoClearsPooledData \
		--term releaseCommandRequestProto
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source hat/hatCommand/wire.go \
		--history BENCHMARK.md \
		--source-term releaseCommandRequestProto \
		--term 'request proto release' \
		--term 'command wire'
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source hat/hatCache/sql_production_test.go \
		--history BENCHMARK.md \
		--source-term TestHatTrieSQLJSONIndexValueEstimateUsesExactPostingCount \
		--source-term TestHatTrieSQLJSONIndexStatsExposeSkewAndExplainEstimate \
		--source-term TestExecuteSQLQueryUsesOneSnapshotForRepeatedSources \
		--term JSONIndexValueEstimate \
		--term JSONIndexStatsExposeSkew \
		--term OneSnapshotForRepeatedSources

.PHONY: optimization-review-mu013-indexed-scan-estimates
optimization-review-mu013-indexed-scan-estimates:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source hat/hatSql/mu013_cardinality_estimates.go \
		--source hat/hatSql/mu013_cardinality_estimates_internal_test.go \
		--history BENCHMARK.md \
		--source-term sqlExplainCardinalityStepMatches \
		--source-term TestMU013IndexedScanEstimateMatchesFilterForSameSource \
		--term sqlMergeExplainCardinalityEstimates \
		--term TestHatTrieSQLJSONIndexValueEstimateUsesExactPostingCount \
		--term TestHatTrieSQLJSONIndexStatsExposeSkewAndExplainEstimate
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source recovery-artifacts/mu013-indexed-scan-estimates-20261205/go-test-1796444801534432079.log \
		--history BENCHMARK.md \
		--source-term TestHatTrieSQLJSONIndexValueEstimateUsesExactPostingCount \
		--source-term TestHatTrieSQLJSONIndexStatsExposeSkewAndExplainEstimate

.PHONY: test-mu013-indexed-scan-estimates
test-mu013-indexed-scan-estimates:
	GO_TEST_PACKAGE=./hat/hatCache \
	GO_TEST_RUN='^TestHatTrieSQLJSONIndex(ValueEstimateUsesExactPostingCount|StatsExposeSkewAndExplainEstimate)$$' \
	GO_TEST_MODE=test \
	GO_TEST_TARGET='make test-mu013-indexed-scan-estimates' \
	GO_TEST_LABEL='M-U013 indexed scan estimate attachment tests' \
	GO_TEST_EVIDENCE_DIR='recovery-artifacts/mu013-indexed-scan-estimates-20261205' \
	GO_TEST_SCRATCH_PREFIX='hatrie-go-test-values.' \
	python3 scripts/test_c015_isolated.py

.PHONY: test-mu013-indexed-scan-match
test-mu013-indexed-scan-match:
	GO_TEST_PACKAGE=./hat/hatSql \
	GO_TEST_RUN='^TestMU013IndexedScanEstimateMatchesFilterForSameSource$$' \
	GO_TEST_MODE=test \
	GO_TEST_TARGET='make test-mu013-indexed-scan-match' \
	GO_TEST_LABEL='M-U013 indexed scan estimate source matching test' \
	GO_TEST_EVIDENCE_DIR='recovery-artifacts/mu013-indexed-scan-estimates-20261205' \
	GO_TEST_SCRATCH_PREFIX='hatrie-go-test-values.' \
	python3 scripts/test_c015_isolated.py

.PHONY: optimization-review-mu013-indexed-scan-unit-log
optimization-review-mu013-indexed-scan-unit-log:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source recovery-artifacts/mu013-indexed-scan-estimates-20261205/go-test-1796444716475829913.log \
		--history BENCHMARK.md \
		--tail 91 \
		--term sqlExplainCardinalityStepMatches

.PHONY: format-wire-accept-preference test-wire-accept-preference benchmark-wire-accept-preference
format-wire-accept-preference:
	gofmt -w hat/hatCommand/wire_accept_test.go

test-wire-accept-preference:
	GO_TEST_PACKAGE=./hat/hatCommand \
	GO_TEST_RUN='^TestCommandWireFormatFromAcceptPreference$$' \
	GO_TEST_MODE=test \
	GO_TEST_TARGET='make test-wire-accept-preference' \
	GO_TEST_LABEL='command wire Accept preference parity' \
	GO_TEST_EVIDENCE_DIR='recovery-artifacts/wire-accept-preference-20261205' \
	GO_TEST_SCRATCH_PREFIX='hatrie-go-test-wireaccept.' \
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_c015_isolated.py

benchmark-wire-accept-preference:
	GOMAXPROCS=1 \
	GO_TEST_PACKAGE=./hat/hatCommand \
	GO_TEST_MODE=bench \
	GO_TEST_COUNT=8 \
	GO_TEST_BENCHTIME=1s \
	GO_TEST_BENCH='^BenchmarkCommandWireFormatFromAccept$$' \
	GO_TEST_TARGET='make benchmark-wire-accept-preference' \
	GO_TEST_LABEL='command wire Accept parser benchmark' \
	GO_TEST_EVIDENCE_DIR='recovery-artifacts/wire-accept-preference-20261205' \
	GO_TEST_SCRATCH_PREFIX='hatrie-go-bench-wireaccept.' \
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_c015_isolated.py

.PHONY: optimization-review-wire-source
optimization-review-wire-source:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source hat/hatCommand/wire.go \
		--source hat/hatCommand/wire_test.go \
		--source hat/hatCommand/wire_accept_test.go \
		--source scripts/test_c015_isolated.py \
		--source make/wire-buffer-pool.mk \
		--history BENCHMARK.md \
		--tail 795

.PHONY: optimization-review-wire-accept-history
optimization-review-wire-accept-history:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source hat/hatCommand/wire.go \
		--history BENCHMARK.md \
		--source-term commandWireFormatFromAccept \
		--source-term parseCommandWireAccept \
		--source-term commandWireAcceptPreference \
		--term commandWireFormatFromAccept \
		--term parseCommandWireAccept \
		--term FormatFromAccept \
		--term Accept

.PHONY: optimization-review-wire-accept-baseline
optimization-review-wire-accept-baseline:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source recovery-artifacts/wire-accept-preference-20261205/go-test-1796446289840390368.log \
		--history BENCHMARK.md \
		--source-term BenchmarkCommandWireFormatFromAccept \
		--term commandWireFormatFromAccept

.PHONY: optimization-report-wire-accept-benchmarks
optimization-report-wire-accept-benchmarks:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_benchmark_report.py \
		--root recovery-artifacts/wire-accept-preference-20261205

.PHONY: optimization-review-mz028-state
optimization-review-mz028-state:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source GOAL_PROGRESS.md \
		--source hat/hatSql/typed_table_aggregate_dictionary.go \
		--history BENCHMARK.md \
		--source-term MZ028 \
		--source-term compactOrderedGroups \
		--source-term insertGroupOrderBatch \
		--term MZ028 \
		--term 'small-batch group-order' \
		--term '2 s' \
		--term 'Pending groups' \
		--term 'candidate implementation' \
		--term 'rollback'

.PHONY: optimization-review-columnar-null-predicate
optimization-review-columnar-null-predicate:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source hat/hatSql/columnar_null_predicate.go \
		--history BENCHMARK.md \
		--source-term sqlColumnarNullPredicate \
		--term sqlColumnarNullPredicate

.PHONY: optimization-review-wire-accept-cleanup
optimization-review-wire-accept-cleanup:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source TMP_TEST_CLEANUP_20261010.md \
		--history BENCHMARK.md \
		--source-term go-test-1796449409275897458 \
		--term commandWireFormatFromAccept

.PHONY: optimization-review-wire-accept-paired-aa-log
optimization-review-wire-accept-paired-aa-log:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source recovery-artifacts/wire-accept-preference-20261205/go-test-1796448787823068451.log \
		--history BENCHMARK.md \
		--source-term TestCommandWireAcceptPreferencePairedAA \
		--term 'paired A/A'

.PHONY: optimization-review-packed-boolean-predicate
optimization-review-packed-boolean-predicate:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source hat/hatSql/columnar_bool_predicate.go \
		--history BENCHMARK.md \
		--source-term matches \
		--term sqlColumnarBooleanPredicateKernel
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source hat/hatSql/columnar_bool_predicate_test.go \
		--history BENCHMARK.md \
		--source-term TestSQLColumnarBooleanPredicateKernelMatchesPackedRows \
		--term sqlColumnarBooleanPredicateKernel
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source hat/hatSql/columnar_bool_predicate_benchmark_test.go \
		--history BENCHMARK.md \
		--source-term BenchmarkSQLColumnarPackedBooleanPredicate \
		--term sqlColumnarBooleanPredicateKernel
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source make/optimization-inspect.mk \
		--history BENCHMARK.md \
		--source-term benchmark-wire-accept-preference \
		--term BenchmarkSQLColumnarPackedBooleanPredicate
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source BENCHMARK.md \
		--history BENCHMARK.md \
		--tail 40
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source GOAL_PROGRESS.md \
		--history BENCHMARK.md \
		--tail 40

.PHONY: optimization-review-publication-workflow
.PHONY: optimization-publication-review optimization-publication-register
.PHONY: optimization-publication-stage optimization-publication-verify
.PHONY: optimization-publication-commit optimization-publication-push
optimization-publication-review:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_publication.py review

optimization-publication-register:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_publication.py register

optimization-publication-stage:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_publication.py stage

optimization-publication-verify:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_publication.py verify

optimization-publication-commit:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_publication.py commit

optimization-publication-push:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_publication.py push

optimization-review-publication-workflow:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source scripts/optimization_publication.py \
		--history GOAL_PROGRESS.md \
		--source-term expected_staged_paths \
