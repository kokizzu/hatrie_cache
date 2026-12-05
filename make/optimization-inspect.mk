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

.PHONY: optimization-review-publication-workflow
optimization-review-publication-workflow:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source scripts/optimization_publication.py \
		--history GOAL_PROGRESS.md \
		--source-term expected_staged_paths \
