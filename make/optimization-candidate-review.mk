.PHONY: optimization-review-packed-boolean-predicate
optimization-review-packed-boolean-predicate:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source BENCHMARK.md \
		--history BENCHMARK.md \
		--source-term 'M065t: SQL Packed Boolean Predicate Kernel' \
		--term M065t

.PHONY: test-m065t-sparse-boolean-parity
test-m065t-sparse-boolean-parity:
	GOMAXPROCS=1 \
	GO_TEST_RUN='^TestSQLColumnarBooleanSparseMaskParity$$' \
	GO_TEST_PACKAGE=./hat/hatSql \
	GO_TEST_EVIDENCE_DIR=recovery-artifacts/m065t-sparse-boolean-20261205 \
	GO_TEST_SCRATCH_PREFIX=hatrie-go-test-values. \
	GO_TEST_TARGET='make test-m065t-sparse-boolean-parity' \
	GO_TEST_LABEL='M065t sparse boolean mask test-first parity' \
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_c015_isolated.py

.PHONY: test-ch048-numeric-not-between-parity
test-ch048-numeric-not-between-parity:
	GO_TEST_MODE=test \
	GO_TEST_PACKAGE=./hat/hatSql \
	GO_TEST_RUN='TestCH048NumericNotBetweenPackedParity' \
	GO_TEST_EVIDENCE_DIR=recovery-artifacts/ch048-numeric-not-between-20261205 \
	GO_TEST_TARGET='make test-ch048-numeric-not-between-parity' \
	GO_TEST_LABEL='CH-048 numeric NOT BETWEEN test-first parity' \
	GO_TEST_SCRATCH_PREFIX=hatrie-go-test-values. \
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_c015_isolated.py

.PHONY: optimization-ch048-cross-field-numeric-or-fixture-syntax test-ch048-cross-field-numeric-or-parity
optimization-ch048-cross-field-numeric-or-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatSql/ch048_cross_field_numeric_or_candidate_test.go

test-ch048-cross-field-numeric-or-parity: optimization-ch048-cross-field-numeric-or-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestCH048CrossFieldNumericORCandidateParity$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/ch048-cross-field-numeric-or-20261207

.PHONY: optimization-ch048-cross-field-numeric-or-aa-fixture-syntax test-ch048-cross-field-numeric-or-aa-setup test-ch048-cross-field-numeric-or-aa
optimization-ch048-cross-field-numeric-or-aa-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatSql/ch048_cross_field_numeric_or_aa_test.go

test-ch048-cross-field-numeric-or-aa-setup: optimization-ch048-cross-field-numeric-or-aa-fixture-syntax
	HATRIE_CH048_NUMERIC_OR_AA_SETUP=1 PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestCH048CrossFieldNumericORAASetup$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/ch048-cross-field-numeric-or-20261207

test-ch048-cross-field-numeric-or-aa: optimization-ch048-cross-field-numeric-or-aa-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestCH048CrossFieldNumericORUnchangedSourceAA$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/ch048-cross-field-numeric-or-20261207

.PHONY: optimization-review-ch037-nested-map-array-join
optimization-review-ch037-nested-map-array-join:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source hat/hatSql/array_join.go \
		--history BENCHMARK.md \
		--source-term sqlArrayJoinNestedField \
		--term sqlArrayJoinNestedField
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source BENCHMARK.md \
		--history BENCHMARK.md \
		--source-term CANDIDATE-CH037-NESTED-MAP-ARRAY-JOIN-LOOKUP-001 \
		--term sqlArrayJoinNestedField

.PHONY: optimization-review-latest-optimization-state
optimization-review-latest-optimization-state:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source GOAL_PROGRESS.md \
		--history BENCHMARK.md \
		--tail 60 \
		--term __no_match__
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source BENCHMARK.md \
		--history BENCHMARK.md \
		--tail 20 \
		--term __no_match__
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source Makefile \
		--history BENCHMARK.md \
		--source-term inspect-open-ideas \
		--term __no_match__

.PHONY: optimization-review-open-idea-inventory
optimization-review-open-idea-inventory:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source scripts/inspect-open-ideas.sh \
		--history BENCHMARK.md \
		--tail 160 \
		--term __no_match__

.PHONY: optimization-review-wire-candidate-screen
optimization-review-wire-candidate-screen:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source hat/hatCommand/wire.go \
		--history BENCHMARK.md \
		--source-term writeCommandResponseWire \
		--term __no_match__
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source hat/hatCommand/wire.go \
		--history BENCHMARK.md \
		--source-term cacheCommandResponseToPooledProto \
		--term __no_match__
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source hat/hatCommand/wire.go \
		--history BENCHMARK.md \
		--source-term fillCacheCommandResponseProto \
		--term __no_match__
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source hat/hatCommand/wire_buffer_pool_test.go \
		--history BENCHMARK.md \
		--tail 140 \
		--term __no_match__
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source hat/hatCommand/wire_accept_test.go \
		--history BENCHMARK.md \
		--tail 100 \
		--term __no_match__
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source hat/hatCache/command_wire_test.go \
		--history BENCHMARK.md \
		--tail 120 \
		--term __no_match__
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source BENCHMARK.md \
		--history BENCHMARK.md \
		--source-term 'oversized command wire buffer' \
		--term 'oversized command wire buffer'

.PHONY: benchmark-command-response-size-aa
benchmark-command-response-size-aa:
	GOMAXPROCS=1 \
	GO_TEST_MODE=bench \
	GO_TEST_COUNT=8 \
	GO_TEST_PACKAGE=./hat/hatCommand \
	GO_TEST_BENCH=BenchmarkCommandResponseMarshalSizeAABaseline \
	GO_TEST_BENCHTIME=200ms \
	GO_TEST_EVIDENCE_DIR=recovery-artifacts/wire-response-marshal-aa-20261205 \
	GO_TEST_SCRATCH_PREFIX=hatrie-go-response-marshal. \
	GO_TEST_TARGET='make benchmark-command-response-size-aa' \
	GO_TEST_LABEL='Command response marshal size-pass A/A calibration' \
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_c015_isolated.py

.PHONY: optimization-review-command-response-size-aa
optimization-review-command-response-size-aa:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_wire_response_aa_report.py

.PHONY: test-mz025-active-count
test-mz025-active-count:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestTypedTableAggregateArrangementsActiveCountTracksLeases$$' \
		--evidence recovery-artifacts/mz025-active-count-20261205

.PHONY: benchmark-mz025-active-count-long-aa
.PHONY: optimization-checkpoint-view
optimization-checkpoint-view:
	python3 scripts/optimization_checkpoint_view.py

.PHONY: test-optimization-go-test-runner
OPTIMIZATION_GO_TEST_RUNNER_TEST_LOG ?= recovery-artifacts/optimization-go-test-runner-20261208/test.log
test-optimization-go-test-runner:
	@mkdir -p $(dir $(OPTIMIZATION_GO_TEST_RUNNER_TEST_LOG))
	@python3 -B -m unittest discover -s scripts -p 'test_optimization_go_test_runner.py' -v > '$(OPTIMIZATION_GO_TEST_RUNNER_TEST_LOG)' 2>&1; status=$$?; cat '$(OPTIMIZATION_GO_TEST_RUNNER_TEST_LOG)'; exit $$status

OPTIMIZATION_SEARCH_TERM ?= TypedTableSortedArrangement
export OPTIMIZATION_SEARCH_TERM

.PHONY: optimization-search-history
optimization-search-history:
	python3 scripts/optimization_checkpoint_view.py --search "$$OPTIMIZATION_SEARCH_TERM"

.PHONY: optimization-roaring-snapshot-single-decode-fixture-syntax test-roaring-snapshot-single-decode-characterization benchmark-roaring-snapshot-single-decode-calibration
optimization-roaring-snapshot-single-decode-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_fixture_syntax.py --fixture hat/hatDataStructure/roaring_snapshot_single_decode_test.go
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_fixture_syntax.py --fixture hat/hatDataStructure/roaring_snapshot_single_decode_internal_test.go
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_fixture_syntax.py --fixture hat/hatDataStructure/roaring_snapshot_single_decode_calibration_test.go

test-roaring-snapshot-single-decode-characterization: optimization-roaring-snapshot-single-decode-fixture-syntax
	@python3 -B scripts/optimization_go_test_runner.py --mode test --package ./hat/hatDataStructure --run '^TestRoaring(BitmapSnapshotRestore(Characterization|PreservesValidationErrors|SingleDecodeParity)|SnapshotRestoreCalibrationWorkloadShapes)$$' --verbose --evidence recovery-artifacts/roaring-snapshot-single-decode-20261208

benchmark-roaring-snapshot-single-decode-calibration: optimization-roaring-snapshot-single-decode-fixture-syntax
	HATRIE_ROARING_SNAPSHOT_AA=1 PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestRoaringBitmapSnapshotRestoreCalibration$$' \
		--benchtime 200ms \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--verbose \
		--evidence recovery-artifacts/roaring-snapshot-single-decode-20261208

OPTIMIZATION_STAGE_PATCH_PATH ?=
OPTIMIZATION_STAGE_PATCH_PLAN ?= /tmp/hatrie-optimization-stage-patch-cleanup.plan
.PHONY: optimization-stage-patch-cleanup-preview optimization-stage-patch-cleanup-apply
optimization-stage-patch-cleanup-preview:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_stage_patch_cleanup.py plan --path '$(OPTIMIZATION_STAGE_PATCH_PATH)' --plan '$(OPTIMIZATION_STAGE_PATCH_PLAN)'

optimization-stage-patch-cleanup-apply:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_stage_patch_cleanup.py apply --path '$(OPTIMIZATION_STAGE_PATCH_PATH)' --plan '$(OPTIMIZATION_STAGE_PATCH_PLAN)'

.PHONY: optimization-candidate-diff
optimization-candidate-diff:
	python3 scripts/optimization_candidate_diff.py

.PHONY: stage-mz025-active-count
stage-mz025-active-count:
	python3 scripts/optimization_stage_mz025_active_count.py

.PHONY: commit-mz025-active-count
commit-mz025-active-count:
	python3 scripts/optimization_stage_mz025_active_count.py commit

.PHONY: push-mz025-active-count
push-mz025-active-count:
	python3 scripts/optimization_stage_mz025_active_count.py push

.PHONY: stage-mz025-progress
stage-mz025-progress:
	python3 scripts/optimization_stage_mz025_active_count.py stage-progress

.PHONY: commit-mz025-progress
commit-mz025-progress:
	python3 scripts/optimization_stage_mz025_active_count.py commit-progress

.PHONY: push-mz025-progress
push-mz025-progress:
	python3 scripts/optimization_stage_mz025_active_count.py push-progress

benchmark-mz025-active-count-long-aa:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode benchmark \
		--package ./hat/hatSql \
		--bench '^BenchmarkTypedTableAggregateArrangementsActiveCount$$' \
		--benchtime 1s \
		--count 8 \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/mz025-active-count-long-window-20261206

.PHONY: optimization-ordered-index-rekey-fixture-syntax test-ordered-index-rekey-parity
optimization-ordered-index-rekey-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/ordered_index_rekey_candidate_test.go

test-ordered-index-rekey-parity: optimization-ordered-index-rekey-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestOrderedIndexRekeySingleShiftCandidateParity$$' \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/ordered-index-rekey-single-shift-20261206

.PHONY: optimization-topk-sparse-restore-fixture-syntax test-topk-sparse-restore-parity
optimization-topk-sparse-restore-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/top_k_restore_candidate_test.go

test-topk-sparse-restore-parity: optimization-topk-sparse-restore-fixture-syntax
	GOMAXPROCS=1 \
	GO_TEST_MODE=test \
	GO_TEST_PACKAGE=./hat/hatDataStructure \
	GO_TEST_RUN='^TestTopKSparseSnapshotRestoreParity$$' \
	GO_TEST_EVIDENCE_DIR=recovery-artifacts/topk-sparse-restore-20261206 \
	GO_TEST_SCRATCH_PREFIX=hatrie-go-topk-restore. \
	GO_TEST_TARGET='make test-topk-sparse-restore-parity' \
	GO_TEST_LABEL='Top-K sparse restore test-first parity' \
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_c015_isolated.py

MZ038_RUN_TAG ?= baseline

.PHONY: optimization-mz038-large-page-fixture-syntax test-mz038-large-page-parity
optimization-mz038-large-page-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatSql/mz038_large_page_snapshot_candidate_test.go

test-mz038-large-page-parity: optimization-mz038-large-page-fixture-syntax
	GO_TEST_LOG=recovery-artifacts/mz038-large-page-snapshot-20261206/$(MZ038_RUN_TAG)-parity.log \
	GO_TEST_PACKAGE=./hat/hatSql \
	GO_TEST_RUN='^(TestMZ038LargePageSnapshotIsolation|TestTypedTableSortedArrangementRowsPageReturnsBoundedIndependentSnapshot)$$' \
	GO_TEST_SCRATCH_PREFIX=hatrie-go-test-values \
	GO_TEST_MODE=test \
	bash ./scripts/go-test-isolated.sh

.PHONY: optimization-tt024-single-token-fixture-syntax test-tt024-single-token-posting-parity
optimization-tt024-single-token-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatSchema/tt024_single_token_posting_candidate_test.go

test-tt024-single-token-posting-parity: optimization-tt024-single-token-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSchema \
		--run '^TestTT024SingleTokenPosting(EmitParity|PublicLookupParityAndOwnership)$$' \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/tt024-single-token-fast-path-20261206

.PHONY: optimization-tt024-prefix-single-posting-fixture-syntax test-tt024-prefix-single-posting-parity
optimization-tt024-prefix-single-posting-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatCache/tt024_prefix_single_posting_candidate_test.go

test-tt024-prefix-single-posting-parity: optimization-tt024-prefix-single-posting-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatCache \
		--run '^TestTT024PrefixSinglePostingCandidateParity$$' \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/tt024-prefix-single-posting-20261206

.PHONY: optimization-sb-monotonic-append-fixture-syntax test-sb-monotonic-append-parity
optimization-sb-monotonic-append-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/sparse_bitset_monotonic_append_candidate_test.go

test-sb-monotonic-append-parity: optimization-sb-monotonic-append-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestSparseBitsetMonotonicContainerAppendParity$$' \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/sb-monotonic-container-append-20261206

.PHONY: optimization-sb-monotonic-append-calibration-fixture-syntax
optimization-sb-monotonic-append-calibration-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/sparse_bitset_monotonic_append_candidate_test.go
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/sparse_bitset_monotonic_append_calibration_test.go

.PHONY: test-sb-monotonic-append-pinned-host-gate
test-sb-monotonic-append-pinned-host-gate: optimization-sb-monotonic-append-calibration-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestSparseBitsetAppendPinnedHostGateCPULimit$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--verbose \
		--evidence recovery-artifacts/sb-monotonic-container-append-20261206

.PHONY: optimization-chu13-two-token-fixture-syntax test-chu13-two-token-phrase-parity
optimization-chu13-two-token-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/ch_u13_two_token_phrase_candidate_test.go

test-chu13-two-token-phrase-parity: optimization-chu13-two-token-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestCHU13TwoTokenPhrasePostingCandidateParity$$' \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/chu13-two-token-fastpath-20261206

.PHONY: test-chu48-ranked-output-reuse-identical-aa-contract
test-chu48-ranked-output-reuse-identical-aa-contract: optimization-chu48-ranked-output-reuse-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestCHU48RankedOutputReuseIdenticalAAArmsShareCallable$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--verbose \
		--evidence recovery-artifacts/chu48-ranked-output-reuse-20261216-identical-aa

.PHONY: benchmark-chu48-ranked-output-reuse-identical-aa
benchmark-chu48-ranked-output-reuse-identical-aa: optimization-chu48-ranked-output-reuse-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode benchmark \
		--package ./hat/hatDataStructure \
		--bench '^BenchmarkCHU48RankedOutputReuseAAIdenticalControl$$' \
		--benchtime 2s \
		--count 1 \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--verbose \
		--evidence recovery-artifacts/chu48-ranked-output-reuse-20261216-identical-aa

.PHONY: optimization-chu48-wand-fixture-syntax test-chu48-wand-parity
optimization-chu48-wand-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/chu48_wand_candidate_test.go

test-chu48-wand-parity: optimization-chu48-wand-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestCHU48WANDCandidate(Parity|RandomizedLifecycleParity)$$' \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/chu48-bm25-wand-20261206

.PHONY: benchmark-chu48-wand-expanded-aa
benchmark-chu48-wand-expanded-aa: optimization-chu48-wand-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode benchmark \
		--package ./hat/hatDataStructure \
		--bench '^BenchmarkCHU48WANDAAExpandedControl$$' \
		--benchtime 1s \
		--count 1 \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/chu48-bm25-wand-20261206

.PHONY: optimization-hash-index-lookup-fixture-syntax test-hash-index-lookup-capacity-parity
optimization-hash-index-lookup-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/hash_index_lookup_capacity_candidate_test.go

test-hash-index-lookup-capacity-parity: optimization-hash-index-lookup-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestHashIndexLookupCapacityCandidateParity$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/hash-index-lookup-into-20261207

.PHONY: optimization-bloom-fused-fnv-fixture-syntax test-bloom-fused-fnv-parity benchmark-bloom-fused-fnv-aa
optimization-bloom-fused-fnv-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/bloom_fused_fnv_candidate_test.go

test-bloom-fused-fnv-parity: optimization-bloom-fused-fnv-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestBloomFusedFNVPairCandidate(MatchesReferenceHashes|PreservesByteBloomBehavior)$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/bloom-fused-fnv-dual-hash-20261207

benchmark-bloom-fused-fnv-aa: optimization-bloom-fused-fnv-fixture-syntax
	HATRIE_BLOOM_FNV_AA=1 PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestBloomFusedFNVCurrentSourceAA$$' \
		--benchtime 500ms \
		--cpu 1 \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/bloom-fused-fnv-dual-hash-20261207

.PHONY: optimization-chu13-matchall-stack-scratch-fixture-syntax test-chu13-matchall-stack-scratch-parity
optimization-chu13-matchall-stack-scratch-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/ch_u13_matchall_stack_scratch_candidate_test.go

test-chu13-matchall-stack-scratch-parity: optimization-chu13-matchall-stack-scratch-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestCHU13MatchAllStackScratchCandidateParity$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/chu13-matchall-stack-scratch-20261208

test-chu13-matchall-pinned-host-gate: optimization-chu13-matchall-stack-scratch-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestCHU13MatchAllPinnedHostGateCPULimit$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--verbose \
		--evidence recovery-artifacts/chu13-matchall-stack-scratch-20261208

.PHONY: optimization-chu13-matchany-pairwise-union-fixture-syntax test-chu13-matchany-pairwise-union-parity
optimization-chu13-matchany-pairwise-union-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/ch_u13_matchany_pairwise_union_candidate_test.go

test-chu13-matchany-pairwise-union-parity: optimization-chu13-matchany-pairwise-union-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestCHU13MatchAnyPairwiseUnionCandidateParity$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/chu13-matchany-pairwise-union-20261208

.PHONY: test-chu13-matchany-pinned-host-gate
test-chu13-matchany-pinned-host-gate: optimization-chu13-matchany-pairwise-union-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestCHU13MatchAnyPinnedHostGateCPULimit$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--verbose \
		--evidence recovery-artifacts/chu13-matchany-pairwise-union-20261208

.PHONY: test-ch030-dynamic-map-exists-baseline
test-ch030-dynamic-map-exists-baseline:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestCH030' \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/ch030-dynamic-map-exists-20261213

.PHONY: test-ch030-dynamic-map-exists-parity
test-ch030-dynamic-map-exists-parity:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestCH030DynamicMapExistsCandidate' \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/ch030-dynamic-map-exists-20261213

.PHONY: optimization-ch030-dynamic-map-exists-aa-fixture-syntax test-ch030-dynamic-map-exists-aa-gate test-ch030-dynamic-map-exists-aa-harness benchmark-ch030-dynamic-map-exists-aa
optimization-ch030-dynamic-map-exists-aa-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_fixture_syntax.py \
		--fixture hat/hatSql/ch030_dynamic_map_exists_aa_test.go

test-ch030-dynamic-map-exists-aa-gate:
	PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover \
		-s scripts -p 'test_ch030_dynamic_map_exists_aa.py' -v

test-ch030-dynamic-map-exists-aa-harness: optimization-ch030-dynamic-map-exists-aa-fixture-syntax test-ch030-dynamic-map-exists-aa-gate
	HATRIE_CH030_DYNAMIC_MAP_EXISTS_AA_SETUP=1 PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestCH030DynamicMapExistsAA(HostGateParsing|ResourcesEqual|Setup)$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/ch030-dynamic-map-exists-20261215-v2

benchmark-ch030-dynamic-map-exists-aa: optimization-ch030-dynamic-map-exists-aa-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/ch030_dynamic_map_exists_aa.py

.PHONY: test-ch037-nested-map-array-join-paired-aa-gate
test-ch037-nested-map-array-join-paired-aa-gate:
	PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover \
		-s scripts -p 'test_ch037_nested_map_array_join_paired_aa.py' -v

.PHONY: optimization-ch037-nested-map-array-join-paired-aa-fixture-syntax test-ch037-nested-map-array-join-paired-aa-harness benchmark-ch037-nested-map-array-join-paired-aa
optimization-ch037-nested-map-array-join-paired-aa-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_fixture_syntax.py \
		--fixture hat/hatSql/ch037_nested_map_array_join_paired_aa_test.go

test-ch037-nested-map-array-join-paired-aa-harness: optimization-ch037-nested-map-array-join-paired-aa-fixture-syntax test-ch037-nested-map-array-join-paired-aa-gate
	HATRIE_CH037_NESTED_MAP_ARRAY_JOIN_PAIRED_AA_SETUP=1 PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestCH037(ArrayJoin.*|NestedMapArrayJoinPairedAA(HostGateParsing|ResourceEquality|Spread|ResourceStability|Setup))$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/ch037-nested-map-array-join-paired-aa-20261214

benchmark-ch037-nested-map-array-join-paired-aa: optimization-ch037-nested-map-array-join-paired-aa-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/ch037_nested_map_array_join_paired_aa.py
