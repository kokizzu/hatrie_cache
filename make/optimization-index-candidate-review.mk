.PHONY: sql-parts-paired
sql-parts-paired:
	python3 -B scripts/sql_posting_tail.py --parts paired

.PHONY: inspect-sql-parts-frames test-sql-parts-memory test-sql-parts-race
inspect-sql-parts-frames:
	python3 -B scripts/sql_posting_tail.py --parts frames
test-sql-parts-memory test-sql-parts-race:
	python3 -B scripts/sql_posting_tail.py --parts $(subst test-sql-parts-,,$@)

.PHONY: sql-composite-paired
sql-composite-paired:
	python3 -B scripts/sql_posting_tail.py --composite paired

.PHONY: inspect-sql-composite-frames test-sql-composite-memory test-sql-composite-race
inspect-sql-composite-frames:
	python3 -B scripts/sql_posting_tail.py --composite frames
test-sql-composite-memory test-sql-composite-race:
	python3 -B scripts/sql_posting_tail.py --composite $(subst test-sql-composite-,,$@)

.PHONY: sql-consume-paired
sql-consume-paired:
	python3 -B scripts/sql_posting_tail.py --consume paired

.PHONY: inspect-sql-consume-frames test-sql-consume-memory test-sql-consume-race
inspect-sql-consume-frames:
	python3 -B scripts/sql_posting_tail.py --consume frames
test-sql-consume-memory test-sql-consume-race:
	python3 -B scripts/sql_posting_tail.py --consume $(subst test-sql-consume-,,$@)

.PHONY: sql-position-row-paired
sql-position-row-paired:
	python3 -B scripts/sql_posting_tail.py --position-row paired

.PHONY: inspect-sql-position-row-frames test-sql-position-row-memory test-sql-position-row-race
inspect-sql-position-row-frames:
	python3 -B scripts/sql_posting_tail.py --position-row frames
test-sql-position-row-memory test-sql-position-row-race:
	python3 -B scripts/sql_posting_tail.py --position-row $(subst test-sql-position-row-,,$@)

.PHONY: sql-row-paired
sql-row-paired:
	python3 -B scripts/sql_posting_tail.py --row paired

.PHONY: inspect-sql-row-frames test-sql-row-memory test-sql-row-race
inspect-sql-row-frames:
	python3 -B scripts/sql_posting_tail.py --row frames
test-sql-row-memory test-sql-row-race:
	python3 -B scripts/sql_posting_tail.py --row $(subst test-sql-row-,,$@)

.PHONY: inspect-sql-union-frames inspect-sql-position-frames inspect-sql-posting-tail-frames
inspect-sql-union-frames:
	python3 -B scripts/sql_posting_tail.py --union frames
inspect-sql-position-frames:
	python3 -B scripts/sql_posting_tail.py --position frames
inspect-sql-posting-tail-frames:
	python3 -B scripts/sql_posting_tail.py --plan frames

.PHONY: sql-union-parity sql-union-paired
sql-union-parity sql-union-paired:
	python3 -B scripts/sql_posting_tail.py --union $(subst sql-union-,,$@)

.PHONY: test-sql-union-memory test-sql-union-race
test-sql-union-memory test-sql-union-race:
	python3 -B scripts/sql_posting_tail.py --union $(subst test-sql-union-,,$@)

.PHONY: sql-position-parity sql-position-paired
sql-position-parity sql-position-paired:
	python3 -B scripts/sql_posting_tail.py --position $(subst sql-position-,,$@)

.PHONY: test-sql-position-memory test-sql-position-race
test-sql-position-memory test-sql-position-race:
	python3 -B scripts/sql_posting_tail.py --position $(subst test-sql-position-,,$@)

.PHONY: sql-posting-tail-parity sql-posting-tail-paired
sql-posting-tail-parity sql-posting-tail-paired:
	python3 -B scripts/sql_posting_tail.py --plan $(subst sql-posting-tail-,,$@)

.PHONY: control-sql-posting-retention
control-sql-posting-retention:
	python3 -B scripts/sql_posting_tail.py --controlled-retention

.PHONY: attribute-sql-posting-retention
attribute-sql-posting-retention:
	python3 -B scripts/sql_posting_tail.py --attribute-retention

.PHONY: calibrate-sql-posting-retention
calibrate-sql-posting-retention:
	python3 -B scripts/sql_posting_tail.py --calibrate-retention

.PHONY: test-sql-text-posting-tail-memory
test-sql-text-posting-tail-memory:
	python3 -B scripts/sql_posting_tail.py --memory

.PHONY: test-sql-text-posting-tail-race
test-sql-text-posting-tail-race:
	python3 -B scripts/sql_posting_tail.py

.PHONY: test-sql-text-posting-tail
test-sql-text-posting-tail:
	bash scripts/sql_text_posting_tail.sh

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
