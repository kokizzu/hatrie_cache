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
