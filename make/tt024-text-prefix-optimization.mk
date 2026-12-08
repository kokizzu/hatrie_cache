.PHONY: optimization-tt024-streaming-prefix-fixture-syntax test-tt024-streaming-prefix-parity test-tt024-streaming-prefix-sql-parity
optimization-tt024-streaming-prefix-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatSql/tt024_streaming_text_prefix_candidate_test.go

test-tt024-streaming-prefix-parity: optimization-tt024-streaming-prefix-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestTT024StreamingTextPrefixCandidateParity$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/tt024-streaming-prefix-20261207

test-tt024-streaming-prefix-sql-parity: optimization-tt024-streaming-prefix-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatCache \
		--run '^TestSQLTextPrefixContainsWithoutIndex$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/tt024-streaming-prefix-20261207

.PHONY: optimization-tt024-text-index-update-delta-fixture-syntax test-tt024-text-index-update-delta-parity
optimization-tt024-text-index-update-delta-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatSchema/tt024_text_index_update_delta_test.go

test-tt024-text-index-update-delta-parity: optimization-tt024-text-index-update-delta-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSchema \
		--run '^TestTT024TextIndex(UpdateDeltaParity|UpsertDeltaPublicParity|MaintainsInsertAndUpsert)$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/tt024-text-index-update-delta-20261209
