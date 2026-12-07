.PHONY: optimization-tt024-streaming-prefix-fixture-syntax test-tt024-streaming-prefix-parity test-tt024-streaming-prefix-sql-parity benchmark-tt024-streaming-prefix-calibration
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

benchmark-tt024-streaming-prefix-calibration: optimization-tt024-streaming-prefix-fixture-syntax
	HATRIE_TT024_STREAMING_PREFIX_CALIBRATION=1 PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestTT024StreamingTextPrefixCalibration$$' \
		--benchtime 300ms \
		--cpu 1 \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/tt024-streaming-prefix-20261207
