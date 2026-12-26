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

.PHONY: test-tt024-text-index-update-delta-aa-harness
test-tt024-text-index-update-delta-aa-harness:
	PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
		-s scripts \
		-p 'test_tt024_text_index_update_delta_aa.py' \
		-v

.PHONY: optimization-tt024-text-index-update-delta-aa-fixture-syntax test-tt024-text-index-update-delta-aa-go-harness benchmark-tt024-text-index-update-delta-aa
optimization-tt024-text-index-update-delta-aa-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatSchema/tt024_text_index_update_delta_aa_test.go

test-tt024-text-index-update-delta-aa-go-harness: optimization-tt024-text-index-update-delta-aa-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSchema \
		--run '^(TestTT024TextIndexUpdateDeltaHarness(DecisionGates|HostGate|Spread|SetupParity)|TestTT024TextIndex(UpdateDeltaParity|UpsertDeltaPublicParity|MaintainsInsertAndUpsert))$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/tt024-text-index-update-delta-aa-20261214

.PHONY: optimization-tt024-text-index-update-delta-thread-cpu-fixture-syntax test-tt024-text-index-update-delta-thread-cpu-go-harness
optimization-tt024-text-index-update-delta-thread-cpu-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatSchema/tt024_text_index_update_delta_thread_cpu_linux_test.go

test-tt024-text-index-update-delta-thread-cpu-go-harness: optimization-tt024-text-index-update-delta-thread-cpu-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSchema \
		--run '^TestTT024TextIndexUpdateDeltaThreadCPU' \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--verbose \
		--evidence recovery-artifacts/tt024-text-index-update-delta-thread-cpu-20261219

.PHONY: benchmark-tt024-text-index-update-delta-thread-cpu
benchmark-tt024-text-index-update-delta-thread-cpu:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/tt024_text_index_update_delta_aa.py --thread-cpu

benchmark-tt024-text-index-update-delta-aa:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/tt024_text_index_update_delta_aa.py
