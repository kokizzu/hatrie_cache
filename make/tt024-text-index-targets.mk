# TT-024 text-index workflow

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
