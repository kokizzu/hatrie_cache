.PHONY: test-race-m065h-incremental-average-frame-window
test-race-m065h-incremental-average-frame-window:
	bash ./scripts/test-race-m065h-incremental-average-frame-window.sh

.PHONY: vet-m065h-incremental-average-frame-window
vet-m065h-incremental-average-frame-window:
	bash ./scripts/vet-m065h-incremental-average-frame-window.sh

.PHONY: review-m065h-incremental-average-frame-window
review-m065h-incremental-average-frame-window:
	bash ./scripts/review-m065h-incremental-average-frame-window.sh

.PHONY: commit-m065h-incremental-average-frame-window
commit-m065h-incremental-average-frame-window:
	bash ./scripts/commit-m065h-incremental-average-frame-window.sh

.PHONY: push-m065h-incremental-average-frame-window
push-m065h-incremental-average-frame-window:
	bash ./scripts/push-m065h-incremental-average-frame-window.sh
.PHONY: benchmark-m065i-incremental-distinct-frame-window
benchmark-m065i-incremental-distinct-frame-window:
	bash ./scripts/benchmark-m065i-incremental-distinct-frame-window.sh

.PHONY: format-m065i-incremental-distinct-frame-window
format-m065i-incremental-distinct-frame-window:
	bash ./scripts/format-m065i-incremental-distinct-frame-window.sh
.PHONY: test-m065i-incremental-distinct-frame-window
test-m065i-incremental-distinct-frame-window:
	bash ./scripts/test-m065i-incremental-distinct-frame-window.sh
.PHONY: test-race-m065i-incremental-distinct-frame-window
test-race-m065i-incremental-distinct-frame-window:
	bash ./scripts/test-race-m065i-incremental-distinct-frame-window.sh

.PHONY: vet-m065i-incremental-distinct-frame-window
vet-m065i-incremental-distinct-frame-window:
	bash ./scripts/vet-m065i-incremental-distinct-frame-window.sh

.PHONY: review-m065i-incremental-distinct-frame-window
review-m065i-incremental-distinct-frame-window:
	bash ./scripts/review-m065i-incremental-distinct-frame-window.sh

.PHONY: commit-m065i-incremental-distinct-frame-window
commit-m065i-incremental-distinct-frame-window:
	bash ./scripts/commit-m065i-incremental-distinct-frame-window.sh

.PHONY: push-m065i-incremental-distinct-frame-window
push-m065i-incremental-distinct-frame-window:
	bash ./scripts/push-m065i-incremental-distinct-frame-window.sh
.PHONY: optimization-m065m-inline-distinct-fixture-syntax test-m065m-inline-distinct-parity
optimization-m065m-inline-distinct-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatSql/m065m_inline_distinct_frame_window_test.go

test-m065m-inline-distinct-parity: optimization-m065m-inline-distinct-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestM065mDistinctWindow' \
		--verbose \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/m065m-inline-distinct-20261207

.PHONY: review-m065j-rejected-small-distinct
review-m065j-rejected-small-distinct:
	bash ./scripts/review-m065j-rejected-small-distinct.sh

.PHONY: commit-m065j-rejected-small-distinct
commit-m065j-rejected-small-distinct:
	bash ./scripts/commit-m065j-rejected-small-distinct.sh

.PHONY: push-m065j-rejected-small-distinct
push-m065j-rejected-small-distinct:
	bash ./scripts/push-m065j-rejected-small-distinct.sh
.PHONY: test-m065k-distinct-snapshot-atomicity
test-m065k-distinct-snapshot-atomicity:
	bash ./scripts/test-m065k-distinct-snapshot-atomicity.sh
.PHONY: format-m065k-distinct-snapshot-atomicity
format-m065k-distinct-snapshot-atomicity:
	bash ./scripts/format-m065k-distinct-snapshot-atomicity.sh
.PHONY: test-race-m065k-distinct-snapshot-atomicity
test-race-m065k-distinct-snapshot-atomicity:
	bash ./scripts/test-race-m065k-distinct-snapshot-atomicity.sh

.PHONY: vet-m065k-distinct-snapshot-atomicity
vet-m065k-distinct-snapshot-atomicity:
	bash ./scripts/vet-m065k-distinct-snapshot-atomicity.sh

.PHONY: review-m065k-distinct-snapshot-atomicity
review-m065k-distinct-snapshot-atomicity:
	bash ./scripts/review-m065k-distinct-snapshot-atomicity.sh

.PHONY: commit-m065k-distinct-snapshot-atomicity
commit-m065k-distinct-snapshot-atomicity:
	bash ./scripts/commit-m065k-distinct-snapshot-atomicity.sh

.PHONY: push-m065k-distinct-snapshot-atomicity
push-m065k-distinct-snapshot-atomicity:
	bash ./scripts/push-m065k-distinct-snapshot-atomicity.sh
