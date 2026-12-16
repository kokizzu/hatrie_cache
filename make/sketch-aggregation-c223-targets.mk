.PHONY: test-hyperloglog-merge-c223
test-hyperloglog-merge-c223:
	@bash ./scripts/test-hyperloglog-merge-c223.sh

.PHONY: format-hyperloglog-merge-c223
format-hyperloglog-merge-c223:
	@bash ./scripts/format-hyperloglog-merge-c223.sh

.PHONY: benchmark-hyperloglog-merge-c223
benchmark-hyperloglog-merge-c223:
	@bash ./scripts/benchmark-hyperloglog-merge-c223.sh

.PHONY: verify-hyperloglog-merge-c223
verify-hyperloglog-merge-c223:
	@bash ./scripts/verify-hyperloglog-merge-c223.sh

.PHONY: stage-hyperloglog-merge-c223
stage-hyperloglog-merge-c223:
	@bash ./scripts/stage-hyperloglog-merge-c223.sh

.PHONY: commit-hyperloglog-merge-c223
commit-hyperloglog-merge-c223:
	@bash ./scripts/commit-hyperloglog-merge-c223.sh

.PHONY: push-hyperloglog-merge-c223
push-hyperloglog-merge-c223:
	@bash ./scripts/push-hyperloglog-merge-c223.sh

.PHONY: test-countmin-merge-c223
test-countmin-merge-c223:
	@bash ./scripts/test-countmin-merge-c223.sh

.PHONY: format-countmin-merge-c223
format-countmin-merge-c223:
	@bash ./scripts/format-countmin-merge-c223.sh

.PHONY: test-countmin-package-c223
test-countmin-package-c223:
	@bash ./scripts/run-countmin-merge-isolated-c223.sh package

.PHONY: race-countmin-merge-c223
race-countmin-merge-c223:
	@bash ./scripts/run-countmin-merge-isolated-c223.sh race

.PHONY: vet-countmin-merge-c223
vet-countmin-merge-c223:
	@bash ./scripts/run-countmin-merge-isolated-c223.sh vet

.PHONY: benchmark-countmin-merge-c223
benchmark-countmin-merge-c223:
	@bash ./scripts/run-countmin-merge-isolated-c223.sh benchmark

.PHONY: check-countmin-merge-c223
check-countmin-merge-c223:
	@bash ./scripts/check-countmin-merge-c223.sh

.PHONY: stage-countmin-merge-c223
stage-countmin-merge-c223:
	@bash ./scripts/stage-countmin-merge-c223.sh

.PHONY: commit-countmin-merge-c223
commit-countmin-merge-c223:
	@bash ./scripts/commit-countmin-merge-c223.sh

.PHONY: push-countmin-merge-c223
push-countmin-merge-c223:
	@bash ./scripts/push-countmin-merge-c223.sh

.PHONY: test-aggregate-envelope-c223
test-aggregate-envelope-c223:
	@bash ./scripts/run-aggregate-envelope-c223.sh test

.PHONY: format-aggregate-envelope-c223
format-aggregate-envelope-c223:
	@bash ./scripts/format-aggregate-envelope-c223.sh

.PHONY: test-aggregate-envelope-package-c223
test-aggregate-envelope-package-c223:
	@bash ./scripts/run-aggregate-envelope-c223.sh package

.PHONY: race-aggregate-envelope-c223
race-aggregate-envelope-c223:
	@bash ./scripts/run-aggregate-envelope-c223.sh race

.PHONY: vet-aggregate-envelope-c223
vet-aggregate-envelope-c223:
	@bash ./scripts/run-aggregate-envelope-c223.sh vet

.PHONY: benchmark-aggregate-envelope-c223
benchmark-aggregate-envelope-c223:
	@bash ./scripts/run-aggregate-envelope-c223.sh benchmark

.PHONY: check-aggregate-envelope-c223
check-aggregate-envelope-c223:
	@bash ./scripts/check-aggregate-envelope-c223.sh

.PHONY: stage-aggregate-envelope-c223
stage-aggregate-envelope-c223:
	@bash ./scripts/stage-aggregate-envelope-c223.sh

.PHONY: commit-aggregate-envelope-c223
commit-aggregate-envelope-c223:
	@bash ./scripts/commit-aggregate-envelope-c223.sh

.PHONY: push-aggregate-envelope-c223
push-aggregate-envelope-c223:
	@bash ./scripts/push-aggregate-envelope-c223.sh

.PHONY: test-topk-merge-c222 format-topk-merge-c222 test-topk-merge-package-c222 race-topk-merge-c222 vet-topk-merge-c222 benchmark-topk-merge-c222 check-topk-merge-c222 stage-topk-merge-c222 commit-topk-merge-c222 push-topk-merge-c222
