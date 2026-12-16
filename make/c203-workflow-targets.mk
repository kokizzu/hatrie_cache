.PHONY: format-mz040-c203
format-mz040-c203:
	bash ./scripts/format-mz040-c203.sh

.PHONY: test-mz040-red-c203
test-mz040-red-c203:
	bash ./scripts/test-mz040-red-c203.sh

.PHONY: test-mz040-c203
test-mz040-c203:
	bash ./scripts/test-mz040-c203.sh

.PHONY: race-mz040-c203
race-mz040-c203:
	bash ./scripts/race-mz040-c203.sh

.PHONY: vet-mz040-c203
vet-mz040-c203:
	bash ./scripts/vet-mz040-c203.sh

.PHONY: benchmark-mz040-before-c203
benchmark-mz040-before-c203:
	bash ./scripts/benchmark-mz040-before-c203.sh

.PHONY: benchmark-mz040-c203
benchmark-mz040-c203:
	bash ./scripts/benchmark-mz040-c203.sh

.PHONY: verify-mz040-c203
verify-mz040-c203:
	bash ./scripts/verify-mz040-c203.sh

.PHONY: stage-mz040-c203
stage-mz040-c203:
	bash ./scripts/deliver-mz040-c203.sh stage

.PHONY: commit-mz040-c203
commit-mz040-c203:
	bash ./scripts/deliver-mz040-c203.sh commit

.PHONY: push-mz040-c203
push-mz040-c203:
	bash ./scripts/deliver-mz040-c203.sh push

.PHONY: format-chu13-c203
format-chu13-c203:
	bash ./scripts/format-chu13-c203.sh

.PHONY: test-chu13-red-c203
test-chu13-red-c203:
	bash ./scripts/test-chu13-red-c203.sh

.PHONY: test-chu13-c203
test-chu13-c203:
	bash ./scripts/test-chu13-c203.sh

.PHONY: race-chu13-c203
race-chu13-c203:
	bash ./scripts/race-chu13-c203.sh

.PHONY: vet-chu13-c203
vet-chu13-c203:
	bash ./scripts/vet-chu13-c203.sh

.PHONY: benchmark-chu13-before-c203
benchmark-chu13-before-c203:
	bash ./scripts/benchmark-chu13-before-c203.sh

.PHONY: benchmark-chu13-c203
benchmark-chu13-c203:
	bash ./scripts/benchmark-chu13-c203.sh

.PHONY: full-test-chu13-c203
full-test-chu13-c203:
	bash ./scripts/full-test-chu13-c203.sh

.PHONY: deliver-chu13-c203
deliver-chu13-c203:
	bash ./scripts/deliver-chu13-c203.sh all

.PHONY: stage-chu13-c203
stage-chu13-c203:
	bash ./scripts/deliver-chu13-c203.sh stage

.PHONY: commit-chu13-c203
commit-chu13-c203:
	bash ./scripts/deliver-chu13-c203.sh commit

.PHONY: push-chu13-c203
push-chu13-c203:
	bash ./scripts/deliver-chu13-c203.sh push
.PHONY: format-chu49-c203
format-chu49-c203:
	sh scripts/format-chu49-c203.sh
.PHONY: benchmark-chu49-c203
benchmark-chu49-c203:
	sh scripts/benchmark-chu49-c203.sh

test-chu49-c203:
	sh scripts/test-chu49-c203.sh

race-chu49-c203:
	sh scripts/race-chu49-c203.sh

vet-chu49-c203:
	sh scripts/vet-chu49-c203.sh

stage-chu49-c203:
	sh scripts/stage-chu49-c203.sh

commit-chu49-c203:
	sh scripts/commit-chu49-c203.sh

push-chu49-c203:
	sh scripts/push-chu49-c203.sh
test-chu50-red-c203:
	sh scripts/test-chu50-red-c203.sh

format-chu50-c203:
	sh scripts/format-chu50-c203.sh

test-chu50-c203:
	sh scripts/test-chu50-c203.sh

prepare-chu50-benchmark-baseline-c203:
	sh scripts/prepare-chu50-benchmark-baseline-c203.sh

sync-chu50-benchmark-baseline-c203:
	sh scripts/sync-chu50-benchmark-baseline-c203.sh

benchmark-chu50-before-c203:
	sh scripts/benchmark-chu50-c203.sh before

benchmark-chu50-c203:
	sh scripts/benchmark-chu50-c203.sh after

race-chu50-c203:
	sh scripts/race-chu50-c203.sh

vet-chu50-c203:
	sh scripts/vet-chu50-c203.sh

verify-chu50-docs-c203:
	sh scripts/verify-chu50-docs-c203.sh

check-chu50-c203:
	sh scripts/check-chu50-c203.sh

stage-chu50-c203:
	sh scripts/stage-chu50-c203.sh

commit-chu50-c203:
	sh scripts/commit-chu50-c203.sh

push-chu50-c203:
	sh scripts/push-chu50-c203.sh
