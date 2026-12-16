include make/inspiration-replication-operations-targets.mk

test-t111:
	bash ./scripts/test-t111.sh

format-t111:
	bash ./scripts/format-t111.sh

benchmark-t111:
	bash ./scripts/benchmark-t111.sh

test-race-t111:
	bash ./scripts/test-race-t111.sh

vet-t111:
	bash ./scripts/vet-t111.sh

review-t111:
	bash ./scripts/review-t111.sh

stage-t111:
	bash ./scripts/stage-t111.sh

commit-t111:
	bash ./scripts/commit-t111.sh

push-t111:
	bash ./scripts/push-t111.sh

test-t115:
	bash ./scripts/test-t115.sh
format-t115:
	bash ./scripts/format-t115.sh

test-race-t115:
	bash ./scripts/test-race-t115.sh

vet-t115:
	bash ./scripts/vet-t115.sh

review-t115:
	bash ./scripts/review-t115.sh

stage-t115:
	bash ./scripts/stage-t115.sh

commit-t115:
	bash ./scripts/commit-t115.sh

push-t115:
	bash ./scripts/push-t115.sh
test-t051:
	bash ./scripts/test-t051.sh

.PHONY: format-t051
format-t051:
	bash ./scripts/format-t051.sh

.PHONY: test-race-t051
test-race-t051:
	bash ./scripts/test-race-t051.sh

.PHONY: vet-t051
vet-t051:
	bash ./scripts/vet-t051.sh

.PHONY: review-t051
review-t051:
	bash ./scripts/review-t051.sh

.PHONY: stage-t051
stage-t051:
	bash ./scripts/stage-t051.sh

.PHONY: commit-t051
commit-t051:
	bash ./scripts/commit-t051.sh

.PHONY: push-t051
push-t051:
	bash ./scripts/push-t051.sh

.PHONY: test-t046
test-t046:
	bash ./scripts/test-t046.sh
.PHONY: format-t046
format-t046:
	bash ./scripts/format-t046.sh
.PHONY: test-race-t046
test-race-t046:
	bash ./scripts/test-race-t046.sh

.PHONY: vet-t046
vet-t046:
	bash ./scripts/vet-t046.sh
.PHONY: review-t046
review-t046:
	bash ./scripts/review-t046.sh

.PHONY: stage-t046
stage-t046:
	bash ./scripts/stage-t046.sh

.PHONY: commit-t046
commit-t046:
	bash ./scripts/commit-t046.sh

.PHONY: push-t046
push-t046:
	bash ./scripts/push-t046.sh
.PHONY: test-t154
test-t154:
	bash ./scripts/test-t154.sh
.PHONY: format-t154
format-t154:
	bash ./scripts/format-t154.sh
.PHONY: benchmark-t154
benchmark-t154:
	bash ./scripts/benchmark-t154.sh
.PHONY: test-race-t154
test-race-t154:
	bash ./scripts/test-race-t154.sh

.PHONY: vet-t154
vet-t154:
	bash ./scripts/vet-t154.sh

.PHONY: review-t154
review-t154:
	bash ./scripts/review-t154.sh

.PHONY: stage-t154
stage-t154:
	bash ./scripts/stage-t154.sh

.PHONY: commit-t154
commit-t154:
	bash ./scripts/commit-t154.sh

.PHONY: push-t154
push-t154:
	bash ./scripts/push-t154.sh

.PHONY: test-t152
test-t152:
	bash ./scripts/test-t152.sh

.PHONY: format-t152
format-t152:
	bash ./scripts/format-t152.sh

.PHONY: test-race-t152
test-race-t152:
	bash ./scripts/test-race-t152.sh

.PHONY: review-t152
review-t152:
	bash ./scripts/review-t152.sh

.PHONY: stage-t152
stage-t152:
	bash ./scripts/stage-t152.sh

.PHONY: commit-t152
commit-t152:
	bash ./scripts/commit-t152.sh

.PHONY: push-t152
push-t152:
	bash ./scripts/push-t152.sh

.PHONY: test-t155
test-t155:
	bash ./scripts/test-t155.sh

.PHONY: format-t155
format-t155:
	bash ./scripts/format-t155.sh

.PHONY: benchmark-t155
benchmark-t155:
	bash ./scripts/benchmark-t155.sh

.PHONY: test-race-t155
test-race-t155:
	bash ./scripts/test-race-t155.sh

.PHONY: vet-t155
vet-t155:
	bash ./scripts/vet-t155.sh

.PHONY: review-t155
review-t155:
	bash ./scripts/review-t155.sh

.PHONY: stage-t155
stage-t155:
	bash ./scripts/stage-t155.sh

.PHONY: commit-t155
commit-t155:
	bash ./scripts/commit-t155.sh

.PHONY: push-t155
push-t155:
	bash ./scripts/push-t155.sh

.PHONY: review-t155-checklist
review-t155-checklist:
	bash ./scripts/review-t155-checklist.sh

.PHONY: stage-t155-checklist
stage-t155-checklist:
	bash ./scripts/stage-t155-checklist.sh

.PHONY: commit-t155-checklist
commit-t155-checklist:
	bash ./scripts/commit-t155-checklist.sh

.PHONY: push-t155-checklist
push-t155-checklist:
	bash ./scripts/push-t155-checklist.sh

.PHONY: audit-inspiration-state
audit-inspiration-state:
	bash ./scripts/audit-inspiration-state.sh



include make/inspiration-recovery-targets.mk
include make/inspiration-sql-transaction-targets.mk

include make/fts-product-ideas.mk
include make/redpanda-ideas.mk
