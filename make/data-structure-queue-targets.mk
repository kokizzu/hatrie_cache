test-t247-dedup:
	bash scripts/test-t247-dedup.sh

benchmark-t247-dedup:
	bash scripts/benchmark-t247-dedup.sh

format-t247-dedup:
	bash scripts/format-t247-dedup.sh

race-t247-dedup:
	bash scripts/race-t247-dedup.sh

test-t249-stats:
	bash scripts/test-t249-stats.sh

format-t249-stats:
	bash scripts/format-t249-stats.sh

benchmark-t249-stats:
	bash scripts/benchmark-t249-stats.sh

race-t249-stats:
	bash scripts/race-t249-stats.sh

.PHONY: test-delay-queue
test-delay-queue:
	sh ./scripts/test-delay-queue.sh

.PHONY: format-delay-queue
format-delay-queue:
	sh ./scripts/format-delay-queue.sh

.PHONY: benchmark-delay-queue
benchmark-delay-queue:
	sh ./scripts/benchmark-delay-queue.sh

.PHONY: test-race-delay-queue
test-race-delay-queue:
	sh ./scripts/test-race-delay-queue.sh

.PHONY: vet-delay-queue
vet-delay-queue:
	sh ./scripts/vet-delay-queue.sh

.PHONY: stage-delay-queue
stage-delay-queue:
	sh ./scripts/commit-delay-queue.sh stage

.PHONY: commit-delay-queue
commit-delay-queue:
	sh ./scripts/commit-delay-queue.sh commit

.PHONY: push-delay-queue
push-delay-queue:
	sh ./scripts/commit-delay-queue.sh push

.PHONY: test-dead-letter-queue
test-dead-letter-queue:
	sh ./scripts/test-dead-letter-queue.sh

.PHONY: stage-dead-letter-queue
stage-dead-letter-queue:
	sh ./scripts/commit-dead-letter-queue.sh stage

.PHONY: commit-dead-letter-queue
commit-dead-letter-queue:
	sh ./scripts/commit-dead-letter-queue.sh commit

.PHONY: push-dead-letter-queue
push-dead-letter-queue:
	sh ./scripts/commit-dead-letter-queue.sh push

.PHONY: format-dead-letter-queue
format-dead-letter-queue:
	sh ./scripts/format-dead-letter-queue.sh

.PHONY: test-race-dead-letter-queue
test-race-dead-letter-queue:
	sh ./scripts/test-race-dead-letter-queue.sh

.PHONY: vet-dead-letter-queue
vet-dead-letter-queue:
	sh ./scripts/vet-dead-letter-queue.sh

.PHONY: benchmark-dead-letter-queue
benchmark-dead-letter-queue:
	sh ./scripts/benchmark-dead-letter-queue.sh
