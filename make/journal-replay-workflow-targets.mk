.PHONY: test-journal-retention
test-journal-retention:
	bash ./scripts/test-journal-retention.sh

.PHONY: format-journal-retention
format-journal-retention:
	bash ./scripts/format-journal-retention.sh

.PHONY: benchmark-journal-retention
benchmark-journal-retention:
	bash ./scripts/benchmark-journal-retention.sh

.PHONY: test-race-journal-retention
test-race-journal-retention:
	bash ./scripts/test-race-journal-retention.sh

.PHONY: vet-journal-retention
vet-journal-retention:
	bash ./scripts/vet-journal-retention.sh

.PHONY: review-journal-retention
review-journal-retention:
	bash ./scripts/review-journal-retention.sh

.PHONY: stage-journal-retention
stage-journal-retention:
	bash ./scripts/commit-journal-retention.sh stage

.PHONY: commit-journal-retention
commit-journal-retention:
	bash ./scripts/commit-journal-retention.sh commit

.PHONY: push-journal-retention
push-journal-retention:
	bash ./scripts/commit-journal-retention.sh push

.PHONY: test-replay-progress
test-replay-progress:
	bash ./scripts/test-replay-progress.sh

.PHONY: format-replay-progress
format-replay-progress:
	bash ./scripts/format-replay-progress.sh

.PHONY: benchmark-replay-progress
benchmark-replay-progress:
	bash ./scripts/benchmark-replay-progress.sh

.PHONY: test-race-replay-progress
test-race-replay-progress:
	bash ./scripts/test-race-replay-progress.sh

.PHONY: vet-replay-progress
vet-replay-progress:
	bash ./scripts/vet-replay-progress.sh

.PHONY: review-replay-progress
review-replay-progress:
	bash ./scripts/review-replay-progress.sh

.PHONY: stage-replay-progress
stage-replay-progress:
	bash ./scripts/commit-replay-progress.sh stage

.PHONY: commit-replay-progress
commit-replay-progress:
	bash ./scripts/commit-replay-progress.sh commit

.PHONY: push-replay-progress
push-replay-progress:
	bash ./scripts/commit-replay-progress.sh push

.PHONY: inspect-t042-context
inspect-t042-context:
	bash ./scripts/inspect-t042-context.sh
