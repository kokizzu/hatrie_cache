.PHONY: benchmark-c154-rollout
benchmark-c154-rollout:
	bash ./scripts/benchmark-c154-rollout.sh

.PHONY: test-c154-rollout
test-c154-rollout:
	bash ./scripts/test-c154-rollout.sh

.PHONY: test-c154-race
test-c154-race:
	bash ./scripts/test-c154-race.sh

.PHONY: vet-c154-rollout
vet-c154-rollout:
	bash ./scripts/vet-c154-rollout.sh

.PHONY: test-c154-regression
test-c154-regression:
	bash ./scripts/test-c154-regression.sh

.PHONY: test-c154-all
test-c154-all:
	bash ./scripts/test-c154-all.sh

.PHONY: format-c154
format-c154:
	bash ./scripts/format-c154.sh

.PHONY: commit-c154-rollout
commit-c154-rollout:
	bash ./scripts/commit-c154-rollout.sh
.PHONY: benchmark-c153
benchmark-c153:
	bash ./scripts/benchmark-c153.sh

.PHONY: test-c153
test-c153:
	bash ./scripts/test-c153.sh

.PHONY: format-c153
format-c153:
	bash ./scripts/format-c153.sh

.PHONY: race-c153
race-c153:
	bash ./scripts/race-c153.sh

.PHONY: vet-c153
vet-c153:
	bash ./scripts/vet-c153.sh

.PHONY: review-c153
review-c153:
	bash ./scripts/review-c153.sh

.PHONY: commit-c153
commit-c153:
	bash ./scripts/commit-c153.sh

.PHONY: benchmark-c154d
benchmark-c154d:
	bash ./scripts/benchmark-c154d.sh

.PHONY: test-c154d
test-c154d:
	bash ./scripts/test-c154d.sh

.PHONY: format-c154d
format-c154d:
	bash ./scripts/format-c154d.sh

.PHONY: race-c154d
race-c154d:
	bash ./scripts/race-c154d.sh

.PHONY: vet-c154d
vet-c154d:
	bash ./scripts/vet-c154d.sh

.PHONY: review-c154d
review-c154d:
	bash ./scripts/review-c154d.sh

.PHONY: commit-c154d
commit-c154d:
	bash ./scripts/commit-c154d.sh
