.PHONY: test-t062
test-t062:
	bash ./scripts/test-t062.sh
.PHONY: format-t062
format-t062:
	bash ./scripts/format-t062.sh
.PHONY: test-race-t062
test-race-t062:
	bash ./scripts/test-race-t062.sh

.PHONY: vet-t062
vet-t062:
	bash ./scripts/vet-t062.sh
.PHONY: benchmark-t062
benchmark-t062:
	bash ./scripts/benchmark-t062.sh
.PHONY: stage-t062
stage-t062:
	bash ./scripts/commit-t062.sh stage

.PHONY: commit-t062
commit-t062:
	bash ./scripts/commit-t062.sh commit

.PHONY: push-t062
push-t062:
	bash ./scripts/commit-t062.sh push

.PHONY: review-t062
review-t062:
	bash ./scripts/review-t062.sh

.PHONY: test-t063
test-t063:
	bash ./scripts/test-t063.sh

.PHONY: format-t063
format-t063:
	bash ./scripts/format-t063.sh

.PHONY: test-race-t063
test-race-t063:
	bash ./scripts/test-race-t063.sh

.PHONY: vet-t063
vet-t063:
	bash ./scripts/vet-t063.sh

.PHONY: benchmark-t063
benchmark-t063:
	bash ./scripts/benchmark-t063.sh

.PHONY: review-t063
review-t063:
	bash ./scripts/review-t063.sh

.PHONY: stage-t063
stage-t063:
	bash ./scripts/commit-t063.sh stage

.PHONY: commit-t063
commit-t063:
	bash ./scripts/commit-t063.sh commit

.PHONY: push-t063
push-t063:
	bash ./scripts/commit-t063.sh push

test-t112:
	bash ./scripts/test-t112.sh

format-t112:
	bash ./scripts/format-t112.sh

benchmark-t112:
	bash ./scripts/benchmark-t112.sh

test-race-t112:
	bash ./scripts/test-race-t112.sh

vet-t112:
	bash ./scripts/vet-t112.sh

review-t112:
	bash ./scripts/review-t112.sh

stage-t112:
	bash ./scripts/commit-t112.sh stage

commit-t112:
	bash ./scripts/commit-t112.sh commit

push-t112:
	bash ./scripts/commit-t112.sh push
