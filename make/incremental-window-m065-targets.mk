.PHONY: test-m065-rank-window-mutations
test-m065-rank-window-mutations:
	bash ./scripts/test-m065-rank-window-mutations.sh
.PHONY: format-m065-rank-window-mutations
format-m065-rank-window-mutations:
	bash ./scripts/format-m065-rank-window-mutations.sh
.PHONY: benchmark-m065-rank-window-mutations
benchmark-m065-rank-window-mutations:
	bash ./scripts/benchmark-m065-rank-window-mutations.sh
.PHONY: test-m065-rank-window-all
test-m065-rank-window-all:
	bash ./scripts/test-m065-rank-window-all.sh

.PHONY: test-race-m065-rank-window-mutations
test-race-m065-rank-window-mutations:
	bash ./scripts/test-race-m065-rank-window-mutations.sh

.PHONY: vet-m065-rank-window-mutations
vet-m065-rank-window-mutations:
	bash ./scripts/vet-m065-rank-window-mutations.sh
.PHONY: review-m065-rank-window-mutations
review-m065-rank-window-mutations:
	bash ./scripts/review-m065-rank-window-mutations.sh
.PHONY: commit-m065-rank-window-mutations
commit-m065-rank-window-mutations:
	bash ./scripts/commit-m065-rank-window-mutations.sh

.PHONY: push-m065-rank-window-mutations
push-m065-rank-window-mutations:
	bash ./scripts/push-m065-rank-window-mutations.sh

.PHONY: review-m065z-rank-fastpath
review-m065z-rank-fastpath:
	bash ./scripts/review-m065z-rank-fastpath.sh

.PHONY: stage-m065z-rank-fastpath
stage-m065z-rank-fastpath:
	bash ./scripts/stage-m065z-rank-fastpath.sh

.PHONY: commit-m065z-rank-fastpath
commit-m065z-rank-fastpath:
	bash ./scripts/commit-m065z-rank-fastpath.sh

.PHONY: push-m065z-rank-fastpath
push-m065z-rank-fastpath:
	bash ./scripts/push-m065z-rank-fastpath.sh

.PHONY: review-m065aa-rank-batch
review-m065aa-rank-batch:
	bash ./scripts/review-m065aa-rank-batch.sh

.PHONY: stage-m065aa-rank-batch
stage-m065aa-rank-batch:
	bash ./scripts/stage-m065aa-rank-batch.sh

.PHONY: commit-m065aa-rank-batch
commit-m065aa-rank-batch:
	bash ./scripts/commit-m065aa-rank-batch.sh

.PHONY: push-m065aa-rank-batch
push-m065aa-rank-batch:
	bash ./scripts/push-m065aa-rank-batch.sh
.PHONY: test-m065c-incremental-offset-window
test-m065c-incremental-offset-window:
	bash ./scripts/test-m065c-incremental-offset-window.sh
.PHONY: format-m065c-incremental-offset-window
format-m065c-incremental-offset-window:
	bash ./scripts/format-m065c-incremental-offset-window.sh
.PHONY: test-race-m065c-incremental-offset-window
test-race-m065c-incremental-offset-window:
	bash ./scripts/test-race-m065c-incremental-offset-window.sh
.PHONY: vet-m065c-incremental-offset-window
vet-m065c-incremental-offset-window:
	bash ./scripts/vet-m065c-incremental-offset-window.sh
.PHONY: benchmark-m065c-incremental-offset-window
benchmark-m065c-incremental-offset-window:
	bash ./scripts/benchmark-m065c-incremental-offset-window.sh
.PHONY: review-m065c-incremental-offset-window
review-m065c-incremental-offset-window:
	bash ./scripts/review-m065c-incremental-offset-window.sh
.PHONY: commit-m065c-incremental-offset-window
commit-m065c-incremental-offset-window:
	bash ./scripts/commit-m065c-incremental-offset-window.sh
.PHONY: push-m065c-incremental-offset-window
push-m065c-incremental-offset-window:
	bash ./scripts/push-m065c-incremental-offset-window.sh
.PHONY: benchmark-m065v-mutable-offset-window
benchmark-m065v-mutable-offset-window:
	bash ./scripts/benchmark-m065v-mutable-offset-window.sh
.PHONY: test-m065v-mutable-offset-window
test-m065v-mutable-offset-window:
	bash ./scripts/test-m065v-mutable-offset-window.sh

.PHONY: format-m065v-mutable-offset-window
format-m065v-mutable-offset-window:
	bash ./scripts/format-m065v-mutable-offset-window.sh

.PHONY: verify-m065v-mutable-offset-window
verify-m065v-mutable-offset-window:
	bash ./scripts/verify-m065v-mutable-offset-window.sh

.PHONY: review-m065v-mutable-offset-window
review-m065v-mutable-offset-window:
	bash ./scripts/review-m065v-mutable-offset-window.sh

.PHONY: stage-m065v-mutable-offset-window
stage-m065v-mutable-offset-window:
	bash ./scripts/stage-m065v-mutable-offset-window.sh

.PHONY: commit-m065v-mutable-offset-window
commit-m065v-mutable-offset-window:
	bash ./scripts/commit-m065v-mutable-offset-window.sh

.PHONY: push-m065v-mutable-offset-window
push-m065v-mutable-offset-window:
	bash ./scripts/push-m065v-mutable-offset-window.sh
.PHONY: test-m065d-incremental-frame-window
test-m065d-incremental-frame-window:
	bash ./scripts/test-m065d-incremental-frame-window.sh

.PHONY: format-m065d-incremental-frame-window
format-m065d-incremental-frame-window:
	bash ./scripts/format-m065d-incremental-frame-window.sh

.PHONY: test-race-m065d-incremental-frame-window
test-race-m065d-incremental-frame-window:
	bash ./scripts/test-race-m065d-incremental-frame-window.sh

.PHONY: vet-m065d-incremental-frame-window
vet-m065d-incremental-frame-window:
	bash ./scripts/vet-m065d-incremental-frame-window.sh

.PHONY: benchmark-m065d-incremental-frame-window
benchmark-m065d-incremental-frame-window:
	bash ./scripts/benchmark-m065d-incremental-frame-window.sh

.PHONY: review-m065d-incremental-frame-window
review-m065d-incremental-frame-window:
	bash ./scripts/review-m065d-incremental-frame-window.sh

.PHONY: commit-m065d-incremental-frame-window
commit-m065d-incremental-frame-window:
	bash ./scripts/commit-m065d-incremental-frame-window.sh

.PHONY: push-m065d-incremental-frame-window
push-m065d-incremental-frame-window:
	bash ./scripts/push-m065d-incremental-frame-window.sh

.PHONY: test-m065e-incremental-boundary-window
test-m065e-incremental-boundary-window:
	bash ./scripts/test-m065e-incremental-boundary-window.sh

.PHONY: benchmark-m065e-incremental-boundary-window
benchmark-m065e-incremental-boundary-window:
	bash ./scripts/benchmark-m065e-incremental-boundary-window.sh

.PHONY: format-m065e-incremental-boundary-window
format-m065e-incremental-boundary-window:
	bash ./scripts/format-m065e-incremental-boundary-window.sh

.PHONY: test-race-m065e-incremental-boundary-window
test-race-m065e-incremental-boundary-window:
	bash ./scripts/test-race-m065e-incremental-boundary-window.sh

.PHONY: vet-m065e-incremental-boundary-window
vet-m065e-incremental-boundary-window:
	bash ./scripts/vet-m065e-incremental-boundary-window.sh

.PHONY: review-m065e-incremental-boundary-window
review-m065e-incremental-boundary-window:
	bash ./scripts/review-m065e-incremental-boundary-window.sh

.PHONY: commit-m065e-incremental-boundary-window
commit-m065e-incremental-boundary-window:
	bash ./scripts/commit-m065e-incremental-boundary-window.sh

.PHONY: push-m065e-incremental-boundary-window
push-m065e-incremental-boundary-window:
	bash ./scripts/push-m065e-incremental-boundary-window.sh

.PHONY: test-m065f-incremental-nth-value-window
test-m065f-incremental-nth-value-window:
	bash ./scripts/test-m065f-incremental-nth-value-window.sh

.PHONY: benchmark-m065f-incremental-nth-value-window
benchmark-m065f-incremental-nth-value-window:
	bash ./scripts/benchmark-m065f-incremental-nth-value-window.sh

.PHONY: format-m065f-incremental-nth-value-window
format-m065f-incremental-nth-value-window:
	bash ./scripts/format-m065f-incremental-nth-value-window.sh

.PHONY: test-race-m065f-incremental-nth-value-window
test-race-m065f-incremental-nth-value-window:
	bash ./scripts/test-race-m065f-incremental-nth-value-window.sh

.PHONY: vet-m065f-incremental-nth-value-window
vet-m065f-incremental-nth-value-window:
	bash ./scripts/vet-m065f-incremental-nth-value-window.sh

.PHONY: review-m065f-incremental-nth-value-window
review-m065f-incremental-nth-value-window:
	bash ./scripts/review-m065f-incremental-nth-value-window.sh

.PHONY: commit-m065f-incremental-nth-value-window
commit-m065f-incremental-nth-value-window:
	bash ./scripts/commit-m065f-incremental-nth-value-window.sh

.PHONY: push-m065f-incremental-nth-value-window
push-m065f-incremental-nth-value-window:
	bash ./scripts/push-m065f-incremental-nth-value-window.sh

.PHONY: test-m065g-incremental-extrema-frame-window
test-m065g-incremental-extrema-frame-window:
	bash ./scripts/test-m065g-incremental-extrema-frame-window.sh

.PHONY: review-m065g-incremental-extrema-frame-window
review-m065g-incremental-extrema-frame-window:
	bash ./scripts/review-m065g-incremental-extrema-frame-window.sh

.PHONY: commit-m065g-incremental-extrema-frame-window
commit-m065g-incremental-extrema-frame-window:
	bash ./scripts/commit-m065g-incremental-extrema-frame-window.sh

.PHONY: push-m065g-incremental-extrema-frame-window
push-m065g-incremental-extrema-frame-window:
	bash ./scripts/push-m065g-incremental-extrema-frame-window.sh

.PHONY: format-m065g-incremental-extrema-frame-window
format-m065g-incremental-extrema-frame-window:
	bash ./scripts/format-m065g-incremental-extrema-frame-window.sh

.PHONY: test-race-m065g-incremental-extrema-frame-window
test-race-m065g-incremental-extrema-frame-window:
	bash ./scripts/test-race-m065g-incremental-extrema-frame-window.sh

.PHONY: vet-m065g-incremental-extrema-frame-window
vet-m065g-incremental-extrema-frame-window:
	bash ./scripts/vet-m065g-incremental-extrema-frame-window.sh

.PHONY: benchmark-m065g-incremental-extrema-frame-window
benchmark-m065g-incremental-extrema-frame-window:
	bash ./scripts/benchmark-m065g-incremental-extrema-frame-window.sh

.PHONY: test-m065h-incremental-average-frame-window
test-m065h-incremental-average-frame-window:
	bash ./scripts/test-m065h-incremental-average-frame-window.sh

.PHONY: format-m065h-incremental-average-frame-window
format-m065h-incremental-average-frame-window:
	bash ./scripts/format-m065h-incremental-average-frame-window.sh

.PHONY: benchmark-m065h-incremental-average-frame-window
benchmark-m065h-incremental-average-frame-window:
	bash ./scripts/benchmark-m065h-incremental-average-frame-window.sh
