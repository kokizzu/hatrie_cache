# c015-simd-targets
format-c015:
	bash ./scripts/format-c015.sh

test-c015:
	bash ./scripts/test-c015.sh

race-c015:
	bash ./scripts/race-c015.sh

benchmark-c015:
	bash ./scripts/benchmark-c015.sh

deliver-c015:
	bash ./scripts/deliver-c015.sh preview

commit-c015:
	bash ./scripts/deliver-c015.sh commit

push-c015:
	bash ./scripts/deliver-c015.sh push

format-rtree:
	bash ./scripts/format-rtree.sh

test-rtree:
	bash ./scripts/test-rtree.sh

race-rtree:
	bash ./scripts/race-rtree.sh

benchmark-rtree:
	bash ./scripts/benchmark-rtree.sh

deliver-rtree:
	bash ./scripts/deliver-rtree.sh preview

commit-rtree:
	bash ./scripts/deliver-rtree.sh commit

push-rtree:
	bash ./scripts/deliver-rtree.sh push

verify-c016:
	bash ./scripts/verify-c016.sh

deliver-c016-fix:
	bash ./scripts/deliver-c016-fix.sh preview

commit-c016-fix:
	bash ./scripts/deliver-c016-fix.sh commit

push-c016-fix:
	bash ./scripts/deliver-c016-fix.sh push

deliver-c016-checklist:
	bash ./scripts/deliver-c016-checklist.sh preview

commit-c016-checklist:
	bash ./scripts/deliver-c016-checklist.sh commit

push-c016-checklist:
	bash ./scripts/deliver-c016-checklist.sh push

verify-c057:
	bash ./scripts/verify-c057.sh

deliver-c057-checklist:
	bash ./scripts/deliver-c057-checklist.sh preview

commit-c057-checklist:
	bash ./scripts/deliver-c057-checklist.sh commit

push-c057-checklist:
	bash ./scripts/deliver-c057-checklist.sh push

verify-c059:
	sh ./scripts/verify-c059.sh

deliver-c059-checklist:
	sh ./scripts/deliver-c059-checklist.sh

verify-c060:
	sh ./scripts/verify-c060.sh

deliver-c060-checklist:
	sh ./scripts/deliver-c060-checklist.sh

verify-c123:
	sh ./scripts/verify-c123.sh

deliver-c123-checklist:
	sh ./scripts/deliver-c123-checklist.sh

verify-c128:
	sh ./scripts/verify-c128.sh

deliver-c128-checklist:
	sh ./scripts/deliver-c128-checklist.sh

verify-c152:
	sh ./scripts/verify-c152.sh

deliver-c152-checklist:
	sh ./scripts/deliver-c152-checklist.sh

verify-c158:
	sh ./scripts/verify-c158.sh

deliver-c158-checklist:
	sh ./scripts/deliver-c158-checklist.sh

verify-c156:
	sh ./scripts/verify-c156.sh

deliver-c156-checklist:
	sh ./scripts/deliver-c156-checklist.sh

verify-c159:
	sh ./scripts/verify-c159.sh

deliver-c159-checklist:
	sh ./scripts/deliver-c159-checklist.sh

verify-m084:
	sh ./scripts/verify-m084.sh

deliver-m084-checklist:
	sh ./scripts/deliver-m084-checklist.sh

verify-m085:
	sh ./scripts/verify-m085.sh

deliver-m085-checklist:
	sh ./scripts/deliver-m085-checklist.sh

verify-m087:
	sh ./scripts/verify-m087.sh

deliver-m087-checklist:
	sh ./scripts/deliver-m087-checklist.sh

verify-m088:
	sh ./scripts/verify-m088.sh

deliver-m088-checklist:
	sh ./scripts/deliver-m088-checklist.sh

format-t058:
	sh ./scripts/format-t058.sh

test-t058-stage:
	sh ./scripts/test-t058-stage.sh

test-t058-edge:
	sh ./scripts/test-t058-edge.sh

verify-t058:
	sh ./scripts/verify-t058.sh

deliver-t058:
	sh ./scripts/deliver-t058.sh

audit-inspiration-remote:
	sh ./scripts/audit-inspiration-remote.sh

deliver-inspiration-audit:
	sh ./scripts/deliver-inspiration-audit.sh

inspect-object-backup:
	sh ./scripts/inspect-object-backup.sh

test-object-store-verify-stage:
	sh ./scripts/test-object-store-verify-stage.sh

format-object-store-verify:
	sh ./scripts/format-object-store-verify.sh

verify-object-store-verify:
	sh ./scripts/verify-object-store-verify.sh

deliver-object-store-verify:
	sh ./scripts/deliver-object-store-verify.sh

list-inspiration-open:
	sh ./scripts/list-inspiration-open.sh

deliver-inspiration-list:
	sh ./scripts/deliver-inspiration-list.sh

inspect-frontier-metrics:
	sh ./scripts/inspect-frontier-metrics.sh

test-source-frontier-monitoring:
	sh ./scripts/test-source-frontier-monitoring.sh

format-source-frontier-monitoring:
	sh ./scripts/format-source-frontier-monitoring.sh

verify-source-frontier-monitoring:
	sh ./scripts/verify-source-frontier-monitoring.sh

deliver-source-frontier-monitoring:
	sh ./scripts/deliver-source-frontier-monitoring.sh

test-operator-memory-monitoring:
	sh ./scripts/test-operator-memory-monitoring.sh

format-operator-memory-monitoring:
	sh ./scripts/format-operator-memory-monitoring.sh

verify-operator-memory-monitoring:
	sh ./scripts/verify-operator-memory-monitoring.sh

deliver-operator-memory-monitoring:
	sh ./scripts/deliver-operator-memory-monitoring.sh

inspect-m080:
	sh ./scripts/inspect-m080.sh

test-m080:
	sh ./scripts/test-m080.sh

format-m080:
	sh ./scripts/format-m080.sh

test-m080-full:
	sh ./scripts/test-m080-full.sh

test-m080-race:
	sh ./scripts/test-m080-race.sh

.PHONY: test-limit-with-ties-local-clean format-limit-with-ties-local-clean test-limit-with-ties-package-local-clean test-limit-with-ties-cache-sql-local-clean test-limit-with-ties-regression-local-clean test-limit-with-ties-race-local-clean vet-limit-with-ties-local-clean benchmark-limit-with-ties-local-clean verify-limit-with-ties-doc-local-clean
test-limit-with-ties-local-clean:
	bash ./scripts/test-limit-with-ties-local-clean.sh

format-limit-with-ties-local-clean:
	bash ./scripts/format-limit-with-ties-local-clean.sh

test-limit-with-ties-package-local-clean:
	bash ./scripts/test-limit-with-ties-package-local-clean.sh

test-limit-with-ties-cache-sql-local-clean:
	bash ./scripts/test-limit-with-ties-cache-sql-local-clean.sh

test-limit-with-ties-regression-local-clean:
	bash ./scripts/test-limit-with-ties-regression-local-clean.sh

test-limit-with-ties-race-local-clean:
	bash ./scripts/test-limit-with-ties-race-local-clean.sh

vet-limit-with-ties-local-clean:
	bash ./scripts/vet-limit-with-ties-local-clean.sh

benchmark-limit-with-ties-local-clean:
	bash ./scripts/benchmark-limit-with-ties-local-clean.sh

verify-limit-with-ties-doc-local-clean:
	bash ./scripts/verify-limit-with-ties-doc-local-clean.sh

.PHONY: test-partition-resize benchmark-partition-resize
test-partition-resize:
	bash ./scripts/test-partition-resize.sh
benchmark-partition-resize:
	bash ./scripts/benchmark-partition-resize.sh
.PHONY: generate-inspiration-audit
generate-inspiration-audit:
	bash ./scripts/generate-inspiration-audit.sh
	bash ./scripts/verify-inspiration-audit.sh

.PHONY: verify-inspiration-audit
verify-inspiration-audit:
	bash ./scripts/verify-inspiration-audit.sh

.PHONY: commit-inspiration-audit
commit-inspiration-audit:
	bash ./scripts/commit-inspiration-audit.sh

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


.PHONY: inspect-timestamp-next
inspect-timestamp-next:
	bash ./scripts/inspect-timestamp-next.sh
.PHONY: benchmark-sql-snapshot-provider
benchmark-sql-snapshot-provider:
	bash ./scripts/benchmark-sql-snapshot-provider.sh
.PHONY: test-sql-snapshot-provider
test-sql-snapshot-provider:
	bash ./scripts/test-sql-snapshot-provider.sh
.PHONY: format-sql-snapshot-provider
format-sql-snapshot-provider:
	bash ./scripts/format-sql-snapshot-provider.sh
.PHONY: review-sql-snapshot-provider
review-sql-snapshot-provider:
	bash ./scripts/review-sql-snapshot-provider.sh
.PHONY: commit-sql-snapshot-provider
commit-sql-snapshot-provider:
	bash ./scripts/commit-sql-snapshot-provider.sh

.PHONY: push-sql-snapshot-provider
push-sql-snapshot-provider:
	bash ./scripts/push-sql-snapshot-provider.sh
.PHONY: benchmark-m065-rank-window
benchmark-m065-rank-window:
	bash ./scripts/benchmark-m065-rank-window.sh
.PHONY: test-m065-rank-window
test-m065-rank-window:
	bash ./scripts/test-m065-rank-window.sh
.PHONY: format-m065-rank-window
format-m065-rank-window:
	bash ./scripts/format-m065-rank-window.sh
.PHONY: review-m065-rank-window
review-m065-rank-window:
	bash ./scripts/review-m065-rank-window.sh
.PHONY: commit-m065-rank-window
commit-m065-rank-window:
	bash ./scripts/commit-m065-rank-window.sh

.PHONY: push-m065-rank-window
push-m065-rank-window:
	bash ./scripts/push-m065-rank-window.sh
.PHONY: benchmark-m064-recursive-reachability
benchmark-m064-recursive-reachability:
	bash ./scripts/benchmark-m064-recursive-reachability.sh
.PHONY: test-m064-recursive-reachability
test-m064-recursive-reachability:
	bash ./scripts/test-m064-recursive-reachability.sh
.PHONY: format-m064-recursive-reachability
format-m064-recursive-reachability:
	bash ./scripts/format-m064-recursive-reachability.sh

.PHONY: test-race-m064-recursive-reachability
test-race-m064-recursive-reachability:
	bash ./scripts/test-race-m064-recursive-reachability.sh
.PHONY: review-m064-recursive-reachability
review-m064-recursive-reachability:
	bash ./scripts/review-m064-recursive-reachability.sh
.PHONY: commit-m064-recursive-reachability
commit-m064-recursive-reachability:
	bash ./scripts/commit-m064-recursive-reachability.sh

.PHONY: push-m064-recursive-reachability
push-m064-recursive-reachability:
	bash ./scripts/push-m064-recursive-reachability.sh
.PHONY: commit-t042-rejection
commit-t042-rejection:
	bash ./scripts/commit-t042-rejection.sh

.PHONY: push-t042-rejection
push-t042-rejection:
	bash ./scripts/push-t042-rejection.sh

.PHONY: benchmark-m032-frontier
benchmark-m032-frontier:
	bash ./scripts/benchmark-m032-frontier.sh
.PHONY: test-m032-frontier
test-m032-frontier:
	bash ./scripts/test-m032-frontier.sh
.PHONY: format-m032-frontier
format-m032-frontier:
	bash ./scripts/format-m032-frontier.sh

.PHONY: test-race-m032-frontier
test-race-m032-frontier:
	bash ./scripts/test-race-m032-frontier.sh

.PHONY: review-m032-frontier
review-m032-frontier:
	bash ./scripts/review-m032-frontier.sh
.PHONY: commit-pipeline-cancellation
commit-pipeline-cancellation:
	bash ./scripts/commit-pipeline-cancellation.sh

.PHONY: push-pipeline-cancellation
push-pipeline-cancellation:
	bash ./scripts/push-pipeline-cancellation.sh
.PHONY: commit-m032-frontier
commit-m032-frontier:
	bash ./scripts/commit-m032-frontier.sh

.PHONY: push-m032-frontier
push-m032-frontier:
	bash ./scripts/push-m032-frontier.sh
.PHONY: benchmark-m033-global-timestamps
benchmark-m033-global-timestamps:
	bash ./scripts/benchmark-m033-global-timestamps.sh
.PHONY: test-m033-global-timestamps
test-m033-global-timestamps:
	bash ./scripts/test-m033-global-timestamps.sh
.PHONY: format-m033-global-timestamps
format-m033-global-timestamps:
	bash ./scripts/format-m033-global-timestamps.sh
.PHONY: test-race-m033-global-timestamps
test-race-m033-global-timestamps:
	bash ./scripts/test-race-m033-global-timestamps.sh
.PHONY: review-m033-global-timestamps
review-m033-global-timestamps:
	bash ./scripts/review-m033-global-timestamps.sh
.PHONY: commit-m033-global-timestamps
commit-m033-global-timestamps:
	bash ./scripts/commit-m033-global-timestamps.sh

.PHONY: push-m033-global-timestamps
push-m033-global-timestamps:
	bash ./scripts/push-m033-global-timestamps.sh
.PHONY: benchmark-m032c-frontier
benchmark-m032c-frontier:
	bash ./scripts/benchmark-m032c-frontier.sh
.PHONY: test-m032c-frontier
test-m032c-frontier:
	bash ./scripts/test-m032c-frontier.sh
.PHONY: format-m032c-frontier
format-m032c-frontier:
	bash ./scripts/format-m032c-frontier.sh
.PHONY: test-race-m032c-frontier
test-race-m032c-frontier:
	bash ./scripts/test-race-m032c-frontier.sh
.PHONY: review-m032c-frontier
review-m032c-frontier:
	bash ./scripts/review-m032c-frontier.sh
.PHONY: commit-m032c-frontier
commit-m032c-frontier:
	bash ./scripts/commit-m032c-frontier.sh
.PHONY: push-m032c-frontier
push-m032c-frontier:
	bash ./scripts/push-m032c-frontier.sh
.PHONY: benchmark-m032d-frontier-snapshot
benchmark-m032d-frontier-snapshot:
	bash ./scripts/benchmark-m032d-frontier-snapshot.sh
.PHONY: test-m032d-frontier-snapshot
test-m032d-frontier-snapshot:
	bash ./scripts/test-m032d-frontier-snapshot.sh
.PHONY: format-m032d-frontier-snapshot
format-m032d-frontier-snapshot:
	bash ./scripts/format-m032d-frontier-snapshot.sh
.PHONY: test-race-m032d-frontier-snapshot
test-race-m032d-frontier-snapshot:
	bash ./scripts/test-race-m032d-frontier-snapshot.sh
.PHONY: review-m032d-frontier-snapshot
review-m032d-frontier-snapshot:
	bash ./scripts/review-m032d-frontier-snapshot.sh
.PHONY: commit-m032d-frontier-snapshot
commit-m032d-frontier-snapshot:
	bash ./scripts/commit-m032d-frontier-snapshot.sh
.PHONY: push-m032d-frontier-snapshot
push-m032d-frontier-snapshot:
	bash ./scripts/push-m032d-frontier-snapshot.sh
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


.PHONY: test-m064-mutable-recursive-reachability
test-m064-mutable-recursive-reachability:
	bash ./scripts/test-m064-mutable-recursive-reachability.sh
.PHONY: format-m064-mutable-recursive-reachability
format-m064-mutable-recursive-reachability:
	bash ./scripts/format-m064-mutable-recursive-reachability.sh
.PHONY: benchmark-m064-mutable-recursive-reachability
benchmark-m064-mutable-recursive-reachability:
	bash ./scripts/benchmark-m064-mutable-recursive-reachability.sh
.PHONY: test-race-m064-mutable-recursive-reachability
test-race-m064-mutable-recursive-reachability:
	bash ./scripts/test-race-m064-mutable-recursive-reachability.sh

.PHONY: test-m064-reachability-all
test-m064-reachability-all:
	bash ./scripts/test-m064-reachability-all.sh

.PHONY: vet-m064-mutable-recursive-reachability
vet-m064-mutable-recursive-reachability:
	bash ./scripts/vet-m064-mutable-recursive-reachability.sh
.PHONY: review-m064-mutable-recursive-reachability
review-m064-mutable-recursive-reachability:
	bash ./scripts/review-m064-mutable-recursive-reachability.sh
.PHONY: commit-m064-mutable-recursive-reachability
commit-m064-mutable-recursive-reachability:
	bash ./scripts/commit-m064-mutable-recursive-reachability.sh
.PHONY: push-m064-mutable-recursive-reachability
push-m064-mutable-recursive-reachability:
	bash ./scripts/push-m064-mutable-recursive-reachability.sh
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
.PHONY: test-m052b-dataflow-fragments
test-m052b-dataflow-fragments:
	bash ./scripts/test-m052b-dataflow-fragments.sh

.PHONY: format-m052b-dataflow-fragments
format-m052b-dataflow-fragments:
	bash ./scripts/format-m052b-dataflow-fragments.sh

.PHONY: benchmark-m052b-dataflow-fragments
benchmark-m052b-dataflow-fragments:
	bash ./scripts/benchmark-m052b-dataflow-fragments.sh

.PHONY: test-race-m052b-dataflow-fragments
test-race-m052b-dataflow-fragments:
	bash ./scripts/test-race-m052b-dataflow-fragments.sh

.PHONY: vet-m052b-dataflow-fragments
vet-m052b-dataflow-fragments:
	bash ./scripts/vet-m052b-dataflow-fragments.sh

.PHONY: review-m052b-dataflow-fragments
review-m052b-dataflow-fragments:
	bash ./scripts/review-m052b-dataflow-fragments.sh

.PHONY: commit-m052b-dataflow-fragments
commit-m052b-dataflow-fragments:
	bash ./scripts/commit-m052b-dataflow-fragments.sh

.PHONY: push-m052b-dataflow-fragments
push-m052b-dataflow-fragments:
	bash ./scripts/push-m052b-dataflow-fragments.sh

.PHONY: format-m065l-mutable-frame
format-m065l-mutable-frame:
	bash ./scripts/format-m065l-mutable-frame.sh

.PHONY: test-m065l-mutable-frame
test-m065l-mutable-frame:
	bash ./scripts/test-m065l-mutable-frame.sh

.PHONY: benchmark-m065l-mutable-frame
benchmark-m065l-mutable-frame:
	bash ./scripts/benchmark-m065l-mutable-frame.sh

.PHONY: test-race-m065l-mutable-frame
test-race-m065l-mutable-frame:
	bash ./scripts/test-race-m065l-mutable-frame.sh

.PHONY: vet-m065l-mutable-frame
vet-m065l-mutable-frame:
	bash ./scripts/vet-m065l-mutable-frame.sh

.PHONY: review-m065l-mutable-frame
review-m065l-mutable-frame:
	bash ./scripts/review-m065l-mutable-frame.sh

.PHONY: commit-m065l-mutable-frame
commit-m065l-mutable-frame:
	bash ./scripts/commit-m065l-mutable-frame.sh

.PHONY: push-m065l-mutable-frame
push-m065l-mutable-frame:
	bash ./scripts/push-m065l-mutable-frame.sh

.PHONY: test-m071-compiled-template-reuse
test-m071-compiled-template-reuse:
	bash ./scripts/test-m071-compiled-template-reuse.sh

.PHONY: benchmark-m071-compiled-template-reuse
benchmark-m071-compiled-template-reuse:
	bash ./scripts/benchmark-m071-compiled-template-reuse.sh

.PHONY: format-m071-compiled-template-reuse
format-m071-compiled-template-reuse:
	bash ./scripts/format-m071-compiled-template-reuse.sh

.PHONY: test-race-m071-compiled-template-reuse
test-race-m071-compiled-template-reuse:
	bash ./scripts/test-race-m071-compiled-template-reuse.sh

.PHONY: vet-m071-compiled-template-reuse
vet-m071-compiled-template-reuse:
	bash ./scripts/vet-m071-compiled-template-reuse.sh

.PHONY: review-m071-compiled-template-reuse
review-m071-compiled-template-reuse:
	sh ./scripts/review-m071-compiled-template-reuse.sh

.PHONY: commit-m071-compiled-template-reuse
commit-m071-compiled-template-reuse:
	bash ./scripts/commit-m071-compiled-template-reuse.sh

.PHONY: amend-m071-compiled-template-reuse
amend-m071-compiled-template-reuse:
	M071_AMEND=1 bash ./scripts/commit-m071-compiled-template-reuse.sh

.PHONY: push-m071-compiled-template-reuse
push-m071-compiled-template-reuse:
	bash ./scripts/push-m071-compiled-template-reuse.sh

.PHONY: audit-inspiration-now
audit-inspiration-now:
	bash ./scripts/audit-inspiration-now.sh

.PHONY: benchmark-m065m-incremental-range-window
benchmark-m065m-incremental-range-window:
	bash ./scripts/benchmark-m065m-incremental-range-window.sh

.PHONY: test-m065m-incremental-range-window
test-m065m-incremental-range-window:
	bash ./scripts/test-m065m-incremental-range-window.sh

.PHONY: format-m065m-incremental-range-window
format-m065m-incremental-range-window:
	bash ./scripts/format-m065m-incremental-range-window.sh

.PHONY: test-race-m065m-incremental-range-window
test-race-m065m-incremental-range-window:
	bash ./scripts/test-race-m065m-incremental-range-window.sh

.PHONY: vet-m065m-incremental-range-window
vet-m065m-incremental-range-window:
	bash ./scripts/vet-m065m-incremental-range-window.sh

.PHONY: review-m065m-incremental-range-window
review-m065m-incremental-range-window:
	bash ./scripts/review-m065m-incremental-range-window.sh

.PHONY: commit-m065m-incremental-range-window
commit-m065m-incremental-range-window:
	bash ./scripts/commit-m065m-incremental-range-window.sh

.PHONY: push-m065m-incremental-range-window
push-m065m-incremental-range-window:
	bash ./scripts/push-m065m-incremental-range-window.sh

.PHONY: test-m065n-incremental-range-window
test-m065n-incremental-range-window:
	bash ./scripts/test-m065n-incremental-range-window.sh

.PHONY: benchmark-m065n-incremental-range-window
benchmark-m065n-incremental-range-window:
	bash ./scripts/benchmark-m065n-incremental-range-window.sh

.PHONY: format-m065n-incremental-range-window
format-m065n-incremental-range-window:
	bash ./scripts/format-m065n-incremental-range-window.sh

.PHONY: test-race-m065n-incremental-range-window
test-race-m065n-incremental-range-window:
	bash ./scripts/test-race-m065n-incremental-range-window.sh

.PHONY: vet-m065n-incremental-range-window
vet-m065n-incremental-range-window:
	bash ./scripts/vet-m065n-incremental-range-window.sh

.PHONY: review-m065n-incremental-range-window
review-m065n-incremental-range-window:
	bash ./scripts/review-m065n-incremental-range-window.sh

.PHONY: commit-m065n-incremental-range-window
commit-m065n-incremental-range-window:
	bash ./scripts/commit-m065n-incremental-range-window.sh

.PHONY: push-m065n-incremental-range-window
push-m065n-incremental-range-window:
	bash ./scripts/push-m065n-incremental-range-window.sh

.PHONY: inspect-sql-window-ideas-now
inspect-sql-window-ideas-now:
	bash ./scripts/inspect-sql-window-ideas-now.sh

.PHONY: benchmark-m065o-incremental-range-distinct
benchmark-m065o-incremental-range-distinct:
	bash ./scripts/benchmark-m065o-incremental-range-distinct.sh

.PHONY: test-m065o-incremental-range-distinct
test-m065o-incremental-range-distinct:
	bash ./scripts/test-m065o-incremental-range-distinct.sh

.PHONY: format-m065o-incremental-range-distinct
format-m065o-incremental-range-distinct:
	bash ./scripts/format-m065o-incremental-range-distinct.sh

.PHONY: test-race-m065o-incremental-range-distinct
test-race-m065o-incremental-range-distinct:
	bash ./scripts/test-race-m065o-incremental-range-distinct.sh

.PHONY: vet-m065o-incremental-range-distinct
vet-m065o-incremental-range-distinct:
	bash ./scripts/vet-m065o-incremental-range-distinct.sh

.PHONY: review-m065o-incremental-range-distinct
review-m065o-incremental-range-distinct:
	bash ./scripts/review-m065o-incremental-range-distinct.sh

.PHONY: commit-m065o-incremental-range-distinct
commit-m065o-incremental-range-distinct:
	bash ./scripts/commit-m065o-incremental-range-distinct.sh

.PHONY: push-m065o-incremental-range-distinct
push-m065o-incremental-range-distinct:
	bash ./scripts/push-m065o-incremental-range-distinct.sh

.PHONY: benchmark-m065p-incremental-range-average
benchmark-m065p-incremental-range-average:
	bash ./scripts/benchmark-m065p-incremental-range-average.sh

.PHONY: test-m065p-incremental-range-average
test-m065p-incremental-range-average:
	bash ./scripts/test-m065p-incremental-range-average.sh

.PHONY: format-m065p-incremental-range-average
format-m065p-incremental-range-average:
	bash ./scripts/format-m065p-incremental-range-average.sh

.PHONY: test-race-m065p-incremental-range-average
test-race-m065p-incremental-range-average:
	bash ./scripts/test-race-m065p-incremental-range-average.sh

.PHONY: vet-m065p-incremental-range-average
vet-m065p-incremental-range-average:
	bash ./scripts/vet-m065p-incremental-range-average.sh

.PHONY: review-m065p-incremental-range-average
review-m065p-incremental-range-average:
	bash ./scripts/review-m065p-incremental-range-average.sh

.PHONY: commit-m065p-incremental-range-average
commit-m065p-incremental-range-average:
	bash ./scripts/commit-m065p-incremental-range-average.sh

.PHONY: push-m065p-incremental-range-average
push-m065p-incremental-range-average:
	bash ./scripts/push-m065p-incremental-range-average.sh

.PHONY: benchmark-m065q-incremental-range-boundary
benchmark-m065q-incremental-range-boundary:
	bash ./scripts/benchmark-m065q-incremental-range-boundary.sh

.PHONY: test-m065q-incremental-range-boundary
test-m065q-incremental-range-boundary:
	bash ./scripts/test-m065q-incremental-range-boundary.sh

.PHONY: format-m065q-incremental-range-boundary
format-m065q-incremental-range-boundary:
	bash ./scripts/format-m065q-incremental-range-boundary.sh

.PHONY: test-race-m065q-incremental-range-boundary
test-race-m065q-incremental-range-boundary:
	bash ./scripts/test-race-m065q-incremental-range-boundary.sh

.PHONY: vet-m065q-incremental-range-boundary
vet-m065q-incremental-range-boundary:
	bash ./scripts/vet-m065q-incremental-range-boundary.sh

.PHONY: review-m065q-incremental-range-boundary
review-m065q-incremental-range-boundary:
	bash ./scripts/review-m065q-incremental-range-boundary.sh

.PHONY: commit-m065q-incremental-range-boundary
commit-m065q-incremental-range-boundary:
	bash ./scripts/commit-m065q-incremental-range-boundary.sh

.PHONY: push-m065q-incremental-range-boundary
push-m065q-incremental-range-boundary:
	bash ./scripts/push-m065q-incremental-range-boundary.sh
.PHONY: benchmark-m065r-incremental-range-nth-value
benchmark-m065r-incremental-range-nth-value:
	bash ./scripts/benchmark-m065r-incremental-range-nth-value.sh

.PHONY: test-m065r-incremental-range-nth-value
test-m065r-incremental-range-nth-value:
	bash ./scripts/test-m065r-incremental-range-nth-value.sh

.PHONY: format-m065r-incremental-range-nth-value
format-m065r-incremental-range-nth-value:
	bash ./scripts/format-m065r-incremental-range-nth-value.sh

.PHONY: test-race-m065r-incremental-range-nth-value
test-race-m065r-incremental-range-nth-value:
	bash ./scripts/test-race-m065r-incremental-range-nth-value.sh

.PHONY: vet-m065r-incremental-range-nth-value
vet-m065r-incremental-range-nth-value:
	bash ./scripts/vet-m065r-incremental-range-nth-value.sh

.PHONY: review-m065r-incremental-range-nth-value
review-m065r-incremental-range-nth-value:
	bash ./scripts/review-m065r-incremental-range-nth-value.sh

.PHONY: commit-m065r-incremental-range-nth-value
commit-m065r-incremental-range-nth-value:
	bash ./scripts/commit-m065r-incremental-range-nth-value.sh

.PHONY: push-m065r-incremental-range-nth-value
push-m065r-incremental-range-nth-value:
	bash ./scripts/push-m065r-incremental-range-nth-value.sh

.PHONY: benchmark-differential-except
benchmark-differential-except:
	bash ./scripts/benchmark-differential-except.sh

.PHONY: test-differential-except
test-differential-except:
	bash ./scripts/test-differential-except.sh

.PHONY: format-differential-except
format-differential-except:
	bash ./scripts/format-differential-except.sh

.PHONY: verify-differential-except
verify-differential-except:
	bash ./scripts/verify-differential-except.sh

.PHONY: commit-differential-except
commit-differential-except:
	bash ./scripts/commit-differential-except.sh

.PHONY: benchmark-differential-intersect
benchmark-differential-intersect:
	bash ./scripts/benchmark-differential-intersect.sh

.PHONY: test-differential-intersect
test-differential-intersect:
	bash ./scripts/test-differential-intersect.sh

.PHONY: format-differential-intersect
format-differential-intersect:
	bash ./scripts/format-differential-intersect.sh

.PHONY: verify-differential-intersect
verify-differential-intersect:
	bash ./scripts/verify-differential-intersect.sh

.PHONY: commit-differential-intersect
commit-differential-intersect:
	bash ./scripts/commit-differential-intersect.sh

.PHONY: benchmark-sql-set-operation-all
benchmark-sql-set-operation-all:
	bash ./scripts/benchmark-sql-set-operation-all.sh

.PHONY: commit-sql-set-operation-all
commit-sql-set-operation-all:
	bash ./scripts/commit-sql-set-operation-all.sh

.PHONY: benchmark-differential-group-min-max
benchmark-differential-group-min-max:
	bash ./scripts/benchmark-differential-group-min-max.sh

.PHONY: test-differential-group-min-max
test-differential-group-min-max:
	bash ./scripts/test-differential-group-min-max.sh

.PHONY: format-differential-group-min-max
format-differential-group-min-max:
	bash ./scripts/format-differential-group-min-max.sh

.PHONY: verify-differential-group-min-max
verify-differential-group-min-max:
	bash ./scripts/verify-differential-group-min-max.sh

.PHONY: commit-differential-group-min-max
commit-differential-group-min-max:
	bash ./scripts/commit-differential-group-min-max.sh

.PHONY: benchmark-partition-ownership-consensus
benchmark-partition-ownership-consensus:
	bash ./scripts/benchmark-partition-ownership-consensus.sh

.PHONY: test-partition-ownership-consensus
test-partition-ownership-consensus:
	bash ./scripts/test-partition-ownership-consensus.sh

.PHONY: format-partition-ownership-consensus
format-partition-ownership-consensus:
	bash ./scripts/format-partition-ownership-consensus.sh

.PHONY: verify-partition-ownership-consensus
verify-partition-ownership-consensus:
	bash ./scripts/verify-partition-ownership-consensus.sh

.PHONY: commit-partition-ownership-consensus
commit-partition-ownership-consensus:
	bash ./scripts/commit-partition-ownership-consensus.sh



.PHONY: test-sql-set-operation-all
test-sql-set-operation-all:
	bash ./scripts/test-sql-set-operation-all.sh


.PHONY: format-sql-set-operation-all
format-sql-set-operation-all:
	bash ./scripts/format-sql-set-operation-all.sh

.PHONY: verify-sql-set-operation-all
verify-sql-set-operation-all:
	bash ./scripts/verify-sql-set-operation-all.sh
.PHONY: inspect-goal-state
inspect-goal-state:
	bash ./scripts/inspect-goal-state.sh

.PHONY: test-m052c-native-dataflow
test-m052c-native-dataflow:
	bash ./scripts/test-m052c-native-dataflow.sh

.PHONY: benchmark-m052c-native-dataflow
benchmark-m052c-native-dataflow:
	bash ./scripts/benchmark-m052c-native-dataflow.sh

.PHONY: format-m052c-native-dataflow
format-m052c-native-dataflow:
	bash ./scripts/format-m052c-native-dataflow.sh

.PHONY: test-race-m052c-native-dataflow
test-race-m052c-native-dataflow:
	bash ./scripts/test-race-m052c-native-dataflow.sh

.PHONY: vet-m052c-native-dataflow
vet-m052c-native-dataflow:
	bash ./scripts/vet-m052c-native-dataflow.sh

.PHONY: review-m052c-native-dataflow
review-m052c-native-dataflow:
	bash ./scripts/review-m052c-native-dataflow.sh

.PHONY: commit-m052c-native-dataflow
commit-m052c-native-dataflow:
	bash ./scripts/commit-m052c-native-dataflow.sh

.PHONY: push-m052c-native-dataflow
push-m052c-native-dataflow:
	bash ./scripts/push-m052c-native-dataflow.sh

.PHONY: test-m052d-native-aggregate
test-m052d-native-aggregate:
	bash ./scripts/test-m052d-native-aggregate.sh

.PHONY: benchmark-m052d-native-aggregate
benchmark-m052d-native-aggregate:
	bash ./scripts/benchmark-m052d-native-aggregate.sh

.PHONY: format-m052d-native-aggregate
format-m052d-native-aggregate:
	bash ./scripts/format-m052d-native-aggregate.sh
.PHONY: test-race-m052d-native-aggregate
test-race-m052d-native-aggregate:
	bash ./scripts/test-race-m052d-native-aggregate.sh

.PHONY: vet-m052d-native-aggregate
vet-m052d-native-aggregate:
	bash ./scripts/vet-m052d-native-aggregate.sh

.PHONY: review-m052d-native-aggregate
review-m052d-native-aggregate:
	bash ./scripts/review-m052d-native-aggregate.sh

.PHONY: commit-m052d-native-aggregate
commit-m052d-native-aggregate:
	bash ./scripts/commit-m052d-native-aggregate.sh

.PHONY: push-m052d-native-aggregate
push-m052d-native-aggregate:
	bash ./scripts/push-m052d-native-aggregate.sh

.PHONY: test-m052e-native-group
test-m052e-native-group:
	bash ./scripts/test-m052e-native-group.sh

.PHONY: benchmark-m052e-native-group
benchmark-m052e-native-group:
	bash ./scripts/benchmark-m052e-native-group.sh

.PHONY: format-m052e-native-group
format-m052e-native-group:
	bash ./scripts/format-m052e-native-group.sh

.PHONY: test-race-m052e-native-group
test-race-m052e-native-group:
	bash ./scripts/test-race-m052e-native-group.sh

.PHONY: vet-m052e-native-group
vet-m052e-native-group:
	bash ./scripts/vet-m052e-native-group.sh

.PHONY: review-m052e-native-group
review-m052e-native-group:
	bash ./scripts/review-m052e-native-group.sh

.PHONY: commit-m052e-native-group
commit-m052e-native-group:
	bash ./scripts/commit-m052e-native-group.sh

.PHONY: push-m052e-native-group
push-m052e-native-group:
	bash ./scripts/push-m052e-native-group.sh

.PHONY: test-m052f-native-distinct
test-m052f-native-distinct:
	bash ./scripts/test-m052f-native-distinct.sh

.PHONY: benchmark-m052f-native-distinct
benchmark-m052f-native-distinct:
	bash ./scripts/benchmark-m052f-native-distinct.sh

.PHONY: format-m052f-native-distinct
format-m052f-native-distinct:
	bash ./scripts/format-m052f-native-distinct.sh

.PHONY: test-race-m052f-native-distinct
test-race-m052f-native-distinct:
	bash ./scripts/test-race-m052f-native-distinct.sh

.PHONY: vet-m052f-native-distinct
vet-m052f-native-distinct:
	bash ./scripts/vet-m052f-native-distinct.sh

.PHONY: review-m052f-native-distinct
review-m052f-native-distinct:
	bash ./scripts/review-m052f-native-distinct.sh

.PHONY: commit-m052f-native-distinct
commit-m052f-native-distinct:
	bash ./scripts/commit-m052f-native-distinct.sh

.PHONY: push-m052f-native-distinct
push-m052f-native-distinct:
	bash ./scripts/push-m052f-native-distinct.sh

.PHONY: test-m052g-native-limit
test-m052g-native-limit:
	bash ./scripts/test-m052g-native-limit.sh

.PHONY: benchmark-m052g-native-limit
benchmark-m052g-native-limit:
	bash ./scripts/benchmark-m052g-native-limit.sh

.PHONY: format-m052g-native-limit
format-m052g-native-limit:
	bash ./scripts/format-m052g-native-limit.sh

.PHONY: test-race-m052g-native-limit
test-race-m052g-native-limit:
	bash ./scripts/test-race-m052g-native-limit.sh

.PHONY: vet-m052g-native-limit
vet-m052g-native-limit:
	bash ./scripts/vet-m052g-native-limit.sh

.PHONY: review-m052g-native-limit
review-m052g-native-limit:
	bash ./scripts/review-m052g-native-limit.sh

.PHONY: commit-m052g-native-limit
commit-m052g-native-limit:
	bash ./scripts/commit-m052g-native-limit.sh

.PHONY: push-m052g-native-limit
push-m052g-native-limit:
	bash ./scripts/push-m052g-native-limit.sh

.PHONY: test-m052h-native-ordered-limit
test-m052h-native-ordered-limit:
	bash ./scripts/test-m052h-native-ordered-limit.sh

.PHONY: benchmark-m052h-native-ordered-limit
benchmark-m052h-native-ordered-limit:
	bash ./scripts/benchmark-m052h-native-ordered-limit.sh

.PHONY: format-m052h-native-ordered-limit
format-m052h-native-ordered-limit:
	bash ./scripts/format-m052h-native-ordered-limit.sh

.PHONY: test-race-m052h-native-ordered-limit
test-race-m052h-native-ordered-limit:
	bash ./scripts/test-race-m052h-native-ordered-limit.sh

.PHONY: vet-m052h-native-ordered-limit
vet-m052h-native-ordered-limit:
	bash ./scripts/vet-m052h-native-ordered-limit.sh

.PHONY: review-m052h-native-ordered-limit
review-m052h-native-ordered-limit:
	bash ./scripts/review-m052h-native-ordered-limit.sh

.PHONY: commit-m052h-native-ordered-limit
commit-m052h-native-ordered-limit:
	bash ./scripts/commit-m052h-native-ordered-limit.sh

.PHONY: push-m052h-native-ordered-limit
push-m052h-native-ordered-limit:
	bash ./scripts/push-m052h-native-ordered-limit.sh

.PHONY: test-m052i-native-composite-ordered-limit
test-m052i-native-composite-ordered-limit:
	bash ./scripts/test-m052i-native-composite-ordered-limit.sh

.PHONY: benchmark-m052i-native-composite-ordered-limit
benchmark-m052i-native-composite-ordered-limit:
	bash ./scripts/benchmark-m052i-native-composite-ordered-limit.sh

.PHONY: format-m052i-native-composite-ordered-limit
format-m052i-native-composite-ordered-limit:
	bash ./scripts/format-m052i-native-composite-ordered-limit.sh

.PHONY: test-race-m052i-native-composite-ordered-limit
test-race-m052i-native-composite-ordered-limit:
	bash ./scripts/test-race-m052i-native-composite-ordered-limit.sh

.PHONY: vet-m052i-native-composite-ordered-limit
vet-m052i-native-composite-ordered-limit:
	bash ./scripts/vet-m052i-native-composite-ordered-limit.sh

.PHONY: review-m052i-native-composite-ordered-limit
review-m052i-native-composite-ordered-limit:
	bash ./scripts/review-m052i-native-composite-ordered-limit.sh

.PHONY: commit-m052i-native-composite-ordered-limit
commit-m052i-native-composite-ordered-limit:
	bash ./scripts/commit-m052i-native-composite-ordered-limit.sh

.PHONY: push-m052i-native-composite-ordered-limit
push-m052i-native-composite-ordered-limit:
	bash ./scripts/push-m052i-native-composite-ordered-limit.sh

.PHONY: inspect-query-engine-backlog
inspect-query-engine-backlog:
	bash ./scripts/inspect-query-engine-backlog.sh

.PHONY: test-m052j-native-grouped-ordered-limit
test-m052j-native-grouped-ordered-limit:
	bash ./scripts/test-m052j-native-grouped-ordered-limit.sh

.PHONY: benchmark-m052j-native-grouped-ordered-limit
benchmark-m052j-native-grouped-ordered-limit:
	bash ./scripts/benchmark-m052j-native-grouped-ordered-limit.sh

.PHONY: format-m052j-native-grouped-ordered-limit
format-m052j-native-grouped-ordered-limit:
	bash ./scripts/format-m052j-native-grouped-ordered-limit.sh

.PHONY: test-race-m052j-native-grouped-ordered-limit
test-race-m052j-native-grouped-ordered-limit:
	bash ./scripts/test-race-m052j-native-grouped-ordered-limit.sh

.PHONY: vet-m052j-native-grouped-ordered-limit
vet-m052j-native-grouped-ordered-limit:
	bash ./scripts/vet-m052j-native-grouped-ordered-limit.sh

.PHONY: review-m052j-native-grouped-ordered-limit
review-m052j-native-grouped-ordered-limit:
	bash ./scripts/review-m052j-native-grouped-ordered-limit.sh

.PHONY: commit-m052j-native-grouped-ordered-limit
commit-m052j-native-grouped-ordered-limit:
	bash ./scripts/commit-m052j-native-grouped-ordered-limit.sh

.PHONY: push-m052j-native-grouped-ordered-limit
push-m052j-native-grouped-ordered-limit:
	bash ./scripts/push-m052j-native-grouped-ordered-limit.sh

.PHONY: test-m052k-native-grouped-having
test-m052k-native-grouped-having:
	bash ./scripts/test-m052k-native-grouped-having.sh

.PHONY: benchmark-m052k-native-grouped-having
benchmark-m052k-native-grouped-having:
	bash ./scripts/benchmark-m052k-native-grouped-having.sh

.PHONY: format-m052k-native-grouped-having
format-m052k-native-grouped-having:
	bash ./scripts/format-m052k-native-grouped-having.sh

.PHONY: test-race-m052k-native-grouped-having
test-race-m052k-native-grouped-having:
	bash ./scripts/test-race-m052k-native-grouped-having.sh

.PHONY: vet-m052k-native-grouped-having
vet-m052k-native-grouped-having:
	bash ./scripts/vet-m052k-native-grouped-having.sh

.PHONY: review-m052k-native-grouped-having
review-m052k-native-grouped-having:
	bash ./scripts/review-m052k-native-grouped-having.sh

.PHONY: commit-m052k-native-grouped-having
commit-m052k-native-grouped-having:
	bash ./scripts/commit-m052k-native-grouped-having.sh

.PHONY: push-m052k-native-grouped-having
push-m052k-native-grouped-having:
	bash ./scripts/push-m052k-native-grouped-having.sh
.PHONY: test-m052l-native-string-group benchmark-m052l-native-string-group benchmark-m052l-native-string-group-baseline format-m052l-native-string-group test-race-m052l-native-string-group vet-m052l-native-string-group review-m052l-native-string-group commit-m052l-native-string-group push-m052l-native-string-group
test-m052l-native-string-group:
	bash ./scripts/test-m052l-native-string-group.sh

benchmark-m052l-native-string-group:
	bash ./scripts/benchmark-m052l-native-string-group.sh

benchmark-m052l-native-string-group-baseline:
	bash ./scripts/benchmark-m052l-native-string-group-baseline.sh

format-m052l-native-string-group:
	bash ./scripts/format-m052l-native-string-group.sh

test-race-m052l-native-string-group:
	bash ./scripts/test-race-m052l-native-string-group.sh

vet-m052l-native-string-group:
	bash ./scripts/vet-m052l-native-string-group.sh

review-m052l-native-string-group:
	bash ./scripts/review-m052l-native-string-group.sh

commit-m052l-native-string-group:
	bash ./scripts/commit-m052l-native-string-group.sh

push-m052l-native-string-group:
	bash ./scripts/push-m052l-native-string-group.sh
.PHONY: test-m052m-native-string-distinct benchmark-m052m-native-string-distinct benchmark-m052m-native-string-distinct-baseline format-m052m-native-string-distinct
test-m052m-native-string-distinct:
	bash ./scripts/test-m052m-native-string-distinct.sh

benchmark-m052m-native-string-distinct:
	bash ./scripts/benchmark-m052m-native-string-distinct.sh

benchmark-m052m-native-string-distinct-baseline:
	bash ./scripts/benchmark-m052m-native-string-distinct-baseline.sh

format-m052m-native-string-distinct:
	bash ./scripts/format-m052m-native-string-distinct.sh
.PHONY: test-race-m052m-native-string-distinct vet-m052m-native-string-distinct review-m052m-native-string-distinct commit-m052m-native-string-distinct push-m052m-native-string-distinct
test-race-m052m-native-string-distinct:
	bash ./scripts/test-race-m052m-native-string-distinct.sh

vet-m052m-native-string-distinct:
	bash ./scripts/vet-m052m-native-string-distinct.sh

review-m052m-native-string-distinct:
	bash ./scripts/review-m052m-native-string-distinct.sh

commit-m052m-native-string-distinct:
	bash ./scripts/commit-m052m-native-string-distinct.sh

push-m052m-native-string-distinct:
	bash ./scripts/push-m052m-native-string-distinct.sh
.PHONY: test-m052n-native-composite-distinct benchmark-m052n-native-composite-distinct benchmark-m052n-native-composite-distinct-baseline format-m052n-native-composite-distinct test-race-m052n-native-composite-distinct vet-m052n-native-composite-distinct review-m052n-native-composite-distinct commit-m052n-native-composite-distinct push-m052n-native-composite-distinct
test-m052n-native-composite-distinct:
	bash ./scripts/test-m052n-native-composite-distinct.sh

benchmark-m052n-native-composite-distinct:
	bash ./scripts/benchmark-m052n-native-composite-distinct.sh

benchmark-m052n-native-composite-distinct-baseline:
	bash ./scripts/benchmark-m052n-native-composite-distinct-baseline.sh

format-m052n-native-composite-distinct:
	bash ./scripts/format-m052n-native-composite-distinct.sh

test-race-m052n-native-composite-distinct:
	bash ./scripts/test-race-m052n-native-composite-distinct.sh

vet-m052n-native-composite-distinct:
	bash ./scripts/vet-m052n-native-composite-distinct.sh

review-m052n-native-composite-distinct:
	bash ./scripts/review-m052n-native-composite-distinct.sh

commit-m052n-native-composite-distinct:
	bash ./scripts/commit-m052n-native-composite-distinct.sh

push-m052n-native-composite-distinct:
	bash ./scripts/push-m052n-native-composite-distinct.sh
.PHONY: test-m052o-native-composite-group benchmark-m052o-native-composite-group benchmark-m052o-native-composite-group-baseline format-m052o-native-composite-group test-race-m052o-native-composite-group vet-m052o-native-composite-group review-m052o-native-composite-group commit-m052o-native-composite-group push-m052o-native-composite-group
test-m052o-native-composite-group:
	bash ./scripts/test-m052o-native-composite-group.sh

benchmark-m052o-native-composite-group:
	bash ./scripts/benchmark-m052o-native-composite-group.sh

benchmark-m052o-native-composite-group-baseline:
	bash ./scripts/benchmark-m052o-native-composite-group-baseline.sh

format-m052o-native-composite-group:
	bash ./scripts/format-m052o-native-composite-group.sh

test-race-m052o-native-composite-group:
	bash ./scripts/test-race-m052o-native-composite-group.sh

vet-m052o-native-composite-group:
	bash ./scripts/vet-m052o-native-composite-group.sh

review-m052o-native-composite-group:
	bash ./scripts/review-m052o-native-composite-group.sh

commit-m052o-native-composite-group:
	bash ./scripts/commit-m052o-native-composite-group.sh

push-m052o-native-composite-group:
	bash ./scripts/push-m052o-native-composite-group.sh
.PHONY: review-rejected-t042-parallel-replay
review-rejected-t042-parallel-replay:
	bash ./scripts/review-rejected-t042-parallel-replay.sh

.PHONY: commit-rejected-t042-parallel-replay
commit-rejected-t042-parallel-replay:
	bash ./scripts/commit-rejected-t042-parallel-replay.sh

.PHONY: push-rejected-t042-parallel-replay
push-rejected-t042-parallel-replay:
	bash ./scripts/push-rejected-t042-parallel-replay.sh

.PHONY: inspect-native-dataflow
inspect-native-dataflow:
	@bash ./scripts/inspect-native-dataflow.sh

.PHONY: test-m052p-auto-native-dataflow
test-m052p-auto-native-dataflow:
	bash ./scripts/test-m052p-auto-native-dataflow.sh

.PHONY: benchmark-m052p-auto-native-dataflow
benchmark-m052p-auto-native-dataflow:
	bash ./scripts/benchmark-m052p-auto-native-dataflow.sh

.PHONY: format-m052p-auto-native-dataflow
format-m052p-auto-native-dataflow:
	bash ./scripts/format-m052p-auto-native-dataflow.sh

.PHONY: test-race-m052p-auto-native-dataflow
test-race-m052p-auto-native-dataflow:
	bash ./scripts/test-race-m052p-auto-native-dataflow.sh

.PHONY: vet-m052p-auto-native-dataflow
vet-m052p-auto-native-dataflow:
	bash ./scripts/vet-m052p-auto-native-dataflow.sh

.PHONY: review-m052p-auto-native-dataflow
review-m052p-auto-native-dataflow:
	bash ./scripts/review-m052p-auto-native-dataflow.sh

.PHONY: commit-m052p-auto-native-dataflow
commit-m052p-auto-native-dataflow:
	bash ./scripts/commit-m052p-auto-native-dataflow.sh

.PHONY: push-m052p-auto-native-dataflow
push-m052p-auto-native-dataflow:
	bash ./scripts/push-m052p-auto-native-dataflow.sh

.PHONY: test-m052q-auto-native-operators
test-m052q-auto-native-operators:
	bash ./scripts/test-m052q-auto-native-operators.sh

.PHONY: benchmark-m052q-auto-native-operators
benchmark-m052q-auto-native-operators:
	bash ./scripts/benchmark-m052q-auto-native-operators.sh

.PHONY: format-m052q-auto-native-operators
format-m052q-auto-native-operators:
	bash ./scripts/format-m052q-auto-native-operators.sh

.PHONY: test-race-m052q-auto-native-operators
test-race-m052q-auto-native-operators:
	bash ./scripts/test-race-m052q-auto-native-operators.sh

.PHONY: vet-m052q-auto-native-operators
vet-m052q-auto-native-operators:
	bash ./scripts/vet-m052q-auto-native-operators.sh

.PHONY: review-m052q-auto-native-operators
review-m052q-auto-native-operators:
	bash ./scripts/review-m052q-auto-native-operators.sh

.PHONY: commit-m052q-auto-native-operators
commit-m052q-auto-native-operators:
	bash ./scripts/commit-m052q-auto-native-operators.sh

.PHONY: push-m052q-auto-native-operators
push-m052q-auto-native-operators:
	bash ./scripts/push-m052q-auto-native-operators.sh

.PHONY: test-m052r-auto-native-ordered
test-m052r-auto-native-ordered:
	bash ./scripts/test-m052r-auto-native-ordered.sh

.PHONY: benchmark-m052r-auto-native-ordered
benchmark-m052r-auto-native-ordered:
	bash ./scripts/benchmark-m052r-auto-native-ordered.sh

.PHONY: format-m052r-auto-native-ordered
format-m052r-auto-native-ordered:
	bash ./scripts/format-m052r-auto-native-ordered.sh

.PHONY: test-race-m052r-auto-native-ordered
test-race-m052r-auto-native-ordered:
	bash ./scripts/test-race-m052r-auto-native-ordered.sh

.PHONY: vet-m052r-auto-native-ordered
vet-m052r-auto-native-ordered:
	bash ./scripts/vet-m052r-auto-native-ordered.sh

.PHONY: review-m052r-auto-native-ordered
review-m052r-auto-native-ordered:
	bash ./scripts/review-m052r-auto-native-ordered.sh

.PHONY: commit-m052r-auto-native-ordered
commit-m052r-auto-native-ordered:
	bash ./scripts/commit-m052r-auto-native-ordered.sh

.PHONY: push-m052r-auto-native-ordered
push-m052r-auto-native-ordered:
	bash ./scripts/push-m052r-auto-native-ordered.sh
.PHONY: test-m052s-auto-native-grouped benchmark-m052s-auto-native-grouped format-m052s-auto-native-grouped test-race-m052s-auto-native-grouped vet-m052s-auto-native-grouped review-m052s-auto-native-grouped commit-m052s-auto-native-grouped push-m052s-auto-native-grouped
test-m052s-auto-native-grouped:
	bash scripts/test-m052s-auto-native-grouped.sh

benchmark-m052s-auto-native-grouped:
	bash scripts/benchmark-m052s-auto-native-grouped.sh

format-m052s-auto-native-grouped:
	bash scripts/format-m052s-auto-native-grouped.sh

test-race-m052s-auto-native-grouped:
	bash scripts/test-race-m052s-auto-native-grouped.sh

vet-m052s-auto-native-grouped:
	bash scripts/vet-m052s-auto-native-grouped.sh

review-m052s-auto-native-grouped:
	bash scripts/review-m052s-auto-native-grouped.sh

commit-m052s-auto-native-grouped:
	bash scripts/commit-m052s-auto-native-grouped.sh

push-m052s-auto-native-grouped:
	bash scripts/push-m052s-auto-native-grouped.sh
.PHONY: test-m052t-auto-native-grouped-ordered benchmark-m052t-auto-native-grouped-ordered format-m052t-auto-native-grouped-ordered test-race-m052t-auto-native-grouped-ordered vet-m052t-auto-native-grouped-ordered review-m052t-auto-native-grouped-ordered commit-m052t-auto-native-grouped-ordered push-m052t-auto-native-grouped-ordered
test-m052t-auto-native-grouped-ordered:
	bash scripts/test-m052t-auto-native-grouped-ordered.sh

benchmark-m052t-auto-native-grouped-ordered:
	bash scripts/benchmark-m052t-auto-native-grouped-ordered.sh

format-m052t-auto-native-grouped-ordered:
	bash scripts/format-m052t-auto-native-grouped-ordered.sh

test-race-m052t-auto-native-grouped-ordered:
	bash scripts/test-race-m052t-auto-native-grouped-ordered.sh

vet-m052t-auto-native-grouped-ordered:
	bash scripts/vet-m052t-auto-native-grouped-ordered.sh

review-m052t-auto-native-grouped-ordered:
	bash scripts/review-m052t-auto-native-grouped-ordered.sh

commit-m052t-auto-native-grouped-ordered:
	bash scripts/commit-m052t-auto-native-grouped-ordered.sh

push-m052t-auto-native-grouped-ordered:
	bash scripts/push-m052t-auto-native-grouped-ordered.sh
.PHONY: test-m052v-auto-native-scalar-limit benchmark-m052v-auto-native-scalar-limit format-m052v-auto-native-scalar-limit test-race-m052v-auto-native-scalar-limit vet-m052v-auto-native-scalar-limit review-m052v-auto-native-scalar-limit commit-m052v-auto-native-scalar-limit push-m052v-auto-native-scalar-limit
test-m052v-auto-native-scalar-limit:
	bash scripts/test-m052v-auto-native-scalar-limit.sh

benchmark-m052v-auto-native-scalar-limit:
	bash scripts/benchmark-m052v-auto-native-scalar-limit.sh

format-m052v-auto-native-scalar-limit:
	bash scripts/format-m052v-auto-native-scalar-limit.sh

test-race-m052v-auto-native-scalar-limit:
	bash scripts/test-race-m052v-auto-native-scalar-limit.sh

vet-m052v-auto-native-scalar-limit:
	bash scripts/vet-m052v-auto-native-scalar-limit.sh

review-m052v-auto-native-scalar-limit:
	bash scripts/review-m052v-auto-native-scalar-limit.sh

commit-m052v-auto-native-scalar-limit:
	bash scripts/commit-m052v-auto-native-scalar-limit.sh

push-m052v-auto-native-scalar-limit:
	bash scripts/push-m052v-auto-native-scalar-limit.sh
.PHONY: test-m052w-auto-native-distinct-limit benchmark-m052w-auto-native-distinct-limit format-m052w-auto-native-distinct-limit test-race-m052w-auto-native-distinct-limit vet-m052w-auto-native-distinct-limit review-m052w-auto-native-distinct-limit commit-m052w-auto-native-distinct-limit push-m052w-auto-native-distinct-limit
test-m052w-auto-native-distinct-limit:
	bash scripts/test-m052w-auto-native-distinct-limit.sh

benchmark-m052w-auto-native-distinct-limit:
	bash scripts/benchmark-m052w-auto-native-distinct-limit.sh

format-m052w-auto-native-distinct-limit:
	bash scripts/format-m052w-auto-native-distinct-limit.sh

test-race-m052w-auto-native-distinct-limit:
	bash scripts/test-race-m052w-auto-native-distinct-limit.sh

vet-m052w-auto-native-distinct-limit:
	bash scripts/vet-m052w-auto-native-distinct-limit.sh

review-m052w-auto-native-distinct-limit:
	bash scripts/review-m052w-auto-native-distinct-limit.sh

commit-m052w-auto-native-distinct-limit:
	bash scripts/commit-m052w-auto-native-distinct-limit.sh

push-m052w-auto-native-distinct-limit:
	bash scripts/push-m052w-auto-native-distinct-limit.sh
.PHONY: test-m052x-auto-native-aggregate-limit benchmark-m052x-auto-native-aggregate-limit format-m052x-auto-native-aggregate-limit test-race-m052x-auto-native-aggregate-limit vet-m052x-auto-native-aggregate-limit review-m052x-auto-native-aggregate-limit commit-m052x-auto-native-aggregate-limit push-m052x-auto-native-aggregate-limit
test-m052x-auto-native-aggregate-limit:
	bash scripts/test-m052x-auto-native-aggregate-limit.sh

benchmark-m052x-auto-native-aggregate-limit:
	bash scripts/benchmark-m052x-auto-native-aggregate-limit.sh

format-m052x-auto-native-aggregate-limit:
	bash scripts/format-m052x-auto-native-aggregate-limit.sh

test-race-m052x-auto-native-aggregate-limit:
	bash scripts/test-race-m052x-auto-native-aggregate-limit.sh

vet-m052x-auto-native-aggregate-limit:
	bash scripts/vet-m052x-auto-native-aggregate-limit.sh

review-m052x-auto-native-aggregate-limit:
	bash scripts/review-m052x-auto-native-aggregate-limit.sh

commit-m052x-auto-native-aggregate-limit:
	bash scripts/commit-m052x-auto-native-aggregate-limit.sh

push-m052x-auto-native-aggregate-limit:
	bash scripts/push-m052x-auto-native-aggregate-limit.sh
.PHONY: test-m052y-auto-native-composite-grouped-ordered benchmark-m052y-auto-native-composite-grouped-ordered format-m052y-auto-native-composite-grouped-ordered test-race-m052y-auto-native-composite-grouped-ordered vet-m052y-auto-native-composite-grouped-ordered review-m052y-auto-native-composite-grouped-ordered commit-m052y-auto-native-composite-grouped-ordered push-m052y-auto-native-composite-grouped-ordered
test-m052y-auto-native-composite-grouped-ordered:
	bash scripts/test-m052y-auto-native-composite-grouped-ordered.sh

benchmark-m052y-auto-native-composite-grouped-ordered:
	bash scripts/benchmark-m052y-auto-native-composite-grouped-ordered.sh

format-m052y-auto-native-composite-grouped-ordered:
	bash scripts/format-m052y-auto-native-composite-grouped-ordered.sh

test-race-m052y-auto-native-composite-grouped-ordered:
	bash scripts/test-race-m052y-auto-native-composite-grouped-ordered.sh

vet-m052y-auto-native-composite-grouped-ordered:
	bash scripts/vet-m052y-auto-native-composite-grouped-ordered.sh

review-m052y-auto-native-composite-grouped-ordered:
	bash scripts/review-m052y-auto-native-composite-grouped-ordered.sh

commit-m052y-auto-native-composite-grouped-ordered:
	bash scripts/commit-m052y-auto-native-composite-grouped-ordered.sh

push-m052y-auto-native-composite-grouped-ordered:
	bash scripts/push-m052y-auto-native-composite-grouped-ordered.sh

.PHONY: inspect-engine-ideas
inspect-engine-ideas:
	bash scripts/inspect-engine-ideas.sh

.PHONY: inspect-sql-prewhere test-ch001-prewhere benchmark-ch001-prewhere format-ch001-prewhere test-race-ch001-prewhere vet-ch001-prewhere
inspect-sql-prewhere:
	bash scripts/inspect-sql-prewhere.sh

test-ch001-prewhere:
	bash scripts/test-ch001-prewhere.sh

benchmark-ch001-prewhere:
	bash scripts/benchmark-ch001-prewhere.sh

format-ch001-prewhere:
	bash scripts/format-ch001-prewhere.sh

test-race-ch001-prewhere:
	bash scripts/test-race-ch001-prewhere.sh

vet-ch001-prewhere:
	bash scripts/vet-ch001-prewhere.sh

.PHONY: review-ch001-prewhere
review-ch001-prewhere:
	bash scripts/review-ch001-prewhere.sh

.PHONY: commit-ch001-prewhere push-ch001-prewhere
commit-ch001-prewhere:
	bash scripts/commit-ch001-prewhere.sh

push-ch001-prewhere:
	bash scripts/push-ch001-prewhere.sh

.PHONY: list-engine-ideas
list-engine-ideas:
	bash scripts/list-engine-ideas.sh

test-ch031-persistent-query-log:
	bash scripts/test-ch031-persistent-query-log.sh

benchmark-ch031-persistent-query-log:
	bash scripts/benchmark-ch031-persistent-query-log.sh

benchmark-ch031-baseline:
	bash scripts/benchmark-ch031-baseline.sh

format-ch031-persistent-query-log:
	bash scripts/format-ch031-persistent-query-log.sh

test-race-ch031-persistent-query-log:
	bash scripts/test-race-ch031-persistent-query-log.sh

vet-ch031-persistent-query-log:
	bash scripts/vet-ch031-persistent-query-log.sh

verify-ch031-docs:
	bash scripts/verify-ch031-docs.sh

review-ch031-persistent-query-log:
	bash scripts/review-ch031-persistent-query-log.sh

commit-ch031-persistent-query-log:
	bash scripts/commit-ch031-persistent-query-log.sh

push-ch031-persistent-query-log:
	bash scripts/push-ch031-persistent-query-log.sh

format-mz027-arrangement-stats:
	bash scripts/format-mz027-arrangement-stats.sh

test-mz027-arrangement-stats:
	bash scripts/test-mz027-arrangement-stats.sh

benchmark-mz027-baseline:
	bash scripts/benchmark-mz027-baseline.sh

benchmark-mz027-arrangement-stats:
	bash scripts/benchmark-mz027-arrangement-stats.sh

test-race-mz027-arrangement-stats:
	bash scripts/test-race-mz027-arrangement-stats.sh

vet-mz027-arrangement-stats:
	bash scripts/vet-mz027-arrangement-stats.sh

verify-mz027-docs:
	bash scripts/verify-mz027-docs.sh

review-mz027-arrangement-stats:
	bash scripts/review-mz027-arrangement-stats.sh

commit-mz027-arrangement-stats:
	bash scripts/commit-mz027-arrangement-stats.sh

push-mz027-arrangement-stats:
	bash scripts/push-mz027-arrangement-stats.sh

test-tt036-scheduler-stats:
	bash scripts/test-tt036-scheduler-stats.sh

format-tt036-scheduler-stats:
	bash scripts/format-tt036-scheduler-stats.sh

benchmark-tt036-baseline:
	bash scripts/benchmark-tt036-baseline.sh

benchmark-tt036-scheduler-stats:
	bash scripts/benchmark-tt036-scheduler-stats.sh

test-race-tt036-scheduler-stats:
	bash scripts/test-race-tt036-scheduler-stats.sh

vet-tt036-scheduler-stats:
	bash scripts/vet-tt036-scheduler-stats.sh

verify-tt036-docs:
	bash scripts/verify-tt036-docs.sh

review-tt036-scheduler-stats:
	bash scripts/review-tt036-scheduler-stats.sh

commit-tt036-scheduler-stats:
	bash scripts/commit-tt036-scheduler-stats.sh

push-tt036-scheduler-stats:
	bash scripts/push-tt036-scheduler-stats.sh

test-ch048-numeric-predicate-kernel:
	bash scripts/test-ch048-numeric-predicate-kernel.sh

benchmark-ch048-numeric-predicate-kernel-baseline:
	bash scripts/benchmark-ch048-numeric-predicate-kernel-baseline.sh

benchmark-ch048-numeric-predicate-kernel:
	bash scripts/benchmark-ch048-numeric-predicate-kernel.sh

format-ch048-numeric-predicate-kernel:
	bash scripts/format-ch048-numeric-predicate-kernel.sh

test-ch048-numeric-predicate-kernel-full:
	bash scripts/test-ch048-numeric-predicate-kernel-full.sh

race-ch048-numeric-predicate-kernel:
	bash scripts/race-ch048-numeric-predicate-kernel.sh

vet-ch048-numeric-predicate-kernel:
	bash scripts/vet-ch048-numeric-predicate-kernel.sh

verify-ch048-numeric-predicate-kernel-docs:
	bash scripts/verify-ch048-numeric-predicate-kernel-docs.sh

review-ch048-numeric-predicate-kernel:
	bash scripts/review-ch048-numeric-predicate-kernel.sh

commit-ch048-numeric-predicate-kernel:
	bash scripts/commit-ch048-numeric-predicate-kernel.sh

push-ch048-numeric-predicate-kernel:
	bash scripts/push-ch048-numeric-predicate-kernel.sh

audit-next-engine-idea:
	bash scripts/audit-next-engine-idea.sh

inspect-fulltext:
	bash scripts/inspect-fulltext.sh

test-tt024-text-prefix:
	bash scripts/test-tt024-text-prefix.sh

format-tt024-text-prefix:
	bash scripts/format-tt024-text-prefix.sh

benchmark-tt024-text-prefix:
	bash scripts/benchmark-tt024-text-prefix.sh

review-tt024-text-prefix:
	bash scripts/review-tt024-text-prefix.sh

commit-tt024-text-prefix:
	COMMIT_MESSAGE='$(COMMIT_MESSAGE)' bash scripts/commit-tt024-text-prefix.sh

push-tt024-text-prefix:
	bash scripts/push-tt024-text-prefix.sh

test-ch038-aggregate-if:
	bash scripts/test-ch038-aggregate-if.sh

format-ch038-aggregate-if:
	bash scripts/format-ch038-aggregate-if.sh

benchmark-ch038-aggregate-if:
	bash scripts/benchmark-ch038-aggregate-if.sh

review-ch038-aggregate-if:
	bash scripts/review-ch038-aggregate-if.sh

commit-ch038-aggregate-if:
	bash scripts/commit-ch038-aggregate-if.sh

push-ch038-aggregate-if:
	bash scripts/push-ch038-aggregate-if.sh

test-ch039-approx-stream:
	bash scripts/test-ch039-approx-stream.sh

format-ch039-approx-stream:
	bash scripts/format-ch039-approx-stream.sh

benchmark-ch039-approx-stream:
	bash scripts/benchmark-ch039-approx-stream.sh

review-ch039-approx-stream:
	bash scripts/review-ch039-approx-stream.sh

commit-ch039-approx-stream:
	bash scripts/commit-ch039-approx-stream.sh

push-ch039-approx-stream:
	bash scripts/push-ch039-approx-stream.sh

test-ch041-grouping-identifiers:
	bash scripts/test-ch041-grouping-identifiers.sh


format-ch041-grouping-identifiers:
	bash scripts/format-ch041-grouping-identifiers.sh

benchmark-ch041-grouping-identifiers:
	bash scripts/benchmark-ch041-grouping-identifiers.sh

benchmark-ch041-baseline:
	bash scripts/benchmark-ch041-baseline.sh

review-ch041-grouping-identifiers:
	bash scripts/review-ch041-grouping-identifiers.sh

commit-ch041-grouping-identifiers:
	bash scripts/commit-ch041-grouping-identifiers.sh

push-ch041-grouping-identifiers:
	bash scripts/push-ch041-grouping-identifiers.sh





inspect-text-index-implementation:
	bash scripts/inspect-text-index-implementation.sh

test-ch036-asof-join:
	bash scripts/test-ch036-asof-join.sh

format-ch036-asof-join:
	bash scripts/format-ch036-asof-join.sh

benchmark-ch036-asof-join-baseline:
	bash scripts/benchmark-ch036-asof-join.sh baseline

benchmark-ch036-asof-join-current:
	bash scripts/benchmark-ch036-asof-join.sh current

benchmark-ch036-asof-join: format-ch036-asof-join
	bash scripts/benchmark-ch036-asof-join.sh

review-ch036-asof-join:
	bash scripts/review-ch036-asof-join.sh

commit-ch036-asof-join:
	bash scripts/commit-ch036-asof-join.sh

push-ch036-asof-join:
	bash scripts/push-ch036-asof-join.sh

deliver-ch036-asof-join: test-ch036-asof-join benchmark-ch036-asof-join review-ch036-asof-join commit-ch036-asof-join push-ch036-asof-join

test-ch030-group-key-budget:
	bash scripts/test-ch030-group-key-budget.sh

format-ch030-group-key-budget:
	bash scripts/format-ch030-group-key-budget.sh

benchmark-ch030-group-key-budget-baseline:
	bash scripts/benchmark-ch030-group-key-budget.sh baseline

benchmark-ch030-group-key-budget: format-ch030-group-key-budget
	bash scripts/benchmark-ch030-group-key-budget.sh

review-ch030-group-key-budget:
	bash scripts/review-ch030-group-key-budget.sh

commit-ch030-group-key-budget:
	bash scripts/commit-ch030-group-key-budget.sh

push-ch030-group-key-budget:
	bash scripts/push-ch030-group-key-budget.sh

deliver-ch030-group-key-budget: test-ch030-group-key-budget benchmark-ch030-group-key-budget review-ch030-group-key-budget commit-ch030-group-key-budget push-ch030-group-key-budget
test-m065t-boolean-predicate-kernel:
	bash scripts/test-m065t-boolean-predicate-kernel.sh

benchmark-m065t-boolean-predicate-kernel-baseline:
	bash scripts/benchmark-m065t-boolean-predicate-kernel-baseline.sh

benchmark-m065t-boolean-predicate-kernel:
	bash scripts/benchmark-m065t-boolean-predicate-kernel.sh

format-m065t-boolean-predicate-kernel:
	bash scripts/format-m065t-boolean-predicate-kernel.sh

test-m065t-boolean-predicate-kernel-full:
	bash scripts/test-m065t-boolean-predicate-kernel-full.sh

race-m065t-boolean-predicate-kernel:
	bash scripts/race-m065t-boolean-predicate-kernel.sh

vet-m065t-boolean-predicate-kernel:
	bash scripts/vet-m065t-boolean-predicate-kernel.sh

verify-m065t-boolean-predicate-kernel-docs:
	bash scripts/verify-m065t-boolean-predicate-kernel-docs.sh

review-m065t-boolean-predicate-kernel:
	bash scripts/review-m065t-boolean-predicate-kernel.sh

commit-m065t-boolean-predicate-kernel:
	bash scripts/commit-m065t-boolean-predicate-kernel.sh

push-m065t-boolean-predicate-kernel:
	bash scripts/push-m065t-boolean-predicate-kernel.sh

test-m065u-parallel-row-binary:
	bash scripts/test-m065u-parallel-row-binary.sh

benchmark-m065u-parallel-row-binary-baseline:
	bash scripts/benchmark-m065u-parallel-row-binary-baseline.sh

benchmark-m065u-parallel-row-binary:
	bash scripts/benchmark-m065u-parallel-row-binary.sh

format-m065u-parallel-row-binary:
	bash scripts/format-m065u-parallel-row-binary.sh

test-m065u-parallel-row-binary-full:
	bash scripts/test-m065u-parallel-row-binary-full.sh

race-m065u-parallel-row-binary:
	bash scripts/race-m065u-parallel-row-binary.sh

vet-m065u-parallel-row-binary:
	bash scripts/vet-m065u-parallel-row-binary.sh

verify-m065u-parallel-row-binary-docs:
	bash scripts/verify-m065u-parallel-row-binary-docs.sh

review-m065u-parallel-row-binary:
	bash scripts/review-m065u-parallel-row-binary.sh

commit-m065u-parallel-row-binary:
	bash scripts/commit-m065u-parallel-row-binary.sh

push-m065u-parallel-row-binary:
	bash scripts/push-m065u-parallel-row-binary.sh

.PHONY: test-ch002-primary-mark-pruning benchmark-ch002-primary-mark-pruning format-ch002-primary-mark-pruning
test-ch002-primary-mark-pruning:
	bash scripts/test-ch002-primary-mark-pruning.sh

.PHONY: test-race-ch002-primary-mark-pruning vet-ch002-primary-mark-pruning
test-race-ch002-primary-mark-pruning:
	bash scripts/test-race-ch002-primary-mark-pruning.sh

vet-ch002-primary-mark-pruning:
	bash scripts/vet-ch002-primary-mark-pruning.sh

benchmark-ch002-primary-mark-pruning:
	bash scripts/benchmark-ch002-primary-mark-pruning.sh

format-ch002-primary-mark-pruning:
	bash scripts/format-ch002-primary-mark-pruning.sh

.PHONY: test-ch002-real-index
test-ch002-real-index:
	bash scripts/test-ch002-real-index.sh

.PHONY: benchmark-ch002-stream-sparse
benchmark-ch002-stream-sparse:
	bash scripts/benchmark-ch002-stream-sparse.sh

.PHONY: benchmark-ch002-hattrie
benchmark-ch002-hattrie:
	bash scripts/benchmark-ch002-hattrie.sh

.PHONY: benchmark-ch002-hattrie-materialized benchmark-ch002-hattrie-stream
benchmark-ch002-hattrie-materialized:
	bash scripts/benchmark-ch002-hattrie-materialized.sh

benchmark-ch002-hattrie-stream:
	bash scripts/benchmark-ch002-hattrie-stream.sh

.PHONY: verify-ch002-docs
verify-ch002-docs:
	bash scripts/verify-ch002-docs.sh

.PHONY: review-ch002
review-ch002:
	bash scripts/review-ch002.sh

.PHONY: review-ch002-code
review-ch002-code:
	bash scripts/review-ch002-code.sh

.PHONY: commit-ch002 push-ch002
commit-ch002:
	bash scripts/commit-ch002.sh

push-ch002:
	bash scripts/push-ch002.sh

.PHONY: commit-engine-idea-catalog push-engine-idea-catalog
commit-engine-idea-catalog:
	bash scripts/commit-engine-idea-catalog.sh

push-engine-idea-catalog:
	bash scripts/push-engine-idea-catalog.sh
.PHONY: test-ch040-arg-extreme
test-ch040-arg-extreme:
	bash ./scripts/test-ch040-arg-extreme.sh

.PHONY: benchmark-ch040-arg-extreme
benchmark-ch040-arg-extreme:
	bash ./scripts/benchmark-ch040-arg-extreme.sh

.PHONY: format-ch040-arg-extreme
format-ch040-arg-extreme:
	bash ./scripts/format-ch040-arg-extreme.sh

.PHONY: test-ch040-sql-package
test-ch040-sql-package:
	bash ./scripts/test-ch040-sql-package.sh

.PHONY: test-race-ch040-arg-extreme
test-race-ch040-arg-extreme:
	bash ./scripts/test-race-ch040-arg-extreme.sh

.PHONY: vet-ch040-arg-extreme
vet-ch040-arg-extreme:
	bash ./scripts/vet-ch040-arg-extreme.sh
.PHONY: verify-ch040-docs
verify-ch040-docs:
	@bash ./scripts/verify-ch040-docs.sh
.PHONY: review-ch040-arg-extreme
review-ch040-arg-extreme:
	@bash ./scripts/review-ch040-arg-extreme.sh
.PHONY: commit-ch040-arg-extreme
commit-ch040-arg-extreme:
	@bash ./scripts/commit-ch040-arg-extreme.sh
.PHONY: push-ch040-arg-extreme
push-ch040-arg-extreme:
	@bash ./scripts/push-ch040-arg-extreme.sh
.PHONY: benchmark-tt016-disk-reserve
benchmark-tt016-disk-reserve:
	@bash ./scripts/benchmark-tt016-disk-reserve.sh
.PHONY: test-tt016-disk-reserve
test-tt016-disk-reserve:
	@bash ./scripts/test-tt016-disk-reserve.sh
.PHONY: test-tt016-cli-config
test-tt016-cli-config:
	@bash ./scripts/test-tt016-cli-config.sh
.PHONY: format-tt016-disk-reserve
format-tt016-disk-reserve:
	@bash ./scripts/format-tt016-disk-reserve.sh

.PHONY: verify-tt016-docs
verify-tt016-docs:
	@bash ./scripts/verify-tt016-docs.sh

.PHONY: test-race-tt016-disk-reserve
test-race-tt016-disk-reserve:
	@bash ./scripts/test-race-tt016-disk-reserve.sh

.PHONY: vet-tt016-disk-reserve
vet-tt016-disk-reserve:
	@bash ./scripts/vet-tt016-disk-reserve.sh

.PHONY: review-tt016-disk-reserve
review-tt016-disk-reserve:
	@bash ./scripts/review-tt016-disk-reserve.sh

.PHONY: commit-tt016-disk-reserve
commit-tt016-disk-reserve:
	@bash ./scripts/commit-tt016-disk-reserve.sh

.PHONY: push-tt016-disk-reserve
push-tt016-disk-reserve:
	@bash ./scripts/push-tt016-disk-reserve.sh

.PHONY: test-tt044-migration-preview
test-tt044-migration-preview:
	@bash ./scripts/test-tt044-migration-preview.sh

.PHONY: format-tt044-migration-preview
format-tt044-migration-preview:
	@bash ./scripts/format-tt044-migration-preview.sh

.PHONY: benchmark-tt044-migration-preview
benchmark-tt044-migration-preview:
	@bash ./scripts/benchmark-tt044-migration-preview.sh

.PHONY: verify-tt044-docs
verify-tt044-docs:
	@bash ./scripts/verify-tt044-docs.sh

.PHONY: test-race-tt044-migration-preview
test-race-tt044-migration-preview:
	@bash ./scripts/test-race-tt044-migration-preview.sh

.PHONY: vet-tt044-migration-preview
vet-tt044-migration-preview:
	@bash ./scripts/vet-tt044-migration-preview.sh

.PHONY: review-tt044-migration-preview
review-tt044-migration-preview:
	@bash ./scripts/review-tt044-migration-preview.sh

.PHONY: commit-tt044-migration-preview
commit-tt044-migration-preview:
	@bash ./scripts/commit-tt044-migration-preview.sh

.PHONY: push-tt044-migration-preview
push-tt044-migration-preview:
	@bash ./scripts/push-tt044-migration-preview.sh

.PHONY: test-mz041-refresh-freshness
test-mz041-refresh-freshness:
	@bash ./scripts/test-mz041-refresh-freshness.sh

.PHONY: format-mz041-refresh-freshness
format-mz041-refresh-freshness:
	@bash ./scripts/format-mz041-refresh-freshness.sh

.PHONY: benchmark-mz041-refresh-freshness
benchmark-mz041-refresh-freshness:
	@bash ./scripts/benchmark-mz041-refresh-freshness.sh

.PHONY: verify-mz041-docs
verify-mz041-docs:
	@bash ./scripts/verify-mz041-docs.sh

.PHONY: test-race-mz041-refresh-freshness
test-race-mz041-refresh-freshness:
	@bash ./scripts/test-race-mz041-refresh-freshness.sh

.PHONY: vet-mz041-refresh-freshness
vet-mz041-refresh-freshness:
	@bash ./scripts/vet-mz041-refresh-freshness.sh

.PHONY: review-mz041-refresh-freshness
review-mz041-refresh-freshness:
	@bash ./scripts/review-mz041-refresh-freshness.sh

.PHONY: commit-mz041-refresh-freshness
commit-mz041-refresh-freshness:
	@bash ./scripts/commit-mz041-refresh-freshness.sh

.PHONY: push-mz041-refresh-freshness
push-mz041-refresh-freshness:
	@bash ./scripts/push-mz041-refresh-freshness.sh

.PHONY: test-tt017
test-tt017:
	@bash ./scripts/test-tt017.sh

.PHONY: format-tt017
format-tt017:
	@bash ./scripts/format-tt017.sh

.PHONY: benchmark-tt017
benchmark-tt017:
	@bash ./scripts/benchmark-tt017.sh

.PHONY: test-race-tt017
test-race-tt017:
	@bash ./scripts/test-race-tt017.sh

.PHONY: vet-tt017
vet-tt017:
	@bash ./scripts/vet-tt017.sh

.PHONY: verify-tt017-docs
verify-tt017-docs:
	@bash ./scripts/verify-tt017-docs.sh

.PHONY: review-tt017
review-tt017:
	@bash ./scripts/review-tt017.sh

.PHONY: commit-tt017
commit-tt017:
	@bash ./scripts/commit-tt017.sh

.PHONY: push-tt017
push-tt017:
	@bash ./scripts/push-tt017.sh

.PHONY: test-mz042-dependency-graph
test-mz042-dependency-graph:
	@bash ./scripts/test-mz042-dependency-graph.sh

.PHONY: format-mz042-dependency-graph
format-mz042-dependency-graph:
	@bash ./scripts/format-mz042-dependency-graph.sh

.PHONY: benchmark-mz042-dependency-graph
benchmark-mz042-dependency-graph:
	@bash ./scripts/benchmark-mz042-dependency-graph.sh

.PHONY: benchmark-mz042-baseline
benchmark-mz042-baseline:
	@bash ./scripts/benchmark-mz042-baseline.sh

.PHONY: test-race-mz042-dependency-graph
test-race-mz042-dependency-graph:
	@bash ./scripts/test-race-mz042-dependency-graph.sh

.PHONY: vet-mz042-dependency-graph
vet-mz042-dependency-graph:
	@bash ./scripts/vet-mz042-dependency-graph.sh

.PHONY: verify-mz042-docs
verify-mz042-docs:
	@bash ./scripts/verify-mz042-docs.sh

.PHONY: review-mz042-dependency-graph
review-mz042-dependency-graph:
	@bash ./scripts/review-mz042-dependency-graph.sh

.PHONY: commit-mz042-dependency-graph
commit-mz042-dependency-graph:
	@bash ./scripts/commit-mz042-dependency-graph.sh

.PHONY: push-mz042-dependency-graph
push-mz042-dependency-graph:
	@bash ./scripts/push-mz042-dependency-graph.sh
.PHONY: test-tt050-sql-planner-statistics
test-tt050-sql-planner-statistics:
	bash scripts/test-tt050-sql-planner-statistics.sh

.PHONY: format-tt050-sql-planner-statistics
format-tt050-sql-planner-statistics:
	bash scripts/format-tt050-sql-planner-statistics.sh

.PHONY: benchmark-tt050-sql-planner-statistics
benchmark-tt050-sql-planner-statistics:
	bash scripts/benchmark-tt050-sql-planner-statistics.sh

.PHONY: test-race-tt050-sql-planner-statistics
test-race-tt050-sql-planner-statistics:
	bash scripts/test-race-tt050-sql-planner-statistics.sh

.PHONY: verify-tt050-sql-planner-statistics-docs
verify-tt050-sql-planner-statistics-docs:
	bash scripts/verify-tt050-sql-planner-statistics-docs.sh

.PHONY: review-tt050-sql-planner-statistics
review-tt050-sql-planner-statistics:
	bash scripts/review-tt050-sql-planner-statistics.sh

.PHONY: commit-tt050-sql-planner-statistics
commit-tt050-sql-planner-statistics:
	bash scripts/commit-tt050-sql-planner-statistics.sh

.PHONY: push-tt050-sql-planner-statistics
.PHONY: test-ch049-external-dictionary
test-ch049-external-dictionary:
	bash scripts/test-ch049-external-dictionary.sh

.PHONY: test-ch032-query-profiler
test-ch032-query-profiler:
	bash scripts/test-ch032-query-profiler.sh

.PHONY: benchmark-ch032-query-profiler
benchmark-ch032-query-profiler:
	bash scripts/benchmark-ch032-query-profiler.sh

.PHONY: format-ch032-query-profiler
format-ch032-query-profiler:
	bash scripts/format-ch032-query-profiler.sh

.PHONY: test-race-ch032-query-profiler
test-race-ch032-query-profiler:
	bash scripts/test-race-ch032-query-profiler.sh

.PHONY: verify-ch032-query-profiler-docs
verify-ch032-query-profiler-docs:
	bash scripts/verify-ch032-query-profiler-docs.sh

.PHONY: review-ch032-query-profiler
review-ch032-query-profiler:
	bash scripts/review-ch032-query-profiler.sh

.PHONY: commit-ch032-query-profiler
commit-ch032-query-profiler:
	bash scripts/commit-ch032-query-profiler.sh

.PHONY: push-ch032-query-profiler
push-ch032-query-profiler:
	bash scripts/push-ch032-query-profiler.sh

.PHONY: test-ch050-named-settings
test-ch050-named-settings:
	bash scripts/test-ch050-named-settings.sh

.PHONY: benchmark-ch050-named-settings
benchmark-ch050-named-settings:
	bash scripts/benchmark-ch050-named-settings.sh

.PHONY: format-ch050-named-settings
format-ch050-named-settings:
	bash scripts/format-ch050-named-settings.sh

.PHONY: test-race-ch050-named-settings
test-race-ch050-named-settings:
	bash scripts/test-race-ch050-named-settings.sh

.PHONY: verify-ch050-named-settings-docs
verify-ch050-named-settings-docs:
	bash scripts/verify-ch050-named-settings-docs.sh

.PHONY: review-ch050-named-settings
review-ch050-named-settings:
	bash scripts/review-ch050-named-settings.sh

.PHONY: commit-ch050-named-settings
commit-ch050-named-settings:
	bash scripts/commit-ch050-named-settings.sh

.PHONY: push-ch050-named-settings
push-ch050-named-settings:
	bash scripts/push-ch050-named-settings.sh

.PHONY: inspect-ch029-query-contracts
.PHONY: format-ch049-external-dictionary
format-ch049-external-dictionary:
	bash scripts/format-ch049-external-dictionary.sh

.PHONY: benchmark-ch049-external-dictionary
benchmark-ch049-external-dictionary:
	bash scripts/benchmark-ch049-external-dictionary.sh

.PHONY: test-race-ch049-external-dictionary
test-race-ch049-external-dictionary:
	bash scripts/test-race-ch049-external-dictionary.sh

.PHONY: verify-ch049-external-dictionary-docs
verify-ch049-external-dictionary-docs:
	bash scripts/verify-ch049-external-dictionary-docs.sh

.PHONY: review-ch049-external-dictionary
review-ch049-external-dictionary:
	bash scripts/review-ch049-external-dictionary.sh

.PHONY: commit-ch049-external-dictionary
commit-ch049-external-dictionary:
	bash scripts/commit-ch049-external-dictionary.sh

.PHONY: push-ch049-external-dictionary
push-ch049-external-dictionary:
	bash scripts/push-ch049-external-dictionary.sh

push-tt050-sql-planner-statistics:
	bash scripts/push-tt050-sql-planner-statistics.sh
.PHONY: inspect-query-frontier-contracts
inspect-query-frontier-contracts:
	bash scripts/inspect-query-frontier-contracts.sh
.PHONY: benchmark-mz007-frontier-rejection
benchmark-mz007-frontier-rejection:
	bash scripts/benchmark-mz007-frontier-rejection.sh
.PHONY: test-mz007-frontier-rejection
test-mz007-frontier-rejection:
	bash scripts/test-mz007-frontier-rejection.sh
.PHONY: format-mz007-frontier-rejection
format-mz007-frontier-rejection:
	bash scripts/format-mz007-frontier-rejection.sh
.PHONY: inspect-frontier-api
inspect-frontier-api:
	bash scripts/inspect-frontier-api.sh
.PHONY: test-race-mz007-frontier-rejection
test-race-mz007-frontier-rejection:
	bash scripts/test-race-mz007-frontier-rejection.sh
.PHONY: inspect-adopted-ledger
inspect-adopted-ledger:
	bash scripts/inspect-adopted-ledger.sh
.PHONY: verify-mz007-docs
verify-mz007-docs:
	bash scripts/verify-mz007-docs.sh
.PHONY: inspect-api-diff

review-mz007-frontier-rejection:
	bash scripts/review-mz007-frontier-rejection.sh

commit-mz007-frontier-rejection:
	bash scripts/commit-mz007-frontier-rejection.sh

push-mz007-frontier-rejection:
	bash scripts/push-mz007-frontier-rejection.sh

benchmark-mz008-asof:
	bash scripts/benchmark-mz008-asof.sh


test-mz009-temporal-validity:
	bash scripts/test-mz009-temporal-validity.sh

test-race-mz009-temporal-validity:
	bash scripts/test-race-mz009-temporal-validity.sh

benchmark-mz009-temporal-validity:
	bash scripts/benchmark-mz009-temporal-validity.sh

format-mz009-temporal-validity:
	bash scripts/format-mz009-temporal-validity.sh

test-mz009-broad:
	bash scripts/test-mz009-broad.sh

verify-mz009-docs:
	bash scripts/verify-mz009-docs.sh

review-mz009-temporal-validity:
	bash scripts/review-mz009-temporal-validity.sh

commit-mz009-temporal-validity:
	bash scripts/commit-mz009-temporal-validity.sh

push-mz009-temporal-validity:
	bash scripts/push-mz009-temporal-validity.sh

test-mz008-asof:
	bash scripts/test-mz008-asof.sh

format-mz008-asof:
	bash scripts/format-mz008-asof.sh

test-race-mz008-asof:
	bash scripts/test-race-mz008-asof.sh

test-mz008-broad:
	bash scripts/test-mz008-broad.sh

verify-mz008-docs:
	bash scripts/verify-mz008-docs.sh

review-mz008-asof:
	bash scripts/review-mz008-asof.sh

commit-mz008-asof:
	bash scripts/commit-mz008-asof.sh

push-mz008-asof:
	bash scripts/push-mz008-asof.sh
test-mz010-journal-subscription:
	bash scripts/test-mz010-journal-subscription.sh
format-mz010-journal-subscription:
	bash scripts/format-mz010-journal-subscription.sh
test-race-mz010-journal-subscription:
	bash scripts/test-race-mz010-journal-subscription.sh

test-mz010-broad:
	bash scripts/test-mz010-broad.sh
benchmark-mz010-journal-subscription:
	bash scripts/benchmark-mz010-journal-subscription.sh
test-tt040-space-changefeed:
	sh scripts/test-tt040-space-changefeed.sh
format-tt040-space-changefeed:
	sh scripts/format-tt040-space-changefeed.sh
test-race-tt040-space-changefeed:
	sh scripts/test-race-tt040-space-changefeed.sh
benchmark-tt040-space-changefeed:
	sh scripts/benchmark-tt040-space-changefeed.sh
vet-tt040-space-changefeed:
	sh scripts/vet-tt040-space-changefeed.sh
verify-tt040-docs:
	sh scripts/verify-tt040-docs.sh
review-tt040-space-changefeed:
	sh scripts/review-tt040-space-changefeed.sh
commit-tt040-space-changefeed:
	sh scripts/commit-tt040-space-changefeed.sh
push-tt040-space-changefeed:
	sh scripts/push-tt040-space-changefeed.sh
status-mz010:
	bash scripts/status-mz010.sh
verify-mz010-docs:
	bash scripts/verify-mz010-docs.sh
review-mz010:
	bash scripts/review-mz010.sh
commit-mz010:
	bash scripts/commit-mz010.sh
push-mz010:
	bash scripts/push-mz010.sh
benchmark-mz011-sink:
	bash scripts/benchmark-mz011-sink.sh
test-mz011-sink:
	bash scripts/test-mz011-sink.sh
format-mz011-sink:
	bash scripts/format-mz011-sink.sh
test-race-mz011-sink:
	bash scripts/test-race-mz011-sink.sh
test-mz011-broad:
	bash scripts/test-mz011-broad.sh
verify-mz011-docs:
	bash scripts/verify-mz011-docs.sh
review-mz011:
	bash scripts/review-mz011.sh
status-mz011:
	bash scripts/status-mz011.sh
commit-mz011:
	bash scripts/commit-mz011.sh
push-mz011:
	bash scripts/push-mz011.sh
benchmark-mz012-sink:
	bash scripts/benchmark-mz012-sink.sh
test-mz012-sink:
	bash scripts/test-mz012-sink.sh
format-mz012-sink:
	bash scripts/format-mz012-sink.sh
test-race-mz012-sink:
	bash scripts/test-race-mz012-sink.sh
test-mz012-broad:
	bash scripts/test-mz012-broad.sh
verify-mz012-docs:
	bash scripts/verify-mz012-docs.sh
review-mz012:
	bash scripts/review-mz012.sh
status-mz012:
	bash scripts/status-mz012.sh
commit-mz012:
	bash scripts/commit-mz012.sh
push-mz012:
	bash scripts/push-mz012.sh
benchmark-mz013-source:
	bash scripts/benchmark-mz013-source.sh
test-mz013-source:
	bash scripts/test-mz013-source.sh
format-mz013-source:
	bash scripts/format-mz013-source.sh
test-race-mz013-source:
	bash scripts/test-race-mz013-source.sh
test-mz013-broad:
	bash scripts/test-mz013-broad.sh
verify-mz013-docs:
	bash scripts/verify-mz013-docs.sh
review-mz013:
	bash scripts/review-mz013.sh
status-mz013:
	bash scripts/status-mz013.sh
commit-mz013:
	bash scripts/commit-mz013.sh
push-mz013:
	bash scripts/push-mz013.sh
benchmark-mz014-upsert:
	bash scripts/benchmark-mz014-upsert.sh
test-mz014-upsert:
	bash scripts/test-mz014-upsert.sh
format-mz014-upsert:
	bash scripts/format-mz014-upsert.sh
test-race-mz014-upsert:
	bash scripts/test-race-mz014-upsert.sh
test-mz014-broad:
	bash scripts/test-mz014-broad.sh
verify-mz014-docs:
	bash scripts/verify-mz014-docs.sh
review-mz014:
	bash scripts/review-mz014.sh
status-mz014:
	bash scripts/status-mz014.sh
commit-mz014:
	bash scripts/commit-mz014.sh
push-mz014:
	bash scripts/push-mz014.sh

benchmark-mz015-cdc:
	bash scripts/benchmark-mz015-cdc.sh
format-mz015-cdc:
	bash scripts/format-mz015-cdc.sh
test-mz015-cdc:
	bash scripts/test-mz015-cdc.sh
test-race-mz015-cdc:
	bash scripts/test-race-mz015-cdc.sh
test-mz015-broad:
	bash scripts/test-mz015-broad.sh
verify-mz015-docs:
	bash scripts/verify-mz015-docs.sh
review-mz015:
	bash scripts/review-mz015.sh
status-mz015:
	bash scripts/status-mz015.sh
commit-mz015:
	bash scripts/commit-mz015.sh
push-mz015:
	bash scripts/push-mz015.sh

benchmark-mz017-restore-workers:
	MZ017_RESTORE_KEYS='$(MZ017_RESTORE_KEYS)' MZ017_RESTORE_PARTITIONS='$(MZ017_RESTORE_PARTITIONS)' MZ017_RESTORE_CPUS='$(MZ017_RESTORE_CPUS)' BENCHTIME='$(BENCHTIME)' COUNT='3' BENCHMARK_ARTIFACT_DIR='$(BENCHMARK_ARTIFACT_DIR)' bash scripts/benchmark-mz017-restore-workers.sh

test-mz017-restore-workers:
	bash scripts/test-mz017-restore-workers.sh

format-mz017-restore-workers:
	bash scripts/format-mz017-restore-workers.sh

test-race-mz017-restore-workers:
	bash scripts/test-race-mz017-restore-workers.sh

test-mz017-broad:
	bash scripts/test-mz017-broad.sh

verify-mz017-docs:
	bash scripts/verify-mz017-docs.sh

review-mz017:
	bash scripts/review-mz017.sh

status-mz017:
	bash scripts/status-mz017.sh

commit-mz017:
	bash scripts/commit-mz017.sh

push-mz017:
	bash scripts/push-mz017.sh

.PHONY: benchmark-mz018-compute-pool
benchmark-mz018-compute-pool:
	bash scripts/benchmark-mz018-compute-pool.sh

.PHONY: test-mz018-compute-pool
test-mz018-compute-pool:
	bash scripts/test-mz018-compute-pool.sh

.PHONY: format-mz018-compute-pool
format-mz018-compute-pool:
	bash scripts/format-mz018-compute-pool.sh

.PHONY: test-race-mz018-compute-pool
test-race-mz018-compute-pool:
	bash scripts/test-race-mz018-compute-pool.sh

.PHONY: test-mz018-broad
test-mz018-broad:
	bash scripts/test-mz018-broad.sh

.PHONY: verify-mz018-compute-pool-docs
verify-mz018-compute-pool-docs:
	bash scripts/verify-mz018-compute-pool-docs.sh

.PHONY: review-mz018-compute-pool
review-mz018-compute-pool:
	bash scripts/review-mz018-compute-pool.sh

.PHONY: status-mz018-compute-pool
status-mz018-compute-pool:
	bash scripts/status-mz018-compute-pool.sh

.PHONY: commit-mz018-compute-pool
commit-mz018-compute-pool:
	bash scripts/commit-mz018-compute-pool.sh

.PHONY: push-mz018-compute-pool
push-mz018-compute-pool:
	bash scripts/push-mz018-compute-pool.sh

.PHONY: benchmark-mz019-resource-pools
benchmark-mz019-resource-pools:
	bash scripts/benchmark-mz019-resource-pools.sh

.PHONY: format-mz019-resource-pools
format-mz019-resource-pools:
	bash scripts/format-mz019-resource-pools.sh

.PHONY: test-mz019-resource-pools
test-mz019-resource-pools:
	bash scripts/test-mz019-resource-pools.sh

.PHONY: test-race-mz019-resource-pools
test-race-mz019-resource-pools:
	bash scripts/test-race-mz019-resource-pools.sh

.PHONY: test-mz019-broad
test-mz019-broad:
	bash scripts/test-mz019-broad.sh

.PHONY: verify-mz019-resource-pool-docs
verify-mz019-resource-pool-docs:
	bash scripts/verify-mz019-resource-pool-docs.sh

.PHONY: review-mz019-resource-pools
review-mz019-resource-pools:
	bash scripts/review-mz019-resource-pools.sh

.PHONY: status-mz019-resource-pools
status-mz019-resource-pools:
	bash scripts/status-mz019-resource-pools.sh

.PHONY: commit-mz019-resource-pools
commit-mz019-resource-pools:
	bash scripts/commit-mz019-resource-pools.sh

.PHONY: push-mz019-resource-pools
push-mz019-resource-pools:
	bash scripts/push-mz019-resource-pools.sh

.PHONY: test-mz022-index-readiness
test-mz022-index-readiness:
	bash scripts/test-mz022-index-readiness.sh

.PHONY: benchmark-mz022-index-readiness
benchmark-mz022-index-readiness:
	bash scripts/benchmark-mz022-index-readiness.sh

.PHONY: format-mz022-index-readiness
format-mz022-index-readiness:
	bash scripts/format-mz022-index-readiness.sh

.PHONY: test-race-mz022-index-readiness
test-race-mz022-index-readiness:
	bash scripts/test-race-mz022-index-readiness.sh

.PHONY: test-mz022-broad
test-mz022-broad:
	bash scripts/test-mz022-broad.sh

.PHONY: verify-mz022-index-readiness-docs
verify-mz022-index-readiness-docs:
	bash scripts/verify-mz022-index-readiness-docs.sh

.PHONY: review-mz022-index-readiness
review-mz022-index-readiness:
	bash scripts/review-mz022-index-readiness.sh

.PHONY: status-mz022-index-readiness
status-mz022-index-readiness:
	bash scripts/status-mz022-index-readiness.sh

.PHONY: commit-mz022-index-readiness
commit-mz022-index-readiness:
	bash scripts/commit-mz022-index-readiness.sh

.PHONY: push-mz022-index-readiness
push-mz022-index-readiness:
	bash scripts/push-mz022-index-readiness.sh

.PHONY: test-expiration-deadline-cleaner
test-expiration-deadline-cleaner:
	bash scripts/test-expiration-deadline-cleaner.sh

.PHONY: benchmark-expiration-deadline-cleaner
benchmark-expiration-deadline-cleaner:
	bash scripts/benchmark-expiration-deadline-cleaner.sh

.PHONY: format-expiration-deadline-cleaner
format-expiration-deadline-cleaner:
	bash scripts/format-expiration-deadline-cleaner.sh

.PHONY: test-race-expiration-deadline-cleaner
test-race-expiration-deadline-cleaner:
	bash scripts/test-race-expiration-deadline-cleaner.sh

.PHONY: test-expiration-deadline-cleaner-broad
test-expiration-deadline-cleaner-broad:
	bash scripts/test-expiration-deadline-cleaner-broad.sh

.PHONY: vet-expiration-deadline-cleaner
vet-expiration-deadline-cleaner:
	bash scripts/vet-expiration-deadline-cleaner.sh

.PHONY: verify-expiration-deadline-cleaner
verify-expiration-deadline-cleaner:
	bash scripts/verify-expiration-deadline-cleaner.sh

.PHONY: review-expiration-deadline-cleaner
review-expiration-deadline-cleaner:
	bash scripts/review-expiration-deadline-cleaner.sh

.PHONY: benchmark-selective-backup
benchmark-selective-backup:
	bash scripts/benchmark-selective-backup.sh

.PHONY: test-selective-backup
test-selective-backup:
	bash scripts/test-selective-backup.sh

.PHONY: format-selective-backup
format-selective-backup:
	bash scripts/format-selective-backup.sh

.PHONY: test-race-selective-backup
test-race-selective-backup:
	bash scripts/test-race-selective-backup.sh

.PHONY: test-selective-backup-broad
test-selective-backup-broad:
	bash scripts/test-selective-backup-broad.sh

.PHONY: vet-selective-backup
vet-selective-backup:
	bash scripts/vet-selective-backup.sh

.PHONY: verify-selective-backup
verify-selective-backup:
	bash scripts/verify-selective-backup.sh

.PHONY: review-selective-backup
review-selective-backup:
	bash scripts/review-selective-backup.sh

.PHONY: commit-selective-backup
commit-selective-backup:
	bash scripts/commit-selective-backup.sh

.PHONY: push-selective-backup
push-selective-backup:
	bash scripts/push-selective-backup.sh

.PHONY: test-restore-resume
test-restore-resume:
	bash scripts/test-restore-resume.sh

.PHONY: format-restore-resume
format-restore-resume:
	bash scripts/format-restore-resume.sh

.PHONY: benchmark-restore-resume
benchmark-restore-resume:
	bash scripts/benchmark-restore-resume.sh

.PHONY: test-restore-resume-cli
test-restore-resume-cli:
	bash scripts/test-restore-resume-cli.sh

.PHONY: test-race-restore-resume
test-race-restore-resume:
	bash scripts/test-race-restore-resume.sh

.PHONY: test-restore-resume-broad
test-restore-resume-broad:
	bash scripts/test-restore-resume-broad.sh

.PHONY: vet-restore-resume
vet-restore-resume:
	bash scripts/vet-restore-resume.sh

.PHONY: review-restore-resume
review-restore-resume:
	bash scripts/review-restore-resume.sh

.PHONY: verify-restore-resume
verify-restore-resume:
	bash scripts/verify-restore-resume.sh

.PHONY: commit-restore-resume
commit-restore-resume:
	bash scripts/commit-restore-resume.sh

.PHONY: push-restore-resume
push-restore-resume:
	bash scripts/push-restore-resume.sh

.PHONY: commit-expiration-deadline-cleaner
commit-expiration-deadline-cleaner:
	bash scripts/commit-expiration-deadline-cleaner.sh

.PHONY: push-expiration-deadline-cleaner
push-expiration-deadline-cleaner:
	bash scripts/push-expiration-deadline-cleaner.sh

.PHONY: commit-expiration-deadline-cleaner-push-fix
commit-expiration-deadline-cleaner-push-fix:
	bash scripts/commit-expiration-deadline-cleaner-push-fix.sh
test-tt032-multiplexing:
	sh scripts/test-tt032-multiplexing.sh
benchmark-tt032-multiplexing:
	sh scripts/benchmark-tt032-multiplexing.sh
format-tt032-multiplexing:
	sh scripts/format-tt032-multiplexing.sh
test-race-tt032-multiplexing:
	sh scripts/test-race-tt032-multiplexing.sh

vet-tt032-multiplexing:
	sh scripts/vet-tt032-multiplexing.sh
test-tt032-package:
	sh scripts/test-tt032-package.sh
verify-tt032-docs:
	sh scripts/verify-tt032-docs.sh
review-tt032-multiplexing:
	sh scripts/review-tt032-multiplexing.sh
commit-tt032-multiplexing:
	sh scripts/commit-tt032-multiplexing.sh

push-tt032-multiplexing:
	sh scripts/push-tt032-multiplexing.sh

.PHONY: test-tt043-maintenance-read-only
test-tt043-maintenance-read-only:
	sh scripts/test-tt043-maintenance-read-only.sh

.PHONY: format-tt043-maintenance-read-only
format-tt043-maintenance-read-only:
	sh scripts/format-tt043-maintenance-read-only.sh

.PHONY: benchmark-tt043-maintenance-read-only
benchmark-tt043-maintenance-read-only:
	sh scripts/benchmark-tt043-maintenance-read-only.sh

.PHONY: verify-tt043-docs
verify-tt043-docs:
	sh scripts/verify-tt043-docs.sh

.PHONY: test-tt043-package
test-tt043-package:
	sh scripts/test-tt043-package.sh

.PHONY: test-race-tt043-maintenance-read-only
test-race-tt043-maintenance-read-only:
	sh scripts/test-race-tt043-maintenance-read-only.sh

.PHONY: vet-tt043-maintenance-read-only
vet-tt043-maintenance-read-only:
	sh scripts/vet-tt043-maintenance-read-only.sh

.PHONY: review-tt043-maintenance-read-only
review-tt043-maintenance-read-only:
	sh scripts/review-tt043-maintenance-read-only.sh

.PHONY: commit-tt043-maintenance-read-only
commit-tt043-maintenance-read-only:
	sh scripts/commit-tt043-maintenance-read-only.sh

.PHONY: push-tt043-maintenance-read-only
push-tt043-maintenance-read-only:
	sh scripts/push-tt043-maintenance-read-only.sh

.PHONY: benchmark-tt046-memory-accounting
benchmark-tt046-memory-accounting:
	sh scripts/benchmark-tt046-memory-accounting.sh

.PHONY: test-tt046-memory-accounting
test-tt046-memory-accounting:
	sh scripts/test-tt046-memory-accounting.sh

.PHONY: format-tt046-memory-accounting
format-tt046-memory-accounting:
	sh scripts/format-tt046-memory-accounting.sh

.PHONY: verify-tt046-docs
verify-tt046-docs:
	sh scripts/verify-tt046-docs.sh

.PHONY: race-tt046-memory-accounting
race-tt046-memory-accounting:
	sh scripts/race-tt046-memory-accounting.sh

.PHONY: vet-tt046-memory-accounting
vet-tt046-memory-accounting:
	sh scripts/vet-tt046-memory-accounting.sh

.PHONY: review-tt046-memory-accounting
review-tt046-memory-accounting:
	sh scripts/review-tt046-memory-accounting.sh

.PHONY: commit-tt046-memory-accounting
commit-tt046-memory-accounting:
	sh scripts/commit-tt046-memory-accounting.sh

.PHONY: push-tt046-memory-accounting
push-tt046-memory-accounting:
	sh scripts/push-tt046-memory-accounting.sh

.PHONY: amend-tt046-memory-accounting
amend-tt046-memory-accounting:
	sh scripts/amend-tt046-memory-accounting.sh

.PHONY: benchmark-ch027-scheduler-observability
benchmark-ch027-scheduler-observability:
	sh scripts/benchmark-ch027-scheduler-observability.sh

.PHONY: test-ch027-scheduler-observability
test-ch027-scheduler-observability:
	sh scripts/test-ch027-scheduler-observability.sh

.PHONY: format-ch027-scheduler-observability
format-ch027-scheduler-observability:
	sh scripts/format-ch027-scheduler-observability.sh

.PHONY: verify-ch027-docs
verify-ch027-docs:
	sh scripts/verify-ch027-docs.sh

.PHONY: race-ch027-scheduler-observability
race-ch027-scheduler-observability:
	sh scripts/race-ch027-scheduler-observability.sh

.PHONY: vet-ch027-scheduler-observability
vet-ch027-scheduler-observability:
	sh scripts/vet-ch027-scheduler-observability.sh

.PHONY: review-ch027-scheduler-observability
review-ch027-scheduler-observability:
	sh scripts/review-ch027-scheduler-observability.sh

.PHONY: commit-ch027-scheduler-observability
commit-ch027-scheduler-observability:
	sh scripts/commit-ch027-scheduler-observability.sh

.PHONY: push-ch027-scheduler-observability
push-ch027-scheduler-observability:
	sh scripts/push-ch027-scheduler-observability.sh
.PHONY: test-ch028-max-threads
test-ch028-max-threads:
	sh scripts/test-ch028-max-threads.sh

.PHONY: benchmark-ch028-max-threads
benchmark-ch028-max-threads:
	sh scripts/benchmark-ch028-max-threads.sh
.PHONY: format-ch028-max-threads
format-ch028-max-threads:
	sh scripts/format-ch028-max-threads.sh
.PHONY: race-ch028-max-threads
race-ch028-max-threads:
	sh scripts/race-ch028-max-threads.sh

.PHONY: vet-ch028-max-threads
vet-ch028-max-threads:
	sh scripts/vet-ch028-max-threads.sh
.PHONY: verify-ch028-docs
verify-ch028-docs:
	sh scripts/verify-ch028-docs.sh

.PHONY: review-ch028-max-threads
review-ch028-max-threads:
	sh scripts/review-ch028-max-threads.sh

.PHONY: commit-ch028-max-threads
commit-ch028-max-threads:
	sh scripts/commit-ch028-max-threads.sh

.PHONY: push-ch028-max-threads
push-ch028-max-threads:
	sh scripts/push-ch028-max-threads.sh
.PHONY: test-ch029-sql-quotas
test-ch029-sql-quotas:
	sh scripts/test-ch029-sql-quotas.sh

.PHONY: benchmark-ch029-sql-quotas
benchmark-ch029-sql-quotas:
	sh scripts/benchmark-ch029-sql-quotas.sh
.PHONY: format-ch029-sql-quotas
format-ch029-sql-quotas:
	sh scripts/format-ch029-sql-quotas.sh

.PHONY: race-ch029-sql-quotas
race-ch029-sql-quotas:
	sh scripts/race-ch029-sql-quotas.sh

.PHONY: vet-ch029-sql-quotas
vet-ch029-sql-quotas:
	sh scripts/vet-ch029-sql-quotas.sh
.PHONY: verify-ch029-docs
verify-ch029-docs:
	sh scripts/verify-ch029-docs.sh
.PHONY: review-ch029-sql-quotas
review-ch029-sql-quotas:
	sh scripts/review-ch029-sql-quotas.sh
.PHONY: commit-ch029-sql-quotas
commit-ch029-sql-quotas:
	sh scripts/commit-ch029-sql-quotas.sh

.PHONY: push-ch029-sql-quotas
push-ch029-sql-quotas:
	sh scripts/push-ch029-sql-quotas.sh
test-tg42-key-watchers:
	sh scripts/test-tg42-key-watchers.sh

benchmark-tg42-key-watchers:
	sh scripts/benchmark-tg42-key-watchers.sh

format-tg42-key-watchers:
	sh scripts/format-tg42-key-watchers.sh

test-tg42-package:
	sh scripts/test-tg42-package.sh

race-tg42-key-watchers:
	sh scripts/race-tg42-key-watchers.sh

vet-tg42-key-watchers:
	sh scripts/vet-tg42-key-watchers.sh

review-tg42-key-watchers:
	sh scripts/review-tg42-key-watchers.sh

commit-tg42-key-watchers:
	sh scripts/commit-tg42-key-watchers.sh

push-tg42-key-watchers:
	sh scripts/push-tg42-key-watchers.sh

.PHONY: test-tg42-key-watchers benchmark-tg42-key-watchers format-tg42-key-watchers test-tg42-package race-tg42-key-watchers vet-tg42-key-watchers review-tg42-key-watchers commit-tg42-key-watchers push-tg42-key-watchers

.PHONY: benchmark-journal-replay
benchmark-journal-replay:
	sh scripts/benchmark-journal-replay.sh

.PHONY: test-journal-replay
test-journal-replay:
	sh scripts/test-journal-replay.sh

.PHONY: format-journal-replay
format-journal-replay:
	sh scripts/format-journal-replay.sh

.PHONY: review-journal-replay
review-journal-replay:
	sh scripts/review-journal-replay.sh

.PHONY: commit-journal-replay
commit-journal-replay:
	sh scripts/commit-journal-replay.sh

.PHONY: push-journal-replay
push-journal-replay:
	sh scripts/push-journal-replay.sh


.PHONY: benchmark-visibility-queue
benchmark-visibility-queue:
	sh scripts/benchmark-visibility-queue.sh

.PHONY: test-visibility-queue
test-visibility-queue:
	sh scripts/test-visibility-queue.sh

.PHONY: format-visibility-queue
format-visibility-queue:
	sh scripts/format-visibility-queue.sh

.PHONY: test-visibility-queue-package
test-visibility-queue-package:
	sh scripts/test-visibility-queue-package.sh

.PHONY: race-visibility-queue
race-visibility-queue:
	sh scripts/race-visibility-queue.sh

.PHONY: vet-visibility-queue
vet-visibility-queue:
	sh scripts/vet-visibility-queue.sh

.PHONY: review-visibility-queue
review-visibility-queue:
	sh scripts/review-visibility-queue.sh

.PHONY: commit-visibility-queue
commit-visibility-queue:
	sh scripts/commit-visibility-queue.sh

.PHONY: push-visibility-queue
push-visibility-queue:
	sh scripts/push-visibility-queue.sh

.PHONY: review-visibility-fencing
review-visibility-fencing:
	sh scripts/review-visibility-fencing.sh

.PHONY: commit-visibility-fencing
commit-visibility-fencing:
	sh scripts/commit-visibility-fencing.sh

.PHONY: push-visibility-fencing
push-visibility-fencing:
	sh scripts/push-visibility-fencing.sh



.PHONY: test-connection-pool
test-connection-pool:
	sh scripts/test-connection-pool.sh

.PHONY: benchmark-connection-pool
benchmark-connection-pool:
	sh scripts/benchmark-connection-pool.sh

.PHONY: format-connection-pool
format-connection-pool:
	sh scripts/format-connection-pool.sh

.PHONY: test-connection-pool-package
test-connection-pool-package:
	sh scripts/test-connection-pool-package.sh

.PHONY: race-connection-pool
race-connection-pool:
	sh scripts/race-connection-pool.sh

.PHONY: vet-connection-pool
vet-connection-pool:
	sh scripts/vet-connection-pool.sh

.PHONY: review-connection-pool
review-connection-pool:
	sh scripts/review-connection-pool.sh

.PHONY: commit-connection-pool
commit-connection-pool:
	sh scripts/commit-connection-pool.sh

.PHONY: push-connection-pool
push-connection-pool:
	sh scripts/push-connection-pool.sh
.PHONY: review-replay-rollback commit-replay-rollback push-replay-rollback

review-replay-rollback:
	sh scripts/review-replay-rollback.sh

commit-replay-rollback:
	sh scripts/commit-replay-rollback.sh

push-replay-rollback:
	sh scripts/push-replay-rollback.sh
.PHONY: inspect-open-inspiration-local-clean

inspect-open-inspiration-local-clean:
	sh scripts/inspect-open-inspiration-local-clean.sh

.PHONY: inspect-files

inspect-files:
	sh scripts/inspect-files.sh $(FILES)

.PHONY: search-files

search-files:
	sh scripts/search-files.sh "$(PATTERN)" $(FILES)

.PHONY: inspect-timestamp-ordering

inspect-timestamp-ordering:
	sh scripts/inspect-timestamp-ordering.sh

.PHONY: review-inspection-tools commit-inspection-tools push-inspection-tools

review-inspection-tools:
	sh scripts/review-inspection-tools.sh

commit-inspection-tools:
	sh scripts/commit-inspection-tools.sh

push-inspection-tools:
	sh scripts/push-inspection-tools.sh

.PHONY: test-write-quorum-fastpath benchmark-write-quorum-fastpath

test-write-quorum-fastpath:
	sh scripts/test-write-quorum-fastpath.sh

benchmark-write-quorum-fastpath:
	sh scripts/benchmark-write-quorum-fastpath.sh

.PHONY: format-write-quorum-fastpath race-write-quorum-fastpath vet-write-quorum-fastpath

format-write-quorum-fastpath:
	sh scripts/format-write-quorum-fastpath.sh

race-write-quorum-fastpath:
	sh scripts/race-write-quorum-fastpath.sh

vet-write-quorum-fastpath:
	sh scripts/vet-write-quorum-fastpath.sh

.PHONY: review-write-quorum-fastpath commit-write-quorum-fastpath push-write-quorum-fastpath

review-write-quorum-fastpath:
	sh scripts/review-write-quorum-fastpath.sh

commit-write-quorum-fastpath:
	sh scripts/commit-write-quorum-fastpath.sh

push-write-quorum-fastpath:
	sh scripts/push-write-quorum-fastpath.sh

.PHONY: remote-status

remote-status:
	sh scripts/remote-status.sh

.PHONY: test-visibility-queue-epoch

test-visibility-queue-epoch:
	sh scripts/test-visibility-queue-epoch.sh

.PHONY: benchmark-visibility-queue-epoch

benchmark-visibility-queue-epoch:
	sh scripts/benchmark-visibility-queue-epoch.sh

.PHONY: format-visibility-queue-epoch race-visibility-queue-epoch vet-visibility-queue-epoch

format-visibility-queue-epoch:
	sh scripts/format-visibility-queue-epoch.sh

race-visibility-queue-epoch:
	sh scripts/race-visibility-queue-epoch.sh

vet-visibility-queue-epoch:
	sh scripts/vet-visibility-queue-epoch.sh

.PHONY: review-visibility-queue-epoch commit-visibility-queue-epoch push-visibility-queue-epoch

review-visibility-queue-epoch:
	sh scripts/review-visibility-queue-epoch.sh

commit-visibility-queue-epoch:
	sh scripts/commit-visibility-queue-epoch.sh

push-visibility-queue-epoch:
	sh scripts/push-visibility-queue-epoch.sh

.PHONY: test-monitoring-command-client
test-monitoring-command-client:
	sh scripts/test-monitoring-command-client.sh

.PHONY: format-monitoring-command-client
format-monitoring-command-client:
	sh scripts/format-monitoring-command-client.sh

.PHONY: benchmark-monitoring-command-client
benchmark-monitoring-command-client:
	sh scripts/benchmark-monitoring-command-client.sh

.PHONY: vet-monitoring-command-client
vet-monitoring-command-client:
	sh scripts/vet-monitoring-command-client.sh

.PHONY: race-monitoring-command-client
race-monitoring-command-client:
	sh scripts/race-monitoring-command-client.sh

.PHONY: review-monitoring-command-client
review-monitoring-command-client:
	sh scripts/review-monitoring-command-client.sh

.PHONY: commit-monitoring-command-client
commit-monitoring-command-client:
	sh scripts/commit-monitoring-command-client.sh

.PHONY: push-monitoring-command-client
push-monitoring-command-client:
	sh scripts/push-monitoring-command-client.sh

.PHONY: review-monitoring-command-batch
review-monitoring-command-batch:
	sh scripts/review-monitoring-command-batch.sh

.PHONY: commit-monitoring-command-batch
commit-monitoring-command-batch:
	sh scripts/commit-monitoring-command-batch.sh

.PHONY: push-monitoring-command-batch
push-monitoring-command-batch:
	sh scripts/push-monitoring-command-batch.sh

.PHONY: review-t103-decision
review-t103-decision:
	sh scripts/review-t103-decision.sh

.PHONY: commit-t103-decision
commit-t103-decision:
	sh scripts/commit-t103-decision.sh

.PHONY: push-t103-decision
push-t103-decision:
	sh scripts/push-t103-decision.sh
.PHONY: review-monitoring-command-wire
review-monitoring-command-wire:
	sh scripts/review-monitoring-command-wire.sh

.PHONY: commit-monitoring-command-wire
commit-monitoring-command-wire:
	sh scripts/commit-monitoring-command-wire.sh

.PHONY: push-monitoring-command-wire
push-monitoring-command-wire:
	sh scripts/push-monitoring-command-wire.sh

.PHONY: audit-inspiration-inventory
audit-inspiration-inventory:
	sh scripts/audit-inspiration-inventory.sh

.PHONY: verify-inspiration-backlog
verify-inspiration-backlog:
	sh scripts/audit-inspiration-inventory.sh

.PHONY: review-inspiration-backlog
review-inspiration-backlog:
	sh scripts/review-inspiration-backlog.sh

.PHONY: commit-inspiration-backlog
commit-inspiration-backlog:
	sh scripts/commit-inspiration-backlog.sh

.PHONY: push-inspiration-backlog
push-inspiration-backlog:
	sh scripts/push-inspiration-backlog.sh

.PHONY: test-t-async-batcher
test-t-async-batcher:
	bash ./scripts/test-t-async-batcher.sh

.PHONY: format-t-async-batcher
format-t-async-batcher:
	bash ./scripts/format-t-async-batcher.sh

.PHONY: test-t-async-batcher-package
test-t-async-batcher-package:
	bash ./scripts/test-t-async-batcher-package.sh

.PHONY: race-t-async-batcher
race-t-async-batcher:
	bash ./scripts/race-t-async-batcher.sh

.PHONY: vet-t-async-batcher
vet-t-async-batcher:
	bash ./scripts/vet-t-async-batcher.sh

.PHONY: benchmark-t-async-batcher
benchmark-t-async-batcher:
	bash ./scripts/benchmark-t-async-batcher.sh

.PHONY: format-c202
format-c202:
	bash ./scripts/format-c202.sh

.PHONY: test-c202
test-c202:
	bash ./scripts/test-c202.sh

.PHONY: test-c202-package
test-c202-package:
	bash ./scripts/test-c202-package.sh

.PHONY: race-c202
race-c202:
	bash ./scripts/race-c202.sh

.PHONY: vet-c202
vet-c202:
	bash ./scripts/vet-c202.sh

.PHONY: benchmark-c202
benchmark-c202:
	bash ./scripts/benchmark-c202.sh

.PHONY: benchmark-c202-serial
benchmark-c202-serial:
	bash ./scripts/benchmark-c202-serial.sh

.PHONY: benchmark-c202-setup
benchmark-c202-setup:
	bash ./scripts/benchmark-c202-setup.sh

.PHONY: commit-c202
commit-c202:
	bash ./scripts/commit-c202.sh

.PHONY: push-c202
push-c202:
	bash ./scripts/push-c202.sh

.PHONY: commit-t-async-batcher
commit-t-async-batcher:
	bash ./scripts/commit-t-async-batcher.sh

.PHONY: publish-t-async-batcher
publish-t-async-batcher:
	bash ./scripts/publish-t-async-batcher.sh

.PHONY: audit-product-idea-gaps
audit-product-idea-gaps:
	bash ./scripts/audit-product-idea-gaps.sh

.PHONY: test-t-peer-pool format-t-peer-pool test-t-peer-pool-package race-t-peer-pool vet-t-peer-pool benchmark-t-peer-pool publish-t-peer-pool
test-t-peer-pool:
	bash ./scripts/test-t-peer-pool.sh
format-t-peer-pool:
	bash ./scripts/format-t-peer-pool.sh
test-t-peer-pool-package:
	bash ./scripts/test-t-peer-pool-package.sh
race-t-peer-pool:
	bash ./scripts/race-t-peer-pool.sh
vet-t-peer-pool:
	bash ./scripts/vet-t-peer-pool.sh
benchmark-t-peer-pool:
	bash ./scripts/benchmark-t-peer-pool.sh
publish-t-peer-pool:
	bash ./scripts/publish-t-peer-pool.sh

.PHONY: test-t-peer-breaker benchmark-t-peer-breaker
test-t-peer-breaker:
	bash ./scripts/test-t-peer-breaker.sh
benchmark-t-peer-breaker:
	bash ./scripts/benchmark-t-peer-breaker.sh

.PHONY: test-mu01-connector-lifecycle
test-mu01-connector-lifecycle:
	bash ./scripts/test-mu01-connector-lifecycle.sh

.PHONY: format-mu01-connector-lifecycle
format-mu01-connector-lifecycle:
	bash ./scripts/format-mu01-connector-lifecycle.sh

.PHONY: benchmark-mu01-connector-lifecycle
benchmark-mu01-connector-lifecycle:
	bash ./scripts/benchmark-mu01-connector-lifecycle.sh

.PHONY: test-mu01-connector-package
test-mu01-connector-package:
	bash ./scripts/test-mu01-connector-package.sh

.PHONY: race-mu01-connector-lifecycle
race-mu01-connector-lifecycle:
	bash ./scripts/race-mu01-connector-lifecycle.sh

.PHONY: vet-mu01-connector-lifecycle
vet-mu01-connector-lifecycle:
	bash ./scripts/vet-mu01-connector-lifecycle.sh

.PHONY: test-t-u02-compact-protocol
test-t-u02-compact-protocol:
	bash ./scripts/test-t-u02-compact-protocol.sh

.PHONY: format-t-u02-compact-protocol
format-t-u02-compact-protocol:
	bash ./scripts/format-t-u02-compact-protocol.sh

.PHONY: benchmark-t-u02-compact-protocol
benchmark-t-u02-compact-protocol:
	bash ./scripts/benchmark-t-u02-compact-protocol.sh

.PHONY: measure-t-u02-wire-size
measure-t-u02-wire-size:
	bash ./scripts/measure-t-u02-wire-size.sh

.PHONY: test-t-u02-compact-package
test-t-u02-compact-package:
	bash ./scripts/test-t-u02-compact-package.sh

.PHONY: race-t-u02-compact-protocol
race-t-u02-compact-protocol:
	bash ./scripts/race-t-u02-compact-protocol.sh

.PHONY: vet-t-u02-compact-protocol
vet-t-u02-compact-protocol:
	bash ./scripts/vet-t-u02-compact-protocol.sh

.PHONY: test-m-u09-frontier
test-m-u09-frontier:
	bash ./scripts/test-m-u09-frontier.sh

.PHONY: format-m-u09-frontier
format-m-u09-frontier:
	bash ./scripts/format-m-u09-frontier.sh

.PHONY: benchmark-m-u09-frontier
benchmark-m-u09-frontier:
	bash ./scripts/benchmark-m-u09-frontier.sh

.PHONY: test-m-u09-package
test-m-u09-package:
	bash ./scripts/test-m-u09-package.sh

.PHONY: race-m-u09-frontier
race-m-u09-frontier:
	bash ./scripts/race-m-u09-frontier.sh

.PHONY: vet-m-u09-frontier
vet-m-u09-frontier:
	bash ./scripts/vet-m-u09-frontier.sh

.PHONY: format-t-u02-session
format-t-u02-session:
	bash ./scripts/format-t-u02-session.sh

.PHONY: test-t-u02-session
test-t-u02-session:
	bash ./scripts/test-t-u02-session.sh

.PHONY: test-t-u02-session-package
test-t-u02-session-package:
	bash ./scripts/test-t-u02-session-package.sh

.PHONY: race-t-u02-session
race-t-u02-session:
	bash ./scripts/race-t-u02-session.sh

.PHONY: vet-t-u02-session
vet-t-u02-session:
	bash ./scripts/vet-t-u02-session.sh

.PHONY: benchmark-t-u02-session
benchmark-t-u02-session:
	bash ./scripts/benchmark-t-u02-session.sh

.PHONY: publish-t-u02-session
publish-t-u02-session:
	bash ./scripts/publish-t-u02-session.sh
.PHONY: format-t-u28-lifecycle
format-t-u28-lifecycle:
	@bash scripts/format-t-u28-lifecycle.sh
.PHONY: test-t-u28-lifecycle
test-t-u28-lifecycle:
	@bash scripts/test-t-u28-lifecycle.sh
.PHONY: test-t-u28-package
test-t-u28-package:
	@bash scripts/test-t-u28-package.sh
.PHONY: race-t-u28-lifecycle
race-t-u28-lifecycle:
	@bash scripts/race-t-u28-lifecycle.sh
.PHONY: vet-t-u28-lifecycle
vet-t-u28-lifecycle:
	@bash scripts/vet-t-u28-lifecycle.sh
.PHONY: benchmark-t-u28-lifecycle
benchmark-t-u28-lifecycle:
	@bash scripts/benchmark-t-u28-lifecycle.sh
.PHONY: publish-t-u28-lifecycle
publish-t-u28-lifecycle:
	@bash scripts/publish-t-u28-lifecycle.sh
.PHONY: format-t-u29-stream
format-t-u29-stream:
	@bash scripts/format-t-u29-stream.sh
.PHONY: test-t-u29-stream
test-t-u29-stream:
	@bash scripts/test-t-u29-stream.sh
.PHONY: test-t-u29-package
test-t-u29-package:
	@bash scripts/test-t-u29-package.sh
.PHONY: race-t-u29-stream
race-t-u29-stream:
	@bash scripts/race-t-u29-stream.sh
.PHONY: vet-t-u29-stream
vet-t-u29-stream:
	@bash scripts/vet-t-u29-stream.sh
.PHONY: benchmark-t-u29-stream
benchmark-t-u29-stream:
	@bash scripts/benchmark-t-u29-stream.sh
.PHONY: publish-t-u29-stream
publish-t-u29-stream:
	@bash scripts/publish-t-u29-stream.sh
.PHONY: format-m-u09-snapshot
format-m-u09-snapshot:
	@bash scripts/format-m-u09-snapshot.sh
.PHONY: test-m-u09-snapshot
test-m-u09-snapshot:
	@bash scripts/test-m-u09-snapshot.sh
.PHONY: race-m-u09-snapshot
race-m-u09-snapshot:
	@bash scripts/race-m-u09-snapshot.sh
.PHONY: vet-m-u09-snapshot
vet-m-u09-snapshot:
	@bash scripts/vet-m-u09-snapshot.sh
.PHONY: benchmark-m-u09-snapshot
benchmark-m-u09-snapshot:
	@bash scripts/benchmark-m-u09-snapshot.sh
.PHONY: publish-m-u09-snapshot
publish-m-u09-snapshot:
	@bash scripts/publish-m-u09-snapshot.sh
.PHONY: format-m-u33-retention
format-m-u33-retention:
	@bash scripts/format-m-u33-retention.sh
.PHONY: test-m-u33-retention
test-m-u33-retention:
	@bash scripts/test-m-u33-retention.sh
.PHONY: test-m-u33-package
test-m-u33-package:
	@bash scripts/test-m-u33-package.sh
.PHONY: race-m-u33-retention
race-m-u33-retention:
	@bash scripts/race-m-u33-retention.sh
.PHONY: vet-m-u33-retention
vet-m-u33-retention:
	@bash scripts/vet-m-u33-retention.sh
.PHONY: benchmark-m-u33-retention
benchmark-m-u33-retention:
	@bash scripts/benchmark-m-u33-retention.sh
.PHONY: publish-m-u33-retention
publish-m-u33-retention:
	@bash scripts/publish-m-u33-retention.sh

.PHONY: format-t-u40
format-t-u40:
	@bash scripts/format-t-u40.sh

.PHONY: test-t-u40
test-t-u40:
	@bash scripts/test-t-u40.sh

.PHONY: benchmark-t-u40
benchmark-t-u40:
	@bash scripts/benchmark-t-u40.sh

.PHONY: publish-t-u40
publish-t-u40:
	@bash scripts/publish-t-u40.sh

.PHONY: format-t-u41
format-t-u41:
	@bash scripts/format-t-u41.sh

.PHONY: test-t-u41
test-t-u41:
	@bash scripts/test-t-u41.sh

.PHONY: benchmark-t-u41
benchmark-t-u41:
	@bash scripts/benchmark-t-u41.sh

.PHONY: publish-t-u41
publish-t-u41:
	@bash scripts/publish-t-u41.sh

.PHONY: format-t-u43
format-t-u43:
	@bash scripts/format-t-u43.sh

.PHONY: test-t-u43
test-t-u43:
	@bash scripts/test-t-u43.sh

.PHONY: benchmark-t-u43
benchmark-t-u43:
	@bash scripts/benchmark-t-u43.sh

.PHONY: publish-t-u43
publish-t-u43:
	@bash scripts/publish-t-u43.sh

.PHONY: test-t-u45
test-t-u45:
	@bash scripts/test-t-u45.sh

.PHONY: format-t-u45
format-t-u45:
	@bash scripts/format-t-u45.sh

.PHONY: benchmark-t-u45
benchmark-t-u45:
	@bash scripts/benchmark-t-u45.sh

.PHONY: publish-t-u45
publish-t-u45:
	@bash scripts/publish-t-u45.sh

.PHONY: test-t-u47
test-t-u47:
	@bash scripts/test-t-u47.sh

.PHONY: format-t-u47
format-t-u47:
	@bash scripts/format-t-u47.sh

.PHONY: benchmark-t-u47
benchmark-t-u47:
	@bash scripts/benchmark-t-u47.sh

.PHONY: publish-t-u47
publish-t-u47:
	@bash scripts/publish-t-u47.sh

.PHONY: test-t-u46
test-t-u46:
	@bash scripts/test-t-u46.sh

.PHONY: format-t-u46
format-t-u46:
	@bash scripts/format-t-u46.sh

.PHONY: benchmark-t-u46
benchmark-t-u46:
	@bash scripts/benchmark-t-u46.sh

.PHONY: publish-t-u46
publish-t-u46:
	@bash scripts/publish-t-u46.sh

.PHONY: test-t-u48
test-t-u48:
	@bash scripts/test-t-u48.sh

.PHONY: format-t-u48
format-t-u48:
	@bash scripts/format-t-u48.sh

.PHONY: benchmark-t-u48
benchmark-t-u48:
	@bash scripts/benchmark-t-u48.sh

.PHONY: publish-t-u48
publish-t-u48:
	@bash scripts/publish-t-u48.sh

benchmark-t-u49-baseline:
	bash ./scripts/benchmark-t-u49-baseline.sh

test-t-u49:
	bash ./scripts/test-t-u49.sh

format-t-u49:
	bash ./scripts/format-t-u49.sh

benchmark-t-u49:
	bash ./scripts/benchmark-t-u49.sh

verify-t-u49:
	bash ./scripts/verify-t-u49.sh

test-t-u50:
	bash ./scripts/test-t-u50.sh

.PHONY: test-t-u50-benchmark-gate benchmark-t-u50-aa
test-t-u50-benchmark-gate:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_t_u50_benchmark_gate.py

benchmark-t-u50-aa:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/t_u50_benchmark_gate.py

format-t-u50:
	bash ./scripts/format-t-u50.sh

benchmark-t-u50:
	bash ./scripts/benchmark-t-u50.sh

verify-t-u50:
	bash ./scripts/verify-t-u50.sh

test-t-u52:
	bash ./scripts/test-t-u52.sh

format-t-u52:
	bash ./scripts/format-t-u52.sh

benchmark-t-u52:
	bash ./scripts/benchmark-t-u52.sh

verify-t-u52:
	bash ./scripts/verify-t-u52.sh

test-t-u02:
	bash ./scripts/test-t-u02.sh

format-t-u02:
	bash ./scripts/format-t-u02.sh

benchmark-t-u02:
	bash ./scripts/benchmark-t-u02.sh

verify-t-u02:
	bash ./scripts/verify-t-u02.sh

test-t-u07:
	bash ./scripts/test-t-u07.sh

format-t-u07:
	bash ./scripts/format-t-u07.sh

benchmark-t-u07:
	bash ./scripts/benchmark-t-u07.sh

verify-t-u07:
	bash ./scripts/verify-t-u07.sh

test-t-u08:
	bash ./scripts/test-t-u08.sh

format-t-u08:
	bash ./scripts/format-t-u08.sh

benchmark-t-u08:
	bash ./scripts/benchmark-t-u08.sh

verify-t-u08:
	bash ./scripts/verify-t-u08.sh

test-t-u11:
	bash ./scripts/test-t-u11.sh

format-t-u11:
	bash ./scripts/format-t-u11.sh

benchmark-t-u11:
	bash ./scripts/benchmark-t-u11.sh

verify-t-u11:
	bash ./scripts/verify-t-u11.sh

test-t-u15:
	bash ./scripts/test-t-u15.sh

format-t-u15:
	bash ./scripts/format-t-u15.sh

benchmark-t-u15:
	bash ./scripts/benchmark-t-u15.sh

verify-t-u15:
	bash ./scripts/verify-t-u15.sh

format-t-u42:
	bash ./scripts/format-t-u42.sh

test-t-u42:
	bash ./scripts/test-t-u42.sh

benchmark-t-u42:
	bash ./scripts/benchmark-t-u42.sh

verify-t-u42:
	bash ./scripts/verify-t-u42.sh

format-m201:
	bash ./scripts/format-m201.sh

test-m201:
	bash ./scripts/test-m201.sh

benchmark-m201:
	bash ./scripts/benchmark-m201.sh

verify-m201:
	bash ./scripts/verify-m201.sh

format-m202:
	bash ./scripts/format-m202.sh

test-m202:
	bash ./scripts/test-m202.sh

benchmark-m202:
	bash ./scripts/benchmark-m202.sh

verify-m202:
	bash ./scripts/verify-m202.sh
.PHONY: test-m207
test-m207:
	sh scripts/test-m207.sh

.PHONY: benchmark-m207
benchmark-m207:
	sh scripts/benchmark-m207.sh

.PHONY: format-m207
format-m207:
	sh scripts/format-m207.sh

.PHONY: verify-m207
verify-m207:
	sh scripts/verify-m207.sh
.PHONY: test-t239
test-t239:
	sh scripts/test-t239.sh

.PHONY: benchmark-t239
benchmark-t239:
	sh scripts/benchmark-t239.sh

.PHONY: format-t239
format-t239:
	sh scripts/format-t239.sh

.PHONY: verify-t239
verify-t239:
	sh scripts/verify-t239.sh


.PHONY: test-t240
test-t240:
	sh scripts/test-t240.sh

.PHONY: format-t240
format-t240:
	sh scripts/format-t240.sh

.PHONY: benchmark-t240
benchmark-t240:
	sh scripts/benchmark-t240.sh

.PHONY: race-t240
race-t240:
	sh scripts/race-t240.sh

.PHONY: vet-t240
vet-t240:
	sh scripts/vet-t240.sh

.PHONY: verify-t240
verify-t240:
	sh scripts/verify-t240.sh
.PHONY: test-m205
test-m205:
	@bash scripts/test-m205.sh

.PHONY: format-m205
format-m205:
	@bash scripts/format-m205.sh

.PHONY: benchmark-m205
benchmark-m205:
	@bash scripts/benchmark-m205.sh

.PHONY: race-m205
race-m205:
	@bash scripts/race-m205.sh

.PHONY: vet-m205
vet-m205:
	@bash scripts/vet-m205.sh

.PHONY: verify-m205
verify-m205:
	@bash scripts/verify-m205.sh

.PHONY: test-c220
test-c220:
	@bash scripts/test-c220.sh

.PHONY: test-c220-package
test-c220-package:
	@bash scripts/test-c220-package.sh

.PHONY: format-c220
format-c220:
	@bash scripts/format-c220.sh

.PHONY: benchmark-c220
benchmark-c220:
	@bash scripts/benchmark-c220.sh

.PHONY: race-c220
race-c220:
	@bash scripts/race-c220.sh

.PHONY: vet-c220
vet-c220:
	@bash scripts/vet-c220.sh

.PHONY: verify-c220
verify-c220:
	@bash scripts/verify-c220.sh
.PHONY: test-t243-tls-rotation
test-t243-tls-rotation:
	bash ./scripts/test-t243-tls-rotation.sh

.PHONY: format-t243
format-t243:
	bash ./scripts/format-t243.sh

.PHONY: benchmark-t243
benchmark-t243:
	bash ./scripts/benchmark-t243.sh

.PHONY: test-t243-package
test-t243-package:
	bash ./scripts/test-t243-package.sh

.PHONY: race-t243
race-t243:
	bash ./scripts/race-t243.sh

.PHONY: vet-t243
vet-t243:
	bash ./scripts/vet-t243.sh

.PHONY: verify-t243
verify-t243:
	bash ./scripts/verify-t243.sh

.PHONY: test-t243-full
test-t243-full:
	bash ./scripts/test-t243-full.sh

.PHONY: commit-t243
commit-t243:
	bash ./scripts/commit-t243.sh
.PHONY: inspect-offset-fairness
inspect-offset-fairness:
	bash ./scripts/inspect-offset-fairness.sh

.PHONY: inspect-wasm-c246
inspect-wasm-c246:
	bash ./scripts/inspect-wasm-c246.sh

test-c214-wasm-limits:
	bash ./scripts/test-c214-wasm-limits.sh

format-c214:
	bash ./scripts/format-c214.sh

benchmark-c214:
	bash ./scripts/benchmark-c214.sh

test-c214-package:
	bash ./scripts/test-c214-package.sh

race-c214:
	bash ./scripts/race-c214.sh

vet-c214:
	bash ./scripts/vet-c214.sh

test-c214-full:
	bash ./scripts/test-c214-full.sh

verify-c214: format-c214 test-c214-package race-c214 vet-c214

commit-c214:
	bash ./scripts/commit-c214.sh
test-m203-snapshot-free:
	bash ./scripts/test-m203-snapshot-free.sh

format-m203:
	bash ./scripts/format-m203.sh

benchmark-m203:
	bash ./scripts/benchmark-m203.sh

test-m203-package:
	bash ./scripts/test-m203-package.sh

race-m203:
	bash ./scripts/race-m203.sh

vet-m203:
	bash ./scripts/vet-m203.sh

test-m203-full:
	bash ./scripts/test-m203-full.sh

verify-m203: format-m203 test-m203-package race-m203 vet-m203

commit-m203:
	bash ./scripts/commit-m203.sh
test-m249-read-fence:
	bash ./scripts/test-m249-read-fence.sh

format-m249:
	bash ./scripts/format-m249.sh

benchmark-m249:
	bash ./scripts/benchmark-m249.sh

test-m249-package:
	bash ./scripts/test-m249-package.sh

race-m249:
	bash ./scripts/race-m249.sh

vet-m249:
	bash ./scripts/vet-m249.sh

test-m249-full:
	bash ./scripts/test-m249-full.sh

verify-m249: format-m249 test-m249-package race-m249 vet-m249

commit-m249:
	bash ./scripts/commit-m249.sh
test-m204-bounded:
	bash ./scripts/test-m204-bounded.sh

format-m204:
	bash ./scripts/format-m204.sh

benchmark-m204:
	bash ./scripts/benchmark-m204.sh

test-m204-package:
	bash ./scripts/test-m204-package.sh

race-m204:
	bash ./scripts/race-m204.sh

vet-m204:
	bash ./scripts/vet-m204.sh

test-m204-full:
	bash ./scripts/test-m204-full.sh

verify-m204: format-m204 test-m204-bounded test-m204-package race-m204 vet-m204

commit-m204:
	bash ./scripts/commit-m204.sh
.PHONY: inspect-next-inspiration
test-c208-metrics:
	bash ./scripts/test-c208-metrics.sh

format-c208:
	bash ./scripts/format-c208.sh

benchmark-c208:
	bash ./scripts/benchmark-c208.sh

commit-c208:
	bash ./scripts/commit-c208.sh

test-c208-package:
	bash ./scripts/test-c208-package.sh

race-c208:
	bash ./scripts/race-c208.sh

vet-c208:
	bash ./scripts/vet-c208.sh

test-c208-full:
	bash ./scripts/test-c208-full.sh

verify-c208: format-c208 test-c208-metrics test-c208-package race-c208 vet-c208
test-c209-stats:
	bash ./scripts/test-c209-stats.sh

benchmark-c209:
	bash ./scripts/benchmark-c209.sh

format-c209:
	bash ./scripts/format-c209.sh

test-c209-package:
	bash ./scripts/test-c209-package.sh

race-c209:
	bash ./scripts/race-c209.sh

vet-c209:
	bash ./scripts/vet-c209.sh

test-c209-full:
	bash ./scripts/test-c209-full.sh

verify-c209: format-c209 test-c209-stats test-c209-package race-c209 vet-c209

commit-c209:
	bash ./scripts/commit-c209.sh
test-c210-histogram:
	bash ./scripts/test-c210-histogram.sh

format-c210:
	bash ./scripts/format-c210.sh

benchmark-c210:
	bash ./scripts/benchmark-c210.sh

test-c210-package:
	bash ./scripts/test-c210-package.sh

race-c210:
	bash ./scripts/race-c210.sh

vet-c210:
	bash ./scripts/vet-c210.sh

test-c210-full:
	bash ./scripts/test-c210-full.sh

verify-c210: format-c210 test-c210-histogram test-c210-package race-c210 vet-c210

commit-c210:
	bash ./scripts/commit-c210.sh
.PHONY: benchmark-c211-before
benchmark-c211-before:
	bash ./scripts/benchmark-c211-before.sh

.PHONY: test-c211
test-c211:
	bash ./scripts/test-c211.sh

.PHONY: format-c211
format-c211:
	bash ./scripts/format-c211.sh

.PHONY: benchmark-c211
benchmark-c211:
	bash ./scripts/benchmark-c211.sh

.PHONY: commit-c211
commit-c211:
	bash ./scripts/commit-c211.sh

.PHONY: test-c211-package
test-c211-package:
	bash ./scripts/test-c211-package.sh

.PHONY: race-c211
race-c211:
	bash ./scripts/race-c211.sh

.PHONY: vet-c211
vet-c211:
	bash ./scripts/vet-c211.sh

.PHONY: test-c211-full
test-c211-full:
	bash ./scripts/test-c211-full.sh
.PHONY: benchmark-c212-before
benchmark-c212-before:
	bash ./scripts/benchmark-c212-before.sh
.PHONY: test-c212
test-c212:
	bash ./scripts/test-c212.sh
.PHONY: format-c212
format-c212:
	bash ./scripts/format-c212.sh
.PHONY: benchmark-c212
benchmark-c212:
	bash ./scripts/benchmark-c212.sh
.PHONY: test-c212-package
test-c212-package:
	bash ./scripts/test-c212-package.sh

.PHONY: race-c212
race-c212:
	bash ./scripts/race-c212.sh

.PHONY: vet-c212
vet-c212:
	bash ./scripts/vet-c212.sh
.PHONY: benchmark-c212-index
benchmark-c212-index:
	bash ./scripts/benchmark-c212-index.sh
.PHONY: test-c212-full
test-c212-full:
	bash ./scripts/test-c212-full.sh
.PHONY: commit-c212
commit-c212:
	bash ./scripts/commit-c212.sh
.PHONY: format-c213
format-c213:
	bash ./scripts/format-c213.sh

.PHONY: test-c213
test-c213:
	bash ./scripts/test-c213.sh

.PHONY: test-c213-package
test-c213-package:
	bash ./scripts/test-c213-package.sh

.PHONY: test-c213-full
test-c213-full:
	bash ./scripts/test-c213-full.sh

.PHONY: race-c213
race-c213:
	bash ./scripts/race-c213.sh

.PHONY: vet-c213
vet-c213:
	bash ./scripts/vet-c213.sh

.PHONY: benchmark-c213
benchmark-c213:
	bash ./scripts/benchmark-c213.sh

.PHONY: status-c213
status-c213:
	bash ./scripts/status-c213.sh

.PHONY: commit-c213
commit-c213:
	bash ./scripts/commit-c213.sh

.PHONY: push-c213
push-c213:
	bash ./scripts/push-c213.sh

.PHONY: format-c218
format-c218:
	bash ./scripts/format-c218.sh

.PHONY: test-c218
test-c218:
	bash ./scripts/test-c218.sh

.PHONY: test-c218-package
test-c218-package:
	bash ./scripts/test-c218-package.sh

.PHONY: test-c218-race
test-c218-race:
	bash ./scripts/test-c218-race.sh

.PHONY: test-c218-full
test-c218-full:
	bash ./scripts/test-c218-full.sh

.PHONY: vet-c218
vet-c218:
	bash ./scripts/vet-c218.sh

.PHONY: benchmark-c218
benchmark-c218:
	bash ./scripts/benchmark-c218.sh

.PHONY: status-c218
status-c218:
	bash ./scripts/status-c218.sh

.PHONY: commit-c218
commit-c218:
	bash ./scripts/commit-c218.sh

.PHONY: push-c218
push-c218:
	bash ./scripts/push-c218.sh
benchmark-c216:
	bash ./scripts/benchmark-c216.sh

.PHONY: benchmark-c216 test-c216-package test-c216-race test-c216-full vet-c216 review-c216

test-c216-package:
	bash ./scripts/test-c216-package.sh

test-c216-race:
	bash ./scripts/test-c216-race.sh

vet-c216:
	bash ./scripts/vet-c216.sh

test-c216-full:
	bash ./scripts/test-c216-full.sh

.PHONY: format-c216
format-c216:
	bash ./scripts/format-c216.sh

.PHONY: test-c216
test-c216:
	bash ./scripts/test-c216.sh

.PHONY: commit-c216 push-c216
commit-c216:
	bash ./scripts/commit-c216.sh

push-c216:
	bash ./scripts/push-c216.sh
.PHONY: test-c232-red test-c232 test-c232-package race-c232 vet-c232 benchmark-c232 format-c232
test-c232-red:
	bash ./scripts/test-c232.sh red
test-c232:
	bash ./scripts/test-c232.sh unit
test-c232-package:
	bash ./scripts/test-c232.sh package
race-c232:
	bash ./scripts/test-c232.sh race
vet-c232:
	bash ./scripts/test-c232.sh vet
benchmark-c232:
	bash ./scripts/test-c232.sh bench
format-c232:
	bash ./scripts/test-c232.sh format

.PHONY: status-c232 commit-c232 amend-c232 push-c232
status-c232:
	bash ./scripts/commit-c232.sh status
commit-c232:
	bash ./scripts/commit-c232.sh
amend-c232:
	bash ./scripts/commit-c232.sh amend
push-c232:
	bash ./scripts/push-c232.sh
.PHONY: audit-next-goal
.PHONY: inspect-named-settings
.PHONY: test-ch001-red benchmark-ch001-baseline test-ch001-package race-ch001 vet-ch001 format-ch001 benchmark-ch001
test-ch001-red:
	bash ./scripts/test-ch001.sh red

benchmark-ch001-baseline:
	bash ./scripts/test-ch001.sh baseline

test-ch001-package:
	bash ./scripts/test-ch001.sh package

race-ch001:
	bash ./scripts/test-ch001.sh race

vet-ch001:
	bash ./scripts/test-ch001.sh vet

format-ch001:
	bash ./scripts/test-ch001.sh format

.PHONY: check-ch001 commit-ch001 push-ch001 deliver-ch001
check-ch001:
	bash ./scripts/test-ch001.sh check

benchmark-ch001:
	bash ./scripts/test-ch001.sh benchmark

commit-ch001:
	bash ./scripts/commit-ch001.sh

push-ch001:
	bash ./scripts/push-ch001.sh

deliver-ch001: commit-ch001 push-ch001

.PHONY: test-ch003-red benchmark-ch003-baseline test-ch003-package race-ch003 vet-ch003 format-ch003 check-ch003 benchmark-ch003
test-ch003-red:
	bash ./scripts/test-ch003.sh red

benchmark-ch003-baseline:
	bash ./scripts/test-ch003.sh baseline

test-ch003-package:
	bash ./scripts/test-ch003.sh package

race-ch003:
	bash ./scripts/test-ch003.sh race

vet-ch003:
	bash ./scripts/test-ch003.sh vet

format-ch003:
	bash ./scripts/test-ch003.sh format

check-ch003:
	bash ./scripts/test-ch003.sh check

benchmark-ch003:
	bash ./scripts/test-ch003.sh benchmark

.PHONY: status-ch003 commit-ch003 push-ch003 deliver-ch003
status-ch003:
	bash ./scripts/commit-ch003.sh status

commit-ch003:
	bash ./scripts/commit-ch003.sh commit

push-ch003:
	bash ./scripts/push-ch003.sh

deliver-ch003: check-ch003 commit-ch003 push-ch003

.PHONY: audit-inspiration-backlog
audit-inspiration-backlog:
	bash ./scripts/audit-inspiration-backlog.sh

.PHONY: select-next-inspiration
select-next-inspiration:
	bash ./scripts/select-next-inspiration.sh

.PHONY: format-ch047-parallel
format-ch047-parallel:
	bash ./scripts/run-ch047-parallel.sh format

.PHONY: test-ch047-parallel
test-ch047-parallel:
	bash ./scripts/run-ch047-parallel.sh test

.PHONY: baseline-ch047-parallel
baseline-ch047-parallel:
	bash ./scripts/run-ch047-parallel.sh baseline

.PHONY: benchmark-ch047-parallel
benchmark-ch047-parallel:
	bash ./scripts/run-ch047-parallel.sh benchmark

.PHONY: race-ch047-parallel
race-ch047-parallel:
	bash ./scripts/run-ch047-parallel.sh race

.PHONY: vet-ch047-parallel
vet-ch047-parallel:
	bash ./scripts/run-ch047-parallel.sh vet

.PHONY: test-ch047-package
test-ch047-package:
	bash ./scripts/run-ch047-parallel.sh package

.PHONY: check-ch047-parallel
check-ch047-parallel:
	bash ./scripts/run-ch047-parallel.sh check

.PHONY: status-ch047-parallel
status-ch047-parallel:
	bash ./scripts/run-ch047-parallel.sh status

.PHONY: stage-ch047-parallel
stage-ch047-parallel:
	bash ./scripts/run-ch047-parallel.sh stage

.PHONY: commit-ch047-parallel
commit-ch047-parallel:
	bash ./scripts/run-ch047-parallel.sh commit

.PHONY: push-ch047-parallel
push-ch047-parallel:
	bash ./scripts/run-ch047-parallel.sh push

.PHONY: docs-ch047-parallel
docs-ch047-parallel:
	bash ./scripts/run-ch047-parallel.sh docs

.PHONY: test-ch005-red
test-ch005-red:
	bash ./scripts/test-ch005.sh red

.PHONY: benchmark-ch005-baseline
benchmark-ch005-baseline:
	bash ./scripts/test-ch005.sh baseline

.PHONY: test-ch005-package
test-ch005-package:
	bash ./scripts/test-ch005.sh package

.PHONY: race-ch005
race-ch005:
	bash ./scripts/test-ch005.sh race

.PHONY: vet-ch005
vet-ch005:
	bash ./scripts/test-ch005.sh vet

.PHONY: format-ch005
format-ch005:
	bash ./scripts/test-ch005.sh format

.PHONY: check-ch005
check-ch005:
	bash ./scripts/test-ch005.sh check

.PHONY: benchmark-ch005
benchmark-ch005:
	bash ./scripts/test-ch005.sh benchmark

.PHONY: status-ch005
status-ch005:
	bash ./scripts/status-ch005.sh

.PHONY: commit-ch005
commit-ch005:
	bash ./scripts/commit-ch005.sh

.PHONY: push-ch005
push-ch005:
	bash ./scripts/push-ch005.sh

.PHONY: test-ch006-red
test-ch006-red:
	bash ./scripts/test-ch006.sh red

.PHONY: benchmark-ch006-baseline
benchmark-ch006-baseline:
	bash ./scripts/test-ch006.sh baseline

.PHONY: test-ch006-package
test-ch006-package:
	bash ./scripts/test-ch006.sh package

.PHONY: race-ch006
race-ch006:
	bash ./scripts/test-ch006.sh race

.PHONY: vet-ch006
vet-ch006:
	bash ./scripts/test-ch006.sh vet

.PHONY: format-ch006
format-ch006:
	bash ./scripts/test-ch006.sh format

.PHONY: check-ch006
check-ch006:
	bash ./scripts/test-ch006.sh check

.PHONY: benchmark-ch006
benchmark-ch006:
	bash ./scripts/test-ch006.sh benchmark

.PHONY: status-ch006
status-ch006:
	bash ./scripts/status-ch006.sh

.PHONY: commit-ch006
commit-ch006:
	bash ./scripts/commit-ch006.sh

.PHONY: push-ch006
push-ch006:
	bash ./scripts/push-ch006.sh

.PHONY: test-ch007-red
test-ch007-red:
	bash ./scripts/test-ch007.sh red

.PHONY: benchmark-ch007-baseline
benchmark-ch007-baseline:
	bash ./scripts/test-ch007.sh baseline

.PHONY: test-ch007-package
test-ch007-package:
	bash ./scripts/test-ch007.sh package

.PHONY: race-ch007
race-ch007:
	bash ./scripts/test-ch007.sh race

.PHONY: vet-ch007
vet-ch007:
	bash ./scripts/test-ch007.sh vet

.PHONY: format-ch007
format-ch007:
	bash ./scripts/test-ch007.sh format

.PHONY: check-ch007
check-ch007:
	bash ./scripts/test-ch007.sh check

.PHONY: benchmark-ch007
benchmark-ch007:
	bash ./scripts/test-ch007.sh benchmark

.PHONY: status-ch007
status-ch007:
	bash ./scripts/status-ch007.sh

.PHONY: commit-ch007
commit-ch007:
	bash ./scripts/commit-ch007.sh

.PHONY: push-ch007
push-ch007:
	bash ./scripts/push-ch007.sh

.PHONY: audit-ch008
audit-ch008:
	bash ./scripts/audit-ch008.sh

.PHONY: test-ch004-red benchmark-ch004-baseline test-ch004-package race-ch004 vet-ch004 format-ch004 check-ch004 benchmark-ch004
test-ch004-red:
	bash ./scripts/test-ch004.sh red

benchmark-ch004-baseline:
	bash ./scripts/test-ch004.sh baseline

test-ch004-package:
	bash ./scripts/test-ch004.sh package

race-ch004:
	bash ./scripts/test-ch004.sh race

vet-ch004:
	bash ./scripts/test-ch004.sh vet

format-ch004:
	bash ./scripts/test-ch004.sh format

check-ch004:
	bash ./scripts/test-ch004.sh check

benchmark-ch004:
	bash ./scripts/test-ch004.sh benchmark

.PHONY: status-ch004 commit-ch004 push-ch004 deliver-ch004
status-ch004:
	bash ./scripts/commit-ch004.sh status

commit-ch004:
	bash ./scripts/commit-ch004.sh commit

push-ch004:
	bash ./scripts/push-ch004.sh

deliver-ch004: check-ch004 commit-ch004 push-ch004
.PHONY: test-ch008-red
test-ch008-red:
	bash ./scripts/test-ch008-red.sh

.PHONY: benchmark-ch008-baseline
benchmark-ch008-baseline:
	bash ./scripts/benchmark-ch008-baseline.sh

.PHONY: benchmark-ch008
benchmark-ch008:
	bash ./scripts/benchmark-ch008.sh

.PHONY: format-ch008
format-ch008:
	bash ./scripts/format-ch008.sh

.PHONY: test-ch008-package
test-ch008-package:
	bash ./scripts/test-ch008-package.sh

.PHONY: race-ch008
race-ch008:
	bash ./scripts/race-ch008.sh

.PHONY: vet-ch008
vet-ch008:
	bash ./scripts/vet-ch008.sh

.PHONY: check-ch008
check-ch008:
	bash ./scripts/check-ch008.sh

.PHONY: commit-ch008
commit-ch008:
	bash ./scripts/commit-ch008.sh

.PHONY: push-ch008
push-ch008:
	bash ./scripts/push-ch008.sh

.PHONY: test-mz024-red
test-mz024-red:
	bash ./scripts/test-mz024-red.sh

.PHONY: format-mz024
format-mz024:
	bash ./scripts/format-mz024.sh

.PHONY: test-mz024-cli-red
test-mz024-cli-red:
	bash ./scripts/test-mz024-cli-red.sh

.PHONY: benchmark-mz024
benchmark-mz024:
	bash ./scripts/benchmark-mz024.sh

.PHONY: test-mz024
test-mz024:
	bash ./scripts/test-mz024.sh

.PHONY: race-mz024
race-mz024:
	bash ./scripts/race-mz024.sh

.PHONY: vet-mz024
vet-mz024:
	bash ./scripts/vet-mz024.sh

.PHONY: check-mz024
check-mz024:
	bash ./scripts/check-mz024.sh

.PHONY: commit-mz024
commit-mz024:
	bash ./scripts/commit-mz024.sh

.PHONY: push-mz024
push-mz024:
	bash ./scripts/push-mz024.sh

.PHONY: audit-inspiration
audit-inspiration:
	bash ./scripts/audit-inspiration.sh

.PHONY: test-ch050-row-binary-stream-red
test-ch050-row-binary-stream-red:
	bash ./scripts/test-ch050-row-binary-stream-red.sh

.PHONY: test-ch050
test-ch050:
	bash ./scripts/test-ch050.sh

.PHONY: race-ch050
race-ch050:
	bash ./scripts/race-ch050.sh

.PHONY: vet-ch050
vet-ch050:
	bash ./scripts/vet-ch050.sh

.PHONY: check-ch050
check-ch050:
	bash ./scripts/check-ch050.sh

.PHONY: test-ch050-all
test-ch050-all:
	bash ./scripts/test-ch050-all.sh

.PHONY: commit-ch050
commit-ch050:
	bash ./scripts/commit-ch050.sh

.PHONY: push-ch050
push-ch050:
	bash ./scripts/push-ch050.sh

.PHONY: test-ch026-text-phrase-red
test-ch026-text-phrase-red:
	bash ./scripts/test-ch026-text-phrase-red.sh

.PHONY: benchmark-ch026-before
benchmark-ch026-before:
	bash ./scripts/benchmark-ch026-before.sh


.PHONY: format-ch050
format-ch050:
	bash ./scripts/format-ch050.sh

.PHONY: benchmark-ch050-before
benchmark-ch050-before:
	bash ./scripts/benchmark-ch050-before.sh

.PHONY: benchmark-ch050-after
benchmark-ch050-after:
	bash ./scripts/benchmark-ch050-after.sh


.PHONY: inspect-aggregates
inspect-aggregates:
	bash ./scripts/inspect-aggregates.sh



.PHONY: inspect-mutation-api
inspect-mutation-api:
	bash ./scripts/inspect-mutation-api.sh


.PHONY: test-tr29-reverse-red
test-tr29-reverse-red:
	bash ./scripts/test-tr29-reverse-red.sh

.PHONY: format-tr29
format-tr29:
	bash ./scripts/format-tr29.sh

.PHONY: test-tr29
test-tr29:
	bash ./scripts/test-tr29.sh

.PHONY: benchmark-tr29
benchmark-tr29:
	bash ./scripts/benchmark-tr29.sh

.PHONY: race-tr29
race-tr29:
	bash ./scripts/race-tr29.sh

.PHONY: vet-tr29
vet-tr29:
	bash ./scripts/vet-tr29.sh

.PHONY: check-tr29
check-tr29:
	bash ./scripts/check-tr29.sh

.PHONY: commit-tr29
commit-tr29:
	bash ./scripts/commit-tr29.sh

.PHONY: push-tr29
push-tr29:
	bash ./scripts/push-tr29.sh

.PHONY: format-ch026
format-ch026:
	bash ./scripts/format-ch026.sh

.PHONY: test-ch026
test-ch026:
	bash ./scripts/test-ch026.sh

.PHONY: race-ch026
race-ch026:
	bash ./scripts/race-ch026.sh

.PHONY: vet-ch026
vet-ch026:
	bash ./scripts/vet-ch026.sh

.PHONY: check-ch026
check-ch026:
	bash ./scripts/check-ch026.sh

.PHONY: benchmark-ch026-after
benchmark-ch026-after:
	bash ./scripts/benchmark-ch026-after.sh

.PHONY: test-ch026-all
test-ch026-all:
	bash ./scripts/test-ch026-all.sh

.PHONY: commit-ch026
commit-ch026:
	bash ./scripts/commit-ch026.sh

.PHONY: push-ch026
push-ch026:
	bash ./scripts/push-ch026.sh

.PHONY: benchmark-ch049-before
benchmark-ch049-before:
	bash ./scripts/benchmark-ch049-before.sh

.PHONY: test-ch049-encryption-red
test-ch049-encryption-red:
	bash ./scripts/test-ch049-encryption-red.sh

.PHONY: format-ch049
format-ch049:
	bash ./scripts/format-ch049.sh

.PHONY: test-ch049
test-ch049:
	bash ./scripts/test-ch049.sh

.PHONY: race-ch049
race-ch049:
	bash ./scripts/race-ch049.sh

.PHONY: vet-ch049
vet-ch049:
	bash ./scripts/vet-ch049.sh

.PHONY: check-ch049
check-ch049:
	bash ./scripts/check-ch049.sh

.PHONY: benchmark-ch049-after
benchmark-ch049-after:
	bash ./scripts/benchmark-ch049-after.sh

.PHONY: test-ch049-all
test-ch049-all:
	bash ./scripts/test-ch049-all.sh

.PHONY: commit-ch049
commit-ch049:
	bash ./scripts/commit-ch049.sh

.PHONY: push-ch049
push-ch049:
	bash ./scripts/push-ch049.sh

.PHONY: test-ch041
test-ch041:
	bash ./scripts/test-ch041.sh

.PHONY: benchmark-ch041-before
benchmark-ch041-before:
	bash ./scripts/benchmark-ch041-before.sh

.PHONY: benchmark-ch041-after
benchmark-ch041-after:
	bash ./scripts/benchmark-ch041-after.sh

.PHONY: format-ch041
format-ch041:
	bash ./scripts/format-ch041.sh

.PHONY: test-ch041-all
test-ch041-all:
	bash ./scripts/test-ch041-all.sh

.PHONY: test-ch041-repo
test-ch041-repo:
	bash ./scripts/test-ch041-repo.sh

.PHONY: race-ch041
race-ch041:
	bash ./scripts/race-ch041.sh

.PHONY: vet-ch041
vet-ch041:
	bash ./scripts/vet-ch041.sh

.PHONY: check-ch041
check-ch041:
	bash ./scripts/check-ch041.sh

.PHONY: review-ch041
review-ch041:
	bash ./scripts/review-ch041.sh

.PHONY: commit-ch041
commit-ch041:
	bash ./scripts/commit-ch041.sh

.PHONY: push-ch041
push-ch041:
	bash ./scripts/push-ch041.sh

.PHONY: test-ch038
test-ch038:
	bash ./scripts/test-ch038.sh

.PHONY: benchmark-ch038-before
benchmark-ch038-before:
	bash ./scripts/benchmark-ch038-before.sh

.PHONY: format-ch038
format-ch038:
	bash ./scripts/format-ch038.sh

.PHONY: benchmark-ch038-after
benchmark-ch038-after:
	bash ./scripts/benchmark-ch038-after.sh

.PHONY: test-ch038-all
test-ch038-all:
	bash ./scripts/test-ch038-all.sh

.PHONY: test-ch038-repo
test-ch038-repo:
	bash ./scripts/test-ch038-repo.sh

.PHONY: race-ch038
race-ch038:
	bash ./scripts/race-ch038.sh

.PHONY: vet-ch038
vet-ch038:
	bash ./scripts/vet-ch038.sh

.PHONY: check-ch038
check-ch038:
	bash ./scripts/check-ch038.sh

.PHONY: review-ch038
review-ch038:
	bash ./scripts/review-ch038.sh

.PHONY: commit-ch038
commit-ch038:
	bash ./scripts/commit-ch038.sh

.PHONY: push-ch038
push-ch038:
	bash ./scripts/push-ch038.sh

.PHONY: test-ch039
test-ch039:
	bash ./scripts/test-ch039.sh

.PHONY: benchmark-ch039-before
benchmark-ch039-before:
	bash ./scripts/benchmark-ch039-before.sh

.PHONY: format-ch039
format-ch039:
	bash ./scripts/format-ch039.sh

.PHONY: benchmark-ch039-after
benchmark-ch039-after:
	bash ./scripts/benchmark-ch039-after.sh

.PHONY: test-ch039-all
test-ch039-all:
	bash ./scripts/test-ch039-all.sh

.PHONY: test-ch039-repo
test-ch039-repo:
	bash ./scripts/test-ch039-repo.sh

.PHONY: race-ch039
race-ch039:
	bash ./scripts/race-ch039.sh

.PHONY: vet-ch039
vet-ch039:
	bash ./scripts/vet-ch039.sh

.PHONY: check-ch039
check-ch039:
	bash ./scripts/check-ch039.sh

.PHONY: review-ch039
review-ch039:
	bash ./scripts/review-ch039.sh

.PHONY: commit-ch039
commit-ch039:
	bash ./scripts/commit-ch039.sh

.PHONY: push-ch039
push-ch039:
	bash ./scripts/push-ch039.sh

.PHONY: test-ch040
test-ch040:
	bash ./scripts/test-ch040.sh

.PHONY: format-ch040
format-ch040:
	bash ./scripts/format-ch040.sh

.PHONY: benchmark-ch040-before
benchmark-ch040-before:
	bash ./scripts/benchmark-ch040-before.sh

.PHONY: benchmark-ch040-after
benchmark-ch040-after:
	bash ./scripts/benchmark-ch040-after.sh

.PHONY: test-ch040-all
test-ch040-all:
	bash ./scripts/test-ch040-all.sh

.PHONY: test-ch040-repo
test-ch040-repo:
	bash ./scripts/test-ch040-repo.sh

.PHONY: race-ch040
race-ch040:
	bash ./scripts/race-ch040.sh

.PHONY: vet-ch040
vet-ch040:
	bash ./scripts/vet-ch040.sh

.PHONY: check-ch040
check-ch040:
	bash ./scripts/check-ch040.sh

.PHONY: review-ch040
review-ch040:
	bash ./scripts/review-ch040.sh

.PHONY: commit-ch040
commit-ch040:
	bash ./scripts/commit-ch040.sh

.PHONY: push-ch040
push-ch040:
	bash ./scripts/push-ch040.sh

.PHONY: test-ch042
test-ch042:
	bash ./scripts/test-ch042.sh

.PHONY: format-ch042
format-ch042:
	bash ./scripts/format-ch042.sh

.PHONY: benchmark-ch042-before
benchmark-ch042-before:
	bash ./scripts/benchmark-ch042-before.sh

.PHONY: benchmark-ch042-after
benchmark-ch042-after:
	bash ./scripts/benchmark-ch042-after.sh

.PHONY: test-ch042-all
test-ch042-all:
	bash ./scripts/test-ch042-all.sh

.PHONY: test-ch042-repo
test-ch042-repo:
	bash ./scripts/test-ch042-repo.sh

.PHONY: race-ch042
race-ch042:
	bash ./scripts/race-ch042.sh

.PHONY: vet-ch042
vet-ch042:
	bash ./scripts/vet-ch042.sh

.PHONY: check-ch042
check-ch042:
	bash ./scripts/check-ch042.sh

.PHONY: review-ch042
review-ch042:
	bash ./scripts/review-ch042.sh

.PHONY: commit-ch042
commit-ch042:
	bash ./scripts/commit-ch042.sh

.PHONY: push-ch042
push-ch042:
	bash ./scripts/push-ch042.sh

.PHONY: review-inspiration-next
review-inspiration-next:
	bash ./scripts/review-inspiration-next.sh

.PHONY: audit-next-clickhouse
.PHONY: benchmark-remote-part-cache-before
benchmark-remote-part-cache-before:
	bash ./scripts/benchmark-remote-part-cache-before.sh

.PHONY: test-remote-part-cache-before
test-remote-part-cache-before:
	bash ./scripts/test-remote-part-cache-before.sh

.PHONY: test-remote-part-cache
test-remote-part-cache:
	bash ./scripts/test-remote-part-cache.sh

.PHONY: format-remote-part-cache
format-remote-part-cache:
	bash ./scripts/format-remote-part-cache.sh

.PHONY: benchmark-remote-part-cache-after
benchmark-remote-part-cache-after:
	bash ./scripts/benchmark-remote-part-cache-after.sh

.PHONY: test-remote-part-cache-all
test-remote-part-cache-all:
	bash ./scripts/test-remote-part-cache-all.sh

.PHONY: race-remote-part-cache
race-remote-part-cache:
	bash ./scripts/race-remote-part-cache.sh

.PHONY: vet-remote-part-cache
vet-remote-part-cache:
	bash ./scripts/vet-remote-part-cache.sh

.PHONY: check-remote-part-cache
check-remote-part-cache:
	bash ./scripts/check-remote-part-cache.sh

.PHONY: test-remote-part-cache-repo
test-remote-part-cache-repo:
	bash ./scripts/test-remote-part-cache-repo.sh

.PHONY: review-remote-part-cache
review-remote-part-cache:
	bash ./scripts/review-remote-part-cache.sh

.PHONY: commit-remote-part-cache
commit-remote-part-cache:
	bash ./scripts/commit-remote-part-cache.sh

.PHONY: push-remote-part-cache
push-remote-part-cache:
	bash ./scripts/push-remote-part-cache.sh
.PHONY: benchmark-remote-part-prefetch-after
benchmark-remote-part-prefetch-after:
	bash ./scripts/benchmark-remote-part-prefetch-after.sh
.PHONY: review-remote-part-prefetch
review-remote-part-prefetch:
	bash ./scripts/review-remote-part-prefetch.sh
.PHONY: commit-remote-part-prefetch
commit-remote-part-prefetch:
	bash ./scripts/commit-remote-part-prefetch.sh

.PHONY: push-remote-part-prefetch
push-remote-part-prefetch:
	bash ./scripts/push-remote-part-prefetch.sh
.PHONY: benchmark-sql-ip-types-before
benchmark-sql-ip-types-before:
	bash ./scripts/benchmark-sql-ip-types-before.sh

.PHONY: test-sql-ip-types
test-sql-ip-types:
	bash ./scripts/test-sql-ip-types.sh

.PHONY: test-sql-ip-types-integration
test-sql-ip-types-integration:
	bash ./scripts/test-sql-ip-types-integration.sh

.PHONY: format-sql-ip-types
format-sql-ip-types:
	bash ./scripts/format-sql-ip-types.sh

.PHONY: race-sql-ip-types
race-sql-ip-types:
	bash ./scripts/race-sql-ip-types.sh

.PHONY: vet-sql-ip-types
vet-sql-ip-types:
	bash ./scripts/vet-sql-ip-types.sh

.PHONY: check-sql-ip-types
check-sql-ip-types:
	bash ./scripts/check-sql-ip-types.sh

.PHONY: review-sql-ip-types
review-sql-ip-types:
	bash ./scripts/review-sql-ip-types.sh

.PHONY: commit-sql-ip-types
commit-sql-ip-types:
	bash ./scripts/commit-sql-ip-types.sh

.PHONY: push-sql-ip-types
push-sql-ip-types:
	bash ./scripts/push-sql-ip-types.sh

.PHONY: benchmark-sql-ip-types-after
benchmark-sql-ip-types-after:
	bash ./scripts/benchmark-sql-ip-types-after.sh
.PHONY: format-tr017 test-tr017 benchmark-tr017-before benchmark-tr017-after commit-tr017 push-tr017 format-ch009 test-ch009 test-ch009-race benchmark-ch009-before benchmark-ch009-after status-ch009 commit-ch009 push-ch009

format-ch009:
	bash ./scripts/format-ch009.sh

test-ch009:
	bash ./scripts/test-ch009.sh

test-ch009-race:
	bash ./scripts/test-ch009-race.sh

benchmark-ch009-before:
	bash ./scripts/benchmark-ch009-before.sh

benchmark-ch009-after:
	bash ./scripts/benchmark-ch009-after.sh

status-ch009:
	bash ./scripts/status-ch009.sh

commit-ch009:
	bash ./scripts/commit-ch009.sh

push-ch009:
	bash ./scripts/push-ch009.sh

test-mz04:
	bash ./scripts/test-mz04.sh

format-mz04:
	bash ./scripts/format-mz04.sh

test-mz04-race:
	bash ./scripts/test-mz04-race.sh

test-mz04-full:
	bash ./scripts/test-mz04-full.sh

benchmark-mz04-before:
	bash ./scripts/benchmark-mz04-before.sh

benchmark-mz04-after:
	bash ./scripts/benchmark-mz04-after.sh

status-mz04:
	bash ./scripts/status-mz04.sh

commit-mz04:
	bash ./scripts/commit-mz04.sh

push-mz04:
	bash ./scripts/push-mz04.sh

test-ch024:
	bash ./scripts/test-ch024.sh

format-ch024:
	bash ./scripts/format-ch024.sh

test-ch024-race:
	bash ./scripts/test-ch024-race.sh

test-ch024-full:
	bash ./scripts/test-ch024-full.sh

benchmark-ch024-before:
	bash ./scripts/benchmark-ch024-before.sh

benchmark-ch024-after:
	bash ./scripts/benchmark-ch024-after.sh

status-ch024:
	bash ./scripts/status-ch024.sh

commit-ch024:
	bash ./scripts/commit-ch024.sh

push-ch024:
	bash ./scripts/push-ch024.sh



format-tr017:
	bash ./scripts/format-tr017.sh

test-tr017:
	go test ./hat/hatSql -run '^TestTR017' -count=1

benchmark-tr017-before:
	bash ./scripts/benchmark-tr017.sh

benchmark-tr017-after:
	bash ./scripts/benchmark-tr017.sh

commit-tr017:
	bash ./scripts/commit-tr017.sh

push-tr017:
	bash ./scripts/push-tr017.sh
format-mz027:
	bash ./scripts/format-mz027.sh

test-mz027:
	bash ./scripts/test-mz027.sh

benchmark-mz027:
	bash ./scripts/benchmark-mz027.sh

test-mz027-race:
	bash ./scripts/test-mz027-race.sh

test-mz027-full:
	bash ./scripts/test-mz027-full.sh

status-mz027:
	bash ./scripts/status-mz027.sh

commit-mz027:
	bash ./scripts/commit-mz027.sh

push-mz027:
	bash ./scripts/push-mz027.sh

test-mz025:
	bash ./scripts/test-mz025.sh

format-mz025:
	bash ./scripts/format-mz025.sh

test-mz025-race:
	bash ./scripts/test-mz025-race.sh

test-mz025-full:
	bash ./scripts/test-mz025-full.sh

benchmark-mz025:
	bash ./scripts/benchmark-mz025.sh

status-mz025:
	bash ./scripts/status-mz025.sh

commit-mz025:
	bash ./scripts/commit-mz025.sh

push-mz025:
	bash ./scripts/push-mz025.sh

test-mz008:
	bash ./scripts/test-mz008.sh

format-mz008:
	bash ./scripts/format-mz008.sh

test-mz008-race:
	bash ./scripts/test-mz008-race.sh

test-mz008-full:
	bash ./scripts/test-mz008-full.sh

benchmark-mz008:
	bash ./scripts/benchmark-mz008.sh

status-mz008:
	bash ./scripts/status-mz008.sh

commit-mz008:
	bash ./scripts/commit-mz008.sh

push-mz008:
	bash ./scripts/push-mz008.sh

test-tr016:
	bash ./scripts/test-tr016.sh

benchmark-tr016:
	bash ./scripts/benchmark-tr016.sh

format-tr016:
	bash ./scripts/format-tr016.sh

test-tr016-race:
	bash ./scripts/test-tr016-race.sh

test-tr016-full:
	bash ./scripts/test-tr016-full.sh

status-tr016:
	bash ./scripts/status-tr016.sh

review-tr016:
	bash ./scripts/review-tr016.sh

commit-tr016:
	bash ./scripts/commit-tr016.sh

push-tr016:
	bash ./scripts/push-tr016.sh

test-mz026-snapshot-export:
	bash ./scripts/test-mz026-snapshot-export.sh

format-mz026:
	bash ./scripts/format-mz026.sh

test-mz026-race:
	bash ./scripts/test-mz026-race.sh

test-mz026-full:
	bash ./scripts/test-mz026-full.sh

benchmark-mz026:
	bash ./scripts/benchmark-mz026.sh

status-mz026:
	bash ./scripts/status-mz026.sh

review-mz026:
	bash ./scripts/review-mz026.sh

commit-mz026:
	bash ./scripts/commit-mz026.sh

push-mz026:
	bash ./scripts/push-mz026.sh
.PHONY: test-ch022-explain-pruning
test-ch022-explain-pruning:
	@bash ./scripts/test-ch022-explain-pruning.sh

.PHONY: benchmark-ch022-explain-pruning
benchmark-ch022-explain-pruning:
	@bash ./scripts/benchmark-ch022-explain-pruning.sh

.PHONY: format-ch022
format-ch022:
	@bash ./scripts/format-ch022.sh

.PHONY: test-ch022-race
test-ch022-race:
	@bash ./scripts/test-ch022-race.sh

.PHONY: test-ch022-full
test-ch022-full:
	@bash ./scripts/test-ch022-full.sh

.PHONY: review-ch022
review-ch022:
	@bash ./scripts/review-ch022.sh

.PHONY: commit-ch022
commit-ch022:
	@bash ./scripts/commit-ch022.sh

.PHONY: push-ch022
push-ch022:
	@bash ./scripts/push-ch022.sh

benchmark-tr033:
	@bash scripts/benchmark-tr033.sh
test-tr033:
	@bash scripts/test-tr033.sh
format-tr033:
	@bash scripts/format-tr033.sh

test-tr033-race:
	@bash scripts/test-tr033-race.sh

test-tr033-full:
	@bash scripts/test-tr033-full.sh

review-tr033:
	@bash scripts/review-tr033.sh

commit-tr033:
	@bash scripts/commit-tr033.sh

push-tr033:
	@bash scripts/push-tr033.sh
benchmark-ch050-baseline:
	@bash scripts/benchmark-ch050-baseline.sh

benchmark-ch050-rowbinary-import:
	@bash scripts/benchmark-ch050-rowbinary-import.sh

format-ch050-rowbinary-import:
	@bash scripts/format-ch050-rowbinary-import.sh

measure-ch050-rowbinary-import:
	@bash scripts/measure-ch050-rowbinary-import.sh

review-ch050-rowbinary-import:
	@bash scripts/review-ch050-rowbinary-import.sh

commit-ch050-rowbinary-import:
	@bash scripts/commit-ch050-rowbinary-import.sh

push-ch050-rowbinary-import:
	@bash scripts/push-ch050-rowbinary-import.sh

test-tr015:
	@bash scripts/test-tr015.sh

benchmark-tr015:
	@bash scripts/benchmark-tr015.sh

format-tr015:
	@bash scripts/format-tr015.sh

commit-tr015:
	@bash scripts/commit-tr015.sh

push-tr015:
	@bash scripts/push-tr015.sh
test-mz050:
	@bash scripts/test-mz050.sh

format-mz050:
	@bash scripts/format-mz050.sh

benchmark-mz050:
	@bash scripts/benchmark-mz050.sh

race-mz050:
	@bash scripts/race-mz050.sh

vet-mz050:
	@bash scripts/vet-mz050.sh

commit-mz050:
	@bash scripts/commit-mz050.sh

push-mz050:
	@bash scripts/push-mz050.sh

test-mz018-source-frontier:
	@bash scripts/test-mz018-source-frontier.sh

format-mz018-source-frontier:
	@bash scripts/format-mz018-source-frontier.sh

benchmark-mz018-source-frontier:
	@bash scripts/benchmark-mz018-source-frontier.sh

race-mz018-source-frontier:
	@bash scripts/race-mz018-source-frontier.sh

vet-mz018-source-frontier:
	@bash scripts/vet-mz018-source-frontier.sh

commit-mz018-source-frontier:
	@bash scripts/commit-mz018-source-frontier.sh

push-mz018-source-frontier:
	@bash scripts/push-mz018-source-frontier.sh

test-tr036-read-only-transaction:
	@bash scripts/test-tr036-read-only-transaction.sh

format-tr036-read-only-transaction:
	@bash scripts/format-tr036-read-only-transaction.sh

benchmark-tr036-read-only-transaction:
	@bash scripts/benchmark-tr036-read-only-transaction.sh

race-tr036-read-only-transaction:
	@bash scripts/race-tr036-read-only-transaction.sh

vet-tr036-read-only-transaction:
	@bash scripts/vet-tr036-read-only-transaction.sh

commit-tr036-read-only-transaction:
	@bash scripts/commit-tr036-read-only-transaction.sh

push-tr036-read-only-transaction:
	@bash scripts/push-tr036-read-only-transaction.sh

test-ch019-materialized-view-budget:
	@bash scripts/test-ch019-materialized-view-budget.sh

format-ch019-materialized-view-budget:
	@bash scripts/format-ch019-materialized-view-budget.sh

benchmark-ch019-materialized-view-budget:
	@bash scripts/benchmark-ch019-materialized-view-budget.sh

race-ch019-materialized-view-budget:
	@bash scripts/race-ch019-materialized-view-budget.sh

vet-ch019-materialized-view-budget:
	@bash scripts/vet-ch019-materialized-view-budget.sh

commit-ch019-materialized-view-budget:
	@bash scripts/commit-ch019-materialized-view-budget.sh

push-ch019-materialized-view-budget:
	@bash scripts/push-ch019-materialized-view-budget.sh

.PHONY: test-ch030-json-path-program
test-ch030-json-path-program:
	@bash scripts/test-ch030-json-path-program.sh

.PHONY: benchmark-ch030-json-path-program
benchmark-ch030-json-path-program:
	@bash scripts/benchmark-ch030-json-path-program.sh

.PHONY: format-ch030-json-path-program
format-ch030-json-path-program:
	@bash scripts/format-ch030-json-path-program.sh

.PHONY: race-ch030-json-path-program
race-ch030-json-path-program:
	@bash scripts/race-ch030-json-path-program.sh

.PHONY: vet-ch030-json-path-program
vet-ch030-json-path-program:
	@bash scripts/vet-ch030-json-path-program.sh

.PHONY: commit-ch030-json-path-program
commit-ch030-json-path-program:
	@bash scripts/commit-ch030-json-path-program.sh

.PHONY: push-ch030-json-path-program
push-ch030-json-path-program:
	@bash scripts/push-ch030-json-path-program.sh

.PHONY: test-ch051-regex-program
test-ch051-regex-program:
	@bash scripts/test-ch051-regex-program.sh

.PHONY: benchmark-ch051-regex-program
benchmark-ch051-regex-program:
	@bash scripts/benchmark-ch051-regex-program.sh

.PHONY: format-ch051-regex-program
format-ch051-regex-program:
	@bash scripts/format-ch051-regex-program.sh

.PHONY: race-ch051-regex-program
race-ch051-regex-program:
	@bash scripts/race-ch051-regex-program.sh

.PHONY: vet-ch051-regex-program
vet-ch051-regex-program:
	@bash scripts/vet-ch051-regex-program.sh

.PHONY: commit-ch051-regex-program
commit-ch051-regex-program:
	@bash scripts/commit-ch051-regex-program.sh

.PHONY: push-ch051-regex-program
push-ch051-regex-program:
	@bash scripts/push-ch051-regex-program.sh

.PHONY: test-ch052-temporal-program
test-ch052-temporal-program:
	@bash scripts/test-ch052-temporal-program.sh

.PHONY: benchmark-ch052-temporal-program
benchmark-ch052-temporal-program:
	@bash scripts/benchmark-ch052-temporal-program.sh

.PHONY: format-ch052-temporal-program
format-ch052-temporal-program:
	@bash scripts/format-ch052-temporal-program.sh

.PHONY: race-ch052-temporal-program
race-ch052-temporal-program:
	@bash scripts/race-ch052-temporal-program.sh

.PHONY: vet-ch052-temporal-program
vet-ch052-temporal-program:
	@bash scripts/vet-ch052-temporal-program.sh

.PHONY: commit-ch052-temporal-program
commit-ch052-temporal-program:
	@bash scripts/commit-ch052-temporal-program.sh

.PHONY: push-ch052-temporal-program
push-ch052-temporal-program:
	@bash scripts/push-ch052-temporal-program.sh

commit-mz050-push-wrapper:
	@bash scripts/commit-mz050-push-wrapper.sh

.PHONY: test-ch053-in-program
test-ch053-in-program:
	@bash scripts/test-ch053-in-program.sh

.PHONY: benchmark-ch053-in-program
benchmark-ch053-in-program:
	@bash scripts/benchmark-ch053-in-program.sh

.PHONY: format-ch053-in-program
format-ch053-in-program:
	@bash scripts/format-ch053-in-program.sh

.PHONY: race-ch053-in-program
race-ch053-in-program:
	@bash scripts/race-ch053-in-program.sh

.PHONY: vet-ch053-in-program
vet-ch053-in-program:
	@bash scripts/vet-ch053-in-program.sh

.PHONY: commit-ch053-in-program
commit-ch053-in-program:
	@bash scripts/commit-ch053-in-program.sh

.PHONY: push-ch053-in-program
push-ch053-in-program:
	@bash scripts/push-ch053-in-program.sh

.PHONY: test-ch054-in-search
test-ch054-in-search:
	@bash scripts/test-ch054-in-search.sh

.PHONY: benchmark-ch054-in-search
benchmark-ch054-in-search:
	@bash scripts/benchmark-ch054-in-search.sh

.PHONY: format-ch054-in-search
format-ch054-in-search:
	@bash scripts/format-ch054-in-search.sh

.PHONY: race-ch054-in-search
race-ch054-in-search:
	@bash scripts/race-ch054-in-search.sh

.PHONY: vet-ch054-in-search
vet-ch054-in-search:
	@bash scripts/vet-ch054-in-search.sh

.PHONY: commit-ch054-in-search
commit-ch054-in-search:
	@bash scripts/commit-ch054-in-search.sh

.PHONY: push-ch054-in-search
push-ch054-in-search:
	@bash scripts/push-ch054-in-search.sh
.PHONY: benchmark-ch055-between
benchmark-ch055-between:
	bash ./scripts/benchmark-ch055-between.sh

.PHONY: test-ch055-between
test-ch055-between:
	bash ./scripts/test-ch055-between.sh

.PHONY: format-ch055-between
format-ch055-between:
	bash ./scripts/format-ch055-between.sh

.PHONY: race-ch055-between
race-ch055-between:
	bash ./scripts/race-ch055-between.sh

.PHONY: vet-ch055-between
vet-ch055-between:
	bash ./scripts/vet-ch055-between.sh

.PHONY: commit-ch055-between
commit-ch055-between:
	bash ./scripts/commit-ch055-between.sh

.PHONY: push-ch055-between
push-ch055-between:
	bash ./scripts/push-ch055-between.sh

.PHONY: benchmark-ch056-like
benchmark-ch056-like:
	bash ./scripts/benchmark-ch056-like.sh

.PHONY: test-ch056-like
test-ch056-like:
	bash ./scripts/test-ch056-like.sh

.PHONY: format-ch056-like
format-ch056-like:
	bash ./scripts/format-ch056-like.sh

.PHONY: race-ch056-like
race-ch056-like:
	bash ./scripts/race-ch056-like.sh

.PHONY: vet-ch056-like
vet-ch056-like:
	bash ./scripts/vet-ch056-like.sh

.PHONY: commit-ch056-like
commit-ch056-like:
	bash ./scripts/commit-ch056-like.sh

.PHONY: push-ch056-like
push-ch056-like:
	bash ./scripts/push-ch056-like.sh

.PHONY: test-sql-mutation-idempotency
test-sql-mutation-idempotency:
	bash ./scripts/test-sql-mutation-idempotency.sh

.PHONY: benchmark-sql-mutation-idempotency
benchmark-sql-mutation-idempotency:
	bash ./scripts/benchmark-sql-mutation-idempotency.sh

.PHONY: format-sql-mutation-idempotency
format-sql-mutation-idempotency:
	bash ./scripts/format-sql-mutation-idempotency.sh

.PHONY: race-sql-mutation-idempotency
race-sql-mutation-idempotency:
	bash ./scripts/race-sql-mutation-idempotency.sh

.PHONY: vet-sql-mutation-idempotency
vet-sql-mutation-idempotency:
	bash ./scripts/vet-sql-mutation-idempotency.sh

.PHONY: review-sql-mutation-idempotency
review-sql-mutation-idempotency:
	bash ./scripts/review-sql-mutation-idempotency.sh

.PHONY: commit-sql-mutation-idempotency
commit-sql-mutation-idempotency:
	bash ./scripts/commit-sql-mutation-idempotency.sh

.PHONY: push-sql-mutation-idempotency
push-sql-mutation-idempotency:
	bash ./scripts/push-sql-mutation-idempotency.sh

.PHONY: test-tr038-transaction-timeout
test-tr038-transaction-timeout:
	bash ./scripts/test-tr038-transaction-timeout.sh

.PHONY: format-tr038-transaction-timeout
format-tr038-transaction-timeout:
	bash ./scripts/format-tr038-transaction-timeout.sh

.PHONY: benchmark-tr038-transaction-timeout
benchmark-tr038-transaction-timeout:
	bash ./scripts/benchmark-tr038-transaction-timeout.sh

.PHONY: race-tr038-transaction-timeout
race-tr038-transaction-timeout:
	bash ./scripts/race-tr038-transaction-timeout.sh

.PHONY: vet-tr038-transaction-timeout
vet-tr038-transaction-timeout:
	bash ./scripts/vet-tr038-transaction-timeout.sh

.PHONY: review-tr038-transaction-timeout
review-tr038-transaction-timeout:
	bash ./scripts/review-tr038-transaction-timeout.sh

.PHONY: commit-tr038-transaction-timeout
commit-tr038-transaction-timeout:
	bash ./scripts/commit-tr038-transaction-timeout.sh

.PHONY: push-tr038-transaction-timeout
push-tr038-transaction-timeout:
	bash ./scripts/push-tr038-transaction-timeout.sh

.PHONY: test-tr004-replication-key-filter
test-tr004-replication-key-filter:
	bash ./scripts/test-tr004-replication-key-filter.sh

.PHONY: format-tr004-replication-key-filter
format-tr004-replication-key-filter:
	bash ./scripts/format-tr004-replication-key-filter.sh

.PHONY: benchmark-tr004-replication-key-filter
benchmark-tr004-replication-key-filter:
	bash ./scripts/benchmark-tr004-replication-key-filter.sh

.PHONY: race-tr004-replication-key-filter
race-tr004-replication-key-filter:
	bash ./scripts/race-tr004-replication-key-filter.sh

.PHONY: vet-tr004-replication-key-filter
vet-tr004-replication-key-filter:
	bash ./scripts/vet-tr004-replication-key-filter.sh

.PHONY: review-tr004-replication-key-filter
review-tr004-replication-key-filter:
	bash ./scripts/review-tr004-replication-key-filter.sh

.PHONY: commit-tr004-replication-key-filter
commit-tr004-replication-key-filter:
	bash ./scripts/commit-tr004-replication-key-filter.sh

.PHONY: push-tr004-replication-key-filter
push-tr004-replication-key-filter:
	bash ./scripts/push-tr004-replication-key-filter.sh

.PHONY: benchmark-tr018-zero-copy-row-binary
benchmark-tr018-zero-copy-row-binary:
	bash ./scripts/benchmark-tr018-zero-copy-row-binary.sh

.PHONY: test-tr018-zero-copy-row-binary
test-tr018-zero-copy-row-binary:
	bash ./scripts/test-tr018-zero-copy-row-binary.sh

.PHONY: format-tr018-zero-copy-row-binary
format-tr018-zero-copy-row-binary:
	bash ./scripts/format-tr018-zero-copy-row-binary.sh

.PHONY: race-tr018-zero-copy-row-binary
race-tr018-zero-copy-row-binary:
	bash ./scripts/race-tr018-zero-copy-row-binary.sh

.PHONY: vet-tr018-zero-copy-row-binary
vet-tr018-zero-copy-row-binary:
	bash ./scripts/vet-tr018-zero-copy-row-binary.sh

.PHONY: review-tr018-zero-copy-row-binary
review-tr018-zero-copy-row-binary:
	bash ./scripts/review-tr018-zero-copy-row-binary.sh

.PHONY: commit-tr018-zero-copy-row-binary
commit-tr018-zero-copy-row-binary:
	bash ./scripts/commit-tr018-zero-copy-row-binary.sh

.PHONY: push-tr018-zero-copy-row-binary
push-tr018-zero-copy-row-binary:
	bash ./scripts/push-tr018-zero-copy-row-binary.sh

.PHONY: test-tr026-bitmap-index
test-tr026-bitmap-index:
	bash ./scripts/test-tr026-bitmap-index.sh

.PHONY: optimization-tr026-dense-intersection-fixture-syntax test-tr026-dense-intersection-parity
optimization-tr026-dense-intersection-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/tr026_dense_intersection_candidate_test.go

test-tr026-dense-intersection-parity: optimization-tr026-dense-intersection-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestTR026BitmapIndexDenseIntersectionPrototype' \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/tr026-dense-container-intersection-20261207

.PHONY: format-tr026-bitmap-index
format-tr026-bitmap-index:
	bash ./scripts/format-tr026-bitmap-index.sh

.PHONY: race-tr026-bitmap-index
race-tr026-bitmap-index:
	bash ./scripts/race-tr026-bitmap-index.sh

.PHONY: vet-tr026-bitmap-index
vet-tr026-bitmap-index:
	bash ./scripts/vet-tr026-bitmap-index.sh

.PHONY: benchmark-tr026-bitmap-index
benchmark-tr026-bitmap-index:
	bash ./scripts/benchmark-tr026-bitmap-index.sh

.PHONY: benchmark-tr026-bitmap-intersection
benchmark-tr026-bitmap-intersection:
	bash ./scripts/benchmark-tr026-bitmap-intersection.sh


.PHONY: review-tr026-bitmap-index
review-tr026-bitmap-index:
	bash ./scripts/review-tr026-bitmap-index.sh

.PHONY: commit-tr026-bitmap-index
commit-tr026-bitmap-index:
	bash ./scripts/commit-tr026-bitmap-index.sh

.PHONY: push-tr026-bitmap-index
push-tr026-bitmap-index:
	bash ./scripts/push-tr026-bitmap-index.sh

.PHONY: test-ch025-token-postings
test-ch025-token-postings:
	bash ./scripts/test-ch025-token-postings.sh

.PHONY: benchmark-ch025-token-postings
benchmark-ch025-token-postings:
	bash ./scripts/benchmark-ch025-token-postings.sh

.PHONY: format-ch025-token-postings
format-ch025-token-postings:
	bash ./scripts/format-ch025-token-postings.sh

.PHONY: race-ch025-token-postings
race-ch025-token-postings:
	bash ./scripts/race-ch025-token-postings.sh

.PHONY: vet-ch025-token-postings
vet-ch025-token-postings:
	bash ./scripts/vet-ch025-token-postings.sh

.PHONY: report-ch025-token-postings-memory
report-ch025-token-postings-memory:
	bash ./scripts/report-ch025-token-postings-memory.sh

.PHONY: review-ch025-token-postings
review-ch025-token-postings:
	bash ./scripts/review-ch025-token-postings.sh

.PHONY: commit-ch025-token-postings
commit-ch025-token-postings:
	bash ./scripts/commit-ch025-token-postings.sh

.PHONY: push-ch025-token-postings
push-ch025-token-postings:
	bash ./scripts/push-ch025-token-postings.sh

.PHONY: test-chu48-ranked-full-text
test-chu48-ranked-full-text:
	bash ./scripts/test-chu48-ranked-full-text.sh

.PHONY: format-chu48-ranked-full-text
format-chu48-ranked-full-text:
	bash ./scripts/format-chu48-ranked-full-text.sh

.PHONY: benchmark-chu48-ranked-full-text
benchmark-chu48-ranked-full-text:
	bash ./scripts/benchmark-chu48-ranked-full-text.sh

.PHONY: race-chu48-ranked-full-text
race-chu48-ranked-full-text:
	bash ./scripts/race-chu48-ranked-full-text.sh

.PHONY: test-chu48-ranked-package
test-chu48-ranked-package:
	bash ./scripts/test-chu48-ranked-package.sh

.PHONY: optimization-chu48-ranked-output-reuse-fixture-syntax test-chu48-ranked-output-reuse-parity
optimization-chu48-ranked-output-reuse-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/chu48_ranked_output_reuse_candidate_test.go

test-chu48-ranked-output-reuse-parity: optimization-chu48-ranked-output-reuse-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestCHU48RankedOutputReuse(CandidateParity|HostGate)$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--verbose \
		--evidence recovery-artifacts/chu48-ranked-output-reuse-20261209

.PHONY: benchmark-chu48-ranked-output-reuse-aa
benchmark-chu48-ranked-output-reuse-aa: optimization-chu48-ranked-output-reuse-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode benchmark \
		--package ./hat/hatDataStructure \
		--bench '^BenchmarkCHU48RankedOutputReuseAA$$' \
		--benchtime 2s \
		--count 1 \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--verbose \
		--evidence recovery-artifacts/chu48-ranked-output-reuse-20261209

.PHONY: vet-chu48-ranked-full-text
vet-chu48-ranked-full-text:
	bash ./scripts/vet-chu48-ranked-full-text.sh

.PHONY: cleanup-hatrie-tmp-preview
cleanup-hatrie-tmp-preview:
	bash ./scripts/cleanup-hatrie-tmp.sh preview

.PHONY: benchmark-mz011-partition-frontier
benchmark-mz011-partition-frontier:
	bash ./scripts/benchmark-mz011-partition-frontier.sh

.PHONY: test-mz011-partition-frontier format-mz011-partition-frontier
test-mz011-partition-frontier:
	bash ./scripts/test-mz011-partition-frontier.sh

format-mz011-partition-frontier:
	bash ./scripts/format-mz011-partition-frontier.sh

.PHONY: test-mz011-package race-mz011-partition-frontier vet-mz011-partition-frontier verify-mz011-partition-frontier-docs
test-mz011-package:
	bash ./scripts/test-mz011-package.sh

race-mz011-partition-frontier:
	bash ./scripts/race-mz011-partition-frontier.sh

vet-mz011-partition-frontier:
	bash ./scripts/vet-mz011-partition-frontier.sh

verify-mz011-partition-frontier-docs:
	bash ./scripts/verify-mz011-docs.sh

.PHONY: review-mz011-partition-frontier stage-mz011-partition-frontier commit-mz011-partition-frontier push-mz011-partition-frontier
review-mz011-partition-frontier:
	bash ./scripts/review-mz011-partition-frontier.sh

stage-mz011-partition-frontier:
	bash ./scripts/stage-mz011-partition-frontier.sh

commit-mz011-partition-frontier:
	bash ./scripts/commit-mz011-partition-frontier.sh

push-mz011-partition-frontier:
	bash ./scripts/push-mz011-partition-frontier.sh




.PHONY: benchmark-mu019-source-transaction-envelope
benchmark-mu019-source-transaction-envelope:
	bash ./scripts/benchmark-mu019-source-transaction-envelope.sh

.PHONY: test-mu019-source-transaction-envelope
test-mu019-source-transaction-envelope:
	bash ./scripts/test-mu019-source-transaction-envelope.sh

.PHONY: test-mu019-legacy-source-contract
test-mu019-legacy-source-contract:
	bash ./scripts/test-mu019-legacy-source-contract.sh

.PHONY: format-mu019-source-transaction-envelope
format-mu019-source-transaction-envelope:
	bash ./scripts/format-mu019-source-transaction-envelope.sh

.PHONY: test-mu019-package
test-mu019-package:
	bash ./scripts/test-mu019-package.sh

.PHONY: race-mu019-source-transaction-envelope
race-mu019-source-transaction-envelope:
	bash ./scripts/race-mu019-source-transaction-envelope.sh

.PHONY: vet-mu019-source-transaction-envelope
vet-mu019-source-transaction-envelope:
	bash ./scripts/vet-mu019-source-transaction-envelope.sh

.PHONY: review-mu019-source-transaction-envelope
review-mu019-source-transaction-envelope:
	bash ./scripts/review-mu019-source-transaction-envelope.sh

.PHONY: stage-mu019-source-transaction-envelope
stage-mu019-source-transaction-envelope:
	bash ./scripts/stage-mu019-source-transaction-envelope.sh

.PHONY: commit-mu019-source-transaction-envelope
commit-mu019-source-transaction-envelope:
	bash ./scripts/commit-mu019-source-transaction-envelope.sh

.PHONY: push-mu019-source-transaction-envelope
push-mu019-source-transaction-envelope:
	bash ./scripts/push-mu019-source-transaction-envelope.sh

.PHONY: inspect-product-gap-sequence
.PHONY: benchmark-mu020-secret-resources
benchmark-mu020-secret-resources:
	bash ./scripts/benchmark-mu020-secret-resources.sh

.PHONY: test-mu020-secret-resources
test-mu020-secret-resources:
	bash ./scripts/test-mu020-secret-resources.sh


.PHONY: format-mu020-secret-resources
format-mu020-secret-resources:
	bash ./scripts/format-mu020-secret-resources.sh

.PHONY: test-mu020-package
test-mu020-package:
	bash ./scripts/test-mu020-package.sh

.PHONY: race-mu020-secret-resources
race-mu020-secret-resources:
	bash ./scripts/race-mu020-secret-resources.sh

.PHONY: vet-mu020-secret-resources
vet-mu020-secret-resources:
	bash ./scripts/vet-mu020-secret-resources.sh

.PHONY: cleanup-hatrie-tmp-apply
cleanup-hatrie-tmp-apply:
	bash ./scripts/cleanup-hatrie-tmp.sh apply

.PHONY: test-cleanup-hatrie-tmp
test-cleanup-hatrie-tmp:
	bash ./scripts/test-cleanup-hatrie-tmp.sh

.PHONY: review-cleanup-hatrie-tmp stage-cleanup-hatrie-tmp commit-cleanup-hatrie-tmp push-cleanup-hatrie-tmp
review-cleanup-hatrie-tmp:
	bash ./scripts/review-cleanup-hatrie-tmp.sh

stage-cleanup-hatrie-tmp:
	bash ./scripts/stage-cleanup-hatrie-tmp.sh

commit-cleanup-hatrie-tmp:
	bash ./scripts/commit-cleanup-hatrie-tmp.sh

push-cleanup-hatrie-tmp:
	bash ./scripts/push-cleanup-hatrie-tmp.sh


.PHONY: review-chu48-ranked-full-text
review-chu48-ranked-full-text:
	bash ./scripts/review-chu48-ranked-full-text.sh

.PHONY: stage-chu48-ranked-full-text
stage-chu48-ranked-full-text:
	bash ./scripts/stage-chu48-ranked-full-text.sh

.PHONY: commit-chu48-ranked-full-text
commit-chu48-ranked-full-text:
	bash ./scripts/commit-chu48-ranked-full-text.sh

.PHONY: push-chu48-ranked-full-text
push-chu48-ranked-full-text:
	bash ./scripts/push-chu48-ranked-full-text.sh

.PHONY: test-mu012-arrangement-explain
test-mu012-arrangement-explain:
	bash ./scripts/test-mu012-arrangement-explain.sh

.PHONY: format-mu012-arrangement-explain
format-mu012-arrangement-explain:
	bash ./scripts/format-mu012-arrangement-explain.sh

.PHONY: test-mu012-arrangement-package
test-mu012-arrangement-package:
	bash ./scripts/test-mu012-arrangement-package.sh

.PHONY: race-mu012-arrangement-explain
race-mu012-arrangement-explain:
	bash ./scripts/race-mu012-arrangement-explain.sh

.PHONY: vet-mu012-arrangement-explain
vet-mu012-arrangement-explain:
	bash ./scripts/vet-mu012-arrangement-explain.sh

.PHONY: benchmark-mu012-arrangement-explain
benchmark-mu012-arrangement-explain:
	bash ./scripts/benchmark-mu012-arrangement-explain.sh

.PHONY: review-mu012-arrangement-explain
review-mu012-arrangement-explain:
	bash ./scripts/review-mu012-arrangement-explain.sh

.PHONY: stage-mu012-arrangement-explain
stage-mu012-arrangement-explain:
	bash ./scripts/stage-mu012-arrangement-explain.sh

.PHONY: commit-mu012-arrangement-explain
commit-mu012-arrangement-explain:
	bash ./scripts/commit-mu012-arrangement-explain.sh

.PHONY: push-mu012-arrangement-explain
push-mu012-arrangement-explain:
	bash ./scripts/push-mu012-arrangement-explain.sh

.PHONY: format-mu013-cardinality-estimates
format-mu013-cardinality-estimates:
	bash ./scripts/format-mu013-cardinality-estimates.sh

.PHONY: test-mu013-cardinality-estimates
test-mu013-cardinality-estimates:
	bash ./scripts/test-mu013-cardinality-estimates.sh

.PHONY: benchmark-mu013-cardinality-estimates
benchmark-mu013-cardinality-estimates:
	bash ./scripts/benchmark-mu013-cardinality-estimates.sh

.PHONY: test-mu013-cardinality-package
test-mu013-cardinality-package:
	bash ./scripts/test-mu013-cardinality-package.sh

.PHONY: race-mu013-cardinality-estimates
race-mu013-cardinality-estimates:
	bash ./scripts/race-mu013-cardinality-estimates.sh

.PHONY: vet-mu013-cardinality-estimates
vet-mu013-cardinality-estimates:
	bash ./scripts/vet-mu013-cardinality-estimates.sh

.PHONY: test-mu013-all
test-mu013-all:
	bash ./scripts/test-mu013-all.sh

.PHONY: review-mu013-cardinality-estimates
review-mu013-cardinality-estimates:
	bash ./scripts/review-mu013-cardinality-estimates.sh

.PHONY: stage-mu013-cardinality-estimates
stage-mu013-cardinality-estimates:
	bash ./scripts/stage-mu013-cardinality-estimates.sh

.PHONY: commit-mu013-cardinality-estimates
commit-mu013-cardinality-estimates:
	bash ./scripts/commit-mu013-cardinality-estimates.sh

.PHONY: push-mu013-cardinality-estimates
push-mu013-cardinality-estimates:
	bash ./scripts/push-mu013-cardinality-estimates.sh

.PHONY: benchmark-mu014-baseline
benchmark-mu014-baseline:
	bash ./scripts/benchmark-mu014-baseline.sh

.PHONY: format-mu014-object-dependency-catalog
format-mu014-object-dependency-catalog:
	bash ./scripts/format-mu014-object-dependency-catalog.sh

.PHONY: test-mu014-object-dependency-catalog
test-mu014-object-dependency-catalog:
	bash ./scripts/test-mu014-object-dependency-catalog.sh

.PHONY: benchmark-mu014-object-dependency-catalog
benchmark-mu014-object-dependency-catalog:
	bash ./scripts/benchmark-mu014-object-dependency-catalog.sh

.PHONY: test-mu014-object-dependency-package
test-mu014-object-dependency-package:
	bash ./scripts/test-mu014-object-dependency-package.sh

.PHONY: race-mu014-object-dependency-catalog
race-mu014-object-dependency-catalog:
	bash ./scripts/race-mu014-object-dependency-catalog.sh

.PHONY: vet-mu014-object-dependency-catalog
vet-mu014-object-dependency-catalog:
	bash ./scripts/vet-mu014-object-dependency-catalog.sh

.PHONY: stage-mu014-object-dependency-catalog
stage-mu014-object-dependency-catalog:
	bash ./scripts/stage-mu014-object-dependency-catalog.sh

.PHONY: commit-mu014-object-dependency-catalog
commit-mu014-object-dependency-catalog:
	bash ./scripts/commit-mu014-object-dependency-catalog.sh

.PHONY: push-mu014-object-dependency-catalog
push-mu014-object-dependency-catalog:
	bash ./scripts/push-mu014-object-dependency-catalog.sh

.PHONY: format-mu015-source-status-catalog
format-mu015-source-status-catalog:
	bash ./scripts/format-mu015-source-status-catalog.sh

.PHONY: test-mu015-source-status-catalog
test-mu015-source-status-catalog:
	bash ./scripts/test-mu015-source-status-catalog.sh

.PHONY: benchmark-mu015-source-status-catalog
benchmark-mu015-source-status-catalog:
	bash ./scripts/benchmark-mu015-source-status-catalog.sh

.PHONY: test-mu015-source-status-package
test-mu015-source-status-package:
	bash ./scripts/test-mu015-source-status-package.sh

.PHONY: race-mu015-source-status-catalog
race-mu015-source-status-catalog:
	bash ./scripts/race-mu015-source-status-catalog.sh

.PHONY: vet-mu015-source-status-catalog
vet-mu015-source-status-catalog:
	bash ./scripts/vet-mu015-source-status-catalog.sh

.PHONY: stage-mu015-source-status-catalog
stage-mu015-source-status-catalog:
	bash ./scripts/stage-mu015-source-status-catalog.sh

.PHONY: commit-mu015-source-status-catalog
commit-mu015-source-status-catalog:
	bash ./scripts/commit-mu015-source-status-catalog.sh

.PHONY: push-mu015-source-status-catalog
push-mu015-source-status-catalog:
	bash ./scripts/push-mu015-source-status-catalog.sh

.PHONY: test-mu016-transactional-views
test-mu016-transactional-views:
	bash ./scripts/test-mu016-transactional-views.sh

.PHONY: benchmark-mu016-baseline
benchmark-mu016-baseline:
	bash ./scripts/benchmark-mu016-baseline.sh

.PHONY: benchmark-mu016-transactional-views
benchmark-mu016-transactional-views:
	bash ./scripts/benchmark-mu016-transactional-views.sh

.PHONY: format-mu016-transactional-views
format-mu016-transactional-views:
	bash ./scripts/format-mu016-transactional-views.sh

.PHONY: test-mu016-transactional-view-package
test-mu016-transactional-view-package:
	bash ./scripts/test-mu016-transactional-view-package.sh

.PHONY: race-mu016-transactional-views
race-mu016-transactional-views:
	bash ./scripts/race-mu016-transactional-views.sh

.PHONY: vet-mu016-transactional-views
vet-mu016-transactional-views:
	bash ./scripts/vet-mu016-transactional-views.sh

.PHONY: stage-mu016-transactional-views
stage-mu016-transactional-views:
	bash ./scripts/stage-mu016-transactional-views.sh

.PHONY: commit-mu016-transactional-views
commit-mu016-transactional-views:
	bash ./scripts/commit-mu016-transactional-views.sh

.PHONY: push-mu016-transactional-views
push-mu016-transactional-views:
	bash ./scripts/push-mu016-transactional-views.sh

.PHONY: test-mu017-frontier-backfill
test-mu017-frontier-backfill:
	bash ./scripts/test-mu017-frontier-backfill.sh

.PHONY: benchmark-mu017-baseline
benchmark-mu017-baseline:
	bash ./scripts/benchmark-mu017-baseline.sh

.PHONY: benchmark-mu017-frontier-backfill
benchmark-mu017-frontier-backfill:
	bash ./scripts/benchmark-mu017-frontier-backfill.sh

.PHONY: format-mu017-frontier-backfill
format-mu017-frontier-backfill:
	bash ./scripts/format-mu017-frontier-backfill.sh

.PHONY: test-mu017-frontier-backfill-package
test-mu017-frontier-backfill-package:
	bash ./scripts/test-mu017-frontier-backfill-package.sh

.PHONY: race-mu017-frontier-backfill
race-mu017-frontier-backfill:
	bash ./scripts/race-mu017-frontier-backfill.sh

.PHONY: vet-mu017-frontier-backfill
vet-mu017-frontier-backfill:
	bash ./scripts/vet-mu017-frontier-backfill.sh

.PHONY: stage-mu017-frontier-backfill
stage-mu017-frontier-backfill:
	bash ./scripts/stage-mu017-frontier-backfill.sh

.PHONY: commit-mu017-frontier-backfill
commit-mu017-frontier-backfill:
	bash ./scripts/commit-mu017-frontier-backfill.sh

.PHONY: push-mu017-frontier-backfill
push-mu017-frontier-backfill:
	bash ./scripts/push-mu017-frontier-backfill.sh

.PHONY: test-mu018-exactly-once-sink
test-mu018-exactly-once-sink:
	bash ./scripts/test-mu018-exactly-once-sink.sh

.PHONY: benchmark-mu018-baseline
benchmark-mu018-baseline:
	bash ./scripts/benchmark-mu018-baseline.sh

.PHONY: format-mu018-exactly-once-sink
format-mu018-exactly-once-sink:
	bash ./scripts/format-mu018-exactly-once-sink.sh

.PHONY: benchmark-mu018-exactly-once-sink
benchmark-mu018-exactly-once-sink:
	bash ./scripts/benchmark-mu018-exactly-once-sink.sh

.PHONY: test-mu018-package
test-mu018-package:
	bash ./scripts/test-mu018-package.sh

.PHONY: race-mu018-exactly-once-sink
race-mu018-exactly-once-sink:
	bash ./scripts/race-mu018-exactly-once-sink.sh

.PHONY: vet-mu018-exactly-once-sink
vet-mu018-exactly-once-sink:
	bash ./scripts/vet-mu018-exactly-once-sink.sh

.PHONY: benchmark-mu018-durable-sink
benchmark-mu018-durable-sink:
	bash ./scripts/benchmark-mu018-durable-sink.sh

.PHONY: review-mu018-exactly-once-sink
review-mu018-exactly-once-sink:
	bash ./scripts/review-mu018-exactly-once-sink.sh

.PHONY: stage-mu018-exactly-once-sink
stage-mu018-exactly-once-sink:
	bash ./scripts/stage-mu018-exactly-once-sink.sh

.PHONY: commit-mu018-exactly-once-sink
commit-mu018-exactly-once-sink:
	bash ./scripts/commit-mu018-exactly-once-sink.sh

.PHONY: push-mu018-exactly-once-sink
push-mu018-exactly-once-sink:
	bash ./scripts/push-mu018-exactly-once-sink.sh





.PHONY: benchmark-mu015-baseline
benchmark-mu015-baseline:
	bash ./scripts/benchmark-mu015-baseline.sh

.PHONY: test-mz043-operator-frontier
test-mz043-operator-frontier:
	bash ./scripts/test-mz043-operator-frontier.sh

.PHONY: format-mz043-operator-frontier
format-mz043-operator-frontier:
	bash ./scripts/format-mz043-operator-frontier.sh

.PHONY: benchmark-mz043-operator-frontier
benchmark-mz043-operator-frontier:
	bash ./scripts/benchmark-mz043-operator-frontier.sh

.PHONY: review-mz043-operator-frontier
review-mz043-operator-frontier:
	bash ./scripts/review-mz043-operator-frontier.sh

.PHONY: race-mz043-operator-frontier
race-mz043-operator-frontier:
	bash ./scripts/race-mz043-operator-frontier.sh

.PHONY: vet-mz043-operator-frontier
vet-mz043-operator-frontier:
	bash ./scripts/vet-mz043-operator-frontier.sh

.PHONY: test-mz043-restore-regression
test-mz043-restore-regression:
	bash ./scripts/test-mz043-restore-regression.sh

.PHONY: commit-mz043-operator-frontier
commit-mz043-operator-frontier:
	bash ./scripts/commit-mz043-operator-frontier.sh

.PHONY: push-mz043-operator-frontier
push-mz043-operator-frontier:
	bash ./scripts/push-mz043-operator-frontier.sh


.PHONY: test-tr047-object-grants
test-tr047-object-grants:
	bash ./scripts/test-tr047-object-grants.sh

.PHONY: format-tr047-object-grants
format-tr047-object-grants:
	bash ./scripts/format-tr047-object-grants.sh
.PHONY: benchmark-tr047-object-grants
benchmark-tr047-object-grants:
	bash ./scripts/benchmark-tr047-object-grants.sh
.PHONY: race-tr047-object-grants
race-tr047-object-grants:
	bash ./scripts/race-tr047-object-grants.sh

.PHONY: vet-tr047-object-grants
vet-tr047-object-grants:
	bash ./scripts/vet-tr047-object-grants.sh

.PHONY: review-tr047-object-grants
review-tr047-object-grants:
	bash ./scripts/review-tr047-object-grants.sh

.PHONY: commit-tr047-object-grants
commit-tr047-object-grants:
	bash ./scripts/commit-tr047-object-grants.sh

.PHONY: push-tr047-object-grants
push-tr047-object-grants:
	bash ./scripts/push-tr047-object-grants.sh
.PHONY: test-tr048-audit-sampling
test-tr048-audit-sampling:
	bash ./scripts/test-tr048-audit-sampling.sh
.PHONY: format-tr048-audit-sampling
format-tr048-audit-sampling:
	bash ./scripts/format-tr048-audit-sampling.sh
.PHONY: benchmark-tr048-audit-sampling
benchmark-tr048-audit-sampling:
	bash ./scripts/benchmark-tr048-audit-sampling.sh
.PHONY: race-tr048-audit-sampling
race-tr048-audit-sampling:
	bash ./scripts/race-tr048-audit-sampling.sh

.PHONY: vet-tr048-audit-sampling
vet-tr048-audit-sampling:
	bash ./scripts/vet-tr048-audit-sampling.sh

.PHONY: review-tr048-audit-sampling
review-tr048-audit-sampling:
	bash ./scripts/review-tr048-audit-sampling.sh

.PHONY: commit-tr048-audit-sampling
commit-tr048-audit-sampling:
	bash ./scripts/commit-tr048-audit-sampling.sh

.PHONY: push-tr048-audit-sampling
push-tr048-audit-sampling:
	bash ./scripts/push-tr048-audit-sampling.sh
.PHONY: inspect-client-sdk
inspect-client-sdk:
	bash ./scripts/inspect-client-sdk.sh
.PHONY: test-c166-string-bloom-in
test-c166-string-bloom-in:
	bash ./scripts/test-c166-string-bloom-in.sh

.PHONY: benchmark-c166-string-bloom-in
benchmark-c166-string-bloom-in:
	bash ./scripts/benchmark-c166-string-bloom-in.sh

.PHONY: format-c166-string-bloom-in
format-c166-string-bloom-in:
	bash ./scripts/format-c166-string-bloom-in.sh

.PHONY: review-c166-string-bloom-in
review-c166-string-bloom-in:
	bash ./scripts/review-c166-string-bloom-in.sh

.PHONY: commit-c166-string-bloom-in
commit-c166-string-bloom-in:
	bash ./scripts/commit-c166-string-bloom-in.sh

.PHONY: push-c166-string-bloom-in
push-c166-string-bloom-in:
	bash ./scripts/push-c166-string-bloom-in.sh

.PHONY: test-ch021-ordered-limit
test-ch021-ordered-limit:
	bash ./scripts/test-ch021-ordered-limit.sh

.PHONY: benchmark-ch021-ordered-limit
benchmark-ch021-ordered-limit:
	bash ./scripts/benchmark-ch021-ordered-limit.sh

.PHONY: format-ch021-ordered-limit
format-ch021-ordered-limit:
	bash ./scripts/format-ch021-ordered-limit.sh

.PHONY: inspect-ch021-failure
inspect-ch021-failure:
	bash ./scripts/inspect-ch021-failure.sh

.PHONY: review-ch021-ordered-limit
review-ch021-ordered-limit:
	bash ./scripts/review-ch021-ordered-limit.sh

.PHONY: commit-ch021-ordered-limit
commit-ch021-ordered-limit:
	bash ./scripts/commit-ch021-ordered-limit.sh

.PHONY: push-ch021-ordered-limit
push-ch021-ordered-limit:
	bash ./scripts/push-ch021-ordered-limit.sh

.PHONY: inspect-ch021-read-order
inspect-ch021-read-order:
	bash ./scripts/inspect-ch021-read-order.sh

.PHONY: inspect-ch021-flow-c203
inspect-ch021-flow-c203:
	bash ./scripts/inspect-ch021-flow-c203.sh

.PHONY: inspect-ch021-dispatch-c203
inspect-ch021-dispatch-c203:
	bash ./scripts/inspect-ch021-dispatch-c203.sh

.PHONY: inspect-ch021-order-functions-c203
inspect-ch021-order-functions-c203:
	bash ./scripts/inspect-ch021-order-functions-c203.sh
.PHONY: test-tr019-columnar-value
test-tr019-columnar-value:
	bash ./scripts/test-tr019-columnar-value.sh

.PHONY: benchmark-tr019-columnar-value
benchmark-tr019-columnar-value:
	bash ./scripts/benchmark-tr019-columnar-value.sh

.PHONY: format-tr019-columnar-value
format-tr019-columnar-value:
	bash ./scripts/format-tr019-columnar-value.sh

.PHONY: review-tr019-columnar-value
review-tr019-columnar-value:
	bash ./scripts/review-tr019-columnar-value.sh

.PHONY: commit-tr019-columnar-value
commit-tr019-columnar-value:
	bash ./scripts/commit-tr019-columnar-value.sh

.PHONY: push-tr019-columnar-value
push-tr019-columnar-value:
	bash ./scripts/push-tr019-columnar-value.sh
.PHONY: inspect-open-backlog-c203
inspect-open-backlog-c203:
	bash ./scripts/inspect-open-backlog-c203.sh
.PHONY: inspect-ch027-dictionary
inspect-ch027-dictionary:
	bash ./scripts/inspect-ch027-dictionary.sh
.PHONY: test-mz044-snapshot-token
test-mz044-snapshot-token:
	@bash ./scripts/test-mz044-snapshot-token.sh

.PHONY: format-mz044-snapshot-token
format-mz044-snapshot-token:
	@bash ./scripts/format-mz044-snapshot-token.sh

.PHONY: benchmark-mz044-snapshot-token
benchmark-mz044-snapshot-token:
	@bash ./scripts/benchmark-mz044-snapshot-token.sh

.PHONY: verify-mz044-snapshot-token
verify-mz044-snapshot-token:
	@bash ./scripts/verify-mz044-snapshot-token.sh

.PHONY: review-mz044-snapshot-token
review-mz044-snapshot-token:
	@bash ./scripts/review-mz044-snapshot-token.sh

.PHONY: commit-mz044-snapshot-token
commit-mz044-snapshot-token:
	@bash ./scripts/commit-mz044-snapshot-token.sh

.PHONY: push-mz044-snapshot-token
push-mz044-snapshot-token:
	@bash ./scripts/push-mz044-snapshot-token.sh

.PHONY: test-differential-average
test-differential-average:
	@bash scripts/test-differential-average.sh
.PHONY: benchmark-differential-average
benchmark-differential-average:
	@bash scripts/benchmark-differential-average.sh

.PHONY: format-differential-average
format-differential-average:
	@bash scripts/format-differential-average.sh

.PHONY: verify-differential-average
verify-differential-average:
	@bash scripts/verify-differential-average.sh

.PHONY: review-differential-average
review-differential-average:
	@bash scripts/review-differential-average.sh

.PHONY: commit-differential-average
commit-differential-average:
	@bash scripts/commit-differential-average.sh

.PHONY: push-differential-average
push-differential-average:
	@bash scripts/push-differential-average.sh

.PHONY: inspect-idea-inventory
inspect-idea-inventory:
	@bash scripts/inspect-idea-inventory.sh

.PHONY: inspect-m032
inspect-m032:
	@bash scripts/inspect-m032.sh

.PHONY: inspect-next-candidate
inspect-next-candidate:
	@bash scripts/inspect-next-candidate.sh

.PHONY: test-tt050-typed-table-cache
test-tt050-typed-table-cache:
	@bash scripts/test-tt050-typed-table-cache.sh

.PHONY: benchmark-tt050-typed-table-cache
benchmark-tt050-typed-table-cache:
	@bash scripts/benchmark-tt050-typed-table-cache.sh

.PHONY: format-tt050-typed-table-cache
format-tt050-typed-table-cache:
	@bash scripts/format-tt050-typed-table-cache.sh

.PHONY: race-tt050-typed-table-cache
race-tt050-typed-table-cache:
	@bash scripts/race-tt050-typed-table-cache.sh

.PHONY: vet-tt050-typed-table-cache
vet-tt050-typed-table-cache:
	@bash scripts/vet-tt050-typed-table-cache.sh

.PHONY: verify-tt050-typed-table-cache
verify-tt050-typed-table-cache:
	@bash scripts/verify-tt050-typed-table-cache.sh

.PHONY: commit-tt050-typed-table-cache
commit-tt050-typed-table-cache:
	@bash scripts/commit-tt050-typed-table-cache.sh

.PHONY: push-tt050-typed-table-cache
push-tt050-typed-table-cache:
	@bash scripts/push-tt050-typed-table-cache.sh

.PHONY: test-tt051-typed-table-histogram-cache
test-tt051-typed-table-histogram-cache:
	@bash scripts/test-tt051-typed-table-histogram-cache.sh

.PHONY: benchmark-tt051-typed-table-histogram-cache
benchmark-tt051-typed-table-histogram-cache:
	@bash scripts/benchmark-tt051-typed-table-histogram-cache.sh

.PHONY: format-tt051-typed-table-histogram-cache
format-tt051-typed-table-histogram-cache:
	@bash scripts/format-tt051-typed-table-histogram-cache.sh

.PHONY: race-tt051-typed-table-histogram-cache
race-tt051-typed-table-histogram-cache:
	@bash scripts/race-tt051-typed-table-histogram-cache.sh

.PHONY: vet-tt051-typed-table-histogram-cache
vet-tt051-typed-table-histogram-cache:
	@bash scripts/vet-tt051-typed-table-histogram-cache.sh

.PHONY: verify-tt051-typed-table-histogram-cache
verify-tt051-typed-table-histogram-cache:
	@bash scripts/verify-tt051-typed-table-histogram-cache.sh

.PHONY: commit-tt051-typed-table-histogram-cache
commit-tt051-typed-table-histogram-cache:
	@bash scripts/commit-tt051-typed-table-histogram-cache.sh

.PHONY: push-tt051-typed-table-histogram-cache
push-tt051-typed-table-histogram-cache:
	@bash scripts/push-tt051-typed-table-histogram-cache.sh

.PHONY: benchmark-c212-typed-table-order-cache
benchmark-c212-typed-table-order-cache:
	@bash scripts/benchmark-c212-typed-table-order-cache.sh

.PHONY: test-c212-typed-table-order-cache
test-c212-typed-table-order-cache:
	@bash scripts/test-c212-typed-table-order-cache.sh

.PHONY: format-c212-typed-table-order-cache
format-c212-typed-table-order-cache:
	@bash scripts/format-c212-typed-table-order-cache.sh

.PHONY: race-c212-typed-table-order-cache
race-c212-typed-table-order-cache:
	@bash scripts/race-c212-typed-table-order-cache.sh

.PHONY: vet-c212-typed-table-order-cache
vet-c212-typed-table-order-cache:
	@bash scripts/vet-c212-typed-table-order-cache.sh

.PHONY: review-c212-typed-table-order-cache
review-c212-typed-table-order-cache:
	@bash scripts/review-c212-typed-table-order-cache.sh

.PHONY: verify-c212-typed-table-order-cache
verify-c212-typed-table-order-cache:
	@bash scripts/verify-c212-typed-table-order-cache.sh

.PHONY: commit-c212-typed-table-order-cache
commit-c212-typed-table-order-cache:
	@bash scripts/commit-c212-typed-table-order-cache.sh

.PHONY: push-c212-typed-table-order-cache
push-c212-typed-table-order-cache:
	@bash scripts/push-c212-typed-table-order-cache.sh

.PHONY: test-mz037-incremental-top-k benchmark-mz037-incremental-top-k format-mz037-incremental-top-k race-mz037-incremental-top-k vet-mz037-incremental-top-k review-mz037-incremental-top-k verify-mz037-incremental-top-k
test-mz037-incremental-top-k:
	@bash scripts/test-mz037-incremental-top-k.sh
benchmark-mz037-incremental-top-k:
	@bash scripts/benchmark-mz037-incremental-top-k.sh
format-mz037-incremental-top-k:
	@bash scripts/format-mz037-incremental-top-k.sh
race-mz037-incremental-top-k:
	@bash scripts/race-mz037-incremental-top-k.sh
vet-mz037-incremental-top-k:
	@bash scripts/vet-mz037-incremental-top-k.sh
review-mz037-incremental-top-k:
	@bash scripts/review-mz037-incremental-top-k.sh
verify-mz037-incremental-top-k:
	@bash scripts/verify-mz037-incremental-top-k.sh
commit-mz037-incremental-top-k:
	@bash scripts/commit-mz037-incremental-top-k.sh
push-mz037-incremental-top-k:
	@bash scripts/push-mz037-incremental-top-k.sh

.PHONY: test-mz039-incremental-distinct benchmark-mz039-incremental-distinct format-mz039-incremental-distinct race-mz039-incremental-distinct vet-mz039-incremental-distinct review-mz039-incremental-distinct verify-mz039-incremental-distinct
test-mz039-incremental-distinct:
	@bash scripts/test-mz039-incremental-distinct.sh
benchmark-mz039-incremental-distinct:
	@bash scripts/benchmark-mz039-incremental-distinct.sh
format-mz039-incremental-distinct:
	@bash scripts/format-mz039-incremental-distinct.sh
race-mz039-incremental-distinct:
	@bash scripts/race-mz039-incremental-distinct.sh
vet-mz039-incremental-distinct:
	@bash scripts/vet-mz039-incremental-distinct.sh
review-mz039-incremental-distinct:
	@bash scripts/review-mz039-incremental-distinct.sh
verify-mz039-incremental-distinct:
	@bash scripts/verify-mz039-incremental-distinct.sh
commit-mz039-incremental-distinct:
	@bash scripts/commit-mz039-incremental-distinct.sh
push-mz039-incremental-distinct:
	@bash scripts/push-mz039-incremental-distinct.sh

.PHONY: test-mz040-incremental-percentile benchmark-mz040-incremental-percentile format-mz040-incremental-percentile race-mz040-incremental-percentile vet-mz040-incremental-percentile review-mz040-incremental-percentile verify-mz040-incremental-percentile commit-mz040-incremental-percentile push-mz040-incremental-percentile
test-mz040-incremental-percentile:
	@bash scripts/test-mz040-incremental-percentile.sh
benchmark-mz040-incremental-percentile:
	@bash scripts/benchmark-mz040-incremental-percentile.sh
format-mz040-incremental-percentile:
	@bash scripts/format-mz040-incremental-percentile.sh
race-mz040-incremental-percentile:
	@bash scripts/race-mz040-incremental-percentile.sh
vet-mz040-incremental-percentile:
	@bash scripts/vet-mz040-incremental-percentile.sh
review-mz040-incremental-percentile:
	@bash scripts/review-mz040-incremental-percentile.sh
verify-mz040-incremental-percentile:
	@bash scripts/verify-mz040-incremental-percentile.sh
commit-mz040-incremental-percentile:
	@bash scripts/commit-mz040-incremental-percentile.sh
push-mz040-incremental-percentile:
	@bash scripts/push-mz040-incremental-percentile.sh

.PHONY: test-mz030-incremental-join benchmark-mz030-incremental-join format-mz030-incremental-join race-mz030-incremental-join vet-mz030-incremental-join review-mz030-incremental-join verify-mz030-incremental-join commit-mz030-incremental-join push-mz030-incremental-join
test-mz030-incremental-join:
	@bash scripts/test-mz030-incremental-join.sh
benchmark-mz030-incremental-join:
	@bash scripts/benchmark-mz030-incremental-join.sh
format-mz030-incremental-join:
	@bash scripts/format-mz030-incremental-join.sh
race-mz030-incremental-join:
	@bash scripts/race-mz030-incremental-join.sh
vet-mz030-incremental-join:
	@bash scripts/vet-mz030-incremental-join.sh
review-mz030-incremental-join:
	@bash scripts/review-mz030-incremental-join.sh
verify-mz030-incremental-join:
	@bash scripts/verify-mz030-incremental-join.sh

commit-mz030-incremental-join:
	@bash scripts/commit-mz030-incremental-join.sh

push-mz030-incremental-join:
	@bash scripts/push-mz030-incremental-join.sh

.PHONY: test-mz029-incremental-interval-join benchmark-mz029-incremental-interval-join format-mz029-incremental-interval-join race-mz029-incremental-interval-join vet-mz029-incremental-interval-join review-mz029-incremental-interval-join verify-mz029-incremental-interval-join commit-mz029-incremental-interval-join push-mz029-incremental-interval-join
test-mz029-incremental-interval-join:
	@bash scripts/test-mz029-incremental-interval-join.sh
benchmark-mz029-incremental-interval-join:
	@bash scripts/benchmark-mz029-incremental-interval-join.sh

format-mz029-incremental-interval-join:
	@bash scripts/format-mz029-incremental-interval-join.sh

race-mz029-incremental-interval-join:
	@bash scripts/race-mz029-incremental-interval-join.sh

vet-mz029-incremental-interval-join:
	@bash scripts/vet-mz029-incremental-interval-join.sh

review-mz029-incremental-interval-join:
	@bash scripts/review-mz029-incremental-interval-join.sh

verify-mz029-incremental-interval-join:
	@bash scripts/verify-mz029-incremental-interval-join.sh

commit-mz029-incremental-interval-join:
	@bash scripts/commit-mz029-incremental-interval-join.sh

push-mz029-incremental-interval-join:
	@bash scripts/push-mz029-incremental-interval-join.sh

.PHONY: test-mz029-spillable-arrangement benchmark-mz029-spillable-arrangement format-mz029-spillable-arrangement race-mz029-spillable-arrangement vet-mz029-spillable-arrangement review-mz029-spillable-arrangement verify-mz029-spillable-arrangement commit-mz029-spillable-arrangement push-mz029-spillable-arrangement
test-mz029-spillable-arrangement:
	@bash scripts/test-mz029-spillable-arrangement.sh
benchmark-mz029-spillable-arrangement:
	@bash scripts/benchmark-mz029-spillable-arrangement.sh

format-mz029-spillable-arrangement:
	@bash scripts/format-mz029-spillable-arrangement.sh

race-mz029-spillable-arrangement:
	@bash scripts/race-mz029-spillable-arrangement.sh

vet-mz029-spillable-arrangement:
	@bash scripts/vet-mz029-spillable-arrangement.sh

review-mz029-spillable-arrangement:
	@bash scripts/review-mz029-spillable-arrangement.sh

verify-mz029-spillable-arrangement:
	@bash scripts/verify-mz029-spillable-arrangement.sh

commit-mz029-spillable-arrangement:
	@bash scripts/commit-mz029-spillable-arrangement.sh

push-mz029-spillable-arrangement:
	@bash scripts/push-mz029-spillable-arrangement.sh

.PHONY: test-mz031-skew-aware-join-exchange benchmark-mz031-skew-aware-join-exchange format-mz031-skew-aware-join-exchange race-mz031-skew-aware-join-exchange vet-mz031-skew-aware-join-exchange review-mz031-skew-aware-join-exchange verify-mz031-skew-aware-join-exchange commit-mz031-skew-aware-join-exchange push-mz031-skew-aware-join-exchange
test-mz031-skew-aware-join-exchange:
	@bash scripts/test-mz031-skew-aware-join-exchange.sh
benchmark-mz031-skew-aware-join-exchange:
	@bash scripts/benchmark-mz031-skew-aware-join-exchange.sh

format-mz031-skew-aware-join-exchange:
	@bash scripts/format-mz031-skew-aware-join-exchange.sh

race-mz031-skew-aware-join-exchange:
	@bash scripts/race-mz031-skew-aware-join-exchange.sh

vet-mz031-skew-aware-join-exchange:
	@bash scripts/vet-mz031-skew-aware-join-exchange.sh

review-mz031-skew-aware-join-exchange:
	@bash scripts/review-mz031-skew-aware-join-exchange.sh

verify-mz031-skew-aware-join-exchange:
	@bash scripts/verify-mz031-skew-aware-join-exchange.sh

commit-mz031-skew-aware-join-exchange:
	@bash scripts/commit-mz031-skew-aware-join-exchange.sh

push-mz031-skew-aware-join-exchange:
	@bash scripts/push-mz031-skew-aware-join-exchange.sh

.PHONY: inspect-authoritative-next-idea
inspect-authoritative-next-idea:
	@bash scripts/inspect-authoritative-next-idea.sh

.PHONY: inspect-mz032-c203
inspect-mz032-c203:
	@bash scripts/inspect-mz032-c203.sh

.PHONY: test-mz032-late-data-reclock
test-mz032-late-data-reclock:
	@bash scripts/test-mz032-late-data-reclock.sh

.PHONY: benchmark-mz032-late-data-reclock
benchmark-mz032-late-data-reclock:
	@bash scripts/benchmark-mz032-late-data-reclock.sh

.PHONY: format-mz032-late-data-reclock race-mz032-late-data-reclock vet-mz032-late-data-reclock review-mz032-late-data-reclock verify-mz032-late-data-reclock commit-mz032-late-data-reclock push-mz032-late-data-reclock
format-mz032-late-data-reclock:
	@bash scripts/format-mz032-late-data-reclock.sh

race-mz032-late-data-reclock:
	@bash scripts/race-mz032-late-data-reclock.sh

vet-mz032-late-data-reclock:
	@bash scripts/vet-mz032-late-data-reclock.sh

review-mz032-late-data-reclock:
	@bash scripts/review-mz032-late-data-reclock.sh

verify-mz032-late-data-reclock:
	@bash scripts/verify-mz032-late-data-reclock.sh

commit-mz032-late-data-reclock:
	@bash scripts/commit-mz032-late-data-reclock.sh

push-mz032-late-data-reclock:
	@bash scripts/push-mz032-late-data-reclock.sh

.PHONY: inspect-mz033-c203
inspect-mz033-c203:
	@bash scripts/inspect-mz033-c203.sh

.PHONY: test-mz034-c203 benchmark-mz034-c203 format-mz034-c203 race-mz034-c203 vet-mz034-c203 review-mz034-c203 verify-mz034-c203 commit-mz034-c203 push-mz034-c203
test-mz034-c203:
	@bash scripts/test-mz034-c203.sh

benchmark-mz034-c203:
	@bash scripts/benchmark-mz034-c203.sh

format-mz034-c203:
	@bash scripts/format-mz034-c203.sh

race-mz034-c203:
	@bash scripts/race-mz034-c203.sh

vet-mz034-c203:
	@bash scripts/vet-mz034-c203.sh

review-mz034-c203:
	@bash scripts/review-mz034-c203.sh

verify-mz034-c203:
	@bash scripts/verify-mz034-c203.sh

commit-mz034-c203:
	@bash scripts/commit-mz034-c203.sh

push-mz034-c203:
	@bash scripts/push-mz034-c203.sh

.PHONY: test-mz033-timestamp-oracle
test-mz033-timestamp-oracle:
	@bash scripts/test-mz033-timestamp-oracle.sh

.PHONY: benchmark-mz033-timestamp-oracle
benchmark-mz033-timestamp-oracle:
	@bash scripts/benchmark-mz033-timestamp-oracle.sh

.PHONY: format-mz033-timestamp-oracle race-mz033-timestamp-oracle vet-mz033-timestamp-oracle review-mz033-timestamp-oracle verify-mz033-timestamp-oracle commit-mz033-timestamp-oracle push-mz033-timestamp-oracle
format-mz033-timestamp-oracle:
	@bash scripts/format-mz033-timestamp-oracle.sh

race-mz033-timestamp-oracle:
	@bash scripts/race-mz033-timestamp-oracle.sh

vet-mz033-timestamp-oracle:
	@bash scripts/vet-mz033-timestamp-oracle.sh

review-mz033-timestamp-oracle:
	@bash scripts/review-mz033-timestamp-oracle.sh

verify-mz033-timestamp-oracle:
	@bash scripts/verify-mz033-timestamp-oracle.sh

commit-mz033-timestamp-oracle:
	@bash scripts/commit-mz033-timestamp-oracle.sh

push-mz033-timestamp-oracle:
	@bash scripts/push-mz033-timestamp-oracle.sh

.PHONY: inspect-mz034-c203
inspect-mz034-c203:
	@bash scripts/inspect-mz034-c203.sh


.PHONY: test-ch007-row-ttl-c203
test-ch007-row-ttl-c203:
	@bash scripts/test-ch007-row-ttl-c203.sh

.PHONY: format-ch007-row-ttl-c203
format-ch007-row-ttl-c203:
	@bash scripts/format-ch007-row-ttl-c203.sh

.PHONY: inspect-ch007-ttl-c203
inspect-ch007-ttl-c203:
	@bash scripts/inspect-ch007-ttl-c203.sh

.PHONY: benchmark-ch007-row-ttl-c203
benchmark-ch007-row-ttl-c203:
	@bash scripts/benchmark-ch007-row-ttl-c203.sh

.PHONY: verify-ch007-row-ttl-c203
verify-ch007-row-ttl-c203:
	@bash scripts/verify-ch007-row-ttl-c203.sh

.PHONY: stage-ch007-row-ttl-c203
stage-ch007-row-ttl-c203:
	@bash scripts/stage-ch007-row-ttl-c203.sh

.PHONY: inspect-staged-ch007-row-ttl-c203
inspect-staged-ch007-row-ttl-c203:
	@bash scripts/inspect-staged-ch007-row-ttl-c203.sh

.PHONY: commit-ch007-row-ttl-c203
commit-ch007-row-ttl-c203:
	@bash scripts/commit-ch007-row-ttl-c203.sh

.PHONY: push-ch007-row-ttl-c203
push-ch007-row-ttl-c203:
	@bash scripts/push-ch007-row-ttl-c203.sh


.PHONY: inspect-ch022-incremental-backup-c203
inspect-ch022-incremental-backup-c203:
	@bash scripts/inspect-ch022-incremental-backup-c203.sh

.PHONY: test-ch022-incremental-part-backup-c203
test-ch022-incremental-part-backup-c203:
	@bash scripts/test-ch022-incremental-part-backup-c203.sh

.PHONY: format-ch022-incremental-part-backup-c203
format-ch022-incremental-part-backup-c203:
	@bash scripts/format-ch022-incremental-part-backup-c203.sh

.PHONY: benchmark-ch022-incremental-part-backup-c203
benchmark-ch022-incremental-part-backup-c203:
	@bash scripts/benchmark-ch022-incremental-part-backup-c203.sh

.PHONY: verify-ch022-incremental-part-backup-c203
verify-ch022-incremental-part-backup-c203:
	@bash scripts/verify-ch022-incremental-part-backup-c203.sh

.PHONY: stage-ch022-incremental-part-backup-c203
stage-ch022-incremental-part-backup-c203:
	@bash scripts/stage-ch022-incremental-part-backup-c203.sh

.PHONY: inspect-staged-ch022-incremental-part-backup-c203
inspect-staged-ch022-incremental-part-backup-c203:
	@bash scripts/inspect-staged-ch022-incremental-part-backup-c203.sh

.PHONY: commit-ch022-incremental-part-backup-c203
commit-ch022-incremental-part-backup-c203:
	@bash scripts/commit-ch022-incremental-part-backup-c203.sh

.PHONY: push-ch022-incremental-part-backup-c203
push-ch022-incremental-part-backup-c203:
	@bash scripts/push-ch022-incremental-part-backup-c203.sh


.PHONY: test-ch027-external-dictionary-c203
test-ch027-external-dictionary-c203:
	@bash scripts/test-ch027-external-dictionary-c203.sh

.PHONY: inspect-ch027-external-dictionary-c203
inspect-ch027-external-dictionary-c203:
	@bash scripts/inspect-ch027-external-dictionary-c203.sh

.PHONY: format-ch027-external-dictionary-c203
format-ch027-external-dictionary-c203:
	@bash scripts/format-ch027-external-dictionary-c203.sh

.PHONY: benchmark-ch027-external-dictionary-c203
benchmark-ch027-external-dictionary-c203:
	@bash scripts/benchmark-ch027-external-dictionary-c203.sh

.PHONY: verify-ch027-external-dictionary-c203
verify-ch027-external-dictionary-c203:
	@bash scripts/verify-ch027-external-dictionary-c203.sh

.PHONY: stage-ch027-external-dictionary-c203
stage-ch027-external-dictionary-c203:
	@bash scripts/stage-ch027-external-dictionary-c203.sh

.PHONY: inspect-staged-ch027-external-dictionary-c203
inspect-staged-ch027-external-dictionary-c203:
	@bash scripts/inspect-staged-ch027-external-dictionary-c203.sh

.PHONY: commit-ch027-external-dictionary-c203
commit-ch027-external-dictionary-c203:
	@bash scripts/commit-ch027-external-dictionary-c203.sh

.PHONY: push-ch027-external-dictionary-c203
push-ch027-external-dictionary-c203:
	@bash scripts/push-ch027-external-dictionary-c203.sh


.PHONY: test-ch028-dictionary-version-c203
test-ch028-dictionary-version-c203:
	@bash scripts/test-ch028-dictionary-version-c203.sh

.PHONY: inspect-ch028-dictionary-version-c203
inspect-ch028-dictionary-version-c203:
	@bash scripts/inspect-ch028-dictionary-version-c203.sh

.PHONY: format-ch028-dictionary-version-c203
format-ch028-dictionary-version-c203:
	@bash scripts/format-ch028-dictionary-version-c203.sh

.PHONY: benchmark-ch028-dictionary-version-c203
benchmark-ch028-dictionary-version-c203:
	@bash scripts/benchmark-ch028-dictionary-version-c203.sh

.PHONY: verify-ch028-dictionary-version-c203
verify-ch028-dictionary-version-c203:
	@bash scripts/verify-ch028-dictionary-version-c203.sh

.PHONY: stage-ch028-dictionary-version-c203
stage-ch028-dictionary-version-c203:
	@bash scripts/stage-ch028-dictionary-version-c203.sh

.PHONY: inspect-staged-ch028-dictionary-version-c203
inspect-staged-ch028-dictionary-version-c203:
	@bash scripts/inspect-staged-ch028-dictionary-version-c203.sh

.PHONY: commit-ch028-dictionary-version-c203
commit-ch028-dictionary-version-c203:
	@bash scripts/commit-ch028-dictionary-version-c203.sh

.PHONY: push-ch028-dictionary-version-c203
push-ch028-dictionary-version-c203:
	@bash scripts/push-ch028-dictionary-version-c203.sh

.PHONY: test-ch030-map-c203
test-ch030-map-c203:
	bash ./scripts/test-ch030-map-c203.sh

.PHONY: format-ch030-map-c203
format-ch030-map-c203:
	bash ./scripts/format-ch030-map-c203.sh

.PHONY: benchmark-ch030-map-c203
benchmark-ch030-map-c203:
	bash ./scripts/benchmark-ch030-map-c203.sh

.PHONY: verify-ch030-map-c203
verify-ch030-map-c203:
	bash ./scripts/verify-ch030-map-c203.sh

.PHONY: inspect-ch030-map-c203
inspect-ch030-map-c203:
	bash ./scripts/inspect-ch030-map-c203.sh

.PHONY: stage-ch030-map-c203
stage-ch030-map-c203:
	bash ./scripts/stage-ch030-map-c203.sh

.PHONY: inspect-staged-ch030-map-c203
inspect-staged-ch030-map-c203:
	bash ./scripts/inspect-staged-ch030-map-c203.sh

.PHONY: commit-ch030-map-c203
commit-ch030-map-c203:
	bash ./scripts/commit-ch030-map-c203.sh

.PHONY: push-ch030-map-c203
push-ch030-map-c203:
	bash ./scripts/push-ch030-map-c203.sh

.PHONY: inspect-ch012-c203
inspect-ch012-c203:
	bash ./scripts/inspect-ch012-c203.sh

.PHONY: inspect-inspiration-backlog-c203
inspect-inspiration-backlog-c203:
	bash ./scripts/inspect-inspiration-backlog-c203.sh

.PHONY: test-ch012-c203
test-ch012-c203:
	bash ./scripts/test-ch012-c203.sh

.PHONY: format-ch012-c203
format-ch012-c203:
	bash ./scripts/format-ch012-c203.sh

.PHONY: benchmark-ch012-c203
benchmark-ch012-c203:
	bash ./scripts/benchmark-ch012-c203.sh

.PHONY: benchmark-ch012-mask-c203
benchmark-ch012-mask-c203:
	bash ./scripts/benchmark-ch012-mask-c203.sh

.PHONY: benchmark-ch012-rows-c203
benchmark-ch012-rows-c203:
	bash ./scripts/benchmark-ch012-rows-c203.sh

.PHONY: verify-ch012-c203
verify-ch012-c203:
	bash ./scripts/verify-ch012-c203.sh

.PHONY: stage-ch012-c203
stage-ch012-c203:
	bash ./scripts/stage-ch012-c203.sh

.PHONY: inspect-staged-ch012-c203
inspect-staged-ch012-c203:
	bash ./scripts/inspect-staged-ch012-c203.sh

.PHONY: commit-ch012-c203
commit-ch012-c203:
	bash ./scripts/commit-ch012-c203.sh

.PHONY: push-ch012-c203
push-ch012-c203:
	bash ./scripts/push-ch012-c203.sh

.PHONY: test-ch013-c203
test-ch013-c203:
	bash ./scripts/test-ch013-c203.sh

.PHONY: benchmark-ch013-c203
benchmark-ch013-c203:
	bash ./scripts/benchmark-ch013-c203.sh

.PHONY: benchmark-ch013-gate-c203
benchmark-ch013-gate-c203:
	bash ./scripts/benchmark-ch013-gate-c203.sh

.PHONY: format-ch013-c203
format-ch013-c203:
	bash ./scripts/format-ch013-c203.sh

.PHONY: verify-ch013-c203
verify-ch013-c203:
	bash ./scripts/verify-ch013-c203.sh

.PHONY: stage-ch013-c203
stage-ch013-c203:
	bash ./scripts/stage-ch013-c203.sh

.PHONY: inspect-staged-ch013-c203
inspect-staged-ch013-c203:
	bash ./scripts/inspect-staged-ch013-c203.sh

.PHONY: commit-ch013-c203
commit-ch013-c203:
	bash ./scripts/commit-ch013-c203.sh

.PHONY: push-ch013-c203
push-ch013-c203:
	bash ./scripts/push-ch013-c203.sh

.PHONY: test-ch023-c203
test-ch023-c203:
	bash ./scripts/test-ch023-c203.sh

.PHONY: benchmark-ch023-c203
benchmark-ch023-c203:
	bash ./scripts/benchmark-ch023-c203.sh before
	bash ./scripts/benchmark-ch023-c203.sh after

.PHONY: benchmark-ch023-after-c203
benchmark-ch023-after-c203:
	bash ./scripts/benchmark-ch023-c203.sh after

.PHONY: format-ch023-c203
format-ch023-c203:
	bash ./scripts/format-ch023-c203.sh

.PHONY: verify-ch023-c203
verify-ch023-c203:
	bash ./scripts/verify-ch023-c203.sh

.PHONY: verify-ch023-focused-c203
verify-ch023-focused-c203:
	bash ./scripts/verify-ch023-focused-c203.sh

.PHONY: stage-ch023-c203
stage-ch023-c203:
	bash ./scripts/stage-ch023-c203.sh

.PHONY: inspect-staged-ch023-c203
inspect-staged-ch023-c203:
	bash ./scripts/inspect-staged-ch023-c203.sh

.PHONY: commit-ch023-c203
commit-ch023-c203:
	bash ./scripts/commit-ch023-c203.sh

.PHONY: push-ch023-c203
push-ch023-c203:
	bash ./scripts/push-ch023-c203.sh

.PHONY: benchmark-tr019-c203
benchmark-tr019-c203:
	bash ./scripts/benchmark-tr019-c203.sh

.PHONY: test-tr019-c203
test-tr019-c203:
	bash ./scripts/test-tr019-c203.sh

.PHONY: format-tr019-c203
format-tr019-c203:
	bash ./scripts/format-tr019-c203.sh

.PHONY: verify-tr019-c203
verify-tr019-c203:
	bash ./scripts/verify-tr019-c203.sh

.PHONY: stage-tr019-c203
stage-tr019-c203:
	bash ./scripts/stage-tr019-c203.sh

.PHONY: inspect-staged-tr019-c203
inspect-staged-tr019-c203:
	bash ./scripts/inspect-staged-tr019-c203.sh

.PHONY: commit-tr019-c203
commit-tr019-c203:
	bash ./scripts/commit-tr019-c203.sh

.PHONY: push-tr019-c203
push-tr019-c203:
	bash ./scripts/push-tr019-c203.sh

.PHONY: stage-ch033-rejection-c203
stage-ch033-rejection-c203:
	bash ./scripts/stage-ch033-rejection-c203.sh

.PHONY: inspect-staged-ch033-rejection-c203
inspect-staged-ch033-rejection-c203:
	bash ./scripts/inspect-staged-ch033-rejection-c203.sh

.PHONY: commit-ch033-rejection-c203
commit-ch033-rejection-c203:
	bash ./scripts/commit-ch033-rejection-c203.sh

.PHONY: push-ch033-rejection-c203
push-ch033-rejection-c203:
	bash ./scripts/push-ch033-rejection-c203.sh

.PHONY: test-tr044-c203
test-tr044-c203:
	bash ./scripts/test-tr044-c203.sh

.PHONY: format-tr044-c203
format-tr044-c203:
	bash ./scripts/format-tr044-c203.sh

.PHONY: benchmark-tr044-c203
benchmark-tr044-c203:
	bash ./scripts/benchmark-tr044-c203.sh

.PHONY: verify-tr044-c203
verify-tr044-c203:
	bash ./scripts/verify-tr044-c203.sh

.PHONY: stage-tr044-c203
stage-tr044-c203:
	bash ./scripts/stage-tr044-c203.sh

.PHONY: inspect-staged-tr044-c203
inspect-staged-tr044-c203:
	bash ./scripts/inspect-staged-tr044-c203.sh

.PHONY: commit-tr044-c203
commit-tr044-c203:
	bash ./scripts/commit-tr044-c203.sh

.PHONY: push-tr044-c203
push-tr044-c203:
	bash ./scripts/push-tr044-c203.sh

test-ch051-c203:
	bash ./scripts/test-ch051-c203.sh

format-ch051-c203:
	bash ./scripts/format-ch051-c203.sh

benchmark-ch051-c203:
	BENCHMARK_PATTERN='$(BENCHMARK_PATTERN)' BENCHMARK_COUNT='$(BENCHMARK_COUNT)' bash ./scripts/benchmark-ch051-c203.sh

benchmark-ch051-build-c203:
	BENCHMARK_PATTERN='Benchmark(LowCardinalityStringBuild|PlainStringColumnBuild)' BENCHMARK_COUNT='3' bash ./scripts/benchmark-ch051-c203.sh

benchmark-ch051-build-stable-c203:
	BENCHMARK_PATTERN='Benchmark(LowCardinalityStringBuild|PlainStringColumnBuild)' BENCHMARK_COUNT='5' bash ./scripts/benchmark-ch051-c203.sh

benchmark-ch051-group-c203:
	BENCHMARK_PATTERN='Benchmark(LowCardinalityStringGroupByCodes|LowCardinalityStringGroupByDenseCounts|PlainStringGroupByValues)' BENCHMARK_COUNT='3' bash ./scripts/benchmark-ch051-c203.sh

benchmark-ch051-group-stable-c203:
	BENCHMARK_PATTERN='Benchmark(LowCardinalityStringGroupByCodes|LowCardinalityStringGroupByDenseCounts|PlainStringGroupByValues)' BENCHMARK_COUNT='5' bash ./scripts/benchmark-ch051-c203.sh

benchmark-ch051-wire-c203:
	BENCHMARK_PATTERN='Benchmark(LowCardinalityStringMarshal|PlainStringMarshal)' BENCHMARK_COUNT='3' bash ./scripts/benchmark-ch051-c203.sh

benchmark-ch051-wire-stable-c203:
	BENCHMARK_PATTERN='Benchmark(LowCardinalityStringMarshal|PlainStringMarshal)' BENCHMARK_COUNT='5' bash ./scripts/benchmark-ch051-c203.sh

benchmark-ch051-high-cardinality-c203:
	BENCHMARK_PATTERN='Benchmark(LowCardinalityStringHighCardinalityBuild|PlainStringHighCardinalityBuild)' BENCHMARK_COUNT='3' bash ./scripts/benchmark-ch051-c203.sh

benchmark-ch051-high-cardinality-stable-c203:
	BENCHMARK_PATTERN='Benchmark(LowCardinalityStringHighCardinalityBuild|PlainStringHighCardinalityBuild)' BENCHMARK_COUNT='5' bash ./scripts/benchmark-ch051-c203.sh

verify-ch051-c203:
	bash ./scripts/verify-ch051-c203.sh

stage-ch051-c203:
	bash ./scripts/stage-ch051-c203.sh

inspect-staged-ch051-c203:
	bash ./scripts/inspect-staged-ch051-c203.sh

commit-ch051-c203:
	bash ./scripts/commit-ch051-c203.sh

push-ch051-c203:
	bash ./scripts/push-ch051-c203.sh

.PHONY: test-tr051-c203
test-tr051-c203:
	@bash ./scripts/test-tr051-c203.sh

.PHONY: benchmark-tr051-c203
benchmark-tr051-c203:
	@bash ./scripts/benchmark-tr051-c203.sh

.PHONY: format-tr051-c203
format-tr051-c203:
	@bash ./scripts/format-tr051-c203.sh

.PHONY: verify-tr051-c203
verify-tr051-c203:
	@bash ./scripts/verify-tr051-c203.sh

.PHONY: stage-tr051-c203
stage-tr051-c203:
	@bash ./scripts/stage-tr051-c203.sh

.PHONY: inspect-staged-tr051-c203
inspect-staged-tr051-c203:
	@bash ./scripts/inspect-staged-tr051-c203.sh

.PHONY: commit-tr051-c203
commit-tr051-c203:
	@bash ./scripts/commit-tr051-c203.sh

.PHONY: push-tr051-c203
push-tr051-c203:
	@bash ./scripts/push-tr051-c203.sh

.PHONY: test-tr043a-c203
test-tr043a-c203:
	@bash ./scripts/test-tr043a-c203.sh

.PHONY: benchmark-tr043a-c203
benchmark-tr043a-c203:
	@bash ./scripts/benchmark-tr043a-c203.sh

.PHONY: format-tr043a-c203
format-tr043a-c203:
	@bash ./scripts/format-tr043a-c203.sh

.PHONY: verify-tr043a-c203
verify-tr043a-c203:
	@bash ./scripts/verify-tr043a-c203.sh

.PHONY: stage-tr043a-c203
stage-tr043a-c203:
	@bash ./scripts/stage-tr043a-c203.sh

.PHONY: inspect-staged-tr043a-c203
inspect-staged-tr043a-c203:
	@bash ./scripts/inspect-staged-tr043a-c203.sh

.PHONY: commit-tr043a-c203
commit-tr043a-c203:
	@bash ./scripts/commit-tr043a-c203.sh

.PHONY: push-tr043a-c203
push-tr043a-c203:
	@bash ./scripts/push-tr043a-c203.sh

.PHONY: test-tr043b-c203
test-tr043b-c203:
	@bash ./scripts/test-tr043b-c203.sh

.PHONY: benchmark-tr043b-c203
benchmark-tr043b-c203:
	@bash ./scripts/benchmark-tr043b-c203.sh

.PHONY: format-tr043b-c203
format-tr043b-c203:
	@bash ./scripts/format-tr043b-c203.sh

.PHONY: verify-tr043b-c203
verify-tr043b-c203:
	@bash ./scripts/verify-tr043b-c203.sh

.PHONY: stage-tr043b-c203
stage-tr043b-c203:
	@bash ./scripts/stage-tr043b-c203.sh

.PHONY: inspect-staged-tr043b-c203
inspect-staged-tr043b-c203:
	@bash ./scripts/inspect-staged-tr043b-c203.sh

.PHONY: commit-tr043b-c203
commit-tr043b-c203:
	@bash ./scripts/commit-tr043b-c203.sh

.PHONY: push-tr043b-c203
push-tr043b-c203:
	@bash ./scripts/push-tr043b-c203.sh

.PHONY: test-ordered-index-c203
test-ordered-index-c203:
	bash ./scripts/test-ordered-index-c203.sh

.PHONY: benchmark-ordered-index-c203
benchmark-ordered-index-c203:
	bash ./scripts/benchmark-ordered-index-c203.sh

.PHONY: verify-ordered-index-c203
verify-ordered-index-c203:
	bash ./scripts/verify-ordered-index-c203.sh

.PHONY: stage-ordered-index-c203
stage-ordered-index-c203:
	bash ./scripts/stage-ordered-index-c203.sh

.PHONY: inspect-staged-ordered-index-c203
inspect-staged-ordered-index-c203:
	bash ./scripts/inspect-staged-ordered-index-c203.sh

.PHONY: commit-ordered-index-c203
commit-ordered-index-c203:
	bash ./scripts/commit-ordered-index-c203.sh

.PHONY: push-ordered-index-c203
push-ordered-index-c203:
	bash ./scripts/push-ordered-index-c203.sh

.PHONY: test-compact-postings-c204
test-compact-postings-c204:
	bash ./scripts/test-compact-postings-c204.sh

.PHONY: benchmark-compact-postings-c204
benchmark-compact-postings-c204:
	bash ./scripts/benchmark-compact-postings-c204.sh

.PHONY: format-compact-postings-c204
format-compact-postings-c204:
	bash ./scripts/format-compact-postings-c204.sh

.PHONY: verify-compact-postings-c204
verify-compact-postings-c204:
	bash ./scripts/verify-compact-postings-c204.sh

.PHONY: test-compact-postings-package-c204
test-compact-postings-package-c204:
	bash ./scripts/test-compact-postings-package-c204.sh

.PHONY: inspect-compact-diff-c204
inspect-compact-diff-c204:
	bash ./scripts/inspect-compact-diff-c204.sh

.PHONY: stage-compact-postings-c204
stage-compact-postings-c204:
	bash ./scripts/stage-compact-postings-c204.sh

.PHONY: commit-compact-postings-c204
commit-compact-postings-c204:
	bash ./scripts/commit-compact-postings-c204.sh

.PHONY: push-compact-postings-c204
push-compact-postings-c204:
	bash ./scripts/push-compact-postings-c204.sh

.PHONY: test-compaction-fastpath-c207 benchmark-compaction-fastpath-c207 format-compaction-fastpath-c207 verify-compaction-fastpath-c207 inspect-compaction-fastpath-diff-c207 stage-compaction-fastpath-c207 commit-compaction-fastpath-c207 push-compaction-fastpath-c207
test-compaction-fastpath-c207:
	bash ./scripts/test-compaction-fastpath-c207.sh

benchmark-compaction-fastpath-c207:
	bash ./scripts/benchmark-compaction-fastpath-c207.sh

format-compaction-fastpath-c207:
	bash ./scripts/format-compaction-fastpath-c207.sh

verify-compaction-fastpath-c207:
	bash ./scripts/verify-compaction-fastpath-c207.sh

inspect-compaction-fastpath-diff-c207:
	bash ./scripts/inspect-compaction-fastpath-diff-c207.sh

stage-compaction-fastpath-c207:
	bash ./scripts/stage-compaction-fastpath-c207.sh

commit-compaction-fastpath-c207:
	bash ./scripts/commit-compaction-fastpath-c207.sh

push-compaction-fastpath-c207:
	bash ./scripts/push-compaction-fastpath-c207.sh

.PHONY: test-parallel-read-fastpath-c208 benchmark-parallel-read-fastpath-c208 format-parallel-read-fastpath-c208 verify-parallel-read-fastpath-c208 inspect-parallel-read-fastpath-diff-c208 stage-parallel-read-fastpath-c208 commit-parallel-read-fastpath-c208 push-parallel-read-fastpath-c208
test-parallel-read-fastpath-c208:
	bash ./scripts/test-parallel-read-fastpath-c208.sh

benchmark-parallel-read-fastpath-c208:
	bash ./scripts/benchmark-parallel-read-fastpath-c208.sh

format-parallel-read-fastpath-c208:
	bash ./scripts/format-parallel-read-fastpath-c208.sh

verify-parallel-read-fastpath-c208:
	bash ./scripts/verify-parallel-read-fastpath-c208.sh

inspect-parallel-read-fastpath-diff-c208:
	bash ./scripts/inspect-parallel-read-fastpath-diff-c208.sh

stage-parallel-read-fastpath-c208:
	bash ./scripts/stage-parallel-read-fastpath-c208.sh

commit-parallel-read-fastpath-c208:
	bash ./scripts/commit-parallel-read-fastpath-c208.sh

push-parallel-read-fastpath-c208:
	bash ./scripts/push-parallel-read-fastpath-c208.sh

.PHONY: test-read-quorum-fastpath-c209 benchmark-read-quorum-fastpath-c209 format-read-quorum-fastpath-c209 verify-read-quorum-fastpath-c209 inspect-read-quorum-fastpath-diff-c209 stage-read-quorum-fastpath-c209 commit-read-quorum-fastpath-c209 push-read-quorum-fastpath-c209
test-read-quorum-fastpath-c209:
	bash ./scripts/test-read-quorum-fastpath-c209.sh

benchmark-read-quorum-fastpath-c209:
	bash ./scripts/benchmark-read-quorum-fastpath-c209.sh

format-read-quorum-fastpath-c209:
	bash ./scripts/format-read-quorum-fastpath-c209.sh

verify-read-quorum-fastpath-c209:
	bash ./scripts/verify-read-quorum-fastpath-c209.sh

inspect-read-quorum-fastpath-diff-c209:
	bash ./scripts/inspect-read-quorum-fastpath-diff-c209.sh

stage-read-quorum-fastpath-c209:
	bash ./scripts/stage-read-quorum-fastpath-c209.sh

commit-read-quorum-fastpath-c209:
	bash ./scripts/commit-read-quorum-fastpath-c209.sh

push-read-quorum-fastpath-c209:
	bash ./scripts/push-read-quorum-fastpath-c209.sh

.PHONY: test-upsert-batch-small-vector-c210 benchmark-upsert-batch-small-vector-c210 benchmark-upsert-batch-baseline-c210 benchmark-upsert-batch-control-c210 format-upsert-batch-small-vector-c210 verify-upsert-batch-small-vector-c210 inspect-upsert-batch-small-vector-diff-c210 stage-upsert-batch-small-vector-c210 commit-upsert-batch-small-vector-c210 push-upsert-batch-small-vector-c210
test-upsert-batch-small-vector-c210:
	bash ./scripts/test-upsert-batch-small-vector-c210.sh

benchmark-upsert-batch-small-vector-c210:
	bash ./scripts/benchmark-upsert-batch-small-vector-c210.sh

benchmark-upsert-batch-baseline-c210:
	bash ./scripts/benchmark-upsert-batch-baseline-c210.sh

benchmark-upsert-batch-control-c210:
	bash ./scripts/benchmark-upsert-batch-control-c210.sh

format-upsert-batch-small-vector-c210:
	bash ./scripts/format-upsert-batch-small-vector-c210.sh

verify-upsert-batch-small-vector-c210:
	bash ./scripts/verify-upsert-batch-small-vector-c210.sh

inspect-upsert-batch-small-vector-diff-c210:
	bash ./scripts/inspect-upsert-batch-small-vector-diff-c210.sh

stage-upsert-batch-small-vector-c210:
	bash ./scripts/stage-upsert-batch-small-vector-c210.sh

commit-upsert-batch-small-vector-c210:
	bash ./scripts/commit-upsert-batch-small-vector-c210.sh

push-upsert-batch-small-vector-c210:
	bash ./scripts/push-upsert-batch-small-vector-c210.sh

.PHONY: test-roaring-lookup-fastpath-c211 benchmark-roaring-lookup-fastpath-c211 format-roaring-lookup-fastpath-c211 verify-roaring-lookup-fastpath-c211 inspect-roaring-lookup-fastpath-diff-c211 stage-roaring-lookup-fastpath-c211 commit-roaring-lookup-fastpath-c211 push-roaring-lookup-fastpath-c211
test-roaring-lookup-fastpath-c211:
	bash ./scripts/test-roaring-lookup-fastpath-c211.sh

benchmark-roaring-lookup-fastpath-c211:
	bash ./scripts/benchmark-roaring-lookup-fastpath-c211.sh

format-roaring-lookup-fastpath-c211:
	bash ./scripts/format-roaring-lookup-fastpath-c211.sh

verify-roaring-lookup-fastpath-c211:
	bash ./scripts/verify-roaring-lookup-fastpath-c211.sh

inspect-roaring-lookup-fastpath-diff-c211:
	bash ./scripts/inspect-roaring-lookup-fastpath-diff-c211.sh

stage-roaring-lookup-fastpath-c211:
	bash ./scripts/stage-roaring-lookup-fastpath-c211.sh

commit-roaring-lookup-fastpath-c211:
	bash ./scripts/commit-roaring-lookup-fastpath-c211.sh

push-roaring-lookup-fastpath-c211:
	bash ./scripts/push-roaring-lookup-fastpath-c211.sh
test-connection-pool-c212:
	@bash ./scripts/test-connection-pool-c212.sh

benchmark-connection-pool-c212:
	@bash ./scripts/benchmark-connection-pool-c212.sh

format-connection-pool-c212:
	@bash ./scripts/format-connection-pool-c212.sh

verify-connection-pool-c212:
	@bash ./scripts/verify-connection-pool-c212.sh

inspect-connection-pool-diff-c212:
	@bash ./scripts/inspect-connection-pool-diff-c212.sh

stage-connection-pool-c212:
	@bash ./scripts/stage-connection-pool-c212.sh

commit-connection-pool-c212:
	@bash ./scripts/commit-connection-pool-c212.sh

push-connection-pool-c212:
	@bash ./scripts/push-connection-pool-c212.sh
test-read-replica-policy-c213:
	@bash ./scripts/test-read-replica-policy-c213.sh

benchmark-read-replica-policy-c213:
	@bash ./scripts/benchmark-read-replica-policy-c213.sh

format-read-replica-policy-c213:
	@bash ./scripts/format-read-replica-policy-c213.sh

verify-read-replica-policy-c213:
	@bash ./scripts/verify-read-replica-policy-c213.sh

inspect-read-replica-diff-c213:
	@bash ./scripts/inspect-read-replica-diff-c213.sh

stage-read-replica-policy-c213:
	@bash ./scripts/stage-read-replica-policy-c213.sh

commit-read-replica-policy-c213:
	@bash ./scripts/commit-read-replica-policy-c213.sh

push-read-replica-policy-c213:
	@bash ./scripts/push-read-replica-policy-c213.sh
stage-rejected-async-batcher-c214:
	@bash ./scripts/stage-rejected-async-batcher-c214.sh

commit-rejected-async-batcher-c214:
	@bash ./scripts/commit-rejected-async-batcher-c214.sh

push-rejected-async-batcher-c214:
	@bash ./scripts/push-rejected-async-batcher-c214.sh
test-delay-queue-c215:
	@bash ./scripts/test-delay-queue-c215.sh

benchmark-delay-queue-c215:
	@bash ./scripts/benchmark-delay-queue-c215.sh

format-delay-queue-c215:
	@bash ./scripts/format-delay-queue-c215.sh

verify-delay-queue-c215:
	@bash ./scripts/verify-delay-queue-c215.sh

inspect-delay-queue-diff-c215:
	@bash ./scripts/inspect-delay-queue-diff-c215.sh

stage-delay-queue-c215:
	@bash ./scripts/stage-delay-queue-c215.sh

commit-delay-queue-c215:
	@bash ./scripts/commit-delay-queue-c215.sh

push-delay-queue-c215:
	@bash ./scripts/push-delay-queue-c215.sh

inspect-index-c216:
	@bash ./scripts/inspect-index-c216.sh

test-index-c216:
	@bash ./scripts/test-index-c216.sh

benchmark-index-c216:
	@bash ./scripts/benchmark-index-c216.sh

benchmark-index-lookup-c216:
	@bash ./scripts/benchmark-index-lookup-c216.sh

benchmark-index-posting-c216:
	@bash ./scripts/benchmark-index-posting-c216.sh

format-index-c216:
	@bash ./scripts/format-index-c216.sh

verify-index-c216:
	@bash ./scripts/verify-index-c216.sh

stage-index-c216:
	@bash ./scripts/stage-index-c216.sh

commit-index-c216:
	@bash ./scripts/commit-index-c216.sh

push-index-c216:
	@bash ./scripts/push-index-c216.sh

test-posting-c217:
	@bash ./scripts/test-posting-c217.sh

benchmark-posting-c217:
	@bash ./scripts/benchmark-posting-c217.sh

benchmark-hash-index-c217:
	@bash ./scripts/benchmark-hash-index-c217.sh

format-posting-c217:
	@bash ./scripts/format-posting-c217.sh

verify-posting-c217:
	@bash ./scripts/verify-posting-c217.sh

inspect-posting-c217:
	@bash ./scripts/inspect-posting-c217.sh

stage-posting-c217:
	@bash ./scripts/stage-posting-c217.sh

commit-posting-c217:
	@bash ./scripts/commit-posting-c217.sh

push-posting-c217:
	@bash ./scripts/push-posting-c217.sh

test-posting-remove-c218:
	@bash ./scripts/test-posting-remove-c218.sh

benchmark-posting-remove-c218:
	@bash ./scripts/benchmark-posting-remove-c218.sh

format-posting-remove-c218:
	@bash ./scripts/format-posting-remove-c218.sh

verify-posting-remove-c218:
	@bash ./scripts/verify-posting-remove-c218.sh

inspect-posting-remove-c218:
	@bash ./scripts/inspect-posting-remove-c218.sh

stage-posting-remove-c218:
	@bash ./scripts/stage-posting-remove-c218.sh

commit-posting-remove-c218:
	@bash ./scripts/commit-posting-remove-c218.sh

push-posting-remove-c218:
	@bash ./scripts/push-posting-remove-c218.sh

test-rtree-c219:
	@bash ./scripts/test-rtree-c219.sh

benchmark-rtree-c219:
	@bash ./scripts/benchmark-rtree-c219.sh

format-rtree-c219:
	@bash ./scripts/format-rtree-c219.sh

verify-rtree-c219:
	@bash ./scripts/verify-rtree-c219.sh

inspect-rtree-c219:
	@bash ./scripts/inspect-rtree-c219.sh

stage-rtree-c219:
	@bash ./scripts/stage-rtree-c219.sh

commit-rtree-c219:
	@bash ./scripts/commit-rtree-c219.sh

push-rtree-c219:
	@bash ./scripts/push-rtree-c219.sh

inspect-ordered-c220:
	@bash ./scripts/inspect-ordered-c220.sh

test-ordered-seek-c220:
	@bash ./scripts/test-ordered-seek-c220.sh

benchmark-ordered-seek-c220:
	@bash ./scripts/benchmark-ordered-seek-c220.sh

format-ordered-seek-c220:
	@bash ./scripts/format-ordered-seek-c220.sh

verify-ordered-seek-c220:
	@bash ./scripts/verify-ordered-seek-c220.sh

test-ordered-seek-c220-package:
	@bash ./scripts/test-ordered-seek-c220-package.sh

stage-ordered-seek-c220:
	@bash ./scripts/stage-ordered-seek-c220.sh

commit-ordered-seek-c220:
	@bash ./scripts/commit-ordered-seek-c220.sh

push-ordered-seek-c220:
	@bash ./scripts/push-ordered-seek-c220.sh

test-ordered-upsert-c221:
	@bash ./scripts/test-ordered-upsert-c221.sh

benchmark-ordered-upsert-c221:
	@bash ./scripts/benchmark-ordered-upsert-c221.sh

format-ordered-upsert-c221:
	@bash ./scripts/format-ordered-upsert-c221.sh

verify-ordered-upsert-c221:
	@bash ./scripts/verify-ordered-upsert-c221.sh

stage-ordered-upsert-c221:
	@bash ./scripts/stage-ordered-upsert-c221.sh

commit-ordered-upsert-c221:
	@bash ./scripts/commit-ordered-upsert-c221.sh

push-ordered-upsert-c221:
	@bash ./scripts/push-ordered-upsert-c221.sh

test-ordered-append-c222:
	@bash ./scripts/test-ordered-append-c222.sh

benchmark-ordered-append-c222:
	@bash ./scripts/benchmark-ordered-append-c222.sh

format-ordered-append-c222:
	@bash ./scripts/format-ordered-append-c222.sh

verify-ordered-append-c222:
	@bash ./scripts/verify-ordered-append-c222.sh

stage-ordered-append-c222:
	@bash ./scripts/stage-ordered-append-c222.sh

commit-ordered-append-c222:
	@bash ./scripts/commit-ordered-append-c222.sh

push-ordered-append-c222:
	@bash ./scripts/push-ordered-append-c222.sh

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

test-topk-merge-c222:
	bash ./scripts/run-topk-merge-c222.sh test

format-topk-merge-c222:
	bash ./scripts/format-topk-merge-c222.sh

test-topk-merge-package-c222:
	bash ./scripts/run-topk-merge-c222.sh package

race-topk-merge-c222:
	bash ./scripts/run-topk-merge-c222.sh race

vet-topk-merge-c222:
	bash ./scripts/run-topk-merge-c222.sh vet

benchmark-topk-merge-c222:
	bash ./scripts/run-topk-merge-c222.sh benchmark

check-topk-merge-c222:
	bash ./scripts/check-topk-merge-c222.sh

stage-topk-merge-c222:
	bash ./scripts/stage-topk-merge-c222.sh

commit-topk-merge-c222:
	bash ./scripts/commit-topk-merge-c222.sh

push-topk-merge-c222:
	bash ./scripts/push-topk-merge-c222.sh

.PHONY: test-tdigest-aggregate-state-c223 format-tdigest-aggregate-state-c223 test-tdigest-aggregate-state-package-c223 race-tdigest-aggregate-state-c223 vet-tdigest-aggregate-state-c223 benchmark-tdigest-aggregate-state-c223 check-tdigest-aggregate-state-c223 stage-tdigest-aggregate-state-c223 commit-tdigest-aggregate-state-c223 push-tdigest-aggregate-state-c223

test-tdigest-aggregate-state-c223:
	bash ./scripts/run-tdigest-aggregate-state-c223.sh test

format-tdigest-aggregate-state-c223:
	bash ./scripts/format-tdigest-aggregate-state-c223.sh

test-tdigest-aggregate-state-package-c223:
	bash ./scripts/run-tdigest-aggregate-state-c223.sh package

race-tdigest-aggregate-state-c223:
	bash ./scripts/run-tdigest-aggregate-state-c223.sh race

vet-tdigest-aggregate-state-c223:
	bash ./scripts/run-tdigest-aggregate-state-c223.sh vet

benchmark-tdigest-aggregate-state-c223:
	bash ./scripts/run-tdigest-aggregate-state-c223.sh benchmark

check-tdigest-aggregate-state-c223:
	bash ./scripts/check-tdigest-aggregate-state-c223.sh

stage-tdigest-aggregate-state-c223:
	bash ./scripts/stage-tdigest-aggregate-state-c223.sh

commit-tdigest-aggregate-state-c223:
	bash ./scripts/commit-tdigest-aggregate-state-c223.sh

push-tdigest-aggregate-state-c223:
	bash ./scripts/push-tdigest-aggregate-state-c223.sh
