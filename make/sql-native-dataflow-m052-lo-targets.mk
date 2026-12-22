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
