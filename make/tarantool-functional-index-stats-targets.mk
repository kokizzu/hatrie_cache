# Tarantool functional index and index statistics targets
.PHONY: format-tr023-functional-index test-tr023-functional-index benchmark-tr023-functional-index race-tr023-functional-index vet-tr023-functional-index package-tr023-functional-index full-test-tr023-functional-index review-tr023-functional-index stage-tr023-functional-index commit-tr023-functional-index push-tr023-functional-index status-tr023-functional-index
format-tr023-functional-index:
	bash ./scripts/run-tr023-functional-index.sh format

test-tr023-functional-index:
	bash ./scripts/run-tr023-functional-index.sh test

benchmark-tr023-functional-index:
	bash ./scripts/run-tr023-functional-index.sh benchmark

race-tr023-functional-index:
	bash ./scripts/run-tr023-functional-index.sh race

vet-tr023-functional-index:
	bash ./scripts/run-tr023-functional-index.sh vet

package-tr023-functional-index:
	bash ./scripts/run-tr023-functional-index.sh package

full-test-tr023-functional-index:
	bash ./scripts/run-tr023-functional-index.sh full-test

review-tr023-functional-index:
	bash ./scripts/run-tr023-functional-index.sh review

stage-tr023-functional-index:
	bash ./scripts/run-tr023-functional-index.sh stage

commit-tr023-functional-index:
	bash ./scripts/run-tr023-functional-index.sh commit

push-tr023-functional-index:
	bash ./scripts/run-tr023-functional-index.sh push

status-tr023-functional-index:
	bash ./scripts/run-tr023-functional-index.sh status

.PHONY: format-tr030-index-stats test-tr030-index-stats benchmark-tr030-index-stats race-tr030-index-stats vet-tr030-index-stats package-tr030-index-stats review-tr030-index-stats stage-tr030-index-stats commit-tr030-index-stats push-tr030-index-stats status-tr030-index-stats
format-tr030-index-stats:
	bash ./scripts/run-tr030-index-stats.sh format

test-tr030-index-stats:
	bash ./scripts/run-tr030-index-stats.sh test

benchmark-tr030-index-stats:
	bash ./scripts/run-tr030-index-stats.sh benchmark

race-tr030-index-stats:
	bash ./scripts/run-tr030-index-stats.sh race

vet-tr030-index-stats:
	bash ./scripts/run-tr030-index-stats.sh vet

package-tr030-index-stats:
	bash ./scripts/run-tr030-index-stats.sh package

review-tr030-index-stats:
	bash ./scripts/run-tr030-index-stats.sh review

stage-tr030-index-stats:
	bash ./scripts/run-tr030-index-stats.sh stage

commit-tr030-index-stats:
	bash ./scripts/run-tr030-index-stats.sh commit

push-tr030-index-stats:
	bash ./scripts/run-tr030-index-stats.sh push



status-tr030-index-stats:
	bash ./scripts/run-tr030-index-stats.sh status
