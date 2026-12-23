.PHONY: test-tr013-compaction-debt
test-tr013-compaction-debt:
	bash ./scripts/run-tr013-compaction-debt.sh test

.PHONY: format-tr013-compaction-debt
format-tr013-compaction-debt:
	bash ./scripts/run-tr013-compaction-debt.sh format

.PHONY: race-tr013-compaction-debt
race-tr013-compaction-debt:
	bash ./scripts/run-tr013-compaction-debt.sh race

.PHONY: benchmark-tr013-compaction-debt
benchmark-tr013-compaction-debt:
	bash ./scripts/run-tr013-compaction-debt.sh benchmark

.PHONY: vet-tr013-compaction-debt
vet-tr013-compaction-debt:
	bash ./scripts/run-tr013-compaction-debt.sh vet

.PHONY: package-tr013-compaction-debt
package-tr013-compaction-debt:
	bash ./scripts/run-tr013-compaction-debt.sh package

.PHONY: review-tr013-compaction-debt
review-tr013-compaction-debt:
	bash ./scripts/run-tr013-compaction-debt.sh review

.PHONY: stage-tr013-compaction-debt
stage-tr013-compaction-debt:
	bash ./scripts/run-tr013-compaction-debt.sh stage

.PHONY: commit-tr013-compaction-debt
commit-tr013-compaction-debt:
	bash ./scripts/run-tr013-compaction-debt.sh commit

.PHONY: push-tr013-compaction-debt
push-tr013-compaction-debt:
	bash ./scripts/run-tr013-compaction-debt.sh push

.PHONY: status-tr013-compaction-debt
status-tr013-compaction-debt:
	bash ./scripts/run-tr013-compaction-debt.sh status

.PHONY: test-tr01-leader-lease
test-tr01-leader-lease:
	bash ./scripts/run-tr01-leader-lease.sh test

.PHONY: format-tr01-leader-lease
format-tr01-leader-lease:
	bash ./scripts/run-tr01-leader-lease.sh format

.PHONY: race-tr01-leader-lease
race-tr01-leader-lease:
	bash ./scripts/run-tr01-leader-lease.sh race

.PHONY: benchmark-tr01-leader-lease
benchmark-tr01-leader-lease:
	bash ./scripts/run-tr01-leader-lease.sh benchmark

.PHONY: vet-tr01-leader-lease
vet-tr01-leader-lease:
	bash ./scripts/run-tr01-leader-lease.sh vet

.PHONY: package-tr01-leader-lease
package-tr01-leader-lease:
	bash ./scripts/run-tr01-leader-lease.sh package

.PHONY: review-tr01-leader-lease
review-tr01-leader-lease:
	bash ./scripts/run-tr01-leader-lease.sh review

.PHONY: stage-tr01-leader-lease
stage-tr01-leader-lease:
	bash ./scripts/run-tr01-leader-lease.sh stage

.PHONY: commit-tr01-leader-lease
commit-tr01-leader-lease:
	bash ./scripts/run-tr01-leader-lease.sh commit

.PHONY: push-tr01-leader-lease
push-tr01-leader-lease:
	bash ./scripts/run-tr01-leader-lease.sh push

.PHONY: status-tr01-leader-lease
status-tr01-leader-lease:
	bash ./scripts/run-tr01-leader-lease.sh status
