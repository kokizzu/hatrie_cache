.PHONY: test-sql-row-binary-stats-pruning
test-sql-row-binary-stats-pruning:
	sh ./scripts/test-sql-row-binary-stats-pruning.sh

.PHONY: format-sql-row-binary-stats-pruning
format-sql-row-binary-stats-pruning:
	sh ./scripts/format-sql-row-binary-stats-pruning.sh

.PHONY: test-race-sql-row-binary-stats-pruning
test-race-sql-row-binary-stats-pruning:
	sh ./scripts/test-race-sql-row-binary-stats-pruning.sh

.PHONY: benchmark-sql-row-binary-stats-pruning
benchmark-sql-row-binary-stats-pruning:
	sh ./scripts/benchmark-sql-row-binary-stats-pruning.sh

.PHONY: deliver-sql-row-binary-stats-pruning
deliver-sql-row-binary-stats-pruning:
	sh ./scripts/deliver-sql-row-binary-stats-pruning.sh preview

.PHONY: commit-sql-row-binary-stats-pruning
commit-sql-row-binary-stats-pruning:
	sh ./scripts/deliver-sql-row-binary-stats-pruning.sh commit

.PHONY: push-sql-row-binary-stats-pruning
push-sql-row-binary-stats-pruning:
	sh ./scripts/deliver-sql-row-binary-stats-pruning.sh push

.PHONY: benchmark-sql-row-binary-codec-accounting
benchmark-sql-row-binary-codec-accounting:
	bash ./scripts/benchmark-sql-row-binary-codec-accounting.sh

.PHONY: deliver-sql-row-binary-codec-accounting
deliver-sql-row-binary-codec-accounting:
	bash ./scripts/deliver-sql-row-binary-codec-accounting.sh preview

.PHONY: commit-sql-row-binary-codec-accounting
commit-sql-row-binary-codec-accounting:
	bash ./scripts/deliver-sql-row-binary-codec-accounting.sh commit

.PHONY: push-sql-row-binary-codec-accounting
push-sql-row-binary-codec-accounting:
	bash ./scripts/deliver-sql-row-binary-codec-accounting.sh push

.PHONY: benchmark-sql-row-binary-codec-accounting
benchmark-sql-row-binary-codec-accounting:
	bash ./scripts/benchmark-sql-row-binary-codec-accounting.sh

.PHONY: deliver-sql-row-binary-codec-accounting
deliver-sql-row-binary-codec-accounting:
	bash ./scripts/deliver-sql-row-binary-codec-accounting.sh preview

.PHONY: commit-sql-row-binary-codec-accounting
commit-sql-row-binary-codec-accounting:
	bash ./scripts/deliver-sql-row-binary-codec-accounting.sh commit

.PHONY: push-sql-row-binary-codec-accounting
push-sql-row-binary-codec-accounting:
	bash ./scripts/deliver-sql-row-binary-codec-accounting.sh push

.PHONY: inspect-row-binary-adaptive
inspect-row-binary-adaptive:
	bash ./scripts/inspect-row-binary-adaptive.sh

.PHONY: test-sql-row-binary-adaptive-sampled
test-sql-row-binary-adaptive-sampled:
	bash ./scripts/test-sql-row-binary-adaptive-sampled.sh

.PHONY: test-race-sql-row-binary-adaptive-sampled
test-race-sql-row-binary-adaptive-sampled:
	bash ./scripts/test-race-sql-row-binary-adaptive-sampled.sh

.PHONY: format-sql-row-binary-adaptive-sampled
format-sql-row-binary-adaptive-sampled:
	bash ./scripts/format-sql-row-binary-adaptive-sampled.sh

.PHONY: benchmark-sql-row-binary-adaptive-sampled
benchmark-sql-row-binary-adaptive-sampled:
	bash ./scripts/benchmark-sql-row-binary-adaptive-sampled.sh

.PHONY: deliver-sql-row-binary-adaptive-sampled
deliver-sql-row-binary-adaptive-sampled:
	bash ./scripts/deliver-sql-row-binary-adaptive-sampled.sh preview

.PHONY: commit-sql-row-binary-adaptive-sampled
commit-sql-row-binary-adaptive-sampled:
	bash ./scripts/deliver-sql-row-binary-adaptive-sampled.sh commit

.PHONY: push-sql-row-binary-adaptive-sampled
push-sql-row-binary-adaptive-sampled:
	bash ./scripts/deliver-sql-row-binary-adaptive-sampled.sh push
