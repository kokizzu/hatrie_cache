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
