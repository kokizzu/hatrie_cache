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
