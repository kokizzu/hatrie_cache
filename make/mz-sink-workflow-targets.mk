.PHONY: test-mz020-two-phase-sink
test-mz020-two-phase-sink:
	@bash ./scripts/test-mz020-two-phase-sink.sh
.PHONY: format-mz020-two-phase-sink
format-mz020-two-phase-sink:
	@bash ./scripts/format-mz020-two-phase-sink.sh
.PHONY: benchmark-mz020-two-phase-sink
benchmark-mz020-two-phase-sink:
	@bash ./scripts/benchmark-mz020-two-phase-sink.sh
.PHONY: verify-mz020-two-phase-sink-docs
verify-mz020-two-phase-sink-docs:
	@bash ./scripts/verify-mz020-two-phase-sink-docs.sh
.PHONY: race-mz020-two-phase-sink
race-mz020-two-phase-sink:
	@bash ./scripts/race-mz020-two-phase-sink.sh

.PHONY: vet-mz020-two-phase-sink
vet-mz020-two-phase-sink:
	@bash ./scripts/vet-mz020-two-phase-sink.sh

.PHONY: test-mz020-two-phase-sink-package
test-mz020-two-phase-sink-package:
	@bash ./scripts/test-mz020-two-phase-sink-package.sh

.PHONY: stage-mz020-two-phase-sink
stage-mz020-two-phase-sink:
	@bash ./scripts/stage-mz020-two-phase-sink.sh

.PHONY: commit-mz020-two-phase-sink
commit-mz020-two-phase-sink:
	@bash ./scripts/commit-mz020-two-phase-sink.sh

.PHONY: push-mz020-two-phase-sink
push-mz020-two-phase-sink:
	@bash ./scripts/push-mz020-two-phase-sink.sh
.PHONY: test-mz021-sink-idempotency
test-mz021-sink-idempotency:
	@bash ./scripts/test-mz021-sink-idempotency.sh
.PHONY: format-mz021-sink-idempotency
format-mz021-sink-idempotency:
	@bash ./scripts/format-mz021-sink-idempotency.sh

.PHONY: benchmark-mz021-sink-idempotency
benchmark-mz021-sink-idempotency:
	@bash ./scripts/benchmark-mz021-sink-idempotency.sh
.PHONY: verify-mz021-sink-idempotency-docs
verify-mz021-sink-idempotency-docs:
	@bash ./scripts/verify-mz021-sink-idempotency-docs.sh
.PHONY: test-mz021-sink-idempotency-package
test-mz021-sink-idempotency-package:
	@bash ./scripts/test-mz021-sink-idempotency-package.sh

.PHONY: race-mz021-sink-idempotency
race-mz021-sink-idempotency:
	@bash ./scripts/race-mz021-sink-idempotency.sh

.PHONY: vet-mz021-sink-idempotency
vet-mz021-sink-idempotency:
	@bash ./scripts/vet-mz021-sink-idempotency.sh

.PHONY: stage-mz021-sink-idempotency
stage-mz021-sink-idempotency:
	@bash ./scripts/stage-mz021-sink-idempotency.sh

.PHONY: commit-mz021-sink-idempotency
commit-mz021-sink-idempotency:
	@bash ./scripts/commit-mz021-sink-idempotency.sh

.PHONY: push-mz021-sink-idempotency
push-mz021-sink-idempotency:
	@bash ./scripts/push-mz021-sink-idempotency.sh
