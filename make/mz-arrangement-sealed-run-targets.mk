.PHONY: test-mz028-temporal-arrangement
test-mz028-temporal-arrangement:
	@bash ./scripts/test-mz028-temporal-arrangement.sh
.PHONY: benchmark-mz028-temporal-arrangement
benchmark-mz028-temporal-arrangement:
	@bash ./scripts/benchmark-mz028-temporal-arrangement.sh

.PHONY: test-mz028-temporal-arrangement-package
test-mz028-temporal-arrangement-package:
	@bash ./scripts/test-mz028-temporal-arrangement-package.sh

.PHONY: race-mz028-temporal-arrangement
race-mz028-temporal-arrangement:
	@bash ./scripts/race-mz028-temporal-arrangement.sh

.PHONY: vet-mz028-temporal-arrangement
vet-mz028-temporal-arrangement:
	@bash ./scripts/vet-mz028-temporal-arrangement.sh

.PHONY: verify-mz028-temporal-arrangement-docs
verify-mz028-temporal-arrangement-docs:
	@bash ./scripts/verify-mz028-temporal-arrangement-docs.sh

.PHONY: stage-mz028-temporal-arrangement
stage-mz028-temporal-arrangement:
	@bash ./scripts/stage-mz028-temporal-arrangement.sh

.PHONY: commit-mz028-temporal-arrangement
commit-mz028-temporal-arrangement:
	@bash ./scripts/commit-mz028-temporal-arrangement.sh

.PHONY: push-mz028-temporal-arrangement
push-mz028-temporal-arrangement:
	@bash ./scripts/push-mz028-temporal-arrangement.sh
.PHONY: format-mz028-temporal-arrangement
format-mz028-temporal-arrangement:
	@bash ./scripts/format-mz028-temporal-arrangement.sh
.PHONY: test-mz005-sealed-run
test-mz005-sealed-run:
	@bash ./scripts/test-mz005-sealed-run.sh

.PHONY: format-mz005-sealed-run
format-mz005-sealed-run:
	@bash ./scripts/format-mz005-sealed-run.sh

.PHONY: benchmark-mz005-sealed-run
benchmark-mz005-sealed-run:
	@bash ./scripts/benchmark-mz005-sealed-run.sh

.PHONY: verify-mz005-sealed-run-docs
verify-mz005-sealed-run-docs:
	@bash ./scripts/verify-mz005-sealed-run-docs.sh

.PHONY: test-mz005-sealed-run-package
test-mz005-sealed-run-package:
	@bash ./scripts/test-mz005-sealed-run-package.sh

.PHONY: race-mz005-sealed-run
race-mz005-sealed-run:
	@bash ./scripts/race-mz005-sealed-run.sh

.PHONY: vet-mz005-sealed-run
vet-mz005-sealed-run:
	@bash ./scripts/vet-mz005-sealed-run.sh

.PHONY: stage-mz005-sealed-run
stage-mz005-sealed-run:
	@bash ./scripts/stage-mz005-sealed-run.sh

.PHONY: commit-mz005-sealed-run
commit-mz005-sealed-run:
	@bash ./scripts/commit-mz005-sealed-run.sh

.PHONY: push-mz005-sealed-run
push-mz005-sealed-run:
	@bash ./scripts/push-mz005-sealed-run.sh
