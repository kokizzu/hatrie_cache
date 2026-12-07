# MZ-045 test, benchmark, and release targets
.PHONY: test-mz045
test-mz045:
	@sh ./scripts/test-mz045.sh test

.PHONY: test-mz045-package
test-mz045-package:
	@sh ./scripts/test-mz045.sh package

.PHONY: benchmark-mz045
benchmark-mz045:
	@sh ./scripts/test-mz045.sh benchmark

.PHONY: benchmark-mz045-explain-workload
benchmark-mz045-explain-workload:
	@sh ./scripts/benchmark-mz045-explain-workload.sh

.PHONY: race-mz045
race-mz045:
	@sh ./scripts/test-mz045.sh race

.PHONY: vet-mz045
vet-mz045:
	@sh ./scripts/test-mz045.sh vet

.PHONY: format-mz045
format-mz045:
	@sh ./scripts/test-mz045.sh format

.PHONY: stage-mz045
stage-mz045:
	@sh ./scripts/stage-mz045.sh

.PHONY: commit-mz045
commit-mz045:
	@sh ./scripts/commit-mz045.sh

.PHONY: push-mz045
push-mz045:
	@sh ./scripts/push-mz045.sh
