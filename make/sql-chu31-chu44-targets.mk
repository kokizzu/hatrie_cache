# SQL CHU-31 through CHU-44 target workflows
.PHONY: test-chu31 benchmark-chu31 format-chu31 test-chu31-package race-chu31 vet-chu31
test-chu31:
	bash ./scripts/test-chu31.sh

benchmark-chu31:
	bash ./scripts/benchmark-chu31.sh

format-chu31:
	bash ./scripts/format-chu31.sh

test-chu31-package:
	bash ./scripts/test-chu31-package.sh

race-chu31:
	bash ./scripts/race-chu31.sh

vet-chu31:
	bash ./scripts/vet-chu31.sh

.PHONY: test-chu32 benchmark-chu32 format-chu32 test-chu32-package race-chu32 vet-chu32
test-chu32:
	bash ./scripts/test-chu32.sh

benchmark-chu32:
	bash ./scripts/benchmark-chu32.sh

format-chu32:
	bash ./scripts/format-chu32.sh

test-chu32-package:
	bash ./scripts/test-chu32-package.sh

race-chu32:
	bash ./scripts/race-chu32.sh

vet-chu32:
	bash ./scripts/vet-chu32.sh

.PHONY: format-chu33
format-chu33:
	bash ./scripts/format-chu33.sh

.PHONY: test-chu33
test-chu33:
	bash ./scripts/test-chu33.sh

.PHONY: benchmark-chu33
benchmark-chu33:
	bash ./scripts/benchmark-chu33.sh

.PHONY: test-chu33-package
test-chu33-package:
	bash ./scripts/test-chu33-package.sh

.PHONY: race-chu33
race-chu33:
	bash ./scripts/race-chu33.sh

.PHONY: vet-chu33
vet-chu33:
	bash ./scripts/vet-chu33.sh

.PHONY: verify-chu33
verify-chu33:
	bash ./scripts/verify-chu33.sh

.PHONY: test-chu34
test-chu34:
	bash ./scripts/test-chu34.sh

.PHONY: benchmark-chu34
benchmark-chu34:
	bash ./scripts/benchmark-chu34.sh

.PHONY: format-chu34
format-chu34:
	bash ./scripts/format-chu34.sh

.PHONY: test-chu34-package
test-chu34-package:
	bash ./scripts/test-chu34-package.sh

.PHONY: race-chu34
race-chu34:
	bash ./scripts/race-chu34.sh

.PHONY: vet-chu34
vet-chu34:
	bash ./scripts/vet-chu34.sh

.PHONY: verify-chu34
verify-chu34:
	bash ./scripts/verify-chu34.sh

.PHONY: commit-chu34 push-chu34
commit-chu34:
	bash ./scripts/commit-chu34.sh

push-chu34:
	bash ./scripts/push-chu34.sh

.PHONY: test-chu35 test-chu35-package benchmark-chu35-baseline benchmark-chu35 format-chu35 race-chu35 vet-chu35 verify-chu35
test-chu35:
	bash ./scripts/test-chu35.sh

test-chu35-package:
	bash ./scripts/test-chu35-package.sh

benchmark-chu35-baseline:
	bash ./scripts/benchmark-chu35-baseline.sh

benchmark-chu35:
	bash ./scripts/benchmark-chu35.sh

format-chu35:
	bash ./scripts/format-chu35.sh

race-chu35:
	bash ./scripts/race-chu35.sh

vet-chu35:
	bash ./scripts/vet-chu35.sh

verify-chu35:
	bash ./scripts/verify-chu35.sh

.PHONY: commit-chu35 push-chu35
commit-chu35:
	bash ./scripts/commit-chu35.sh

push-chu35:
	bash ./scripts/push-chu35.sh

.PHONY: test-chu36
test-chu36:
	bash ./scripts/test-chu36.sh

.PHONY: benchmark-chu36
benchmark-chu36:
	bash ./scripts/benchmark-chu36.sh

.PHONY: format-chu36
format-chu36:
	bash ./scripts/format-chu36.sh

.PHONY: test-chu36-package
test-chu36-package:
	bash ./scripts/test-chu36-package.sh

.PHONY: race-chu36
race-chu36:
	bash ./scripts/race-chu36.sh

.PHONY: vet-chu36
vet-chu36:
	bash ./scripts/vet-chu36.sh

.PHONY: verify-chu36
verify-chu36:
	bash ./scripts/verify-chu36.sh

.PHONY: commit-chu36
commit-chu36:
	bash ./scripts/commit-chu36.sh

.PHONY: push-chu36
push-chu36:
	bash ./scripts/push-chu36.sh

.PHONY: test-chu37
test-chu37:
	bash ./scripts/test-chu37.sh

.PHONY: benchmark-chu37
benchmark-chu37:
	bash ./scripts/benchmark-chu37.sh

.PHONY: format-chu37
format-chu37:
	bash ./scripts/format-chu37.sh

.PHONY: test-chu37-package
test-chu37-package:
	bash ./scripts/test-chu37-package.sh

.PHONY: race-chu37
race-chu37:
	bash ./scripts/race-chu37.sh

.PHONY: vet-chu37
vet-chu37:
	bash ./scripts/vet-chu37.sh

.PHONY: verify-chu37
verify-chu37:
	bash ./scripts/verify-chu37.sh

.PHONY: commit-chu37
commit-chu37:
	bash ./scripts/commit-chu37.sh

.PHONY: push-chu37
push-chu37:
	bash ./scripts/push-chu37.sh

.PHONY: format-chu41 test-chu41 benchmark-chu41 test-chu41-package race-chu41 vet-chu41 verify-chu41 commit-chu41 push-chu41

format-chu41:
	bash ./scripts/format-chu41.sh

test-chu41:
	bash ./scripts/test-chu41.sh

benchmark-chu41:
	bash ./scripts/benchmark-chu41.sh

test-chu41-package:
	bash ./scripts/test-chu41-package.sh

race-chu41:
	bash ./scripts/race-chu41.sh

vet-chu41:
	bash ./scripts/vet-chu41.sh

verify-chu41:
	bash ./scripts/verify-chu41.sh

commit-chu41:
	bash ./scripts/commit-chu41.sh

push-chu41:
	bash ./scripts/push-chu41.sh

.PHONY: test-chu44 benchmark-chu44
test-chu44:
	bash ./scripts/test-chu44.sh
benchmark-chu44:
	bash ./scripts/benchmark-chu44.sh

.PHONY: format-chu44
format-chu44:
	bash ./scripts/format-chu44.sh

.PHONY: test-chu44-package
test-chu44-package:
	bash ./scripts/test-chu44-package.sh

.PHONY: race-chu44
race-chu44:
	bash ./scripts/race-chu44.sh

.PHONY: vet-chu44
vet-chu44:
	bash ./scripts/vet-chu44.sh

.PHONY: verify-chu44
verify-chu44:
	bash ./scripts/verify-chu44.sh

.PHONY: commit-chu44 push-chu44
commit-chu44:
	bash ./scripts/commit-chu44.sh
push-chu44:
	bash ./scripts/push-chu44.sh

.PHONY: format-chu39 test-chu39 benchmark-chu39
format-chu39:
	bash ./scripts/format-chu39.sh

test-chu39:
	bash ./scripts/test-chu39.sh

benchmark-chu39:
	bash ./scripts/benchmark-chu39.sh

test-chu39-package:
	bash ./scripts/test-chu39-package.sh

race-chu39:
	bash ./scripts/race-chu39.sh

vet-chu39:
	bash ./scripts/vet-chu39.sh

verify-chu39:
	bash ./scripts/verify-chu39.sh

.PHONY: commit-chu39 push-chu39
commit-chu39:
	bash ./scripts/commit-chu39.sh

push-chu39:
	bash ./scripts/push-chu39.sh
