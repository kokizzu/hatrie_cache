.PHONY: format-c231-memory-admission test-c231-memory-admission race-c231-memory-admission benchmark-c231-memory-admission-baseline benchmark-c231-memory-admission
format-c231-memory-admission:
	bash scripts/format-c231-memory-admission.sh

test-c231-memory-admission:
	bash scripts/test-c231-memory-admission.sh

race-c231-memory-admission:
	bash scripts/race-c231-memory-admission.sh

benchmark-c231-memory-admission-baseline:
	bash scripts/benchmark-c231-memory-admission-baseline.sh

benchmark-c231-memory-admission:
	bash scripts/benchmark-c231-memory-admission.sh
.PHONY: format-c233 test-c233 race-c233 benchmark-c233

format-c233:
	@bash scripts/format-c233.sh

test-c233:
	@bash scripts/test-c233.sh

race-c233:
	@bash scripts/race-c233.sh

benchmark-c233:
	@bash scripts/benchmark-c233.sh

.PHONY: test-tenant-resource-limits
test-tenant-resource-limits:
	sh ./scripts/test-tenant-resource-limits.sh test

.PHONY: race-tenant-resource-limits
race-tenant-resource-limits:
	sh ./scripts/test-tenant-resource-limits.sh race

.PHONY: format-tenant-resource-limits
format-tenant-resource-limits:
	sh ./scripts/test-tenant-resource-limits.sh format

.PHONY: inspect-tenant-resource-limits-delivery
inspect-tenant-resource-limits-delivery:
	sh ./scripts/deliver-tenant-resource-limits.sh inspect

.PHONY: commit-tenant-resource-limits
commit-tenant-resource-limits:
	sh ./scripts/deliver-tenant-resource-limits.sh commit

.PHONY: push-tenant-resource-limits
push-tenant-resource-limits:
	sh ./scripts/deliver-tenant-resource-limits.sh push
