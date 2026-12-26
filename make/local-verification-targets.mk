# Core verification aggregates from the root Makefile.
test: verify-go

verify: verify-local

verify-local: verify-local-contract verify-go verify-c verify-frontend verify-ops verify-benchmark-md-update

verify-local-contract:
	VERIFY_LOCAL_DOCKER_COMPOSE='$(VERIFY_LOCAL_DOCKER_COMPOSE)' ./scripts/verify-local.sh

verify-go:
	./scripts/verify-go.sh

# SQL tests include both parallel decoding and single-CPU runner contracts.
.PHONY: verify-sql-package
verify-sql-package:
	python3 -B scripts/verify-sql-package.py

verify-race:
	./scripts/verify-race.sh

verify-c:
	./scripts/verify-c-policy-test.sh
	SANITIZE_C='$(SANITIZE_C)' SANITIZE_C_ALLOW_STRICT_OVERCOMMIT='$(SANITIZE_C_ALLOW_STRICT_OVERCOMMIT)' SANITIZE_C_ALLOW_LOW_COMMIT_HEADROOM='$(SANITIZE_C_ALLOW_LOW_COMMIT_HEADROOM)' SANITIZE_C_OVERCOMMIT_MEMORY_PATH='$(SANITIZE_C_OVERCOMMIT_MEMORY_PATH)' SANITIZE_C_MEMINFO_PATH='$(SANITIZE_C_MEMINFO_PATH)' SANITIZE_C_ASAN_MIN_COMMIT_HEADROOM_KB='$(SANITIZE_C_ASAN_MIN_COMMIT_HEADROOM_KB)' ./scripts/verify-c.sh

verify-native-cache-dependency:
	./scripts/verify-native-cache-dependency.sh

verify-frontend:
	./scripts/frontend.sh verify

verify-ops:
	./scripts/verify-ops.sh

verify-benchmark-md-update:
	./scripts/verify-benchmark-md-update.sh
