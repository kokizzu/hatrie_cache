test-sql-query-manager:
	bash ./scripts/test-sql-query-manager.sh
.PHONY: format-sql-query-manager
format-sql-query-manager:
	bash ./scripts/format-sql-query-manager.sh
.PHONY: benchmark-sql-query-manager
benchmark-sql-query-manager:
	bash ./scripts/benchmark-sql-query-manager.sh
format-sql-index-advisor:
	sh ./scripts/format-sql-index-advisor.sh
benchmark-sql-index-advisor:
	sh ./scripts/benchmark-sql-index-advisor.sh
test-sql-multikey:
	sh ./scripts/test-sql-multikey.sh

format-sql-multikey:
	sh ./scripts/format-sql-multikey.sh

benchmark-sql-multikey:
	sh ./scripts/benchmark-sql-multikey.sh

test-t028:
	sh ./scripts/test-t028.sh

format-t028:
	sh ./scripts/format-t028.sh

test-t029:
	sh ./scripts/test-t029.sh

format-t029:
	sh ./scripts/format-t029.sh

test-t030:
	sh ./scripts/test-t030.sh

format-t030:
	sh ./scripts/format-t030.sh

test-t031:
	sh ./scripts/test-t031.sh
.PHONY: commit-c024-audit
commit-c024-audit:
	bash ./scripts/commit-c024-audit.sh
.PHONY: test-c036-durable-mutation-queue
test-c036-durable-mutation-queue:
	bash ./scripts/test-c036-durable-mutation-queue.sh
.PHONY: commit-c036-audit
commit-c036-audit:
	bash ./scripts/commit-c036-audit.sh

.PHONY: audit-next-inspiration
audit-next-inspiration:
	sh ./scripts/audit-next-inspiration.sh

.PHONY: audit-inspiration-unchecked
audit-inspiration-unchecked:
	sh ./scripts/audit-inspiration-unchecked.sh
