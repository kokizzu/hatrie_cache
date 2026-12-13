# sql-typed-table-patch-parts-targets
test-sql-typed-table-patch-parts:
	bash scripts/test-sql-typed-table-patch-parts.sh

.PHONY: format-sql-typed-table-patch-parts
format-sql-typed-table-patch-parts:
	bash scripts/format-sql-typed-table-patch-parts.sh

.PHONY: deliver-sql-typed-table-patch-parts
deliver-sql-typed-table-patch-parts:
	bash scripts/deliver-sql-typed-table-patch-parts.sh apply

.PHONY: check-sql-typed-table-patch-parts
check-sql-typed-table-patch-parts:
	bash scripts/deliver-sql-typed-table-patch-parts.sh check

.PHONY: commit-sql-typed-table-patch-parts
commit-sql-typed-table-patch-parts:
	bash scripts/deliver-sql-typed-table-patch-parts.sh commit

.PHONY: push-sql-typed-table-patch-parts
push-sql-typed-table-patch-parts:
	bash scripts/deliver-sql-typed-table-patch-parts.sh push
