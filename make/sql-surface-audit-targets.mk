# SQL surface and contract inspection targets.
.PHONY: inspect-sql-surface
inspect-sql-surface:
	sh ./scripts/inspect-sql-surface.sh symbols

.PHONY: inspect-sql-index
inspect-sql-index:
	sh ./scripts/inspect-sql-surface.sh index

.PHONY: inspect-sql-query
inspect-sql-query:
	sh ./scripts/inspect-sql-surface.sh query

.PHONY: inspect-sql-typed
inspect-sql-typed:
	sh ./scripts/inspect-sql-surface.sh typed

.PHONY: inspect-sql-secondary
inspect-sql-secondary:
	sh ./scripts/inspect-sql-surface.sh secondary

.PHONY: inspect-sql-stats
inspect-sql-stats:
	sh ./scripts/inspect-sql-surface.sh stats

.PHONY: inspect-sql-transaction
inspect-sql-transaction:
	sh ./scripts/inspect-sql-surface.sh transaction

.PHONY: inspect-sql-result
inspect-sql-result:
	sh ./scripts/inspect-sql-surface.sh result

.PHONY: inspect-sql-subscription
inspect-sql-subscription:
	sh ./scripts/inspect-sql-surface.sh subscription

.PHONY: inspect-sql-join
inspect-sql-join:
	sh ./scripts/inspect-sql-surface.sh join

inspect-sql-join-core:
	sh ./scripts/inspect-sql-join-core.sh

.PHONY: inspect-sql-async
inspect-sql-async:
	sh ./scripts/inspect-sql-surface.sh async

.PHONY: inspect-sql-asof
inspect-sql-asof:
	sh ./scripts/inspect-sql-surface.sh asof

.PHONY: inspect-sql-projection
inspect-sql-projection:
	sh ./scripts/inspect-sql-surface.sh projection

inspect-sql-projection-core:
	sh ./scripts/inspect-sql-projection-core.sh

inspect-sql-contracts-core:
	sh ./scripts/inspect-sql-contracts-core.sh

inspect-doc-tails:
	sh ./scripts/inspect-doc-tails.sh

inspect-projection-worktree:
	sh ./scripts/inspect-projection-worktree.sh

.PHONY: inspect-sql-constraint
inspect-sql-constraint:
	sh ./scripts/inspect-sql-surface.sh constraint
