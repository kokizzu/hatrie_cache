audit-slow-query-contract:
	sh ./scripts/audit-sql-catalog-goal.sh slow-query

audit-package-layout:
	sh ./scripts/audit-sql-catalog-goal.sh packages

audit-sql-catalog-overview:
	sh ./scripts/audit-sql-catalog-goal.sh overview

audit-sql-catalog-contracts:
	sh ./scripts/audit-sql-catalog-goal.sh contracts

test-sql-slow-query-samples:
	sh ./scripts/test-sql-slow-query-samples.sh

format-sql-slow-query-samples:
	sh ./scripts/format-sql-slow-query-samples.sh

review-sql-slow-query-samples:
	sh ./scripts/review-sql-slow-query-samples.sh

commit-sql-slow-query-samples:
	sh ./scripts/commit-sql-slow-query-samples.sh

test-sql-index-hints:
	sh ./scripts/test-sql-index-hints.sh

format-sql-index-hints:
	sh ./scripts/format-sql-index-hints.sh

review-sql-index-hints:
	sh ./scripts/review-sql-index-hints.sh

commit-sql-index-hints:
	sh ./scripts/commit-sql-index-hints.sh

test-sql-null-semantics:
	sh ./scripts/test-sql-null-semantics.sh

format-sql-null-semantics:
	sh ./scripts/format-sql-null-semantics.sh

review-sql-null-semantics:
	sh ./scripts/review-sql-null-semantics.sh

commit-sql-null-semantics:
	sh ./scripts/commit-sql-null-semantics.sh

test-sql-catalog:
	sh ./scripts/test-sql-catalog.sh

format-sql-catalog:
	sh ./scripts/format-sql-catalog.sh

review-sql-catalog:
	sh ./scripts/review-sql-catalog.sh

commit-sql-catalog:
	sh ./scripts/commit-sql-catalog.sh

test-sql-explain-format:
	sh ./scripts/test-sql-explain-format.sh

format-sql-explain-format:
	sh ./scripts/format-sql-explain-format.sh

review-sql-explain-format:
	sh ./scripts/review-sql-explain-format.sh

commit-sql-explain-format:
	sh ./scripts/commit-sql-explain-format.sh

test-sql-session:
	sh ./scripts/test-sql-session.sh

format-sql-session:
	sh ./scripts/format-sql-session.sh

commit-sql-session:
	sh ./scripts/commit-sql-session.sh
