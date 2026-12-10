test-sql-borrowed-indexed-join:
	sh ./scripts/test-sql-borrowed-indexed-join.sh

test-sql-runtime-join-filter:
	sh ./scripts/test-sql-runtime-join-filter.sh

benchmark-sql-runtime-join-filter:
	sh ./scripts/benchmark-sql-runtime-join-filter.sh

format-sql-runtime-join-filter:
	sh ./scripts/format-sql-runtime-join-filter.sh

deliver-sql-runtime-join-filter:
	sh ./scripts/deliver-sql-runtime-join-filter.sh apply

check-sql-runtime-join-filter-stage:
	sh ./scripts/deliver-sql-runtime-join-filter.sh check

commit-sql-runtime-join-filter:
	sh ./scripts/deliver-sql-runtime-join-filter.sh commit

push-sql-runtime-join-filter:
	sh ./scripts/deliver-sql-runtime-join-filter.sh push

audit-adoption-next-idea:
	sh ./scripts/audit-adoption-next-idea.sh

inspect-arrangement-core:
	sh ./scripts/inspect-arrangement-core.sh




benchmark-sql-borrowed-indexed-join:
	sh ./scripts/benchmark-sql-borrowed-indexed-join.sh
verify-sql-borrowed-indexed-join:
	sh ./scripts/verify-sql-borrowed-indexed-join.sh

deliver-sql-borrowed-indexed-join-plan:
	sh ./scripts/deliver-sql-borrowed-indexed-join-plan.sh

deliver-sql-borrowed-indexed-join:
	sh ./scripts/deliver-sql-borrowed-indexed-join.sh apply
check-sql-borrowed-indexed-join-stage:
	sh ./scripts/deliver-sql-borrowed-indexed-join.sh check
test-sql-typed-minmax:
	sh ./scripts/test-sql-typed-minmax.sh
benchmark-sql-typed-minmax:
	sh ./scripts/benchmark-sql-typed-minmax.sh
verify-sql-typed-minmax:
	sh ./scripts/verify-sql-typed-minmax.sh

deliver-sql-typed-minmax-plan:
	sh ./scripts/deliver-sql-typed-minmax-plan.sh

deliver-sql-typed-minmax:
	sh ./scripts/deliver-sql-typed-minmax.sh apply
check-sql-typed-minmax-stage:
	sh ./scripts/deliver-sql-typed-minmax.sh check
test-sql-temporal-storage:
	sh ./scripts/test-sql-temporal-storage.sh

benchmark-sql-temporal-storage:
	sh ./scripts/benchmark-sql-temporal-storage.sh
verify-sql-temporal-storage:
	sh ./scripts/verify-sql-temporal-storage.sh

deliver-sql-temporal-storage-plan:
	sh ./scripts/deliver-sql-temporal-storage-plan.sh

deliver-sql-temporal-storage:
	sh ./scripts/deliver-sql-temporal-storage.sh apply

test-sql-typed-distinct:
	sh ./scripts/test-sql-typed-distinct.sh

benchmark-sql-typed-distinct:
	sh ./scripts/benchmark-sql-typed-distinct.sh
verify-sql-typed-distinct:
	sh ./scripts/verify-sql-typed-distinct.sh

deliver-sql-typed-distinct-plan:
	sh ./scripts/deliver-sql-typed-distinct-plan.sh

deliver-sql-typed-distinct:
	sh ./scripts/deliver-sql-typed-distinct.sh apply
check-sql-typed-distinct-stage:
	sh ./scripts/deliver-sql-typed-distinct.sh check

test-sql-typed-dictionary-storage:
	sh ./scripts/test-sql-typed-dictionary-storage.sh

benchmark-sql-typed-dictionary-storage:
	sh ./scripts/benchmark-sql-typed-dictionary-storage.sh
verify-sql-typed-dictionary-storage:
	sh ./scripts/verify-sql-typed-dictionary-storage.sh

deliver-sql-typed-dictionary-storage-plan:
	sh ./scripts/deliver-sql-typed-dictionary-storage-plan.sh

deliver-sql-typed-dictionary-storage:
	sh ./scripts/deliver-sql-typed-dictionary-storage.sh apply
check-sql-typed-dictionary-storage-stage:
	sh ./scripts/deliver-sql-typed-dictionary-storage.sh check
check-sql-temporal-storage-stage:
	sh ./scripts/deliver-sql-temporal-storage.sh check

test-sql-partial-index:
	sh ./scripts/test-sql-partial-index.sh

benchmark-sql-partial-index:
	sh ./scripts/benchmark-sql-partial-index.sh
verify-sql-partial-index:
	sh ./scripts/verify-sql-partial-index.sh

deliver-sql-partial-index-plan:
	sh ./scripts/deliver-sql-partial-index-plan.sh

deliver-sql-partial-index:
	sh ./scripts/deliver-sql-partial-index.sh apply
check-sql-partial-index-stage:
	sh ./scripts/deliver-sql-partial-index.sh check
