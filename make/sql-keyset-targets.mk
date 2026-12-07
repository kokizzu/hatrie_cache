# SQL keyset pagination targets
.PHONY: test-sql-keyset
test-sql-keyset:
	sh ./scripts/test-sql-keyset.sh

.PHONY: benchmark-sql-keyset
benchmark-sql-keyset:
	sh ./scripts/benchmark-sql-keyset.sh

.PHONY: test-sql-keyset-hattrie
test-sql-keyset-hattrie:
	sh ./scripts/test-sql-keyset-hattrie.sh
.PHONY: inspect-keyset-hattrie-method
inspect-keyset-hattrie-method:
	sh ./scripts/inspect-keyset-hattrie-method.sh
.PHONY: inspect-sql-keyset-hattrie-test
inspect-sql-keyset-hattrie-test:
	sh ./scripts/inspect-sql-keyset-hattrie-test.sh
.PHONY: inspect-sql-order-null-semantics
inspect-sql-order-null-semantics:
	sh ./scripts/inspect-sql-order-null-semantics.sh
.PHONY: inspect-keyset-facade
inspect-keyset-facade:
	sh ./scripts/inspect-keyset-facade.sh
.PHONY: inspect-sql-query-request-path
inspect-sql-query-request-path:
	sh ./scripts/inspect-sql-query-request-path.sh
.PHONY: inspect-sql-client-page
inspect-sql-client-page:
	sh ./scripts/inspect-sql-client-page.sh
.PHONY: benchmark-sql-keyset-hattrie
benchmark-sql-keyset-hattrie:
	sh ./scripts/benchmark-sql-keyset-hattrie.sh
.PHONY: inspect-test-trie
inspect-test-trie:
	sh ./scripts/inspect-test-trie.sh
.PHONY: inspect-keyset-worktree
inspect-keyset-worktree:
	sh ./scripts/inspect-keyset-worktree.sh

.PHONY: deliver-sql-keyset
deliver-sql-keyset:
	sh ./scripts/deliver-sql-keyset.sh apply

.PHONY: inspect-keyset-stage
inspect-keyset-stage:
	sh ./scripts/inspect-keyset-stage.sh

.PHONY: commit-sql-keyset
commit-sql-keyset:
	sh ./scripts/deliver-sql-keyset.sh commit

.PHONY: push-sql-keyset
push-sql-keyset:
	sh ./scripts/deliver-sql-keyset.sh push
