.PHONY: audit-tmp-hatrie-all
audit-tmp-hatrie-all:
	bash ./scripts/audit-tmp-hatrie-all.sh $(or $(MODE),preview)

.PHONY: cleanup-tmp-hatrie-all
cleanup-tmp-hatrie-all:
	bash ./scripts/audit-tmp-hatrie-all.sh apply

.PHONY: cleanup-exact-tmp-path-preview cleanup-exact-tmp-path-apply cleanup-exact-tmp-path-verify test-cleanup-exact-tmp-path
cleanup-exact-tmp-path-preview: export HATRIE_EXACT_TMP_PATH = $(value TMP_PATH)
cleanup-exact-tmp-path-preview: export HATRIE_EXACT_TMP_PLAN = $(value TMP_PLAN)
cleanup-exact-tmp-path-preview:
	bash ./scripts/cleanup-exact-tmp-path.sh preview

cleanup-exact-tmp-path-apply: export HATRIE_EXACT_TMP_PATH = $(value TMP_PATH)
cleanup-exact-tmp-path-apply: export HATRIE_EXACT_TMP_PLAN = $(value TMP_PLAN)
cleanup-exact-tmp-path-apply:
	bash ./scripts/cleanup-exact-tmp-path.sh apply

cleanup-exact-tmp-path-verify: export HATRIE_EXACT_TMP_PATH = $(value TMP_PATH)
cleanup-exact-tmp-path-verify: export HATRIE_EXACT_TMP_PLAN = $(value TMP_PLAN)
cleanup-exact-tmp-path-verify:
	bash ./scripts/cleanup-exact-tmp-path.sh verify

test-cleanup-exact-tmp-path:
	bash ./scripts/test-cleanup-exact-tmp-path.sh

.PHONY: commit-tmp-cleanup
commit-tmp-cleanup:
	bash ./scripts/commit-tmp-cleanup.sh

.PHONY: push-tmp-cleanup
push-tmp-cleanup:
	bash ./scripts/push-tmp-cleanup.sh
