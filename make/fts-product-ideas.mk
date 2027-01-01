# Full-text search source map validation
.PHONY: test-fts-product-ideas-audit verify-fts-product-ideas verify-fts-catalog-crosswalk
.PHONY: test-fts-source-catalog-update test-fts-source-catalog-receipt plan-fts-source-catalog-update apply-fts-source-catalog-update verify-fts-source-catalog-update record-fts-source-catalog-receipt

test-fts-product-ideas-audit:
	python3 ./scripts/audit_fts_product_ideas.py --self-test

verify-fts-product-ideas:
	python3 ./scripts/audit_fts_product_ideas.py

verify-fts-catalog-crosswalk:
	python3 ./scripts/audit_fts_product_ideas.py --crosswalk-only

# Reviewed multi-document source inventory updates
FTS_SOURCE_SCREEN ?= cp5220

test-fts-source-catalog-update:
	python3 -B ./scripts/update_fts_source_catalog.py --self-test

test-fts-source-catalog-receipt:
	python3 -B ./scripts/update_fts_source_catalog.py --receipt-self-test

plan-fts-source-catalog-update:
	python3 -B ./scripts/update_fts_source_catalog.py plan --screen '$(FTS_SOURCE_SCREEN)' --snapshot-at '$(SNAPSHOT_AT)'

apply-fts-source-catalog-update:
	python3 -B ./scripts/update_fts_source_catalog.py apply --screen '$(FTS_SOURCE_SCREEN)' --snapshot-at '$(SNAPSHOT_AT)'

verify-fts-source-catalog-update:
	python3 -B ./scripts/update_fts_source_catalog.py verify --screen '$(FTS_SOURCE_SCREEN)' --snapshot-at '$(SNAPSHOT_AT)'

record-fts-source-catalog-receipt:
	python3 -B ./scripts/update_fts_source_catalog.py receipt --screen '$(FTS_SOURCE_SCREEN)' --source-commit '$(SOURCE_COMMIT)' --completed-at '$(COMPLETED_AT)' --elapsed '$(ELAPSED)'
