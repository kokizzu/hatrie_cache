# Redpanda source map validation
.PHONY: test-redpanda-ideas-audit verify-redpanda-ideas

test-redpanda-ideas-audit:
	python3 ./scripts/audit_redpanda_ideas.py --self-test

verify-redpanda-ideas:
	python3 ./scripts/audit_redpanda_ideas.py

# Reviewed multi-document Redpanda source inventory updates
.PHONY: test-redpanda-source-catalog-update plan-redpanda-source-catalog-update apply-redpanda-source-catalog-update verify-redpanda-source-catalog-update record-redpanda-source-catalog-receipt
RPD_SOURCE_SCREEN ?= cp4832

test-redpanda-source-catalog-update:
	python3 -B ./scripts/update_redpanda_source_catalog.py --self-test

plan-redpanda-source-catalog-update:
	python3 -B ./scripts/update_redpanda_source_catalog.py plan --screen '$(RPD_SOURCE_SCREEN)' --snapshot-at '$(SNAPSHOT_AT)'

apply-redpanda-source-catalog-update:
	python3 -B ./scripts/update_redpanda_source_catalog.py apply --screen '$(RPD_SOURCE_SCREEN)' --snapshot-at '$(SNAPSHOT_AT)'

verify-redpanda-source-catalog-update:
	python3 -B ./scripts/update_redpanda_source_catalog.py verify --screen '$(RPD_SOURCE_SCREEN)' --snapshot-at '$(SNAPSHOT_AT)'

record-redpanda-source-catalog-receipt:
	python3 -B ./scripts/update_redpanda_source_catalog.py receipt --screen '$(RPD_SOURCE_SCREEN)' --source-commit '$(SOURCE_COMMIT)' --completed-at '$(COMPLETED_AT)' --elapsed '$(ELAPSED)'
