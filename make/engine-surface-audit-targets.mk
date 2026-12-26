audit-engine-surface:
	bash scripts/audit-engine-surface.sh

audit-engine-surface-typed-table:
	DETAIL=typed-table bash scripts/audit-engine-surface.sh

audit-engine-surface-storage:
	DETAIL=storage bash scripts/audit-engine-surface.sh

audit-engine-surface-query:
	DETAIL=query bash scripts/audit-engine-surface.sh

audit-engine-surface-typed-table-symbols:
	DETAIL=typed-table-symbols bash scripts/audit-engine-surface.sh

audit-engine-surface-mvcc:
	DETAIL=mvcc bash scripts/audit-engine-surface.sh

audit-engine-surface-mvcc-docs:
	DETAIL=mvcc-docs bash scripts/audit-engine-surface.sh

audit-engine-surface-makefile:
	DETAIL=makefile bash scripts/audit-engine-surface.sh

audit-engine-surface-delivery:
	DETAIL=delivery bash scripts/audit-engine-surface.sh

.PHONY: inspect-readme-links
inspect-readme-links:
	sh ./scripts/inspect-readme-links.sh
