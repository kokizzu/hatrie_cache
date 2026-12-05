.PHONY: makefile-modularization-verify
makefile-modularization-verify:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/audit_makefile_sections.py

.PHONY: makefile-split-sql-features-verify
makefile-split-sql-features-verify:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/audit_makefile_sections.py
