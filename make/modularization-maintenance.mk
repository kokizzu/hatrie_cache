.PHONY: makefile-modularization-verify
makefile-modularization-verify:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/audit_makefile_sections.py

.PHONY: makefile-split-sql-features-verify
makefile-split-sql-features-verify:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/audit_makefile_sections.py

.PHONY: optimization-failed-attempt-summary
optimization-failed-attempt-summary:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_failed_attempt_summary.py
