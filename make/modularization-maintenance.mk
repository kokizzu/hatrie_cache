.PHONY: makefile-modularization-verify
makefile-modularization-verify:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/audit_makefile_sections.py

.PHONY: makefile-split-sql-features-verify
makefile-split-sql-features-verify:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/audit_makefile_sections.py

.PHONY: optimization-failed-attempt-summary
optimization-failed-attempt-summary:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_failed_attempt_summary.py

goal-progress-stage:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_goal_progress.py stage

goal-progress-review:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_goal_progress.py review

goal-progress-commit:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_goal_progress.py commit

goal-progress-push:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_goal_progress.py push


.PHONY: makefile-split-pgwire-publish-check makefile-split-pgwire-publish-stage
.PHONY: makefile-split-pgwire-publish-review makefile-split-pgwire-publish-commit
.PHONY: makefile-split-pgwire-publish-push makefile-split-pgwire-progress-stage
.PHONY: makefile-split-pgwire-progress-review makefile-split-pgwire-progress-commit
.PHONY: makefile-split-pgwire-progress-push
makefile-split-pgwire-publish-check:
	python3 scripts/publish_makefile_split.py pgwire-check

makefile-split-pgwire-publish-stage:
	python3 scripts/publish_makefile_split.py pgwire-stage

makefile-split-pgwire-publish-review:
	python3 scripts/publish_makefile_split.py pgwire-review

makefile-split-pgwire-publish-commit:
	python3 scripts/publish_makefile_split.py pgwire-commit

makefile-split-pgwire-publish-push:
	python3 scripts/publish_makefile_split.py pgwire-push

makefile-split-pgwire-progress-stage:
	python3 scripts/publish_makefile_split.py pgwire-progress-stage

makefile-split-pgwire-progress-review:
	python3 scripts/publish_makefile_split.py pgwire-progress-review

makefile-split-pgwire-progress-commit:
	python3 scripts/publish_makefile_split.py pgwire-progress-commit

makefile-split-pgwire-progress-push:
	python3 scripts/publish_makefile_split.py pgwire-progress-push
