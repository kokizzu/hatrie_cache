.PHONY: makefile-modularization-verify
makefile-modularization-verify:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/audit_makefile_sections.py

.PHONY: test-makefile-split-plan-cleanup
test-makefile-split-plan-cleanup:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/test_cleanup_makefile_split_plans.py

.PHONY: test-split-makefile-section
test-split-makefile-section:
	PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover -s scripts -p 'test_split_makefile_section.py' -v

MAKEFILE_SPLIT_CLEANUP_PLAN ?= /tmp/hatrie-makefile-split-cleanup.plan
MAKEFILE_SPLIT_CLEANUP_PATHS ?=
MAKEFILE_SPLIT_PRIVATE_PATH ?=
.PHONY: makefile-split-plan-cleanup-preview makefile-split-plan-cleanup-apply
.PHONY: makefile-split-plan-private
makefile-split-plan-cleanup-preview:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/cleanup_makefile_split_plans.py plan --plan '$(MAKEFILE_SPLIT_CLEANUP_PLAN)' --paths '$(MAKEFILE_SPLIT_CLEANUP_PATHS)'

makefile-split-plan-cleanup-apply:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/cleanup_makefile_split_plans.py apply --plan '$(MAKEFILE_SPLIT_CLEANUP_PLAN)'

makefile-split-plan-private:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/cleanup_makefile_split_plans.py secure --paths '$(MAKEFILE_SPLIT_PRIVATE_PATH)'

BOUNDED_SPLIT_PLAN ?= recovery-artifacts/makefile-split-codec-20261205/plan.json
BOUNDED_SPLIT_SOURCE ?= Makefile
BOUNDED_SPLIT_HEADING ?= \# default-value-suppression-feature
BOUNDED_SPLIT_END_ANCHOR ?= test-topk-c222:
BOUNDED_SPLIT_DESTINATION ?= make/codec-feature-targets.mk
BOUNDED_SPLIT_INCLUDE_LINE ?= include make/codec-feature-targets.mk
BOUNDED_SPLIT_PREVIEW_TARGET ?= test-codec-default-value-suppression

.PHONY: makefile-split-bounded-plan makefile-split-bounded-apply makefile-split-bounded-verify
makefile-split-bounded-plan:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/split_makefile_section.py plan \
		--plan '$(BOUNDED_SPLIT_PLAN)' \
		--source '$(BOUNDED_SPLIT_SOURCE)' \
		--heading '$(BOUNDED_SPLIT_HEADING)' \
		--end-anchor '$(BOUNDED_SPLIT_END_ANCHOR)' \
		--destination '$(BOUNDED_SPLIT_DESTINATION)' \
		--include-line '$(BOUNDED_SPLIT_INCLUDE_LINE)' \
		--preview-target '$(BOUNDED_SPLIT_PREVIEW_TARGET)'

makefile-split-bounded-apply:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/split_makefile_section.py apply \
		--plan '$(BOUNDED_SPLIT_PLAN)' \
		--source '$(BOUNDED_SPLIT_SOURCE)'

makefile-split-bounded-verify:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/split_makefile_section.py verify \
		--plan '$(BOUNDED_SPLIT_PLAN)' \
		--source '$(BOUNDED_SPLIT_SOURCE)'

.PHONY: makefile-split-codec-publish-check makefile-split-codec-publish-stage
.PHONY: makefile-split-codec-publish-review makefile-split-codec-publish-commit
.PHONY: makefile-split-codec-publish-push
makefile-split-codec-publish-check:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_makefile_split.py codec-check

makefile-split-codec-publish-stage:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_makefile_split.py codec-stage

makefile-split-codec-publish-review:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_makefile_split.py codec-review

makefile-split-codec-publish-commit:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_makefile_split.py codec-commit

makefile-split-codec-publish-push:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_makefile_split.py codec-push

.PHONY: makefile-split-safe-test-cleanup-publish-check
.PHONY: makefile-split-safe-test-cleanup-publish-stage
.PHONY: makefile-split-safe-test-cleanup-publish-review
.PHONY: makefile-split-safe-test-cleanup-publish-commit
.PHONY: makefile-split-safe-test-cleanup-publish-push
makefile-split-safe-test-cleanup-publish-check:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_makefile_split.py safe-cleanup-check

makefile-split-safe-test-cleanup-publish-stage:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_makefile_split.py safe-cleanup-stage

makefile-split-safe-test-cleanup-publish-review:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_makefile_split.py safe-cleanup-review

makefile-split-safe-test-cleanup-publish-commit:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_makefile_split.py safe-cleanup-commit

makefile-split-safe-test-cleanup-publish-push:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_makefile_split.py safe-cleanup-push

.PHONY: ch037-publication-check ch037-publication-stage ch037-publication-review
.PHONY: ch037-publication-commit ch037-publication-push
ch037-publication-check:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_makefile_split.py ch037-check

ch037-publication-stage:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_makefile_split.py ch037-stage

ch037-publication-review:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_makefile_split.py ch037-review

ch037-publication-commit:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_makefile_split.py ch037-commit

ch037-publication-push:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_makefile_split.py ch037-push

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
