.PHONY: makefile-split-inventory makefile-split-plan makefile-split-apply makefile-split-normalize makefile-split-verify makefile-split-c015-runner-review makefile-split-publisher-review makefile-split-progress-review makefile-split-publish-check makefile-split-publish-unstage makefile-split-publish-stage makefile-split-publish-review makefile-split-publish-commit makefile-split-publish-push makefile-split-publish-status makefile-split-progress-stage makefile-split-progress-review-staged makefile-split-progress-commit makefile-split-progress-push

.PHONY: optimization-wire-review makefile-split-planner-review makefile-split-tt048-review makefile-split-tt048-runner-review makefile-split-cleanup-wrapper-review makefile-split-tt048-plan makefile-split-tt048-apply makefile-split-tt048-normalize makefile-split-tt048-verify makefile-split-publisher-script-review

TT048_SPLIT_PLAN ?= recovery-artifacts/makefile-split-tt048-20261204/plan.json
TT048_SPLIT_HEADING ?= TT-048 priority visibility queue targets
TT048_SPLIT_DESTINATION ?= make/tt048-priority-visibility-queue.mk
TT048_SPLIT_INCLUDE_LINE ?= include make/tt048-priority-visibility-queue.mk
TT048_SPLIT_PREVIEW_TARGET ?= test-race-tt048-c296

makefile-split-inventory:
	python3 scripts/makefile_section_inventory.py

makefile-split-plan:
	python3 scripts/split_makefile_section.py plan \
		$(if $(SPLIT_SOURCE),--source '$(SPLIT_SOURCE)') \
		$(if $(SPLIT_PLAN),--plan '$(SPLIT_PLAN)') \
		$(if $(SPLIT_HEADING),--heading '$(SPLIT_HEADING)') \
		$(if $(SPLIT_END_ANCHOR),--end-anchor '$(SPLIT_END_ANCHOR)') \
		$(if $(SPLIT_DESTINATION),--destination '$(SPLIT_DESTINATION)') \
		$(if $(SPLIT_INCLUDE_LINE),--include-line '$(SPLIT_INCLUDE_LINE)') \
		$(if $(SPLIT_PREVIEW_TARGET),--preview-target '$(SPLIT_PREVIEW_TARGET)')

makefile-split-apply:
	python3 scripts/split_makefile_section.py apply $(if $(SPLIT_PLAN),--plan '$(SPLIT_PLAN)')

makefile-split-normalize:
	python3 scripts/split_makefile_section.py normalize $(if $(SPLIT_PLAN),--plan '$(SPLIT_PLAN)')

makefile-split-verify:
	python3 scripts/split_makefile_section.py verify $(if $(SPLIT_PLAN),--plan '$(SPLIT_PLAN)')

makefile-split-c015-runner-review:
	python3 scripts/optimization_source_report.py \
		--source scripts/go-test-isolated.sh \
		--history BENCHMARK.md \
		--term c015

makefile-split-publisher-review:
	python3 scripts/optimization_source_report.py \
		--source scripts/publish_makefile_split.py \
		--history BENCHMARK.md \
		--term c015

makefile-split-planner-review:
	python3 scripts/optimization_source_report.py \
		--source scripts/split_makefile_section.py \
		--history BENCHMARK.md \
		--tail 260 \
		--term C015

.PHONY: makefile-split-tt048-publish-check makefile-split-tt048-publish-stage makefile-split-tt048-publish-review makefile-split-tt048-publish-commit makefile-split-tt048-publish-push makefile-split-tt048-progress-stage makefile-split-tt048-progress-review makefile-split-tt048-progress-commit makefile-split-tt048-progress-push
makefile-split-tt048-publish-check:
	python3 scripts/publish_makefile_split.py tt048-check

makefile-split-tt048-publish-stage:
	python3 scripts/publish_makefile_split.py tt048-stage

makefile-split-tt048-publish-review:
	python3 scripts/publish_makefile_split.py tt048-review

makefile-split-tt048-publish-commit:
	python3 scripts/publish_makefile_split.py tt048-commit

makefile-split-tt048-publish-push:
	python3 scripts/publish_makefile_split.py tt048-push

makefile-split-tt048-progress-stage:
	python3 scripts/publish_makefile_split.py progress-stage

makefile-split-tt048-progress-review:
	python3 scripts/publish_makefile_split.py progress-review

makefile-split-tt048-progress-commit:
	python3 scripts/publish_makefile_split.py tt048-progress-commit

makefile-split-tt048-progress-push:
	python3 scripts/publish_makefile_split.py progress-push

.PHONY: optimization-goal-progress-review
optimization-goal-progress-review:
	python3 scripts/optimization_source_report.py --source GOAL_PROGRESS.md --history GOAL_PROGRESS.md --source-term CP2832 --term CP2832

include make/wire-buffer-pool.mk

makefile-split-publisher-script-review:
	python3 scripts/optimization_source_report.py \
		--source scripts/publish_makefile_split.py \
		--history BENCHMARK.md \
		--tail 360 \
		--term C015

makefile-split-tt048-review:
	python3 scripts/optimization_source_report.py \
		--source Makefile \
		--history BENCHMARK.md \
		--source-term 'TT-048 priority visibility queue targets' \
		--term TT-048

makefile-split-tt048-plan:
	python3 scripts/split_makefile_section.py plan \
		--plan '$(TT048_SPLIT_PLAN)' \
		--heading '# $(TT048_SPLIT_HEADING)' \
		--destination '$(TT048_SPLIT_DESTINATION)' \
		--include-line '$(TT048_SPLIT_INCLUDE_LINE)' \
		--preview-target '$(TT048_SPLIT_PREVIEW_TARGET)'

makefile-split-tt048-apply:
	python3 scripts/split_makefile_section.py apply --plan '$(TT048_SPLIT_PLAN)'

makefile-split-tt048-normalize:
	python3 scripts/split_makefile_section.py normalize --plan '$(TT048_SPLIT_PLAN)'

makefile-split-tt048-verify:
	python3 scripts/split_makefile_section.py verify --plan '$(TT048_SPLIT_PLAN)'

# Reviewed recovery-artifact cleanup
.PHONY: test-cleanup-reviewed-recovery-artifacts
test-cleanup-reviewed-recovery-artifacts:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/test_cleanup_reviewed_recovery_artifacts.py

RECOVERY_ARTIFACT_CLEANUP_PLAN ?= /tmp/hatrie-recovery-artifact-cleanup.plan
RECOVERY_ARTIFACT_CLEANUP_PATHS ?=
.PHONY: recovery-artifact-cleanup-preview recovery-artifact-cleanup-apply recovery-artifact-cleanup-verify
recovery-artifact-cleanup-preview:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/cleanup_reviewed_recovery_artifacts.py plan --plan '$(RECOVERY_ARTIFACT_CLEANUP_PLAN)' --paths '$(RECOVERY_ARTIFACT_CLEANUP_PATHS)'

recovery-artifact-cleanup-apply:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/cleanup_reviewed_recovery_artifacts.py apply --plan '$(RECOVERY_ARTIFACT_CLEANUP_PLAN)'

recovery-artifact-cleanup-verify:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/cleanup_reviewed_recovery_artifacts.py verify --paths '$(RECOVERY_ARTIFACT_CLEANUP_PATHS)'

makefile-split-safe-test-cleanup-review:
	python3 scripts/optimization_source_report.py \
		--source Makefile \
		--history BENCHMARK.md \
		--source-term 'BEGIN safe test temporary cleanup' \
		--term 'optimization-tmp-current-status'

makefile-split-tt048-runner-review:
	python3 scripts/optimization_source_report.py \
		--source scripts/test-race-tt048-c296.sh \
		--history BENCHMARK.md \
		--tail 200 \
		--term TT-048

makefile-split-cleanup-wrapper-review:
	python3 scripts/optimization_source_report.py \
		--source scripts/test_c015_isolated.py \
		--history TMP_TEST_CLEANUP_20261010.md \
		--tail 240 \
		--term c015

makefile-split-progress-review:
	python3 scripts/optimization_source_report.py \
		--source GOAL_PROGRESS.md \
		--history BENCHMARK.md \
		--source-term 'Checkpoint 2828' \
		--source-term 'Checkpoint 2829' \
		--source-term 'Checkpoint 2830' \
		--term C015

optimization-wire-review:
	python3 scripts/optimization_source_report.py \
		--source hat/hatCommand/wire.go \
		--history BENCHMARK.md \
		--source-term 'commandRequestProtoPool' \
		--source-term 'ReleaseRequestProto' \
		--source-term 'fillCacheCommandRequestProto' \
		--term 'hat/hatCommand/wire.go' \
		--term 'CommandResponse' \
		--term 'releaseCommandResponseProto' \
		--term '64-entry candidate' \
		--term 'request.Pairs' \
		--term 'map reuse'

makefile-split-publish-check:
	python3 scripts/publish_makefile_split.py check

makefile-split-publish-stage:
	python3 scripts/publish_makefile_split.py stage

makefile-split-publish-review:
	python3 scripts/publish_makefile_split.py review

makefile-split-publish-commit:
	python3 scripts/publish_makefile_split.py commit

makefile-split-publish-push:
	python3 scripts/publish_makefile_split.py push

makefile-split-publish-status:
	python3 scripts/publish_makefile_split.py status

makefile-split-progress-stage:
	python3 scripts/publish_makefile_split.py progress-stage

makefile-split-progress-review-staged:
	python3 scripts/publish_makefile_split.py progress-review

makefile-split-progress-commit:
	python3 scripts/publish_makefile_split.py progress-commit

makefile-split-progress-push:
	python3 scripts/publish_makefile_split.py progress-push
