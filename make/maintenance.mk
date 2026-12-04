.PHONY: makefile-split-inventory makefile-split-plan makefile-split-apply makefile-split-normalize makefile-split-verify makefile-split-c015-runner-review makefile-split-publisher-review makefile-split-progress-review makefile-split-publish-check makefile-split-publish-unstage makefile-split-publish-stage makefile-split-publish-review makefile-split-publish-commit makefile-split-publish-push makefile-split-publish-status makefile-split-progress-stage makefile-split-progress-review-staged makefile-split-progress-commit makefile-split-progress-push

makefile-split-inventory:
	python3 scripts/makefile_section_inventory.py

makefile-split-plan:
	python3 scripts/split_makefile_section.py plan

makefile-split-apply:
	python3 scripts/split_makefile_section.py apply

makefile-split-normalize:
	python3 scripts/split_makefile_section.py normalize

makefile-split-verify:
	python3 scripts/split_makefile_section.py verify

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
		--tail 240 \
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
