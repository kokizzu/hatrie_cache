.PHONY: makefile-split-inventory makefile-split-plan makefile-split-apply makefile-split-normalize makefile-split-verify makefile-split-c015-runner-review makefile-split-publisher-review makefile-split-publish-check makefile-split-publish-unstage makefile-split-publish-stage makefile-split-publish-review makefile-split-publish-commit makefile-split-publish-push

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
