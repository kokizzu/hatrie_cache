include make/wire-buffer-pool-targets.mk

include make/sql-columnar-numeric-in-targets.mk

include make/tt024-text-index-targets.mk

# wire request-release publication workflow

wire-request-release-check:
	python3 scripts/publish_makefile_split.py request-release-check

wire-request-release-stage:
	python3 scripts/publish_makefile_split.py request-release-stage

wire-request-release-restage:
	python3 scripts/publish_makefile_split.py request-release-restage

wire-request-release-review:
	python3 scripts/publish_makefile_split.py request-release-review

wire-request-release-commit:
	python3 scripts/publish_makefile_split.py request-release-commit

wire-request-release-push:
	python3 scripts/publish_makefile_split.py request-release-push

wire-buffer-pool-push:
	python3 scripts/publish_makefile_split.py wire-buffer-push
