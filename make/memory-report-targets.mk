# Memory API inspection and report targets
inspect-memory-apis:
	bash scripts/inspect-memory-apis.sh $(MEMORY_SECTION)

inspect-memory-apis-summary:
	bash scripts/inspect-memory-apis.sh summary

inspect-memory-apis-main:
	bash scripts/inspect-memory-apis.sh main

inspect-memory-apis-monitoring:
	bash scripts/inspect-memory-apis.sh monitoring

inspect-memory-apis-cli:
	bash scripts/inspect-memory-apis.sh cli

inspect-memory-apis-routes:
	bash scripts/inspect-memory-apis.sh routes

inspect-memory-apis-model:
	bash scripts/inspect-memory-apis.sh model

inspect-memory-apis-tests:
	bash scripts/inspect-memory-apis.sh tests

inspect-memory-apis-module:
	bash scripts/inspect-memory-apis.sh module

test-memory-report:
	bash scripts/test-memory-report.sh

format-memory-report:
	bash scripts/format-memory-report.sh

inspect-memory-apis-openapi:
	bash scripts/inspect-memory-apis.sh openapi

inspect-memory-apis-api:
	bash scripts/inspect-memory-apis.sh api

benchmark-memory-report:
	bash scripts/benchmark-memory-report.sh

deliver-memory-report:
	bash scripts/deliver-memory-report.sh apply

check-memory-report-stage:
	bash scripts/deliver-memory-report.sh check

commit-memory-report:
	bash scripts/deliver-memory-report.sh commit

push-memory-report:
	bash scripts/deliver-memory-report.sh push

inspect-memory-apis-docs:
	bash scripts/inspect-memory-apis.sh docs

inspect-memory-apis-docs-top:
	bash scripts/inspect-memory-apis.sh docs-top

inspect-memory-apis-docs-monitoring:
	bash scripts/inspect-memory-apis.sh docs-monitoring

inspect-memory-apis-benchmark-top:
	bash scripts/inspect-memory-apis.sh benchmark-top

inspect-memory-apis-adoption-tail:
	bash scripts/inspect-memory-apis.sh adoption-tail

inspect-memory-apis-telemetry:
	bash scripts/inspect-memory-apis.sh telemetry

inspect-memory-apis-telemetry-detail:
	bash scripts/inspect-memory-apis.sh telemetry-detail

inspect-memory-apis-workers:
	bash scripts/inspect-memory-apis.sh workers

inspect-memory-apis-adaptive:
	bash scripts/inspect-memory-apis.sh adaptive

inspect-memory-apis-adaptive-use:
	bash scripts/inspect-memory-apis.sh adaptive-use

inspect-memory-apis-adaptive-cache:
	bash scripts/inspect-memory-apis.sh adaptive-cache

inspect-memory-apis-string-index:
	bash scripts/inspect-memory-apis.sh string-index

inspect-memory-delivery:
	bash scripts/inspect-memory-delivery.sh

inspect-memory-staged:
	bash scripts/inspect-memory-delivery.sh staged
