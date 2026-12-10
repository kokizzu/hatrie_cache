# SQL WHAT IF analysis, verification, and delivery targets.
inspect-whatif-context:
	sh ./scripts/inspect-whatif-context.sh

inspect-whatif-narrow:
	sh ./scripts/inspect-whatif-narrow.sh "$(WHATIF_MODE)"

inspect-whatif-options:
	sh ./scripts/inspect-whatif-narrow.sh options

inspect-whatif-contracts:
	sh ./scripts/inspect-whatif-narrow.sh contracts

inspect-whatif-metadata:
	sh ./scripts/inspect-whatif-narrow.sh metadata

inspect-whatif-explain:
	sh ./scripts/inspect-whatif-narrow.sh explain

inspect-whatif-parser:
	sh ./scripts/inspect-whatif-narrow.sh parser

inspect-whatif-columnar:
	sh ./scripts/inspect-whatif-narrow.sh columnar

inspect-whatif-api:
	sh ./scripts/inspect-whatif-narrow.sh api

inspect-whatif-apihead:
	sh ./scripts/inspect-whatif-narrow.sh apihead

inspect-whatif-rootgen:
	sh ./scripts/inspect-whatif-narrow.sh rootgen

inspect-whatif-test:
	sh ./scripts/inspect-whatif-narrow.sh test

inspect-whatif-docs:
	sh ./scripts/inspect-whatif-narrow.sh docs

inspect-whatif-headmake:
	sh ./scripts/inspect-whatif-narrow.sh headmake

gen-root-api:
	sh ./scripts/generate-root-api.sh

format-sql-whatif:
	sh ./scripts/format-sql-whatif.sh

test-sql-whatif:
	sh ./scripts/test-sql-whatif.sh

benchmark-sql-whatif:
	sh ./scripts/benchmark-sql-whatif.sh

verify-sql-whatif:
	sh ./scripts/verify-sql-whatif.sh

inspect-whatif-diff:
	sh ./scripts/inspect-whatif-diff.sh

deliver-sql-whatif:
	sh ./scripts/deliver-sql-whatif.sh apply

commit-sql-whatif:
	sh ./scripts/deliver-sql-whatif.sh commit

push-sql-whatif:
	sh ./scripts/deliver-sql-whatif.sh push

inspect-whatif-advisor:
	sh ./scripts/inspect-whatif-narrow.sh advisor

inspect-whatif-files:
	sh ./scripts/inspect-whatif-narrow.sh files

inspect-whatif-core:
	sh ./scripts/inspect-whatif-narrow.sh core

inspect-whatif-coresql:
	sh ./scripts/inspect-whatif-narrow.sh coresql

inspect-whatif-corequery:
	sh ./scripts/inspect-whatif-narrow.sh corequery

.PHONY: inspect-whatif-delivery
inspect-whatif-delivery:
	sh ./scripts/inspect-whatif-delivery.sh

.PHONY: verify-whatif-targets
verify-whatif-targets:
	sh ./scripts/verify-whatif-targets.sh

.PHONY: inspect-sql-whatif-source
inspect-sql-whatif-source:
	sh ./scripts/inspect-sql-whatif-source.sh

.PHONY: inspect-sql-whatif-test
inspect-sql-whatif-test:
	sh ./scripts/inspect-sql-whatif-test.sh

.PHONY: inspect-sql-whatif-stage
inspect-sql-whatif-stage:
	sh ./scripts/inspect-sql-whatif-stage.sh

.PHONY: inspect-sql-whatif-docs
inspect-sql-whatif-docs:
	sh ./scripts/inspect-sql-whatif-docs.sh
