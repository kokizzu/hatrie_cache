# sql-index-workflow-targets
.PHONY: test-sql-expression-index
test-sql-expression-index:
	sh ./scripts/test-sql-expression-index.sh
.PHONY: benchmark-sql-expression-index
benchmark-sql-expression-index:
	sh ./scripts/benchmark-sql-expression-index.sh
.PHONY: test-race-sql-expression-index
test-race-sql-expression-index:
	sh ./scripts/test-race-sql-expression-index.sh
.PHONY: verify-sql-expression-index
verify-sql-expression-index:
	sh ./scripts/verify-sql-expression-index.sh
.PHONY: deliver-sql-expression-index-plan verify-sql-expression-index-delivery deliver-sql-expression-index unstage-sql-expression-index check-sql-expression-index-stage
deliver-sql-expression-index-plan:
	sh ./scripts/deliver-sql-expression-index.sh plan
verify-sql-expression-index-delivery:
	sh ./scripts/deliver-sql-expression-index.sh verify
deliver-sql-expression-index:
	sh ./scripts/deliver-sql-expression-index.sh apply
unstage-sql-expression-index:
	sh ./scripts/deliver-sql-expression-index.sh unstage
check-sql-expression-index-stage:
	sh ./scripts/deliver-sql-expression-index.sh check-stage
.PHONY: test-race-sql-index-in
test-race-sql-index-in:
	sh ./scripts/test-race-sql-index-in.sh

.PHONY: verify-sql-index-in
verify-sql-index-in:
	sh ./scripts/verify-sql-index-in.sh
.PHONY: test-sql-index-in
test-sql-index-in:
	sh ./scripts/test-sql-index-in.sh
.PHONY: benchmark-sql-index-in
benchmark-sql-index-in:
	sh ./scripts/benchmark-sql-index-in.sh
.PHONY: deliver-sql-index-in-plan verify-sql-index-in-delivery deliver-sql-index-in check-sql-index-in-stage
deliver-sql-index-in-plan:
	sh ./scripts/deliver-sql-index-in.sh plan
verify-sql-index-in-delivery:
	sh ./scripts/deliver-sql-index-in.sh verify
deliver-sql-index-in:
	sh ./scripts/deliver-sql-index-in.sh apply
check-sql-index-in-stage:
	sh ./scripts/deliver-sql-index-in.sh check-stage
