.PHONY: test-sql-sparse-primary
test-sql-sparse-primary:
	sh ./scripts/test-sql-sparse-primary.sh

.PHONY: format-sql-sparse-primary
format-sql-sparse-primary:
	sh ./scripts/format-sql-sparse-primary.sh

.PHONY: benchmark-sql-sparse-primary
benchmark-sql-sparse-primary:
	sh ./scripts/benchmark-sql-sparse-primary.sh

.PHONY: commit-sql-sparse-primary
commit-sql-sparse-primary:
	sh ./scripts/commit-sql-sparse-primary.sh

.PHONY: test-sql-predicate-order
test-sql-predicate-order:
	sh ./scripts/test-sql-predicate-order.sh

.PHONY: benchmark-sql-predicate-order
benchmark-sql-predicate-order:
	sh ./scripts/benchmark-sql-predicate-order.sh

.PHONY: format-sql-predicate-order
format-sql-predicate-order:
	sh ./scripts/format-sql-predicate-order.sh

.PHONY: commit-sql-predicate-order
commit-sql-predicate-order:
	sh ./scripts/commit-sql-predicate-order.sh

test-sql-primary-order-advisor:
	sh ./scripts/test-sql-primary-order-advisor.sh

format-sql-primary-order-advisor:
	sh ./scripts/format-sql-primary-order-advisor.sh

benchmark-sql-primary-order-advisor:
	sh ./scripts/benchmark-sql-primary-order-advisor.sh

commit-sql-primary-order-advisor:
	sh ./scripts/commit-sql-primary-order-advisor.sh
.PHONY: test-sql-explain-pipeline
test-sql-explain-pipeline:
	sh ./scripts/test-sql-explain-pipeline.sh

.PHONY: benchmark-sql-explain-pipeline
benchmark-sql-explain-pipeline:
	sh ./scripts/benchmark-sql-explain-pipeline.sh

.PHONY: format-sql-explain-pipeline
format-sql-explain-pipeline:
	sh ./scripts/format-sql-explain-pipeline.sh

.PHONY: commit-sql-explain-pipeline
commit-sql-explain-pipeline:
	sh ./scripts/commit-sql-explain-pipeline.sh
.PHONY: test-sql-logical-short-circuit
test-sql-logical-short-circuit:
	sh ./scripts/test-sql-logical-short-circuit.sh

.PHONY: benchmark-sql-logical-short-circuit
benchmark-sql-logical-short-circuit:
	sh ./scripts/benchmark-sql-logical-short-circuit.sh

.PHONY: format-sql-logical-short-circuit
format-sql-logical-short-circuit:
	sh ./scripts/format-sql-logical-short-circuit.sh

.PHONY: commit-sql-logical-short-circuit
commit-sql-logical-short-circuit:
	sh ./scripts/commit-sql-logical-short-circuit.sh
.PHONY: test-sql-cse
test-sql-cse:
	bash ./scripts/test-sql-cse.sh

.PHONY: benchmark-sql-cse
benchmark-sql-cse:
	bash ./scripts/benchmark-sql-cse.sh

.PHONY: format-sql-cse
format-sql-cse:
	bash ./scripts/format-sql-cse.sh

.PHONY: test-sql-cse-race
test-sql-cse-race:
	bash ./scripts/test-sql-cse-race.sh

.PHONY: commit-sql-cse
commit-sql-cse:
	bash ./scripts/commit-sql-cse.sh
