.PHONY: test-sql-json-path-skip
test-sql-json-path-skip:
	bash scripts/test-sql-json-path-skip.sh

.PHONY: benchmark-sql-json-path-skip
benchmark-sql-json-path-skip:
	bash scripts/benchmark-sql-json-path-skip.sh

.PHONY: format-sql-json-path-skip
format-sql-json-path-skip:
	bash scripts/format-sql-json-path-skip.sh

.PHONY: test-race-sql-json-path-skip
test-race-sql-json-path-skip:
	bash scripts/test-race-sql-json-path-skip.sh

.PHONY: deliver-sql-json-path-skip
deliver-sql-json-path-skip:
	bash scripts/deliver-sql-json-path-skip.sh apply

.PHONY: check-sql-json-path-skip
check-sql-json-path-skip:
	bash scripts/deliver-sql-json-path-skip.sh check

.PHONY: commit-sql-json-path-skip
commit-sql-json-path-skip:
	bash scripts/deliver-sql-json-path-skip.sh commit

.PHONY: push-sql-json-path-skip
push-sql-json-path-skip:
	bash scripts/deliver-sql-json-path-skip.sh push
