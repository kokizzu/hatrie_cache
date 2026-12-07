.PHONY: inspect-sql-analytics-primitives test-sql-typed-table format-sql-typed-table benchmark-sql-typed-table test-race-sql-typed-table inspect-readme-sql-docs verify-sql-typed-table-docs audit-sql-typed-table-security inspect-sql-typed-table-delivery deliver-sql-typed-table
inspect-sql-analytics-primitives:
	sh ./scripts/inspect-sql-analytics-primitives.sh

inspect-sql-columnar-string-path:
	sh ./scripts/inspect-sql-columnar-string-path.sh

test-sql-columnar-ngram:
	sh ./scripts/test-sql-columnar-ngram.sh

format-sql-columnar-ngram:
	sh ./scripts/format-sql-columnar-ngram.sh

benchmark-sql-columnar-ngram:
	sh ./scripts/benchmark-sql-columnar-ngram.sh

inspect-sql-advisor-contracts:
	sh ./scripts/inspect-sql-advisor-contracts.sh

test-sql-projection-advisor:
	sh ./scripts/test-sql-projection-advisor.sh

format-sql-projection-advisor:
	sh ./scripts/format-sql-projection-advisor.sh

benchmark-sql-projection-advisor:
	sh ./scripts/benchmark-sql-projection-advisor.sh

test-race-sql-projection-advisor:
	sh ./scripts/test-race-sql-projection-advisor.sh

verify-sql-projection-advisor-docs:
	sh ./scripts/verify-sql-projection-advisor-docs.sh

audit-sql-projection-advisor-security:
	sh ./scripts/audit-sql-projection-advisor-security.sh

.PHONY: inspect-sql-advisor-contracts test-sql-projection-advisor format-sql-projection-advisor benchmark-sql-projection-advisor test-race-sql-projection-advisor verify-sql-projection-advisor-docs audit-sql-projection-advisor-security deliver-sql-projection-advisor
deliver-sql-projection-advisor:
	sh ./scripts/deliver-sql-projection-advisor.sh

verify-sql-columnar-ngram-docs:
	sh ./scripts/verify-sql-columnar-ngram-docs.sh

test-race-sql-columnar-ngram:
	sh ./scripts/test-race-sql-columnar-ngram.sh

audit-sql-columnar-ngram-security:
	sh ./scripts/audit-sql-columnar-ngram-security.sh

.PHONY: inspect-sql-columnar-string-path test-sql-columnar-ngram format-sql-columnar-ngram benchmark-sql-columnar-ngram verify-sql-columnar-ngram-docs test-race-sql-columnar-ngram audit-sql-columnar-ngram-security deliver-sql-columnar-ngram
deliver-sql-columnar-ngram:
	sh ./scripts/deliver-sql-columnar-ngram.sh
