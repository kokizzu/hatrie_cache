# SQL composite-index and source ownership workflows
deliver-sql-typed-composite:
	sh ./scripts/deliver-sql-typed-composite.sh

inspect-sql-indexed-row-ownership:
	sh ./scripts/inspect-sql-indexed-row-ownership.sh

test-sql-composite-range-borrowed:
	sh ./scripts/test-sql-composite-range-borrowed.sh

deliver-sql-composite-range-borrowed:
	sh ./scripts/deliver-sql-composite-range-borrowed.sh

inspect-sql-single-source-envelopes:
	sh ./scripts/inspect-sql-single-source-envelopes.sh

test-sql-single-source-envelope:
	sh ./scripts/test-sql-single-source-envelope.sh

benchmark-sql-single-source-envelope:
	sh ./scripts/benchmark-sql-single-source-envelope.sh

inspect-sql-single-source-envelope-docs:
	sh ./scripts/inspect-sql-single-source-envelope-docs.sh

deliver-sql-single-source-envelope:
	sh ./scripts/deliver-sql-single-source-envelope.sh

audit-sql-metrics-byte-accounting:
	sh ./scripts/audit-sql-metrics-byte-accounting.sh

test-sql-metrics-byte-accounting:
	sh ./scripts/test-sql-metrics-byte-accounting.sh

benchmark-sql-metrics-byte-accounting:
	sh ./scripts/benchmark-sql-metrics-byte-accounting.sh

inspect-sql-metrics-byte-docs:
	sh ./scripts/inspect-sql-metrics-byte-docs.sh

deliver-sql-metrics-byte-accounting:
	sh ./scripts/deliver-sql-metrics-byte-accounting.sh

profile-sql-metrics-disabled-query:
	sh ./scripts/profile-sql-metrics-disabled-query.sh

test-sql-borrowed-source:
	sh ./scripts/test-sql-borrowed-source.sh

deliver-sql-borrowed-source:
	sh ./scripts/deliver-sql-borrowed-source.sh

inspect-sql-observation:
	sh ./scripts/inspect-sql-observation.sh

deliver-sql-unobserved-result-bytes:
	sh ./scripts/deliver-sql-unobserved-result-bytes.sh

inspect-sql-source-ownership:
	sh ./scripts/inspect-sql-source-ownership.sh
