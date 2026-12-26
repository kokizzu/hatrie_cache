# SQL query inspection and keyset formatting.
.PHONY: inspect-sql-runtime-join
inspect-sql-runtime-join:
	sh ./scripts/inspect-sql-runtime-join.sh

.PHONY: inspect-sql-bloom-api
inspect-sql-bloom-api:
	sh ./scripts/inspect-sql-bloom-api.sh

.PHONY: inspect-sql-pagination
inspect-sql-pagination:
	sh ./scripts/inspect-sql-pagination.sh

.PHONY: inspect-ordered-source
inspect-ordered-source:
	sh ./scripts/inspect-ordered-source.sh

.PHONY: inspect-keyset-index
inspect-keyset-index:
	sh ./scripts/inspect-keyset-index.sh

.PHONY: format-sql-keyset
format-sql-keyset:
	sh ./scripts/format-sql-keyset.sh
