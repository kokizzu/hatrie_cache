# SQL row production and result materialization workflows
ifneq (,$(filter inspect-sql-expression-batch,$(MAKECMDGOALS)))
.PHONY: inspect-sql-expression-batch
inspect-sql-expression-batch:
	sh ./scripts/inspect-sql-expression-batch.sh
endif

ifneq (,$(filter test-sql-expression-batch,$(MAKECMDGOALS)))
.PHONY: test-sql-expression-batch
test-sql-expression-batch:
	sh ./scripts/test-sql-expression-batch.sh
endif

ifneq (,$(filter deliver-sql-direct-batch-leaves,$(MAKECMDGOALS)))
.PHONY: deliver-sql-direct-batch-leaves
deliver-sql-direct-batch-leaves:
	sh ./scripts/deliver-sql-direct-batch-leaves.sh
endif

ifneq (,$(filter deliver-sql-zero-copy-groups,$(MAKECMDGOALS)))
.PHONY: deliver-sql-zero-copy-groups
deliver-sql-zero-copy-groups:
	sh ./scripts/deliver-sql-zero-copy-groups.sh
endif

ifneq (,$(filter deliver-sql-simple-predicate-filter,$(MAKECMDGOALS)))
.PHONY: deliver-sql-simple-predicate-filter
deliver-sql-simple-predicate-filter:
	sh ./scripts/deliver-sql-simple-predicate-filter.sh
endif

ifneq (,$(filter benchmark-sql-query-rows-stream,$(MAKECMDGOALS)))
.PHONY: benchmark-sql-query-rows-stream
benchmark-sql-query-rows-stream:
	sh ./scripts/benchmark-sql-query-rows-stream.sh
endif

ifneq (,$(filter deliver-sql-query-rows-envelope,$(MAKECMDGOALS)))
.PHONY: deliver-sql-query-rows-envelope
deliver-sql-query-rows-envelope:
	sh ./scripts/deliver-sql-query-rows-envelope.sh
endif

ifneq (,$(filter deliver-sql-query-rows-scalar,$(MAKECMDGOALS)))
.PHONY: deliver-sql-query-rows-scalar
deliver-sql-query-rows-scalar:
	sh ./scripts/deliver-sql-query-rows-scalar.sh
endif

ifneq (,$(filter profile-sql-query-rows-stream,$(MAKECMDGOALS)))
.PHONY: profile-sql-query-rows-stream
profile-sql-query-rows-stream:
	sh ./scripts/profile-sql-query-rows-stream.sh
endif

ifneq (,$(filter deliver-sql-query-rows-observation-bytes,$(MAKECMDGOALS)))
.PHONY: deliver-sql-query-rows-observation-bytes
deliver-sql-query-rows-observation-bytes:
	sh ./scripts/deliver-sql-query-rows-observation-bytes.sh
endif
