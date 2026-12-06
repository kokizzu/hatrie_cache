.PHONY: test-sql-projection-frontier
test-sql-projection-frontier:
	sh ./scripts/test-sql-projection-frontier.sh

.PHONY: format-sql-projection-frontier
format-sql-projection-frontier:
	sh ./scripts/format-sql-projection-frontier.sh

.PHONY: verify-sql-projection-frontier
verify-sql-projection-frontier:
	sh ./scripts/verify-sql-projection-frontier.sh

.PHONY: benchmark-sql-projection-frontier
benchmark-sql-projection-frontier:
	sh ./scripts/benchmark-sql-projection-frontier.sh

.PHONY: test-race-sql-projection-frontier
test-race-sql-projection-frontier:
	sh ./scripts/test-race-sql-projection-frontier.sh

.PHONY: security-sql-projection-frontier
security-sql-projection-frontier:
	sh ./scripts/security-sql-projection-frontier.sh

.PHONY: inspect-sql-projection-frontier
inspect-sql-projection-frontier:
	sh ./scripts/inspect-sql-projection-frontier.sh

.PHONY: deliver-sql-projection-frontier-commit
deliver-sql-projection-frontier-commit:
	sh ./scripts/deliver-sql-projection-frontier.sh commit

.PHONY: deliver-sql-projection-frontier-push
deliver-sql-projection-frontier-push:
	sh ./scripts/deliver-sql-projection-frontier.sh push

.PHONY: test-sql-typed-arrangements
test-sql-typed-arrangements:
	sh ./scripts/test-sql-typed-arrangements.sh

.PHONY: benchmark-sql-typed-arrangements
benchmark-sql-typed-arrangements:
	sh ./scripts/benchmark-sql-typed-arrangements.sh

.PHONY: format-sql-typed-arrangements
format-sql-typed-arrangements:
	sh ./scripts/format-sql-typed-arrangements.sh

.PHONY: verify-sql-typed-arrangements
verify-sql-typed-arrangements:
	sh ./scripts/verify-sql-typed-arrangements.sh

.PHONY: test-race-sql-typed-arrangements
test-race-sql-typed-arrangements:
	sh ./scripts/test-race-sql-typed-arrangements.sh

.PHONY: security-sql-typed-arrangements
security-sql-typed-arrangements:
	sh ./scripts/security-sql-typed-arrangements.sh

.PHONY: inspect-sql-typed-arrangements
inspect-sql-typed-arrangements:
	sh ./scripts/inspect-sql-typed-arrangements.sh

.PHONY: deliver-sql-typed-arrangements-commit
deliver-sql-typed-arrangements-commit:
	sh ./scripts/deliver-sql-typed-arrangements.sh commit

.PHONY: deliver-sql-typed-arrangements-push
deliver-sql-typed-arrangements-push:
	sh ./scripts/deliver-sql-typed-arrangements.sh push

.PHONY: test-sql-refresh-scheduler-budget
test-sql-refresh-scheduler-budget:
	sh ./scripts/test-sql-refresh-scheduler-budget.sh

.PHONY: benchmark-sql-refresh-scheduler-budget
benchmark-sql-refresh-scheduler-budget:
	sh ./scripts/benchmark-sql-refresh-scheduler-budget.sh

.PHONY: format-sql-refresh-scheduler-budget
format-sql-refresh-scheduler-budget:
	sh ./scripts/format-sql-refresh-scheduler-budget.sh

.PHONY: verify-sql-refresh-scheduler-budget
verify-sql-refresh-scheduler-budget:
	sh ./scripts/verify-sql-refresh-scheduler-budget.sh

.PHONY: test-race-sql-refresh-scheduler-budget
test-race-sql-refresh-scheduler-budget:
	sh ./scripts/test-race-sql-refresh-scheduler-budget.sh

.PHONY: security-sql-refresh-scheduler-budget
security-sql-refresh-scheduler-budget:
	sh ./scripts/security-sql-refresh-scheduler-budget.sh

.PHONY: inspect-sql-refresh-scheduler-budget
inspect-sql-refresh-scheduler-budget:
	sh ./scripts/inspect-sql-refresh-scheduler-budget.sh

.PHONY: deliver-sql-refresh-scheduler-budget-commit
deliver-sql-refresh-scheduler-budget-commit:
	sh ./scripts/deliver-sql-refresh-scheduler-budget.sh commit

.PHONY: deliver-sql-refresh-scheduler-budget-push
deliver-sql-refresh-scheduler-budget-push:
	sh ./scripts/deliver-sql-refresh-scheduler-budget.sh push

.PHONY: verify-adopted-query-engine-ideas
verify-adopted-query-engine-ideas:
	sh ./scripts/verify-adopted-query-engine-ideas.sh

.PHONY: inspect-adopted-query-engine-ideas
inspect-adopted-query-engine-ideas:
	sh ./scripts/inspect-adopted-query-engine-ideas.sh

.PHONY: deliver-adopted-query-engine-ideas-commit
deliver-adopted-query-engine-ideas-commit:
	sh ./scripts/deliver-adopted-query-engine-ideas.sh commit

.PHONY: deliver-adopted-query-engine-ideas-push
deliver-adopted-query-engine-ideas-push:
	sh ./scripts/deliver-adopted-query-engine-ideas.sh push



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
ifneq (,$(filter inspect-sql-columnar-scan,$(MAKECMDGOALS)))
.PHONY: inspect-sql-columnar-scan
inspect-sql-columnar-scan:
	sh ./scripts/inspect-sql-columnar-scan.sh
endif

ifneq (,$(filter test-sql-columnar-query-rows,$(MAKECMDGOALS)))
.PHONY: test-sql-columnar-query-rows
test-sql-columnar-query-rows:
	sh ./scripts/test-sql-columnar-query-rows.sh
endif

ifneq (,$(filter benchmark-sql-query-rows-columnar,$(MAKECMDGOALS)))
.PHONY: benchmark-sql-query-rows-columnar
benchmark-sql-query-rows-columnar:
	sh ./scripts/benchmark-sql-query-rows-columnar.sh
endif

ifneq (,$(filter profile-sql-query-rows-columnar,$(MAKECMDGOALS)))
.PHONY: profile-sql-query-rows-columnar
profile-sql-query-rows-columnar:
	sh ./scripts/profile-sql-query-rows-columnar.sh
endif

ifneq (,$(filter deliver-sql-columnar-query-rows,$(MAKECMDGOALS)))
.PHONY: deliver-sql-columnar-query-rows
deliver-sql-columnar-query-rows:
	sh ./scripts/deliver-sql-columnar-query-rows.sh
endif
ifneq (,$(filter inspect-sql-condition-cache-integration,$(MAKECMDGOALS)))
.PHONY: inspect-sql-condition-cache-integration
inspect-sql-condition-cache-integration:
	sh ./scripts/inspect-sql-condition-cache-integration.sh
endif

ifneq (,$(filter benchmark-sql-query-condition-cache,$(MAKECMDGOALS)))
.PHONY: benchmark-sql-query-condition-cache
benchmark-sql-query-condition-cache:
	sh ./scripts/benchmark-sql-query-condition-cache.sh
endif

ifneq (,$(filter test-sql-query-condition-cache,$(MAKECMDGOALS)))
.PHONY: test-sql-query-condition-cache
test-sql-query-condition-cache:
	sh ./scripts/test-sql-query-condition-cache.sh
endif

ifneq (,$(filter format-sql-query-condition-cache,$(MAKECMDGOALS)))
.PHONY: format-sql-query-condition-cache
format-sql-query-condition-cache:
	sh ./scripts/format-sql-query-condition-cache.sh
endif

ifneq (,$(filter deliver-sql-query-condition-cache,$(MAKECMDGOALS)))
.PHONY: deliver-sql-query-condition-cache
deliver-sql-query-condition-cache:
	sh ./scripts/deliver-sql-query-condition-cache.sh
endif
ifneq (,$(filter inspect-sql-columnar-projection-aggregate,$(MAKECMDGOALS)))
.PHONY: inspect-sql-columnar-projection-aggregate
inspect-sql-columnar-projection-aggregate:
	sh ./scripts/inspect-sql-columnar-projection-aggregate.sh
endif

ifneq (,$(filter test-sql-columnar-group-aggregate,$(MAKECMDGOALS)))
.PHONY: test-sql-columnar-group-aggregate
test-sql-columnar-group-aggregate:
	sh ./scripts/test-sql-columnar-group-aggregate.sh
endif

ifneq (,$(filter benchmark-sql-columnar-group-aggregate,$(MAKECMDGOALS)))
.PHONY: benchmark-sql-columnar-group-aggregate
benchmark-sql-columnar-group-aggregate:
	sh ./scripts/benchmark-sql-columnar-group-aggregate.sh
endif

ifneq (,$(filter format-sql-columnar-group-aggregate,$(MAKECMDGOALS)))
.PHONY: format-sql-columnar-group-aggregate
format-sql-columnar-group-aggregate:
	sh ./scripts/format-sql-columnar-group-aggregate.sh
endif

ifneq (,$(filter deliver-sql-columnar-group-aggregate,$(MAKECMDGOALS)))
.PHONY: deliver-sql-columnar-group-aggregate
deliver-sql-columnar-group-aggregate:
	sh ./scripts/deliver-sql-columnar-group-aggregate.sh
endif
test-sql-borrowed-columnar-source:
	sh ./scripts/test-sql-borrowed-columnar-source.sh
format-sql-borrowed-columnar-source:
	sh ./scripts/format-sql-borrowed-columnar-source.sh
benchmark-sql-borrowed-columnar-source:
	sh ./scripts/benchmark-sql-borrowed-columnar-source.sh
deliver-sql-borrowed-columnar-source:
	sh ./scripts/deliver-sql-borrowed-columnar-source.sh
test-sql-columnar-segment-skip:
	sh ./scripts/test-sql-columnar-segment-skip.sh
format-sql-columnar-segment-skip:
	sh ./scripts/format-sql-columnar-segment-skip.sh
benchmark-sql-columnar-segment-skip:
	sh ./scripts/benchmark-sql-columnar-segment-skip.sh
deliver-sql-columnar-segment-skip:
	sh ./scripts/deliver-sql-columnar-segment-skip.sh
test-sql-columnar-dictionary-segment-skip:
	sh ./scripts/test-sql-columnar-segment-skip.sh
format-sql-columnar-dictionary-segment-skip:
	sh ./scripts/format-sql-columnar-segment-skip.sh
benchmark-sql-columnar-dictionary-segment-skip:
	sh ./scripts/benchmark-sql-columnar-segment-skip.sh
deliver-sql-columnar-dictionary-segment-skip:
	sh ./scripts/deliver-sql-columnar-dictionary-segment-skip.sh
deliver-sql-columnar-dictionary-segment-benchmark-docs:
	sh ./scripts/deliver-sql-columnar-dictionary-segment-benchmark-docs.sh
test-sql-columnar-string-bloom-segment:
	sh ./scripts/test-sql-columnar-string-bloom-segment.sh
format-sql-columnar-string-bloom-segment:
	sh ./scripts/format-sql-columnar-string-bloom-segment.sh
benchmark-sql-columnar-string-bloom-segment:
	sh ./scripts/benchmark-sql-columnar-string-bloom-segment.sh
deliver-sql-columnar-string-bloom-segment:
	sh ./scripts/deliver-sql-columnar-string-bloom-segment.sh
deliver-sql-columnar-string-bloom-segment-benchmark-docs:
	sh ./scripts/deliver-sql-columnar-string-bloom-segment-benchmark-docs.sh
