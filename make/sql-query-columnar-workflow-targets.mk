# SQL columnar execution and aggregation workflows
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
.PHONY: test-sql-columnar-packed-rank
test-sql-columnar-packed-rank:
	sh ./scripts/test-sql-columnar-packed-rank.sh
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
