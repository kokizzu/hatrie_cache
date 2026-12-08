.PHONY: test-sql-deterministic-sample
test-sql-deterministic-sample:
	bash ./scripts/test-sql-deterministic-sample.sh

.PHONY: test-race-sql-deterministic-sample
test-race-sql-deterministic-sample:
	bash ./scripts/test-race-sql-deterministic-sample.sh

.PHONY: format-sql-deterministic-sample
format-sql-deterministic-sample:
	bash ./scripts/format-sql-deterministic-sample.sh

.PHONY: benchmark-sql-deterministic-sample
benchmark-sql-deterministic-sample:
	bash ./scripts/benchmark-sql-deterministic-sample.sh

.PHONY: deliver-sql-deterministic-sample
deliver-sql-deterministic-sample:
	bash ./scripts/deliver-sql-deterministic-sample.sh preview

.PHONY: commit-sql-deterministic-sample
commit-sql-deterministic-sample:
	bash ./scripts/deliver-sql-deterministic-sample.sh commit

.PHONY: push-sql-deterministic-sample
push-sql-deterministic-sample:
	bash ./scripts/deliver-sql-deterministic-sample.sh push

.PHONY: test-sql-differential-distinct
test-sql-differential-distinct:
	bash ./scripts/test-sql-differential-distinct.sh

.PHONY: test-race-sql-differential-distinct
test-race-sql-differential-distinct:
	bash ./scripts/test-race-sql-differential-distinct.sh

.PHONY: format-sql-differential-distinct
format-sql-differential-distinct:
	bash ./scripts/format-sql-differential-distinct.sh

.PHONY: benchmark-sql-differential-distinct
benchmark-sql-differential-distinct:
	bash ./scripts/benchmark-sql-differential-distinct.sh

.PHONY: deliver-sql-differential-distinct
deliver-sql-differential-distinct:
	bash ./scripts/deliver-sql-differential-distinct.sh preview

.PHONY: commit-sql-differential-distinct
commit-sql-differential-distinct:
	bash ./scripts/deliver-sql-differential-distinct.sh commit

.PHONY: push-sql-differential-distinct
push-sql-differential-distinct:
	bash ./scripts/deliver-sql-differential-distinct.sh push

.PHONY: test-sql-differential-group-by
test-sql-differential-group-by:
	bash ./scripts/test-sql-differential-group-by.sh

.PHONY: test-race-sql-differential-group-by
test-race-sql-differential-group-by:
	bash ./scripts/test-race-sql-differential-group-by.sh

.PHONY: format-sql-differential-group-by
format-sql-differential-group-by:
	bash ./scripts/format-sql-differential-group-by.sh

.PHONY: benchmark-sql-differential-group-by
benchmark-sql-differential-group-by:
	bash ./scripts/benchmark-sql-differential-group-by.sh

.PHONY: deliver-sql-differential-group-by
deliver-sql-differential-group-by:
	bash ./scripts/deliver-sql-differential-group-by.sh preview

.PHONY: commit-sql-differential-group-by
commit-sql-differential-group-by:
	bash ./scripts/deliver-sql-differential-group-by.sh commit

.PHONY: push-sql-differential-group-by
push-sql-differential-group-by:
	bash ./scripts/deliver-sql-differential-group-by.sh push

.PHONY: test-sql-typed-table-monotone
test-sql-typed-table-monotone:
	bash ./scripts/test-sql-typed-table-monotone.sh

.PHONY: test-race-sql-typed-table-monotone
test-race-sql-typed-table-monotone:
	bash ./scripts/test-race-sql-typed-table-monotone.sh

.PHONY: format-sql-typed-table-monotone
format-sql-typed-table-monotone:
	bash ./scripts/format-sql-typed-table-monotone.sh

.PHONY: benchmark-sql-typed-table-monotone
benchmark-sql-typed-table-monotone:
	bash ./scripts/benchmark-sql-typed-table-monotone.sh

.PHONY: deliver-sql-typed-table-monotone
deliver-sql-typed-table-monotone:
	bash ./scripts/deliver-sql-typed-table-monotone.sh preview

.PHONY: commit-sql-typed-table-monotone
commit-sql-typed-table-monotone:
	bash ./scripts/deliver-sql-typed-table-monotone.sh commit

.PHONY: push-sql-typed-table-monotone
push-sql-typed-table-monotone:
	bash ./scripts/deliver-sql-typed-table-monotone.sh push

.PHONY: test-sql-differential-late-data
test-sql-differential-late-data:
	bash ./scripts/test-sql-differential-late-data.sh

.PHONY: test-race-sql-differential-late-data
test-race-sql-differential-late-data:
	bash ./scripts/test-race-sql-differential-late-data.sh

.PHONY: format-sql-differential-late-data
format-sql-differential-late-data:
	bash ./scripts/format-sql-differential-late-data.sh

.PHONY: benchmark-sql-differential-late-data
benchmark-sql-differential-late-data:
	bash ./scripts/benchmark-sql-differential-late-data.sh

.PHONY: deliver-sql-differential-late-data
deliver-sql-differential-late-data:
	bash ./scripts/deliver-sql-differential-late-data.sh preview

.PHONY: commit-sql-differential-late-data
commit-sql-differential-late-data:
	bash ./scripts/deliver-sql-differential-late-data.sh commit

.PHONY: push-sql-differential-late-data
push-sql-differential-late-data:
	bash ./scripts/deliver-sql-differential-late-data.sh push

.PHONY: test-sql-differential-watermark
test-sql-differential-watermark:
	bash ./scripts/test-sql-differential-watermark.sh

.PHONY: test-race-sql-differential-watermark
test-race-sql-differential-watermark:
	bash ./scripts/test-race-sql-differential-watermark.sh

.PHONY: format-sql-differential-watermark
format-sql-differential-watermark:
	bash ./scripts/format-sql-differential-watermark.sh

.PHONY: benchmark-sql-differential-watermark
benchmark-sql-differential-watermark:
	bash ./scripts/benchmark-sql-differential-watermark.sh

.PHONY: deliver-sql-differential-watermark
deliver-sql-differential-watermark:
	bash ./scripts/deliver-sql-differential-watermark.sh preview

.PHONY: commit-sql-differential-watermark
commit-sql-differential-watermark:
	bash ./scripts/deliver-sql-differential-watermark.sh commit

.PHONY: push-sql-differential-watermark
push-sql-differential-watermark:
	bash ./scripts/deliver-sql-differential-watermark.sh push

.PHONY: test-sql-differential-temporal-join
test-sql-differential-temporal-join:
	bash ./scripts/test-sql-differential-temporal-join.sh

.PHONY: test-race-sql-differential-temporal-join
test-race-sql-differential-temporal-join:
	bash ./scripts/test-race-sql-differential-temporal-join.sh

.PHONY: format-sql-differential-temporal-join
format-sql-differential-temporal-join:
	bash ./scripts/format-sql-differential-temporal-join.sh

.PHONY: benchmark-sql-differential-temporal-join
benchmark-sql-differential-temporal-join:
	bash ./scripts/benchmark-sql-differential-temporal-join.sh

.PHONY: deliver-sql-differential-temporal-join
deliver-sql-differential-temporal-join:
	bash ./scripts/deliver-sql-differential-temporal-join.sh preview

.PHONY: commit-sql-differential-temporal-join
commit-sql-differential-temporal-join:
	bash ./scripts/deliver-sql-differential-temporal-join.sh commit

.PHONY: push-sql-differential-temporal-join
push-sql-differential-temporal-join:
	bash ./scripts/deliver-sql-differential-temporal-join.sh push

.PHONY: deliver-sql-differential-interval-join
deliver-sql-differential-interval-join:
	bash ./scripts/deliver-sql-differential-interval-join.sh preview

.PHONY: commit-sql-differential-interval-join
commit-sql-differential-interval-join:
	bash ./scripts/deliver-sql-differential-interval-join.sh commit

.PHONY: push-sql-differential-interval-join
push-sql-differential-interval-join:
	bash ./scripts/deliver-sql-differential-interval-join.sh push
