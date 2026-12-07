test-sql-columnar-scans:
	sh ./scripts/test-sql-columnar-scans.sh

test-sql-columnar-limit-pushdown:
	sh ./scripts/test-sql-columnar-limit-pushdown.sh

test-sql-columnar-topn:
	sh ./scripts/test-sql-columnar-topn.sh

format-sql-columnar-dictionary-group-segment:
	sh ./scripts/format-sql-columnar-dictionary-group-segment.sh

test-sql-columnar-dictionary-group-segment:
	sh ./scripts/test-sql-columnar-dictionary-group-segment.sh

benchmark-sql-columnar-dictionary-group-segment:
	sh ./scripts/benchmark-sql-columnar-dictionary-group-segment.sh

commit-sql-columnar-dictionary-group-segment:
	sh ./scripts/commit-sql-columnar-dictionary-group-segment.sh

format-sql-columnar-dictionary-group-order:
	sh ./scripts/format-sql-columnar-dictionary-group-order.sh

test-sql-columnar-dictionary-group-order:
	sh ./scripts/test-sql-columnar-dictionary-group-order.sh

benchmark-sql-columnar-dictionary-group-order:
	sh ./scripts/benchmark-sql-columnar-dictionary-group-order.sh

commit-sql-columnar-dictionary-group-order:
	sh ./scripts/commit-sql-columnar-dictionary-group-order.sh

test-sql-columnar-topn-layout-preference:
	sh ./scripts/test-sql-columnar-topn-layout-preference.sh

benchmark-sql-columnar-topn-layout-preference:
	sh ./scripts/benchmark-sql-columnar-topn-layout-preference.sh

format-sql-columnar-topn-layout-preference:
	sh ./scripts/format-sql-columnar-topn-layout-preference.sh

stage-sql-columnar-topn-layout-preference:
	sh ./scripts/stage-sql-columnar-topn-layout-preference.sh

commit-sql-columnar-topn-layout-preference:
	sh ./scripts/commit-sql-columnar-topn-layout-preference.sh

test-sql-columnar-sorted-projection:
	sh ./scripts/test-sql-columnar-sorted-projection.sh

benchmark-sql-columnar-sorted-projection:
	sh ./scripts/benchmark-sql-columnar-sorted-projection.sh

.PHONY: benchmark-sql-columnar-directed-composite-projection
benchmark-sql-columnar-directed-composite-projection:
	sh ./scripts/benchmark-sql-columnar-directed-composite-projection.sh

.PHONY: deliver-sql-columnar-directed-composite-projection
deliver-sql-columnar-directed-composite-projection:
	sh ./scripts/deliver-sql-columnar-directed-composite-projection.sh

format-sql-columnar-sorted-projection:
	sh ./scripts/format-sql-columnar-sorted-projection.sh

.PHONY: deliver-sql-columnar-composite-projection
deliver-sql-columnar-composite-projection:
	sh ./scripts/deliver-sql-columnar-composite-projection.sh

stage-sql-columnar-sorted-projection:
	sh ./scripts/stage-sql-columnar-sorted-projection.sh

commit-sql-columnar-sorted-projection:
	sh ./scripts/commit-sql-columnar-sorted-projection.sh

test-sql-columnar-dictionary-in:
	sh ./scripts/test-sql-columnar-dictionary-in.sh

benchmark-sql-columnar-dictionary-in:
	sh ./scripts/benchmark-sql-columnar-dictionary-in.sh

format-sql-columnar-dictionary-in:
	sh ./scripts/format-sql-columnar-dictionary-in.sh

stage-sql-columnar-dictionary-in:
	sh ./scripts/stage-sql-columnar-dictionary-in.sh

commit-sql-columnar-dictionary-in:
	sh ./scripts/commit-sql-columnar-dictionary-in.sh

test-sql-columnar-topn-dictionary-in:
	sh ./scripts/test-sql-columnar-topn-dictionary-in.sh

benchmark-sql-columnar-topn-dictionary-in:
	sh ./scripts/benchmark-sql-columnar-topn-dictionary-in.sh

format-sql-columnar-topn-dictionary-in:
	sh ./scripts/format-sql-columnar-topn-dictionary-in.sh

stage-sql-columnar-topn-dictionary-in:
	sh ./scripts/stage-sql-columnar-topn-dictionary-in.sh

commit-sql-columnar-topn-dictionary-in:
	sh ./scripts/commit-sql-columnar-topn-dictionary-in.sh

test-sql-columnar-aggregate-dictionary-in:
	sh ./scripts/test-sql-columnar-aggregate-dictionary-in.sh

benchmark-sql-columnar-aggregate-dictionary-in:
	sh ./scripts/benchmark-sql-columnar-aggregate-dictionary-in.sh

format-sql-columnar-aggregate-dictionary-in:
	sh ./scripts/format-sql-columnar-aggregate-dictionary-in.sh

stage-sql-columnar-aggregate-dictionary-in:
	sh ./scripts/stage-sql-columnar-aggregate-dictionary-in.sh

commit-sql-columnar-aggregate-dictionary-in:
	sh ./scripts/commit-sql-columnar-aggregate-dictionary-in.sh

test-sql-columnar-dictionary-group-in:
	sh ./scripts/test-sql-columnar-dictionary-group-in.sh

benchmark-sql-columnar-dictionary-group-in:
	sh ./scripts/benchmark-sql-columnar-dictionary-group-in.sh

format-sql-columnar-dictionary-group-in:
	sh ./scripts/format-sql-columnar-dictionary-group-in.sh

stage-sql-columnar-dictionary-group-in:
	sh ./scripts/stage-sql-columnar-dictionary-group-in.sh

commit-sql-columnar-dictionary-group-in:
	sh ./scripts/commit-sql-columnar-dictionary-group-in.sh

test-sql-columnar-distinct-in:
	sh ./scripts/test-sql-columnar-distinct-in.sh

benchmark-sql-columnar-distinct-in:
	sh ./scripts/benchmark-sql-columnar-distinct-in.sh

format-sql-columnar-distinct-in:
	sh ./scripts/format-sql-columnar-distinct-in.sh

stage-sql-columnar-distinct-in:
	sh ./scripts/stage-sql-columnar-distinct-in.sh

commit-sql-columnar-distinct-in:
	sh ./scripts/commit-sql-columnar-distinct-in.sh

test-sql-columnar-dictionary-in-numeric:
	sh ./scripts/test-sql-columnar-dictionary-in-numeric.sh

benchmark-sql-columnar-dictionary-in-numeric:
	sh ./scripts/benchmark-sql-columnar-dictionary-in-numeric.sh

format-sql-columnar-dictionary-in-numeric:
	sh ./scripts/format-sql-columnar-dictionary-in-numeric.sh

stage-sql-columnar-dictionary-in-numeric:
	sh ./scripts/stage-sql-columnar-dictionary-in-numeric.sh

commit-sql-columnar-dictionary-in-numeric:
	sh ./scripts/commit-sql-columnar-dictionary-in-numeric.sh

test-sql-columnar-dictionary-or:
	sh ./scripts/test-sql-columnar-dictionary-or.sh

benchmark-sql-columnar-dictionary-or:
	sh ./scripts/benchmark-sql-columnar-dictionary-or.sh

format-sql-columnar-dictionary-or:
	sh ./scripts/format-sql-columnar-dictionary-or.sh

stage-sql-columnar-dictionary-or:
	sh ./scripts/stage-sql-columnar-dictionary-or.sh

commit-sql-columnar-dictionary-or:
	sh ./scripts/commit-sql-columnar-dictionary-or.sh

test-sql-columnar-dictionary-like:
	sh ./scripts/test-sql-columnar-dictionary-like.sh

benchmark-sql-columnar-dictionary-like:
	sh ./scripts/benchmark-sql-columnar-dictionary-like.sh

format-sql-columnar-dictionary-like:
	sh ./scripts/format-sql-columnar-dictionary-like.sh

stage-sql-columnar-dictionary-like:
	sh ./scripts/stage-sql-columnar-dictionary-like.sh

commit-sql-columnar-dictionary-like:
	sh ./scripts/commit-sql-columnar-dictionary-like.sh

test-sql-columnar-dictionary-group-unordered:
	sh ./scripts/test-sql-columnar-dictionary-group-unordered.sh

benchmark-sql-columnar-dictionary-group-unordered:
	sh ./scripts/benchmark-sql-columnar-dictionary-group-unordered.sh

format-sql-columnar-dictionary-group-unordered:
	sh ./scripts/format-sql-columnar-dictionary-group-unordered.sh

stage-sql-columnar-dictionary-group-unordered:
	sh ./scripts/stage-sql-columnar-dictionary-group-unordered.sh

commit-sql-columnar-dictionary-group-unordered:
	sh ./scripts/commit-sql-columnar-dictionary-group-unordered.sh

test-sql-columnar-distinct:
	sh ./scripts/test-sql-columnar-distinct.sh

benchmark-sql-columnar-distinct:
	sh ./scripts/benchmark-sql-columnar-distinct.sh

format-sql-columnar-distinct:
	sh ./scripts/format-sql-columnar-distinct.sh

deliver-sql-columnar-distinct:
	sh ./scripts/deliver-sql-columnar-distinct.sh

benchmark-sql-columnar-topn:
	sh ./scripts/benchmark-sql-columnar-topn.sh

.PHONY: benchmark-sql-columnar-topn-pruning
benchmark-sql-columnar-topn-pruning:
	sh ./scripts/benchmark-sql-columnar-topn-pruning.sh


.PHONY: deliver-sql-columnar-topn-pruning
deliver-sql-columnar-topn-pruning:
	sh ./scripts/deliver-sql-columnar-topn-pruning.sh

format-sql-columnar-topn:
	sh ./scripts/format-sql-columnar-topn.sh

deliver-sql-columnar-topn:
	sh ./scripts/deliver-sql-columnar-topn.sh

benchmark-sql-columnar-limit-pushdown:
	sh ./scripts/benchmark-sql-columnar-limit-pushdown.sh

format-sql-columnar-limit-pushdown:
	sh ./scripts/format-sql-columnar-limit-pushdown.sh

deliver-sql-columnar-limit-pushdown:
	sh ./scripts/deliver-sql-columnar-limit-pushdown.sh

format-sql-columnar-scans:
	sh ./scripts/format-sql-columnar-scans.sh

benchmark-sql-columnar-scans:
	sh ./scripts/benchmark-sql-columnar-scans.sh

review-sql-columnar-scans:
	sh ./scripts/review-sql-columnar-scans.sh

commit-sql-columnar-scans:
	sh ./scripts/commit-sql-columnar-scans.sh
