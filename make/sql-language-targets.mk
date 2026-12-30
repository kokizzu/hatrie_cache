test-sql-language-server:
	sh ./scripts/test-sql-language-server.sh

test-sql-regex:
	sh ./scripts/test-sql-regex.sh

test-sql-time-zones:
	sh ./scripts/test-sql-time-zones.sh

test-sql-rewrite:
	sh ./scripts/test-sql-rewrite.sh

.PHONY: inspect-sql-scope-cte benchmark-sql-scope-cte-paired
inspect-sql-scope-cte:
	python3 -B scripts/sql_subquery_scope.py --cte --queries

benchmark-sql-scope-cte-paired:
	python3 -B scripts/sql_subquery_scope.py --cte --paired

.PHONY: test-sql-scope-pair benchmark-sql-scope-paired
test-sql-scope-pair:
	python3 -B scripts/sql_subquery_scope.py --pair-check

benchmark-sql-scope-paired:
	python3 -B scripts/sql_subquery_scope.py --paired

.PHONY: inspect-sql-scope-queries
inspect-sql-scope-queries:
	python3 -B scripts/sql_subquery_scope.py --queries

.PHONY: inspect-sql-expression-scope
inspect-sql-expression-scope:
	python3 -B scripts/sql_subquery_scope.py

.PHONY: test-sql-scalar-projection-builds benchmark-sql-scalar-projection-paired
test-sql-scalar-projection-builds:
	python3 -B scripts/sql_projection_pairs.py --parity

benchmark-sql-scalar-projection-paired:
	python3 -B scripts/sql_projection_pairs.py --paired

.PHONY: test-sql-projection-pairs
test-sql-projection-pairs:
	python3 -B -m unittest discover -s scripts -p 'test_sql_projection_pairs.py'

.PHONY: inspect-sql-single-add-isolated
inspect-sql-single-add-isolated:
	python3 -B scripts/sql_single_field.py --add --heap --isolate

.PHONY: inspect-sql-projection-timer
inspect-sql-projection-timer:
	python3 -B scripts/sql_single_field.py --timer-control

.PHONY: inspect-sql-literal-profile
inspect-sql-literal-profile:
	python3 -B scripts/sql_single_field.py --literal-profile

.PHONY: inspect-sql-single-add-heap
inspect-sql-single-add-heap:
	python3 -B scripts/sql_single_field.py --add --heap

.PHONY: inspect-sql-single-add
inspect-sql-single-add:
	python3 -B scripts/sql_single_field.py --add

.PHONY: inspect-sql-single-field-heap
inspect-sql-single-field-heap:
	python3 -B scripts/sql_single_field.py --heap

.PHONY: inspect-sql-single-field
inspect-sql-single-field:
	python3 -B scripts/sql_single_field.py

.PHONY: inspect-sql-projection-sites
inspect-sql-projection-sites:
	python3 -B scripts/sql_subquery_scope.py --projection-sites

test-sql-correlated-subqueries:
	sh ./scripts/test-sql-correlated-subqueries.sh

SQL_C99_CORRELATED_BENCHTIME ?= 2s

.PHONY: benchmark-sql-correlated-subqueries-fixed-batch-aa
benchmark-sql-correlated-subqueries-fixed-batch-aa:
	GO_TEST_MODE=benchmark \
	GO_TEST_BENCH='^BenchmarkSQLCorrelatedScalarLookupFixedBatchAA$$' \
	GO_TEST_BENCHTIME=3s \
	GO_TEST_COUNT=1 \
	GO_TEST_CPU=1 \
	GO_TEST_BENCHMEM=1 \
	sh ./scripts/test-sql-correlated-subqueries.sh

.PHONY: benchmark-sql-correlated-subqueries-aa benchmark-sql-correlated-subqueries-paired
benchmark-sql-correlated-subqueries-aa:
	GO_TEST_MODE=benchmark \
	GO_TEST_BENCH='^BenchmarkSQLCorrelatedScalarLookupAA$$' \
	GO_TEST_BENCHTIME=$(SQL_C99_CORRELATED_BENCHTIME) \
	GO_TEST_COUNT=1 \
	GO_TEST_CPU=1 \
	GO_TEST_BENCHMEM=1 \
	sh ./scripts/test-sql-correlated-subqueries.sh

benchmark-sql-correlated-subqueries-paired:
	GO_TEST_MODE=benchmark \
	GO_TEST_BENCH='^BenchmarkSQLCorrelatedScalarLookupPaired$$' \
	GO_TEST_BENCHTIME=$(SQL_C99_CORRELATED_BENCHTIME) \
	GO_TEST_COUNT=1 \
	GO_TEST_CPU=1 \
	GO_TEST_BENCHMEM=1 \
	sh ./scripts/test-sql-correlated-subqueries.sh

.PHONY: test-sql-typed-row
test-sql-typed-row:
	python3 -B scripts/sql_typed_hit.py --row-check

.PHONY: test-sql-group-field inspect-sql-group-field inspect-sql-group-queries
test-sql-group-field:
	python3 -B scripts/sql_group_field.py

inspect-sql-group-field:
	python3 -B scripts/sql_group_field.py --compare

inspect-sql-group-queries:
	python3 -B scripts/sql_group_field.py --queries

.PHONY: test-sql-ordered-group-field inspect-sql-ordered-group-field
test-sql-ordered-group-field:
	python3 -B scripts/sql_group_field.py --ordered-check

inspect-sql-ordered-group-field:
	python3 -B scripts/sql_group_field.py --ordered

.PHONY: test-sql-ordered-aggregate inspect-sql-ordered-aggregate
test-sql-ordered-aggregate:
	python3 -B scripts/sql_group_field.py --aggregate-check

inspect-sql-ordered-aggregate:
	python3 -B scripts/sql_group_field.py --aggregate

.PHONY: test-sql-ordered-aggregate-stream inspect-sql-ordered-aggregate-stream inspect-sql-ordered-aggregate-state
test-sql-ordered-aggregate-stream:
	python3 -B scripts/sql_group_field.py --stream-check

inspect-sql-ordered-aggregate-stream:
	python3 -B scripts/sql_group_field.py --stream

inspect-sql-ordered-aggregate-state:
	python3 -B scripts/sql_group_field.py --state

.PHONY: test-sql-ordered-aggregate-small inspect-sql-ordered-aggregate-small
test-sql-ordered-aggregate-small:
	python3 -B scripts/sql_group_field.py --small-check

inspect-sql-ordered-aggregate-small:
	python3 -B scripts/sql_group_field.py --small

.PHONY: test-sql-filter-fields-pair benchmark-sql-filter-fields-paired
test-sql-filter-fields-pair:
	python3 -B scripts/sql_group_field.py --filter-pair-check

benchmark-sql-filter-fields-paired:
	python3 -B scripts/sql_group_field.py --filter-paired

.PHONY: test-sql-aggregate-argument-fields inspect-sql-aggregate-argument-fields
test-sql-aggregate-argument-fields:
	python3 -B scripts/sql_group_field.py --aggregate-argument-check

inspect-sql-aggregate-argument-fields:
	python3 -B scripts/sql_group_field.py --aggregate-arguments

.PHONY: test-sql-aggregate-argument-fields-pair benchmark-sql-aggregate-argument-fields-paired
test-sql-aggregate-argument-fields-pair:
	python3 -B scripts/sql_group_field.py --aggregate-argument-pair-check

benchmark-sql-aggregate-argument-fields-paired:
	python3 -B scripts/sql_group_field.py --aggregate-argument-paired

.PHONY: test-sql-aggregate-filter-fields inspect-sql-aggregate-filter-fields
test-sql-aggregate-filter-fields:
	python3 -B scripts/sql_group_field.py --filter-fields-check

inspect-sql-aggregate-filter-fields:
	python3 -B scripts/sql_group_field.py --filter-fields

.PHONY: test-sql-native-arguments-pair benchmark-sql-native-arguments-paired
test-sql-native-arguments-pair:
	python3 -B scripts/sql_group_field.py --native-pair-check

benchmark-sql-native-arguments-paired:
	python3 -B scripts/sql_group_field.py --native-paired

.PHONY: test-sql-native-argument-queries inspect-sql-native-argument-queries
test-sql-native-argument-queries:
	python3 -B scripts/sql_group_field.py --native-queries-check

inspect-sql-native-argument-queries:
	python3 -B scripts/sql_group_field.py --native-queries

.PHONY: test-sql-native-arguments inspect-sql-native-arguments
test-sql-native-arguments:
	python3 -B scripts/sql_group_field.py --native-args-check

inspect-sql-native-arguments:
	python3 -B scripts/sql_group_field.py --native-args

.PHONY: test-sql-global-argument-pair benchmark-sql-global-arguments-paired
test-sql-global-argument-pair:
	python3 -B scripts/sql_group_field.py --global-pair-check

benchmark-sql-global-arguments-paired:
	python3 -B scripts/sql_group_field.py --global-paired

.PHONY: test-sql-global-argument-queries inspect-sql-global-argument-queries
test-sql-global-argument-queries:
	python3 -B scripts/sql_group_field.py --global-queries-check

inspect-sql-global-argument-queries:
	python3 -B scripts/sql_group_field.py --global-queries

.PHONY: test-sql-global-arguments inspect-sql-global-arguments
test-sql-global-arguments:
	python3 -B scripts/sql_group_field.py --global-args-check

inspect-sql-global-arguments:
	python3 -B scripts/sql_group_field.py --global-args

.PHONY: test-sql-projection-names-pair benchmark-sql-projection-names-paired
test-sql-projection-names-pair:
	python3 -B scripts/sql_group_field.py --names-pair-check

benchmark-sql-projection-names-paired:
	python3 -B scripts/sql_group_field.py --names-paired

.PHONY: test-sql-projection-name-costs inspect-sql-projection-name-costs
test-sql-projection-name-costs:
	python3 -B scripts/sql_group_field.py --name-costs-check

inspect-sql-projection-name-costs:
	python3 -B scripts/sql_group_field.py --name-costs

.PHONY: test-sql-ordered-projection-names inspect-sql-ordered-projection-names
test-sql-ordered-projection-names:
	python3 -B scripts/sql_group_field.py --names-check

inspect-sql-ordered-projection-names:
	python3 -B scripts/sql_group_field.py --names

.PHONY: test-sql-ordered-decimal-pair benchmark-sql-ordered-decimal-paired
test-sql-ordered-decimal-pair:
	python3 -B scripts/sql_group_field.py --decimal-pair-check

benchmark-sql-ordered-decimal-paired:
	python3 -B scripts/sql_group_field.py --decimal-paired

.PHONY: test-sql-ordered-key-range inspect-sql-ordered-key-range
test-sql-ordered-key-range:
	python3 -B scripts/sql_group_field.py --key-range-check

inspect-sql-ordered-key-range:
	python3 -B scripts/sql_group_field.py --key-range

.PHONY: test-sql-ordered-int-key inspect-sql-ordered-int-key
test-sql-ordered-int-key:
	python3 -B scripts/sql_group_field.py --int-key-check

inspect-sql-ordered-int-key:
	python3 -B scripts/sql_group_field.py --int-key

.PHONY: test-sql-ordered-state-pair benchmark-sql-ordered-state-paired
test-sql-ordered-state-pair:
	python3 -B scripts/sql_group_field.py --state-pair-check

benchmark-sql-ordered-state-paired:
	python3 -B scripts/sql_group_field.py --state-paired

.PHONY: test-sql-ordered-aggregate-pair benchmark-sql-ordered-aggregate-paired
test-sql-ordered-aggregate-pair:
	python3 -B scripts/sql_group_field.py --aggregate-pair-check

benchmark-sql-ordered-aggregate-paired:
	python3 -B scripts/sql_group_field.py --aggregate-paired

.PHONY: test-sql-ordered-group-field-pair benchmark-sql-ordered-group-field-paired
test-sql-ordered-group-field-pair:
	python3 -B scripts/sql_group_field.py --ordered-pair-check

benchmark-sql-ordered-group-field-paired:
	python3 -B scripts/sql_group_field.py --ordered-paired

.PHONY: test-sql-group-field-pair benchmark-sql-group-field-paired
test-sql-group-field-pair:
	python3 -B scripts/sql_group_field.py --pair-check

benchmark-sql-group-field-paired:
	python3 -B scripts/sql_group_field.py --paired

.PHONY: test-sql-parallel-projection inspect-sql-parallel-projection
test-sql-parallel-projection:
	python3 -B scripts/sql_parallel_projection.py

inspect-sql-parallel-projection:
	python3 -B scripts/sql_parallel_projection.py --compare

.PHONY: profile-sql-projection-groups
profile-sql-projection-groups:
	python3 -B scripts/sql_parallel_projection.py --groups

.PHONY: test-sql-projection-pair test-sql-projection-race benchmark-sql-projection-paired
test-sql-projection-pair:
	python3 -B scripts/sql_parallel_projection.py --pair-check

test-sql-projection-race:
	python3 -B scripts/sql_parallel_projection.py --race-only

benchmark-sql-projection-paired:
	python3 -B scripts/sql_parallel_projection.py --paired

.PHONY: profile-sql-typed-hit test-sql-typed-hit-grid
test-sql-typed-hit-grid:
	python3 -B scripts/sql_typed_hit.py --grid

profile-sql-typed-hit:
	python3 -B scripts/sql_typed_hit.py --profile

.PHONY: inspect-sql-typed-hit test-sql-typed-hit-race test-sql-typed-hit-pair benchmark-sql-typed-hit-paired
inspect-sql-typed-hit:
	python3 -B scripts/sql_typed_hit.py

test-sql-typed-hit-race:
	python3 -B scripts/sql_typed_hit.py --race-only

test-sql-typed-hit-pair:
	python3 -B scripts/sql_typed_hit.py --pair-check

benchmark-sql-typed-hit-paired:
	python3 -B scripts/sql_typed_hit.py --paired

.PHONY: test-sql-recursive-scope inspect-sql-recursive-scope inspect-sql-recursive-seed
test-sql-recursive-scope:
	python3 -B scripts/sql_recursive_scope.py

inspect-sql-recursive-scope:
	python3 -B scripts/sql_recursive_scope.py --compare

inspect-sql-recursive-seed:
	python3 -B scripts/sql_recursive_scope.py --seed

.PHONY: inspect-sql-recursive-mapped
inspect-sql-recursive-mapped:
	python3 -B scripts/sql_recursive_scope.py --mapped

.PHONY: test-sql-recursive-pair benchmark-sql-recursive-paired
test-sql-recursive-pair:
	python3 -B scripts/sql_recursive_scope.py --pair-check

benchmark-sql-recursive-paired:
	python3 -B scripts/sql_recursive_scope.py --paired

.PHONY: test-sql-seed-pair benchmark-sql-seed-paired
test-sql-seed-pair:
	python3 -B scripts/sql_recursive_scope.py --seed --pair-check

benchmark-sql-seed-paired:
	python3 -B scripts/sql_recursive_scope.py --seed --paired

.PHONY: test-sql-mapped-pair benchmark-sql-mapped-paired
test-sql-mapped-pair:
	python3 -B scripts/sql_recursive_scope.py --mapped --pair-check

benchmark-sql-mapped-paired:
	python3 -B scripts/sql_recursive_scope.py --mapped --paired

.PHONY: inspect-sql-lateral-scope test-sql-lateral-pair benchmark-sql-lateral-paired
inspect-sql-lateral-scope:
	python3 -B scripts/sql_subquery_scope.py --lateral

test-sql-lateral-pair:
	python3 -B scripts/sql_subquery_scope.py --lateral --pair-check

benchmark-sql-lateral-paired:
	python3 -B scripts/sql_subquery_scope.py --lateral --paired

test-sql-lateral:
	sh ./scripts/test-sql-lateral.sh

test-sql-aggregate-filter:
	sh ./scripts/test-sql-aggregate-filter.sh

test-sql-named-windows:
	sh ./scripts/test-sql-named-windows.sh

test-sql-parameterized-views:
	sh ./scripts/test-sql-parameterized-views.sh

.PHONY: test-sql-parameterized-views-aa-harness benchmark-sql-parameterized-views-aa benchmark-sql-parameterized-views-aa-v2 benchmark-sql-parameterized-views-aa-v3
test-sql-parameterized-views-aa-harness:
	bash -n ./scripts/benchmark-sql-parameterized-views-aa.sh
	sh ./scripts/test-sql-parameterized-views.sh

benchmark-sql-parameterized-views-aa:
	bash ./scripts/benchmark-sql-parameterized-views-aa.sh

benchmark-sql-parameterized-views-aa-v2:
	bash ./scripts/benchmark-sql-parameterized-views-aa.sh v2

benchmark-sql-parameterized-views-aa-v3:
	bash ./scripts/benchmark-sql-parameterized-views-aa.sh v3

test-sql-grouping-sets:
	sh ./scripts/test-sql-grouping-sets.sh

test-sql-pivot:
	sh ./scripts/test-sql-pivot.sh

format-sql-pivot:
	sh ./scripts/format-sql-pivot.sh

review-sql-pivot:
	sh ./scripts/review-sql-pivot.sh

commit-sql-pivot:
	sh ./scripts/commit-sql-pivot.sh

format-sql-grouping-sets:
	sh ./scripts/format-sql-grouping-sets.sh

format-sql-language-server:
	sh ./scripts/format-sql-language-server.sh

format-sql-regex:
	sh ./scripts/format-sql-regex.sh

format-sql-time-zones:
	sh ./scripts/format-sql-time-zones.sh

format-sql-rewrite:
	sh ./scripts/format-sql-rewrite.sh

format-sql-correlated-subqueries:
	sh ./scripts/format-sql-correlated-subqueries.sh

format-sql-lateral:
	sh ./scripts/format-sql-lateral.sh

format-sql-aggregate-filter:
	sh ./scripts/format-sql-aggregate-filter.sh

format-sql-named-windows:
	sh ./scripts/format-sql-named-windows.sh

format-sql-parameterized-views:
	sh ./scripts/format-sql-parameterized-views.sh

review-sql-parameterized-views:
	sh ./scripts/review-sql-parameterized-views.sh

commit-sql-parameterized-views:
	sh ./scripts/commit-sql-parameterized-views.sh

review-sql-named-windows:
	sh ./scripts/review-sql-named-windows.sh

commit-sql-named-windows:
	sh ./scripts/commit-sql-named-windows.sh

review-sql-aggregate-filter:
	sh ./scripts/review-sql-aggregate-filter.sh

commit-sql-aggregate-filter:
	sh ./scripts/commit-sql-aggregate-filter.sh

review-sql-lateral:
	sh ./scripts/review-sql-lateral.sh

commit-sql-lateral:
	sh ./scripts/commit-sql-lateral.sh

review-sql-correlated-subqueries:
	sh ./scripts/review-sql-correlated-subqueries.sh

commit-sql-correlated-subqueries:
	sh ./scripts/commit-sql-correlated-subqueries.sh

review-sql-rewrite:
	sh ./scripts/review-sql-rewrite.sh

commit-sql-rewrite:
	sh ./scripts/commit-sql-rewrite.sh

review-sql-time-zones:
	sh ./scripts/review-sql-time-zones.sh

commit-sql-time-zones:
	sh ./scripts/commit-sql-time-zones.sh

review-sql-regex:
	sh ./scripts/review-sql-regex.sh

commit-sql-regex:
	sh ./scripts/commit-sql-regex.sh

sql-language-server:
	sh ./scripts/sql-language-server.sh

review-sql-language-server:
	sh ./scripts/review-sql-language-server.sh

review-release-lsp-artifact:
	sh ./scripts/review-release-lsp-artifact.sh

commit-release-lsp-artifact:
	sh ./scripts/commit-release-lsp-artifact.sh

commit-sql-language-server:
	sh ./scripts/commit-sql-language-server.sh
