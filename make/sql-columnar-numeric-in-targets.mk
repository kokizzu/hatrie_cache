# SQL columnar numeric IN workflow

.PHONY: wire-sql-columnar-numeric-in-review
wire-sql-columnar-numeric-in-review:
	python3 scripts/optimization_source_report.py \
		--source hat/hatSql/columnar_numeric_in_predicate.go \
		--history BENCHMARK.md \
		--source-term newSQLColumnarNumericINPredicateKernel \
		--source-term sqlColumnarNumericINPredicateKernelForBatch \
		--source-term sort.Slice \
		--term sqlColumnarNumericINPredicateKernel \
		--term 'columnar numeric IN'

	python3 scripts/optimization_source_report.py \
		--source Makefile \
		--history BENCHMARK.md \
		--source-term test-ch048 \
		--source-term ch048-numeric-in \
		--term sqlColumnarNumericINPredicateKernel \
		--term 'columnar numeric IN'
	python3 scripts/optimization_source_report.py \
		--source hat/hatSql/ch048_numeric_in_test.go \
		--history BENCHMARK.md \
		--source-term TestCH048NumericINPredicateMatcher \
		--source-term TestCH048NumericINPredicateFloatAndNullable \
		--source-term TestCH048NumericINPredicateFallbackSemantics \
		--term sqlColumnarNumericINPredicateKernel \
		--term 'columnar numeric IN'
	python3 scripts/optimization_test_inventory.py \
		--root hat/hatSql \
		--term sqlColumnarNumericINPredicateKernel \
		--term NumericINPredicate \
		--term ColumnarNumericIN

.PHONY: wire-sql-columnar-numeric-in-test-target-review
wire-sql-columnar-numeric-in-test-target-review:
	python3 scripts/optimization_source_report.py \
		--source Makefile \
		--history BENCHMARK.md \
		--source-term test-ch048 \
		--source-term ch048-numeric-in \
		--source-term optimization_fixture_syntax.py \
		--source-term optimization-c068-mutation-fixture-syntax \
		--term sqlColumnarNumericINPredicateKernel
	python3 scripts/optimization_source_report.py \
		--source scripts/optimization_fixture_syntax.py \
		--history BENCHMARK.md \
		--source-term argparse \
		--source-term source \
		--source-term GoParser \
		--source-term fixture \
		--source-term subprocess \
		--source-term syntax
	python3 scripts/optimization_source_report.py \
		--source scripts/test-ch048-numeric-in-package.sh \
		--history BENCHMARK.md \
		--source-term GOCACHE \
		--source-term TMPDIR \
		--source-term trap \
		--term 'CH048 numeric IN'

.PHONY: wire-sql-columnar-numeric-in-fixture-syntax
wire-sql-columnar-numeric-in-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatSql/ch048_numeric_in_smallset_test.go

.PHONY: wire-sql-columnar-numeric-in-test wire-sql-columnar-numeric-in-benchmark
wire-sql-columnar-numeric-in-test:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run TestCH048NumericINSmallSetParity \
		--evidence recovery-artifacts/wire-sql-columnar-numeric-in-20261205

wire-sql-columnar-numeric-in-benchmark:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode benchmark \
		--package ./hat/hatSql \
		--bench BenchmarkCH048NumericINPredicateMatcher \
		--benchtime 200ms \
		--count 8 \
		--evidence recovery-artifacts/wire-sql-columnar-numeric-in-20261205

.PHONY: wire-sql-columnar-numeric-in-singlecpu-aa
wire-sql-columnar-numeric-in-singlecpu-aa:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode benchmark \
		--package ./hat/hatSql \
		--bench BenchmarkCH048NumericINPredicateMatcher \
		--benchtime 200ms \
		--count 8 \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/wire-sql-columnar-numeric-in-20261205

.PHONY: wire-sql-columnar-numeric-in-docs-review
wire-sql-columnar-numeric-in-docs-review:
	python3 scripts/optimization_source_report.py \
		--source GOAL_PROGRESS.md \
		--history BENCHMARK.md \
		--source-term 'CP2836' \
		--source-term '846 catalog rows remain open or unverified' \
		--term sqlColumnarNumericINPredicateKernel
	python3 scripts/optimization_source_report.py \
		--source TMP_TEST_CLEANUP_20261010.md \
		--history BENCHMARK.md \
		--source-term 'go-test-1796402590969837135' \
		--source-term 'scratch_removed=true' \
		--term sqlColumnarNumericINPredicateKernel

.PHONY: wire-sql-columnar-numeric-in-publish-status wire-sql-columnar-numeric-in-publish-stage wire-sql-columnar-numeric-in-publish-review wire-sql-columnar-numeric-in-publish-commit wire-sql-columnar-numeric-in-publish-push
wire-sql-columnar-numeric-in-publish-status:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_sql_numeric_in_calibration.py status

wire-sql-columnar-numeric-in-publish-stage:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_sql_numeric_in_calibration.py stage

wire-sql-columnar-numeric-in-publish-review:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_sql_numeric_in_calibration.py review

wire-sql-columnar-numeric-in-publish-commit:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_sql_numeric_in_calibration.py commit

wire-sql-columnar-numeric-in-publish-push:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_sql_numeric_in_calibration.py push
