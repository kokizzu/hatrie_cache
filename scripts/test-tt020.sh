#!/bin/sh
set -eu

mode="${1:-test}"
test_package="./hat/hatDataStructure"
test_packages=""
runner_mode="test"
test_run=""
benchmark_run=""
benchmark_time="1s"
benchmark_count="8"
benchmark_cpu="1"
log_dir="recovery-artifacts/tt020-range-20261205"
mkdir -p "$log_dir"
stamp="$(date -u +%Y%m%dT%H%M%S.%N)"

case "$mode" in
	test)
		test_run='TestTT020'
		;;
	package)
		;;
	all)
		test_package=""
		test_packages="./..."
		;;
	benchmark)
		runner_mode="benchmark"
		benchmark_run='BenchmarkTT020'
		benchmark_time="${GO_TEST_BENCHTIME:-1s}"
		benchmark_count="${GO_TEST_COUNT:-8}"
		benchmark_cpu="${GO_TEST_CPU:-1}"
		;;
	race)
		runner_mode="race"
		test_run='TestTT020'
		;;
	vet)
		runner_mode="vet"
		;;
	format)
		gofmt -w \
			hat/hatDataStructure/ordered_index.go \
			hat/hatDataStructure/tt020_range_test.go \
			hat/hatDataStructure/tt020_range_benchmark_test.go
		exit 0
		;;
	*)
		printf 'usage: %s {test|package|all|benchmark|race|vet|format}\n' "$0" >&2
		exit 2
		;;
esac

GO_TEST_PACKAGE="$test_package" \
	GO_TEST_PACKAGES="$test_packages" \
	GO_TEST_LOG="$log_dir/${mode}-${stamp}.log" \
	GO_TEST_SCRATCH_PREFIX="hatrie-go-test-values" \
	GO_TEST_MODE="$runner_mode" \
	GO_TEST_RUN="$test_run" \
	GO_TEST_BENCH="$benchmark_run" \
	GO_TEST_BENCHTIME="$benchmark_time" \
	GO_TEST_COUNT="$benchmark_count" \
	GO_TEST_CPU="$benchmark_cpu" \
	GO_TEST_BENCHMEM=1 \
	bash scripts/go-test-isolated.sh
