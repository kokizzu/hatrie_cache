#!/usr/bin/env bash
set -euo pipefail

stamp="$(date -u +%Y%m%dT%H%M%S%N)"
log="recovery-artifacts/ch045-map-validation-dedupe-20261205/benchmark-${stamp}.log"

set +e
GO_TEST_PACKAGE=./hat/hatSql \
GO_TEST_MODE=benchmark \
GO_TEST_BENCH='^BenchmarkCH045NestedMapSubcolumn' \
GO_TEST_BENCHTIME="${GO_TEST_BENCHTIME:-1s}" \
GO_TEST_COUNT="${GO_TEST_COUNT:-8}" \
GO_TEST_CPU=1 \
GO_TEST_BENCHMEM=1 \
GO_TEST_LOG="$log" \
GO_TEST_SCRATCH_PREFIX=hatrie-ch045-map-validation \
	bash scripts/go-test-isolated.sh
benchmark_result=$?
set -e

set +e
make optimization-tmp-current-status
cleanup_result=$?
set -e

if [[ $cleanup_result -ne 0 ]]; then
	echo "post-benchmark temporary inventory failed" >&2
	exit "$cleanup_result"
fi
exit "$benchmark_result"
