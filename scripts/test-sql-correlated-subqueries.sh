#!/bin/sh
set -eu

test_mode="${GO_TEST_MODE:-test}"
stamp="$(date -u +%Y%m%dT%H%M%S.%N)"
test_log="recovery-artifacts/sql-correlated-subqueries-primary-20261209/${test_mode}-${stamp}.log"

GO_TEST_PACKAGE=./hat/hatSql \
GO_TEST_RUN="${GO_TEST_RUN:-^TestSQLCorrelated}" \
GO_TEST_LOG="$test_log" \
GO_TEST_MODE="$test_mode" \
GO_TEST_BENCH="${GO_TEST_BENCH:-^BenchmarkSQLCorrelatedScalarLookup}" \
GO_TEST_BENCHTIME="${GO_TEST_BENCHTIME:-500ms}" \
GO_TEST_COUNT="${GO_TEST_COUNT:-7}" \
GO_TEST_CPU="${GO_TEST_CPU:-1}" \
GO_TEST_BENCHMEM="${GO_TEST_BENCHMEM:-1}" \
bash ./scripts/go-test-isolated.sh
