#!/usr/bin/env sh
set -eu

test_stamp=$(date -u +%Y%m%dT%H%M%SZ)-$$
test_log=${GO_TEST_LOG:-recovery-artifacts/sql-columnar-numeric-conjunction-20261215/test-${test_stamp}.log}

if GO_TEST_PACKAGE=./hat/hatCache \
	GO_TEST_RUN='^(TestSQLColumnarScanUsesNumericVectorConjunction|TestSQLColumnarNumericConjunctionPreservesNullMissingAndCancellation)$' \
	GO_TEST_LOG="$test_log" \
	GO_TEST_SCRATCH_PREFIX=hatrie-sql-in-numeric-conjunction \
	bash ./scripts/go-test-isolated.sh; then
	test_status=0
else
	test_status=$?
fi

if make -s optimization-tmp-current-status; then
	audit_status=0
else
	audit_status=$?
fi

if [ "$test_status" -ne 0 ]; then
	exit "$test_status"
fi
exit "$audit_status"
