#!/usr/bin/env bash
set -euo pipefail

stamp="$(date -u +%Y%m%dT%H%M%S%N)"
log="recovery-artifacts/ch045-map-validation-dedupe-20261205/test-${stamp}.log"

set +e
GO_TEST_PACKAGE=./hat/hatSql \
GO_TEST_RUN='TestCH0(30|45)' \
GO_TEST_LOG="$log" \
GO_TEST_SCRATCH_PREFIX=hatrie-ch045-map-validation \
	bash scripts/go-test-isolated.sh
test_result=$?
set -e

set +e
make optimization-tmp-current-status
cleanup_result=$?
set -e

if [[ $cleanup_result -ne 0 ]]; then
	echo "post-test temporary inventory failed" >&2
	exit "$cleanup_result"
fi
exit "$test_result"
