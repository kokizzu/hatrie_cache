#!/bin/sh
set -eu

test_stamp=$(date -u +%Y%m%dT%H%M%SZ)-$$
test_log=${GO_TEST_LOG:-recovery-artifacts/makefile-split-sql-whatif-20261210/test-${test_stamp}.log}
GO_TEST_PACKAGES='./hat/hatSql ./hat/hatCache' \
	GO_TEST_RUN='^TestExplainSQLWhatIf' \
	GO_TEST_LOG="$test_log" \
	bash ./scripts/go-test-isolated.sh
