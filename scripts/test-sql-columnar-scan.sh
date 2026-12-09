#!/usr/bin/env sh
set -eu

test_stamp=$(date -u +%Y%m%dT%H%M%SZ)
GO_TEST_PACKAGE=./hat/hatCache \
GO_TEST_RUN='^TestSQL(JSONColumnarBatch|Columnar)' \
GO_TEST_LOG="recovery-artifacts/sql-selected-fields-20261209/test-${test_stamp}.log" \
GO_TEST_SCRATCH_PREFIX=hatrie-sql-json-selected-fields \
bash ./scripts/go-test-isolated.sh
