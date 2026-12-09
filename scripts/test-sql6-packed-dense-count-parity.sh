#!/usr/bin/env bash
set -euo pipefail

test_stamp="$(date -u +%Y%m%dT%H%M%SZ)"
GO_TEST_PACKAGE=./hat/hatSql \
GO_TEST_RUN='^TestSQLColumnarPackedCount' \
GO_TEST_LOG="recovery-artifacts/sql6-packed-dense-count-20261209/test-${test_stamp}.log" \
bash ./scripts/go-test-isolated.sh
