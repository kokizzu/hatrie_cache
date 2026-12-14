#!/bin/sh
set -eu

GO_TEST_PACKAGE=./hat/hatSql \
GO_TEST_RUN='^TestSQLColumnarTwoLevelGroupAggregate' \
GO_TEST_MODE=test \
GO_TEST_TARGET='make test-sql-two-level' \
GO_TEST_LABEL='SQL two-level aggregation tests' \
GO_TEST_SCRATCH_PREFIX=hatrie-go-test-values. \
GO_TEST_EVIDENCE_DIR=recovery-artifacts/sql-two-level-group-merge-seed-20261214 \
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/test_c015_isolated.py
