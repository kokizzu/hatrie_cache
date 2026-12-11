#!/bin/sh
set -eu

git diff --check -- \
  make/sql-improvements-analytics-targets.mk \
  SQL.md \
  SQL_TEST_MATRIX.md \
  scripts/audit-sql-improvements.sh \
  scripts/verify-sql-improvement-docs.sh \
  scripts/review-sql-improvement-docs.sh \
  scripts/commit-sql-improvement-docs.sh
git status --short -- \
  make/sql-improvements-analytics-targets.mk \
  SQL.md \
  SQL_TEST_MATRIX.md \
  scripts/audit-sql-improvements.sh \
  scripts/verify-sql-improvement-docs.sh \
  scripts/review-sql-improvement-docs.sh \
  scripts/commit-sql-improvement-docs.sh
