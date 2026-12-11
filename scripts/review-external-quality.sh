#!/usr/bin/env sh
set -eu

git diff --check -- make/sql-improvements-analytics-targets.mk hat/hatSql/external_quality.go hat/hatSql/external_quality_test.go scripts/test-external-quality.sh scripts/format-external-quality.sh scripts/review-external-quality.sh scripts/commit-external-quality.sh
git diff --name-status -- make/sql-improvements-analytics-targets.mk hat/hatSql/external_quality.go hat/hatSql/external_quality_test.go scripts/test-external-quality.sh scripts/format-external-quality.sh scripts/review-external-quality.sh scripts/commit-external-quality.sh
