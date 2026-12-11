#!/bin/sh
set -eu

paths='make/sql-index-maintenance-targets.mk scripts/audit-query-performance-goal.sh scripts/test-sql-index-maintenance.sh scripts/format-sql-index-maintenance.sh scripts/review-sql-index-maintenance.sh scripts/commit-sql-index-maintenance.sh hat/hatCache/main.go hat/hatCache/sql_query.go hat/hatCache/sql_index_maintenance_test.go'
git diff --check -- $paths
git status --short -- $paths
git diff -- $paths
