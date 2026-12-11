#!/bin/sh
set -eu

paths='make/sql-index-maintenance-targets.mk scripts/audit-query-performance-goal.sh scripts/test-sql-covering-indexes.sh scripts/format-sql-covering-indexes.sh scripts/review-sql-covering-indexes.sh scripts/commit-sql-covering-indexes.sh hat/hatCache/main.go hat/hatCache/sql_query.go hat/hatCache/sql_covering_index_test.go hat/hatSql/contracts.go hat/hatSql/query.go'
git diff --check -- $paths
git status --short -- $paths
git diff -- $paths
