#!/bin/sh
set -eu

git diff --check -- make/sql-spill-parallel-merge-workflow-targets.mk scripts/audit-query-performance-goal.sh scripts/test-sql-spill-compression.sh scripts/format-sql-spill-compression.sh scripts/review-sql-spill-compression.sh scripts/commit-sql-spill-compression.sh hat/hatSql/query.go hat/hatSql/spill_compression_test.go
git status --short -- make/sql-spill-parallel-merge-workflow-targets.mk scripts/audit-query-performance-goal.sh scripts/test-sql-spill-compression.sh scripts/format-sql-spill-compression.sh scripts/review-sql-spill-compression.sh scripts/commit-sql-spill-compression.sh hat/hatSql/query.go hat/hatSql/spill_compression_test.go
git diff -- make/sql-spill-parallel-merge-workflow-targets.mk scripts/audit-query-performance-goal.sh scripts/test-sql-spill-compression.sh scripts/format-sql-spill-compression.sh scripts/review-sql-spill-compression.sh scripts/commit-sql-spill-compression.sh hat/hatSql/query.go hat/hatSql/spill_compression_test.go
