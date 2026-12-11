#!/bin/sh
set -eu

git diff --check -- make/sql-spill-parallel-merge-workflow-targets.mk scripts/audit-query-performance-goal.sh scripts/test-sql-spill-bloom.sh scripts/format-sql-spill-bloom.sh scripts/review-sql-spill-bloom.sh scripts/commit-sql-spill-bloom.sh hat/hatSql/query.go hat/hatSql/spill_bloom_test.go
git status --short -- make/sql-spill-parallel-merge-workflow-targets.mk scripts/audit-query-performance-goal.sh scripts/test-sql-spill-bloom.sh scripts/format-sql-spill-bloom.sh scripts/review-sql-spill-bloom.sh scripts/commit-sql-spill-bloom.sh hat/hatSql/query.go hat/hatSql/spill_bloom_test.go
git diff -- make/sql-spill-parallel-merge-workflow-targets.mk scripts/audit-query-performance-goal.sh scripts/test-sql-spill-bloom.sh scripts/format-sql-spill-bloom.sh scripts/review-sql-spill-bloom.sh scripts/commit-sql-spill-bloom.sh hat/hatSql/query.go hat/hatSql/spill_bloom_test.go
