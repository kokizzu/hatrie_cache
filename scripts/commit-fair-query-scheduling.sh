#!/usr/bin/env sh
set -eu

git diff --check -- make/query-governor-targets.mk hat/hatSql/governance.go hat/hatSql/governance_test.go scripts/test-hat-sql-governance.sh scripts/format-hat-sql-governance.sh scripts/review-fair-query-scheduling.sh scripts/commit-fair-query-scheduling.sh
git add make/query-governor-targets.mk hat/hatSql/governance.go hat/hatSql/governance_test.go scripts/test-hat-sql-governance.sh scripts/format-hat-sql-governance.sh scripts/review-fair-query-scheduling.sh scripts/commit-fair-query-scheduling.sh
git diff --cached --check
git commit -m 'feat: schedule namespace queries fairly'
git push
