#!/usr/bin/env sh
set -eu

git diff --check -- make/sql-client-driver-targets.mk hat/hatSql/client.go hat/hatSql/client_test.go scripts/test-hat-sql-client.sh scripts/format-hat-sql-client.sh scripts/review-sql-driver-iterator.sh scripts/commit-sql-driver-iterator.sh
git diff --name-status -- make/sql-client-driver-targets.mk hat/hatSql/client.go hat/hatSql/client_test.go scripts/test-hat-sql-client.sh scripts/format-hat-sql-client.sh scripts/review-sql-driver-iterator.sh scripts/commit-sql-driver-iterator.sh
