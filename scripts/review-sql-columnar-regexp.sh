#!/bin/sh
set -eu

git diff --check -- make/sql-columnar-execution-targets.mk hat/hatSql/query.go hat/hatSql/regex.go hat/hatCache/sql_columnar_regexp_test.go hat/hatCache/sql_columnar_regexp_benchmark_test.go scripts/test-sql-columnar-regexp.sh scripts/format-sql-columnar-regexp.sh scripts/benchmark-sql-columnar-regexp.sh scripts/review-sql-columnar-regexp.sh scripts/commit-sql-columnar-regexp.sh
git diff -- make/sql-columnar-execution-targets.mk
sh ./scripts/test-sql-columnar-regexp.sh
go test -race ./hat/hatCache
sh ./scripts/benchmark-sql-columnar-regexp.sh
go test ./...
