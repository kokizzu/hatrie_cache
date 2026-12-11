#!/bin/sh
set -eu

paths='ADOPTED_QUERY_ENGINE_IDEAS.md BENCHMARK.md TYPED_TABLES.md make/sql-typed-table-targets.mk hat/hatSql/typed_table.go hat/hatSql/typed_table_mvcc.go hat/hatSql/typed_table_mvcc_test.go hat/hatSql/typed_table_mvcc_benchmark_test.go scripts/audit-engine-surface.sh scripts/benchmark-sql-typed-table-mvcc.sh scripts/format-sql-typed-table-mvcc.sh scripts/test-race-sql-typed-table-mvcc.sh scripts/test-sql-typed-table-mvcc.sh scripts/deliver-sql-typed-table-mvcc.sh'

case "${1:-apply}" in
check)
	git diff --check -- $paths
	git diff --cached --check -- $paths
	git diff --cached --name-only -- $paths
	;;
apply)
	git diff --check -- $paths
	git add $paths
	if ! git grep --cached -q '^test-sql-typed-table-mvcc:$' -- make/sql-typed-table-targets.mk; then
		printf '%s\n' 'typed-table MVCC Make targets are missing from make/sql-typed-table-targets.mk' >&2
		exit 1
	fi
	git diff --cached --check -- $paths
	git diff --cached --name-only -- $paths
	git commit -m 'feat: add opt-in typed table MVCC snapshots'
	git push
	;;
*)
	printf '%s\n' 'usage: deliver-sql-typed-table-mvcc.sh [apply|check]' >&2
	exit 2
	;;
esac
