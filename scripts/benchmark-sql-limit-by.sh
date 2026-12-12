#!/bin/sh
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"

finish() {
	status=$?
	trap - 0
	if ! make -s optimization-tmp-current-status; then
		if [ "$status" -eq 0 ]; then
			status=1
		fi
	fi
	exit "$status"
}
trap finish 0

case ${LIMIT_BY_BENCH_MODE:-baseline} in
all)
	bench='^BenchmarkSQLLimitBy'
	;;
candidate)
	bench='^BenchmarkSQLLimitBy/limit_by$'
	;;
callback)
	bench='^BenchmarkSQLLimitBy/callback_stream$'
	;;
baseline)
	bench='^BenchmarkSQLLimitBy/baseline$'
	;;
*)
	bench=${LIMIT_BY_BENCH:-'^BenchmarkSQLLimitBy/baseline$'}
	;;
esac
benchtime=${LIMIT_BY_BENCHTIME:-300ms}
go test ./hat/hatSql -run '^$' -bench "$bench" -benchmem -benchtime "$benchtime" -count=5
