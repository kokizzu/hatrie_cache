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

case ${LIMIT_BY_TEST_MODE:-normal} in
normal)
	go test ./hat/hatSql -run '^TestSQLLimitBy' -count=1
	;;
race)
	go test -race ./hat/hatSql -run '^TestSQLLimitBy' -count=1
	;;
*)
	printf 'unsupported LIMIT BY test mode: %s\n' "$LIMIT_BY_TEST_MODE" >&2
	exit 2
	;;
esac
