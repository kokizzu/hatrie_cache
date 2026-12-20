#!/bin/sh
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"

cache_dir=$(mktemp -d "${TMPDIR:-/tmp}/hatrie-sql-limit-by-go-cache.XXXXXX")

finish() {
	status=$?
	trap - 0
	if ! rm -rf -- "$cache_dir"; then
		printf 'failed to remove task-owned Go cache: %s\n' "$cache_dir" >&2
		if [ "$status" -eq 0 ]; then
			status=1
		fi
	fi
	if [ -e "$cache_dir" ]; then
		printf 'task-owned Go cache remains: %s\n' "$cache_dir" >&2
		if [ "$status" -eq 0 ]; then
			status=1
		fi
	else
		printf 'task-owned Go cache cleanup verified\n'
	fi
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
	GOCACHE="$cache_dir" go test ./hat/hatSql -run '^TestSQLLimitBy' -count=1
	;;
race)
	GOCACHE="$cache_dir" go test -race ./hat/hatSql -run '^TestSQLLimitBy' -count=1
	;;
*)
	printf 'unsupported LIMIT BY test mode: %s\n' "$LIMIT_BY_TEST_MODE" >&2
	exit 2
	;;
esac
