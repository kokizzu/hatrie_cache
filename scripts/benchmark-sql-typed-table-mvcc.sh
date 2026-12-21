#!/usr/bin/env bash
set -eu

default_cache=${GOCACHE:-}
if [[ -z "$default_cache" ]]; then
	if [[ -n "${XDG_CACHE_HOME:-}" ]]; then
		default_cache="$XDG_CACHE_HOME/go-build"
	elif [[ -n "${HOME:-}" ]]; then
		default_cache="$HOME/.cache/go-build"
	fi
fi

if [[ -n "$default_cache" && -d "$default_cache" && -w "$default_cache" ]]; then
	go test ./hat/hatSql \
		-run '^$' \
		-bench 'BenchmarkTypedTable(PlainWrite|MVCCWrite|PlainRows|MVCCSnapshotRows)$' \
		-benchmem \
		-benchtime=1000x \
		-count=5
	exit
fi

scratch_dir=$(mktemp -d /tmp/hatrie-sql-typed-table-mvcc-benchmark.XXXXXX)
case "$scratch_dir" in
	/tmp/hatrie-sql-typed-table-mvcc-benchmark.*) ;;
	*)
		echo "refusing unexpected scratch path: $scratch_dir" >&2
		exit 2
		;;
esac

cleanup() {
	local result=$?
	trap - EXIT
	if [[ -d "$scratch_dir" ]]; then
		printf 'cleanup_preview=%s\n' "$scratch_dir"
		if ! rm -rf -- "$scratch_dir"; then
			echo "scratch_removed=false"
			exit 1
		fi
	fi
	if [[ -e "$scratch_dir" || -L "$scratch_dir" ]]; then
		echo "scratch_removed=false"
		exit 1
	fi
	echo "scratch_removed=true"
	exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

mkdir -p "$scratch_dir/cache" "$scratch_dir/go-tmp" "$scratch_dir/tmp"
export GOCACHE="$scratch_dir/cache"
export GOTMPDIR="$scratch_dir/go-tmp"
export TMPDIR="$scratch_dir/tmp"
printf 'task_scratch=%s\n' "$scratch_dir"

go test ./hat/hatSql \
  -run '^$' \
  -bench 'BenchmarkTypedTable(PlainWrite|MVCCWrite|PlainRows|MVCCSnapshotRows)$' \
  -benchmem \
  -benchtime=1000x \
  -count=5
