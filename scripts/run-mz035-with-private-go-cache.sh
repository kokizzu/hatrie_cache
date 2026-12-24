#!/usr/bin/env bash
set -euo pipefail

if [[ $# -eq 0 ]]; then
	echo "usage: $0 command [args...]" >&2
	exit 2
fi

scratch_dir="$(mktemp -d /tmp/hatrie-mz035-go.XXXXXX)"
case "$scratch_dir" in
	/tmp/hatrie-mz035-go.*) ;;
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
		rm -rf -- "$scratch_dir"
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

"$@"
