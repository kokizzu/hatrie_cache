#!/usr/bin/env bash
set -euo pipefail

scratch_dir="$(mktemp -d /tmp/hatrie-ch038-parity.XXXXXX)"
cleanup() {
	result=$?
	trap - EXIT
	if [[ -d "$scratch_dir" ]]; then
		rm -rf -- "$scratch_dir" || result=1
	fi
	if [[ -e "$scratch_dir" ]]; then
		echo "scratch_removed=false path=$scratch_dir" >&2
		result=1
	else
		echo "scratch_removed=true path=$scratch_dir"
	fi
	exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

export TMPDIR="$scratch_dir/tmp"
export GOTMPDIR="$scratch_dir/go-tmp"
export GOCACHE="$scratch_dir/go-cache"
mkdir -p "$TMPDIR" "$GOTMPDIR" "$GOCACHE"

go test -count=1 -run '^(TestCH038BitmapSetOpsBenchmarkParity|TestSQLBitmapSetOperationsMatchReferenceAcrossContainerShapes|TestSQLBitmapIntersectionUsesTheSmallerOperand)$' ./hat/hatSql
