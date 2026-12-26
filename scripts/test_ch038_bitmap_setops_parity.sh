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

go test -v -count=1 -run '^(TestCH038BitmapSetOpsBenchmarkParity|TestSQLBitmapSetOperationsMatchReferenceAcrossContainerShapes|TestSQLBitmapIntersectionUsesTheSmallerOperand)$' ./hat/hatSql | tee "$scratch_dir/parity.log"
PYTHONPATH=scripts python3 -B -c 'import sys
from ch038_bitmap_setops_paired_benchmark import require_parity_passes
require_parity_passes(sys.stdin.read(), "worktree")' < "$scratch_dir/parity.log"
