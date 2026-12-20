#!/bin/sh
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"

evidence_dir=$(mktemp -d "${TMPDIR:-/tmp}/hatrie-snapshot-gzip-compatibility.XXXXXX")

finish() {
	status=$?
	trap - 0
	printf 'test-owned evidence cleanup selected: %s\n' "$evidence_dir"
	if ! rm -rf -- "$evidence_dir"; then
		printf 'failed to remove test-owned evidence directory: %s\n' "$evidence_dir" >&2
		if [ "$status" -eq 0 ]; then
			status=1
		fi
	fi
	if [ -e "$evidence_dir" ]; then
		printf 'test-owned evidence remains: %s\n' "$evidence_dir" >&2
		if [ "$status" -eq 0 ]; then
			status=1
		fi
	else
		printf 'test-owned evidence cleanup verified\n'
	fi
	if ! make -s optimization-tmp-current-status; then
		if [ "$status" -eq 0 ]; then
			status=1
		fi
	fi
	exit "$status"
}
trap finish 0

PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_go_test_runner.py \
	--mode test \
	--package ./hat/hatCache \
	--run '^TestSnapshotGzipBestBinaryCompatibility$' \
	--verbose \
	--evidence "$evidence_dir"
