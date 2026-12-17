#!/usr/bin/env bash
set -euo pipefail

scratch=$(mktemp -d /tmp/hatrie-ch038-or-null.XXXXXX)
cleanup() {
	local status=$?
	trap - EXIT
	printf 'Removing task-owned test scratch: %s\n' "$scratch"
	if ! rm -rf -- "$scratch"; then
		printf 'Failed to remove task-owned test scratch: %s\n' "$scratch" >&2
		if (( status == 0 )); then
			status=1
		fi
	fi
	exit "$status"
}
trap cleanup EXIT

printf 'Task-owned test evidence path: %s/evidence\n' "$scratch"
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_go_test_runner.py \
	--mode test \
	--package ./hat/hatSql \
	--run '^TestCH038OrNull' \
	--verbose \
	--evidence "$scratch/evidence"
