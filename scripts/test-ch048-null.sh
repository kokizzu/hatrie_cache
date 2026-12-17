#!/usr/bin/env bash
set -euo pipefail

test_log_dir="$(mktemp -d "recovery-artifacts/ch048-null-focused.XXXXXX")"
cleanup() {
	if [[ -n "${test_log_dir:-}" && -d "$test_log_dir" ]]; then
		rm -rf -- "$test_log_dir"
	fi
}
trap cleanup EXIT

GO_TEST_PACKAGE=./hat/hatSql \
	GO_TEST_RUN="${GO_TEST_RUN:-^TestCH048Null}" \
	GO_TEST_LOG="$test_log_dir/test.log" \
	GO_TEST_SCRATCH_PREFIX=hatrie-ch048-null-test \
	bash ./scripts/go-test-isolated.sh
