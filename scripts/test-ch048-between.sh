#!/usr/bin/env bash
set -euo pipefail

cache_dir=$(mktemp -d "${TMPDIR:-/tmp}/hatrie-cache-ch048-between-test.XXXXXX")
cleanup() {
	rm -rf "$cache_dir"
}
trap cleanup EXIT

test_pattern="${CH048_BETWEEN_TEST_PATTERN:-^TestCH048(DictionaryBetween|NumericBetween|DynamicBetween)}"
GOCACHE="$cache_dir" go test ./hat/hatSql -run "$test_pattern" -count=1
