#!/usr/bin/env bash
set -euo pipefail

if [[ "${CH048_BETWEEN_BENCH_MODE:-standard}" == "dynamic-aa" ]]; then
	printf 'CH-048 schedule 001 is closed; use only preregistered schedule 002 after a fresh 8/8 host gate\n' >&2
	exit 2
fi

if [[ "${CH048_BETWEEN_BENCH_MODE:-standard}" != "standard" ]]; then
	printf 'invalid CH048_BETWEEN_BENCH_MODE=%s\n' "$CH048_BETWEEN_BENCH_MODE" >&2
	exit 2
fi

cache_dir=$(mktemp -d "${TMPDIR:-/tmp}/hatrie-cache-ch048-between-bench.XXXXXX")
cleanup() {
	rm -rf "$cache_dir"
}
trap cleanup EXIT

GOCACHE="$cache_dir" go test ./hat/hatSql -run '^$' -bench '^BenchmarkCH048Between(Fallback|FastPath)$' -benchmem -benchtime=200ms -count=5
