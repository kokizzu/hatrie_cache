#!/usr/bin/env bash
set -euo pipefail

cache_dir="$(mktemp -d "${TMPDIR:-/tmp}/hatrie-go-test-values.mz038-page-benchmark.XXXXXX")"
cleanup() {
	rm -rf "$cache_dir"
	if [[ -e "$cache_dir" ]]; then
		printf 'scratch_removed=false path=%s\n' "$cache_dir"
	else
		printf 'scratch_removed=true\n'
	fi
}
trap cleanup EXIT

mkdir -p "$cache_dir/tmp"
evidence_dir="recovery-artifacts/mz038-page-snapshot-20261205"
mkdir -p "$evidence_dir"
log_path="$evidence_dir/benchmark-$(date -u +%Y%m%dT%H%M%SZ).log"
if GOCACHE="$cache_dir/cache" TMPDIR="$cache_dir/tmp" TMP="$cache_dir/tmp" TEMP="$cache_dir/tmp" go test ./hat/hatSql -run '^$' -bench '^Benchmark(TypedTableSortedArrangementRowsPage|MZ038SortedArrangement(FullScanBaseline|OffsetPageBaseline|RowsRange))$' -benchmem -cpu=1 -count=5 2>&1 | tee "$log_path"; then
	status=0
else
	status=$?
fi
exit "$status"
