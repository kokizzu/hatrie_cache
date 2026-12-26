#!/usr/bin/env bash
# Test pending fixtures against HEAD without copying any production edits.
set -euo pipefail
umask 077
base=$(git rev-parse HEAD)
scratch=$(mktemp -d /tmp/hatrie-primary-fixtures.XXXXXXXX)
cleanup() {
    printf 'cleanup_preview=%s\n' "$scratch"
    rm -rf -- "$scratch"
    test ! -e "$scratch"
    printf 'scratch_removed=true\n'
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
printf 'base=%s scratch=%s\n' "$base" "$scratch"
git archive "$base" -- go.mod go.sum hat internal | tar -x -C "$scratch"
for fixture in hat/hatCache/backup_partition_restore_test.go \
               hat/hatSql/mz035_incremental_multiset_benchmark_test.go; do
    cp -- "$fixture" "$scratch/$fixture"
done
cd "$scratch"
mkdir cache tmp
export GOCACHE="$scratch/cache" TMPDIR="$scratch/tmp" GOTMPDIR="$scratch/tmp" GOWORK=off
restore=TestRestoreBackupBundlePointInTimeSkipsExpiredDuplicateSnapshotKeys
go test -count=1 -v -run "^($restore|TestMZ035IncrementalMultiset.*)$" \
    ./hat/hatCache ./hat/hatSql | tee checks.log
grep -q "^--- PASS: $restore " checks.log
grep -q '^--- PASS: TestMZ035IncrementalMultiset' checks.log
# Confirm benchmark discovery without taking a timing sample.
go test -list '^BenchmarkMZ035' ./hat/hatSql | tee benchmarks.log
for name in IncrementalMultisetApply RebuildMultisetBaseline SmallBatchConsolidation; do
    grep -Fxq "BenchmarkMZ035$name" benchmarks.log
done
