#!/bin/sh
set -eu

tmp_dir=$(mktemp -d /tmp/hatrie-sql-time-partition-pruning-test.XXXXXX)
cleanup() {
	if [ -n "${tmp_dir:-}" ] && [ -d "$tmp_dir" ]; then
		rm -rf -- "$tmp_dir"
	fi
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

mkdir -p "$tmp_dir/cache" "$tmp_dir/gotmp" "$tmp_dir/tmp"
set +e
GOCACHE="$tmp_dir/cache" GOTMPDIR="$tmp_dir/gotmp" TMPDIR="$tmp_dir/tmp" \
	go test ./hat/hatCache -run '^(TestQuerySQLTimeSeriesPrunesConfiguredTimePartitions|TestConfigureSQLTimePartitionsRejectsOverlappingRanges|TestSQLTimePartitionPruningPlanMatchesLinearOracle|TestSQLTimePartitionPruningBenchmarkFixturesMatchRegisteredWorkloads|TestSQLTimePartitionPruningBenchmarkHostGateBoundaries|TestSQLTimePartitionPruningBenchmarkArmOrderAlternates)$' -count=1
result=$?
set -e

scratch_path=$tmp_dir
cleanup
tmp_dir=
if [ -e "$scratch_path" ]; then
	echo "scratch_removed=false"
	exit 1
fi
echo "scratch_removed=true"
exit "$result"
