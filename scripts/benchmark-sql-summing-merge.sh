#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd -- "$script_dir/.." && pwd)"
cd "$repo_root"

sql_summing_bench_time="${SQL_SUMMING_MERGE_BENCHTIME:-250ms}"
sql_summing_bench_count="${SQL_SUMMING_MERGE_BENCH_COUNT:-7}"
if [[ ! "$sql_summing_bench_time" =~ ^[1-9][0-9]*(ns|us|ms|s|m|h)$ ]]; then
	echo "invalid SQL_SUMMING_MERGE_BENCHTIME: $sql_summing_bench_time" >&2
	exit 2
fi
if [[ ! "$sql_summing_bench_count" =~ ^[1-9][0-9]*$ ]]; then
	echo "invalid SQL_SUMMING_MERGE_BENCH_COUNT: $sql_summing_bench_count" >&2
	exit 2
fi

read -r load1 _ _ runnable_field _ < /proc/loadavg
runnable="${runnable_field%%/*}"

if [[ ! "$load1" =~ ^([0-9]+)(\.([0-9]+))?$ ]]; then
	echo "unable to parse host load gate: load1=$load1 runnable=$runnable" >&2
	exit 2
fi
load_integer="${BASH_REMATCH[1]}"
load_fraction="${BASH_REMATCH[3]:-}"
if [[ ! "$runnable" =~ ^[0-9]+$ ]]; then
	echo "unable to parse host runnable count: $runnable" >&2
	exit 2
fi
load_exceeded=false
if (( 10#$load_integer > 16 || 10#$runnable > 16 )); then
	load_exceeded=true
elif (( 10#$load_integer == 16 )) && [[ "${load_fraction//0/}" != "" ]]; then
	load_exceeded=true
fi
if [[ "$load_exceeded" == true ]]; then
	printf 'host_gate=skip load1=%s runnable=%s limit=16/16\n' "$load1" "$runnable"
	exit 0
fi

timestamp="$(date -u +%Y%m%dT%H%M%SZ)"
GO_TEST_PACKAGE=./hat/hatSql \
GO_TEST_MODE=benchmark \
GO_TEST_BENCH='^BenchmarkSQLSummingMergeColumnCapacity$' \
GO_TEST_BENCHTIME="$sql_summing_bench_time" \
GO_TEST_COUNT="$sql_summing_bench_count" \
GO_TEST_CPU=1 \
GO_TEST_BENCHMEM=1 \
GO_TEST_LOG="recovery-artifacts/sql-summing-merge-map-capacity-20261209/benchmark-${timestamp}-$$.log" \
GO_TEST_SCRATCH_PREFIX=hatrie-sql-summing-merge \
bash "$repo_root/scripts/go-test-isolated.sh"
