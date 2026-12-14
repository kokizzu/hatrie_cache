#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd -- "$script_dir/.." && pwd)"
cd "$repo_root"

sql_summing_bench_time="${SQL_SUMMING_MERGE_BENCHTIME:-5s}"
sql_summing_bench_count="${SQL_SUMMING_MERGE_BENCH_COUNT:-5}"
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

set +e
PYTHONDONTWRITEBYTECODE=1 python3 "$repo_root/scripts/optimization_go_test_runner.py" \
	--mode benchmark \
	--package ./hat/hatSql \
	--bench '^BenchmarkSQLSummingMergeColumnCapacity$' \
	--benchtime "$sql_summing_bench_time" \
	--count "$sql_summing_bench_count" \
	--cpu 1 \
	--gomaxprocs 1 \
	--pin-one-cpu \
	--verbose \
	--evidence recovery-artifacts/sql-summing-merge-map-capacity-20261209
benchmark_status=$?
make -s optimization-tmp-current-status
audit_status=$?
set -e

if [[ "$benchmark_status" -ne 0 ]]; then
	exit "$benchmark_status"
fi
exit "$audit_status"
