#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd -- "$script_dir/.." && pwd)"
cd "$repo_root"

sql_json_host_limit="${SQL_JSON_HOST_LIMIT:-16}"
sql_json_bench_time="${SQL_JSON_BENCHTIME:-750ms}"
sql_json_bench_count="${SQL_JSON_BENCH_COUNT:-7}"
if [[ ! "$sql_json_host_limit" =~ ^[0-9]+$ ]] || (( 10#$sql_json_host_limit < 1 )); then
	echo "invalid SQL_JSON_HOST_LIMIT: $sql_json_host_limit" >&2
	exit 2
fi
sql_json_host_limit_decimal=$((10#$sql_json_host_limit))
if [[ ! "$sql_json_bench_time" =~ ^[0-9]+(ns|us|ms|s|m|h)$ ]]; then
	echo "invalid SQL_JSON_BENCHTIME: $sql_json_bench_time" >&2
	exit 2
fi
if [[ ! "$sql_json_bench_count" =~ ^[1-9][0-9]*$ ]]; then
	echo "invalid SQL_JSON_BENCH_COUNT: $sql_json_bench_count" >&2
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
if (( 10#$load_integer > sql_json_host_limit_decimal || 10#$runnable > sql_json_host_limit_decimal )); then
	load_exceeded=true
elif (( 10#$load_integer == sql_json_host_limit_decimal )) && [[ "${load_fraction//0/}" != "" ]]; then
	load_exceeded=true
fi
if [[ "$load_exceeded" == true ]]; then
	printf 'host_gate=skip load1=%s runnable=%s limit=%s/%s\n' "$load1" "$runnable" "$sql_json_host_limit" "$sql_json_host_limit"
	exit 0
fi

timestamp="$(date -u +%Y%m%dT%H%M%SZ)"
GOMAXPROCS=1 \
GO_TEST_PACKAGE=./hat/hatCache \
GO_TEST_MODE=benchmark \
GO_TEST_BENCH='^BenchmarkSQLSelectedJSONProjection$' \
GO_TEST_BENCHTIME="$sql_json_bench_time" \
GO_TEST_COUNT="$sql_json_bench_count" \
GO_TEST_CPU=1 \
GO_TEST_BENCHMEM=1 \
GO_TEST_LOG="recovery-artifacts/sql-selected-fields-20261209/benchmark-${timestamp}-$$.log" \
GO_TEST_SCRATCH_PREFIX=hatrie-go-test-values \
bash "$repo_root/scripts/go-test-isolated.sh"
