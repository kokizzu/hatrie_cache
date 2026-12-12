#!/usr/bin/env bash
set -euo pipefail

read -r load1 load5 load15 runnable_field _ < /proc/loadavg
runnable="${runnable_field%%/*}"
host_cpus="$(nproc)"
float_pattern='^[0-9]+([.][0-9]+)?$'
integer_pattern='^[0-9]+$'
if [[ ! "$load1" =~ $float_pattern || ! "$load5" =~ $float_pattern || ! "$load15" =~ $float_pattern || ! "$runnable" =~ $integer_pattern ]]; then
	printf 'host_gate=error unable_to_parse load=%s/%s/%s runnable=%s\n' "$load1" "$load5" "$load15" "$runnable" >&2
	exit 1
fi

if [[ "$host_cpus" != 32 ]] || ! awk -v load1="$load1" -v load5="$load5" -v load15="$load15" -v runnable="$runnable" 'BEGIN { exit !((load1 + 0) <= 8 && (load5 + 0) <= 8 && (load15 + 0) <= 8 && (runnable + 0) <= 8) }'; then
	printf 'host_gate=skip load=%s/%s/%s runnable=%s cpus=%s limit=8/8 on 32 CPUs; runner_not_invoked\n' "$load1" "$load5" "$load15" "$runnable" "$host_cpus"
	exit 0
fi

printf 'host_gate=pass load=%s/%s/%s runnable=%s cpus=%s limit=8/8\n' "$load1" "$load5" "$load15" "$runnable" "$host_cpus"
HATRIE_M235_AA=1 PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
	--mode benchmark \
	--package ./hat/hatSql \
	--bench '^BenchmarkM235ParameterizedViewsInvalidateAA$' \
	--benchtime 1x \
	--count 1 \
	--cpu 1 \
	--gomaxprocs 1 \
	--pin-one-cpu \
	--verbose \
	--evidence recovery-artifacts/parameterized-view-invalidation-20261211
