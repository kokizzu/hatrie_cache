#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd -- "$script_dir/.." && pwd)"
cd "$repo_root"

read -r load1 _ _ runnable_field _ < /proc/loadavg
runnable="${runnable_field%%/*}"
if [[ ! "$load1" =~ ^([0-9]+)(\.([0-9]+))?$ ]]; then
	echo "unable to parse SQL6 host gate: load1=$load1 runnable=$runnable" >&2
	exit 2
fi
load_integer="${BASH_REMATCH[1]}"
load_fraction="${BASH_REMATCH[3]:-}"
if [[ ! "$runnable" =~ ^[0-9]+$ ]]; then
	echo "unable to parse SQL6 runnable count: $runnable" >&2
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

printf 'host_gate=pass load1=%s runnable=%s limit=16/16\n' "$load1" "$runnable"
PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_go_test_runner.py \
	--mode benchmark \
	--package ./hat/hatSql \
	--bench '^BenchmarkSQL6PackedCountCurrentPathAA$' \
	--benchtime 2s \
	--count 1 \
	--cpu 1 \
	--gomaxprocs 1 \
	--pin-one-cpu \
	--evidence recovery-artifacts/sql6-packed-dense-count-20261209
