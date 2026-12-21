#!/usr/bin/env bash
set -euo pipefail

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"

if pgrep -x go >/dev/null; then
	sampled_at=$(date '+%F %T %Z')
	printf 'host_gate=skip sampled_at=%s reason=existing_go_process_active; runner_not_invoked\n' "$sampled_at"
	exit 2
fi
if pgrep -x hatCache.test >/dev/null; then
	sampled_at=$(date '+%F %T %Z')
	printf 'host_gate=skip sampled_at=%s reason=hatCache_test_process_active; runner_not_invoked\n' "$sampled_at"
	exit 2
fi
if [[ ! -r /proc/loadavg ]]; then
	printf 'host_gate=error reason=loadavg_unavailable; runner_not_invoked\n' >&2
	exit 2
fi
read -r load1 load5 load15 runnable_total _ < /proc/loadavg
runnable=${runnable_total%%/*}
cpus=$(nproc)
sampled_at=$(date '+%F %T %Z')
if [[ ! "$runnable" =~ ^[0-9]+$ ]] || [[ ! "$cpus" =~ ^[0-9]+$ ]]; then
	printf 'host_gate=error sampled_at=%s reason=invalid_host_sample; runner_not_invoked\n' "$sampled_at" >&2
	exit 2
fi
if [[ "$cpus" -ne 32 ]] || (( runnable > 8 )) || ! awk -v load1="$load1" -v load5="$load5" -v load15="$load15" 'BEGIN { exit !((load1 + 0) < 8 && (load5 + 0) < 8 && (load15 + 0) < 8) }'; then
	printf 'host_gate=skip sampled_at=%s load=%s/%s/%s runnable=%s cpus=%s limit=strict-8/8; runner_not_invoked\n' "$sampled_at" "$load1" "$load5" "$load15" "$runnable" "$cpus"
	exit 2
fi
printf 'host_gate=pass sampled_at=%s load=%s/%s/%s runnable=%s cpus=%s limit=strict-8/8\n' "$sampled_at" "$load1" "$load5" "$load15" "$runnable" "$cpus"

started=$SECONDS
finish() {
	local status=$?
	trap - EXIT
	if ! make -s optimization-tmp-current-status; then
		printf 'benchmark_temp_audit=failed\n' >&2
		if [[ "$status" -eq 0 ]]; then
			status=1
		fi
	fi
	printf 'benchmark_elapsed_seconds=%s\n' "$((SECONDS - started))"
	exit "$status"
}
trap finish EXIT

PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_go_test_runner.py \
	--mode benchmark \
	--package ./hat/hatCache \
	--bench '^BenchmarkSnapshotGzipParallelCandidate$' \
	--benchtime 200ms \
	--count 5 \
	--cpu 4 \
	--gomaxprocs 4 \
	--verbose \
	--evidence recovery-artifacts/snapshot-gzip-parallel-candidate-20261221
