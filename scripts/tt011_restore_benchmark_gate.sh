#!/usr/bin/env bash

tt011_restore_benchmark_host_gate() {
  local sampled_at load1 load5 load15 runnable_total runnable cpus
  if [[ ! -r /proc/loadavg ]]; then
    printf 'host_gate=error reason=loadavg_unavailable; runner_not_invoked\n' >&2
    return 2
  fi
  read -r load1 load5 load15 runnable_total _ < /proc/loadavg
  runnable=${runnable_total%%/*}
  cpus=$(nproc)
  sampled_at=$(date '+%F %T %Z')
  if [[ ! "$runnable" =~ ^[0-9]+$ ]] || [[ ! "$cpus" =~ ^[0-9]+$ ]]; then
    printf 'host_gate=error sampled_at=%s reason=invalid_host_sample; runner_not_invoked\n' "$sampled_at" >&2
    return 2
  fi
  if [[ "$cpus" -ne 32 ]] || (( runnable > 8 )) || ! awk -v load1="$load1" -v load5="$load5" -v load15="$load15" 'BEGIN { exit !((load1 + 0) < 8 && (load5 + 0) < 8 && (load15 + 0) < 8) }'; then
    printf 'host_gate=skip sampled_at=%s load=%s/%s/%s runnable=%s cpus=%s limit=strict-8/8; runner_not_invoked\n' "$sampled_at" "$load1" "$load5" "$load15" "$runnable" "$cpus"
    return 2
  fi
  printf 'host_gate=pass sampled_at=%s load=%s/%s/%s runnable=%s cpus=%s limit=strict-8/8\n' "$sampled_at" "$load1" "$load5" "$load15" "$runnable" "$cpus"
}
