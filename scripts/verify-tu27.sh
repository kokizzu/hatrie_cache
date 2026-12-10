#!/usr/bin/env bash
set -euo pipefail

created_logs=()
cleanup() {
  local log
  for log in "${created_logs[@]}"; do
    if [[ -f "$log" ]]; then
      rm -f -- "$log"
    fi
  done
}
trap cleanup EXIT

run_isolated() {
  local mode="$1"
  local log=".tu27-verify-${BASHPID}-${mode}.log"
  if [[ -e "$log" ]]; then
    printf 'refusing to overwrite existing log: %s\n' "$log" >&2
    return 2
  fi
  created_logs+=("$log")
  GO_TEST_MODE="$mode" \
    GO_TEST_PACKAGE=./hat/hatTopology \
    GO_TEST_LOG="$log" \
    GO_TEST_SCRATCH_PREFIX=hatrie-go-test-values \
    bash ./scripts/go-test-isolated.sh
  rm -f -- "$log"
  if [[ -e "$log" ]]; then
    printf 'temporary log remains: %s\n' "$log" >&2
    return 1
  fi
}

run_isolated test
run_isolated race
run_isolated vet
if [[ "${CONFIG_WATCH_SKIP_BENCH:-0}" == "1" ]]; then
  printf '%s\n' 'benchmark skipped by CONFIG_WATCH_SKIP_BENCH=1'
else
  bash ./scripts/benchmark-tu27.sh
fi
