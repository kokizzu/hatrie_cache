#!/usr/bin/env bash
set -euo pipefail

output=".tu27-benchmark-${BASHPID}.log"
if [[ -e "$output" ]]; then
  printf 'refusing to overwrite existing log: %s\n' "$output" >&2
  exit 2
fi
cleanup() {
  if [[ -f "$output" ]]; then
    rm -f -- "$output"
  fi
}
trap cleanup EXIT

GO_TEST_MODE=benchmark \
  GO_TEST_PACKAGE=./hat/hatTopology \
  GO_TEST_BENCH="${CONFIG_WATCH_BENCH_PATTERN:-^BenchmarkConfigWatch(PublishRead|PrefixRead)$}" \
  GO_TEST_BENCHTIME="${CONFIG_WATCH_BENCHTIME:-1s}" \
  GO_TEST_COUNT="${CONFIG_WATCH_BENCH_COUNT:-5}" \
  GO_TEST_CPU="${CONFIG_WATCH_BENCH_CPU:-}" \
  GO_TEST_BENCHMEM=1 \
  GO_TEST_LOG="$output" \
  GO_TEST_SCRATCH_PREFIX=hatrie-go-test-values \
  bash ./scripts/go-test-isolated.sh

rm -f -- "$output"
if [[ -e "$output" ]]; then
  printf 'temporary benchmark log remains: %s\n' "$output" >&2
  exit 1
fi
