#!/usr/bin/env bash
set -euo pipefail

stamp="$(date -u +%Y%m%dT%H%M%S.%NZ)"
GO_TEST_PACKAGE="./hat/hatDataStructure" \
GO_TEST_MODE="benchmark" \
GO_TEST_BENCH="^BenchmarkFrontierReadHold(SafeSince|SafeSinceReadHeavy|MinimumAdvance64)$" \
GO_TEST_BENCHTIME="1s" \
GO_TEST_COUNT="8" \
GO_TEST_CPU="1" \
GO_TEST_BENCHMEM="1" \
GO_TEST_LOG="recovery-artifacts/frontier-read-hold-safe-since-20261205/baseline-${stamp}.log" \
GO_TEST_SCRATCH_PREFIX="hatrie-go-test-values" \
bash ./scripts/go-test-isolated.sh
