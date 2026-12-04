#!/usr/bin/env bash
set -euo pipefail

stamp="$(date -u +%Y%m%dT%H%M%S.%NZ)"
GOMAXPROCS=1 \
GO_TEST_PACKAGE="./hat/hatSchema" \
GO_TEST_MODE=benchmark \
GO_TEST_BENCH='^BenchmarkTT024TextIndexUnion$' \
GO_TEST_BENCHTIME=200ms \
GO_TEST_COUNT=8 \
GO_TEST_CPU=1 \
GO_TEST_BENCHMEM=1 \
GO_TEST_LOG="recovery-artifacts/tt024-text-index-union-20261205/baseline-${stamp}.log" \
bash scripts/go-test-isolated.sh
