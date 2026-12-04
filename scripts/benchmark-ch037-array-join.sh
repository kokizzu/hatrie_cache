#!/usr/bin/env bash
set -euo pipefail

stamp="$(date -u +%Y%m%dT%H%M%S.%NZ)"
GO_TEST_PACKAGE="./hat/hatSql" \
GO_TEST_MODE="benchmark" \
GO_TEST_RUN="^$" \
GO_TEST_BENCH="^BenchmarkCH037(ArrayJoinInner|LeftArrayJoin|LeftArrayJoinLegacy|NestedArrayJoin|NestedMapArrayJoin)$" \
GO_TEST_BENCHTIME="1s" \
GO_TEST_COUNT="5" \
GO_TEST_BENCHMEM="1" \
GO_TEST_LOG="recovery-artifacts/ch037-nested-map-array-join-20261205/benchmark-${stamp}.log" \
bash scripts/go-test-isolated.sh
