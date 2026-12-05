#!/usr/bin/env bash
set -euo pipefail

stamp="$(date -u +%Y%m%dT%H%M%S.%NZ)"
GO_TEST_PACKAGE="./hat/hatDataStructure" \
GO_TEST_RUN="^TestFrontierReadHold" \
GO_TEST_MODE="test" \
GO_TEST_LOG="recovery-artifacts/frontier-read-hold-safe-since-20261205/test-${stamp}.log" \
GO_TEST_SCRATCH_PREFIX="hatrie-go-test-values" \
bash ./scripts/go-test-isolated.sh
