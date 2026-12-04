#!/usr/bin/env bash
set -euo pipefail

stamp="$(date -u +%Y%m%dT%H%M%S.%NZ)"
GO_TEST_PACKAGE="./hat/hatSql" \
GO_TEST_MODE="test" \
GO_TEST_RUN="^TestCH037ArrayJoin" \
GO_TEST_LOG="recovery-artifacts/ch037-nested-map-array-join-20261205/test-${stamp}.log" \
bash scripts/go-test-isolated.sh
