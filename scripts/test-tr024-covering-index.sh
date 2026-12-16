#!/usr/bin/env bash
set -euo pipefail

test_log="${GO_TEST_LOG:-recovery-artifacts/tr024-covering-index-source-review-$(date -u +%Y%m%dT%H%M%SZ).log}"
GOFLAGS="${GOFLAGS:+$GOFLAGS }-tags=tr024covering -v" \
GO_TEST_LOG="$test_log" \
GO_TEST_PACKAGE=./hat/hatSchema \
GO_TEST_RUN='^TestMaterializedSource(BuildsAndMaintainsCoveringIndex|SQLResolverUsesCoveringIndex|SQLQueryUsesCoveringIndex)$' \
GO_TEST_SCRATCH_PREFIX=hatrie-go-test-values \
GO_TEST_MODE=test \
bash ./scripts/go-test-isolated.sh
