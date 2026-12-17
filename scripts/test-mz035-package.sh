#!/usr/bin/env bash
set -euo pipefail

# These runner metadata tests are covered by the existing CPU-pinned targets.
# Keep the package suite in its normal multi-worker configuration so tests that
# require parallel decoding remain meaningful.
bash ./scripts/run-mz035-with-private-go-cache.sh go test ./hat/hatSql -count=1 -skip '^(TestCH030DynamicMapExistsAAHostCPULimitUsesRunnerValue|TestCH037NestedMapArrayJoinPairedAAV3HostCPUCount)$'
