#!/usr/bin/env bash
set -euo pipefail

bash ./scripts/run-mz035-with-private-go-cache.sh go test ./hat/hatSql -run '^$' -bench '^BenchmarkMZ035(IncrementalMultisetApply|RebuildMultisetBaseline|SmallBatchConsolidation)$' -benchmem -count=5
