#!/usr/bin/env bash
set -euo pipefail

bash ./scripts/run-mz035-with-private-go-cache.sh go test ./hat/hatSql -run '^$' -bench '^BenchmarkMZ035RebuildMultisetBaseline$' -benchmem -count=5
