#!/usr/bin/env bash
set -euo pipefail

bash ./scripts/run-mz035-with-private-go-cache.sh go test -race ./hat/hatSql -run '^TestMZ035IncrementalMultiset' -count=1
