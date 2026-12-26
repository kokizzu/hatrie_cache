#!/usr/bin/env bash
set -euo pipefail

bash ./scripts/run-mz035-with-private-go-cache.sh go vet ./hat/hatSql
