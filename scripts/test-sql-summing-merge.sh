#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd -- "$script_dir/.." && pwd)"
cd "$repo_root"

timestamp="$(date -u +%Y%m%dT%H%M%SZ)"
GO_TEST_PACKAGE=./hat/hatSql \
GO_TEST_RUN='^TestSQLSummingMerge' \
GO_TEST_LOG="recovery-artifacts/sql-summing-merge-map-capacity-20261209/test-${timestamp}-$$.log" \
GO_TEST_SCRATCH_PREFIX=hatrie-sql-summing-merge \
bash "$repo_root/scripts/go-test-isolated.sh"
