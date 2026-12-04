#!/usr/bin/env bash
set -euo pipefail

git add -- \
  BENCHMARK.md \
  GOAL_PROGRESS.md \
  TMP_TEST_CLEANUP_20261010.md \
  hat/hatSchema/tt024_text_proximity_index_benchmark_test.go \
  hat/hatSchema/tt024_text_proximity_index_test.go \
  hat/hatSql/ch037_nested_array_join_test.go \
  scripts/benchmark-tt024-text-union.sh \
  scripts/benchmark-ch037-array-join.sh \
  scripts/commit-tt024-text-union.sh \
  scripts/go-test-isolated.sh \
  scripts/push-tt024-text-union.sh \
  scripts/stage-tt024-text-union.sh \
  scripts/test-ch037-nested-array-join-package.sh \
  scripts/test-ch037-nested-array-join.sh \
  scripts/race-ch037-nested-array-join.sh \
  scripts/vet-ch037-nested-array-join.sh \
  scripts/test-tt024-text-union-package.sh \
  scripts/test-tt024-text-union.sh

git diff --cached --check
git status --short
git diff --cached --stat
git diff --cached
