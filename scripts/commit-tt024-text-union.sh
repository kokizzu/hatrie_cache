#!/usr/bin/env bash
set -euo pipefail

git diff --cached --check
if ! git diff --cached --quiet -- hat/hatSql/ch037_nested_array_join_test.go; then
  git commit -m "test: add nested map ARRAY JOIN baseline"
elif ! git diff --cached --quiet -- \
  hat/hatSchema/tt024_text_proximity_index_test.go \
  hat/hatSchema/tt024_text_proximity_index_benchmark_test.go; then
  git commit -m "test: record TT-024 sparse union calibration"
else
  git commit -m "docs: update optimization evidence"
fi
