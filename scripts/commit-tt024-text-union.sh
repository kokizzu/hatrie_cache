#!/usr/bin/env bash
set -euo pipefail

git diff --cached --check
if git diff --cached --quiet -- \
  hat/hatSchema/tt024_text_proximity_index_test.go \
  hat/hatSchema/tt024_text_proximity_index_benchmark_test.go; then
  git commit -m "docs: update optimization evidence"
else
  git commit -m "test: record TT-024 sparse union calibration"
fi
