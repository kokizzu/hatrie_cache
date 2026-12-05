#!/usr/bin/env bash
set -euo pipefail

PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
  --mode benchmark \
  --package ./hat/hatDataStructure \
  --bench '^BenchmarkTR026BitmapIndexIntersect$' \
  --benchtime 200ms \
  --count 8 \
  --cpu 1 \
  --gomaxprocs 1 \
  --evidence recovery-artifacts/tr026-bitmap-intersect-20261205
