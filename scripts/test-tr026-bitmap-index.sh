#!/usr/bin/env bash
set -euo pipefail

PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
  --mode test \
  --package ./hat/hatDataStructure \
  --run '^TestTR026' \
  --evidence recovery-artifacts/tr026-bitmap-intersect-20261205
