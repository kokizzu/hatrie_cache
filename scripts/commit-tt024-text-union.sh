#!/usr/bin/env bash
set -euo pipefail

git diff --cached --check
git commit -m "test: record TT-024 sparse union calibration"
