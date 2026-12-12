#!/bin/sh
set -eu

PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
	--mode test \
	--package ./hat/hatSql \
	--run '^TestParameterizedViews' \
	--cpu 1 \
	--gomaxprocs 1 \
	--pin-one-cpu \
	--verbose \
	--evidence recovery-artifacts/parameterized-view-invalidation-20261211
