#!/bin/sh
set -eu

PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
	--mode test \
	--package ./hat/hatSql \
	--run '^TestParameterizedViews|^TestM235ParameterizedViews(LoadavgParser|AAFixtures|ResourceProtocolV[23]MaxEnvelope|ResourceProtocolV2)$' \
	--cpu 1 \
	--gomaxprocs 1 \
	--verbose \
	--evidence recovery-artifacts/parameterized-view-invalidation-20261211
