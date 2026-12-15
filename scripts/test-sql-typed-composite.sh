#!/bin/sh
set -eu

PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
	--mode test \
	--package ./hat/hatCache \
	--run '^TestSQLTypedInt64CompositeIndex' \
	--verbose \
	--evidence recovery-artifacts/sql-typed-composite-20261216
