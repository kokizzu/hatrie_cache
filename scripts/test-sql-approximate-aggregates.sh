#!/usr/bin/env sh
set -eu

PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_go_test_runner.py \
	--mode test \
	--package ./hat/hatSql \
	--run '^TestSQL(Approximate|AutoDistinct|AutoCountDistinct)' \
	--evidence recovery-artifacts/ch039-auto-distinct-raw-string-20261215
