#!/usr/bin/env bash
set -euo pipefail

python3 -B scripts/optimization_go_test_runner.py \
	--mode test \
	--package ./hat/hatSql \
	--run '^TestCH042StorageAwareSample' \
	--cpu 1 \
	--gomaxprocs 1 \
	--verbose \
	--evidence recovery-artifacts/ch042-hattrie-sampling-20261214

python3 -B scripts/optimization_go_test_runner.py \
	--mode test \
	--package ./hat/hatCache \
	--run '^TestCH042HatTrie' \
	--cpu 1 \
	--gomaxprocs 1 \
	--verbose \
	--evidence recovery-artifacts/ch042-hattrie-sampling-20261214
