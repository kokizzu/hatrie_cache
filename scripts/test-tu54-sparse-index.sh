#!/usr/bin/env bash
set -euo pipefail

python3 scripts/optimization_test_run.py \
	--expect pass \
	--package ./hat/hatDataStructure \
	--run '^TestTU54' \
	--log recovery-artifacts/tu54-sparse-index-correction-20261222/focused.log
