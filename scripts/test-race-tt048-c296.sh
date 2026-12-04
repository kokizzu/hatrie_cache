#!/usr/bin/env bash
set -euo pipefail

GO_TEST_PACKAGE=./hat/hatDataStructure \
GO_TEST_RUN='Test(PriorityVisibilityQueue|VisibilityQueue)' \
GO_TEST_MODE=race \
GO_TEST_TARGET='make test-race-tt048-c296' \
GO_TEST_LABEL='TT-048 C296 priority visibility race test' \
GO_TEST_EVIDENCE_DIR='recovery-artifacts/makefile-split-tt048-20261204' \
GO_TEST_SCRATCH_PREFIX='hatrie-go-test-tt048.' \
python3 scripts/test_c015_isolated.py
