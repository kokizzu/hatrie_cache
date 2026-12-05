#!/usr/bin/env bash
set -euo pipefail

GO_TEST_PACKAGE=./hat/hatSql \
	GO_TEST_PATTERN='^TestCH048Null' \
	GO_TEST_LOG=recovery-artifacts/makefile-split-sql-features-20261205/ch048-post-split.log \
	bash ./scripts/go-test-isolated.sh
