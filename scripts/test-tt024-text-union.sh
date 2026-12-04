#!/usr/bin/env bash
set -euo pipefail

stamp="$(date -u +%Y%m%dT%H%M%S.%NZ)"
GO_TEST_PACKAGES="./hat/hatSql ./hat/hatCache ./hat/hatSchema" \
GO_TEST_RUN='TestSQLContainsPhraseORUsesUnionIndex|TestSQLTextPhraseIndexUnionDeduplicatesAndPreservesSourceOrder|TestTT024TextIndexUnionAdapterDeduplicatesAndPreservesSourceOrder|TestTT024TextIndexUnionLargeSourceParity' \
GO_TEST_LOG="recovery-artifacts/tt024-text-index-union-20261205/test-${stamp}.log" \
bash scripts/go-test-isolated.sh
