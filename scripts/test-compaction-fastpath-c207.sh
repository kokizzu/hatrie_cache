#!/usr/bin/env bash
set -euo pipefail

stamp=$(date '+%Y%m%dT%H%M%S%z')
GO_TEST_PACKAGE='./hat/hatStorage' \
GO_TEST_RUN='^TestCompactionSchedulerSingleTaskCanQueueFollowup$' \
GO_TEST_LOG="recovery-artifacts/makefile-split-c015-c207-c211-20261220/test-${stamp}.log" \
  bash ./scripts/go-test-isolated.sh
