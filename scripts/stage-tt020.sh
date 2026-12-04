#!/bin/sh
set -eu

if ! git diff --cached --quiet; then
	printf '%s\n' 'refusing to mix TT-020 changes with pre-staged paths' >&2
	exit 1
fi
git diff --check -- \
	BENCHMARK.md \
	GOAL_PROGRESS.md \
	TMP_TEST_CLEANUP_20261010.md \
	hat/hatDataStructure/ordered_index.go \
	hat/hatDataStructure/tt020_range_test.go \
	hat/hatDataStructure/tt020_range_benchmark_test.go \
	recovery-artifacts/tt020-range-20261205 \
	scripts/test-tt020.sh \
	scripts/stage-tt020.sh \
	scripts/commit-tt020.sh \
	scripts/push-tt020.sh
git add \
	BENCHMARK.md \
	GOAL_PROGRESS.md \
	TMP_TEST_CLEANUP_20261010.md \
	hat/hatDataStructure/ordered_index.go \
	hat/hatDataStructure/tt020_range_test.go \
	hat/hatDataStructure/tt020_range_benchmark_test.go \
	recovery-artifacts/tt020-range-20261205 \
	scripts/test-tt020.sh \
	scripts/stage-tt020.sh \
	scripts/commit-tt020.sh \
	scripts/push-tt020.sh
git diff --cached --check
git diff --cached --name-only
git diff --cached --stat
git diff --cached
