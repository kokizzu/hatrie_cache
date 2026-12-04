#!/bin/sh
set -eu

staged_paths="$(git diff --cached --name-only)"
if [ -n "$staged_paths" ]; then
	expected_reviewed_paths="$(printf '%s\n' \
		BENCHMARK.md \
		GOAL_PROGRESS.md \
		TMP_TEST_CLEANUP_20261010.md \
		scripts/stage-tt020.sh)"
	if [ "$staged_paths" != "$expected_reviewed_paths" ]; then
		printf '%s\n' 'refusing to mix TT-020 changes with unreviewed staged paths' >&2
		exit 1
	fi
fi
git diff --check -- \
	BENCHMARK.md \
	GOAL_PROGRESS.md \
	TMP_TEST_CLEANUP_20261010.md \
	hat/hatDataStructure/ordered_index.go \
	hat/hatDataStructure/tt020_range_test.go \
	hat/hatDataStructure/tt020_range_benchmark_test.go \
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
	scripts/test-tt020.sh \
	scripts/stage-tt020.sh \
	scripts/commit-tt020.sh \
	scripts/push-tt020.sh
git diff --cached --check
git diff --cached --name-only
git diff --cached --stat
git diff --cached
